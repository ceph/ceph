#include "operation/erase_batch.h"
#include "operation/publication.h"
#include "codec/publication.h"
#include "codec/payload.h"
#include "codec/index_mutation.h"

#include <algorithm>
#include <array>
#include <bit>
#include <exception>
#include <iterator>
#include <new>
#include <system_error>
#include <utility>

namespace rgw::salad::publication {

bool has_valid_fields(const erase_batch& value) noexcept
{
  if (0 == value.generation || value.token.empty() ||
      operation::maximum_index_mutation_token < value.token.size() || value.commands.empty() ||
      operation::maximum_index_mutation_batch < value.commands.size()) { return false; }
  std::array<std::string_view, operation::maximum_index_mutation_batch> names;
  auto count = 0uz;
  for (const auto& command : value.commands) {
    if (command.name.empty() || operation::maximum_index_mutation_name < command.name.size()) {
      return false;
    }
    names[count++] = command.name;
  }
  auto selected = std::span {names}.first(count);
  std::ranges::sort(selected);

  return std::ranges::adjacent_find(selected) == std::end(selected);
}

bool has_valid_fields(const erase_reply& value) noexcept
{
  if (0 == value.count || operation::maximum_index_mutation_batch < value.count) { return false; }
  const auto mask = 64 == value.count ? ~std::uint64_t {} : (std::uint64_t {1} << value.count) - 1;
  const auto errors = value.conflicts | value.exhausted | value.corrupt;

  return 0 == (errors & ~mask) &&
    0 == (value.conflicts & value.exhausted) && 0 == (value.conflicts & value.corrupt) &&
    0 == (value.exhausted & value.corrupt) &&
    value.erased_bytes <= (value.count - std::popcount(errors)) * payload::maximum_body_bytes;
}

bool has_valid_fields(const erase_receipt& value) noexcept
{
  return !value.result.replayed && has_valid_fields(value.result);
}

prepared_erase::prepared_erase(erase_batch request)
  : mutation(std::move(request))
{
  request_hash = index::fingerprint_bytes(pack(mutation));
}

std::vector<std::string> read_keys(const prepared_erase& request)
{
  const auto& batch = request.request();
  std::vector<std::string> keys;
  keys.reserve(2 + batch.commands.size());
  keys.emplace_back(index::generation_key);
  keys.push_back(index::receipt_key(batch.generation, batch.token));
  for (const auto& command : batch.commands) { keys.push_back(index::cell_key(command.name)); }

  return keys;
}

auto plan(const prepared_erase& request, const std::span<const std::optional<std::string_view>> rows)
  -> std::expected<erase_transaction, int>
try
 {
  const auto& batch = request.request();
  index::require_success(2 + batch.commands.size() == rows.size() ? 0 : -EINVAL);
  index::require_success(rows[0] ? 0 : -ENOENT);
  const auto catalog = read_catalog(*rows[0]);
  index::require_success(catalog.generation == batch.generation ? 0 : -ESTALE);
  erase_transaction result;
  if (rows[1]) {
    erase_receipt receipt;
    try { receipt = unpack<erase_receipt>(*rows[1]); }
    catch (...) { return std::unexpected(-EIO); }
    index::require_success(receipt.fingerprint == request.fingerprint() ? 0 : -EINVAL);
    index::require_success(receipt.result.count == batch.commands.size() ? 0 : -EIO);
    result.result = receipt.result;
    result.result.replayed = true;
    return result;
  }
  result.result.count = static_cast<std::uint8_t>(batch.commands.size());
  result.controls.reserve(1 + batch.commands.size());
  result.erasures.reserve(2 * batch.commands.size());
  for (auto i = 0uz; i < batch.commands.size(); ++i) {
    const auto bit = std::uint64_t {1} << i;
    const auto& command = batch.commands[i];
    index::mutation_state current;
    try
     {
      current = rows[2 + i] ? index::unpack<index::mutation_state>(*rows[2 + i]) :
        index::mutation_state {};
      if (operation::maximum_index_mutation_token < current.token.size()) {
        result.result.corrupt |= bit;
        continue;
      }
      // C carrying our token without the atomic receipt cannot be safely replayed:
      if (current.generation == batch.generation && current.token == batch.token) {
        return std::unexpected(-EIO);
      }
      if (!current.present) {
        const auto empty = current.payload.empty() && 0 == current.size &&
          0 == current.accounted_size && 0 == current.metadata_size &&
          current.metadata_fingerprint == index::fingerprint {} &&
          (0 == current.revision ? 0 == current.generation && current.token.empty() :
            0 != current.generation && current.generation <= batch.generation && !current.token.empty());
        if (!empty) { result.result.corrupt |= bit; continue; }
        if (command.expected_revision && *command.expected_revision != current.revision) {
          result.result.conflicts |= bit;
        }
        continue;
      }
      const auto body = payload::unpack<payload::reference>(current.payload);
      if (!accepts(catalog, body) || body.size != current.size ||
          current.size != current.accounted_size || current.token.empty() ||
          index::maximum_value_bytes < current.metadata_size ||
          (0 == current.metadata_size && current.metadata_fingerprint != index::fingerprint {})) {
        result.result.corrupt |= bit;
        continue;
      }
     }
    catch (const std::bad_alloc&)
     {
      throw;
     }
    catch (const std::exception&)
     {
      result.result.corrupt |= bit;
      continue;
     }
    const auto step = operation::plan_index_mutation(batch.generation, index::view_of(current),
      {.generation = batch.generation, .expected_revision = command.expected_revision,
        .name = command.name, .present = false, .size = 0, .accounted_size = 0});
    if (!step) {
      const auto error = index::errno_for(step.error());
      if (-ECANCELED == error) { result.result.conflicts |= bit; continue; }
      if (-EOVERFLOW == error) { result.result.exhausted |= bit; continue; }
      result.result.corrupt |= bit;
      continue;
    }
    result.controls.push_back({index::cell_key(command.name), index::pack(index::mutation_state {
      .revision = step->revision, .generation = batch.generation, .token = batch.token})});
    result.erasures.push_back(index::listing_key(command.name));
    if (0 != current.metadata_size) { result.erasures.push_back(index::metadata_key(command.name)); }
    result.result.erased_bytes += current.size;
    const std::array delta {step->entries_delta, step->size_delta,
      step->accounted_size_delta, -static_cast<std::int64_t>(index::rounded_size(current.accounted_size))};
    for (auto field = 0uz; field < delta.size(); ++field) {
      result.stats_delta[field] += static_cast<std::uint64_t>(delta[field]);
    }
  }
  result.controls.push_back({index::receipt_key(batch.generation, batch.token),
    pack(erase_receipt {.fingerprint = request.fingerprint(), .result = result.result})});

  return result;
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

} // namespace rgw::salad::publication
