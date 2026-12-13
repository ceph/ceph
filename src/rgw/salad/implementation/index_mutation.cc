// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "operation/index_batch.h"
#include "index_mutation_wire.h"

#include <openssl/evp.h>
#include <set>

namespace rgw::salad::index {

operation::index_mutation_view view_of(const std::uint64_t generation,
  const command& request) noexcept
{
  return {.generation = generation, .expected_revision = request.expected_revision,
    .name = request.name, .present = request.replacement.has_value(),
    .size = request.replacement ? request.replacement->listing.size : 0,
    .accounted_size = request.replacement ? request.replacement->listing.accounted_size : 0};
}

operation::index_observation_view view_of(const mutation_state& observed) noexcept
{
  return {.revision = observed.revision, .generation = observed.generation,
    .present = observed.present, .size = observed.size, .accounted_size = observed.accounted_size};
}

auto validate(const std::uint64_t generation, const command& request)
  -> std::expected<void, operation::index_mutation_error>
{
  const auto checked = operation::validate_index_mutation(view_of(generation, request));
  if (!checked || !request.replacement) {
    return checked;
  }
  const auto& replacement = *request.replacement;
  if (data::object_category::main != replacement.listing.category ||
      data::restore_status::complete < replacement.listing.restore ||
      replacement.payload.empty() || 4096 < replacement.payload.size() ||
      maximum_value_bytes < replacement.metadata.size()) {
    return std::unexpected(operation::index_mutation_error::invalid_request);
  }
  return {};
}

fingerprint fingerprint_bytes(const std::string_view bytes)
{
  fingerprint result {};
  auto size = 0u;
  if (1 != EVP_Digest(bytes.data(), bytes.size(), result.data(), &size, EVP_sha256(), nullptr) ||
      size != result.size()) {
    throw std::runtime_error {"SALAD index digest failed"};
  }
  return result;
}

// Empty metadata retains its existing absent-body fingerprint:
fingerprint metadata_fingerprint(const std::string_view bytes)
{
  return bytes.empty() ? fingerprint {} : fingerprint_bytes(bytes);
}

auto validate_batch(const batch& requests) -> std::expected<void, int>
{
  if (0 == requests.generation || requests.token.empty() ||
      operation::maximum_index_mutation_token < requests.token.size() || requests.commands.empty() ||
      operation::maximum_index_mutation_batch < requests.commands.size()) {
    return std::unexpected(-EINVAL);
  }
  std::set<std::string_view> names;
  for (const auto& request : requests.commands) {
    if (const auto checked = validate(requests.generation, request); !checked) {
      return std::unexpected(errno_for(checked.error()));
    }
    if (!names.emplace(request.name).second) {
      return std::unexpected(-EINVAL);
    }
  }
  return {};
}

auto check_budget(const batch& requests, const std::uint64_t wire_bytes,
  const std::size_t key_prefix_bytes) -> std::expected<void, int>
{
  if (maximum_transaction_bytes < wire_bytes) {
    return std::unexpected(-E2BIG);
  }
  auto estimated = 2 * wire_bytes + 8192 * requests.commands.size();
  for (const auto& request : requests.commands) {
    estimated += 3 * request.name.size();
  }
  // Reserve old controls, receipt/counter overhead and read/write conflict key prefixes:
  const auto prefix_slots = 8 * requests.commands.size() + 8;
  if (maximum_transaction_bytes < estimated ||
      (maximum_transaction_bytes - estimated) / prefix_slots < key_prefix_bytes) {
    return std::unexpected(-E2BIG);
  }
  return {};
}

// The projection replaces each metadata body with its original length and one digest:
auto receipt_projection(const batch& requests, const metadata_fingerprints& metadata)
  -> std::pair<std::string, std::uint64_t>
{
  std::string bytes(6, '\0');
  zpp::bits::out output(bytes, zpp::bits::endian::little {});
  output.position() = 6;
  std::uint64_t metadata_bytes = 0;
  std::uint64_t replacements = 0;
  auto emit = [&](auto& archive, const auto& body, const auto i) {
    const auto size = static_cast<std::uint32_t>(body.size());
    metadata_bytes += body.size();
    ++replacements;
    return archive(size, metadata[i]);
  };
  codec_detail::encode_batch<true>(output, requests, emit).or_throw();
  codec_detail::seal_frame(bytes);
  const auto wire_bytes = bytes.size() + metadata_bytes - replacements * fingerprint {}.size();
  return {std::move(bytes), wire_bytes};
}

auto prepare_wire(const batch& requests) -> std::expected<std::string, int>
{
  if (const auto valid = validate_batch(requests); !valid) {
    return std::unexpected(valid.error());
  }
  try
   {
    auto bytes = pack(requests);
    if (const auto budget = check_budget(requests, bytes.size(), 0); !budget) {
      return std::unexpected(budget.error());
    }
    return bytes;
   }
  catch (const std::system_error& error)
   {
    return std::unexpected(-error.code().value());
   }
}

auto prepare(const batch& requests, const std::size_t key_prefix_bytes)
  -> std::expected<prepared_batch, int>
{
  if (const auto valid = validate_batch(requests); !valid) {
    return std::unexpected(valid.error());
  }
  try
   {
    prepared_batch result {.request = requests};
    for (const auto& [i, request] : requests.commands | std::views::enumerate) {
      if (request.replacement) {
        result.metadata[i] = metadata_fingerprint(request.replacement->metadata);
      }
    }
    auto [bytes, wire_bytes] = receipt_projection(requests, result.metadata);
    if (const auto budget = check_budget(requests, wire_bytes, key_prefix_bytes); !budget) {
      return std::unexpected(budget.error());
    }
    result.fingerprint = metadata_fingerprint(bytes);
    return result;
   }
  catch (const std::system_error& error)
   {
    return std::unexpected(-error.code().value());
   }
}


auto plan(const batch_observation& observed, const prepared_batch& prepared)
  -> std::expected<planned_batch, int>
{
  const auto& requests = prepared.request;
  if (observed.generation != requests.generation) {
    return std::unexpected(-ESTALE);
  }
  if (observed.attempt) {
    if (observed.attempt->fingerprint != prepared.fingerprint) {
      return std::unexpected(-EINVAL);
    }
    return planned_batch {.result = {.replayed = true}};
  }
  if (observed.cells.size() != requests.commands.size()) {
    return std::unexpected(-EINVAL);
  }
  planned_batch result;
  result.commands.reserve(observed.cells.size());
  for (auto i = std::size_t {0}; i < observed.cells.size(); ++i) {
    const auto& before = observed.cells[i];
    if (before.generation == requests.generation && before.token == requests.token) {
      return std::unexpected(-EIO);
    }
    auto step = operation::plan_index_mutation(observed.generation, view_of(before),
      view_of(requests.generation, requests.commands[i]));
    if (!step) {
      return std::unexpected(errno_for(step.error()));
    }
    const auto& replacement = requests.commands[i].replacement;
    if ((before.present && before.payload.empty()) ||
        (!before.present && (!before.payload.empty() || 0 != before.metadata_size)) ||
        4096 < before.payload.size() || maximum_value_bytes < before.metadata_size ||
        (0 == before.metadata_size && before.metadata_fingerprint != fingerprint {})) {
      return std::unexpected(-EIO);
    }
    const auto bit = std::uint64_t {1} << i;
    if (!replacement && before.present) {
      result.listing_erases |= bit;
    }
    if (0 != before.metadata_size && (!replacement || (0 == replacement->metadata.size()))) {
      result.metadata_erases |= bit;
    }
    if (replacement && (0 != replacement->metadata.size()) &&
        (!before.present || before.metadata_size != replacement->metadata.size() ||
          before.metadata_fingerprint != prepared.metadata[i])) {
      result.metadata_writes |= bit;
    }
    const auto before_size = before.accounted_size;
    const auto after_size = requests.commands[i].replacement ?
      requests.commands[i].replacement->listing.accounted_size : 0;
    const auto rounded = static_cast<std::int64_t>(rounded_size(after_size)) -
      static_cast<std::int64_t>(rounded_size(before_size));
    const auto change = std::array {step->entries_delta, step->size_delta,
      step->accounted_size_delta, rounded};
    for (auto field = 0u; field < change.size(); ++field) {
      result.stats_delta[field] += static_cast<std::uint64_t>(change[field]);
    }
    result.commands.push_back(*step);
  }
  return result;
}

std::string named_key(const char tag, const std::string_view name)
{
  std::string result;
  result.reserve(1 + name.size());
  result.push_back(tag);
  result.append(name);
  return result;
}

std::string cell_key(const std::string_view name)
{
  return named_key('C', name);
}

std::string metadata_key(const std::string_view name)
{
  return named_key('M', name);
}

std::string listing_key(const std::string_view name)
{
  return named_key('L', name);
}

std::string accounting_key(const unsigned char field)
{
  return std::string {"A"} + static_cast<char>(field);
}

// Big-endian generations put all retired attempts in one contiguous clear range:
std::string receipt_bound(const std::uint64_t generation)
{
  auto result = std::string {"R"};
  for (auto shift = 56; 0 <= shift; shift -= 8) {
    result.push_back(static_cast<char>(generation >> shift));
  }
  return result;
}

std::string receipt_key(const std::uint64_t generation, const std::string_view token)
{
  auto result = receipt_bound(generation);
  result.append(token);
  return result;
}

// Each suspended row owns encoded control/listing bytes or borrows immutable metadata:
namespace {

template <bool IncludeReceipt>
auto write_image(const prepared_batch& prepared, const planned_batch& planned) -> std::generator<write_row>
{
  if (planned.result.replayed) {
    co_return;
  }
  const auto& batch = prepared.request;
  for (auto i = std::size_t {0}; i < batch.commands.size(); ++i) {
    const auto& request = batch.commands[i];
    const auto& step = planned.commands[i];
    const auto view = view_of(batch.generation, request);
    mutation_state state {.revision = step.revision, .generation = batch.generation,
      .token = batch.token, .present = view.present, .size = view.size,
      .accounted_size = view.accounted_size,
      .payload = request.replacement ? request.replacement->payload : std::string {},
      .metadata_size = request.replacement ?
        static_cast<std::uint32_t>(request.replacement->metadata.size()) : 0,
      .metadata_fingerprint = prepared.metadata[i]};
    co_yield write_row {cell_key(request.name), pack(state)};
    if (request.replacement) {
      co_yield write_row {listing_key(request.name), pack(request.replacement->listing)};
      if (0 != (planned.metadata_writes & (std::uint64_t {1} << i))) {
        co_yield write_row {metadata_key(request.name), std::string_view {request.replacement->metadata}};
      }
    }
  }
  if constexpr (IncludeReceipt) {
    co_yield write_row {receipt_key(batch.generation, batch.token),
      pack(receipt {.fingerprint = prepared.fingerprint})};
  }
}

} // anonymous namespace

auto object_puts(const prepared_batch& prepared, const planned_batch& planned) -> std::generator<write_row>
{
  return write_image<false>(prepared, planned);
}

auto puts(const prepared_batch& prepared, const planned_batch& planned) -> std::generator<write_row>
{
  return write_image<true>(prepared, planned);
}

auto erasures(const prepared_batch& prepared, const planned_batch& planned)
  -> std::generator<std::string>
{
  for (const auto& [i, request] : prepared.request.commands | std::views::enumerate) {
    const auto bit = std::uint64_t {1} << i;
    if (0 != (planned.listing_erases & bit)) {
      co_yield listing_key(request.name);
    }
    if (0 != (planned.metadata_erases & bit)) {
      co_yield metadata_key(request.name);
    }
  }
}

cell join_head(std::optional<mutation_state> state,
  std::optional<data::object_listing_fields> entry, std::optional<std::string> metadata)
{
  if (!state) {
    require_success(entry || metadata ? -EIO : 0);
    return {};
  }
  require_success(0 == state->revision || 0 == state->generation || state->token.empty() ? -EIO : 0);
  if (!state->present) {
    require_success(entry || metadata || !state->payload.empty() || 0 != state->size ||
      0 != state->accounted_size || 0 != state->metadata_size ||
      state->metadata_fingerprint != fingerprint {} ? -EIO : 0);
    return {.revision = state->revision, .generation = state->generation,
      .token = std::move(state->token)};
  }
  if (!entry || state->payload.empty() || entry->size != state->size ||
      entry->accounted_size != state->accounted_size ||
      metadata.has_value() != (0 != state->metadata_size) ||
      (metadata && (metadata->length() != state->metadata_size ||
        metadata_fingerprint(*metadata) != state->metadata_fingerprint)) ||
      (!metadata && state->metadata_fingerprint != fingerprint {})) {
    require_success(-EIO);
  }
  return {.revision = state->revision, .generation = state->generation,
    .token = std::move(state->token), .current = value {.listing = std::move(*entry),
      .payload = std::move(state->payload),
      .metadata = metadata ? std::move(*metadata) : std::string {}}};
}

// Keep the C++26 checked codec behind the C++23 owning-value interface:
#define SALAD_INDEX_WIRE(Type) \
  template std::string pack<Type>(const Type&); \
  template Type unpack<Type>(std::string_view);

SALAD_INDEX_WIRE(value)
SALAD_INDEX_WIRE(command)
SALAD_INDEX_WIRE(batch)
SALAD_INDEX_WIRE(mutation_state)
SALAD_INDEX_WIRE(generation_record)
SALAD_INDEX_WIRE(receipt)
SALAD_INDEX_WIRE(reply)
SALAD_INDEX_WIRE(data::object_listing_fields)
SALAD_INDEX_WIRE(std::uint64_t)
using wire_totals = std::array<std::uint64_t, 4>;
using wire_fence = std::pair<std::uint64_t, std::uint64_t>;
using wire_completion = std::pair<std::int32_t, reply>;
SALAD_INDEX_WIRE(wire_totals)
SALAD_INDEX_WIRE(wire_fence)
SALAD_INDEX_WIRE(wire_completion)

#undef SALAD_INDEX_WIRE

} // namespace rgw::salad::index
