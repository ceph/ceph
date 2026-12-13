#include "operation/publication.h"
#include "codec/publication.h"
#include "codec/payload.h"
#include "codec/index_mutation.h"

#include <stdexcept>
#include <utility>

namespace rgw::salad::publication {
namespace {

// Stored corruption is an IO failure; request/receipt admission errors remain distinct:
template <typename T>
requires wire_value<T> or payload::wire_value<T> or index::wire_value<T>
T stored(const std::string_view bytes)
try
 {
  index::require_success(index::maximum_value_bytes < bytes.size() ? -EIO : 0);
  if constexpr (wire_value<T>) { return unpack<T>(bytes); }
  if constexpr (payload::wire_value<T>) { return payload::unpack<T>(bytes); }
  if constexpr (index::wire_value<T>) { return index::unpack<T>(bytes); }
 }
catch (...)
 {
  throw std::system_error {EIO, std::generic_category(), "invalid stored SALAD catalog value"};
 }

struct catalog_record final
{
  descriptor catalog;

  bool retired = false;

};

catalog_record inspect_catalog(const std::string_view bytes)
{
  if (is_retired_catalog(bytes)) {
    return {stored<retired_catalog>(bytes).catalog, true};
  }

  return {stored<descriptor>(bytes), false};
}

bool supports(const data::object_listing_fields& listing)
{
  return data::object_category::main == listing.category && listing.content_type.empty() &&
    listing.user_data.empty() && !listing.appendable &&
    data::restore_status::none == listing.restore && !listing.restore_expiry;
}

index::batch make_batch(const std::uint64_t generation, std::string token,
  std::string name, const std::optional<std::uint64_t> revision,
  std::optional<replacement> value)
{
  index::command command {.expected_revision = revision, .name = std::move(name)};
  if (value) {
    index::require_success(value->body.size == value->listing.size ? 0 : -EINVAL);
    command.replacement.emplace(index::value {.listing = std::move(value->listing),
      .payload = payload::pack(value->body), .metadata = std::move(value->metadata)});
  }
  index::batch result {.generation = generation, .token = std::move(token)};
  result.commands.push_back(std::move(command));

  return result;
}

void admit(const descriptor& catalog, const std::uint64_t generation)
{
  index::require_success(has_valid_fields(catalog) ? 0 : -EIO);
  index::require_success(catalog.generation == generation ? 0 : -ESTALE);
}

void check_attempt(const receipt& stored, const index::fingerprint& fingerprint)
{
  index::require_success(has_valid_fields(stored) ? 0 : -EIO);
  index::require_success(stored.fingerprint == fingerprint ? 0 : -EINVAL);
}

void check_ownership(const payload::ownership& observed, const std::optional<receipt>& attempt)
{
  if (!attempt) {
    index::require_success(payload::state::prepared == observed.phase ? 0 : -EIO);
    return;
  }
  if (0 == attempt->status) {
    index::require_success(observed.revision == attempt->revision &&
      payload::state::prepared != observed.phase ? 0 : -EIO);
    return;
  }
  index::require_success(0 == observed.revision &&
    (payload::state::prepared == observed.phase || payload::state::claimed == observed.phase) ? 0 : -EIO);
}

void write_ownership(std::vector<index::write_row>& writes, const payload::intent& intent,
  const payload::ownership& observed)
{
  writes.push_back({ownership_key(intent.body.object), payload::pack(observed)});
}

void write_receipt(std::vector<index::write_row>& writes, const payload::intent& intent,
  const int status, const std::uint64_t revision)
{
  writes.push_back({index::receipt_key(intent.generation, intent.token),
    pack(receipt {.fingerprint = intent.fingerprint, .status = status, .revision = revision})});
}

} // anonymous namespace

prepared::prepared(index::batch request)
  : mutation(std::move(request))
{
  index::require_success(1 == mutation.commands.size() ? 0 : -EINVAL);
  const auto checked = index::prepare(mutation);
  index::require_success(checked ? 0 : checked.error());
  fingerprint = checked->fingerprint;
  metadata = checked->metadata;
  if (const auto& value = mutation.commands.front().replacement) {
    auto reference = payload::unpack<payload::reference>(value->payload);
    index::require_success(reference.size == value->listing.size &&
      reference.size == value->listing.accounted_size && supports(value->listing) ? 0 : -EINVAL);
    body.emplace(payload::intent {.generation = mutation.generation, .token = mutation.token,
      .name = mutation.commands.front().name, .fingerprint = fingerprint,
      .body = std::move(reference)});
  }
}

prepared::prepared(const std::uint64_t generation, std::string token, std::string name,
  const std::optional<std::uint64_t> expected_revision, std::optional<replacement> value)
  : prepared(make_batch(generation, std::move(token), std::move(name), expected_revision,
      std::move(value)))
{}

bool has_valid_fields(const metadata_update& value) noexcept
{
  return 0 != value.generation && 0 != value.expected_revision && !value.token.empty() &&
    value.token.size() <= operation::maximum_index_mutation_token && !value.name.empty() &&
    value.name.size() <= operation::maximum_index_mutation_name && !value.metadata.empty() &&
    value.metadata.size() <= index::maximum_value_bytes;
}

prepared_metadata::prepared_metadata(metadata_update request)
  : mutation(std::move(request))
{
  index::require_success(has_valid_fields(mutation) ? 0 : -EINVAL);
  // The distinct request frame binds the complete authorized snapshot and CAS revision:
  request_hash = index::fingerprint_bytes(pack(mutation));
  metadata_hash = index::metadata_fingerprint(mutation.metadata);
}

std::array<std::string, 3> read_keys(const prepared_metadata& request)
{
  const auto& update = request.request();
  return {std::string {index::generation_key}, index::receipt_key(update.generation, update.token),
    index::cell_key(update.name)};
}

auto plan(const prepared_metadata& request,
  const std::span<const std::optional<std::string_view>, 3> rows) -> std::expected<transaction, int>
try
 {
  const auto& update = request.request();
  index::require_success(rows[0] ? 0 : -ENOENT);
  const auto catalog = read_catalog(*rows[0]);
  admit(catalog, update.generation);
  transaction result;
  if (rows[1]) {
    const auto attempt = stored<receipt>(*rows[1]);
    check_attempt(attempt, request.fingerprint());
    result.result = {.status = attempt.status, .revision = attempt.revision, .replayed = true};
    return result;
  }
  auto current = rows[2] ? stored<index::mutation_state>(*rows[2]) : index::mutation_state {};
  index::require_success(current.generation == update.generation && current.token == update.token
    ? -EIO : 0);
  const auto step = operation::plan_index_mutation(catalog.generation, index::view_of(current),
    {.generation = update.generation, .expected_revision = update.expected_revision,
      .name = update.name, .present = current.present, .size = current.size,
      .accounted_size = current.accounted_size});
  if (!step) {
    const auto status = index::errno_for(step.error());
    index::require_success(-ECANCELED == status || -EOVERFLOW == status ? 0 : status);
    result.result.status = status;
  }
  if (step && !current.present) { result.result.status = -ECANCELED; }
  if (step && current.present) {
    const auto body = stored<payload::reference>(current.payload);
    index::require_success(accepts(catalog, body) && body.size == current.size &&
      current.size == current.accounted_size && current.generation == update.generation &&
      !current.token.empty() &&
      current.metadata_size <= index::maximum_value_bytes &&
      (0 != current.metadata_size || current.metadata_fingerprint == index::fingerprint {}) ? 0 : -EIO);
    result.controls.reserve(3);
    current.revision = step->revision;
    current.token = update.token;
    current.metadata_size = update.metadata.size();
    current.metadata_fingerprint = request.metadata_fingerprint();
    result.result.revision = current.revision;
    result.controls.push_back({index::cell_key(update.name), index::pack(current)});
    result.controls.push_back({index::metadata_key(update.name), std::string_view {update.metadata}});
  }
  result.controls.push_back({index::receipt_key(update.generation, update.token),
    pack(receipt {.fingerprint = request.fingerprint(), .status = result.result.status,
      .revision = result.result.revision})});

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

descriptor read_catalog(const std::string_view bytes)
{
  const auto observed = inspect_catalog(bytes);
  index::require_success(observed.retired ? -ESHUTDOWN : 0);

  return observed.catalog;
}

auto retire(const std::optional<std::string_view> bytes, const descriptor& expected,
  const bool empty) -> std::expected<std::optional<std::string>, int>
try
 {
  index::require_success(has_valid_fields(expected) ? 0 : -EINVAL);
  index::require_success(bytes ? 0 : -ENOENT);
  const auto observed = inspect_catalog(*bytes);
  index::require_success(observed.catalog == expected ? 0 : -ESTALE);
  if (observed.retired) { return std::optional<std::string> {}; }
  if (!empty) { return std::unexpected(-ENOTEMPTY); }

  return std::optional {pack(retired_catalog {expected})};
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

bool has_valid_fields(const descriptor& value) noexcept
{
  return 0 != value.generation && 0 <= value.pool && payload::has_valid_namespace(value.ns);
}

bool has_valid_fields(const receipt& value) noexcept
{
  return (0 == value.status && 0 != value.revision) ||
    ((-ECANCELED == value.status || -EOVERFLOW == value.status || -ESHUTDOWN == value.status) &&
      0 == value.revision);
}

std::string intent_key(const std::string_view object) { return index::named_key('I', object); }
std::string ownership_key(const std::string_view object) { return index::named_key('P', object); }

std::array<std::string, 5> read_keys(const prepared& request)
{
  const auto& batch = request.request();
  return {std::string {index::generation_key}, index::receipt_key(batch.generation, batch.token),
    index::cell_key(batch.commands.front().name),
    request.intent() ? intent_key(request.intent()->body.object) : std::string {},
    request.intent() ? ownership_key(request.intent()->body.object) : std::string {}};
}

std::array<std::string, 5> claim_keys(const payload::intent& request)
{
  return {std::string {index::generation_key}, index::receipt_key(request.generation, request.token),
    index::cell_key(request.name), intent_key(request.body.object), ownership_key(request.body.object)};
}

std::array<std::string, 5> prepare_keys(const payload::intent& request)
{
  auto keys = claim_keys(request);
  keys[2].clear();
  return keys;
}

observation decode_preparation(const payload::intent& request,
  const std::array<std::optional<std::string_view>, 5>& rows)
{
  index::require_success(rows[0] ? 0 : -ENOENT);
  observation result {.catalog = read_catalog(*rows[0])};
  admit(result.catalog, request.generation);
  if (rows[1]) {
    result.attempt = stored<receipt>(*rows[1]);
    check_attempt(*result.attempt, request.fingerprint);
    return result;
  }
  if (rows[3]) { result.intent = stored<payload::intent>(*rows[3]); }
  if (rows[4]) { result.ownership = stored<payload::ownership>(*rows[4]); }

  return result;
}

auto prepare(const payload::intent& request, const observation& observed)
  -> std::expected<transaction, int>
try
 {
  index::require_success(observed.retired ? -ESHUTDOWN : 0);
  admit(observed.catalog, request.generation);
  index::require_success(accepts(observed.catalog, request.body) ? 0 : -EINVAL);
  transaction result;
  if (observed.attempt) {
    check_attempt(*observed.attempt, request.fingerprint);
    result.result = {.status = observed.attempt->status, .revision = observed.attempt->revision,
      .replayed = true};
    return result;
  }
  const auto admission = payload::prepare(request.generation, request,
    observed.intent, observed.ownership);
  index::require_success(admission ? 0 : admission.error());
  if (observed.ownership) { check_ownership(*observed.ownership, {}); }
  result.result.fresh = payload::preparation::fresh == *admission;
  if (result.result.fresh) {
    result.controls.push_back({intent_key(request.body.object), payload::pack(request)});
    write_ownership(result.controls, request, {});
  }

  return result;
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (const std::exception&)
 {
  return std::unexpected(-EIO);
 }

observation decode_claim(const payload::intent& request,
  const std::array<std::optional<std::string_view>, 5>& rows)
{
  index::require_success(rows[0] ? 0 : -ENOENT);
  const auto catalog = inspect_catalog(*rows[0]);
  observation result {.catalog = catalog.catalog, .retired = catalog.retired};
  admit(result.catalog, request.generation);
  if (rows[1]) {
    result.attempt = stored<receipt>(*rows[1]);
    check_attempt(*result.attempt, request.fingerprint);
  }
  if (rows[2]) { result.current = stored<index::mutation_state>(*rows[2]); }
  if (rows[3]) { result.intent = stored<payload::intent>(*rows[3]); }
  if (rows[4]) { result.ownership = stored<payload::ownership>(*rows[4]); }

  return result;
}

index::cell decode_head(const std::span<const std::optional<std::string_view>, 4> rows,
  const descriptor* expected)
{
  index::require_success(rows[0] ? 0 : -ENOENT);
  for (const auto& row : rows) {
    index::require_success(row && index::maximum_value_bytes < row->size() ? -EIO : 0);
  }
  const auto catalog = read_catalog(*rows[0]);
  if (expected) {
    index::require_success(has_valid_fields(*expected) ? 0 : -EINVAL);
    index::require_success(catalog == *expected ? 0 : -ESTALE);
  }
  auto result = index::join_head(
    rows[1] ? std::optional {stored<index::mutation_state>(*rows[1])} : std::nullopt,
    rows[2] ? std::optional {stored<data::object_listing_fields>(*rows[2])} : std::nullopt,
    rows[3] ? std::optional {std::string {*rows[3]}} : std::nullopt);
  index::require_success(result.generation <= catalog.generation ? 0 : -EIO);
  if (result.current) {
    const auto body = stored<payload::reference>(result.current->payload);
    index::require_success(accepts(catalog, body) && body.size == result.current->listing.size &&
      body.size == result.current->listing.accounted_size && supports(result.current->listing) ? 0 : -EIO);
  }

  return result;
}

observation decode_observation(const prepared& request,
  const std::uint64_t creation_version, const std::array<std::optional<std::string_view>, 5>& rows)
{
  index::require_success(rows[0] ? 0 : -ENOENT);
  const auto catalog = inspect_catalog(*rows[0]);
  observation result {.catalog = catalog.catalog, .retired = catalog.retired};
  admit(result.catalog, request.request().generation);
  if (rows[1]) {
    result.attempt = stored<receipt>(*rows[1]);
    check_attempt(*result.attempt, request.image().fingerprint);
    // A successful historical result requires neither current C nor obsolete I/P:
    if (0 == result.attempt->status || 0 == creation_version) {
      return result;
    }
  }
  if (!result.attempt && rows[2]) {
    result.current = stored<index::mutation_state>(*rows[2]);
  }
  if (request.intent()) {
    if (rows[3]) { result.intent = stored<payload::intent>(*rows[3]); }
    if (rows[4]) { result.ownership = stored<payload::ownership>(*rows[4]); }
  }

  return result;
}

auto plan(const prepared& request, const std::uint64_t creation_version,
  const observation& observed) -> std::expected<transaction, int>
try
 {
  const auto& batch = request.request();
  index::require_success(observed.retired && (!request.intent() || 0 == creation_version)
    ? -ESHUTDOWN : 0);
  admit(observed.catalog, batch.generation);
  index::require_success(request.intent() || 0 == creation_version ? 0 : -EINVAL);
  transaction result;
  std::optional<payload::ownership> drained;
  if (observed.attempt) {
    check_attempt(*observed.attempt, request.image().fingerprint);
    result.result = {.status = observed.attempt->status, .revision = observed.attempt->revision,
      .replayed = true};
    if (0 == observed.attempt->status || 0 == creation_version) {
      return result;
    }
  }
  if (request.intent()) {
    const auto& intent = *request.intent();
    index::require_success(accepts(observed.catalog, intent.body) ? 0 : -EINVAL);
    const auto admission = payload::prepare(batch.generation, intent,
      observed.intent, observed.ownership);
    index::require_success(admission ? 0 : admission.error());
    // A publication cannot fabricate a previously absent preparation:
    index::require_success(payload::preparation::existing == *admission ? 0 : -ENOENT);
    check_ownership(*observed.ownership, observed.attempt);
    const auto finished = payload::finish_creation(intent, *observed.ownership,
      {.body = intent.body, .version = creation_version});
    index::require_success(finished ? 0 : finished.error());
    drained = *finished;
    if (observed.attempt) {
      if (*drained != *observed.ownership) { write_ownership(result.controls, intent, *drained); }
      return result;
    }
    if (observed.retired) {
      const auto claimed = payload::claim(*drained, false);
      index::require_success(claimed ? 0 : claimed.error());
      result.result.status = -ESHUTDOWN;
      write_ownership(result.controls, intent, *claimed);
      write_receipt(result.controls, intent, -ESHUTDOWN, 0);
      return result;
    }
  }
  auto image = request.image();
  auto objects = index::plan({.generation = observed.catalog.generation,
    .cells = {observed.current}}, image);
  if (!objects) {
    if (-ECANCELED != objects.error() && -EOVERFLOW != objects.error()) {
      return std::unexpected(objects.error());
    }
    result.result.status = objects.error();
  }
  if (objects) {
    if (observed.current.present) {
      const auto previous = stored<payload::reference>(observed.current.payload);
      index::require_success(accepts(observed.catalog, previous) &&
        (!request.intent() || !payload::same_location(previous, request.intent()->body)) ? 0 : -EIO);
      // Collection retires ownership only after C proves this body unreachable:
    }
    result.result.revision = objects->commands.front().revision;
    if (request.intent()) {
      const auto live = payload::publish(*drained, result.result.revision);
      index::require_success(live ? 0 : live.error());
      write_ownership(result.controls, *request.intent(), *live);
    }
    result.objects = std::move(*objects);
  }
  if (!objects && request.intent()) {
    write_ownership(result.controls, *request.intent(), *drained);
  }
  result.controls.push_back({index::receipt_key(batch.generation, batch.token),
    pack(receipt {.fingerprint = image.fingerprint, .status = result.result.status,
      .revision = result.result.revision})});

  return result;
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (const std::exception&)
 {
  return std::unexpected(-EIO);
 }

auto claim(const payload::intent& request, const observation& observed)
  -> std::expected<collection, int>
try
 {
  admit(observed.catalog, request.generation);
  index::require_success(accepts(observed.catalog, request.body) ? 0 : -EINVAL);
  const auto admission = payload::prepare(request.generation, request,
    observed.intent, observed.ownership);
  index::require_success(admission ? 0 : admission.error());
  index::require_success(payload::preparation::existing == *admission ? 0 : -ENOENT);
  if (observed.attempt) {
    check_attempt(*observed.attempt, request.fingerprint);
  }
  check_ownership(*observed.ownership, observed.attempt);
  const auto referenced = observed.current.present && payload::same_location(request.body,
    stored<payload::reference>(observed.current.payload));
  index::require_success((0 == observed.current.revision
      ? 0 == observed.current.generation && !observed.current.present
      : 0 != observed.current.generation && observed.current.generation <= request.generation)
    && (observed.current.present || (observed.current.payload.empty() &&
      0 == observed.current.size && 0 == observed.current.accounted_size &&
      0 == observed.current.metadata_size && observed.current.metadata_fingerprint == index::fingerprint {}))
    ? 0 : -EIO);
  auto ownership = *observed.ownership;
  if (!referenced && payload::state::live == ownership.phase) {
    const auto retired = payload::retire_published(ownership.revision);
    index::require_success(retired ? 0 : retired.error());
    ownership = *retired;
  }
  const auto claimed = payload::claim(ownership, referenced);
  index::require_success(claimed ? 0 : claimed.error());
  collection result {.result = {.observed = *claimed}};
  write_ownership(result.controls, request, *claimed);
  if (!observed.attempt) {
    write_receipt(result.controls, request, -ECANCELED, 0);
  }

  return result;
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (const std::exception&)
 {
  return std::unexpected(-EIO);
 }

auto puts(const prepared& request, const transaction& planned) -> std::generator<index::write_row>
{
  if (planned.objects) {
    const auto image = request.image();
    for (auto&& row : index::object_puts(image, *planned.objects)) {
      co_yield std::move(row);
    }
  }
  for (const auto& row : planned.controls) {
    co_yield index::write_row {row.key, row.bytes()};
  }
}

} // namespace rgw::salad::publication
