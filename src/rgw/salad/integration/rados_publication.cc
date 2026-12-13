#include "rados_publication.h"
#include "cls/rgw/cls_rgw_salad_publication.h"
#include "rados_io.h"
#include "codec/publication.h"
#include "codec/payload.h"
#include "operation/publication_read.h"

#include <map>
#include <set>
#include <stdexcept>
#include <system_error>

namespace rgw::salad::integration {
namespace {

operation::mutation_error uncertain()
{
  return {-EIO, operation::mutation_failure_kind::indeterminate};
}

operation::mutation_error rejected(const int status)
{
  return {status, operation::mutation_failure_kind::not_committed};
}

} // anonymous namespace

rados_publication::rados_publication(const librados::IoCtx& pool, std::string catalog)
  : io(rados_io::isolate(pool, "salad-direct-catalog-v1"))
  , object("catalog/" + catalog)
{
  if (catalog.empty() || 256 < catalog.size() ||
      catalog.find('\0') != std::string::npos) {
    throw std::invalid_argument {"SALAD direct catalog needs a bounded native identity"};
  }
}

operation::mutation_result<std::string> rados_publication::execute(
  const ClsMethod<RdWrTag, cls::rgw::ClassId> method, const std::string_view bytes,
  const optional_yield y)
try
 {
  ceph::buffer::list input;
  input.append(bytes.data(), bytes.size());
  ceph::buffer::list output;
  auto status = 0;
  librados::ObjectWriteOperation write;
  write.exec(method, input, &output, &status);
  const auto completed = rados_io::operate(io, object, std::move(write), y,
    librados::OPERATION_RETURNVEC);
  if (completed.status < 0) {
    return std::unexpected(operation::mutation_error {completed.status, completed.submitted
      ? operation::mutation_failure_kind::indeterminate : operation::mutation_failure_kind::not_committed});
  }
  if (status < 0) { return std::unexpected(rejected(status)); }

  return output.to_str();
 }
catch (...)
 {
  return std::unexpected(uncertain());
 }

operation::mutation_result<void> rados_publication::initialize(
  const publication::descriptor& catalog, const optional_yield y)
{
  if (!publication::has_valid_fields(catalog)) { return std::unexpected(rejected(-EINVAL)); }
  const auto result = execute(publication::initialize_method, publication::pack(catalog), y);
  if (!result) { return std::unexpected(result.error()); }

  return {};
}

operation::mutation_result<publication::erase_reply> rados_publication::erase(
  const publication::prepared_erase& request, const optional_yield y)
try
 {
  const auto result = execute(publication::erase_batch_method,
    publication::pack(request.request()), y);
  if (!result) { return std::unexpected(result.error()); }

  auto reply = publication::unpack<publication::erase_reply>(*result);
  index::require_success(reply.count == request.request().commands.size() ? 0 : -EIO);

  return reply;
 }
catch (...)
 {
  return std::unexpected(uncertain());
 }

operation::mutation_result<void> rados_publication::retire(
  const publication::descriptor& catalog, const optional_yield y)
{
  if (!publication::has_valid_fields(catalog)) { return std::unexpected(rejected(-EINVAL)); }

  return execute(publication::retire_method, publication::pack(catalog), y)
    .transform([](const std::string&) {});
}

operation::mutation_result<publication::reply> rados_publication::apply(
  const publication::prepared& request,
  const std::uint64_t creation_version, const optional_yield y)
try
 {
  const auto encoded = publication::pack_request(request, creation_version);
  const auto result = execute(publication::publish_method, encoded, y);
  if (!result) { return std::unexpected(result.error()); }

  return publication::unpack<publication::reply>(*result);
 }
catch (...)
 {
  return std::unexpected(uncertain());
 }

operation::mutation_result<publication::reply> rados_publication::prepare(
  const publication::prepared& request, const optional_yield y)
try
 {
  if (!request.intent()) { return std::unexpected(rejected(-EINVAL)); }
  const auto result = execute(publication::prepare_method, payload::pack(*request.intent()), y);
  if (!result) { return std::unexpected(result.error()); }

  return publication::unpack<publication::reply>(*result);
 }
catch (...)
 {
  return std::unexpected(uncertain());
 }

operation::mutation_result<publication::reply> rados_publication::publish(
  const publication::prepared& request, const payload::creation_receipt& created, const optional_yield y)
{
  if (!request.intent() || request.intent()->body != created.body || 0 == created.version) {
    return std::unexpected(rejected(-EINVAL));
  }

  return apply(request, created.version, y);
}

operation::mutation_result<publication::reply> rados_publication::update(
  const publication::prepared_metadata& request, const optional_yield y)
try
 {
  const auto result = execute(publication::metadata_method, publication::pack(request.request()), y);
  if (!result) { return std::unexpected(result.error()); }

  return publication::unpack<publication::reply>(*result);
 }
catch (...)
 {
  return std::unexpected(uncertain());
 }

operation::mutation_result<publication::reply> rados_publication::erase(
  const publication::prepared& request, const optional_yield y)
{
  if (request.intent()) { return std::unexpected(rejected(-EINVAL)); }

  return apply(request, 0, y);
}

operation::mutation_result<payload::collection_claim> rados_publication::claim(
  const payload::intent& request, const optional_yield y)
try
 {
  const auto result = execute(publication::claim_method, payload::pack(request), y);
  if (!result) { return std::unexpected(result.error()); }
  const auto reply = publication::unpack<publication::claim_reply>(*result);
  if (reply.status < 0) { return std::unexpected(rejected(reply.status)); }

  return payload::collection_claim {.request = request, .observed = reply.observed};
 }
catch (...)
 {
  return std::unexpected(uncertain());
 }

std::expected<void, int> rados_publication::verify(const publication::descriptor& catalog,
  const optional_yield y)
try
 {
  if (!publication::has_valid_fields(catalog)) {
    return std::unexpected(-EINVAL);
  }
  std::map<std::string, ceph::buffer::list> values;
  auto status = 0;
  librados::ObjectReadOperation read;
  read.omap_get_vals_by_keys({"G"}, &values, &status);
  const auto completed = rados_io::operate(io, object, std::move(read), y);
  if (completed.status < 0 || status < 0) {
    return std::unexpected(completed.status < 0 ? completed.status : status);
  }
  const auto found = values.find("G");
  if (values.end() == found) {
    return std::unexpected(-EIO);
  }
  const auto stored = publication::read_catalog(
    std::string_view {found->second.c_str(), found->second.length()});
  if (stored != catalog) {
    return std::unexpected(-ESTALE);
  }

  return {};
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

std::expected<index::cell, int> rados_publication::read(const std::string_view name,
  const optional_yield y, const publication::descriptor* expected)
try
 {
  if (name.empty() || operation::maximum_index_mutation_name < name.size()) {
    return std::unexpected(-EINVAL);
  }
  const std::array keys {std::string {"G"}, index::cell_key(name),
    index::listing_key(name), index::metadata_key(name)};
  std::map<std::string, ceph::buffer::list> values;
  auto status = 0;
  librados::ObjectReadOperation read;
  read.omap_get_vals_by_keys(std::set<std::string> {keys.begin(), keys.end()}, &values, &status);
  const auto completed = rados_io::operate(io, object, std::move(read), y);
  if (completed.status < 0) { return std::unexpected(completed.status); }
  if (status < 0) { return std::unexpected(status); }
  std::array<std::optional<std::string_view>, 4> rows;
  for (auto i = 0uz; i < keys.size(); ++i) {
    if (const auto found = values.find(keys[i]); values.end() != found) {
      rows[i] = std::string_view {found->second.c_str(), found->second.length()};
    }
  }

  return publication::decode_head(rows, expected);
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }


std::expected<operation::object_listing_page, int> rados_publication::read_page(
  data::object_list_query request, const publication::descriptor& expected, const optional_yield y)
try
 {
  const publication::listing_request selected {expected, std::move(request)};
  const auto encoded = publication::pack(selected);
  ceph::buffer::list input;
  input.append(encoded);
  ceph::buffer::list output;
  auto status = 0;
  librados::ObjectReadOperation read;
  read.exec(publication::list_method, input, &output, &status);
  const auto completed = rados_io::operate(io, object, std::move(read), y);
  index::require_success(completed.status);
  index::require_success(status);
  auto page = publication::unpack<operation::object_listing_page>(output.to_str());
  index::require_success(page.bucket == selected.query.bucket ? 0 : -EIO);

  return page;
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

std::expected<std::array<std::uint64_t, 4>, int> rados_publication::read_statistics(
  const publication::descriptor& expected, const optional_yield y)
try
 {
  std::map<std::string, ceph::buffer::list> rows;
  auto status = 0;
  librados::ObjectReadOperation read;
  read.omap_get_vals_by_keys({"G", "A"}, &rows, &status);
  const auto completed = rados_io::operate(io, object, std::move(read), y);
  index::require_success(completed.status);
  index::require_success(status);
  const auto generation = rows.find("G");
  publication::verify_descriptor(rows.end() == generation ? std::nullopt :
    std::optional<std::string_view> {{generation->second.c_str(), generation->second.length()}}, expected);
  const auto totals = rows.find("A");

  return publication::decode_statistics(rows.end() == totals ? std::nullopt :
    std::optional<std::string_view> {{totals->second.c_str(), totals->second.length()}});
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

} // namespace rgw::salad::integration
