#include "direct_object.h"
#include "operation/direct_bucket.h"
#include "salad/integration/rados_payload.h"
#include "salad/integration/rados_publication.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/integration/libfdb_async.h"
#include "salad/integration/libfdb_database.h"
#include "salad/integration/libfdb_publication.h"
#endif

#include <chrono>
#include <exception>
#include <functional>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

namespace rgw::salad::attachment {
namespace {

namespace op = operation;

op::mutation_error rejected(const int code)
{
  return {code, op::mutation_failure_kind::not_committed};
}

auto prepare_mutation(const std::uint64_t generation, std::string token, std::string name,
  const std::optional<std::uint64_t> revision, std::optional<publication::replacement> value)
  -> std::expected<publication::prepared, int>
try
 {
  return publication::prepared {generation, std::move(token), std::move(name), revision,
    std::move(value)};
 }
catch (const std::system_error& error)
 {
  return std::unexpected(-error.code().value());
 }

int check_binding(librados::Rados& cluster, const direct::bucket_binding& binding)
{
  if (!direct::has_valid_fields(binding)) {
    return -EINVAL;
  }
  std::string fsid;
  const auto status = cluster.cluster_fsid(&fsid);

  return status < 0 ? status : fsid == binding.cluster_fsid ? 0 : -ESTALE;
}

struct rados_catalog final
{
  integration::rados_publication& native;
  optional_yield y;

  auto read(std::string name, const publication::descriptor& expected)
    -> op::mutation_result<index::cell>
  {
    return native.read(name, y, &expected).transform_error(rejected);
  }

  auto read_page(data::object_list_query request, const publication::descriptor& expected)
  { return native.read_page(std::move(request), expected, y).transform_error(rejected); }

  auto read_statistics(const publication::descriptor& expected)
  { return native.read_statistics(expected, y).transform_error(rejected); }

  auto retire(const publication::descriptor& expected)
  { return native.retire(expected, y); }

  auto prepare(const publication::prepared& request)
  { return native.prepare(request, y); }

  auto publish(const publication::prepared& request, const payload::creation_receipt& receipt)
  { return native.publish(request, receipt, y); }

  auto update(const publication::prepared_metadata& request)
  { return native.update(request, y); }

  auto erase(const publication::prepared& request)
  { return native.erase(request, y); }

  auto erase(const publication::prepared_erase& request)
  { return native.erase(request, y); }
};

#ifdef WITH_RADOSGW_FDB
template <typename T>
auto complete(stdexec::task<T> task, const optional_yield y) -> op::mutation_result<T>
try
 {
  return integration::libfdb_async_detail::wait_task(std::move(task), y);
 }
catch (const integration::libfdb_failure::error& error)
 {
  const auto& status = error.details().status;
  const auto known = !status.has_unknown_commit() && !status.may_commit_later() &&
    (ceph::libfdb::commit_status::not_submitted == status.commit ||
      ceph::libfdb::commit_status::not_committed == status.commit);

  return std::unexpected(op::mutation_error {integration::libfdb_failure::errno_for(
    std::current_exception()), known ? op::mutation_failure_kind::not_committed :
      op::mutation_failure_kind::indeterminate});
 }
catch (...)
 {
  return std::unexpected(op::mutation_error {integration::libfdb_failure::errno_for(
    std::current_exception()), op::mutation_failure_kind::indeterminate});
 }

struct fdb_catalog final
{
  integration::libfdb_publication& native;
  optional_yield y;

  auto read(std::string name, const publication::descriptor& expected)
  { return complete(native.read(std::move(name), &expected), y); }

  auto read_page(data::object_list_query request, const publication::descriptor& expected)
  { return complete(native.read_page(std::move(request), expected), y); }

  auto read_statistics(const publication::descriptor& expected)
  { return complete(native.read_statistics(expected), y); }

  auto retire(const publication::descriptor& expected)
  { return complete(native.retire(expected), y).transform([](const int) {}); }

  auto prepare(const publication::prepared& request)
  { return complete(native.prepare(request), y); }

  auto publish(const publication::prepared& request, const payload::creation_receipt& receipt)
  { return complete(native.publish(request, receipt), y); }

  auto update(const publication::prepared_metadata& request)
  { return complete(native.update(request), y); }

  auto erase(const publication::prepared& request)
  { return complete(native.erase(request), y); }

  auto erase(const publication::prepared_erase& request)
  { return complete(native.erase(request), y); }
};
#endif

// The callback and provider stay on this stack until native completion
template <typename Fn>
auto with_catalog(librados::Rados& cluster, const direct::bucket_binding& binding,
  const optional_yield y, Fn&& fn) -> std::invoke_result_t<Fn&, rados_catalog&>
{
  const auto valid = check_binding(cluster, binding);
  if (valid < 0) {
    return std::unexpected(rejected(valid));
  }
  // Validation already checked the canonical identity against this namespace
  const auto identity = std::string_view {binding.storage.ns}.substr(payload::namespace_prefix.size());
  if (direct::catalog_backend::rados == binding.backend) {
    librados::IoCtx metadata;
    const auto status = cluster.ioctx_create2(binding.metadata_pool, metadata);
    if (status < 0) {
      return std::unexpected(rejected(status));
    }
    integration::rados_publication native {metadata, std::string {identity}};
    rados_catalog catalog {native, y};

    return fn(catalog);
  }
#ifdef WITH_RADOSGW_FDB
  auto database = integration::fdb_metadata_database();
  if (!database) {
    return std::unexpected(rejected(-EAGAIN));
  }
  integration::libfdb_publication native {std::move(database), std::string {identity},
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}}};
  fdb_catalog catalog {native, y};

  return fn(catalog);
#endif
  return std::unexpected(rejected(-ENOTSUP));
}

} // anonymous namespace

auto read_direct_object(librados::Rados& cluster, const direct::bucket_binding& binding,
  std::string name, const optional_yield y) -> std::expected<integration::direct_object_head, int>
try
 {
  auto head = with_catalog(cluster, binding, y, [&](auto& catalog) {
    return catalog.read(std::move(name), binding.storage);
  });
  if (!head) {
    return std::unexpected(head.error().code);
  }

  return integration::decode_direct_object(std::move(*head));
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto read_direct_body(librados::Rados& cluster, const direct::bucket_binding& binding,
  const payload::reference& body, const optional_yield y) -> std::expected<std::string, int>
try
 {
  const auto valid = check_binding(cluster, binding);
  if (valid < 0) {
    return std::unexpected(valid);
  }
  if (binding.storage.pool != body.pool || binding.storage.ns != body.ns) {
    return std::unexpected(-ESTALE);
  }
  librados::IoCtx physical;
  const auto status = cluster.ioctx_create2(binding.storage.pool, physical);
  if (status < 0) {
    return std::unexpected(status);
  }
  integration::rados_payload payload {physical, binding.storage.ns};

  return payload.read(body, y);
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto put_direct_object(librados::Rados& cluster, const direct::bucket_binding& binding,
  direct_object_put request, const optional_yield y,
  std::optional<payload::creation_receipt> completed)
  -> std::expected<publication::reply, direct_object_put_failure>
try
 {
  auto metadata = integration::encode_direct_object_attrs(request.attrs);
  if (!metadata) {
    return std::unexpected(direct_object_put_failure {rejected(metadata.error()), std::move(completed)});
  }
  payload::prepared_body bytes {binding.storage.pool, binding.storage.ns,
    "body/" + request.token, std::move(request.bytes)};
  if (completed && (0 == completed->version || completed->body != bytes.description())) {
    return std::unexpected(direct_object_put_failure {rejected(-EINVAL), std::move(completed)});
  }
  const auto mutation = prepare_mutation(binding.storage.generation, std::move(request.token),
    std::move(request.name), request.expected_revision, publication::replacement {
      .listing = std::move(request.listing), .body = bytes.description(),
      .metadata = std::move(*metadata)});
  if (!mutation) {
    return std::unexpected(direct_object_put_failure {rejected(mutation.error()), std::move(completed)});
  }
  request.attrs.clear();

  return with_catalog(cluster, binding, y, [&](auto& catalog)
    -> op::mutation_result<publication::reply> {
    if (completed) { return catalog.publish(*mutation, *completed); }

    // Resolve physical placement before admitting a creator, without writing body bytes:
    librados::IoCtx physical;
    const auto status = cluster.ioctx_create2(binding.storage.pool, physical);
    if (status < 0) {
      return std::unexpected(rejected(status));
    }
    auto admitted = catalog.prepare(*mutation);
    if (!admitted || admitted->replayed || admitted->status < 0) {
      return admitted;
    }
    if (!admitted->fresh) {
      return std::unexpected(op::mutation_error {
        -EINPROGRESS, op::mutation_failure_kind::indeterminate});
    }
    integration::rados_payload payload {physical, binding.storage.ns};
    auto created = payload.create(std::move(bytes), payload::preparation::fresh, y);
    if (!created) {
      return std::unexpected(created.error());
    }
    completed = std::move(*created);

    return catalog.publish(*mutation, *completed);
  }).transform_error([&](const op::mutation_error error) {
    return direct_object_put_failure {error, std::move(completed)};
  });
 }
catch (const std::invalid_argument&)
 {
  return std::unexpected(direct_object_put_failure {
    {-EINVAL, completed ? op::mutation_failure_kind::indeterminate :
      op::mutation_failure_kind::not_committed}, std::move(completed)});
 }
catch (...)
 {
  return std::unexpected(direct_object_put_failure {
    {-EIO, op::mutation_failure_kind::indeterminate}, std::move(completed)});
 }

auto update_direct_metadata(librados::Rados& cluster, const direct::bucket_binding& binding,
  std::string token, std::string name, const std::uint64_t expected_revision,
  const std::map<std::string, ceph::buffer::list>& attrs, const optional_yield y)
  -> op::mutation_result<publication::reply>
try
 {
  auto metadata = integration::encode_direct_object_attrs(attrs);
  if (!metadata) { return std::unexpected(rejected(metadata.error())); }
  const publication::prepared_metadata request {{binding.storage.generation, std::move(token),
    std::move(name), expected_revision, std::move(*metadata)}};

  return with_catalog(cluster, binding, y, [&](auto& catalog) { return catalog.update(request); });
 }
catch (const std::system_error& error)
 {
  return std::unexpected(rejected(-error.code().value()));
 }
catch (...)
 {
  return std::unexpected(rejected(-EIO));
 }

auto erase_direct_object(librados::Rados& cluster, const direct::bucket_binding& binding,
  std::string token, std::string name, const std::uint64_t expected_revision,
  const optional_yield y) -> op::mutation_result<publication::reply>
try
 {
  const auto mutation = prepare_mutation(binding.storage.generation, std::move(token),
    std::move(name), expected_revision, std::nullopt);
  if (!mutation) {
    return std::unexpected(rejected(mutation.error()));
  }

  return with_catalog(cluster, binding, y, [&](auto& catalog) {
    return catalog.erase(*mutation);
  });
 }
catch (...)
 {
  return std::unexpected(op::mutation_error {-EIO, op::mutation_failure_kind::indeterminate});
 }


auto erase_direct_objects(librados::Rados& cluster, const direct::bucket_binding& binding,
  publication::erase_batch request, const optional_yield y)
  -> op::mutation_result<publication::erase_reply>
try
 {
  if (request.generation != binding.storage.generation) {
    return std::unexpected(rejected(-ESTALE));
  }
  const publication::prepared_erase prepared {std::move(request)};

  return with_catalog(cluster, binding, y, [&](auto& catalog) { return catalog.erase(prepared); });
 }
catch (const std::system_error& error)
 {
  return std::unexpected(rejected(-error.code().value()));
 }
catch (...)
 {
  return std::unexpected(op::mutation_error {-EIO, op::mutation_failure_kind::indeterminate});
 }


auto list_direct_objects(librados::Rados& cluster, const direct::bucket_binding& binding,
  data::object_list_query request, const optional_yield y)
  -> std::expected<op::object_listing_page, int>
try
 {
  if (request.bucket != binding.bucket) { return std::unexpected(-ESTALE); }

  return with_catalog(cluster, binding, y, [&](auto& catalog) {
    return catalog.read_page(std::move(request), binding.storage);
  }).transform_error([](const op::mutation_error error) { return error.code; });
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto read_direct_statistics(librados::Rados& cluster, const direct::bucket_binding& binding,
  const optional_yield y) -> std::expected<std::array<std::uint64_t, 4>, int>
try
 {
  return with_catalog(cluster, binding, y, [&](auto& catalog) {
    return catalog.read_statistics(binding.storage);
  }).transform_error([](const op::mutation_error error) { return error.code; });
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto retire_direct_catalog(librados::Rados& cluster, const direct::bucket_binding& binding,
  const optional_yield y) -> op::mutation_result<void>
try
 {
  return with_catalog(cluster, binding, y, [&](auto& catalog) {
    return catalog.retire(binding.storage);
  });
 }
catch (...)
 {
  return std::unexpected(op::mutation_error {-EIO, op::mutation_failure_kind::indeterminate});
 }

} // namespace rgw::salad::attachment
