// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/rados_catalog_authority.h"

#include "keyspace/catalog_authority.h"
#include "operation/catalog_authority_service.h"
#include "operation/metadata_source_cut.h"

#include "cls/lock/cls_lock_client.h"
#include "common/random_string.h"
#include "driver/rados/rgw_tools.h"
#include "include/buffer.h"

#include <ceph-datum.h>

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <variant>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

namespace {

const std::string catalog_authority_namespace = "rgw.salad.catalog-authority";
const std::string catalog_execution_lock = "catalog-execution";
const std::string catalog_execution_tag = "rgw.salad.catalog-execution.v1";

constexpr auto catalog_execution_cookie_bytes = std::size_t {32};

bool catalog_authority_conflict(const int result) noexcept
{
  return -EEXIST == result || -ENOENT == result || -ERANGE == result ||
         -EOVERFLOW == result;
}

auto read_authority_record(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::IoCtx& io,
  const std::string& object)
  -> std::optional<operation::catalog_authority_storage_value>
{
  ceph::buffer::list encoded;
  librados::ObjectReadOperation read_operation;
  read_operation.read(
    0, 1 + operation::maximum_catalog_authority_record_bytes,
    &encoded, nullptr);

  version_t version = 0;
  const auto result = rgw_rados_operate(
    &dpp, io, object, std::move(read_operation), &encoded, y, 0, nullptr,
    &version);

  if (-ENOENT == result) {
    return std::nullopt;
  }

  if (result < 0) {
    throw std::system_error {
      std::error_code {-result, std::generic_category()},
      "read SALad catalog authority"
    };
  }

  if (operation::maximum_catalog_authority_record_bytes < encoded.length()) {
    throw std::invalid_argument {
      "SALad catalog authority record is too large"
    };
  }

  datum::binary_buffer bytes(encoded.length());
  datum::copy(encoded, bytes);

  return operation::catalog_authority_storage_value {
    .bytes = std::move(bytes),
    .object_version = version
  };
}

auto write_authority_record(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  librados::IoCtx& io,
  const std::string& object,
  const std::optional<const std::string&> execution_cookie,
  const std::optional<std::uint64_t> expected_version,
  const operation::validated::catalog_authority& authority)
  -> std::optional<std::uint64_t>
{
  auto bytes = datum::to_bytes(authority.get());

  if (operation::maximum_catalog_authority_record_bytes < std::size(bytes)) {
    throw std::invalid_argument {
      "SALad catalog authority record is too large"
    };
  }

  ceph::buffer::list encoded;
  encoded.append(reinterpret_cast<const char *>(std::data(bytes)),
                 std::size(bytes));

  librados::ObjectWriteOperation write_operation;

  if (expected_version) {
    write_operation.assert_version(*expected_version);
  }

  if (!expected_version) {
    write_operation.create(true);
  }

  if (execution_cookie) {
    rados::cls::lock::assert_locked(
      &write_operation, catalog_execution_lock, ClsLockType::EXCLUSIVE,
      *execution_cookie, catalog_execution_tag);
  }

  write_operation.write_full(encoded);

  version_t version = 0;
  const auto result = rgw_rados_operate(
    &dpp, io, object, std::move(write_operation), y, 0, nullptr, &version);

  if (catalog_authority_conflict(result) &&
      (!execution_cookie || -ENOENT != result)) {
    return std::nullopt;
  }

  if (result < 0) {
    throw std::system_error {
      std::error_code {-result, std::generic_category()},
      "commit SALad catalog authority"
    };
  }

  return version;
}

} // namespace

static_assert(operation::catalog_authority_storage<
              rados_catalog_authority_storage>);
static_assert(!operation::writable_catalog_authority_storage<
              rados_catalog_authority_storage>);
static_assert(operation::writable_catalog_authority_storage<
              rados_catalog_authority_execution>);

rados_catalog_authority_storage::rados_catalog_authority_storage(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  const librados::IoCtx& domain_root,
  const std::string_view zone,
  const data::bucket_identity& bucket)
  : dpp(dpp),
    y(y),
    object(datum::key::key_view(
      key::catalog_authority_control_object_key(zone, bucket)))
{
  if (!domain_root.is_valid() || !operation::valid_metadata_source_component(
        zone, operation::maximum_metadata_source_identity_bytes) ||
      !operation::valid_metadata_source_bucket(bucket)) {
    throw std::invalid_argument {
      "SALad RADOS catalog authority requires a valid identity"
    };
  }

  io.dup(domain_root);
  io.set_namespace(catalog_authority_namespace);
}

auto rados_catalog_authority_storage::read_catalog_authority()
  -> std::optional<operation::catalog_authority_storage_value>
{
  return read_authority_record(dpp, y, io, object);
}

auto rados_catalog_authority_storage::acquire_execution(
  const std::chrono::milliseconds duration)
  -> std::expected<rados_catalog_authority_execution, int>
{
  if (duration <= std::chrono::milliseconds::zero()) {
    return std::unexpected(-EINVAL);
  }

  if (std::chrono::duration_cast<std::chrono::milliseconds>(
        ceph::timespan::max()) < duration) {
    return std::unexpected(-EOVERFLOW);
  }

  const auto observed = operation::observe_catalog_authority(*this);

  if (!observed.enrolled()) {
    const auto initial = operation::validated::catalog_authority::from(
      operation::catalog_authority_record {});

    // A concurrent initializer may win; the lock serializes what follows:
    std::ignore = write_authority_record(
      dpp, y, io, object, std::nullopt, std::nullopt, initial);
  }

  auto cookie = gen_rand_alphanumeric(
    dpp.get_cct(), catalog_execution_cookie_bytes);
  rados::cls::lock::Lock lock {catalog_execution_lock};
  lock.set_cookie(cookie);
  lock.set_tag(catalog_execution_tag);
  lock.set_description("SALad catalog authority execution");
  lock.set_duration(std::chrono::duration_cast<ceph::timespan>(duration));

  librados::ObjectWriteOperation acquire;
  lock.lock_exclusive(&acquire);

  version_t version = 0;
  const auto result = rgw_rados_operate(
    &dpp, io, object, std::move(acquire), y, 0, nullptr, &version);

  if (result < 0) {
    return std::unexpected(result);
  }

  const operation::catalog_execution_epoch execution {version};
  operation::validate_catalog_execution_epoch(execution);

  return rados_catalog_authority_execution {
    dpp, y, io, object, std::move(cookie), execution
  };
}

rados_catalog_authority_execution::rados_catalog_authority_execution(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  const librados::IoCtx& domain_root,
  std::string object,
  std::string cookie,
  const operation::catalog_execution_epoch epoch)
  : dpp(dpp),
    y(y),
    object(std::move(object)),
    cookie(std::move(cookie)),
    epoch(epoch)
{
  io.dup(domain_root);
}

rados_catalog_authority_execution::rados_catalog_authority_execution(
  rados_catalog_authority_execution&& other) noexcept
  : dpp(other.dpp),
    y(other.y),
    io(std::move(other.io)),
    object(std::move(other.object)),
    cookie(std::move(other.cookie)),
    epoch(std::exchange(other.epoch, operation::catalog_execution_epoch {})),
    owns_lock(std::exchange(other.owns_lock, false))
{}

rados_catalog_authority_execution::~rados_catalog_authority_execution()
{
  if (!owns_lock) {
    return;
  }

  librados::ObjectWriteOperation release;
  rados::cls::lock::unlock(&release, catalog_execution_lock, cookie);

  // A failed best-effort unlock remains bounded by the OSD-side expiration:
  std::ignore = io.operate(object, &release);
}

void rados_catalog_authority_execution::require_owned() const
{
  if (!owns_lock) {
    throw std::logic_error {
      "SALad catalog authority execution has been released"
    };
  }
}

auto rados_catalog_authority_execution::read_catalog_authority()
  -> std::optional<operation::catalog_authority_storage_value>
{
  require_owned();

  return read_authority_record(dpp, y, io, object);
}

auto rados_catalog_authority_execution::commit_catalog_authority(
  const std::optional<std::uint64_t> expected_version,
  const operation::validated::catalog_authority& authority)
  -> std::optional<std::uint64_t>
{
  require_owned();

  return write_authority_record(
    dpp, y, io, object, cookie, expected_version, authority);
}

int rados_catalog_authority_execution::release()
{
  if (!owns_lock) {
    return 0;
  }

  librados::ObjectWriteOperation release;
  rados::cls::lock::unlock(&release, catalog_execution_lock, cookie);

  const auto result = rgw_rados_operate(
    &dpp, io, object, std::move(release), y);

  if (0 == result || -ENOENT == result) {
    owns_lock = false;
  }

  return result;
}

auto rados_catalog_binding_for(
  const operation::validated::catalog_authority& authority)
  -> std::expected<rados_catalog_binding, int>
{
  auto binding = operation::catalog_operation_binding_for(authority);

  if (!binding) {
    const auto error = operation::catalog_binding_failure::quarantined ==
                         binding.error() ? -EIO : -EAGAIN;

    return std::unexpected(error);
  }

  if (!operation::names_catalog_store<operation::rados_catalog_store>(
        *binding)) {
    return std::unexpected(-ESTALE);
  }

  return operation::bind_catalog_store<operation::rados_catalog_store>(
    *binding);
}

} // namespace rgw::salad::integration
