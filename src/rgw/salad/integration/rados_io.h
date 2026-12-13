#ifndef CEPH_RGW_SALAD_INTEGRATION_RADOS_IO_H
 #define CEPH_RGW_SALAD_INTEGRATION_RADOS_IO_H

#include "common/async/yield_context.h"
#include "include/rados/librados.hpp"
#include "librados/librados_asio.h"

#include <concepts>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <vector>

namespace rgw::salad::integration::rados_io {

inline librados::IoCtx isolate(const librados::IoCtx& pool, const std::string& ns)
{
  if (!pool.is_valid()) { throw std::invalid_argument {"SALAD storage needs a valid native pool"}; }
  librados::IoCtx result;
  result.dup(pool);
  result.set_namespace(ns);
  result.locator_set_key({});
  result.snap_set_read(CEPH_NOSNAP);
  std::vector<librados::snap_t> snapshots;
  const auto status = result.selfmanaged_snap_set_write_ctx(0, snapshots);
  if (status < 0) { throw std::system_error {-status, std::generic_category()}; }

  return result;
}

struct completion final
{
  int status;

  std::uint64_t version;

  bool submitted;
};

template <typename Operation>
requires std::same_as<Operation, librados::ObjectReadOperation> or
  std::same_as<Operation, librados::ObjectWriteOperation>
completion operate(librados::IoCtx& io, const std::string& object,
  Operation operation, const optional_yield y, const int flags = 0)
{
  if (y) {
    auto& yield = y.get_yield_context();
    boost::system::error_code error;
    if constexpr (std::same_as<Operation, librados::ObjectReadOperation>) {
      const auto [version, output] = librados::async_operate(
        yield.get_executor(), io, object, std::move(operation), flags, nullptr, yield[error]);
      return {-error.value(), version, true};
    }
    if constexpr (std::same_as<Operation, librados::ObjectWriteOperation>) {
      const auto version = librados::async_operate(
        yield.get_executor(), io, object, std::move(operation), flags, nullptr, yield[error]);
      return {-error.value(), version, true};
    }
  }
  using owner = std::unique_ptr<librados::AioCompletion,
    decltype([](librados::AioCompletion *value) { value->release(); })>;
  owner completed {librados::Rados::aio_create_completion()};
  const auto submitted = [&] {
    if constexpr (std::same_as<Operation, librados::ObjectReadOperation>) {
      return io.aio_operate(object, completed.get(), &operation, flags, nullptr);
    }
    if constexpr (std::same_as<Operation, librados::ObjectWriteOperation>) {
      return io.aio_operate(object, completed.get(), &operation, flags);
    }
  }();
  if (submitted < 0) {
    return {submitted, 0, false};
  }
  completed->wait_for_complete();

  return {completed->get_return_value(), completed->get_version64(), true};
}

} // namespace rgw::salad::integration::rados_io

#endif // CEPH_RGW_SALAD_INTEGRATION_RADOS_IO_H
