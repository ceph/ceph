#include "rados_payload.h"
#include "codec/payload.h"
#include "operation/index_batch.h"
#include "rados_io.h"

#include <stdexcept>
#include <utility>

namespace rgw::salad::integration {
namespace {

inline constexpr auto seal_attribute = "salad.payload.v1";

operation::mutation_error write_error(const rados_io::completion completed)
{
  return {.code = completed.status, .kind = !completed.submitted || -EEXIST == completed.status
    ? operation::mutation_failure_kind::not_committed : operation::mutation_failure_kind::indeterminate};
}

ceph::buffer::list seal_for(const payload::reference& body)
{
  const auto bytes = payload::pack(body);
  ceph::buffer::list result;
  result.append(bytes.data(), bytes.size());

  return result;
}

} // anonymous namespace

rados_payload::rados_payload(const librados::IoCtx& pool, std::string payload_namespace)
  : io(rados_io::isolate(pool, payload_namespace))
  , pool_id(io.get_id())
  , ns(std::move(payload_namespace))
{
  if (pool_id < 0 || !payload::has_valid_namespace(ns)) {
    throw std::invalid_argument {"SALAD payload storage needs a dedicated namespace"};
  }
}

bool rados_payload::accepts(const payload::reference& body) const
{
  return payload::has_valid_fields(body) && pool_id == body.pool && ns == body.ns;
}

payload::prepared_body rados_payload::prepare(std::string object, std::string bytes) const
{
  return {pool_id, ns, std::move(object), std::move(bytes)};
}

operation::mutation_result<payload::creation_receipt> rados_payload::create(
  payload::prepared_body body, const payload::preparation admitted, const optional_yield y)
try
 {
  if (!accepts(body.description()) || payload::preparation::fresh != admitted) {
    return std::unexpected(operation::mutation_error {
      -EINVAL, operation::mutation_failure_kind::not_committed});
  }
  const auto bytes = body.bytes();
  ceph::buffer::list data;
  data.append(bytes.data(), bytes.size());
  auto seal = seal_for(body.description());
  librados::ObjectWriteOperation native_operation;
  native_operation.create(true);
  native_operation.write_full(data);
  native_operation.setxattr(seal_attribute, seal);
  const auto completed = rados_io::operate(io, body.description().object, std::move(native_operation), y);
  if (completed.status < 0) {
    return std::unexpected(write_error(completed));
  }
  if (0 == completed.version) {
    return std::unexpected(operation::mutation_error {
      -EIO, operation::mutation_failure_kind::indeterminate});
  }

  return payload::creation_receipt {.body = body.description(), .version = completed.version};
 }
catch (...)
 {
  return std::unexpected(operation::mutation_error {
    -EIO, operation::mutation_failure_kind::indeterminate});
 }

std::expected<std::string, int> rados_payload::read(const payload::reference& body,
  const optional_yield y)
try
 {
  if (!accepts(body)) {
    return std::unexpected(-EINVAL);
  }
  auto seal = seal_for(body);
  ceph::buffer::list data;
  auto status = 0;
  librados::ObjectReadOperation native_operation;
  native_operation.cmpxattr(seal_attribute, LIBRADOS_CMPXATTR_OP_EQ, seal);
  native_operation.read(0, 1 + body.size, &data, &status);
  const auto completed = rados_io::operate(io, body.object, std::move(native_operation), y);
  if (completed.status < 0) {
    return std::unexpected(-ECANCELED == completed.status ? -ESTALE : completed.status);
  }
  if (status < 0) {
    return std::unexpected(status);
  }
  auto result = data.to_str();
  if (result.size() != body.size || index::fingerprint_bytes(result) != body.digest) {
    return std::unexpected(-EIO);
  }

  return result;
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

operation::mutation_result<void> rados_payload::remove(const payload::collection_claim& claimed,
  const optional_yield y)
try
 {
  if (!payload::has_valid_fields(claimed.request) || !accepts(claimed.request.body) ||
      !payload::permits_reclamation(claimed.observed)) {
    return std::unexpected(operation::mutation_error {
      -EAGAIN, operation::mutation_failure_kind::not_committed});
  }
  auto seal = seal_for(claimed.request.body);
  librados::ObjectWriteOperation native_operation;
  native_operation.cmpxattr(seal_attribute, LIBRADOS_CMPXATTR_OP_EQ, seal);
  native_operation.remove();
  const auto completed = rados_io::operate(io, claimed.request.body.object, std::move(native_operation), y);
  if (completed.status < 0 && -ENOENT != completed.status) {
    return std::unexpected(write_error(completed));
  }

  return {};
 }
catch (...)
 {
  return std::unexpected(operation::mutation_error {
    -EIO, operation::mutation_failure_kind::indeterminate});
 }

} // namespace rgw::salad::integration
