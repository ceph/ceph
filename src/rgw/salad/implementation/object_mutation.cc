// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "object_mutation.h"

#include "rgw_bucket_logging.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_rados.h"
#include "salad/attachment/rados/direct_object.h"
#endif

#include <iterator>
#include <utility>

namespace ceph::salad::domain::rgw {

int log_object_mutation(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  native::sal::Object& object, const optional_yield y)
{
  if (!state.bucket_attrs.contains(RGW_ATTR_BUCKET_LOGGING)) { return 0; }
  const auto& attrs = object.get_attrs();
  const auto etag = attrs.find(RGW_ATTR_ETAG);
  return native::bucketlogging::log_record(driver, native::bucketlogging::LoggingType::Journal,
    &object, &state, operation.canonical_name(),
    etag == attrs.end() ? std::string {} : etag->second.to_str(), object.get_size(),
    &operation, y, false, false, false);
}

#ifdef WITH_RADOSGW_RADOS
int log_object_mutation(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  const native::salad::integration::rgw_object_metadata_result& metadata, const optional_yield y)
{
  if (!state.bucket_attrs.contains(RGW_ATTR_BUCKET_LOGGING)) {
    return 0;
  }
  const auto etag = metadata.attrs.find(RGW_ATTR_ETAG);
  const auto log = [&](const rgw_obj_key& object) {
    return native::bucketlogging::log_record(driver, native::bucketlogging::LoggingType::Journal,
      *state.get_bucket_info(), state.bucket_attrs, object, &state, operation.canonical_name(),
      std::end(metadata.attrs) == etag ? std::string {} : etag->second.to_str(),
      metadata.size, &operation, y, false);
  };
  if (state.resolved_object) {
    return log(state.resolved_object->key);
  }
  return log(rgw_obj_key {state.object_key.name, metadata.version_id, state.object_key.ns});
}

int mutate_object_attributes(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  native::salad::integration::rgw_object_metadata_result& metadata,
  std::map<std::string, ceph::buffer::list> attrs,
  std::map<std::string, ceph::buffer::list> removed_attrs, const optional_yield y, const bool log_op)
{
  if (auto *selected = std::get_if<native::salad::direct::object_snapshot>(&metadata.snapshot)) {
    if (!state.penv.salad_rados) { return -EIO; }
    auto snapshot = std::move(*selected);
    metadata.snapshot.emplace<std::monostate>();
    // The selected snapshot and its attributes are consumed by this attempt:
    auto candidate = std::move(metadata.attrs);
    for (const auto& [name, bytes] : removed_attrs) { candidate.erase(name); }
    for (auto& [name, bytes] : attrs) { candidate.insert_or_assign(name, std::move(bytes)); }
    const auto updated = native::salad::attachment::update_direct_metadata(
      *state.penv.salad_rados->get().get_rados_handle(), snapshot.binding, state.trans_id,
      snapshot.name, snapshot.revision, candidate, y);
    const auto status = updated ? updated->status : updated.error().code;
    if (-ECANCELED == status || -ESTALE == status) { return -ERR_OPERATION_ABORTED; }
    if (-ESHUTDOWN == status) { return -ERR_NO_SUCH_BUCKET; }
    if (-EAGAIN == status || -ETIMEDOUT == status) { return -ERR_SERVICE_UNAVAILABLE; }
    if (status < 0) { return status; }
    metadata.attrs = std::move(candidate);
    snapshot.revision = updated->revision;
    metadata.snapshot = std::move(snapshot);
    return 0;
  }
  auto *session = std::get_if<native::salad::integration::rados_object_session>(&metadata.snapshot);
  if (!session) { return -EIO; }
  if (const int ret = log_object_mutation(operation, driver, state, metadata, y); ret < 0) {
    return ret;
  }

  auto updated = std::move(*session).set_attributes(
    operation, metadata.attrs, std::move(attrs), std::move(removed_attrs), y, log_op);
  metadata.snapshot.emplace<std::monostate>();
  if (!updated) {
    return -ESTALE == updated.error() ? -ERR_OPERATION_ABORTED : updated.error();
  }

  metadata.snapshot = std::move(*updated);
  return 0;
}

int mutate_object_attribute(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  native::salad::integration::rgw_object_metadata_result& metadata, std::string name,
  std::optional<ceph::buffer::list> value, const optional_yield y)
{
  std::map<std::string, ceph::buffer::list> attrs;
  std::map<std::string, ceph::buffer::list> removed_attrs;
  if (value) {
    attrs.emplace(std::move(name), std::move(*value));
  }
  if (!value) {
    removed_attrs.emplace(std::move(name), ceph::buffer::list {});
  }
  return mutate_object_attributes(operation, driver, state, metadata,
    std::move(attrs), std::move(removed_attrs), y);
}
#endif

} // namespace ceph::salad::domain::rgw
