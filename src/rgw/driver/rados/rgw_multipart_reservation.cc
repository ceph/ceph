#include "rgw_multipart.h"

#include <cerrno>
#include <new>
#include <utility>

#include "rgw_rados.h"
#include "rgw_tools.h"
#include "cls/version/cls_version_ops.h"

namespace rgw::multipart {

auto reserve_multipart_metadata(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const RGWMPObj& upload, const optional_yield y) noexcept -> std::expected<obj_version, int>
try
{
  if (upload.get_key().empty() || upload.get_upload_id().empty()) {
    return std::unexpected {-EINVAL};
  }
  const auto metadata = multipart_metadata_object(bucket, upload);
  rgw_raw_obj raw;
  if (!rados.obj_to_raw(bucket.placement_rule, metadata, &raw)) {
    return std::unexpected {-EIO};
  }
  rgw_rados_ref reference;
  if (const auto status = rados.get_raw_obj_ref(&dpp, std::move(raw), &reference); status < 0) {
    return std::unexpected {status};
  }
  ::librados::ObjectWriteOperation operation;
  operation.create(true);
  ::ceph::buffer::list marker;
  marker.append(metadata_reservation_value);
  operation.setxattr(metadata_reservation_attribute, marker);
  cls_version_inc_op increment;
  ::ceph::buffer::list input;
  encode(increment, input);
  ::ceph::buffer::list output;
  int method_status = 0;
  operation.exec(::cls::version::method::inc_read, input, &output, &method_status);
  const auto status = ::rgw_rados_operate(
    &dpp, reference.ioctx, reference.obj.oid, std::move(operation), y, librados::OPERATION_RETURNVEC);
  if (status < 0) {
    return std::unexpected {status};
  }
  if (method_status < 0) {
    return std::unexpected {method_status};
  }
  // A reply alone grants nothing: the entire allocation write must acknowledge first.
  cls_version_read_ret reply;
  auto cursor = output.cbegin();
  decode(reply, cursor);
  if (!cursor.end() || !reply.objv.ver || reply.objv.tag.empty()) {
    return std::unexpected {-EIO};
  }
  return std::move(reply.objv);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

} // namespace rgw::multipart
