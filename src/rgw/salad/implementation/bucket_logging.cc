// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "bucket_logging.h"

#include "common/dout_fmt.h"
#include "rgw_bucket_logging.h"
#include "rgw_common.h"

#include <cerrno>

namespace ceph::salad::domain::rgw {

bool needs_bucket_logging_context(
  const std::map<std::string, ceph::buffer::list>& attrs, const std::uint32_t op_mask) noexcept
{
  const auto attribute = attrs.find(RGW_ATTR_BUCKET_LOGGING);
  if (attrs.end() == attribute) {
    return false;
  }
  if (RGW_OP_TYPE_READ != op_mask) {
    return true;
  }

  try {
    native::bucketlogging::configuration configuration;
    auto position = attribute->second.cbegin();
    configuration.decode(position);
    return native::bucketlogging::LoggingType::Journal != configuration.logging_type;
  } catch (...) {
    // Classification failure preserves the existing enclosing error path.
    return true;
  }
}

int check_bucket_logging_request(const req_state& state)
{
  bool exists;
  const auto& value = state.info.args.get("logging", &exists);
  if (!exists) {
    ldpp_dout_fmt(&state, 1, "missing required parameter 'logging'");
    return -EINVAL;
  }
  if (!value.empty()) {
    ldpp_dout_fmt(&state, 1, "parameter 'logging' must not have a value");
    return -EINVAL;
  }
  if (state.bucket_name.empty()) {
    ldpp_dout_fmt(&state, 1, "logging request must be on a bucket");
    return -EINVAL;
  }

  return 0;
}

} // namespace ceph::salad::domain::rgw
