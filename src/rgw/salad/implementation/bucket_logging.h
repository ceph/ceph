// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_LOGGING_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_LOGGING_H

#include "domain.h"
#include "include/buffer.h"

#include <cstdint>
#include <map>
#include <string>

struct req_state;

namespace ceph::salad::domain::rgw {

int check_bucket_logging_request(const req_state& state);

// Journal reads emit no Standard record. Preserve enclosing delivery/error
// preparation for other configured operations or an undecodable configuration.
bool needs_bucket_logging_context(
  const std::map<std::string, ceph::buffer::list>& attrs, std::uint32_t op_mask) noexcept;

} // namespace ceph::salad::domain::rgw

#endif
