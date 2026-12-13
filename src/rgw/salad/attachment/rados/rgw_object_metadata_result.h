// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/ceph_time.h"
#include "include/buffer.h"
#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_object_read.h"
#include "model/direct_object.h"
#endif

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <variant>

namespace rgw::salad::integration {

using rgw_object_attributes = std::map<std::string, ceph::buffer::list>;

enum struct rgw_object_metadata_status : std::uint8_t {
  found,
  missing,
  delete_marker
};

enum struct rgw_object_metadata_source : std::uint8_t {
  rados,
  foundationdb
};

struct rgw_object_metadata_result final {
  rgw_object_metadata_status status = rgw_object_metadata_status::missing;
  rgw_object_metadata_source source = rgw_object_metadata_source::rados;

  std::string version_id;
  std::uint64_t size = 0;
  ceph::real_time lastmod;
  ceph::real_time conditional_lastmod;

  rgw_object_attributes attrs;
  std::optional<int> multipart_parts_count;
#ifdef WITH_RADOSGW_RADOS
  std::variant<std::monostate, rados_object_session, direct::object_snapshot> snapshot;
#endif

 public:
  constexpr bool found() const noexcept
  {
    return rgw_object_metadata_status::found == status;
  }
};

} // namespace rgw::salad::integration
