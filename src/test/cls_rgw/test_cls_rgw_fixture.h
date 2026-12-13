// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_ops.h"

#include "gtest/gtest.h"
#include "include/common_fwd.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"

#include <cstdio>
#include <string>
#include <cstdint>
#include <iterator>
#include <optional>

// Provides the replicated and EC pool fixture shared by the CLS tests:
class TestClsRgw : public ceph::test::ClsTestFixture {
  // Inherits: rados, ioctx, pool_name, pool_type, SetUp(), TearDown().
};

inline std::string str_int(std::string value, const int number)
{
  char buffer[32];
  std::snprintf(buffer, sizeof(buffer), "-%d", number);
  value.append(buffer);

  return value;
}

inline int read_header(librados::IoCtx& ioctx, const std::string& oid,
                       rgw_bucket_dir_header& header)
{
  bufferlist encoded;
  librados::ObjectReadOperation operation;
  operation.omap_get_header(&encoded, nullptr);
  const auto result = ioctx.operate(oid, &operation, nullptr);

  if (result < 0) {
    return result;
  }

  auto cursor = std::cbegin(encoded);
  decode(header, cursor);

  return result;
}

inline void test_stats(librados::IoCtx& ioctx, const std::string& oid,
                       const RGWObjCategory category,
                       const std::uint64_t num_entries,
                       const std::uint64_t total_size)
{
  rgw_bucket_dir_header header;
  ASSERT_EQ(0, read_header(ioctx, oid, header));
  ASSERT_EQ(total_size, header.stats[category].total_size);
  ASSERT_EQ(num_entries, header.stats[category].num_entries);
}

inline void index_prepare(
  librados::IoCtx& ioctx,
  const std::string& oid,
  const RGWModifyOp index_op,
  const std::string& tag,
  const cls_rgw_obj_key& key,
  const std::string& location,
  const std::optional<rgw_cls_salad_source_identity>& salad_source =
    std::nullopt)
{
  librados::ObjectWriteOperation operation;
  cls_rgw_bucket_prepare_op(
    operation, index_op, tag, key, location, salad_source);
  ASSERT_EQ(0, ioctx.operate(oid, &operation));
}

inline void index_complete(
  librados::IoCtx& ioctx,
  const std::string& oid,
  const RGWModifyOp index_op,
  const std::string& tag,
  const int epoch,
  const cls_rgw_obj_key& key,
  rgw_bucket_dir_entry_meta& metadata,
  const std::uint16_t bucket_index_flags = 0,
  const bool log_operation = true)
{
  librados::ObjectWriteOperation operation;
  rgw_bucket_entry_ver version;
  version.pool = ioctx.get_id();
  version.epoch = epoch;
  metadata.accounted_size = metadata.size;
  cls_rgw_bucket_complete_op(
    operation, index_op, tag, version, key, metadata, nullptr,
    log_operation, bucket_index_flags, nullptr);
  ASSERT_EQ(0, ioctx.operate(oid, &operation));

  if (std::empty(key.instance)) {
    return;
  }

  bufferlist olh_tag;
  olh_tag.append(tag);
  rgw_zone_set zones;
  ASSERT_EQ(0, cls_rgw_bucket_link_olh(
    ioctx, oid, key, olh_tag, false, tag, &metadata, epoch,
    ceph::real_time {}, true, true, zones));
}
