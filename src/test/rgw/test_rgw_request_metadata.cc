// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <map>
#include <string>

#include <boost/intrusive_ptr.hpp>
#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_common.h"
#include "rgw_op.h"

namespace {

struct RequestMetadata : ::testing::Test {
  boost::intrusive_ptr<CephContext> cct{
    new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  NoDoutPrefix dpp{cct.get(), ceph_subsys_rgw};
  RGWEnv env;
  req_info info{cct.get(), &env};
  std::map<std::string, ceph::bufferlist> attrs;
};

} // anonymous namespace

// attrs lives for the whole request, so a value that took a whole append
// buffer (about 4 KiB) cost that much per x-amz-meta-* header.
TEST_F(RequestMetadata, ValuesUseExactSizeBuffers)
{
  constexpr size_t count = 500;
  for (size_t i = 0; i < count; ++i) {
    info.x_meta_map["x-amz-meta-m" + std::to_string(i)] = "v";
  }
  ASSERT_EQ(0, rgw_get_request_metadata(&dpp, cct.get(), info, attrs));
  ASSERT_EQ(count, attrs.size());
  for (const auto& [name, bl] : attrs) {
    SCOPED_TRACE(name);
    EXPECT_EQ(0u, name.rfind(RGW_ATTR_PREFIX "x-amz-meta-m", 0));
    EXPECT_EQ(std::string("v", 2), bl.to_str());
    ASSERT_EQ(1u, bl.get_num_buffers());
    EXPECT_EQ(bl.length(), bl.front().raw_length());
  }
}

TEST_F(RequestMetadata, LongValueStoredWhole)
{
  const std::string value(10000, 'x');
  info.x_meta_map["x-amz-meta-long"] = value;
  ASSERT_EQ(0, rgw_get_request_metadata(&dpp, cct.get(), info, attrs));
  auto i = attrs.find(RGW_ATTR_PREFIX "x-amz-meta-long");
  ASSERT_NE(attrs.end(), i);
  EXPECT_EQ(value + '\0', i->second.to_str());
}
