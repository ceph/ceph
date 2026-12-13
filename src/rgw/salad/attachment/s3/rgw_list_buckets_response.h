// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_S3_LIST_BUCKETS_RESPONSE_H
 #define CEPH_RGW_SALAD_S3_LIST_BUCKETS_RESPONSE_H

#include "salad/implementation/domain.h"

#include <span>
#include <string_view>

struct RGWBucketEnt;

namespace ceph::salad::domain::rgw {
class xml_output;
}

namespace rgw::salad::attachment::s3 {

// Build bounded S3 ListBuckets XML fragments directly from canonical values:
void begin_list_buckets_xml(domain::rgw::xml_output& output,
                            std::string_view owner_id,
                            std::string_view owner_display_name);

void append_list_buckets_xml(
  domain::rgw::xml_output& output,
  std::span<const RGWBucketEnt> buckets);

void finish_list_buckets_xml(domain::rgw::xml_output& output,
                             std::string_view continuation_token);

} // namespace rgw::salad::attachment::s3

#endif
