// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_RADOS_BUCKET_LISTING_H
 #define CEPH_RGW_RADOS_BUCKET_LISTING_H

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "include/rados/librados_fwd.hpp"

class DoutPrefixProvider;
class optional_yield;
class RGWSI_User;
class RGWSI_Zone;
class RGWRados;
struct rgw_user;
struct rgw_account_id;
struct rgw_raw_obj;
struct RGWBucketEnt;

namespace rgw::salad {

struct owner_bucket_request;

} // namespace rgw::salad

namespace rgwrados::buckets {

rgw_raw_obj get_owner_buckets_obj(RGWSI_User& user, RGWSI_Zone& zone, const rgw_user& owner);
rgw_raw_obj get_owner_buckets_obj(RGWSI_User& user, RGWSI_Zone& zone, const rgw_account_id& owner);

// Native directory read; the caller owns all returned rows and the continuation:
// Invalid reply bounds or nonadvancing truncated cursors return -EIO before publishing that page.
int list(const DoutPrefixProvider *dpp, optional_yield y, librados::Rados& rados,
         const rgw_raw_obj& object, std::string_view tenant,
         const std::string& marker, const std::string& end_marker, uint64_t maximum,
         std::vector<RGWBucketEnt>& buckets, std::string& next_marker);

int list(const DoutPrefixProvider *dpp, optional_yield y, RGWRados& rados,
         const rgw::salad::owner_bucket_request& request,
         std::vector<RGWBucketEnt>& buckets, std::string& next_marker);

} // namespace rgwrados::buckets

#endif
