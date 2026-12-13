// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_OWNER_BUCKET_METADATA_H
 #define CEPH_RGW_SALAD_OWNER_BUCKET_METADATA_H

#include <vector>

class DoutPrefixProvider;
class optional_yield;
class RGWSI_Bucket;
struct RGWBucketEnt;

namespace rgw::salad {

enum struct owner_bucket_details { cached, metadata, live_stats };

// Enrich native rows, preserving directory identity and cached counters in metadata mode:
int enrich_owner_buckets(const DoutPrefixProvider *dpp, optional_yield y,
                         RGWSI_Bucket& metadata, owner_bucket_details details,
                         std::vector<RGWBucketEnt>& buckets);

} // namespace rgw::salad

#endif
