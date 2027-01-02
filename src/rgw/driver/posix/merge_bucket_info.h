// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#pragma once

#include <string>

#include "common/dout.h"
#include "common/dout_fmt.h"
#include "rgw_common.h"

namespace rgw { namespace sal {

/* The bucket_info a write leaves:  `cur`, what the directory holds now,
 * with each field the handle changed -- `now` against `was`, what it
 * loaded -- taken from `now`, and `flags` bit by bit.  The fields are
 * the ones an operation changes.  A change to one not listed is found by
 * putting the listed ones back and comparing, and the handle's whole
 * info is then taken, as every write took it before, and logged. */
inline RGWBucketInfo merge_bucket_info(const DoutPrefixProvider* dpp,
				       const std::string& bucket,
				       const RGWBucketInfo& was,
				       const RGWBucketInfo& now,
				       RGWBucketInfo cur)
{
  /* by ==, and by encoding where a type has none */
  auto differs = [](const auto& a, const auto& b) {
    if constexpr (requires { a == b; }) {
      return !(a == b);
    } else {
      using ceph::encode;
      bufferlist abl, bbl;
      encode(a, abl);
      encode(b, bbl);
      return !abl.contents_equal(bbl);
    }
  };
  RGWBucketInfo rest = now;
  auto take = [&](auto field) {
    if (differs(now.*field, was.*field)) {
      cur.*field = now.*field;
    }
    rest.*field = was.*field;
  };

  const uint32_t flipped = now.flags ^ was.flags;
  cur.flags = (cur.flags & ~flipped) | (now.flags & flipped);
  rest.flags = was.flags;
  take(&RGWBucketInfo::owner);
  take(&RGWBucketInfo::quota);
  take(&RGWBucketInfo::requester_pays);
  take(&RGWBucketInfo::has_website);
  take(&RGWBucketInfo::website_conf);
  take(&RGWBucketInfo::swift_versioning);
  take(&RGWBucketInfo::swift_ver_location);
  take(&RGWBucketInfo::obj_lock);
  take(&RGWBucketInfo::sync_policy);
  take(&RGWBucketInfo::mdsearch_config);

  if (differs(rest, was)) {
    ldpp_dout_fmt(dpp, 0, "ERROR: bucket {}:  a write changed a field of its "
			  "bucket_info the merge does not list;  writing the "
			  "handle's whole info, which can undo a concurrent "
			  "write", bucket);
    return now;
  }
  return cur;
}

} } // namespace rgw::sal
