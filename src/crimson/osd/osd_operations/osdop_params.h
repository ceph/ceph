#pragma once

#include "messages/MOSDOp.h"
#include "osd/osd_types.h"
#include <optional>
#include "crimson/common/type_helpers.h"
#include "crimson/osd/attr_cache_update.h"

// The fields in this struct are parameters that may be needed in multiple
// level of processing. I inclosed all those parameters in this struct to
// avoid passing each of them as a method parameter.
struct osd_op_params_t {
  osd_reqid_t req_id;
  utime_t mtime;
  eversion_t at_version;
  eversion_t pg_trim_to;
  eversion_t pg_committed_to;
  eversion_t last_complete;
  bool user_modify = false;
  ObjectCleanRegions clean_regions;
  interval_set<uint64_t> modified_ranges;
  // When populated on the pure-data-write fast path, ReplicatedBackend
  // applies these directly to obc->attr_cache instead of decoding txn.
  std::optional<crimson::osd::pending_meta_attrs_t> pending_meta_attrs;
  //TODO: Move delta_stats to osd_op_params_t
  osd_op_params_t() = default;
};
