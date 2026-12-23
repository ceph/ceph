#pragma once

#include "messages/MOSDOp.h"
#include "osd/osd_types.h"
#include "crimson/common/type_helpers.h"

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
  /// The temp object that the transaction creates, and the one that it
  /// removes or renames. ReplicatedBackend tells the replicas; ECTransaction
  /// finds out by itself.
  hobject_t new_temp_oid;
  hobject_t discard_temp_oid;
  /// What the op changes in the stats of the PG. The backend adds it when it
  /// sends the op: until then an interval change can drop the op, and the
  /// client's request is then executed again.
  object_stat_sum_t delta_stats;
  osd_op_params_t() = default;
};
