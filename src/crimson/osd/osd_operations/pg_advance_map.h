// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <set>
#include <seastar/core/future.hh>

#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/osdmap_service.h"
#include "osd/osd_types.h"
#include "crimson/common/type_helpers.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;
class PG;

class PGAdvanceMap : public PhasedOperationT<PGAdvanceMap> {
public:
  static constexpr OperationTypeCode type = OperationTypeCode::pg_advance_map;

protected:
  Ref<PG> pg;
  ShardServices &shard_services;
  PipelineHandle handle;

  epoch_t to;

  PeeringCtx rctx;
  const bool do_init;

  /// The operations that take the children of a split from there to 'to'
  std::vector<seastar::future<>> child_advances;

public:
  PGAdvanceMap(
    Ref<PG> pg, ShardServices &shard_services, epoch_t to,
    PeeringCtx &&rctx, bool do_init);
  ~PGAdvanceMap();

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter *f) const final;
  /// Completes when the PG and all PGs that were split from it are at 'to'
  seastar::future<> start();
  PipelineHandle &get_handle() { return handle; }

  using cached_map_t = OSDMapService::cached_map_t;

  enum class merge_role_t {
    None,
    Source,
    Target,
  };

  struct merge_result_t {
    merge_role_t role = merge_role_t::None;
    spg_t parent;
  };

  /// The PGs that pg splits into when it advances to next_map, if any
  seastar::future<std::set<spg_t>> check_for_splits(epoch_t old_epoch,
                                                    cached_map_t next_map);
  seastar::future<merge_result_t> check_for_merges(epoch_t old_epoch,
                                                   cached_map_t next_map,
                                                   PeeringCtx &rctx);
  seastar::future<> split_pg(std::set<spg_t> split_children,
                             cached_map_t next_map);

  std::tuple<
    PGPeeringPipeline::Process::BlockingEvent,
    PGMap::PGCreationBlockingEvent
  > tracking_events;

  epoch_t get_epoch_sent_at() const {
    return to;
  }

private:
  seastar::future<> advance();
  /// Fails once the OSD shuts down. A PG that gets a new map or is activated
  /// starts operations, and after its stop nothing would end them.
  void check_stopping() const;
  /// Takes the PG through the maps up to 'to'. Returns whether it was merged
  /// into another PG on the way. Fails when the OSD shuts down before the PG
  /// has done what a map asks for.
  seastar::future<bool> advance_to_last_map();
  /// Commit what earlier epochs left in rctx, along with the PG's epoch.
  /// Its messages stay in rctx.
  seastar::future<> commit_pending(PeeringCtx &rctx);
  seastar::future<merge_result_t> merge_pg(cached_map_t next_map,
                                           unsigned new_pg_num,
                                           unsigned old_pg_num,
                                           PeeringCtx &rctx);
  PGPeeringPipeline &peering_pp(PG &pg);
  /// The PG object of a child, without anything in the store
  seastar::future<Ref<PG>> make_split_pg(
    spg_t child_pgid,
    cached_map_t next_map);
  /// Start a child that is complete in the store, at the epoch of the split
  seastar::future<> start_split_pg(
    Ref<PG> child_pg,
    epoch_t epoch);
  seastar::future<> finish_merge_source(
    epoch_t epoch,
    spg_t parent,
    PeeringCtx &rctx);
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::PGAdvanceMap> : fmt::ostream_formatter {};
#endif
