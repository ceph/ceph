// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

/* Object Store Device (OSD) Monitor
 */

#ifndef CEPH_OSDMONITOR_H
#define CEPH_OSDMONITOR_H

#include <functional>
#include <map>
#include <set>
#include <utility>
#include <sstream>

#include "include/types.h"
#include "include/encoding.h"
#include "include/expected.hpp"
#include "common/simple_cache.hpp"
#include "common/PriorityCache.h"

#include "crush/crush.h"
#include "osd/OSDMap.h"
#include "osd/OSDMapMapping.h"

#include "CreatingPGs.h"
#include "PaxosService.h"

#include "erasure-code/ErasureCodeInterface.h"
#include "mon/MonOpRequest.h"
#include "mon/PoolCreateParams.h"
#include <boost/functional/hash.hpp>

class Monitor;
class PGMap;
struct MonSession;
class MOSDMap;
struct Subscription;

/// a common failure return type
struct ErrorNMessage {
  int error; ///\todo use std::error_code with positive err-vals
  std::string message;
  ErrorNMessage() : error(0) {}
  ErrorNMessage(int e, const std::string &m) : error(e), message(m) {}
};

/// information about a particular peer's failure reports for one osd
struct failure_reporter_t {
  utime_t failed_since;     ///< when they think it failed
  MonOpRequestRef op;       ///< failure op request

  failure_reporter_t() {}
  failure_reporter_t(utime_t s, MonOpRequestRef op)
    : failed_since(s), op(op) {}
  ~failure_reporter_t() { }
};

/// information about all failure reports for one osd
struct failure_info_t {
  std::map<int, failure_reporter_t> reporters;  ///< reporter -> failed_since etc
  utime_t max_failed_since;                ///< most recent failed_since

  failure_info_t() {}

  utime_t get_failed_since() {
    if (max_failed_since == utime_t() && !reporters.empty()) {
      // the old max must have canceled; recalculate.
      for (auto p = reporters.begin(); p != reporters.end(); ++p)
	if (p->second.failed_since > max_failed_since)
	  max_failed_since = p->second.failed_since;
    }
    return max_failed_since;
  }

  // set the message for the latest report.
  void add_report(int who, utime_t failed_since, MonOpRequestRef op) {
    [[maybe_unused]] auto [it, new_reporter] =
      reporters.insert_or_assign(who, failure_reporter_t{failed_since, op});
    if (new_reporter) {
      if (max_failed_since != utime_t() && max_failed_since < failed_since) {
	max_failed_since = failed_since;
      }
    }
  }

  void take_report_messages(std::list<MonOpRequestRef>& ls) {
    for (auto p = reporters.begin(); p != reporters.end(); ++p) {
      if (p->second.op) {
	ls.push_back(p->second.op);
        p->second.op.reset();
      }
    }
  }

  void cancel_report(int who) {
    reporters.erase(who);
    max_failed_since = utime_t();
  }
};


class LastEpochClean {
  struct Lec {
    std::vector<epoch_t> epoch_by_pg;
    ps_t next_missing = 0;
    epoch_t floor = std::numeric_limits<epoch_t>::max();
    void report(unsigned pg_num, ps_t pg, epoch_t last_epoch_clean);
  };
  std::map<uint64_t, Lec> report_by_pool;
public:
  void report(unsigned pg_num, const pg_t& pg, epoch_t last_epoch_clean);
  void remove_pool(uint64_t pool);
  /**
   * get_lower_bound_by_pool
   *
   * Returns epoch e such that e <= pg.last_epoch_clean for all pgs in cluster.
   * May return 0 if any pool does not have comprehensive values for all pgs.
  */
  epoch_t get_lower_bound_by_pool(const OSDMap& latest) const;

  void dump(Formatter *f) const;
};


struct osdmap_manifest_t {
  // all the maps we have pinned -- i.e., won't be removed unless
  // they are inside a trim interval.
  std::set<version_t> pinned;

  osdmap_manifest_t() {}

  version_t get_last_pinned() const
  {
    auto it = pinned.crbegin();
    if (it == pinned.crend()) {
      return 0;
    }
    return *it;
  }

  version_t get_first_pinned() const
  {
    auto it = pinned.cbegin();
    if (it == pinned.cend()) {
      return 0;
    }
    return *it;
  }

  bool is_pinned(version_t v) const
  {
    return pinned.find(v) != pinned.end();
  }

  void pin(version_t v)
  {
    pinned.insert(v);
  }

  version_t get_lower_closest_pinned(version_t v) const {
    auto p = pinned.lower_bound(v);
    if (p == pinned.cend()) {
      return 0;
    } else if (*p > v) {
      if (p == pinned.cbegin()) {
        return 0;
      }
      --p;
    }
    return *p;
  }

  void encode(ceph::buffer::list& bl) const
  {
    ENCODE_START(1, 1, bl);
    encode(pinned, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& bl)
  {
    DECODE_START(1, bl);
    decode(pinned, bl);
    DECODE_FINISH(bl);
  }

  void decode(ceph::buffer::list& bl) {
    auto p = bl.cbegin();
    decode(p);
  }

  void dump(ceph::Formatter *f) {
    f->dump_unsigned("first_pinned", get_first_pinned());
    f->dump_unsigned("last_pinned", get_last_pinned());
    f->open_array_section("pinned_maps");
    for (auto& i : pinned) {
      f->dump_unsigned("epoch", i);
    }
    f->close_section();
 }
};
WRITE_CLASS_ENCODER(osdmap_manifest_t);

class OSDMonitor : public PaxosService,
                   public md_config_obs_t {
  CephContext *cct;

public:
  OSDMap osdmap;

  // config observer
  std::vector<std::string> get_tracked_keys() const noexcept override;
  void handle_conf_change(const ConfigProxy& conf,
    const std::set<std::string> &changed) override;
  // [leader]
  OSDMap::Incremental pending_inc;
  std::map<int, ceph::buffer::list> pending_metadata;
  std::set<int>             pending_metadata_rm;
  std::map<int, failure_info_t> failure_info;
  std::map<int,utime_t>    down_pending_out;  // osd down -> out
  bool priority_convert = false;
  std::shared_ptr<PriorityCache::PriCache> rocksdb_binned_kv_cache = nullptr;
  std::shared_ptr<PriorityCache::Manager> pcm = nullptr;
  ceph::mutex balancer_lock = ceph::make_mutex("OSDMonitor::balancer_lock");

  std::map<int,double> osd_weight;

  using osdmap_key_t = std::pair<version_t, uint64_t>;
  using osdmap_cache_t = SimpleLRU<osdmap_key_t,
                                   ceph::buffer::list,
                                   std::less<osdmap_key_t>,
                                   boost::hash<osdmap_key_t>>;
  osdmap_cache_t inc_osd_cache;
  osdmap_cache_t full_osd_cache;

  bool has_osdmap_manifest;
  osdmap_manifest_t osdmap_manifest;

  bool check_failures(utime_t now);
  bool check_failure(utime_t now, int target_osd, failure_info_t& fi);
  utime_t get_grace_time(utime_t now, int target_osd, failure_info_t& fi) const;
  bool is_failure_stale(utime_t now, failure_info_t& fi) const;
  void force_failure(int target_osd, int by);

  bool _have_pending_crush();
  CrushWrapper &_get_stable_crush();
  CrushWrapper _get_pending_crush();

  enum FastReadType {
    FAST_READ_OFF,
    FAST_READ_ON,
    FAST_READ_DEFAULT
  };

  struct CleanUpmapJob : public ParallelPGMapper::Job {
    CephContext *cct;
    const OSDMap& osdmap;
    OSDMap::Incremental& pending_inc;
    // lock to protect pending_inc form changing
    // when checking is done
    ceph::mutex pending_inc_lock =
      ceph::make_mutex("CleanUpmapJob::pending_inc_lock");

    CleanUpmapJob(CephContext *cct, const OSDMap& om, OSDMap::Incremental& pi)
      : ParallelPGMapper::Job(&om),
        cct(cct),
        osdmap(om),
        pending_inc(pi) {}

    void process(const std::vector<pg_t>& to_check) override {
      std::vector<pg_t> to_cancel;
      std::vector<pg_t> to_cancel_upmap_primary_only;
      std::set<uint64_t> affected_pools;
      std::map<pg_t, mempool::osdmap::vector<std::pair<int,int>>> to_remap;
      osdmap.check_pg_upmaps(cct, to_check, &to_cancel, &to_cancel_upmap_primary_only,
		             &affected_pools, &to_remap);
      // don't bother taking lock if nothing changes
      if (!to_cancel.empty() || !to_remap.empty() || !to_cancel_upmap_primary_only.empty()) {
        std::lock_guard l(pending_inc_lock);
        osdmap.clean_pg_upmaps(cct, &pending_inc, to_cancel, to_cancel_upmap_primary_only,
			       affected_pools, to_remap);
      }
    }

    void process(int64_t poolid, unsigned ps_begin, unsigned ps_end) override {}
    void complete() override {}
  }; // public as this will need to be accessible from TestTestOSDMap.cc

  // svc
public:
  void create_initial() override;
  void get_store_prefixes(std::set<std::string>& s) const override;

private:
  void update_from_paxos(bool *need_bootstrap) override;
  void create_pending() override;  // prepare a new pending
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  void on_active() override;
  void on_restart() override;
  void on_shutdown() override;

  /* osdmap full map prune */
  void load_osdmap_manifest();
  bool should_prune() const;
  void _prune_update_trimmed(
      MonitorDBStore::TransactionRef tx,
      version_t first);
  void prune_init(osdmap_manifest_t& manifest);
  bool _prune_sanitize_options() const;
  bool is_prune_enabled() const;
  bool is_prune_supported() const;
  bool do_prune(MonitorDBStore::TransactionRef tx);

  // Priority cache control
  uint32_t mon_osd_cache_size = 0;  ///< Number of cached OSDMaps
  uint64_t rocksdb_cache_size = 0;  ///< Cache for kv Db
  double cache_kv_ratio = 0;        ///< Cache ratio dedicated to kv
  double cache_inc_ratio = 0;       ///< Cache ratio dedicated to inc
  double cache_full_ratio = 0;      ///< Cache ratio dedicated to full
  uint64_t mon_memory_base = 0;     ///< Mon base memory for cache autotuning
  double mon_memory_fragmentation = 0; ///< Expected memory fragmentation
  uint64_t mon_memory_target = 0;   ///< Mon target memory for cache autotuning
  uint64_t mon_memory_min = 0;      ///< Min memory to cache osdmaps
  bool mon_memory_autotune = false; ///< Cache auto tune setting
  int register_cache_with_pcm();
  int _set_cache_sizes();
  int _set_cache_ratios();
  void _set_new_cache_sizes();
  void _set_cache_autotuning();
  int _update_mon_cache_settings();

  friend struct OSDMemCache;
  friend struct IncCache;
  friend struct FullCache;

  /**
   * we haven't delegated full version stashing to paxosservice for some time
   * now, making this function useless in current context.
   */
  void encode_full(MonitorDBStore::TransactionRef t) override { }
  /**
   * do not let paxosservice periodically stash full osdmaps, or we will break our
   * locally-managed full maps.  (update_from_paxos loads the latest and writes them
   * out going forward from there, but if we just synced that may mean we skip some.)
   */
  bool should_stash_full() override {
    return false;
  }

  /**
   * hook into trim to include the oldest full map in the trim transaction
   *
   * This ensures that anyone post-sync will have enough to rebuild their
   * full osdmaps.
   */
  void encode_trim_extra(MonitorDBStore::TransactionRef tx, version_t first) override;

  void update_msgr_features();
  /**
   * check if the cluster supports the features required by the
   * given crush map. Outputs the daemons which don't support it
   * to the stringstream.
   *
   * @returns true if the map is passable, false otherwise
   */
  bool validate_crush_against_features(const CrushWrapper *newcrush,
				       std::ostream &ss);
  void check_osdmap_subs();
  void share_map_with_random_osd();

  ceph::mutex prime_pg_temp_lock =
    ceph::make_mutex("OSDMonitor::prime_pg_temp_lock");
  struct PrimeTempJob : public ParallelPGMapper::Job {
    OSDMonitor *osdmon;
    PrimeTempJob(const OSDMap& om, OSDMonitor *m)
      : ParallelPGMapper::Job(&om), osdmon(m) {}
    void process(int64_t pool, unsigned ps_begin, unsigned ps_end) override {
      for (unsigned ps = ps_begin; ps < ps_end; ++ps) {
	pg_t pgid(ps, pool);
	osdmon->prime_pg_temp(*osdmap, pgid);
      }
    }
    void process(const std::vector<pg_t>& pgs) override {}
    void complete() override {}
  };
  void maybe_prime_pg_temp();
  void prime_pg_temp(const OSDMap& next, pg_t pgid);

  ParallelPGMapper mapper;                        ///< for background pg work
  OSDMapMapping mapping;                          ///< pg <-> osd mappings
  std::unique_ptr<ParallelPGMapper::Job> mapping_job;  ///< background mapping job
  void start_mapping();

  void update_logger();

  void handle_query(PaxosServiceMessage *m);
  bool preprocess_query(MonOpRequestRef op) override;  // true if processed.
  bool prepare_update(MonOpRequestRef op) override;
  bool should_propose(double &delay) override;

  version_t get_trim_to() const override;

  bool can_mark_down(int o);
  bool can_mark_up(int o);
  bool can_mark_out(int o);
  bool can_mark_in(int o);

  // ...
  MOSDMap *build_latest_full(uint64_t features);
  MOSDMap *build_incremental(epoch_t first, epoch_t last, uint64_t features);
  // An OSD that cannot join would judge these maps by the rules of its
  // release, and keep them on disk while its boot is refused
  bool withhold_maps_from_downlevel_osd(const MonSession *session,
                                        uint64_t features) const;
  void send_full(MonOpRequestRef op);
  void send_incremental(MonOpRequestRef op, epoch_t first);

  bool remove_pool_snap(std::string_view snapname,
                        pg_pool_t &pp, int64_t pool);

public:
  /**
   * Make sure the existing (up) OSDs support the given features
   * @return 0 on success, or an error code if any OSDs re missing features.
   * @param ss Filled in with ane explanation of failure, if any
   */
  int check_cluster_features(uint64_t features, std::stringstream &ss);
  /**
   * The connected clients, MDSs and mgrs that lack any of the given
   * features, counted by their features and, for this mon's own sessions,
   * named; "" if none does
   */
  std::string clients_lacking_features(uint64_t features) const;
  // @param req an optional op request, if the osdmaps are replies to it. so
  //            @c Monitor::send_reply() can mark_event with it.
  void send_incremental(epoch_t first, MonSession *session, bool onetime,
			MonOpRequestRef req = MonOpRequestRef());
  static bool target_pg_migrating(const std::set<pg_t> &migrating_pgs, const pg_t &source_pg,
                                  int source_pgnum, int target_pgnum);
  static uint64_t calculate_migrating_pg_count(int source_pgnum, int target_pgnum,
                                               double migration_ratio);

private:
  void print_utilization(std::ostream &out, ceph::Formatter *f, bool tree) const;

  bool check_source(MonOpRequestRef op, uuid_d fsid);
 
  bool preprocess_get_osdmap(MonOpRequestRef op);

  bool preprocess_mark_me_down(MonOpRequestRef op);

  friend class C_AckMarkedDown;
  bool preprocess_failure(MonOpRequestRef op);
  bool prepare_failure(MonOpRequestRef op);
  bool prepare_mark_me_down(MonOpRequestRef op);
  void process_failures();
  void take_all_failures(std::list<MonOpRequestRef>& ls);

  bool preprocess_mark_me_dead(MonOpRequestRef op);
  bool prepare_mark_me_dead(MonOpRequestRef op);

  bool preprocess_full(MonOpRequestRef op);
  bool prepare_full(MonOpRequestRef op);

  bool preprocess_boot(MonOpRequestRef op);
  bool prepare_boot(MonOpRequestRef op);
  void _booted(MonOpRequestRef op, bool logit);

  void update_up_thru(int from, epoch_t up_thru);
  bool preprocess_alive(MonOpRequestRef op);
  bool prepare_alive(MonOpRequestRef op);
  void _reply_map(MonOpRequestRef op, epoch_t e);

  bool preprocess_pgtemp(MonOpRequestRef op);
  bool prepare_pgtemp(MonOpRequestRef op);

  bool preprocess_pg_created(MonOpRequestRef op);
  bool prepare_pg_created(MonOpRequestRef op);

  bool preprocess_pg_ready_to_merge(MonOpRequestRef op);
  bool prepare_pg_ready_to_merge(MonOpRequestRef op);

  bool preprocess_pg_stop_merge(MonOpRequestRef op);
  bool prepare_pg_stop_merge(MonOpRequestRef op);

  bool preprocess_pg_migrated_pool(MonOpRequestRef op);
  bool prepare_pg_migrated_pool(MonOpRequestRef op);

  int _check_remove_pool(int64_t pool_id, const pg_pool_t &pool, std::ostream *ss);
  bool _check_become_tier(
      int64_t tier_pool_id, const pg_pool_t *tier_pool,
      int64_t base_pool_id, const pg_pool_t *base_pool,
      int *err, std::ostream *ss) const;
  bool _check_remove_tier(
      int64_t base_pool_id, const pg_pool_t *base_pool, const pg_pool_t *tier_pool,
      int *err, std::ostream *ss) const;

  bool is_last_stretch_pool(int64_t pool);
  // a pool other than skip_pool that matches pred once the pending changes
  // are committed
  std::optional<int64_t> other_pool(
    int64_t skip_pool,
    const std::function<bool(const pg_pool_t&)>& pred) const;
  // whether stretch mode is enabled, or enabled by the pending changes
  bool stretch_mode_enabled_or_pending() const;
  // also true while only the MonMap is in stretch mode, as enable_stretch_mode
  // leaves a cluster with no pools until a pool has two zones
  bool cluster_stretch_mode_or_pending() const;
  // legacy individual stretch pools ('osd pool stretch set' while stretch
  // mode is off) and stretch mode cannot be combined
  int check_no_legacy_individual_stretch_pools(int64_t skip_pool,
                                               std::ostream *ss) const;
  int _prepare_remove_pool(int64_t pool, std::ostream *ss, bool no_fake);
  int _prepare_remove_pool_chain(int64_t target_pool, std::ostream *ss,
				 bool no_fake);
  int _prepare_rename_pool(int64_t pool, std::string newname);

  bool enforce_pool_op_caps(MonOpRequestRef op);
  bool preprocess_pool_op (MonOpRequestRef op);
  bool preprocess_pool_op_create (MonOpRequestRef op);
  bool prepare_pool_op (MonOpRequestRef op);
  bool prepare_pool_op_create (MonOpRequestRef op);
  bool prepare_pool_op_delete(MonOpRequestRef op);
  int crush_rename_bucket(const std::string& srcname,
			  const std::string& dstname,
			  std::ostream *ss);
  void check_legacy_ec_plugin(const std::string& plugin, 
			      const std::string& profile) const;
public:
  int normalize_profile(const std::string& profilename,
			ceph::ErasureCodeProfile &profile,
			bool force,
			std::ostream *ss);
private:
  int crush_rule_create_replica(const std::string &name,
                                const std::string &root,
                                int64_t num_zones,
                                int num_replica_per_zone,
                                const std::string &zone_failure_domain,
                                const std::string &osd_failure_domain,
                                const std::string &device_class,
                                bool force,
                                int *rule,
                                std::ostream *ss);
  int add_replica_rule(CrushWrapper &crush,
                       const std::string &name,
                       const std::string &root,
                       int64_t num_zones,
                       int num_replica_per_zone,
                       const std::string &zone_failure_domain,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       bool force,
                       std::ostream *ss);
  int add_erasure_rule(CrushWrapper &crush,
                       const std::string &name,
                       int64_t num_zones,
                       const std::string &root,
                       const std::string &zone_failure_domain,
                       const std::string &osd_failure_domain,
                       const std::optional<std::string> &device_class,
                       const std::string &profile,
                       std::ostream *ss);
  int prepare_pool_migration_names(int64_t source,
                                   const std::string &suffix,
                                   const std::string &target,
                                   const PoolCreateParams &params,
                                   const std::string &erasure_code_profile,
                                   const std::string &zone_failure_domain,
                                   const std::string &root,
                                   const std::string &osd_failure_domain,
                                   const std::string &device_class,
                                   bool copy_rule,
                                   int *crush_rule,
                                   std::ostream *ss);
  int prepare_pool_migration_profile_rename(
    int64_t source, const std::string &suffix,
    const std::map<std::string,std::string> &target_profile,
    std::ostream *ss);
  int add_target_rule(CrushWrapper &crush,
                      const std::string &name,
                      int copy_from,
                      const PoolCreateParams &params,
                      const std::string &erasure_code_profile,
                      const std::string &zone_failure_domain,
                      const std::string &root,
                      const std::string &osd_failure_domain,
                      const std::string &device_class,
                      std::ostream *ss);
  int pool_own_profile(const std::string &pool,
                       const PoolCreateParams &params,
                       const std::string &root,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       std::map<std::string,std::string> *profile,
                       std::ostream *ss);
  bool pool_has_layout(const pg_pool_t &p,
                       const std::string &pool,
                       const PoolCreateParams &params,
                       const cmdmap_t &args,
                       bool enable_ec_optimizations,
                       const std::string &zone_failure_domain,
                       const std::string &root,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       int64_t repl_size,
                       int replica);
  int crush_rule_create_erasure(const std::string &name,
                                int64_t num_zones,
                                const std::string &root,
                                const std::string &zone_failure_domain,
                                const std::string &osd_failure_domain,
                                const std::optional<std::string> &device_class,
                                const std::string &profile,
                                int *rule,
                                std::ostream *ss);
  int get_crush_rule(const std::string &rule_name,
		     int *crush_rule,
		     std::ostream *ss);
  int get_erasure_code(const std::string &erasure_code_profile,
		       ceph::ErasureCodeInterfaceRef *erasure_code,
		       std::ostream *ss) const;
  int prepare_pool_crush_rule(const unsigned pool_type,
                              const std::string &pool_name,
                              const std::string &erasure_code_profile,
                              const std::string &rule_name,
                              int64_t num_zones,
                              const std::string &root,
                              int num_replica_per_zone,
                              const std::string &zone_failure_domain,
                              const std::string &osd_failure_domain,
                              const std::optional<std::string> &device_class,
                              bool placement_given,
                              int *crush_rule,
                              std::ostream *ss);
  bool erasure_code_profile_in_use(
    const mempool::osdmap::map<int64_t, pg_pool_t> &pools,
    const std::string &profile,
    std::ostream *ss);
  bool should_remove_ec_profile(const int64_t pool,
                                const std::string &profile,
                                std::ostream *ss);
  int parse_erasure_code_profile(const std::vector<std::string> &erasure_code_profile,
				 std::map<std::string,std::string> *erasure_code_profile_map,
				 std::ostream *ss);
  void maybe_remove_unused_crush_rule(int64_t skip_pool, int old_rule_id);
  void note_created_crush_rule(const std::string& name);
  void note_created_ec_profile(const std::string& name);
  bool remove_what_failed_op_created(MonOpRequestRef op);
  // the command or pool operation being prepared
  MonOpRequestRef preparing_op;
  bool erasure_code_profile_removal_pending(const std::string& name) const;
  int prepare_pool_size(const unsigned pool_type,
                        const std::string &erasure_code_profile,
                        uint8_t repl_size,
                        int &replica,
                        int64_t &num_zones,
                        unsigned *size, unsigned *min_size,
                        std::ostream *ss);
  int prepare_pool_stripe_width(const unsigned pool_type,
                                const std::string &erasure_code_profile,
                                bool ec_optimized,
                                unsigned *stripe_width,
                                std::ostream *ss);
  uint32_t get_osd_num_by_crush(int crush_rule);
  int check_pg_num(int64_t pool, int pg_num, int size, int crush_rule, std::ostream* ss);
  int prepare_new_pool(std::string& name,
                       int crush_rule,
                       const std::string &crush_rule_name,
                       unsigned pg_num, unsigned pgp_num,
                       unsigned pg_num_min,
                       unsigned pg_num_max,
                       uint64_t repl_size,
                       const uint64_t target_size_bytes,
                       const float target_size_ratio,
                       int64_t min_size,
                       const std::string &erasure_code_profile,
                       const std::string &root,
                       int64_t num_zones,
                       int replica,
                       int num_replica_per_zone,
                       const std::string &zone_failure_domain,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       bool placement_given,
                       const unsigned pool_type,
                       const uint64_t expected_num_objects,
                       FastReadType fast_read,
                       std::string pg_autoscale_mode,
                       bool bulk,
                       bool crimson,
                       bool force_create,
                       const std::optional<int64_t> source_pool_id,
                       bool enable_ec_optimizations,
                       std::ostream *ss,
                       const std::string& rule_defaults = {},
                       bool inherit_params = false);
  int prepare_new_pool(MonOpRequestRef op);

  void set_pool_flags(int64_t pool_id, uint64_t flags);
  void clear_pool_flags(int64_t pool_id, uint64_t flags);
  bool update_pools_status();

  bool _is_removed_snap(int64_t pool_id, snapid_t snapid);
  bool _is_pending_removed_snap(int64_t pool_id, snapid_t snapid);

  std::string make_purged_snap_epoch_key(epoch_t epoch);
  std::string make_purged_snap_key(int64_t pool, snapid_t snap);
  std::string make_purged_snap_key_value(int64_t pool, snapid_t snap, snapid_t num,
				    epoch_t epoch, ceph::buffer::list *v);

  bool try_prune_purged_snaps();
  int lookup_purged_snap(int64_t pool, snapid_t snap,
			 snapid_t *begin, snapid_t *end);

  void insert_purged_snap_update(
    int64_t pool,
    snapid_t start, snapid_t end,
    epoch_t epoch,
    MonitorDBStore::TransactionRef t);

  bool prepare_set_flag(MonOpRequestRef op, int flag);
  bool prepare_unset_flag(MonOpRequestRef op, int flag);

  void _pool_op_reply(MonOpRequestRef op,
                      int ret, epoch_t epoch, ceph::buffer::list *blp=NULL);

  struct C_Booted : public C_MonOp {
    OSDMonitor *cmon;
    bool logit;
    C_Booted(OSDMonitor *cm, MonOpRequestRef op_, bool l=true) :
      C_MonOp(op_), cmon(cm), logit(l) {}
    void _finish(int r) override {
      if (r >= 0)
	cmon->_booted(op, logit);
      else if (r == -ECANCELED)
        return;
      else if (r == -EAGAIN)
        cmon->dispatch(op);
      else
	ceph_abort_msg("bad C_Booted return value");
    }
  };

  struct C_ReplyMap : public C_MonOp {
    OSDMonitor *osdmon;
    epoch_t e;
    C_ReplyMap(OSDMonitor *o, MonOpRequestRef op_, epoch_t ee)
      : C_MonOp(op_), osdmon(o), e(ee) {}
    void _finish(int r) override {
      if (r >= 0)
	osdmon->_reply_map(op, e);
      else if (r == -ECANCELED)
        return;
      else if (r == -EAGAIN)
	osdmon->dispatch(op);
      else
	ceph_abort_msg("bad C_ReplyMap return value");
    }    
  };
  struct C_PoolOp : public C_MonOp {
    OSDMonitor *osdmon;
    int replyCode;
    int epoch;
    ceph::buffer::list reply_data;
    C_PoolOp(OSDMonitor * osd, MonOpRequestRef op_, int rc, int e, ceph::buffer::list *rd=NULL) :
      C_MonOp(op_), osdmon(osd), replyCode(rc), epoch(e) {
      if (rd)
	reply_data = *rd;
    }
    void _finish(int r) override {
      if (r >= 0)
	osdmon->_pool_op_reply(op, replyCode, epoch, &reply_data);
      else if (r == -ECANCELED)
        return;
      else if (r == -EAGAIN)
	osdmon->dispatch(op);
      else
	ceph_abort_msg("bad C_PoolOp return value");
    }
  };

  void insert_new_removed_snap(int64_t pool, snapid_t s);
  bool preprocess_remove_snaps(MonOpRequestRef op);
  bool prepare_remove_snaps(MonOpRequestRef op);

  bool preprocess_get_purged_snaps(MonOpRequestRef op);

  int load_metadata(int osd, std::map<std::string, std::string>& m,
		    std::ostream *err);
  void count_metadata(const std::string& field, ceph::Formatter *f);

  void reencode_incremental_map(ceph::buffer::list& bl, uint64_t features);
  void reencode_full_map(ceph::buffer::list& bl, uint64_t features);
public:
  void count_metadata(const std::string& field, std::map<std::string,int> *out);
  void get_versions(std::map<std::string, std::list<std::string>> &versions);
protected:
  int get_osd_objectstore_type(int osd, std::string *type);
  bool is_pool_currently_all_bluestore(int64_t pool_id, const pg_pool_t &pool,
				       std::ostream *err);

  // when we last received PG stats from each osd and the osd's osd_beacon_report_interval
  std::map<int, std::pair<utime_t, int>> last_osd_report;
  /**
    * osd_epochs
    *
    * Records the MOSDBeacon::version (the osd epoch at which the OSD sent the
    * beacon) of the most recent beacon recevied from each currently up OSD.
    * Used in OSDMonitor::get_min_last_epoch_clean().
    * Down osds are trimmed upon commit of each map
    *  (OSDMonitor::update_from_paxos).
    *
    * TODO: use last_osd_report to store the osd report epochs, once we don't
    * need to upgrade from pre-luminous releases.
    */
  std::map<int,epoch_t> osd_epochs;
  LastEpochClean last_epoch_clean;
  bool preprocess_beacon(MonOpRequestRef op);
  bool prepare_beacon(MonOpRequestRef op);
  epoch_t get_min_last_epoch_clean() const;

  friend class C_UpdateCreatingPGs;
  std::map<int, std::map<epoch_t, std::set<spg_t>>> creating_pgs_by_osd_epoch;
  std::vector<pg_t> pending_created_pgs;
  // the epoch when the pg mapping was calculated
  epoch_t creating_pgs_epoch = 0;
  creating_pgs_t creating_pgs;
  mutable std::mutex creating_pgs_lock;

  creating_pgs_t update_pending_pgs(const OSDMap::Incremental& inc,
				    const OSDMap& nextmap);
  unsigned scan_for_creating_pgs(
    const mempool::osdmap::map<int64_t,pg_pool_t>& pools,
    const mempool::osdmap::set<int64_t>& removed_pools,
    utime_t modified,
    const CrushWrapper& crush,
    creating_pgs_t* creating_pgs) const;
  std::pair<int32_t, pg_t> get_parent_pg(pg_t pgid) const;
  void update_creating_pgs();
  void check_pg_creates_subs();
  epoch_t send_pg_creates(int osd, Connection *con, epoch_t next) const;

  int32_t _allocate_osd_id(int32_t* existing_id);

  int get_grace_interval_threshold();
  bool grace_interval_threshold_exceeded(int last_failed);
  void set_default_laggy_params(int target_osd);

  int parse_pgid(const cmdmap_t& cmdmap, std::stringstream &ss,
		 pg_t &pgid, std::optional<std::string> pgidstr = std::nullopt);
public:
  OSDMonitor(CephContext *cct, Monitor &mn, Paxos &p, const std::string& service_name);

  void tick() override;  // check state, take actions

  bool preprocess_command(MonOpRequestRef op);
  bool prepare_command(MonOpRequestRef op);
  bool prepare_command_impl(MonOpRequestRef op, const cmdmap_t& cmdmap);

  int validate_osd_create(
      const int32_t id,
      const uuid_d& uuid,
      const bool check_osd_exists,
      int32_t* existing_id,
      std::stringstream& ss);
  int prepare_command_osd_create(
      const int32_t id,
      const uuid_d& uuid,
      int32_t* existing_id,
      std::stringstream& ss);
  void do_osd_create(const int32_t id, const uuid_d& uuid,
		     const std::string& device_class,
		     int32_t* new_id);
  int prepare_command_osd_purge(MonOpRequestRef op, int32_t id, std::stringstream& ss);
  int prepare_command_osd_destroy(MonOpRequestRef op, int32_t id, std::stringstream& ss);

  int handle_crush_rule_creation_result(int err, const std::string& rule_name);

  int _prepare_command_osd_crush_remove(
      CrushWrapper &newcrush,
      int32_t id,
      int32_t ancestor,
      bool has_ancestor,
      bool unlink_only);
  void do_osd_crush_remove(CrushWrapper& newcrush);
  int prepare_command_osd_crush_remove(
      CrushWrapper &newcrush,
      int32_t id,
      int32_t ancestor,
      bool has_ancestor,
      bool unlink_only);
  int prepare_command_osd_remove(int32_t id);
  int prepare_command_osd_new(
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      const std::map<std::string,std::string>& secrets,
      std::stringstream &ss,
      ceph::Formatter *f);

  tl::expected<void, ErrorNMessage>
   enable_pool_ec_optimizations(pg_pool_t &pool, bool enable,
                                bool yes_i_really_mean_it);
  void maybe_enable_pool_split_ops(pg_pool_t& p,
                                   ceph_release_t require_osd_release);
  int prepare_command_pool_set(const cmdmap_t& cmdmap,
                               std::stringstream& ss);
  int prepare_command_pool_set_num_zones(const cmdmap_t& cmdmap,
                                         int64_t pool,
                                         const std::string& poolstr,
                                         int64_t n,
                                         const std::string& val,
                                         const std::string& interr,
                                         pg_pool_t& p,
                                         std::stringstream& ss);
  // Recompute the shards of a FastEC pool that cannot become a primary, for
  // its num_zones.
  int update_nonprimary_shards(pg_pool_t& p, std::ostream *ss);
  // The placement of the rule that ceph osd pool set <pool> num_zones
  // generates for pool p: the command line's, else that of p's rule, with
  // dflt_zone_failure_domain as the zone type of a rule in one zone. Fails
  // if the rule's placement cannot be read and the command line does not
  // give it all.
  struct NumZonesPlacement {
    std::string root;
    std::string zone_failure_domain;
    std::string osd_failure_domain;
    std::string device_class;  // empty: none
  };
  static int num_zones_placement(const cmdmap_t& cmdmap,
                                 const CrushWrapper& crush,
                                 const pg_pool_t& p,
                                 const std::string& dflt_zone_failure_domain,
                                 NumZonesPlacement *placement,
                                 std::ostream *ss);
  // The rule <pool>-replica-<replica> of a replicated pool p over zones, as
  // its rule places it with replica copies in each zone. ceph osd pool set
  // <pool> replica generates it, and so does enable_stretch_mode, without a
  // rule of its own, for a pool that already has two zones.
  int prepare_replica_crush_rule(const std::string& poolstr,
                                 const pg_pool_t& p, int64_t replica,
                                 int *crush_rule, std::ostream *ss);
  int prepare_num_zones_crush_rule(const cmdmap_t& cmdmap,
                                   const std::string& poolstr,
                                   int64_t n,
                                   const pg_pool_t& p,
                                   int *crush_rule,
                                   std::ostream *ss);
  int prepare_command_pool_set_replica(int64_t pool,
                                       const std::string& poolstr,
                                       int64_t n,
                                       const std::string& val,
                                       const std::string& interr,
                                       pg_pool_t& p,
                                       std::stringstream& ss,
                                       bool force);

  int prepare_command_pool_application(const std::string &prefix,
                                       const cmdmap_t& cmdmap,
                                       std::stringstream& ss);
  int preprocess_command_pool_application(const std::string &prefix,
                                          const cmdmap_t& cmdmap,
                                          std::stringstream& ss,
                                          bool *modified);
  int prepare_command_pool_stretch_set(const cmdmap_t& cmdmap,
                               std::stringstream& ss);
  int prepare_command_pool_stretch_unset(const cmdmap_t& cmdmap,
                                std::stringstream& ss);
  int _command_pool_application(const std::string &prefix,
				const cmdmap_t& cmdmap,
				std::stringstream& ss,
				bool *modified,
				bool preparing);

  bool handle_osd_timeouts(const utime_t &now,
			   std::map<int, std::pair<utime_t, int>> &last_osd_report);

  void send_latest(MonOpRequestRef op, epoch_t start=0);
  void send_latest_now_nodelete(MonOpRequestRef op, epoch_t start=0) {
    op->mark_osdmon_event(__func__);
    send_incremental(op, start);
  }

  int get_version(version_t ver, ceph::buffer::list& bl) override;
  int get_version(version_t ver, uint64_t feature, ceph::buffer::list& bl);

  int get_version_full(version_t ver, uint64_t feature, ceph::buffer::list& bl);
  int get_version_full(version_t ver, ceph::buffer::list& bl) override;
  int get_inc(version_t ver, OSDMap::Incremental& inc);
  int get_full_from_pinned_map(version_t ver, ceph::buffer::list& bl);

  epoch_t blocklist(const entity_addrvec_t& av, utime_t until);
  epoch_t blocklist(entity_addr_t a, utime_t until);

  void dump_info(ceph::Formatter *f);
  int dump_osd_metadata(int osd, ceph::Formatter *f, std::ostream *err);
  void print_nodes(ceph::Formatter *f);

  void check_osdmap_sub(Subscription *sub);
  void check_pg_creates_sub(Subscription *sub);

  void do_application_enable(int64_t pool_id, const std::string &app_name,
			     const std::string &app_key="",
			     const std::string &app_value="",
			     bool force=false);
  void do_set_pool_opt(int64_t pool_id, pool_opts_t::key_t opt,
		       pool_opts_t::value_t);

  bool have_pg_pool(int64_t pool);
  const pg_pool_t &get_pg_pool(int64_t pool) const;
  pg_pool_t &get_pg_pool(int64_t pool);

  void add_flag(int flag) {
    if (!(osdmap.flags & flag)) {
      if (pending_inc.new_flags < 0)
	pending_inc.new_flags = osdmap.flags;
      pending_inc.new_flags |= flag;
    }
  }

  void remove_flag(int flag) {
    if(osdmap.flags & flag) {
      if (pending_inc.new_flags < 0)
	pending_inc.new_flags = osdmap.flags;
      pending_inc.new_flags &= ~flag;
    }
  }
  void convert_pool_priorities(void);
  /**
   * Find the pools which are requested to be put into stretch mode,
   * validate that they are allowed to be in stretch mode (eg, are replicated)
   * and place copies of them in the pools set.
   * This does not make any changes to the pools or state; it's just
   * a safety-check-and-collect function.
   */
  void try_enable_stretch_mode_pools(std::stringstream& ss, bool *okay,
				     int *errcode,
				     std::set<pg_pool_t*>* pools,
				     const std::string& new_crush_rule);

  /**
   * Static helper for validating pools for stretch mode.
   * Extracted for testability - can be called from unit tests.
   * @param crush: CrushWrapper to validate rule against
   * @param pool_names: Map of pool IDs to names (for error messages)
   * @param pools: Map of pool IDs to pool objects to validate
   * @param ss: stringstream for error messages
   * @param okay: Set to true if validation passes
   * @param errcode: Set to error code if validation fails
   * @param new_crush_rule: Name of the CRUSH rule to validate
   */
  static void validate_stretch_mode_pools(
      const CrushWrapper& crush,
      const mempool::osdmap::map<int64_t, std::string>& pool_names,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      std::stringstream& ss,
      bool *okay,
      int *errcode,
      const std::string& new_crush_rule);
  /**
   * Check validity of inputs and OSD/CRUSH state to
   * engage stretch mode. Designed to be used with
   * MonmapMonitor::try_enable_stretch_mode() where we call both twice,
   * first with commit=false to validate.
   * @param ss: a stringstream to write errors into
   * @param okay: Filled to true if okay, false if validation fails
   * @param errcode: filled with -errno if there's a problem
   * @param commit: true if we should commit the change, false if just testing
   * @param dividing_bucket: the bucket type (eg 'dc') that divides the cluster
   * @param bucket_count: The number of buckets required in peering.
   *  Currently must be 2.
   * @param pools: The pg_pool_ts which are being set to stretch mode (obtained
   *   from try_enable_stretch_mode_pools()).
   * @param new_crush_rule: The crush rule to set the pools to.
   */
  void try_enable_stretch_mode(std::stringstream& ss, bool *okay,
			       int *errcode, bool commit,
			       const std::string& dividing_bucket,
			       uint32_t bucket_count,
			       const std::set<pg_pool_t*>& pools,
			       const std::string& new_crush_rule,
                               CrushWrapper& crush,
                               bool legacy);

  static void extract_sites_from_crush_rule(CrushWrapper& crush, std::set<int> &rule_sites, const std::set<int> &rule_roots, int dividing_id);

  /**
   * Validate that a CRUSH rule is compatible with stretch mode.
   * Checks that the rule's take roots map to the expected 2 sites.
   * @param crush_rule The CRUSH rule ID to validate
   * @param zone_failure_domain Failure domain that the pools stretch across
   * @param ss Output stream for error messages
   * @return 0 on success, negative error code on failure
   */
  static int validate_stretch_mode_new_pool(CrushWrapper& crush, int crush_rule, int stretch_bucket_count, int stretch_mode_bucket,
    const mempool::osdmap::map<int64_t, pg_pool_t>& pools, const std::string& zone_failure_domain, std::ostream *ss);
  // The pg_temp, primary_temp and pg_upmap of a pool whose size changes
  // from old_size to new_size, in the pending update inc
  static void clear_pool_mappings_of_size(const OSDMap& osdmap,
                                          OSDMap::Incremental& inc,
                                          int64_t pool, unsigned old_size,
                                          unsigned new_size);
  // validate_stretch_mode_new_pool() for a pool joining stretch mode, which
  // may be entered in the pending update, against the pools it leaves; the
  // joining pool, if it exists, is not compared with itself
  int validate_joining_pool(CrushWrapper& crush, int crush_rule,
                            const std::string& zone_failure_domain,
                            int64_t pool, std::ostream *ss) const;
  // Whether the Monitors can divide the cluster by zone for a pool that puts
  // it in stretch mode: with the tiebreaker they would choose, or with theirs
  // while only the MonMap is in stretch mode, as enable_stretch_mode leaves a
  // cluster with no pools
  int validate_monitor_stretch(const std::string& zone,
                               const CrushWrapper& crush, std::ostream *ss);

  // The release that ships per-pool num_zones. The update that raises
  // require_osd_release to it sets the OSDMap flag stretch_zones; until
  // then the monitors keep the behavior of earlier releases.
  static constexpr ceph_release_t NUM_ZONES_RELEASE = ceph_release_t::vampire;

  // The first release whose OSDs can support sparse reads. Sparse reads
  // arrive within a release, so not every OSD of this release supports them.
  // `ceph osd require-osd-release <release>` with this release or a later one
  // sets the OSDMap flag sparse_reads (even when require_osd_release is
  // already that release) once every up OSD has the SPARSE_READS feature bit.
  // From then on, an OSD without the feature bit is refused at boot and
  // marked down.
  static constexpr ceph_release_t SPARSE_READS_RELEASE =
    ceph_release_t::umbrella;
  // The OSDs that exist (up or down, not destroyed) and have not recorded
  // every bit of feature_mask. A down OSD keeps its last-known features; an
  // OSD that has never booted has none.
  static std::vector<int> osds_lacking_feature(const OSDMap& map,
                                               uint64_t feature_mask);
  // Lists osds with their state, e.g. "osd.1 (up), osd.5 (down),
  // osd.7 (never booted)", for the reply to `ceph osd require-osd-release`
  static std::string describe_osds(const OSDMap& map,
                                   const std::vector<int>& osds);
  // the pending update enables sparse reads
  bool sparse_reads_commit_pending() const {
    return !osdmap.sparse_reads() &&
           pending_inc.new_flags >= 0 &&
           (pending_inc.new_flags & CEPH_OSDMAP_SPARSE_READS);
  }
  // The sparse reads checks of `ceph osd require-osd-release <rel>`, for a
  // rel that enables sparse reads: every monitor in the quorum must support
  // them (never bypassed), and so must every up OSD (skipped with sure).
  // Returns 0, or an error with the reason in ss.
  int check_enable_sparse_reads(bool sure, std::ostream& ss) const;

  // Whether p gets FLAG_SUPPORTS_SPARSE_READS once sparse reads are committed:
  // replicated pools, and EC pools with optimizations (not crimson).
  static bool pool_gets_sparse_reads(const pg_pool_t& p) {
    return p.can_support_sparse_reads();
  }
  // Sets the flags a pool gets when sparse reads are enabled for it:
  // FLAG_SUPPORTS_SPARSE_READS, and FLAG_PRESERVE_ALLOCATION on erasure coded
  // pools. Only for pools where pool_gets_sparse_reads().
  static void set_sparse_reads_flags(pg_pool_t& p) {
    p.set_flag(pg_pool_t::FLAG_SUPPORTS_SPARSE_READS);
    if (p.is_erasure()) {
      p.enable_track_zero_blocks();
    }
  }
  // Adds the sparse reads flags when sparse reads are committed this epoch.
  static void enable_sparse_reads_at_commit(const OSDMap& tmp,
                                            OSDMap::Incremental& inc);
  bool num_zones_supported() const {
    return osdmap.stretch_zones();
  }
  // the pending update commits the upgrade
  bool num_zones_commit_pending() const {
    return !num_zones_supported() &&
           osdmap.require_osd_release < NUM_ZONES_RELEASE &&
           pending_inc.new_require_osd_release >= NUM_ZONES_RELEASE;
  }
  // Returns why an OSD advertising these features cannot join the cluster,
  // or an empty string if it can. It is refused when it would judge the
  // osdmaps by the rules of an earlier release: its features must satisfy
  // the given require_osd_release, and must include OSD_STRETCH_ZONES if
  // stretch_zones is set (pools over zones committed), and SPARSE_READS if
  // sparse_reads is set (sparse reads enabled).
  static std::string why_osd_cannot_join(uint64_t features,
                                         ceph_release_t release,
                                         bool stretch_zones,
                                         bool sparse_reads);
  // the same at the committed osdmap, or with the pending update applied
  std::string why_osd_cannot_join(uint64_t features,
                                  bool pending = false) const;
  void mark_down_osds_that_cannot_join(ceph_release_t release,
                                       bool stretch_zones,
                                       bool sparse_reads);
  // What check_pool_params() needs from this cluster, with crush as its
  // CRUSH map. crush must outlive the result.
  PoolCreateCluster pool_create_cluster(CrushWrapper& crush);
  bool crush_rule_removal_pending(const std::string& rule_name, int rule_id);

  // -EINVAL unless rule places a pool over zones in num_zones buckets of the
  // zone type, with its share of size in each.
  int check_rule_places_pool(int rule, unsigned pool_type, int64_t num_zones,
                             const std::string& zone_failure_domain,
                             unsigned size, std::ostream *ss);
  // Whether a rule can serve a new pool: a rule of the pool's type that, for
  // more than one zone, divides the cluster as the pool's zones would.
  // A zone_size other than 0 is the number of items each zone must get.
  static bool crush_rule_suits_pool(
      CrushWrapper& crush,
      int64_t rule,
      int pool_type,
      int64_t num_zones,
      const std::string& zone_failure_domain,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      unsigned zone_size = 0);

  // The number of items a rule places in each bucket of zone_type for a
  // pool of the given size, or -1 if the zones do not all get the same.
  static int rule_items_per_zone(
      const CrushWrapper& crush,
      int rule,
      int zone_type,
      unsigned size);

  // The reason why a command waits for the upgrade to be committed.
  static std::string num_zones_upgrade_hint();

  // The pool creation defaults that the stretch mode commands write: the
  // zone count and replicas per zone, and the zone failure domain unless it
  // is empty.
  static std::map<std::string, std::string> stretch_pool_defaults(
      int num_zones, int replica, const std::string& zone_failure_domain);

  // The pool creation defaults that global stretch mode of an earlier
  // release becomes when the upgrade is committed; none without stretch mode.
  static std::map<std::string, std::string> stretch_mode_defaults_at_commit(
      bool stretch_mode_enabled,
      const CrushWrapper& crush,
      int stretch_mode_bucket,
      uint64_t stretch_pool_size);

  // Set the default EC profile, the template of generated profiles, and
  // propose it.
  void propose_default_profile(
      const std::map<std::string, std::string>& profile);

  // The data and coding chunk counts of profile's plugin.
  int profile_chunk_counts(const std::map<std::string, std::string>& profile,
                           unsigned *k, unsigned *m, std::ostream *ss) const;

  // The name for a pool's own copy of a profile with these contents: base,
  // else the first base-<n>, that lookup finds free or holding the same
  // contents.
  static std::string profile_copy_name(
      const std::string& base,
      const std::map<std::string, std::string>& contents,
      const std::function<const std::map<std::string, std::string>*(
        const std::string&)>& lookup);

  // At the upgrade commit: every EC pool that refers to the default profile
  // gets a verbatim copy of its own, in the pending OSDMap.
  void copy_default_profile_to_pools();

  // What ceph mon enable_stretch_mode or disable_stretch_mode does to a pool.
  enum class StretchModeChange {
    STRETCH,    // num_zones 1 to 2
    REPLICA,    // stays at num_zones 2 with a new replica count
    UNSTRETCH,  // num_zones 2 to 1
  };
  static constexpr int STRETCH_MODE_REPLICA = 2;
  static constexpr int LOCAL_REPLICA = 3;

  static std::map<int64_t, StretchModeChange> plan_stretch_mode_changes(
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools, bool enable);

  // The checks of ceph mon enable_stretch_mode that need no cluster state
  // other than the CRUSH map and the pools.
  static int validate_enable_stretch_mode(
      CrushWrapper& crush,
      const mempool::osdmap::map<int64_t, std::string>& pool_names,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      const std::string& new_crush_rule,
      const std::string& dividing_bucket,
      std::ostream *ss);

  // The checks of ceph mon disable_stretch_mode that need no cluster state
  // other than the CRUSH map, the pools and whether stretch mode recovers.
  static int validate_disable_stretch_mode(
      const CrushWrapper& crush,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      const std::string& crush_rule,
      bool recovering,
      std::ostream *ss);

  // ceph osd pool stretch set takes min_size as a total over all copies, as
  // earlier releases do, from 1 to size; 0 or a negative error.
  static int stretch_set_min_size(int64_t min_size, int64_t size,
                                  std::ostream *ss);

  // Whether ceph osd pool stretch unset may clear the stretch values of an
  // EC pool with k data chunks and k_plus_m chunks, giving it size and
  // min_size.
  static int check_stretch_unset_ec(const std::string& pool_name,
                                    int num_zones, int k, int k_plus_m,
                                    int64_t size, int64_t min_size,
                                    std::ostream *ss);

  // ceph mon enable_stretch_mode and disable_stretch_mode once the upgrade
  // is committed: change every pool as ceph osd pool set num_zones does and
  // set the pool creation defaults. -EAGAIN when CRUSH rules were created
  // and the command must be retried once they are committed.
  int enable_stretch_mode(std::ostream& ss,
                          const std::string& tiebreaker_mon,
                          const std::string& dividing_bucket,
                          const std::string& new_crush_rule);
  int disable_stretch_mode(std::ostream& ss, const std::string& crush_rule);

  /**
  *
  * Set all stretch mode values of all pools back to pre-stretch mode values.
  * Set all stretch mode values of OSDMap back to pre-stretch mode values.
  * If crush_rule is not empty, set the crush rule to that value, else use
  * the default replicated crush rule.
  * @param ss: a stringstream to write errors into
  * @param errcode: filled with -errno if there's a problem
  * @param crush_rule: the crush rule that will used after disabling stretch mode
  */
  void try_disable_stretch_mode(std::stringstream& ss,
          bool *okay,
          int *errcode,
          const std::string& crush_rule);
  /**
   * Check the input dead_buckets mapping (buckets->dead monitors) to see
   * if the OSDs are also down. If so, fill in really_down_buckets and
   * really_down_mons and return true; else return false.
   */
  bool check_for_dead_crush_zones(const std::map<std::string,std::set<std::string>>& dead_buckets,
				  std::set<int> *really_down_buckets,
				  std::set<std::string> *really_down_mons);
  /**
   * Set degraded mode in the OSDMap, adding the given dead buckets to the dead set
   * and using the live_zones (should presently be size 1)
   */
  void trigger_degraded_stretch_mode(const std::set<int>& dead_buckets,
				     const std::set<std::string>& live_zones);
  /**
   * This is just to maintain stretch_recovery_triggered; below
   */
  void set_degraded_stretch_mode();
  /**
   * Set recovery stretch mode in the OSDMap, resetting pool size back to normal
   */
  void trigger_recovery_stretch_mode();
  /**
   * This is just to maintain stretch_recovery_triggered; below
   */
  void set_recovery_stretch_mode();
  /**
   * This is just to maintain stretch_recovery_triggered; below
   */
  void set_healthy_stretch_mode();
  /**
   * Tells the OSD there's a new pg digest, in case it's interested.
   * (It's interested when in recovering stretch mode.)
   */
  void notify_new_pg_digest();
  /**
   * Check if we can exit recovery stretch mode and go back to normal.
   * @param force If true, we will force the exit through once it is legal,
   * without regard to the reported PG status.
   */
  void try_end_recovery_stretch_mode(bool force);
  /**
   * Sets the osdmap and pg_pool_t values back to healthy stretch mode status.
   */
  void trigger_healthy_stretch_mode();
  /**
   * Update each pool that is stretched once inc is applied, including
   * pools that inc creates or changes, for a stretch mode transition:
   * force an op resend and, if bucket_count is non-zero, set the peering
   * bucket count and mandatory member. A pool of one zone, whose min_size
   * counts all its copies as in earlier releases, also has min_size halved
   * when a zone is lost and set to mon_stretch_pool_min_size once healthy,
   * as earlier releases did.
   */
  static void apply_stretch_transition_to_pools(
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      OSDMap::Incremental& inc,
      uint32_t bucket_count = 0,
      int mandatory_member = CRUSH_ITEM_NONE);
  /**
   * In the update that commits the upgrade, with tmp the OSDMap once inc
   * is applied: give each pool of global stretch mode that has its copies
   * evenly in its two zones two zones and min_size per zone, and force an
   * op resend on every stretch pool, as the peering rules change.
   */
  static void convert_stretch_pools_at_commit(
      const OSDMap& tmp,
      OSDMap::Incremental& inc,
      unsigned stretch_pool_min_size);
  // Whether convert_stretch_pools_at_commit() gives pool p two zones
  static bool converts_at_commit(const OSDMap& osdmap, const pg_pool_t& p);
  // Whether p is a pool of global stretch mode that keeps one zone at the
  // commit, or kept it
  static bool keeps_one_zone(const OSDMap& osdmap, const pg_pool_t& p);
  // Refuse disable_stretch_mode while a pool kept one zone at the commit,
  // as the disable would leave it stretched
  static int check_disable_leaves_no_stretch_pool(const OSDMap& osdmap,
                                                  std::ostream *ss);
  /**
   * Warn about the pools of global stretch mode that keep one zone at the
   * commit: before it, while they can still be changed, and after it, until
   * they are given two zones.
   */
  static void check_unconverted_stretch_pools(const OSDMap& osdmap,
                                              health_check_map_t* checks);
  /**
   * Obtain the crush rule being used for stretch pools.
   * Note that right now this is heuristic and simply selects the
   * most-used rule on replicated stretch pools.
   * @return the crush rule ID, or a negative errno
   */
  int get_replicated_stretch_crush_rule();
private:
  utime_t stretch_recovery_triggered; // what time we committed a switch to recovery mode
};

#endif
