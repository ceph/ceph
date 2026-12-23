// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <expected>
#include <boost/intrusive/list.hpp>
#include <utility>
#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "common/ceph_time.h"
#include "common/sharedptr_registry.hpp"
#include "erasure-code/ErasureCodeInterface.h"
#include "ECUtil.h"
#include "ECTypes.h"
#include "messages/MOSDPGPushReply.h"
#include "msg/MessageRef.h"
#include "osd/ECOmapJournal.h"
#if WITH_CRIMSON
#include "crimson/osd/object_context.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"
#include "osd/osd_op_util.h"


typedef void* OpRequestRef;
typedef crimson::osd::ObjectContextRef ObjectContextRef;
#include "ECTransaction.h"
#else
#include "common/WorkQueue.h"
#endif

#include "ECTransaction.h"
#include "ECExtentCache.h"
#include "ECListener.h"
#include "common/dout.h"

//forward declaration
struct ECBackend;
struct ECSubWrite;
struct ECSubRead;
struct ECSubReadReply;
struct PGLog;
struct RecoveryMessages;

struct ECCommon {
  ECOmapJournal ec_omap_journal;

  explicit ECCommon(const DoutPrefixProvider& dpp) : ec_omap_journal(dpp) {}

  /**
   * ECRecPred
   *
   * Determines whether _have is sufficient to recover an object
   */
  class ECRecPred : public IsPGRecoverablePredicate {
    shard_id_set want;
    const ECUtil::stripe_info_t *sinfo;
    ceph::ErasureCodeInterfaceRef ec_impl;

   public:
    explicit ECRecPred(const ECUtil::stripe_info_t *sinfo,
                       ceph::ErasureCodeInterfaceRef ec_impl) :
      sinfo(sinfo), ec_impl(ec_impl) {
      want.insert_range(shard_id_t(0), sinfo->get_k_plus_m());
    }

    bool operator()(const std::set<pg_shard_t> &_have) const override {
      shard_id_set have;
      for (pg_shard_t p: _have) {
        have.insert(sinfo->get_rel_shard(p.shard));
      }
      shard_id_set min;

      return ec_impl->minimum_to_decode(want, have, min) == 0;
    }
  };

  /**
   * ECReadPred
   *
   * Determines the whether _have is sufficient to read an object
   */
  class ECReadPred : public IsPGReadablePredicate {
    pg_shard_t whoami;
    ECRecPred rec_pred;

   public:
    ECReadPred(
        pg_shard_t whoami,
        const ECUtil::stripe_info_t *sinfo,
        ceph::ErasureCodeInterfaceRef ec_impl) : whoami(whoami), rec_pred(sinfo, ec_impl) {}

    bool operator()(const std::set<pg_shard_t> &_have) const override {
      return _have.count(whoami) && rec_pred(_have);
    }
  };

  struct ec_extent_t {
    int err;
    extent_map emap;
    ECUtil::shard_extent_map_t shard_extent_map;

    void print(std::ostream &os) const {
      os << err << "," << emap;
    }
  };

  using ec_extents_t = std::map<hobject_t, ec_extent_t>;

  static inline const uint32_t scrub_fadvise_flags{
      CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL |
      CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
      CEPH_OSD_OP_FLAG_SCRUB};

  virtual ~ECCommon() = default;

  static bool is_cross_zone(ECListener *parent,
                            const ECUtil::stripe_info_t &sinfo,
                            pg_shard_t peer);

  virtual void handle_sub_write(
      pg_shard_t from,
      OpRequestRef msg,
      ECSubWrite &op,
      const ZTracer::Trace &trace,
      ECListener &eclistener) = 0;

  // Reads the primary's own shard, in order with its sub-writes. The reply must
  // come later, not from inside this call.
  virtual void handle_sub_read_n_reply(
    pg_shard_t from,
    ECSubRead &op,
    const ZTracer::Trace &trace
    ) = 0;

  virtual void objects_read_and_reconstruct(
      const std::map<hobject_t, std::list<ec_align_t>> &reads,
      bool fast_read,
      uint64_t object_size,
      GenContextURef<ec_extents_t&&> &&func) = 0;

  struct shard_read_t {
    extent_set extents;
    pg_shard_t pg_shard;
    bool omap_source = false;
    bool operator==(const shard_read_t &other) const;

    void print(std::ostream &os) const {
      os << "shard_read_t(extents=[" << extents << "]"
          << ", pg_shard=" << pg_shard
          << ", omap_source=" << omap_source
          << ")";
    }
  };

  enum class WantAttrs : bool { No = false, Yes = true };
  enum class WantOmapHeader : bool { No = false, Yes = true };
  enum class WantOmapKeys : bool { No = false, Yes = true };

  struct read_request_t {
    const std::list<ec_align_t> to_read;
    const uint32_t flags = 0;
    ECUtil::shard_extent_set_t shard_want_to_read;
    ECUtil::shard_extent_set_t zeros_for_decode;
    shard_id_map<shard_read_t> shard_reads;
    bool want_attrs = false;
    bool want_omap_header = false;
    bool want_omap_keys = false;
    std::string omap_read_from;
    uint64_t omap_max_bytes = 0;
    uint64_t object_size;
    // Other writes of the object can go to the shards while this read runs.
    // Only so for the read of a partial write: every other read has a lock.
    bool overlaps_writes = false;
    // The number of failed shards when it was started over because of that
    size_t started_over_for = 0;

    read_request_t(
        const std::list<ec_align_t> &to_read,
        const ECUtil::shard_extent_set_t &shard_want_to_read,
        WantAttrs want_attrs, WantOmapHeader want_omap_header, WantOmapKeys want_omap_keys,
        std::string omap_read_from, uint64_t omap_max_bytes, uint64_t object_size) :
      to_read(to_read),
      flags(to_read.front().flags),
      shard_want_to_read(shard_want_to_read),
      zeros_for_decode(shard_want_to_read.get_max_shards()),
      shard_reads(shard_want_to_read.get_max_shards()),
      want_attrs(static_cast<bool>(want_attrs)),
      want_omap_header(static_cast<bool>(want_omap_header)),
      want_omap_keys(static_cast<bool>(want_omap_keys)),
      omap_read_from(std::move(omap_read_from)),
      omap_max_bytes(omap_max_bytes),
      object_size(object_size) {}

    read_request_t(const ECUtil::shard_extent_set_t &shard_want_to_read,
                   WantAttrs want_attrs, WantOmapHeader want_omap_header, WantOmapKeys want_omap_keys,
                   std::string omap_read_from, uint64_t omap_max_bytes, uint64_t object_size) :
      shard_want_to_read(shard_want_to_read),
      zeros_for_decode(shard_want_to_read.get_max_shards()),
      shard_reads(shard_want_to_read.get_max_shards()),
      want_attrs(static_cast<bool>(want_attrs)),
      want_omap_header(static_cast<bool>(want_omap_header)),
      want_omap_keys(static_cast<bool>(want_omap_keys)),
      omap_read_from(std::move(omap_read_from)),
      omap_max_bytes(omap_max_bytes),
      object_size(object_size) {}

    bool operator==(const read_request_t &other) const;

    void print(std::ostream &os) const {
      os << "read_request_t(to_read=[" << to_read << "]"
          << ", flags=" << flags
          << ", shard_want_to_read=" << shard_want_to_read
          << ", zeros_for_decode=" << zeros_for_decode
          << ", shard_reads=" << shard_reads
          << ", want_attrs=" << want_attrs
          << ", want_omap_header=" << want_omap_header
          << ", want_omap_keys=" << want_omap_keys
          << ", omap_read_from=" << omap_read_from
          << ", omap_max_bytes=" << omap_max_bytes
          << ", overlaps_writes=" << overlaps_writes
          << ")";
    }
  };

  virtual void objects_read_and_reconstruct_for_rmw(
      std::map<hobject_t, read_request_t> &&to_read,
      GenContextURef<ec_extents_t&&> &&func) = 0;

  struct ReadOp;
  /**
   * Low level async read mechanism
   *
   * To avoid duplicating the logic for requesting and waiting for
   * multiple object shards, there is a common async read mechanism
   * taking a std::map of hobject_t->read_request_t which defines callbacks
   * taking read_result_ts as arguments.
   *
   * tid_to_read_map gives open read ops.  check_recovery_sources uses
   * shard_to_read_map and ReadOp::source_to_obj to restart reads
   * involving down osds.
   *
   * The user is responsible for specifying replicas on which to read
   * and for reassembling the buffer on the other side since client
   * reads require the original object buffer while recovery only needs
   * the missing pieces.
   *
   * Rather than handling reads on the primary directly, we simply send
   * ourselves a message.  This avoids a dedicated primary path for that
   * part.
   */
  struct read_result_t {
    int r;
    std::map<pg_shard_t, int> errors;
    std::optional<std::map<std::string, ceph::buffer::list, std::less<>>> attrs;
    std::optional<ceph::buffer::list> omap_header;
    std::optional<std::map<std::string, ceph::buffer::list>> omap_entries;
    bool omap_complete = false;
    ECUtil::shard_extent_map_t buffers_read;
    ECUtil::shard_extent_set_t processed_read_requests;
    shard_id_set zero_length_reads;

    read_result_t(const ECUtil::stripe_info_t *sinfo) :
      r(0), buffers_read(sinfo),
      processed_read_requests(sinfo->get_k_plus_m()) {}

    void print(std::ostream &os) const {
      os << "read_result_t(r=" << r << ", errors=" << errors;
      if (attrs) {
        os << ", attrs=" << *(attrs);
      } else {
        os << ", noattrs";
      }
      if (omap_header) {
        os << ", omap_header=" << *(omap_header);
      } else {
        os << ", no_omap_header";
      }
      if (omap_entries) {
        os << ", omap_entries_len=" << omap_entries->size();
      } else {
        os << ", no_omap_entries";
      }
      os << ", omap_complete=" << omap_complete;
      os << ", buffers_read=" << buffers_read;
      os << ", processed_read_requests=" << processed_read_requests;
      os << ", zero_length_reads=" << zero_length_reads << ")";
    }
  };

  struct ReadCompleter {
    virtual void finish_single_request(
        const hobject_t &hoid,
        read_result_t &&res,
        ECCommon::read_request_t &req) = 0;

    virtual void finish(int priority) && = 0;

    virtual ~ReadCompleter() = default;
  };

  friend struct CallClientContexts;

  struct ClientAsyncReadStatus {
    unsigned objects_to_read;
    GenContextURef<ec_extents_t&&> func;
    ec_extents_t results;

    explicit ClientAsyncReadStatus(
        unsigned objects_to_read,
        GenContextURef<ec_extents_t&&> &&func)
      : objects_to_read(objects_to_read), func(std::move(func)) {}

    void complete_object(
        const hobject_t &hoid,
        int err,
        extent_map &&buffers,
        ECUtil::shard_extent_map_t &&shard_extent_map) {
      ceph_assert(objects_to_read);
      --objects_to_read;
      ceph_assert(!results.contains(hoid));
      results.emplace(hoid, ec_extent_t{
                        err, std::move(buffers),
                        std::move(shard_extent_map)
                      });
    }

    bool is_complete() const {
      return objects_to_read == 0;
    }

    void run() {
      func.release()->complete(std::move(results));
    }
  };

  struct ReadOp {
    int priority;
    ceph_tid_t tid;
    OpRequestRef op; // may be null if not on behalf of a client
    // True if redundant reads are issued, false otherwise,
    // this is useful to tradeoff some resources (redundant ops) for
    // low latency read, especially on relatively idle cluster
    bool do_redundant_reads;
    // True if reading for recovery which could possibly reading only a subset
    // of the available shards.
    bool for_recovery;
    std::unique_ptr<ReadCompleter> on_complete;

    ZTracer::Trace trace;

    std::map<hobject_t, read_request_t> to_read;
    std::map<hobject_t, read_result_t> complete;

    std::map<hobject_t, std::set<pg_shard_t>> obj_to_source;
    std::map<pg_shard_t, std::set<hobject_t>> source_to_obj;

    void dump(ceph::Formatter *f) const;

    std::set<pg_shard_t> in_progress;

    std::list<ECUtil::log_entry_t> debug_log;

    // Recorded at dispatch time for cross-zone shard read latency tracking
    std::map<pg_shard_t, utime_t> cross_zone_read_dispatch_time;

    ReadOp(
        int priority,
        ceph_tid_t tid,
        bool do_redundant_reads,
        bool for_recovery,
        std::unique_ptr<ReadCompleter> _on_complete,
        std::map<hobject_t, read_request_t> &&_to_read)
      : priority(priority),
        tid(tid),
        do_redundant_reads(do_redundant_reads),
        for_recovery(for_recovery),
        on_complete(std::move(_on_complete)),
        to_read(std::move(_to_read)) {}

    ReadOp() = delete;
    ReadOp(const ReadOp &) = delete; // due to on_complete being unique_ptr
    ReadOp(ReadOp &&) = default;

    void print(std::ostream &os) const {
      os << "ReadOp(tid=" << tid;
#ifndef WITH_CRIMSON
      if (op && op->get_req()) {
        os << ", op=";
        op->get_req()->print(os);
      }
#endif
      os << ", to_read=" << to_read << ", complete=" << complete
          << ", priority=" << priority << ", obj_to_source=" << obj_to_source
          << ", source_to_obj=" << source_to_obj << ", in_progress=" <<
          in_progress
          << ", debug_log=" << debug_log << ")";
    }
  };

  /**
   * Fold one shard's reply to an EC sub-read into the results of its read
   * op: the buffers read, the extents read, the attrs, the omap and the
   * errors. The caller then decides whether the op has what it needs to
   * complete. Shared by the classic and the crimson OSD, so that their
   * reply handlers cannot drift apart. Defined in ECReadReply.cc, which
   * needs nothing else from ECCommon.cc.
   */
  static void merge_sub_read_reply(
    const ECUtil::stripe_info_t &sinfo,
    bool supports_omap,
    ECSubReadReply &reply,
    std::map<hobject_t, read_request_t> &to_read,
    std::map<hobject_t, read_result_t> &complete,
    std::list<ECUtil::log_entry_t> &debug_log,
    const DoutPrefixProvider *dpp);

  struct ReadPipeline {
    void objects_read_and_reconstruct(
        const std::map<hobject_t, std::list<ec_align_t>> &reads,
        bool fast_read,
        uint64_t object_size,
        GenContextURef<ec_extents_t&&> &&func);

    void objects_read_and_reconstruct_for_rmw(
        std::map<hobject_t, read_request_t> &&to_read,
        GenContextURef<ECCommon::ec_extents_t&&> &&func);

    template <class F, class G>
    void filter_read_op(
        const OSDMapRef &osdmap,
        ReadOp &op,
        F &&on_erase,
        G &&on_schedule_recovery);

    template <class F, class G>
    void check_recovery_sources(
        const OSDMapRef &osdmap,
        F &&on_erase,
        G &&on_schedule_recovery);

    void complete_read_op(ReadOp &&rop);

    void start_read_op(
        int priority,
        std::map<hobject_t, read_request_t> &to_read,
        bool do_redundant_reads,
        bool for_recovery,
        std::unique_ptr<ReadCompleter> on_complete);

    void do_read_op(ReadOp &rop);

    int send_all_remaining_reads(
        const hobject_t &hoid,
        ReadOp &rop);

    void on_change();

    void kick_reads();

    std::map<ceph_tid_t, ReadOp> tid_to_read_map;
    std::map<pg_shard_t, std::set<ceph_tid_t>> shard_to_read_map;
    std::list<ClientAsyncReadStatus> in_progress_client_reads;

    CephContext *cct;
    ceph::ErasureCodeInterfaceRef ec_impl;
    const ECUtil::stripe_info_t &sinfo;
    // TODO: lay an interface down here
    ECListener *parent;
    // Does the reads of the own shard. Only a unit test can do without.
    ECCommon *ec_backend;

    ECListener *get_parent() const { return parent; }

    const OSDMapRef &get_osdmap() const {
      return get_parent()->pgb_get_osdmap();
    }

    epoch_t get_osdmap_epoch() const {
      return get_parent()->pgb_get_osdmap_epoch();
    }

    const pg_info_t &get_info() const { return get_parent()->get_info(); }

    ReadPipeline(CephContext *cct,
                 ceph::ErasureCodeInterfaceRef ec_impl,
                 const ECUtil::stripe_info_t &sinfo,
                 ECListener *parent,
                 ECCommon *ec_backend = nullptr)
      : cct(cct),
        ec_impl(std::move(ec_impl)),
        sinfo(sinfo),
        parent(parent),
        ec_backend(ec_backend) {}

    /**
     * While get_want_to_read_shards creates a want_to_read based on the EC
     * plugin's all get_data_chunk_count() (full stripe), this method
     * inserts only the chunks actually necessary to read the length of data.
     * That is, we can do so called "partial read" -- fetch subset of stripe.
     *
     * Like in get_want_to_read_shards, we check the plugin's mapping.
     *
     */
    void get_min_want_to_read_shards(
        const ec_align_t &to_read, ///< [in]
        ECUtil::shard_extent_set_t &want_shard_reads); ///< [out]

    int get_remaining_shards(
        const hobject_t &hoid,
        read_result_t &read_result,
        read_request_t &read_request,
        bool for_recovery,
        bool want_attrs,
        bool want_omap_header,
        bool want_omap_keys);

    /**
     * Ensures a primary-capable shard with clean omap is present in shard_reads.
     *
     * @param error_shards Optional set of shards with errors to exclude
     * @return 0 on success, -EIO if no suitable shard found
     */
    int ensure_primary_shard_for_omap(
        const hobject_t &hoid,
        read_request_t &read_request,
        bool for_recovery,
        const std::optional<std::set<pg_shard_t>> &error_shards = std::nullopt);

    void get_all_avail_shards(
        const hobject_t &hoid,
        shard_id_set &have,
        shard_id_map<pg_shard_t> &shards,
        bool for_recovery,
        int local_zone,
        bool allow_remote_zone,
        const std::optional<std::set<pg_shard_t>> &error_shards = std::nullopt);

    std::pair<const shard_id_set, const shard_id_set> get_readable_writable_shard_id_sets();

    friend struct FinishReadOp;

    void get_want_to_read_shards(
        const std::list<ec_align_t> &to_read,
        ECUtil::shard_extent_set_t &want_shard_reads);

    void get_want_to_read_all_shards(
        const std::list<ec_align_t> &to_read,
        ECUtil::shard_extent_set_t &want_shard_reads);
    void create_parity_read_buffer(
        ECUtil::shard_extent_map_t buffers_read,
        ec_align_t read,
        bufferlist *outbl);
    /// Helper function to select available shards for reading
    std::expected<std::tuple<shard_id_set, shard_id_map<pg_shard_t>, shard_id_set>, int>
    select_shards_for_read(
        const hobject_t &hoid,
        const shard_id_set &want,
        bool for_recovery,
        bool allow_remote_zone,
        const std::optional<std::set<pg_shard_t>> &error_shards);

    /// Returns to_read replicas sufficient to reconstruct want
    int get_min_avail_to_read_shards(
        const hobject_t &hoid, ///< [in] object
        bool for_recovery, ///< [in] true if we may use non-acting replicas
        bool do_redundant_reads,
        ///< [in] true if we want to issue redundant reads to reduce latency
        read_request_t &read_request,
        ///< [out] shard_reads to read
        const std::optional<std::set<pg_shard_t>> &error_shards = std::nullopt
        //< [in] Shards where reads have failed (optional)
      ); ///< @return error code, 0 on success

    void handle_sub_read_n_reply(
      pg_shard_t from,
      ECSubRead &op,
      const ZTracer::Trace &trace) {
      ceph_assert(ec_backend);
      ec_backend->handle_sub_read_n_reply(from, op, trace);
    }
  };

  /**
   * Client writes
   *
   * ECTransaction is responsible for generating a transaction for
   * each shard to which we need to send the write.  As required
   * by the PGBackend interface, the ECBackend write mechanism
   * passes trim information with the write and last_complete back
   * with the reply.
   *
   * As with client reads, there is a possibility of out-of-order
   * completions. Thus, callbacks and completion are called in order
   * on the writing std::list.
   */

  struct RMWPipeline : ECExtentCache::BackendReadListener {
    struct Op : boost::intrusive::list_base_hook<> {
      /// From submit_transaction caller, describes operation
      hobject_t hoid;
      object_stat_sum_t delta_stats;
      eversion_t version;
      eversion_t trim_to;
      std::optional<pg_hit_set_history_t> updated_hit_set_history;
      std::vector<pg_log_entry_t> log_entries;
      ceph_tid_t tid;
      osd_reqid_t reqid;
      ZTracer::Trace trace;

      /**
       * pg_commited_to
       *
       * Represents a version v such that all v' < v handled by RMWPipeline
       * have fully committed. This may actually lag
       * PeeringState::pg_committed_to if PrimaryLogPG::submit_log_entries
       * submits an out-of-band log update.
       *
       * Soon to be generated internally.
       */
      eversion_t pg_committed_to;

      /// Ancillary also provided from submit_transaction caller
      std::map<hobject_t, ObjectContextRef> obc_map;

      /// Generated internally
      std::set<hobject_t> temp_added;
      std::set<hobject_t> temp_cleared;

      ECTransaction::WritePlan plan;
      bool requires_rmw() const { return !plan.want_read; }

      // must be true if requires_rmw(), must be false if invalidates_cache()
      bool using_cache = true;

      /// In progress read state;
      int pending_cache_ops = 0;
      std::map<hobject_t, ECUtil::shard_extent_map_t> remote_shard_extent_map;

      /// In progress write state.
      int pending_commits = 0;

      // Dispatch time per cross-zone shard sub-write, recorded at send for latency tracking
      std::map<pg_shard_t, utime_t> cross_zone_write_dispatch_time;

      bool write_in_progress() const {
        return pending_commits != 0;
      }

      /// optional, may be null, for tracking purposes
      OpRequestRef client_op;

      /// pin for cache
      std::list<ECExtentCache::OpRef> cache_ops;
      RMWPipeline *pipeline;

      Op(RMWPipeline &pipeline) : tid(), plan(), pipeline(&pipeline) {}
#ifndef WITH_CRIMSON
      Op() : tid(), plan(), pipeline(nullptr) {}
#endif

      /// Callbacks
      Context *on_all_commit = nullptr;

      virtual ~Op() {
        delete on_all_commit;
      }

      virtual void generate_transactions(
          ceph::ErasureCodeInterfaceRef &ec_impl,
          pg_t pgid,
          const ECUtil::stripe_info_t &sinfo,
          std::map<hobject_t, ECUtil::shard_extent_map_t> *written,
          shard_id_map<ceph::os::Transaction> *transactions,
          DoutPrefixProvider *dpp,
          const OSDMapRef &osdmap,
          bool &first_write_in_interval,
          ECOmapJournal &ec_omap_journal) = 0;

      virtual bool skip_transaction(
          std::set<shard_id_t> &pending_roll_forward,
          shard_id_t shard,
          ceph::os::Transaction &transaction) = 0;

      virtual std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) = 0;

      void cache_ready(const hobject_t &oid, const ECUtil::shard_extent_map_t &result) {
        if (!result.empty()) {
          remote_shard_extent_map.insert(std::pair(oid, result));
        }

        if (!--pending_cache_ops) {
          pipeline->cache_ready(*this);
        }
      }

      void print(std::ostream &os) const {
        os << "Op(" << hoid << " v=" << version << " tt=" << trim_to
            << " tid=" << tid << " reqid=" << reqid;
#ifndef WITH_CRIMSON
        if (client_op && client_op->get_req()) {
          os << " client_op=";
          client_op->get_req()->print(os);
        }
#endif
        os << " pg_committed_to=" << pg_committed_to
            << " temp_added=" << temp_added
            << " temp_cleared=" << temp_cleared
            << " remote_read_result=" << remote_shard_extent_map
            << " pending_commits=" << pending_commits
            << " plans=" << plan
            << ")";
      }
    };

    void backend_read(hobject_t oid, ECUtil::shard_extent_set_t const &request,
                      uint64_t object_size) override {
      std::map<hobject_t, read_request_t> to_read;
      to_read.emplace(
        oid,
        read_request_t(
          request, WantAttrs::No, WantOmapHeader::No, WantOmapKeys::No,
          "", 0, object_size
        )
      );

      objects_read_async_no_cache(
        std::move(to_read),
        [this](ec_extents_t &&results) {
          for (auto &&[oid, result]: results) {
            if (result.err) {
              read_failed(oid, result.err);
            } else {
              extent_cache.read_done(oid, std::move(result.shard_extent_map));
            }
          }
        });
    }

    using OpRef = std::shared_ptr<Op>;

    std::map<ceph_tid_t, OpRef> tid_to_op_map; /// Owns Op structure

    std::list<OpRef> waiting_commit;
    eversion_t completed_to;
    eversion_t committed_to;
    void start_rmw(OpRef op);
    void read_failed(const hobject_t &oid, int err);
    void cache_ready(Op &op);
    void try_finish_rmw();
    void finish_rmw(OpRef const &op);

    void on_change();
    void on_change2();
    void call_write_ordered(std::function<void(void)> &&cb);

    CephContext *cct;
    ECListener *get_parent() const { return parent; }

    const OSDMapRef &get_osdmap() const {
      return get_parent()->pgb_get_osdmap();
    }

    epoch_t get_osdmap_epoch() const {
      return get_parent()->pgb_get_osdmap_epoch();
    }

    const pg_info_t &get_info() const { return get_parent()->get_info(); }

    template <typename Func>
    void objects_read_async_no_cache(
        std::map<hobject_t, read_request_t> &&to_read,
        Func &&on_complete) {
      ec_backend.objects_read_and_reconstruct_for_rmw(
        std::move(to_read),
        make_gen_lambda_context<
          ECCommon::ec_extents_t&&, Func>(
          std::forward<Func>(on_complete)));
    }

    void handle_sub_write(
        pg_shard_t from,
        OpRequestRef msg,
        ECSubWrite &op,
        const ZTracer::Trace &trace) const {
      ec_backend.handle_sub_write(from, std::move(msg), op, trace,
                                  *get_parent());
    }

    // end of iface

    // Set of shards that will need a dummy transaction for the final
    // roll forward
    std::set<shard_id_t> pending_roll_forward;

    ceph::ErasureCodeInterfaceRef ec_impl;
    const ECUtil::stripe_info_t &sinfo;
    ECListener *parent;
    ECCommon &ec_backend;
    ECExtentCache extent_cache;
    uint64_t ec_pdw_write_mode;
    bool next_write_all_shards = false;

    // Set by on_change, forces first write in each interval to be
    // a full write to avoid PWLC spanning intervals. Fixes
    // https://tracker.ceph.com/issues/73891
    bool first_write_in_interval = false;

    /* Read errors
     *
     * A write that has to read first already has its version when it reads,
     * and later writes build on it. If too few shards can be read, it can
     * neither be done nor fail. No shard has seen it yet, so read_failed()
     * asks for a new interval: on_change() drops the write and all that are
     * queued behind it, and the clients' ops are executed again.
     *
     * The op would only fail again. So for some time after an error the
     * primary checks each write before it gets a version: it reads what the
     * write needs (check_reads()), and if that fails, so does the op, with
     * nothing but an error entry in the log.
     *
     * The check is for all objects of the PG, not only for those that had an
     * error. Bad objects seldom come alone, and each one that is not known
     * yet would cost a new interval, which stops all I/O of the PG.
     *
     * It is limited in time (osd_ec_rmw_read_check_period) because it is not
     * free: such a write reads twice, and has its object for itself
     * meanwhile. The time starts with the first write after the new interval,
     * and again with every error that a check finds. So a PG has at most one
     * new interval per period, however many of its objects are bad. The
     * exceptions are a shard that fails between the check and the write, a
     * write of the OSD itself, which nothing checks, and a new primary, which
     * does not know of the errors.
     */
    /// max() until the first write after a new interval that this asked for
    ceph::coarse_mono_time check_reads_until;
    // Set by read_failed(): the writes of this interval are lost, so there
    // is nothing to check, and no reason to ask for a new interval again.
    bool new_interval_requested = false;

    void start_checking_reads();

    /// Must a write be checked before it gets a version? It then needs an
    /// exclusive lock: a check does not see the writes that are in flight.
    bool reads_must_be_checked() const {
      return !new_interval_requested &&
        ceph::coarse_mono_clock::now() < check_reads_until;
    }

    /// Read what the writes of the plan have to read first, and drop the
    /// data. on_checked gets 0 or a negative error, as other reads do: in
    /// the order of the calls, after this returned, and never if the
    /// interval changes before.
    /// @return false if they do not read; on_checked is then not called
    bool check_reads(const ECTransaction::WritePlan &plan,
                     std::function<void(int)> &&on_checked);

    RMWPipeline(CephContext *cct,
                ceph::ErasureCodeInterfaceRef ec_impl,
                const ECUtil::stripe_info_t &sinfo,
                ECListener *parent,
                ECCommon &ec_backend,
                ECExtentCache::LRU &ec_extent_cache_lru)
      : cct(cct),
        ec_impl(std::move(ec_impl)),
        sinfo(sinfo),
        parent(parent),
        ec_backend(ec_backend),
        extent_cache(*this, ec_extent_cache_lru, sinfo, cct),
        ec_pdw_write_mode(cct->_conf.get_val<uint64_t>("ec_pdw_write_mode")) {}
  };


  /**
   * Recovery
   *
   * Recovery uses the same underlying read mechanism as client reads
   * with the slight difference that recovery reads may come from non
   * acting shards.  Thus, check_recovery_sources may wind up calling
   * cancel_pull for a read originating with RecoveryOp.
   *
   * The recovery process is expressed as a state machine:
   * - IDLE: Nothing is currently in progress, reads will be started and
   *         we will transition to READING
   * - READING: We are awaiting a pending read op.  Once complete, we will
   *            decode the buffers and proceed to WRITING
   * - WRITING: We are awaiting a completed push.  Once complete, we will
   *            either transition to COMPLETE or to IDLE to continue.
   * - COMPLETE: complete
   *
   * We use the existing Push and PushReply messages and structures to
   * handle actually shuffling the data over to the replicas.  recovery_info
   * and recovery_progress are expressed in terms of the logical offset
   * space except for data_included which is in terms of the chunked object
   * space (to match the passed buffer).
   *
   * xattrs are requested on the first read and used to initialize the
   * object_context if missing on completion of the first read.
   *
   * In order to batch up reads and writes, we batch Push, PushReply,
   * Transaction, and reads in a RecoveryMessages object which is passed
   * among the recovery methods.
   */
 public:
  struct RecoveryBackend {
    CephContext *cct;
    const coll_t &coll;
    ceph::ErasureCodeInterfaceRef ec_impl;
    const ECUtil::stripe_info_t &sinfo;
    ReadPipeline &read_pipeline;
    // TODO: lay an interface down here
    ECListener *parent;

    ECListener *get_parent() const { return parent; }

    const OSDMapRef &get_osdmap() const {
      return get_parent()->pgb_get_osdmap();
    }

    epoch_t get_osdmap_epoch() const {
      return get_parent()->pgb_get_osdmap_epoch();
    }

    const pg_info_t &get_info() { return get_parent()->get_info(); }
    void add_temp_obj(const hobject_t &oid) { get_parent()->add_temp_obj(oid); }

    void clear_temp_obj(const hobject_t &oid) {
      get_parent()->clear_temp_obj(oid);
    }

    RecoveryBackend(CephContext *cct,
                    const coll_t &coll,
                    ceph::ErasureCodeInterfaceRef ec_impl,
                    const ECUtil::stripe_info_t &sinfo,
                    ReadPipeline &read_pipeline,
                    ECListener *parent);

    struct RecoveryOp {
      hobject_t hoid;
      eversion_t v;
      std::set<pg_shard_t> missing_on;
      shard_id_set missing_on_shards;

      ObjectRecoveryInfo recovery_info;
      ObjectRecoveryProgress recovery_progress;

      enum state_t { IDLE, READING, WRITING, COMPLETE } state;

      static const char *tostr(state_t state) {
        switch (state) {
        case RecoveryOp::IDLE:
          return "IDLE";
        case RecoveryOp::READING:
          return "READING";
        case RecoveryOp::WRITING:
          return "WRITING";
        case RecoveryOp::COMPLETE:
          return "COMPLETE";
        default:
          ceph_abort();
          return "";
        }
      }

      // must be filled if state == WRITING
      std::optional<ECUtil::shard_extent_map_t> returned_data;
      std::map<std::string, ceph::buffer::list, std::less<>> xattrs;
      std::optional<ceph::buffer::list> omap_header;
      std::optional<std::map<std::string, ceph::buffer::list>> omap_entries;
      
      ObjectContextRef obc;
      // obc holds the object info of the version being recovered. The
      // classic OSD passes no obc when the primary is missing the object;
      // crimson passes the primary's own, which then describes an older
      // version or no object at all, until the first read brings the
      // attrs.
      bool obc_current = false;
      std::set<pg_shard_t> waiting_on_pushes;

      // Dispatch time per cross-zone shard push, recorded at send for latency tracking
      std::map<pg_shard_t, utime_t> cross_zone_recovery_push_dispatch_time;

      void dump(ceph::Formatter *f) const;

      RecoveryOp() : state(IDLE) {}

      void print(std::ostream &os) const {
        os << "RecoveryOp("
            << "hoid=" << hoid
            << " v=" << v
            << " missing_on=" << missing_on
            << " missing_on_shards=" << missing_on_shards
            << " recovery_info=" << recovery_info
            << " recovery_progress=" << recovery_progress
#ifndef WITH_CRIMSON
            << " obc refcount=" << obc.use_count()
#else
            << " obc refcount=" << obc->get_use_count()
#endif
            << " obc_current=" << obc_current
            << " state=" << ECCommon::RecoveryBackend::RecoveryOp::tostr(state)
            << " waiting_on_pushes=" << waiting_on_pushes
            << ")";
      }
    };

    std::map<hobject_t, RecoveryOp> recovery_ops;

    uint64_t get_recovery_chunk_size() const {
      return round_up_to(cct->_conf->osd_recovery_max_chunk,
                         sinfo.get_stripe_width());
    }

    virtual ~RecoveryBackend() = default;
    virtual void commit_txn_send_replies(
        ceph::os::Transaction &&txn,
        std::map<int, MOSDPGPushReply*> replies) = 0;
    virtual void maybe_load_obc(
      const std::map<std::string, ceph::bufferlist, std::less<>> &raw_attrs,
      RecoveryOp &op) = 0;
    void dispatch_recovery_messages(RecoveryMessages &m, int priority);

    RecoveryBackend::RecoveryOp recover_object(
        const hobject_t &hoid,
        eversion_t v,
        ObjectContextRef head,
        ObjectContextRef obc);
    void continue_recovery_op(
        RecoveryBackend::RecoveryOp &op,
        RecoveryMessages *m);
    void update_object_size_after_read(
        uint64_t size,
        read_result_t &res,
        read_request_t &req);
    void handle_recovery_read_complete(
        const hobject_t &hoid,
        read_result_t &&res,
        read_request_t &req,
        RecoveryMessages *m);
    void handle_recovery_push(
        const PushOp &op,
        RecoveryMessages *m,
        bool is_repair);
    void handle_recovery_push_reply(
        const PushReplyOp &op,
        pg_shard_t from,
        RecoveryMessages *m);
    friend struct RecoveryMessages;
    void _failed_push(const hobject_t &hoid, ECCommon::read_result_t &res);
  };

  static std::optional<object_info_t> get_object_info_from_obc(
      ObjectContextRef &obc_map
    );

  /// new_oi: the object_info of its object after t, if the object's context
  /// does not have it yet
  static ECTransaction::WritePlan get_write_plan(
    const ECUtil::stripe_info_t &sinfo,
    PGTransaction &t,
    ECCommon::ReadPipeline &read_pipeline,
    ECCommon::RMWPipeline &rmw_pipeline,
    DoutPrefixProvider *dpp,
    const object_info_t *new_oi = nullptr);
};

struct RecoveryMessages {
  std::map<hobject_t, ECCommon::read_request_t> recovery_reads;

  void recovery_read(const hobject_t &hoid,
                     const ECCommon::read_request_t &read_request) {
    ceph_assert(!recovery_reads.count(hoid));
    recovery_reads.insert(std::make_pair(hoid, read_request));
  }

  std::map<pg_shard_t, std::vector<PushOp>> pushes;
  std::map<pg_shard_t, std::vector<PushReplyOp>> push_replies;
  ceph::os::Transaction t;
};

template <>
struct fmt::formatter<ECCommon::read_request_t> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<ECCommon::read_result_t> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<ECCommon::ReadOp> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<ECCommon::RMWPipeline::Op> : fmt::ostream_formatter {};


template <class F, class G>
void ECCommon::ReadPipeline::check_recovery_sources(
    const OSDMapRef &osdmap,
    F &&on_erase,
    G &&on_schedule_recovery
  ) {
  std::set<ceph_tid_t> tids_to_filter;
  for (std::map<pg_shard_t, std::set<ceph_tid_t>>::iterator
       i = shard_to_read_map.begin();
       i != shard_to_read_map.end();) {
    if (osdmap->is_down(i->first.osd)) {
      tids_to_filter.insert(i->second.begin(), i->second.end());
      shard_to_read_map.erase(i++);
    } else {
      ++i;
    }
  }
  for (std::set<ceph_tid_t>::iterator i = tids_to_filter.begin();
       i != tids_to_filter.end();
       ++i) {
    std::map<ceph_tid_t, ReadOp>::iterator j = tid_to_read_map.find(*i);
    ceph_assert(j != tid_to_read_map.end());
    filter_read_op(osdmap, j->second, on_erase, on_schedule_recovery);
  }
}

template <class F, class G>
void ECCommon::ReadPipeline::filter_read_op(
    const OSDMapRef &osdmap,
    ReadOp &op,
    F &&on_erase,
    G &&on_schedule_recovery
  ) {
  std::set<hobject_t> to_cancel;
  for (auto &&[pg_shard, hoid_set] : op.source_to_obj) {
    if (osdmap->is_down(pg_shard.osd)) {
      to_cancel.insert(hoid_set.begin(), hoid_set.end());
      op.in_progress.erase(pg_shard);
    }
  }

  if (to_cancel.empty())
    return;

  for (auto iter = op.source_to_obj.begin();
       iter != op.source_to_obj.end();) {
    auto &[pg_shard, hoid_set] = *iter;
    for (auto &hoid : hoid_set) {
      if (to_cancel.contains(hoid)) {
        hoid_set.erase(hoid);
      }
    }
    if (hoid_set.empty()) {
      op.source_to_obj.erase(iter++);
    } else {
      ceph_assert(!osdmap->is_down(pg_shard.osd));
      ++iter;
    }
  }

  for (auto hoid : to_cancel) {
    get_parent()->cancel_pull(hoid);

    ceph_assert(op.to_read.contains(hoid));
    op.to_read.erase(hoid);
    op.complete.erase(hoid);
    on_erase(hoid);
  }

  if (op.in_progress.empty()) {
    /* This case is odd.  filter_read_op gets called while processing
     * an OSDMap.  Normal, non-recovery reads only happen from acting
     * set osds and backfill targets.  For this op to have had a read source
     * go down and there not be an interval change, it must be part of a pull
     * during log-based recovery.
     *
     * This callback delays calling complete_read_op until later to avoid
     * dealing with recovery while handling an OSDMap.  We assign a
     * cost here of 1 because:
     * 1) This should be very rare, and the operation itself was already
     *    throttled.
     * 2) It shouldn't result in IO, rather it should result in restarting
     *    the pull on the affected objects and pushes from in-memory buffers
     *    on any now complete unaffected objects.
     */
    on_schedule_recovery(op);
  }
}
