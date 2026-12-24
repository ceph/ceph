// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <atomic>
#include <malloc.h>
#include <compare>
#include <deque>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <boost/functional/hash.hpp>
#include <boost/lockfree/queue.hpp>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/context/protected_fixedsize_stack.hpp>
#include "common/ceph_time.h"
#include "common/dout.h"
#include "common/random_string.h"
#include <chrono>
#include <charconv>
#include <fmt/format.h>
#include <future>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include "rgw_sal.h"
#include "rgw_common.h"
#include "rgw_acl.h"
#include "common/ceph_json.h"
#include "common/ceph_crypto.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "rgw_s3vector.h"
#include "rgw_s3vector_background.h"
#include "rgw_s3vector_tier.h"
#include "lancedb.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3vector {

// lock object key prefix/suffix within the vector bucket
// The distributed-lock object is stored under a reserved top-level "directory"
// so it can never collide with (or be enumerated as) LanceDB data. LanceDB only
// treats "<name>.lance/" trees as tables, and stores its data at the dataset
// root (or under "<account>/"); a dot-prefixed reserved dir sits outside both.
static constexpr const char* lock_key_prefix = ".s3v-lock/";
static constexpr const char* lock_key_suffix = ".lock";

// Perf counters for the background rebuild subsystem. These replace the previous
// bespoke "counters since boot" in the admin reply: exposing them through Ceph's
// PerfCounters interface lets the existing collector/prometheus stack scrape them
// and present rates/history. `rebuilds_active` is a gauge (current in-flight
// rebuilds); its peak is derivable via a prometheus max_over_time().
enum {
  l_rgw_s3v_bg_first = 20000,
  l_rgw_s3v_bg_rebuilds_started,
  l_rgw_s3v_bg_rebuilds_completed,
  l_rgw_s3v_bg_rebuilds_failed,
  l_rgw_s3v_bg_rebuilds_active,
  l_rgw_s3v_bg_limit_reached,
  l_rgw_s3v_bg_lock_refresh,
  l_rgw_s3v_bg_lock_lost,
  l_rgw_s3v_bg_lock_refresh_fail,
  l_rgw_s3v_bg_lock_bucket_load_fail,
  // Per-tier operation wall-time (add_time_avg: sum + count ⇒ average and rate).
  // Each measures the LanceDB call for one maintenance primitive, so an operator can
  // see which tier dominates background cost as a table grows (growth model §4/§5).
  l_rgw_s3v_bg_t_rebuild,
  l_rgw_s3v_bg_t_retrain,
  l_rgw_s3v_bg_t_compact,
  l_rgw_s3v_bg_t_prune,
  l_rgw_s3v_bg_t_append,
  l_rgw_s3v_bg_t_merge,
  l_rgw_s3v_bg_t_key_refresh,
  l_rgw_s3v_bg_last,
};


// ============================================================================
// Background rebuild observability (per-instance)
// ============================================================================

// A significant background action, recorded to the in-memory ring buffer.
// These correspond 1:1 to the log points the integration tests used to scrape.
struct rebuild_event_t {
  enum class Type {
    SPAWN, FINISH, LIMIT_REACHED,
    LOCK_REFRESH, LOCK_LOST, LOCK_REFRESH_FAIL,
    // A rebuild could not even attempt the lock because the lock-storage bucket
    // failed to load for a reason other than "it was deleted" (-ENOENT). The
    // index will NOT be rebuilt until the underlying problem is resolved.
    LOCK_BUCKET_LOAD_FAIL,
    // A memory-heavy operation (RETRAIN / full rebuild / first build) was due for
    // this table but vetoed by rgw_s3vector_index_memory_ceiling_mb. The table keeps
    // receiving APPEND/MERGE/COMPACT; operator action is needed for the heavy op.
    MEMORY_CEILING_REACHED
  };
  // Outcome of a FINISH event; NONE for every other event type.
  enum class Result { NONE, SUCCESS, FAILURE, SKIPPED };
  Type type;
  ceph::coarse_real_time timestamp;
  std::string tenant;
  std::string bucket;
  std::string index;
  int active_rebuilds = 0;
  int max_concurrent = 0;
  int duration_ms = 0;
  Result result = Result::NONE;  // meaningful only for FINISH
  std::string tier;              // tier executed (FINISH only; may be empty)
  // Coalescing counter: when the same event (type+bucket+index) fires
  // repeatedly, record_event increments this instead of appending a new entry.
  // Only LOCK_REFRESH / LOCK_REFRESH_FAIL are typically coalesced.
  uint32_t repeat_count = 1;
};

static const char* event_type_to_str(rebuild_event_t::Type t) {
  switch (t) {
    case rebuild_event_t::Type::SPAWN:             return "spawn";
    case rebuild_event_t::Type::FINISH:            return "finish";
    case rebuild_event_t::Type::LIMIT_REACHED:     return "limit_reached";
    case rebuild_event_t::Type::LOCK_REFRESH:      return "lock_refresh";
    case rebuild_event_t::Type::LOCK_LOST:         return "lock_lost";
    case rebuild_event_t::Type::LOCK_REFRESH_FAIL: return "lock_refresh_fail";
    case rebuild_event_t::Type::LOCK_BUCKET_LOAD_FAIL: return "lock_bucket_load_fail";
    case rebuild_event_t::Type::MEMORY_CEILING_REACHED: return "memory_ceiling_reached";
  }
  return "unknown";
}

// External string values are part of the admin status/report API — keep them
// exactly as consumers (tests, tooling) expect: "success"/"failure"/"skipped".
static const char* event_result_to_str(rebuild_event_t::Result r) {
  switch (r) {
    case rebuild_event_t::Result::NONE:    return "";
    case rebuild_event_t::Result::SUCCESS: return "success";
    case rebuild_event_t::Result::FAILURE: return "failure";
    case rebuild_event_t::Result::SKIPPED: return "skipped";
  }
  return "";
}

class Manager : public DoutPrefixProvider {
public:
    //message_t -> pass in empty index name for session messages (can extend to per table sessions in the future if needed)
    // a vector bucket is identified by its namespace (the ID of the account that owns it, or
    // the tenant of its owner), since two namespaces may use the same vector bucket name.
    // the namespace key is bucket_namespace_t::name(); the SAL tenant for the backing
    // bucket/session is bucket_namespace_t::tenant.
    using session_name_t = std::pair<std::string, std::string>; // pair of namespace (name()) and vector bucket name
    // A vector index is identified cluster-wide by (namespace, bucket, index): two
    // namespaces can own same-named buckets/indexes, so the namespace MUST be part of
    // the key — otherwise their mutation counters, local build dedup, distributed lock,
    // and event log all collide. Carries the full bucket_namespace_t so the rebuild
    // path has both the key (ns.name()) and the SAL tenant (ns.tenant).
    struct table_name_t {
      bucket_namespace_t ns;
      std::string bucket;
      std::string index;
      // key identity is (ns.name(), bucket, index); bucket_namespace_t has no
      // comparison operators of its own, so compare/hash on name() explicitly.
      bool operator==(const table_name_t& o) const {
        return ns.name() == o.ns.name() && bucket == o.bucket && index == o.index;
      }
      bool operator<(const table_name_t& o) const {
        if (ns.name() != o.ns.name()) return ns.name() < o.ns.name();
        if (bucket != o.bucket) return bucket < o.bucket;
        return index < o.index;
      }
    };
    struct message_t {
      enum class Op {
        UPDATE,
        REMOVE,
        SESSION_CREATE,
        SESSION_DELETE
      };
      message_t(const bucket_namespace_t& _ns, const std::string& bucket_name, const std::string& index_name, Op _type) :
          ns(_ns), session_name(_ns.name(), bucket_name), table_name{_ns, bucket_name, index_name}, type(_type) {}
      const bucket_namespace_t ns;
      const session_name_t session_name;
      const table_name_t table_name;
      const Op type;
    };
    // boost::hash<table_name_t> extension point (ADL), so the existing
    // boost::hash<table_name_t> hashers on the maps below keep working unchanged.
    friend std::size_t hash_value(const table_name_t& t) {
      std::size_t seed = 0;
      boost::hash_combine(seed, t.ns.name());
      boost::hash_combine(seed, t.bucket);
      boost::hash_combine(seed, t.index);
      return seed;
    }

private:
  // use mmap/mprotect to allocate 128k coroutine stacks
  auto make_stack_allocator() {
    // LanceDB's Rust/tokio runtime needs deep stacks for table open, index
    // stats, and index build operations
//note: without increasing the stack-size it may cause a crash.
    return boost::context::protected_fixedsize_stack{1024*1024};
  }
  using MessageQueue =  boost::lockfree::queue<message_t*, boost::lockfree::fixed_sized<true>>;
  using Executor = boost::asio::io_context::executor_type;
  std::atomic<bool> shutdown{false};
  CephContext* const cct;
  boost::asio::io_context io_context;
  boost::asio::executor_work_guard<Executor> work_guard;
  std::vector<std::thread> workers;
  // The main loop (process_tables) — which refreshes the distributed locks — runs
  // on its OWN io_context serviced by a single dedicated thread, separate from the
  // `io_context` build-worker pool above. This guarantees lock refresh a thread
  // regardless of how many builds are in flight: the synchronous LanceDB FFI build
  // blocks its worker thread for the whole build, so without a dedicated main-loop
  // thread N concurrent builds could consume all N workers and stall refresh,
  // letting another instance reclaim the (now-stale) lock and start a duplicate
  // rebuild of the same index.
  boost::asio::io_context main_loop_io_context;
  boost::asio::executor_work_guard<Executor> main_loop_work_guard;
  std::thread main_loop_thread;
  rgw::sal::Driver* const driver;
  struct LanceDBSessionDeleter {
    void operator()(LanceDBSession* session) const {
      if(session) {
        lancedb_session_free(session);
      }
    }
  };
  using SessionPtr = std::shared_ptr<LanceDBSession>;
  ceph::shared_mutex sessions_mutex = ceph::make_shared_mutex("s3vector::Manager::sessions_mutex");
  std::unordered_map<session_name_t, SessionPtr, boost::hash<session_name_t>> sessions;

  // Set of tables that have had at least one mutation (insert or delete) since
  // the last scan. The scan loop copies the set under the lock and then
  // iterates the copy without holding it. Structural changes (insert/erase)
  // are always made under pending_mutex; the set is never accessed without it.
  std::mutex pending_mutex;
  std::unordered_set<table_name_t, boost::hash<table_name_t>> pending_mutations;
  // Per-table epoch (coarse_real_clock::to_time_t) of the last successful
  // rebuild, used for the cooldown check. Map structure is modified only under
  // pending_mutex; values are written atomically by the rebuild coroutine
  // (under the distributed lock) without acquiring pending_mutex.
  std::unordered_map<table_name_t, std::atomic<int64_t>,
                     boost::hash<table_name_t>> last_rebuild_epoch;
  // In-memory drift baselines (Gap C). Protected by pending_mutex (same lock as
  // last_rebuild_epoch). Zero means no baseline stored (first cycle after restart);
  // in that case drift defaults to 0.0 and the table follows the APPEND path.
  //   rows_at_rebuild_: total_rows at the last TRUE full rebuild (fresh K). Reset ONLY
  //     by a full rebuild. Drives the REBUILD trigger, so steady growth keeps
  //     accumulating and REBUILD is never starved by intervening RETRAINs.
  std::unordered_map<table_name_t, uint64_t,
                     boost::hash<table_name_t>> rows_at_rebuild_;
  //   rows_at_retrain_: total_rows at the last RETRAIN *or* full rebuild. Reset by
  //     both. Drives the RETRAIN trigger, so RETRAIN does not re-fire every cycle.
  std::unordered_map<table_name_t, uint64_t,
                     boost::hash<table_name_t>> rows_at_retrain_;
  // Last time (epoch seconds) the memory-ceiling alert was emitted for a table.
  // Rate-limits the level-0 alert so a blocked table does not log every scan cycle.
  // Protected by pending_mutex.
  std::unordered_map<table_name_t, int64_t,
                     boost::hash<table_name_t>> last_memory_alert_epoch_;
  // Per-table epoch (seconds) until which discretionary compaction is suppressed after a
  // long COMPACT (an O(rows) index remap). 0 / absent = no active cooldown. Protected by
  // pending_mutex. See growth model §6-2 ("compact less at scale") and
  // rgw_s3vector_index_compact_cooldown_seconds.
  std::unordered_map<table_name_t, int64_t,
                     boost::hash<table_name_t>> compact_cooldown_until_;
  // Per-table epoch (seconds) of the last successful PRUNE. Gates the next PRUNE behind
  // rgw_s3vector_index_prune_cooldown_seconds (follow-ups §3) so PRUNE does not ride every
  // COMPACT: a prune can only reclaim versions older than the retention window, so running it
  // more often than that window re-scans versions for ~zero reclamation. Protected by
  // pending_mutex. Erased on index REMOVE together with the other per-table state.
  std::unordered_map<table_name_t, int64_t,
                     boost::hash<table_name_t>> last_prune_epoch_;
  // guards both `active_locks` together (updated as a pair when a build
  // starts/ends). A short-held plain mutex — never held across I/O.
  std::mutex active_builds_mutex;
  std::atomic<int> active_rebuild_count{0};//how many rebuilds are currently active, in order to control the number of concurrent tasks.

  struct active_lock_t {
    std::string token;
    std::string etag;
    ceph::coarse_real_clock::time_point last_refresh;
    bool lock_lost = false;
    ceph::coarse_real_time start_time;  // when the build acquired the lock
    int refresh_count = 0;              // successful lock refreshes so far
    // storage mode of the vector bucket, captured at acquire time so the refresh
    // path knows which bucket (vector vs regular S3) holds the lock object.
    StorageMode mode = StorageMode::S3_BUCKET;
    // true while a refresh_one_lock() coroutine is refreshing THIS lock. The scan
    // skips in-flight locks, so a single lock is never refreshed concurrently with
    // itself (that would break the if_match=etag chain); refreshes of DIFFERENT
    // locks still run in parallel. Always cleared on write-back (see
    // refresh_one_lock). A default member initializer keeps active_lock_t an
    // aggregate, so the 6-field brace-init at the build-start site still compiles.
    bool refresh_in_flight = false;
  };
  std::map<table_name_t, active_lock_t> active_locks; // protected by active_builds_mutex
  MessageQueue messages;
  static constexpr auto idle_sleep = std::chrono::milliseconds(1000); // 1s

  // ---- background rebuild observability (per-instance) ----
  // cached daemon identity so every status report is unambiguously scoped.
  std::string instance_id_;
  std::string host_id_;
  // in-memory ring buffer of significant rebuild actions + aggregate counters.
  std::deque<rebuild_event_t> event_log_;
  // guards the event ring buffer; touched by both the rebuild coroutines (writers)
  // and the admin status/report path (reader).
  mutable std::mutex event_log_mutex_;
  // aggregate counters are published via Ceph PerfCounters (owned by the perf
  // collection on cct); created in the constructor, removed in the destructor.
  PerfCounters* perf_counters_ = nullptr;

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "s3vectors manager: "; }

  void async_sleep(boost::asio::yield_context yield, const std::chrono::milliseconds& duration) {
    using Clock = ceph::coarse_mono_clock;
    // Default (any_io_executor) timer so it can bind to any caller's executor.
    using Timer = boost::asio::basic_waitable_timer<Clock,
        boost::asio::wait_traits<Clock>>;
    // Bind the timer to the CALLING coroutine's own executor (via yield), so the
    // sleep is serviced by whatever context that coroutine runs on:
    //   - process_tables   -> dedicated main-loop thread (lock refresh never has to
    //                         wait for a free build-worker thread)
    //   - process_messages -> build-worker pool
    // Binding to a fixed io_context would re-couple the sleep to that pool's threads.
    Timer timer(yield.get_executor());
    timer.expires_after(duration);
    boost::system::error_code ec;
    timer.async_wait(yield[ec]);
    if (ec) {
      ldpp_dout(this, 1) << "ERROR: async_sleep failed with error: " << ec.message() << dendl;
    }
  }

  // Record a significant rebuild action: bump the matching perf counter and
  // append to the in-memory ring buffer (evicting the oldest when full).
  // Additive to the existing ldpp_dout() log lines — never replaces them.
  void record_event(rebuild_event_t::Type type,
                    const std::string& tenant = "",
                    const std::string& bucket = "",
                    const std::string& index = "",
                    int active_rebuilds = 0,
                    int max_concurrent = 0,
                    int duration_ms = 0,
                    rebuild_event_t::Result result = rebuild_event_t::Result::NONE,
                    const std::string& tier = "") {
    // Bump the matching perf counter. The `rebuilds_active` gauge is maintained at
    // the active_rebuild_count inc/dec sites (not here), so its value is exact
    // (record_event(FINISH) runs before the decrement).
    switch (type) {
      case rebuild_event_t::Type::SPAWN:
        perf_counters_->inc(l_rgw_s3v_bg_rebuilds_started);
        break;
      case rebuild_event_t::Type::FINISH:
        if (result == rebuild_event_t::Result::SUCCESS) {
          perf_counters_->inc(l_rgw_s3v_bg_rebuilds_completed);
        } else if (result == rebuild_event_t::Result::FAILURE) {
          perf_counters_->inc(l_rgw_s3v_bg_rebuilds_failed);
        }
        break;
      case rebuild_event_t::Type::LIMIT_REACHED:
        perf_counters_->inc(l_rgw_s3v_bg_limit_reached);
        break;
      case rebuild_event_t::Type::LOCK_REFRESH:
        perf_counters_->inc(l_rgw_s3v_bg_lock_refresh);
        break;
      case rebuild_event_t::Type::LOCK_LOST:
        perf_counters_->inc(l_rgw_s3v_bg_lock_lost);
        break;
      case rebuild_event_t::Type::LOCK_REFRESH_FAIL:
        perf_counters_->inc(l_rgw_s3v_bg_lock_refresh_fail);
        break;
      case rebuild_event_t::Type::LOCK_BUCKET_LOAD_FAIL:
        perf_counters_->inc(l_rgw_s3v_bg_lock_bucket_load_fail);
        break;
      case rebuild_event_t::Type::MEMORY_CEILING_REACHED:
        break;  // event-log only; no perf counter
    }

    rebuild_event_t ev;
    ev.type = type;
    ev.timestamp = ceph::coarse_real_clock::now();
    ev.tenant = tenant;
    ev.bucket = bucket;
    ev.index = index;
    ev.active_rebuilds = active_rebuilds;
    ev.max_concurrent = max_concurrent;
    ev.duration_ms = duration_ms;
    ev.result = result;
    ev.tier = tier;

    const size_t max_events = std::max<uint64_t>(
        1, cct->_conf.get_val<uint64_t>("rgw_s3vector_event_log_size"));
    std::lock_guard lg(event_log_mutex_);
    // Coalesce repeated events of the same type on the same (tenant, bucket,
    // index): instead of appending a new ring entry (which would evict older
    // SPAWN/FINISH events), bump the repeat_count of the most recent matching
    // entry and update its timestamp. This keeps LOCK_REFRESH noise from
    // flooding the ring. The tenant is part of the key: two tenants may hold a
    // bucket/index with the same name, and merging their events would
    // misattribute them.
    if (!event_log_.empty()) {
      auto& last = event_log_.back();
      if (last.type == type && last.tenant == tenant &&
          last.bucket == bucket && last.index == index) {
        ++last.repeat_count;
        last.timestamp = ev.timestamp;
        return;
      }
    }
    event_log_.push_back(std::move(ev));
    while (event_log_.size() > max_events) {
      event_log_.pop_front();
    }
  }

  // ============================================================================
  // Index stats helper
  // ============================================================================

  // Success holds the stats; failure holds the LanceDBError that occurred.
  using index_stats_result = tl::expected<LanceDBIndexStats, LanceDBError>;

  index_stats_result get_vector_index_stats(const LanceDBTable* table) {
    LanceDBIndexStats stats = {};
    char* error_message = nullptr;

    // query the vector index directly by its known name (data_idx).
    // LanceDB names indices as {column_name}_idx — our vector column is
    // always "data", so the vector index is always "data_idx".
    // this avoids picking up the scalar "key_idx" which reports misleading
    // unindexed counts (scalar BTree indices always show indexed=0).
    const auto err = lancedb_table_index_stats(
        table, vector_index_name, &stats, &error_message);
    if (err == LANCEDB_SUCCESS) {
      return stats;
    }

    // Distinguish "no vector index yet" (benign, expected before the first
    // rebuild) from a genuine backend failure. Only the former should be
    // reported as "all rows unindexed"; a real error (IO, timeout, corruption,
    // ...) must NOT be masked behind fabricated stats, or a transient failure
    // would spuriously trigger a full index rebuild.
    const bool index_absent = (err == LANCEDB_INDEX_NOT_FOUND);
    ldpp_dout(this, index_absent ? 10 : 1)
        << (index_absent ? "INFO: no vector index yet for '"
                         : "ERROR: lancedb_table_index_stats failed for '")
        << vector_index_name << "': "
        << (error_message ? error_message : "unknown") << dendl;

    if (error_message) {
      lancedb_free_string(error_message);
    }

    if (!index_absent) {
      // genuine failure — let the caller handle it (returns -EIO)
      return tl::make_unexpected(err);
    }

    // vector index doesn't exist yet — all rows are unindexed
    stats.num_indexed_rows = 0;
    stats.num_unindexed_rows = lancedb_table_count_rows(table);
    stats.num_indices = 0;
    return stats;
  }

  // Ground-truth count of rows marked deleted but not yet compacted away
  // (ghost rows), read directly from the LanceDB dataset deletion files via
  // lancedb_table_stats(). This replaces the old persisted/accumulated
  // global_delete_count: the stat is authoritative, shared across RGW
  // instances, and self-resets to 0 on compaction, so no cross-instance
  // bookkeeping (or its reset logic) is needed.
  //
  // Returns -1 when the backend cannot report the count (e.g. a remote table
  // with no local dataset). Callers MUST treat a negative result as "unknown"
  // and skip the delete-ratio decision rather than assuming zero.
  int64_t get_deleted_row_count(const LanceDBTable* table) {
    LanceDBTableStats stats = {};
    char* error_message = nullptr;
    const auto err = lancedb_table_stats(table, &stats, &error_message);
    if (err != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "ERROR: lancedb_table_stats failed: "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return -1;
    }
    return stats.num_deleted_rows;
  }

  // Number of "small" fragments (lancedb: fewer than 100K rows) read from
  // lancedb_table_stats(). These are the un-compacted per-PutVectors fragments that
  // COMPACT can still merge, so the count drops after a successful COMPACT (unlike the
  // total fragment count, which has a floor of ~total_rows/1M on a large table).
  // Returns -1 when unavailable (e.g. a remote table); callers treat that as "no trigger".
  int64_t get_small_fragment_count(const LanceDBTable* table) {
    LanceDBTableStats stats = {};
    char* error_message = nullptr;
    const auto err = lancedb_table_stats(table, &stats, &error_message);
    if (err != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "ERROR: lancedb_table_stats failed: "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return -1;
    }
    return static_cast<int64_t>(stats.fragment_stats.num_small_fragments);
  }

  // ============================================================================
  // Distributed lock via S3 conditional write (SAL)
  // ============================================================================

  static std::string make_lock_key(const std::string& index_name) {
    return std::string(lock_key_prefix) + index_name + lock_key_suffix;
  }

  std::string generate_lock_token() {
    //returns a random 32-character alphanumeric string as the lock token, to enable owenrship verification during release and prevent deleting another instance's lock.
    char buf[33];
    gen_rand_alphanumeric(cct, buf, sizeof(buf) - 1);
    buf[32] = '\0';
    return std::string(buf, 32);
  }

  struct lock_body_t {
    std::string token;
    int64_t timestamp = 0;

    void dump(ceph::Formatter *f) const {
      encode_json("token", token, f);
      encode_json("timestamp", timestamp, f);
    }

    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("token", token, obj);
      JSONDecoder::decode_json("timestamp", timestamp, obj);
    }

    std::string to_json_str() const {
      JSONFormatter f;
      f.open_object_section("");
      dump(&f);
      f.close_section();
      std::ostringstream oss;
      f.flush(oss);
      return oss.str();
    }

    bool from_json_str(const std::string& str) {
      JSONParser parser;
      if (!parser.parse(str.c_str(), str.size())) {
        return false;
      }
      decode_json(&parser);
      return true;
    }
  };

  lock_body_t make_lock_body(const std::string& token) {
    lock_body_t body;
    body.token = token;
    body.timestamp = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return body;
  }

  // Load the bucket that holds the distributed-lock object, storage-mode aware.
  //
  //  - VECTOR_BUCKET (default): the LanceDB data lives inside the vector bucket
  //    itself, which is created with a Normal bucket index (see
  //    RGWS3VectorCreateVectorBucket::create_bucket_entity, which requires
  //    zone_placement->index_type == Normal for native storage). It therefore
  //    supports SAL object ops, and the lock object lives in it. It is addressed
  //    via load_vector_bucket(), keyed by ns.name() (account-or-tenant).
  //  - S3_BUCKET: a same-name regular S3 bucket holds the data and the lock,
  //    scoped to the owning tenant (ns.tenant); addressed via load_bucket().
  //
  // -ENOENT is returned (and left to the caller to interpret as benign) when the
  // bucket is simply gone, e.g. the vector bucket was deleted — there is nothing
  // to lock or rebuild. Any OTHER negative return is a genuine failure that the
  // caller must surface loudly (see try_acquire_lock / process_table).
  int load_bucket_for_lock(const bucket_namespace_t& ns, StorageMode mode,
                           const std::string& vector_bucket_name,
                           std::unique_ptr<rgw::sal::Bucket>& bucket,
                           optional_yield y) {
    rgw_bucket bucket_id;
    bucket_id.name = vector_bucket_name;
    int ret;
    if (uses_vector_bucket_storage(mode)) {
      bucket_id.tenant = ns.name();  // native vector bucket is keyed by ns.name()
      ret = driver->load_vector_bucket(this, bucket_id, &bucket, y);
    } else {
      bucket_id.tenant = ns.tenant;  // regular backing S3 bucket is per-tenant
      ret = driver->load_bucket(this, bucket_id, &bucket, y);
    }
    if (ret < 0) {
      // -ENOENT (bucket gone) is benign and logged quietly; anything else is a
      // real error the caller will escalate.
      ldpp_dout(this, ret == -ENOENT ? 10 : 0)
          << (ret == -ENOENT ? "INFO" : "ERROR")
          << ": failed to load bucket for lock: " << vector_bucket_name
          << " (mode=" << to_string(mode) << ", ret=" << ret << ")" << dendl;
      return ret;
    }
    return 0;
  }

  // ---- low-level lock object operations ----

  // PUT lock object with if-none-match="*" (conditional create).
  // exactly one concurrent caller succeeds, others get -ERR_PRECONDITION_FAILED.
  int put_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                      const std::string& vector_bucket_name,
                      const std::string& lock_key,
                      const std::string& token,
                      optional_yield y,
                      std::string* etag_out = nullptr) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return ret;

    auto obj = bucket->get_object({lock_key});
    std::string req_id = driver->zone_unique_id(driver->get_new_req_id());
    ACLOwner owner;
    owner.id = bucket->get_owner();
    auto writer = driver->get_atomic_writer(this, y, obj.get(),
        owner, nullptr, 0, req_id);

    ret = writer->prepare(y);
    if (ret < 0) return ret;

    lock_body_t lock_body = make_lock_body(token);
    std::string body = lock_body.to_json_str();
    bufferlist bl;
    bl.append(body);
    const auto etag = TOPNSPC::crypto::digest<TOPNSPC::crypto::MD5>(bl).to_str();
    ret = writer->process(std::move(bl), 0);
    if (ret < 0) return ret;

    ret = writer->process({}, body.size());
    if (ret < 0) return ret;

    std::map<std::string, bufferlist> attrs;
    bufferlist etag_bl;
    etag_bl.append(etag.c_str(), etag.size());
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

    const req_context rctx{this, y, nullptr};
    bool canceled = false;

    ret = writer->complete(body.size(), etag,
                           nullptr, ceph::real_clock::now(), attrs,
                           rgw::cksum::no_cksum, ceph::real_time(),
                           /*if_match=*/nullptr,
                           /*if_nomatch=*/"*",
                           nullptr, nullptr, &canceled,
                           rctx, 0);

    if (canceled) {
      return -ERR_PRECONDITION_FAILED;
    }
    if (ret == 0 && etag_out) {
      *etag_out = etag;
    }
    return ret;
  }

  struct refresh_result {
    int ret;
    std::string new_etag;
  };

  // Refresh (conditional overwrite) the lock object with a fresh timestamp.
  // Uses if_match=current_etag to ensure only the lock holder can refresh.
  // Returns the new ETag on success for subsequent refresh calls.
  refresh_result refresh_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                                     const std::string& vector_bucket_name,
                                     const std::string& lock_key,
                                     const std::string& token,
                                     const std::string& current_etag,
                                     optional_yield y) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return {ret, {}};

    auto obj = bucket->get_object({lock_key});
    std::string req_id = driver->zone_unique_id(driver->get_new_req_id());
    ACLOwner owner;
    owner.id = bucket->get_owner();
    auto writer = driver->get_atomic_writer(this, y, obj.get(),
        owner, nullptr, 0, req_id);

    ret = writer->prepare(y);
    if (ret < 0) return {ret, {}};

    lock_body_t lock_body = make_lock_body(token);
    std::string body = lock_body.to_json_str();
    bufferlist bl;
    bl.append(body);
    const auto etag = TOPNSPC::crypto::digest<TOPNSPC::crypto::MD5>(bl).to_str();
    ret = writer->process(std::move(bl), 0);
    if (ret < 0) return {ret, {}};

    ret = writer->process({}, body.size());
    if (ret < 0) return {ret, {}};

    std::map<std::string, bufferlist> attrs;
    bufferlist etag_bl;
    etag_bl.append(etag.c_str(), etag.size());
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

    const req_context rctx{this, y, nullptr};
    bool canceled = false;

    ret = writer->complete(body.size(), etag,
                           nullptr, ceph::real_clock::now(), attrs,
                           rgw::cksum::no_cksum, ceph::real_time(),
                           /*if_match=*/current_etag.c_str(),
                           /*if_nomatch=*/nullptr,
                           nullptr, nullptr, &canceled,
                           rctx, 0);

    if (canceled) {
      return {-ERR_PRECONDITION_FAILED, {}};
    }
    return {ret, etag};
  }

  // DELETE lock object with conditional if_match (ETag).
  // if etag is non-empty, only deletes if the object's current ETag matches —
  // prevents deleting a lock that was reclaimed by another instance.
  // if etag is empty, performs unconditional delete.
  int delete_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                         const std::string& vector_bucket_name,
                         const std::string& lock_key,
                         const std::string& etag,
                         optional_yield y) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return ret;

    auto obj = bucket->get_object({lock_key});
    auto del_op = obj->get_delete_op();
    if (!etag.empty()) {
      del_op->params.if_match = etag.c_str();
    } else {
      ldpp_dout(this, 0) << "CRITICAL: lock object " << lock_key
          << " has no ETag — conditional delete protection is disabled."
          << " This should not happen; the lock was likely created without"
          << " RGW_ATTR_ETAG. Proceeding with unconditional delete." << dendl;
    }
    return del_op->delete_obj(this, y, 0);
  }

  // GET lock object body and ETag.
  // returns {error_code, body, etag}. the ETag is used for conditional delete.
  struct lock_read_result {
    int ret = -1;
    std::string body;
    std::string etag;
  };

  lock_read_result get_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                                   const std::string& vector_bucket_name,
                                   const std::string& lock_key,
                                   optional_yield y) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return {ret, {}, {}};

    auto obj = bucket->get_object({lock_key});
    auto read_op = obj->get_read_op();
    ret = read_op->prepare(y, this);
    if (ret < 0) return {ret, {}, {}};

    bufferlist bl;
    const auto size = obj->get_size();
    if (size > 0) {
      ret = read_op->read(0, size - 1, bl, y, this);
      if (ret < 0) return {ret, {}, {}};
    }

    bufferlist etag_bl;
    ret = read_op->get_attr(this, RGW_ATTR_ETAG, etag_bl, y);
    std::string etag = (ret >= 0) ? etag_bl.to_str() : std::string{};

    return {0, bl.to_str(), std::move(etag)};
  }

  // ---- high-level lock protocol ----

  // Distributed lock acquisition protocol using S3 conditional operations.
  //
  // Step 1 — GET: read the existing lock object (body + ETag).
  //   - if no lock exists (ENOENT): proceed to step 3 (no lock to clear).
  //   - if lock exists and is fresh (age < TTL): return empty (build in progress).
  //   - if lock exists and is stale (age >= TTL): proceed to step 2.
  //
  // Step 2 — conditional DELETE (if_match=ETag from step 1):
  //   delete the stale lock only if its ETag still matches what we read.
  //   race condition: multiple instances may detect the same stale lock.
  //   - DELETE succeeds: we removed the stale lock. proceed to step 3.
  //   - ENOENT: another reclaimer already deleted it, but no new lock exists
  //     yet. proceed to step 3 to compete for the new lock.
  //   - PRECONDITION_FAILED: the lock was already reclaimed by another instance
  //     (D) which created a fresh lock with a different ETag. D holds the lock.
  //     return empty — no point attempting the PUT.
  //
  // Step 3 — conditional PUT (if_nomatch="*"):
  //   create the lock object with a fresh random token. RADOS exclusive-create
  //   guarantees exactly one concurrent caller succeeds.
  //   - if PUT succeeds: lock acquired, return the token.
  //   - if PUT fails (PRECONDITION_FAILED): another instance won, return empty.
  //
  // note: the main loop periodically refreshes the lock timestamp during builds,
  // so the TTL does not need to exceed the build duration. if the builder crashes,
  // refreshes stop and the lock becomes reclaimable after TTL expires.
  struct lock_acquire_result {
    std::string token;
    std::string etag;
    // When token is empty: 0 means the lock is genuinely held by another instance
    // (benign, try again later); <0 means a real error occurred while trying to
    // acquire it (e.g. the lock-storage bucket could not be loaded) and the caller
    // must surface it loudly.
    int ret = 0;
  };

  lock_acquire_result try_acquire_lock(const bucket_namespace_t& ns, StorageMode mode,
                                       const std::string& bucket_name,
                                       const std::string& index_name,
                                       optional_yield y) {
    const std::string lock_key = make_lock_key(index_name);

    // step 0: confirm the lock-storage bucket is loadable up front. This separates
    // a genuine bucket-load failure from "the lock object does not exist yet"
    // (both surface as -ENOENT deeper in the stack), so the former is reported to
    // the caller instead of being mistaken for lock contention.
    {
      std::unique_ptr<rgw::sal::Bucket> probe;
      if (int bret = load_bucket_for_lock(ns, mode, bucket_name, probe, y); bret < 0) {
        return {.ret = bret};
      }
    }

    // step 1: read existing lock
    auto lock_info = get_lock_object(ns, mode, bucket_name, lock_key, y);
    if (lock_info.ret == 0) {
      lock_body_t existing_lock;
      if (!existing_lock.from_json_str(lock_info.body)) {
        ldpp_dout(this, 1) << "ERROR: failed to parse lock body for " << bucket_name << "." << index_name << dendl;
        return {};
      }
      auto now = std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      int64_t lock_ttl = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_lock_ttl_seconds");
      int64_t age = now - existing_lock.timestamp;

      if (existing_lock.timestamp > 0 && age < lock_ttl) {
        ldpp_dout(this, 5) << "INFO: lock held for " << bucket_name << "." << index_name
            << " by " << existing_lock.token
            << " (age=" << age << "s)" << dendl;
        return {};
      }

      // step 2: stale lock — conditional delete using ETag from step 1
      ldpp_dout(this, 5) << "INFO: deleting stale lock for " << bucket_name
          << "." << index_name << " (age=" << age << "s, ttl=" << lock_ttl << "s)" << dendl;
      int del_ret = delete_lock_object(ns, mode, bucket_name, lock_key, lock_info.etag, y);
      if (del_ret == -ERR_PRECONDITION_FAILED) {
        ldpp_dout(this, 5) << "INFO: stale lock for " << bucket_name << "." << index_name
            << " was already reclaimed by another instance" << dendl;
        return {};
      }
    }

    // step 3: conditional create — only one caller wins
    // create-if-absent (atomic create)
    std::string token = generate_lock_token();
    std::string etag;
    int ret = put_lock_object(ns, mode, bucket_name, lock_key, token, y, &etag);
    if (ret == 0) {
      ldpp_dout(this, 5) << "INFO: acquired lock for " << bucket_name
          << "." << index_name << " token=" << token << dendl;
      return {std::move(token), std::move(etag)};
    }

    if (ret == -ERR_PRECONDITION_FAILED) {
      // another instance won the create race — benign contention.
      ldpp_dout(this, 5) << "INFO: lock acquired by another instance for "
          << bucket_name << "." << index_name << dendl;
      return {};
    }
    // genuine failure to create the lock object.
    ldpp_dout(this, 0) << "ERROR: failed to acquire lock for " << bucket_name
        << "." << index_name << " ret=" << ret << dendl;
    return {.ret = ret};
  }

  // Release the lock only if we still own it.
  //
  // Step 1 — GET: read the lock body and ETag.
  // Step 2 — token check: if the token doesn't match ours, another instance
  //   reclaimed the lock (e.g., our build exceeded the TTL). skip the delete.
  // Step 3 — conditional DELETE (if_match=ETag from step 1): delete only if the
  //   lock hasn't been replaced since we read it. this closes the TOCTOU window
  //   between the GET and DELETE — if another instance reclaimed the lock between
  //   our GET and DELETE, the ETag changed and the DELETE fails safely.
  //
  // note: in the normal case (build completes within TTL), no other instance
  // touches the lock, so the token check and conditional DELETE are redundant
  // safety. they matter only when the build exceeds TTL.
  void release_lock(const bucket_namespace_t& ns, StorageMode mode,
                    const std::string& bucket_name,
                    const std::string& index_name,
                    const std::string& token,
                    optional_yield y) {
    const std::string lock_key = make_lock_key(index_name);

    // step 1: read lock
    auto lock_info = get_lock_object(ns, mode, bucket_name, lock_key, y);
    if (lock_info.ret < 0) return;

    // step 2: verify ownership
    lock_body_t existing_lock;
    if (!existing_lock.from_json_str(lock_info.body)) {
      ldpp_dout(this, 1) << "ERROR: failed to parse lock body for " << bucket_name << "." << index_name << dendl;
      return;
    }
    if (existing_lock.token != token) {
      ldpp_dout(this, 5) << "WARNING: lock for " << bucket_name << "." << index_name
          << " owned by another instance (ours=" << token
          << ", current=" << existing_lock.token << "), not releasing" << dendl;
      return;
    }

    // step 3: conditional delete using ETag from step 1
    // in the case some other instance reclaimed the lock between our GET and DELETE, 
    // the ETag changed and this delete fails safely without deleting the new holder's lock.
    int ret = delete_lock_object(ns, mode, bucket_name, lock_key, lock_info.etag, y);
    if (ret == -ERR_PRECONDITION_FAILED) {
      ldpp_dout(this, 5) << "INFO: lock for " << bucket_name << "." << index_name
          << " was reclaimed between read and delete, not releasing" << dendl;
    } else if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(this, 1) << "ERROR: failed to release lock for " << bucket_name
          << "." << index_name << " ret=" << ret << dendl;
    }
  }

  // ============================================================================
  // Vector index build
  // ============================================================================

  static LanceDBIndexType string_to_index_type(const std::string& s) {
    if (s == "ivf_pq") return LANCEDB_INDEX_IVF_PQ;
    if (s == "ivf_hnsw_pq") return LANCEDB_INDEX_IVF_HNSW_PQ;
    if (s == "ivf_hnsw_sq") return LANCEDB_INDEX_IVF_HNSW_SQ;
    if (s == "ivf_flat") return LANCEDB_INDEX_IVF_FLAT;
    return LANCEDB_INDEX_AUTO;
  }

  int run_vector_index_build(LanceDBTable* table, LanceDBDistanceType distance_type) {
    LanceDBVectorIndexConfig vec_config = {};
    vec_config.num_partitions = -1;    // auto
    vec_config.num_sub_vectors = -1;   // auto
    vec_config.max_iterations = -1;    // default
    vec_config.sample_rate = 0.0f;     // default
    vec_config.distance_type = distance_type;
    vec_config.replace = 1;            // replace existing index

    const auto index_type_str = cct->_conf.get_val<std::string>("rgw_s3vector_index_type");
    const LanceDBIndexType index_type = string_to_index_type(index_type_str);

    const char* columns[] = {data_field};
    char* error_message = nullptr;

    const auto _t_start = ceph::coarse_mono_clock::now();
    const LanceDBError result = lancedb_table_create_vector_index(
        table, columns, 1, index_type, &vec_config, &error_message);
    if (perf_counters_) {
      perf_counters_->tinc(l_rgw_s3v_bg_t_rebuild,
                           ceph::coarse_mono_clock::now() - _t_start);
    }

    if (result != LANCEDB_SUCCESS) {
      const bool permanent = (result == LANCEDB_LANCE ||
                              result == LANCEDB_INVALID_INPUT ||
                              result == LANCEDB_NOT_SUPPORTED);
      ldpp_dout(this, 0) << "ERROR: lancedb_table_create_vector_index failed"
          << " (error_code=" << result
          << ", " << (permanent ? "permanent" : "transient") << "): "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return permanent ? -ENOTSUP : -EIO;
    }
    return 0;
  }

  // Run lancedb_table_optimize_indices() with the given mode.
  // For MERGE: num_segments must equal the current num_indices (never pass 0 — that's a no-op).
  // Returns 0 on success, -ENOTSUP for permanent errors, -EIO for transient errors.
  int run_optimize_indices(LanceDBTable* table, LanceDBReindexMode mode,
                           int num_segments = 0) {
    LanceDBOptimizeIndexOptions opts = lancedb_optimize_index_options_default();
    opts.mode = mode;
    if (mode == LANCEDB_REINDEX_MERGE && num_segments > 0) {
      opts.num_indices_to_merge = num_segments;
    }
    char* error_message = nullptr;
    // Route the wall-time to the matching per-tier perf counter (RETRAIN / APPEND / MERGE).
    int perf_id = -1;
    switch (mode) {
      case LANCEDB_REINDEX_RETRAIN: perf_id = l_rgw_s3v_bg_t_retrain; break;
      case LANCEDB_REINDEX_APPEND:  perf_id = l_rgw_s3v_bg_t_append;  break;
      case LANCEDB_REINDEX_MERGE:   perf_id = l_rgw_s3v_bg_t_merge;   break;
      default: break;
    }
    const auto _t_start = ceph::coarse_mono_clock::now();
    const LanceDBError result = lancedb_table_optimize_indices(table, &opts, &error_message);
    if (perf_counters_ && perf_id >= 0) {
      perf_counters_->tinc(perf_id, ceph::coarse_mono_clock::now() - _t_start);
    }
    if (result != LANCEDB_SUCCESS) {
      const bool permanent = (result == LANCEDB_LANCE ||
                              result == LANCEDB_INVALID_INPUT ||
                              result == LANCEDB_NOT_SUPPORTED);
      ldpp_dout(this, 0) << "ERROR: lancedb_table_optimize_indices(mode=" << static_cast<int>(mode)
          << ") failed (error_code=" << result
          << ", " << (permanent ? "permanent" : "transient") << "): "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return permanent ? -ENOTSUP : -EIO;
    }
    return 0;
  }

  static constexpr const char* key_index_name = "_key_idx";  // BTREE on the `key` column

  // Rows in fragments that the key (BTREE) index does not cover. Every PutVectors is a
  // merge_insert on `key`: covered fragments are probed through the index, uncovered ones
  // are scanned in full. nullopt when the index/stats are unavailable.
  std::optional<uint64_t> get_key_index_uncovered_rows(const LanceDBTable* table) {
    LanceDBIndexStats stats = {};
    char* error_message = nullptr;
    const auto err = lancedb_table_index_stats(table, key_index_name, &stats, &error_message);
    if (err != LANCEDB_SUCCESS) {
      ldpp_dout(this, 5) << "INFO: key index stats unavailable (error_code=" << err << "): "
          << (error_message ? error_message : "unknown") << dendl;
    }
    if (error_message) {
      lancedb_free_string(error_message);
    }
    if (err != LANCEDB_SUCCESS) {
      return std::nullopt;
    }
    return static_cast<uint64_t>(stats.num_unindexed_rows);
  }

  // Refresh ONLY the key index (cheap: writes a few MB). Best-effort.
  int run_key_refresh(LanceDBTable* table) {
    LanceDBOptimizeIndexOptions opts = lancedb_optimize_index_options_default();
    opts.mode = LANCEDB_REINDEX_APPEND;
    const char* names[] = {key_index_name};
    opts.index_names = names;
    opts.num_index_names = 1;
    char* error_message = nullptr;
    const auto _t_start = ceph::coarse_mono_clock::now();
    const LanceDBError result = lancedb_table_optimize_indices(table, &opts, &error_message);
    if (perf_counters_) {
      perf_counters_->tinc(l_rgw_s3v_bg_t_key_refresh,
                           ceph::coarse_mono_clock::now() - _t_start);
    }
    if (result != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "WARNING: s3vectors key index refresh failed (error_code=" << result
          << "): " << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return -EIO;
    }
    return 0;
  }

  // Run COMPACT to remove tombstoned fragment files left by delete operations.
  // Returns 0 on success, -EIO on failure (non-fatal: ghost rows remain but
  // are not a correctness issue, only a performance one).
  // When `tn` is given and the compaction turns out to be "long" (growth model §6-2),
  // open a cooldown window for that table so the discretionary compaction paths back off.
  // materialize_all_deletions: when true, run COMPACT via the configurable action API with
  // materialize_deletions=1 and materialize_deletions_threshold=0 so EVERY fragment that holds a
  // deletion is rewritten, physically purging the ghost rows. Only the delete-driven tiers set
  // this (follow-ups §6) — their purpose is to clear ghosts; discretionary compactions keep
  // Lance's default 0.1 threshold to avoid rewriting every deletion-bearing fragment (write
  // amplification). The extra old-version garbage this produces is reclaimed by the following
  // PRUNE. Use tier::compact_materializes_deletions(tier) at the call sites.
  int run_compact_table(LanceDBTable* table, const table_name_t* tn = nullptr,
                        bool materialize_all_deletions = false) {
    char* error_message = nullptr;
    const auto _t_start = ceph::coarse_mono_clock::now();
    LanceDBOptimizeStats stats = {};
    LanceDBError result;
    if (materialize_all_deletions) {
      LanceDBOptimizeConfig config = {};
      config.action = LANCEDB_OPTIMIZE_COMPACT;
      config.compaction.set_fields =
          LANCEDB_COMPACTION_MATERIALIZE_DELETIONS |
          LANCEDB_COMPACTION_MATERIALIZE_DELETIONS_THRESHOLD;
      config.compaction.materialize_deletions = 1;
      config.compaction.materialize_deletions_threshold = 0.0f;
      result = lancedb_table_optimize_with_action(table, &config, &stats, &error_message);
    } else {
      result = lancedb_table_optimize(table, LANCEDB_OPTIMIZE_COMPACT, &error_message);
    }
    const auto _elapsed = ceph::coarse_mono_clock::now() - _t_start;
    if (perf_counters_) {
      perf_counters_->tinc(l_rgw_s3v_bg_t_compact, _elapsed);
    }
    if (result != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "WARNING: lancedb_table_optimize(COMPACT) failed"
          << " (error_code=" << result << "): "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return -EIO;
    }
    if (materialize_all_deletions && stats.has_compaction) {
      ldpp_dout(this, 1) << "INFO: DELETE-tier COMPACT materialized deletions (threshold=0)"
          << (tn ? std::string(" for ") + tn->bucket + "." + tn->index : std::string())
          << ": fragments_removed=" << stats.compaction.fragments_removed
          << " fragments_added=" << stats.compaction.fragments_added
          << " files_removed=" << stats.compaction.files_removed
          << " files_added=" << stats.compaction.files_added << dendl;
    }
    // Record a cooldown window after an expensive (O(rows) remap) COMPACT so the router
    // does not immediately compact the same table again.
    if (tn) {
      const uint64_t cooldown_sec =
          cct->_conf.get_val<uint64_t>("rgw_s3vector_index_compact_cooldown_seconds");
      const uint64_t long_ms =
          cct->_conf.get_val<uint64_t>("rgw_s3vector_index_compact_cooldown_long_ms");
      const int64_t dur_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(_elapsed).count();
      if (cooldown_sec > 0 &&
          tier::compact_is_long(dur_ms, static_cast<int64_t>(long_ms))) {
        const int64_t until = ceph::coarse_real_clock::to_time_t(
                                  ceph::coarse_real_clock::now()) +
                              static_cast<int64_t>(cooldown_sec);
        std::lock_guard lg(pending_mutex);
        compact_cooldown_until_[*tn] = until;
        ldpp_dout(this, 10) << "INFO: COMPACT took " << dur_ms
            << " ms (>= " << long_ms << "); discretionary compaction for this index "
            << "on cooldown for " << cooldown_sec << "s" << dendl;
      }
    }
    return 0;
  }

  // Run PRUNE to delete old MVCC versions.  COMPACT writes a new version but the
  // previous version's fragment files survive on disk until PRUNE removes them.
  // The default lancedb PRUNE keeps every version for 7 DAYS, so disk is reclaimed with a
  // 7-day lag.  S3 Vectors has no time-travel, so that retention is pure cost; we therefore
  // pass an explicit older_than (rgw_s3vector_index_prune_retention_seconds, default 1 h) via
  // lancedb_table_optimize_with_action() so superseded versions are reclaimed promptly while
  // still protecting recent versions and in-flight readers (delete_unverified stays false).
  // A retention of 0 keeps the lancedb default (7-day) behaviour.  Non-fatal: a PRUNE failure
  // leaves old files on disk but does not affect correctness or search performance.
  int run_prune_table(LanceDBTable* table, const table_name_t* tn = nullptr) {
    const uint64_t retention_sec =
        cct->_conf.get_val<uint64_t>("rgw_s3vector_index_prune_retention_seconds");

    // PRUNE cooldown (follow-ups §3): do not prune the same index more than once per cooldown
    // window. A PRUNE only reclaims versions older than the retention window, so a prune fired
    // right after a COMPACT reclaims nothing newer and merely re-scans the version history.
    // cooldown 0 → track the retention window (default); both 0 → cooldown disabled.
    const uint64_t cooldown_cfg =
        cct->_conf.get_val<uint64_t>("rgw_s3vector_index_prune_cooldown_seconds");
    const int64_t cooldown_sec =
        static_cast<int64_t>(cooldown_cfg > 0 ? cooldown_cfg : retention_sec);
    const int64_t now =
        ceph::coarse_real_clock::to_time_t(ceph::coarse_real_clock::now());
    if (tn && cooldown_sec > 0) {
      std::lock_guard lg(pending_mutex);
      auto it = last_prune_epoch_.find(*tn);
      if (it != last_prune_epoch_.end() &&
          tier::prune_on_cooldown(now, it->second, cooldown_sec)) {
        ldpp_dout(this, 20) << "INFO: PRUNE skipped for " << tn->bucket << "." << tn->index
            << " (last prune " << (now - it->second) << "s ago < cooldown "
            << cooldown_sec << "s)" << dendl;
        return 0;
      }
    }

    LanceDBOptimizeConfig config = {};
    config.action = LANCEDB_OPTIMIZE_PRUNE;
    if (retention_sec > 0) {
      config.prune.set_fields |= LANCEDB_PRUNE_OLDER_THAN;
      // seconds → nanoseconds, guarding against overflow of int64_t.
      config.prune.older_than_nanos =
          static_cast<int64_t>(retention_sec) * 1000000000LL;
    }
    // delete_unverified is left 0 (false): never delete files newer than lancedb's safety
    // margin for in-progress transactions.

    LanceDBOptimizeStats stats = {};
    char* error_message = nullptr;
    const auto _t_start = ceph::coarse_mono_clock::now();
    const LanceDBError result = lancedb_table_optimize_with_action(
        table, &config, &stats, &error_message);
    if (perf_counters_) {
      perf_counters_->tinc(l_rgw_s3v_bg_t_prune,
                           ceph::coarse_mono_clock::now() - _t_start);
    }
    if (result != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "WARNING: lancedb_table_optimize_with_action(PRUNE) failed"
          << " (error_code=" << result << "): "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return -EIO;
    }
    // Record this successful PRUNE so the cooldown gates the next one for this index.
    if (tn && cooldown_sec > 0) {
      std::lock_guard lg(pending_mutex);
      last_prune_epoch_[*tn] = now;
    }
    if (stats.has_prune) {
      ldpp_dout(this, 10) << "INFO: PRUNE removed " << stats.prune.old_versions
          << " old version(s), " << stats.prune.bytes_removed << " bytes (older_than="
          << retention_sec << "s)" << dendl;
    }
    return 0;
  }

  // Gap A: read persisted drift baselines from table metadata (survives RGW restart
  // and is shared across instances, unlike the in-memory maps). Fills at_rebuild /
  // at_retrain with 0 when the key is absent or unparsable. Best-effort: on error both
  // stay 0 and the caller falls back to the in-memory cache.
  void read_persisted_baselines(LanceDBTable* table, uint64_t& at_rebuild, uint64_t& at_retrain) {
    at_rebuild = 0;
    at_retrain = 0;
    const char* filter[] = {"s3v_rows_at_rebuild", "s3v_rows_at_retrain"};
    char** keys_out = nullptr;
    char** vals_out = nullptr;
    size_t n = 0;
    char* error_message = nullptr;
    if (lancedb_table_get_metadata(table, filter, 2, &keys_out, &vals_out, &n, &error_message)
        != LANCEDB_SUCCESS) {
      lancedb_free_string(error_message);
      return;
    }
    for (size_t i = 0; i < n; ++i) {
      if (!keys_out[i] || !vals_out[i]) continue;
      const std::string key(keys_out[i]);
      const std::string val(vals_out[i]);
      uint64_t v = 0;
      const auto res = std::from_chars(val.data(), val.data() + val.size(), v);
      if (res.ec != std::errc()) continue;
      if (key == "s3v_rows_at_rebuild") at_rebuild = v;
      else if (key == "s3v_rows_at_retrain") at_retrain = v;
    }
    lancedb_free_metadata(keys_out, vals_out, n);
  }

  // Gap A: persist drift baselines to table metadata. A true full rebuild resets both;
  // a RETRAIN resets only the retrain baseline (Gap C). Best-effort — a failure leaves
  // the in-memory cache as the only source until the next successful write. Called under
  // the distributed lock so the set_metadata commit cannot conflict with another instance.
  void write_persisted_baselines(LanceDBTable* table, uint64_t rows, bool full_rebuild) {
    const std::string rows_str = std::to_string(rows);
    char* error_message = nullptr;
    LanceDBError result;
    if (full_rebuild) {
      const char* keys[] = {"s3v_rows_at_rebuild", "s3v_rows_at_retrain"};
      const char* vals[] = {rows_str.c_str(), rows_str.c_str()};
      result = lancedb_table_set_metadata(table, keys, vals, 2, &error_message);
    } else {
      const char* keys[] = {"s3v_rows_at_retrain"};
      const char* vals[] = {rows_str.c_str()};
      result = lancedb_table_set_metadata(table, keys, vals, 1, &error_message);
    }
    if (result != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "WARNING: s3vectors failed to persist drift baseline metadata"
          << " (error_code=" << result << "): "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
    }
  }

  // ============================================================================
  // Core table processing: stats check → lock → build → cleanup
  // ============================================================================

  static constexpr int RESULT_SUCCESS = 0;
  static constexpr int RESULT_SKIPPED = 1;
  static constexpr int RESULT_ALREADY_BUILDING = 2;
  static constexpr int RESULT_REBUILD_DISABLED = 3;

  // Re-signal that a mutation is pending for table_name so the next scan tick
  // picks it up again. Called when a rebuild was attempted but did not complete
  // (lock not acquired, or transient build failure).
  void restore_pending(const table_name_t& table_name) {
    std::lock_guard lg(pending_mutex);
    pending_mutations.insert(table_name);
  }

  // tier_label (optional) receives the tier that was executed, e.g. "INSERT_APPEND" or
  // "INSERT_APPEND+COMPACT"; it stays empty when the run is skipped before a tier is
  // chosen. It is per call (not per table) so concurrent calls for the same table
  // (e.g. a RESULT_ALREADY_BUILDING one) cannot clobber each other.
  // Config inputs for the maintenance decision, read once per process_table() call and
  // shared by both evaluate_maintenance() calls (the lock-free pre-check and the
  // authoritative under-lock re-evaluation) so the two never diverge.
  struct maintenance_config_t {
    double insert_ratio_threshold;
    double delete_ratio_threshold;
    uint64_t max_unindexed_abs;
    uint64_t max_ghost_abs;
    uint64_t segment_threshold;
    double drift_retrain_threshold;
    double drift_rebuild_threshold;
    uint64_t max_small_fragments;
    uint64_t max_small_frags_per_million;
    uint64_t memory_ceiling_mb;
    uint64_t key_refresh_rows;
    bool compact_before_rebuild;
  };

  // Result of evaluate_maintenance() when a tier is due: the chosen tier plus the stat
  // values the dispatch, logging and baseline-write paths consume.
  struct maintenance_plan_t {
    tier::RebuildTier tier;
    uint64_t total_rows = 0;
    uint64_t unindexed_rows = 0;
    uint64_t ghost_rows = 0;
    uint64_t num_segments = 0;
    bool fragment_trigger = false;
    double drift_rebuild_ratio = 0.0;
    double drift_retrain_ratio = 0.0;
    int64_t small_fragments = -1;
    uint64_t effective_max_small_fragments = 0;
    int64_t key_uncovered = -1;
  };

  // Read the current index stats from `table` and decide which maintenance tier (if any)
  // is due. It inspects ONLY the handle's current version, so the CALLER controls
  // freshness: process_table() calls it once lock-free as a cheap gate (to avoid taking
  // the distributed lock when nothing is due) and again AFTER the lock + checkout_latest
  // as the authoritative decision on the latest committed version. Returns:
  //   unexpected(errno) - a genuine stats read failure (transient; caller retries)
  //   nullopt           - no maintenance due (reason already logged)
  //   plan              - the tier to run and the stats it was decided from
  // The memory-ceiling operator alert is emitted here and rate-limited per table, so the
  // two calls per build do not double-alert.
  tl::expected<std::optional<maintenance_plan_t>, int> evaluate_maintenance(
      LanceDBTable* table, const table_name_t& table_name,
      const maintenance_config_t& cfg) {
    const auto& bucket_name = table_name.bucket;
    const auto& index_name = table_name.index;

    // step 4: get index stats(lanceDB index stats are global ground truth, no lock needed, it does not reflect deleted rows)
    auto stats_result = get_vector_index_stats(table);
    if (!stats_result) {
      ldpp_dout(this, 1) << "ERROR: failed to get index stats for "
          << bucket_name << "." << index_name << dendl;
      return tl::make_unexpected(-EIO);
    }
    const auto& vector_index_status = *stats_result;

    ldpp_dout(this, 1) << "INFO: index stats for " << bucket_name << "." << index_name
        << ": indexed=" << vector_index_status.num_indexed_rows
        << " unindexed=" << vector_index_status.num_unindexed_rows
        << " num_indices=" << vector_index_status.num_indices << dendl;

    // step 4b: minimum row count check
    const uint64_t min_rows = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_min_rows");
    const uint64_t total_rows_int = vector_index_status.num_indexed_rows + vector_index_status.num_unindexed_rows;
    if (total_rows_int < min_rows) {
      ldpp_dout(this, 5) << "INFO: " << bucket_name << "." << index_name
          << " has " << total_rows_int << " rows, below minimum " << min_rows
          << " for index build" << dendl;
      return std::optional<maintenance_plan_t>{};
    }

    // step 5: 4-tier routing pre-check (stats are global ground truth, no lock needed).
    // Ghost count = table-wide deleted-but-not-compacted rows from lancedb_table_stats()
    // .num_deleted_rows (the per-index deleted-rows stat was removed upstream);
    // a negative value means "unknown" and is treated as 0 ghosts.
    // This is authoritative, shared across RGW instances, and self-resets on COMPACT.
    const double total_rows = static_cast<double>(total_rows_int);
    const uint64_t unindexed_rows = vector_index_status.num_unindexed_rows;
    const int64_t deleted_rows_signed = get_deleted_row_count(table);
    const uint64_t ghost_rows     = (deleted_rows_signed > 0)
        ? static_cast<uint64_t>(deleted_rows_signed) : 0;
    const uint64_t num_segments   = vector_index_status.num_indices;

    // Ghost ratio denominator: indexed rows that are either live or deleted (tombstoned).
    const uint64_t indexed_total = vector_index_status.num_indexed_rows + ghost_rows;
    const double ghost_ratio = (indexed_total > 0)
        ? (static_cast<double>(ghost_rows) / static_cast<double>(indexed_total))
        : 0.0;

    // Insert trigger: dual constraint — either ratio OR absolute count.
    const double insert_ratio = (total_rows > 0)
        ? (static_cast<double>(unindexed_rows) / total_rows)
        : 0.0;
    const bool insert_trigger =
        (total_rows > 0) &&
        ((cfg.insert_ratio_threshold > 0.0 && insert_ratio >= cfg.insert_ratio_threshold) ||
         (cfg.max_unindexed_abs > 0 && unindexed_rows >= cfg.max_unindexed_abs));

    // Delete trigger: dual constraint — either ratio OR absolute count.
    const bool delete_trigger =
        (indexed_total > 0) &&
        ((cfg.delete_ratio_threshold > 0.0 && ghost_ratio >= cfg.delete_ratio_threshold) ||
         (cfg.max_ghost_abs > 0 && ghost_rows >= cfg.max_ghost_abs));

    // Segment trigger: too many delta segments degrade recall (benchmark: >8 → recall < 0.90).
    const bool segment_trigger =
        (num_segments >= cfg.segment_threshold && cfg.segment_threshold > 0);

    // Fragment trigger: too many SMALL fragment files (one per PutVectors call until
    // compacted) degrade I/O efficiency. Only small fragments (lancedb: < 100K rows)
    // are counted, i.e. those COMPACT can still merge. Counting all fragments would
    // fire forever on large tables (a fully compacted table holds ~total_rows/1M
    // fragments). The stat is only read when the trigger is enabled.
    int64_t small_fragments = -1;
    if (cfg.max_small_fragments > 0) {
      small_fragments = get_small_fragment_count(table);
    }
    // Scale the threshold with table size so large tables compact LESS often (growth
    // model §6-2): each COMPACT is an O(rows) index remap, while an extra small fragment
    // costs a PutVectors ~0.13 ms. The absolute value is a floor.
    const uint64_t effective_max_small_fragments =
        tier::effective_max_small_fragments(cfg.max_small_fragments, total_rows_int,
                                            cfg.max_small_frags_per_million);
    // Discretionary compaction is suppressed for a while after a long (expensive) COMPACT.
    // Gating via fragment_trigger covers all three discretionary paths at once (the
    // FRAGMENT_COMPACT tier, the piggy-back COMPACT, and compact-before-rebuild), none of
    // which should run during the cooldown. DELETE tiers do not depend on fragment_trigger.
    int64_t compact_cooldown_until = 0;
    {
      std::lock_guard lg(pending_mutex);
      if (auto it = compact_cooldown_until_.find(table_name);
          it != compact_cooldown_until_.end()) {
        compact_cooldown_until = it->second;
      }
    }
    const int64_t now_epoch_for_cooldown =
        ceph::coarse_real_clock::to_time_t(ceph::coarse_real_clock::now());
    const bool compact_on_cooldown =
        tier::in_compact_cooldown(now_epoch_for_cooldown, compact_cooldown_until);
    const bool fragment_trigger = small_fragments >= 0 && !compact_on_cooldown &&
        tier::small_fragment_trigger(static_cast<uint64_t>(small_fragments),
                                     effective_max_small_fragments);

    // Key-index lag trigger (only read when the feature is enabled).
    int64_t key_uncovered = -1;
    if (cfg.key_refresh_rows > 0) {
      if (const auto u = get_key_index_uncovered_rows(table)) {
        key_uncovered = static_cast<int64_t>(*u);
      }
    }
    const bool key_trigger = key_uncovered >= 0 &&
        tier::key_refresh_trigger(static_cast<uint64_t>(key_uncovered), cfg.key_refresh_rows);

    // Drift uses TWO baselines:
    //   rows_at_rebuild_ → drift_rebuild_ratio → REBUILD trigger (reset only on a true
    //     full rebuild, so it keeps accumulating across RETRAINs and is never starved).
    //   rows_at_retrain_ → drift_retrain_ratio → RETRAIN trigger (reset on RETRAIN too,
    //     so RETRAIN does not re-fire every maintenance cycle).  [Gap C]
    // Primary source is persisted table metadata (Gap A — survives RGW restart, shared
    // across instances); the in-memory maps are a fast fallback when metadata is absent
    // or unreadable. Zero (nothing persisted yet) ⇒ ratio 0.0 ⇒ no drift action until a
    // build stores a baseline.
    uint64_t rows_at_rebuild_val = 0;
    uint64_t rows_at_retrain_val = 0;
    read_persisted_baselines(table, rows_at_rebuild_val, rows_at_retrain_val);
    {
      std::lock_guard lg(pending_mutex);
      if (rows_at_rebuild_val == 0) {
        auto it_rb = rows_at_rebuild_.find(table_name);
        if (it_rb != rows_at_rebuild_.end()) rows_at_rebuild_val = it_rb->second;
      }
      if (rows_at_retrain_val == 0) {
        auto it_rt = rows_at_retrain_.find(table_name);
        if (it_rt != rows_at_retrain_.end()) rows_at_retrain_val = it_rt->second;
      }
    }
    // If only one baseline is present (e.g. a legacy entry), fall back to it for both.
    if (rows_at_retrain_val == 0) rows_at_retrain_val = rows_at_rebuild_val;
    if (rows_at_rebuild_val == 0) rows_at_rebuild_val = rows_at_retrain_val;
    const double drift_rebuild_ratio = (rows_at_rebuild_val > 0)
        ? (static_cast<double>(total_rows_int) - static_cast<double>(rows_at_rebuild_val))
          / static_cast<double>(rows_at_rebuild_val)
        : 0.0;
    const double drift_retrain_ratio = (rows_at_retrain_val > 0)
        ? (static_cast<double>(total_rows_int) - static_cast<double>(rows_at_retrain_val))
          / static_cast<double>(rows_at_retrain_val)
        : 0.0;
    const bool drift_trigger =
        (cfg.drift_rebuild_threshold > 0.0 && drift_rebuild_ratio >= cfg.drift_rebuild_threshold) ||
        (cfg.drift_retrain_threshold > 0.0 && drift_retrain_ratio >= cfg.drift_retrain_threshold);

    ldpp_dout(this, 5) << "INFO: 4-tier routing for " << bucket_name << "." << index_name
        << ": unindexed=" << unindexed_rows << "(" << insert_ratio << ")"
        << " ghost=" << ghost_rows << "(" << ghost_ratio << ")"
        << " segments=" << num_segments
        << " drift_rebuild=" << drift_rebuild_ratio
        << " drift_retrain=" << drift_retrain_ratio
        << " triggers: insert=" << insert_trigger
        << " delete=" << delete_trigger
        << " segment=" << segment_trigger
        << " fragment=" << fragment_trigger
        << " small_fragments=" << small_fragments
        << " key_uncovered=" << key_uncovered
        << dendl;

    if (!insert_trigger && !delete_trigger && !segment_trigger && !fragment_trigger && !drift_trigger &&
        !key_trigger) {
      ldpp_dout(this, 1) << "INFO: " << bucket_name << "." << index_name
          << " below all maintenance thresholds, skipping" << dendl;
      return std::optional<maintenance_plan_t>{};
    }

    using tier::RebuildTier;

    // Memory-ceiling guard (Gap B). RETRAIN, a full rebuild and the very first build all
    // allocate memory roughly proportional to rows x dim (RETRAIN assembles IVF
    // partitions in RAM without the rebuild's on-disk shuffle, so it is NOT automatically
    // cheaper) and can OOM the whole radosgw. The estimate is evaluated BEFORE tier
    // selection, and only when such a heavy operation is actually due, so the schema is
    // not read on every cycle. If the ceiling is exceeded the heavy tiers become
    // unavailable for this table, but selection FALLS THROUGH to the cheap tiers
    // (APPEND / MERGE / COMPACT, whose memory scales with new rows, not table size), so
    // the table keeps being maintained. Fail-open: if the dimension cannot be read the
    // guard does not block (availability over the guard for one cycle).
    const bool drift_heavy_due =
        (cfg.drift_rebuild_threshold > 0.0 && drift_rebuild_ratio >= cfg.drift_rebuild_threshold) ||
        (cfg.drift_retrain_threshold > 0.0 && drift_retrain_ratio >= cfg.drift_retrain_threshold);
    const bool first_build_due = insert_trigger && num_segments == 0;
    bool memory_blocked = false;
    uint64_t est_mb = 0;
    unsigned int vec_dim = 0;
    if (cfg.memory_ceiling_mb > 0 && (drift_heavy_due || first_build_due)) {
      if (s3vector::get_vector_dimension(index_name, table, this, vec_dim) == 0 && vec_dim > 0) {
        est_mb = tier::estimate_peak_memory_mb(total_rows_int, vec_dim);
        memory_blocked = tier::exceeds_memory_ceiling(est_mb, cfg.memory_ceiling_mb);
      }
    }

    // Classify which tier applies (highest priority wins, see tier::select_tier):
    //   Tier 0: DELETE  — compact ghost rows (+ merge segments if multi-segment)
    //   Tier 1: DRIFT   — rebuild (>= drift_rebuild) or retrain (>= drift_retrain);
    //                     skipped (fall through) when memory_blocked
    //   Tier 2: SEGMENT — merge accumulated delta segments
    //   Tier 3: INSERT  — append unindexed rows (first build = full rebuild, also
    //                     subject to the memory ceiling)
    //   Tier 4: FRAGMENT — compact many small fragment files
    tier::tier_inputs tier_in;
    tier_in.delete_trigger = delete_trigger;
    tier_in.insert_trigger = insert_trigger;
    tier_in.segment_trigger = segment_trigger;
    tier_in.fragment_trigger = fragment_trigger;
    tier_in.key_trigger = key_trigger;
    tier_in.num_segments = num_segments;
    tier_in.drift_rebuild_ratio = drift_rebuild_ratio;
    tier_in.drift_retrain_ratio = drift_retrain_ratio;
    tier_in.drift_rebuild_threshold = cfg.drift_rebuild_threshold;
    tier_in.drift_retrain_threshold = cfg.drift_retrain_threshold;
    tier_in.memory_blocked = memory_blocked;
    const tier::tier_decision decision = tier::select_tier(tier_in);

    if (decision.heavy_op_blocked) {
      // Alert the operator (level 0 + event log), rate-limited per table so a blocked
      // table does not log on every scan cycle.
      static constexpr int64_t memory_alert_interval_sec = 3600;
      const int64_t now_s = ceph::coarse_real_clock::to_time_t(ceph::coarse_real_clock::now());
      bool alert = false;
      {
        std::lock_guard lg(pending_mutex);
        int64_t& last = last_memory_alert_epoch_[table_name];
        if (tier::alert_due(last, now_s, memory_alert_interval_sec)) {
          last = now_s;
          alert = true;
        }
      }
      if (alert) {
        ldpp_dout(this, 0) << "WARNING: s3vectors memory ceiling reached for "
            << bucket_name << "." << index_name << ": estimated peak " << est_mb
            << " MB (rows=" << total_rows_int << " dim=" << vec_dim
            << ") exceeds rgw_s3vector_index_memory_ceiling_mb=" << cfg.memory_ceiling_mb
            << " MB. RETRAIN / full rebuild is NOT possible for this table anymore; "
            << "APPEND/MERGE/COMPACT maintenance continues. Raise the ceiling or run "
            << "an off-peak/chunked rebuild." << dendl;
        record_event(rebuild_event_t::Type::MEMORY_CEILING_REACHED,
                     table_name.ns.name(), bucket_name, index_name);
      }
    }

    if (!decision.tier) {
      ldpp_dout(this, 1) << "INFO: " << bucket_name << "." << index_name
          << " no actionable tier (" << (decision.heavy_op_blocked
              ? "memory-heavy operation blocked by memory ceiling, nothing cheaper applies"
              : "drift only, retrain disabled")
          << "), skipping" << dendl;
      // Do NOT restore_pending: avoid a tight re-spawn loop. The table re-enters
      // naturally on the next mutation.
      return std::optional<maintenance_plan_t>{};
    }
    maintenance_plan_t plan;
    plan.tier = *decision.tier;
    plan.total_rows = total_rows_int;
    plan.unindexed_rows = unindexed_rows;
    plan.ghost_rows = ghost_rows;
    plan.num_segments = num_segments;
    plan.fragment_trigger = fragment_trigger;
    plan.drift_rebuild_ratio = drift_rebuild_ratio;
    plan.drift_retrain_ratio = drift_retrain_ratio;
    plan.small_fragments = small_fragments;
    plan.effective_max_small_fragments = effective_max_small_fragments;
    plan.key_uncovered = key_uncovered;
    return std::optional<maintenance_plan_t>{plan};
  }

  int process_table(const table_name_t& table_name,
                    boost::asio::yield_context yield,
                    std::string* tier_label = nullptr) {
    const auto& bucket_name = table_name.bucket;
    const auto& index_name = table_name.index;

    // step 1: check if this RGW is already building this table (cheapest check).
    {
      std::lock_guard lg(active_builds_mutex);
      if (active_locks.count(table_name)) {
        ldpp_dout(this, 5) << "INFO: this RGW is already building "
            << bucket_name << "." << index_name << ", skipping" << dendl;
        restore_pending(table_name);
        return RESULT_ALREADY_BUILDING;
      }
    }

    // step 2: read routing config (once; reused by both evaluate_maintenance() calls)
    maintenance_config_t cfg;
    cfg.insert_ratio_threshold  = cct->_conf.get_val<double>("rgw_s3vector_index_insert_rebuild_ratio");
    cfg.delete_ratio_threshold  = cct->_conf.get_val<double>("rgw_s3vector_index_delete_rebuild_ratio");
    cfg.max_unindexed_abs       = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_max_unindexed_abs");
    cfg.max_ghost_abs           = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_max_ghost_abs");
    cfg.segment_threshold       = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_segment_threshold");
    cfg.drift_retrain_threshold = cct->_conf.get_val<double>("rgw_s3vector_index_drift_retrain_ratio");
    cfg.drift_rebuild_threshold = cct->_conf.get_val<double>("rgw_s3vector_index_drift_rebuild_ratio");
    cfg.max_small_fragments     = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_max_small_fragments");
    cfg.max_small_frags_per_million = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_max_small_fragments_per_million");
    cfg.memory_ceiling_mb       = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_memory_ceiling_mb");
    cfg.key_refresh_rows        = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_key_refresh_rows");
    cfg.compact_before_rebuild  = cct->_conf.get_val<bool>("rgw_s3vector_index_compact_before_rebuild");
    if (cfg.insert_ratio_threshold <= 0.0 && cfg.delete_ratio_threshold <= 0.0
        && cfg.max_unindexed_abs == 0 && cfg.max_ghost_abs == 0) {
      ldpp_dout(this, 20) << "INFO: automatic index maintenance disabled for "
          << bucket_name << "." << index_name << dendl;
      return RESULT_REBUILD_DISABLED;
    }

    // step 3: open table (namespace-scoped; connect uses ns.name() for the
    // vector-bucket storage key and ns.tenant for the backing SAL bucket)
    // The background process has no per-request backend config, so derive it
    // from the configured backend and (for the rgw backend) the bucket's
    // immutable storage mode, mirroring the session-create path.
    BackendConfig backend_config;
    const std::string backend_str = cct->_conf.get_val<std::string>("rgw_s3vector_backend");
    if (int ret = get_backend_type(backend_str, backend_config.backend_type); ret < 0) {
      ldpp_dout(this, 1) << "ERROR: unrecognized backend type: " << backend_str << dendl;
      return -EINVAL;
    }
    if (is_rgw_backend(backend_config.backend_type)) {
      StorageMode mode;
      if (int r = get_bucket_storage_mode(this, driver, table_name.ns, bucket_name, mode, null_yield); r < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to read vector bucket storage mode for "
            << bucket_name << ": " << r << dendl;
        return r;
      }
      backend_config.storage_mode = mode;
    }

    int connect_result = 0;
    LanceDBConnection* conn = s3vector::connect(this, driver, table_name.ns, bucket_name, backend_config, connect_result);
    if (!conn) {
      ldpp_dout(this, 5) << "WARNING: cannot connect to database for "
          << bucket_name << ", skipping" << dendl;
      return -EIO;
    }
    LanceDBTable* table = nullptr;
    char* open_error_message = nullptr;
    if (const LanceDBError oerr = lancedb_connection_open_table(conn, index_name.c_str(), &table, &open_error_message);
        oerr != LANCEDB_SUCCESS || !table) {
      ldpp_dout(this, 5) << "WARNING: cannot open table "
          << bucket_name << "." << index_name << ", may have been deleted, error: "
          << (open_error_message ? open_error_message : "unknown") << dendl;
      lancedb_free_string(open_error_message);
      lancedb_connection_free(conn);
      return -ENOENT;
    }

    struct table_guard_t {
      LanceDBTable* table;
      LanceDBConnection* conn;
      ~table_guard_t() {
        lancedb_table_free(table);
        lancedb_connection_free(conn);
      }
    } table_guard{table, conn};

    // step 4-5: decide (lock-free) whether any maintenance tier is due on the current
    // (pre-lock) snapshot. This is only a cheap GATE to avoid taking the distributed
    // lock when nothing is due; the authoritative decision is re-made under the lock on
    // the latest version at step 6c. evaluate_maintenance() logs the specific reason
    // when it returns "nothing due".
    {
      auto pre = evaluate_maintenance(table, table_name, cfg);
      if (!pre) {
        return pre.error();        // genuine stats read failure (transient, will retry)
      }
      if (!*pre) {
        return RESULT_SKIPPED;     // below min rows / no trigger / no actionable tier
      }
    }

    // step 6: acquire distributed lock to serialize the rebuild (and its LanceDB
    // metadata commit) against other instances — concurrent commits cause
    // CommitConflict. The decision is made lock-free as a gate (step 4-5) and
    // re-confirmed authoritatively under the lock on the latest version (step 6c).
    optional_yield y(yield);
    // The lock object lives in the bucket that backs this vector bucket's storage.
    // For the local backend there is no such bucket; value_or keeps the previous
    // behavior (the load fails -ENOENT and the rebuild is skipped quietly).
    const StorageMode mode = backend_config.storage_mode.value_or(StorageMode::S3_BUCKET);
    auto lock_result = try_acquire_lock(table_name.ns, mode, bucket_name, index_name, y);
    if (lock_result.token.empty()) {
      if (lock_result.ret < 0 && lock_result.ret != -ENOENT) {
        // MAJOR error: the lock-storage bucket could not be accessed, so no rebuild
        // can run for this index. Surface it loudly (ERROR log + event-log entry +
        // perf counter) instead of silently skipping, so operators can see that the
        // index is not being rebuilt. The daemon keeps serving every other table.
        ldpp_dout(this, 0) << "ERROR: s3vectors background rebuild cannot access lock "
            "storage for " << bucket_name << "." << index_name << " (ret="
            << lock_result.ret << "); index will NOT be rebuilt until resolved" << dendl;
        record_event(rebuild_event_t::Type::LOCK_BUCKET_LOAD_FAIL,
                     table_name.ns.name(), bucket_name, index_name);
        // Re-queue so we retry once the lock bucket recovers.
        restore_pending(table_name);
        return lock_result.ret;
      }
      // Benign: lock held by another RGW instance (it will rebuild the index),
      // or the bucket is gone (nothing to rebuild). Do NOT restore into
      // pending_mutations — the table re-enters naturally on the next
      // notify_index_mutation, preventing a tight spawn→open→skip loop.
      ldpp_dout(this, 5) << "INFO: lock held by another process (or bucket gone) for "
          << bucket_name << "." << index_name << ", skipping" << dendl;
      return RESULT_SKIPPED;
    }
    const std::string& lock_token = lock_result.token;

    {
      std::lock_guard lg(active_builds_mutex);
      const auto now = ceph::coarse_real_clock::now();
      active_locks[table_name] = {lock_token, lock_result.etag,
                                   now, false, now, 0, mode};
    }

    struct lock_guard_t {
      Manager* mgr;
      const table_name_t& table_name;
      StorageMode mode;
      const std::string& bucket_name;
      const std::string& index_name;
      const std::string& token;
      optional_yield y;
      ~lock_guard_t() {
        {
          std::lock_guard lg(mgr->active_builds_mutex);
          mgr->active_locks.erase(table_name);
        }
        mgr->release_lock(table_name.ns, mode, bucket_name, index_name, token, y);
      }
    } lock_guard{this, table_name, mode, bucket_name, index_name, lock_token, y};

    // step 6b: now that the distributed lock is held, refresh the table handle to
    // the latest committed version. The handle opened at step 3 is a snapshot pinned
    // to the version that was current BEFORE the lock; between that open and here,
    // another instance (or the write path) may have committed new rows, run a COMPACT,
    // or finished a prior rebuild. Dropping to the latest version makes the step-6c
    // re-evaluation and the index build (step 10) operate on the freshest data under the
    // lock, instead of re-deciding and rebuilding from a stale snapshot. Non-fatal: on
    // failure we fall back to the pinned snapshot (previous behaviour) — correctness is
    // still protected by the lock and LanceDB's commit-conflict detection.
    {
      char* checkout_error_message = nullptr;
      if (const LanceDBError cerr = lancedb_table_checkout_latest(table, &checkout_error_message);
          cerr != LANCEDB_SUCCESS) {
        ldpp_dout(this, 1) << "WARNING: could not refresh table to latest version for "
            << bucket_name << "." << index_name << " (error_code=" << cerr << "): "
            << (checkout_error_message ? checkout_error_message : "unknown")
            << "; proceeding on the pre-lock snapshot" << dendl;
      }
      if (checkout_error_message) {
        lancedb_free_string(checkout_error_message);
      }
    }

    // step 6c: authoritative re-evaluation under the lock, on the version refreshed at
    // step 6b. Re-running the FULL tier decision (not just the old delete/ghost check)
    // means that if another instance already performed the equivalent maintenance between
    // our lock-free pre-check and acquiring the lock - a full/insert rebuild, a RETRAIN, a
    // segment merge, a fragment compact, a key refresh or a delete compaction - we see the
    // fresh stats here and skip the now-redundant (and possibly O(N) expensive) work
    // instead of acting on a stale decision. It also makes the tier choice, the
    // memory-ceiling estimate and the logged counts consistent with the version the build
    // actually operates on.
    auto eval = evaluate_maintenance(table, table_name, cfg);
    if (!eval) {
      return eval.error();
    }
    if (!*eval) {
      ldpp_dout(this, 1) << "INFO: " << bucket_name << "." << index_name
          << " maintenance no longer due on the latest version under the lock "
             "(another instance already handled it), skipping" << dendl;
      return RESULT_SKIPPED;
    }
    const maintenance_plan_t& plan = **eval;
    using tier::RebuildTier;
    const RebuildTier tier           = plan.tier;
    const uint64_t total_rows_int    = plan.total_rows;
    const uint64_t unindexed_rows    = plan.unindexed_rows;
    const uint64_t ghost_rows        = plan.ghost_rows;
    const uint64_t num_segments      = plan.num_segments;
    const bool fragment_trigger      = plan.fragment_trigger;
    const double drift_rebuild_ratio = plan.drift_rebuild_ratio;
    const double drift_retrain_ratio = plan.drift_retrain_ratio;
    const int64_t small_fragments = plan.small_fragments;
    const uint64_t effective_max_small_fragments = plan.effective_max_small_fragments;
    const int64_t key_uncovered = plan.key_uncovered;
    const uint64_t key_refresh_rows = cfg.key_refresh_rows;
    const bool compact_before_rebuild = cfg.compact_before_rebuild;

    // step 9: get distance metric for index config (needed for full rebuild tiers)
    DistanceMetric metric = s3vector::get_distance_metric(table, this);
    LanceDBDistanceType distance_type = to_lancedb_distance(metric);

    // step 10: dispatch to the appropriate maintenance tier
    if (tier_label) {
      *tier_label = tier::tier_name(tier);
    }
    ldpp_dout(this, 1) << "INFO: starting tier="
        << tier::tier_name(tier)
        << " for " << bucket_name << "." << index_name
        << " (unindexed=" << unindexed_rows
        << " ghost=" << ghost_rows
        << " segments=" << num_segments
        << " drift_rebuild=" << drift_rebuild_ratio
        << " drift_retrain=" << drift_retrain_ratio << ")" << dendl;

    int build_ret = 0;
    bool did_full_rebuild = false;
    bool compacted_first = false;

    switch (tier) {
      case RebuildTier::DELETE_MERGE_COMPACT:
        // MERGE consolidates the delta segments, COMPACT materialises the tombstones.
        // A MERGE failure must NOT block the COMPACT: the ghost rows are what triggered
        // this tier and COMPACT alone clears them (it remaps the index). The segments
        // are left for the SEGMENT tier to retry. num_indices_to_merge must be explicit
        // (default 0 is a no-op). The result is COMPACT's; PRUNE is best-effort.
        build_ret = tier::run_delete_merge_compact(
            [&] { return run_optimize_indices(table, LANCEDB_REINDEX_MERGE,
                                              static_cast<int>(num_segments)); },
            [&] { return run_compact_table(table, &table_name,
                                           tier::compact_materializes_deletions(tier)); },
            [&] { return run_prune_table(table, &table_name); },
            [&](int merge_ret) {
              ldpp_dout(this, 1) << "WARNING: s3vectors MERGE failed (ret=" << merge_ret
                  << ") in DELETE_MERGE_COMPACT for " << bucket_name << "." << index_name
                  << "; continuing with COMPACT to clear ghost rows" << dendl;
            });
        break;
      case RebuildTier::DELETE_COMPACT:
        build_ret = run_compact_table(table, &table_name,
                                      tier::compact_materializes_deletions(tier));
        if (build_ret == 0)
          run_prune_table(table, &table_name);  // best-effort: removes versions older than
                                   // rgw_s3vector_index_prune_retention_seconds (see run_prune_table)
        break;

      case RebuildTier::DRIFT_REBUILD:
        // The rebuild replaces the whole vector index, so compact first: the old index
        // is then not remapped (cheaper than rebuild + compact, see tier.h).
        if (tier::should_compact_before_rebuild(tier, fragment_trigger, compact_before_rebuild)) {
          ldpp_dout(this, 1) << "INFO: COMPACT before DRIFT_REBUILD for " << bucket_name << "."
              << index_name << " (small_fragments=" << small_fragments << " >= "
              << effective_max_small_fragments << ")" << dendl;
          if (run_compact_table(table, &table_name,
                                tier::compact_materializes_deletions(tier)) == 0) {
            compacted_first = true;
            run_prune_table(table, &table_name);
            if (tier_label) {
              *tier_label = std::string("COMPACT+") + tier::tier_name(tier);
            }
          }
        }
        build_ret = run_vector_index_build(table, distance_type);
        did_full_rebuild = (build_ret == 0);
        break;

      case RebuildTier::DRIFT_RETRAIN:
        build_ret = run_optimize_indices(table, LANCEDB_REINDEX_RETRAIN);
        if (build_ret == 0) {
          // Treat RETRAIN as a new baseline: centroids were retrained on current data.
          did_full_rebuild = true;
        }
        break;

      case RebuildTier::SEGMENT_MERGE:
        // num_indices_to_merge must be explicit — default 0 is a silent no-op.
        build_ret = run_optimize_indices(table, LANCEDB_REINDEX_MERGE,
                                         static_cast<int>(num_segments));
        break;

      case RebuildTier::INSERT_REBUILD:
        // No index exists yet — first build.
        build_ret = run_vector_index_build(table, distance_type);
        did_full_rebuild = (build_ret == 0);
        break;

      case RebuildTier::INSERT_APPEND:
        // COMPACT is NOT run here unconditionally: it rewrites the tail fragment every
        // cycle (write amplification; old files are reclaimed by the PRUNE retention).
        // The small-fragment trigger is honoured by the piggy-back step below.
        build_ret = run_optimize_indices(table, LANCEDB_REINDEX_APPEND);
        break;

      case RebuildTier::FRAGMENT_COMPACT:
        // I/O hygiene: merge many small fragment files into fewer large ones.
        // No index change — only the data layer is reorganised.
        build_ret = run_compact_table(table, &table_name,
                                      tier::compact_materializes_deletions(tier));
        if (build_ret == 0)
          run_prune_table(table, &table_name);
        break;

      case RebuildTier::KEY_REFRESH:
        // Only the scalar key index lags behind the data (see key_refresh_rows).
        build_ret = run_key_refresh(table);
        break;
    }

    // A full rebuild / RETRAIN leaves the key index as it was: refresh it now so the next
    // PutVectors does not scan every fragment written since its last refresh.
    if (build_ret == 0 && key_refresh_rows > 0 && tier::should_refresh_key_after(tier)) {
      ldpp_dout(this, 1) << "INFO: refreshing key index after tier=" << tier::tier_name(tier)
          << " for " << bucket_name << "." << index_name << " (key_uncovered=" << key_uncovered
          << ")" << dendl;
      run_key_refresh(table);  // best-effort
    }

    // Keep the small-fragment count bounded: under steady ingest FRAGMENT_COMPACT is
    // never selected (insert_trigger always wins), so compact here once the trigger fires.
    // Best-effort: a failure only leaves small files behind and does not fail the tier.
    if (build_ret == 0 && !compacted_first && tier::should_piggyback_compact(tier, fragment_trigger)) {
      ldpp_dout(this, 1) << "INFO: piggy-back COMPACT after tier=" << tier::tier_name(tier)
          << " for " << bucket_name << "." << index_name
          << " (small_fragments=" << small_fragments
          << " >= " << effective_max_small_fragments << ")" << dendl;
      if (run_compact_table(table, &table_name,
                            tier::compact_materializes_deletions(tier)) == 0) {
        run_prune_table(table, &table_name);  // best-effort (see run_prune_table)
        if (tier_label) {
          *tier_label += "+COMPACT";
        }
      }
    }

    // Record the new drift baseline(s). A RETRAIN refreshes centroids but keeps the same
    // K and data layout, so it resets ONLY the RETRAIN baseline; the rebuild baseline
    // keeps accumulating so a steadily-growing table eventually crosses drift_rebuild_ratio
    // and gets a true rebuild with fresh K (Gap C). A true full rebuild resets BOTH.
    // Persisted to table metadata (Gap A) so the baselines survive restart and are shared
    // across instances; the in-memory maps are kept as a fast fallback. The set_metadata
    // commit runs under the distributed lock still held here.
    if (did_full_rebuild) {
      const bool full_rebuild_tier = (tier != RebuildTier::DRIFT_RETRAIN);
      {
        std::lock_guard lg(pending_mutex);
        rows_at_retrain_[table_name] = total_rows_int;
        if (full_rebuild_tier) {
          rows_at_rebuild_[table_name] = total_rows_int;
        }
      }
      write_persisted_baselines(table, total_rows_int, full_rebuild_tier);
    }

    // step 11: check if the lock was lost during the build (detected by main-loop refresh)
    bool lock_lost = false;
    {
      std::lock_guard lg(active_builds_mutex);
      auto it = active_locks.find(table_name);
      if (it != active_locks.end()) {
        lock_lost = it->second.lock_lost;
      }
    }

    if (lock_lost) {
      ldpp_dout(this, 1) << "WARNING: lock was lost during build for "
          << bucket_name << "." << index_name << dendl;
    }

    if (build_ret == 0) {
      auto post_stats = get_vector_index_stats(table);
      if (post_stats) {
        ldpp_dout(this, 1) << "INFO: vector index build complete for "
            << bucket_name << "." << index_name
            << " (indexed=" << post_stats->num_indexed_rows
            << ", unindexed=" << post_stats->num_unindexed_rows << ")" << dendl;
      } else {
        ldpp_dout(this, 1) << "INFO: vector index build complete for "
            << bucket_name << "." << index_name << dendl;
      }
    } else if (build_ret == -ENOTSUP) {
      ldpp_dout(this, 1) << "WARNING: vector index build not possible for "
          << bucket_name << "." << index_name
          << " (permanent error, not retrying)" << dendl;
    } else {
      ldpp_dout(this, 1) << "ERROR: vector index build FAILED for "
          << bucket_name << "." << index_name
          << " (transient error, will retry)" << dendl;
      restore_pending(table_name);
    }

    return build_ret;
  }

  // ============================================================================
  // Lock refresh: keep distributed locks alive during long builds
  // ============================================================================

  // Scan the active locks and refresh any whose interval (TTL/3) has elapsed.
  //
  // The scan holds active_builds_mutex only for a short, I/O-free critical section
  // to snapshot the due locks and claim each one (refresh_in_flight=true). The
  // actual lock-refresh I/O is then performed by one refresh_one_lock() coroutine
  // PER lock, spawned on the main-loop io_context (never the blocking build-worker
  // pool). So:
  //   - the mutex is never held across I/O -> build start/finish on OTHER tables
  //     is not blocked by refresh I/O;
  //   - refreshes of different locks run concurrently -> a whole pass costs ~1 RTT
  //     instead of N*RTT, so the TTL/3 deadline holds even at a high
  //     max_concurrent_rebuilds (many simultaneous active locks).
  void refresh_active_locks(boost::asio::yield_context /*yield*/) {
    if (shutdown) return;

    const uint64_t lock_ttl = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_lock_ttl_seconds");
    const auto refresh_interval = std::chrono::seconds(lock_ttl / 3);
    const auto now = ceph::coarse_real_clock::now();

    // snapshot the locks due for refresh under a short, I/O-free lock.
    struct due_lock_t { table_name_t name; StorageMode mode; std::string token; std::string etag; };
    std::vector<due_lock_t> lockers_in_work;
    {
      std::lock_guard lg(active_builds_mutex);
      for (auto& [name, lock] : active_locks) {
        if (lock.lock_lost || lock.refresh_in_flight) continue;
        if (now - lock.last_refresh < refresh_interval) continue;
        lock.refresh_in_flight = true;  // claim: the next scan skips this lock until
                                        // refresh_one_lock writes back and clears it.

        //the vector contain only the locks that are due for refresh, i.e. locks that have not been refreshed in the last TTL/3 seconds and are not already being refreshed.
        //so we can spawn one coroutine per lock to refresh them concurrently.
        lockers_in_work.push_back({name, lock.mode, lock.token, lock.etag});
      }
    }

    // spawn one independent refresh coroutine per due lock. per-lock serialization
    // is guaranteed by refresh_in_flight (above); cross-lock parallelism comes from
    // these running concurrently on the main-loop io_context.
    for (const auto& d : lockers_in_work) {
      boost::asio::spawn(make_strand(main_loop_io_context), std::allocator_arg, make_stack_allocator(),
          [this, d](boost::asio::yield_context y) {
            refresh_one_lock(d.name, d.mode, d.token, d.etag, y);
          },
          [this, name = d.name, token = d.token](std::exception_ptr eptr) {
            if (!eptr) return;
            // on exception the normal write-back did not run: release our in-flight
            // claim (only if still our generation) so the lock is retried next scan.
            {
              std::lock_guard lg(active_builds_mutex);
              auto it = active_locks.find(name);
              if (it != active_locks.end() && it->second.token == token) {
                it->second.refresh_in_flight = false;
              }
            }
            try {
              std::rethrow_exception(eptr);
            } catch (const std::exception& e) {
              ldpp_dout(this, 0) << "ERROR: lock refresh coroutine exception for "
                  << name.bucket << "." << name.index << ": " << e.what() << dendl;
            }
          });
    }
  }

  // Refresh a single distributed lock. Runs OUTSIDE active_builds_mutex: the RADOS
  // round-trip (refresh_lock_object) is done unlocked, and the mutex is re-acquired
  // only briefly to write the result back. On write-back the entry is re-validated
  // — it may have been erased by a finished build, or released and re-acquired by a
  // new build under a different token — before the result is applied.
  void refresh_one_lock(const table_name_t& name,
                        StorageMode mode,
                        const std::string& token,
                        const std::string& etag,
                        boost::asio::yield_context yield) {
    const std::string lock_key = make_lock_key(name.index);
    //the actual refresh I/O is done outside the lock, so it doesn't block other builds or refreshes.
    const auto result = refresh_lock_object(name.ns, mode, name.bucket, lock_key, token, etag,
                                            optional_yield(yield));
    const auto now = ceph::coarse_real_clock::now();

    std::lock_guard lg(active_builds_mutex);//this lock is only held for a short time to update the lock state, so it doesn't block other builds or refreshes.
    auto it = active_locks.find(name);
    if (it == active_locks.end()) {
      // the build finished and erased the lock while we were refreshing it.
      return;
    }
    auto& lock = it->second;
    if (lock.token != token) {
      // stale generation: the lock was released and re-acquired by a new build.
      // Leave the new generation's state (incl. its own refresh_in_flight) alone.
      return;
    }
    lock.refresh_in_flight = false;  // release our claim on this generation
    if (lock.lock_lost) return;      // already marked lost by an earlier pass

    if (result.ret == 0) {
      // a new etag means the lock was successfully refreshed. 
      lock.etag = result.new_etag;
      // the lock timestamp is updated to the current time, the lock is still for another TTL seconds.
      lock.last_refresh = now;
      ++lock.refresh_count;
      ldpp_dout(this, 10) << "INFO: refreshed lock for "
          << name.bucket << "." << name.index << dendl;
      record_event(rebuild_event_t::Type::LOCK_REFRESH, name.ns.name(), name.bucket, name.index);
    } else if (result.ret == -ERR_PRECONDITION_FAILED) {
      // lock_lost: another instance reclaimed the lock (stolen) while we were refreshing it. mark it lost so the build can skip metadata updates.
      lock.lock_lost = true;
      ldpp_dout(this, 1) << "WARNING: lock lost (stolen) for "
          << name.bucket << "." << name.index
          << " during active build" << dendl;
      record_event(rebuild_event_t::Type::LOCK_LOST, name.ns.name(), name.bucket, name.index);
    } else {
      ldpp_dout(this, 1) << "WARNING: failed to refresh lock for "
          << name.bucket << "." << name.index
          << " (ret=" << result.ret << "), will retry" << dendl;
      record_event(rebuild_event_t::Type::LOCK_REFRESH_FAIL, name.ns.name(), name.bucket, name.index);
    }
  }

  // ============================================================================
  // Control-message / session loop
  // ============================================================================
  //
  // Runs on the build-worker io_context (the multi-threaded pool), NOT on the
  // dedicated main-loop thread. SESSION_CREATE/SESSION_DELETE perform synchronous
  // blocking LanceDB FFI (create / free a session); keeping them off the main loop
  // means that blocking can never stall the main loop's periodic lock refresh. A
  // single coroutine drains the whole queue, so all control messages (REMOVE /
  // SESSION_CREATE / SESSION_DELETE) stay strictly ordered without an extra strand.
  void process_messages(boost::asio::yield_context yield) {
    ldpp_dout(this, 5) << "INFO: start processing control messages" << dendl;
    while (!shutdown) {
      // consume control messages (REMOVE / SESSION_CREATE / SESSION_DELETE)
      messages.consume_all([this](auto message) {
        std::unique_ptr<message_t> message_guard(message);
        const auto table_name = std::move(message->table_name);
        const auto session_name = std::move(message->session_name);
        switch(message->type) {
          case message_t::Op::REMOVE:
            {
              ldpp_dout(this, 20) << "INFO: received remove message for table: " << table_name.bucket << "." << table_name.index << dendl;
              std::lock_guard lg(pending_mutex);
              pending_mutations.erase(table_name);
              last_rebuild_epoch.erase(table_name);
              // Drop ALL per-table in-memory state keyed by this index (follow-ups §5b).
              // Without this, create/delete churn leaks one map entry per ever-deleted index,
              // and an index recreated with the same (bucket, index) name would inherit stale
              // drift baselines / cooldowns from the dropped one. All of these maps are
              // guarded by pending_mutex, already held here.
              rows_at_rebuild_.erase(table_name);
              rows_at_retrain_.erase(table_name);
              compact_cooldown_until_.erase(table_name);
              last_memory_alert_epoch_.erase(table_name);
              last_prune_epoch_.erase(table_name);
              return;
            }
          case message_t::Op::SESSION_CREATE:
            {
              ldpp_dout(this, 20) << "INFO: received session create message for bucket: " << session_name.second <<
                " of namespace: " << session_name.first << dendl;
              {
                std::shared_lock l(sessions_mutex);
                if (sessions.find(session_name) != sessions.end()) {
                  ldpp_dout(this, 20) << "INFO: session already exists for bucket: " << session_name.second <<
                    " of namespace: " << session_name.first << dendl;
                  return;
                }
              }

              // Session messages are processed serially. Keep bucket I/O and
              // session construction outside the lock used by session readers.
              const std::string backend_str = cct->_conf.get_val<std::string>("rgw_s3vector_backend");
              BackendType backend_type;
              if (int ret = get_backend_type(backend_str, backend_type); ret < 0) {
                ldpp_dout(this, 1) << "ERROR: unrecognized backend type: " << backend_str << dendl;
                return;
              }
              LanceDBSession* session = nullptr;

              // To pass custom LanceDBSessionOptions for cache sizes etc.
              const LanceDBSessionOptions* options = nullptr;

              // NOTE: this is a synchronous blocking FFI call; it runs here on the
              // worker pool precisely so it cannot block the main loop's refresh.
              if (is_rgw_backend(backend_type)) {
                StorageMode mode;
                if (int r = get_bucket_storage_mode(this, driver, message->ns,
                                                    session_name.second, mode, null_yield); r < 0) {
                  ldpp_dout(this, 1) << "ERROR: failed to read vector bucket storage mode: " << r << dendl;
                  return;
                }
                const bool use_vector_bucket = uses_vector_bucket_storage(mode);
                session = create_rgw_session(this, driver,
                    use_vector_bucket ? message->ns.name() : message->ns.tenant,
                    use_vector_bucket, options);
              } else {
                session = lancedb_session_new(options);
              }
              if (!session) {
                ldpp_dout(this, 1) << "ERROR: failed to create session for bucket: " << session_name.second <<
                  " of namespace: " << session_name.first << dendl;
                return;
              }
              ldpp_dout(this, 20) << "INFO: created session for bucket: " << session_name.second <<
                " of namespace: " << session_name.first << dendl;

              SessionPtr session_ptr(session, LanceDBSessionDeleter());
              std::unique_lock l(sessions_mutex);
              sessions.emplace(session_name, std::move(session_ptr));
              return;
            }
          case message_t::Op::SESSION_DELETE:
            {
              ldpp_dout(this, 20) << "INFO: received session delete message for bucket: " << session_name.second <<
                " of namespace: " << session_name.first << dendl;
              std::unique_lock l(sessions_mutex);
              if (sessions.erase(session_name) > 0) {
                ldpp_dout(this, 20) << "INFO: deleted session for bucket: " << session_name.second <<
                  " of namespace: " << session_name.first << dendl;
              } else {
                ldpp_dout(this, 20) << "INFO: session doesn't exist for bucket: " << session_name.second <<
                  " of namespace: " << session_name.first << dendl;
              }
              return;
            }
          default:
            return;
        }
      });

      async_sleep(yield, idle_sleep);
    }
    ldpp_dout(this, 5) << "INFO: stopped processing control messages" << dendl;
  }

  // ============================================================================
  // Main processing loop
  // ============================================================================

  // Periodic memory attribution log (level 1, at most every 30 s): LanceDB session cache
  // sizes per vector bucket next to glibc malloc statistics. Parsed by the workload tests.
  void log_memory_stats() {
    static std::atomic<int64_t> last_epoch{0};
    const int64_t now_s = ceph::coarse_real_clock::to_time_t(ceph::coarse_real_clock::now());
    int64_t prev = last_epoch.load(std::memory_order_relaxed);
    if (now_s - prev < 30 || !last_epoch.compare_exchange_strong(prev, now_s)) {
      return;
    }
    uint64_t idx_bytes = 0, meta_bytes = 0, idx_hits = 0, idx_miss = 0;
    size_t nsessions = 0;
    {
      std::shared_lock l(sessions_mutex);
      nsessions = sessions.size();
      for (const auto& [name, session] : sessions) {
        LanceDBSessionCacheStats is = {}, ms = {};
        if (lancedb_session_index_cache_stats(session.get(), &is, nullptr) == LANCEDB_SUCCESS) {
          idx_bytes += is.size_bytes;
          idx_hits += is.hits;
          idx_miss += is.misses;
        }
        if (lancedb_session_metadata_cache_stats(session.get(), &ms, nullptr) == LANCEDB_SUCCESS) {
          meta_bytes += ms.size_bytes;
        }
      }
    }
    uint64_t rss_kb = 0;
    if (FILE* f = fopen("/proc/self/statm", "r")) {
      unsigned long size = 0, res = 0;
      if (fscanf(f, "%lu %lu", &size, &res) == 2) {
        rss_kb = res * (static_cast<unsigned long>(sysconf(_SC_PAGESIZE)) / 1024);
      }
      fclose(f);
    }
    uint64_t m_inuse = 0, m_free = 0, m_arena = 0, m_mmap = 0;
#if defined(__GLIBC__) && __GLIBC_PREREQ(2, 33)
    const struct mallinfo2 mi = mallinfo2();
    m_inuse = mi.uordblks;
    m_free = mi.fordblks;
    m_arena = mi.arena;
    m_mmap = mi.hblkhd;
#endif
    uint64_t trimmed = 0, trim_ms = 0;
    if (cct->_conf.get_val<bool>("rgw_s3vector_malloc_trim")) {
      const auto trim_start = std::chrono::steady_clock::now();
      malloc_trim(0);
      trim_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - trim_start).count();
      if (FILE* f = fopen("/proc/self/statm", "r")) {
        unsigned long size = 0, res = 0;
        if (fscanf(f, "%lu %lu", &size, &res) == 2) {
          const uint64_t after_kb = res * (static_cast<unsigned long>(sysconf(_SC_PAGESIZE)) / 1024);
          trimmed = rss_kb > after_kb ? rss_kb - after_kb : 0;
        }
        fclose(f);
      }
    }
    ldpp_dout(this, 1) << "INFO: s3vectors memstats: trimmed_kb=" << trimmed << " trim_ms=" << trim_ms << " sessions=" << nsessions
        << " index_cache_bytes=" << idx_bytes << " metadata_cache_bytes=" << meta_bytes
        << " index_cache_hits=" << idx_hits << " index_cache_misses=" << idx_miss
        << " rss_kb=" << rss_kb << " malloc_inuse=" << m_inuse << " malloc_free=" << m_free
        << " malloc_arena=" << m_arena << " malloc_mmap=" << m_mmap << dendl;
  }

  void process_tables(boost::asio::yield_context yield) {
    ldpp_dout(this, 5) << "INFO: start processing tables" << dendl;
    while (!shutdown) {
      log_memory_stats();
      const int max_concurrent = cct->_conf.get_val<int64_t>("rgw_s3vector_max_concurrent_rebuilds");
      const auto cooldown = std::chrono::seconds(
          cct->_conf.get_val<uint64_t>("rgw_s3vector_index_rebuild_cooldown"));

      // 1. pause switch: rgw_s3vector_max_concurrent_rebuilds == 0 stops the
      // worker from starting new rebuilds. Control messages keep being consumed by
      // the separate process_messages loop (so table/session bookkeeping stays
      // current), and here we skip the table scan below - so pending mutation
      // counters are NOT consumed (no rebuild signal is lost) and no LIMIT_REACHED
      // event is emitted on every scan while paused. We still fall through to
      // refresh_active_locks() so that any build already in flight when the pause
      // took effect keeps its distributed lock alive until it finishes. Raising the
      // value resumes rebuilds normally.
      const bool paused = (max_concurrent <= 0);
      if (paused) {
        ldpp_dout(this, 20) << "INFO: background rebuilds paused "
            "(rgw_s3vector_max_concurrent_rebuilds=0), skipping table scan" << dendl;
      }

      // 2. scan pending_mutations for tables needing a rebuild.
      // Copy the set under lock (brief), then iterate the copy lock-free.
      // New mutations arriving during iteration are fine — they stay in the
      // set and will be picked up on the next tick.
      if (!paused) {
        std::unordered_set<table_name_t, boost::hash<table_name_t>> work;
        {
          std::lock_guard lg(pending_mutex);
          work = pending_mutations;
          pending_mutations.clear();
        }
        const auto now_epoch = ceph::coarse_real_clock::to_time_t(
            ceph::coarse_real_clock::now());
        for (auto wit = work.begin(); wit != work.end(); ++wit) {
          const auto& name = *wit;
          if (active_rebuild_count.load(std::memory_order_relaxed) >= max_concurrent) {
            ldpp_dout(this, 1) << "INFO: rebuild concurrency limit reached"
                << " (active_rebuilds=" << active_rebuild_count.load(std::memory_order_relaxed)
                << ", max_concurrent=" << max_concurrent
                << "), deferring remaining tables" << dendl;
            record_event(rebuild_event_t::Type::LIMIT_REACHED, "", "", "",
                         active_rebuild_count.load(std::memory_order_relaxed),
                         max_concurrent);
            // re-queue only the unprocessed entries (from current position onward)
            std::lock_guard lg(pending_mutex);
            for (auto rem = wit; rem != work.end(); ++rem) {
              pending_mutations.insert(*rem);
            }
            break;
          }

          // cooldown check: read the per-table last-rebuild epoch atomically
          {
            auto it = last_rebuild_epoch.find(name);
            if (it != last_rebuild_epoch.end()) {
              const int64_t last = it->second.load(std::memory_order_relaxed);
              if (now_epoch - last < cooldown.count()) {
                ldpp_dout(this, 20) << "INFO: table " << name.bucket << "." << name.index
                    << " under cooldown, re-queuing" << dendl;
                restore_pending(name);
                continue;
              }
            }
          }

          // fast-path dedup: skip if this instance already holds the distributed
          // lock for this table. The authoritative dedup is the distributed lock
          // itself; restore_pending() handles the race window between here and
          // lock acquisition.
          {
            std::lock_guard lg(active_builds_mutex);
            if (active_locks.count(name)) {
              restore_pending(name);
              continue;
            }
          }

          perf_counters_->set(l_rgw_s3v_bg_rebuilds_active,
                              active_rebuild_count.fetch_add(1, std::memory_order_relaxed) + 1);

          ldpp_dout(this, 1) << "INFO: spawning rebuild coroutine for "
              << name.bucket << "." << name.index
              << " (active_rebuilds=" << active_rebuild_count.load(std::memory_order_relaxed)
              << "/" << max_concurrent << ")" << dendl;

          record_event(rebuild_event_t::Type::SPAWN, name.ns.name(), name.bucket, name.index,
                       active_rebuild_count.load(std::memory_order_relaxed),
                       max_concurrent);

          boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
              [this, table_name = name, max_concurrent](boost::asio::yield_context yield) {
            const auto build_start = ceph::coarse_real_clock::now();
            std::string finished_tier;
            const int rc = process_table(table_name, yield, &finished_tier);
            // Update the last-evaluation epoch for every outcome that does NOT
            // put the table back into pending_mutations:
            //   rc == 0  (RESULT_SUCCESS):         successful rebuild
            //   rc == 1  (RESULT_SKIPPED):         below threshold / lock gone
            //   rc == 3  (RESULT_REBUILD_DISABLED): thresholds disabled
            // Excluded (restore_pending was already called, table will retry):
            //   rc == 2  (RESULT_ALREADY_BUILDING): this instance building it
            //   rc <  0  (error):                   transient failure
            // Without this, a RESULT_SKIPPED evaluation (below threshold) does
            // not advance the epoch → cooldown never fires → table is
            // re-selected on every scan tick that has a pending mutation.
            if (rc >= 0 && rc != RESULT_ALREADY_BUILDING) {
              // No mutex needed: the map entry was created under pending_mutex
              // by notify_index_mutation, and at most one coroutine reaches
              // this point per table at a time (distributed lock).
              auto it = last_rebuild_epoch.find(table_name);
              if (it != last_rebuild_epoch.end()) {
                it->second.store(
                    ceph::coarse_real_clock::to_time_t(ceph::coarse_real_clock::now()),
                    std::memory_order_relaxed);
              }
            } else if (rc < 0) {
              ldpp_dout(this, 1) << "ERROR: failed to process table: " << table_name.bucket
                  << "." << table_name.index << " with error code: " << rc << dendl;
            }
            ldpp_dout(this, 1) << "INFO: rebuild coroutine finished for "
                << table_name.bucket << "." << table_name.index
                << " (active_rebuilds=" << active_rebuild_count.load(std::memory_order_relaxed)
                << ", rc=" << rc << ")" << dendl;
            const int duration_ms = static_cast<int>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    ceph::coarse_real_clock::now() - build_start).count());
            const auto result = (rc == 0) ? rebuild_event_t::Result::SUCCESS
                              : (rc < 0)  ? rebuild_event_t::Result::FAILURE
                                          : rebuild_event_t::Result::SKIPPED;
            record_event(rebuild_event_t::Type::FINISH, table_name.ns.name(),
                         table_name.bucket, table_name.index,
                         active_rebuild_count.load(std::memory_order_relaxed),
                         max_concurrent, duration_ms, result, finished_tier);
          }, [this, table_name = name] (std::exception_ptr eptr) {
            if (eptr) {
              try {
                std::rethrow_exception(eptr);
              } catch (const std::exception& e) {
                ldpp_dout(this, 0) << "ERROR: rebuild coroutine exception for "
                    << table_name.bucket << "." << table_name.index
                    << ": " << e.what() << dendl;
              }
              restore_pending(table_name);
            }
            perf_counters_->set(l_rgw_s3v_bg_rebuilds_active,
                                active_rebuild_count.fetch_sub(1, std::memory_order_relaxed) - 1);
          });
        }
      }// end of scan pending_mutations

      // 3. refresh distributed lock timestamps for active builds
      refresh_active_locks(yield);

      async_sleep(yield, idle_sleep);
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done processing all table and session operations" << dendl;
  }
 
public:

  ~Manager() {
    if (perf_counters_) {
      cct->get_perfcounters_collection()->remove(perf_counters_);
      delete perf_counters_;
      perf_counters_ = nullptr;
    }
    messages.consume_all([](auto message) {
      std::unique_ptr<message_t> message_guard(message);
    });
  }

  void stop() {
    ldpp_dout(this, 5) << "INFO: manager received stop signal. shutting down..." << dendl;
    shutdown = true;
    work_guard.reset();
    main_loop_work_guard.reset();

    // Stop the dedicated main-loop thread first: once it exits it spawns no new
    // builds and stops refreshing locks. In-flight builds keep running on the
    // worker pool and are drained below.
    if (main_loop_thread.joinable()) {
      auto future = std::async(std::launch::async, [this]() { main_loop_thread.join(); });
      if (future.wait_for(idle_sleep*2) == std::future_status::timeout) {
        if (!main_loop_io_context.stopped()) {
          ldpp_dout(this, 5) << "INFO: force shutdown of main loop" << dendl;
          main_loop_io_context.stop();
        }
        future.wait();
      }
    }

    for (auto& worker : workers) {
      if (worker.joinable()) {
        // try graceful shutdown first
        auto future = std::async(std::launch::async, [&worker]() {worker.join();});
        if (future.wait_for(idle_sleep*2) == std::future_status::timeout) {
          // force stop if graceful shutdown takes too long
          if (!io_context.stopped()) {
            ldpp_dout(this, 5) << "INFO: force shutdown of manager" << dendl;
            io_context.stop();
          }
          future.wait();
        }
      }
    }
    ldpp_dout(this, 5) << "INFO: manager shutdown ended" << dendl;
  }

  void init() {
    // cache the daemon identity once so every status report is unambiguously
    // scoped to this instance. host_id is "<instance_id>-<zone>-<zonegroup>";
    // instance_id is the monitor-assigned global_id (leading, dash-free field).
    host_id_ = driver->get_host_id();
    const auto dash = host_id_.find('-');
    instance_id_ = (dash == std::string::npos) ? host_id_ : host_id_.substr(0, dash);

    // Launch the main loop FIRST, before the build-worker pool, on its own
    // dedicated thread (main_loop_io_context, run by a single thread). This is the
    // one coroutine that scans for rebuilds and — critically — refreshes the
    // distributed locks; giving it a private thread means lock refresh can never be
    // starved by the synchronous LanceDB builds that occupy the worker pool below.
    boost::asio::spawn(make_strand(main_loop_io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          process_tables(yield);
        }, [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });
    main_loop_thread = std::thread([this]() {
      ceph_pthread_setname("s3v-mainloop");
      try {
        ldpp_dout(this, 10) << "INFO: main loop thread started" << dendl;
        main_loop_io_context.run();
        ldpp_dout(this, 10) << "INFO: main loop thread ended" << dendl;
      } catch (const std::exception& err) {
        ldpp_dout(this, 1) << "ERROR: main loop thread failed with error: " << err.what() << dendl;
        throw err;
      }
    });

    // Control-message / session loop: runs on the build-worker pool (below), so its
    // blocking session FFI (SESSION_CREATE/DELETE) never stalls the main loop's lock
    // refresh. A single coroutine keeps all control messages ordered.
    boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          process_messages(yield);
        }, [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });

    // Build-worker pool: runs the per-table build coroutines (process_table) — which
    // block their thread for the whole synchronous LanceDB FFI build — plus the
    // single process_messages coroutine spawned above. The main loop has its own
    // dedicated thread, so these workers no longer need to leave one free for lock
    // refresh; the floor is therefore 1. For full build parallelism, size the pool
    // to rgw_s3vector_max_concurrent_rebuilds — a smaller pool just serializes some
    // builds (and may briefly defer session processing behind a build), it is not a
    // correctness issue.
    const int configured_workers =
        static_cast<int>(cct->_conf.get_val<int64_t>("rgw_s3vector_background_workers"));
    const int num_workers = std::max(1, configured_workers);
    if (configured_workers < 1) {
      ldpp_dout(this, 0) << "WARNING: rgw_s3vector_background_workers="
          << configured_workers << " is below the required minimum of 1; "
          << "using " << num_workers << dendl;
    }
    for (int i = 0; i < num_workers; ++i) {
      workers.emplace_back(std::thread([this, i]() {
        const auto name = fmt::format("s3v-worker-{}", i);
        ceph_pthread_setname(name.c_str());
        try {
          ldpp_dout(this, 10) << "INFO: worker " << i << " started" << dendl;
          io_context.run();
          ldpp_dout(this, 10) << "INFO: worker " << i << " ended" << dendl;
        } catch (const std::exception& err) {
          ldpp_dout(this, 1) << "ERROR: worker " << i << " failed with error: " << err.what() << dendl;
          throw err;
        }
      }));
    }
    ldpp_dout(this, 10) << "INFO: started manager with 1 dedicated main-loop thread + "
        << num_workers << " build-worker threads" << dendl;
  }

  bool notify_index(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name,
      const std::string& index_name, message_t::Op op) {
    if (shutdown) {
      ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about index: manager is shutting down" << dendl;
      return false;
    }
    auto message_guard = std::make_unique<message_t>(ns, bucket_name, index_name, op);
    if (messages.push(message_guard.get())) {
      std::ignore = message_guard.release(); // ownership transferred to the queue
      ldpp_dout(dpp, 20) << "INFO: notified s3vectors manager about index" << dendl;
      return true;
    }
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about index: queue is full" << dendl;
    return false;
  }

  bool notify_index_mutation(const DoutPrefixProvider* dpp,
                             const bucket_namespace_t& ns,
                             const std::string& bucket_name,
                             const std::string& index_name,
                             uint64_t row_count,
                             bool is_delete) {
    if (shutdown) {
      ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about index mutation: manager is shutting down" << dendl;
      return false;
    }
    const table_name_t table_name{ns, bucket_name, index_name};

    {
      std::lock_guard lg(pending_mutex);
      pending_mutations.insert(table_name);
      // create the cooldown entry on first mutation so the coroutine can write
      // the epoch atomically without structural map changes
      last_rebuild_epoch.emplace(table_name, int64_t{0});
    }
    ldpp_dout(dpp, 20) << "INFO: pending mutation recorded for "
        << ns.name() << "/" << bucket_name << "." << index_name << dendl;
    return true;
  }

  bool notify_session(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, message_t::Op op) {
    if (shutdown) {
      ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about session: manager is shutting down" << dendl;
      return false;
    }
    auto message_guard = std::make_unique<message_t>(ns, bucket_name, "", op);
    if (messages.push(message_guard.get())) {
      std::ignore = message_guard.release(); // ownership transferred to the queue
      ldpp_dout(dpp, 20) << "INFO: notified s3vectors manager about session" << dendl;
      return true;
    }
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about session: queue is full" << dendl;
    return false;
  }

  std::shared_ptr<const LanceDBSession> get_session(const bucket_namespace_t& ns, const std::string& bucket_name) {
    std::shared_lock l(sessions_mutex);
    auto it = sessions.find(session_name_t(ns.name(), bucket_name));
    if (it == sessions.end()) {
      return nullptr;
    }
    return it->second;
  }

  // Snapshot of this instance's rebuild status + aggregate counters.
  background_status_t get_background_status() {
    background_status_t st;
    st.instance_id = instance_id_;
    st.host_id = host_id_;
    st.active_rebuilds = active_rebuild_count.load(std::memory_order_relaxed);
    st.max_concurrent_rebuilds =
        cct->_conf.get_val<int64_t>("rgw_s3vector_max_concurrent_rebuilds");
    st.num_workers = static_cast<int>(workers.size());
    {
      std::lock_guard lg(pending_mutex);
      st.tables_tracked = static_cast<int>(pending_mutations.size());
    }
    // aggregate counters are exposed via PerfCounters (see the perf collection),
    // not in this admin reply.
    {
      std::lock_guard lg(active_builds_mutex);
      for (const auto& [name, lock] : active_locks) {
        active_build_info_t info;
        info.tenant = name.ns.name();
        info.bucket = name.bucket;
        info.index = name.index;
        info.start_time = lock.start_time;
        info.lock_refreshes = lock.refresh_count;
        st.active_builds_list.push_back(std::move(info));
      }
    }
    return st;
  }

  // Return recorded events, optionally filtered by timestamp and bucket.
  // Hard-caps the result at rgw_s3vector_event_log_size entries (same value as
  // the ring buffer); sets result.truncated + result.total_matched when the
  // filtered set exceeds that cap so the caller can surface it to operators.
  rebuild_events_result_t get_rebuild_events(uint64_t since_epoch,
                                             const std::string& tenant_filter,
                                             const std::string& bucket_filter) {
    const size_t hard_cap = std::max<uint64_t>(
        1, cct->_conf.get_val<uint64_t>("rgw_s3vector_event_log_size"));
    rebuild_events_result_t result;
    std::lock_guard lg(event_log_mutex_);
    result.events.reserve(std::min(event_log_.size(), hard_cap));
    for (const auto& e : event_log_) {
      if (since_epoch > 0) {
        const auto ev_epoch = static_cast<uint64_t>(
            ceph::coarse_real_clock::to_time_t(e.timestamp));
        if (ev_epoch < since_epoch) continue;
      }
      if (!tenant_filter.empty() && e.tenant != tenant_filter) continue;
      if (!bucket_filter.empty() && e.bucket != bucket_filter) continue;
      ++result.total_matched;
      if (result.events.size() < hard_cap) {
        rebuild_event_info_t info;
        info.type = event_type_to_str(e.type);
        info.timestamp = e.timestamp;
        info.tenant = e.tenant;
        info.bucket = e.bucket;
        info.index = e.index;
        info.active_rebuilds = e.active_rebuilds;
        info.max_concurrent = e.max_concurrent;
        info.duration_ms = e.duration_ms;
        info.result = event_result_to_str(e.result);
        info.tier = e.tier;
        info.repeat_count = e.repeat_count;
        result.events.push_back(std::move(info));
      }
    }
    result.truncated = (result.total_matched > result.events.size());
    return result;
  }

  Manager(CephContext* _cct, rgw::sal::Driver* _driver) :
    cct(_cct),
    work_guard(boost::asio::make_work_guard(io_context)),
    main_loop_work_guard(boost::asio::make_work_guard(main_loop_io_context)),
    driver(_driver),
    messages(8192)
  {
    PerfCountersBuilder pcb(cct, "rgw_s3vector_background",
                            l_rgw_s3v_bg_first, l_rgw_s3v_bg_last);
    pcb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_rgw_s3v_bg_rebuilds_started, "rebuilds_started",
                        "Background index rebuilds started");
    pcb.add_u64_counter(l_rgw_s3v_bg_rebuilds_completed, "rebuilds_completed",
                        "Background index rebuilds completed successfully");
    pcb.add_u64_counter(l_rgw_s3v_bg_rebuilds_failed, "rebuilds_failed",
                        "Background index rebuilds that failed");
    pcb.add_u64(l_rgw_s3v_bg_rebuilds_active, "rebuilds_active",
                "Background index rebuilds currently in flight");
    pcb.add_u64_counter(l_rgw_s3v_bg_limit_reached, "limit_reached",
                        "Scans that hit the max concurrent rebuild limit");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_refresh, "lock_refresh",
                        "Distributed lock refreshes during active builds");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_lost, "lock_lost",
                        "Distributed locks lost (stolen) during active builds");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_refresh_fail, "lock_refresh_fail",
                        "Distributed lock refresh failures (transient)");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_bucket_load_fail, "lock_bucket_load_fail",
                        "Lock-storage bucket load failures that blocked a rebuild (major)");
    // Per-tier operation durations (avg = sum/count; both are scraped).
    pcb.add_time_avg(l_rgw_s3v_bg_t_rebuild, "tier_rebuild_time",
                     "Wall time of a full vector-index build (INSERT_REBUILD / DRIFT_REBUILD)");
    pcb.add_time_avg(l_rgw_s3v_bg_t_retrain, "tier_retrain_time",
                     "Wall time of a DRIFT_RETRAIN (k-means re-run)");
    pcb.add_time_avg(l_rgw_s3v_bg_t_compact, "tier_compact_time",
                     "Wall time of a COMPACT (fragment merge + O(rows) index remap)");
    pcb.add_time_avg(l_rgw_s3v_bg_t_prune, "tier_prune_time",
                     "Wall time of a PRUNE (old-version removal)");
    pcb.add_time_avg(l_rgw_s3v_bg_t_append, "tier_append_time",
                     "Wall time of an INSERT_APPEND (index delta segment)");
    pcb.add_time_avg(l_rgw_s3v_bg_t_merge, "tier_merge_time",
                     "Wall time of a SEGMENT_MERGE / delete MERGE");
    pcb.add_time_avg(l_rgw_s3v_bg_t_key_refresh, "tier_key_refresh_time",
                     "Wall time of a key (BTREE) index refresh");
    perf_counters_ = pcb.create_perf_counters();
    cct->get_perfcounters_collection()->add(perf_counters_);
  }
};

std::unique_ptr<Manager> s_manager;

bool init(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver) {
  if (s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to init s3vectors manager: already exists" << dendl;
    return false;
  }
  s_manager = std::make_unique<Manager>(dpp->get_cct(), driver);
  s_manager->init();
  return true;
}

void shutdown() {
  if (!s_manager) return;
  s_manager->stop();
  s_manager.reset();
}

void pause() {
  shutdown();
}

void resume(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver) {
  init(dpp, driver);
}

bool notify_index_update(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name, uint64_t row_count) {
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about table update: manager is not initialized" << dendl;
    return false;
  }
  return s_manager->notify_index_mutation(dpp, ns, bucket_name, index_name, row_count, false);
}

bool notify_index_delete(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name, uint64_t row_count) {
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about table delete: manager is not initialized" << dendl;
    return false;
  }
  return s_manager->notify_index_mutation(dpp, ns, bucket_name, index_name, row_count, true);
}

bool notify_index_remove(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name) {
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about table remove: manager is not initialized" << dendl;
    return false;
  }
  return s_manager->notify_index(dpp, ns, bucket_name, index_name, Manager::message_t::Op::REMOVE);
}

std::shared_ptr<const LanceDBSession> get_session(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name) {
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get LanceDB session for bucket: manager is not initialized" << dendl;
    return nullptr;
  }
  return s_manager->get_session(ns, bucket_name);
}

bool notify_session_create(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name) {
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about session creation: manager is not initialized" << dendl;
    return false; 
  }
  return s_manager->notify_session(dpp, ns, bucket_name, Manager::message_t::Op::SESSION_CREATE);
}

bool notify_session_delete(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name) {
  if (!s_manager) {
    // radosgw-admin can delete vector buckets without starting the manager.
    // There is no cached session to invalidate in that process.
    ldpp_dout(dpp, 20) << "skipping s3vectors session deletion notification: "
                        "manager is not initialized" << dendl;
    return false;
  }
  return s_manager->notify_session(dpp, ns, bucket_name, Manager::message_t::Op::SESSION_DELETE);
}

background_status_t get_background_status() {
  if (!s_manager) {
    return {};
  }
  return s_manager->get_background_status();
}

rebuild_events_result_t get_rebuild_events(uint64_t since_epoch,
                                           const std::string& tenant_filter,
                                           const std::string& bucket_filter) {
  if (!s_manager) {
    return {};
  }
  return s_manager->get_rebuild_events(since_epoch, tenant_filter, bucket_filter);
}



} // namespace rgw::s3vector
