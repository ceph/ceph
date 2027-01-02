// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_PEER_REPLAYER_H
#define CEPHFS_MIRROR_PEER_REPLAYER_H

#include "common/Clock.h"
#include "common/Formatter.h"
#include "common/Thread.h"
#include "include/utime.h"
#include "mds/FSMap.h"
#include "ServiceDaemon.h"
#include "Types.h"
#include "json_spirit/json_spirit.h"
#include "Checkpoint.h"

#include <deque>
#include <functional>
#include <map>
#include <queue>
#include <set>
#include <stack>
#include <string>
#include <vector>

#include <boost/optional.hpp>

namespace cephfs {
namespace mirror {

class FSMirror;
class PeerReplayerAdminSocketHook;

class PeerReplayer {
public:
  PeerReplayer(CephContext *cct, FSMirror *fs_mirror,
               RadosRef local_cluster, const Filesystem &filesystem,
               const Peer &peer, const std::set<std::string, std::less<>> &directories,
               IoCtxRef local_ioctx, MountRef mount, ServiceDaemon *service_daemon);
  ~PeerReplayer();

  // initialize replayer for a peer
  int init();

  // shutdown replayer for a peer
  void shutdown();

  // add a directory to mirror queue
  void add_directory(std::string_view dir_root);

  // remove a directory from queue
  void remove_directory(std::string_view dir_root, bool purging = false);

  static std::string sync_stat_omap_prefix(const Filesystem &filesystem);
  static std::string sync_stat_omap_prefix(const Filesystem &filesystem,
                                           const Peer &peer);

  // admin socket helpers
  void peer_status(Formatter *f);

  // reopen logs
  void reopen_logs();

private:
  inline static const std::string PRIMARY_SNAP_ID_KEY = "primary_snap_id";

  inline static const std::string SERVICE_DAEMON_FAILED_DIR_COUNT_KEY = "failure_count";
  inline static const std::string SERVICE_DAEMON_RECOVERED_DIR_COUNT_KEY = "recovery_count";

  using Snapshot = std::pair<std::string, uint64_t>;

  // file descriptor "triplet" for synchronizing a snapshot
  // w/ an added MountRef for accessing "previous" snapshot.
  struct FHandles {
    // open file descriptor on the snap directory for snapshot
    // currently being synchronized. Always use this fd with
    // @m_local_mount.
    int c_fd;

    // open file descriptor on the "previous" snapshot or on
    // dir_root on remote filesystem (based on if the snapshot
    // can be used for incremental transfer). Always use this
    // fd with p_mnt which either points to @m_local_mount (
    // for local incremental comparison) or @m_remote_mount (
    // for remote incremental comparison).
    int p_fd;
    MountRef p_mnt;

    // open file descriptor on dir_root on remote filesystem.
    // Always use this fd with @m_remote_mount.
    int r_fd_dir_root;
  };

  bool is_stopping() {
    return m_stopping.load(std::memory_order_acquire);
  }

  struct Replayer;
  class SnapshotReplayerThread : public Thread {
  public:
    SnapshotReplayerThread(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
    }

    void *entry() override {
      m_peer_replayer->run(this);
      return 0;
    }

  private:
    PeerReplayer *m_peer_replayer;
  };

  class SnapshotDataSyncThreadGuard {
  public:
    explicit SnapshotDataSyncThreadGuard(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
      m_peer_replayer->m_active_datasync_threads.fetch_add(1, std::memory_order_relaxed);
    }

    ~SnapshotDataSyncThreadGuard() {
      m_peer_replayer->m_active_datasync_threads.fetch_sub(1, std::memory_order_relaxed);
    }

    SnapshotDataSyncThreadGuard(const SnapshotDataSyncThreadGuard&) = delete;
    SnapshotDataSyncThreadGuard& operator=(const SnapshotDataSyncThreadGuard&) = delete;

  private:
    PeerReplayer* m_peer_replayer;
  };

  class SnapshotDataSyncThread : public Thread {
  public:
    SnapshotDataSyncThread(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
    }

    void *entry() override {
      SnapshotDataSyncThreadGuard guard(m_peer_replayer); //active thread counter
      m_peer_replayer->run_datasync(this);
      return 0;
    }

  private:
    PeerReplayer *m_peer_replayer;
  };

  class TickThread : public Thread {
  public:
    explicit TickThread(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
    }

    void *entry() override {
      m_peer_replayer->run_tick();
      return 0;
    }

  private:
    PeerReplayer *m_peer_replayer;
  };

  struct DirRegistry {
    int fd = -1;
    bool canceled = false;
    SnapshotReplayerThread *replayer;
  };

  struct SyncEntry {
    std::string epath;
    ceph_dir_result *dirp; // valid for directories
    ceph_snapdiff_info info;
    struct ceph_statx stx;
    // set by incremental sync _after_ ensuring missing entries
    // in the currently synced snapshot have been propagated to
    // the remote filesystem.
    bool remote_synced = false;
    // includes parent dentry purge
    bool purged_or_itype_changed = false;
    bool is_snapdiff = false;
    bool sync_check = true;

    SyncEntry() {
    }

    SyncEntry(std::string_view path,
              const struct ceph_statx &stx)
      : epath(path),
        stx(stx) {
    }
    SyncEntry(std::string_view path,
              const struct ceph_statx &stx,
	      bool sync_check)
      : epath(path),
        stx(stx),
	sync_check(sync_check) {
    }
    SyncEntry(std::string_view path,
              ceph_dir_result *dirp,
              const struct ceph_statx &stx)
      : epath(path),
        dirp(dirp),
        stx(stx) {
    }
    SyncEntry(std::string_view path,
              const ceph_snapdiff_info &info,
              const struct ceph_statx &stx)
      : epath(path),
        info(info),
        stx(stx) {
      is_snapdiff = true;
    }

    bool is_directory() const {
      return S_ISDIR(stx.stx_mode);
    }

    bool needs_remote_sync() const {
      return remote_synced;
    }
    void set_remote_synced() {
      remote_synced = true;
    }

    bool is_purged_or_itype_changed() const {
      return purged_or_itype_changed;
    }
    void set_purged_or_itype_changed() {
      purged_or_itype_changed = true;
    }

    bool sync_is_snapdiff() const {
      return is_snapdiff;
    }
  };

  class SyncMechanism {
  public:
    explicit SyncMechanism(PeerReplayer& peer_replayer, std::string_view dir_root,
                           MountRef local, MountRef remote, FHandles *fh,
                           const Peer &peer, /* keep dout happy */
                           const Snapshot &current, boost::optional<Snapshot> prev);
    virtual ~SyncMechanism() = 0;

    virtual int init_sync() = 0;

    virtual int get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                          const std::function<int (const std::string&)> &dirsync_func,
                          const std::function<int (const std::string&)> &purge_func) = 0;

    virtual int get_changed_blocks(const std::string &epath,
                                   const struct ceph_statx &stx, bool sync_check,
                                   const std::function<int (uint64_t, struct cblock *)> &callback);

    virtual void finish_crawl(int ret, double crawl_duration_secs) = 0;

    void push_dataq_entry(PeerReplayer::SyncEntry e);
    bool pop_dataq_entry(PeerReplayer::SyncEntry &out);
    bool has_pending_work() const;
    void mark_crawl_finished(int ret, double crawl_duration_secs);
    bool is_dataq_empty_unlocked() const {
      return m_sync_dataq.empty();
    }
    bool get_crawl_finished_unlocked() {
      return m_crawl_finished;
    }
    void set_datasync_error(int err) {
      std::unique_lock lock(sdq_lock);
      m_datasync_error = true;
      m_datasync_errno = err;
    }
    void set_datasync_error_unlocked(int err) {
      m_datasync_error = true;
      m_datasync_errno = err;
    }
    void mark_backoff_unlocked() {
      m_backoff = true;
    }
    bool get_backoff_unlocked() {
      return m_backoff;
    }
    bool get_datasync_error_unlocked() {
      return m_datasync_error;
    }
    int get_datasync_errno() {
      std::unique_lock lock(sdq_lock);
      return m_datasync_errno;
    }
    int get_datasync_errno_unlocked() {
      return m_datasync_errno;
    }
    bool get_crawl_error() {
      std::unique_lock lock(sdq_lock);
      return m_crawl_error;
    }
    bool get_crawl_error_unlocked() {
      return m_crawl_error;
    }
    void inc_in_flight() {
      std::unique_lock lock(sdq_lock);
      ++m_in_flight;
    }
    void dec_in_flight_unlocked() {
      --m_in_flight;
    }
    int get_in_flight_unlocked() {
      return m_in_flight;
    }
    ceph::mutex& get_sdq_lock() {
      return sdq_lock;
    }
    std::string_view get_m_dir_root() {
      return m_dir_root;
    }
    Snapshot get_m_current() const {
      return m_current;
    }
    boost::optional<Snapshot> get_m_prev() const {
      return m_prev;
    }
    void set_sync_finished_and_notify_unlocked() {
      m_sync_done = true;
      sdq_cv.notify_all();
    }
    void sdq_cv_notify_all_unlocked() {
      sdq_cv.notify_all();
    }
    bool wait_for_sync();

    // The times are left to defer_dir_times().
    int remote_mkdir(const std::string &epath, const struct ceph_statx &stx);
    // For a directory that is in the previous snapshot, with @pstx there.
    // The remote has it as it was in that snapshot, so only what differs
    // is sent.
    int remote_update_dir(const std::string &epath, const struct ceph_statx &pstx,
                          const struct ceph_statx &stx);

    // An entry that is created or removed changes the mtime of its
    // directory, on the remote as well. So the times of a directory are
    // set only when everything in it is synced: the crawler notes them
    // here and sync_dir_times() sets them once the data sync threads are
    // done.
    void defer_dir_times(const std::string &epath, const struct ceph_statx &stx);
    bool has_deferred_dir_times() const {
      return !m_dir_times.empty();
    }
    int sync_dir_times();
  protected:
    PeerReplayer& m_peer_replayer;
    // It's not used in RemoteSync but required to be accessed in datasync threads
    std::string m_dir_root;
    MountRef m_local;
    MountRef m_remote;
    FHandles *m_fh;
    Peer m_peer;
    Snapshot m_current;
    boost::optional<Snapshot> m_prev;
    std::stack<PeerReplayer::SyncEntry> m_sync_stack;

    mutable ceph::mutex sdq_lock;
    ceph::condition_variable sdq_cv;
    std::queue<PeerReplayer::SyncEntry> m_sync_dataq;
    int m_in_flight = 0;
    bool m_crawl_finished = false;
    bool m_crawl_error = false;
    bool m_sync_done = false;
    bool m_datasync_error = false;
    int m_datasync_errno = 0;
    bool m_backoff = false;
    boost::optional<monotime> m_first_dataq_push_time;
    bool m_datasync_queue_wait_reported = false;

    struct DirTimes {
      std::string epath;
      struct timespec atime;
      struct timespec mtime;
    };
    // only the crawler adds to it, and it is used when the crawl is over
    std::vector<DirTimes> m_dir_times;
  };

  class RemoteSync : public SyncMechanism {
  public:
    RemoteSync(PeerReplayer& peer_replayer, std::string_view dir_root,
               MountRef local, MountRef remote, FHandles *fh,
               const Peer &peer, /* keep dout happy */
               const Snapshot &current, boost::optional<Snapshot> prev);
    ~RemoteSync();

    int init_sync() override;

    int get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                  const std::function<int (const std::string&)> &dirsync_func,
                  const std::function<int (const std::string&)> &purge_func);

    void finish_crawl(int ret, double crawl_duration_secs);
  };

  class SnapDiffSync : public SyncMechanism {
  public:
    SnapDiffSync(PeerReplayer& peer_replayer, std::string_view dir_root, MountRef local,
                 MountRef remote, FHandles *fh, const Peer &peer, const Snapshot &current,
                 boost::optional<Snapshot> prev);
    ~SnapDiffSync();

    int init_sync() override;

    int get_entry(std::string *epeth, struct ceph_statx *stx, bool *sync_check,
                  const std::function<int (const std::string&)> &dirsync_func,
                  const std::function<int (const std::string&)> &purge_func);

    int get_changed_blocks(const std::string &epath,
                           const struct ceph_statx &stx, bool sync_check,
                           const std::function<int (uint64_t, struct cblock *)> &callback);

    void finish_crawl(int ret, double crawl_duration_secs);

  private:
    int init_directory(const std::string &epath,
                       const struct ceph_statx &stx, bool pic, SyncEntry *se);
    int next_entry(SyncEntry &entry, std::string *e_name, snapid_t *snapid);
    void fini_directory(SyncEntry &entry);

    std::map<std::string, std::set<std::string>> m_deleted;
  };

  // stats sent to service daemon
  struct ServiceDaemonStats {
    uint64_t failed_dir_count = 0;
    uint64_t recovered_dir_count = 0;
  };

  struct SnapSyncStat {
    uint64_t nr_failures = 0; // number of consecutive failures
    boost::optional<monotime> last_failed; // lat failed timestamp
    boost::optional<std::string> last_failed_reason;
    bool failed = false; // hit upper cap for consecutive failures
    boost::optional<std::pair<uint64_t, std::string>> last_synced_snap;
    boost::optional<std::pair<uint64_t, std::string>> current_syncing_snap;
    uint64_t synced_snap_count = 0;
    uint64_t deleted_snap_count = 0;
    uint64_t renamed_snap_count = 0;
    utime_t last_synced;
    boost::optional<double> last_sync_duration;
    boost::optional<double> last_sync_crawl_duration;
    boost::optional<double> last_sync_datasync_queue_wait_duration;
    boost::optional<uint64_t> last_sync_bytes; //last sync bytes for display in status
    boost::optional<uint64_t> last_sync_files; //last num of sync files for display in status
    uint64_t sync_bytes = 0; //sync bytes counter, independently for each directory sync.
    uint64_t total_bytes = 0; //total bytes counter, independently for each directory sync.
    uint64_t sync_files = 0; //sync files counter, independently for each directory sync.
    uint64_t total_files = 0; //total files counter, independently for each directory sync.
    bool snapdiff = false; // RemoteSync/Snapdiff aka full/delta
    bool crawl_finished = false; // crawl_state - in-progress/completed
    clock::time_point crawl_start_time; // to show current crawl duration if crawl is in progress
    double crawl_duration = 0.0; // time taken to complete the crawl, includes a few entry operation like mkdir as well
    // actual io accounting
    uint64_t bytes_read = 0; //actual bytes read counter, independently for each directory sync.
    uint64_t bytes_written = 0; //actual bytes written counter, independently for each directory sync.
    double read_time_sec = 0.0; //actual read time in seconds counter, independently for each directroy sync.
    double write_time_sec = 0.0; //actual write time in seconds counter, independently for each directroy sync.
    // eta related
    // files_started will be ahead of sync_files as it's incremented just after delta discovery
    uint64_t files_started = 0; //files picked up for sync counter, independently for each directory sync.
    uint64_t actual_sync_bytes = 0; //actual bytes synced using delta, counter, independently for each directory sync.
    uint64_t discovered_delta_bytes = 0; //discovered delta bytes counter, independently for each directory sync.
    uint64_t blockdiff_sync_bytes = 0; //actual bytes synced using SnapDiff/blockdiff counter
    double blockdiff_time_sec = 0.0; //actual sync time using SnapDiff/blockdiff counter
    boost::optional<double> datasync_queue_wait_duration; // first data_q push to first pop (final)
    boost::optional<monotime> datasync_queue_wait_start_time; // until first pop; for in-progress display
  };

  enum class DirSyncState {
    Idle,
    Syncing,
    Failed,
  };

  static DirSyncState get_dir_sync_state(const SnapSyncStat &sync_stat) {
    if (sync_stat.current_syncing_snap) {
      return DirSyncState::Syncing;
    }
    if (sync_stat.failed) {
      return DirSyncState::Failed;
    }
    return DirSyncState::Idle;
  }

  void _inc_failed_count(const std::string &dir_root) {
    auto max_failures = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_consecutive_failures_per_directory");
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.last_failed = clock::now();
    if (++sync_stat.nr_failures >= max_failures && !sync_stat.failed) {
      sync_stat.failed = true;
      ++m_service_daemon_stats.failed_dir_count;
      m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                     SERVICE_DAEMON_FAILED_DIR_COUNT_KEY,
                                                     m_service_daemon_stats.failed_dir_count);
    }
  }
  void _reset_failed_count(const std::string &dir_root) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    if (sync_stat.failed) {
      ++m_service_daemon_stats.recovered_dir_count;
      m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                     SERVICE_DAEMON_RECOVERED_DIR_COUNT_KEY,
                                                     m_service_daemon_stats.recovered_dir_count);
    }
    sync_stat.nr_failures = 0;
    sync_stat.failed = false;
    sync_stat.last_failed = boost::none;
    sync_stat.last_failed_reason = boost::none;
  }

  void _reset_last_synced_snap_stat(const std::string &dir_root) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.last_synced = utime_t();
    sync_stat.last_sync_duration.reset();
    sync_stat.last_sync_crawl_duration.reset();
    sync_stat.last_sync_datasync_queue_wait_duration.reset();
    sync_stat.last_sync_bytes.reset();
    sync_stat.last_sync_files.reset();
  }

  void reconcile_last_synced_snap(const std::string &dir_root, uint64_t snap_id,
                                  const std::string &snap_name) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    if (sync_stat.last_synced_snap &&
        sync_stat.last_synced_snap->first == snap_id &&
        sync_stat.last_synced_snap->second == snap_name) {
      return;
    }
    _reset_last_synced_snap_stat(dir_root);
    _set_last_synced_snap(dir_root, snap_id, snap_name);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_last_sync_perf_counters(dir_perf, sync_stat);
    }
  }

  void _reset_sync_stat(const std::string &dir_root) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.sync_bytes = 0;
    sync_stat.total_bytes = 0;
    sync_stat.sync_files = 0;
    sync_stat.total_files = 0;
    sync_stat.snapdiff = false;
    sync_stat.crawl_finished = false;
    sync_stat.crawl_start_time = clock::now();
    sync_stat.crawl_duration = 0.0;
    sync_stat.bytes_read = 0;
    sync_stat.bytes_written = 0;
    sync_stat.read_time_sec = 0.0;
    sync_stat.write_time_sec = 0.0;
    sync_stat.files_started = 0;
    sync_stat.actual_sync_bytes = 0;
    sync_stat.discovered_delta_bytes = 0;
    sync_stat.blockdiff_sync_bytes = 0;
    sync_stat.blockdiff_time_sec = 0.0;
    sync_stat.datasync_queue_wait_duration = boost::none;
    sync_stat.datasync_queue_wait_start_time = boost::none;
  }
  void _set_last_synced_snap(const std::string &dir_root, uint64_t snap_id,
                            const std::string &snap_name) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.last_synced_snap = std::make_pair(snap_id, snap_name);
    sync_stat.current_syncing_snap = boost::none;
  }
  void set_last_synced_snap(const std::string &dir_root, uint64_t snap_id,
                            const std::string &snap_name) {
    std::scoped_lock locker(m_lock);
    _set_last_synced_snap(dir_root, snap_id, snap_name);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_last_sync_perf_counters(dir_perf,
                                               m_snap_sync_stats.at(dir_root));
    }
  }
  void set_current_syncing_snap(const std::string &dir_root, uint64_t snap_id,
                                const std::string &snap_name) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.current_syncing_snap = std::make_pair(snap_id, snap_name);
    _reset_sync_stat(dir_root); //reset counters at the start of every snap sync
  }
  void clear_current_syncing_snap(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.current_syncing_snap = boost::none;
  }
  void inc_deleted_snap(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    ++sync_stat.deleted_snap_count;
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_summary_perf_counters(dir_perf, sync_stat);
    }
  }
  void inc_renamed_snap(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    ++sync_stat.renamed_snap_count;
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_summary_perf_counters(dir_perf, sync_stat);
    }
  }
  void set_last_synced_stat(const std::string &dir_root, uint64_t snap_id,
                            const std::string &snap_name, double duration) {
    std::scoped_lock locker(m_lock);
    _set_last_synced_snap(dir_root, snap_id, snap_name);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.last_synced = ceph_clock_now();
    sync_stat.last_sync_duration = duration;
    sync_stat.last_sync_crawl_duration = sync_stat.crawl_duration;
    //For empty snapshot sync, datasync_queue_wait_duration is 0
    sync_stat.last_sync_datasync_queue_wait_duration =
      sync_stat.datasync_queue_wait_duration.value_or(0.0);
    sync_stat.last_sync_bytes = sync_stat.sync_bytes;
    sync_stat.last_sync_files = sync_stat.sync_files;
    ++sync_stat.synced_snap_count;
    _reset_sync_stat(dir_root);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_last_sync_perf_counters(dir_perf, sync_stat);
      update_directory_summary_perf_counters(dir_perf, sync_stat);
    }
  }
  void set_snapdiff(const std::string &dir_root, bool snapdiff) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.snapdiff = snapdiff;
  }
  void set_crawl_finished(const std::string &dir_root, bool state, double seconds) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.crawl_finished = state;
    sync_stat.crawl_duration = seconds;
  }
  void set_datasync_queue_wait_start_time(const std::string &dir_root, monotime t) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    if (!sync_stat.datasync_queue_wait_start_time && !sync_stat.datasync_queue_wait_duration) {
      sync_stat.datasync_queue_wait_start_time = t;
    }
  }
  void set_datasync_queue_wait_duration(const std::string &dir_root, double seconds) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    if (!sync_stat.datasync_queue_wait_duration) {
      sync_stat.datasync_queue_wait_duration = seconds;
      sync_stat.datasync_queue_wait_start_time = boost::none;
    }
  }
  void set_blockdiff_metrics(const std::string &dir_root, const uint64_t bd_syncbytes, const double bd_time) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.blockdiff_sync_bytes += bd_syncbytes;
    sync_stat.blockdiff_time_sec += bd_time;
  }
  void add_io(const std::string &dir_root, const uint64_t& br, const uint64_t bw,
              const double rt, const double wt) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.bytes_read += br;
    sync_stat.bytes_written += bw;
    sync_stat.read_time_sec += rt;
    sync_stat.write_time_sec += wt;
  }
  void inc_delta_bytes(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.discovered_delta_bytes += b;
  }
  void inc_sync_bytes(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.sync_bytes += b;
  }
  void inc_actual_sync_bytes(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.actual_sync_bytes += b;
  }
  void inc_files_started(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.files_started++;
  }
  void inc_sync_files(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.sync_files++;
  }
  void set_crawl_start_time(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.crawl_start_time = clock::now();
  }
  void inc_total_bytes_files(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.total_bytes += b;
    sync_stat.total_files++;
  }
  bool should_backoff(const std::string &dir_root, int *retval) {
    if (m_fs_mirror->is_blocklisted()) {
      *retval = -EBLOCKLISTED;
      return true;
    }

    std::scoped_lock locker(m_lock);
    if (is_stopping()) {
      // ceph defines EBLOCKLISTED to ESHUTDOWN (108). so use
      // EINPROGRESS to identify shutdown.
      *retval = -EINPROGRESS;
      return true;
    }
    auto &dr = m_registered.at(dir_root);
    if (dr.canceled) {
      *retval = -ECANCELED;
      return true;
    }

    *retval = 0;
    return false;
  }

  typedef std::vector<std::unique_ptr<SnapshotReplayerThread>> SnapshotReplayers;
  typedef std::vector<std::unique_ptr<SnapshotDataSyncThread>> SnapshotDataReplayers;

  CephContext *m_cct;
  FSMirror *m_fs_mirror;
  RadosRef m_local_cluster;
  IoCtxRef m_local_ioctx;
  Filesystem m_filesystem;
  Peer m_peer;
  // probably need to be encapsulated when supporting cancelations
  std::map<std::string, DirRegistry> m_registered;
  std::vector<std::string> m_directories;
  std::map<std::string, SnapSyncStat> m_snap_sync_stats;
  std::set<std::string> m_purging_directories;
  std::set<std::string> m_checkpoint_init_pending;
  MountRef m_local_mount;
  ServiceDaemon *m_service_daemon;
  PeerReplayerAdminSocketHook *m_asok_hook = nullptr;

  ceph::mutex m_lock;
  ceph::condition_variable m_cond;
  RadosRef m_remote_cluster;
  MountRef m_remote_mount;
  std::atomic<bool> m_stopping{false};
  SnapshotReplayers m_replayers;

  SnapshotDataReplayers m_data_replayers;
  std::unique_ptr<TickThread> m_tick_thread;
  std::atomic<int> m_active_datasync_threads{0};
  ceph::mutex m_mirror_obj_write_l = ceph::make_mutex("PeerReplayer::m_mirror_obj_write_l");

  ceph::mutex smq_lock;
  ceph::condition_variable smq_cv;
  std::deque<std::shared_ptr<SyncMechanism>> syncm_q;

  std::atomic<uint64_t> blockdiff_min_file_size{0};
  std::atomic<bool> distribute_datasync_threads{true};
  std::atomic<uint64_t> datasync_files_per_batch{64};

  ServiceDaemonStats m_service_daemon_stats;

  PerfCounters *m_perf_counters;
  std::map<std::string, PerfCounters *> m_directory_perf_counters;

  void create_directory_perf_counters(const std::string &dir_root);
  void remove_directory_perf_counters(const std::string &dir_root);
  PerfCounters *find_directory_perf_counters(const std::string &dir_root);
  void update_directory_current_sync_perf_counters(PerfCounters *perf,
                                                   const SnapSyncStat &sync_stat);
  void update_directory_last_sync_perf_counters(PerfCounters *perf,
                                                const SnapSyncStat &sync_stat);
  void update_directory_summary_perf_counters(PerfCounters *perf,
                                              const SnapSyncStat &sync_stat);
  void refresh_directory_current_sync_perf_counters(const std::string &dir_root);

  void run(SnapshotReplayerThread *replayer);
  void run_datasync(SnapshotDataSyncThread *data_replayer);
  void run_tick();
  void remove_syncm(const std::shared_ptr<SyncMechanism>& syncm_obj);
  bool is_syncm_active(const std::shared_ptr<SyncMechanism>& syncm_obj);
  std::shared_ptr<SyncMechanism> pick_next_syncm_and_mark();
  int get_active_datasync_threads() const {
    return m_active_datasync_threads.load(std::memory_order_relaxed);
  }
  void mark_and_notify_syncms_to_backoff(int err);
  void mark_all_syncms_to_backoff_unlocked(int err);
  void notify_all_syncms_to_backoff();

  boost::optional<std::string> pick_directory();
  int register_directory(const std::string &dir_root, SnapshotReplayerThread *replayer);
  void unregister_directory(const std::string &dir_root,
                            std::unique_lock<ceph::mutex> &locker);
  int try_lock_directory(const std::string &dir_root, SnapshotReplayerThread *replayer,
                         DirRegistry *registry);
  void unlock_directory(const std::string &dir_root, const DirRegistry &registry);
  int sync_snaps(const std::string &dir_root, std::unique_lock<ceph::mutex> &locker);
  void load_persisted_dir_sync_stats();
  void load_persisted_dir_sync_stat(const std::string &dir_root);
  void apply_persisted_dir_sync_stat(SnapSyncStat &sync_stat, const bufferlist &bl);
  void remove_persisted_dir_sync_stat(const std::string &dir_root);
  void persist_dir_sync_stat(const std::string &dir_root);
  void add_live_sync_metrics_to_persist(json_spirit::mObject &obj,
                                        SnapSyncStat &sync_stat);
  void add_last_sync_metrics_to_persist(json_spirit::mObject &obj,
                                        SnapSyncStat &sync_stat);
  std::string peer_sync_stat_omap_key(std::string_view dir_root) const;


  int build_snap_map(const std::string &dir_root, std::map<uint64_t, std::string> *snap_map,
                     bool is_remote=false, SnapMetadataMap *snap_metadata_map = nullptr);

  void initialize_checkpoints(const std::string &dir_root);
  // An already-COMPLETE checkpoint eligible for pruning. metadata_keys is the
  // checkpoint key set read during initialize_checkpoints(), so prune does not
  // re-fetch snapshot metadata.
  struct CompleteCheckpoint {
    uint64_t snap_id;
    std::string snap_name;
    std::set<std::string> metadata_keys;
  };
  void prune_old_synced_checkpoints(
      const std::string &dir_root,
      const std::vector<CompleteCheckpoint> &already_complete,
      size_t newly_complete);
  void checkpoint_sync_complete(const std::string &dir_root, uint64_t synced_snap_id,
                                const std::string &snap_name);
  void checkpoint_sync_failed(const std::string &dir_root, uint64_t snap_id,
                              const std::string &snap_name, int err);

  int propagate_snap_deletes(const std::string &dir_root, const std::set<std::string> &snaps);
  int propagate_snap_renames(const std::string &dir_root,
                             const std::set<std::pair<std::string,std::string>> &snaps);
  int propagate_deleted_entries(const std::string &dir_root, const std::string &epath,
                                const FHandles &fh);
  int cleanup_remote_dir(const std::string &dir_root, const std::string &epath,
                         const FHandles &fh);

  int should_sync_entry(const std::string &epath, const struct ceph_statx &cstx,
                        const FHandles &fh, bool *need_data_sync, bool *need_attr_sync);

  int open_dir(MountRef mnt, const std::string &dir_path, boost::optional<uint64_t> snap_id);
  int pre_sync_check_and_open_handles(const std::string &dir_root, const Snapshot &current,
                                      boost::optional<Snapshot> prev, FHandles *fh);

  int do_synchronize(const std::string &dir_root, const Snapshot &current,
                     boost::optional<Snapshot> prev);
  int do_synchronize(const std::string &dir_root, const Snapshot &current) {
    return do_synchronize(dir_root, current, boost::none);
  }
  int remote_sync_fs(const std::string &dir_root);

  int synchronize(const std::string &dir_root, const Snapshot &current,
                  boost::optional<Snapshot> prev);
  int do_sync_snaps(const std::string &dir_root);

  int remote_file_op(std::shared_ptr<SyncMechanism>& syncm, const std::string &dir_root,
                     const std::string &epath, const struct ceph_statx &stx,
                     bool sync_check, const FHandles &fh, bool need_data_sync, bool need_attr_sync);
  int copy_to_remote(const std::string &dir_root, const std::string &epath, const struct ceph_statx &stx,
                     const FHandles &fh, uint64_t num_blocks, struct cblock *b);
  int sync_perms(const std::string& path);

  // add syncm to syncm_q
  void enqueue_syncm(const std::shared_ptr<SyncMechanism>& item);
  ceph::mutex& get_smq_lock() {
    return smq_lock;
  }
  int get_num_queued_snapshots_unlocked() {
    return syncm_q.size();
  }
  void set_changed_mirroring_configurations();
  uint64_t get_blockdiff_min_file_size() const {
    return blockdiff_min_file_size.load(std::memory_order_relaxed);
  }
  uint64_t set_blockdiff_min_file_size(uint64_t value) {
    return blockdiff_min_file_size.exchange(value, std::memory_order_relaxed);
  }
  bool get_distribute_datasync_threads() const {
    return distribute_datasync_threads.load(std::memory_order_relaxed);
  }
  bool set_distribute_datasync_threads(bool value) {
    return distribute_datasync_threads.exchange(value, std::memory_order_relaxed);
  }
  uint64_t get_datasync_files_per_batch() const {
    return datasync_files_per_batch.load(std::memory_order_relaxed);
  }
  uint64_t set_datasync_files_per_batch(uint64_t value) {
    return datasync_files_per_batch.exchange(value, std::memory_order_relaxed);
  }

  // format routines for peer_status
  static void dump_sync_stat(Formatter *f, const SnapSyncStat &sync_stat);
  static std::string format_bytes(double bytes);
  static std::string format_time(double total_seconds);
  static double compute_eta(const SnapSyncStat& sync_stat);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_PEER_REPLAYER_H
