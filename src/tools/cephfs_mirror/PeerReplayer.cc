// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cmath>
#include <cstdint>
#include <limits>
#include <iomanip> // for std::fixed, std::setfill, std::setprecision, std::setw
#include <stack>
#include <vector>
#include <fcntl.h>
#include <algorithm>
#include <sys/time.h>
#include <sys/file.h>
#include <boost/optional/optional_io.hpp>
#include <boost/scope_exit.hpp>
#include "include/scope_guard.h"

#include "common/admin_socket.h"
#include "common/Clock.h"
#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "include/stringify.h"
#include "FSMirror.h"
#include "PeerReplayer.h"
#include "Utils.h"
#include "aio_utils.h"

#include "json_spirit/json_spirit.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::PeerReplayer("   \
                           << m_peer.uuid << ") " << __func__

using namespace std;
using sec_duration = std::chrono::duration<double>;

// Performance Counters
enum {
  l_cephfs_mirror_peer_replayer_first = 6000,
  l_cephfs_mirror_peer_replayer_snaps_synced,
  l_cephfs_mirror_peer_replayer_snaps_deleted,
  l_cephfs_mirror_peer_replayer_snaps_renamed,
  l_cephfs_mirror_peer_replayer_snap_sync_failures,
  l_cephfs_mirror_peer_replayer_avg_sync_time,
  l_cephfs_mirror_peer_replayer_sync_bytes,
  l_cephfs_mirror_peer_replayer_last_synced_start,
  l_cephfs_mirror_peer_replayer_last_synced_end,
  l_cephfs_mirror_peer_replayer_last_synced_duration,
  l_cephfs_mirror_peer_replayer_last_synced_bytes,
  l_cephfs_mirror_peer_replayer_add_directory,
  l_cephfs_mirror_peer_replayer_last,
};

enum {
  l_cephfs_mirror_directory_first = 7000,
  l_cephfs_mirror_directory_dir_state,
  l_cephfs_mirror_directory_current_snap_id,
  l_cephfs_mirror_directory_current_sync_mode,
  l_cephfs_mirror_directory_current_read_bps,
  l_cephfs_mirror_directory_current_write_bps,
  l_cephfs_mirror_directory_crawl_state,
  l_cephfs_mirror_directory_crawl_duration_seconds,
  l_cephfs_mirror_directory_datasync_wait_state,
  l_cephfs_mirror_directory_datasync_wait_duration_seconds,
  l_cephfs_mirror_directory_current_sync_bytes,
  l_cephfs_mirror_directory_current_total_bytes,
  l_cephfs_mirror_directory_current_sync_bytes_percent,
  l_cephfs_mirror_directory_current_sync_files,
  l_cephfs_mirror_directory_current_total_files,
  l_cephfs_mirror_directory_current_sync_files_percent,
  l_cephfs_mirror_directory_current_eta_valid,
  l_cephfs_mirror_directory_current_eta_seconds,
  l_cephfs_mirror_directory_snaps_synced,
  l_cephfs_mirror_directory_snaps_deleted,
  l_cephfs_mirror_directory_snaps_renamed,
  l_cephfs_mirror_directory_last_snap_id,
  l_cephfs_mirror_directory_last_crawl_duration_seconds,
  l_cephfs_mirror_directory_last_datasync_wait_duration_seconds,
  l_cephfs_mirror_directory_last_sync_duration_seconds,
  l_cephfs_mirror_directory_last_sync_timestamp,
  l_cephfs_mirror_directory_last_sync_bytes,
  l_cephfs_mirror_directory_last_sync_files,
  l_cephfs_mirror_directory_last,
};

namespace cephfs {
namespace mirror {

namespace {

const std::string PEER_CONFIG_KEY_PREFIX = "cephfs/mirror/peer";

// Matches the mgr mirroring omap read batch size (dir_map/load.py MAX_RETURN).
constexpr size_t SYNC_STAT_OMAP_LOAD_BATCH_SIZE = 256;

std::string entry_path(const std::string &dir, const std::string &name) {
  return dir + "/" + name;
}

std::map<std::string, std::string> decode_snap_metadata(snap_metadata *snap_metadata,
                                                        size_t nr_snap_metadata) {
  std::map<std::string, std::string> metadata;
  for (size_t i = 0; i < nr_snap_metadata; ++i) {
    metadata.emplace(snap_metadata[i].key, snap_metadata[i].value);
  }

  return metadata;
}

std::string peer_config_key(const std::string &fs_name, const std::string &uuid) {
  return PEER_CONFIG_KEY_PREFIX + "/" + fs_name + "/" + uuid;
}

struct C_PersistSyncStatAio : Context {
  std::string dir_root;

  explicit C_PersistSyncStatAio(std::string dir_root_)
    : dir_root(std::move(dir_root_)) {}

  void finish(int r) override {
    if (r < 0) {
      generic_derr << "cephfs::mirror: aio persist sync stats failed for dir_root="
                     << dir_root << ": " << cpp_strerror(r) << dendl;
    }
  }
};

struct C_RemovePersistedSyncStatAio : Context {
  std::string dir_root;

  explicit C_RemovePersistedSyncStatAio(std::string dir_root_)
    : dir_root(std::move(dir_root_)) {}

  void finish(int r) override {
    if (r < 0 && r != -ENOENT) {
      generic_derr << "cephfs::mirror: aio remove persisted sync stats failed for dir_root="
                     << dir_root << ": " << cpp_strerror(r) << dendl;
    }
  }
};

class PeerAdminSocketCommand {
public:
  virtual ~PeerAdminSocketCommand() {
  }
  virtual int call(Formatter *f) = 0;
};

class StatusCommand : public PeerAdminSocketCommand {
public:
  explicit StatusCommand(PeerReplayer *peer_replayer)
    : peer_replayer(peer_replayer) {
  }

  int call(Formatter *f) override {
    peer_replayer->peer_status(f);
    return 0;
  }

private:
  PeerReplayer *peer_replayer;
};

// helper to open a directory relative to a file descriptor
int opendirat(MountRef mnt, int dirfd, const std::string &relpath, int flags,
              ceph_dir_result **dirp) {
  int r = ceph_openat(mnt, dirfd, relpath.c_str(), flags, 0);
  if (r < 0) {
    return r;
  }

  int fd = r;
  r = ceph_fdopendir(mnt, fd, dirp);
  if (r < 0) {
    ceph_close(mnt, fd);
  }
  return r;
}

} // anonymous namespace

class PeerReplayerAdminSocketHook : public AdminSocketHook {
public:
  PeerReplayerAdminSocketHook(CephContext *cct, const Filesystem &filesystem,
                              const Peer &peer, PeerReplayer *peer_replayer)
    : admin_socket(cct->get_admin_socket()) {
    int r;
    std::string cmd;

    // mirror peer status format is name@id uuid
    cmd = "fs mirror peer status "
          + stringify(filesystem.fs_name) + "@" + stringify(filesystem.fscid)
          + " "
          + stringify(peer.uuid);
    r = admin_socket->register_command(
      cmd, this, "get peer mirror status");
    if (r == 0) {
      commands[cmd] = new StatusCommand(peer_replayer);
    }
  }

  ~PeerReplayerAdminSocketHook() override {
    admin_socket->unregister_commands(this);
    for (auto &[command, cmdptr] : commands) {
      delete cmdptr;
    }
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
           const bufferlist&,
           Formatter *f, std::ostream &errss, bufferlist &out) override {
    auto p = commands.at(std::string(command));
    return p->call(f);
  }

private:
  typedef std::map<std::string, PeerAdminSocketCommand*, std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

PeerReplayer::PeerReplayer(CephContext *cct, FSMirror *fs_mirror,
                           RadosRef local_cluster, const Filesystem &filesystem,
                           const Peer &peer,
                           const std::map<std::string, PriorityMode, std::less<>> &directories,
                           IoCtxRef local_ioctx, MountRef mount, ServiceDaemon *service_daemon)
  : m_cct(cct),
    m_fs_mirror(fs_mirror),
    m_local_cluster(local_cluster),
    m_local_ioctx(local_ioctx),
    m_filesystem(filesystem),
    m_peer(peer),
    m_local_mount(mount),
    m_service_daemon(service_daemon),
    m_asok_hook(new PeerReplayerAdminSocketHook(cct, filesystem, peer, this)),
    m_lock(ceph::make_mutex("cephfs::mirror::PeerReplayer::" + stringify(peer.uuid))),
    m_shared_scheduler(this, "shared-" + stringify(peer.uuid)) {
  for (auto &[dir_root, priority] : directories) {
    m_directories.emplace_back(dir_root);
    // every directory starts out thread-shared -- the tick thread promotes the
    // ones that asked for "per-thread" mode once they are idle.
    auto &dir_priority = m_dir_priority[dir_root];
    dir_priority.desired = priority;
    if (dir_priority.has_pending_change()) {
      m_priority_change_pending = true;
    }
  }

  // reset sync stats sent via service daemon
  m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                 SERVICE_DAEMON_FAILED_DIR_COUNT_KEY, (uint64_t)0);
  m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                 SERVICE_DAEMON_RECOVERED_DIR_COUNT_KEY, (uint64_t)0);

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror_peers",
						       {{"source_fscid", stringify(m_filesystem.fscid)},
							{"source_filesystem", m_filesystem.fs_name},
							{"peer_cluster_name", m_peer.remote.cluster_name},
							{"peer_cluster_filesystem", m_peer.remote.fs_name}});
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_peer_replayer_first,
			  l_cephfs_mirror_peer_replayer_last);
  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snaps_synced,
		      "snaps_synced", "Snapshots Synchronized", "sync", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snaps_deleted,
		      "snaps_deleted", "Snapshots Deleted", "del", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snaps_renamed,
		      "snaps_renamed", "Snapshots Renamed", "ren", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snap_sync_failures,
		      "sync_failures", "Snapshot Sync Failures", "fail", prio);
  plb.add_time_avg(l_cephfs_mirror_peer_replayer_avg_sync_time,
		   "avg_sync_time", "Average Sync Time", "asyn", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_sync_bytes,
		      "sync_bytes", "Sync Bytes", "sbye", prio);
  plb.add_time(l_cephfs_mirror_peer_replayer_last_synced_start,
	       "last_synced_start", "Last Synced Start", "lsst", prio);
  plb.add_time(l_cephfs_mirror_peer_replayer_last_synced_end,
	       "last_synced_end", "Last Synced End", "lsen", prio);
  plb.add_time(l_cephfs_mirror_peer_replayer_last_synced_duration,
	       "last_synced_duration", "Last Synced Duration", "lsdn", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_last_synced_bytes,
		      "last_synced_bytes", "Last Synced Bytes", "lsbt", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_add_directory,
		      "add_directory", "Add Directory Calls", "adir", prio);
  m_perf_counters = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(m_perf_counters);
}

PeerReplayer::~PeerReplayer() {
  delete m_asok_hook;
  for (auto &[dir_root, perf] : m_directory_perf_counters) {
    m_cct->get_perfcounters_collection()->remove(perf);
    delete perf;
  }
  m_directory_perf_counters.clear();
  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);
  if (perf_counters != nullptr) {
    m_cct->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

uint64_t percent_basis_points(uint64_t num, uint64_t den) {
  if (den == 0) {
    return 0;
  }
  return static_cast<uint64_t>((static_cast<double>(num) * 10000.0) / den);
}

void PeerReplayer::create_directory_perf_counters(const std::string &dir_root) {
  ceph_assert(m_directory_perf_counters.find(dir_root) ==
              m_directory_perf_counters.end());

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror_directory", {
    {"source_fscid", stringify(m_filesystem.fscid)},
    {"source_filesystem", m_filesystem.fs_name},
    {"peer_uuid", m_peer.uuid},
    {"peer_cluster_name", m_peer.remote.cluster_name},
    {"peer_cluster_filesystem", m_peer.remote.fs_name},
    {"directory", dir_root},
  });
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_directory_first,
                          l_cephfs_mirror_directory_last);
  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");

  plb.add_u64(l_cephfs_mirror_directory_dir_state,
              "dir_state", "Directory mirror state", "dste", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_snap_id,
              "current_snap_id", "Current syncing snapshot id", "csid", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_mode,
              "current_sync_mode", "Current sync mode", "csmd", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_read_bps,
              "current_read_bps", "Current read throughput bytes per second", "crbp", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_write_bps,
              "current_write_bps", "Current write throughput bytes per second", "cwbp", prio);
  plb.add_u64(l_cephfs_mirror_directory_crawl_state,
              "crawl_state", "Current crawl state", "crst", prio);
  plb.add_u64(l_cephfs_mirror_directory_crawl_duration_seconds,
              "crawl_duration_seconds", "Current crawl duration seconds", "crdn", prio);
  plb.add_u64(l_cephfs_mirror_directory_datasync_wait_state,
              "datasync_wait_state", "Current datasync queue wait state", "dwst", prio);
  plb.add_u64(l_cephfs_mirror_directory_datasync_wait_duration_seconds,
              "datasync_wait_duration_seconds",
              "Current datasync queue wait duration seconds", "dwdn", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_bytes,
              "current_sync_bytes", "Current sync bytes", "csby", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_total_bytes,
              "current_total_bytes", "Current total bytes", "ctby", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_bytes_percent,
              "current_sync_bytes_percent",
              "Current sync bytes percent in basis points", "csbp", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_files,
              "current_sync_files", "Current sync files", "csfl", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_total_files,
              "current_total_files", "Current total files", "ctfl", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_files_percent,
              "current_sync_files_percent",
              "Current sync files percent in basis points", "csfp", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_eta_valid,
              "current_eta_valid", "Current sync ETA validity", "cetv", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_eta_seconds,
              "current_eta_seconds", "Current sync ETA seconds", "cets", prio);
  plb.add_u64(l_cephfs_mirror_directory_snaps_synced,
              "snaps_synced", "Snapshots synchronized", "ssnc", prio);
  plb.add_u64(l_cephfs_mirror_directory_snaps_deleted,
              "snaps_deleted", "Snapshots deleted", "sdel", prio);
  plb.add_u64(l_cephfs_mirror_directory_snaps_renamed,
              "snaps_renamed", "Snapshots renamed", "sren", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_snap_id,
              "last_snap_id", "Last synced snapshot id", "lsid", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_crawl_duration_seconds,
              "last_crawl_duration_seconds",
              "Last synced snapshot crawl duration seconds", "lcdn", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_datasync_wait_duration_seconds,
              "last_datasync_wait_duration_seconds",
              "Last synced snapshot datasync queue wait duration seconds", "ldwd", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_sync_duration_seconds,
              "last_sync_duration_seconds",
              "Last synced snapshot duration seconds", "lsdn", prio);
  plb.add_time(l_cephfs_mirror_directory_last_sync_timestamp,
               "last_sync_timestamp", "Last synced snapshot timestamp", "lsts", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_sync_bytes,
              "last_sync_bytes", "Last synced snapshot bytes", "lsby", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_sync_files,
              "last_sync_files", "Last synced snapshot files", "lsfl", prio);

  PerfCounters *perf = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(perf);
  m_directory_perf_counters.emplace(dir_root, perf);
}

void PeerReplayer::remove_directory_perf_counters(const std::string &dir_root) {
  auto it = m_directory_perf_counters.find(dir_root);
  if (it == m_directory_perf_counters.end()) {
    return;
  }
  m_cct->get_perfcounters_collection()->remove(it->second);
  delete it->second;
  m_directory_perf_counters.erase(it);
}

PerfCounters *PeerReplayer::find_directory_perf_counters(const std::string &dir_root) {
  auto it = m_directory_perf_counters.find(dir_root);
  if (it == m_directory_perf_counters.end()) {
    return nullptr;
  }
  return it->second;
}

void PeerReplayer::update_directory_current_sync_perf_counters(
    PerfCounters *perf, const SnapSyncStat &sync_stat) {
  if (!perf) {
    return;
  }

  auto clear_current = [&perf]() {
    perf->set(l_cephfs_mirror_directory_current_snap_id, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_mode, 0);
    perf->set(l_cephfs_mirror_directory_current_read_bps, 0);
    perf->set(l_cephfs_mirror_directory_current_write_bps, 0);
    perf->set(l_cephfs_mirror_directory_crawl_state, 0);
    perf->set(l_cephfs_mirror_directory_crawl_duration_seconds, 0);
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 0);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_bytes, 0);
    perf->set(l_cephfs_mirror_directory_current_total_bytes, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_bytes_percent, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_files, 0);
    perf->set(l_cephfs_mirror_directory_current_total_files, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_files_percent, 0);
    perf->set(l_cephfs_mirror_directory_current_eta_valid, 0);
    perf->set(l_cephfs_mirror_directory_current_eta_seconds, 0);
  };

  switch (get_dir_sync_state(sync_stat)) {
  case DirSyncState::Failed:
    perf->set(l_cephfs_mirror_directory_dir_state, 2);
    clear_current();
    return;
  case DirSyncState::Idle:
    perf->set(l_cephfs_mirror_directory_dir_state, 0);
    clear_current();
    return;
  case DirSyncState::Syncing:
    break;
  }

  perf->set(l_cephfs_mirror_directory_dir_state, 1);
  perf->set(l_cephfs_mirror_directory_current_snap_id,
            sync_stat.current_syncing_snap->first);
  perf->set(l_cephfs_mirror_directory_current_sync_mode,
            sync_stat.snapdiff ? 1 : 0);

  double read_bps = sync_stat.read_time_sec > 0 ?
      sync_stat.bytes_read / sync_stat.read_time_sec : 0;
  double write_bps = sync_stat.write_time_sec > 0 ?
      sync_stat.bytes_written / sync_stat.write_time_sec : 0;
  perf->set(l_cephfs_mirror_directory_current_read_bps,
            static_cast<uint64_t>(read_bps));
  perf->set(l_cephfs_mirror_directory_current_write_bps,
            static_cast<uint64_t>(write_bps));

  if (sync_stat.crawl_finished) {
    perf->set(l_cephfs_mirror_directory_crawl_state, 2);
    perf->set(l_cephfs_mirror_directory_crawl_duration_seconds,
              static_cast<uint64_t>(sync_stat.crawl_duration));
  } else {
    perf->set(l_cephfs_mirror_directory_crawl_state, 1);
    auto cur_time = clock::now();
    sec_duration crawl_duration =
      sec_duration(cur_time - sync_stat.crawl_start_time);
    perf->set(l_cephfs_mirror_directory_crawl_duration_seconds,
              static_cast<uint64_t>(crawl_duration.count()));
  }

  if (sync_stat.datasync_queue_wait_duration) {
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 2);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds,
              static_cast<uint64_t>(*sync_stat.datasync_queue_wait_duration));
  } else if (sync_stat.datasync_queue_wait_start_time) {
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 1);
    auto cur_time = clock::now();
    sec_duration dq_wait =
      sec_duration(cur_time - *sync_stat.datasync_queue_wait_start_time);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds,
              static_cast<uint64_t>(dq_wait.count()));
  } else {
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 0);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds, 0);
  }

  perf->set(l_cephfs_mirror_directory_current_sync_bytes, sync_stat.sync_bytes);
  perf->set(l_cephfs_mirror_directory_current_total_bytes, sync_stat.total_bytes);
  perf->set(l_cephfs_mirror_directory_current_sync_bytes_percent,
            percent_basis_points(sync_stat.sync_bytes, sync_stat.total_bytes));
  perf->set(l_cephfs_mirror_directory_current_sync_files, sync_stat.sync_files);
  perf->set(l_cephfs_mirror_directory_current_total_files, sync_stat.total_files);
  perf->set(l_cephfs_mirror_directory_current_sync_files_percent,
            percent_basis_points(sync_stat.sync_files, sync_stat.total_files));

  SnapSyncStat stat_for_eta = sync_stat;
  double eta = compute_eta(stat_for_eta);
  if (eta == -1.0) {
    perf->set(l_cephfs_mirror_directory_current_eta_valid, 0);
    perf->set(l_cephfs_mirror_directory_current_eta_seconds, 0);
  } else {
    perf->set(l_cephfs_mirror_directory_current_eta_valid, 1);
    perf->set(l_cephfs_mirror_directory_current_eta_seconds,
              static_cast<uint64_t>(eta));
  }
}

void PeerReplayer::update_directory_last_sync_perf_counters(
    PerfCounters *perf, const SnapSyncStat &sync_stat) {
  if (!perf) {
    return;
  }

  if (sync_stat.last_synced_snap) {
    perf->set(l_cephfs_mirror_directory_last_snap_id,
              sync_stat.last_synced_snap->first);
  } else {
    perf->set(l_cephfs_mirror_directory_last_snap_id, 0);
  }

  perf->set(l_cephfs_mirror_directory_last_crawl_duration_seconds,
            sync_stat.last_sync_crawl_duration ?
              static_cast<uint64_t>(*sync_stat.last_sync_crawl_duration) : 0);
  perf->set(l_cephfs_mirror_directory_last_datasync_wait_duration_seconds,
            sync_stat.last_sync_datasync_queue_wait_duration ?
              static_cast<uint64_t>(*sync_stat.last_sync_datasync_queue_wait_duration) : 0);
  perf->set(l_cephfs_mirror_directory_last_sync_duration_seconds,
            sync_stat.last_sync_duration ?
              static_cast<uint64_t>(*sync_stat.last_sync_duration) : 0);

  perf->tset(l_cephfs_mirror_directory_last_sync_timestamp, sync_stat.last_synced);

  perf->set(l_cephfs_mirror_directory_last_sync_bytes,
            sync_stat.last_sync_bytes ? *sync_stat.last_sync_bytes : 0);
  perf->set(l_cephfs_mirror_directory_last_sync_files,
            sync_stat.last_sync_files ? *sync_stat.last_sync_files : 0);
}

void PeerReplayer::update_directory_summary_perf_counters(
    PerfCounters *perf, const SnapSyncStat &sync_stat) {
  if (!perf) {
    return;
  }

  perf->set(l_cephfs_mirror_directory_snaps_synced, sync_stat.synced_snap_count);
  perf->set(l_cephfs_mirror_directory_snaps_deleted, sync_stat.deleted_snap_count);
  perf->set(l_cephfs_mirror_directory_snaps_renamed, sync_stat.renamed_snap_count);
}

void PeerReplayer::refresh_directory_current_sync_perf_counters(
    const std::string &dir_root) {
  // caller must hold m_lock
  auto it = m_snap_sync_stats.find(dir_root);
  if (it == m_snap_sync_stats.end()) {
    return;
  }
  PerfCounters *dir_perf = find_directory_perf_counters(dir_root);
  update_directory_current_sync_perf_counters(dir_perf, it->second);
}

int PeerReplayer::init() {
  dout(20) << ": initial dir list=[" << m_directories << "]" << dendl;
  for (auto &dir_root : m_directories) {
    m_snap_sync_stats.emplace(dir_root, SnapSyncStat());
  }
  load_persisted_dir_sync_stats();
  for (auto &dir_root : m_directories) {
    create_directory_perf_counters(dir_root);
    auto *dir_perf = find_directory_perf_counters(dir_root);
    update_directory_last_sync_perf_counters(dir_perf,
                                             m_snap_sync_stats.at(dir_root));
    update_directory_summary_perf_counters(dir_perf,
                                           m_snap_sync_stats.at(dir_root));
  }

  auto &remote_client = m_peer.remote.client_name;
  auto &remote_cluster = m_peer.remote.cluster_name;
  auto remote_filesystem = Filesystem{0, m_peer.remote.fs_name};

  std::string key = peer_config_key(m_filesystem.fs_name, m_peer.uuid);
  std::string cmd =
    "{"
      "\"prefix\": \"config-key get\", "
      "\"key\": \"" + key + "\""
    "}";

  bufferlist out_bl;

  int r = m_local_cluster->mon_command(std::move(cmd), {}, &out_bl, nullptr);
  dout(5) << ": mon command r=" << r << dendl;
  if (r < 0 && r != -ENOENT) {
    return r;
  }

  std::string mon_host;
  std::string cephx_key;
  if (!r) {
    json_spirit::mValue root;
    if (!json_spirit::read(out_bl.to_str(), root)) {
      derr << ": invalid config-key JSON" << dendl;
      return -EBADMSG;
    }
    try {
      auto &root_obj = root.get_obj();
      mon_host = root_obj.at("mon_host").get_str();
      cephx_key = root_obj.at("key").get_str();
      dout(0) << ": remote monitor host=" << mon_host << dendl;
    } catch (std::runtime_error&) {
      derr << ": unexpected JSON received" << dendl;
      return -EBADMSG;
    }
  }

  r = connect(remote_client, remote_cluster, &m_remote_cluster, mon_host, cephx_key);
  if (r < 0) {
    derr << ": error connecting to remote cluster: " << cpp_strerror(r)
         << dendl;
    return r;
  }

  r = mount(m_remote_cluster, remote_filesystem, false, &m_remote_mount);
  if (r < 0) {
    m_remote_cluster.reset();
    derr << ": error mounting remote filesystem=" << remote_filesystem << dendl;
    return r;
  }

  std::scoped_lock locker(m_lock);
  auto nr_replayers = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_concurrent_directory_syncs");
  dout(20) << ": spawning " << nr_replayers << " snapshot replayer(s)" << dendl;

  while (nr_replayers-- > 0) {
    std::unique_ptr<SnapshotReplayerThread> replayer(
      new SnapshotReplayerThread(this, &m_shared_scheduler));
    std::string name("replayer-" + stringify(nr_replayers));
    replayer->create(name.c_str());
    m_replayers.push_back(std::move(replayer));
  }

  auto nr_data_replayers = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_datasync_threads");
  m_shared_scheduler.spawn_datasync_threads(nr_data_replayers);

  m_tick_thread.reset(new TickThread(this));
  m_tick_thread->create("tick");

  set_changed_mirroring_configurations();

  return 0;
}

void PeerReplayer::shutdown() {
  dout(20) << dendl;

  bool expected = false;
  if (!m_stopping.compare_exchange_strong(expected, true)) {
    dout(1) << ": shutdown is already in progress - return"<< dendl;
    return;
  }

  // Stop the tick thread first -- it is what creates and retires the dedicated
  // replayers torn down below, so letting it run concurrently with the teardown
  // would race a freshly spawned crawler past it.
  {
    std::scoped_lock lock(m_lock);
    m_cond.notify_all();
  }
  if (m_tick_thread) {
    m_tick_thread->join();
    m_tick_thread.reset();
  }

  // Join data sync threads first -- crawler threads park in wait_for_sync()
  // until the data sync threads that drain their queue are done.
  m_shared_scheduler.stop_datasync_threads();

  // Wake up crawler thread shutdown wait after datasync thread die
  {
    std::scoped_lock lock(m_lock);
    m_cond.notify_all();
  }

  for (auto &replayer : m_replayers) {
    replayer->join();
  }
  m_replayers.clear();

  // dedicated (per-thread priority) crawlers and their private data sync pools
  shutdown_dedicated_replayers();

  ceph_unmount(m_remote_mount);
  ceph_release(m_remote_mount);
  m_remote_mount = nullptr;
  m_remote_cluster.reset();
}

void PeerReplayer::add_directory(string_view dir_root, PriorityMode priority) {
  dout(20) << ": dir_root=" << dir_root << ", priority=" << priority << dendl;
  if (m_perf_counters) {
    m_perf_counters->inc(l_cephfs_mirror_peer_replayer_add_directory);
  }
  auto _dir_root = std::string(dir_root);

  {
    std::scoped_lock locker(m_lock);
    m_checkpoint_init_pending.insert(_dir_root);

    // record the requested priority mode -- the tick thread applies it the
    // next time the directory is idle.
    auto &dir_priority = m_dir_priority[_dir_root];
    if (dir_priority.desired != priority) {
      dout(5) << ": dir_root=" << _dir_root << " priority mode change requested: "
              << dir_priority.desired << " -> " << priority << dendl;
      dir_priority.desired = priority;
      m_priority_change_pending = true;
      m_cond.notify_all();
    }

    if (std::find(m_directories.begin(), m_directories.end(), _dir_root) !=
        m_directories.end()) {
      dout(10) << ": dir_root=" << _dir_root << " already in replay list" << dendl;
      return;
    }
    m_directories.emplace_back(_dir_root);
    m_snap_sync_stats.emplace(_dir_root, SnapSyncStat());
  }
  load_persisted_dir_sync_stat(_dir_root);
  std::scoped_lock locker(m_lock);
  if (m_directory_perf_counters.find(_dir_root) ==
      m_directory_perf_counters.end()) {
    create_directory_perf_counters(_dir_root);
  }
  auto *dir_perf = find_directory_perf_counters(_dir_root);
  update_directory_last_sync_perf_counters(dir_perf,
                                           m_snap_sync_stats.at(_dir_root));
  update_directory_summary_perf_counters(dir_perf,
                                         m_snap_sync_stats.at(_dir_root));
  m_cond.notify_all();
}

void PeerReplayer::remove_directory(string_view dir_root, bool purging) {
  dout(20) << ": dir_root=" << dir_root << ", purging=" << purging << dendl;
  auto _dir_root = std::string(dir_root);
  bool persist_idle = false;

  {
    std::scoped_lock locker(m_lock);
    auto it = std::find(m_directories.begin(), m_directories.end(), _dir_root);
    if (it != m_directories.end()) {
      m_directories.erase(it);
    }

    auto it1 = m_registered.find(_dir_root);
    if (it1 == m_registered.end()) {
      if (purging) {
        remove_persisted_dir_sync_stat(_dir_root);
        m_checkpoint_init_pending.erase(_dir_root);
      }
      remove_directory_perf_counters(_dir_root);
      m_snap_sync_stats.erase(_dir_root);
    } else {
      it1->second.canceled = true;
      if (purging) {
        m_purging_directories.insert(_dir_root);
      } else {
        auto &sync_stat = m_snap_sync_stats.at(_dir_root);
        sync_stat.current_syncing_snap = boost::none;
        if (auto *dir_perf = find_directory_perf_counters(_dir_root)) {
          update_directory_current_sync_perf_counters(dir_perf, sync_stat);
        }
        persist_idle = true;
      }
    }
    if (m_dedicated_replayers.count(_dir_root)) {
      // have the tick thread retire the dedicated threads
      m_priority_change_pending = true;
    }
    m_cond.notify_all();
  }

  if (persist_idle) {
    persist_dir_sync_stat(_dir_root);
  }
}

std::string PeerReplayer::sync_stat_omap_prefix(const Filesystem &filesystem) {
  return CEPHFS_MIRROR_SYNC_STAT_OMAP_PREFIX + "/" + filesystem.fs_name + "/";
}

std::string PeerReplayer::sync_stat_omap_prefix(const Filesystem &filesystem,
                                                const Peer &peer) {
  return sync_stat_omap_prefix(filesystem) + peer.uuid + "/";
}

std::string PeerReplayer::peer_sync_stat_omap_key(std::string_view dir_root) const {
  // dir_root is usually absolute (e.g. "/d0"); avoid ".../uuid//d0" from an extra slash.
  std::string d(dir_root);
  while (!d.empty() && d.front() == '/') {
    d.erase(0, 1);
  }
  return sync_stat_omap_prefix(m_filesystem, m_peer) + d;
}

void PeerReplayer::apply_persisted_dir_sync_stat(SnapSyncStat &sync_stat,
                                                 const bufferlist &bl) {
  try {
    json_spirit::mValue root;
    if (!json_spirit::read(bl.to_str(), root) || root.type() != json_spirit::obj_type) {
      return;
    }

    auto &obj = root.get_obj();
    json_spirit::mValue v;

    // Copy the object out of v before reading nested fields. get_json_value()
    // would otherwise overwrite v and leave a dangling reference into its Object.
    if (get_json_value(obj, "last_synced_snap", &v) && v.type() == json_spirit::obj_type) {
      const json_spirit::mObject last_synced_snap = v.get_obj();
      uint64_t snap_id;
      std::string snap_name;
      if (get_json_uint64(last_synced_snap, "id", &snap_id) &&
          get_json_string(last_synced_snap, "name", &snap_name)) {
        sync_stat.last_synced_snap = std::make_pair(snap_id, snap_name);
      }
      double value;
      if (get_json_real(last_synced_snap, "crawl_duration", &value)) {
        sync_stat.last_sync_crawl_duration = value;
      }
      if (get_json_real(last_synced_snap, "datasync_queue_wait_duration", &value)) {
        sync_stat.last_sync_datasync_queue_wait_duration = value;
      }
      if (get_json_real(last_synced_snap, "sync_duration", &value)) {
        sync_stat.last_sync_duration = value;
      }
      if (get_json_real(last_synced_snap, "sync_time_stamp", &value)) {
        // set_from_double() casts into __u32; reject non-finite / out-of-range.
        if (std::isfinite(value) &&
            value >= 0.0 &&
            value <= static_cast<double>(std::numeric_limits<uint32_t>::max())) {
          sync_stat.last_synced.set_from_double(value);
        } else {
          derr << ": persisted sync_time_stamp out of range; ignoring" << dendl;
        }
      }
      uint64_t uval;
      if (get_json_uint64(last_synced_snap, "sync_bytes", &uval)) {
        sync_stat.last_sync_bytes = uval;
      }
      if (get_json_uint64(last_synced_snap, "sync_files", &uval)) {
        sync_stat.last_sync_files = uval;
      }
    }
  } catch (const std::exception &e) {
    derr << ": failed to apply persisted sync stat: " << e.what() << dendl;
  }
}

void PeerReplayer::load_persisted_dir_sync_stat(const std::string &dir_root) {
  ceph_assert(m_local_ioctx);

  const std::string key = peer_sync_stat_omap_key(dir_root);
  std::set<std::string> keys{key};
  std::map<std::string, bufferlist> vals;
  // Sync call is fine since it's called once during add_directory
  int r = m_local_ioctx->omap_get_vals_by_keys(CEPHFS_MIRROR_OBJECT, keys, &vals);
  if (r == -ENOENT) {
    return;
  }
  if (r < 0) {
    derr << ": failed to read persisted sync stat for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }

  auto vit = vals.find(key);
  if (vit == vals.end()) {
    return;
  }

  std::scoped_lock locker(m_lock);
  auto st_it = m_snap_sync_stats.find(dir_root);
  if (st_it == m_snap_sync_stats.end()) {
    return;
  }
  apply_persisted_dir_sync_stat(st_it->second, vit->second);
}

void PeerReplayer::load_persisted_dir_sync_stats() {
  ceph_assert(m_local_ioctx);
  if (m_directories.empty()) {
    return;
  }

  std::vector<std::string> omap_keys;
  omap_keys.reserve(m_directories.size());
  std::map<std::string, std::string> key_to_dir;
  for (const auto &dir_root : m_directories) {
    const std::string key = peer_sync_stat_omap_key(dir_root);
    omap_keys.push_back(key);
    key_to_dir[key] = dir_root;
  }

  std::map<std::string, bufferlist> all_vals;

  auto fetch_keys = [&](const std::set<std::string> &keys) -> int {
    if (keys.empty()) {
      return 0;
    }
    std::map<std::string, bufferlist> vals;
    // Sync call is fine since the stats are loaded once during startup
    int r = m_local_ioctx->omap_get_vals_by_keys(CEPHFS_MIRROR_OBJECT, keys, &vals);
    if (r == -ENOENT) {
      return 0;
    }
    if (r < 0) {
      return r;
    }
    all_vals.merge(std::move(vals));
    return 0;
  };

  if (m_directories.size() <= SYNC_STAT_OMAP_LOAD_BATCH_SIZE) {
    std::set<std::string> keys(omap_keys.begin(), omap_keys.end());
    int r = fetch_keys(keys);
    if (r < 0) {
      derr << ": failed to read persisted sync stats: " << cpp_strerror(r) << dendl;
      return;
    }
  } else {
    for (size_t i = 0; i < omap_keys.size(); i += SYNC_STAT_OMAP_LOAD_BATCH_SIZE) {
      std::set<std::string> keys;
      const size_t end = std::min(i + SYNC_STAT_OMAP_LOAD_BATCH_SIZE, omap_keys.size());
      for (size_t j = i; j < end; ++j) {
        keys.insert(omap_keys[j]);
      }
      int r = fetch_keys(keys);
      if (r < 0) {
        derr << ": failed to read persisted sync stats: " << cpp_strerror(r) << dendl;
        return;
      }
    }
  }

  std::scoped_lock locker(m_lock);
  for (auto &[key, bl] : all_vals) {
    auto kit = key_to_dir.find(key);
    if (kit == key_to_dir.end()) {
      continue;
    }
    auto st_it = m_snap_sync_stats.find(kit->second);
    if (st_it == m_snap_sync_stats.end()) {
      continue;
    }
    apply_persisted_dir_sync_stat(st_it->second, bl);
  }
}

void PeerReplayer::remove_persisted_dir_sync_stat(const std::string &dir_root) {
  ceph_assert(m_local_ioctx);

  const std::string key = peer_sync_stat_omap_key(dir_root);
  dout(5) << ": removing persisted sync stat omap key=" << key
          << " for dir_root=" << dir_root << dendl;
  librados::ObjectWriteOperation write_op;
  write_op.omap_rm_keys({key});

  Context *ctx = new C_RemovePersistedSyncStatAio(dir_root);
  librados::AioCompletion *aio_comp = create_rados_callback(ctx);

  int r;
  {
    std::lock_guard<ceph::mutex> lock(m_mirror_obj_write_l);
    r = m_local_ioctx->aio_operate(CEPHFS_MIRROR_OBJECT, aio_comp, &write_op);
  }
  if (r < 0) {
    delete ctx;
    derr << ": failed to submit aio remove persisted sync stats for dir_root="
         << dir_root << ": " << cpp_strerror(r) << dendl;
    aio_comp->release();
    return;
  }
  aio_comp->release();
}

void PeerReplayer::add_live_sync_metrics_to_persist(json_spirit::mObject &obj,
                                                    SnapSyncStat &sync_stat) {
  switch (get_dir_sync_state(sync_stat)) {
  case DirSyncState::Syncing: {
    json_spirit::mObject snap;
    snap["id"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.current_syncing_snap->first));
    snap["name"] = json_spirit::mValue(sync_stat.current_syncing_snap->second);
    snap["sync-mode"] = json_spirit::mValue(sync_stat.snapdiff ? "delta" : "full");

    double read_bps = sync_stat.read_time_sec > 0 ?
        sync_stat.bytes_read / sync_stat.read_time_sec : 0;
    double write_bps = sync_stat.write_time_sec > 0 ?
        sync_stat.bytes_written / sync_stat.write_time_sec : 0;
    snap["avg_read_throughput_bytes"] =
      json_spirit::mValue(format_bytes(read_bps) + "/s");
    snap["avg_write_throughput_bytes"] =
      json_spirit::mValue(format_bytes(write_bps) + "/s");

    json_spirit::mObject crawl;
    if (sync_stat.crawl_finished) {
      crawl["state"] = json_spirit::mValue("completed");
      crawl["duration"] = json_spirit::mValue(format_time(sync_stat.crawl_duration));
    } else {
      crawl["state"] = json_spirit::mValue("in-progress");
      auto cur_time = clock::now();
      sec_duration crawl_duration_till_now =
        sec_duration(cur_time - sync_stat.crawl_start_time);
      crawl["duration"] =
        json_spirit::mValue(format_time(crawl_duration_till_now.count()));
    }
    snap["crawl"] = json_spirit::mValue(crawl);

    if (sync_stat.datasync_queue_wait_duration ||
        sync_stat.datasync_queue_wait_start_time) {
      json_spirit::mObject datasync_queue_wait;
      if (sync_stat.datasync_queue_wait_duration) {
        datasync_queue_wait["state"] = json_spirit::mValue("completed");
        datasync_queue_wait["duration"] =
          json_spirit::mValue(format_time(*sync_stat.datasync_queue_wait_duration));
      } else {
        datasync_queue_wait["state"] = json_spirit::mValue("waiting");
        auto cur_time = clock::now();
        sec_duration dq_wait =
          sec_duration(cur_time - *sync_stat.datasync_queue_wait_start_time);
        datasync_queue_wait["duration"] =
          json_spirit::mValue(format_time(dq_wait.count()));
      }
      snap["datasync_queue_wait"] = json_spirit::mValue(datasync_queue_wait);
    }

    json_spirit::mObject bytes;
    bytes["sync_bytes"] = json_spirit::mValue(format_bytes(sync_stat.sync_bytes));
    bytes["total_bytes"] = json_spirit::mValue(format_bytes(sync_stat.total_bytes));
    if (sync_stat.total_bytes > 0) {
      double sync_pct =
        (static_cast<double>(sync_stat.sync_bytes) * 100.0) / sync_stat.total_bytes;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_pct << "%";
      bytes["sync_percent"] = json_spirit::mValue(os.str());
    }
    snap["bytes"] = json_spirit::mValue(bytes);

    json_spirit::mObject files;
    files["sync_files"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.sync_files));
    files["total_files"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.total_files));
    if (sync_stat.total_files > 0) {
      double sync_file_pct =
        (static_cast<double>(sync_stat.sync_files) * 100.0) / sync_stat.total_files;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_file_pct << "%";
      files["sync_percent"] = json_spirit::mValue(os.str());
    }
    snap["files"] = json_spirit::mValue(files);

    double eta = compute_eta(sync_stat);
    if (eta == -1.0) {
      snap["eta"] = json_spirit::mValue("calculating...");
    } else {
      snap["eta"] = json_spirit::mValue(format_time(eta));
    }

    obj["state"] = json_spirit::mValue("syncing");
    obj["current_syncing_snap"] = json_spirit::mValue(snap);
    break;
  }
  case DirSyncState::Failed:
    obj["state"] = json_spirit::mValue("failed");
    if (sync_stat.last_failed_reason) {
      obj["failure_reason"] = json_spirit::mValue(*sync_stat.last_failed_reason);
    }
    break;
  case DirSyncState::Idle:
    obj["state"] = json_spirit::mValue("idle");
    break;
  }
}

void PeerReplayer::add_last_sync_metrics_to_persist(json_spirit::mObject &obj,
                                                    SnapSyncStat &sync_stat) {
  if (sync_stat.last_synced_snap) {
    json_spirit::mObject snap;
    snap["id"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.last_synced_snap->first));
    snap["name"] = json_spirit::mValue(sync_stat.last_synced_snap->second);
    if (sync_stat.last_sync_crawl_duration) {
      snap["crawl_duration"] = json_spirit::mValue(*sync_stat.last_sync_crawl_duration);
    }
    if (sync_stat.last_sync_datasync_queue_wait_duration) {
      snap["datasync_queue_wait_duration"] =
        json_spirit::mValue(*sync_stat.last_sync_datasync_queue_wait_duration);
    }
    if (sync_stat.last_sync_duration) {
      snap["sync_duration"] = json_spirit::mValue(*sync_stat.last_sync_duration);
    }
    if (!sync_stat.last_synced.is_zero()) {
      snap["sync_time_stamp"] =
        json_spirit::mValue(static_cast<double>(sync_stat.last_synced));
    }
    if (sync_stat.last_sync_bytes) {
      snap["sync_bytes"] =
        json_spirit::mValue(static_cast<boost::uint64_t>(*sync_stat.last_sync_bytes));
    }
    if (sync_stat.last_sync_files) {
      snap["sync_files"] =
        json_spirit::mValue(static_cast<boost::uint64_t>(*sync_stat.last_sync_files));
    }
    obj["last_synced_snap"] = json_spirit::mValue(snap);
  }

  obj["snaps_synced"] =
    json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.synced_snap_count));
  obj["snaps_deleted"] =
    json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.deleted_snap_count));
  obj["snaps_renamed"] =
    json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.renamed_snap_count));
}

void PeerReplayer::persist_dir_sync_stat(const std::string &dir_root) {
  ceph_assert(m_local_ioctx);

  SnapSyncStat sync_stat;
  {
    std::scoped_lock locker(m_lock);
    auto it = m_snap_sync_stats.find(dir_root);
    if (it == m_snap_sync_stats.end()) {
      return;
    }
    sync_stat = it->second;
  }

  json_spirit::mObject obj;
  add_live_sync_metrics_to_persist(obj, sync_stat);
  add_last_sync_metrics_to_persist(obj, sync_stat);
  obj["metrics_updated_at"] =
    json_spirit::mValue(static_cast<double>(ceph_clock_now()));
  obj["_instance_id"] =
    json_spirit::mValue(stringify(m_local_ioctx->get_instance_id()));

  bufferlist bl;
  bl.append(json_spirit::write(json_spirit::mValue(obj)));
  std::map<std::string, bufferlist> kv{{peer_sync_stat_omap_key(dir_root), bl}};

  librados::ObjectWriteOperation write_op;
  write_op.omap_set(kv);

  Context *ctx = new C_PersistSyncStatAio(dir_root);
  librados::AioCompletion *aio_comp = create_rados_callback(ctx);

  int r;
  {
    std::lock_guard<ceph::mutex> lock(m_mirror_obj_write_l);
    r = m_local_ioctx->aio_operate(CEPHFS_MIRROR_OBJECT, aio_comp, &write_op);
  }
  if (r < 0) {
    delete ctx;
    derr << ": failed to submit aio persist sync stats for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    aio_comp->release();
    return;
  }
  aio_comp->release();
}

PeerReplayer::SyncScheduler::SyncScheduler(PeerReplayer *peer_replayer,
                                          const std::string &name, bool dedicated)
  : m_peer_replayer(peer_replayer),
    m_name(name),
    m_peer(peer_replayer->m_peer),
    smq_lock(ceph::make_mutex("cephfs::mirror::PeerReplayer::smq::" + name)),
    m_dedicated(dedicated) {
}

PeerReplayer::SyncScheduler::~SyncScheduler() {
  ceph_assert(m_data_replayers.empty());
}

void PeerReplayer::SyncScheduler::spawn_datasync_threads(uint64_t nr_threads) {
  dout(20) << ": spawning " << nr_threads << " snapshot data replayer(s) for scheduler="
           << m_name << dendl;
  // thread names are truncated by the kernel, so keep them short and only
  // distinguish shared from dedicated pools.
  std::string prefix(m_dedicated ? "dd_replayer-" : "d_replayer-");
  for (uint64_t i = 0; i < nr_threads; ++i) {
    std::unique_ptr<SnapshotDataSyncThread> data_replayer(
      new SnapshotDataSyncThread(m_peer_replayer, this));
    std::string name(prefix + stringify(i));
    data_replayer->create(name.c_str());
    m_data_replayers.push_back(std::move(data_replayer));
  }
}

void PeerReplayer::SyncScheduler::stop_datasync_threads() {
  dout(20) << ": stopping " << m_data_replayers.size()
           << " snapshot data replayer(s) for scheduler=" << m_name << dendl;
  set_retiring();
  // wake up all datasync threads waiting on syncm_q
  {
    std::unique_lock smq_l1(smq_lock);
    for (auto& syncm : syncm_q) {
      std::unique_lock sdq_l1(syncm->get_sdq_lock());
      syncm->sdq_cv_notify_all_unlocked();
    }
    smq_cv.notify_all(); // wake up syncm_q wait
  }

  for (auto &replayer : m_data_replayers) {
    replayer->join();
  }
  m_data_replayers.clear();
}

void PeerReplayer::SyncScheduler::enqueue_syncm(const std::shared_ptr<SyncMechanism>& item) {
  dout(20) << ": Enqueue syncm object=" << item << " scheduler=" << m_name << dendl;
  std::lock_guard lock(smq_lock);
  syncm_q.push_back(item);
  smq_cv.notify_all();
}

bool PeerReplayer::SyncScheduler::is_syncm_active_unlocked(
    const std::shared_ptr<PeerReplayer::SyncMechanism>& syncm_obj) {
  // caller holds smq_lock
  return std::find(syncm_q.begin(), syncm_q.end(), syncm_obj) != syncm_q.end();
}

void PeerReplayer::SyncScheduler::remove_syncm_unlocked(
    const std::shared_ptr<PeerReplayer::SyncMechanism>& syncm_obj) {
  // caller holds smq_lock
  auto it = std::find(syncm_q.begin(), syncm_q.end(), syncm_obj);
  if (it != syncm_q.end()) {
    syncm_q.erase(it);
  }
}

/* The data sync threads should consume the next syncm job if the present syncm has no
 * pending work. This can evidently happen if the last file being synced in the present
 * syncm job is a large file. In this case, one data sync thread is busy syncing the
 * large file, the rest of data sync threads could start consuming the next syncm job
 * instead of being idle waiting for the last file to be synced from present syncm job.
 */
std::shared_ptr<PeerReplayer::SyncMechanism>
PeerReplayer::SyncScheduler::pick_next_syncm_and_mark_unlocked() {
  // caller holds smq_lock
  for (auto& syncm : syncm_q) {
    if (syncm->has_pending_work()) {
      syncm->inc_in_flight();
      return syncm;
    }
  }
  return nullptr;
}

void PeerReplayer::SyncScheduler::mark_and_notify_syncms_to_backoff(int err) {
  // caller holds the smq_lock
  ceph_assert(ceph_mutex_is_locked_by_me(smq_lock));
  for (auto& syncm : syncm_q) {
    std::unique_lock sdq_lock(syncm->get_sdq_lock());
    syncm->set_datasync_error_unlocked(err);
    syncm->mark_backoff_unlocked();
    if (get_active_datasync_threads() == 1) { //Last thread
      // To wake up crawler thread whose dataq process is not started
      syncm->sdq_cv_notify_all_unlocked();
    }
  }
  // To wake up other datasync threads to speed up exit
  smq_cv.notify_all();
}

void PeerReplayer::SyncScheduler::mark_all_syncms_to_backoff_unlocked(int err) {
  // caller holds the smq_lock and sdq_lock
  ceph_assert(ceph_mutex_is_locked_by_me(smq_lock));
  for (auto& syncm : syncm_q) {
    ceph_assert(ceph_mutex_is_locked_by_me(syncm->get_sdq_lock()));
    syncm->set_datasync_error_unlocked(err);
    syncm->mark_backoff_unlocked();
  }
}

void PeerReplayer::SyncScheduler::notify_all_syncms_to_backoff_unlocked() {
  // caller holds the smq_lock and sdq_lock
  ceph_assert(ceph_mutex_is_locked_by_me(smq_lock));
  if (get_active_datasync_threads() == 1) { //Last thread
    for (auto& syncm : syncm_q) {
      ceph_assert(ceph_mutex_is_locked_by_me(syncm->get_sdq_lock()));
      // To wake up crawler thread
      syncm->sdq_cv_notify_all_unlocked();
    }
  }
  // To wake up other datasync threads to speed up exit
  smq_cv.notify_all();
}

void *PeerReplayer::SnapshotDataSyncThread::entry() {
  //active thread counter for the scheduler this thread drains
  SnapshotDataSyncThreadGuard guard(m_scheduler->m_active_datasync_threads);
  m_peer_replayer->run_datasync(this);
  return 0;
}

PriorityMode PeerReplayer::get_directory_priority(const std::string &dir_root) const {
  // caller holds m_lock
  auto it = m_dir_priority.find(dir_root);
  if (it == m_dir_priority.end()) {
    return PriorityMode::THREAD_SHARED;
  }
  return it->second.active;
}

bool PeerReplayer::_is_per_thread(const std::string &dir_root) const {
  // caller holds m_lock
  auto it = m_dir_priority.find(dir_root);
  return it != m_dir_priority.end() &&
    it->second.active == PriorityMode::PER_THREAD;
}

bool PeerReplayer::_can_pick_directory(const std::string &dir_root, const monotime &now,
                                       uint64_t retry_timo) {
  // caller holds m_lock
  auto it = m_snap_sync_stats.find(dir_root);
  if (it == m_snap_sync_stats.end()) {
    return false;
  }
  auto &sync_stat = it->second;
  if (sync_stat.failed) {
    std::chrono::duration<double> d = now - *sync_stat.last_failed;
    if (d.count() < retry_timo) {
      return false;
    }
  }
  return !m_registered.count(dir_root);
}

boost::optional<std::string> PeerReplayer::pick_directory() {
  dout(20) << dendl;

  auto now = clock::now();
  auto retry_timo = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_retry_failed_directories_interval");

  boost::optional<std::string> candidate;
  for (auto &dir_root : m_directories) {
    // a directory running in "per-thread" priority mode is crawled by the
    // dedicated replayer it owns, never by the shared crawler pool.
    if (_is_per_thread(dir_root)) {
      continue;
    }
    if (_can_pick_directory(dir_root, now, retry_timo)) {
      candidate = dir_root;
      break;
    }
  }

  std::rotate(m_directories.begin(), m_directories.begin() + 1, m_directories.end());
  return candidate;
}

/* Reconcile the requested priority mode of every tracked directory with the
 * active one. A directory is only moved between the shared crawler/datasync
 * pools and a dedicated pool of its own while it is idle (not registered with
 * any crawler), so an in-progress snapshot synchronization is never aborted by
 * a priority change. Called from the tick thread with @locker held; the lock is
 * dropped while retired threads are joined.
 */
void PeerReplayer::apply_pending_priorities(std::unique_lock<ceph::mutex> &locker) {
  // caller holds m_lock
  if (is_stopping()) {
    return;
  }

  /* cleared up front so that the tick thread does not spin on a change that is
   * deferred below (directory busy) -- unregister_directory() sets it again
   * once the directory is idle.
   */
  m_priority_change_pending = false;

  std::vector<std::unique_ptr<DedicatedReplayer>> retired;
  _retire_dedicated_replayers(&retired);

  auto nr_threads = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_datasync_threads_per_directory");
  for (auto &[dir_root, dir_priority] : m_dir_priority) {
    if (!dir_priority.has_pending_change() ||
        dir_priority.desired != PriorityMode::PER_THREAD) {
      continue;
    }
    if (m_registered.count(dir_root) || m_dedicated_replayers.count(dir_root)) {
      // busy being crawled (or still winding down) -- retry once it is idle
      dout(20) << ": deferring priority mode change for dir_root=" << dir_root << dendl;
      continue;
    }
    if (std::find(m_directories.begin(), m_directories.end(), dir_root) ==
        m_directories.end()) {
      continue;
    }

    dout(5) << ": dir_root=" << dir_root << " switching to " << dir_priority.desired
            << " mode with " << nr_threads << " datasync thread(s)" << dendl;
    auto dedicated = std::make_unique<DedicatedReplayer>(this, dir_root);
    dedicated->scheduler.spawn_datasync_threads(nr_threads);
    dedicated->crawler.reset(
      new SnapshotReplayerThread(this, &dedicated->scheduler, dir_root));
    std::string name("dd_crawler-" + stringify(m_dedicated_replayer_id++));
    dedicated->crawler->create(name.c_str());
    m_dedicated_replayers.emplace(dir_root, std::move(dedicated));
    dir_priority.active = PriorityMode::PER_THREAD;
  }

  if (retired.empty()) {
    return;
  }

  // joining has to happen without m_lock -- the threads being joined take it.
  m_cond.notify_all();
  locker.unlock();
  for (auto &dedicated : retired) {
    if (dedicated->crawler) {
      dedicated->crawler->join();
      dedicated->crawler.reset();
    }
    dedicated->scheduler.stop_datasync_threads();
    dout(5) << ": retired dedicated replayer for dir_root=" << dedicated->dir_root << dendl;
  }
  retired.clear();
  locker.lock();
}

/* Detach dedicated replayers whose directory was removed or switched back to
 * "thread-shared" mode, and forget priority state for directories that are gone
 * for good. The detached replayers are handed back to the caller to be joined
 * without m_lock held.
 */
void PeerReplayer::_retire_dedicated_replayers(
    std::vector<std::unique_ptr<DedicatedReplayer>> *retired) {
  // caller holds m_lock
  for (auto it = m_dedicated_replayers.begin(); it != m_dedicated_replayers.end();) {
    const auto &dir_root = it->first;
    bool tracked = std::find(m_directories.begin(), m_directories.end(), dir_root) !=
      m_directories.end();
    auto pit = m_dir_priority.find(dir_root);
    bool wanted = tracked && pit != m_dir_priority.end() &&
      pit->second.desired == PriorityMode::PER_THREAD;
    if (wanted) {
      ++it;
      continue;
    }
    if (m_registered.count(dir_root)) {
      // mid-sync -- retire it once the crawl is done
      dout(20) << ": deferring retirement of dedicated replayer for dir_root="
               << dir_root << dendl;
      ++it;
      continue;
    }

    dout(5) << ": retiring dedicated replayer for dir_root=" << dir_root << dendl;
    it->second->scheduler.set_retiring();
    if (pit != m_dir_priority.end()) {
      pit->second.active = PriorityMode::THREAD_SHARED;
    }
    retired->push_back(std::move(it->second));
    it = m_dedicated_replayers.erase(it);
  }

  // drop priority state of directories that are no longer mirrored
  for (auto it = m_dir_priority.begin(); it != m_dir_priority.end();) {
    const auto &dir_root = it->first;
    if (std::find(m_directories.begin(), m_directories.end(), dir_root) ==
          m_directories.end() &&
        !m_registered.count(dir_root) &&
        !m_dedicated_replayers.count(dir_root)) {
      it = m_dir_priority.erase(it);
    } else {
      ++it;
    }
  }
}

void PeerReplayer::shutdown_dedicated_replayers() {
  dout(20) << dendl;

  std::map<std::string, std::unique_ptr<DedicatedReplayer>> dedicated;
  {
    std::scoped_lock locker(m_lock);
    dedicated.swap(m_dedicated_replayers);
    for (auto &[dir_root, replayer] : dedicated) {
      replayer->scheduler.set_retiring();
    }
    m_cond.notify_all();
  }

  // data sync threads first -- the crawler parks in wait_for_sync() until they
  // are done with its queue.
  for (auto &[dir_root, replayer] : dedicated) {
    replayer->scheduler.stop_datasync_threads();
  }
  for (auto &[dir_root, replayer] : dedicated) {
    if (replayer->crawler) {
      replayer->crawler->join();
      replayer->crawler.reset();
    }
  }
}

int PeerReplayer::register_directory(const std::string &dir_root,
                                     SnapshotReplayerThread *replayer) {
  dout(20) << ": dir_root=" << dir_root << dendl;
  ceph_assert(m_registered.find(dir_root) == m_registered.end());

  DirRegistry registry;
  int r = try_lock_directory(dir_root, replayer, &registry);
  if (r < 0) {
    return r;
  }

  dout(5) << ": dir_root=" << dir_root << " registered with replayer="
          << replayer << dendl;
  m_registered.emplace(dir_root, std::move(registry));
  return 0;
}

void PeerReplayer::unregister_directory(const std::string &dir_root,
                                        std::unique_lock<ceph::mutex> &locker) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  auto it = m_registered.find(dir_root);
  ceph_assert(it != m_registered.end());

  unlock_directory(it->first, it->second);
  m_registered.erase(it);
  if (std::find(m_directories.begin(), m_directories.end(), dir_root) == m_directories.end()) {
    if (m_purging_directories.erase(dir_root)) {
      remove_persisted_dir_sync_stat(dir_root);
    } else {
      auto &sync_stat = m_snap_sync_stats.at(dir_root);
      sync_stat.current_syncing_snap = boost::none;
      if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
        update_directory_current_sync_perf_counters(dir_perf, sync_stat);
      }
      locker.unlock();
      persist_dir_sync_stat(dir_root);
      locker.lock();
    }
    remove_directory_perf_counters(dir_root);
    m_snap_sync_stats.erase(dir_root);
  }

  // a mode change or removal that came in during the sync was deferred, so
  // wake up the tick thread to apply it now that the directory is idle.
  auto pit = m_dir_priority.find(dir_root);
  bool mode_changed = pit != m_dir_priority.end() &&
    pit->second.has_pending_change();
  bool removed = std::find(m_directories.begin(), m_directories.end(), dir_root) ==
    m_directories.end();
  if (mode_changed || (removed && m_dedicated_replayers.count(dir_root))) {
    m_priority_change_pending = true;
    m_cond.notify_all();
  }
}

int PeerReplayer::try_lock_directory(const std::string &dir_root,
                                     SnapshotReplayerThread *replayer, DirRegistry *registry) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  int r = ceph_open(m_remote_mount, dir_root.c_str(), O_RDONLY | O_DIRECTORY, 0);
  if (r < 0 && r != -ENOENT) {
    derr << ": failed to open remote dir_root=" << dir_root << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  if (r == -ENOENT) {
    // we snap under dir_root, so mode does not matter much
    r = ceph_mkdirs(m_remote_mount, dir_root.c_str(), 0755);
    if (r < 0) {
      derr << ": failed to create remote directory=" << dir_root << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }

    r = ceph_open(m_remote_mount, dir_root.c_str(), O_RDONLY | O_DIRECTORY, 0);
    if (r < 0) {
      derr << ": failed to open remote dir_root=" << dir_root << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }
  }

  int fd = r;
  r = ceph_flock(m_remote_mount, fd, LOCK_EX | LOCK_NB, (uint64_t)replayer->get_thread_id());
  if (r != 0) {
    int flock_err = r;
    if (flock_err == -EWOULDBLOCK) {
      dout(5) << ": dir_root=" << dir_root << " is locked by cephfs-mirror, "
              << "will retry again" << dendl;
    } else {
      derr << ": failed to lock dir_root=" << dir_root << ": " << cpp_strerror(flock_err)
           << dendl;
    }

    int close_err = ceph_close(m_remote_mount, fd);
    if (close_err < 0) {
      derr << ": failed to close (cleanup) remote dir_root=" << dir_root << ": "
           << cpp_strerror(close_err) << dendl;
    }
    return flock_err;
  }

  dout(10) << ": dir_root=" << dir_root << " locked" << dendl;

  registry->fd = fd;
  registry->replayer = replayer;
  return 0;
}

void PeerReplayer::unlock_directory(const std::string &dir_root, const DirRegistry &registry) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  int r = ceph_flock(m_remote_mount, registry.fd, LOCK_UN,
                     (uint64_t)registry.replayer->get_thread_id());
  if (r < 0) {
    derr << ": failed to unlock remote dir_root=" << dir_root << ": " << cpp_strerror(r)
         << dendl;
    return;
  }

  r = ceph_close(m_remote_mount, registry.fd);
  if (r < 0) {
    derr << ": failed to close remote dir_root=" << dir_root << ": " << cpp_strerror(r)
         << dendl;
  }

  dout(10) << ": dir_root=" << dir_root << " unlocked" << dendl;
}

int PeerReplayer::build_snap_map(const std::string &dir_root,
                                 std::map<uint64_t, std::string> *snap_map,
                                 bool is_remote,
                                 SnapMetadataMap *snap_metadata_map) {
  auto snap_dir = snapshot_dir_path(m_cct, dir_root);
  dout(20) << ": dir_root=" << dir_root << ", snap_dir=" << snap_dir
           << ", is_remote=" << is_remote << dendl;

  auto lr_str = is_remote ? "remote" : "local";
  auto mnt = is_remote ? m_remote_mount : m_local_mount;

  ceph_dir_result *dirp = nullptr;
  int r = ceph_opendir(mnt, snap_dir.c_str(), &dirp);
  if (r < 0) {
    if (is_remote && r == -ENOENT) {
      return 0;
    }
    derr << ": failed to open " << lr_str << " snap directory=" << snap_dir
         << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  std::set<std::string> snaps;
  auto entry = ceph_readdir(mnt, dirp);
  while (entry != NULL) {
    auto d_name = std::string(entry->d_name);
    dout(20) << ": entry=" << d_name << dendl;
    if (d_name != "." && d_name != ".." && d_name.rfind("_", 0) != 0) {
      snaps.emplace(d_name);
    }

    entry = ceph_readdir(mnt, dirp);
  }

  int rv = 0;
  for (auto &snap : snaps) {
    snap_info info;
    auto snap_path = snapshot_path(snap_dir, snap);
    r = ceph_get_snap_info(mnt, snap_path.c_str(), &info);
    if (r < 0) {
      derr << ": failed to fetch " << lr_str << " snap info for snap_path=" << snap_path
           << ": " << cpp_strerror(r) << dendl;
      rv = r;
      break;
    }

    auto free_info = make_scope_guard([&info] {
      if (info.nr_snap_metadata) {
        ceph_free_snap_info_buffer(&info);
      }
    });

    std::map<std::string, std::string> metadata;
    if (info.nr_snap_metadata && (is_remote || snap_metadata_map)) {
      metadata = decode_snap_metadata(info.snap_metadata, info.nr_snap_metadata);
    }
    // remote snaps must carry metadata (PRIMARY_SNAP_ID_KEY) while local
    // snaps are only checked when the metadata was requested but failed to
    // decode
    if (metadata.empty() &&
        (is_remote || (info.nr_snap_metadata && snap_metadata_map))) {
      std::string failed_reason = std::string(lr_str) + " fs snapshot '" + snap + "' has invalid metadata";
      derr << ": " << failed_reason << dendl;
      m_snap_sync_stats.at(dir_root).last_failed_reason = failed_reason;
      rv = -EINVAL;
      break;
    }

    uint64_t snap_id;
    if (is_remote) {
      dout(20) << ": snap_path=" << snap_path << ", metadata=" << metadata << dendl;
      auto it = metadata.find(PRIMARY_SNAP_ID_KEY);
      if (it == metadata.end()) {
        derr << ": snap_path=" << snap_path << " has missing \"" << PRIMARY_SNAP_ID_KEY
              << "\" in metadata" << dendl;
        rv = -EINVAL;
        break;
      } else {
        snap_id = std::stoull(it->second);
      }
    } else {
      snap_id = info.id;
    }

    snap_map->emplace(snap_id, snap);
    if (snap_metadata_map) {
      snap_metadata_map->emplace(snap_id, std::move(metadata));
    }
  }

  r = ceph_closedir(mnt, dirp);
  if (r < 0) {
    derr << ": failed to close " << lr_str << " snap directory=" << snap_dir
         << ": " << cpp_strerror(r) << dendl;
  }

  dout(10) << ": " << lr_str << " snap_map=" << *snap_map << dendl;
  return rv;
}

void PeerReplayer::checkpoint_sync_complete(const std::string &dir_root,
                                            uint64_t synced_snap_id,
                                            const std::string &snap_name) {
  dout(10) << ": dir_root=" << dir_root << " synced_snap_id=" << synced_snap_id
           << " snap_name=" << snap_name << dendl;

  // Read snapshot metadata
  auto snap_path = snapshot_path(m_cct, dir_root, snap_name);
  std::map<std::string, std::string> snap_metadata;
  int r = read_snap_metadata(m_local_mount, snap_path, &snap_metadata);
  if (r < 0) {
    derr << ": failed to read snap metadata for snap_name=" << snap_name
         << " dir_root=" << dir_root << ": " << cpp_strerror(r) << dendl;
    return;
  }

  // Check if this snapshot has a checkpoint
  if (!has_checkpoint(snap_metadata)) {
    dout(10) << ": no checkpoint for snap_id=" << synced_snap_id << dendl;
    return;
  }

  // Read checkpoint info
  CheckpointInfo info = read_checkpoint_metadata(synced_snap_id, snap_name, snap_metadata);

  // Skip if already complete
  if (info.status == CheckpointStatus::COMPLETE) {
    dout(10) << ": checkpoint already complete for snap_id=" << synced_snap_id << dendl;
    return;
  }

  // Update status to COMPLETE
  info.status = CheckpointStatus::COMPLETE;
  info.updated_at = ceph_clock_now();
  info.error_msg.clear();

  r = write_checkpoint_metadata(m_cct, m_local_mount, dir_root, snap_name, snap_metadata, info);
  if (r < 0) {
    derr << ": failed to mark checkpoint completed for snap_id=" << synced_snap_id
         << " snap_name=" << snap_name << " dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }

  dout(10) << ": marked checkpoint completed for snap_id=" << synced_snap_id
           << " snap_name=" << snap_name << dendl;
}

void PeerReplayer::initialize_checkpoints(const std::string &dir_root) {
  dout(10) << ": dir_root=" << dir_root << dendl;

  // Build local snapshot map
  std::map<uint64_t, std::string> local_snap_map;
  SnapMetadataMap local_snap_metadata_map;
  int r = build_snap_map(dir_root, &local_snap_map, false,
                         &local_snap_metadata_map);
  if (r < 0) {
    derr << ": failed to build local snap map for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }
  if (local_snap_map.empty()) {
    dout(10) << ": no local snapshots for dir_root=" << dir_root << dendl;
    return;
  }

  // Build remote snapshot map
  std::map<uint64_t, std::string> remote_snap_map;
  r = build_snap_map(dir_root, &remote_snap_map, true);
  if (r < 0) {
    derr << ": failed to build remote snap map for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }
  if (remote_snap_map.empty()) {
    dout(10) << ": no remote snapshots for dir_root=" << dir_root << dendl;
    return;
  }

  // Get the highest snap_id from remote
  uint64_t remote_highest_snap_id = remote_snap_map.rbegin()->first;

  dout(10) << ": remote_highest_snap_id=" << remote_highest_snap_id << dendl;

  // Already-COMPLETE checkpoints (oldest first). Do not include checkpoints
  // promoted to COMPLETE in this pass so a newly added checkpoint is not
  // immediately pruned before the user can observe it.
  std::vector<CompleteCheckpoint> already_complete;
  size_t newly_complete = 0;

  // Iterate through local snapshots and mark checkpoints as COMPLETE
  // if their snap_id is <= remote_highest_snap_id
  for (const auto &[snap_id, snap_name] : local_snap_map) {
    // Read snapshot metadata
    auto it = local_snap_metadata_map.find(snap_id);
    if (it == local_snap_metadata_map.end()) {
      derr << ": failed to read snap metadata for snap_id=" << snap_id
           << " snap_name=" << snap_name << dendl;
      continue;
    }

    const auto& snap_metadata = it->second;
    if (!has_checkpoint(snap_metadata)) {
      continue;
    }

    CheckpointInfo info = read_checkpoint_metadata(snap_id, snap_name, snap_metadata);
    // Update checkpoints that are in CREATED or FAILED status and have snap_id <= remote_highest_snap_id
    if ((info.status == CheckpointStatus::CREATED || info.status == CheckpointStatus::FAILED)
        && snap_id <= remote_highest_snap_id) {
      dout(10) << ": marking checkpoint as COMPLETE for snap_id=" << snap_id
               << " snap_name=" << snap_name << " (previous status: "
               << checkpoint_status_to_string(info.status) << ")" << dendl;

      info.status = CheckpointStatus::COMPLETE;
      info.updated_at = ceph_clock_now();
      info.error_msg.clear(); // Clear any previous error message

      r = write_checkpoint_metadata(m_cct, m_local_mount, dir_root, snap_name, snap_metadata, info);
      if (r < 0) {
        derr << ": failed to update checkpoint status for snap_id=" << snap_id
             << " snap_name=" << snap_name << " dir_root=" << dir_root
             << ": " << cpp_strerror(r) << dendl;
      } else {
        dout(10) << ": successfully marked checkpoint as COMPLETE for snap_id=" << snap_id
                 << " snap_name=" << snap_name << dendl;
        ++newly_complete;
      }
    } else if (info.status == CheckpointStatus::COMPLETE) {
      already_complete.push_back(CompleteCheckpoint{
        snap_id, snap_name, present_checkpoint_metadata_keys(snap_metadata)});
    }
  }

  prune_old_synced_checkpoints(dir_root, already_complete, newly_complete);
}

void PeerReplayer::prune_old_synced_checkpoints(
    const std::string &dir_root,
    const std::vector<CompleteCheckpoint> &already_complete,
    size_t newly_complete) {
  auto keep_count = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_checkpoint_keep_count");

  size_t total_complete = already_complete.size() + newly_complete;
  if (total_complete <= keep_count || already_complete.empty()) {
    dout(20) << ": nothing to prune, already_complete=" << already_complete.size()
             << " newly_complete=" << newly_complete
             << " keep_count=" << keep_count << dendl;
    return;
  }

  size_t to_remove = std::min(already_complete.size(),
                              total_complete - keep_count);
  dout(5) << ": pruning " << to_remove << " old COMPLETE checkpoint(s) under "
          << dir_root << " (already_complete=" << already_complete.size()
          << " newly_complete=" << newly_complete
          << " keep_count=" << keep_count << ")" << dendl;

  for (size_t i = 0; i < to_remove; ++i) {
    const auto &candidate = already_complete[i];
    auto snap_path = snapshot_path(m_cct, dir_root, candidate.snap_name);
    int r = remove_checkpoint_metadata(m_local_mount, snap_path,
                                       candidate.metadata_keys);
    if (r < 0) {
      derr << ": failed to prune checkpoint for snap_id=" << candidate.snap_id
           << " snap_name=" << candidate.snap_name << " dir_root=" << dir_root
           << ": " << cpp_strerror(r) << dendl;
      continue;
    }
    dout(10) << ": pruned COMPLETE checkpoint snap_id=" << candidate.snap_id
             << " snap_name=" << candidate.snap_name << dendl;
  }
}

void PeerReplayer::checkpoint_sync_failed(const std::string &dir_root,
                                          uint64_t snap_id,
                                          const std::string &snap_name,
                                          int err) {
  dout(10) << ": dir_root=" << dir_root << " snap_id=" << snap_id
           << " snap_name=" << snap_name << " err=" << err
           << " (" << cpp_strerror(err) << ")" << dendl;

  // Read snapshot metadata
  auto snap_path = snapshot_path(m_cct, dir_root, snap_name);
  std::map<std::string, std::string> snap_metadata;
  int r = read_snap_metadata(m_local_mount, snap_path, &snap_metadata);
  if (r < 0) {
    derr << ": failed to read snap metadata for snap_name=" << snap_name
         << " dir_root=" << dir_root << ": " << cpp_strerror(r) << dendl;
    return;
  }

  // Check if this snapshot has a checkpoint
  if (!has_checkpoint(snap_metadata)) {
    dout(10) << ": no checkpoint for snap_id=" << snap_id << dendl;
    return;
  }

  // Read checkpoint info
  CheckpointInfo info = read_checkpoint_metadata(snap_id, snap_name, snap_metadata);

  // Only update if it's in CREATED or FAILED status (to update error message)
  if (info.status != CheckpointStatus::CREATED && info.status != CheckpointStatus::FAILED) {
    dout(10) << ": checkpoint not in CREATED or FAILED status, current status="
             << checkpoint_status_to_string(info.status) << dendl;
    return;
  }

  // Update status to FAILED with sync error message
  info.status = CheckpointStatus::FAILED;
  info.updated_at = ceph_clock_now();
  info.error_msg = string("snapshot synchronization failed: ") + cpp_strerror(err);

  r = write_checkpoint_metadata(m_cct, m_local_mount, dir_root, snap_name, snap_metadata, info);
  if (r < 0) {
    derr << ": failed to mark checkpoint failed for snap_id=" << snap_id
         << " snap_name=" << snap_name << " dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }

  dout(10) << ": marked checkpoint failed for snap_id=" << snap_id
           << " snap_name=" << snap_name << dendl;
}

int PeerReplayer::propagate_snap_deletes(const std::string &dir_root,
                                         const std::set<std::string> &snaps) {
  dout(5) << ": dir_root=" << dir_root << ", deleted snapshots=" << snaps << dendl;

  for (auto &snap : snaps) {
    dout(20) << ": deleting dir_root=" << dir_root << ", snapshot=" << snap
             << dendl;
    int r = ceph_rmsnap(m_remote_mount, dir_root.c_str(), snap.c_str());
    if (r < 0) {
      derr << ": failed to delete remote snap dir_root=" << dir_root
           << ", snapshot=" << snaps << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    inc_deleted_snap(dir_root);
    persist_dir_sync_stat(dir_root);
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snaps_deleted);
    }
  }

  return 0;
}

int PeerReplayer::propagate_snap_renames(
    const std::string &dir_root,
    const std::set<std::pair<std::string,std::string>> &snaps) {
  dout(10) << ": dir_root=" << dir_root << ", renamed snapshots=" << snaps << dendl;

  for (auto &snapp : snaps) {
    auto from = snapshot_path(m_cct, dir_root, snapp.first);
    auto to = snapshot_path(m_cct, dir_root, snapp.second);
    dout(20) << ": renaming dir_root=" << dir_root << ", snapshot from="
             << from << ", to=" << to << dendl;
    int r = ceph_rename(m_remote_mount, from.c_str(), to.c_str());
    if (r < 0) {
      derr << ": failed to rename remote snap dir_root=" << dir_root
           << ", snapshot from =" << from << ", to=" << to << ": "
           << cpp_strerror(r) << dendl;
      return r;
    }
    inc_renamed_snap(dir_root);
    persist_dir_sync_stat(dir_root);
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snaps_renamed);
    }
  }

  return 0;
}

int PeerReplayer::SyncMechanism::remote_mkdir(const std::string &epath, const struct ceph_statx &stx) {
  dout(10) << ": remote epath=" << epath << dendl;

  int r = ceph_mkdirat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), stx.stx_mode & ~S_IFDIR);
  if (r < 0 && r != -EEXIST) {
    derr << ": failed to create remote directory=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  r = ceph_chownat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), stx.stx_uid, stx.stx_gid,
                   AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to chown remote directory=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  r = ceph_chmodat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), stx.stx_mode & ~S_IFMT,
                   AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to chmod remote directory=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  struct timespec times[] = {{stx.stx_atime.tv_sec, stx.stx_atime.tv_nsec},
                             {stx.stx_mtime.tv_sec, stx.stx_mtime.tv_nsec}};
  r = ceph_utimensat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), times, AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to change [am]time on remote directory=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

#define NR_IOVECS 8 // # iovecs
#define IOVEC_SIZE (8 * 1024 * 1024) // buffer size for each iovec
int PeerReplayer::copy_to_remote(const std::string &dir_root,  const std::string &epath,
                                 const struct ceph_statx &stx, const FHandles &fh,
                                 uint64_t num_blocks, struct cblock *b) {
  dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << ", num_blocks="
           << num_blocks << dendl;
  int l_fd;
  int r_fd;
  void *ptr;
  struct iovec iov[NR_IOVECS];

  uint64_t bytes_read = 0;
  uint64_t bytes_written = 0;
  sec_duration read_time{0};
  sec_duration write_time{0};
  uint64_t discovered_delta = 0;

  inc_files_started(dir_root);
  int r = ceph_openat(m_local_mount, fh.c_fd, epath.c_str(), O_RDONLY | O_NOFOLLOW, 0);
  if (r < 0) {
    derr << ": failed to open local file path=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  l_fd = r;
  r = ceph_openat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(),
                  O_CREAT | O_WRONLY | O_NOFOLLOW, stx.stx_mode);
  if (r < 0) {
    derr << ": failed to create remote file path=" << epath << ": "
         << cpp_strerror(r) << dendl;
    goto close_local_fd;
  }

  r_fd = r;
  ptr = malloc(NR_IOVECS * IOVEC_SIZE);
  if (!ptr) {
    r = -ENOMEM;
    derr << ": failed to allocate memory" << dendl;
    goto close_remote_fd;
  }

  while (num_blocks > 0) {
    auto offset = b->offset;
    auto len = b->len;
    discovered_delta += b->len;
    inc_delta_bytes(dir_root, discovered_delta);

    dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << ", block: ["
             << offset << "~" << len << "]" << dendl;

    auto end_offset = offset + len;
    dout(20) << ": start offset=" << offset << ", end offset=" << end_offset
             << dendl;
    while (offset < end_offset) {
      if (should_backoff(dir_root, &r)) {
        dout(0) << ": backing off r=" << r << dendl;
        break;
      }

      auto cut_off = len;
      if (cut_off > NR_IOVECS*IOVEC_SIZE) {
        cut_off = NR_IOVECS*IOVEC_SIZE;
      }

      int num_buffers = cut_off / IOVEC_SIZE;
      if (cut_off % IOVEC_SIZE) {
        ++num_buffers;
      }

      dout(20) << ": num_buffers=" << num_buffers << dendl;
      for (int i = 0; i < num_buffers; ++i) {
        iov[i].iov_base = (char *)ptr + IOVEC_SIZE*i;
        if (cut_off < IOVEC_SIZE) {
          ceph_assert(i+1 == num_buffers);
          iov[i].iov_len = cut_off;
        } else {
          iov[i].iov_len = IOVEC_SIZE;
          cut_off -= IOVEC_SIZE;
        }
      }

      auto rs = clock::now();
      r = ceph_preadv(m_local_mount, l_fd, iov, num_buffers, offset);
      auto re = clock::now();
      read_time += sec_duration(re - rs);
      if (r < 0) {
        derr << ": failed to read local file path=" << epath << ": "
             << cpp_strerror(r) << dendl;
        break;
      }
      bytes_read += r;
      dout(10) << ": read: " << r << " bytes" << dendl;
      if (r == 0) {
        break;
      }

      int iovs = (int)(r / IOVEC_SIZE);
      int t = r % IOVEC_SIZE;
      if (t) {
        iov[iovs].iov_len = t;
        ++iovs;
      }

      dout(10) << ": writing to offset: " << offset << dendl;
      auto ws = clock::now();
      r = ceph_pwritev(m_remote_mount, r_fd, iov, iovs, offset);
      auto we = clock::now();
      write_time += sec_duration(we - ws);
      if (r < 0) {
        derr << ": failed to write remote file path=" << epath << ": "
             << cpp_strerror(r) << dendl;
        break;
      }
      bytes_written += r;
      inc_actual_sync_bytes(dir_root, r);

      offset += r;
    }

    --num_blocks;
    ++b;
  }

  //io accounting for metrics
  add_io(dir_root, bytes_read, bytes_written, read_time.count(), write_time.count());

  if (num_blocks == 0 && r >= 0) { // handle blocklist case
    dout(20) << ": truncating epath=" << epath << " to " << stx.stx_size << " bytes"
             << dendl;
    r = ceph_ftruncate(m_remote_mount, r_fd, stx.stx_size);
    if (r < 0) {
      derr << ": failed to truncate remote file path=" << epath << ": "
           << cpp_strerror(r) << dendl;
      goto freeptr;
    }
  }

freeptr:
  free(ptr);

close_remote_fd:
  if (ceph_close(m_remote_mount, r_fd) < 0) {
    derr << ": failed to close remote fd path=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return -EINVAL;
  }

close_local_fd:
  if (ceph_close(m_local_mount, l_fd) < 0) {
    derr << ": failed to close local fd path=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return -EINVAL;
  }

  dout(20) << ": dir_root=" << dir_root << ", epath=" << epath << " error=" << r << " synced" << dendl;

  return r == 0 ? 0 : r;
}

int PeerReplayer::remote_file_op(std::shared_ptr<SyncMechanism>& syncm, const std::string &dir_root,
                                 const std::string &epath, const struct ceph_statx &stx,
                                 bool sync_check, const FHandles &fh, bool need_data_sync, bool need_attr_sync) {
  dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << ", need_data_sync=" << need_data_sync
           << ", need_attr_sync=" << need_attr_sync << dendl;

  int r;
  if (need_data_sync) {
    if (S_ISREG(stx.stx_mode)) {
      r = syncm->get_changed_blocks(epath, stx, sync_check,
                                    [this, &dir_root, &epath, &stx, &fh](uint64_t num_blocks, struct cblock *b) {
                                      int ret = copy_to_remote(dir_root, epath, stx, fh, num_blocks, b);
                                      if (ret < 0) {
                                        derr << ": failed to copy path=" << epath << ": " << ret << dendl;
                                      }
                                      return ret;
                                    });
      if (r < 0) {
        return r;
      }
      if (m_perf_counters) {
        m_perf_counters->inc(l_cephfs_mirror_peer_replayer_sync_bytes, stx.stx_size);
      }
      inc_sync_bytes(dir_root, stx.stx_size);
    } else if (S_ISLNK(stx.stx_mode)) {
      // free the remote link before relinking
      r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), 0);
      if (r < 0 && r != -ENOENT) {
        derr << ": failed to remove remote symlink=" << epath << dendl;
        return r;
      }
      char *target = (char *)alloca(stx.stx_size+1);
      r = ceph_readlinkat(m_local_mount, fh.c_fd, epath.c_str(), target, stx.stx_size);
      if (r < 0) {
        derr << ": failed to readlink local path=" << epath << ": " << cpp_strerror(r)
             << dendl;
        return r;
      }

      target[stx.stx_size] = '\0';
      r = ceph_symlinkat(m_remote_mount, target, fh.r_fd_dir_root, epath.c_str());
      if (r < 0 && r != EEXIST) {
        derr << ": failed to symlink remote path=" << epath << " to target=" << target
             << ": " << cpp_strerror(r) << dendl;
        return r;
      }
    } else {
      dout(5) << ": skipping entry=" << epath << ": unsupported mode=" << stx.stx_mode
              << dendl;
      return 0;
    }
  }

  if (need_attr_sync) {
    r = ceph_chownat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), stx.stx_uid, stx.stx_gid,
                     AT_SYMLINK_NOFOLLOW);
    if (r < 0) {
      derr << ": failed to chown remote directory=" << epath << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }

    r = ceph_chmodat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), stx.stx_mode & ~S_IFMT,
                     AT_SYMLINK_NOFOLLOW);
    if (r < 0) {
      derr << ": failed to chmod remote directory=" << epath << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }

    struct timespec times[] = {{stx.stx_atime.tv_sec, stx.stx_atime.tv_nsec},
                               {stx.stx_mtime.tv_sec, stx.stx_mtime.tv_nsec}};
    r = ceph_utimensat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), times, AT_SYMLINK_NOFOLLOW);
    if (r < 0) {
      derr << ": failed to change [am]time on remote directory=" << epath << ": "
           << cpp_strerror(r) << dendl;
      return r;
    }
  }

  inc_sync_files(dir_root);
  return 0;
}

int PeerReplayer::cleanup_remote_dir(const std::string &dir_root,
                                     const std::string &epath, const FHandles &fh) {
  dout(20) << ": dir_root=" << dir_root << ", epath=" << epath
           << dendl;

  struct ceph_statx tstx;
  int r = ceph_statxat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), &tstx,
                       CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                       CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                       AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to stat remote directory=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  ceph_dir_result *tdirp;
  r = opendirat(m_remote_mount, fh.r_fd_dir_root, epath, AT_SYMLINK_NOFOLLOW,
                &tdirp);
  if (r < 0) {
    derr << ": failed to open remote directory=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  std::stack<SyncEntry> rm_stack;
  rm_stack.emplace(SyncEntry(epath, tdirp, tstx));
  while (!rm_stack.empty()) {
    if (should_backoff(dir_root, &r)) {
      dout(0) << ": backing off r=" << r << dendl;
      break;
    }

    dout(20) << ": " << rm_stack.size() << " entries in stack" << dendl;
    std::string e_name;
    auto &entry = rm_stack.top();
    dout(20) << ": top of stack path=" << entry.epath << dendl;
    if (entry.is_directory()) {
      struct ceph_statx stx;
      struct dirent de;
      while (true) {
        r = ceph_readdirplus_r(m_remote_mount, entry.dirp, &de, &stx,
                               CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW, NULL);
        if (r < 0) {
          derr << ": failed to read remote directory=" << entry.epath << dendl;
          break;
        }
        if (r == 0) {
          break;
        }

        auto d_name = std::string(de.d_name);
        if (d_name != "." && d_name != "..") {
          e_name = d_name;
          break;
        }
      }

      if (r == 0) {
        r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, entry.epath.c_str(), AT_REMOVEDIR);
        if (r < 0) {
          derr << ": failed to remove remote directory=" << entry.epath << ": "
               << cpp_strerror(r) << dendl;
          break;
        }

        dout(10) << ": done for remote directory=" << entry.epath << dendl;
        if (ceph_closedir(m_remote_mount, entry.dirp) < 0) {
          derr << ": failed to close remote directory=" << entry.epath << dendl;
        }
        rm_stack.pop();
        continue;
      }
      if (r < 0) {
        break;
      }

      auto epath = entry_path(entry.epath, e_name);
      if (S_ISDIR(stx.stx_mode)) {
        ceph_dir_result *dirp;
        r = opendirat(m_remote_mount, fh.r_fd_dir_root, epath, AT_SYMLINK_NOFOLLOW,
                      &dirp);
        if (r < 0) {
          derr << ": failed to open remote directory=" << epath << ": "
               << cpp_strerror(r) << dendl;
          break;
        }
        rm_stack.emplace(SyncEntry(epath, dirp, stx));
      } else {
        rm_stack.emplace(SyncEntry(epath, stx));
      }
    } else {
      r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, entry.epath.c_str(), 0);
      if (r < 0) {
        derr << ": failed to remove remote directory=" << entry.epath << ": "
             << cpp_strerror(r) << dendl;
        break;
      }
      dout(10) << ": done for remote file=" << entry.epath << dendl;
      rm_stack.pop();
    }
  }

  while (!rm_stack.empty()) {
    auto &entry = rm_stack.top();
    if (entry.is_directory()) {
      dout(20) << ": closing remote directory=" << entry.epath << dendl;
      if (ceph_closedir(m_remote_mount, entry.dirp) < 0) {
        derr << ": failed to close remote directory=" << entry.epath << dendl;
      }
    }

    rm_stack.pop();
  }

  return r;
}

int PeerReplayer::should_sync_entry(const std::string &epath, const struct ceph_statx &cstx,
                                    const FHandles &fh, bool *need_data_sync, bool *need_attr_sync) {
  dout(10) << ": epath=" << epath << dendl;

  *need_data_sync = false;
  *need_attr_sync = false;
  struct ceph_statx pstx;
  int r = ceph_statxat(fh.p_mnt, fh.p_fd, epath.c_str(), &pstx,
                       CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                       CEPH_STATX_SIZE | CEPH_STATX_CTIME | CEPH_STATX_MTIME,
                       AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
  if (r < 0 && r != -ENOENT && r != -ENOTDIR) {
    derr << ": failed to stat prev entry= " << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  if (r < 0) {
    // inode does not exist in prev snapshot or file type has changed
    // (file was S_IFREG earlier, S_IFDIR now).
    dout(5) << ": entry=" << epath << ", r=" << r << dendl;
    *need_data_sync = true;
    *need_attr_sync = true;
    return 0;
  }

  dout(10) << ": local cur statx: mode=" << cstx.stx_mode << ", uid=" << cstx.stx_uid
           << ", gid=" << cstx.stx_gid << ", size=" << cstx.stx_size << ", ctime="
           << cstx.stx_ctime << ", mtime=" << cstx.stx_mtime << dendl;
  dout(10) << ": local prev statx: mode=" << pstx.stx_mode << ", uid=" << pstx.stx_uid
           << ", gid=" << pstx.stx_gid << ", size=" << pstx.stx_size << ", ctime="
           << pstx.stx_ctime << ", mtime=" << pstx.stx_mtime << dendl;
  if ((cstx.stx_mode & S_IFMT) != (pstx.stx_mode & S_IFMT)) {
    dout(5) << ": entry=" << epath << " has mode mismatch" << dendl;
    *need_data_sync = true;
    *need_attr_sync = true;
  } else {
    *need_data_sync = (cstx.stx_size != pstx.stx_size) || (cstx.stx_mtime != pstx.stx_mtime);
    *need_attr_sync = (cstx.stx_ctime != pstx.stx_ctime);
  }

  return 0;
}

int PeerReplayer::propagate_deleted_entries(const std::string &dir_root,
                                            const std::string &epath, const FHandles &fh) {
  dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << dendl;

  ceph_dir_result *dirp;
  int r = opendirat(fh.p_mnt, fh.p_fd, epath, AT_SYMLINK_NOFOLLOW, &dirp);
  if (r < 0) {
    if (r == -ELOOP) {
      dout(5) << ": epath=" << epath << " is a symbolic link -- mode sync"
              << " done when traversing parent" << dendl;
      return 0;
    }
    if (r == -ENOTDIR) {
      dout(5) << ": epath=" << epath << " is not a directory -- mode sync"
              << " done when traversing parent" << dendl;
      return 0;
    }
    if (r == -ENOENT) {
      dout(5) << ": epath=" << epath << " missing in previous-snap/remote dir-root"
              << dendl;
    }
    return r;
  }

  struct dirent *dire = (struct dirent *)alloca(512 * sizeof(struct dirent));
  while (true) {
    if (should_backoff(dir_root, &r)) {
      dout(0) << ": backing off r=" << r << dendl;
      break;
    }

    int len = ceph_getdents(fh.p_mnt, dirp, (char *)dire, 512);
    if (len < 0) {
      derr << ": failed to read directory entries: " << cpp_strerror(len) << dendl;
      r = len;
      // flip errno to signal that we got an err (possible the
      // snapshot getting deleted in midst).
      if (r == -ENOENT) {
        r = -EINVAL;
      }
      break;
    }
    if (len == 0) {
      dout(10) << ": reached EOD" << dendl;
      break;
    }
    int nr = len / sizeof(struct dirent);
    for (int i = 0; i < nr; ++i) {
      if (should_backoff(dir_root, &r)) {
        dout(0) << ": backing off r=" << r << dendl;
        break;
      }
      std::string d_name = std::string(dire[i].d_name);
      if (d_name == "." || d_name == "..") {
        continue;
      }

      struct ceph_statx pstx;
      auto dpath = entry_path(epath, d_name);
      r = ceph_statxat(fh.p_mnt, fh.p_fd, dpath.c_str(), &pstx,
                       CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
      if (r < 0) {
        derr << ": failed to stat (prev) directory=" << dpath << ": "
             << cpp_strerror(r) << dendl;
        // flip errno to signal that we got an err (possible the
        // snapshot getting deleted in midst).
        if (r == -ENOENT) {
          r = -EINVAL;
        }
        return r;
      }

      struct ceph_statx cstx;
      r = ceph_statxat(m_local_mount, fh.c_fd, dpath.c_str(), &cstx,
                       CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
      if (r < 0 && r != -ENOENT) {
        derr << ": failed to stat local (cur) directory=" << dpath << ": "
             << cpp_strerror(r) << dendl;
        return r;
      }

      bool purge_remote = true;
      if (r == 0) {
        // directory entry present in both snapshots -- check inode
        // type
        if ((pstx.stx_mode & S_IFMT) == (cstx.stx_mode & S_IFMT)) {
          dout(5) << ": mode matches for entry=" << d_name << dendl;
          purge_remote = false;
        } else {
          dout(5) << ": mode mismatch for entry=" << d_name << dendl;
        }
      } else {
        dout(5) << ": entry=" << d_name << " missing in current snapshot" << dendl;
      }

      if (purge_remote) {
        dout(5) << ": purging remote entry=" << dpath << dendl;
        if (S_ISDIR(pstx.stx_mode)) {
          r = cleanup_remote_dir(dir_root, dpath, fh);
        } else {
          r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, dpath.c_str(), 0);
        }

        if (r < 0 && r != -ENOENT) {
          derr << ": failed to cleanup remote entry=" << d_name << ": "
               << cpp_strerror(r) << dendl;
          return r;
        }
      }
    }
  }

  ceph_closedir(fh.p_mnt, dirp);
  return r;
}

int PeerReplayer::open_dir(MountRef mnt, const std::string &dir_path,
                           boost::optional<uint64_t> snap_id) {
  dout(20) << ": dir_path=" << dir_path << dendl;
  if (snap_id) {
    dout(20) << ": expected snapshot id=" << *snap_id << dendl;
  }

  int fd = ceph_open(mnt, dir_path.c_str(), O_DIRECTORY | O_RDONLY, 0);
  if (fd < 0) {
    derr << ": cannot open dir_path=" << dir_path << ": " << cpp_strerror(fd)
         << dendl;
    return fd;
  }

  if (!snap_id) {
    return fd;
  }

  snap_info info;
  int r = ceph_get_snap_info(mnt, dir_path.c_str(), &info);
  if (r < 0) {
    derr << ": failed to fetch snap_info for path=" << dir_path
         << ": " << cpp_strerror(r) << dendl;
    ceph_close(mnt, fd);
    return r;
  }

  if (info.id != *snap_id) {
    dout(5) << ": got mismatching snapshot id for path=" << dir_path << " (" << info.id
            << " vs " << *snap_id << ") -- possible recreate" << dendl;
    ceph_close(mnt, fd);
    return -EINVAL;
  }

  return fd;
}

int PeerReplayer::pre_sync_check_and_open_handles(
    const std::string &dir_root,
    const Snapshot &current, boost::optional<Snapshot> prev,
    FHandles *fh) {
  dout(20) << ": dir_root=" << dir_root << ", current=" << current << dendl;
  if (prev) {
    dout(20) << ": prev=" << prev << dendl;
  }

  auto cur_snap_path = snapshot_path(m_cct, dir_root, current.first);
  auto fd = open_dir(m_local_mount, cur_snap_path, current.second);
  if (fd < 0) {
    return fd;
  }

  // current snapshot file descriptor
  fh->c_fd = fd;

  MountRef mnt;
  if (prev) {
    mnt = m_local_mount;
    auto prev_snap_path = snapshot_path(m_cct, dir_root, (*prev).first);
    fd = open_dir(mnt, prev_snap_path, (*prev).second);
  } else {
    mnt = m_remote_mount;
    fd = open_dir(mnt, dir_root, boost::none);
  }

  if (fd < 0) {
    if (!prev || fd != -ENOENT) {
      ceph_close(m_local_mount, fh->c_fd);
      return fd;
    }

    // ENOENT of previous snap
    dout(5) << ": previous snapshot=" << *prev << " missing" << dendl;
    mnt = m_remote_mount;
    fd = open_dir(mnt, dir_root, boost::none);
    if (fd < 0) {
      ceph_close(m_local_mount, fh->c_fd);
      return fd;
    }
  }

  // "previous" snapshot or dir_root file descriptor
  fh->p_fd = fd;
  fh->p_mnt = mnt;

  {
    std::scoped_lock locker(m_lock);
    auto it = m_registered.find(dir_root);
    ceph_assert(it != m_registered.end());
    fh->r_fd_dir_root = it->second.fd;
  }

  dout(5) << ": using " << ((fh->p_mnt == m_local_mount) ? "local (previous) snapshot" : "remote dir_root")
          << " for incremental transfer" << dendl;
  return 0;
}

// sync the mode of the remote dir_root with that of the local dir_root
int PeerReplayer::sync_perms(const std::string& path) {
  int r = 0;
  struct ceph_statx tstx;

  r = ceph_statx(m_local_mount, path.c_str(), &tstx, CEPH_STATX_MODE,
		 AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to fetch stat for local path=" << path << ": "
	 << cpp_strerror(r) << dendl;
    return r;
  }
  r = ceph_chmod(m_remote_mount, path.c_str(), tstx.stx_mode);
  if (r < 0) {
    derr << ": failed to set mode for remote path=" << path << ": "
	 << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

PeerReplayer::SyncMechanism::SyncMechanism(PeerReplayer& peer_replayer, SyncScheduler *scheduler,
                                           std::string_view dir_root,
                                           MountRef local, MountRef remote, FHandles *fh,
                                           const Peer &peer, const Snapshot &current,
                                           boost::optional<Snapshot> prev)
    : m_peer_replayer(peer_replayer),
      m_sched(scheduler),
      m_dir_root(dir_root),
      m_local(local),
      m_remote(remote),
      m_fh(fh),
      m_peer(peer),
      m_current(current),
      m_prev(prev),
      sdq_lock(ceph::make_mutex("cephfs::mirror::PeerReplayer::SyncMechanism" + stringify(peer.uuid))) {
  }

PeerReplayer::SyncMechanism::~SyncMechanism() {
}

void PeerReplayer::SyncMechanism::push_dataq_entry(SyncEntry e) {
  dout(10) << ": snapshot data replayer dataq pushed" << " syncm=" << this
	   << " epath=" << e.epath << dendl;
  const uint64_t entry_bytes = e.stx.stx_size;
  std::unique_lock lock(sdq_lock);
  if (!m_first_dataq_push_time) {
    m_first_dataq_push_time = clock::now();
    m_peer_replayer.set_datasync_queue_wait_start_time(std::string(m_dir_root),
                                                       *m_first_dataq_push_time);
  }
  m_sync_dataq.push(std::move(e));
  sdq_cv.notify_all();
  lock.unlock();
  m_peer_replayer.inc_total_bytes_files(std::string(m_dir_root), entry_bytes);
}

bool PeerReplayer::SyncMechanism::pop_dataq_entry(SyncEntry &out_entry) {
  std::unique_lock smq_lock(m_sched->get_smq_lock());
  std::unique_lock lock(sdq_lock);
  dout(20) << ": snapshot data replayer waiting on m_sync_dataq, syncm=" << this << dendl;
  while (true) {
    bool ready = sdq_cv.wait_for(lock, 2s, [this] {
      return m_peer_replayer.is_stopping() ||
             !m_sync_dataq.empty() ||
             m_crawl_finished ||
             m_datasync_error ||
             m_crawl_error;
    });

    // check for shutdown/blocklist/cancel
    int r = 0;
    if (m_peer_replayer.should_backoff(m_dir_root, &r)) {
      dout(0) << ": backing off, shutdown/blocklist/cancel  r=" << r << dendl;
      if (r == -ECANCELED) {
        set_datasync_error_unlocked(r);
        dout(5) << ": snapshot data replayer, mirroring cancelled for syncm=" << this << dendl;
      } else { //shutdown/blocklist
        m_sched->mark_all_syncms_to_backoff_unlocked(r);
      }
      return false;
    }
    // predicate true
    if (ready)
      break;
    // otherwise timeout occured, nothing to do - loop again
  }
  dout(20) << ": snapshot data replayer woke up to process m_syncm_dataq, syncm=" << this
           << " crawl_finished=" << m_crawl_finished << dendl;
  if (m_datasync_error || m_crawl_error) {
     dout(20) << ": snapshot data replayer, datasync_error="<< m_datasync_error
              << " crawl_error=" << m_crawl_error << " syncm=" << this << dendl;
     return false;
  }
  if (m_sync_dataq.empty() && m_crawl_finished) {
    dout(20) << ": snapshot data replayer - finished processing syncm=" << this
             << " Proceed with next syncm job " << dendl;
    return false; // no more work
  }

  if (!m_datasync_queue_wait_reported && m_first_dataq_push_time) {
    sec_duration dq_wait{0};
    dq_wait = sec_duration(clock::now() - *m_first_dataq_push_time);
    m_peer_replayer.set_datasync_queue_wait_duration(std::string(m_dir_root), dq_wait.count());
    m_datasync_queue_wait_reported = true;
  }
  out_entry = std::move(m_sync_dataq.front());
  m_sync_dataq.pop();
  dout(10) << ": snapshot data replayer dataq popped" << " syncm=" << this
	   << " epath=" << out_entry.epath << dendl;
  return true;
}

bool PeerReplayer::SyncMechanism::has_pending_work() const {
  std::unique_lock lock(sdq_lock);
  const bool job_done =
    m_sync_dataq.empty() && m_crawl_finished;

  /* On crawl error or crawl finished (job_don), return true even if the queue is empty to
   *   - Dequeue the syncm object
   *   - Notify the crawler as it waits after the error for pending jobs to finish.
   */
  if (m_crawl_error || job_done) {
    // If m_in_flight > 0, those threads will take care of dequeue/notify, you just consume next job
    if (m_in_flight > 0)
      return false;
    else
      return true;
  }

  // No more work if datasync failed. Since datasync error is set by datasync thread, dequeue
  // and notify will be taken care by it.
  if (m_datasync_error)
    return false;

  /* Distribute threads fairly if enabled. A dedicated scheduler's threads are
   * private to this directory, so there is no one to be fair to.
   */
  if (!m_sched->is_dedicated() && m_peer_replayer.get_distribute_datasync_threads()) {
    int total_threads = m_sched->get_num_datasync_threads();
    int snapshots_queued = m_sched->get_num_queued_snapshots_unlocked();
    //Cieling division to avoid unused remainder threads and zero allocation
    int fair_share = (total_threads + snapshots_queued - 1) / snapshots_queued;
    if (m_in_flight >= fair_share)
      return false;
  }
  return true;
}

void PeerReplayer::SyncMechanism::mark_crawl_finished(int ret, double crawl_duration_secs) {
  {
    std::unique_lock lock(sdq_lock);
    m_crawl_finished = true;
    if (ret < 0)
      m_crawl_error = true;
    sdq_cv.notify_all();
  }
  // for crawl-state metrics
  m_peer_replayer.set_crawl_finished(m_dir_root, true, crawl_duration_secs);
}

// Returns false if there is any error during data sync
bool PeerReplayer::SyncMechanism::wait_for_sync() {
  std::unique_lock lock(sdq_lock);
  dout(20) << ": Waiting for data sync to be done to take snapshot - dir_root=" << m_dir_root
           << " current=" << m_current << " prev=" << (m_prev ? stringify(m_prev) : "")
	   << " syncm=" << this << dendl;
  sdq_cv.wait(lock, [this]{return m_sync_done || m_datasync_error;});
  dout(20) << ": Woke up to take snapshot - dir_root=" << m_dir_root
           << " current=" << m_current << " prev=" << (m_prev ? stringify(m_prev) : "")
	   << " syncm=" << this << dendl;
  m_sync_done = false;
  return m_datasync_error;
}

int PeerReplayer::SyncMechanism::get_changed_blocks(const std::string &epath,
                                                    const struct ceph_statx &stx, bool sync_check,
                                                    const std::function<int (uint64_t, struct cblock *)> &callback) {
  dout(20) << ": epath=" << epath << dendl;

  struct cblock b;
  // extent covers the whole file
  b.offset = 0;
  b.len = stx.stx_size;

  struct ceph_file_blockdiff_changedblocks block;
  block.num_blocks = 1;
  block.b = &b;

  return callback(block.num_blocks, block.b);
}

PeerReplayer::SnapDiffSync::SnapDiffSync(PeerReplayer& peer_replayer, SyncScheduler *scheduler,
                                         std::string_view dir_root,
                                         MountRef local, MountRef remote, FHandles *fh,
                                         const Peer &peer, const Snapshot &current,
                                         boost::optional<Snapshot> prev)
  : SyncMechanism(peer_replayer, scheduler, dir_root, local, remote, fh, peer, current, prev) {
}

PeerReplayer::SnapDiffSync::~SnapDiffSync() {
}

int PeerReplayer::SnapDiffSync::init_sync() {
  struct ceph_statx tstx;
  int r = ceph_fstatx(m_local, m_fh->c_fd, &tstx,
                      CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                      CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                      AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to stat snap=" << m_current.first << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  dout(20) << ": open_snapdiff for dir_root=" << m_dir_root << ", path=., prev="
           << (*m_prev).first << ", current=" << m_current.first << dendl;

  ceph_snapdiff_info info;
  r = ceph_open_snapdiff(m_local, m_dir_root.c_str(), ".",
                         stringify((*m_prev).first).c_str(), stringify(m_current.first).c_str(), &info);
  if (r != 0) {
    derr << ": failed to open snapdiff for " << m_dir_root << ": r=" << r << dendl;
    return r;
  }

  m_sync_stack.emplace(SyncEntry(".", info, tstx));
  return 0;
}

int PeerReplayer::SnapDiffSync::init_directory(const std::string &epath,
                                               const struct ceph_statx &stx, bool pic, SyncEntry *se) {
  dout(20) << ": epath=" << epath << dendl;

  int r;
  if (pic) {
    dout(20) << ": non snapdiff dir_root=" << m_dir_root << ", path=" << epath << dendl;

    ceph_dir_result *dirp;
    r = opendirat(m_local, m_fh->c_fd, epath, AT_SYMLINK_NOFOLLOW, &dirp);
    if (r < 0) {
      derr << ": failed to open local directory=" << epath << ": " << r << dendl;
      return r;
    }

    *se = SyncEntry(epath, dirp, stx);
  } else {
    dout(20) << ": open_snapdiff for dir_root=" << m_dir_root << ", path=" << epath
             << ", prev=" << (*m_prev).first << ", current=" << m_current.first << dendl;

    ceph_snapdiff_info info;
    r = ceph_open_snapdiff(m_local, m_dir_root.c_str(), epath.c_str(),
                           stringify((*m_prev).first).c_str(), stringify(m_current.first).c_str(), &info);
    if (r != 0) {
      derr << ": failed to open snapdiff for " << m_dir_root << ", r=" << r << dendl;
      return r;
    }

    *se = SyncEntry(epath, info, stx);
  }

  return 0;
}

int PeerReplayer::SnapDiffSync::next_entry(SyncEntry &entry, std::string *e_name,
                                           snapid_t *snapid) {
  int r;
  if (!entry.sync_is_snapdiff()) {
    dout(20) << ": not snapdiff" << dendl;
    struct dirent de;
    r = ceph_readdirplus_r(m_local, entry.dirp, &de, NULL, 0,
                           AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW, NULL);
    if (r < 0) {
      derr << ": failed to read directory=" << entry.epath << ", r=" << r << dendl;
      return r;
    }

    if (r == 0) {
      return 0;
    }

    *e_name = de.d_name;
    *snapid = m_current.second;
  } else {
    dout(20) << ": is snapdiff" << dendl;
    ceph_snapdiff_entry_t sd_entry;
    r = ceph_readdir_snapdiff(&(entry.info), &sd_entry);
    if (r < 0) {
      derr << ": failed to read directory=" << entry.epath << ", r=" << r << dendl;
      return r;
    }

    if (r == 0) {
      return 0;
    }

    *e_name = sd_entry.dir_entry.d_name;
    *snapid = sd_entry.snapid;
  }

  return 1;
}

void PeerReplayer::SnapDiffSync::fini_directory(SyncEntry &entry) {
  if (!entry.sync_is_snapdiff()) {
    if (ceph_closedir(m_local, entry.dirp) < 0) {
      derr << ": failed to close local directory=" << entry.epath << dendl;
    }
  } else {
    if (ceph_close_snapdiff(&(entry.info)) < 0) {
      derr << ": failed to close snapdiff for " << entry.epath << dendl;
    }
  }
}

int PeerReplayer::SnapDiffSync::get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                                          const std::function<int (const std::string&)> &dirsync_func,
                                          const std::function<int (const std::string &)> &purge_func) {
  dout(20) << ": sync stack size=" << m_sync_stack.size() << dendl;

  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    dout(20) << ": top of stack path=" << entry.epath << dendl;
    ceph_assert(entry.is_directory());

    int r;
    snapid_t snapid;
    std::string e_name;
    while (true) {
      e_name.clear();
      r = next_entry(entry, &e_name, &snapid);
      if (r < 0 || r == 0) {
        break;
      }

      dout(20) << ": entry=" << e_name << ", snapid=" << snapid << dendl;
      if (e_name != "." && e_name != "..") {
        auto _epath = entry_path(entry.epath, e_name);
        dout(20) << ": epath=" << _epath << dendl;
        if (snapid == (*m_prev).second) {
          dout(20) << ": epath=" << _epath << " is deleted in current snapshot " << dendl;
          // do not depend on d_type reported in struct dirent as the
          // delete and create could have been processed and a restart
          // of an interrupted sync would use the incorrect unlink API.
          // N.B.: snapdiff returns the deleted entry before the newly
          // created one.
          struct ceph_statx pstx;
          r = ceph_statxat(m_remote, m_fh->r_fd_dir_root, _epath.c_str(), &pstx,
                           CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
          if (r < 0 && r != -ENOENT) {
            derr << ": failed to stat remote entry=" << _epath << ", r=" << r << dendl;
            return r;
          }
          if (r == 0) {
            if (!S_ISDIR(pstx.stx_mode)) {
              r = ceph_unlinkat(m_remote, m_fh->r_fd_dir_root, _epath.c_str(), 0);
            } else {
              r = purge_func(_epath);
            }

            if (r < 0) {
              derr << ": failed to propagate missing dirs r=" << r << dendl;
              return r;
            }
          }

          m_deleted[entry.epath].emplace(e_name);
          r = 1; //Continue with the outer loop
          break;
        }

        struct ceph_statx estx;
        r = ceph_statxat(m_local, m_fh->c_fd, _epath.c_str(), &estx,
                         CEPH_STATX_INO |
                         CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                         CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                         AT_SYMLINK_NOFOLLOW);
        if (r < 0) {
          derr << ": failed to stat epath=" << epath << ", r=" << r << dendl;
          return r;
        }

        bool pic = entry.is_purged_or_itype_changed() || m_deleted[entry.epath].contains(e_name);
        if (S_ISDIR(estx.stx_mode)) {
          bool purge_remote = false;
          if (!pic) {
            struct ceph_statx prev_stx;
            r = ceph_statxat(m_fh->p_mnt, m_fh->p_fd, _epath.c_str(), &prev_stx,
                             CEPH_STATX_INO | CEPH_STATX_MODE,
                             AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
            if (r == -ENOENT) {
              dout(10) << ": directory=" << _epath
                       << " is absent from the previous snapshot; using full traversal"
                       << dendl;
              pic = true;
            } else if (r < 0) {
              derr << ": failed to stat previous directory=" << _epath
                   << ", r=" << r << dendl;
              return r;
            } else if (!S_ISDIR(prev_stx.stx_mode)) {
              // Same-name type changes should normally have been recorded in
              // m_deleted. Keep this defensive check before trusting snapdiff.
              pic = true;
              purge_remote = true;
            } else if (prev_stx.stx_ino != estx.stx_ino) {
              dout(10) << ": directory=" << _epath
                       << " changed inode between snapshots ("
                       << prev_stx.stx_ino << " -> " << estx.stx_ino
                       << "); purging remote and using full traversal" << dendl;
              pic = true;
              purge_remote = true;
            }
          }

          if (purge_remote) {
            struct ceph_statx remote_stx;
            r = ceph_statxat(m_remote, m_fh->r_fd_dir_root, _epath.c_str(),
                             &remote_stx, CEPH_STATX_MODE,
                             AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
            if (r == 0) {
              if (S_ISDIR(remote_stx.stx_mode)) {
                r = purge_func(_epath);
              } else {
                r = ceph_unlinkat(m_remote, m_fh->r_fd_dir_root,
                                  _epath.c_str(), 0);
              }
              if (r < 0) {
                derr << ": failed to purge replaced remote entry=" << _epath
                     << ", r=" << r << dendl;
                return r;
              }
            } else if (r != -ENOENT) {
              derr << ": failed to stat replaced remote entry=" << _epath
                   << ", r=" << r << dendl;
              return r;
            }
          }

          SyncEntry se;
          r = init_directory(_epath, estx, pic, &se);
          if (r < 0) {
            return r;
          }

          if (pic) {
            dout(10) << ": purge or itype change (including parent) found for entry="
                     << se.epath << dendl;
            se.set_purged_or_itype_changed();
          }

          m_sync_stack.emplace(se);
          dout(20) << ": Added directory to stack =" << _epath << dendl;
          r = remote_mkdir(_epath, estx);
          if (r < 0) {
            derr << ": mkdir failed on remote. epath=" << _epath << ": " << cpp_strerror(r)
               << dendl;
            return r;
          }
          //Fill epath to avoid caller treat this as failure and breaking the loop early.
          *epath = _epath;
          *stx = estx;
          return r; // New directory added to stack
        } else {
          push_dataq_entry(SyncEntry(_epath, estx, !pic));
          dout(10) << ": sync_check=" << *sync_check << " for epath=" << _epath << dendl;
	}
      }
    }

    if (r == 1)
      continue;

    if (r == 0) {
      dout(10) << ": done for directory=" << entry.epath << dendl;
      fini_directory(entry);
      m_sync_stack.pop();
      continue;
    }

    if (r < 0) {
      return r;
    }
  }

  *epath = "";
  return 0;
}

int PeerReplayer::SnapDiffSync::get_changed_blocks(const std::string &epath,
                                                   const struct ceph_statx &stx, bool sync_check,
                                                   const std::function<int (uint64_t, struct cblock *)> &callback) {
  dout(20) << ": dir_root=" << m_dir_root << ", epath=" << epath
           << ", sync_check=" << sync_check << dendl;

  using clock = std::chrono::steady_clock;
  using seconds = std::chrono::duration<double>;
  seconds blockdiff_time{0};
  uint64_t bd_synced_bytes = 0;

  if (!sync_check || stx.stx_size <= m_peer_replayer.get_blockdiff_min_file_size()) {
    auto bd_s = clock::now();
    int r = SyncMechanism::get_changed_blocks(epath, stx, sync_check, callback);
    auto bd_e = clock::now();
    blockdiff_time = seconds(bd_e - bd_s);
    bd_synced_bytes = stx.stx_size;
    if ( r == 0 )
      m_peer_replayer.set_blockdiff_metrics(m_dir_root, bd_synced_bytes, blockdiff_time.count());
    return r;
  }

  ceph_file_blockdiff_info info;
  int r = ceph_file_blockdiff_init(m_local, m_dir_root.c_str(), epath.c_str(),
                                   (*m_prev).first.c_str(), m_current.first.c_str(), &info);
  if (r != 0 && r != -ENOENT) {
    derr << ": failed to init file blockdiff: r=" << r << dendl;
    return r;
  }

  if (r < 0) {
    dout(20) << ": new file epath=" << epath << dendl;
    auto bd_s = clock::now();
    int r = SyncMechanism::get_changed_blocks(epath, stx, sync_check, callback);
    auto bd_e = clock::now();
    blockdiff_time = seconds(bd_e - bd_s);
    bd_synced_bytes = stx.stx_size;
    if ( r == 0 )
      m_peer_replayer.set_blockdiff_metrics(m_dir_root, bd_synced_bytes, blockdiff_time.count());
    return r;
  }

  r = 1;
  bool callback_invoked = false;
  auto bd_s = clock::now();
  while (true) {
    ceph_file_blockdiff_changedblocks blocks;
    r = ceph_file_blockdiff(&info, &blocks);
    if (r < 0) {
      derr << " failed to get next changed block: ret:" << r << dendl;
      break;
    }

    int rr = r;
    if (blocks.num_blocks) {
      auto bd_num_blocks = blocks.num_blocks;
      auto bd_cblock = blocks.b;
      callback_invoked = true;
      r = callback(blocks.num_blocks, blocks.b);
      if (r < 0) {
        ceph_free_file_blockdiff_buffer(&blocks);
        derr << ": blockdiff callback returned error: r=" << r << dendl;
        break;
      }
      while(bd_num_blocks > 0) {
        bd_synced_bytes += bd_cblock->len;
	    --bd_num_blocks;
	    bd_cblock++;
      }
      ceph_free_file_blockdiff_buffer(&blocks);
    }

    if (rr == 0) {
      break;
    }
    // else fetch next changed blocks
  }

  // A size-only change can produce no changed data blocks. Still invoke the
  // callback so copy_to_remote() can update the remote file size.
  if (r == 0 && !callback_invoked) {
    r = callback(0, nullptr);
    if (r < 0) {
      derr << ": blockdiff callback returned error: r=" << r << dendl;
    }
  }

  // blockdiff throughput
  auto bd_e = clock::now();
  blockdiff_time = seconds(bd_e - bd_s);
  if ( r == 0 )
    m_peer_replayer.set_blockdiff_metrics(m_dir_root, bd_synced_bytes, blockdiff_time.count());

  ceph_file_blockdiff_finish(&info);
  return r;
}

void PeerReplayer::SnapDiffSync::finish_crawl(int ret, double crawl_duration_secs) {
  dout(20) << dendl;

  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    if (entry.is_directory()) {
      dout(20) << ": closing local directory=" << entry.epath << dendl;
      if (ceph_close_snapdiff(&(entry.info)) < 0) {
        derr << ": failed to close snapdiff directory=" << entry.epath << dendl;
      }
    }

    m_sync_stack.pop();
  }

  // Crawl and entry operations are done syncing here. So mark crawl finished here
  mark_crawl_finished(ret, crawl_duration_secs);
}

PeerReplayer::RemoteSync::RemoteSync(PeerReplayer& peer_replayer, SyncScheduler *scheduler,
                                     std::string_view dir_root,
                                     MountRef local, MountRef remote, FHandles *fh,
                                     const Peer &peer, const Snapshot &current,
                                     boost::optional<Snapshot> prev)
  : SyncMechanism(peer_replayer, scheduler, dir_root, local, remote, fh, peer, current, prev) {
}

PeerReplayer::RemoteSync::~RemoteSync() {
}

int PeerReplayer::RemoteSync::init_sync() {
  struct ceph_statx tstx;
  int r = ceph_fstatx(m_local, m_fh->c_fd, &tstx,
                      CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                      CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                      AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to stat snap=" << m_current.first << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  ceph_dir_result *tdirp;
  r = ceph_fdopendir(m_local, m_fh->c_fd, &tdirp);
  if (r < 0) {
    derr << ": failed to open local snap=" << m_current.first << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  m_sync_stack.emplace(SyncEntry(".", tdirp, tstx));
  return 0;
}

int PeerReplayer::RemoteSync::get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                                        const std::function<int (const std::string&)> &dirsync_func,
                                        const std::function<int (const std::string &)> &purge_func) {
  dout(20) << ": sync stack size=" << m_sync_stack.size() << dendl;

  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    dout(20) << ": top of stack path=" << entry.epath << dendl;

    if (!entry.is_directory()) {
      push_dataq_entry(std::move(entry));
      m_sync_stack.pop();
      return 0;
    }

    // entry is a directory -- propagate deletes for missing entries
    // (and changed inode types) to the remote filesystem.
    if (!entry.needs_remote_sync()) {
      int r = dirsync_func(entry.epath);
      if (r < 0 && r != -ENOENT) {
        derr << ": failed to propagate missing dirs: " << cpp_strerror(r) << dendl;
        return r;
      }
      entry.set_remote_synced();
    }

    int r;
    while (true) {
      struct dirent de;
      r = ceph_readdirplus_r(m_local, entry.dirp, &de, NULL,
                             CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                             CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                             AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW, NULL);
      if (r < 0) {
        derr << ": failed to local read directory=" << entry.epath << dendl;
        break;
      }
      if (r == 0) {
        break;
      }

      auto d_name = std::string(de.d_name);
      if (d_name != "." && d_name != "..") {
        struct ceph_statx cstx;
        auto _epath = entry_path(entry.epath, d_name);
        r = ceph_statxat(m_local, m_fh->c_fd, _epath.c_str(), &cstx,
                         CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                         CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                         AT_SYMLINK_NOFOLLOW);
        if (r < 0) {
          derr << ": failed to stat epath=" << _epath << ": " << cpp_strerror(r)
               << dendl;
          return r;
        }

        if (S_ISDIR(cstx.stx_mode)) {
          ceph_dir_result *dirp;
          r = opendirat(m_local, m_fh->c_fd, _epath, AT_SYMLINK_NOFOLLOW, &dirp);
          if (r < 0) {
            derr << ": failed to open local directory=" << _epath << ": "
                 << cpp_strerror(r) << dendl;
            return r;
          }

          m_sync_stack.emplace(SyncEntry(_epath, dirp, cstx));
          dout(20) << ": Added directory to stack =" << _epath << dendl;
          r = remote_mkdir(_epath, cstx);
          if (r < 0) {
            derr << ": mkdir failed on remote. epath=" << _epath << ": " << cpp_strerror(r)
               << dendl;
            return r;
          }
          //Fill epath to avoid caller treat this as failure and breaking the loop early.
          *epath = _epath;
          *stx = cstx;
          return r; // New directory added to stack
        } else {
          push_dataq_entry(SyncEntry(_epath, cstx));
        }
      }
    }

    if (r == 0) {
      dout(10) << ": done for directory=" << entry.epath << dendl;
      if (ceph_closedir(m_local, entry.dirp) < 0) {
        derr << ": failed to close local directory=" << entry.epath << dendl;
      }
      m_sync_stack.pop();
      continue;
    }

    if (r < 0) {
      return r;
    }
  }

  *epath = "";
  return 0;
}

void PeerReplayer::RemoteSync::finish_crawl(int ret, double crawl_duration_secs) {
  dout(20) << dendl;

  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    if (entry.is_directory()) {
      dout(20) << ": closing local directory=" << entry.epath << dendl;
      if (ceph_closedir(m_local, entry.dirp) < 0) {
        derr << ": failed to close local directory=" << entry.epath << dendl;
      }
    }

    m_sync_stack.pop();
  }

  // Crawl and entry operations are done syncing here. So mark stack finished here
  mark_crawl_finished(ret, crawl_duration_secs);
}

int PeerReplayer::do_synchronize(const std::string &dir_root, SyncScheduler *sched,
                                 const Snapshot &current,
                                 boost::optional<Snapshot> prev) {
  dout(20) << ": dir_root=" << dir_root << ", current=" << current << dendl;
  FHandles fh;
  int r = pre_sync_check_and_open_handles(dir_root, current, prev, &fh);
  if (r < 0) {
    dout(5) << ": cannot proceed with sync: " << cpp_strerror(r) << dendl;
    return r;
  }

  // record that we are going to "dirty" the data under this
  // directory root
  auto snap_id_str{stringify(current.second)};
  r = ceph_fsetxattr(m_remote_mount, fh.r_fd_dir_root, "ceph.mirror.dirty_snap_id",
                     snap_id_str.c_str(), snap_id_str.size(), 0);
  if (r < 0) {
    derr << ": error setting \"ceph.mirror.dirty_snap_id\" on dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    ceph_close(m_local_mount, fh.c_fd);
    ceph_close(fh.p_mnt, fh.p_fd);
    return r;
  }

  std::shared_ptr<SyncMechanism> syncm;
  if (fh.p_mnt == m_local_mount) {
    syncm = std::make_shared<SnapDiffSync>(*this, sched, dir_root, m_local_mount, m_remote_mount,
                                           &fh, m_peer, current, prev);
    set_snapdiff(dir_root, true); //for stats
  } else {
    syncm = std::make_shared<RemoteSync>(*this, sched, dir_root, m_local_mount, m_remote_mount,
                                         &fh, m_peer, current, boost::none);
    set_snapdiff(dir_root, false); //for stats
  }

  r = syncm->init_sync();
  if (r < 0) {
    derr << ": failed to initialize sync mechanism" << dendl;
    ceph_close(m_local_mount, fh.c_fd);
    ceph_close(fh.p_mnt, fh.p_fd);
    return r;
  }

  sched->enqueue_syncm(syncm);

  // starting from this point we shouldn't care about manual closing of fh.c_fd,
  // it will be closed automatically when bound tdirp is closed.
  sec_duration crawl_duration_time{0};
  auto crawl_start_time = clock::now();
  set_crawl_start_time(dir_root);
  while (true) {
    if (should_backoff(dir_root, &r)) {
      dout(0) << ": backing off r=" << r << dendl;
      break;
    }

    bool sync_check = true;
    std::string epath;
    struct ceph_statx stx;
    r = syncm->get_entry(&epath, &stx, &sync_check,
                         [this, &dir_root, &fh](const std::string &epath) {
                           return propagate_deleted_entries(dir_root, epath, fh);
                         },
                         [this, &dir_root, &fh](const std::string &epath) {
                           return cleanup_remote_dir(dir_root, epath, fh);
                         });
    dout(20) << ": r=" << r << dendl;
    if (r < 0) {
      break;
    }

    dout(20) << ": epath=" << epath << dendl;
    if (epath == "") {
      dout(10) << ": tree traversal done for dir_root=" << dir_root << dendl;
      break;
    }
  }

  auto crawl_end_time = clock::now();
  crawl_duration_time = sec_duration(crawl_end_time - crawl_start_time);
  syncm->finish_crawl(r, crawl_duration_time.count());

  dout(20) << " cur:" << fh.c_fd
           << " prev:" << fh.p_fd
           << " ret = " << r
           << dendl;

  // @FHandles.r_fd_dir_root is closed in @unregister_directory since
  // its used to acquire an exclusive lock on remote dir_root.

  // c_fd has been used in ceph_fdopendir call so
  // there is no need to close this fd manually.
  ceph_close(fh.p_mnt, fh.p_fd);

  // Wait for datasync threads to finish syncing
  bool datasync_err = syncm->wait_for_sync();

  if (r == 0 && !datasync_err) {
    // All good, fsync remote fs and take the snapshot
    dout(20) << ": syncing remote filesystem, dir_root=" << dir_root << dendl;
    r = ceph_sync_fs(m_remote_mount);
    if (r < 0) {
      derr << ": failed to sync remote filesystem, dir_root=" << dir_root
           << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    auto cur_snap_id_str{stringify(current.second)};
    snap_metadata snap_meta[] = {{PRIMARY_SNAP_ID_KEY.c_str(), cur_snap_id_str.c_str()}};
    r = ceph_mksnap(m_remote_mount, dir_root.c_str(), current.first.c_str(), 0755,
                    snap_meta, sizeof(snap_meta)/sizeof(snap_metadata));
    if (r < 0) {
      derr << ": failed to snap remote directory dir_root=" << dir_root
           << ": " << cpp_strerror(r) << dendl;
      return r;
    }
  } else if (datasync_err) {
    r = syncm->get_datasync_errno();
    derr << ": Datasync thread failed, bailing out without taking snap. dir_root="
         << dir_root << ": " << cpp_strerror(r) << dendl;
  } else {
    derr << ": Crawler thread failed, bailing out without taking snap. dir_root="
         << dir_root << ": " << cpp_strerror(r) << dendl;
  }

  return r;
}

int PeerReplayer::synchronize(const std::string &dir_root, SyncScheduler *sched,
                              const Snapshot &current,
                              boost::optional<Snapshot> prev) {
  dout(20) << ": dir_root=" << dir_root << ", current=" << current << dendl;
  if (prev) {
    dout(20) << ": prev=" << prev << dendl;
  }

  int r = ceph_getxattr(m_remote_mount, dir_root.c_str(), "ceph.mirror.dirty_snap_id", nullptr, 0);
  if (r < 0 && r != -ENODATA) {
    derr << ": failed to fetch primary_snap_id length from dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // no xattr, can't determine which snap the data belongs to!
  if (r < 0) {
    dout(5) << ": missing \"ceph.mirror.dirty_snap_id\" xattr on remote -- using"
            << " incremental sync with remote scan" << dendl;
    r = do_synchronize(dir_root, sched, current);
  } else {
    size_t xlen = r;
    char *val = (char *)alloca(xlen+1);
    r = ceph_getxattr(m_remote_mount, dir_root.c_str(), "ceph.mirror.dirty_snap_id", (void*)val, xlen);
    if (r < 0) {
      derr << ": failed to fetch \"dirty_snap_id\" for dir_root: " << dir_root
           << ": " << cpp_strerror(r) << dendl;
      return r;
    }

    val[xlen] = '\0';
    uint64_t dirty_snap_id = atoll(val);

    dout(20) << ": dirty_snap_id: " << dirty_snap_id << " vs (" << current.second
             << "," << (prev ? stringify((*prev).second) : "~") << ")" << dendl;
    if (prev && (dirty_snap_id == (*prev).second || dirty_snap_id == current.second)) {
      dout(5) << ": match -- using incremental sync with local scan" << dendl;
      r = do_synchronize(dir_root, sched, current, prev);
    } else {
      dout(5) << ": mismatch -- using incremental sync with remote scan" << dendl;
      r = do_synchronize(dir_root, sched, current);
    }
  }
  // snap sync failed -- bail out!
  if (r < 0) {
    return r;
  }

  return r;
}

void PeerReplayer::set_changed_mirroring_configurations() {
  // Get configs
  uint64_t blockdiff_min_file_size_conf = g_ceph_context->_conf.get_val<Option::size_t>(
                                          "cephfs_mirror_blockdiff_min_file_size");
  bool distribute_datasync_threads_conf = g_ceph_context->_conf.get_val<bool>(
                                          "cephfs_mirror_distribute_datasync_threads");
  uint64_t datasync_files_per_batch_conf = g_ceph_context->_conf.get_val<uint64_t>(
                                          "cephfs_mirror_datasync_files_per_batch");

  // Compare and set configs
  uint64_t blockdiff_min_file_size = set_blockdiff_min_file_size(blockdiff_min_file_size_conf);
  if (blockdiff_min_file_size != blockdiff_min_file_size_conf) {
    dout(10) << ":  blockdiff_min_file_size changed" << " old=" << blockdiff_min_file_size
             << " new=" << blockdiff_min_file_size_conf << dendl;
  }
  bool distribute_datasync_threads = set_distribute_datasync_threads(distribute_datasync_threads_conf);
  if (distribute_datasync_threads != distribute_datasync_threads_conf) {
    dout(10) << ": cephfs_mirror_distribute_datasync_threads changed"
            << " old=" << distribute_datasync_threads
            << " new=" << distribute_datasync_threads_conf << dendl;
  }
  uint64_t datasync_files_per_batch = set_datasync_files_per_batch(datasync_files_per_batch_conf);
  if (datasync_files_per_batch != datasync_files_per_batch_conf) {
    dout(10) << ":  cephfs_mirror_datasync_files_per_batch changed"
             << " old=" << datasync_files_per_batch
             << " new=" << datasync_files_per_batch_conf << dendl;
  }
}

int PeerReplayer::do_sync_snaps(const std::string &dir_root, SyncScheduler *sched) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  std::map<uint64_t, std::string> local_snap_map;
  std::map<uint64_t, std::string> remote_snap_map;

  int r = build_snap_map(dir_root, &local_snap_map);
  if (r < 0) {
    derr << ": failed to build local snap map" << dendl;
    return r;
  }

  r = build_snap_map(dir_root, &remote_snap_map, true);
  if (r < 0) {
    derr << ": failed to build remote snap map" << dendl;
    return r;
  }

  // infer deleted and renamed snapshots from local and remote
  // snap maps
  std::set<std::string> snaps_deleted;
  std::set<std::pair<std::string,std::string>> snaps_renamed;
  for (auto &[primary_snap_id, snap_name] : remote_snap_map) {
    auto it = local_snap_map.find(primary_snap_id);
    if (it == local_snap_map.end()) {
      snaps_deleted.emplace(snap_name);
    } else if (it->second != snap_name) {
      snaps_renamed.emplace(std::make_pair(snap_name, it->second));
    }
  }

  r = propagate_snap_deletes(dir_root, snaps_deleted);
  if (r < 0) {
    derr << ": failed to propgate deleted snapshots" << dendl;
    return r;
  }

  r = propagate_snap_renames(dir_root, snaps_renamed);
  if (r < 0) {
    derr << ": failed to propgate renamed snapshots" << dendl;
    return r;
  }

  // start mirroring snapshots from the last snap-id synchronized
  uint64_t last_snap_id = 0;
  std::string last_snap_name;
  if (!remote_snap_map.empty()) {
    auto last = remote_snap_map.rbegin();
    last_snap_id = last->first;
    last_snap_name = last->second;

    reconcile_last_synced_snap(dir_root, last_snap_id, last_snap_name);
  }
  // Session counters reset on restart; persist unconditionally to clear stale state.
  persist_dir_sync_stat(dir_root);

  dout(5) << ": last snap-id transferred=" << last_snap_id << dendl;
  auto it = local_snap_map.upper_bound(last_snap_id);
  if (it == local_snap_map.end()) {
    dout(20) << ": nothing to synchronize" << dendl;
    return 0;
  }

  auto snaps_per_cycle = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_snapshot_sync_per_cycle");

  dout(10) << ": synchronizing from snap-id=" << it->first << dendl;
  double start = 0;
  double end = 0;
  double duration = 0;
  for (; it != local_snap_map.end(); ++it) {
    if (m_perf_counters) {
      start = std::chrono::duration_cast<std::chrono::seconds>(clock::now().time_since_epoch()).count();
      utime_t t;
      t.set_from_double(start);
      m_perf_counters->tset(l_cephfs_mirror_peer_replayer_last_synced_start, t);
    }
    set_current_syncing_snap(dir_root, it->first, it->second);
    // Check for changed mirroring configurations
    set_changed_mirroring_configurations();
    boost::optional<Snapshot> prev = boost::none;
    if (last_snap_id != 0) {
      prev = std::make_pair(last_snap_name, last_snap_id);
    }
    r = synchronize(dir_root, sched, std::make_pair(it->second, it->first), prev);
    if (r < 0) {
      derr << ": failed to synchronize dir_root=" << dir_root
           << ", snapshot=" << it->second << dendl;
      checkpoint_sync_failed(dir_root, it->first, it->second, r);
      clear_current_syncing_snap(dir_root);
      return r;
    }
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snaps_synced);
      end = std::chrono::duration_cast<std::chrono::seconds>(clock::now().time_since_epoch()).count();
      utime_t t;
      t.set_from_double(end);
      m_perf_counters->tset(l_cephfs_mirror_peer_replayer_last_synced_end, t);
      duration = end - start;
      t.set_from_double(duration);
      m_perf_counters->tinc(l_cephfs_mirror_peer_replayer_avg_sync_time, t);
      m_perf_counters->tset(l_cephfs_mirror_peer_replayer_last_synced_duration, t);
      m_perf_counters->set(l_cephfs_mirror_peer_replayer_last_synced_bytes, m_snap_sync_stats.at(dir_root).sync_bytes);
    }

    set_last_synced_stat(dir_root, it->first, it->second, duration);
    persist_dir_sync_stat(dir_root);
    checkpoint_sync_complete(dir_root, it->first, it->second);
    if (--snaps_per_cycle == 0) {
      break;
    }

    last_snap_name = it->second;
    last_snap_id = it->first;
  }

  return 0;
}

int PeerReplayer::sync_snaps(const std::string &dir_root, SyncScheduler *sched,
                              std::unique_lock<ceph::mutex> &locker) {
  dout(20) << ": dir_root=" << dir_root << dendl;
  locker.unlock();
  int r = do_sync_snaps(dir_root, sched);
  if (r < 0) {
    derr << ": failed to sync snapshots for dir_root=" << dir_root << dendl;
  }
  locker.lock();
  if (r < 0) {
    _inc_failed_count(dir_root);
  } else {
    _reset_failed_count(dir_root);
  }
  if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
    update_directory_current_sync_perf_counters(dir_perf,
                                                m_snap_sync_stats.at(dir_root));
  }
  if (r < 0) {
    locker.unlock();
    persist_dir_sync_stat(dir_root);
    locker.lock();
  }
  return r;
}

void PeerReplayer::run_tick() {
  dout(10) << ": started" << dendl;

  std::unique_lock locker(m_lock);
  while (true) {
    auto interval = g_ceph_context->_conf.get_val<std::chrono::seconds>(
      "cephfs_mirror_tick_interval");
    m_cond.wait_for(locker, interval, [this]{
      return is_stopping() || m_priority_change_pending;
    });
    if (is_stopping()) {
      dout(5) << ": shutting down exiting" << dendl;
      break;
    }

    // move directories between the shared pools and dedicated (per-thread)
    // ones as requested -- only affects directories that are currently idle.
    apply_pending_priorities(locker);
    if (is_stopping()) {
      dout(5) << ": shutting down exiting" << dendl;
      break;
    }

    // refresh current-sync perf counters for registered directories
    for (const auto &kv : m_registered) {
      refresh_directory_current_sync_perf_counters(kv.first);
    }

    std::vector<std::string> checkpoint_dirs(
      m_checkpoint_init_pending.begin(), m_checkpoint_init_pending.end());
    m_checkpoint_init_pending.clear();

    // persist sync stats to omap for registered directories
    std::vector<std::string> dirs;
    dirs.reserve(m_registered.size());
    for (const auto &kv : m_registered) {
      dirs.push_back(kv.first);
    }
    locker.unlock();
    for (const auto &dir_root : dirs) {
      persist_dir_sync_stat(dir_root);
    }
    for (const auto &dir_root : checkpoint_dirs) {
      initialize_checkpoints(dir_root);
    }
    locker.lock();
  }
}

void PeerReplayer::sync_directory(const std::string &dir_root,
                                  SnapshotReplayerThread *replayer,
                                  SyncScheduler *sched,
                                  std::unique_lock<ceph::mutex> &locker) {
  // caller holds m_lock
  int r = register_directory(dir_root, replayer);
  if (r < 0) {
    return;
  }

  r = sync_perms(dir_root);
  if (r == 0) {
    r = sync_snaps(dir_root, sched, locker);
    if (r < 0 && m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snap_sync_failures);
    }
  } else {
    _inc_failed_count(dir_root);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_current_sync_perf_counters(
        dir_perf, m_snap_sync_stats.at(dir_root));
    }
    locker.unlock();
    persist_dir_sync_stat(dir_root);
    locker.lock();
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snap_sync_failures);
    }
  }
  unregister_directory(dir_root, locker);
}

void PeerReplayer::run(SnapshotReplayerThread *replayer) {
  dout(10) << ": snapshot replayer=" << replayer << dendl;

  auto *sched = replayer->get_scheduler();
  monotime last_directory_scan = clock::zero();
  auto scan_interval = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_directory_scan_interval");

  std::unique_lock locker(m_lock);
  while (true) {
    // do not check if client is blocklisted under lock
    m_cond.wait_for(locker, 1s, [this]{return is_stopping();});
    if (is_stopping()) {
      dout(5) << ": exiting" << dendl;
      break;
    }

    locker.unlock();

    if (m_fs_mirror->is_blocklisted()) {
      dout(5) << ": exiting as client is blocklisted" << dendl;
      break;
    }

    locker.lock();

    auto now = clock::now();
    std::chrono::duration<double> timo = now - last_directory_scan;
    if (timo.count() >= scan_interval && m_directories.size()) {
      dout(20) << ": trying to pick from " << m_directories.size() << " directories" << dendl;
      auto dir_root = pick_directory();
      if (dir_root) {
        dout(5) << ": picked dir_root=" << *dir_root << dendl;
        sync_directory(*dir_root, replayer, sched, locker);
      }

      last_directory_scan = now;
    }
  }
}

/* Crawler for a single directory running in "per-thread" priority mode. Unlike
 * the shared crawler pool this thread never scans for work -- it only ever
 * crawls the directory it is bound to, and pushes data sync jobs onto the
 * private scheduler it owns.
 */
void PeerReplayer::run_dedicated(SnapshotReplayerThread *replayer) {
  const std::string dir_root = replayer->get_dir_root();
  auto *sched = replayer->get_scheduler();
  dout(10) << ": dedicated snapshot replayer=" << replayer << " dir_root="
           << dir_root << dendl;

  monotime last_directory_scan = clock::zero();
  auto scan_interval = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_directory_scan_interval");

  std::unique_lock locker(m_lock);
  while (true) {
    // do not check if client is blocklisted under lock
    m_cond.wait_for(locker, 1s, [this, sched]{
      return is_stopping() || sched->is_retiring();
    });
    if (is_stopping()) {
      dout(5) << ": exiting, dir_root=" << dir_root << dendl;
      break;
    }
    if (sched->is_retiring()) {
      dout(5) << ": exiting, dir_root=" << dir_root << " no longer runs in "
              << PriorityMode::PER_THREAD << " mode" << dendl;
      break;
    }

    locker.unlock();

    if (m_fs_mirror->is_blocklisted()) {
      dout(5) << ": exiting as client is blocklisted" << dendl;
      break;
    }

    locker.lock();

    /* re-check under m_lock: retirement is flagged with m_lock held, so this
     * is what keeps this thread from starting a fresh (and possibly long)
     * snapshot sync that the tick thread would then have to join on.
     */
    if (sched->is_retiring()) {
      dout(5) << ": exiting, dir_root=" << dir_root << " no longer runs in "
              << PriorityMode::PER_THREAD << " mode" << dendl;
      break;
    }

    auto now = clock::now();
    std::chrono::duration<double> timo = now - last_directory_scan;
    if (timo.count() < scan_interval) {
      continue;
    }
    last_directory_scan = now;

    // the directory can be released (or be failing, and hence backed off)
    // while this thread is winding up -- just idle in that case.
    if (std::find(m_directories.begin(), m_directories.end(), dir_root) ==
        m_directories.end()) {
      dout(20) << ": dir_root=" << dir_root << " is no longer mirrored" << dendl;
      continue;
    }
    auto retry_timo = g_ceph_context->_conf.get_val<uint64_t>(
      "cephfs_mirror_retry_failed_directories_interval");
    if (!_can_pick_directory(dir_root, now, retry_timo)) {
      continue;
    }

    dout(5) << ": picked dir_root=" << dir_root << dendl;
    sync_directory(dir_root, replayer, sched, locker);
  }
}

void PeerReplayer::run_datasync(SnapshotDataSyncThread *data_replayer) {
  auto *sched = data_replayer->get_scheduler();
  dout(10) << ": snapshot datasync replayer=" << data_replayer << " scheduler="
           << sched->get_name() << dendl;

  /* The m_stopping is made atomic and m_lock is no longer required for state
   * change or access. Hence data sync thread can get rid of waiting for is_stopping
   * using m_lock
   */
  while (true) {
    bool shutdown = false;
    bool blocklist = false;
    std::shared_ptr<SyncMechanism> syncm;
    {
      std::unique_lock lock(sched->get_smq_lock());
      dout(20) << ": snapshot data replayer waiting for syncm to process" << dendl;
      while (true) {
        bool ready = sched->smq_cv.wait_for(lock, 2s, [this, sched, &syncm] {
                syncm = sched->pick_next_syncm_and_mark_unlocked();
                return is_stopping() || sched->is_retiring() || syncm != nullptr;
                });
        // immediate shutdown - predicate is true
        if (is_stopping()) {
          dout(5) << ": exiting snapshot data replayer=" << data_replayer
                  << " as mirroring is shutting down" << dendl;
          shutdown = true;
          sched->mark_and_notify_syncms_to_backoff(-EINPROGRESS);
          break;
        }
        /* the directory this (private) scheduler belongs to is no longer
         * mirrored in "per-thread" priority mode -- the pool is going away.
         * drain whatever is still queued before exiting.
         */
        if (sched->is_retiring() && syncm == nullptr) {
          dout(5) << ": exiting snapshot data replayer=" << data_replayer
                  << " as scheduler=" << sched->get_name() << " is retiring" << dendl;
          shutdown = true;
          break;
        }
        // work available - predicate is true
        if (ready)
          break;
        // Timed wake up path - blocklist check
        if (m_fs_mirror->is_blocklisted()) {
          dout(5) << ": exiting snapshot data replayer=" << data_replayer
                  << " as client is blocklisted" << dendl;
          blocklist = true;
          sched->mark_and_notify_syncms_to_backoff(-EBLOCKLISTED);
          break;
        }
        // otherwise timeout occured, nothing to do - loop again
      }

      if (shutdown || blocklist) {
        break; //exit
      }
      // syncm is gauranteed to be non-null because of the predicate used in above wait.
      dout(20) << ": snapshot data replayer woke up! syncm=" << syncm << dendl;
    }

    /*  - FHandles are not thread safe, so don't use FHandles from SyncMechanism, open them locally here.
     *  - On crawl error, don't open handles as other threads could have dequeued syncm and notified
     *    crawler resulting in unregister of dir_root.
     */
    int r = 0;
    FHandles fh;
    bool handles_opened = false;
    const bool crawl_error = syncm->get_crawl_error();
    if (!crawl_error) {
      r = pre_sync_check_and_open_handles(std::string(syncm->get_m_dir_root()),
                                          syncm->get_m_current(), syncm->get_m_prev(), &fh);
      if (r < 0) {
        dout(5) << ": open_handles failed, cannot proceed sync: " << cpp_strerror(r)
                << " dir_root=" << syncm->get_m_dir_root() << "syncm=" << syncm << dendl;
        syncm->set_datasync_error(r); //don't do continue, as it needs to go through dequeue/notify logic
      } else {
        handles_opened = true;
      }
    }

    /* Wait on data sync queue for entries to process. Only batch if distribute
     * datasync threads config is enabled and the scheduler is shared -- data
     * sync threads of a dedicated scheduler have no other directory to yield to.
     */
    const bool batched = !sched->is_dedicated() && get_distribute_datasync_threads();
    uint64_t batch = get_datasync_files_per_batch();
    SyncEntry entry;
    while ((!batched || batch--) && syncm->pop_dataq_entry(entry)) {
      bool need_data_sync = true;
      bool need_attr_sync = true;
      if (entry.sync_check) {
        r = should_sync_entry(entry.epath, entry.stx, fh,
                              &need_data_sync, &need_attr_sync);
        if (r < 0) {
          dout(5) << ": should_sync_entry failed, cannot proceed sync: " << cpp_strerror(r)
                  << " dir_root=" << syncm->get_m_dir_root() << " epath=" << entry.epath << dendl;
          syncm->set_datasync_error(r);
          break;
        }
      }

      dout(5) << ": syncm=" << syncm << " entry=" << entry.epath << " data_sync="
	      << need_data_sync << " attr_sync=" << need_attr_sync << dendl;
      if (need_data_sync || need_attr_sync) {
        r = remote_file_op(syncm, std::string(syncm->get_m_dir_root()),
                           entry.epath, entry.stx, entry.sync_check, fh,
                           need_data_sync, need_attr_sync);
        if (r < 0) {
          dout(5) << ": remote_file_op failed, cannot proceed sync: " << cpp_strerror(r)
                  << " dir_root=" << syncm->get_m_dir_root() << " epath=" << entry.epath << dendl;
          syncm->set_datasync_error(r);
          break;
        }
      }
      dout(10) << ": done for epath=" << entry.epath << " syncm=" << syncm << dendl;
    }

    // Close fds
    if (handles_opened) {
      ceph_close(m_local_mount, fh.c_fd);
      ceph_close(fh.p_mnt, fh.p_fd);
    }

    // Dequeue syncm object after processing
    {
      std::unique_lock smq_l1(sched->get_smq_lock());
      std::unique_lock sdq_l1(syncm->get_sdq_lock());
      // backoff ?
      const bool syncm_backoff = syncm->get_backoff_unlocked();
      int syncm_errno = syncm->get_datasync_errno_unlocked();
      if (syncm_backoff && syncm_errno != -ECANCELED) {
        sched->notify_all_syncms_to_backoff_unlocked(); //shutdown/blocklist
        dout(5) << ": exiting snapshot data replayer=" << data_replayer
                << " as client is blocklisted or mirroring is shutting down, error=" << syncm_errno << dendl;
        break; // exit
      }
      const bool last_in_flight_syncm = syncm->get_in_flight_unlocked() == 1;
      const bool crawl_finished = syncm->get_crawl_finished_unlocked();
      const bool sync_error =
        syncm->get_datasync_error_unlocked() ||
        syncm->get_crawl_error_unlocked();
      if (!sched->syncm_q.empty() && last_in_flight_syncm && ((crawl_finished && syncm->is_dataq_empty_unlocked()) || sync_error)) {
        if (sync_error && !sched->is_syncm_active_unlocked(syncm)){
          dout(20) << ": syncm object=" << syncm << " already dequeued" << dendl;
        } else {
          dout(20) << ": Dequeue syncm object=" << syncm << dendl;
          syncm->set_sync_finished_and_notify_unlocked(); // To wake up crawler thread waiting to take snapshot
          if (sched->syncm_q.front() == syncm) {
            sched->syncm_q.pop_front();
          } else { // if syncms in the middle finishes first
            sched->remove_syncm_unlocked(syncm);
          }
          dout(20) << ": syncm_q after removal " << sched->syncm_q << dendl;
          sched->smq_cv.notify_all();
        }
      }
      // Decrement should be within this locked block where the comparison happens, moving outside faults inc/dec logic
      syncm->dec_in_flight_unlocked();
    }
  } // outer while
}

std::string PeerReplayer::format_time(double total_seconds_d) {
    // Round to nearest second
    uint64_t total_seconds = static_cast<uint64_t>(std::llround(total_seconds_d));

    uint64_t days = total_seconds / 86400;
    total_seconds %= 86400;

    uint64_t hours = total_seconds / 3600;
    total_seconds %= 3600;

    uint64_t minutes = total_seconds / 60;
    uint64_t seconds = total_seconds % 60;

    std::ostringstream oss;

    if (days > 0) {
        oss << days << "d "
            << std::setw(2) << std::setfill('0') << hours   << "h "
            << std::setw(2) << std::setfill('0') << minutes << "m "
            << std::setw(2) << std::setfill('0') << seconds << "s";
    } else if (hours > 0) {
        oss << hours << "h "
            << std::setw(2) << std::setfill('0') << minutes << "m "
            << std::setw(2) << std::setfill('0') << seconds << "s";
    } else if (minutes > 0) {
        oss << minutes << "m "
            << std::setw(2) << std::setfill('0') << seconds << "s";
    } else {
        oss << seconds << "s";
    }

    return oss.str();
}

std::string PeerReplayer::format_bytes(double bytes) {
  static constexpr double KiB = 1024.0;
  static constexpr double MiB = KiB * 1024.0;
  static constexpr double GiB = MiB * 1024.0;
  static constexpr double TiB = GiB * 1024.0;
  static constexpr double PiB = TiB * 1024.0;

  std::ostringstream out;
  out << std::fixed << std::setprecision(2);

  if (bytes >= PiB) {
    out << (bytes / PiB) << " PiB";
  } else if (bytes >= TiB) {
    out << (bytes / TiB) << " TiB";
  } else if (bytes >= GiB) {
    out << (bytes / GiB) << " GiB";
  } else if (bytes >= MiB) {
    out << (bytes / MiB) << " MiB";
  } else if (bytes >= KiB) {
    out << (bytes / KiB) << " KiB";
  } else {
    out << bytes << " B";
  }
  return out.str();
};

double PeerReplayer::compute_eta(const PeerReplayer::SnapSyncStat& sync_stat) {
  // mlock is held by the caller

  static constexpr uint64_t MIN_FILES_SAMPLE = 25;
  static constexpr uint64_t MIN_BYTES_SAMPLE = 1ULL * 16 * 1024 * 1024; // 16MiB

  double read_time = sync_stat.read_time_sec;
  double write_time = sync_stat.write_time_sec;
  double bytes_read = sync_stat.bytes_read;
  double bytes_written = sync_stat.bytes_written;
  uint64_t files_started = sync_stat.files_started;
  uint64_t files_synced = sync_stat.sync_files;
  double read_bps = read_time > 0 ?  bytes_read / read_time : 0;
  double write_bps = write_time > 0 ?  bytes_written / write_time : 0;
  uint64_t discovered_delta_bytes = sync_stat.discovered_delta_bytes;
  uint64_t synced_bytes = sync_stat.actual_sync_bytes;
  uint64_t file_synced_bytes = sync_stat.sync_bytes;
  uint64_t total_files = sync_stat.total_files;

  if (read_time == 0 || write_time == 0)
    return -1.0; //Calculating
  if (files_synced < MIN_FILES_SAMPLE && file_synced_bytes < MIN_BYTES_SAMPLE)
    return -1.0; //Calculating


  if (sync_stat.snapdiff) {
    /* blockdiff :
     *   - total number of files with delta to be synced is known
     *   - delta of each file is unknown, the avg delta per file is estimated
     *   - effective bandwidth should accommodate blockdiff time
     *   - effective bandwidth is based on cumulative synced bytes and time taken, so
     *     it considers total average past performance and hence it is mostly pessimistic
     */
    double avg_delta_per_file = (double)discovered_delta_bytes / (double)files_started;
    double estimated_total_delta = avg_delta_per_file * total_files;
    double effective_bw = (double) sync_stat.blockdiff_sync_bytes / sync_stat.blockdiff_time_sec;

    uint64_t remaining =
        estimated_total_delta > synced_bytes
        ? static_cast<uint64_t>(estimated_total_delta - synced_bytes)
        : 0;

    if (effective_bw <= 0)
      return -1.0;
    return remaining / effective_bw;
  } else {
    /* full sync :
     *   -  effective bandwidth is mostly dependant on read and write, again
     *      it's cumulative, so prediction is based on average past performace.
     */
    uint64_t remaining = sync_stat.total_bytes - synced_bytes;
    double effective_bw = std::min(read_bps, write_bps);
    if (effective_bw <= 0)
      return -1.0; //Calculating
    return remaining / effective_bw;
  }
}

void PeerReplayer::dump_sync_stat(Formatter *f, const SnapSyncStat &sync_stat) {
  switch (get_dir_sync_state(sync_stat)) {
  case DirSyncState::Failed:
    f->dump_string("state", "failed");
    if (sync_stat.last_failed_reason) {
      f->dump_string("failure_reason", *sync_stat.last_failed_reason);
    }
    break;
  case DirSyncState::Idle:
    f->dump_string("state", "idle");
    break;
  case DirSyncState::Syncing:
    f->dump_string("state", "syncing");
    f->open_object_section("current_syncing_snap");
    f->dump_unsigned("id", (*sync_stat.current_syncing_snap).first);
    f->dump_string("name", (*sync_stat.current_syncing_snap).second);
    if (sync_stat.snapdiff)
      f->dump_string("sync-mode", "delta");
    else
      f->dump_string("sync-mode", "full");

    //avg read/write throughput
    double read_bps = sync_stat.read_time_sec > 0 ?
        sync_stat.bytes_read / sync_stat.read_time_sec : 0;
    double write_bps = sync_stat.write_time_sec > 0 ?
        sync_stat.bytes_written / sync_stat.write_time_sec : 0;
    f->dump_string("avg_read_throughput_bytes", format_bytes(read_bps) + "/s");
    f->dump_string("avg_write_throughput_bytes", format_bytes(write_bps) + "/s");

    f->open_object_section("crawl");
    if (sync_stat.crawl_finished) {
      f->dump_string("state", "completed");
      f->dump_string("duration", format_time(sync_stat.crawl_duration));
    } else {
      f->dump_string("state", "in-progress");
      auto cur_time = clock::now();
      sec_duration crawl_duration_till_now{0};
      crawl_duration_till_now = sec_duration(cur_time - sync_stat.crawl_start_time);
      f->dump_string("duration", format_time(crawl_duration_till_now.count()));
    }
    f->close_section(); //crawl
    if (sync_stat.datasync_queue_wait_duration ||
        sync_stat.datasync_queue_wait_start_time) {
      f->open_object_section("datasync_queue_wait");
      if (sync_stat.datasync_queue_wait_duration) {
        f->dump_string("state", "completed");
        f->dump_string("duration",
                       format_time(*sync_stat.datasync_queue_wait_duration));
      } else {
        f->dump_string("state", "waiting");
        auto cur_time = clock::now();
        sec_duration dq_wait{0};
        dq_wait = sec_duration(cur_time - *sync_stat.datasync_queue_wait_start_time);
        f->dump_string("duration", format_time(dq_wait.count()));
      }
      f->close_section();
    }
    f->open_object_section("bytes");
    f->dump_string("sync_bytes", format_bytes(sync_stat.sync_bytes));
    f->dump_string("total_bytes", format_bytes(sync_stat.total_bytes));
    if (sync_stat.total_bytes > 0) {
      double sync_pct = (static_cast<double>(sync_stat.sync_bytes) * 100.0) / sync_stat.total_bytes;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_pct << "%";
      f->dump_string("sync_percent", os.str());
    }
    f->close_section(); //bytes
    f->open_object_section("files");
    f->dump_unsigned("sync_files", sync_stat.sync_files);
    f->dump_unsigned("total_files", sync_stat.total_files);
    if (sync_stat.total_files > 0) {
      double sync_file_pct = (static_cast<double>(sync_stat.sync_files) * 100.0) / sync_stat.total_files;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_file_pct << "%";
      f->dump_string("sync_percent", os.str());
    }
    f->close_section(); //files
    double eta = compute_eta(sync_stat);
    if (eta == -1.0)
      f->dump_string("eta", "calculating...");
    else
      f->dump_string("eta", format_time(compute_eta(sync_stat)));
    f->close_section(); //current_syncing_snap
    break;
  }
  if (sync_stat.last_synced_snap) {
    f->open_object_section("last_synced_snap");
    f->dump_unsigned("id", (*sync_stat.last_synced_snap).first);
    f->dump_string("name", (*sync_stat.last_synced_snap).second);
    if (sync_stat.last_sync_crawl_duration) {
      f->dump_string("crawl_duration", format_time(*sync_stat.last_sync_crawl_duration));
    }
    if (sync_stat.last_sync_datasync_queue_wait_duration) {
      f->dump_string("datasync_queue_wait_duration",
                     format_time(*sync_stat.last_sync_datasync_queue_wait_duration));
    }
    if (sync_stat.last_sync_duration) {
      f->dump_string("sync_duration", format_time(*sync_stat.last_sync_duration));
    }
    if (!sync_stat.last_synced.is_zero()) {
      // ISO-8601 local time with offset (matches utime_t::localtime / mgr format)
      f->dump_string("sync_time_stamp", stringify(sync_stat.last_synced));
    }
    if (sync_stat.last_sync_bytes) {
      f->dump_string("sync_bytes", format_bytes(*sync_stat.last_sync_bytes));
    }
    if (sync_stat.last_sync_files) {
      f->dump_unsigned("sync_files", *sync_stat.last_sync_files);
    }
    f->close_section();
  }
  f->dump_unsigned("snaps_synced", sync_stat.synced_snap_count);
  f->dump_unsigned("snaps_deleted", sync_stat.deleted_snap_count);
  f->dump_unsigned("snaps_renamed", sync_stat.renamed_snap_count);
}

void PeerReplayer::peer_status(Formatter *f) {
  std::scoped_lock locker(m_lock);
  f->open_object_section("stats");
  f->open_object_section("metrics");
  for (auto &[dir_root, sync_stat] : m_snap_sync_stats) {
    f->open_object_section(dir_root);
    f->open_object_section("peer");
    f->open_object_section(m_peer.uuid);
    f->dump_string("priority_mode", priority_mode_name(get_directory_priority(dir_root)));
    dump_sync_stat(f, sync_stat);
    f->close_section(); // peer uuid
    f->close_section(); // peer
    f->close_section(); // dir_root
  }
  f->close_section(); // metrics
  f->close_section(); // stats
}

void PeerReplayer::reopen_logs() {
  std::scoped_lock locker(m_lock);

  if (m_remote_cluster) {
    reinterpret_cast<CephContext *>(m_remote_cluster->cct())->reopen_logs();
  }
}

} // namespace mirror
} // namespace cephfs
