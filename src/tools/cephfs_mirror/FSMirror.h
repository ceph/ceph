// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_FS_MIRROR_H
#define CEPHFS_MIRROR_FS_MIRROR_H

#include "common/Formatter.h"
#include "common/Thread.h"
#include "mds/FSMap.h"
#include "Types.h"
#include "InstanceWatcher.h"
#include "MirrorWatcher.h"

class ContextWQ;

namespace cephfs {
namespace mirror {

class MirrorAdminSocketHook;
class PeerReplayer;
class ServiceDaemon;

// handle mirroring for a filesystem to a set of peers

class FSMirror {
public:
  FSMirror(CephContext *cct, const Filesystem &filesystem, uint64_t pool_id,
           ServiceDaemon *service_daemon, std::vector<const char*> args,
           ContextWQ *work_queue);
  ~FSMirror();

  void init(Context *on_finish);
  void shutdown(Context *on_finish, bool purge_persisted_sync_stats=false);

  void add_peer(const Peer &peer);
  void remove_peer(const Peer &peer);

  // per-share peers live in the mirror object, not the fs map. they are
  // reloaded by Mirror's update task when the mirroring module notifies a
  // change, after a rewatch (notifies may have been missed), and once at start
  void share_peers_changed() {
    m_reload_share_peers = true;
  }
  bool need_share_peer_reload() const {
    return m_reload_share_peers;
  }
  void reload_share_peers();

  bool is_stopping() {
    std::scoped_lock locker(m_lock);
    return m_stopping;
  }

  bool is_init_failed() {
    std::scoped_lock locker(m_lock);
    return m_init_failed;
  }

  bool is_failed() {
    std::scoped_lock locker(m_lock);
    return is_failed(locker);
  }

  monotime get_failed_ts() {
    return m_failed_ts.load(std::memory_order_relaxed);
  }

  void set_failed_ts() {
    m_failed_ts.store(clock::now(), std::memory_order_relaxed);
  }

  bool is_blocklisted() {
    std::scoped_lock locker(m_lock);
    return is_blocklisted(locker);
  }

  monotime get_blocklisted_ts() {
    return m_blocklisted_ts.load(std::memory_order_relaxed);
  }

  void set_blocklisted_ts() {
    m_blocklisted_ts.store(clock::now(), std::memory_order_relaxed);
  }

  Peers get_peers() {
    std::scoped_lock locker(m_lock);
    return m_all_peers;
  }

  std::string get_instance_addr() {
    std::scoped_lock locker(m_lock);
    return m_addrs;
  }

  // admin socket helpers
  void mirror_status(Formatter *f);

  void reopen_logs();

private:
  bool is_failed(const std::scoped_lock<ceph::mutex> &locker) const {
    bool failed = m_init_failed;
    if (m_instance_watcher) {
      failed |= m_instance_watcher->is_failed();
    }
    if (m_mirror_watcher) {
      failed |= m_mirror_watcher->is_failed();
    }
    return failed;
  }

  bool is_blocklisted(const std::scoped_lock<ceph::mutex> &locker) const {
    bool blocklisted = false;
    if (m_instance_watcher) {
      blocklisted = m_instance_watcher->is_blocklisted();
    }
    if (m_mirror_watcher) {
      blocklisted |= m_mirror_watcher->is_blocklisted();
    }

    return blocklisted;
  }

  struct SnapListener : public InstanceWatcher::Listener {
    FSMirror *fs_mirror;

    SnapListener(FSMirror *fs_mirror)
      : fs_mirror(fs_mirror) {
    }

    void acquire_directory(std::string_view dir_path, std::string_view peer_uuid) override {
      fs_mirror->handle_acquire_directory(dir_path, peer_uuid);
    }

    void release_directory(std::string_view dir_path, bool purging) override {
      fs_mirror->handle_release_directory(dir_path, purging);
    }

  };

  struct TimestampListener: public Watcher::ErrorListener {
    FSMirror *fs_mirror;
    TimestampListener(FSMirror *fs_mirror)
      : fs_mirror(fs_mirror) {
    }
    void set_blocklisted_ts() {
      fs_mirror->set_blocklisted_ts();
    }
    void set_failed_ts() {
      fs_mirror->set_failed_ts();
    }
  };

  std::atomic<monotime> m_blocklisted_ts;
  std::atomic<monotime> m_failed_ts;
  CephContext *m_cct;
  Filesystem m_filesystem;
  uint64_t m_pool_id;
  ServiceDaemon *m_service_daemon;
  std::vector<const char *> m_args;
  ContextWQ *m_work_queue;

  ceph::mutex m_lock = ceph::make_mutex("cephfs::mirror::fs_mirror");
  SnapListener m_snap_listener;
  TimestampListener m_ts_listener;
  // mirrored directories, each with the uuid of the per-share peer it is
  // mapped to; an empty uuid means the legacy peer
  std::map<std::string, std::string, std::less<>> m_directories;
  Peers m_all_peers; // legacy peers, from the fs map
  Peers m_share_peers; // per-share peers with a running replayer
  std::atomic<bool> m_reload_share_peers{true};
  std::map<Peer, std::unique_ptr<PeerReplayer>> m_peer_replayers;

  RadosRef m_cluster;
  std::string m_addrs;
  librados::IoCtx m_ioctx;
  InstanceWatcher *m_instance_watcher = nullptr;
  MirrorWatcher *m_mirror_watcher = nullptr;

  int m_retval = 0;
  bool m_stopping = false;
  bool m_purge_persisted_sync_stats_on_shutdown = false;
  bool m_init_failed = false;
  Context *m_on_init_finish = nullptr;
  Context *m_on_shutdown_finish = nullptr;

  MirrorAdminSocketHook *m_asok_hook = nullptr;

  MountRef m_mount;

  PerfCounters *m_perf_counters;

  int init_replayer(PeerReplayer *peer_replayer);
  void shutdown_replayer(PeerReplayer *peer_replayer);

  // whether a directory mapped to peer_uuid (empty: the legacy peer) goes to
  // the replayer of peer; call with m_lock held
  bool routes_to(const Peer &peer, std::string_view peer_uuid) const {
    return peer_uuid.empty() ? m_all_peers.count(peer) > 0 : peer.uuid == peer_uuid;
  }
  // start the replayer of peer with the directories routed to it; call with
  // m_lock held
  bool start_replayer(const Peer &peer);
  int load_share_peers(Peers *peers);
  void cleanup();

  void init_instance_watcher(Context *on_finish);
  void handle_init_instance_watcher(int r);

  void init_mirror_watcher();
  void handle_init_mirror_watcher(int r);

  void shutdown_peer_replayers();

  void shutdown_mirror_watcher();
  void handle_shutdown_mirror_watcher(int r);

  void shutdown_instance_watcher();
  void handle_shutdown_instance_watcher(int r);

  void handle_acquire_directory(std::string_view dir_path, std::string_view peer_uuid);
  void handle_release_directory(std::string_view dir_path, bool purging);

  void remove_persisted_sync_stats_by_prefix(std::string_view prefix);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_FS_MIRROR_H
