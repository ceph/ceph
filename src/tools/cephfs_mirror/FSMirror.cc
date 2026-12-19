// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>

#include "common/admin_socket.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/common_init.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "include/stringify.h"
#include "msg/Messenger.h"
#include "FSMirror.h"
#include "PeerReplayer.h"
#include "aio_utils.h"
#include "ServiceDaemon.h"
#include "Utils.h"

#include "common/Cond.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::FSMirror " << __func__

using namespace std;

// Performance Counters
enum {
  l_cephfs_mirror_fs_mirror_first = 5000,
  l_cephfs_mirror_fs_mirror_peers,
  l_cephfs_mirror_fs_mirror_dir_count,
  l_cephfs_mirror_fs_mirror_last,
};

namespace cephfs {
namespace mirror {

namespace {

const std::string SERVICE_DAEMON_DIR_COUNT_KEY("directory_count");
const std::string SERVICE_DAEMON_PEER_INIT_FAILED_KEY("peer_init_failed");

class MirrorAdminSocketCommand {
public:
  virtual ~MirrorAdminSocketCommand() {
  }
  virtual int call(Formatter *f) = 0;
};

class StatusCommand : public MirrorAdminSocketCommand {
public:
  explicit StatusCommand(FSMirror *fs_mirror)
    : fs_mirror(fs_mirror) {
  }

  int call(Formatter *f) override {
    fs_mirror->mirror_status(f);
    return 0;
  }

private:
  FSMirror *fs_mirror;
};

} // anonymous namespace

class MirrorAdminSocketHook : public AdminSocketHook {
public:
  MirrorAdminSocketHook(CephContext *cct, const Filesystem &filesystem, FSMirror *fs_mirror)
    : admin_socket(cct->get_admin_socket()) {
    int r;
    std::string cmd;

    // mirror status format is name@fscid
    cmd = "fs mirror status " + stringify(filesystem.fs_name) + "@" + stringify(filesystem.fscid);
    r = admin_socket->register_command(
      cmd, this, "get filesystem mirror status");
    if (r == 0) {
      commands[cmd] = new StatusCommand(fs_mirror);
    }
  }

  ~MirrorAdminSocketHook() override {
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
  typedef std::map<std::string, MirrorAdminSocketCommand*, std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

FSMirror::FSMirror(CephContext *cct, const Filesystem &filesystem, uint64_t pool_id,
                   ServiceDaemon *service_daemon, std::vector<const char*> args,
                   ContextWQ *work_queue)
  : m_cct(cct),
    m_filesystem(filesystem),
    m_pool_id(pool_id),
    m_service_daemon(service_daemon),
    m_args(args),
    m_work_queue(work_queue),
    m_snap_listener(this),
    m_ts_listener(this),
    m_asok_hook(new MirrorAdminSocketHook(cct, filesystem, this)) {
  m_service_daemon->add_or_update_fs_attribute(m_filesystem.fscid, SERVICE_DAEMON_DIR_COUNT_KEY,
                                               (uint64_t)0);

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror_mirrored_filesystems",
						       {{"filesystem", m_filesystem.fs_name}});
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_fs_mirror_first,
			  l_cephfs_mirror_fs_mirror_last);
  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");
  plb.add_u64(l_cephfs_mirror_fs_mirror_peers,
	      "mirroring_peers", "Mirroring Peers", "mpee", prio);
  plb.add_u64(l_cephfs_mirror_fs_mirror_dir_count,
	      "directory_count", "Directory Count", "dirc", prio);
  m_perf_counters = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(m_perf_counters);
}

FSMirror::~FSMirror() {
  dout(20) << dendl;

  {
    std::scoped_lock locker(m_lock);
    delete m_instance_watcher;
    delete m_mirror_watcher;
  }
  // outside the lock so that in-progress commands can acquire
  // lock and finish executing.
  delete m_asok_hook;
  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);
  if (perf_counters != nullptr) {
    m_cct->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

int FSMirror::init_replayer(PeerReplayer *peer_replayer) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  return peer_replayer->init();
}

void FSMirror::shutdown_replayer(PeerReplayer *peer_replayer) {
  peer_replayer->shutdown();
}

void FSMirror::cleanup() {
  dout(20) << dendl;
  ceph_unmount(m_mount);
  ceph_release(m_mount);
  m_ioctx.close();
  m_cluster.reset();
}

void FSMirror::reopen_logs() {
  std::scoped_lock locker(m_lock);

  if (m_cluster) {
    reinterpret_cast<CephContext *>(m_cluster->cct())->reopen_logs();
  }
  for (auto &[peer, replayer] : m_peer_replayers) {
    replayer->reopen_logs();
  }
}

void FSMirror::init(Context *on_finish) {
  dout(20) << dendl;

  std::scoped_lock locker(m_lock);
  int r = connect(g_ceph_context->_conf->name.to_str(),
                  g_ceph_context->_conf->cluster, &m_cluster, "", "", m_args);
  if (r < 0) {
    m_init_failed = true;
    set_failed_ts();
    on_finish->complete(r);
    return;
  }

  r = m_cluster->ioctx_create2(m_pool_id, m_ioctx);
  if (r < 0) {
    m_init_failed = true;
    set_failed_ts();
    m_cluster.reset();
    derr << ": error accessing local pool (id=" << m_pool_id << "): "
         << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  r = mount(m_cluster, m_filesystem, true, &m_mount);
  if (r < 0) {
    m_init_failed = true;
    set_failed_ts();
    m_ioctx.close();
    m_cluster.reset();
    on_finish->complete(r);
    return;
  }

  m_addrs = m_cluster->get_addrs();
  dout(10) << ": rados addrs=" << m_addrs << dendl;

  init_instance_watcher(on_finish);
}

void FSMirror::shutdown(Context *on_finish, bool purge_persisted_sync_stats) {
  dout(20) << dendl;

  {
    std::scoped_lock locker(m_lock);
    m_stopping = true;
    m_purge_persisted_sync_stats_on_shutdown = purge_persisted_sync_stats;
    if (m_on_init_finish != nullptr) {
      dout(10) << ": delaying shutdown -- init in progress" << dendl;
      m_on_shutdown_finish = new LambdaContext([this, on_finish](int r) {
                                                 if (r < 0) {
                                                   on_finish->complete(0);
                                                   return;
                                                 }
                                                 m_on_shutdown_finish = on_finish;
                                                 shutdown_peer_replayers();
                                               });
      return;
    }

    m_on_shutdown_finish = on_finish;
  }

  shutdown_peer_replayers();
}

void FSMirror::shutdown_peer_replayers() {
  dout(20) << dendl;

  bool purge_persisted_sync_stats = false;
  {
    std::scoped_lock locker(m_lock);
    purge_persisted_sync_stats = m_purge_persisted_sync_stats_on_shutdown;
  }

  for (auto &[peer, peer_replayer] : m_peer_replayers) {
    dout(5) << ": shutting down replayer for peer=" << peer << dendl;
    shutdown_replayer(peer_replayer.get());
  }
  m_peer_replayers.clear();

  if (purge_persisted_sync_stats) {
    remove_persisted_sync_stats_by_prefix(PeerReplayer::sync_stat_omap_prefix(m_filesystem));
  }

  shutdown_mirror_watcher();
}

void FSMirror::init_instance_watcher(Context *on_finish) {
  dout(20) << dendl;

  m_on_init_finish = new LambdaContext([this, on_finish](int r) {
                                         {
                                           std::scoped_lock locker(m_lock);
                                           if (r < 0) {
                                             m_init_failed = true;
                                             set_failed_ts();
                                           }
                                         }
                                         on_finish->complete(r);
                                         if (m_on_shutdown_finish != nullptr) {
                                           m_on_shutdown_finish->complete(r);
                                         }
                                       });

  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_init_instance_watcher>(this);
  m_instance_watcher = InstanceWatcher::create(m_ioctx, m_snap_listener, m_ts_listener, m_work_queue);
  m_instance_watcher->init(ctx);
}

void FSMirror::handle_init_instance_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    std::scoped_lock locker(m_lock);
    if (r < 0) {
      std::swap(on_init_finish, m_on_init_finish);
    }
  }

  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
    return;
  }

  init_mirror_watcher();
}

void FSMirror::init_mirror_watcher() {
  dout(20) << dendl;

  std::scoped_lock locker(m_lock);
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_init_mirror_watcher>(this);
  m_mirror_watcher = MirrorWatcher::create(m_ioctx, this, m_ts_listener, m_work_queue);
  m_mirror_watcher->init(ctx);
}

void FSMirror::handle_init_mirror_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    std::scoped_lock locker(m_lock);
    if (r == 0) {
      std::swap(on_init_finish, m_on_init_finish);
    }
  }

  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
    return;
  }

  m_retval = r; // save errcode for init context callback
  shutdown_instance_watcher();
}

void FSMirror::shutdown_mirror_watcher() {
  dout(20) << dendl;

  std::scoped_lock locker(m_lock);
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_shutdown_mirror_watcher>(this);
  m_mirror_watcher->shutdown(ctx);
}

void FSMirror::handle_shutdown_mirror_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  shutdown_instance_watcher();
}

void FSMirror::shutdown_instance_watcher() {
  dout(20) << dendl;

  std::scoped_lock locker(m_lock);
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_shutdown_instance_watcher>(this);
  m_instance_watcher->shutdown(new C_AsyncCallback<ContextWQ>(m_work_queue, ctx));
}

void FSMirror::handle_shutdown_instance_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  cleanup();

  Context *on_init_finish = nullptr;
  Context *on_shutdown_finish = nullptr;

  {
    std::scoped_lock locker(m_lock);
    std::swap(on_init_finish, m_on_init_finish);
    std::swap(on_shutdown_finish, m_on_shutdown_finish);
  }

  if (on_init_finish != nullptr) {
    on_init_finish->complete(m_retval);
  }
  if (on_shutdown_finish != nullptr) {
    on_shutdown_finish->complete(r);
  }
}

void FSMirror::handle_acquire_directory(string_view dir_path, string_view peer_uuid) {
  dout(5) << ": dir_path=" << dir_path << ", peer_uuid=" << peer_uuid << dendl;

  {
    std::scoped_lock locker(m_lock);
    m_directories.insert_or_assign(std::string(dir_path), std::string(peer_uuid));
    m_service_daemon->add_or_update_fs_attribute(m_filesystem.fscid, SERVICE_DAEMON_DIR_COUNT_KEY,
                                                 static_cast<uint64_t>(m_directories.size()));

    // a directory mapped to a per-share peer that is not loaded yet waits;
    // the peer's replayer picks it up when it starts
    for (auto &[peer, peer_replayer] : m_peer_replayers) {
      if (routes_to(peer, peer_uuid)) {
        dout(10) << ": peer=" << peer << dendl;
        peer_replayer->add_directory(dir_path);
      }
    }
  }
  if (m_perf_counters) {
    m_perf_counters->set(l_cephfs_mirror_fs_mirror_dir_count, m_directories.size());
  }
}

void FSMirror::handle_release_directory(string_view dir_path, bool purging) {
  dout(5) << ": dir_path=" << dir_path << ", purging=" << purging << dendl;

  {
    std::scoped_lock locker(m_lock);
    auto it = m_directories.find(dir_path);
    if (it != m_directories.end()) {
      auto peer_uuid = std::move(it->second);
      m_directories.erase(it);
      m_service_daemon->add_or_update_fs_attribute(m_filesystem.fscid, SERVICE_DAEMON_DIR_COUNT_KEY,
                                                   static_cast<uint64_t>(m_directories.size()));
      for (auto &[peer, peer_replayer] : m_peer_replayers) {
        if (routes_to(peer, peer_uuid)) {
          dout(10) << ": peer=" << peer << dendl;
          peer_replayer->remove_directory(dir_path, purging);
        }
      }
    }
    if (m_perf_counters) {
      m_perf_counters->set(l_cephfs_mirror_fs_mirror_dir_count, m_directories.size());
    }
  }
}

void FSMirror::remove_persisted_sync_stats_by_prefix(std::string_view prefix) {
  std::string prefix_str(prefix);
  dout(5) << ": removing persisted sync stats with prefix=" << prefix_str << dendl;

  // PeerReplayer submits persist/remove via a shallow copy of m_ioctx.
  // Join only stops producer threads; flush outstanding AIOs so a late
  // omap_set cannot recreate keys after the purge below.
  int r = m_ioctx.aio_flush();
  if (r < 0) {
    derr << ": failed to flush outstanding sync-stat AIOs: "
         << cpp_strerror(r) << dendl;
  }

  constexpr uint64_t max_return = 256;
  std::string start_after;
  bool more = true;

  while (more) {
    std::map<std::string, bufferlist> vals;
    r = m_ioctx.omap_get_vals2(CEPHFS_MIRROR_OBJECT, start_after, prefix_str,
                               max_return, &vals, &more);
    if (r == -ENOENT) {
      return;
    }
    if (r < 0) {
      derr << ": failed to list sync stat omap keys: " << cpp_strerror(r) << dendl;
      return;
    }
    if (vals.empty()) {
      return;
    }

    std::set<std::string> keys;
    for (const auto &[key, _] : vals) {
      keys.insert(key);
    }

    r = m_ioctx.omap_rm_keys(CEPHFS_MIRROR_OBJECT, keys);
    if (r < 0) {
      derr << ": failed to remove sync stat omap keys: " << cpp_strerror(r) << dendl;
      return;
    }

    start_after = vals.rbegin()->first;
  }
}

void FSMirror::add_peer(const Peer &peer) {
  dout(10) << ": peer=" << peer << dendl;

  std::scoped_lock locker(m_lock);
  m_all_peers.emplace(peer);
  if (m_peer_replayers.find(peer) != m_peer_replayers.end()) {
    return;
  }

  if (!start_replayer(peer)) {
    return;
  }
  // per-share peers come from the mirror object; support only a single
  // legacy peer
  auto nr_legacy = std::count_if(m_peer_replayers.begin(), m_peer_replayers.end(),
                                 [this](auto &entry) {
                                   return m_all_peers.count(entry.first) > 0;
                                 });
  ceph_assert(nr_legacy == 1);
}

bool FSMirror::start_replayer(const Peer &peer) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  std::set<std::string, std::less<>> directories;
  for (auto &[dir_path, peer_uuid] : m_directories) {
    if (routes_to(peer, peer_uuid)) {
      directories.emplace(dir_path);
    }
  }

  auto replayer = std::make_unique<PeerReplayer>(
    m_cct, this, m_cluster, m_filesystem, peer, directories,
    std::make_shared<librados::IoCtx>(m_ioctx), m_mount, m_service_daemon);
  int r = init_replayer(replayer.get());
  if (r < 0) {
    m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, peer,
                                                   SERVICE_DAEMON_PEER_INIT_FAILED_KEY,
                                                   true);
    return false;
  }
  m_peer_replayers.emplace(peer, std::move(replayer));
  if (m_perf_counters) {
    m_perf_counters->inc(l_cephfs_mirror_fs_mirror_peers);
  }
  return true;
}

void FSMirror::remove_peer(const Peer &peer) {
  dout(10) << ": peer=" << peer << dendl;

  std::unique_ptr<PeerReplayer> replayer;
  {
    std::scoped_lock locker(m_lock);
    m_all_peers.erase(peer);
    auto it = m_peer_replayers.find(peer);
    if (it != m_peer_replayers.end()) {
      replayer = std::move(it->second);
      m_peer_replayers.erase(it);
    }
  }

  if (replayer) {
    dout(5) << ": shutting down replayer for peer=" << peer << dendl;
    shutdown_replayer(replayer.get());
  }
  remove_persisted_sync_stats_by_prefix(PeerReplayer::sync_stat_omap_prefix(m_filesystem, peer));
  if (m_perf_counters) {
    m_perf_counters->dec(l_cephfs_mirror_fs_mirror_peers);
  }
}

int FSMirror::load_share_peers(Peers *peers) {
  constexpr uint64_t max_return = 256;
  std::string start_after;
  bool more = true;

  while (more) {
    std::map<std::string, bufferlist> vals;
    int r = m_ioctx.omap_get_vals2(CEPHFS_MIRROR_OBJECT, start_after,
                                   CEPHFS_MIRROR_PEER_OMAP_PREFIX, max_return,
                                   &vals, &more);
    if (r < 0) {
      return r;
    }
    for (auto &[key, val] : vals) {
      start_after = key;
      auto uuid = key.substr(CEPHFS_MIRROR_PEER_OMAP_PREFIX.size());
      std::string client_name;
      std::string site_name;
      std::string remote_fs_name;
      std::string credential;
      try {
        JSONDecoder jd(val);
        JSONDecoder::decode_json("client_name", client_name, &jd.parser, true);
        JSONDecoder::decode_json("site_name", site_name, &jd.parser, true);
        JSONDecoder::decode_json("remote_fs_name", remote_fs_name, &jd.parser, true);
        JSONDecoder::decode_json("credential", credential, &jd.parser, true);
      } catch (const JSONDecoder::err &e) {
        derr << ": skipping per-share peer " << uuid << ": " << e.what() << dendl;
        continue;
      }
      if (credential != "fs_key") {
        // a super-key needs per-share keys, which nothing mints yet
        derr << ": skipping per-share peer " << uuid << ": unsupported credential "
             << credential << dendl;
        continue;
      }
      // the secret is in config-key, where PeerReplayer::init() reads it, as
      // for a bootstrapped legacy peer
      peers->emplace(uuid, ClusterInfo(client_name, site_name, remote_fs_name));
    }
  }
  return 0;
}

void FSMirror::reload_share_peers() {
  dout(20) << dendl;

  // clear first, so that a change notified during the read sets it again
  m_reload_share_peers = false;

  Peers share_peers;
  int r = load_share_peers(&share_peers);
  if (r < 0) {
    derr << ": failed to load per-share peers: " << cpp_strerror(r) << dendl;
    m_reload_share_peers = true; // tried again by the next update task
    return;
  }

  std::vector<std::pair<Peer, std::unique_ptr<PeerReplayer>>> removed;
  {
    std::scoped_lock locker(m_lock);
    if (m_stopping) {
      return;
    }

    for (auto it = m_share_peers.begin(); it != m_share_peers.end();) {
      if (share_peers.count(*it) > 0) {
        ++it;
        continue;
      }
      auto replayer_it = m_peer_replayers.find(*it);
      if (replayer_it != m_peer_replayers.end()) {
        removed.emplace_back(replayer_it->first, std::move(replayer_it->second));
        m_peer_replayers.erase(replayer_it);
      }
      it = m_share_peers.erase(it);
    }

    for (auto &peer : share_peers) {
      if (m_share_peers.count(peer) > 0) {
        continue;
      }
      dout(10) << ": adding per-share peer=" << peer << dendl;
      // a peer that fails to start is tried again at the next reload
      if (start_replayer(peer)) {
        m_share_peers.emplace(peer);
      }
    }
  }

  for (auto &[peer, replayer] : removed) {
    dout(5) << ": shutting down replayer for per-share peer=" << peer << dendl;
    shutdown_replayer(replayer.get());
    remove_persisted_sync_stats_by_prefix(PeerReplayer::sync_stat_omap_prefix(m_filesystem, peer));
    if (m_perf_counters) {
      m_perf_counters->dec(l_cephfs_mirror_fs_mirror_peers);
    }
  }
}

void FSMirror::mirror_status(Formatter *f) {
  std::scoped_lock locker(m_lock);
  f->open_object_section("status");
  if (is_failed(locker)) {
    f->dump_string("state", "failed");
  } else if (is_blocklisted(locker)) {
    f->dump_string("state", "blocklisted");
  } else {
    // dump rados addr for blocklist test
    f->dump_string("rados_inst", m_addrs);
    f->open_object_section("peers");
    for ([[maybe_unused]] auto &[peer, peer_replayer] : m_peer_replayers) {
      peer.dump(f);
    }
    f->close_section(); // peers
    f->open_object_section("snap_dirs");
    f->dump_int("dir_count", m_directories.size());
    f->close_section(); // snap_dirs
  }
  f->close_section(); // status
}


} // namespace mirror
} // namespace cephfs
