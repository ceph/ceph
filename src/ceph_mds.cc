// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <pthread.h>

#include <iostream>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <fmt/format.h>

#include "common/async/context_pool.h"
#include "include/ceph_features.h"
#include "include/compat.h"
#include "include/random.h"

#include "common/config.h"
#include "common/config_obs.h"
#include "common/options.h"
#include "common/debug.h"
#include "common/strtol.h"
#include "common/numa.h"
#include "common/perf_counters_collection.h"

#include "mon/MonMap.h"
#include "mds/MDSDaemon.h"

#include "msg/Messenger.h"

#include "common/Timer.h"
#include "common/ceph_argparse.h"
#include "common/common_init.h"
#include "common/errno.h"
#include "common/pick_address.h"
#include "common/Preforker.h"

#include "global/global_init.h"
#include "global/signal_handler.h"
#include "global/pidfile.h"

#include "mon/MonClient.h"

#include "auth/KeyRing.h"

#include "perfglue/heap_profiler.h"

#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds

using std::cerr;
using std::cout;
using std::vector;

static void usage()
{
  cout << "usage: ceph-mds -i <ID> [flags]\n"
       << "  -m monitorip:port\n"
       << "        connect to monitor at given address\n"
       << "  --debug_mds n\n"
       << "        debug MDS level (e.g. 10)\n"
       << std::endl;
  generic_server_usage();
}


// The MDS code reads its options through g_conf(), the context of the
// first daemon. Copy a change made on another daemon of the process
// (config set, central config) there, so that it takes effect.
class ConfigForwarder : public md_config_obs_t {
  CephContext *cct;
public:
  explicit ConfigForwarder(CephContext *c) : cct(c) {}
  std::vector<std::string> get_tracked_keys() const noexcept override {
    static const std::set<std::string_view> own = {
      "name", "cluster", "admin_socket", "log_file", "pid_file", "keyring",
      "key", "keyfile", "public_addr", "public_addrv", "public_bind_addr",
      "cluster_addr", "mds_instances", "host", "chdir", "daemonize",
      "run_dir", "fsid"};
    std::vector<std::string> keys;
    for (const auto& o : ceph_options) {
      if (!own.count(o.name))
        keys.emplace_back(o.name);
    }
    return keys;
  }
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override {
    bool any = false;
    for (const auto& key : changed) {
      std::string val, cur;
      if (conf.get_val(key, &val) < 0 ||
          (g_conf().get_val(key, &cur) == 0 && cur == val))
        continue;
      if (g_conf().set_val(key, val) == 0)
        any = true;
    }
    if (any)
      g_conf().apply_changes(nullptr);
  }
};

struct MDSInstance {
  CephContext *cct = nullptr;
  Messenger *msgr = nullptr;
  std::unique_ptr<MonClient> monc;
  MDSDaemon *mds = nullptr;
  std::unique_ptr<ConfigForwarder> conf_fwd;
  // perf counters of the context before the daemon added its own
  std::set<PerfCounters*> counters_before;
  std::thread runner;
};
static std::vector<MDSInstance> instances;
// guards the daemon and messenger pointers of instances, and stopping
static ceph::mutex instances_lock = ceph::make_mutex("ceph_mds::instances");
static bool process_stopping = false;
static int orig_argc;
static const char **orig_argv;


static void handle_mds_signal(int signum)
{
  std::lock_guard l(instances_lock);
  process_stopping = true;
  for (auto& i : instances) {
    if (i.mds)
      i.mds->handle_signal(signum);
  }
}

static void handle_mds_sighup(int signum)
{
  for (auto& i : instances) {
    if (i.cct)
      i.cct->reopen_logs();
  }
}

// the context of an extra MDS daemon in this process, named <id>.<n>
static CephContext *make_instance_context(std::vector<const char*> args,
                                          const std::string& id)
{
  std::string cluster, conf_file_list;
  env_to_vec(args);
  CephInitParameters iparams = ceph_argparse_early_args(
    args, CEPH_ENTITY_TYPE_MDS, &cluster, &conf_file_list);
  iparams.name.set(CEPH_ENTITY_TYPE_MDS, id);
  CephContext *cct = common_preinit(iparams, CODE_ENVIRONMENT_DAEMON, 0);
  auto& conf = cct->_conf;
  conf->cluster = cluster;
  int r = conf.parse_config_files(
    conf_file_list.empty() ? nullptr : conf_file_list.c_str(), &cerr, 0);
  if (r < 0 && r != -ENOENT) {
    derr << "mds." << id << ": error reading config file: "
         << cpp_strerror(r) << dendl;
    return nullptr;
  }
  conf.parse_env(cct->get_module_type());
  conf.parse_argv(args);
  if (!cct->_log->is_started())
    cct->_log->start();
  if (!conf->no_mon_config) {
    conf.apply_changes(nullptr);
    ceph::async::io_context_pool cp(1);
    MonClient mc_bootstrap(cct, cp);
    r = mc_bootstrap.get_monmap_and_config();
    cp.stop();
    if (r < 0) {
      derr << "mds." << id << ": failed to fetch mon config" << dendl;
      return nullptr;
    }
  }
  conf.apply_changes(nullptr);
  common_init_finish(cct);
  return cct;
}

static Messenger *make_messenger(CephContext *cct)
{
  std::string public_msgr_type = cct->_conf->ms_public_type.empty() ?
    cct->_conf.get_val<std::string>("ms_type") : cct->_conf->ms_public_type;
  Messenger *msgr = Messenger::create(cct, public_msgr_type,
				      entity_name_t::MDS(-1), "mds",
				      Messenger::get_random_nonce());
  if (!msgr)
    return nullptr;
  msgr->set_cluster_protocol(CEPH_MDS_PROTOCOL);

  uint64_t required =
    CEPH_FEATURE_OSDREPLYMUX;

  msgr->set_default_policy(Messenger::Policy::lossy_client(required));
  msgr->set_policy(entity_name_t::TYPE_MON,
                   Messenger::Policy::lossy_client(CEPH_FEATURE_UID |
                                                   CEPH_FEATURE_PGID64));
  msgr->set_policy(entity_name_t::TYPE_MDS,
                   Messenger::Policy::lossless_peer(CEPH_FEATURE_UID));
  msgr->set_policy(entity_name_t::TYPE_CLIENT,
                   Messenger::Policy::stateful_server(0));

  entity_addrvec_t addrs;
  pick_addresses(cct, CEPH_PICK_ADDRESS_PUBLIC, &addrs);
  if (msgr->bindv(addrs) < 0) {
    delete msgr;
    return nullptr;
  }
  return msgr;
}

static std::set<PerfCounters*> registered_counters(CephContext *cct)
{
  std::set<PerfCounters*> counters;
  cct->get_perfcounters_collection()->with_counters([&](const auto& m) {
    for (const auto& [path, ref] : m)
      counters.insert(ref.perf_counters);
  });
  return counters;
}

static MDSDaemon *make_daemon(MDSInstance& i, ceph::async::io_context_pool& ctxpool)
{
  i.counters_before = registered_counters(i.cct);
  i.msgr->start();
  auto mds = new MDSDaemon(i.cct->_conf->name.get_id(), i.msgr, i.monc.get(),
                           ctxpool);
  // in case we have to respawn...
  mds->orig_argc = orig_argc;
  mds->orig_argv = orig_argv;
  mds->restart_alone = instances.size() > 1;
  return mds;
}

// wait for the daemon to stop; if it restarts alone, start a new one
static void run_instance(MDSInstance& i, ceph::async::io_context_pool& ctxpool)
{
  while (true) {
    i.msgr->wait();
    MDSDaemon *old = i.mds;
    {
      std::lock_guard l(old->mds_lock);
      if (!old->is_restarting())
        return;
    }
    old->join_restart_thread();
    old->mds_lock.lock();
    old->mds_lock.unlock();

    std::unique_lock l(instances_lock);
    if (process_stopping)
      return;
    Messenger *old_msgr = i.msgr;
    auto old_monc = std::move(i.monc);
    i.mds = nullptr;
    i.msgr = nullptr;
    l.unlock();

    std::string name = i.cct->_conf->name.to_str();
    if (old->is_clean_shutdown()) {
      delete old;
      delete old_msgr;
      old_monc.reset();
    } else {
      // a failed rank's cache cannot be freed: keep it, minus its counters
      auto now = registered_counters(i.cct);
      for (auto c : now) {
        if (!i.counters_before.count(c))
          i.cct->get_perfcounters_collection()->remove(c);
      }
      (void)old_monc.release();
      dout(0) << name << ": left the stopped rank's cache behind" << dendl;
    }

    Messenger *msgr = make_messenger(i.cct);
    auto monc = std::make_unique<MonClient>(i.cct, ctxpool);
    if (!msgr || monc->build_initial_monmap() < 0) {
      derr << name << ": cannot start again" << dendl;
      delete msgr;
      return;
    }
    i.msgr = msgr;
    i.monc = std::move(monc);
    MDSDaemon *mds = make_daemon(i, ctxpool);
    dout(0) << name << ": starting again at " << msgr->get_myaddrs() << dendl;
    if (mds->init() < 0) {
      derr << name << ": failed to start again" << dendl;
    }
    l.lock();
    i.mds = mds;
    if (process_stopping)
      mds->handle_signal(SIGTERM);
  }
}

int main(int argc, const char **argv)
{
  ceph_pthread_setname("ceph-mds");

  auto args = argv_to_vec(argc, argv);
  const auto orig_args = args;
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  auto cct = global_init(NULL, args,
			 CEPH_ENTITY_TYPE_MDS, CODE_ENVIRONMENT_DAEMON, 0);
  ceph_heap_profiler_init();

  int numa_node = g_conf().get_val<int64_t>("mds_numa_node");
  size_t numa_cpu_set_size = 0;
  cpu_set_t numa_cpu_set;
  if (numa_node >= 0) {
    int r = get_numa_node_cpu_set(numa_node, &numa_cpu_set_size, &numa_cpu_set);
    if (r < 0) {
      dout(1) << __func__ << " unable to determine mds numa node " << numa_node
              << " CPUs" << dendl;
      numa_node = -1;
    } else {
      r = set_cpu_affinity_all_threads(numa_cpu_set_size, &numa_cpu_set);
      if (r < 0) {
        derr << __func__ << " failed to set numa affinity: " << cpp_strerror(r)
        << dendl;
      }
    }
  } else {
    dout(1) << __func__ << " not setting numa affinity" << dendl;
  }
  std::string val, action;
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    if (ceph_argparse_double_dash(args, i)) {
      break;
    }
    else if (ceph_argparse_witharg(args, i, &val, "--hot-standby", (char*)NULL)) {
      dout(0) << "--hot-standby is obsolete and has no effect" << dendl;
    }
    else {
      derr << "Error: can't understand argument: " << *i << "\n" << dendl;
      exit(1);
    }
  }

  Preforker forker;

  // Normal startup
  if (g_conf()->name.has_default_id()) {
    derr << "must specify '-i name' with the ceph-mds instance name" << dendl;
    exit(1);
  }

  if (g_conf()->name.get_id().empty() ||
      (g_conf()->name.get_id()[0] >= '0' && g_conf()->name.get_id()[0] <= '9')) {
    derr << "MDS id '" << g_conf()->name << "' is invalid. "
      "MDS names may not start with a numeric digit." << dendl;
    exit(1);
  }

  if (global_init_prefork(g_ceph_context) >= 0) {
    std::string err;
    int r = forker.prefork(err);
    if (r < 0) {
      cerr << err << std::endl;
      return r;
    }
    if (forker.is_parent()) {
      if (forker.parent_wait(err) != 0) {
        return -ENXIO;
      }
      return 0;
    }
    global_init_postfork_start(g_ceph_context);
  }
  common_init_finish(g_ceph_context);
  global_init_chdir(g_ceph_context);

  const unsigned num_instances = g_conf().get_val<uint64_t>("mds_instances");
  instances.resize(num_instances);
  for (unsigned n = 0; n < num_instances; ++n) {
    auto& i = instances[n];
    if (n == 0) {
      i.cct = g_ceph_context;
    } else {
      std::string id = fmt::format("{}.{}", g_conf()->name.get_id(), n);
      i.cct = make_instance_context(orig_args, id);
      if (!i.cct)
        forker.exit(1);
      i.conf_fwd = std::make_unique<ConfigForwarder>(i.cct);
      i.cct->_conf.add_observer(i.conf_fwd.get());
    }
    i.msgr = make_messenger(i.cct);
    if (!i.msgr)
      forker.exit(1);
    cout << "starting " << i.cct->_conf->name << " at "
         << i.msgr->get_myaddrs() << std::endl;
  }

  // set up signal handlers, now that we've daemonized/forked.
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, handle_mds_sighup);

  // get monmap
  ceph::async::io_context_pool ctxpool(2);
  for (auto& i : instances) {
    i.monc = std::make_unique<MonClient>(i.cct, ctxpool);
    if (i.monc->build_initial_monmap() < 0)
      forker.exit(1);
  }
  global_init_chdir(g_ceph_context);

  // start mds
  orig_argc = argc;
  orig_argv = argv;
  for (auto& i : instances)
    i.mds = make_daemon(i, ctxpool);

  if (g_conf()->daemonize) {
    global_init_postfork_finish(g_ceph_context);
    forker.daemonize();
  }

  for (unsigned n = 0; n < instances.size(); ++n) {
    if (instances[n].mds->init() < 0) {
      for (unsigned m = 0; m < n; ++m)
        instances[m].mds->handle_signal(SIGTERM);
      for (unsigned m = n + 1; m < instances.size(); ++m)
        instances[m].msgr->shutdown();
      for (auto& i : instances)
        i.msgr->wait();
      goto shutdown;
    }
  }

  register_async_signal_handler_oneshot(SIGINT, handle_mds_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_mds_signal);

  if (g_conf()->inject_early_sigterm)
    kill(getpid(), SIGTERM);

  for (auto& i : instances)
    i.runner = std::thread(run_instance, std::ref(i), std::ref(ctxpool));
  for (auto& i : instances)
    i.runner.join();

  unregister_async_signal_handler(SIGHUP, handle_mds_sighup);
  unregister_async_signal_handler(SIGINT, handle_mds_signal);
  unregister_async_signal_handler(SIGTERM, handle_mds_signal);
  shutdown_async_signal_handler();

 shutdown:
  ctxpool.stop();
  // yuck: grab the mds lock, so we can be sure that whoever in *mds
  // called shutdown finishes what they were doing.
  for (auto& i : instances) {
    if (i.mds) {
      i.mds->mds_lock.lock();
      i.mds->mds_lock.unlock();
    }
  }

  pidfile_remove();

  // only delete if it was a clean shutdown (to aid memory leak
  // detection, etc.).  don't bother if it was a suicide.
  for (auto& i : instances) {
    if (i.mds && i.mds->is_clean_shutdown()) {
      delete i.mds;
      delete i.msgr;
      i.monc.reset();
      if (i.conf_fwd)
        i.cct->_conf.remove_observer(i.conf_fwd.get());
      if (i.cct != g_ceph_context)
        i.cct->put();
    }
  }

  // cd on exit, so that gmon.out (if any) goes into a separate directory for each node.
  char s[20];
  snprintf(s, sizeof(s), "gmon/%d", getpid());
  if ((mkdir(s, 0755) == 0) && (chdir(s) == 0)) {
    cerr << "ceph-mds: gmon.out should be in " << s << std::endl;
  }

  return 0;
}
