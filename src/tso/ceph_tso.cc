// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include "common/Formatter.h"
#include "common/admin_socket.h"
#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "rados/librados.hpp"
#include "rados/librados_tso.hpp"
#include "tso/TsoDaemonMetrics.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_ceph_tso

namespace {

std::atomic<bool> g_shutdown{false};
std::mutex g_shutdown_mu;
std::condition_variable g_shutdown_cv;

void handle_signal(int signum) {
  derr << "*** Got signal " << sig_str(signum) << " — initiating graceful TSO yield ***" << dendl;
  {
    std::lock_guard<std::mutex> lk(g_shutdown_mu);
    g_shutdown.store(true, std::memory_order_release);
  }
  g_shutdown_cv.notify_all();
}

struct SignalHandlerGuard {
  SignalHandlerGuard() {
    init_async_signal_handler();
    register_async_signal_handler(SIGHUP, sighup_handler);
    register_async_signal_handler_oneshot(SIGINT, handle_signal);
    register_async_signal_handler_oneshot(SIGTERM, handle_signal);
  }
  ~SignalHandlerGuard() {
    unregister_async_signal_handler(SIGHUP, sighup_handler);
    unregister_async_signal_handler(SIGINT, handle_signal);
    unregister_async_signal_handler(SIGTERM, handle_signal);
    shutdown_async_signal_handler();
  }
};

std::string build_default_member_id(const std::string& entity_name) {
  char hbuf[128] = {};
  if (::gethostname(hbuf, sizeof(hbuf) - 1) != 0) {
    std::strncpy(hbuf, "host", sizeof(hbuf) - 1);
  }
  return entity_name + "-" + std::string(hbuf) + "-" + std::to_string(::getpid());
}

bool is_wildcard_bind(const std::string& addr) {
  return addr.rfind("0.0.0.0:", 0) == 0 ||
         addr.rfind("*:", 0) == 0 ||
         addr.rfind("[::]:", 0) == 0;
}

class TsoAdminSocketHook : public AdminSocketHook {
 public:
  explicit TsoAdminSocketHook(rados::tso::Server* server) : server_(server) {}

  int call(std::string_view command,
           const cmdmap_t& cmdmap,
           const ceph::buffer::list&,
           ceph::Formatter* f,
           std::ostream& errss,
           ceph::buffer::list& out) override {
    if (command == "tso status") {
      auto st = server_->stats();
      f->open_object_section("tso_daemon");
      f->dump_string("domain", server_->domain());
      f->dump_string("member_id", server_->member_id());
      f->dump_unsigned("instance_id", server_->instance_id());
      f->dump_bool("is_active_leader", st.is_active_leader);
      f->dump_unsigned("active_epoch", st.active_epoch);
      f->dump_unsigned("known_epoch", st.known_epoch);
      f->dump_string("advertise_addr", st.advertise_addr);
      f->dump_string("known_active_addr", st.known_active_addr);
      f->dump_unsigned("next_ts", st.next_ts);
      f->dump_unsigned("upper_ts", st.upper_ts);
      f->dump_unsigned("next_seq", st.next_seq);
      f->dump_unsigned("seq_upper", st.seq_upper);
      f->dump_unsigned("tso_served", st.tso_served);
      f->dump_unsigned("read_ts_served", st.read_ts_served);
      f->dump_unsigned("seq_served", st.seq_served);
      f->dump_unsigned("udp_batches", st.udp_batches);
      f->dump_unsigned("udp_packets", st.udp_packets);
      f->dump_unsigned("udp_threads", st.udp_threads);
      f->dump_bool("auth_required", st.auth_required);
      f->dump_unsigned("auth_key_id", st.auth_key_id);
      f->dump_unsigned("auth_requests", st.auth_requests);
      f->dump_unsigned("auth_bad_tag", st.auth_bad_tag);
      f->dump_unsigned("auth_unknown_key", st.auth_unknown_key);
      f->dump_unsigned("auth_v1_refused", st.auth_v1_refused);
      f->dump_unsigned("auth_v2_refused", st.auth_v2_refused);
      TsoDaemonMetrics::dump_beacon_status(st, f);
      f->close_section();
      return 0;
    }
    errss << "unknown command: " << command;
    return -ENOSYS;
  }

 private:
  rados::tso::Server* server_;
};

void usage() {
  std::cout << "usage: ceph-tso [options]\n"
            << "options:\n"
            << "  --domain <name>           TSO election domain (default: default)\n"
            << "  --bind-addr <host:port>   Dual-stack IPv4/IPv6 bind address (default: 0.0.0.0:9280)\n"
            << "  --advertise-addr <addr>   Address advertised to ceph-mon and clients\n"
            << "  --member-id <id>          Unique TSO member id (default: <entity>-<host>-<pid>)\n"
            << "  --eligible <true|false>   Leader election eligibility (default: true)\n"
            << "  --lease-ttl-ms <ms>       lease TTL in ms (default: 3000)\n"
            << "  --window-ms <ms>          Disjoint TSO window span in ms (default: 30000)\n"
            << "  --seq-window <N>          Disjoint monotonic sequence window (default: 10000000000)\n"
            << "  --heartbeat-ms <ms>       MON keepalive beacon interval in ms (default: 500)\n"
            << "  --udp-threads <N>         Number of SO_REUSEPORT UDP reactor threads (default: 4)\n"
            << std::endl;
  generic_server_usage();
}

} // anonymous namespace

int main(int argc, char** argv) {
  auto args = argv_to_vec(argc, argv);
  if (ceph_argparse_need_usage(args)) {
    usage();
    return 0;
  }

  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_DAEMON, 0);

  auto apply_cli_opt = [&](const char* key, const std::string& v) -> bool {
    std::stringstream errss;
    int r = cct->_conf.set_val(key, v, &errss);
    if (r < 0) {
      std::cerr << "ceph-tso: invalid value for " << key << "='" << v << "': "
                << errss.str() << std::endl;
      return false;
    }
    return true;
  };

  std::string val;
  for (auto i = args.begin(); i != args.end();) {
    if (ceph_argparse_double_dash(args, i)) {
      break;
    } else if (ceph_argparse_witharg(args, i, &val, "--domain", (char*)nullptr)) {
      if (!apply_cli_opt("tso_domain", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--bind-addr", (char*)nullptr)) {
      if (!apply_cli_opt("tso_bind_addr", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--advertise-addr", (char*)nullptr)) {
      if (!apply_cli_opt("tso_advertise_addr", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--member-id", (char*)nullptr)) {
      if (!apply_cli_opt("tso_member_id", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--eligible", (char*)nullptr)) {
      if (!apply_cli_opt("tso_eligible", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--lease-ttl-ms", (char*)nullptr)) {
      if (!apply_cli_opt("tso_lease_ttl_ms", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--window-ms", (char*)nullptr)) {
      if (!apply_cli_opt("tso_window_ms", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--seq-window", (char*)nullptr)) {
      if (!apply_cli_opt("tso_seq_window", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--heartbeat-ms", (char*)nullptr)) {
      if (!apply_cli_opt("tso_heartbeat_ms", val)) return 1;
    } else if (ceph_argparse_witharg(args, i, &val, "--udp-threads", (char*)nullptr)) {
      if (!apply_cli_opt("tso_udp_threads", val)) return 1;
    } else {
      ++i;
    }
  }
  cct->_conf.apply_changes(nullptr);
  common_init_finish(g_ceph_context);

  SignalHandlerGuard sig_guard;

  librados::Rados rados;
  int r = rados.init_with_context(g_ceph_context);
  if (r < 0) {
    derr << "rados.init_with_context failed: " << r << dendl;
    return 1;
  }
  r = rados.connect();
  if (r < 0) {
    derr << "rados.connect failed: " << r << dendl;
    return 1;
  }

  rados::tso::ServerConfig cfg;
  cfg.domain = g_conf().get_val<std::string>("tso_domain");
  cfg.member_id = g_conf().get_val<std::string>("tso_member_id");
  if (cfg.member_id.empty()) {
    cfg.member_id = build_default_member_id(g_conf()->name.to_str());
  }
  cfg.bind_addr = g_conf().get_val<std::string>("tso_bind_addr");
  cfg.advertise_addr = g_conf().get_val<std::string>("tso_advertise_addr");
  cfg.eligible = g_conf().get_val<bool>("tso_eligible");
  cfg.lease_ttl_ms = g_conf().get_val<uint64_t>("tso_lease_ttl_ms");
  cfg.window_ms = g_conf().get_val<uint64_t>("tso_window_ms");
  cfg.seq_window = g_conf().get_val<uint64_t>("tso_seq_window");
  cfg.heartbeat_ms = g_conf().get_val<uint64_t>("tso_heartbeat_ms");
  cfg.udp_threads = static_cast<uint32_t>(g_conf().get_val<uint64_t>("tso_udp_threads"));
  cfg.step_down = g_conf().get_val<bool>("tso_step_down");

  if (cfg.advertise_addr.empty() && is_wildcard_bind(cfg.bind_addr)) {
    derr << "warning: binding wildcard address " << cfg.bind_addr
         << " without --advertise-addr / tso_advertise_addr; advertising loopback "
         << "(set --advertise-addr to a routable IP:port for multi-node clusters)" << dendl;
  }

  rados::tso::Server server(&rados, cfg);
  r = server.start();
  if (r < 0) {
    derr << "rados::tso::Server::start failed: " << r << " (" << server.start_error() << ")"
         << dendl;
    rados.shutdown();
    return 1;
  }

  dout(1) << "ceph-tso started: domain=" << server.domain()
          << " member_id=" << server.member_id()
          << " instance_id=" << server.instance_id()
          << " advertise_addr=" << server.advertise_addr()
          << " udp_threads=" << server.stats().udp_threads
          << " lease_ttl_ms=" << cfg.lease_ttl_ms
          << " window_ms=" << cfg.window_ms
          << " seq_window=" << cfg.seq_window << dendl;

  // perf counters ("tso" in `perf dump`) and the mgr's service map
  TsoDaemonMetrics metrics(g_ceph_context, &rados, &server);
  metrics.start();

  AdminSocket* asok = g_ceph_context->get_admin_socket();
  std::unique_ptr<TsoAdminSocketHook> asok_hook;
  if (asok) {
    asok_hook = std::make_unique<TsoAdminSocketHook>(&server);
    asok->register_command(
        "tso status", asok_hook.get(),
        "show local ceph-tso daemon leadership, window bounds, and packet counters");
  }

  {
    std::unique_lock<std::mutex> lk(g_shutdown_mu);
    g_shutdown_cv.wait(lk, []() { return g_shutdown.load(std::memory_order_acquire); });
  }

  if (asok && asok_hook) {
    asok->unregister_commands(asok_hook.get());
  }

  dout(1) << "ceph-tso stopping and yielding lease to ceph-mon..." << dendl;
  server.stop();
  metrics.stop();

  rados.shutdown();
  dout(1) << "ceph-tso stopped cleanly" << dendl;
  return 0;
}
