// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023,2024 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


#ifndef NVMEOFGWMONITORCLIENT_H_
#define NVMEOFGWMONITORCLIENT_H_

#include "auth/Auth.h"
#include "common/async/context_pool.h"
#include "common/Finisher.h"
#include "common/Timer.h"
#include "common/LogClient.h"
#include "common/ceph_time.h"

#include "mon/MonClient.h"
#include "mon/NVMeofGwTypes.h"
#include "osdc/Objecter.h"
#include "messages/MNVMeofGwMap.h"

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>

#include <atomic>
#include <memory>
#include <thread>

class NVMeofGwMonitorClient: public Dispatcher,
		   public md_config_obs_t {
private:
  std::string name;
  std::string pool;
  std::string group;
  std::string gateway_address;
  std::string monitor_address;
  std::string server_cert;
  std::string client_key;
  std::string client_cert;
  grpc::SslCredentialsOptions
              gw_ssl_opts;  // gateway grpc ssl options
  // shared with the timer thread (send_beacon/disconnect_panic); atomic so the
  // two threads need no common lock and `map` stays private to the dispatch thread
  std::atomic<epoch_t> osdmap_epoch; // last awaited osdmap_epoch
  std::atomic<epoch_t> gwmap_epoch;  // last received gw map epoch
  std::atomic<std::chrono::time_point<std::chrono::steady_clock>>
              last_map_time; // used to panic on disconnect
  std::chrono::time_point<std::chrono::steady_clock>
                reset_timestamp; // used to bypass some validations
  std::chrono::time_point<std::chrono::steady_clock>
                start_time; // used to panic on connect

  bool first_beacon = true;
  // written by the dispatch thread, read by the timer thread (connect_panic)
  std::atomic<bool> set_group_id = false;
  // published by the dispatch thread once this gateway appears in the gw map,
  // read by the timer thread (send_beacon) instead of reading `map` directly
  std::atomic<bool> gw_in_map = false;
  uint64_t beacon_sequence = 0;
  BeaconSubsystems prev_beacon_subsystems;
  // written by the dispatch thread, read by the timer thread (send_beacon);
  // tracks cluster features for beacon encoding
  std::atomic<bool> cluster_beacon_diff_included = false;
  // init gw ssl opts
  void init_gw_ssl_opts();

  // returns gateway grpc credentials
  std::shared_ptr<grpc::ChannelCredentials> gw_creds();

protected:
  ceph::async::io_context_pool poolctx;
  MonClient monc;
  std::unique_ptr<Messenger> client_messenger;
  Objecter objecter;
  std::map<NvmeGroupKey, NvmeGwMonClientStates> map;
  ceph::mutex lock = ceph::make_mutex("NVMeofGw::lock");
  // allow beacons to be sent independently of handle_nvmeof_gw_map
  ceph::mutex beacon_lock = ceph::make_mutex("NVMeofGw::beacon_lock");
  // protects the cached subsystem snapshot and refresh thread state
  ceph::mutex subsystem_lock = ceph::make_mutex("NVMeofGw::subsystem_lock");
  SafeTimer timer;

  BeaconSubsystems subsystem_snapshot;
  bool subsystem_refresh_in_flight = false;
  bool subsystem_refresh_stop = false;
  std::thread subsystem_refresh_thread;
  std::shared_ptr<grpc::ClientContext> subsystem_refresh_ctx;

  // Timer state for exact frequency timing
  ceph::mono_clock::time_point next_tick_time;

  int orig_argc;
  const char **orig_argv;

  void send_config_beacon(); 
  void send_beacon();
  void maybe_start_subsystem_refresh();
  void refresh_subsystems();
  void stop_subsystem_refresh();

  // Timer management for exact frequency
  void schedule_next_tick();
  void log_tick_execution_duration(const ceph::mono_clock::time_point& start_time);
 
public:
  NVMeofGwMonitorClient(int argc, const char **argv);
  ~NVMeofGwMonitorClient() override;

  // Dispatcher interface
  Dispatcher::dispatch_result_t ms_dispatch2(const ceph::ref_t<Message>& m) override;
  bool ms_handle_reset(Connection *con) override { return false; }
  void ms_handle_remote_reset(Connection *con) override {}
  bool ms_handle_refused(Connection *con) override { return false; };

  // config observer bits
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {};
  }
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set<std::string> &changed) override {};

  int init();
  void shutdown();
  int main(std::vector<const char *> args);
  void tick();
  void disconnect_panic();

  void handle_nvmeof_gw_map(ceph::ref_t<MNVMeofGwMap> m);

  void connect_panic();
};

#endif

