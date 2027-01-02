// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef NVMEOFSPDKRPCCLIENT_H_
#define NVMEOFSPDKRPCCLIENT_H_

#include "json_spirit/json_spirit.h"
#include "mon/NVMeofGwTypes.h"

#include <chrono>
#include <cstdint>
#include <string>

// Direct SPDK JSON-RPC client used by the monitor client to collect
// beacon subsystem state without going through the gateway gRPC server.
class NVMeofSpdkRpcClient {
public:
  NVMeofSpdkRpcClient(std::string socket_path,
                      std::chrono::milliseconds timeout);
  ~NVMeofSpdkRpcClient();

  NVMeofSpdkRpcClient(const NVMeofSpdkRpcClient&) = delete;
  NVMeofSpdkRpcClient& operator=(const NVMeofSpdkRpcClient&) = delete;

  // Fill out with the current SPDK subsystems, listeners, ANA group ids,
  // and RBD cluster nonces. Returns false if the socket is missing, the
  // RPC times out, or the response cannot be parsed.
  bool get_beacon_subsystems(BeaconSubsystems& out);

  void set_timeout(std::chrono::milliseconds timeout);
  const std::string& last_error() const { return last_error_; }

private:
  bool call(const std::string& method, json_spirit::mValue& result,
            const std::chrono::steady_clock::time_point& deadline);
  bool ensure_connected(const std::chrono::steady_clock::time_point& deadline);
  bool send_all(const std::string& payload,
                const std::chrono::steady_clock::time_point& deadline);
  bool recv_json(std::string& json,
                 const std::chrono::steady_clock::time_point& deadline);
  void close_socket();
  void set_error(const std::string& err);

  std::string socket_path_;
  std::chrono::milliseconds timeout_;
  int fd_ = -1;
  uint64_t request_id_ = 0;
  std::string recv_buf_;
  std::string last_error_;
};

#endif
