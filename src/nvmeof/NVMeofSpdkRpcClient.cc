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

#include "NVMeofSpdkRpcClient.h"

#include "include/sock_compat.h"
#include "json_spirit/json_spirit.h"

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <map>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <fcntl.h>

namespace {

constexpr size_t kMaxRpcBytes = 16 * 1024 * 1024;

int remaining_ms(const std::chrono::steady_clock::time_point& deadline)
{
  auto now = std::chrono::steady_clock::now();
  if (now >= deadline) {
    return 0;
  }
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
  return ms > 0 ? static_cast<int>(ms) : 1;
}

bool wait_fd(int fd, short events, const std::chrono::steady_clock::time_point& deadline)
{
  while (true) {
    int timeout = remaining_ms(deadline);
    if (timeout <= 0) {
      errno = ETIMEDOUT;
      return false;
    }
    pollfd pfd{fd, events, 0};
    int rc = poll(&pfd, 1, timeout);
    if (rc > 0) {
      return (pfd.revents & (events | POLLERR | POLLHUP)) != 0;
    }
    if (rc == 0) {
      errno = ETIMEDOUT;
      return false;
    }
    if (errno != EINTR) {
      return false;
    }
  }
}

// Frame one JSON value from a stream that may arrive in several recv()
// chunks. json_spirit::read() cannot distinguish a partial object from a
// malformed one, so the scanner keeps offset, depth, and string state and
// only inspects newly appended bytes.
class JsonFrameScanner {
public:
  size_t complete_length(const std::string& buf)
  {
    if (failed_) {
      return 0;
    }
    if (!begun_) {
      while (pos_ < buf.size() && (buf[pos_] == ' ' || buf[pos_] == '\t' ||
                                   buf[pos_] == '\n' || buf[pos_] == '\r')) {
        ++pos_;
      }
      if (pos_ >= buf.size()) {
        return 0;
      }
      if (buf[pos_] != '{' && buf[pos_] != '[') {
        failed_ = true;
        return 0;
      }
      begun_ = true;
    }

    for (; pos_ < buf.size(); ++pos_) {
      char c = buf[pos_];
      if (in_string_) {
        if (escape_) {
          escape_ = false;
        } else if (c == '\\') {
          escape_ = true;
        } else if (c == '"') {
          in_string_ = false;
        }
        continue;
      }
      if (c == '"') {
        in_string_ = true;
      } else if (c == '{' || c == '[') {
        ++depth_;
      } else if (c == '}' || c == ']') {
        --depth_;
        if (depth_ == 0) {
          return pos_ + 1;
        }
        if (depth_ < 0) {
          failed_ = true;
          return 0;
        }
      }
    }
    return 0;
  }

private:
  size_t pos_ = 0;
  int depth_ = 0;
  bool in_string_ = false;
  bool escape_ = false;
  bool begun_ = false;
  bool failed_ = false;
};

const json_spirit::mValue* find_member(const json_spirit::mObject& obj,
                                       const char* key)
{
  auto it = obj.find(key);
  if (it == obj.end()) {
    return nullptr;
  }
  return &it->second;
}

bool json_string(const json_spirit::mObject& obj, const char* key, std::string& out)
{
  const auto* v = find_member(obj, key);
  if (!v || v->type() != json_spirit::str_type) {
    return false;
  }
  out = v->get_str();
  return true;
}

bool json_uint32(const json_spirit::mValue& v, uint32_t& out)
{
  if (v.type() != json_spirit::int_type) {
    return false;
  }
  if (v.is_uint64()) {
    auto n = v.get_uint64();
    if (n > UINT32_MAX) {
      return false;
    }
    out = static_cast<uint32_t>(n);
    return true;
  }
  auto n = v.get_int64();
  if (n < 0 || n > static_cast<boost::int64_t>(UINT32_MAX)) {
    return false;
  }
  out = static_cast<uint32_t>(n);
  return true;
}

bool parse_bdev_nonces(const json_spirit::mValue& result,
                       std::map<std::string, std::string>& nonces,
                       std::string& err)
{
  if (result.type() != json_spirit::array_type) {
    err = "bdev_get_bdevs result is not an array";
    return false;
  }
  for (const auto& item : result.get_array()) {
    if (item.type() != json_spirit::obj_type) {
      continue;
    }
    const auto& bdev = item.get_obj();
    std::string name;
    if (!json_string(bdev, "name", name)) {
      continue;
    }
    const auto* driver = find_member(bdev, "driver_specific");
    if (!driver || driver->type() != json_spirit::obj_type) {
      continue;
    }
    const auto* rbd = find_member(driver->get_obj(), "rbd");
    if (!rbd || rbd->type() != json_spirit::obj_type) {
      continue;
    }
    std::string nonce;
    if (json_string(rbd->get_obj(), "nonce", nonce) && !nonce.empty()) {
      nonces[name] = nonce;
    }
  }
  return true;
}

bool parse_subsystems(const json_spirit::mValue& result,
                      const std::map<std::string, std::string>& nonces,
                      BeaconSubsystems& out,
                      std::string& err)
{
  if (result.type() != json_spirit::array_type) {
    err = "nvmf_get_subsystems result is not an array";
    return false;
  }

  BeaconSubsystems parsed;
  for (const auto& item : result.get_array()) {
    if (item.type() != json_spirit::obj_type) {
      err = "subsystem entry is not an object";
      return false;
    }
    const auto& sub = item.get_obj();
    BeaconSubsystem bsub;
    if (!json_string(sub, "nqn", bsub.nqn) || bsub.nqn.empty()) {
      err = "subsystem is missing nqn";
      return false;
    }

    const auto* listeners = find_member(sub, "listen_addresses");
    if (listeners && listeners->type() == json_spirit::array_type) {
      for (const auto& ls_val : listeners->get_array()) {
        if (ls_val.type() != json_spirit::obj_type) {
          continue;
        }
        const auto& ls = ls_val.get_obj();
        BeaconListener bls;
        json_string(ls, "adrfam", bls.address_family);
        json_string(ls, "traddr", bls.address);
        json_string(ls, "trsvcid", bls.svcid);
        bsub.listeners.push_back(std::move(bls));
      }
    }

    const auto* namespaces = find_member(sub, "namespaces");
    if (namespaces && namespaces->type() == json_spirit::array_type) {
      for (const auto& ns_val : namespaces->get_array()) {
        if (ns_val.type() != json_spirit::obj_type) {
          continue;
        }
        const auto& ns = ns_val.get_obj();
        BeaconNamespace bns{0, ""};
        const auto* anagrpid = find_member(ns, "anagrpid");
        if (!anagrpid || !json_uint32(*anagrpid, bns.anagrpid) ||
            bns.anagrpid == 0) {
          err = "namespace is missing a valid anagrpid";
          return false;
        }
        std::string bdev_name;
        if (!json_string(ns, "bdev_name", bdev_name)) {
          json_string(ns, "name", bdev_name);
        }
        auto nonce_it = nonces.find(bdev_name);
        if (nonce_it != nonces.end()) {
          bns.nonce = nonce_it->second;
        }
        bsub.namespaces.push_back(std::move(bns));
      }
    }
    parsed.push_back(std::move(bsub));
  }

  out = std::move(parsed);
  return true;
}

} // namespace

NVMeofSpdkRpcClient::NVMeofSpdkRpcClient(std::string socket_path,
                                        std::chrono::milliseconds timeout)
  : socket_path_(std::move(socket_path)),
    timeout_(timeout)
{
}

NVMeofSpdkRpcClient::~NVMeofSpdkRpcClient()
{
  close_socket();
}

void NVMeofSpdkRpcClient::set_timeout(std::chrono::milliseconds timeout)
{
  timeout_ = timeout;
}

void NVMeofSpdkRpcClient::set_error(const std::string& err)
{
  last_error_ = err;
}

void NVMeofSpdkRpcClient::close_socket()
{
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
  recv_buf_.clear();
}

bool NVMeofSpdkRpcClient::ensure_connected(
    const std::chrono::steady_clock::time_point& deadline)
{
  if (fd_ >= 0) {
    return true;
  }

  if (socket_path_.size() >= sizeof(sockaddr_un::sun_path)) {
    set_error("SPDK RPC socket path is too long");
    return false;
  }

  int fd = socket_cloexec(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) {
    set_error(std::string("socket() failed: ") + std::strerror(errno));
    return false;
  }

  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    set_error(std::string("fcntl() failed: ") + std::strerror(errno));
    ::close(fd);
    return false;
  }

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, socket_path_.c_str(), sizeof(addr.sun_path) - 1);

  int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  if (rc < 0 && errno != EINPROGRESS) {
    set_error(std::string("connect(") + socket_path_ + ") failed: " +
              std::strerror(errno));
    ::close(fd);
    return false;
  }
  if (rc < 0) {
    if (!wait_fd(fd, POLLOUT, deadline)) {
      set_error(std::string("connect(") + socket_path_ + ") timed out");
      ::close(fd);
      return false;
    }
    int so_error = 0;
    socklen_t len = sizeof(so_error);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &len) < 0 || so_error) {
      set_error(std::string("connect(") + socket_path_ + ") failed: " +
                std::strerror(so_error ? so_error : errno));
      ::close(fd);
      return false;
    }
  }

  fd_ = fd;
  recv_buf_.clear();
  return true;
}

bool NVMeofSpdkRpcClient::send_all(
    const std::string& payload,
    const std::chrono::steady_clock::time_point& deadline)
{
  size_t sent = 0;
  while (sent < payload.size()) {
    if (!wait_fd(fd_, POLLOUT, deadline)) {
      set_error("timed out writing SPDK JSON-RPC request");
      return false;
    }
    ssize_t n = ::send(fd_, payload.data() + sent, payload.size() - sent,
                       MSG_NOSIGNAL);
    if (n > 0) {
      sent += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
      continue;
    }
    set_error(std::string("send() failed: ") + std::strerror(errno));
    return false;
  }
  return true;
}

bool NVMeofSpdkRpcClient::recv_json(
    std::string& json,
    const std::chrono::steady_clock::time_point& deadline)
{
  JsonFrameScanner scanner;
  while (true) {
    size_t len = scanner.complete_length(recv_buf_);
    if (len > 0) {
      json = recv_buf_.substr(0, len);
      recv_buf_.erase(0, len);
      return true;
    }
    if (recv_buf_.size() > kMaxRpcBytes) {
      set_error("SPDK JSON-RPC response exceeded size limit");
      return false;
    }
    if (!wait_fd(fd_, POLLIN, deadline)) {
      set_error("timed out reading SPDK JSON-RPC response");
      return false;
    }
    char buf[4096];
    ssize_t n = ::recv(fd_, buf, sizeof(buf), 0);
    if (n > 0) {
      recv_buf_.append(buf, static_cast<size_t>(n));
      continue;
    }
    if (n == 0) {
      set_error("SPDK JSON-RPC connection closed");
      return false;
    }
    if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
      continue;
    }
    set_error(std::string("recv() failed: ") + std::strerror(errno));
    return false;
  }
}

bool NVMeofSpdkRpcClient::call(
    const std::string& method,
    json_spirit::mValue& result,
    const std::chrono::steady_clock::time_point& deadline)
{
  if (!ensure_connected(deadline)) {
    return false;
  }

  json_spirit::mObject req;
  req["jsonrpc"] = "2.0";
  req["method"] = method;
  req["id"] = ++request_id_;
  std::string payload = json_spirit::write(req);

  if (!send_all(payload, deadline)) {
    close_socket();
    return false;
  }

  std::string response;
  if (!recv_json(response, deadline)) {
    close_socket();
    return false;
  }

  json_spirit::mValue root;
  if (!json_spirit::read(response, root) || root.type() != json_spirit::obj_type) {
    set_error("failed to parse SPDK JSON-RPC response");
    close_socket();
    return false;
  }

  const auto& obj = root.get_obj();
  const auto* error = find_member(obj, "error");
  if (error) {
    std::string message = "SPDK JSON-RPC error";
    if (error->type() == json_spirit::obj_type) {
      json_string(error->get_obj(), "message", message);
    }
    set_error(method + ": " + message);
    return false;
  }

  const auto* result_val = find_member(obj, "result");
  if (!result_val) {
    set_error(method + ": response is missing result");
    return false;
  }
  result = *result_val;
  last_error_.clear();
  return true;
}

bool NVMeofSpdkRpcClient::get_beacon_subsystems(BeaconSubsystems& out)
{
  auto deadline = std::chrono::steady_clock::now() + timeout_;

  json_spirit::mValue subsystems;
  if (!call("nvmf_get_subsystems", subsystems, deadline)) {
    return false;
  }
  json_spirit::mValue bdevs;
  if (!call("bdev_get_bdevs", bdevs, deadline)) {
    return false;
  }

  std::map<std::string, std::string> nonces;
  std::string err;
  if (!parse_bdev_nonces(bdevs, nonces, err) ||
      !parse_subsystems(subsystems, nonces, out, err)) {
    set_error(err);
    return false;
  }
  last_error_.clear();
  return true;
}
