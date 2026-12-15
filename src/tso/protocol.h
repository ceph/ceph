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

#ifndef CEPH_TSO_PROTOCOL_H
#define CEPH_TSO_PROTOCOL_H

#include "rados/librados.h"
#include "rados/librados_tso.hpp"
#include "tso/auth.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <sstream>
#include <string>
#include <sys/random.h>
#include <time.h>
#include <vector>

namespace rados::tso::detail {

constexpr uint32_t TSO_MAGIC = 0x54534F31U; // "TSO1"
constexpr uint8_t TSO_PROTO_VERSION = 1;
// Authenticated protocol (domains with auth_required): one format for UDP and
// TCP, see TsoV2Request / TsoV2Response.
constexpr uint8_t TSO_PROTO_VERSION_AUTH = 2;

// Explicit little-endian wire sizes (cross-architecture & strict-alignment safe)
constexpr size_t kTsoReqWireSize = 32;
constexpr size_t kTsoRespWireSize = 40;
constexpr size_t kTsoUdpReqWireSize = 40;
constexpr size_t kTsoUdpRespWireSize = 48;
constexpr size_t kMaxRedirectLen = 256;
// Version 2: request and reply are 64 bytes (the reply then carries the
// redirect string); the tag is the last 16 of them and covers the 48 before.
constexpr size_t kTsoV2WireSize = 64;
constexpr size_t kTsoV2TagOffset = 48;
static_assert(kTsoV2TagOffset + kTsoTagLen == kTsoV2WireSize);

// Hard sanity ceiling below bit 62 so signed 64-bit parsing and shifts never overflow.
// In addition, TsoServer strictly rejects any req.min_ts >= upper_ts_ so clients can
// never advance a domain's timestamp timeline ahead of MON-committed windows.
constexpr uint64_t kMaxSafeTsoStamp = (1ULL << 62);

enum TsoOp : uint8_t {
  TSO_OP_ALLOC_TS = 1,
  TSO_OP_ALLOC_SEQ = 2,
  TSO_OP_PING = 3,
  TSO_OP_ALLOC_READ_TS = 4,
};

enum TsoStatus : uint8_t {
  TSO_OK = 0,
  TSO_NOT_LEADER = 1,
  TSO_LEASE_EXPIRED = 2,
  TSO_WINDOW_EXHAUSTED = 3,
  TSO_ERR_BAD_REQ = 4,
  TSO_ERR_UNSUPPORTED_VERSION = 5,
  // Version 2 only: the request's key id is neither the daemon's current nor
  // its previous one. Tagged under the current key; the client cannot check
  // that tag unless it already has that key, so it only takes this as a hint
  // to fetch its key from the monitor again.
  TSO_ERR_KEY_UNKNOWN = 6,
};

// Naturally aligned in-memory protocol structs; always serialized/deserialized
// via explicit little-endian wire codecs below (zero packed-member UB, big-endian safe).
struct TsoRequest {
  uint32_t magic = TSO_MAGIC;
  uint8_t version = TSO_PROTO_VERSION;
  uint8_t op = TSO_OP_ALLOC_TS;
  uint16_t flags = 0;
  uint32_t batch_size = 1;
  uint32_t reserved = 0;
  uint64_t expected_epoch = 0;
  uint64_t min_ts = 0;
};

struct TsoResponse {
  uint32_t magic = TSO_MAGIC;
  uint8_t version = TSO_PROTO_VERSION;
  uint8_t status = TSO_OK;
  uint16_t redirect_len = 0;
  uint32_t count = 0;
  uint32_t reserved = 0;
  uint64_t epoch = 0;
  uint64_t base_val = 0;
  uint64_t upper_val = 0;
};

struct TsoUdpRequest {
  TsoRequest req;
  uint64_t req_id = 0;
};

struct TsoUdpResponse {
  TsoResponse resp;
  uint64_t req_id = 0;
};

// Version 2 request (64 bytes): the 32 bytes of TsoRequest with version 2 and
// `reserved` holding the key id, then req_id, client_id and the tag over
// 'Q' || bytes 0..47.
struct TsoV2Request {
  TsoRequest req;      // req.reserved = key id
  uint64_t req_id = 0;
  uint64_t client_id = 0;
};

// Version 2 reply (64 bytes + redirect): the 40 bytes of TsoResponse with
// version 2 and `reserved` holding the daemon's current key id, then the
// echoed req_id and the tag over 'R' || op of the request || bytes 0..47 ||
// redirect, made with the key of the request (or, for TSO_ERR_KEY_UNKNOWN,
// the current one).
struct TsoV2Response {
  TsoResponse resp;    // resp.reserved = daemon's current key id
  uint64_t req_id = 0;
};

inline void put_le16(uint8_t* p, uint16_t v) {
  p[0] = static_cast<uint8_t>(v & 0xFFU);
  p[1] = static_cast<uint8_t>((v >> 8) & 0xFFU);
}

inline void put_le32(uint8_t* p, uint32_t v) {
  p[0] = static_cast<uint8_t>(v & 0xFFU);
  p[1] = static_cast<uint8_t>((v >> 8) & 0xFFU);
  p[2] = static_cast<uint8_t>((v >> 16) & 0xFFU);
  p[3] = static_cast<uint8_t>((v >> 24) & 0xFFU);
}

inline void put_le64(uint8_t* p, uint64_t v) {
  for (int i = 0; i < 8; ++i) {
    p[i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFFU);
  }
}

inline uint16_t get_le16(const uint8_t* p) {
  return static_cast<uint16_t>(p[0]) | (static_cast<uint16_t>(p[1]) << 8);
}

inline uint32_t get_le32(const uint8_t* p) {
  return static_cast<uint32_t>(p[0]) |
         (static_cast<uint32_t>(p[1]) << 8) |
         (static_cast<uint32_t>(p[2]) << 16) |
         (static_cast<uint32_t>(p[3]) << 24);
}

inline uint64_t get_le64(const uint8_t* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= (static_cast<uint64_t>(p[i]) << (i * 8));
  }
  return v;
}

inline void encode_request(const TsoRequest& r, uint8_t out[kTsoReqWireSize]) {
  put_le32(out + 0, r.magic);
  out[4] = r.version;
  out[5] = r.op;
  put_le16(out + 6, r.flags);
  put_le32(out + 8, r.batch_size);
  put_le32(out + 12, r.reserved);
  put_le64(out + 16, r.expected_epoch);
  put_le64(out + 24, r.min_ts);
}

inline void decode_request(const uint8_t in[kTsoReqWireSize], TsoRequest& r) {
  r.magic = get_le32(in + 0);
  r.version = in[4];
  r.op = in[5];
  r.flags = get_le16(in + 6);
  r.batch_size = get_le32(in + 8);
  r.reserved = get_le32(in + 12);
  r.expected_epoch = get_le64(in + 16);
  r.min_ts = get_le64(in + 24);
}

inline void encode_response(const TsoResponse& r, uint8_t out[kTsoRespWireSize]) {
  put_le32(out + 0, r.magic);
  out[4] = r.version;
  out[5] = r.status;
  put_le16(out + 6, r.redirect_len);
  put_le32(out + 8, r.count);
  put_le32(out + 12, r.reserved);
  put_le64(out + 16, r.epoch);
  put_le64(out + 24, r.base_val);
  put_le64(out + 32, r.upper_val);
}

inline void decode_response(const uint8_t in[kTsoRespWireSize], TsoResponse& r) {
  r.magic = get_le32(in + 0);
  r.version = in[4];
  r.status = in[5];
  r.redirect_len = get_le16(in + 6);
  r.count = get_le32(in + 8);
  r.reserved = get_le32(in + 12);
  r.epoch = get_le64(in + 16);
  r.base_val = get_le64(in + 24);
  r.upper_val = get_le64(in + 32);
}

inline void encode_udp_request(const TsoUdpRequest& u, uint8_t out[kTsoUdpReqWireSize]) {
  encode_request(u.req, out);
  put_le64(out + kTsoReqWireSize, u.req_id);
}

inline void decode_udp_request(const uint8_t in[kTsoUdpReqWireSize], TsoUdpRequest& u) {
  decode_request(in, u.req);
  u.req_id = get_le64(in + kTsoReqWireSize);
}

inline void encode_udp_response(const TsoUdpResponse& u, uint8_t out[kTsoUdpRespWireSize]) {
  encode_response(u.resp, out);
  put_le64(out + kTsoRespWireSize, u.req_id);
}

inline void decode_udp_response(const uint8_t in[kTsoUdpRespWireSize], TsoUdpResponse& u) {
  decode_response(in, u.resp);
  u.req_id = get_le64(in + kTsoRespWireSize);
}

inline void encode_v2_request(const TsoV2Request& r, uint8_t out[kTsoV2WireSize]) {
  encode_request(r.req, out);
  put_le64(out + 32, r.req_id);
  put_le64(out + 40, r.client_id);
  std::memset(out + kTsoV2TagOffset, 0, kTsoTagLen);
}

inline void decode_v2_request(const uint8_t in[kTsoV2WireSize], TsoV2Request& r) {
  decode_request(in, r.req);
  r.req_id = get_le64(in + 32);
  r.client_id = get_le64(in + 40);
}

inline void encode_v2_response(const TsoV2Response& r, uint8_t out[kTsoV2WireSize]) {
  encode_response(r.resp, out);
  put_le64(out + kTsoRespWireSize, r.req_id);
  std::memset(out + kTsoV2TagOffset, 0, kTsoTagLen);
}

inline void decode_v2_response(const uint8_t in[kTsoV2WireSize], TsoV2Response& r) {
  decode_response(in, r.resp);
  r.req_id = get_le64(in + kTsoRespWireSize);
}

inline void request_tag(const HmacKey& kc, const uint8_t wire[kTsoV2WireSize],
                        uint8_t tag[kTsoTagLen]) {
  static const uint8_t ctx = 'Q';
  uint8_t mac[32];
  hmac_sha256(kc, &ctx, 1, wire, kTsoV2TagOffset, nullptr, 0, mac);
  std::memcpy(tag, mac, kTsoTagLen);
}

inline void sign_request(const HmacKey& kc, uint8_t wire[kTsoV2WireSize]) {
  request_tag(kc, wire, wire + kTsoV2TagOffset);
}

inline bool verify_request(const HmacKey& kc, const uint8_t wire[kTsoV2WireSize]) {
  uint8_t tag[kTsoTagLen];
  request_tag(kc, wire, tag);
  return tag_equal(tag, wire + kTsoV2TagOffset);
}

inline void reply_tag(const HmacKey& kc, uint8_t req_op, const uint8_t wire[kTsoV2WireSize],
                      const void* redir, size_t redir_len, uint8_t tag[kTsoTagLen]) {
  const uint8_t ctx[2] = {'R', req_op};
  uint8_t mac[32];
  hmac_sha256(kc, ctx, 2, wire, kTsoV2TagOffset, redir, redir_len, mac);
  std::memcpy(tag, mac, kTsoTagLen);
}

inline void sign_reply(const HmacKey& kc, uint8_t req_op, uint8_t* wire,
                       const void* redir, size_t redir_len) {
  reply_tag(kc, req_op, wire, redir, redir_len, wire + kTsoV2TagOffset);
}

inline bool verify_reply(const HmacKey& kc, uint8_t req_op, const uint8_t* wire,
                         const void* redir, size_t redir_len) {
  uint8_t tag[kTsoTagLen];
  reply_tag(kc, req_op, wire, redir, redir_len, tag);
  return tag_equal(tag, wire + kTsoV2TagOffset);
}

// Whether `buf` (len bytes: a whole datagram, or on TCP the 64 bytes and the
// redirect) is the version 2 reply to request `req_id` of type `op`, tagged
// with `kc`. Fills resp / redir only then.
inline bool check_v2_reply(const HmacKey& kc, uint8_t op, uint64_t req_id,
                           const uint8_t* buf, size_t len,
                           TsoResponse& resp, std::string& redir) {
  if (len < kTsoV2WireSize) return false;
  TsoV2Response v;
  decode_v2_response(buf, v);
  if (v.resp.magic != TSO_MAGIC || v.resp.version != TSO_PROTO_VERSION_AUTH ||
      v.req_id != req_id || v.resp.redirect_len > kMaxRedirectLen ||
      len != kTsoV2WireSize + v.resp.redirect_len) {
    return false;
  }
  if (!verify_reply(kc, op, buf, buf + kTsoV2WireSize, v.resp.redirect_len)) {
    return false;
  }
  resp = v.resp;
  redir.assign(reinterpret_cast<const char*>(buf + kTsoV2WireSize), v.resp.redirect_len);
  return true;
}

// 64 bits from the kernel's random source (request id seeds). Falls back to
// the clock only if getrandom() is unavailable.
inline uint64_t random_u64() {
  uint64_t v = 0;
  size_t got = 0;
  while (got < sizeof(v)) {
    ssize_t n = ::getrandom(reinterpret_cast<uint8_t*>(&v) + got, sizeof(v) - got, 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      using namespace std::chrono;
      return v ^ static_cast<uint64_t>(steady_clock::now().time_since_epoch().count()) ^
             (static_cast<uint64_t>(::getpid()) << 40);
    }
    got += static_cast<size_t>(n);
  }
  return v;
}

// Key material that comes with a domain's state from the monitor: the domain
// keys (in a `tso beacon` reply only) or a client key (`tso client-key`).
// Never part of DomainSnapshot, which is public.
struct DomainAuth {
  bool have_key = false;
  uint8_t key[kTsoKeyLen] = {};
  uint64_t key_id = 0;
  bool have_prev_key = false;
  uint8_t prev_key[kTsoKeyLen] = {};
  uint64_t prev_key_id = 0;
  bool have_client_key = false;
  uint8_t client_key[kTsoKeyLen] = {};
  uint64_t client_id = 0;

  DomainAuth() = default;
  DomainAuth(const DomainAuth&) = delete;
  DomainAuth& operator=(const DomainAuth&) = delete;
  ~DomainAuth() { clear(); }
  void clear() {
    OPENSSL_cleanse(key, sizeof(key));
    OPENSSL_cleanse(prev_key, sizeof(prev_key));
    OPENSSL_cleanse(client_key, sizeof(client_key));
    have_key = have_prev_key = have_client_key = false;
    key_id = prev_key_id = client_id = 0;
  }
};

inline void cleanse_string(std::string& s) {
  if (!s.empty()) {
    OPENSSL_cleanse(s.data(), s.size());
  }
  s.clear();
}

inline uint64_t now_wall_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

inline uint64_t now_mono_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count());
}

// CLOCK_BOOTTIME: monotonic, and keeps counting while the machine is
// suspended (steady_clock does not), so a lease deadline taken from it never
// outlives the lease across a suspend. The daemon's lease clock.
inline uint64_t now_boot_ms() {
  struct timespec ts;
  ::clock_gettime(CLOCK_BOOTTIME, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000ULL +
         static_cast<uint64_t>(ts.tv_nsec) / 1000000ULL;
}

inline uint64_t now_mono_ns() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count());
}

inline void atomic_fetch_max(std::atomic<uint64_t>& target, uint64_t val) {
  uint64_t cur = target.load(std::memory_order_relaxed);
  if (cur >= val) {
    return;
  }
  cur = target.load(std::memory_order_acquire);
  while (cur < val && !target.compare_exchange_weak(
                          cur, val, std::memory_order_acq_rel, std::memory_order_acquire)) {
  }
}

// Adapter over public librados C++ or C handles (requires ZERO private librados internals).
struct MonChannel {
  librados::Rados* cxx = nullptr;
  rados_t c = nullptr;

  bool valid() const { return cxx != nullptr || c != nullptr; }

  uint64_t instance_id() const {
    if (cxx) {
      return cxx->get_instance_id();
    }
    if (c) {
      return ::rados_get_instance_id(c);
    }
    return 0;
  }

  // out_status, if given, receives the monitor's status string (the error
  // message when r < 0).
  int mon_command(const std::string& cmd, std::string& out_json,
                  std::string* out_status = nullptr) const {
    out_json.clear();
    if (out_status) out_status->clear();
    if (cxx) {
      ceph::bufferlist inbl, outbl;
      std::string outs;
      int r = cxx->mon_command(std::string(cmd), std::move(inbl), &outbl, &outs);
      if (out_status) *out_status = std::move(outs);
      if (r >= 0) {
        out_json.assign(outbl.c_str(), outbl.length());
      }
      // The reply may carry key material (tso beacon, tso client-key): do not
      // leave it behind in freed memory.
      if (outbl.length() > 0) {
        OPENSSL_cleanse(outbl.c_str(), outbl.length());
      }
      return r < 0 ? r : 0;
    }
    if (c) {
      const char* cmds[1] = {cmd.c_str()};
      char* outbuf = nullptr;
      size_t outlen = 0;
      char* outs = nullptr;
      size_t outslen = 0;
      int r = ::rados_mon_command(c, cmds, 1, nullptr, 0,
                                  &outbuf, &outlen, &outs, &outslen);
      if (outbuf && outlen > 0) {
        out_json.assign(outbuf, outlen);
      }
      if (out_status && outs && outslen > 0) {
        out_status->assign(outs, outslen);
      }
      if (outbuf) {
        if (outlen > 0) OPENSSL_cleanse(outbuf, outlen);
        ::rados_buffer_free(outbuf);
      }
      if (outs) ::rados_buffer_free(outs);
      return r;
    }
    return -EINVAL;
  }
};

// RFC 8259 compliant JSON string escaping (including all control bytes < 0x20).
inline std::string json_escape(const std::string& in) {
  std::string out;
  out.reserve(in.size() + 8);
  for (unsigned char c : in) {
    switch (c) {
      case '"':  out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\b': out += "\\b"; break;
      case '\f': out += "\\f"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (c < 0x20U) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
          out += buf;
        } else {
          out.push_back(static_cast<char>(c));
        }
        break;
    }
  }
  return out;
}

// Depth-aware flat JSON field extractor for TSODomainState replies
// (reads depth-1 keys only, skipping nested "standbys"/"members" arrays).
inline bool parse_domain_json(const std::string& json, DomainSnapshot& out,
                              DomainAuth* auth = nullptr) {
  out = DomainSnapshot{};
  if (auth) auth->clear();
  int brace_depth = 0;
  int bracket_depth = 0;
  size_t i = 0;
  const size_t n = json.size();
  bool recognized = false;

  auto skip_ws = [&]() {
    while (i < n && (json[i] == ' ' || json[i] == '\t' || json[i] == '\r' || json[i] == '\n')) {
      ++i;
    }
  };

  auto read_string = [&](std::string& s) -> bool {
    s.clear();
    if (i >= n || json[i] != '"') return false;
    ++i;
    while (i < n) {
      char c = json[i++];
      if (c == '\\' && i < n) {
        char esc = json[i++];
        if (esc == '"' || esc == '\\' || esc == '/') s.push_back(esc);
        else if (esc == 'n') s.push_back('\n');
        else if (esc == 'r') s.push_back('\r');
        else if (esc == 't') s.push_back('\t');
        else if (esc == 'b') s.push_back('\b');
        else if (esc == 'f') s.push_back('\f');
        else s.push_back(esc);
      } else if (c == '"') {
        return true;
      } else {
        s.push_back(c);
      }
    }
    return false;
  };

  while (i < n) {
    char c = json[i];
    if (c == '{') {
      ++brace_depth;
      ++i;
      continue;
    }
    if (c == '}') {
      --brace_depth;
      ++i;
      continue;
    }
    if (c == '[') {
      ++bracket_depth;
      ++i;
      continue;
    }
    if (c == ']') {
      --bracket_depth;
      ++i;
      continue;
    }
    if (c == '"') {
      std::string tok;
      if (!read_string(tok)) {
        return false;
      }
      if (brace_depth == 1 && bracket_depth == 0) {
        skip_ws();
        if (i < n && json[i] == ':') {
          ++i;
          skip_ws();
          if (i < n && json[i] == '"') {
            std::string val;
            if (!read_string(val)) return false;
            if (tok == "domain") { out.domain = val; recognized = true; }
            else if (tok == "active_id") { out.active_id = val; recognized = true; }
            else if (tok == "active_addr") { out.active_addr = val; recognized = true; }
            else if (tok == "mon_name") { out.mon_name = val; }
            else if (tok == "mon_members") { out.mon_members = val; }
            else if (tok == "auth_key" || tok == "auth_prev_key" || tok == "client_key") {
              if (auth) {
                uint8_t* dst = tok == "auth_key" ? auth->key
                               : tok == "auth_prev_key" ? auth->prev_key : auth->client_key;
                bool& have = tok == "auth_key" ? auth->have_key
                             : tok == "auth_prev_key" ? auth->have_prev_key
                                                      : auth->have_client_key;
                have = from_hex(val, dst, kTsoKeyLen);
              }
              cleanse_string(val);
            }
          } else if (i < n && (json[i] >= '0' && json[i] <= '9')) {
            uint64_t num = 0;
            bool overflow = false;
            while (i < n && json[i] >= '0' && json[i] <= '9') {
              uint64_t d = static_cast<uint64_t>(json[i] - '0');
              if (num > (std::numeric_limits<uint64_t>::max() - d) / 10ULL) {
                overflow = true;
              } else {
                num = num * 10ULL + d;
              }
              ++i;
            }
            if (overflow) {
              return false;
            }
            if (tok == "map_epoch") { out.map_epoch = num; recognized = true; }
            else if (tok == "epoch") { out.epoch = num; recognized = true; }
            else if (tok == "active_instance_id") { out.active_instance_id = num; recognized = true; }
            else if (tok == "base_ts") { out.base_ts = num; recognized = true; }
            else if (tok == "upper_ts") { out.upper_ts = num; recognized = true; }
            else if (tok == "saved_upper_ts") { out.saved_upper_ts = num; recognized = true; }
            else if (tok == "seq_base") { out.seq_base = num; recognized = true; }
            else if (tok == "seq_upper") { out.seq_upper = num; recognized = true; }
            else if (tok == "saved_seq_upper") { out.saved_seq_upper = num; recognized = true; }
            else if (tok == "lease_ttl_ms") { out.lease_ttl_ms = num; recognized = true; }
            else if (tok == "active_lease_ttl_ms") { out.active_lease_ttl_ms = num; recognized = true; }
            else if (tok == "window_ms") { out.window_ms = num; recognized = true; }
            else if (tok == "seq_window") { out.seq_window = num; recognized = true; }
            else if (tok == "failover_count") { out.failover_count = num; recognized = true; }
            else if (tok == "mon_grants") { out.mon_grants = num; recognized = true; }
            else if (tok == "draining_epoch") { out.draining_epoch = num; recognized = true; }
            else if (tok == "qwait_ms") { out.qwait_ms = num; }
            else if (tok == "monmap_epoch") { out.monmap_epoch = num; }
            else if (tok == "auth_key_id") {
              out.auth_key_id = num;
              if (auth) auth->key_id = num;
              recognized = true;
            }
            else if (tok == "auth_prev_key_id") { if (auth) auth->prev_key_id = num; }
            else if (tok == "client_id") { if (auth) auth->client_id = num; }
          } else if (i + 4 <= n && json.compare(i, 4, "true") == 0) {
            i += 4;
            if (tok == "draining") { out.draining = true; recognized = true; }
            else if (tok == "auth_required") { out.auth_required = true; recognized = true; }
            else if (tok == "quarantine_done") { out.quarantine_done = true; }
            else if (tok == "keepalive_yes") { out.keepalive_yes = true; }
            else if (tok == "domain_present") { out.domain_present = true; }
          } else if (i + 5 <= n && json.compare(i, 5, "false") == 0) {
            i += 5;
            if (tok == "draining") { out.draining = false; recognized = true; }
            else if (tok == "auth_required") { out.auth_required = false; recognized = true; }
            else if (tok == "quarantine_done") { out.quarantine_done = false; }
            else if (tok == "keepalive_yes") { out.keepalive_yes = false; }
            else if (tok == "domain_present") { out.domain_present = false; }
          }
        }
      }
      continue;
    }
    ++i;
  }
  out.valid = recognized;
  return out.valid;
}

// `mon dump -f json`: the monmap epoch and the monitors' names.
inline bool parse_mon_dump(const std::string& json, uint64_t& epoch,
                           std::vector<std::string>& names) {
  epoch = 0;
  names.clear();
  const size_t e = json.find("\"epoch\":");
  if (e == std::string::npos) return false;
  epoch = std::strtoull(json.c_str() + e + 8, nullptr, 10);
  const size_t mons = json.find("\"mons\":");
  if (mons == std::string::npos) return false;
  size_t i = mons;
  const std::string key = "\"name\":\"";
  while ((i = json.find(key, i)) != std::string::npos) {
    i += key.size();
    const size_t end = json.find('"', i);
    if (end == std::string::npos) return false;
    names.push_back(json.substr(i, end - i));
    i = end;
  }
  return epoch > 0 && !names.empty();
}

inline std::vector<std::string> split_commas(const std::string& s) {
  std::vector<std::string> out;
  size_t i = 0;
  while (i <= s.size() && !s.empty()) {
    const size_t c = s.find(',', i);
    out.push_back(s.substr(i, c == std::string::npos ? std::string::npos : c - i));
    if (c == std::string::npos) break;
    i = c + 1;
  }
  return out;
}

inline int mon_query_status(const MonChannel& mon,
                            const std::string& domain,
                            DomainSnapshot& out) {
  if (!mon.valid()) return -EINVAL;
  std::ostringstream cmd;
  cmd << "{\"prefix\": \"tso status\", \"domain\": \"" << json_escape(domain)
      << "\", \"format\": \"json\"}";
  std::string json;
  int r = mon.mon_command(cmd.str(), json);
  if (r < 0) return r;
  if (!parse_domain_json(json, out)) {
    return -EIO;
  }
  return 0;
}

// The caller's own client key for `domain` (`tso client-key`): the monitor
// derives it for the global id of the session the command arrives on, and says
// which id that is (auth.client_id) and under which domain key (auth.key_id).
// out_status receives the monitor's message on failure.
inline int mon_fetch_client_key(const MonChannel& mon,
                                const std::string& domain,
                                DomainAuth& auth,
                                std::string* out_status = nullptr) {
  auth.clear();
  if (!mon.valid()) return -EINVAL;
  std::ostringstream cmd;
  cmd << "{\"prefix\": \"tso client-key\", \"domain\": \"" << json_escape(domain)
      << "\", \"format\": \"json\"}";
  std::string json;
  int r = mon.mon_command(cmd.str(), json, out_status);
  if (r < 0) {
    cleanse_string(json);
    return r;
  }
  DomainSnapshot snap;
  const bool ok = parse_domain_json(json, snap, &auth);
  cleanse_string(json);
  if (!ok || !auth.have_client_key || auth.client_id == 0 || auth.key_id == 0) {
    auth.clear();
    return -EIO;
  }
  return 0;
}

// Parse host:port or [ipv6]:port cleanly.
inline bool split_host_port(const std::string& addr, std::string& host, uint16_t& port) {
  if (addr.empty()) return false;
  if (addr.front() == '[') {
    auto rb = addr.find(']');
    if (rb == std::string::npos || rb + 2 > addr.size() || addr[rb + 1] != ':') {
      return false;
    }
    host = addr.substr(1, rb - 1);
    const char* pstr = addr.c_str() + rb + 2;
    char* end = nullptr;
    long p = std::strtol(pstr, &end, 10);
    if (!end || *end != '\0' || p < 0 || p > 65535) return false;
    port = static_cast<uint16_t>(p);
    return true;
  }
  auto pos = addr.rfind(':');
  if (pos == std::string::npos || pos + 1 >= addr.size()) {
    return false;
  }
  // Unbracketed bare IPv6 without brackets has multiple ':' -> reject ambiguous form
  if (addr.find(':') != pos) {
    return false;
  }
  host = addr.substr(0, pos);
  if (host.empty()) {
    host = "127.0.0.1";
  }
  const char* pstr = addr.c_str() + pos + 1;
  char* end = nullptr;
  long p = std::strtol(pstr, &end, 10);
  if (!end || *end != '\0' || p < 0 || p > 65535) return false;
  port = static_cast<uint16_t>(p);
  return true;
}

inline std::string format_host_port(const std::string& host, uint16_t port) {
  if (host.find(':') != std::string::npos) {
    return "[" + host + "]:" + std::to_string(port);
  }
  return host + ":" + std::to_string(port);
}

inline void set_nodelay(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

inline bool set_nonblock(int fd) {
  int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) return false;
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

inline bool send_all(int fd, const void* buf, size_t len) {
  const char* p = static_cast<const char*>(buf);
  size_t off = 0;
  while (off < len) {
    ssize_t n = ::send(fd, p + off, len - off, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) return false;
    off += static_cast<size_t>(n);
  }
  return true;
}

inline bool recv_all(int fd, void* buf, size_t len) {
  char* p = static_cast<char*>(buf);
  size_t off = 0;
  while (off < len) {
    ssize_t n = ::recv(fd, p + off, len - off, 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) return false;
    off += static_cast<size_t>(n);
  }
  return true;
}

// Dual-stack IPv4/IPv6 TCP connect with bounded connect & I/O timeouts.
inline int connect_tcp(const std::string& addr, int timeout_ms = 1000) {
  std::string host;
  uint16_t port = 0;
  if (!split_host_port(addr, host, port) || port == 0) {
    return -1;
  }

  struct addrinfo hints {};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* res = nullptr;
  std::string port_str = std::to_string(port);
  if (::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
    return -1;
  }

  int fd = -1;
  for (struct addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;

    set_nonblock(fd);
    int rc = ::connect(fd, ai->ai_addr, ai->ai_addrlen);
    if (rc < 0 && errno != EINPROGRESS) {
      ::close(fd);
      fd = -1;
      continue;
    }
    if (rc < 0) {
      struct pollfd pfd {};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      int pr = ::poll(&pfd, 1, timeout_ms);
      if (pr <= 0) {
        ::close(fd);
        fd = -1;
        continue;
      }
      int err = 0;
      socklen_t elen = sizeof(err);
      if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0 || err != 0) {
        ::close(fd);
        fd = -1;
        continue;
      }
    }

    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
      ::fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
    }
    struct timeval tv {};
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    set_nodelay(fd);
    break;
  }
  ::freeaddrinfo(res);
  return fd;
}

// Dual-stack IPv4/IPv6 connected UDP socket with bounded receive/send timeout.
// `attempt_idx` rotates across multiple getaddrinfo() entries (e.g. localhost -> ::1 & 127.0.0.1)
// so a retry switches address family if the first family returns ECONNREFUSED.
inline int connect_udp(const std::string& addr, int timeout_ms = 100, size_t attempt_idx = 0) {
  std::string host;
  uint16_t port = 0;
  if (!split_host_port(addr, host, port) || port == 0) {
    return -1;
  }
  struct addrinfo hints {};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_DGRAM;
  struct addrinfo* res = nullptr;
  std::string port_str = std::to_string(port);
  if (::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
    return -1;
  }

  size_t count = 0;
  for (struct addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    ++count;
  }
  const size_t start = count ? (attempt_idx % count) : 0;

  int fd = -1;
  for (size_t step = 0; step < count; ++step) {
    size_t target = (start + step) % count;
    struct addrinfo* ai = res;
    for (size_t j = 0; j < target && ai; ++j) {
      ai = ai->ai_next;
    }
    if (!ai) continue;

    fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;
    int buf_sz = 1024 * 1024;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buf_sz, sizeof(buf_sz));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buf_sz, sizeof(buf_sz));
    struct timeval tv {};
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    if (::connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) {
      break;
    }
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);
  return fd;
}

// Internal client factory shared by C++ Client and C ABI rados_tso_client_t.
struct ClientImplBase;

} // namespace rados::tso::detail

#endif // CEPH_TSO_PROTOCOL_H
