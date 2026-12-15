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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "rados/librados.h"
#include "rados/librados.hpp"
#include "rados/librados_tso.h"
#include "rados/librados_tso.hpp"
#include "protocol.h"

namespace {

using SteadyClock = std::chrono::steady_clock;

uint64_t now_ns() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          SteadyClock::now().time_since_epoch())
          .count());
}

struct Args {
  std::string conf = "/etc/ceph/ceph.conf";
  std::string keyring;
  std::string id = "admin";
  std::string domain = "default";
  std::string mode = "unit";
  std::string transport = "udp";
  std::string op = "tso";
  int threads = 8;
  int clients = 1;
  int batch = 1;
  int seconds = 0;
  int handoffs = 50000;
  int failover_timeout_ms = 10000;
};

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 < argc) return argv[++i];
      return "";
    };
    if (k == "--conf" || k == "-c") a.conf = next();
    else if (k == "--keyring" || k == "-k") a.keyring = next();
    else if (k == "--id") a.id = next();
    else if (k == "--domain") a.domain = next();
    else if (k == "--mode") a.mode = next();
    else if (k == "--transport") a.transport = next();
    else if (k == "--op") a.op = next();
    else if (k == "--threads") a.threads = std::max(1, std::atoi(next().c_str()));
    else if (k == "--clients") a.clients = std::max(1, std::atoi(next().c_str()));
    else if (k == "--batch") a.batch = std::max(1, std::atoi(next().c_str()));
    else if (k == "--seconds") a.seconds = std::max(1, std::atoi(next().c_str()));
    else if (k == "--handoffs") a.handoffs = std::max(100, std::atoi(next().c_str()));
    else if (k == "--failover-timeout-ms") a.failover_timeout_ms = std::max(500, std::atoi(next().c_str()));
  }
  return a;
}

int connect_rados(const Args& a, librados::Rados& rados) {
  int r = rados.init(a.id.c_str());
  if (r < 0) return r;
  r = rados.conf_read_file(a.conf.c_str());
  if (r < 0) return r;
  if (!a.keyring.empty()) {
    rados.conf_set("keyring", a.keyring.c_str());
  }
  return rados.connect();
}

int connect_rados_c(const Args& a, rados_t* out) {
  int r = ::rados_create(out, a.id.c_str());
  if (r < 0) return r;
  r = ::rados_conf_read_file(*out, a.conf.c_str());
  if (r < 0) {
    ::rados_shutdown(*out);
    return r;
  }
  if (!a.keyring.empty()) {
    ::rados_conf_set(*out, "keyring", a.keyring.c_str());
  }
  r = ::rados_connect(*out);
  if (r < 0) {
    ::rados_shutdown(*out);
    return r;
  }
  return 0;
}

double pct(std::vector<double>& v, double p) {
  if (v.empty()) return 0.0;
  size_t idx = static_cast<size_t>((p / 100.0) * static_cast<double>(v.size() - 1));
  return v[std::min(idx, v.size() - 1)];
}

struct RadosGuard {
  librados::Rados& r;
  ~RadosGuard() { r.shutdown(); }
};

namespace td = rados::tso::detail;

// This client's own key for a domain, as `tso client-key` gives it.
struct OwnKey {
  uint64_t client_id = 0;
  uint64_t key_id = 0;
  td::HmacKey kc{};
};

int fetch_own_key(librados::Rados& rados, const std::string& domain, OwnKey& out,
                  std::string* status = nullptr) {
  td::DomainAuth auth;
  int r = td::mon_fetch_client_key(td::MonChannel{&rados, nullptr}, domain, auth, status);
  if (r < 0) return r;
  out.client_id = auth.client_id;
  out.key_id = auth.key_id;
  td::hmac_key_init(out.kc, auth.client_key, td::kTsoKeyLen);
  return 0;
}

int mon_cmd(librados::Rados& rados, const std::string& json, std::string* out = nullptr,
            std::string* status = nullptr) {
  std::string o;
  int r = td::MonChannel{&rados, nullptr}.mon_command(json, o, status);
  if (out) *out = o;
  return r;
}

struct RawReply {
  bool got = false;        // a datagram / reply arrived
  bool verified = false;   // version 2 with a valid tag for this request (or a version 1 reply)
  uint8_t version = 0;
  td::TsoResponse resp{};
  std::string redir;
  std::vector<uint8_t> bytes;
};

// One raw request on a connected UDP socket: version 2 tagged with `tag_key`
// claiming `client_id` (defaults: the key's own) when `key` is given, else
// version 1. Waits up to timeout_ms for the matching reply. Returns 0 if a
// reply came, -ETIMEDOUT if none.
int raw_udp(int fd, const OwnKey* key, uint8_t op, uint32_t batch, uint64_t expected_epoch,
            uint64_t req_id, RawReply& out, int timeout_ms,
            const td::HmacKey* tag_key = nullptr, uint64_t claim_id = 0,
            uint64_t key_id_override = 0) {
  out = RawReply{};
  uint8_t req[td::kTsoV2WireSize];
  size_t len;
  td::TsoRequest rq;
  rq.op = op;
  rq.batch_size = batch;
  rq.expected_epoch = expected_epoch;
  if (key) {
    td::TsoV2Request v;
    v.req = rq;
    v.req.version = td::TSO_PROTO_VERSION_AUTH;
    v.req.reserved = static_cast<uint32_t>(key_id_override ? key_id_override : key->key_id);
    v.req_id = req_id;
    v.client_id = claim_id ? claim_id : key->client_id;
    td::encode_v2_request(v, req);
    td::sign_request(tag_key ? *tag_key : key->kc, req);
    len = td::kTsoV2WireSize;
  } else {
    td::TsoUdpRequest u;
    u.req = rq;
    u.req_id = req_id;
    td::encode_udp_request(u, req);
    len = td::kTsoUdpReqWireSize;
  }
  if (::send(fd, req, len, MSG_NOSIGNAL) != static_cast<ssize_t>(len)) return -EIO;
  const uint64_t deadline = now_ns() + static_cast<uint64_t>(timeout_ms) * 1000000ULL;
  uint8_t buf[td::kTsoV2WireSize + td::kMaxRedirectLen];
  while (now_ns() < deadline) {
    struct pollfd pfd {fd, POLLIN, 0};
    int pr = ::poll(&pfd, 1, static_cast<int>((deadline - now_ns()) / 1000000ULL) + 1);
    if (pr <= 0) break;
    ssize_t rn = ::recv(fd, buf, sizeof(buf), MSG_DONTWAIT);
    if (rn < static_cast<ssize_t>(td::kTsoUdpRespWireSize)) continue;
    td::TsoUdpResponse u;
    td::decode_udp_response(buf, u);
    if (u.req_id != req_id) continue;
    out.got = true;
    out.version = buf[4];
    out.bytes.assign(buf, buf + rn);
    if (out.version == td::TSO_PROTO_VERSION_AUTH && key) {
      out.verified = td::check_v2_reply(tag_key ? *tag_key : key->kc, op, req_id, buf,
                                        static_cast<size_t>(rn), out.resp, out.redir);
      if (!out.verified) td::decode_response(buf, out.resp);
    } else {
      out.resp = u.resp;
      out.verified = (out.version == td::TSO_PROTO_VERSION);
    }
    return 0;
  }
  return -ETIMEDOUT;
}

// The same over a fresh TCP connection. Returns 0 if a reply came, -ECONNRESET
// if the daemon closed the connection without one.
int raw_tcp(const std::string& addr, const OwnKey* key, uint8_t op, uint32_t batch,
            uint64_t expected_epoch, uint64_t req_id, RawReply& out,
            const td::HmacKey* tag_key = nullptr, uint64_t claim_id = 0) {
  out = RawReply{};
  int fd = td::connect_tcp(addr, 1000);
  if (fd < 0) return -ECONNREFUSED;
  uint8_t req[td::kTsoV2WireSize];
  size_t len;
  td::TsoRequest rq;
  rq.op = op;
  rq.batch_size = batch;
  rq.expected_epoch = expected_epoch;
  if (key) {
    td::TsoV2Request v;
    v.req = rq;
    v.req.version = td::TSO_PROTO_VERSION_AUTH;
    v.req.reserved = static_cast<uint32_t>(key->key_id);
    v.req_id = req_id;
    v.client_id = claim_id ? claim_id : key->client_id;
    td::encode_v2_request(v, req);
    td::sign_request(tag_key ? *tag_key : key->kc, req);
    len = td::kTsoV2WireSize;
  } else {
    td::encode_request(rq, req);
    len = td::kTsoReqWireSize;
  }
  int rc = -ECONNRESET;
  if (td::send_all(fd, req, len)) {
    uint8_t buf[td::kTsoV2WireSize + td::kMaxRedirectLen];
    if (td::recv_all(fd, buf, td::kTsoRespWireSize)) {
      out.got = true;
      out.version = buf[4];
      td::decode_response(buf, out.resp);
      size_t total = td::kTsoRespWireSize;
      if (out.version == td::TSO_PROTO_VERSION_AUTH &&
          td::recv_all(fd, buf + total, td::kTsoV2WireSize - total)) {
        total = td::kTsoV2WireSize;
      }
      if (out.resp.redirect_len <= td::kMaxRedirectLen &&
          td::recv_all(fd, buf + total, out.resp.redirect_len)) {
        total += out.resp.redirect_len;
      }
      out.bytes.assign(buf, buf + total);
      if (out.version == td::TSO_PROTO_VERSION_AUTH && key) {
        out.verified = td::check_v2_reply(tag_key ? *tag_key : key->kc, op, req_id, buf, total,
                                          out.resp, out.redir);
      } else {
        out.verified = (out.version == td::TSO_PROTO_VERSION);
      }
      rc = 0;
    }
  }
  ::close(fd);
  return rc;
}

int run_unit(const Args& a) {
  librados::Rados rados;
  int r = connect_rados(a, rados);
  if (r < 0) {
    std::cerr << "rados connect failed: " << r << "\n";
    return 1;
  }
  RadosGuard rguard{rados};

  rados::tso::DomainSnapshot snap;
  r = rados::tso::query_domain_status(&rados, a.domain, snap);
  if (r != 0 || !snap.valid || snap.active_addr.empty() || snap.epoch == 0) {
    std::cerr << "query_domain_status failed: r=" << r << " addr=" << snap.active_addr << "\n";
    return 1;
  }

  // Test both UDP and TCP C++ Client APIs
  for (auto tr : {rados::tso::Transport::UDP, rados::tso::Transport::TCP}) {
    rados::tso::ClientConfig cfg;
    cfg.domain = a.domain;
    cfg.transport = tr;
    cfg.failover_timeout_ms = static_cast<uint64_t>(a.failover_timeout_ms);
    rados::tso::Client cli(&rados, cfg);

    uint64_t prev_ts = 0;
    for (int i = 0; i < 200; ++i) {
      uint64_t ts = 0;
      r = cli.alloc_ts(ts);
      if (r != 0 || ts <= prev_ts) {
        std::cerr << "alloc_ts failed tr=" << int(tr) << " r=" << r
                  << " ts=" << ts << " prev=" << prev_ts << "\n";
        return 1;
      }
      prev_ts = ts;
    }

    // Batch allocation (normal + P0-3 regression: batch_size=8192 > 4096 with TCP coalesce_tcp=true, out_epoch=nullptr)
    uint64_t batch_base = 0;
    uint32_t batch_cnt = 0;
    uint64_t epoch = 0;
    r = cli.alloc_ts_batch(64, batch_base, batch_cnt, 0, &epoch);
    if (r != 0 || batch_cnt != 64 || batch_base <= prev_ts || epoch == 0) {
      std::cerr << "alloc_ts_batch failed tr=" << int(tr) << " r=" << r << "\n";
      return 1;
    }
    prev_ts = batch_base + batch_cnt - 1;

    uint64_t big_base = 0;
    uint32_t big_cnt = 0;
    r = cli.alloc_ts_batch(8192, big_base, big_cnt, 0, nullptr);
    if (r != 0 || big_cnt != 8192 || big_base <= prev_ts) {
      std::cerr << "alloc_ts_batch(8192) failed tr=" << int(tr) << " r=" << r
                << " cnt=" << big_cnt << " base=" << big_base << "\n";
      return 1;
    }
    prev_ts = big_base + big_cnt - 1;

    // P1-1 regression: Shared read-only snapshot ts must be STRICTLY > last write ts,
    // and sequential read_ts must also be strictly > prior read_ts.
    uint64_t read_ts = 0;
    r = cli.alloc_read_ts(read_ts, prev_ts);
    if (r != 0 || read_ts <= prev_ts) {
      std::cerr << "alloc_read_ts failed tr=" << int(tr) << " r=" << r
                << " read_ts=" << read_ts << " prev=" << prev_ts << "\n";
      return 1;
    }
    uint64_t read_ts2 = 0;
    r = cli.alloc_read_ts(read_ts2, read_ts);
    if (r != 0 || read_ts2 <= read_ts) {
      std::cerr << "sequential alloc_read_ts failed tr=" << int(tr) << " r=" << r
                << " read_ts2=" << read_ts2 << " read_ts=" << read_ts << "\n";
      return 1;
    }

    // Subsequent write ts must be > read_ts2
    uint64_t next_write_ts = 0;
    r = cli.alloc_ts(next_write_ts);
    if (r != 0 || next_write_ts <= read_ts2) {
      std::cerr << "post-read alloc_ts failed: next=" << next_write_ts
                << " read=" << read_ts2 << "\n";
      return 1;
    }

    // Item #1 regression: Reject ANY min_ts >= upper_ts (even +10s ahead) without pushing MON timeline!
    rados::tso::DomainSnapshot snap_pre;
    if (rados::tso::query_domain_status(&rados, a.domain, snap_pre) != 0 || snap_pre.upper_ts == 0) {
      std::cerr << "pre-min_ts query_domain_status failed\n";
      return 1;
    }
    uint64_t bad_ts = 0;
    if (cli.alloc_ts(bad_ts, UINT64_MAX) != -EINVAL ||
        cli.alloc_ts(bad_ts, (1ULL << 62)) != -EINVAL ||
        cli.alloc_ts(bad_ts, snap_pre.upper_ts) != -EINVAL ||
        cli.alloc_ts(bad_ts, snap_pre.upper_ts + (10000ULL << 18)) != -EINVAL ||
        cli.alloc_read_ts(bad_ts, snap_pre.upper_ts) != -EINVAL ||
        cli.alloc_read_ts(bad_ts, UINT64_MAX) != -EINVAL) {
      std::cerr << "min_ts >= upper_ts or overflow was not rejected with -EINVAL\n";
      return 1;
    }
    rados::tso::DomainSnapshot snap_post;
    if (rados::tso::query_domain_status(&rados, a.domain, snap_post) != 0 ||
        snap_post.saved_upper_ts != snap_pre.saved_upper_ts) {
      std::cerr << "rejected min_ts mutated MON saved_upper_ts! pre=" << snap_pre.saved_upper_ts
                << " post=" << snap_post.saved_upper_ts << "\n";
      return 1;
    }

    // A floor inside the window but far above anything issued is refused as
    // well: honouring it would move the timeline (and the physical time of its
    // timestamps) up to a window ahead of the wall clock, per request.
    uint64_t cur_ts = 0;
    if (cli.alloc_ts(cur_ts) != 0 || cur_ts >= snap_post.upper_ts) {
      std::cerr << "alloc_ts before the far-floor check failed\n";
      return 1;
    }
    const uint64_t far_floor = cur_ts + (snap_post.upper_ts - cur_ts) / 2;
    uint64_t after_ts = 0;
    if (cli.alloc_ts(bad_ts, far_floor) != -EINVAL ||
        cli.alloc_read_ts(bad_ts, far_floor) != -EINVAL ||
        cli.alloc_ts(after_ts) != 0 || after_ts <= cur_ts || after_ts >= far_floor) {
      std::cerr << "a floor far ahead of the timeline was honoured: cur=" << cur_ts
                << " floor=" << far_floor << " next=" << after_ts << "\n";
      return 1;
    }
    // A floor just above the newest timestamp (as an OSD-derived commit_ts is)
    // is honoured.
    const uint64_t near_floor = after_ts + 100;
    uint64_t above_ts = 0;
    if (cli.alloc_ts(above_ts, near_floor) != 0 || above_ts <= near_floor) {
      std::cerr << "a floor just above the timeline was not honoured: floor=" << near_floor
                << " got=" << above_ts << "\n";
      return 1;
    }

    // Monotonic Corfu/zlog sequence allocation (incl. P0-3 batch_size=8192 over TCP coalescer)
    uint64_t seq1 = 0, seq2 = 0, seq_big = 0;
    r = cli.alloc_seq(seq1, 10, &epoch);
    if (r != 0 || seq1 == 0) {
      std::cerr << "alloc_seq(1) failed r=" << r << "\n";
      return 1;
    }
    r = cli.alloc_seq(seq2, 5, &epoch);
    if (r != 0 || seq2 < seq1 + 10) {
      std::cerr << "alloc_seq(2) failed seq1=" << seq1 << " seq2=" << seq2 << "\n";
      return 1;
    }
    r = cli.alloc_seq(seq_big, 8192, nullptr);
    if (r != 0 || seq_big < seq2 + 5) {
      std::cerr << "alloc_seq(8192) failed tr=" << int(tr) << " r=" << r
                << " seq_big=" << seq_big << "\n";
      return 1;
    }

    // alloc_seq() has no out_count, so a request larger than one RPC can grant
    // must be refused: silently granting fewer tokens than the caller believes
    // it owns makes the next caller's range overlap it.
    uint64_t seq_over = 0, seq_max = 0, seq_after = 0;
    r = cli.alloc_seq(seq_over, rados::tso::kMaxAllocBatch + 1, nullptr);
    if (r != -EINVAL) {
      std::cerr << "alloc_seq(kMaxAllocBatch + 1) should fail with -EINVAL, got r=" << r
                << " tr=" << int(tr) << "\n";
      return 1;
    }
    r = cli.alloc_seq(seq_max, rados::tso::kMaxAllocBatch, nullptr);
    if (r != 0 || seq_max < seq_big + 8192) {
      std::cerr << "alloc_seq(kMaxAllocBatch) failed tr=" << int(tr) << " r=" << r
                << " seq_max=" << seq_max << "\n";
      return 1;
    }
    r = cli.alloc_seq(seq_after, 1, nullptr);
    if (r != 0 || seq_after < seq_max + rados::tso::kMaxAllocBatch) {
      std::cerr << "alloc_seq ranges overlap tr=" << int(tr) << " r=" << r
                << " seq_max=" << seq_max << " seq_after=" << seq_after << "\n";
      return 1;
    }
  }

  // P0-4 regression: Concurrent multi-thread large-batch alloc_seq across window extensions
  // verifies next_seq_ never overshoots seq_upper_ and never produces overlapping ranges.
  {
    rados::tso::ClientConfig scfg;
    scfg.domain = a.domain;
    scfg.transport = rados::tso::Transport::UDP;
    scfg.failover_timeout_ms = static_cast<uint64_t>(a.failover_timeout_ms);
    rados::tso::Client scli(&rados, scfg);

    constexpr int kSeqThreads = 8;
    constexpr int kItersPerThread = 6;
    std::atomic<int> seq_errs{0};
    std::vector<std::vector<std::pair<uint64_t, uint32_t>>> ranges(kSeqThreads);
    std::vector<std::thread> sthreads;
    for (int t = 0; t < kSeqThreads; ++t) {
      sthreads.emplace_back([&, t]() {
        for (int i = 0; i < kItersPerThread; ++i) {
          uint32_t b = (i % 2 == 0) ? 65536U : 256U;
          uint64_t base = 0;
          int rc = scli.alloc_seq(base, b, nullptr);
          if (rc != 0 || base == 0) {
            seq_errs.fetch_add(1, std::memory_order_relaxed);
          } else {
            ranges[t].push_back({base, b});
          }
        }
      });
    }
    for (auto& th : sthreads) th.join();
    if (seq_errs.load() != 0) {
      std::cerr << "P0-4 multi-thread alloc_seq tail test failed errors=" << seq_errs.load() << "\n";
      return 1;
    }
    std::vector<std::pair<uint64_t, uint64_t>> intervals;
    for (const auto& rv : ranges) {
      for (const auto& [b, cnt] : rv) {
        intervals.push_back({b, b + cnt});
      }
    }
    std::sort(intervals.begin(), intervals.end());
    for (size_t i = 1; i < intervals.size(); ++i) {
      if (intervals[i].first < intervals[i - 1].second) {
        std::cerr << "P0-4 overlapping seq range [" << intervals[i - 1].first << ","
                  << intervals[i - 1].second << ") vs [" << intervals[i].first << ","
                  << intervals[i].second << ")\n";
        return 1;
      }
    }
  }

  // Item #2 regression: Verify server strictly enforces expected_epoch > active_epoch on UDP wire!
  // (In the domain's protocol version: version 2, tagged with our own key, if it requires
  // authentication.)
  {
    int ufd = rados::tso::detail::connect_udp(snap.active_addr, 500);
    if (ufd < 0) {
      std::cerr << "expected_epoch probe connect_udp failed\n";
      return 1;
    }
    OwnKey key;
    if (snap.auth_required && fetch_own_key(rados, a.domain, key) != 0) {
      std::cerr << "expected_epoch probe: tso client-key failed\n";
      ::close(ufd);
      return 1;
    }
    RawReply rr;
    const uint64_t req_id = 0xCAFEBABE12345678ULL;
    int rc = raw_udp(ufd, snap.auth_required ? &key : nullptr, td::TSO_OP_ALLOC_TS, 1,
                     snap.epoch + 10, req_id, rr, 500);
    ::close(ufd);
    if (rc != 0 || !rr.verified || rr.resp.status != td::TSO_NOT_LEADER) {
      std::cerr << "Item #2 regression: server did not reject expected_epoch > active_epoch! rc="
                << rc << " verified=" << rr.verified << " status=" << int(rr.resp.status) << "\n";
      return 1;
    }
  }

  // Test public C ABI (rados_tso_client_t over rados_t)
  rados_t c_cluster = nullptr;
  r = connect_rados_c(a, &c_cluster);
  if (r < 0) {
    std::cerr << "C rados_connect failed: " << r << "\n";
    return 1;
  }
  rados_tso_client_t c_cli = nullptr;
  r = ::rados_tso_client_create(c_cluster, a.domain.c_str(), &c_cli);
  if (r != 0 || !c_cli) {
    std::cerr << "rados_tso_client_create failed: " << r << "\n";
    ::rados_shutdown(c_cluster);
    return 1;
  }
  uint64_t c_ts1 = 0, c_ts2 = 0, c_base = 0, c_read = 0, c_seq = 0, c_ep = 0;
  uint32_t c_cnt = 0;
  if (::rados_tso_alloc_ts(c_cli, 0, &c_ts1) != 0 ||
      ::rados_tso_alloc_ts(c_cli, 0, &c_ts2) != 0 ||
      c_ts2 <= c_ts1 ||
      ::rados_tso_alloc_ts_batch(c_cli, 16, 0, &c_base, &c_cnt, &c_ep) != 0 ||
      c_cnt != 16 || c_base <= c_ts2 ||
      ::rados_tso_alloc_read_ts(c_cli, 0, &c_read) != 0 ||
      c_read <= c_base + c_cnt - 1 ||
      ::rados_tso_alloc_seq(c_cli, 4, &c_seq, &c_ep) != 0 ||
      c_seq == 0 ||
      ::rados_tso_alloc_seq(c_cli, RADOS_TSO_MAX_ALLOC_BATCH + 1, &c_seq, &c_ep) != -EINVAL) {
    std::cerr << "C ABI checks failed\n";
    ::rados_tso_client_destroy(c_cli);
    ::rados_shutdown(c_cluster);
    return 1;
  }
  ::rados_tso_client_destroy(c_cli);
  ::rados_shutdown(c_cluster);

  std::cout << "{\"mode\":\"unit\",\"status\":\"PASS\",\"domain\":\"" << a.domain
            << "\",\"epoch\":" << snap.epoch
            << ",\"c_abi_last_ts\":" << c_read
            << ",\"c_abi_seq\":" << c_seq << "}\n";
  return 0;
}

int run_ipv6(const Args& a) {
  librados::Rados rados;
  int r = connect_rados(a, rados);
  if (r < 0) {
    std::cerr << "rados connect failed: " << r << "\n";
    return 1;
  }

  rados::tso::ServerConfig scfg;
  scfg.domain = a.domain;
  scfg.member_id = "ipv6-unit-server";
  scfg.bind_addr = "[::1]:0";
  scfg.lease_ttl_ms = 5000;
  scfg.window_ms = 10000;
  scfg.heartbeat_ms = 250;
  scfg.udp_threads = 2;

  rados::tso::Server srv(&rados, scfg);
  r = srv.start();
  if (r < 0) {
    // Gracefully report skip if IPv6 loopback is disabled in kernel/container
    std::cout << "{\"mode\":\"ipv6\",\"status\":\"SKIP\",\"errno\":" << r << "}\n";
    rados.shutdown();
    return 0;
  }

  // Wait up to 3s for leadership
  uint64_t deadline = now_ns() + 3000000000ULL;
  while (!srv.is_active_leader() && now_ns() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  if (!srv.is_active_leader()) {
    std::cerr << "IPv6 server failed to become leader\n";
    srv.stop();
    rados.shutdown();
    return 1;
  }

  std::string adv = srv.advertise_addr();
  if (adv.find("[::1]:") != 0) {
    std::cerr << "Unexpected IPv6 advertise_addr: " << adv << "\n";
    srv.stop();
    rados.shutdown();
    return 1;
  }

  for (auto tr : {rados::tso::Transport::UDP, rados::tso::Transport::TCP}) {
    rados::tso::ClientConfig ccfg;
    ccfg.domain = a.domain;
    ccfg.transport = tr;
    rados::tso::Client cli(&rados, ccfg);
    uint64_t prev = 0;
    for (int i = 0; i < 50; ++i) {
      uint64_t ts = 0;
      r = cli.alloc_ts(ts);
      if (r != 0 || ts <= prev) {
        std::cerr << "IPv6 alloc_ts failed tr=" << int(tr) << " r=" << r << "\n";
        srv.stop();
        rados.shutdown();
        return 1;
      }
      prev = ts;
    }
  }

  srv.stop();
  rados.shutdown();
  std::cout << "{\"mode\":\"ipv6\",\"status\":\"PASS\",\"advertise_addr\":\"" << adv << "\"}\n";
  return 0;
}

// Cross-socket strict real-time linearizability test (min_ts = 0 across two distinct Clients):
// Thread A allocates t1 on Client A, hands t1 atomically to Thread B, Thread B allocates t2
// on Client B with min_ts=0 (no floor hint!) and asserts t2 > t1.
int run_linearizability(const Args& a) {
  librados::Rados rados;
  int r = connect_rados(a, rados);
  if (r < 0) {
    std::cerr << "rados connect failed: " << r << "\n";
    return 1;
  }

  rados::tso::ClientConfig ccfg;
  ccfg.domain = a.domain;
  ccfg.transport = (a.transport == "tcp") ? rados::tso::Transport::TCP : rados::tso::Transport::UDP;
  ccfg.failover_timeout_ms = static_cast<uint64_t>(a.failover_timeout_ms);

  rados::tso::Client cli_a(&rados, ccfg);
  rados::tso::Client cli_b(&rados, ccfg);

  // Warm both sockets
  uint64_t warm = 0;
  if (cli_a.alloc_ts(warm) != 0 || cli_b.alloc_ts(warm) != 0) {
    std::cerr << "Linearizability warmup failed\n";
    return 1;
  }

  std::atomic<int> turn{0};
  std::atomic<uint64_t> handed_ts{0};
  std::atomic<int> violations{0};
  std::atomic<int> errors{0};

  const int total_pairs = a.handoffs / 2;
  const uint64_t stop_ns = (a.seconds > 0)
                               ? (now_ns() + static_cast<uint64_t>(a.seconds) * 1000000000ULL)
                               : 0ULL;
  std::atomic<bool> done_a{false};
  std::atomic<int> checked_handoffs{0};

  std::thread tb([&]() {
    for (int i = 0; stop_ns ? true : (i < total_pairs); ++i) {
      while (turn.load(std::memory_order_acquire) != 1) {
        if (done_a.load(std::memory_order_acquire)) return;
      }
      uint64_t prev = handed_ts.load(std::memory_order_acquire);
      uint64_t t2 = 0;
      uint32_t cnt = 0;
      // Deliberately pass min_ts=0 to verify true cross-client real-time linearizability
      int rc = cli_b.alloc_ts_batch(1, t2, cnt, /*min_ts=*/0, nullptr);
      if (rc != 0 || cnt != 1) {
        errors.fetch_add(1, std::memory_order_relaxed);
      } else if (t2 <= prev) {
        violations.fetch_add(1, std::memory_order_relaxed);
      }
      checked_handoffs.fetch_add(1, std::memory_order_relaxed);
      handed_ts.store(t2, std::memory_order_release);
      turn.store(0, std::memory_order_release);
    }
  });

  uint64_t last_b = 0;
  for (int i = 0; stop_ns ? (now_ns() < stop_ns) : (i < total_pairs); ++i) {
    while (turn.load(std::memory_order_acquire) != 0) {}
    if (i > 0) {
      last_b = handed_ts.load(std::memory_order_acquire);
    }
    uint64_t t1 = 0;
    uint32_t cnt = 0;
    int rc = cli_a.alloc_ts_batch(1, t1, cnt, /*min_ts=*/0, nullptr);
    if (rc != 0 || cnt != 1) {
      errors.fetch_add(1, std::memory_order_relaxed);
    } else if (i > 0 && t1 <= last_b) {
      violations.fetch_add(1, std::memory_order_relaxed);
    }
    if (i > 0) {
      checked_handoffs.fetch_add(1, std::memory_order_relaxed);
    }
    handed_ts.store(t1, std::memory_order_release);
    turn.store(1, std::memory_order_release);
  }
  while (turn.load(std::memory_order_acquire) != 0) {}
  done_a.store(true, std::memory_order_release);
  tb.join();

  auto sa = cli_a.stats();
  auto sb = cli_b.stats();
  std::cout << "{\"mode\":\"linearizability\",\"transport\":\"" << a.transport
            << "\",\"handoffs\":" << checked_handoffs.load()
            << ",\"violations\":" << violations.load()
            << ",\"errors\":" << errors.load()
            << ",\"max_epoch\":" << std::max(sa.last_epoch, sb.last_epoch)
            << ",\"redirects\":" << (sa.redirects + sb.redirects) << "}\n";

  rados.shutdown();
  return (violations.load() == 0 && errors.load() == 0) ? 0 : 1;
}

int run_stress(const Args& a) {
  librados::Rados rados;
  int r = connect_rados(a, rados);
  if (r < 0) {
    std::cerr << "rados connect failed: " << r << "\n";
    return 1;
  }

  rados::tso::ClientConfig ccfg;
  ccfg.domain = a.domain;
  ccfg.transport = (a.transport == "tcp") ? rados::tso::Transport::TCP : rados::tso::Transport::UDP;
  ccfg.failover_timeout_ms = static_cast<uint64_t>(a.failover_timeout_ms);
  rados::tso::Client cli(&rados, ccfg);

  const uint64_t dur_s = (a.seconds > 0) ? static_cast<uint64_t>(a.seconds) : 5ULL;
  const uint64_t stop_ns = now_ns() + dur_s * 1000000000ULL;
  std::atomic<uint64_t> errors{0};
  std::atomic<uint64_t> mono_violations{0};
  std::atomic<uint64_t> max_stall_ns{0};

  std::vector<std::vector<uint64_t>> per_thread_ts(a.threads);
  std::vector<std::vector<double>> per_thread_lats(a.threads);
  std::vector<std::thread> workers;

  for (int t = 0; t < a.threads; ++t) {
    workers.emplace_back([&, t]() {
      auto& seen = per_thread_ts[t];
      auto& lats = per_thread_lats[t];
      seen.reserve(100000);
      lats.reserve(50000);
      uint64_t prev = 0;
      uint64_t iter = 0;
      while (now_ns() < stop_ns) {
        uint64_t t0 = now_ns();
        uint64_t ts = 0;
        int rc = cli.alloc_ts(ts);
        uint64_t dt = now_ns() - t0;
        if (rc != 0) {
          errors.fetch_add(1, std::memory_order_relaxed);
          continue;
        }
        if (ts <= prev) {
          mono_violations.fetch_add(1, std::memory_order_relaxed);
        }
        prev = ts;
        if (seen.size() < 200000) {
          seen.push_back(ts);
        }
        if ((++iter & 7ULL) == 0 && lats.size() < 50000) {
          lats.push_back(static_cast<double>(dt) / 1000.0);
        }
        uint64_t cur_max = max_stall_ns.load(std::memory_order_relaxed);
        while (dt > cur_max && !max_stall_ns.compare_exchange_weak(cur_max, dt)) {}
      }
    });
  }
  for (auto& w : workers) w.join();

  // Check global uniqueness across all sampled timestamps
  std::vector<uint64_t> all_ts;
  size_t total_sampled = 0;
  for (const auto& v : per_thread_ts) total_sampled += v.size();
  all_ts.reserve(total_sampled);
  for (const auto& v : per_thread_ts) all_ts.insert(all_ts.end(), v.begin(), v.end());
  std::sort(all_ts.begin(), all_ts.end());
  uint64_t dups = 0;
  for (size_t i = 1; i < all_ts.size(); ++i) {
    if (all_ts[i] == all_ts[i - 1]) ++dups;
  }

  std::vector<double> all_lats;
  for (const auto& v : per_thread_lats) all_lats.insert(all_lats.end(), v.begin(), v.end());
  std::sort(all_lats.begin(), all_lats.end());

  auto st = cli.stats();
  std::cout << "{\"mode\":\"stress\",\"transport\":\"" << a.transport
            << "\",\"total_allocs\":" << (st.remote_allocs + st.local_allocs)
            << ",\"sampled_unique_checked\":" << all_ts.size()
            << ",\"duplicates\":" << dups
            << ",\"mono_violations\":" << mono_violations.load()
            << ",\"errors\":" << errors.load()
            << ",\"redirects\":" << st.redirects
            << ",\"mon_refreshes\":" << st.mon_refreshes
            << ",\"last_epoch\":" << st.last_epoch
            << ",\"max_stall_ms\":" << (static_cast<double>(max_stall_ns.load()) / 1e6)
            << ",\"p50_us\":" << pct(all_lats, 50.0)
            << ",\"p99_us\":" << pct(all_lats, 99.0)
            << ",\"p999_us\":" << pct(all_lats, 99.9) << "}\n";

  rados.shutdown();
  return (dups == 0 && mono_violations.load() == 0 && errors.load() == 0) ? 0 : 1;
}

int run_bench(const Args& a) {
  librados::Rados rados;
  int r = connect_rados(a, rados);
  if (r < 0) {
    std::cerr << "rados connect failed: " << r << "\n";
    return 1;
  }

  rados::tso::ClientConfig ccfg;
  ccfg.domain = a.domain;
  ccfg.transport = (a.transport == "tcp") ? rados::tso::Transport::TCP : rados::tso::Transport::UDP;
  ccfg.failover_timeout_ms = static_cast<uint64_t>(a.failover_timeout_ms);

  const int num_clients = std::min(a.clients, a.threads);
  std::vector<std::unique_ptr<rados::tso::Client>> cli_pool;
  cli_pool.reserve(num_clients);
  for (int i = 0; i < num_clients; ++i) {
    cli_pool.push_back(std::make_unique<rados::tso::Client>(&rados, ccfg));
    uint64_t wts = 0;
    if (cli_pool.back()->alloc_ts(wts) != 0) {
      std::cerr << "bench warmup failed for client " << i << "\n";
      return 1;
    }
  }

  std::atomic<bool> go{false};
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> total_items{0};
  std::atomic<uint64_t> total_rpcs{0};
  std::atomic<uint64_t> errors{0};

  std::vector<std::vector<double>> lats(a.threads);
  std::vector<std::thread> workers;

  for (int t = 0; t < a.threads; ++t) {
    workers.emplace_back([&, t]() {
      rados::tso::Client& cli = *cli_pool[t % num_clients];
      auto& lv = lats[t];
      lv.reserve(50000);
      while (!go.load(std::memory_order_acquire)) {}
      uint64_t local_items = 0;
      uint64_t local_rpcs = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        uint64_t t0 = now_ns();
        int rc = 0;
        uint32_t got = 1;
        uint64_t out_val = 0;
        if (a.op == "read_ts") {
          rc = cli.alloc_read_ts(out_val);
        } else if (a.op == "seq") {
          rc = cli.alloc_seq(out_val, static_cast<uint32_t>(a.batch));
          got = static_cast<uint32_t>(a.batch);
        } else if (a.batch > 1) {
          rc = cli.alloc_ts_batch(static_cast<uint32_t>(a.batch), out_val, got);
        } else {
          rc = cli.alloc_ts(out_val);
        }
        uint64_t dt = now_ns() - t0;
        if (rc == 0) {
          local_items += got;
          ++local_rpcs;
          if ((local_rpcs & 15ULL) == 0 && lv.size() < 50000) {
            lv.push_back(static_cast<double>(dt) / 1000.0);
          }
        } else {
          errors.fetch_add(1, std::memory_order_relaxed);
        }
      }
      total_items.fetch_add(local_items, std::memory_order_relaxed);
      total_rpcs.fetch_add(local_rpcs, std::memory_order_relaxed);
    });
  }

  const int dur_s = (a.seconds > 0) ? a.seconds : 5;
  uint64_t t_start = now_ns();
  go.store(true, std::memory_order_release);
  std::this_thread::sleep_for(std::chrono::seconds(dur_s));
  stop.store(true, std::memory_order_release);
  for (auto& w : workers) w.join();
  double elapsed = static_cast<double>(now_ns() - t_start) / 1e9;

  std::vector<double> all_lats;
  for (const auto& v : lats) all_lats.insert(all_lats.end(), v.begin(), v.end());
  std::sort(all_lats.begin(), all_lats.end());

  uint64_t total_redirects = 0;
  uint64_t total_mon_refreshes = 0;
  for (const auto& cp : cli_pool) {
    auto st = cp->stats();
    total_redirects += st.redirects;
    total_mon_refreshes += st.mon_refreshes;
  }
  std::cout << "{\"mode\":\"bench\",\"transport\":\"" << a.transport
            << "\",\"op\":\"" << a.op
            << "\",\"threads\":" << a.threads
            << ",\"clients\":" << num_clients
            << ",\"batch\":" << a.batch
            << ",\"elapsed_s\":" << elapsed
            << ",\"total_items\":" << total_items.load()
            << ",\"total_rpcs\":" << total_rpcs.load()
            << ",\"throughput_per_sec\":" << (static_cast<double>(total_items.load()) / elapsed)
            << ",\"rpcs_per_sec\":" << (static_cast<double>(total_rpcs.load()) / elapsed)
            << ",\"p50_us\":" << pct(all_lats, 50.0)
            << ",\"p99_us\":" << pct(all_lats, 99.0)
            << ",\"p999_us\":" << pct(all_lats, 99.9)
            << ",\"errors\":" << errors.load()
            << ",\"redirects\":" << total_redirects
            << ",\"mon_refreshes\":" << total_mon_refreshes << "}\n";

  rados.shutdown();
  return (errors.load() == 0 && total_items.load() > 0) ? 0 : 1;
}

// ---------------------------------------------------------------------------
// Authentication of the wire protocol (version 2). See doc/dev/tso.rst.
// ---------------------------------------------------------------------------

struct Check {
  std::vector<std::string> failures;
  void operator()(bool ok, const std::string& what) {
    if (!ok) {
      failures.push_back(what);
      std::cerr << "FAIL: " << what << "\n";
    }
  }
};

std::string json_str(const std::string& s) { return "\"" + td::json_escape(s) + "\""; }

int udp_bound_socket(uint16_t port, bool reuseport) {
  int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
  if (fd < 0) return -1;
  int one = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  if (reuseport) ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
  struct sockaddr_in sa {};
  sa.sin_family = AF_INET;
  sa.sin_port = htons(port);
  sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (::bind(fd, reinterpret_cast<struct sockaddr*>(&sa), sizeof(sa)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

uint16_t local_port(int fd) {
  struct sockaddr_in sa {};
  socklen_t l = sizeof(sa);
  ::getsockname(fd, reinterpret_cast<struct sockaddr*>(&sa), &l);
  return ntohs(sa.sin_port);
}

// A TCP and UDP port on 127.0.0.1 that are free right now.
uint16_t free_port() {
  for (int i = 0; i < 50; ++i) {
    int t = ::socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in sa {};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::bind(t, reinterpret_cast<struct sockaddr*>(&sa), sizeof(sa)) != 0) {
      ::close(t);
      continue;
    }
    const uint16_t p = local_port(t);
    int u = udp_bound_socket(p, false);
    ::close(t);
    if (u >= 0) {
      ::close(u);
      return p;
    }
  }
  return 0;
}

// A man in the middle for UDP: clients talk to it (the daemon advertises its
// address), it forwards to the daemon, and before each real reply it can hand
// the client a forged one (a recorded reply, a tampered copy, a forged
// redirect). It also records what clients send.
struct UdpProxy {
  enum Mode {
    PASS, RECORD, REPLAY_OLD, REPLAY_REWRITE, TAMPER_BASE, TAMPER_COUNT, TAMPER_EPOCH,
    TAMPER_STATUS, TAMPER_KEYID, FORGE_REDIRECT,
    // Answers every request itself with a forged version 1 OK reply (values
    // from forged_next up); forwards only version 2 requests to the daemon
    // and passes back only its version 2 replies, so a client never sees a
    // refusal.
    ROGUE_V1,
  };
  int front = -1;
  uint16_t port = 0;
  struct sockaddr_in up {};
  std::atomic<int> mode{PASS};
  std::atomic<bool> stop{false};
  std::thread th;
  std::atomic<uint64_t> v1_in{0}, v2_in{0}, other_in{0}, forged_out{0};
  std::string forged_redirect;
  std::mutex mu;
  std::vector<uint8_t> recorded;
  td::TsoResponse last_real{};
  std::atomic<uint64_t> forged_next{0}, forged_epoch{0}, forged_v1_out{0};
  struct Peer {
    struct sockaddr_in addr;
    int fd;
  };
  std::vector<Peer> peers;

  bool start(uint16_t daemon_port) {
    front = udp_bound_socket(0, false);
    if (front < 0) return false;
    port = local_port(front);
    up.sin_family = AF_INET;
    up.sin_port = htons(daemon_port);
    up.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    th = std::thread([this]() { loop(); });
    return true;
  }
  void shutdown() {
    stop = true;
    if (th.joinable()) th.join();
    for (auto& p : peers) ::close(p.fd);
    if (front >= 0) ::close(front);
  }
  td::TsoResponse real() {
    std::lock_guard<std::mutex> lk(mu);
    return last_real;
  }
  uint64_t recorded_base() {
    std::lock_guard<std::mutex> lk(mu);
    return recorded.size() >= 32 ? td::get_le64(recorded.data() + 24) : 0;
  }

  void loop() {
    uint8_t buf[td::kTsoV2WireSize + td::kMaxRedirectLen];
    while (!stop.load()) {
      std::vector<struct pollfd> pf;
      pf.push_back({front, POLLIN, 0});
      for (auto& p : peers) pf.push_back({p.fd, POLLIN, 0});
      if (::poll(pf.data(), pf.size(), 50) <= 0) continue;
      if (pf[0].revents & POLLIN) {
        struct sockaddr_in from {};
        socklen_t fl = sizeof(from);
        ssize_t n = ::recvfrom(front, buf, sizeof(buf), MSG_DONTWAIT,
                               reinterpret_cast<struct sockaddr*>(&from), &fl);
        if (n > 0) {
          if (n == static_cast<ssize_t>(td::kTsoUdpReqWireSize) && buf[4] == td::TSO_PROTO_VERSION) {
            ++v1_in;
          } else if (n == static_cast<ssize_t>(td::kTsoV2WireSize) &&
                     buf[4] == td::TSO_PROTO_VERSION_AUTH) {
            ++v2_in;
          } else {
            ++other_in;
          }
          if (mode.load() == ROGUE_V1) {
            forge_v1(buf, from);
            if (!(n == static_cast<ssize_t>(td::kTsoV2WireSize) &&
                  buf[4] == td::TSO_PROTO_VERSION_AUTH)) {
              continue;  // version 1: answered by the rogue alone
            }
          }
          Peer* peer = nullptr;
          for (auto& p : peers) {
            if (p.addr.sin_port == from.sin_port && p.addr.sin_addr.s_addr == from.sin_addr.s_addr) {
              peer = &p;
            }
          }
          if (!peer) {
            int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
            ::connect(fd, reinterpret_cast<struct sockaddr*>(&up), sizeof(up));
            peers.push_back({from, fd});
            peer = &peers.back();
          }
          (void)::send(peer->fd, buf, n, 0);
        }
      }
      for (size_t k = 1; k < pf.size(); ++k) {
        if (!(pf[k].revents & POLLIN)) continue;
        Peer p = peers[k - 1];
        ssize_t n = ::recv(p.fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n >= static_cast<ssize_t>(td::kTsoRespWireSize)) handle(p, buf, static_cast<size_t>(n));
      }
    }
  }

  void forge_v1(const uint8_t* req, const struct sockaddr_in& to) {
    td::TsoRequest rq;
    td::decode_request(req, rq);
    const uint32_t cnt = std::max<uint32_t>(1, rq.batch_size);
    td::TsoUdpResponse u;
    u.resp.status = td::TSO_OK;
    u.resp.count = cnt;
    u.resp.epoch = forged_epoch.load();
    u.resp.base_val = forged_next.fetch_add(cnt);
    u.resp.upper_val = u.resp.base_val + (1ULL << 30);
    u.req_id = td::get_le64(req + td::kTsoReqWireSize);
    uint8_t out[td::kTsoUdpRespWireSize];
    td::encode_udp_response(u, out);
    ::sendto(front, out, sizeof(out), 0, reinterpret_cast<const struct sockaddr*>(&to), sizeof(to));
    ++forged_v1_out;
  }

  void handle(const Peer& p, const uint8_t* b, size_t n) {
    if (mode.load() == ROGUE_V1 && b[4] != td::TSO_PROTO_VERSION_AUTH) {
      return;  // the daemon's refusals never reach the client
    }
    td::TsoResponse r;
    td::decode_response(b, r);
    std::vector<uint8_t> f(b, b + n);
    bool forge = true;
    {
      std::lock_guard<std::mutex> lk(mu);
      last_real = r;
      switch (mode.load()) {
        case PASS: forge = false; break;
        case RECORD:
          if (recorded.empty() && r.status == td::TSO_OK) recorded = f;
          forge = false;
          break;
        case REPLAY_OLD: f = recorded; break;
        case REPLAY_REWRITE:
          f = recorded;
          if (f.size() >= 48 && n >= 48) td::put_le64(&f[40], td::get_le64(b + 40));
          break;
        case TAMPER_BASE: td::put_le64(&f[24], td::get_le64(&f[24]) + (1ULL << 20)); break;
        case TAMPER_COUNT: td::put_le32(&f[8], td::get_le32(&f[8]) - 1); break;
        case TAMPER_EPOCH: td::put_le64(&f[16], td::get_le64(&f[16]) + 7); break;
        case TAMPER_STATUS: f[5] = td::TSO_ERR_BAD_REQ; break;
        case TAMPER_KEYID: td::put_le32(&f[12], td::get_le32(&f[12]) + 5); break;
        case ROGUE_V1: forge = false; break;
        case FORGE_REDIRECT:
          f.resize(td::kTsoV2WireSize);
          f[5] = td::TSO_NOT_LEADER;
          td::put_le16(&f[6], static_cast<uint16_t>(forged_redirect.size()));
          f.insert(f.end(), forged_redirect.begin(), forged_redirect.end());
          break;
      }
    }
    if (forge && !f.empty()) {
      ::sendto(front, f.data(), f.size(), 0, reinterpret_cast<const struct sockaddr*>(&p.addr),
               sizeof(p.addr));
      ++forged_out;
    }
    ::sendto(front, b, n, 0, reinterpret_cast<const struct sockaddr*>(&p.addr), sizeof(p.addr));
  }
};

bool wait_active(rados::tso::Server& srv, int ms) {
  const uint64_t dl = now_ns() + static_cast<uint64_t>(ms) * 1000000ULL;
  while (!srv.is_active_leader() && now_ns() < dl) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return srv.is_active_leader();
}

rados::tso::ClientConfig client_cfg(const std::string& domain, rados::tso::Transport tr,
                                    uint64_t failover_ms) {
  rados::tso::ClientConfig c;
  c.domain = domain;
  c.transport = tr;
  c.failover_timeout_ms = failover_ms;
  return c;
}

void update_max(std::atomic<uint64_t>& m, uint64_t v) {
  uint64_t cur = m.load();
  while (v > cur && !m.compare_exchange_weak(cur, v)) {}
}

// Test 1 (and, run as a key with only `mon 'allow r'`, test 10): the domain
// requires authentication; this client's key is its own (client id = the
// global id librados reports); UDP and TCP allocation runs in version 2.
void auth_basic(librados::Rados& rados, const Args& a, Check& check, std::ostream& js) {
  {  // HMAC known answers, RFC 4231 test cases 1 (20-byte key) and 6 (131-byte key)
    struct Kat { std::vector<uint8_t> key; std::string msg; const char* mac; };
    const Kat kats[] = {
        {std::vector<uint8_t>(20, 0x0b), "Hi There",
         "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"},
        {std::vector<uint8_t>(131, 0xaa), "Test Using Larger Than Block-Size Key - Hash Key First",
         "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"},
    };
    for (const auto& k : kats) {
      td::HmacKey hk;
      td::hmac_key_init(hk, k.key.data(), k.key.size());
      uint8_t mac[32];
      td::hmac_sha256(hk, k.msg.data(), k.msg.size(), nullptr, 0, nullptr, 0, mac);
      check(td::to_hex(mac, 32) == k.mac,
            "HMAC-SHA256 RFC 4231 with a " + std::to_string(k.key.size()) + "-byte key");
    }
  }
  rados::tso::DomainSnapshot snap;
  int r = rados::tso::query_domain_status(&rados, a.domain, snap);
  check(r == 0 && snap.valid && snap.auth_required && snap.auth_key_id > 0,
        "domain " + a.domain + " requires authentication and has a key (r=" + std::to_string(r) + ")");
  OwnKey key;
  std::string st;
  r = fetch_own_key(rados, a.domain, key, &st);
  const uint64_t inst = rados.get_instance_id();
  check(r == 0, "tso client-key answered (r=" + std::to_string(r) + " " + st + ")");
  check(key.client_id == inst, "client key is for this client's global id: client_id=" +
        std::to_string(key.client_id) + " instance_id=" + std::to_string(inst));
  check(key.key_id == snap.auth_key_id, "client key under the current key id");
  js << "\"instance_id\":" << inst << ",\"client_id\":" << key.client_id
     << ",\"key_id\":" << key.key_id;
  for (auto tr : {rados::tso::Transport::UDP, rados::tso::Transport::TCP}) {
    const char* tn = tr == rados::tso::Transport::UDP ? "udp" : "tcp";
    rados::tso::Client cli(&rados, client_cfg(a.domain, tr, 10000));
    uint64_t prev = 0;
    int errs = 0;
    for (int i = 0; i < 200; ++i) {
      uint64_t ts = 0;
      if (cli.alloc_ts(ts) != 0 || ts <= prev) ++errs;
      prev = ts;
    }
    uint64_t base = 0, seq = 0, rts = 0;
    uint32_t cnt = 0;
    if (cli.alloc_ts_batch(128, base, cnt) != 0 || cnt != 128 || base <= prev) ++errs;
    if (cli.alloc_seq(seq, 4) != 0 || seq == 0) ++errs;
    if (cli.alloc_read_ts(rts) != 0 || rts <= base + cnt - 1) ++errs;
    auto cs = cli.stats();
    check(errs == 0, std::string(tn) + ": allocations in version 2 failed: " + std::to_string(errs));
    check(cs.auth_required && cs.auth_rpcs >= 203 && cs.auth_rejected_replies == 0 &&
              cs.auth_key_id == key.key_id && cs.auth_client_id == inst,
          std::string(tn) + ": client stats show version 2: required=" +
              std::to_string(cs.auth_required) + " auth_rpcs=" + std::to_string(cs.auth_rpcs) +
              " rejected=" + std::to_string(cs.auth_rejected_replies));
    js << ",\"" << tn << "_auth_rpcs\":" << cs.auth_rpcs << ",\"" << tn
       << "_remote_rpcs\":" << cs.remote_rpcs;
  }
}

int run_auth_basic(const Args& a) {
  librados::Rados rados;
  if (connect_rados(a, rados) < 0) {
    std::cerr << "rados connect failed\n";
    return 1;
  }
  Check check;
  std::ostringstream js;
  auth_basic(rados, a, check, js);
  rados.shutdown();
  std::cout << "{\"mode\":\"auth-basic\",\"status\":\"" << (check.failures.empty() ? "PASS" : "FAIL")
            << "\"," << js.str() << ",\"failures\":" << check.failures.size() << "}\n";
  return check.failures.empty() ? 0 : 1;
}

// Test 2: a rogue process on the daemon's own host binds its UDP port
// (SO_REUSEPORT, same user) and answers every request it receives with a
// plausible reply carrying a bogus timestamp, in version 1 and as a version 2
// reply with a wrong tag. The kernel hands each client socket's flow to one
// socket of the group, so the clients whose flows land on the rogue get
// nothing from the daemon until they reconnect.
void auth_rogue(librados::Rados& rados, const Args& a, Check& check, std::ostream& js) {
  rados::tso::DomainSnapshot snap;
  rados::tso::query_domain_status(&rados, a.domain, snap);
  std::string host;
  uint16_t port = 0;
  td::split_host_port(snap.active_addr, host, port);
  int rfd = udp_bound_socket(port, /*reuseport=*/true);
  check(rfd >= 0, "rogue bound the daemon's UDP port " + snap.active_addr + " with SO_REUSEPORT");
  if (rfd < 0) return;
  constexpr uint64_t kBogus = (1ULL << 61);
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> rogue_rx{0}, rogue_tx{0};
  std::thread rogue([&]() {
    uint8_t b[128];
    uint64_t k = 0;
    while (!stop.load()) {
      struct pollfd pfd {rfd, POLLIN, 0};
      if (::poll(&pfd, 1, 50) <= 0) continue;
      struct sockaddr_in from {};
      socklen_t fl = sizeof(from);
      ssize_t n = ::recvfrom(rfd, b, sizeof(b), MSG_DONTWAIT,
                             reinterpret_cast<struct sockaddr*>(&from), &fl);
      if (n < 40) continue;
      ++rogue_rx;
      td::TsoRequest rq;
      td::decode_request(b, rq);
      const uint64_t req_id = td::get_le64(b + 32);
      td::TsoResponse rs;
      rs.status = td::TSO_OK;
      rs.count = std::max<uint32_t>(1, rq.batch_size);
      rs.epoch = snap.epoch;
      rs.base_val = kBogus + (k << 20);
      rs.upper_val = kBogus + (1ULL << 40);
      uint8_t out[64];
      size_t len;
      if (++k % 2) {
        td::TsoUdpResponse u;
        u.resp = rs;
        u.req_id = req_id;
        td::encode_udp_response(u, out);
        len = td::kTsoUdpRespWireSize;
      } else {
        td::TsoV2Response v;
        v.resp = rs;
        v.resp.version = td::TSO_PROTO_VERSION_AUTH;
        v.resp.reserved = rq.reserved;
        v.req_id = req_id;
        td::encode_v2_response(v, out);
        const uint64_t junk = td::random_u64();
        std::memcpy(out + td::kTsoV2TagOffset, &junk, 8);
        std::memcpy(out + td::kTsoV2TagOffset + 8, &junk, 8);
        len = td::kTsoV2WireSize;
      }
      ::sendto(rfd, out, len, 0, reinterpret_cast<struct sockaddr*>(&from), fl);
      ++rogue_tx;
    }
  });

  constexpr int kClients = 4, kThreads = 8, kSeconds = 5;
  std::vector<std::unique_ptr<rados::tso::Client>> clis;
  for (int i = 0; i < kClients; ++i) {
    clis.push_back(std::make_unique<rados::tso::Client>(
        &rados, client_cfg(a.domain, rados::tso::Transport::UDP, 10000)));
  }
  std::atomic<uint64_t> allocs{0}, errors{0}, bogus{0}, nonmono{0}, max_stall_ns{0};
  std::vector<std::thread> ws;
  const uint64_t stop_at = now_ns() + kSeconds * 1000000000ULL;
  for (int t = 0; t < kThreads; ++t) {
    ws.emplace_back([&]() {
      std::vector<uint64_t> prev(kClients, 0);
      while (now_ns() < stop_at) {
        for (int c = 0; c < kClients; ++c) {
          uint64_t ts = 0;
          const uint64_t t0 = now_ns();
          int rc = clis[c]->alloc_ts(ts);
          update_max(max_stall_ns, now_ns() - t0);
          if (rc != 0) { ++errors; continue; }
          ++allocs;
          if (ts >= kBogus) ++bogus;
          if (ts <= prev[c]) ++nonmono;
          prev[c] = ts;
        }
      }
    });
  }
  for (auto& w : ws) w.join();
  stop = true;
  rogue.join();
  ::close(rfd);
  uint64_t rejected = 0, hints = 0;
  for (auto& c : clis) {
    rejected += c->stats().auth_rejected_replies;
    hints += c->stats().auth_hint_refreshes;
  }
  check(rogue_rx.load() > 0, "the rogue received requests (" + std::to_string(rogue_rx.load()) + ")");
  check(bogus.load() == 0, "no bogus timestamp returned (" + std::to_string(bogus.load()) + ")");
  check(nonmono.load() == 0, "timestamps monotonic per client and thread");
  check(rejected > 0, "clients counted rejected replies (" + std::to_string(rejected) + ")");
  check(allocs.load() > 0, "clients made progress");
  js << ",\"rogue\":{\"rogue_rx\":" << rogue_rx.load() << ",\"rogue_tx\":" << rogue_tx.load()
     << ",\"allocs\":" << allocs.load() << ",\"errors\":" << errors.load()
     << ",\"bogus_returned\":" << bogus.load() << ",\"rejected_replies\":" << rejected
     << ",\"hint_refreshes\":" << hints
     << ",\"max_stall_ms\":" << max_stall_ns.load() / 1e6 << "}";
}

// Tests 3, 4, 5, 6 and 8 (first half) against an in-process daemon behind
// UdpProxy.
void auth_mitm(librados::Rados& rados, const Args& a, Check& check, std::ostream& js) {
  const std::string dom = a.domain + "-mitm";
  mon_cmd(rados, "{\"prefix\": \"tso rm\", \"domain\": " + json_str(dom) + ", \"purge\": true}");
  const uint16_t dport = free_port();
  UdpProxy proxy;
  int rogue_fd = udp_bound_socket(0, false);  // where a forged redirect points
  const uint16_t rogue_port = local_port(rogue_fd);
  proxy.forged_redirect = "127.0.0.1:" + std::to_string(rogue_port);
  check(dport != 0 && proxy.start(dport), "proxy started");
  rados::tso::ServerConfig scfg;
  scfg.domain = dom;
  scfg.member_id = "auth-mitm";
  scfg.bind_addr = "127.0.0.1:" + std::to_string(dport);
  scfg.advertise_addr = "127.0.0.1:" + std::to_string(proxy.port);
  scfg.lease_ttl_ms = 5000;
  scfg.window_ms = 10000;
  scfg.heartbeat_ms = 250;
  scfg.udp_threads = 2;
  rados::tso::Server srv(&rados, scfg);
  check(srv.start() == 0 && wait_active(srv, 5000), "in-process daemon active on " + dom);
  const std::string real_addr = "127.0.0.1:" + std::to_string(dport);
  OwnKey key;
  check(fetch_own_key(rados, dom, key) == 0, "own key for " + dom);
  auto fresh = [&]() {
    return std::make_unique<rados::tso::Client>(
        &rados, client_cfg(dom, rados::tso::Transport::UDP, 3000));
  };

  // Test 3: replay. Client X's reply, recorded, delivered to client Y (same
  // key; a fresh client, so that no floor of its own rejects it) as it stands
  // and with Y's request id written over X's.
  proxy.mode = UdpProxy::RECORD;
  auto x = fresh();
  uint64_t tx = 0;
  check(x->alloc_ts(tx) == 0 && proxy.recorded_base() == tx, "replay: X's reply recorded");
  const uint64_t recorded_base = proxy.recorded_base();
  for (int m : {int(UdpProxy::REPLAY_OLD), int(UdpProxy::REPLAY_REWRITE)}) {
    proxy.mode = m;
    auto y = fresh();
    uint64_t ty = 0;
    const uint64_t forged0 = proxy.forged_out.load();
    int rc = y->alloc_ts(ty);
    const auto real = proxy.real();
    const std::string tag =
        m == UdpProxy::REPLAY_OLD ? "replay (as is)" : "replay (request id rewritten)";
    check(proxy.forged_out.load() > forged0, tag + ": replayed reply delivered");
    check(rc == 0 && ty != recorded_base && ty == real.base_val,
          tag + ": client returned the real reply, not the replayed one: rc=" + std::to_string(rc) +
              " got=" + std::to_string(ty) + " replayed=" + std::to_string(recorded_base) +
              " real=" + std::to_string(real.base_val));
    check(y->stats().auth_rejected_replies >= 1, tag + ": counted as rejected");
  }

  // Test 4: tampering with each field of a real reply (keeping its tag), and
  // a forged redirect; the tampered copy arrives first, the real one next.
  struct T {
    int mode;
    const char* name;
  };
  const T tampers[] = {{UdpProxy::TAMPER_BASE, "value"},   {UdpProxy::TAMPER_COUNT, "count"},
                       {UdpProxy::TAMPER_EPOCH, "epoch"},  {UdpProxy::TAMPER_STATUS, "status"},
                       {UdpProxy::TAMPER_KEYID, "key_id"}, {UdpProxy::FORGE_REDIRECT, "redirect"}};
  js << ",\"tamper_rejected\":{";
  bool first = true;
  for (const auto& t : tampers) {
    proxy.mode = t.mode;
    auto c = fresh();
    uint64_t base = 0, epoch = 0;
    uint32_t cnt = 0;
    int rc = c->alloc_ts_batch(4, base, cnt, 0, &epoch);
    const auto real = proxy.real();
    const auto cs = c->stats();
    const std::string tag = std::string("tamper ") + t.name;
    check(rc == 0 && base == real.base_val && cnt == 4 && cnt == real.count && epoch == real.epoch,
          tag + ": client returned the real reply: rc=" + std::to_string(rc) + " base=" +
              std::to_string(base) + "/" + std::to_string(real.base_val) + " count=" +
              std::to_string(cnt) + " epoch=" + std::to_string(epoch) + "/" +
              std::to_string(real.epoch));
    check(cs.auth_rejected_replies >= 1 && cs.redirects == 0 && cs.auth_key_fetches == 1,
          tag + ": rejected, no redirect followed, no key refetch: rejected=" +
              std::to_string(cs.auth_rejected_replies) + " redirects=" +
              std::to_string(cs.redirects) + " key_fetches=" + std::to_string(cs.auth_key_fetches));
    js << (first ? "" : ",") << "\"" << t.name << "\":" << cs.auth_rejected_replies;
    first = false;
  }
  js << "}";
  {
    uint8_t b[64];
    ssize_t n = ::recv(rogue_fd, b, sizeof(b), MSG_DONTWAIT);
    check(n < 0, "forged redirect not followed: the address it named got no request");
  }
  proxy.mode = UdpProxy::PASS;

  // Test 4 (every bit) and 5 (cross-wiring), on the reply check itself: a
  // real reply with a redirect (asked with a too new epoch) and a real OK
  // reply, each with every single bit changed in turn; a reply to an
  // alloc_seq taken for an alloc_ts, and a reply for another request id.
  {
    int fd = td::connect_udp(real_addr, 500);
    RawReply rr;
    const uint64_t id1 = td::random_u64();
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 1, 1ULL << 40, id1, rr, 500);
    check(rr.verified && rr.resp.status == td::TSO_NOT_LEADER && !rr.redir.empty(),
          "raw: a redirect reply (status " + std::to_string(rr.resp.status) + ")");
    RawReply ok;
    const uint64_t id2 = td::random_u64();
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 2, 0, id2, ok, 500);
    check(ok.verified && ok.resp.status == td::TSO_OK, "raw: an OK reply");
    int accepted = 0, flips = 0;
    for (auto* rp : {&rr, &ok}) {
      const uint64_t id = rp == &rr ? id1 : id2;
      for (size_t i = 0; i < rp->bytes.size(); ++i) {
        for (int bit = 0; bit < 8; ++bit) {
          std::vector<uint8_t> f = rp->bytes;
          f[i] ^= static_cast<uint8_t>(1U << bit);
          td::TsoResponse r;
          std::string rd;
          ++flips;
          if (td::check_v2_reply(key.kc, td::TSO_OP_ALLOC_TS, id, f.data(), f.size(), r, rd)) {
            ++accepted;
          }
        }
      }
    }
    check(accepted == 0, "every single-bit change of a reply is rejected (" +
                             std::to_string(accepted) + " of " + std::to_string(flips) +
                             " accepted)");
    js << ",\"bit_flips_rejected\":" << flips - accepted;
    RawReply sq;
    const uint64_t id3 = td::random_u64();
    raw_udp(fd, &key, td::TSO_OP_ALLOC_SEQ, 1, 0, id3, sq, 500);
    td::TsoResponse r;
    std::string rd;
    check(sq.verified, "raw: an alloc_seq reply");
    check(!td::check_v2_reply(key.kc, td::TSO_OP_ALLOC_TS, id3, sq.bytes.data(), sq.bytes.size(),
                              r, rd),
          "cross-wire: an alloc_seq reply is not an alloc_ts reply");
    check(!td::check_v2_reply(key.kc, td::TSO_OP_ALLOC_SEQ, id3 + 1, sq.bytes.data(),
                              sq.bytes.size(), r, rd),
          "cross-wire: a reply to another request id is rejected");
    check(!td::check_v2_reply(key.kc, td::TSO_OP_ALLOC_READ_TS, id2, ok.bytes.data(),
                              ok.bytes.size(), r, rd),
          "cross-wire: an alloc_ts reply is not an alloc_read_ts reply");

    // Test 6: requests the daemon must not serve.
    librados::Rados other;
    OwnKey okey;
    check(connect_rados(a, other) == 0 && fetch_own_key(other, dom, okey) == 0 &&
              okey.client_id != key.client_id,
          "another client's key");
    check(!td::check_v2_reply(okey.kc, td::TSO_OP_ALLOC_TS, id2, ok.bytes.data(), ok.bytes.size(),
                              r, rd),
          "cross-wire: a reply for another client is rejected");
    const auto s0 = srv.stats();
    RawReply x1, x2, x3, x4, x5, x6;
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), x1, 300, &okey.kc);
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), x2, 300, nullptr, okey.client_id);
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), x3, 300, nullptr,
            0x5EED5EED5EEDULL);
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), x4, 300, nullptr, 0,
            key.key_id + 50);
    raw_udp(fd, nullptr, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), x5, 300);
    const auto s1 = srv.stats();
    check(!x1.got, "our client id tagged with another client's key: no answer");
    check(!x2.got, "another client's id tagged with our key: no answer");
    check(!x3.got, "a made-up client id: no answer");
    check(x4.got && x4.version == 2 && x4.resp.status == td::TSO_ERR_KEY_UNKNOWN &&
              x4.resp.count == 0,
          "an unknown key id: TSO_ERR_KEY_UNKNOWN, nothing allocated");
    check(x5.got && x5.version == 1 && x5.resp.status == td::TSO_ERR_UNSUPPORTED_VERSION,
          "version 1 refused");
    check(s1.auth_bad_tag - s0.auth_bad_tag == 3 && s1.auth_unknown_key - s0.auth_unknown_key == 1 &&
              s1.auth_v1_refused - s0.auth_v1_refused == 1 && s1.tso_served == s0.tso_served,
          "daemon counted 3 bad tags, 1 unknown key, 1 version 1 and served nothing: bad_tag+" +
              std::to_string(s1.auth_bad_tag - s0.auth_bad_tag) + " unknown+" +
              std::to_string(s1.auth_unknown_key - s0.auth_unknown_key) + " v1+" +
              std::to_string(s1.auth_v1_refused - s0.auth_v1_refused) + " served+" +
              std::to_string(s1.tso_served - s0.tso_served));
    raw_udp(fd, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), x6, 300);
    check(x6.verified && x6.resp.status == td::TSO_OK, "control: our own id and key is served");
    RawReply t1, t2;
    check(raw_tcp(real_addr, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), t1, &okey.kc) ==
                  -ECONNRESET &&
              !t1.got,
          "TCP: another client's key: connection closed without an answer");
    check(raw_tcp(real_addr, &key, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), t2) == 0 &&
              t2.verified && t2.resp.status == td::TSO_OK,
          "TCP: control served");
    other.shutdown();
    ::close(fd);
  }

  // Test 8 (first half): this client, told that the domain requires
  // authentication, sent the daemon nothing but version 2.
  check(proxy.v2_in.load() > 0 && proxy.v1_in.load() == 0 && proxy.other_in.load() == 0,
        "the client spoke only version 2 to a domain that requires it: v2=" +
            std::to_string(proxy.v2_in.load()) + " v1=" + std::to_string(proxy.v1_in.load()) +
            " other=" + std::to_string(proxy.other_in.load()));
  js << ",\"proxy_v2_requests\":" << proxy.v2_in.load()
     << ",\"proxy_v1_requests\":" << proxy.v1_in.load();
  srv.stop();
  proxy.shutdown();
  ::close(rogue_fd);
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  mon_cmd(rados, "{\"prefix\": \"tso rm\", \"domain\": " + json_str(dom) + ", \"purge\": true}");
}

// Test 8 (second half): a domain that does not require authentication works in
// version 1 and refuses version 2, and clients follow the domain's mode when
// `tso config` changes it, without errors.
void auth_v1_domain(librados::Rados& rados, const Args& a, Check& check, std::ostream& js) {
  const std::string dom = a.domain + "-v1";
  mon_cmd(rados, "{\"prefix\": \"tso rm\", \"domain\": " + json_str(dom) + ", \"purge\": true}");
  int r = mon_cmd(rados, "{\"prefix\": \"tso config\", \"domain\": " + json_str(dom) +
                             ", \"auth_required\": false}");
  check(r == 0, "tso config auth_required=false");
  rados::tso::ServerConfig scfg;
  scfg.domain = dom;
  scfg.member_id = "auth-v1";
  scfg.bind_addr = "127.0.0.1:0";
  scfg.lease_ttl_ms = 5000;
  scfg.window_ms = 10000;
  scfg.heartbeat_ms = 250;
  scfg.udp_threads = 2;
  rados::tso::Server srv(&rados, scfg);
  check(srv.start() == 0 && wait_active(srv, 5000), "in-process daemon active on " + dom);
  rados::tso::Client cli(&rados, client_cfg(dom, rados::tso::Transport::UDP, 10000));
  rados::tso::Client tcli(&rados, client_cfg(dom, rados::tso::Transport::TCP, 10000));
  uint64_t ts = 0;
  int errs = 0;
  for (int i = 0; i < 100; ++i) {
    if (cli.alloc_ts(ts) != 0) ++errs;
    if (tcli.alloc_ts(ts) != 0) ++errs;
  }
  const auto cs = cli.stats();
  const auto ss = srv.stats();
  check(errs == 0 && !cs.auth_required && cs.auth_rpcs == 0 && cs.remote_rpcs >= 100 &&
            !ss.auth_required && ss.auth_requests == 0,
        "version 1 domain: allocations in version 1 (errors=" + std::to_string(errs) + ")");
  {
    OwnKey fake;  // any key: the daemon must refuse version 2 before looking at it
    fake.client_id = rados.get_instance_id();
    fake.key_id = 1;
    uint8_t zero[32] = {};
    td::hmac_key_init(fake.kc, zero, sizeof(zero));
    int fd = td::connect_udp(srv.advertise_addr(), 500);
    RawReply rr;
    raw_udp(fd, &fake, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), rr, 500);
    ::close(fd);
    check(rr.got && rr.version == 1 && rr.resp.status == td::TSO_ERR_UNSUPPORTED_VERSION &&
              srv.stats().auth_v2_refused == 1,
          "version 1 domain: version 2 refused in version 1");
  }
  // Switch the mode under load, both ways.
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> n{0}, e{0}, max_stall_ns{0};
  std::vector<std::thread> ws;
  for (auto* c : {&cli, &tcli}) {
    ws.emplace_back([&, c]() {
      while (!stop.load()) {
        uint64_t t = 0;
        const uint64_t t0 = now_ns();
        if (c->alloc_ts(t) != 0) ++e; else ++n;
        update_max(max_stall_ns, now_ns() - t0);
      }
    });
  }
  auto set_mode = [&](bool on) {
    return mon_cmd(rados, "{\"prefix\": \"tso config\", \"domain\": " + json_str(dom) +
                              ", \"auth_required\": " + (on ? "true" : "false") + "}");
  };
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  check(set_mode(true) == 0, "tso config auth_required=true");
  std::this_thread::sleep_for(std::chrono::milliseconds(3000));
  const auto on_u = cli.stats(), on_t = tcli.stats();
  const auto on_s = srv.stats();
  check(set_mode(false) == 0, "tso config auth_required=false again");
  std::this_thread::sleep_for(std::chrono::milliseconds(3000));
  stop = true;
  for (auto& w : ws) w.join();
  const auto off_u = cli.stats(), off_t = tcli.stats();
  check(on_u.auth_required && on_t.auth_required && on_u.auth_rpcs > 0 && on_t.auth_rpcs > 0 &&
            on_s.auth_required,
        "after auth_required=true both clients speak version 2: udp auth_rpcs=" +
            std::to_string(on_u.auth_rpcs) + " tcp auth_rpcs=" + std::to_string(on_t.auth_rpcs));
  check(!off_u.auth_required && !off_t.auth_required &&
            off_u.remote_rpcs - off_u.auth_rpcs > on_u.remote_rpcs - on_u.auth_rpcs,
        "after auth_required=false both clients speak version 1 again");
  check(e.load() == 0, "no error while the mode changed (errors=" + std::to_string(e.load()) + ")");
  js << ",\"mode_switch\":{\"allocs\":" << n.load() << ",\"errors\":" << e.load()
     << ",\"max_stall_ms\":" << max_stall_ns.load() / 1e6
     << ",\"udp_hint_refreshes\":" << off_u.auth_hint_refreshes
     << ",\"tcp_hint_refreshes\":" << off_t.auth_hint_refreshes << "}";
  srv.stop();
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  mon_cmd(rados, "{\"prefix\": \"tso rm\", \"domain\": " + json_str(dom) + ", \"purge\": true}");
}

// A client running against a domain without authentication, behind a
// responder that answers every request with a forged version 1 reply and
// suppresses every refusal from the daemon. After `tso config <domain>
// auth_required=true` the client must stop accepting version 1 replies within
// its auth_off_recheck_ms (shortened here), from its periodic re-read of the
// domain state alone, and allocate only from the real daemon.
void auth_off_switch(librados::Rados& rados, const Args& a, Check& check, std::ostream& js) {
  const std::string dom = a.domain + "-offsw";
  constexpr uint64_t kRecheckMs = 2000;
  mon_cmd(rados, "{\"prefix\": \"tso rm\", \"domain\": " + json_str(dom) + ", \"purge\": true}");
  check(mon_cmd(rados, "{\"prefix\": \"tso config\", \"domain\": " + json_str(dom) +
                           ", \"auth_required\": false}") == 0,
        "off-switch: tso config auth_required=false");
  const uint16_t dport = free_port();
  UdpProxy proxy;
  check(dport != 0 && proxy.start(dport), "off-switch: proxy started");
  rados::tso::ServerConfig scfg;
  scfg.domain = dom;
  scfg.member_id = "auth-offsw";
  scfg.bind_addr = "127.0.0.1:" + std::to_string(dport);
  scfg.advertise_addr = "127.0.0.1:" + std::to_string(proxy.port);
  scfg.lease_ttl_ms = 5000;
  scfg.window_ms = 10000;
  scfg.heartbeat_ms = 250;
  scfg.udp_threads = 2;
  rados::tso::Server srv(&rados, scfg);
  check(srv.start() == 0 && wait_active(srv, 5000), "off-switch: daemon active on " + dom);
  // Every real value from now on is >= r0; the rogue's are below it.
  uint64_t r0 = 0, ep = 0;
  uint32_t rc0 = 0;
  check(srv.local_alloc_ts(1, 0, 0, r0, rc0, ep) == 0 && r0 > (1ULL << 41),
        "off-switch: a real value from the daemon");
  proxy.forged_next = r0 - (1ULL << 40);
  proxy.forged_epoch = ep;
  proxy.mode = UdpProxy::ROGUE_V1;

  auto cfg = client_cfg(dom, rados::tso::Transport::UDP, 10000);
  cfg.auth_off_recheck_ms = kRecheckMs;
  rados::tso::Client cli(&rados, cfg);
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> forged{0}, real{0}, errors{0}, nonmono{0}, last_forged_ns{0},
      forged_after{0}, first_real_ns{0};
  std::atomic<uint64_t> switch_ns{0};
  std::vector<std::thread> ws;
  for (int t = 0; t < 4; ++t) {
    ws.emplace_back([&]() {
      uint64_t prev = 0;
      while (!stop.load()) {
        uint64_t ts = 0;
        if (cli.alloc_ts(ts) != 0) { ++errors; continue; }
        const uint64_t now = now_ns();
        if (ts <= prev) ++nonmono;
        prev = ts;
        if (ts < r0) {
          ++forged;
          update_max(last_forged_ns, now);
          if (switch_ns.load() != 0) ++forged_after;
        } else {
          ++real;
          uint64_t z = 0;
          first_real_ns.compare_exchange_strong(z, now);
        }
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  const uint64_t forged_before = forged.load(), real_before = real.load();
  switch_ns = now_ns();
  check(mon_cmd(rados, "{\"prefix\": \"tso config\", \"domain\": " + json_str(dom) +
                           ", \"auth_required\": true}") == 0,
        "off-switch: tso config auth_required=true");
  std::this_thread::sleep_for(std::chrono::milliseconds(kRecheckMs + 3000));
  stop = true;
  for (auto& w : ws) w.join();
  const auto cs = cli.stats();
  const double stop_ms = last_forged_ns.load() > switch_ns.load()
                             ? (last_forged_ns.load() - switch_ns.load()) / 1e6 : 0.0;
  check(forged_before > 0 && real_before == 0,
        "off-switch: before the switch the client took only the rogue's values (forged=" +
            std::to_string(forged_before) + " real=" + std::to_string(real_before) + ")");
  check(stop_ms <= kRecheckMs + 1000,
        "off-switch: forged values accepted until " + std::to_string(stop_ms) +
            " ms after the switch (bound " + std::to_string(kRecheckMs + 1000) + " ms)");
  check(real.load() > 0 && cs.auth_required && cs.auth_rpcs > 0 && cs.auth_mode_rechecks >= 1,
        "off-switch: afterwards the client allocates from the daemon in version 2 (real=" +
            std::to_string(real.load()) + " auth_rpcs=" + std::to_string(cs.auth_rpcs) +
            " rechecks=" + std::to_string(cs.auth_mode_rechecks) + ")");
  check(errors.load() == 0 && nonmono.load() == 0,
        "off-switch: no error, no value out of order (errors=" + std::to_string(errors.load()) + ")");
  js << ",\"off_switch\":{\"forged_before\":" << forged_before
     << ",\"forged_after_switch\":" << forged_after.load()
     << ",\"last_forged_ms_after_switch\":" << stop_ms
     << ",\"first_real_ms_after_switch\":"
     << (first_real_ns.load() > switch_ns.load() ? (first_real_ns.load() - switch_ns.load()) / 1e6 : 0.0)
     << ",\"real\":" << real.load() << ",\"errors\":" << errors.load()
     << ",\"rechecks\":" << cs.auth_mode_rechecks
     << ",\"rogue_v1_replies\":" << proxy.forged_v1_out.load() << "}";
  proxy.mode = UdpProxy::PASS;
  srv.stop();
  proxy.shutdown();
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  mon_cmd(rados, "{\"prefix\": \"tso rm\", \"domain\": " + json_str(dom) + ", \"purge\": true}");
}

int run_auth_off_switch(const Args& a) {
  librados::Rados rados;
  if (connect_rados(a, rados) < 0) {
    std::cerr << "rados connect failed\n";
    return 1;
  }
  Check check;
  std::ostringstream js;
  js << "\"x\":0";
  auth_off_switch(rados, a, check, js);
  rados.shutdown();
  std::cout << "{\"mode\":\"auth-off-switch\",\"status\":\"" << (check.failures.empty() ? "PASS" : "FAIL")
            << "\"," << js.str() << ",\"failures\":" << check.failures.size() << "}\n";
  return check.failures.empty() ? 0 : 1;
}

int run_auth(const Args& a) {
  librados::Rados rados;
  if (connect_rados(a, rados) < 0) {
    std::cerr << "rados connect failed\n";
    return 1;
  }
  Check check;
  std::ostringstream js;
  auth_basic(rados, a, check, js);
  auth_mitm(rados, a, check, js);
  auth_v1_domain(rados, a, check, js);
  auth_off_switch(rados, a, check, js);
  auth_rogue(rados, a, check, js);
  rados.shutdown();
  std::cout << "{\"mode\":\"auth\",\"status\":\"" << (check.failures.empty() ? "PASS" : "FAIL")
            << "\"," << js.str() << ",\"failures\":" << check.failures.size() << "}\n";
  return check.failures.empty() ? 0 : 1;
}

// Test 7: `tso rotate-key` twice while clients allocate over UDP and TCP: no
// error, no value out of order, the stall measured; the key of before the
// first rotation still works after it and no longer after the second.
int run_auth_rotate(const Args& a) {
  librados::Rados rados;
  if (connect_rados(a, rados) < 0) {
    std::cerr << "rados connect failed\n";
    return 1;
  }
  Check check;
  OwnKey k0;
  check(fetch_own_key(rados, a.domain, k0) == 0, "own key before rotating");
  std::vector<std::unique_ptr<rados::tso::Client>> clis;
  clis.push_back(std::make_unique<rados::tso::Client>(
      &rados, client_cfg(a.domain, rados::tso::Transport::UDP, 10000)));
  clis.push_back(std::make_unique<rados::tso::Client>(
      &rados, client_cfg(a.domain, rados::tso::Transport::TCP, 10000)));
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> n{0}, e{0}, nonmono{0}, max_stall_ns{0};
  std::vector<std::thread> ws;
  for (int t = 0; t < 8; ++t) {
    ws.emplace_back([&, t]() {
      auto& c = *clis[t < 6 ? 0 : 1];
      uint64_t prev = 0;
      while (!stop.load()) {
        uint64_t ts = 0;
        const uint64_t t0 = now_ns();
        if (c.alloc_ts(ts) != 0) { ++e; continue; }
        update_max(max_stall_ns, now_ns() - t0);
        ++n;
        if (ts <= prev) ++nonmono;
        prev = ts;
      }
    });
  }
  auto rotate = [&]() {
    std::string out, st;
    int r = mon_cmd(rados, "{\"prefix\": \"tso rotate-key\", \"domain\": " + json_str(a.domain) +
                               ", \"format\": \"json\"}", &out, &st);
    check(r == 0, "tso rotate-key (r=" + std::to_string(r) + " " + st + ")");
  };
  auto raw_with = [&](const OwnKey& k, RawReply& rr) {
    rados::tso::DomainSnapshot s;
    rados::tso::query_domain_status(&rados, a.domain, s);
    int fd = td::connect_udp(s.active_addr, 500);
    raw_udp(fd, &k, td::TSO_OP_ALLOC_TS, 1, 0, td::random_u64(), rr, 500);
    ::close(fd);
  };
  std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  rotate();
  std::this_thread::sleep_for(std::chrono::milliseconds(2500));
  RawReply after1;
  raw_with(k0, after1);
  check(after1.verified && after1.resp.status == td::TSO_OK,
        "after one rotation the previous key is still accepted (status " +
            std::to_string(after1.resp.status) + ")");
  rotate();
  std::this_thread::sleep_for(std::chrono::milliseconds(2500));
  stop = true;
  for (auto& w : ws) w.join();
  RawReply after2;
  raw_with(k0, after2);
  check(after2.got && after2.resp.status == td::TSO_ERR_KEY_UNKNOWN && after2.resp.count == 0,
        "after two rotations the first key no longer works (status " +
            std::to_string(after2.resp.status) + ")");
  OwnKey k2;
  check(fetch_own_key(rados, a.domain, k2) == 0 && k2.key_id == k0.key_id + 2,
        "key id moved up by two");
  RawReply cur;
  raw_with(k2, cur);
  check(cur.verified && cur.resp.status == td::TSO_OK, "the current key works");
  const auto us = clis[0]->stats(), tcs = clis[1]->stats();
  check(us.auth_key_id == k2.key_id && tcs.auth_key_id == k2.key_id,
        "both clients switched to the new key (udp " + std::to_string(us.auth_key_id) + ", tcp " +
            std::to_string(tcs.auth_key_id) + ")");
  check(e.load() == 0 && nonmono.load() == 0,
        "no error surfaced and no value out of order (errors=" + std::to_string(e.load()) + ")");
  std::cout << "{\"mode\":\"auth-rotate\",\"status\":\"" << (check.failures.empty() ? "PASS" : "FAIL")
            << "\",\"allocs\":" << n.load() << ",\"errors\":" << e.load()
            << ",\"max_stall_ms\":" << max_stall_ns.load() / 1e6
            << ",\"key_id_before\":" << k0.key_id << ",\"key_id_after\":" << k2.key_id
            << ",\"udp_key_fetches\":" << us.auth_key_fetches
            << ",\"tcp_key_fetches\":" << tcs.auth_key_fetches
            << ",\"udp_rejected\":" << us.auth_rejected_replies
            << ",\"tcp_rejected\":" << tcs.auth_rejected_replies
            << ",\"failures\":" << check.failures.size() << "}\n";
  rados.shutdown();
  return check.failures.empty() ? 0 : 1;
}

} // anonymous namespace

int main(int argc, char** argv) {
  Args a = parse_args(argc, argv);
  if (a.mode == "unit") return run_unit(a);
  if (a.mode == "ipv6") return run_ipv6(a);
  if (a.mode == "linearizability") return run_linearizability(a);
  if (a.mode == "stress") return run_stress(a);
  if (a.mode == "bench") return run_bench(a);
  if (a.mode == "auth") return run_auth(a);
  if (a.mode == "auth-basic") return run_auth_basic(a);
  if (a.mode == "auth-rotate") return run_auth_rotate(a);
  if (a.mode == "auth-off-switch") return run_auth_off_switch(a);
  std::cerr << "Unknown --mode: " << a.mode << "\n";
  return 2;
}
