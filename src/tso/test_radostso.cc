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
#include <mutex>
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
  {
    int ufd = rados::tso::detail::connect_udp(snap.active_addr, 500);
    if (ufd < 0) {
      std::cerr << "expected_epoch probe connect_udp failed\n";
      return 1;
    }
    rados::tso::detail::TsoUdpRequest ureq{};
    ureq.req.magic = rados::tso::detail::TSO_MAGIC;
    ureq.req.version = rados::tso::detail::TSO_PROTO_VERSION;
    ureq.req.op = rados::tso::detail::TSO_OP_ALLOC_TS;
    ureq.req.batch_size = 1;
    ureq.req.expected_epoch = snap.epoch + 10;
    ureq.req.min_ts = 0;
    ureq.req_id = 0xCAFEBABE12345678ULL;
    uint8_t wreq[rados::tso::detail::kTsoUdpReqWireSize];
    rados::tso::detail::encode_udp_request(ureq, wreq);
    ssize_t sn = ::send(ufd, wreq, sizeof(wreq), MSG_NOSIGNAL);
    uint8_t wresp[rados::tso::detail::kTsoUdpRespWireSize + rados::tso::detail::kMaxRedirectLen];
    ssize_t rn = ::recv(ufd, wresp, sizeof(wresp), 0);
    ::close(ufd);
    if (sn != static_cast<ssize_t>(sizeof(wreq)) ||
        rn < static_cast<ssize_t>(rados::tso::detail::kTsoUdpRespWireSize)) {
      std::cerr << "expected_epoch probe UDP send/recv failed\n";
      return 1;
    }
    rados::tso::detail::TsoUdpResponse uresp{};
    rados::tso::detail::decode_udp_response(wresp, uresp);
    if (uresp.req_id != ureq.req_id || uresp.resp.status != rados::tso::detail::TSO_NOT_LEADER) {
      std::cerr << "Item #2 regression: server did not reject expected_epoch > active_epoch! status="
                << int(uresp.resp.status) << "\n";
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

} // anonymous namespace

int main(int argc, char** argv) {
  Args a = parse_args(argc, argv);
  if (a.mode == "unit") return run_unit(a);
  if (a.mode == "ipv6") return run_ipv6(a);
  if (a.mode == "linearizability") return run_linearizability(a);
  if (a.mode == "stress") return run_stress(a);
  if (a.mode == "bench") return run_bench(a);
  std::cerr << "Unknown --mode: " << a.mode << "\n";
  return 2;
}
