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

// Live tests of the non-blocking librados-percolator API (Client::run_async(),
// snapshot_get_async(), snapshot_scan_async()) and of the optional_yield
// adapter in percolator_async.h, against a running cluster with a ceph-tso.
//
//   ceph_test_rados_percolator_async -c ceph.conf --pool P --domain D
//       [--tso-bin PATH] [--no-outage]
//
// Object names carry a per-run prefix, so the same pool can be reused. The
// TSO outage test (A7) starts and kills its own ceph-tso daemons for a fresh
// domain; it needs the ceph-tso binary (default: next to this binary).

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <errno.h>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <spawn.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/asio/steady_timer.hpp>

#include "rados/librados.hpp"
#include "rados/librados_tso.hpp"
#include "rados/librados_percolator.hpp"
#include "cls/percolator/cls_percolator_types.h"
#include "percolator/percolator_async.h"

extern char** environ;

using namespace rados::percolator;
namespace wire_cls = cls::percolator;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string conf;
  std::string keyring;
  std::string pool = "percolator_async_test";
  std::string tso_domain = "default";
  std::string tso_bin;
  bool create_pool = true;
  bool outage = true;
};

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for " << k << "\n";
        std::exit(2);
      }
      return argv[++i];
    };
    if (k == "-c" || k == "--conf") a.conf = next();
    else if (k == "-k" || k == "--keyring") a.keyring = next();
    else if (k == "--pool") a.pool = next();
    else if (k == "--domain" || k == "--tso-domain") a.tso_domain = next();
    else if (k == "--tso-bin") a.tso_bin = next();
    else if (k == "--no-create-pool") a.create_pool = false;
    else if (k == "--no-outage") a.outage = false;
  }
  if (a.tso_bin.empty()) {
    std::string self = argv[0];
    auto slash = self.rfind('/');
    a.tso_bin = (slash == std::string::npos ? std::string(".") : self.substr(0, slash)) +
                "/ceph-tso";
  }
  return a;
}

#define CHECK(cond, msg)                                                           \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __func__ << ":" << __LINE__ << "]: " << msg << "\n";\
      return 1;                                                                    \
    }                                                                              \
  } while (0)

// Submissions must return within this bound (they only take a mutex). Generous
// because three other builds share the machine; a blocked submission would
// take seconds.
constexpr double kSubmitBoundMs = 50.0;

double ms_since(Clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

std::string g_pfx; // per-run object name prefix

std::string obj(const std::string& name) { return g_pfx + "." + name; }

// Counts events; wait_for() waits until at least `target` were counted.
struct Counter {
  std::mutex m;
  std::condition_variable cv;
  int n = 0;
  void inc() {
    std::lock_guard<std::mutex> lk(m);
    ++n;
    cv.notify_all();
  }
  int get() {
    std::lock_guard<std::mutex> lk(m);
    return n;
  }
  bool wait_for(int target, int timeout_ms) {
    std::unique_lock<std::mutex> lk(m);
    return cv.wait_for(lk, std::chrono::milliseconds(timeout_ms),
                       [&] { return n >= target; });
  }
};

template <typename Method, typename Req, typename Rep>
int raw_cls_write(librados::IoCtx& ioctx, const std::string& oid,
                  const Method& m, const Req& req, Rep& rep) {
  ceph::bufferlist in, out;
  req.encode(in);
  librados::ObjectWriteOperation wop;
  int rval = 0;
  wop.exec(m, in, &out, &rval);
  int r = ioctx.operate(oid, &wop, librados::OPERATION_RETURNVEC);
  if (r < 0) return r;
  if (rval < 0) return rval;
  if (!wire_cls::wire::decode_full(out, rep)) return -EIO;
  return 0;
}

// Leave behind the live 2PC lock of a coordinator that died right after its
// prewrite of `oid`/"k" (its own primary). Readers of the key wait until the
// lock's TTL (plus the cls clock-skew allowance) has run out.
int leave_lock(Client& cli, librados::IoCtx& ioctx, const std::string& pool,
               const std::string& oid, uint64_t ttl_ms) {
  uint64_t sts = 0;
  int r = cli.tso_client()->alloc_ts(sts);
  if (r < 0) return r;
  wire_cls::PrewriteOp p;
  wire_cls::PrewriteMutation m;
  m.key = "k";
  m.lock_type = wire_cls::LOCK_PUT;
  m.value.append("stuck");
  p.mutations = {m};
  p.primary = wire_cls::KeyRef{pool, oid, "k"};
  p.start_ts = sts;
  p.ttl_ms = ttl_ms;
  wire_cls::PrewriteReply rep;
  r = raw_cls_write(ioctx, oid, wire_cls::method::prewrite, p, rep);
  if (r < 0) return r;
  return rep.status == wire_cls::STATUS_OK ? 0 : -EIO;
}

// A body that writes the locked key. Its prewrite meets the live lock and
// waits until the lock has expired (a reader would push the lock's
// min_commit_ts and read past it instead).
TxnBody write_locked_body(const std::string& pool, const std::string& oid) {
  return [pool, oid](Txn& t) -> int {
    return t.put_str(pool, oid, "k", "w");
  };
}

// ---- bank accounts: kAccounts keys spread over kObjects objects ----
constexpr int kAccounts = 20;
constexpr int kObjects = 5;
constexpr long kInitial = 100;

std::string acct_oid(const std::string& bank, int i) {
  return obj(bank + ".o" + std::to_string(i % kObjects));
}
std::string acct_key(int i) { return "a" + std::to_string(i); }

int seed_bank(Client& cli, const std::string& pool, const std::string& bank) {
  return cli.run([&](Txn& t) -> int {
    for (int i = 0; i < kAccounts; ++i) {
      int r = t.put_str(pool, acct_oid(bank, i), acct_key(i), std::to_string(kInitial));
      if (r < 0) return r;
    }
    return 0;
  });
}

TxnBody transfer_body(const std::string& pool, const std::string& bank,
                      int from, int to, long amount) {
  return [=](Txn& t) -> int {
    ceph::bufferlist b1, b2;
    bool f1 = false, f2 = false;
    int r = t.get(pool, acct_oid(bank, from), acct_key(from), b1, f1);
    if (r < 0) return r;
    r = t.get(pool, acct_oid(bank, to), acct_key(to), b2, f2);
    if (r < 0) return r;
    if (!f1 || !f2) return -ENOENT;
    long v1 = std::stol(b1.to_str());
    long v2 = std::stol(b2.to_str());
    r = t.put_str(pool, acct_oid(bank, from), acct_key(from), std::to_string(v1 - amount));
    if (r < 0) return r;
    return t.put_str(pool, acct_oid(bank, to), acct_key(to), std::to_string(v2 + amount));
  };
}

// Reads every balance with snapshot_scan_async() and returns them by account.
int read_bank_async(Client& cli, const std::string& pool, const std::string& bank,
                    std::map<int, long>& out) {
  out.clear();
  Counter done;
  std::mutex mu;
  int first_err = 0;
  std::vector<std::pair<std::string, int>> results; // key, value per object
  for (int o = 0; o < kObjects; ++o) {
    int r = cli.snapshot_scan_async(
        pool, obj(bank + ".o" + std::to_string(o)), "a", 1000,
        [&](int r, SnapshotScanResult res) {
          {
            std::lock_guard<std::mutex> lk(mu);
            if (r < 0 && first_err == 0) first_err = r;
            if (res.more && first_err == 0) first_err = -E2BIG;
            for (auto& [k, v] : res.items) {
              out[std::stoi(k.substr(1))] = std::stol(v.to_str());
            }
          }
          done.inc();
        });
    if (r < 0) return r;
  }
  if (!done.wait_for(kObjects, 60000)) return -ETIMEDOUT;
  std::lock_guard<std::mutex> lk(mu);
  return first_err;
}

// ---------------------------------------------------------------------------
// A1: many concurrent transfers; every completion exactly once; invariant,
// results and stats.
int test_concurrent_transfers(librados::Rados& rados, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 8;
  cfg.async_queue_max = 512;
  Client cli(&rados, cfg);
  const std::string& pool = args.pool;
  const std::string bank = "bank1";
  CHECK(seed_bank(cli, pool, bank) == 0, "seed");

  constexpr int N = 200;
  constexpr int kMaxRetries = 400;
  std::vector<std::atomic<int>> fired(N);
  std::vector<int> rs(N, 1);
  std::vector<TxnStats> sts(N);
  std::vector<std::thread::id> tids(N);
  std::vector<std::tuple<int, int, long>> xfers(N);
  Counter done;
  std::mt19937 rng(12345);
  double max_submit_ms = 0;
  const auto me = std::this_thread::get_id();
  for (int i = 0; i < N; ++i) {
    int from = static_cast<int>(rng() % kAccounts);
    int to = static_cast<int>(rng() % (kAccounts - 1));
    if (to >= from) ++to;
    long amount = 1 + static_cast<long>(rng() % 7);
    xfers[i] = {from, to, amount};
    auto t0 = Clock::now();
    int r = cli.run_async(transfer_body(pool, bank, from, to, amount),
                          [&, i](int r, TxnStats st) {
                            rs[i] = r;
                            sts[i] = st;
                            tids[i] = std::this_thread::get_id();
                            fired[i].fetch_add(1);
                            done.inc();
                          },
                          kMaxRetries);
    max_submit_ms = std::max(max_submit_ms, ms_since(t0));
    CHECK(r == 0, "run_async " << i << " not accepted: " << r);
  }
  CHECK(done.wait_for(N, 180000), "only " << done.get() << "/" << N << " completions");
  std::this_thread::sleep_for(std::chrono::milliseconds(300)); // catch duplicates
  std::map<int, long> expect;
  for (int i = 0; i < kAccounts; ++i) expect[i] = kInitial;
  uint32_t total_retries = 0;
  for (int i = 0; i < N; ++i) {
    CHECK(fired[i].load() == 1, "completion " << i << " fired " << fired[i].load() << " times");
    CHECK(tids[i] != me, "completion " << i << " ran on the submitting thread");
    CHECK(rs[i] == 0, "transfer " << i << " r=" << rs[i]);
    CHECK(sts[i].outcome == TxnOutcome::COMMITTED && sts[i].start_ts > 0 &&
          sts[i].commit_ts > sts[i].start_ts && sts[i].retries < kMaxRetries,
          "stats of " << i << ": outcome=" << int(sts[i].outcome) << " start=" << sts[i].start_ts
          << " commit=" << sts[i].commit_ts << " retries=" << sts[i].retries);
    total_retries += sts[i].retries;
    auto [from, to, amount] = xfers[i];
    expect[from] -= amount;
    expect[to] += amount;
  }
  std::map<int, long> got;
  CHECK(read_bank_async(cli, pool, bank, got) == 0, "read bank");
  long sum = 0;
  for (auto& [i, v] : got) sum += v;
  CHECK(got.size() == kAccounts, "accounts read: " << got.size());
  CHECK(sum == kAccounts * kInitial, "sum of balances " << sum);
  CHECK(got == expect, "balances differ from the committed transfers");

  // snapshot_get_async agrees with the scan.
  Counter gets;
  std::atomic<int> get_bad{0};
  for (int i = 0; i < kAccounts; ++i) {
    int r = cli.snapshot_get_async(pool, acct_oid(bank, i), acct_key(i),
                                   [&, i](int r, SnapshotGetResult res) {
                                     if (r != 0 || !res.found || res.read_ts == 0 ||
                                         res.commit_ts == 0 || res.commit_ts > res.read_ts ||
                                         std::stol(res.value.to_str()) != expect[i]) {
                                       get_bad++;
                                     }
                                     gets.inc();
                                   });
    CHECK(r == 0, "snapshot_get_async: " << r);
  }
  CHECK(gets.wait_for(kAccounts, 60000), "snapshot_get_async completions");
  CHECK(get_bad.load() == 0, get_bad.load() << " snapshot_get_async results wrong");

  // With every worker idle, a submission must still not run its work or its
  // completion inside the submitting call.
  for (int w = 0; w < 400 && cli.async_stats().running > 0; ++w) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(100)); // workers back to waiting
  {
    std::atomic<bool> ran{false};
    std::thread::id tid;
    Counter c;
    int r = cli.run_async(
        [](Txn&) {
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
          return 0;
        },
        [&](int, TxnStats) { tid = std::this_thread::get_id(); ran = true; c.inc(); });
    const bool ran_inline = ran.load();
    CHECK(r == 0, "submission to an idle pool: " << r);
    CHECK(!ran_inline, "the completion ran inside the submitting call (idle pool)");
    CHECK(c.wait_for(1, 30000) && tid != me, "completion on the submitting thread (idle pool)");
  }

  AsyncPoolStats ps = cli.async_stats();
  CHECK(ps.threads >= 1 && ps.threads <= 8, "threads " << ps.threads);
  CHECK(ps.submitted == ps.completed && ps.running == 0 && ps.queued == 0 &&
        ps.rejected_busy == 0 && ps.completion_exceptions == 0,
        "pool stats submitted=" << ps.submitted << " completed=" << ps.completed);
  std::cout << "  PASS A1: " << N << " concurrent transfers, each completion once, sum="
            << sum << ", retries=" << total_retries << ", threads=" << ps.threads
            << ", max submit " << max_submit_ms << " ms\n";
  return 0;
}

// A2: submission returns at once while the work is stuck behind a live lock.
int test_submit_never_blocks(librados::Rados& rados, librados::IoCtx& ioctx, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 4;
  cfg.async_queue_max = 64;
  Client cli(&rados, cfg);
  const std::string stuck = obj("stuck2");
  CHECK(leave_lock(cli, ioctx, args.pool, stuck, 2000) == 0, "leave lock");

  constexpr int N = 24; // 4 running, the rest queued behind them
  Counter done;
  std::vector<int> rs(N, 1);
  std::vector<double> took(N, 0);
  double max_submit_ms = 0;
  const auto t_start = Clock::now();
  for (int i = 0; i < N; ++i) {
    auto t0 = Clock::now();
    int r = cli.run_async(write_locked_body(args.pool, stuck),
                          [&, i](int r, TxnStats) {
                            rs[i] = r;
                            took[i] = ms_since(t_start);
                            done.inc();
                          }, 200);
    max_submit_ms = std::max(max_submit_ms, ms_since(t0));
    CHECK(r == 0, "run_async: " << r);
  }
  const double all_submitted_ms = ms_since(t_start);
  CHECK(max_submit_ms < kSubmitBoundMs, "a submission took " << max_submit_ms << " ms");
  CHECK(done.get() == 0, "completions before the lock expired");
  CHECK(done.wait_for(N, 60000), "completions: " << done.get());
  double min_took = *std::min_element(took.begin(), took.end());
  for (int i = 0; i < N; ++i) CHECK(rs[i] == 0, "write " << i << " r=" << rs[i]);
  CHECK(min_took > 1000, "first completion after " << min_took << " ms: the lock did not hold");
  std::cout << "  PASS A2: " << N << " submissions behind a 2 s lock took max "
            << max_submit_ms << " ms each (" << all_submitted_ms
            << " ms in all); first completion after " << min_took << " ms\n";
  return 0;
}

// A3: with the workers stuck and the queue full, submission fails fast with
// -EBUSY and that completion never runs.
int test_back_pressure(librados::Rados& rados, librados::IoCtx& ioctx, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 2;
  cfg.async_queue_max = 3;
  Client cli(&rados, cfg);
  const std::string stuck = obj("stuck3");
  CHECK(leave_lock(cli, ioctx, args.pool, stuck, 3000) == 0, "leave lock");

  Counter done;
  std::atomic<int> bad{0};
  for (int i = 0; i < 5; ++i) {
    int r = cli.run_async(write_locked_body(args.pool, stuck),
                          [&](int r, TxnStats) { if (r != 0) bad++; done.inc(); }, 200);
    CHECK(r == 0, "submission " << i << " within the bound: " << r);
  }
  std::atomic<int> rejected_fired{0};
  auto t0 = Clock::now();
  int r1 = cli.run_async(write_locked_body(args.pool, stuck),
                         [&](int, TxnStats) { rejected_fired++; });
  int r2 = cli.snapshot_get_async(args.pool, stuck, "k",
                                  [&](int, SnapshotGetResult) { rejected_fired++; });
  int r3 = cli.snapshot_scan_async(args.pool, stuck, "", 10,
                                   [&](int, SnapshotScanResult) { rejected_fired++; });
  const double reject_ms = ms_since(t0);
  CHECK(r1 == -EBUSY && r2 == -EBUSY && r3 == -EBUSY,
        "over the bound: " << r1 << " " << r2 << " " << r3);
  CHECK(reject_ms < kSubmitBoundMs, "rejections took " << reject_ms << " ms");
  AsyncPoolStats ps = cli.async_stats();
  CHECK(ps.threads == 2 && ps.running + ps.queued == 5 && ps.rejected_busy == 3,
        "stats threads=" << ps.threads << " running=" << ps.running
        << " queued=" << ps.queued << " rejected=" << ps.rejected_busy);
  CHECK(done.wait_for(5, 60000), "accepted completions: " << done.get());
  CHECK(bad.load() == 0, bad.load() << " accepted requests failed");
  // The pool has room again.
  Counter again;
  int ra = cli.run_async(write_locked_body(args.pool, stuck),
                         [&](int r, TxnStats) { if (r != 0) bad++; again.inc(); }, 200);
  CHECK(ra == 0, "submission after the backlog drained: " << ra);
  CHECK(again.wait_for(1, 30000) && bad.load() == 0, "follow-up request");
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  CHECK(rejected_fired.load() == 0, "a rejected request's completion ran");
  std::cout << "  PASS A3: 2 threads + 3 queued accepted, next 3 submissions -EBUSY in "
            << reject_ms << " ms, their completions never ran\n";
  return 0;
}

// A4: ~Client() with queued work, and exceptions from bodies and completions.
int test_shutdown_and_exceptions(librados::Rados& rados, librados::IoCtx& ioctx,
                                 const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 1;
  cfg.async_queue_max = 16;
  {
    auto* cli = new Client(&rados, cfg);
    const std::string stuck = obj("stuck4");
    CHECK(leave_lock(*cli, ioctx, args.pool, stuck, 2000) == 0, "leave lock");

    std::atomic<int> in_completion{0};
    std::atomic<int> fired{0};
    int running_r = 1;
    constexpr int Q = 5;
    std::vector<int> qr(Q, 1), resubmit_r(Q, 1);
    std::vector<std::atomic<int>> qfired(Q);
    std::atomic<int> queued_bodies_ran{0};

    CHECK(cli->run_async(write_locked_body(args.pool, stuck),
                         [&](int r, TxnStats) {
                           in_completion++;
                           running_r = r;
                           std::this_thread::sleep_for(std::chrono::milliseconds(100));
                           fired++;
                           in_completion--;
                         }) == 0, "submit stuck");
    for (int w = 0; w < 200 && cli->async_stats().running == 0; ++w) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    CHECK(cli->async_stats().running == 1, "stuck request is running");
    for (int i = 0; i < Q; ++i) {
      int r = cli->run_async(
          [&](Txn&) -> int { queued_bodies_ran++; return 0; },
          [&, i](int r, TxnStats) {
            in_completion++;
            qr[i] = r;
            // Submitting from a completion while the Client is being destroyed.
            resubmit_r[i] = cli->run_async([](Txn&) { return 0; }, [](int, TxnStats) {});
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            qfired[i]++;
            fired++;
            in_completion--;
          });
      CHECK(r == 0, "queue " << i << ": " << r);
    }
    auto t0 = Clock::now();
    delete cli;
    const double del_ms = ms_since(t0);
    CHECK(in_completion.load() == 0, "~Client returned while a completion was running");
    const int fired_at_return = fired.load();
    CHECK(fired_at_return == Q + 1, "completions by ~Client return: " << fired_at_return);
    CHECK(running_r == 0, "the running request finished normally, r=" << running_r);
    CHECK(queued_bodies_ran.load() == 0, "a queued body ran during shutdown");
    for (int i = 0; i < Q; ++i) {
      CHECK(qfired[i].load() == 1, "queued completion " << i << " fired " << qfired[i].load());
      CHECK(qr[i] == -ESHUTDOWN, "queued completion " << i << " r=" << qr[i]);
      CHECK(resubmit_r[i] == -ESHUTDOWN, "resubmission during shutdown r=" << resubmit_r[i]);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    CHECK(fired.load() == fired_at_return, "a completion ran after ~Client returned");
    std::cout << "  PASS A4a: ~Client waited " << del_ms << " ms for the running request; "
              << Q << " queued completed once with -ESHUTDOWN; resubmission -ESHUTDOWN\n";
  }
  {
    Client cli(&rados, cfg);
    const std::string oid = obj("throw");
    Counter done;
    int r_throw = 1;
    TxnStats st_throw;
    CHECK(cli.run_async([&](Txn& t) -> int {
                          t.put_str(args.pool, oid, "k", "must-not-commit");
                          throw std::runtime_error("body failure");
                        },
                        [&](int r, TxnStats st) { r_throw = r; st_throw = st; done.inc(); }) == 0,
          "submit throwing body");
    CHECK(cli.run_async([](Txn&) { return 0; },
                        [&](int, TxnStats) {
                          done.inc();
                          throw std::runtime_error("completion failure");
                        }) == 0, "submit throwing completion");
    int r_after = 1;
    CHECK(cli.run_async([&](Txn& t) { return t.put_str(args.pool, oid, "k2", "ok"); },
                        [&](int r, TxnStats) { r_after = r; done.inc(); }) == 0,
          "submit after");
    CHECK(done.wait_for(3, 30000), "completions: " << done.get());
    CHECK(r_throw == -EIO && st_throw.outcome == TxnOutcome::ABORTED,
          "throwing body: r=" << r_throw << " outcome=" << int(st_throw.outcome));
    CHECK(r_after == 0, "request after the throwing completion: r=" << r_after);
    ceph::bufferlist bl;
    bool found = true;
    CHECK(cli.snapshot_get(args.pool, oid, "k", bl, found) == 0 && !found,
          "the throwing body's write was committed");
    for (int w = 0; w < 100 && cli.async_stats().completed < 3; ++w) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    AsyncPoolStats ps = cli.async_stats();
    CHECK(ps.completion_exceptions == 1 && ps.threads == 1 && ps.completed == 3,
          "exceptions=" << ps.completion_exceptions << " threads=" << ps.threads
          << " completed=" << ps.completed);
    std::cout << "  PASS A4b: throwing body -> -EIO/ABORTED, nothing written; throwing "
                 "completion swallowed and counted, the worker carries on\n";
  }
  return 0;
}

// A5: completions and bodies submitting more work; a completion destroying the
// Client.
int test_reentrancy(librados::Rados& rados, librados::IoCtx& ioctx, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 1; // worst case: the only worker submits to itself
  cfg.async_queue_max = 4;
  {
    Client cli(&rados, cfg);
    const std::string oid = obj("chain");
    constexpr int kChain = 10;
    Counter chain_done;
    std::atomic<int> chain_err{0};
    std::function<void(int)> step;
    TxnBody incr = [&](Txn& t) -> int {
      ceph::bufferlist bl;
      bool found = false;
      int r = t.get(args.pool, oid, "n", bl, found);
      if (r < 0) return r;
      long n = found ? std::stol(bl.to_str()) : 0;
      return t.put_str(args.pool, oid, "n", std::to_string(n + 1));
    };
    step = [&](int i) {
      int r = cli.run_async(incr, [&, i](int r, TxnStats) {
        if (r != 0) chain_err++;
        if (i + 1 < kChain) {
          step(i + 1); // submit the next one from this completion
        } else {
          chain_done.inc();
        }
      });
      if (r != 0) {
        chain_err++;
        chain_done.inc();
      }
    };
    step(0);
    CHECK(chain_done.wait_for(1, 60000), "chain did not finish");
    CHECK(chain_err.load() == 0, "chain errors " << chain_err.load());
    ceph::bufferlist bl;
    bool found = false;
    CHECK(cli.snapshot_get(args.pool, oid, "n", bl, found) == 0 && found &&
          bl.to_str() == std::to_string(kChain), "counter " << bl.to_str());

    // A body that submits work (queued behind itself on the single worker).
    Counter inner;
    int inner_r = 1, outer_r = 1, inner_submit_r = 1;
    CHECK(cli.run_async([&](Txn& t) -> int {
                          inner_submit_r = cli.snapshot_get_async(
                              args.pool, oid, "n",
                              [&](int r, SnapshotGetResult) { inner_r = r; inner.inc(); });
                          return t.put_str(args.pool, oid, "m", "1");
                        },
                        [&](int r, TxnStats) { outer_r = r; inner.inc(); }) == 0,
          "submit outer");
    CHECK(inner.wait_for(2, 30000), "nested submission did not complete");
    CHECK(inner_submit_r == 0 && inner_r == 0 && outer_r == 0,
          "nested: submit=" << inner_submit_r << " inner=" << inner_r << " outer=" << outer_r);
  }
  {
    // A completion that destroys the Client: the other queued requests get
    // -ESHUTDOWN, from the same worker, before the delete returns.
    auto* cli = new Client(&rados, cfg);
    std::atomic<bool> deleted{false};
    Counter done;
    std::vector<int> qr(2, 1);
    CHECK(cli->run_async([](Txn&) {
                           std::this_thread::sleep_for(std::chrono::milliseconds(200));
                           return 0;
                         },
                         [&](int, TxnStats) {
                           delete cli;
                           deleted = true;
                           done.inc();
                         }) == 0, "submit deleter");
    for (int i = 0; i < 2; ++i) {
      CHECK(cli->run_async([](Txn&) { return 0; },
                           [&, i](int r, TxnStats) {
                             qr[i] = r;
                             if (deleted.load()) qr[i] = 1000; // must complete before
                             done.inc();
                           }) == 0, "submit queued " << i);
    }
    CHECK(done.wait_for(3, 30000), "completions: " << done.get());
    CHECK(deleted.load() && qr[0] == -ESHUTDOWN && qr[1] == -ESHUTDOWN,
          "queued behind the deleting completion: " << qr[0] << " " << qr[1]);
  }
  (void)ioctx;
  std::cout << "  PASS A5: 10-step completion chain on 1 worker, body submitting work, "
               "completion deleting its Client\n";
  return 0;
}

// A6: the optional_yield adapter. Coroutines on a single-threaded io_context
// call run(client, y, ...) while a timer ticks; one transaction waits ~3 s
// behind a lock. The loop thread must keep ticking.
int test_yield_adapter(librados::Rados& rados, librados::IoCtx& ioctx, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 4;
  Client cli(&rados, cfg);
  const std::string& pool = args.pool;
  const std::string bank = "bank6";
  CHECK(seed_bank(cli, pool, bank) == 0, "seed");
  const std::string stuck = obj("stuck6");
  CHECK(leave_lock(cli, ioctx, pool, stuck, 2000) == 0, "leave lock");

  // A gap of a full lock wait (>= 2 s) would mean the loop was blocked; the
  // bound leaves room for a loaded machine.
  constexpr double kMaxGapMs = 400.0;
  constexpr int kWorkers = 4;
  constexpr int kTransfersEach = 5;

  boost::asio::io_context ioc;
  const auto loop_tid_holder = std::make_shared<std::thread::id>();
  std::atomic<int> errors{0};
  std::atomic<int> wrong_thread{0};
  int coroutines_left = kWorkers + 2;
  bool done = false;
  double max_gap_ms = 0;
  int ticks = 0;
  double stuck_ms = 0;
  bool exception_caught = false;
  auto rethrow = [](std::exception_ptr e) { if (e) std::rethrow_exception(e); };
  auto finished = [&] { if (--coroutines_left == 0) done = true; };
  auto on_loop = [&] {
    if (std::this_thread::get_id() != *loop_tid_holder) wrong_thread++;
  };

  boost::asio::spawn(ioc, [&](boost::asio::yield_context y) {
    boost::asio::steady_timer t(ioc);
    auto last = Clock::now();
    while (!done) {
      t.expires_after(std::chrono::milliseconds(5));
      boost::system::error_code ec;
      t.async_wait(y[ec]);
      max_gap_ms = std::max(max_gap_ms, ms_since(last));
      last = Clock::now();
      ++ticks;
    }
  }, rethrow);

  boost::asio::spawn(ioc, [&](boost::asio::yield_context yc) {
    optional_yield y{yc};
    auto t0 = Clock::now();
    TxnStats st;
    int r = run(cli, y, [&](Txn& t) -> int {
      int r = t.put_str(pool, stuck, "after", "1");
      if (r < 0) return r;
      return t.put_str(pool, stuck, "k", "w"); // waits for the lock to expire
    }, 20, {}, &st);
    stuck_ms = ms_since(t0);
    on_loop();
    if (r != 0 || st.outcome != TxnOutcome::COMMITTED) errors++;
    finished();
  }, rethrow);

  boost::asio::spawn(ioc, [&](boost::asio::yield_context yc) {
    optional_yield y{yc};
    try {
      run(cli, y, [&](Txn&) -> int { throw std::runtime_error("boom"); });
    } catch (const std::runtime_error& e) {
      exception_caught = std::string(e.what()) == "boom";
    }
    on_loop();
    finished();
  }, rethrow);

  for (int w = 0; w < kWorkers; ++w) {
    boost::asio::spawn(ioc, [&, w](boost::asio::yield_context yc) {
      optional_yield y{yc};
      std::mt19937 rng(777 + w);
      for (int i = 0; i < kTransfersEach; ++i) {
        int from = static_cast<int>(rng() % kAccounts);
        int to = static_cast<int>(rng() % (kAccounts - 1));
        if (to >= from) ++to;
        long amount = 1 + static_cast<long>(rng() % 5);
        // The body captures locals by reference: the coroutine is suspended
        // until it is done.
        int r = run(cli, y, [&](Txn& t) -> int {
          return transfer_body(pool, bank, from, to, amount)(t);
        }, 400);
        on_loop();
        if (r != 0) errors++;
        ceph::bufferlist bl;
        bool found = false;
        uint64_t read_ts = 0;
        r = snapshot_get(cli, y, pool, acct_oid(bank, from), acct_key(from), bl, found, &read_ts);
        on_loop();
        if (r != 0 || !found || read_ts == 0) errors++;
      }
      std::map<std::string, ceph::bufferlist> items;
      bool more = true;
      uint64_t read_ts = 0;
      int r = snapshot_scan(cli, y, pool, acct_oid(bank, w), "a", items, 100, &read_ts, &more);
      on_loop();
      if (r != 0 || more || items.empty() || read_ts == 0) errors++;
      finished();
    }, rethrow);
  }

  auto t_run = Clock::now();
  *loop_tid_holder = std::this_thread::get_id();
  ioc.run();
  const double run_ms = ms_since(t_run);
  CHECK(done && coroutines_left == 0, "io_context ran out of work with "
        << coroutines_left << " coroutines suspended");
  CHECK(errors.load() == 0, errors.load() << " adapter calls failed");
  CHECK(wrong_thread.load() == 0, wrong_thread.load() << " resumptions off the loop thread");
  CHECK(exception_caught, "the body's exception did not reach the coroutine");
  CHECK(stuck_ms > 1000, "the locked transaction finished after " << stuck_ms
        << " ms: the lock did not hold");
  CHECK(max_gap_ms < kMaxGapMs, "largest gap between ticks " << max_gap_ms
        << " ms (bound " << kMaxGapMs << " ms): the loop thread was blocked");

  // Only a suspended coroutine, no timer: ioc.run() must not return before it
  // has finished (the pending completion holds work on the io_context).
  {
    const std::string stuck_b = obj("stuck6b");
    CHECK(leave_lock(cli, ioctx, pool, stuck_b, 1000) == 0, "leave lock b");
    boost::asio::io_context ioc2;
    bool finished2 = false;
    int r2 = 1;
    boost::asio::spawn(ioc2, [&](boost::asio::yield_context yc) {
      r2 = run(cli, optional_yield{yc}, write_locked_body(pool, stuck_b));
      finished2 = true;
    }, rethrow);
    auto t2 = Clock::now();
    ioc2.run();
    CHECK(finished2 && r2 == 0, "lone coroutine: finished=" << finished2 << " r=" << r2
          << " after " << ms_since(t2) << " ms");
  }

  // The same calls with null_yield block and work.
  {
    int r = run(cli, null_yield, transfer_body(pool, bank, 0, 1, 3));
    CHECK(r == 0, "null_yield run: " << r);
    ceph::bufferlist bl;
    bool found = false;
    CHECK(snapshot_get(cli, null_yield, pool, acct_oid(bank, 0), acct_key(0), bl, found) == 0 &&
          found, "null_yield snapshot_get");
    bool caught = false;
    try {
      run(cli, null_yield, [](Txn&) -> int { throw std::runtime_error("boom"); });
    } catch (const std::runtime_error&) {
      caught = true;
    }
    CHECK(caught, "null_yield: body exception propagates");
    long sum = 0;
    for (int o = 0; o < kObjects; ++o) {
      std::map<std::string, ceph::bufferlist> items;
      bool more = true;
      CHECK(snapshot_scan(cli, null_yield, pool, obj(bank + ".o" + std::to_string(o)), "a",
                          items, 100, nullptr, &more) == 0 && !more, "null_yield scan");
      for (auto& [k, v] : items) sum += std::stol(v.to_str());
    }
    CHECK(sum == kAccounts * kInitial, "sum of balances " << sum);
  }
  std::cout << "  PASS A6: adapter on 1-thread io_context: " << ticks << " ticks in "
            << run_ms << " ms, largest gap " << max_gap_ms << " ms (bound " << kMaxGapMs
            << "), locked txn took " << stuck_ms << " ms; null_yield path ok\n";
  return 0;
}

// A8: async_queue_timeout_ms. With the only worker stuck behind a lock, a
// queued request that waits longer than the limit completes with -ETIMEDOUT
// and its body never runs; one that waits less than the limit runs normally.
int test_queue_timeout(librados::Rados& rados, librados::IoCtx& ioctx, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 1;
  cfg.async_queue_max = 8;
  cfg.async_queue_timeout_ms = 1000;
  Client cli(&rados, cfg);

  // Submits a writer stuck behind a lock of `ttl_ms`, then a queued request,
  // and reports what became of the queued one.
  auto scenario = [&](const std::string& name, uint64_t ttl_ms, int& queued_r,
                      TxnStats& queued_st, bool& body_ran, double& waited_ms) -> int {
    const std::string stuck = obj(name);
    CHECK(leave_lock(cli, ioctx, args.pool, stuck, ttl_ms) == 0, "leave lock");
    Counter done;
    int stuck_r = 1;
    CHECK(cli.run_async(write_locked_body(args.pool, stuck),
                        [&](int r, TxnStats) { stuck_r = r; done.inc(); }, 200) == 0,
          "submit stuck");
    body_ran = false;
    auto t0 = Clock::now();
    CHECK(cli.run_async([&, stuck](Txn& t) -> int {
                          body_ran = true;
                          return t.put_str(args.pool, stuck, "q", "1");
                        },
                        [&](int r, TxnStats st) {
                          queued_r = r;
                          queued_st = st;
                          waited_ms = ms_since(t0);
                          done.inc();
                        }) == 0, "submit queued");
    CHECK(done.wait_for(2, 60000), "completions: " << done.get());
    CHECK(stuck_r == 0, "stuck request r=" << stuck_r);
    return 0;
  };

  int r_short = 1, r_long = 1;
  TxnStats st_short, st_long;
  bool ran_short = false, ran_long = true;
  double w_short = 0, w_long = 0;
  // The worker is busy for about 200 ms: well within the 1000 ms limit.
  if (scenario("qt.short", 200, r_short, st_short, ran_short, w_short)) return 1;
  CHECK(r_short == 0 && ran_short && st_short.outcome == TxnOutcome::COMMITTED,
        "request queued " << w_short << " ms (limit 1000): r=" << r_short
        << " body_ran=" << ran_short);
  // The worker is busy for about 2500 ms: past the limit.
  if (scenario("qt.long", 2500, r_long, st_long, ran_long, w_long)) return 1;
  CHECK(r_long == -ETIMEDOUT && !ran_long && st_long.outcome == TxnOutcome::ABORTED,
        "request queued " << w_long << " ms (limit 1000): r=" << r_long
        << " body_ran=" << ran_long << " outcome=" << int(st_long.outcome));
  AsyncPoolStats ps = cli.async_stats();
  CHECK(ps.queue_timeouts == 1, "queue_timeouts=" << ps.queue_timeouts);
  ceph::bufferlist bl;
  bool found = true;
  CHECK(cli.snapshot_get(args.pool, obj("qt.long"), "q", bl, found) == 0 && !found,
        "the expired request wrote");
  std::cout << "  PASS A8: queue timeout 1000 ms: request queued " << w_short
            << " ms ran normally; request queued " << w_long
            << " ms got -ETIMEDOUT/ABORTED without running\n";
  return 0;
}

// ---- A7: TSO outage ----

pid_t start_tso(const Args& args, const std::string& domain, const std::string& member,
                const std::string& base) {
  std::vector<std::string> av = {args.tso_bin};
  if (!args.conf.empty()) { av.push_back("-c"); av.push_back(args.conf); }
  for (const char* s : {"--id", "admin", "--domain"}) av.push_back(s);
  av.push_back(domain);
  av.push_back("--member-id");
  av.push_back(member);
  for (const char* s : {"--bind-addr", "127.0.0.1:0", "--lease-ttl-ms", "3000",
                        "--window-ms", "15000", "--heartbeat-ms", "500",
                        "--udp-threads", "2", "-f"}) {
    av.push_back(s);
  }
  av.push_back("--admin-socket");
  av.push_back(base + ".asok");
  av.push_back("--log-file");
  av.push_back(base + ".log");
  std::vector<char*> cav;
  for (auto& s : av) cav.push_back(s.data());
  cav.push_back(nullptr);
  posix_spawn_file_actions_t fa;
  posix_spawn_file_actions_init(&fa);
  posix_spawn_file_actions_addopen(&fa, 1, "/dev/null", O_WRONLY, 0);
  posix_spawn_file_actions_addopen(&fa, 2, "/dev/null", O_WRONLY, 0);
  pid_t pid = -1;
  int r = posix_spawn(&pid, args.tso_bin.c_str(), &fa, nullptr, cav.data(), environ);
  posix_spawn_file_actions_destroy(&fa);
  return r == 0 ? pid : -1;
}

void stop_tso(pid_t pid) {
  if (pid > 0) {
    ::kill(pid, SIGKILL);
    ::waitpid(pid, nullptr, 0);
  }
}

int test_tso_outage(librados::Rados& rados, const Args& args) {
  if (::access(args.tso_bin.c_str(), X_OK) != 0) {
    std::cerr << "FAIL [" << __func__ << "]: no ceph-tso at " << args.tso_bin
              << " (use --tso-bin, or --no-outage to skip)\n";
    return 1;
  }
  const std::string domain = "pao" + std::to_string(::getpid()) + "x" +
      std::to_string(std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch()).count() % 100000);
  const std::string base = "/tmp/percolator-async-" + domain;
  pid_t a = start_tso(args, domain, domain + "-a", base + "-a");
  CHECK(a > 0, "spawn ceph-tso");
  struct Reaper {
    pid_t* p;
    ~Reaper() { stop_tso(*p); }
  } reap_a{&a};

  ClientConfig cfg;
  cfg.tso_domain = domain;
  cfg.tso_failover_timeout_ms = 1500;
  cfg.async_threads = 2;
  cfg.async_queue_max = 3;
  Client cli(&rados, cfg);
  const std::string oid = obj("outage");
  auto put = [&](const std::string& v) {
    return [pool = args.pool, oid, v](Txn& t) { return t.put_str(pool, oid, "k", v); };
  };

  // Wait for the daemon to serve, through the async API.
  int r = -1;
  for (int i = 0; i < 40 && r != 0; ++i) {
    Counter c;
    int rr = 1;
    CHECK(cli.run_async(put("before"), [&](int r, TxnStats) { rr = r; c.inc(); }) == 0, "submit");
    CHECK(c.wait_for(1, 30000), "completion");
    r = rr;
    if (r != 0) std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
  CHECK(r == 0, "the new TSO domain never served: " << r);

  // Outage: the only daemon dies.
  stop_tso(a);
  a = -1;
  Counter done;
  constexpr int kAccepted = 5; // async_threads + async_queue_max
  std::vector<int> rs(kAccepted, 1);
  std::vector<TxnStats> sts(kAccepted);
  double max_submit_ms = 0;
  auto t_out = Clock::now();
  for (int i = 0; i < kAccepted; ++i) {
    auto t0 = Clock::now();
    int s = cli.run_async(put("during"), [&, i](int r, TxnStats st) {
      rs[i] = r;
      sts[i] = st;
      done.inc();
    });
    max_submit_ms = std::max(max_submit_ms, ms_since(t0));
    CHECK(s == 0, "outage submission " << i << ": " << s);
  }
  auto t0 = Clock::now();
  std::atomic<int> rejected_fired{0};
  int busy = cli.run_async(put("rejected"), [&](int, TxnStats) { rejected_fired++; });
  max_submit_ms = std::max(max_submit_ms, ms_since(t0));
  CHECK(busy == -EBUSY, "submission over the bound during the outage: " << busy);
  CHECK(max_submit_ms < kSubmitBoundMs, "a submission took " << max_submit_ms << " ms");
  CHECK(done.wait_for(kAccepted, 120000), "outage completions: " << done.get());
  const double outage_ms = ms_since(t_out);
  std::set<int> errs;
  for (int i = 0; i < kAccepted; ++i) {
    CHECK(rs[i] < 0 && sts[i].outcome != TxnOutcome::COMMITTED,
          "request " << i << " during the outage: r=" << rs[i]);
    errs.insert(rs[i]);
  }
  CHECK(rejected_fired.load() == 0, "rejected completion ran");

  // Recovery: a new daemon takes over (after the dead one's lease runs out).
  pid_t b = start_tso(args, domain, domain + "-b", base + "-b");
  CHECK(b > 0, "spawn second ceph-tso");
  Reaper reap_b{&b};
  auto t_rec = Clock::now();
  int attempts = 0;
  r = -1;
  while (r != 0 && ms_since(t_rec) < 60000) {
    Counter c;
    int rr = 1;
    ++attempts;
    CHECK(cli.run_async(put("after"), [&](int r, TxnStats) { rr = r; c.inc(); }) == 0,
          "recovery submission");
    CHECK(c.wait_for(1, 30000), "recovery completion");
    r = rr;
    if (r != 0) std::this_thread::sleep_for(std::chrono::milliseconds(250));
  }
  CHECK(r == 0, "no successful transaction within 60 s of starting a new daemon: " << r);
  ceph::bufferlist bl;
  bool found = false;
  CHECK(cli.snapshot_get(args.pool, oid, "k", bl, found) == 0 && found && bl.to_str() == "after",
        "value after recovery: " << bl.to_str());
  std::string errlist;
  for (int e : errs) errlist += std::to_string(e) + " ";
  ::unlink((base + "-a.log").c_str());
  ::unlink((base + "-b.log").c_str());
  std::cout << "  PASS A7: TSO outage: " << kAccepted << " accepted + 1 -EBUSY, max submit "
            << max_submit_ms << " ms, all failed with { " << errlist << "} within "
            << outage_ms << " ms; recovered after " << attempts << " submission(s), "
            << ms_since(t_rec) << " ms after the new daemon started\n";
  return 0;
}

} // anonymous namespace

// A9: on_commit through run_async() and the optional_yield adapter. It sees
// only the attempt that committed (after a forced conflict), once, on the
// worker thread that ran that attempt's body, before the completion; never for
// an aborted run or a failed body. A throwing on_commit gives -EIO with
// outcome COMMITTED (run_async) or propagates (adapter).
int test_on_commit(librados::Rados& rados, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 2;
  Client cli(&rados, cfg);
  const std::string& pool = args.pool;
  const std::string o = obj("oc9");
  CHECK(cli.run([&](Txn& t) -> int { return t.put_str(pool, o, "k", "0"); }) == 0, "seed");

  struct Seen {
    std::mutex m;
    int attempts = 0, calls = 0, completions = 0;
    int64_t result = 0;
    uint64_t oc_start = 0;
    std::thread::id body_tid, oc_tid;
    bool oc_before_completion = false;
    int r = 1;
    TxnStats st;
  };
  auto seen = std::make_shared<Seen>();
  Counter done;
  const auto submitter = std::this_thread::get_id();
  int r = cli.run_async(
      [&cli, pool, o, seen](Txn& t) -> int {
        int a;
        {
          std::lock_guard<std::mutex> lk(seen->m);
          a = ++seen->attempts;
          seen->body_tid = std::this_thread::get_id();
        }
        ceph::bufferlist bl;
        bool f = false;
        int rr = t.get(pool, o, "k", bl, f);
        if (rr < 0) return rr;
        if (a == 1 && cli.run([&](Txn& t2) -> int { return t2.put_str(pool, o, "k", "50"); }) != 0) {
          return -EIO;
        }
        rr = t.put_str(pool, o, "k", std::to_string(std::stol(bl.to_str()) + 1));
        if (rr < 0) return rr;
        return t.add_vec(pool, o, "ctr", {2, 3});
      },
      [seen, pool, o](Txn& t) {
        std::lock_guard<std::mutex> lk(seen->m);
        ++seen->calls;
        seen->oc_tid = std::this_thread::get_id();
        seen->oc_start = t.start_ts();
        seen->oc_before_completion = seen->completions == 0;
        std::vector<int64_t> v;
        seen->result = (t.add_result_vec(pool, o, "ctr", v) == 0 && v.size() == 2) ? v[1] : -1;
      },
      [seen, &done](int r, TxnStats st) {
        {
          std::lock_guard<std::mutex> lk(seen->m);
          ++seen->completions;
          seen->r = r;
          seen->st = st;
        }
        done.inc();
      });
  CHECK(r == 0, "submit: " << r);
  CHECK(done.wait_for(1, 60000), "completion timed out");
  {
    std::lock_guard<std::mutex> lk(seen->m);
    CHECK(seen->r == 0 && seen->attempts == 2 && seen->st.retries == 1,
          "r=" << seen->r << " attempts=" << seen->attempts);
    CHECK(seen->calls == 1 && seen->result == 3 && seen->oc_start == seen->st.start_ts,
          "on_commit calls=" << seen->calls << " result=" << seen->result);
    CHECK(seen->oc_tid == seen->body_tid && seen->oc_tid != submitter,
          "on_commit not on the body's worker thread");
    CHECK(seen->oc_before_completion, "on_commit ran after the completion");
  }
  // Aborted every time, and a failed body: never called.
  {
    std::atomic<int> calls{0};
    Counter d2;
    std::atomic<int> r1{1}, r2{1};
    CHECK(cli.run_async([](Txn&) -> int { return -ECANCELED; }, [&](Txn&) { calls++; },
                        [&](int r, TxnStats) { r1 = r; d2.inc(); }, 3) == 0, "submit aborted");
    CHECK(cli.run_async([](Txn&) -> int { return -ENOENT; }, [&](Txn&) { calls++; },
                        [&](int r, TxnStats) { r2 = r; d2.inc(); }) == 0, "submit failing");
    CHECK(d2.wait_for(2, 60000), "completions timed out");
    CHECK(r1 == -ECANCELED && r2 == -ENOENT && calls == 0,
          "r1=" << r1 << " r2=" << r2 << " calls=" << calls);
  }
  // Throwing on_commit: -EIO, outcome COMMITTED, the write is there.
  {
    Counter d3;
    std::atomic<int> rr{1};
    TxnOutcome oc = TxnOutcome::UNKNOWN;
    CHECK(cli.run_async([&](Txn& t) -> int { return t.put_str(pool, o, "thrown", "1"); },
                        [](Txn&) { throw std::runtime_error("oc"); },
                        [&](int r, TxnStats st) { rr = r; oc = st.outcome; d3.inc(); }) == 0,
          "submit throwing");
    CHECK(d3.wait_for(1, 60000), "timed out");
    CHECK(rr == -EIO && oc == TxnOutcome::COMMITTED, "throwing on_commit: r=" << rr);
    ceph::bufferlist bl;
    bool found = false;
    CHECK(cli.snapshot_get(pool, o, "thrown", bl, found) == 0 && found, "write committed");
  }
  // optional_yield adapter: yield context and null_yield.
  {
    boost::asio::io_context ioc;
    int ry = 1, calls = 0;
    int64_t got = 0;
    bool caught = false;
    std::thread::id loop_tid = std::this_thread::get_id(), oc_tid;
    boost::asio::spawn(ioc, [&](boost::asio::yield_context yc) {
      optional_yield y{yc};
      ry = run(cli, y, [&](Txn& t) -> int { return t.add(pool, o, "yc", 7); },
               [&](Txn& t) { ++calls; oc_tid = std::this_thread::get_id();
                             if (t.add_result(pool, o, "yc", got) != 0) got = -1; });
      try {
        run(cli, y, [&](Txn& t) -> int { return t.add(pool, o, "yc", 1); },
            [](Txn&) { throw std::runtime_error("oc"); });
      } catch (const std::runtime_error&) {
        caught = true;
      }
    }, [](std::exception_ptr e) { if (e) std::rethrow_exception(e); });
    ioc.run();
    CHECK(ry == 0 && calls == 1 && got == 7 && oc_tid != loop_tid,
          "yield: r=" << ry << " calls=" << calls << " got=" << got);
    CHECK(caught, "yield: on_commit exception did not reach the coroutine");
    int64_t g2 = 0;
    int c2 = 0;
    int rn = run(cli, null_yield, [&](Txn& t) -> int { return t.add(pool, o, "yc", 2); },
                 [&](Txn& t) { ++c2; t.add_result(pool, o, "yc", g2); });
    CHECK(rn == 0 && c2 == 1 && g2 == 10, "null_yield: r=" << rn << " got=" << g2);
    // Old adapter signature with max_retries still resolves.
    CHECK(run(cli, null_yield, [&](Txn& t) -> int { return t.add(pool, o, "yc", 1); }, 5) == 0,
          "old adapter signature");
  }
  std::cout << "  PASS A9: on_commit: committed attempt only (after a forced retry), once, on "
               "the body's worker before the completion; never on aborts; throwing -> -EIO "
               "COMMITTED; yield and null_yield adapter\n";
  return 0;
}

// A10: sequence log through the async API: appends with run_async() whose
// on_commit reads append_result(), then snapshot_log_list_async() pages.
int test_log_async(librados::Rados& rados, const Args& args) {
  ClientConfig cfg;
  cfg.tso_domain = args.tso_domain;
  cfg.async_threads = 4;
  Client cli(&rados, cfg);
  const std::string& pool = args.pool;
  const std::string o = obj("log10");
  constexpr int kN = 20;
  std::mutex mu;
  std::set<uint64_t> firsts;
  std::atomic<int> errs{0};
  Counter done;
  for (int i = 0; i < kN; ++i) {
    int r = cli.run_async(
        [pool, o, i](Txn& t) -> int {
          ceph::bufferlist bl;
          bl.append("v" + std::to_string(i));
          return t.append(pool, o, "seq", "e/", bl, "trim");
        },
        [&, pool, o](Txn& t) {
          uint64_t f = 0;
          uint32_t c = 0;
          if (t.append_result(pool, o, "seq", f, c) != 0 || c != 1) { errs++; return; }
          std::lock_guard<std::mutex> lk(mu);
          firsts.insert(f);
        },
        [&](int r, TxnStats) { if (r != 0) errs++; done.inc(); });
    CHECK(r == 0, "submit " << i);
  }
  CHECK(done.wait_for(kN, 120000), "appends timed out");
  CHECK(errs == 0 && firsts.size() == kN && *firsts.rbegin() == kN, "append results");
  uint64_t cursor = 0;
  std::set<std::string> vals;
  for (int page = 0; page < 10 && cursor < kN; ++page) {
    Counter d2;
    int rr = 1;
    LogListResult res;
    CHECK(cli.snapshot_log_list_async(pool, o, "seq", cursor, 7,
                                      [&](int r, LogListResult lr) {
                                        rr = r;
                                        res = std::move(lr);
                                        d2.inc();
                                      }) == 0, "submit list");
    CHECK(d2.wait_for(1, 60000), "list timed out");
    CHECK(rr == 0 && res.last == kN && res.read_ts > 0 && !res.entries.empty() &&
          res.entries[0].seq == cursor + 1, "page " << page << " r=" << rr);
    for (auto& e : res.entries) vals.insert(e.value.to_str());
    cursor = res.entries.back().seq;
    CHECK(res.more == (cursor < kN), "more flag");
  }
  CHECK(cursor == kN && vals.size() == kN, "read " << vals.size());
  std::cout << "  PASS A10: " << kN << " async appends (results via on_commit), log read in "
               "pages with snapshot_log_list_async()\n";
  return 0;
}

int main(int argc, char** argv) {
  Args args = parse_args(argc, argv);
  ::signal(SIGPIPE, SIG_IGN);

  librados::Rados rados;
  if (rados.init("admin") < 0 ||
      rados.conf_read_file(args.conf.empty() ? nullptr : args.conf.c_str()) < 0) {
    std::cerr << "Failed to init librados\n";
    return 1;
  }
  if (!args.keyring.empty()) {
    (void)rados.conf_set("keyring", args.keyring.c_str());
  }
  if (rados.connect() < 0) {
    std::cerr << "Failed to connect to Ceph cluster\n";
    return 1;
  }
  if (args.create_pool) {
    int r = rados.pool_create(args.pool.c_str());
    if (r < 0 && r != -EEXIST) {
      std::cerr << "pool_create(" << args.pool << ") failed: " << r << "\n";
      return 1;
    }
  }
  librados::IoCtx ioctx;
  if (rados.ioctx_create(args.pool.c_str(), ioctx) < 0) {
    std::cerr << "ioctx_create failed\n";
    return 1;
  }
  g_pfx = "pa" + std::to_string(::getpid()) + "." +
          std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::system_clock::now().time_since_epoch()).count());

  int rc = 0;
  int passed = 0;
  auto step = [&](int r) { if (!rc) { rc = r; if (!r) ++passed; } };
  if (!rc) step(test_concurrent_transfers(rados, args));
  if (!rc) step(test_submit_never_blocks(rados, ioctx, args));
  if (!rc) step(test_back_pressure(rados, ioctx, args));
  if (!rc) step(test_shutdown_and_exceptions(rados, ioctx, args));
  if (!rc) step(test_reentrancy(rados, ioctx, args));
  if (!rc) step(test_yield_adapter(rados, ioctx, args));
  if (!rc) step(test_queue_timeout(rados, ioctx, args));
  if (!rc) step(test_on_commit(rados, args));
  if (!rc) step(test_log_async(rados, args));
  if (!rc && args.outage) step(test_tso_outage(rados, args));

  if (rc == 0) {
    std::cout << "{\"mode\":\"async\",\"status\":\"PASS\",\"tests_passed\":" << passed
              << ",\"pool\":\"" << args.pool << "\",\"tso_domain\":\"" << args.tso_domain
              << "\"}\n";
  }
  return rc;
}
