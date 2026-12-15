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

// Multi-PG Bank Conservation & External Consistency Stress Workload over
// librados-percolator (cls_percolator + librados-tso / ceph-tso).
//
//   - N account objects (default 256: bank.acct.0000 .. bank.acct.0255) spread
//     across RADOS PGs so the vast majority of 2- and 3-account transfers cross PGs.
//   - Each account object holds two keys ("checking" + "savings"), mixing
//     single-object 1PC transfers with 2- and 3-account cross-PG Async Commit and
//     2PC transfers under a single global conservation-of-money invariant.
//   - Reader threads take full-bank Snapshot Isolation reads using alloc_read_ts()
//     (begin_read_only()) and verify sum == initial_total and non-negativity.
//   - Logs every invoked/acknowledged/failed/unknown op (with start_ts, commit_ts,
//     wall_ns, and commit mode) to JSONL alongside seed.txt for deterministic replay,
//     and checks Herlihy-Wing External Consistency across all recorded operations.
//   - With --gc-interval N, a GC thread runs Client::gc_run() over the pool every
//     N seconds while the workload runs, and a churn thread keeps creating
//     short-lived objects (written, then all their keys deleted, like a finished
//     multipart upload) that GC has to remove. Needs a short
//     osd_percolator_max_txn_age / osd_percolator_gc_safety_margin to reclaim
//     anything within the run.
//   - With --counters, every transfer also adds 1 (Txn::add) to an atomic
//     counter "n" on each account it touches and to a global counter
//     (bank.global / "transfers"), next to read-modify-write PUT counters that
//     count the same thing under ordinary write-write conflicts: "m" on each
//     touched account and "f" on the transfer's first account. Every snapshot
//     read checks n == m on every account and transfers == the sum of f. As the
//     global counter makes every transfer a multi-object transaction, 10% of
//     the writer ops are then single-object "ticks" (n += 1 by add, m += 1 by
//     read-modify-write) that commit with 1PC.
//   - With --log, every transfer also appends a record of its balance changes
//     (Txn::append) to a log on each account it touches and to one global log
//     (bank.global); 10% of the writer ops are single-object "ticks" that
//     append to one account's log only (1PC). A follower thread replays the
//     global log from its cursor onto a model of all balances and, in the
//     same read-only snapshot, checks every account's balance against the
//     model; it trims the global log behind its cursor (which GC then
//     collects). At the end every account's log must hold exactly the
//     transfers the global log says touched it. Not with --counters.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "rados/librados.hpp"
#include "rados/librados_percolator.hpp"

using namespace rados::percolator;

namespace {

struct Config {
  std::string conf;
  std::string keyring;
  std::string pool = "percolator_bank";
  std::string tso_domain = "default";
  std::string history_path = "bank_history.jsonl";
  std::string seed_path = "seed.txt";
  bool create_pool = true;
  int num_accounts = 256;
  int64_t initial_checking = 500;
  int64_t initial_savings = 500;
  int num_writers = 8;
  int num_readers = 4;
  int duration_sec = 30;
  uint64_t seed = 0;
  uint64_t txn_ttl_ms = 2000;
  bool require_all_modes = true;
  int gc_interval_sec = 0;  // 0: no GC during the run
  bool counters = false;
  bool log = false;
};

const char* kGlobalOid = "bank.global";

int64_t counter_of(const ceph::bufferlist& bl, bool found, bool& ok) {
  if (!found) return 0;
  if (bl.length() != 8) {
    ok = false;
    return 0;
  }
  uint64_t u = 0;
  auto it = bl.cbegin();
  for (int i = 0; i < 8; ++i) {
    char c;
    it.copy(1, &c);
    u |= static_cast<uint64_t>(static_cast<uint8_t>(c)) << (8 * i);
  }
  return static_cast<int64_t>(u);
}

uint64_t now_mono_ns() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count());
}

std::string acct_oid(int idx) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "bank.acct.%04d", idx);
  return std::string(buf);
}

bool parse_i64(const ceph::bufferlist& bl, int64_t& out) {
  std::string s = bl.to_str();
  if (s.empty()) return false;
  char* endp = nullptr;
  long long v = std::strtoll(s.c_str(), &endp, 10);
  if (endp == s.c_str() || *endp != '\0') return false;
  out = static_cast<int64_t>(v);
  return true;
}

struct CompletedOp {
  uint64_t op_id = 0;
  bool is_write = false;
  uint64_t invoke_ns = 0;
  uint64_t end_ns = 0;
  uint64_t start_ts = 0;
  uint64_t commit_ts = 0;
};

Config parse_args(int argc, char** argv) {
  Config c;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for " << k << "\n";
        std::exit(2);
      }
      return argv[++i];
    };
    if (k == "-c" || k == "--conf") c.conf = next();
    else if (k == "-k" || k == "--keyring") c.keyring = next();
    else if (k == "--pool") c.pool = next();
    else if (k == "--domain" || k == "--tso-domain") c.tso_domain = next();
    else if (k == "--history") c.history_path = next();
    else if (k == "--seed-file") c.seed_path = next();
    else if (k == "--accounts") c.num_accounts = std::atoi(next().c_str());
    else if (k == "--writers") c.num_writers = std::atoi(next().c_str());
    else if (k == "--readers") c.num_readers = std::atoi(next().c_str());
    else if (k == "--duration" || k == "--seconds") c.duration_sec = std::atoi(next().c_str());
    else if (k == "--seed") c.seed = std::strtoull(next().c_str(), nullptr, 10);
    else if (k == "--ttl-ms") c.txn_ttl_ms = std::strtoull(next().c_str(), nullptr, 10);
    else if (k == "--no-create-pool") c.create_pool = false;
    else if (k == "--no-require-all-modes") c.require_all_modes = false;
    else if (k == "--gc-interval") c.gc_interval_sec = std::atoi(next().c_str());
    else if (k == "--counters") c.counters = true;
    else if (k == "--log") c.log = true;
  }
  if (c.seed == 0) {
    c.seed = now_mono_ns() ^ 0x9E3779B97F4A7C15ULL;
  }
  return c;
}

} // anonymous namespace

int main(int argc, char** argv) {
  Config cfg = parse_args(argc, argv);
  if (cfg.num_accounts < 2) {
    std::cerr << "--accounts must be >= 2\n";
    return 2;
  }
  if (cfg.log && cfg.counters) {
    std::cerr << "--log and --counters do not combine\n";
    return 2;
  }

  {
    std::ofstream sf(cfg.seed_path);
    sf << cfg.seed << "\n";
  }

  librados::Rados rados;
  if (rados.init("admin") < 0 ||
      rados.conf_read_file(cfg.conf.empty() ? nullptr : cfg.conf.c_str()) < 0) {
    std::cerr << "Failed to init librados\n";
    return 1;
  }
  if (!cfg.keyring.empty()) {
    (void)rados.conf_set("keyring", cfg.keyring.c_str());
  }
  if (rados.connect() < 0) {
    std::cerr << "Failed to connect to Ceph cluster\n";
    return 1;
  }

  if (cfg.create_pool) {
    int r = rados.pool_create(cfg.pool.c_str());
    if (r < 0 && r != -EEXIST) {
      std::cerr << "pool_create failed: " << r << "\n";
      return 1;
    }
  }

  ClientConfig pcfg;
  pcfg.tso_domain = cfg.tso_domain;
  pcfg.default_ttl_ms = cfg.txn_ttl_ms;
  Client cli(&rados, pcfg);

  const int64_t expected_total =
      static_cast<int64_t>(cfg.num_accounts) * (cfg.initial_checking + cfg.initial_savings);

  // Initialize all N account objects in parallel batches, then sync max_ts so 1PC & Async
  // Commit activate immediately.
  for (int i = 0; i < cfg.num_accounts; ++i) {
    const std::string oid = acct_oid(i);
    int r = cli.run([&](Txn& txn) -> int {
      int rc = txn.put_str(cfg.pool, oid, "checking", std::to_string(cfg.initial_checking));
      if (rc < 0) return rc;
      if (cfg.counters) {
        rc = txn.put_str(cfg.pool, oid, "m", "0");
        if (rc == 0) rc = txn.put_str(cfg.pool, oid, "f", "0");
        if (rc < 0) return rc;
      }
      return txn.put_str(cfg.pool, oid, "savings", std::to_string(cfg.initial_savings));
    }, 10);
    if (r < 0) {
      std::cerr << "Failed to initialize " << oid << ": " << r << "\n";
      return 1;
    }
    (void)cli.sync_object_max_ts(cfg.pool, oid);
  }

  std::ofstream hist(cfg.history_path);
  std::mutex log_mu;
  std::vector<CompletedOp> completed_ops;

  auto log_event = [&](uint64_t op_id, int client_id, const char* kind, const char* state,
                       uint64_t wall_ns, uint64_t start_ts, uint64_t commit_ts,
                       const char* mode, int rc, int64_t sum = -1) {
    std::lock_guard<std::mutex> lk(log_mu);
    hist << "{\"op_id\":" << op_id
         << ",\"client\":" << client_id
         << ",\"kind\":\"" << kind << "\""
         << ",\"state\":\"" << state << "\""
         << ",\"wall_ns\":" << wall_ns
         << ",\"start_ts\":" << start_ts
         << ",\"commit_ts\":" << commit_ts
         << ",\"mode\":\"" << mode << "\""
         << ",\"rc\":" << rc;
    if (sum >= 0) hist << ",\"sum\":" << sum;
    hist << "}\n";
  };

  std::atomic<uint64_t> next_op_id{1};
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> ok_1pc{0}, ok_async{0}, ok_2pc{0};
  std::atomic<uint64_t> write_aborted{0}, write_unknown{0};
  std::atomic<uint64_t> read_ok{0}, read_err{0};
  std::atomic<uint64_t> conservation_violations{0}, neg_balance_violations{0};
  std::atomic<uint64_t> counter_violations{0}, counter_transfers{0}, counter_ticks{0};
  // --counters: n += 1 (add) and m += 1 (read-modify-write) on `oid`.
  auto count_touch = [&](Txn& txn, const std::string& oid) -> int {
    ceph::bufferlist bm;
    bool fm = false;
    int64_t m = 0;
    int r = txn.get(cfg.pool, oid, "m", bm, fm);
    if (r < 0) return r;
    if (!fm || !parse_i64(bm, m)) return -EIO;
    r = txn.put_str(cfg.pool, oid, "m", std::to_string(m + 1));
    return r < 0 ? r : txn.add(cfg.pool, oid, "n", 1);
  };
  // --counters: a transfer over `oids` (the first one counts it in "f").
  auto count_transfer = [&](Txn& txn, const std::vector<std::string>& oids) -> int {
    for (const auto& oid : oids) {
      int r = count_touch(txn, oid);
      if (r < 0) return r;
    }
    ceph::bufferlist bf;
    bool ff = false;
    int64_t f = 0;
    int r = txn.get(cfg.pool, oids[0], "f", bf, ff);
    if (r < 0) return r;
    if (!ff || !parse_i64(bf, f)) return -EIO;
    r = txn.put_str(cfg.pool, oids[0], "f", std::to_string(f + 1));
    return r < 0 ? r : txn.add(cfg.pool, kGlobalOid, "transfers", 1);
  };
  // --log: the layout of the logs, and the record of a transfer:
  // "op=<id>" then ";<account>,<checking delta>,<savings delta>" per account.
  const std::string kGlogSeq = "glog", kGlogPfx = "g/", kGlogTrim = "gtrim";
  const std::string kAlogSeq = "alog", kAlogPfx = "l/";
  std::atomic<uint64_t> log_violations{0}, log_transfers{0}, log_ticks{0};
  std::atomic<uint64_t> follower_checks{0}, follower_entries{0}, follower_trims{0};
  struct Delta { int acct; int64_t dc; int64_t ds; };
  auto log_transfer = [&](Txn& txn, uint64_t op_id, const std::vector<Delta>& ds) -> int {
    std::string rec = "op=" + std::to_string(op_id);
    for (const auto& d : ds) {
      rec += ";" + std::to_string(d.acct) + "," + std::to_string(d.dc) + "," + std::to_string(d.ds);
    }
    ceph::bufferlist bl;
    bl.append(rec);
    int r = txn.append(cfg.pool, kGlobalOid, kGlogSeq, kGlogPfx, bl, kGlogTrim);
    for (const auto& d : ds) {
      if (r < 0) break;
      r = txn.append(cfg.pool, acct_oid(d.acct), kAlogSeq, kAlogPfx, bl);
    }
    return r;
  };
  auto parse_record = [](const std::string& rec, uint64_t& op_id, std::vector<Delta>& ds) -> bool {
    ds.clear();
    std::stringstream ss(rec);
    std::string part;
    if (!std::getline(ss, part, ';') || part.rfind("op=", 0) != 0) return false;
    op_id = std::strtoull(part.c_str() + 3, nullptr, 10);
    while (std::getline(ss, part, ';')) {
      Delta d{};
      if (std::sscanf(part.c_str(), "%d,%lld,%lld", &d.acct, reinterpret_cast<long long*>(&d.dc),
                      reinterpret_cast<long long*>(&d.ds)) != 3) {
        return false;
      }
      ds.push_back(d);
    }
    return !ds.empty();
  };

  // Errors that must never happen, GC or not: a lock whose transaction's fate
  // GC destroyed.
  std::atomic<uint64_t> unrecoverable{0};
  auto note_rc = [&](int rc) {
    if (rc == -ENOTRECOVERABLE) unrecoverable.fetch_add(1, std::memory_order_relaxed);
  };

  // Launch writer threads mixing 1PC (intra-account), 2-account Async/2PC, and 3-account Async/2PC
  std::vector<std::thread> writers;
  for (int w = 0; w < cfg.num_writers; ++w) {
    writers.emplace_back([&, w]() {
      std::mt19937_64 rng(cfg.seed ^ (static_cast<uint64_t>(w + 1) * 0xBF58476D1CE4E5B9ULL));
      while (!stop.load(std::memory_order_acquire)) {
        const uint64_t op_id = next_op_id.fetch_add(1, std::memory_order_relaxed);
        const int pick = static_cast<int>(rng() % 10);
        // 20% 1PC (intra-account checking<->savings), 50% Async Commit (2-3 accts), 30% forced 2PC (2-3 accts)
        const bool is_tick = (cfg.counters || cfg.log) && pick == 0;
        const bool is_1pc_shape = (pick < 2);
        const bool want_async = (pick >= 2 && pick < 7);
        const bool three_acct = (!is_1pc_shape && (rng() % 3 == 0) && cfg.num_accounts >= 3);

        TxnOptions opts;
        opts.use_async_commit = want_async;
        opts.allow_one_pc = is_1pc_shape;
        opts.ttl_ms = cfg.txn_ttl_ms;

        const uint64_t inv_ns = now_mono_ns();
        log_event(op_id, w, "write", "invoked", inv_ns, 0, 0,
                  is_1pc_shape ? "1pc" : (want_async ? "async" : "2pc"), 0);

        std::unique_ptr<Txn> txn;
        int r = cli.begin(txn, opts);
        if (r < 0) {
          write_aborted.fetch_add(1, std::memory_order_relaxed);
          log_event(op_id, w, "write", "failed", now_mono_ns(), 0, 0, "begin_err", r);
          continue;
        }

        bool wrote = false;
        std::vector<std::string> touched;
        std::vector<Delta> deltas;
        if (is_tick && cfg.log) {
          ceph::bufferlist bl;
          bl.append("tick");
          r = txn->append(cfg.pool, acct_oid(static_cast<int>(rng() % cfg.num_accounts)),
                          kAlogSeq, kAlogPfx, bl);
        } else if (is_tick) {
          r = count_touch(*txn, acct_oid(static_cast<int>(rng() % cfg.num_accounts)));
        } else if (is_1pc_shape) {
          int a = static_cast<int>(rng() % cfg.num_accounts);
          std::string oid = acct_oid(a);
          ceph::bufferlist bc, bs;
          bool fc = false, fs = false;
          r = txn->get(cfg.pool, oid, "checking", bc, fc);
          if (r == 0) r = txn->get(cfg.pool, oid, "savings", bs, fs);
          int64_t cval = 0, sval = 0;
          if (r == 0 && fc && fs && parse_i64(bc, cval) && parse_i64(bs, sval)) {
            int64_t amt = static_cast<int64_t>(1 + (rng() % 25));
            if (cval >= amt) {
              r = txn->put_str(cfg.pool, oid, "checking", std::to_string(cval - amt));
              if (r == 0) r = txn->put_str(cfg.pool, oid, "savings", std::to_string(sval + amt));
              wrote = true;
              deltas = {Delta{a, -amt, amt}};
            } else if (sval >= amt) {
              r = txn->put_str(cfg.pool, oid, "checking", std::to_string(cval + amt));
              if (r == 0) r = txn->put_str(cfg.pool, oid, "savings", std::to_string(sval - amt));
              wrote = true;
              deltas = {Delta{a, amt, -amt}};
            }
            touched = {oid};
          } else if (r == 0) {
            r = -EIO;
          }
        } else {
          int a = static_cast<int>(rng() % cfg.num_accounts);
          int b = static_cast<int>(rng() % cfg.num_accounts);
          while (b == a) b = static_cast<int>(rng() % cfg.num_accounts);
          int c = -1;
          if (three_acct) {
            c = static_cast<int>(rng() % cfg.num_accounts);
            while (c == a || c == b) c = static_cast<int>(rng() % cfg.num_accounts);
          }
          ceph::bufferlist ba, bb, bc;
          bool fa = false, fb = false, fc = false;
          int64_t va = 0, vb = 0, vc = 0;
          r = txn->get(cfg.pool, acct_oid(a), "checking", ba, fa);
          if (r == 0) r = txn->get(cfg.pool, acct_oid(b), "checking", bb, fb);
          if (r == 0 && c >= 0) r = txn->get(cfg.pool, acct_oid(c), "checking", bc, fc);
          if (r == 0 && fa && fb && parse_i64(ba, va) && parse_i64(bb, vb) &&
              (c < 0 || (fc && parse_i64(bc, vc)))) {
            int64_t amt1 = static_cast<int64_t>(1 + (rng() % 20));
            int64_t amt2 = (c >= 0) ? static_cast<int64_t>(1 + (rng() % 20)) : 0;
            if (va >= amt1 + amt2) {
              r = txn->put_str(cfg.pool, acct_oid(a), "checking", std::to_string(va - amt1 - amt2));
              if (r == 0) r = txn->put_str(cfg.pool, acct_oid(b), "checking", std::to_string(vb + amt1));
              if (r == 0 && c >= 0) {
                r = txn->put_str(cfg.pool, acct_oid(c), "checking", std::to_string(vc + amt2));
              }
              wrote = true;
              touched = {acct_oid(a), acct_oid(b)};
              if (c >= 0) touched.push_back(acct_oid(c));
              deltas = {Delta{a, -amt1 - amt2, 0}, Delta{b, amt1, 0}};
              if (c >= 0) deltas.push_back(Delta{c, amt2, 0});
            }
          } else if (r == 0) {
            r = -EIO;
          }
        }

        if (r == 0 && cfg.counters && wrote && !is_tick) {
          r = count_transfer(*txn, touched);
        }
        if (r == 0 && cfg.log && wrote && !is_tick) {
          r = log_transfer(*txn, op_id, deltas);
        }
        if (r == 0) {
          r = txn->commit();
        } else {
          txn->abort();
        }
        note_rc(r);
        const uint64_t end_ns = now_mono_ns();
        const TxnStats& st = txn->stats();

        if (r == 0 && st.outcome == TxnOutcome::COMMITTED && cfg.log) {
          if (is_tick) log_ticks.fetch_add(1, std::memory_order_relaxed);
          else if (wrote) log_transfers.fetch_add(1, std::memory_order_relaxed);
        }
        if (r == 0 && st.outcome == TxnOutcome::COMMITTED && cfg.counters) {
          if (is_tick) counter_ticks.fetch_add(1, std::memory_order_relaxed);
          else if (wrote) counter_transfers.fetch_add(1, std::memory_order_relaxed);
        }
        if (r == 0 && st.outcome == TxnOutcome::COMMITTED) {
          const char* mode_s = st.used_one_pc ? "1pc" : (st.used_async_commit ? "async" : "2pc");
          if (st.used_one_pc) ok_1pc.fetch_add(1, std::memory_order_relaxed);
          else if (st.used_async_commit) ok_async.fetch_add(1, std::memory_order_relaxed);
          else if (st.commit_ts > 0) ok_2pc.fetch_add(1, std::memory_order_relaxed);

          log_event(op_id, w, "write", "acknowledged", end_ns, st.start_ts, st.commit_ts, mode_s, 0);
          if (st.commit_ts > 0) {
            std::lock_guard<std::mutex> lk(log_mu);
            completed_ops.push_back(CompletedOp{op_id, true, inv_ns, end_ns, st.start_ts, st.commit_ts});
          }
        } else if (st.outcome == TxnOutcome::UNKNOWN) {
          write_unknown.fetch_add(1, std::memory_order_relaxed);
          log_event(op_id, w, "write", "unknown", end_ns, st.start_ts, st.commit_ts, "unknown", r);
        } else {
          write_aborted.fetch_add(1, std::memory_order_relaxed);
          log_event(op_id, w, "write", "failed", end_ns, st.start_ts, st.commit_ts, "aborted", r);
        }
      }
    });
  }

  // Launch Snapshot Isolation full-bank sum readers using begin_read_only() (alloc_read_ts!)
  std::vector<std::thread> readers;
  for (int ri = 0; ri < cfg.num_readers; ++ri) {
    readers.emplace_back([&, ri]() {
      const int cid = 1000 + ri;
      while (!stop.load(std::memory_order_acquire)) {
        const uint64_t op_id = next_op_id.fetch_add(1, std::memory_order_relaxed);
        const uint64_t inv_ns = now_mono_ns();
        log_event(op_id, cid, "read", "invoked", inv_ns, 0, 0, "snapshot_read_ts", 0);

        std::unique_ptr<Txn> rtxn;
        int r = cli.begin_read_only(rtxn);
        if (r < 0) {
          read_err.fetch_add(1, std::memory_order_relaxed);
          log_event(op_id, cid, "read", "failed", now_mono_ns(), 0, 0, "begin_err", r);
          continue;
        }
        int64_t sum = 0, f_sum = 0;
        bool bad = false;
        for (int a = 0; a < cfg.num_accounts; ++a) {
          ceph::bufferlist bc, bs;
          bool fc = false, fs = false;
          r = rtxn->get(cfg.pool, acct_oid(a), "checking", bc, fc);
          if (r < 0) { bad = true; break; }
          r = rtxn->get(cfg.pool, acct_oid(a), "savings", bs, fs);
          if (r < 0) { bad = true; break; }
          int64_t vc = 0, vs = 0;
          if (!fc || !fs || !parse_i64(bc, vc) || !parse_i64(bs, vs)) {
            bad = true;
            r = -EIO;
            break;
          }
          if (vc < 0 || vs < 0) {
            neg_balance_violations.fetch_add(1, std::memory_order_relaxed);
          }
          sum += vc + vs;
          if (cfg.counters) {
            ceph::bufferlist bn, bm, bf;
            bool fn = false, fm = false, ff = false;
            r = rtxn->get(cfg.pool, acct_oid(a), "n", bn, fn);
            if (r == 0) r = rtxn->get(cfg.pool, acct_oid(a), "m", bm, fm);
            if (r == 0) r = rtxn->get(cfg.pool, acct_oid(a), "f", bf, ff);
            if (r < 0) { bad = true; break; }
            bool ok = true;
            const int64_t n = counter_of(bn, fn, ok);
            int64_t m = 0, f = 0;
            if (!fm || !ff || !parse_i64(bm, m) || !parse_i64(bf, f) || !ok) {
              bad = true;
              r = -EIO;
              break;
            }
            if (n != m) {
              counter_violations.fetch_add(1, std::memory_order_relaxed);
              std::cerr << "COUNTER VIOLATION at read_ts=" << rtxn->start_ts() << " "
                        << acct_oid(a) << " n=" << n << " m=" << m << "\n";
            }
            f_sum += f;
          }
        }
        if (!bad && cfg.counters) {
          ceph::bufferlist bg;
          bool fg = false;
          r = rtxn->get(cfg.pool, kGlobalOid, "transfers", bg, fg);
          bool ok = true;
          const int64_t g = (r == 0) ? counter_of(bg, fg, ok) : 0;
          if (r < 0 || !ok) {
            bad = true;
            if (r == 0) r = -EIO;
          } else if (g != f_sum) {
            counter_violations.fetch_add(1, std::memory_order_relaxed);
            std::cerr << "COUNTER VIOLATION at read_ts=" << rtxn->start_ts()
                      << " transfers=" << g << " sum(f)=" << f_sum << "\n";
          }
        }
        const uint64_t end_ns = now_mono_ns();
        if (bad) {
          note_rc(r);
          read_err.fetch_add(1, std::memory_order_relaxed);
          log_event(op_id, cid, "read", "failed", end_ns, rtxn->start_ts(), 0, "snapshot_read_ts", r);
          continue;
        }
        read_ok.fetch_add(1, std::memory_order_relaxed);
        log_event(op_id, cid, "read", "acknowledged", end_ns, rtxn->start_ts(), 0,
                  "snapshot_read_ts", 0, sum);
        if (sum != expected_total) {
          conservation_violations.fetch_add(1, std::memory_order_relaxed);
          std::cerr << "CONSERVATION VIOLATION at read_ts=" << rtxn->start_ts()
                    << " sum=" << sum << " expected=" << expected_total << "\n";
        }
        {
          std::lock_guard<std::mutex> lk(log_mu);
          completed_ops.push_back(CompletedOp{op_id, false, inv_ns, end_ns, rtxn->start_ts(), 0});
        }
      }
    });
  }

  // --log follower: replays the global log onto a model of the balances and
  // checks the model against the balances of the same snapshot.
  std::vector<int64_t> model_chk(cfg.num_accounts, cfg.initial_checking);
  std::vector<int64_t> model_sav(cfg.num_accounts, cfg.initial_savings);
  std::vector<std::set<uint64_t>> model_ops(cfg.num_accounts);
  uint64_t follower_cursor = 0;
  auto log_violation = [&](const std::string& what) {
    log_violations.fetch_add(1, std::memory_order_relaxed);
    std::cerr << "LOG VIOLATION: " << what << "\n";
  };
  // One pass: returns false on a violation or error.
  auto follow_once = [&]() -> bool {
    std::unique_ptr<Txn> rtxn;
    if (cli.begin_read_only(rtxn) != 0) return true; // try again
    uint64_t last = 0, trimmed = 0;
    std::vector<std::string> recs;
    uint64_t cur = follower_cursor;
    for (;;) {
      std::vector<LogEntry> es;
      bool more = false;
      int r = rtxn->log_list(cfg.pool, kGlobalOid, kGlogSeq, cur, 500, es, last, trimmed, &more);
      if (r == -ESTALE) return true;
      if (r < 0) { log_violation("log_list " + std::to_string(r)); return false; }
      if (trimmed > follower_cursor) {
        log_violation("trimmed past the follower: " + std::to_string(trimmed));
        return false;
      }
      for (auto& e : es) {
        if (e.seq != cur + 1) { log_violation("gap at " + std::to_string(e.seq)); return false; }
        cur = e.seq;
        recs.push_back(e.value.to_str());
      }
      if (!more) break;
    }
    if (cur != last) { log_violation("cursor " + std::to_string(cur) + " last " + std::to_string(last)); return false; }
    std::vector<int64_t> chk = model_chk, sav = model_sav;
    std::vector<std::pair<int, uint64_t>> ops;
    for (const auto& rec : recs) {
      uint64_t op = 0;
      std::vector<Delta> ds;
      if (!parse_record(rec, op, ds)) { log_violation("bad record " + rec); return false; }
      for (const auto& d : ds) {
        if (d.acct < 0 || d.acct >= cfg.num_accounts) { log_violation("bad account"); return false; }
        chk[d.acct] += d.dc;
        sav[d.acct] += d.ds;
        ops.emplace_back(d.acct, op);
      }
    }
    for (int a = 0; a < cfg.num_accounts; ++a) {
      ceph::bufferlist bc, bs;
      bool fc = false, fs = false;
      int64_t vc = 0, vs = 0;
      int r = rtxn->get(cfg.pool, acct_oid(a), "checking", bc, fc);
      if (r == 0) r = rtxn->get(cfg.pool, acct_oid(a), "savings", bs, fs);
      if (r == -ESTALE) return true;
      if (r < 0 || !fc || !fs || !parse_i64(bc, vc) || !parse_i64(bs, vs)) {
        log_violation("balance read " + std::to_string(r));
        return false;
      }
      if (vc != chk[a] || vs != sav[a]) {
        log_violation("at read_ts " + std::to_string(rtxn->start_ts()) + " " + acct_oid(a) +
                      " checking " + std::to_string(vc) + " model " + std::to_string(chk[a]) +
                      " savings " + std::to_string(vs) + " model " + std::to_string(sav[a]));
        return false;
      }
    }
    model_chk = std::move(chk);
    model_sav = std::move(sav);
    for (const auto& [a, op] : ops) model_ops[a].insert(op);
    follower_entries.fetch_add(recs.size(), std::memory_order_relaxed);
    follower_cursor = cur;
    follower_checks.fetch_add(1, std::memory_order_relaxed);
    return true;
  };
  std::thread follower;
  if (cfg.log) {
    follower = std::thread([&]() {
      while (!stop.load(std::memory_order_acquire)) {
        if (!follow_once()) return;
        // Trim behind the cursor (keeping a few entries).
        if (follower_cursor > 20) {
          const uint64_t through = follower_cursor - 10;
          int r = cli.run([&](Txn& t) -> int { return t.log_trim(cfg.pool, kGlobalOid, kGlogSeq, through); }, 10);
          if (r == 0) follower_trims.fetch_add(1, std::memory_order_relaxed);
          else if (r != -ECANCELED) log_violation("trim " + std::to_string(r));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    });
  }

  // GC during the workload, and objects for it to remove.
  std::atomic<uint64_t> gc_runs{0}, gc_failures{0}, gc_versions_removed{0};
  std::atomic<uint64_t> gc_objects_removed{0}, gc_locks_resolved{0}, gc_objects_kept_recent{0};
  std::atomic<uint64_t> churn_created{0}, churn_emptied{0};
  std::vector<std::thread> gc_threads;
  if (cfg.gc_interval_sec > 0) {
    gc_threads.emplace_back([&]() {
      while (!stop.load(std::memory_order_acquire)) {
        for (int i = 0; i < cfg.gc_interval_sec * 10 && !stop.load(); ++i) {
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (stop.load()) break;
        GcRunOptions go;
        go.pools = {cfg.pool};
        GcRunReport rep;
        int r = cli.gc_run(go, &rep);
        gc_runs.fetch_add(1);
        gc_versions_removed.fetch_add(rep.versions_removed);
        gc_objects_removed.fetch_add(rep.objects_removed);
        gc_objects_kept_recent.fetch_add(rep.objects_kept_recent);
        gc_locks_resolved.fetch_add(rep.locks_resolved);
        if (r < 0) {
          gc_failures.fetch_add(1);
          std::cerr << "gc_run failed: " << r;
          for (const auto& n : rep.notes) std::cerr << "\n  " << n;
          std::cerr << "\n";
        }
      }
    });
    gc_threads.emplace_back([&]() {
      for (uint64_t n = 0; !stop.load(std::memory_order_acquire); ++n) {
        const std::string oid = "bank.churn." + std::to_string(n);
        int r = cli.run([&](Txn& txn) -> int {
          int rc = txn.put_str(cfg.pool, oid, "part1", "x");
          return rc < 0 ? rc : txn.put_str(cfg.pool, oid, "part2", "y");
        }, 10);
        note_rc(r);
        if (r < 0) continue;
        churn_created.fetch_add(1);
        r = cli.run([&](Txn& txn) -> int {
          int rc = txn.del(cfg.pool, oid, "part1");
          return rc < 0 ? rc : txn.del(cfg.pool, oid, "part2");
        }, 10);
        note_rc(r);
        if (r == 0) churn_emptied.fetch_add(1);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
    });
  }

  std::this_thread::sleep_for(std::chrono::seconds(cfg.duration_sec));
  stop.store(true, std::memory_order_release);
  for (auto& t : writers) t.join();
  for (auto& t : readers) t.join();
  for (auto& t : gc_threads) t.join();
  if (follower.joinable()) follower.join();
  // --log: a final pass over the quiescent state, then every account's log
  // against the transfers the global log says touched it.
  if (cfg.log && log_violations.load() == 0 && follow_once()) {
    std::unique_ptr<Txn> ftxn;
    if (cli.begin_read_only(ftxn) != 0) {
      log_violation("final begin");
    } else {
      for (int a = 0; a < cfg.num_accounts && log_violations.load() == 0; ++a) {
        std::set<uint64_t> seen;
        uint64_t cur = 0, last = 0, trimmed = 0;
        for (;;) {
          std::vector<LogEntry> es;
          bool more = false;
          int r = ftxn->log_list(cfg.pool, acct_oid(a), kAlogSeq, cur, 500, es, last, trimmed, &more);
          if (r < 0) { log_violation("account log " + std::to_string(r)); break; }
          for (auto& e : es) {
            cur = e.seq;
            const std::string rec = e.value.to_str();
            if (rec == "tick") continue;
            uint64_t op = 0;
            std::vector<Delta> ds;
            if (!parse_record(rec, op, ds) || !seen.insert(op).second) {
              log_violation("account record " + rec);
              break;
            }
          }
          if (!more) break;
        }
        if (seen != model_ops[a]) {
          log_violation(acct_oid(a) + ": " + std::to_string(seen.size()) + " logged transfers, " +
                        std::to_string(model_ops[a].size()) + " in the global log");
        }
      }
    }
  }

  // Final quiescent full-bank verification
  int64_t final_sum = 0;
  {
    std::unique_ptr<Txn> ftxn;
    if (cli.begin_read_only(ftxn) == 0) {
      for (int a = 0; a < cfg.num_accounts; ++a) {
        ceph::bufferlist bc, bs;
        bool fc = false, fs = false;
        int64_t vc = 0, vs = 0;
        if (ftxn->get(cfg.pool, acct_oid(a), "checking", bc, fc) == 0 &&
            ftxn->get(cfg.pool, acct_oid(a), "savings", bs, fs) == 0 &&
            fc && fs && parse_i64(bc, vc) && parse_i64(bs, vs)) {
          final_sum += vc + vs;
        }
      }
    }
  }
  if (final_sum != expected_total) {
    conservation_violations.fetch_add(1, std::memory_order_relaxed);
  }

  // Offline Herlihy-Wing External Consistency check over all completed writes & reads:
  //   1. Write -> Op:   W.end_ns < B.invoke_ns => B.start_ts >= W.commit_ts
  //   2. Read  -> Write: R.end_ns < W.invoke_ns => W.commit_ts > R.start_ts
  //   3. Read  -> Read:  R1.end_ns < R2.invoke_ns => R2.start_ts >= R1.start_ts
  uint64_t ext_consistency_violations = 0;
  {
    std::vector<CompletedOp> writes_only;
    std::vector<CompletedOp> reads_only;
    for (const auto& op : completed_ops) {
      if (op.is_write && op.commit_ts > 0) writes_only.push_back(op);
      else if (!op.is_write && op.start_ts > 0) reads_only.push_back(op);
    }
    std::sort(writes_only.begin(), writes_only.end(),
              [](const CompletedOp& a, const CompletedOp& b) { return a.end_ns < b.end_ns; });
    std::vector<uint64_t> prefix_max_cts(writes_only.size(), 0);
    for (size_t i = 0; i < writes_only.size(); ++i) {
      prefix_max_cts[i] = (i == 0)
                              ? writes_only[i].commit_ts
                              : std::max(prefix_max_cts[i - 1], writes_only[i].commit_ts);
    }

    std::sort(reads_only.begin(), reads_only.end(),
              [](const CompletedOp& a, const CompletedOp& b) { return a.end_ns < b.end_ns; });
    std::vector<uint64_t> prefix_max_rts(reads_only.size(), 0);
    for (size_t i = 0; i < reads_only.size(); ++i) {
      prefix_max_rts[i] = (i == 0)
                              ? reads_only[i].start_ts
                              : std::max(prefix_max_rts[i - 1], reads_only[i].start_ts);
    }

    for (const auto& op : completed_ops) {
      // Edge 1: Write -> Op
      //   Write -> Write: W.end_ns < W2.invoke_ns => W2.start_ts > W.commit_ts
      //   Write -> Read:  W.end_ns < R.invoke_ns  => R.start_ts  >= W.commit_ts
      auto wit = std::lower_bound(
          writes_only.begin(), writes_only.end(), op.invoke_ns,
          [](const CompletedOp& w, uint64_t inv) { return w.end_ns < inv; });
      if (wit != writes_only.begin()) {
        size_t idx = static_cast<size_t>((wit - writes_only.begin()) - 1);
        const bool bad = op.is_write ? (op.start_ts <= prefix_max_cts[idx])
                                     : (op.start_ts < prefix_max_cts[idx]);
        if (bad) {
          ext_consistency_violations++;
        }
      }
      // Edges 2 & 3: Read -> Write (W.commit_ts > R.start_ts) & Read -> Read (R2.start_ts >= R1.start_ts)
      auto rit = std::lower_bound(
          reads_only.begin(), reads_only.end(), op.invoke_ns,
          [](const CompletedOp& r, uint64_t inv) { return r.end_ns < inv; });
      if (rit != reads_only.begin()) {
        size_t idx = static_cast<size_t>((rit - reads_only.begin()) - 1);
        uint64_t max_prior_read_ts = prefix_max_rts[idx];
        if (op.is_write) {
          if (op.commit_ts <= max_prior_read_ts) {
            ext_consistency_violations++;
          }
        } else {
          if (op.start_ts < max_prior_read_ts) {
            ext_consistency_violations++;
          }
        }
      }
    }
  }

  const bool modes_ok = !cfg.require_all_modes ||
                        (ok_1pc.load() > 0 && ok_async.load() > 0 && ok_2pc.load() > 0);
  // With GC on, it must have run cleanly and reclaimed both versions and
  // emptied objects. Emptied objects are removed only once their last
  // collection is older than the removal horizon (24 h plus 1 h unless
  // osd_percolator_debug_removal_horizon shortens it for tests); with the
  // compiled horizon they must have been found and kept instead.
  std::string horizon_s;
  const bool short_horizon = rados.conf_get("osd_percolator_debug_removal_horizon", horizon_s) == 0 &&
                             horizon_s != "0";
  const bool gc_ok = cfg.gc_interval_sec <= 0 ||
                     (gc_runs.load() > 0 && gc_failures.load() == 0 &&
                      gc_versions_removed.load() > 0 &&
                      (short_horizon ? gc_objects_removed.load() > 0
                                     : gc_objects_kept_recent.load() > 0));
  // --counters: the final quiescent state, all counters against the commits
  // acknowledged above (a write with an UNKNOWN outcome may or may not count).
  int64_t final_transfers = -1, final_n_sum = -1;
  if (cfg.counters) {
    std::unique_ptr<Txn> ftxn;
    if (cli.begin_read_only(ftxn) == 0) {
      ceph::bufferlist bg;
      bool fg = false, ok = true;
      if (ftxn->get(cfg.pool, kGlobalOid, "transfers", bg, fg) == 0) {
        final_transfers = counter_of(bg, fg, ok);
      }
      int64_t ns = 0;
      for (int a = 0; a < cfg.num_accounts && ok; ++a) {
        ceph::bufferlist bn;
        bool fn = false;
        if (ftxn->get(cfg.pool, acct_oid(a), "n", bn, fn) < 0) { ok = false; break; }
        ns += counter_of(bn, fn, ok);
      }
      if (ok) final_n_sum = ns;
    }
    const int64_t unk = static_cast<int64_t>(write_unknown.load());
    const int64_t acked = static_cast<int64_t>(counter_transfers.load());
    if (final_transfers < acked || final_transfers > acked + unk || final_n_sum < 0) {
      counter_violations.fetch_add(1, std::memory_order_relaxed);
      std::cerr << "COUNTER VIOLATION at the end: transfers=" << final_transfers
                << " acknowledged=" << acked << " unknown=" << unk << "\n";
    }
  }
  const bool counters_ok = !cfg.counters ||
                           (counter_violations.load() == 0 && counter_transfers.load() > 0 &&
                            counter_ticks.load() > 0);
  // A write with an UNKNOWN outcome may or may not be in the log.
  const bool log_ok = !cfg.log ||
                      (log_violations.load() == 0 && follower_checks.load() > 1 &&
                       log_ticks.load() > 0 &&
                       follower_entries.load() >= log_transfers.load() &&
                       follower_entries.load() <= log_transfers.load() + write_unknown.load());
  const bool pass = (conservation_violations.load() == 0 && counters_ok && log_ok &&
                     neg_balance_violations.load() == 0 &&
                     ext_consistency_violations == 0 &&
                     unrecoverable.load() == 0 &&
                     read_ok.load() > 0 &&
                     modes_ok && gc_ok);

  std::cout << "{\"mode\":\"bank\",\"status\":\"" << (pass ? "PASS" : "FAIL") << "\""
            << ",\"pool\":\"" << cfg.pool << "\""
            << ",\"accounts\":" << cfg.num_accounts
            << ",\"expected_total\":" << expected_total
            << ",\"final_sum\":" << final_sum
            << ",\"ok_1pc\":" << ok_1pc.load()
            << ",\"ok_async\":" << ok_async.load()
            << ",\"ok_2pc\":" << ok_2pc.load()
            << ",\"write_aborted\":" << write_aborted.load()
            << ",\"write_unknown\":" << write_unknown.load()
            << ",\"read_ok\":" << read_ok.load()
            << ",\"read_err\":" << read_err.load()
            << ",\"conservation_violations\":" << conservation_violations.load()
            << ",\"neg_balance_violations\":" << neg_balance_violations.load()
            << ",\"ext_consistency_violations\":" << ext_consistency_violations
            << ",\"unrecoverable\":" << unrecoverable.load()
            << ",\"counters\":" << (cfg.counters ? 1 : 0)
            << ",\"counter_violations\":" << counter_violations.load()
            << ",\"counter_transfers\":" << counter_transfers.load()
            << ",\"counter_ticks\":" << counter_ticks.load()
            << ",\"final_transfers\":" << final_transfers
            << ",\"log\":" << (cfg.log ? 1 : 0)
            << ",\"log_violations\":" << log_violations.load()
            << ",\"log_transfers\":" << log_transfers.load()
            << ",\"log_ticks\":" << log_ticks.load()
            << ",\"follower_entries\":" << follower_entries.load()
            << ",\"follower_checks\":" << follower_checks.load()
            << ",\"follower_trims\":" << follower_trims.load()
            << ",\"gc_interval_sec\":" << cfg.gc_interval_sec
            << ",\"gc_runs\":" << gc_runs.load()
            << ",\"gc_failures\":" << gc_failures.load()
            << ",\"gc_versions_removed\":" << gc_versions_removed.load()
            << ",\"gc_objects_removed\":" << gc_objects_removed.load()
            << ",\"gc_objects_kept_recent\":" << gc_objects_kept_recent.load()
            << ",\"gc_locks_resolved\":" << gc_locks_resolved.load()
            << ",\"churn_created\":" << churn_created.load()
            << ",\"churn_emptied\":" << churn_emptied.load()
            << ",\"seed\":" << cfg.seed
            << "}\n";

  return pass ? 0 : 1;
}
