#!/usr/bin/env python3
"""
End-to-end live integration, replicated + 2+1 EC, multi-PG bank, and TSO
failover suite for cls_percolator + librados-percolator + librados-tso.

Tests:
  P1: the protocol & C++/C ABI suite (PROTO_CASES cases) on a replicated pool
      (stock 64-byte osd_max_write_op_reply_len)
  P2: the protocol & C++/C ABI suite on a 2+1 EC pool
      (allow_ec_overwrites=true, allow_ec_optimizations=true, supports_omap=true)
  P3: Multi-PG 256-account bank workload on replicated pool (1PC + Async Commit +
      2PC writers, alloc_read_ts() snapshot sum readers, Herlihy-Wing External
      Consistency verifier)
  P4: Multi-PG 256-account bank workload on 2+1 EC pool
  P5: Hard SIGKILL of active ceph-tso leader mid-bank-workload (verifies
      disjoint window promotion + zero conservation / External Consistency errors)
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time

# Number of cases of ceph_test_rados_percolator (T1..T42). Raise it with every
# case added there: P1 and P2 fail on any other count, so a case silently
# skipped on one pool type is caught.
PROTO_CASES = 42


class PercolatorHarness:
    def __init__(self, args):
        self.ceph_bin = args.ceph_bin
        self.tso_bin = args.tso_bin
        self.proto_bin = args.proto_bin
        self.bank_bin = args.bank_bin
        self.conf = args.conf
        self.keyring = args.keyring
        self.domain = args.domain
        self.work_dir = tempfile.mkdtemp(
            prefix="ceph_percolator_test_",
            dir=os.path.dirname(os.path.abspath(self.conf)) if self.conf else "/tmp",
        )
        self.procs = {}

    def ceph_cmd(self, cmd_args, check=True, timeout=30):
        cmd = [self.ceph_bin]
        if self.conf:
            cmd += ["-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        cmd += cmd_args
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if check and p.returncode != 0:
            raise RuntimeError(f"ceph cmd failed ({p.returncode}): {cmd}\nstdout={p.stdout}\nstderr={p.stderr}")
        return p

    def tso_status(self, domain):
        p = self.ceph_cmd(["tso", "status", domain, "-f", "json"])
        return json.loads(p.stdout)

    def start_tso(self, member_id, domain, lease_ttl_ms=2000, window_ms=10000,
                  heartbeat_ms=250, udp_threads=4):
        asok = os.path.join(self.work_dir, f"{member_id}.asok")
        logf = os.path.join(self.work_dir, f"{member_id}.log")
        cmd = [
            self.tso_bin,
            "--id", "admin",
            "--domain", domain,
            "--member-id", member_id,
            "--bind-addr", "127.0.0.1:0",
            "--lease-ttl-ms", str(lease_ttl_ms),
            "--window-ms", str(window_ms),
            "--heartbeat-ms", str(heartbeat_ms),
            "--udp-threads", str(udp_threads),
            "--admin-socket", asok,
            "--log-file", logf,
            "-f",
        ]
        if self.conf:
            cmd += ["-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        fp = open(os.path.join(self.work_dir, f"{member_id}.stderr"), "ab")
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fp)
        self.procs[member_id] = (proc, fp)
        return proc

    def stop_tso(self, member_id, sig=signal.SIGTERM):
        entry = self.procs.pop(member_id, None)
        if not entry:
            return
        proc, fp = entry
        if proc.poll() is None:
            proc.send_signal(sig)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        fp.close()

    def stop_all(self):
        for mid in list(self.procs.keys()):
            self.stop_tso(mid, sig=signal.SIGKILL)

    def wait_leader(self, domain, expected_not=None, min_epoch=1, timeout=15.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            st = self.tso_status(domain)
            last = st
            aid = st.get("active_id", "")
            ep = int(st.get("epoch", 0))
            if aid and ep >= min_epoch and (expected_not is None or aid != expected_not):
                return st
            time.sleep(0.1)
        raise RuntimeError(f"Timed out waiting for TSO leader in domain={domain}, last={last}")

    def create_replicated_pool(self, pool, pg_num=16):
        self.ceph_cmd(["osd", "pool", "create", pool, str(pg_num), str(pg_num), "replicated"])
        self.ceph_cmd(["osd", "pool", "application", "enable", pool, "rados", "--yes-i-really-mean-it"])

    def create_ec21_pool(self, pool, profile, pg_num=16):
        self.ceph_cmd([
            "osd", "erasure-code-profile", "set", profile,
            "k=2", "m=1", "crush-failure-domain=osd", "--force",
        ])
        self.ceph_cmd(["osd", "pool", "create", pool, str(pg_num), str(pg_num), "erasure", profile])
        self.ceph_cmd(["osd", "pool", "set", pool, "allow_ec_overwrites", "true"])
        self.ceph_cmd(["osd", "pool", "set", pool, "allow_ec_optimizations", "true"])
        self.ceph_cmd(["osd", "pool", "application", "enable", pool, "rados", "--yes-i-really-mean-it"])
        p = self.ceph_cmd(["osd", "pool", "get", pool, "supports_omap"])
        if "true" not in p.stdout:
            raise RuntimeError(f"EC pool {pool} does not report supports_omap=true: {p.stdout}")

    def wait_pgs_active_clean(self, timeout=60.0):
        # `ceph pg stat` requires an active ceph-mgr; check `ceph status` first
        # so lightweight MON+OSD test clusters without a mgr do not block.
        st_json = json.loads(self.ceph_cmd(["status", "-f", "json"]).stdout)
        if not st_json.get("mgrmap", {}).get("available", False):
            time.sleep(2.0)
            return
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            p = self.ceph_cmd(["pg", "stat", "-f", "json"], timeout=15)
            st = json.loads(p.stdout)
            summary = st.get("pg_summary", st)
            num_pgs = int(summary.get("num_pgs", 0))
            by_state = summary.get("num_pg_by_state", [])
            clean = 0
            for entry in by_state:
                if entry.get("name") == "active+clean":
                    clean = int(entry.get("num", 0))
            if num_pgs > 0 and clean == num_pgs:
                return
            time.sleep(0.5)
        raise RuntimeError("Timed out waiting for all PGs to reach active+clean")

    def run_proto(self, pool, domain, timeout=900):
        cmd = [self.proto_bin, "--pool", pool, "--domain", domain, "--no-create-pool"]
        if self.conf:
            cmd += ["-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if p.returncode != 0:
            raise RuntimeError(
                f"ceph_test_rados_percolator failed ({p.returncode}) on {pool}:\n"
                f"stdout={p.stdout}\nstderr={p.stderr}"
            )
        print(p.stdout, end="")
        return json.loads(p.stdout.strip().splitlines()[-1])

    def bank_cmd(self, pool, domain, accounts, writers, readers, duration, hist, seedf):
        cmd = [
            self.bank_bin,
            "--pool", pool,
            "--domain", domain,
            "--no-create-pool",
            "--accounts", str(accounts),
            "--writers", str(writers),
            "--readers", str(readers),
            "--duration", str(duration),
            "--history", hist,
            "--seed-file", seedf,
        ]
        if self.conf:
            cmd += ["-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        return cmd

    def run_bank(self, pool, domain, accounts, writers, readers, duration, tag, timeout=240):
        hist = os.path.join(self.work_dir, f"bank_{tag}.jsonl")
        seedf = os.path.join(self.work_dir, f"bank_{tag}.seed")
        cmd = self.bank_cmd(pool, domain, accounts, writers, readers, duration, hist, seedf)
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if p.returncode != 0:
            raise RuntimeError(
                f"ceph_test_rados_percolator_bank failed ({p.returncode}) on {pool}:\n"
                f"stdout={p.stdout}\nstderr={p.stderr}"
            )
        print(p.stdout, end="")
        return json.loads(p.stdout.strip().splitlines()[-1])


def run_suite(args):
    h = PercolatorHarness(args)
    results = {}
    try:
        print(f"[Setup] Starting 2 ceph-tso daemons in domain={args.domain}...")
        h.start_tso("perc-tso-a", args.domain, lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250)
        h.start_tso("perc-tso-b", args.domain, lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250)
        st = h.wait_leader(args.domain)
        time.sleep(0.5)
        st = h.tso_status(args.domain)
        assert len(st["members"]) == 2, f"Expected 2 TSO members, got {st}"
        print(f"  TSO leader active={st['active_id']} epoch={st['epoch']} addr={st['active_addr']}")

        # The protocol suite's GC cases need a transaction age limit and GC
        # safety margin of a few seconds (defaults: 3600 s / 300 s), and a
        # short object removal horizon (a test-only override of 24 h). Set at
        # the global scope: the test client reads them too. A value in
        # ceph.conf takes precedence over this.
        h.ceph_cmd(["config", "set", "global", "osd_percolator_max_txn_age", str(args.max_txn_age)])
        h.ceph_cmd(["config", "set", "global", "osd_percolator_gc_safety_margin", str(args.gc_margin)])
        h.ceph_cmd(["config", "set", "global", "osd_percolator_debug_removal_horizon",
                    str(args.removal_horizon)])

        # Create replicated + 2+1 EC pools
        rep_pool = "perc_proto_rep"
        ec_pool = "perc_proto_ec21"
        bank_rep_pool = "perc_bank_rep"
        bank_ec_pool = "perc_bank_ec21"
        failover_pool = "perc_bank_failover"

        print("[Setup] Creating replicated and 2+1 EC (OMAP-enabled) pools...")
        h.create_replicated_pool(rep_pool, pg_num=16)
        h.create_ec21_pool(ec_pool, "perc_ec21_proto", pg_num=16)
        h.create_replicated_pool(bank_rep_pool, pg_num=16)
        h.create_ec21_pool(bank_ec_pool, "perc_ec21_bank", pg_num=16)
        h.create_replicated_pool(failover_pool, pg_num=16)
        h.wait_pgs_active_clean(timeout=90.0)

        # P1: Protocol & ABI suite on replicated pool
        print(f"[P1] Running {PROTO_CASES}-case protocol & ABI suite on replicated pool ({rep_pool})...")
        r1 = h.run_proto(rep_pool, args.domain)
        assert r1["status"] == "PASS" and r1["tests_passed"] == PROTO_CASES, r1
        results["P1_protocol_replicated"] = r1

        # P2: Protocol & ABI suite on 2+1 EC pool
        print(f"[P2] Running {PROTO_CASES}-case protocol & ABI suite on 2+1 EC pool ({ec_pool})...")
        r2 = h.run_proto(ec_pool, args.domain)
        assert r2["status"] == "PASS" and r2["tests_passed"] == PROTO_CASES, r2
        results["P2_protocol_ec21"] = r2

        # P3: Multi-PG bank workload on replicated pool
        print(f"[P3] Running {args.accounts}-account bank on replicated pool ({args.duration}s)...")
        r3 = h.run_bank(
            bank_rep_pool, args.domain,
            args.accounts, args.writers, args.readers, args.duration, "rep",
        )
        assert r3["status"] == "PASS"
        assert r3["conservation_violations"] == 0
        assert r3["ext_consistency_violations"] == 0
        results["P3_bank_replicated"] = r3

        # P4: Multi-PG bank workload on 2+1 EC pool
        print(f"[P4] Running {args.accounts}-account bank on 2+1 EC pool ({args.duration}s)...")
        r4 = h.run_bank(
            bank_ec_pool, args.domain,
            args.accounts, args.writers, args.readers, args.duration, "ec21",
        )
        assert r4["status"] == "PASS"
        assert r4["conservation_violations"] == 0
        assert r4["ext_consistency_violations"] == 0
        results["P4_bank_ec21"] = r4

        # P5: Hard SIGKILL of active ceph-tso leader mid-bank-workload
        print("[P5] Running bank workload across live active ceph-tso SIGKILL failover...")
        before = h.tso_status(args.domain)
        old_active = before["active_id"]
        old_epoch = before["epoch"]
        old_upper = before["upper_ts"]

        hist = os.path.join(h.work_dir, "bank_failover.jsonl")
        seedf = os.path.join(h.work_dir, "bank_failover.seed")
        failover_dur = max(12, args.duration)
        cmd = h.bank_cmd(
            failover_pool, args.domain,
            min(args.accounts, 128), args.writers, args.readers, failover_dur, hist, seedf,
        )
        bg = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        # Allow init + initial bank transfers before killing active TSO leader
        time.sleep(3.5)
        t_kill = time.monotonic()
        h.stop_tso(old_active, sig=signal.SIGKILL)
        after = h.wait_leader(
            args.domain, expected_not=old_active, min_epoch=old_epoch + 1, timeout=12.0,
        )
        failover_s = time.monotonic() - t_kill
        assert after["base_ts"] >= old_upper, (
            f"DISJOINT WINDOW VIOLATION! new base_ts={after['base_ts']} < old upper_ts={old_upper}"
        )
        out, err = bg.communicate(timeout=failover_dur + 60)
        if bg.returncode != 0:
            raise RuntimeError(f"P5 bank across TSO failover failed ({bg.returncode}):\nout={out}\nerr={err}")
        print(out, end="")
        r5 = json.loads(out.strip().splitlines()[-1])
        assert r5["status"] == "PASS"
        assert r5["conservation_violations"] == 0
        assert r5["ext_consistency_violations"] == 0
        results["P5_bank_tso_sigkill_failover"] = {
            "old_active": old_active,
            "new_active": after["active_id"],
            "old_epoch": old_epoch,
            "new_epoch": after["epoch"],
            "failover_s": round(failover_s, 3),
            "disjoint_window_ok": True,
            "bank": r5,
        }
        total_commits = r5["ok_1pc"] + r5["ok_async"] + r5["ok_2pc"]
        print(
            f"  PASS P5: TSO failover {old_active} -> {after['active_id']} in {failover_s:.2f}s "
            f"(disjoint window OK, commits={total_commits}, reads={r5['read_ok']}, "
            f"ext_violations=0)"
        )

        if args.json_out:
            with open(args.json_out, "w") as jf:
                json.dump(results, jf, indent=2)
        print("\nALL 5 PERCOLATOR LIVE SUITES PASSED (replicated + 2+1 EC + TSO failover)!")
        return 0
    finally:
        h.stop_all()


def main():
    ap = argparse.ArgumentParser(description="Live integration suite for librados-percolator")
    ap.add_argument("--ceph-bin", default="ceph")
    ap.add_argument("--tso-bin", default="ceph-tso")
    ap.add_argument("--proto-bin", default="ceph_test_rados_percolator")
    ap.add_argument("--bank-bin", default="ceph_test_rados_percolator_bank")
    ap.add_argument("-c", "--conf", default="")
    ap.add_argument("-k", "--keyring", default="")
    ap.add_argument("--domain", default="percolator-live")
    ap.add_argument("--accounts", type=int, default=256)
    ap.add_argument("--writers", type=int, default=8)
    ap.add_argument("--readers", type=int, default=4)
    ap.add_argument("--duration", type=int, default=15)
    ap.add_argument("--max-txn-age", type=int, default=10,
                    help="osd_percolator_max_txn_age to set (seconds)")
    ap.add_argument("--gc-margin", type=int, default=3,
                    help="osd_percolator_gc_safety_margin to set (seconds)")
    ap.add_argument("--removal-horizon", type=int, default=5,
                    help="osd_percolator_debug_removal_horizon to set (seconds; test only)")
    ap.add_argument("--json-out", default="")
    args = ap.parse_args()
    sys.exit(run_suite(args))


if __name__ == "__main__":
    main()
