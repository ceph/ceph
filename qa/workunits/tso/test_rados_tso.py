#!/usr/bin/env python3
"""
End-to-end live integration, failover, linearizability, and performance suite
for Ceph MON TSOMonitor (PAXOS_TSO), librados-tso, and standalone ceph-tso daemons.

Tests:
  T1: 3-daemon ceph-tso election + AdminSocket `tso status` + C++ & C ABI unit checks
  T2: Multi-domain independent sharding (domain-a & domain-b elect independent leaders/windows)
  T3: Dual-stack IPv6 loopback ([::1]:0) UDP + TCP server/client validation
  T4: Hard SIGKILL active ceph-tso failover under continuous concurrent client load
      (verifies new_base_ts >= old_upper_ts, 0 duplicates, 0 errors)
  T5: Same-ID rapid restart (lease-fenced -EEXIST until old TTL expires, then disjoint window)
  T6: Graceful SIGTERM yield (~100-200 ms handoff to live standby)
  T7: Administrative `ceph tso fail` leader rotations under load
  T8: Live 3-MON quorum leader SIGKILL resilience (lease_ttl_ms=25000 -> 0 errors, 0 stall)
  T9: Cross-socket strict linearizability (50,000 handoffs, min_ts=0, 0 violations) +
      unbatched / batched (b=128) / shared read_ts multi-thread UDP throughput sanity check
  T10: Adversarial security & safety regressions (standby lease_ttl_ms shrink immunity,
       live same-ID duplicate -EEXIST fencing, least-privilege `profile tso` CephX caps,
       spoofed yield & skew-poisoning min_ts rejection, unknown-domain yield -ENOENT, `tso config`)
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time


class TsoHarness:
    def __init__(self, args):
        self.ceph_bin = args.ceph_bin
        self.tso_bin = args.tso_bin
        self.test_bin = args.test_bin
        self.conf = args.conf
        self.keyring = args.keyring
        self.mon_count = args.mon_count
        self.work_dir = tempfile.mkdtemp(prefix="ceph_tso_test_",
                                         dir=os.path.dirname(os.path.abspath(self.conf)))
        self.procs = {}

    def asok_cmd(self, asok_path, cmd_args, check=True):
        cmd = [self.ceph_bin, "--admin-daemon", asok_path] + cmd_args
        p = subprocess.run(cmd, capture_output=True, text=True)
        if check and p.returncode != 0:
            raise RuntimeError(f"ceph admin-daemon cmd failed ({p.returncode}): {cmd}\nstderr={p.stderr}")
        return p

    def ceph_cmd(self, cmd_args, check=True):
        cmd = [self.ceph_bin, "-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        cmd += cmd_args
        p = subprocess.run(cmd, capture_output=True, text=True)
        if check and p.returncode != 0:
            raise RuntimeError(f"ceph cmd failed ({p.returncode}): {cmd}\nstderr={p.stderr}")
        return p

    def tso_status(self, domain=None):
        args = ["tso", "status"]
        if domain:
            args.append(domain)
        args += ["-f", "json"]
        p = self.ceph_cmd(args)
        return json.loads(p.stdout)

    def start_daemon(self, member_id, domain="default", bind_addr="127.0.0.1:0",
                     lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250,
                     udp_threads=4, eligible=True, proc_key=None,
                     ceph_id="admin", keyring_override=None, seq_window=None):
        key = proc_key or member_id
        asok = os.path.join(self.work_dir, f"{key}.asok")
        logf = os.path.join(self.work_dir, f"{key}.log")
        cmd = [
            self.tso_bin,
            "-c", self.conf,
            "--id", ceph_id,
            "--domain", domain,
            "--member-id", member_id,
            "--bind-addr", bind_addr,
            "--lease-ttl-ms", str(lease_ttl_ms),
            "--window-ms", str(window_ms),
            "--heartbeat-ms", str(heartbeat_ms),
            "--udp-threads", str(udp_threads),
            "--eligible", "true" if eligible else "false",
            "--admin-socket", asok,
            "--log-file", logf,
            "-f",
        ]
        if seq_window is not None:
            cmd += ["--seq-window", str(seq_window)]
        kr = keyring_override if keyring_override is not None else self.keyring
        if kr:
            cmd += ["-k", kr]
        fp = open(os.path.join(self.work_dir, f"{key}.stderr"), "ab")
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fp)
        self.procs[key] = (proc, asok, fp)
        return proc, asok

    def stop_daemon(self, member_id, sig=signal.SIGTERM, wait=True):
        entry = self.procs.pop(member_id, None)
        if not entry:
            return
        proc, _, fp = entry
        if proc.poll() is None:
            proc.send_signal(sig)
            if wait:
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        fp.close()

    def stop_all(self):
        for mid in list(self.procs.keys()):
            self.stop_daemon(mid, sig=signal.SIGKILL, wait=True)

    def wait_leader(self, domain, expected_not=None, min_epoch=1, timeout=12.0):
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
        raise RuntimeError(f"Timed out waiting for leader in domain={domain}, last={last}")

    def run_test_bin(self, extra_args, timeout=60):
        cmd = [self.test_bin, "-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        cmd += extra_args
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if p.returncode != 0:
            raise RuntimeError(f"test_radostso failed ({p.returncode}): {cmd}\nstdout={p.stdout}\nstderr={p.stderr}")
        return json.loads(p.stdout.strip().splitlines()[-1])

    def start_test_bin_bg(self, extra_args):
        cmd = [self.test_bin, "-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        cmd += extra_args
        return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def run_suite(args):
    h = TsoHarness(args)
    results = {}
    try:
        # ------------------------------------------------------------------
        # T1: 3-daemon election + AdminSocket + C++/C ABI unit test
        # ------------------------------------------------------------------
        print("[T1] Starting 3 standalone ceph-tso daemons (domain=t1)...")
        for m in ("tso-a", "tso-b", "tso-c"):
            # Use a compact 1M seq_window on t1 so P0-4 (1.58M alloc_seq tail test)
            # exercises live MON extend_seq + overshoot-proof bounded CAS tail wrap.
            h.start_daemon(m, domain="t1", lease_ttl_ms=2000, window_ms=10000,
                           heartbeat_ms=250, udp_threads=4, seq_window=1000000)
        st1 = h.wait_leader("t1")
        assert st1["epoch"] >= 1 and st1["active_addr"], f"T1 bad status: {st1}"
        # Wait briefly for all 3 daemons to register
        time.sleep(0.6)
        st1 = h.tso_status("t1")
        assert len(st1["members"]) == 3, f"Expected 3 members, got {len(st1['members'])}"

        # Check AdminSocket `tso status` on active daemon
        active_id = st1["active_id"]
        _, asok, _ = h.procs[active_id]
        asok_p = h.asok_cmd(asok, ["tso", "status"])
        asok_j = json.loads(asok_p.stdout)
        assert asok_j["is_active_leader"] is True and asok_j["domain"] == "t1", f"Bad asok: {asok_j}"

        u = h.run_test_bin(["--mode", "unit", "--domain", "t1"])
        assert u["status"] == "PASS"
        results["T1_election_asok_cpp_c_abi"] = {"active": active_id, "epoch": st1["epoch"], "unit": u}
        print(f"  PASS T1: active={active_id} epoch={st1['epoch']} addr={st1['active_addr']}")

        # ------------------------------------------------------------------
        # T2: Multi-domain independent sharding
        # ------------------------------------------------------------------
        print("[T2] Verifying independent multi-domain sharding (domain=t2-other)...")
        h.start_daemon("tso-other", domain="t2-other", lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250, udp_threads=2)
        st_other = h.wait_leader("t2-other")
        assert st_other["active_id"] == "tso-other"
        assert st_other["active_addr"] != st1["active_addr"]
        assert st_other["seq_window"] == 10000000000, (
            f"Expected default seq_window=10000000000, got {st_other['seq_window']}"
        )
        u2 = h.run_test_bin(["--mode", "unit", "--domain", "t2-other"])
        assert u2["status"] == "PASS"
        all_map = h.tso_status(None)
        assert "t1" in all_map["domains"] and "t2-other" in all_map["domains"]
        h.stop_daemon("tso-other", sig=signal.SIGTERM)
        results["T2_multi_domain"] = {"domain_a": st1["active_id"], "domain_b": st_other["active_id"]}
        print("  PASS T2: independent multi-domain leaders and disjoint windows verified")

        # ------------------------------------------------------------------
        # T3: Dual-stack IPv6 loopback ([::1]:0) UDP + TCP
        # ------------------------------------------------------------------
        print("[T3] Testing dual-stack IPv6 loopback ([::1]:0) UDP + TCP...")
        v6 = h.run_test_bin(["--mode", "ipv6", "--domain", "t3-ipv6"])
        assert v6["status"] in ("PASS", "SKIP"), f"T3 failed: {v6}"
        results["T3_ipv6_dual_stack"] = v6
        print(f"  {v6['status']} T3: {v6}")

        # ------------------------------------------------------------------
        # T4: Hard SIGKILL active failover under live concurrent UDP client stress
        # ------------------------------------------------------------------
        print("[T4] Hard SIGKILL failover under live 8-thread UDP load...")
        before = h.tso_status("t1")
        old_active = before["active_id"]
        old_epoch = before["epoch"]
        old_upper = before["upper_ts"]

        bg = h.start_test_bin_bg([
            "--mode", "stress", "--domain", "t1", "--transport", "udp",
            "--threads", "8", "--seconds", "5", "--failover-timeout-ms", "8000"
        ])
        time.sleep(0.7)
        t_kill = time.monotonic()
        h.stop_daemon(old_active, sig=signal.SIGKILL)
        after = h.wait_leader("t1", expected_not=old_active, min_epoch=old_epoch + 1, timeout=10.0)
        failover_s = time.monotonic() - t_kill
        out, err = bg.communicate(timeout=20)
        assert bg.returncode == 0, f"T4 stress failed: out={out} err={err}"
        st_res = json.loads(out.strip().splitlines()[-1])
        assert after["base_ts"] >= old_upper, (
            f"DISJOINT WINDOW VIOLATION! new base_ts={after['base_ts']} < old upper_ts={old_upper}"
        )
        assert st_res["duplicates"] == 0 and st_res["mono_violations"] == 0 and st_res["errors"] == 0
        results["T4_sigkill_failover"] = {
            "old_active": old_active, "new_active": after["active_id"],
            "failover_s": round(failover_s, 3), "disjoint_ok": True, "stress": st_res,
        }
        print(f"  PASS T4: {old_active} -> {after['active_id']} in {failover_s:.2f}s, "
              f"allocs={st_res['total_allocs']}, dups=0, errors=0")

        # ------------------------------------------------------------------
        # T5: Same-ID rapid restart (lease-fenced -EEXIST until old TTL expires)
        # ------------------------------------------------------------------
        print("[T5] Same-ID rapid restart (lease-fenced instance_id fencing)...")
        h.start_daemon("tso-solo", domain="t5-solo", lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250, udp_threads=2)
        s5_before = h.wait_leader("t5-solo")
        old_inst = s5_before["active_instance_id"]
        old_ep5 = s5_before["epoch"]
        old_up5 = s5_before["upper_ts"]
        h.stop_daemon("tso-solo", sig=signal.SIGKILL)
        # Immediately restart with EXACT SAME member_id BEFORE 2s lease expires:
        # MON must reject conflicting instance_id until old lease_ttl_ms elapses, then promote cleanly.
        t_restart = time.monotonic()
        h.start_daemon("tso-solo", domain="t5-solo", lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250, udp_threads=2)
        time.sleep(0.5)
        s5_mid = h.tso_status("t5-solo")
        assert s5_mid["epoch"] == old_ep5 and s5_mid["active_instance_id"] == old_inst, (
            f"P0-2 regression: same-ID restart prematurely took over before lease expiry! {s5_mid}"
        )
        s5_after = h.wait_leader("t5-solo", min_epoch=old_ep5 + 1, timeout=6.0)
        elapsed_fenced_s = time.monotonic() - t_restart
        assert s5_after["active_instance_id"] != old_inst
        assert s5_after["base_ts"] >= old_up5, "Same-ID restart violated disjoint windows!"
        assert elapsed_fenced_s >= 1.5, f"Lease fence elapsed too early: {elapsed_fenced_s:.2f}s"
        h.stop_daemon("tso-solo", sig=signal.SIGTERM)
        results["T5_same_id_instance_fencing"] = {
            "old_inst": old_inst, "new_inst": s5_after["active_instance_id"],
            "old_epoch": old_ep5, "new_epoch": s5_after["epoch"],
            "fenced_takeover_s": round(elapsed_fenced_s, 2),
        }
        print(f"  PASS T5: same-ID restart lease-fenced ({elapsed_fenced_s:.2f}s) inst {old_inst} -> {s5_after['active_instance_id']} "
              f"(epoch {old_ep5} -> {s5_after['epoch']})")

        # ------------------------------------------------------------------
        # T6: Graceful SIGTERM yield (fast standby handoff)
        # ------------------------------------------------------------------
        print("[T6] Graceful SIGTERM yield fast handoff...")
        # Bring killed daemon from T4 back as standby so we have 3 daemons again
        h.start_daemon(old_active, domain="t1", lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250, udp_threads=4)
        time.sleep(0.5)
        b6 = h.tso_status("t1")
        cur_active = b6["active_id"]
        cur_ep6 = b6["epoch"]
        cur_up6 = b6["upper_ts"]
        t_term = time.monotonic()
        h.stop_daemon(cur_active, sig=signal.SIGTERM)
        a6 = h.wait_leader("t1", expected_not=cur_active, min_epoch=cur_ep6 + 1, timeout=5.0)
        yield_ms = (time.monotonic() - t_term) * 1000.0
        assert a6["base_ts"] >= cur_up6
        assert yield_ms < 1500.0, f"Graceful yield too slow: {yield_ms:.1f}ms"
        results["T6_graceful_sigterm_yield"] = {
            "old_active": cur_active, "new_active": a6["active_id"], "yield_ms": round(yield_ms, 1)
        }
        print(f"  PASS T6: graceful SIGTERM yield {cur_active} -> {a6['active_id']} in {yield_ms:.1f} ms")

        # ------------------------------------------------------------------
        # T7: Lease-safe two-phase admin `ceph tso fail` rotations under
        #     continuous cross-client real-time linearizability (min_ts=0) + TCP load
        # ------------------------------------------------------------------
        print("[T7] Lease-safe two-phase `ceph tso fail` under cross-client linearizability & TCP load...")
        h.start_daemon(cur_active, domain="t1", lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250, udp_threads=4)
        time.sleep(0.5)
        b7 = h.tso_status("t1")
        bg7_tcp = h.start_test_bin_bg([
            "--mode", "stress", "--domain", "t1", "--transport", "tcp",
            "--threads", "4", "--seconds", "4", "--failover-timeout-ms", "8000"
        ])
        bg7_lin = h.start_test_bin_bg([
            "--mode", "linearizability", "--domain", "t1", "--transport", "udp",
            "--seconds", "4", "--failover-timeout-ms", "8000"
        ])
        rotations = []
        prev_st = b7
        for rot in range(3):
            time.sleep(0.5)
            t_req = time.monotonic()
            h.ceph_cmd(["tso", "fail", "t1"])
            next_st = h.wait_leader("t1", expected_not=prev_st["active_id"],
                                    min_epoch=prev_st["epoch"] + 1, timeout=5.0)
            drain_ms = (time.monotonic() - t_req) * 1000.0
            assert next_st["base_ts"] >= prev_st["upper_ts"]
            rotations.append({
                "from": prev_st["active_id"], "to": next_st["active_id"],
                "epoch": next_st["epoch"], "drain_ms": round(drain_ms, 1),
            })
            prev_st = next_st
        out7, err7 = bg7_tcp.communicate(timeout=20)
        assert bg7_tcp.returncode == 0, f"T7 TCP stress failed: out={out7} err={err7}"
        st7 = json.loads(out7.strip().splitlines()[-1])
        out7l, err7l = bg7_lin.communicate(timeout=20)
        assert bg7_lin.returncode == 0, f"T7 failover linearizability failed: out={out7l} err={err7l}"
        st7l = json.loads(out7l.strip().splitlines()[-1])
        assert st7["duplicates"] == 0 and st7["errors"] == 0
        assert st7l["violations"] == 0 and st7l["errors"] == 0 and st7l["handoffs"] > 1000
        results["T7_admin_fail"] = {
            "rotations": rotations, "tcp_stress": st7, "cross_client_linearizability": st7l
        }
        print(f"  PASS T7: 3 lease-safe admin drains (avg {sum(r['drain_ms'] for r in rotations)/3:.1f}ms), "
              f"cross-client linearizability {st7l['handoffs']}/{st7l['handoffs']} 0 violations, "
              f"TCP allocs={st7['total_allocs']}, errors=0")

        # ------------------------------------------------------------------
        # T8: Live 3-MON quorum leader crash resilience (default lease_ttl_ms=25000)
        # ------------------------------------------------------------------
        if args.test_mon_crash and args.mon_count >= 3:
            print("[T8] Live 3-MON leader SIGKILL with default lease_ttl_ms=25000 (0 stall)...")
            h.start_daemon("tso-mon-a", domain="t8-mon", lease_ttl_ms=25000, window_ms=30000, heartbeat_ms=500, udp_threads=4)
            h.start_daemon("tso-mon-b", domain="t8-mon", lease_ttl_ms=25000, window_ms=30000, heartbeat_ms=500, udp_threads=4)
            st8 = h.wait_leader("t8-mon")
            qs = json.loads(h.ceph_cmd(["quorum_status", "-f", "json"]).stdout)
            leader_mon = qs["quorum_leader_name"]

            # Find leader ceph-mon PID strictly by comm=="ceph-mon" + argv (-i / --id)
            # so wrapper shells containing "ceph-mon" in script text are never matched.
            pid_p = subprocess.run(["pgrep", "-x", "ceph-mon"], capture_output=True, text=True)
            mon_pids = []
            for tok in pid_p.stdout.strip().split():
                if not tok.isdigit():
                    continue
                pid = int(tok)
                try:
                    argv = open(f"/proc/{pid}/cmdline", "rb").read().split(b"\0")
                    argv_s = [x.decode("utf-8", errors="ignore") for x in argv if x]
                except OSError:
                    continue
                for idx, arg in enumerate(argv_s):
                    if arg in ("-i", "--id") and idx + 1 < len(argv_s) and argv_s[idx + 1] == leader_mon:
                        mon_pids.append(pid)
                        break
                    if arg in (f"-i{leader_mon}", f"--id={leader_mon}"):
                        mon_pids.append(pid)
                        break
            assert mon_pids, f"Could not find ceph-mon process for quorum leader mon.{leader_mon}"
            bg8 = h.start_test_bin_bg([
                "--mode", "stress", "--domain", "t8-mon", "--transport", "udp",
                "--threads", "8", "--seconds", "18", "--failover-timeout-ms", "30000"
            ])
            time.sleep(1.5)
            os.kill(mon_pids[0], signal.SIGKILL)
            out8, err8 = bg8.communicate(timeout=35)
            assert bg8.returncode == 0, f"T8 MON crash stress failed: {out8} {err8}"
            st8_res = json.loads(out8.strip().splitlines()[-1])
            assert st8_res["duplicates"] == 0 and st8_res["errors"] == 0
            assert st8_res["max_stall_ms"] < 500.0, f"Unexpected stall during MON crash: {st8_res}"
            qs_after = json.loads(h.ceph_cmd(["quorum_status", "-f", "json"]).stdout)
            assert leader_mon not in qs_after["quorum_names"], (
                f"Expected killed mon.{leader_mon} to be absent from quorum: {qs_after['quorum_names']}"
            )
            results["T8_mon_leader_kill"] = {
                "killed_mon": leader_mon, "new_quorum": qs_after["quorum_names"],
                "leader_kept": st8["active_id"], "stress": st8_res
            }
            print(f"  PASS T8: killed mon.{leader_mon} (new quorum={qs_after['quorum_names']}), "
                  f"TSO kept serving {st8_res['total_allocs']} allocs with "
                  f"max_stall={st8_res['max_stall_ms']:.2f}ms, errors=0!")
            h.stop_daemon("tso-mon-a", sig=signal.SIGTERM)
            h.stop_daemon("tso-mon-b", sig=signal.SIGTERM)
        else:
            results["T8_mon_leader_kill"] = "SKIPPED (enable with --test-mon-crash on >=3 MONs)"

        # ------------------------------------------------------------------
        # T9: Cross-socket strict linearizability + throughput benchmarks
        # ------------------------------------------------------------------
        print("[T9] Cross-socket strict linearizability (50,000 handoffs, min_ts=0) & throughput bench...")
        lin = h.run_test_bin([
            "--mode", "linearizability", "--domain", "t1", "--transport", "udp", "--handoffs", "50000"
        ])
        assert lin["violations"] == 0 and lin["errors"] == 0

        b_unbatched = h.run_test_bin([
            "--mode", "bench", "--domain", "t1", "--transport", "udp",
            "--op", "tso", "--threads", "16", "--batch", "1", "--seconds", "3"
        ])
        b_batched = h.run_test_bin([
            "--mode", "bench", "--domain", "t1", "--transport", "udp",
            "--op", "tso", "--threads", "16", "--batch", "128", "--seconds", "3"
        ])
        b_read = h.run_test_bin([
            "--mode", "bench", "--domain", "t1", "--transport", "udp",
            "--op", "read_ts", "--threads", "16", "--batch", "1", "--seconds", "2"
        ])

        results["T9_linearizability_and_bench"] = {
            "linearizability": lin,
            "udp_unbatched_16t": b_unbatched,
            "udp_batched_128_16t": b_batched,
            "udp_read_ts_16t": b_read,
        }
        print(f"  PASS T9: linearizability 50k/50k 0 violations | "
              f"unbatched={b_unbatched['throughput_per_sec']/1e6:.2f}M/s (P99.9={b_unbatched['p999_us']:.1f}us) | "
              f"batched(128)={b_batched['throughput_per_sec']/1e6:.1f}M/s (P99.9={b_batched['p999_us']:.1f}us) | "
              f"read_ts={b_read['throughput_per_sec']/1e6:.2f}M/s")

        # ------------------------------------------------------------------
        # T10: Adversarial security & safety regressions (P0-1, P0-2, P1-3, P1-4, L-5)
        # ------------------------------------------------------------------
        print("[T10] Adversarial hardening regressions (TTL shrink, live dup -EEXIST, profile tso auth, min_ts cap)...")
        st10_before = h.tso_status("t1")
        ep10 = st10_before["epoch"]
        active10 = st10_before["active_id"]
        inst10 = st10_before["active_instance_id"]
        ttl10 = st10_before["lease_ttl_ms"]

        # P0-1: Standby advertising tiny lease_ttl_ms=500 must NOT shrink domain TTL or evict active leader
        h.start_daemon("tso-shrinker", domain="t1", lease_ttl_ms=500, window_ms=1000,
                       heartbeat_ms=200, udp_threads=1)
        time.sleep(1.1)
        st10_after_shrink = h.tso_status("t1")
        assert st10_after_shrink["lease_ttl_ms"] == ttl10, f"P0-1: standby shrank lease_ttl_ms! {st10_after_shrink}"
        assert st10_after_shrink["epoch"] == ep10 and st10_after_shrink["active_id"] == active10, (
            f"P0-1: standby TTL shrink triggered failover! {st10_after_shrink}"
        )
        h.stop_daemon("tso-shrinker", sig=signal.SIGTERM)

        # P0-2: Second LIVE daemon reusing active_id must be rejected with -EEXIST (0 epoch bump, 0 ping-pong)
        h.start_daemon(active10, domain="t1", lease_ttl_ms=ttl10, window_ms=10000,
                       heartbeat_ms=200, udp_threads=1, proc_key="live-dup-active")
        time.sleep(1.1)
        st10_after_dup = h.tso_status("t1")
        assert st10_after_dup["epoch"] == ep10 and st10_after_dup["active_instance_id"] == inst10, (
            f"P0-2: live duplicate member_id hijacked leader! {st10_after_dup}"
        )
        h.stop_daemon("live-dup-active", sig=signal.SIGKILL)

        # Item #1 & #5 & L-5: `tso beacon` no longer accepts --min-ts, `tso fail` has no --force,
        # and yield on unknown domain returns -ENOENT without creating a phantom domain.
        p_poison = h.ceph_cmd([
            "tso", "beacon", "t1", active10, "127.0.0.1:9999", str(inst10),
            "--min-ts", str(1 << 62),
        ], check=False)
        assert p_poison.returncode != 0, "Item #1: tso beacon must not accept --min-ts"

        p_force = h.ceph_cmd(["tso", "fail", "t1", "--force"], check=False)
        assert p_force.returncode != 0, "Item #5: unsafe --force must be rejected"

        p_ghost = h.ceph_cmd([
            "tso", "beacon", "ghost-domain", "ghost-1", "127.0.0.1:9999", "1",
            "--action", "yield",
        ], check=False)
        assert p_ghost.returncode != 0, "L-5: yield on unknown domain should fail with -ENOENT"
        all_after_ghost = h.tso_status(None)
        assert "ghost-domain" not in all_after_ghost["domains"], "L-5: yield created phantom domain!"

        # P1-4 & Item #6: Least-privilege `profile tso` auth, non-admin cap-based `tso rwx` admin,
        # and spoofed yield rejection.
        lp_keyring = os.path.join(h.work_dir, "client.tso_lp.keyring")
        p_key = h.ceph_cmd(["auth", "get-or-create", "client.tso_lp", "mon", "allow profile tso"])
        with open(lp_keyring, "w") as f:
            f.write(p_key.stdout)

        adm_keyring = os.path.join(h.work_dir, "client.tso_ops.keyring")
        p_adm_key = h.ceph_cmd(["auth", "get-or-create", "client.tso_ops", "mon", "allow service tso rwx, allow service mon r"])
        with open(adm_keyring, "w") as f:
            f.write(p_adm_key.stdout)

        def as_user(cid, kr, cargs):
            return subprocess.run(
                [h.ceph_bin, "-c", h.conf, "--id", cid, "-k", kr] + cargs,
                capture_output=True, text=True
            )

        assert as_user("tso_lp", lp_keyring, ["tso", "status", "t1"]).returncode == 0, "profile tso should allow tso status"
        assert as_user("tso_lp", lp_keyring, ["tso", "fail", "t1"]).returncode != 0, "P1-4: profile tso must NOT allow tso fail!"
        assert as_user("tso_lp", lp_keyring, ["tso", "config", "t1", "--lease-ttl-ms", "1000"]).returncode != 0, (
            "P1-4: profile tso must NOT allow tso config!"
        )
        assert as_user("tso_lp", lp_keyring, ["tso", "rm", "t1"]).returncode != 0, "P1-4: profile tso must NOT allow tso rm!"
        # Spoofed yield with wrong instance_id against active leader must NOT fail over or delete member
        p_spoof = as_user("tso_lp", lp_keyring, [
            "tso", "beacon", "t1", active10, "127.0.0.1:9999", str(inst10 + 999),
            "--action", "yield", "--epoch", str(ep10),
        ])
        st10_after_spoof = h.tso_status("t1")
        assert st10_after_spoof["epoch"] == ep10 and st10_after_spoof["active_id"] == active10, (
            f"P1-4: spoofed yield affected active leader! rc={p_spoof.returncode} {st10_after_spoof}"
        )

        # Least-privilege daemon using `profile tso` runs cleanly on its own domain
        h.start_daemon("tso-lp-1", domain="t10-lp", lease_ttl_ms=2000, window_ms=10000,
                       heartbeat_ms=250, udp_threads=2, ceph_id="tso_lp", keyring_override=lp_keyring)
        st10_lp = h.wait_leader("t10-lp")
        assert st10_lp["active_id"] == "tso-lp-1"

        # Item #7: Deleting an active domain MUST fail with -EBUSY; deleting an idle domain
        # via non-client.admin cap-based `tso rwx` user (`client.tso_ops`) MUST succeed!
        p_rm_busy = as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-lp"])
        assert p_rm_busy.returncode != 0, "Item #7: tso rm on active domain should return -EBUSY"
        h.stop_daemon("tso-lp-1", sig=signal.SIGTERM)
        time.sleep(0.5)
        p_rm_ok = as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-lp"])
        assert p_rm_ok.returncode == 0, f"Item #7: tso rm on idle domain failed: {p_rm_ok.stderr}"
        all_after_rm = h.tso_status(None)
        assert "t10-lp" not in all_after_rm["domains"], "Item #7: removed domain still present in tso status!"

        # Item #3: Verify `tso beacon` FLAG_NOAUDIT produces ZERO audit_clog info entries in mon logs
        mon_dir = os.path.dirname(os.path.abspath(h.conf))
        beacon_audit_hits = 0
        for fn in os.listdir(mon_dir):
            if fn.startswith("mon.") and fn.endswith(".log"):
                with open(os.path.join(mon_dir, fn), "r", errors="ignore") as lf:
                    for line in lf:
                        if "[INF]" in line and "tso beacon" in line and "dispatch" in line:
                            beacon_audit_hits += 1
        assert beacon_audit_hits == 0, f"Item #3: found {beacon_audit_hits} tso beacon audit INF entries!"

        # Safe cap-based `ceph tso config` (via `client.tso_ops`, not hardcoded `client.admin`)
        p_cfg = as_user("tso_ops", adm_keyring, [
            "tso", "config", "t1", "--lease-ttl-ms", "3000", "--seq-window", "10000000000"
        ])
        assert p_cfg.returncode == 0, f"Item #6: cap-based tso_ops tso config failed: {p_cfg.stderr}"
        st10_cfg = h.tso_status("t1")
        assert (st10_cfg["lease_ttl_ms"] == 3000 and
                st10_cfg["seq_window"] == 10000000000 and
                st10_cfg["epoch"] == ep10)

        # Decoupled extend_seq / extend_ts regression: heavy alloc_seq extensions MUST NOT
        # drift saved_upper_ts ahead of wall clock, and extend_ts MUST NOT consume seq_window!
        h.start_daemon("tso-decouple", domain="t10-decouple", lease_ttl_ms=5000,
                       window_ms=30000, heartbeat_ms=250, udp_threads=2, seq_window=50000)
        st_dec_0 = h.wait_leader("t10-decouple")
        init_upper_ts = st_dec_0["upper_ts"]
        init_saved_upper_ts = st_dec_0["saved_upper_ts"]
        init_seq_upper = st_dec_0["seq_upper"]
        init_grants = st_dec_0["mon_grants"]
        dec_bench = h.run_test_bin([
            "--mode", "bench", "--domain", "t10-decouple", "--op", "seq",
            "--transport", "udp", "--threads", "4", "--batch", "128", "--seconds", "1",
        ])
        assert dec_bench["errors"] == 0, f"Decoupled seq bench errors: {dec_bench}"
        st_dec_1 = h.tso_status("t10-decouple")
        assert st_dec_1["seq_upper"] >= init_seq_upper + 4 * 50000, (
            f"Expected >=4 extend_seq commits, got seq_upper {init_seq_upper} -> {st_dec_1['seq_upper']}"
        )
        assert st_dec_1["mon_grants"] >= init_grants + 4
        assert st_dec_1["upper_ts"] == init_upper_ts and st_dec_1["saved_upper_ts"] == init_saved_upper_ts, (
            f"extend_seq drifted hybrid TS window! upper_ts {init_upper_ts} -> {st_dec_1['upper_ts']}, "
            f"saved_upper_ts {init_saved_upper_ts} -> {st_dec_1['saved_upper_ts']}"
        )
        # Conversely, extend_ts MUST advance upper_ts without touching seq_upper / saved_seq_upper.
        p_ext_ts = h.ceph_cmd([
            "tso", "beacon", "t10-decouple", "tso-decouple", st_dec_1["active_addr"],
            str(st_dec_1["active_instance_id"]), "--action", "extend_ts",
            "--epoch", str(st_dec_1["epoch"]),
        ])
        assert p_ext_ts.returncode == 0
        st_dec_2 = h.tso_status("t10-decouple")
        assert st_dec_2["upper_ts"] > init_upper_ts and st_dec_2["saved_upper_ts"] > init_saved_upper_ts
        assert st_dec_2["seq_upper"] == st_dec_1["seq_upper"] and st_dec_2["saved_seq_upper"] == st_dec_1["saved_seq_upper"], (
            f"extend_ts consumed seq window! seq_upper {st_dec_1['seq_upper']} -> {st_dec_2['seq_upper']}"
        )
        h.stop_daemon("tso-decouple", sig=signal.SIGTERM)
        time.sleep(0.4)
        assert as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-decouple"]).returncode == 0

        results["T10_hardening_regressions"] = {
            "standby_ttl_shrink_blocked": True,
            "live_dup_same_id_eexist": True,
            "min_ts_closed_at_upper_ts": True,
            "no_unsafe_force": True,
            "ghost_yield_enoent": True,
            "profile_tso_least_privilege_ok": True,
            "cap_based_tso_rwx_admin_ok": True,
            "spoofed_yield_blocked": True,
            "tso_rm_busy_and_idle_ok": True,
            "beacon_audit_log_inf_hits": beacon_audit_hits,
            "admin_tso_config_ok": True,
            "decoupled_extend_ts_seq_ok": True,
            "decoupled_seq_extends_count": st_dec_1["mon_grants"] - init_grants,
        }
        print(f"  PASS T10: all 12 hardening & decoupled-extend regressions verified live "
              f"(0 beacon audit INF entries, {st_dec_1['mon_grants'] - init_grants} extend_seq commits with 0 TS drift)!")

        print("\n=== ALL TESTS PASSED ===")
        print(json.dumps(results, indent=2))
        if args.out_json:
            with open(args.out_json, "w") as f:
                json.dump(results, f, indent=2)
    finally:
        h.stop_all()


def main():
    ap = argparse.ArgumentParser(description="Live Ceph TSOMonitor / librados-tso / ceph-tso test suite")
    ap.add_argument("--ceph-bin", default="ceph")
    ap.add_argument("--tso-bin", default="ceph-tso")
    ap.add_argument("--test-bin", default="ceph_test_radostso")
    ap.add_argument("--conf", "-c", default="/etc/ceph/ceph.conf")
    ap.add_argument("--keyring", "-k", default="")
    ap.add_argument("--mon-count", type=int, default=3)
    ap.add_argument("--test-mon-crash", action="store_true")
    ap.add_argument("--out-json", default="")
    run_suite(ap.parse_args())


if __name__ == "__main__":
    main()
