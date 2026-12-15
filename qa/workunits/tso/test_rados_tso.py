#!/usr/bin/env python3
"""
End-to-end live integration, failover, linearizability, and performance suite
for Ceph MON TSOMonitor (PAXOS_TSO), librados-tso, and standalone ceph-tso daemons.

Tests:
  T0a: MON leader cut off from its peons (SIGSTOP) stops renewing ceph-tso leases within mon_lease
  T0b: MON leader + active daemon stopped: the new MON leader waits mon_lease + TTL before it
       promotes a standby and refuses `tso fail` meanwhile; the old pair does not serve again
       when it wakes up
  T0c: TSO health checks unchanged across a MON leader change, its takeover grace, the
       failover the new leader completes, and the old leader's return
       (T0a/T0b/T0c need --test-mon-crash and >= 3 MONs, and run first: T0a/T0b need a
       Paxos that nothing else is proposing to)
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
  T11: MON health checks: TSO_INSUFFICIENT_STANDBY raised for a lone member, cleared when a
       standby joins, silenced / re-raised by mon_tso_standby_count_wanted; TSO_DOWN raised
       when the last member dies and cleared when one returns; no change during a SIGKILL or
       `tso fail` failover with a standby left; nothing for a domain no member ever joined;
       `tso rm` clears; the TSO map is not committed in steady state
  T12: ceph-tso perf counters ("tso" in `perf dump`): all present, active/standby gauges,
       service map registration (tso.<instance id>, metadata id/entity/member_id/domain),
       allocation / packet / extension / beacon counters move under load, a `tso fail`
       under load shows refused requests on the drained member and the transitions
  T13: refused monitor beacons: a key with only `mon 'allow r'` (EACCES) and a live
       duplicate member (EEXIST) are logged once (and the recovery once), shown in the
       admin socket's `tso status` (beacon_state, last_beacon_error) and counted
  T14: all monitors stopped (SIGSTOP) for longer than the lease TTL: `tso status` shows
       beacon_state "waiting", logged once; "ok" and serving again after they resume
  T15: authenticated wire protocol (version 2): UDP and TCP allocation in version 2 with
       counters on both sides; a rogue responder on the daemon's own UDP port, replayed,
       tampered (every field, every bit), cross-wired and forged-redirect replies, requests
       under another client's key or a made-up id (ceph_test_radostso --mode auth); a domain
       without authentication in version 1 and switching modes under load; a client of such a
       domain behind a responder that forges version 1 replies and hides every refusal stops
       accepting them within its re-read interval after the switch to required; two key rotations
       under load (--mode auth-rotate); no key material in `tso status`, the map dump, the
       daemons' admin sockets and perf counters, or the daemon and monitor logs at debug 20;
       a `mon 'allow r'` key gets its own client key but no beacon reply; keys kept across a
       monitor restart (and leader change with 3 monitors), new for a re-created domain
"""

import argparse
import json
import os
import signal
import socket
import struct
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
        self.killed_mons = {}  # name -> argv of monitors a test killed and did not restart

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
                     ceph_id="admin", keyring_override=None, seq_window=None, extra_args=None):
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
        if extra_args:
            cmd += list(extra_args)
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

    def tso_health(self, timeout=None):
        """The TSO_* health checks, by domain: {domain: {code: severity}}.

        Every detail line of a TSO check starts with "tso domain <name> ".
        With a timeout, None when the monitors did not answer in time.
        """
        cmd = [self.ceph_bin, "-c", self.conf]
        if self.keyring:
            cmd += ["-k", self.keyring]
        if timeout:
            cmd += ["--connect-timeout", str(timeout)]
        cmd += ["health", "detail", "-f", "json"]
        try:
            p = subprocess.run(cmd, capture_output=True, text=True,
                               timeout=(timeout + 5) if timeout else None)
        except subprocess.TimeoutExpired:
            return None
        if p.returncode != 0:
            if timeout:
                return None
            raise RuntimeError(f"ceph health detail failed: {p.stderr}")
        by_domain = {}
        for code, check in json.loads(p.stdout).get("checks", {}).items():
            if not code.startswith("TSO_"):
                continue
            for d in check.get("detail", []):
                words = d["message"].split()
                assert words[:2] == ["tso", "domain"], f"unexpected {code} detail: {d}"
                by_domain.setdefault(words[2], {})[code] = check["severity"]
        return by_domain

    def wait_health(self, domain, codes, timeout=20.0):
        """Wait until the TSO checks that name `domain` are exactly `codes`."""
        deadline = time.monotonic() + timeout
        while True:
            got = self.tso_health().get(domain, {})
            if set(got) == set(codes):
                return got
            if time.monotonic() > deadline:
                raise AssertionError(f"TSO health of {domain}: expected {sorted(codes)}, got {got}")
            time.sleep(0.25)


def asok_request(path, prefix, timeout=2.0):
    """One admin-socket request without the ceph CLI: cheap enough to poll every few ms."""
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect(path)
        s.sendall(json.dumps({"prefix": prefix}).encode() + b"\0")

        def read(n):
            buf = b""
            while len(buf) < n:
                chunk = s.recv(n - len(buf))
                if not chunk:
                    raise OSError(f"short admin socket reply from {path}")
                buf += chunk
            return buf

        return json.loads(read(struct.unpack(">I", read(4))[0]))
    finally:
        s.close()


def find_mon_pid(name):
    """PID of the local ceph-mon with the given id.

    Matches strictly by comm == "ceph-mon" + argv (-i / --id), so wrapper
    shells containing "ceph-mon" in script text are never matched.
    """
    pid_p = subprocess.run(["pgrep", "-x", "ceph-mon"], capture_output=True, text=True)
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
            if arg in ("-i", "--id") and idx + 1 < len(argv_s) and argv_s[idx + 1] == name:
                return pid
            if arg in (f"-i{name}", f"--id={name}"):
                return pid
    raise AssertionError(f"Could not find the ceph-mon process of mon.{name}")


def run_mon_split_tests(h, results):
    """T0a / T0b: a MON leader that has lost its quorum and the leader elected
    in its place must never both stand behind an active ceph-tso daemon.

    A Paxos leader renews its own read lease, so after losing its peons it
    goes on believing that it leads until a lease_ack or accept timeout fires
    (10 s and more). A keepalive it answers in that state extends a daemon's
    lease by one TTL. Both tests stop processes with SIGSTOP: to everybody
    else that looks like a network split, and the stopped side wakes up later
    with its old beliefs intact.
    """
    ttl_ms = 2000
    ttl_s = ttl_ms / 1000.0
    mon_lease = float(h.ceph_cmd(["config", "get", "mon", "mon_lease"]).stdout.strip())

    def quorum(timeout=10):
        cmd = [h.ceph_bin, "-c", h.conf, "--connect-timeout", str(timeout)]
        if h.keyring:
            cmd += ["-k", h.keyring]
        cmd += ["quorum_status", "-f", "json"]
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 5)
        except subprocess.TimeoutExpired:
            return None
        return json.loads(p.stdout) if p.returncode == 0 else None

    def wait_full_quorum(timeout=120):
        deadline = time.monotonic() + timeout
        qs = None
        while time.monotonic() < deadline:
            qs = quorum()
            if qs and len(qs["quorum_names"]) == h.mon_count:
                return qs
            time.sleep(1.0)
        raise RuntimeError(f"monitors did not form a quorum of {h.mon_count} again: {qs}")

    qs = wait_full_quorum()
    mon_pid = {m: find_mon_pid(m) for m in qs["quorum_names"]}
    mon_asok = {
        m: json.loads(h.ceph_cmd(["tell", f"mon.{m}", "config", "get", "admin_socket"]).stdout)["admin_socket"]
        for m in qs["quorum_names"]
    }
    mon_addr = {
        m["name"]: "[" + ",".join(f"{a['type']}:{a['addr']}" for a in m["public_addrs"]["addrvec"]) + "]"
        for m in qs["monmap"]["mons"]
    }

    def paxos_counter(mon_name, key):
        return asok_request(mon_asok[mon_name], "perf dump")["paxos"][key]

    # ------------------------------------------------------------------
    # T0a: every peon stops. The leader may answer keepalives on its own word
    # only while its whole quorum has answered it within mon_lease; after that
    # it sends them through Paxos, where they wait. So no keepalive sent later
    # than mon_lease after the last commit is answered, and every lease has run
    # out one safe TTL after that. Without the rule the leader answers for as
    # long as its own Paxos lease is valid, and it renews that by itself.
    #
    # Three things can make a run prove nothing; the test avoids or checks each:
    #   * A daemon talks to whichever monitor its MonClient picked. One that
    #     talks to a peon loses its lease within one TTL whatever the leader
    #     does, so several daemons run and at least one must have been
    #     renewed by the cut-off leader.
    #   * A proposal that the leader starts after the split can never commit,
    #     and a stuck proposal ends the leader's lease renewals: the leader
    #     then goes quiet by accident. (An audit-log entry per keepalive used
    #     to have exactly that effect.) So the split follows immediately on a
    #     commit, which fixes the times of the leader's next renewals, and the
    #     leader must not have started a proposal by the time the rule makes
    #     it start one, mon_lease after that commit.
    #   * The leader itself proposes when it declares a daemon dead. The
    #     daemons' TTL is therefore longer than the split lasts.
    # ------------------------------------------------------------------
    print("[T0a] MON leader cut off from its peons must stop renewing ceph-tso leases...")
    n_iso = 6
    iso_ttl_ms = 12000
    iso_ttl_s = iso_ttl_ms / 1000.0
    # what a daemon allows itself of its TTL (TsoServer: ttl - max(200 ms, ttl / 5))
    iso_safe_s = iso_ttl_s - max(0.2, iso_ttl_s / 5)
    bound_s = mon_lease + iso_safe_s + 1.2
    renewed = 0
    quiet = False
    lapsed = {}
    for attempt in range(1, 5):
        qs = wait_full_quorum()
        leader = qs["quorum_leader_name"]
        peons = [m for m in qs["quorum_names"] if m != leader]
        asoks = {}

        def start_iso(i):
            _, asoks[i] = h.start_daemon(f"iso-{attempt}-{i}", domain=f"t0a{attempt}-{i}",
                                         lease_ttl_ms=iso_ttl_ms, window_ms=120000,
                                         heartbeat_ms=250, udp_threads=1)

        for i in range(n_iso - 1):
            start_iso(i)
        for i in range(n_iso - 1):
            h.wait_leader(f"t0a{attempt}-{i}")
        deadline = time.monotonic() + 10
        while not all(asok_request(a, "tso status")["is_active_leader"] for a in asoks.values()):
            assert time.monotonic() < deadline, "T0a: daemons did not start serving"
            time.sleep(0.1)
        # Every ceph command above left an audit entry, which the LogMonitor
        # commits about a second later: let those pass.
        time.sleep(3.0)

        # The last commit before the split, started without a ceph command:
        # the first beacon of one more daemon creates its domain.
        commits = paxos_counter(leader, "commit")
        start_iso(n_iso - 1)
        deadline = time.monotonic() + 10
        synced = None
        while True:
            now = time.monotonic()
            assert now < deadline, "T0a: the last daemon did not register"
            cur = paxos_counter(leader, "commit")
            if cur != commits:
                commits, synced = cur, now
            elif (synced is not None and now - synced >= 0.3 and
                  asok_request(asoks[n_iso - 1], "tso status")["is_active_leader"]):
                break
            time.sleep(0.02)
        begins = paxos_counter(leader, "begin")

        lapsed = {}
        quiet = None
        for m in peons:
            os.kill(mon_pid[m], signal.SIGSTOP)
        t0 = time.monotonic()
        try:
            while len(lapsed) < n_iso and time.monotonic() - synced < bound_s + 3.0:
                for i, a in asoks.items():
                    if i not in lapsed and not asok_request(a, "tso status")["is_active_leader"]:
                        lapsed[i] = time.monotonic()
                if quiet is None and time.monotonic() - synced >= mon_lease - 0.2:
                    quiet = paxos_counter(leader, "begin") == begins
                time.sleep(0.05)
        finally:
            for m in peons:
                os.kill(mon_pid[m], signal.SIGCONT)
        ends = sorted(round(v - synced, 2) for v in lapsed.values())
        assert len(lapsed) == n_iso and max(lapsed.values()) - synced <= bound_s, (
            f"T0a: mon.{leader} went on renewing leases after it lost its peons {t0 - synced:.2f}s after "
            f"its last commit: {n_iso - len(lapsed)} of {n_iso} leases were still valid "
            f"{bound_s + 3.0:.1f}s after that commit and the others ended {ends}s after it; "
            f"bound: mon_lease + safe ttl + 1.2 = {bound_s:.1f}s")
        renewed = sum(1 for v in lapsed.values() if v - t0 > iso_safe_s + 0.5)
        wait_full_quorum()
        for i in range(n_iso):
            h.stop_daemon(f"iso-{attempt}-{i}", sig=signal.SIGTERM)
        if renewed and quiet:
            break
        why = (f"no daemon happened to talk to mon.{leader}" if not renewed
               else f"mon.{leader} started a proposal of its own after the split")
        print(f"  (attempt {attempt} proves nothing: {why}; trying again)")
    assert renewed and quiet, (
        f"T0a: no conclusive run in 4 attempts (daemons renewed by the cut-off leader: {renewed}, "
        f"leader started no proposal of its own: {quiet})")
    results["T0a_mon_leader_isolation"] = {
        "renewed_by_cut_off_leader": renewed, "lease_end_after_commit_s": ends,
        "split_after_commit_s": round(t0 - synced, 2), "bound_after_commit_s": round(bound_s, 1),
    }
    print(f"  PASS T0a: mon.{leader} without peons renewed {renewed} of {n_iso} leases after the split and "
          f"proposed nothing of its own; the last lease ended {max(lapsed.values()) - synced:.2f}s "
          f"after the last commit (bound {bound_s:.1f}s = mon_lease + safe ttl + 1.2)")

    # ------------------------------------------------------------------
    # T0b: the leader and the active daemon stop at t0 and the other monitors
    # elect a new leader. The old leader may still be renewing the daemon's
    # lease for all the new one knows, for up to mon_lease after the election
    # (see T0a), so the standby must not be promoted before the election
    # + mon_lease + TTL. For the same reason it must refuse `tso fail` at
    # first: a drained daemon gives up its lease early and stays alive, and
    # the old leader, which knows nothing of the drain, would hand it back.
    # Then both wake up, still believing they lead: until that monitor has
    # learnt of the election it must not confirm the lease.
    # ------------------------------------------------------------------
    print("[T0b] a new MON leader must wait out the leases its predecessor may still be renewing...")
    qs = wait_full_quorum()
    leader = qs["quorum_leader_name"]
    others = [m for m in qs["quorum_names"] if m != leader]
    act_proc, act_asok = h.start_daemon("tko-a", domain="t0b", lease_ttl_ms=ttl_ms, window_ms=120000,
                                        heartbeat_ms=250, udp_threads=1)
    st = h.wait_leader("t0b")
    assert st["active_id"] == "tko-a", f"T0b: unexpected active member: {st}"
    sb_asoks = []
    for i in range(3):
        # Three standbys: one that talks to the stopped monitor is of no use
        # until its MonClient gives up on it.
        _, a = h.start_daemon(f"tko-s{i}", domain="t0b", lease_ttl_ms=ttl_ms, window_ms=120000,
                              heartbeat_ms=250, udp_threads=1)
        sb_asoks.append(a)
    deadline = time.monotonic() + 10
    while len(h.tso_status("t0b")["members"]) < 4:
        assert time.monotonic() < deadline, "T0b: standbys did not register"
        time.sleep(0.2)
    epoch0 = int(h.tso_status("t0b")["epoch"])
    time.sleep(1.0)

    won = promoted = new_leader = None
    fail_proc = fail_took = None
    os.kill(mon_pid[leader], signal.SIGSTOP)
    act_proc.send_signal(signal.SIGSTOP)
    t0 = time.monotonic()
    try:
        while promoted is None and time.monotonic() - t0 < 90:
            if won is None:
                for m in others:
                    asked = time.monotonic()
                    try:
                        if asok_request(mon_asok[m], "mon_status")["state"] == "leader":
                            won, new_leader = asked - t0, m
                    except OSError:
                        pass
                if won is not None:
                    cmd = [h.ceph_bin, "-c", h.conf, "-m", mon_addr[new_leader], "--connect-timeout", "20"]
                    if h.keyring:
                        cmd += ["-k", h.keyring]
                    fail_proc = subprocess.Popen(cmd + ["tso", "fail", "t0b"], stdout=subprocess.PIPE,
                                                 stderr=subprocess.PIPE, text=True)
            elif fail_took is None and fail_proc.poll() is not None:
                fail_took = time.monotonic() - t0 - won
            for a in sb_asoks:
                if asok_request(a, "tso status")["is_active_leader"]:
                    promoted = time.monotonic() - t0
                    break
            time.sleep(0.05)
    finally:
        os.kill(mon_pid[leader], signal.SIGCONT)
        act_proc.send_signal(signal.SIGCONT)
    assert promoted is not None, "T0b: no standby was promoted within 90s"
    assert won is not None, "T0b: a standby was promoted although no monitor reported winning an election"
    _, fail_err = fail_proc.communicate(timeout=60)
    if fail_proc.returncode == 0:
        # Accepted. That is only right if the command got through late.
        assert fail_took is None or fail_took > mon_lease - 1.0, (
            f"T0b: mon.{new_leader} accepted `tso fail` {fail_took:.2f}s after it was elected; for "
            f"mon_lease={mon_lease}s the stopped mon.{leader} may hand the drained daemon its lease back")
        fail_note = "`tso fail` got through too late to be refused"
    else:
        assert "EAGAIN" in fail_err, f"T0b: unexpected `tso fail` error: {fail_err}"
        fail_note = "refused `tso fail` meanwhile (EAGAIN)"
    assert promoted - won >= mon_lease + ttl_s - 1.0, (
        f"T0b: mon.{new_leader} promoted a standby {promoted - won:.2f}s after it was elected, but for "
        f"mon_lease={mon_lease}s after that the stopped mon.{leader} may renew the old active's lease, "
        f"which then lasts lease_ttl={ttl_s}s more")
    woke = time.monotonic()
    while time.monotonic() - woke < 15.0:
        st = asok_request(act_asok, "tso status")
        assert not st["is_active_leader"], (
            f"T0b: tko-a serves again after waking up although a standby has been promoted: {st}")
        time.sleep(0.05)
    wait_full_quorum()
    st = h.tso_status("t0b")
    assert st["active_id"] != "tko-a" and int(st["epoch"]) > epoch0, f"T0b: bad state after takeover: {st}"
    for mid in ["tko-a"] + [f"tko-s{i}" for i in range(3)]:
        h.stop_daemon(mid, sig=signal.SIGTERM)
    results["T0b_mon_takeover_grace"] = {
        "stopped_mon": leader, "new_leader": new_leader, "elected_s": round(won, 2),
        "promoted_s": round(promoted, 2), "min_gap_s": mon_lease + ttl_s, "tso_fail": fail_note,
    }
    print(f"  PASS T0b: mon.{new_leader} was elected {won:.2f}s after mon.{leader} and tko-a stopped, "
          f"{fail_note}, and promoted {st['active_id']} {promoted - won:.2f}s after its election "
          f"(mon_lease + ttl = {mon_lease + ttl_s}s); tko-a did not serve again after waking up")

    # ------------------------------------------------------------------
    # T0c: health across monitor leader changes. The leader's knowledge of
    # who is alive is RAM that a new leader starts without (and, for the
    # takeover grace, fills in as "everybody is alive"); the health checks
    # are in Paxos. So neither the election, nor the grace, nor a failover
    # the new leader completes may change them, and a check that was raised
    # stays raised. Domain t0c has an active member and two standbys, whose
    # active is killed together with the leader monitor; t0c-down has lost
    # its only member before.
    # ------------------------------------------------------------------
    print("[T0c] TSO health across monitor leader changes (takeover grace, failover, old leader back)...")
    # A TTL long enough for a daemon whose MonClient talked to the stopped
    # monitor to find another one: the leader drops a standby it has not heard
    # from for 3 TTLs, counted from its election (and that would be a true
    # change of the map, which the health checks follow).
    ttl0c = dict(lease_ttl_ms=10000, window_ms=120000, heartbeat_ms=250, udp_threads=1)
    for d in ("t0c", "t0c-down"):
        h.ceph_cmd(["tso", "rm", d, "--purge"], check=False)
    h.start_daemon("c-d", domain="t0c-down", **ttl0c)
    h.wait_leader("t0c-down")
    h.stop_daemon("c-d", sig=signal.SIGKILL)
    h.start_daemon("c-a", domain="t0c", **ttl0c)
    h.wait_leader("t0c")
    for m in ("c-b", "c-c"):
        h.start_daemon(m, domain="t0c", **ttl0c)
    deadline = time.monotonic() + 10
    while len(h.tso_status("t0c")["members"]) < 3:
        assert time.monotonic() < deadline, "T0c: standbys did not register"
        time.sleep(0.2)
    h.wait_health("t0c-down", {"TSO_DOWN"}, timeout=30.0)
    h.wait_health("t0c", set())
    epoch0 = int(h.tso_status("t0c")["epoch"])

    def ours(health):
        return {d: health.get(d, {}) for d in ("t0c", "t0c-down")}

    expected = {"t0c": {}, "t0c-down": {"TSO_DOWN": "HEALTH_ERR"}}
    qs = wait_full_quorum()
    leader = qs["quorum_leader_name"]
    others = [m for m in qs["quorum_names"] if m != leader]
    polls = []  # (seconds after t0, mon that answered was not the stopped one, health)
    wrong = []
    promoted = None
    os.kill(mon_pid[leader], signal.SIGSTOP)
    h.stop_daemon("c-a", sig=signal.SIGKILL)
    t0 = time.monotonic()
    try:
        # Until a standby has been promoted (after the election, the grace and
        # the TTL) and some seconds more.
        while time.monotonic() - t0 < 90 and (promoted is None or time.monotonic() - t0 < promoted + 5):
            got = h.tso_health(timeout=10)
            if got is not None:
                polls.append(round(time.monotonic() - t0, 1))
                if ours(got) != expected:
                    wrong.append((round(time.monotonic() - t0, 1), ours(got)))
            if promoted is None:
                st = quorum(timeout=10) and h.tso_status("t0c")
                if st and st["active_id"] not in ("", "c-a") and int(st["epoch"]) > epoch0:
                    promoted = time.monotonic() - t0
            time.sleep(0.3)
    finally:
        os.kill(mon_pid[leader], signal.SIGCONT)
    assert promoted is not None, "T0c: no standby was promoted within 90s"
    # The stopped monitor comes back; with the lowest rank it usually leads again.
    wait_full_quorum()
    back = time.monotonic()
    while time.monotonic() - back < 8.0:
        got = h.tso_health(timeout=10)
        if got is not None:
            polls.append(round(time.monotonic() - t0, 1))
            if ours(got) != expected:
                wrong.append((round(time.monotonic() - t0, 1), ours(got)))
        time.sleep(0.3)
    assert not wrong, f"T0c: TSO health changed across the leader change: {wrong[:5]} (of {len(wrong)})"
    assert len(polls) >= 10, f"T0c: too few health answers to show anything: {polls}"
    st = h.tso_status("t0c")
    assert len(st["standbys"]) == 1, f"T0c: expected one standby after the takeover: {st}"
    for m in ("c-b", "c-c"):
        h.stop_daemon(m, sig=signal.SIGTERM)
    time.sleep(0.5)
    h.ceph_cmd(["tso", "rm", "t0c", "--purge"], check=False)
    h.ceph_cmd(["tso", "rm", "t0c-down", "--purge"])
    results["T0c_health_across_leader_change"] = {
        "stopped_mon": leader, "promoted_s": round(promoted, 2), "health_polls": len(polls),
        "first_poll_s": polls[0], "last_poll_s": polls[-1],
    }
    print(f"  PASS T0c: TSO health unchanged in {len(polls)} answers from {polls[0]}s to {polls[-1]}s after "
          f"mon.{leader} and the active daemon stopped (standby promoted at {promoted:.1f}s, "
          f"mon.{leader} back after that)")


def run_health_tests(h, results):
    """T11: the monitors' TSO health checks.

    TSO_DOWN (HEALTH_ERR): a domain has no active member. TSO_INSUFFICIENT_STANDBY
    (HEALTH_WARN): its active member has fewer eligible standbys than
    mon_tso_standby_count_wanted. Both follow the committed TSO map, so they
    must change together with it and never on their own, apart from a change
    of the option.
    """
    print("[T11] TSO health checks: raise / clear, standby option, failover, `tso rm`, quiet monitor...")
    ttl = dict(lease_ttl_ms=2000, window_ms=120000, heartbeat_ms=250, udp_threads=1)
    h.ceph_cmd(["config", "rm", "mon", "mon_tso_standby_count_wanted"])
    for d in ("t11", "t11-empty"):
        h.ceph_cmd(["tso", "rm", d, "--purge"], check=False)  # leftovers of an aborted run
    # Stop the daemons of the earlier tests, gracefully: their members leave at once, so
    # nothing of theirs is left for the monitor to expire or prune later.
    for key in list(h.procs):
        h.stop_daemon(key, sig=signal.SIGTERM)

    def map_epoch():
        return int(h.tso_status(None)["map_epoch"])

    def watch(domain, until, timeout, what):
        """Poll the health while waiting for until(); return every TSO check seen for domain."""
        seen = {}
        polls = 0
        deadline = time.monotonic() + timeout
        while True:
            seen.update(h.tso_health().get(domain, {}))
            polls += 1
            if until():
                return seen, polls
            assert time.monotonic() < deadline, f"T11: timed out waiting for {what}"
            time.sleep(0.1)

    # One member: no failover target.
    h.start_daemon("h11-a", domain="t11", **ttl)
    h.wait_leader("t11")
    got = h.wait_health("t11", {"TSO_INSUFFICIENT_STANDBY"})
    assert got["TSO_INSUFFICIENT_STANDBY"] == "HEALTH_WARN", f"T11: bad severity {got}"
    assert "t11-empty" not in h.tso_health()
    # A standby joins: cleared.
    h.start_daemon("h11-b", domain="t11", **ttl)
    h.wait_health("t11", set())

    # Steady state: two members sending keepalives, and nothing else to commit. Health
    # must not make the monitor propose anything (the keepalive path commits nothing).
    quiet_s = 12.0
    deadline = time.monotonic() + 45.0
    e0, since = map_epoch(), time.monotonic()
    while time.monotonic() - since < quiet_s:
        assert time.monotonic() < deadline, (
            f"T11: the TSO map never stayed unchanged for {quiet_s}s with two idle members "
            f"(now at map_epoch {map_epoch()})")
        time.sleep(1.0)
        e = map_epoch()
        if e != e0:
            e0, since = e, time.monotonic()
    quiet_epoch = e0

    # An ordinary failover with a standby left over: no health change at any moment.
    h.start_daemon("h11-c", domain="t11", **ttl)
    deadline = time.monotonic() + 10
    while len(h.tso_status("t11")["members"]) < 3:
        assert time.monotonic() < deadline, "T11: third member did not register"
        time.sleep(0.1)
    st = h.tso_status("t11")
    assert st["active_id"] == "h11-a", f"T11: unexpected active: {st}"
    h.stop_daemon("h11-a", sig=signal.SIGKILL)
    t_kill = time.monotonic()

    def promoted(prev):
        s = h.tso_status("t11")
        return s["active_id"] not in ("", prev) and s["epoch"] > st["epoch"]

    seen_kill, polls_kill = watch("t11", lambda: promoted("h11-a") and time.monotonic() - t_kill > 4.0,
                                  20.0, "promotion after SIGKILL")
    assert not seen_kill, f"T11: health changed during a SIGKILL failover with a standby left: {seen_kill}"
    st = h.tso_status("t11")
    h.ceph_cmd(["tso", "fail", "t11"])
    t_fail = time.monotonic()
    prev_active = st["active_id"]
    seen_fail, polls_fail = watch("t11", lambda: promoted(prev_active) and time.monotonic() - t_fail > 2.0,
                                  15.0, "promotion after `tso fail`")
    assert not seen_fail, f"T11: health changed during a `tso fail` drain: {seen_fail}"

    # Stop the standby: no failover target. The option silences the warning, without
    # anything else changing in the map, and brings it back.
    st = h.tso_status("t11")
    standby = [m["member_id"] for m in st["standbys"]]
    assert len(standby) == 1, f"T11: expected one standby: {st}"
    h.stop_daemon(standby[0], sig=signal.SIGTERM)
    h.wait_health("t11", {"TSO_INSUFFICIENT_STANDBY"})
    e_before = map_epoch()
    t_opt = time.monotonic()
    h.ceph_cmd(["config", "set", "mon", "mon_tso_standby_count_wanted", "0"])
    h.wait_health("t11", set(), timeout=20.0)
    silenced_s = time.monotonic() - t_opt
    assert h.tso_status("t11")["epoch"] == st["epoch"], "T11: the option changed more than the health"
    h.ceph_cmd(["config", "set", "mon", "mon_tso_standby_count_wanted", "2"])
    h.wait_health("t11", {"TSO_INSUFFICIENT_STANDBY"}, timeout=20.0)
    h.ceph_cmd(["config", "rm", "mon", "mon_tso_standby_count_wanted"])
    h.wait_health("t11", {"TSO_INSUFFICIENT_STANDBY"}, timeout=20.0)
    option_commits = map_epoch() - e_before

    # The last member dies: TSO_DOWN once its lease has run out; it clears when a member
    # comes back (which, alone, has no standby).
    h.stop_daemon(st["active_id"], sig=signal.SIGKILL)
    t_dead = time.monotonic()
    got = h.wait_health("t11", {"TSO_DOWN"}, timeout=20.0)
    down_s = time.monotonic() - t_dead
    assert got["TSO_DOWN"] == "HEALTH_ERR", f"T11: bad severity {got}"
    h.start_daemon("h11-a", domain="t11", **ttl)
    h.wait_leader("t11")
    h.wait_health("t11", {"TSO_INSUFFICIENT_STANDBY"}, timeout=10.0)

    # A domain that no member has joined yet raises nothing.
    h.ceph_cmd(["tso", "config", "t11-empty", "--lease-ttl-ms", "2000"])
    assert "t11-empty" in h.tso_status(None)["domains"]
    time.sleep(7.0)  # more than a monitor tick
    assert "t11-empty" not in h.tso_health(), "T11: a domain without members raised a health check"

    # `tso rm` clears the checks of the domain it removes, in the same commit.
    h.stop_daemon("h11-a", sig=signal.SIGTERM)
    h.wait_health("t11", {"TSO_DOWN"}, timeout=10.0)
    h.ceph_cmd(["tso", "rm", "t11"])
    assert "t11" not in h.tso_health(), "T11: `tso rm` left the domain's health checks behind"
    h.ceph_cmd(["tso", "rm", "t11", "--purge"])
    h.ceph_cmd(["tso", "rm", "t11-empty", "--purge"])

    results["T11_health_checks"] = {
        "quiet_map_epoch_s": quiet_s, "quiet_map_epoch": quiet_epoch,
        "polls_during_sigkill_failover": polls_kill, "polls_during_tso_fail": polls_fail,
        "option_silenced_s": round(silenced_s, 2), "option_commits": option_commits,
        "down_raised_s": round(down_s, 2),
    }
    print(f"  PASS T11: standby warning raised/cleared/silenced (option took {silenced_s:.1f}s, "
          f"{option_commits} commits), TSO_DOWN raised {down_s:.1f}s after the last member died and "
          f"cleared on return, no change over {polls_kill}+{polls_fail} polls during failovers, "
          f"no proposal in {quiet_s:.0f}s of steady state, `tso rm` clears")


TSO_COUNTERS = (
    "ts_allocated", "read_ts_allocated", "seq_allocated", "udp_packets", "udp_batches",
    "not_active_replies", "ts_window_extensions", "seq_window_extensions", "beacons_sent",
    "beacons_failed", "beacon_failures_in_row", "beacon_ok_age_ms", "beacon_rtt", "beacon_rtt_last", "became_active", "left_active",
    "active", "epoch", "known_epoch", "lease_remaining_ms", "ts_window_remaining_ms",
    "seq_window_remaining", "auth_required", "auth_key_id", "auth_requests", "auth_bad_tag",
    "auth_unknown_key", "auth_v1_refused", "auth_v2_refused",
)


def run_counter_tests(h, results):
    """T12: ceph-tso perf counters ("tso" in `perf dump` on the daemon's admin socket)."""
    print("[T12] ceph-tso perf counters: present, gauges, moving under load and across `tso fail`...")
    kw = dict(domain="t12", lease_ttl_ms=3000, window_ms=2000, heartbeat_ms=250, udp_threads=2,
              seq_window=100000)
    h.ceph_cmd(["tso", "rm", "t12", "--purge"], check=False)
    _, asok_a = h.start_daemon("pc-a", **kw)
    h.wait_leader("t12")
    _, asok_b = h.start_daemon("pc-b", **kw)
    asoks = {"pc-a": asok_a, "pc-b": asok_b}
    deadline = time.monotonic() + 10
    while len(h.tso_status("t12")["members"]) < 2:
        assert time.monotonic() < deadline, "T12: standby did not register"
        time.sleep(0.1)
    time.sleep(1.5)  # the counters are published once a second

    def perf(m):
        return asok_request(asoks[m], "perf dump")["tso"]

    p0 = {m: perf(m) for m in asoks}
    for m, p in p0.items():
        missing = [c for c in TSO_COUNTERS if c not in p]
        assert not missing, f"T12: {m} perf dump lacks {missing}: {p}"
    st = h.tso_status("t12")
    act, sby = st["active_id"], [m for m in asoks if m != st["active_id"]][0]
    a0, s0 = p0[act], p0[sby]
    assert a0["active"] == 1 and a0["epoch"] == st["epoch"] and a0["became_active"] == 1, f"T12: {a0}"
    assert 0 < a0["lease_remaining_ms"] <= 3000 and 0 < a0["ts_window_remaining_ms"] <= 2000, f"T12: {a0}"
    assert a0["seq_window_remaining"] > 0, f"T12: {a0}"
    assert s0["active"] == 0 and s0["epoch"] == 0 and s0["lease_remaining_ms"] == 0, f"T12: {s0}"
    assert s0["known_epoch"] == st["epoch"], f"T12: standby does not know the epoch: {s0}"
    for p in (a0, s0):
        assert p["beacons_sent"] > 0 and p["beacon_rtt"]["avgcount"] > 0, f"T12: no beacons counted: {p}"
        assert p["beacons_failed"] == 0 and p["beacon_failures_in_row"] == 0, f"T12: {p}"
    for m in asoks:
        bs = asok_request(asoks[m], "tso status")
        assert bs["beacon_state"] == "ok" and bs["last_beacon_ok_age_ms"] is not None, (
            f"T12: healthy member {m} does not report its beacons as ok: {bs}")

    # Load on the active, then a drain under load: clients that still ask the old
    # active are refused (and redirected), the counters of both members move.
    for op, batch in (("tso", "16"), ("read_ts", "1"), ("seq", "16")):
        b = h.run_test_bin(["--mode", "bench", "--domain", "t12", "--transport", "udp",
                            "--op", op, "--threads", "4", "--batch", batch, "--seconds", "1"])
        assert b["errors"] == 0, f"T12 bench {op}: {b}"
    bg = h.start_test_bin_bg(["--mode", "stress", "--domain", "t12", "--transport", "udp",
                              "--threads", "4", "--seconds", "3", "--failover-timeout-ms", "8000"])
    time.sleep(1.0)
    h.ceph_cmd(["tso", "fail", "t12"])
    st2 = h.wait_leader("t12", expected_not=act, min_epoch=st["epoch"] + 1, timeout=5.0)
    out, err = bg.communicate(timeout=20)
    assert bg.returncode == 0, f"T12 stress failed: {out} {err}"
    time.sleep(1.5)
    a1, s1 = perf(act), perf(sby)
    moved = {c: a1[c] - a0[c] for c in ("ts_allocated", "read_ts_allocated", "seq_allocated",
                                         "udp_packets", "udp_batches", "ts_window_extensions",
                                         "seq_window_extensions", "beacons_sent")}
    assert all(v > 0 for v in moved.values()), f"T12: counters of the active did not move: {moved}"
    assert a1["udp_packets"] >= a1["udp_batches"], f"T12: {a1}"
    assert a1["left_active"] == a0["left_active"] + 1 and a1["active"] == 0 and a1["epoch"] == 0, (
        f"T12: drained member: {a1}")
    assert a1["not_active_replies"] > a0["not_active_replies"], (
        f"T12: no request was refused by the drained member under load: {a1}")
    assert s1["became_active"] == s0["became_active"] + 1 and s1["active"] == 1, f"T12: new active: {s1}"
    assert s1["epoch"] == st2["epoch"], f"T12: {s1} vs {st2}"
    # Registration with the mgr's service map. These clusters have no mgr, so the entry is
    # checked where the MgrClient records it (it logs it at its default level).
    import re
    for m in asoks:
        with open(os.path.join(h.work_dir, f"{m}.log"), errors="replace") as f:
            reg = [ln for ln in f if "service_daemon_register tso." in ln]
        assert len(reg) == 1, f"T12: {m} did not register with the service map once: {reg}"
        for kv in ("id=admin", "entity=client.admin", f"member_id={m}", "domain=t12"):
            assert re.search(r"[{,]" + re.escape(kv) + r"[,}]", reg[0]), f"T12: {kv} not in {reg[0]}"
        assert re.search(r"service_daemon_register tso\.\d+ metadata", reg[0]), f"T12: {reg[0]}"
    for m in asoks:
        h.stop_daemon(m, sig=signal.SIGTERM)
    time.sleep(0.5)
    h.ceph_cmd(["tso", "rm", "t12", "--purge"])
    results["T12_perf_counters"] = {
        "active_moved": moved, "refused_by_drained": a1["not_active_replies"] - a0["not_active_replies"],
        "beacon_rtt_avg_ms": round(a1["beacon_rtt"]["avgtime"] * 1000.0, 3),
    }
    print(f"  PASS T12: {len(TSO_COUNTERS)} counters in perf dump; under load ts+{moved['ts_allocated']} "
          f"seq+{moved['seq_allocated']} read_ts+{moved['read_ts_allocated']} "
          f"ext ts+{moved['ts_window_extensions']}/seq+{moved['seq_window_extensions']}; "
          f"`tso fail`: {a1['not_active_replies'] - a0['not_active_replies']} requests refused by the "
          f"drained member, active/epoch gauges and transitions follow")


def run_beacon_error_tests(h, results):
    """T13: a ceph-tso whose beacons the monitor refuses says so: in its log (once per
    error, not once per beacon, and once more when beacons are answered again), in
    `tso status` on its admin socket and in its perf counters."""
    print("[T13] refused monitor beacons: EACCES (key without `profile tso`), EEXIST (live duplicate)...")
    kw = dict(lease_ttl_ms=2000, window_ms=10000, heartbeat_ms=250, udp_threads=1)
    ro_keyring = os.path.join(h.work_dir, "client.tso_ro.keyring")
    h.ceph_cmd(["auth", "rm", "client.tso_ro"], check=False)  # leftovers of an aborted run
    p_key = h.ceph_cmd(["auth", "get-or-create", "client.tso_ro", "mon", "allow r"])
    with open(ro_keyring, "w") as f:
        f.write(p_key.stdout)

    def log_lines(key, text):
        with open(os.path.join(h.work_dir, f"{key}.log"), errors="replace") as f:
            return [ln for ln in f if text in ln]

    # A key that may only read: every beacon gets EACCES.
    _, asok_ro = h.start_daemon("ro-1", domain="t13-ro", ceph_id="tso_ro", keyring_override=ro_keyring, **kw)
    time.sleep(3.5)  # a dozen beacons at 250 ms
    st = asok_request(asok_ro, "tso status")
    err = st["last_beacon_error"]
    assert st["beacon_state"] == "never_answered" and st["last_beacon_ok_age_ms"] is None, f"T13: {st}"
    assert err.get("errno") == 13 and err.get("status") == "access denied", f"T13: {st}"
    assert st["beacon_failures_in_row"] >= 8 and not st["is_active_leader"], f"T13: {st}"
    pf = asok_request(asok_ro, "perf dump")["tso"]
    assert pf["beacons_failed"] >= 8 and pf["beacon_failures_in_row"] >= 8, f"T13: {pf}"
    logged = log_lines("ro-1", "beacon to the monitor failed")
    assert len(logged) == 1 and "Permission denied" in logged[0] and "access denied" in logged[0] and (
        "never answered" in logged[0]), f"T13: expected one log line for {st['beacons_failed']} failed beacons: {logged}"
    h.stop_daemon("ro-1", sig=signal.SIGTERM)
    assert "t13-ro" not in h.tso_status(None)["domains"], "T13: a refused beacon created the domain"

    # A live duplicate of an active member gets EEXIST until the original's lease runs out,
    # then takes over: the daemon logs the error once and the recovery once.
    h.ceph_cmd(["tso", "rm", "t13", "--purge"], check=False)
    h.start_daemon("dup-1", domain="t13", **kw)
    h.wait_leader("t13")
    _, asok_dup = h.start_daemon("dup-1", domain="t13", proc_key="dup-1-twin", **kw)
    time.sleep(2.0)
    st = asok_request(asok_dup, "tso status")
    assert st["beacon_state"] == "never_answered" and st["last_beacon_error"].get("errno") == 17, f"T13: {st}"
    h.stop_daemon("dup-1", sig=signal.SIGKILL)
    h.wait_leader("t13", min_epoch=2, timeout=10.0)
    deadline = time.monotonic() + 5
    while asok_request(asok_dup, "tso status")["beacon_state"] != "ok":
        assert time.monotonic() < deadline, f"T13: {asok_request(asok_dup, 'tso status')}"
        time.sleep(0.2)
    time.sleep(1.5)  # logged by the once-a-second publisher
    st = asok_request(asok_dup, "tso status")
    assert st["last_beacon_error"].get("errno") == 17 and st["beacon_failures_in_row"] == 0, f"T13: {st}"
    failed = log_lines("dup-1-twin", "beacon to the monitor failed")
    again = log_lines("dup-1-twin", "beacons answered by the monitor again")
    assert len(failed) == 1 and "File exists" in failed[0], f"T13: {failed}"
    assert len(again) == 1, f"T13: recovery not logged once: {again}"
    h.stop_daemon("dup-1-twin", sig=signal.SIGTERM)
    time.sleep(0.5)
    h.ceph_cmd(["tso", "rm", "t13", "--purge"])
    h.ceph_cmd(["auth", "rm", "client.tso_ro"])
    results["T13_beacon_errors"] = {"eacces_failed_beacons": pf["beacons_failed"], "eacces_log_lines": 1,
                                    "eexist_then_recovered": True}
    print(f"  PASS T13: EACCES: {pf['beacons_failed']} refused beacons, 1 log line, `tso status` "
          f"beacon_state=never_answered errno=13 \"access denied\"; EEXIST: logged once, recovery logged "
          f"once, beacon_state=ok after the takeover")


def run_beacon_wait_tests(h, results):
    """T14: with every monitor stopped a beacon neither succeeds nor fails (the daemon sets no
    monitor command timeout): once it has waited longer than the lease TTL, `tso status`
    shows beacon_state "waiting" and the daemon logs it once; when the monitors are back,
    the state is "ok" again and the daemon serves."""
    print("[T14] beacon waiting for stopped monitors: `tso status` \"waiting\", one log line, recovery...")
    ttl_ms = 2000
    h.ceph_cmd(["tso", "rm", "t14", "--purge"], check=False)
    _, asok = h.start_daemon("wait-1", domain="t14", lease_ttl_ms=ttl_ms, window_ms=120000,
                             heartbeat_ms=250, udp_threads=1)
    h.wait_leader("t14")
    time.sleep(1.0)
    st = asok_request(asok, "tso status")
    assert st["beacon_state"] == "ok" and st["is_active_leader"] and st["lease_ttl_ms"] == ttl_ms, f"T14: {st}"

    def log_lines(text):
        with open(os.path.join(h.work_dir, "wait-1.log"), errors="replace") as f:
            return [ln for ln in f if text in ln]

    def alive(pid):  # not a zombie left by an earlier cluster
        try:
            return open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0] != "Z"
        except OSError:
            return False

    mons = [int(t) for t in subprocess.run(["pgrep", "-x", "ceph-mon"], capture_output=True,
                                           text=True).stdout.split() if alive(int(t))]
    assert mons, "T14: no ceph-mon process found"
    for pid in mons:
        os.kill(pid, signal.SIGSTOP)
    try:
        time.sleep(ttl_ms / 1000.0 + 2.5)
        st = asok_request(asok, "tso status")
        pf = asok_request(asok, "perf dump")["tso"]
    finally:
        for pid in mons:
            os.kill(pid, signal.SIGCONT)
    assert st["beacon_state"] == "waiting" and st["beacon_in_flight_ms"] > ttl_ms, f"T14: {st}"
    in_flight_ms = st["beacon_in_flight_ms"]
    assert not st["is_active_leader"], f"T14: serving without a renewed lease: {st}"
    assert st["beacon_failures_in_row"] == 0, f"T14: {st}"
    assert pf["beacon_ok_age_ms"] > ttl_ms, f"T14: {pf}"
    waiting = log_lines("beacon to the monitor unanswered for")
    assert len(waiting) == 1, f"T14: expected one log line for the waiting beacon: {waiting}"
    deadline = time.monotonic() + 60
    while True:
        st = asok_request(asok, "tso status")
        if st["beacon_state"] == "ok" and st["is_active_leader"]:
            break
        assert time.monotonic() < deadline, f"T14: not back to ok and serving: {st}"
        time.sleep(0.2)
    back_s = round(60 - (deadline - time.monotonic()), 1)
    time.sleep(1.5)  # logged by the once-a-second publisher
    answered = log_lines("the beacon that waited for the monitor was answered")
    assert len(answered) == 1, f"T14: recovery not logged once: {answered}"
    assert len(log_lines("beacon to the monitor unanswered for")) == 1
    h.stop_daemon("wait-1", sig=signal.SIGTERM)
    time.sleep(0.5)
    h.ceph_cmd(["tso", "rm", "t14", "--purge"])
    results["T14_beacon_waiting"] = {"stopped_mons": len(mons), "in_flight_ms_seen": in_flight_ms,
                                     "ok_again_after_s": back_s}
    print(f"  PASS T14: {len(mons)} monitor(s) stopped: beacon_state=waiting (beacon in flight "
          f"{in_flight_ms} ms > TTL {ttl_ms} ms, beacon_ok_age_ms {pf['beacon_ok_age_ms']}), one log line; "
          f"ok and serving again {back_s}s after the monitors resumed, recovery logged once")


def run_auth_tests(h, results):
    """T15: authentication of the wire protocol (version 2).

    The wire-level cases run in ceph_test_radostso --mode auth / auth-rotate /
    auth-basic (see there); this drives them on a domain served by ceph-tso
    daemons and adds what needs the cluster: key material in no output (G4),
    caps, monitor restart / leader change, removal and re-creation.
    """
    print("[T15] Authenticated TSO wire protocol (version 2)...")
    dom = "t15-auth"
    h.ceph_cmd(["tso", "rm", dom, "--purge"], check=False)
    dbg = ["--debug-ceph-tso", "20", "--debug-monc", "20", "--debug-ms", "20",
           "--debug-auth", "20", "--debug-rados", "20", "--debug-objecter", "20"]
    kw = dict(domain=dom, lease_ttl_ms=3000, window_ms=10000, heartbeat_ms=250, udp_threads=4)

    def wait_full_quorum(timeout):
        deadline = time.monotonic() + timeout
        while True:
            p = h.ceph_cmd(["quorum_status", "-f", "json", "--connect-timeout", "5"], check=False)
            if p.returncode == 0 and len(json.loads(p.stdout)["quorum_names"]) == h.mon_count:
                return json.loads(p.stdout)
            assert time.monotonic() < deadline, f"T15: no quorum of {h.mon_count} monitors"
            time.sleep(0.5)

    for m, argv in list(h.killed_mons.items()):  # e.g. by T8
        subprocess.run(argv, cwd=os.path.dirname(os.path.abspath(h.conf)), check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        del h.killed_mons[m]
    wait_full_quorum(120)

    # Monitor logs at debug level 20 while keys are created, rotated, fetched
    # and handed to daemons. Only what they write from now on is searched.
    mon_names = [m["name"] for m in json.loads(h.ceph_cmd(["mon", "dump", "-f", "json"]).stdout)["mons"]]
    mon_logs = {}
    saved = {}
    for m in mon_names:
        lf = h.ceph_cmd(["tell", f"mon.{m}", "config", "get", "log_file", "-f", "json"]).stdout
        lf = json.loads(lf)["log_file"]
        mon_logs[m] = (lf, os.path.getsize(lf) if os.path.exists(lf) else 0)
        saved[m] = {}
        for opt in ("debug_mon", "debug_paxos", "debug_ms", "debug_auth"):
            saved[m][opt] = json.loads(h.ceph_cmd(["tell", f"mon.{m}", "config", "get", opt, "-f", "json"]).stdout)[opt]
            h.ceph_cmd(["tell", f"mon.{m}", "config", "set", opt, "20"])

    _, asok_a = h.start_daemon("auth-a", extra_args=dbg, **kw)
    st0 = h.wait_leader(dom)
    _, asok_b = h.start_daemon("auth-b", extra_args=dbg, **kw)
    assert st0["auth_required"] is True and st0["auth_key_id"] == 1, f"T15: new domain: {st0}"

    # Test 1 (version 2 end to end, UDP and TCP; counters on both sides).
    b1 = h.run_test_bin(["--mode", "auth-basic", "--domain", dom])
    assert b1["status"] == "PASS", f"T15 auth-basic: {b1}"
    rot = h.ceph_cmd(["tso", "rotate-key", dom, "-f", "json"])
    assert json.loads(rot.stdout)["auth_key_id"] == 2, rot.stdout
    time.sleep(1.5)
    b2 = h.run_test_bin(["--mode", "auth-basic", "--domain", dom])
    assert b2["status"] == "PASS" and b2["key_id"] == 2, f"T15 auth-basic after rotation: {b2}"
    time.sleep(1.5)
    perf = {}
    for m, asok in (("auth-a", asok_a), ("auth-b", asok_b)):
        perf[m] = asok_request(asok, "perf dump")["tso"]
        assert perf[m]["auth_required"] == 1 and perf[m]["auth_key_id"] == 2, f"T15: {m}: {perf[m]}"
    act = h.tso_status(dom)["active_id"]
    pa = perf[act]
    assert pa["auth_requests"] >= 2 * 406 and pa["auth_bad_tag"] == 0, f"T15: active counters: {pa}"

    # The keys: K_d (current and previous) from a beacon reply, a K_c of this
    # CLI session and of the test client, derived here from K_d and compared
    # with what the monitor hands out.
    import base64
    import hashlib
    import hmac
    probe = json.loads(h.ceph_cmd(["tso", "beacon", dom, "t15-probe", "127.0.0.1:1", "4242",
                                   "--eligible=false", "-f", "json"]).stdout)
    h.ceph_cmd(["tso", "beacon", dom, "t15-probe", "127.0.0.1:1", "4242", "--action", "yield"])
    kd = bytes.fromhex(probe["auth_key"])
    kd_prev = bytes.fromhex(probe["auth_prev_key"])
    assert probe["auth_key_id"] == 2 and probe["auth_prev_key_id"] == 1 and len(kd) == 32

    def kc_of(k, client_id):
        return hmac.new(k, b"ceph-tso client key v1\x00" + struct.pack("<Q", client_id),
                        hashlib.sha256).digest()

    ck = json.loads(h.ceph_cmd(["tso", "client-key", dom, "-f", "json"]).stdout)
    assert bytes.fromhex(ck["client_key"]) == kc_of(kd, ck["client_id"]), "T15: K_c derivation differs"
    secrets = {"K_d": kd, "K_d(previous)": kd_prev, "K_c(cli)": bytes.fromhex(ck["client_key"]),
               "K_c(test client)": kc_of(kd, b2["client_id"]),
               "K_c(test client, key 1)": kc_of(kd_prev, b1["client_id"])}

    def forms(raw):
        out = {raw.hex(), raw.hex().upper()}
        for enc in (base64.b64encode, base64.urlsafe_b64encode):
            s = enc(raw).decode()
            out |= {s, s.rstrip("=")}
        return out

    def leaks(text):
        if isinstance(text, bytes):
            text = text.decode("latin-1")
        return [name for name, raw in secrets.items()
                if raw.decode("latin-1") in text or any(f in text for f in forms(raw))]

    assert leaks(json.dumps(probe)) == ["K_d", "K_d(previous)"], "T15: the leak search does not work"
    for m in mon_names:
        for opt, val in saved[m].items():
            h.ceph_cmd(["tell", f"mon.{m}", "config", "set", opt, str(val)])
    looked = {
        "tso status <domain>": h.ceph_cmd(["tso", "status", dom, "-f", "json"]).stdout,
        "tso status (map dump)": h.ceph_cmd(["tso", "status", "-f", "json"]).stdout,
        "tso status plain": h.ceph_cmd(["tso", "status"]).stdout,
        "tso rotate-key output": rot.stdout,
        "ceph report": h.ceph_cmd(["report"]).stdout + h.ceph_cmd(["report"]).stderr,
        "health detail": h.ceph_cmd(["health", "detail", "-f", "json"]).stdout,
    }
    for m, asok in (("auth-a", asok_a), ("auth-b", asok_b)):
        for cmd in ("tso status", "perf dump", "config show", "perf schema"):
            looked[f"{m} asok {cmd}"] = json.dumps(asok_request(asok, cmd, timeout=5.0))
        with open(os.path.join(h.work_dir, f"{m}.log"), "rb") as f:
            looked[f"{m} log (debug 20)"] = f.read()
    for m, (lf, off) in mon_logs.items():
        with open(lf, "rb") as f:
            f.seek(off)
            looked[f"mon.{m} log (debug 20)"] = f.read()
    log_bytes = sum(len(looked[k]) for k in looked if k.endswith("(debug 20)"))
    found = {k: leaks(v) for k, v in looked.items() if leaks(v)}
    assert not found, f"T15 G4: key material found in {found}"
    assert log_bytes > 100000, f"T15 G4: suspiciously little log at debug 20 ({log_bytes} bytes)"

    # Test 10: a key with only `mon 'allow r'` gets its own client key and
    # allocates; it cannot obtain the domain key.
    rk = os.path.join(h.work_dir, "client.t15r.keyring")
    with open(rk, "w") as f:
        f.write(h.ceph_cmd(["auth", "get-or-create", "client.t15r", "mon", "allow r"]).stdout)
    r_basic = h.run_test_bin(["--id", "t15r", "-k", rk, "--mode", "auth-basic", "--domain", dom])
    assert r_basic["status"] == "PASS" and r_basic["client_id"] == r_basic["instance_id"], r_basic
    p_b = subprocess.run([h.ceph_bin, "-c", h.conf, "--id", "t15r", "-k", rk, "tso", "beacon", dom,
                          "t15-r", "127.0.0.1:1", "4243", "--eligible=false", "-f", "json"],
                         capture_output=True, text=True)
    assert p_b.returncode != 0 and "auth_key" not in p_b.stdout and not leaks(p_b.stdout + p_b.stderr), (
        f"T15: `mon allow r` obtained a beacon reply: rc={p_b.returncode} {p_b.stderr}")

    # Tests 2-6 and 8 (wire level, rogue responder, proxy), test 7 (rotation
    # under load, twice).
    au = h.run_test_bin(["--mode", "auth", "--domain", dom], timeout=180)
    assert au["status"] == "PASS", f"T15 auth: {au}"
    ar = h.run_test_bin(["--mode", "auth-rotate", "--domain", dom], timeout=120)
    assert ar["status"] == "PASS" and ar["errors"] == 0, f"T15 auth-rotate: {ar}"

    # Test 11: keys are in the map. A monitor restart (one monitor) or a leader
    # change (three) keeps them; a removed and re-created domain gets new ones.
    def domain_keys():
        p = json.loads(h.ceph_cmd(["tso", "beacon", dom, "t15-probe", "127.0.0.1:1", "4244",
                                   "--eligible=false", "-f", "json"]).stdout)
        h.ceph_cmd(["tso", "beacon", dom, "t15-probe", "127.0.0.1:1", "4244", "--action", "yield"])
        return p["auth_key_id"], p["auth_key"]

    keys_before = domain_keys()
    qs = json.loads(h.ceph_cmd(["quorum_status", "-f", "json"]).stdout)
    leader = qs["quorum_leader_name"]
    pid = find_mon_pid(leader)
    argv = [x.decode() for x in open(f"/proc/{pid}/cmdline", "rb").read().split(b"\0") if x]
    os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + 60

    def gone(p):  # exited, or a zombie nobody reaps (as in containers)
        try:
            return open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split()[0] == "Z"
        except OSError:
            return True

    while not gone(pid):
        assert time.monotonic() < deadline, "T15: the monitor did not exit"
        time.sleep(0.1)
    if h.mon_count >= 3:
        while True:  # a quorum without the old leader
            assert time.monotonic() < deadline, "T15: no new monitor leader"
            p = h.ceph_cmd(["quorum_status", "-f", "json", "--connect-timeout", "5"], check=False)
            if p.returncode == 0 and json.loads(p.stdout)["quorum_leader_name"] != leader:
                break
            time.sleep(0.5)
        keys_new_leader = domain_keys()
        assert keys_new_leader == keys_before, "T15: a new monitor leader changed the domain key"
    subprocess.run(argv, cwd=os.path.dirname(os.path.abspath(h.conf)), check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_full_quorum(120)
    keys_after = domain_keys()
    assert keys_after == keys_before, "T15: a monitor restart changed the domain key"
    b3 = h.run_test_bin(["--mode", "auth-basic", "--domain", dom])
    assert b3["status"] == "PASS" and b3["key_id"] == keys_before[0], f"T15 after restart: {b3}"

    h.stop_daemon("auth-a", sig=signal.SIGTERM)
    h.stop_daemon("auth-b", sig=signal.SIGTERM)
    time.sleep(0.5)
    h.ceph_cmd(["tso", "rm", dom])
    h.start_daemon("auth-c", **kw)
    st_new = h.wait_leader(dom)
    keys_recreated = domain_keys()
    assert st_new["auth_required"] and keys_recreated[0] == 1 and keys_recreated[1] != keys_before[1], (
        f"T15: a re-created domain must get a new key: {keys_recreated[0]}")
    b4 = h.run_test_bin(["--mode", "auth-basic", "--domain", dom])
    assert b4["status"] == "PASS" and b4["key_id"] == 1, f"T15 re-created: {b4}"
    h.stop_daemon("auth-c", sig=signal.SIGTERM)
    time.sleep(0.5)
    h.ceph_cmd(["tso", "rm", dom, "--purge"])

    results["T15_auth"] = {
        "active_auth_requests": pa["auth_requests"], "g4_places_searched": len(looked),
        "g4_log_bytes_searched": log_bytes, "allow_r": r_basic, "wire": au, "rotate": ar,
        "mon_restart": "leader change and restart" if h.mon_count >= 3 else "restart",
    }
    print(f"  PASS T15: version 2 UDP+TCP; G4: no key in {len(looked)} outputs/logs "
          f"({log_bytes} bytes of debug-20 log); `mon allow r` allocates, beacon refused; "
          f"rogue: {au['rogue']['allocs']} allocs, 0 bogus, {au['rogue']['rejected_replies']} rejected, "
          f"max stall {au['rogue']['max_stall_ms']:.0f} ms; tamper/replay/cross-wire rejected; "
          f"rotation x2: {ar['allocs']} allocs, 0 errors, max stall {ar['max_stall_ms']:.1f} ms; "
          f"keys kept across monitor restart, new on re-creation")


def run_suite(args):
    h = TsoHarness(args)
    results = {}
    try:
        # ------------------------------------------------------------------
        # T0a / T0b: MON quorum splits. First, while no other daemon of this
        # suite is asking the monitors for window extensions.
        # ------------------------------------------------------------------
        if args.test_mon_crash and args.mon_count >= 3:
            run_mon_split_tests(h, results)
        else:
            results["T0a_mon_leader_isolation"] = "SKIPPED (enable with --test-mon-crash on >=3 MONs)"
            results["T0b_mon_takeover_grace"] = "SKIPPED (enable with --test-mon-crash on >=3 MONs)"
            results["T0c_health_across_leader_change"] = "SKIPPED (enable with --test-mon-crash on >=3 MONs)"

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

            mon_pids = [find_mon_pid(leader_mon)]
            bg8 = h.start_test_bin_bg([
                "--mode", "stress", "--domain", "t8-mon", "--transport", "udp",
                "--threads", "8", "--seconds", "18", "--failover-timeout-ms", "30000"
            ])
            time.sleep(1.5)
            # T15 restarts it (T9-T14 run on the two that are left, as before)
            h.killed_mons[leader_mon] = [
                x.decode() for x in open(f"/proc/{mon_pids[0]}/cmdline", "rb").read().split(b"\0") if x]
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

        # Item #3: `tso beacon` carries FLAG_NOAUDIT. The daemons of this suite have been sending
        # keepalives all along, and none of them may have reached the audit log at any level:
        # every audit entry is a cluster-log entry that the LogMonitor commits through Paxos.
        # An administrative command of the same service (the `tso rm` just above) must be there,
        # which also shows that this check reads the audit log.
        def audit_dispatches(prefix):
            out = h.ceph_cmd(["log", "last", "10000", "debug", "audit"]).stdout
            return [ln for ln in out.splitlines() if f'"prefix": "{prefix}"' in ln and "dispatch" in ln]

        audit_deadline = time.monotonic() + 10.0
        while not audit_dispatches("tso rm") and time.monotonic() < audit_deadline:
            time.sleep(0.25)
        assert audit_dispatches("tso rm"), "Item #3: `tso rm` is missing from the audit log"
        beacon_audit_hits = len(audit_dispatches("tso beacon"))
        assert beacon_audit_hits == 0, f"Item #3: found {beacon_audit_hits} tso beacon audit entries!"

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

        # A daemon's --lease-ttl-ms / --window-ms / --seq-window only seed a domain that does not
        # exist yet. Once `ceph tso config` has set them, the first daemon to come back to the
        # idle domain must not put its own flags back.
        def cfg_of(st):
            return (st["lease_ttl_ms"], st["window_ms"], st["seq_window"])

        def removed_record(domain):
            return [r for r in h.tso_status(None).get("removed", []) if r["domain"] == domain]

        def start_cfg_daemon():
            h.start_daemon("tso-cfg-1", domain="t10-cfg", lease_ttl_ms=2000, window_ms=10000,
                           heartbeat_ms=250, udp_threads=1, seq_window=50000)

        def stop_cfg_daemon():
            h.stop_daemon("tso-cfg-1", sig=signal.SIGTERM)
            time.sleep(0.4)
            st = h.tso_status("t10-cfg")
            assert st["active_id"] == "", f"graceful yield left an active leader: {st}"
            return st

        as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-cfg", "--purge"])  # leftovers of an aborted run
        start_cfg_daemon()
        st_cfg0 = h.wait_leader("t10-cfg")
        assert st_cfg0["epoch"] == 1 and st_cfg0["seq_base"] == 1, f"not a fresh domain: {st_cfg0}"
        assert cfg_of(st_cfg0) == (2000, 10000, 50000), f"daemon flags did not seed the new domain: {st_cfg0}"
        p_cfg2 = as_user("tso_ops", adm_keyring, [
            "tso", "config", "t10-cfg", "--lease-ttl-ms", "4000", "--window-ms", "20000",
            "--seq-window", "70000"
        ])
        assert p_cfg2.returncode == 0, f"tso config failed: {p_cfg2.stderr}"
        stop_cfg_daemon()
        start_cfg_daemon()
        st_cfg1 = h.wait_leader("t10-cfg", min_epoch=st_cfg0["epoch"] + 1)
        assert cfg_of(st_cfg1) == (4000, 20000, 70000), (
            f"a restarted daemon overwrote `ceph tso config`: {st_cfg1}"
        )

        # `tso rm` keeps the domain's marks, so a domain created again under the same name starts
        # above every epoch, timestamp and sequence number the old one handed out. --purge is the
        # explicit way to forget them.
        st_rm0 = stop_cfg_daemon()
        assert as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-cfg"]).returncode == 0
        assert "t10-cfg" not in h.tso_status(None)["domains"]
        kept = removed_record("t10-cfg")
        assert (len(kept) == 1 and kept[0]["epoch"] == st_rm0["epoch"] and
                kept[0]["saved_upper_ts"] == st_rm0["saved_upper_ts"] and
                kept[0]["saved_seq_upper"] == st_rm0["saved_seq_upper"]), (
            f"tso rm did not keep the domain's marks: {kept} vs {st_rm0}"
        )
        assert as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-cfg"]).returncode != 0, (
            "tso rm of an already removed domain should fail without --purge"
        )
        start_cfg_daemon()
        st_rm1 = h.wait_leader("t10-cfg")
        assert st_rm1["epoch"] == st_rm0["epoch"] + 1, f"epoch went back: {st_rm0['epoch']} -> {st_rm1['epoch']}"
        assert st_rm1["base_ts"] >= st_rm0["saved_upper_ts"], (
            f"timestamps went back: saved_upper_ts {st_rm0['saved_upper_ts']} -> base_ts {st_rm1['base_ts']}"
        )
        assert st_rm1["seq_base"] >= st_rm0["saved_seq_upper"], (
            f"sequence went back: saved_seq_upper {st_rm0['saved_seq_upper']} -> seq_base {st_rm1['seq_base']}"
        )
        assert cfg_of(st_rm1) == (2000, 10000, 50000), f"a re-created domain takes the daemon's flags: {st_rm1}"
        assert not removed_record("t10-cfg"), "the marks of a re-created domain must move into the domain"

        stop_cfg_daemon()
        assert as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-cfg", "--purge"]).returncode == 0
        assert not removed_record("t10-cfg"), "tso rm --purge kept the marks"
        start_cfg_daemon()
        st_rm2 = h.wait_leader("t10-cfg")
        assert st_rm2["epoch"] == 1 and st_rm2["seq_base"] == 1, f"tso rm --purge did not start over: {st_rm2}"
        stop_cfg_daemon()
        assert as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-cfg"]).returncode == 0
        assert len(removed_record("t10-cfg")) == 1
        assert as_user("tso_ops", adm_keyring, ["tso", "rm", "t10-cfg", "--purge"]).returncode == 0, (
            "tso rm --purge must also work on a domain that is already removed"
        )
        assert not removed_record("t10-cfg")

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
            "beacon_audit_log_hits": beacon_audit_hits,
            "admin_tso_config_ok": True,
            "decoupled_extend_ts_seq_ok": True,
            "decoupled_seq_extends_count": st_dec_1["mon_grants"] - init_grants,
            "tso_config_survives_daemon_restart": True,
            "tso_rm_keeps_marks_and_purge_forgets": True,
        }
        print(f"  PASS T10: all 14 hardening & decoupled-extend regressions verified live "
              f"(0 beacon audit entries, {st_dec_1['mon_grants'] - init_grants} extend_seq commits with 0 TS drift)!")

        # ------------------------------------------------------------------
        # T11: monitor health checks (TSO_DOWN, TSO_INSUFFICIENT_STANDBY)
        # ------------------------------------------------------------------
        run_health_tests(h, results)

        # ------------------------------------------------------------------
        # T12: ceph-tso perf counters
        # ------------------------------------------------------------------
        run_counter_tests(h, results)

        # ------------------------------------------------------------------
        # T13: refused monitor beacons are visible in the daemon
        # ------------------------------------------------------------------
        run_beacon_error_tests(h, results)

        # ------------------------------------------------------------------
        # T14: a beacon waiting for monitors that do not answer is visible
        # ------------------------------------------------------------------
        run_beacon_wait_tests(h, results)

        # ------------------------------------------------------------------
        # T15: authenticated wire protocol (restarts a monitor: runs last)
        # ------------------------------------------------------------------
        run_auth_tests(h, results)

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
