"""
Leases on null dentries (mds_null_dentry_lease_duration).

A client that looked up a missing name answers later lookups of that name
itself while it holds Fs on the parent directory, or while it holds a
lease on the null dentry.  The MDS only gives the lease when the client
does not hold Fs at the time of the lookup.  That is the case while
another kernel client creates and unlinks files in the directory with
async dirops: it holds Fx on the directory then.  These tests run such a
writer on mount_b, so mount_a depends on the lease alone.

With the option longer than its default 30 s, the first lease on a null
dentry still lasts 30 s; a lookup of the name after that, while it is still
missing, gets the long lease.
"""

import contextlib
import logging
import os
import time

from teuthology.exceptions import CommandFailedError

from tasks.ceph_test_case import TestTimeoutError
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.kernel_mount import KernelMount

log = logging.getLogger(__name__)

# MDCache::dentry_lease_duration: what every dentry lease lasts by default
DEFAULT_LEASE = 30
# _long_leases() tries
RETRIES = 3


class TestNullDentryLease(CephFSTestCase):
    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 1

    NAMES = 20
    DIR = "probe"

    def setUp(self):
        super().setUp()
        if not isinstance(self.mount_b, KernelMount):
            # a fuse client neither takes Fx on a directory, nor keeps
            # it from the other clients for long
            self.skipTest("the writer needs a kernel client (async dirops)")
        # made by mount_b: mount_a must not know the directory's full
        # contents, or it answers ENOENT itself without any lease
        self.mount_b.run_shell(["mkdir", self.DIR])
        self.mount_b.run_shell(["touch"] + ["%s/exists-%d" % (self.DIR, i) for i in range(5)])
        self.mount_a.stat(self.DIR)

    def tearDown(self):
        self.config_rm("mds", "mds_null_dentry_lease_duration")
        super().tearDown()

    def _set_duration(self, secs):
        self.config_set("mds", "mds_null_dentry_lease_duration", secs)

    def _lookups(self):
        perf = self.fs.rank_asok(["perf", "dump", "mds_server"])
        return perf["mds_server"]["req_lookup_latency"]["avgcount"]

    def _cache_perf(self, name):
        """mds_cache counter; the lease gauges are set once a second"""
        return self.fs.rank_asok(["perf", "dump", "mds_cache"])["mds_cache"][name]

    def _names(self, prefix="missing", n=None):
        return ["%s-%d" % (prefix, i) for i in range(n or self.NAMES)]

    def _probe(self, names):
        """stat the missing names on mount_a, return how many lookups the MDS served"""
        before = self._lookups()
        out = self.mount_a.run_python(f"""
import errno, os
enoent = 0
for n in {names!r}:
    try:
        os.stat(os.path.join("{self.mount_a.mountpoint}", "{self.DIR}", n))
    except OSError as e:
        assert e.errno == errno.ENOENT, e
        enoent += 1
print(enoent)
""")
        self.assertEqual(int(out.strip()), len(names))
        n = self._lookups() - before
        log.info("probe of %d missing names: %d lookups", len(names), n)
        return n

    @contextlib.contextmanager
    def _writer(self, secs):
        """
        While the block runs (for secs seconds at least, plus the time
        _long_leases() may need to retry), mount_b creates and unlinks files
        in the directory, so mount_a mostly does not get Fs on it.  mount_b
        knows the whole directory and mostly holds Fx on it, so it sends no
        lookups, which would be counted with mount_a's.
        """
        path = "%s/%s" % (self.mount_b.mountpoint, self.DIR)
        # removing it stops the writer; it exists, so checking for it gives
        # mount_b no lease on a null dentry, which the tests would count
        started = "writer-started"
        flag = os.path.join(self.mount_b.mountpoint, started)
        writer = self.mount_b._run_python(f"""
import os, time
end = time.monotonic() + {secs} + {RETRIES * 2 * (DEFAULT_LEASE + 15)}
k = 0
open("{flag}", "w").close()
while time.monotonic() < end and os.path.exists("{flag}"):
    p = os.path.join("{path}", "tmp-%d" % k)
    os.close(os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644))
    os.unlink(p)
    k += 1
    time.sleep(0.2)
""")
        try:
            # starting the writer can take a while (e.g. in a netns); its
            # first creates must have taken Fs away from mount_a
            self.wait_until_true(lambda: self.mount_b.run_shell(["ls"]).stdout.getvalue().split().count(started),
                                 timeout=60)
            time.sleep(2)
            yield
        finally:
            self.mount_b.run_shell(["rm", "-f", started])
            # only now: vstart_runner closes stdin in wait(), and stdin-killer
            # kills the writer 5 s after that
            writer.wait()

    def _num_leases(self, mount):
        gid = int(mount.get_global_id())
        for s in self.fs.rank_tell(["session", "ls"]):
            if s["id"] == gid:
                return s["num_leases"]
        raise RuntimeError("no session for client.%d" % gid)

    def _probe_twice(self, wait, names=None):
        """probe, wait, probe again, with the writer running; lookups of both probes"""
        names = names or self._names()
        with self._writer(wait + 10):
            first = self._probe(names)
            time.sleep(wait)
            again = self._probe(names)
        self.assertGreaterEqual(first, len(names))
        return first, again

    def _fresh_names(self, n=None):
        """missing names this test has not looked up yet"""
        r = getattr(self, "_round", 0)
        self._round = r + 1
        return self._names("missing" if r == 0 else "retry%d" % r, n)

    def _leased_probe(self, n=None):
        """
        With the writer running, look up missing names that mount_a gets
        leases on, and return them.

        Now and then the directory's filelock is in SYNC for a moment and
        mount_a holds Fs: then the MDS gives no lease, as the client needs
        none.  If the probe met that, try again with new names.
        """
        for _ in range(RETRIES):
            names = self._fresh_names(n)
            before = self._num_leases(self.mount_a)
            self.assertGreaterEqual(self._probe(names), len(names))
            if self._num_leases(self.mount_a) - before >= len(names):
                return names
            log.info("no leases given (mount_a held Fs on the directory), again")
        self.fail("no leases given in %d tries" % RETRIES)

    def _long_leases(self, n=None):
        """
        With the writer running, look missing names up twice, the second
        time after the first, 30 s lease ended: the second lookup gets the
        long lease.  Return the names.  As in _leased_probe(), try again
        with new names if mount_a held Fs during the second lookup.
        """
        for _ in range(RETRIES):
            names = self._leased_probe(n)
            time.sleep(DEFAULT_LEASE + 5)
            given = self._cache_perf("long_null_dentry_leases_given")
            self.assertGreaterEqual(self._probe(names), len(names))
            if self._cache_perf("long_null_dentry_leases_given") - given >= len(names):
                return names
            log.info("no long leases given (mount_a held Fs on the directory), again")
        self.fail("no long leases given in %d tries" % RETRIES)

    def test_default_lease_expires(self):
        """
        Without the option a null dentry lease lasts 30 s: 30 s later every
        name is looked up again.
        """
        _, again = self._probe_twice(DEFAULT_LEASE + 5)
        self.assertGreaterEqual(again, self.NAMES)

    def test_long_lease_saves_lookups(self):
        """
        A name looked up again after its first lease ended gets the long
        lease: the client keeps answering for it itself after 30 s.
        """
        self._set_duration(300)
        with self._writer(2 * (DEFAULT_LEASE + 5) + 10):
            names = self._long_leases()
            self.wait_until_true(lambda: self._cache_perf("long_null_dentry_leases") >= self.NAMES,
                                 timeout=10)
            time.sleep(DEFAULT_LEASE + 5)
            self.assertLessEqual(self._probe(names), self.NAMES // 4)

    def test_first_lease_is_short(self):
        """
        A name looked up only once gets the 30 s lease even with the option
        set, so a create of it later finds no lease to revoke.
        """
        self._set_duration(300)
        given = self._cache_perf("long_null_dentry_leases_given")
        with self._writer(DEFAULT_LEASE + 30):
            names = self._leased_probe()
            leases = self._num_leases(self.mount_a)
            self.assertEqual(self._cache_perf("long_null_dentry_leases_given"), given)
            self.wait_until_true(lambda: self._cache_perf("dentry_leases") >= self.NAMES,
                                 timeout=10)
            # trim_client_leases() runs every mds_cache_trim_interval (1 s)
            self.wait_until_true(lambda: self._num_leases(self.mount_a) <= leases - self.NAMES,
                                 timeout=DEFAULT_LEASE + 15)
            for n in names[:5]:
                self.mount_b.run_shell(["touch", "%s/%s" % (self.DIR, n)])
                self.mount_a.stat("%s/%s" % (self.DIR, n))

    def test_long_lease_expires(self):
        """
        The long null dentry lease ends after the configured time: the names
        are looked up again, and the MDS drops the leases from the session.
        """
        dur = DEFAULT_LEASE + 10
        self._set_duration(dur)
        with self._writer(DEFAULT_LEASE + dur + 40):
            names = self._long_leases()
            leases = self._num_leases(self.mount_a)
            self.assertGreaterEqual(leases, self.NAMES)
            self.wait_until_true(lambda: self._cache_perf("long_null_dentry_leases") >= self.NAMES,
                                 timeout=10, period=1)
            held = self._cache_perf("long_null_dentry_leases")
            self.wait_until_true(lambda: self._num_leases(self.mount_a) <= leases - self.NAMES,
                                 timeout=dur + 15)
            self.wait_until_true(lambda: self._cache_perf("long_null_dentry_leases") <=
                                 held - self.NAMES, timeout=10, period=1)
            self.assertGreaterEqual(self._probe(names), self.NAMES)

    def test_duration_bounds(self):
        """
        The option takes 30 to 86400 s: a shorter lease than the 30 s of the
        first one makes no sense, and 86400 s keeps the lease length in ms
        within the 32 bits it is sent in.
        """
        for bad in (-1, 0, 10, 29.9, 86401, 10 ** 7):
            with self.assertRaises(CommandFailedError):
                self._set_duration(bad)
        self._set_duration(30)
        self._set_duration(86400)

    def test_create_revokes_long_lease(self):
        """
        Creating a name revokes the long null dentry lease other clients hold
        on it: they see the new file at once.
        """
        self._set_duration(300)
        with self._writer(DEFAULT_LEASE + 25):
            names = self._long_leases()
            for n in names[:5]:
                self.mount_b.run_shell(["touch", "%s/%s" % (self.DIR, n)])
                # no retry: the create waits for the lease to be revoked
                self.mount_a.stat("%s/%s" % (self.DIR, n))
            # the other names are still answered from their leases
            self.assertLessEqual(self._probe(names[5:]), len(names[5:]) // 4)

    def test_lease_duration_runtime_change(self):
        """
        Setting the option back to the default 30 s at runtime gives 30 s
        leases again, also to names that were looked up before.
        """
        self._set_duration(300)
        names = self._names()
        with self._writer(2 * (DEFAULT_LEASE + 5) + 10):
            self._probe(names)
            self._set_duration(DEFAULT_LEASE)
            time.sleep(DEFAULT_LEASE + 5)
            # this lookup would get the long lease with the option still set
            self.assertGreaterEqual(self._probe(names), self.NAMES)
            time.sleep(DEFAULT_LEASE + 5)
            self.assertGreaterEqual(self._probe(names), self.NAMES)

    def test_long_lease_renewed(self):
        """
        A kernel client renews a lease that it uses in the second half of its
        time; renewing a lease on a missing name gives it the long duration.
        """
        if not isinstance(self.mount_a, KernelMount):
            self.skipTest("only the kernel client renews dentry leases")
        dur = 60
        self._set_duration(dur)
        with self._writer(DEFAULT_LEASE + dur):
            for _ in range(RETRIES):
                names = self._leased_probe()
                # in the second half of the first, 30 s lease: renewed, for dur
                time.sleep(DEFAULT_LEASE * 2 / 3)
                given = self._cache_perf("long_null_dentry_leases_given")
                lookups = self._probe(names)
                # the client renews in the background; as in _long_leases(),
                # try again if mount_a held Fs and renewed nothing
                try:
                    self.wait_until_true(lambda: self._cache_perf("long_null_dentry_leases_given") -
                                         given >= self.NAMES, timeout=5, period=1)
                except TestTimeoutError:
                    log.info("no leases renewed (mount_a held Fs on the directory), again")
                    continue
                # after a 30 s lease from the renewal would have ended
                time.sleep(DEFAULT_LEASE + 20)
                lookups += self._probe(names)
                break
            else:
                self.fail("no leases renewed in %d tries" % RETRIES)
        self.assertLessEqual(lookups, self.NAMES // 2)

    def test_cut_off_holder(self):
        """
        A create of a name whose lease holder is cut off waits until the MDS
        marks the holder's session stale, not until the long lease ends.
        """
        session_timeout = 30   # the lowest the monitor allows
        self.fs.set_var("session_timeout", str(session_timeout))
        self._set_duration(session_timeout * 5)
        with self._writer(DEFAULT_LEASE + 5 + session_timeout * 3):
            names = self._long_leases(n=5)
            self.mount_a.suspend_netns()
            try:
                start = time.monotonic()
                self.mount_b.run_shell(["touch", "%s/%s" % (self.DIR, names[0])])
                waited = time.monotonic() - start
            finally:
                self.mount_a.resume_netns()
        log.info("create waited %.1f s for the cut off lease holder", waited)
        self.assertLess(waited, session_timeout * 2)


class TestClosedSessionLease(CephFSTestCase):
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 1

    def test_lease_of_closed_session(self):
        """
        That a libcephfs client does not use a lease on a null dentry that
        it got with an earlier session: the MDS forgot the lease with that
        session, and does not revoke it when the name is created.
        """
        # let the client open a new session after the eviction
        self.config_set("mds", "mds_session_blocklist_on_evict", False)
        top = os.path.join(self.mount_a.cephfs_mntpt or "/", "leases")
        proc = self.mount_a._run_python(f"""
import cephfs, os, threading, time

def mount():
    fs = cephfs.LibCephFS(conffile='')
    fs.conf_set('client_reconnect_stale', 'true')
    fs.mount(filesystem_name='{self.fs.name}'.encode())
    return fs

def create(fs, name):
    fs.close(fs.open('{top}/' + name, 'w', 0o644))

def missing(fs):
    n = 0
    for i in range(200):
        try:
            fs.stat('{top}/x%d' % i)
        except cephfs.ObjectNotFound:
            n += 1
    return n

a = mount()
writers = [mount() for _ in range(3)]
writers[0].mkdir('{top}', 0o755)

# the MDS gives leases while the others keep the client from getting Fs
stop = False
def churn(fs, who):
    k = 0
    while not stop:
        create(fs, '%d.%d' % (who, k))
        k += 1
threads = [threading.Thread(target=churn, args=(fs, i))
           for i, fs in enumerate(writers)]
for t in threads:
    t.start()
time.sleep(1)
assert missing(a) == 200
stop = True
for t in threads:
    t.join()

writers[0].mkdir('{top}/id.%d' % a.get_instance_id(), 0o755)
while True:
    try:
        writers[0].stat('{top}/evicted')
        break
    except cephfs.ObjectNotFound:
        time.sleep(0.5)
for _ in range(10):
    try:
        a.mkdir('{top}/new_session', 0o755)
        break
    except cephfs.Error:
        time.sleep(0.5)
for i in range(200):
    create(writers[0], 'x%d' % i)
print(missing(a), flush=True)
os._exit(0)
""", timeout=120)
        out = self.mount_a.run_shell(
            ["sh", "-c", "until ls -d leases/id.*; do sleep 1; done"],
            timeout=60)
        client = int(out.stdout.getvalue().strip().rpartition(".")[2])
        session, = [s for s in self.fs.rank_tell(["session", "ls"])
                    if s["id"] == client]
        self.assertGreater(session["num_leases"], 0)
        self.fs.rank_tell(["client", "evict", f"id={client}"])
        self.mount_a.run_shell(["mkdir", "leases/evicted"])
        proc.wait()
        self.assertEqual(int(proc.stdout.getvalue().strip()), 0,
                         "names answered from the lease of the closed session")
