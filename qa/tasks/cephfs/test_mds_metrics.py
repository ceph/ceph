import os
import json
import time
import random
import logging
import errno

from collections import Counter

from teuthology.contextutil import safe_while, MaxWhileTries
from teuthology.exceptions import CommandFailedError
from tasks.cephfs.cephfs_test_case import CephFSTestCase

log = logging.getLogger(__name__)

class TestMetrics(CephFSTestCase):

    def _fs_perf_stats(self, *args):
        return self.get_ceph_cmd_stdout("fs", "perf", "stats", *args)

    def _enable_mgr_stats_plugin(self):
        return self.get_ceph_cmd_stdout("mgr", "module", "enable", "stats")

    def _disable_mgr_stats_plugin(self):
        return self.get_ceph_cmd_stdout("mgr", "module", "disable", "stats")

    def _do_spread_io_all_clients(self):
        # spread readdir I/O
        self.mount_a.run_shell(["find", "."])
        self.mount_b.run_shell(["find", "."])

    def _get_metrics(self, verifier_callback, trials, *args):
        metrics = None
        done = False
        with safe_while(sleep=1, tries=trials, action='wait for metrics') as proceed:
            while proceed():
                metrics = json.loads(self._fs_perf_stats(*args))
                done = verifier_callback(metrics)
                if done:
                    break
        return done, metrics

    def verify_mds_metrics(self, active_mds_count=1, client_count=1, ranks=[], mul_fs=[]):
        def verify_metrics_cbk(metrics):
            mds_metrics = metrics['metrics']
            if not len(mds_metrics) == active_mds_count + 1: # n active mdss + delayed set
                return False
            fs_status = self.fs.status()
            nonlocal ranks, mul_fs
            if not ranks:
                if not mul_fs:
                    mul_fs = [self.fs.id]
                for filesystem in mul_fs:
                    ranks = set([info['rank'] for info in fs_status.get_ranks(filesystem)])
            for rank in ranks:
                r = mds_metrics.get("mds.{}".format(rank), None)
                if not r or not len(mds_metrics['delayed_ranks']) == 0:
                    return False
            for item in mul_fs:
                key = fs_status.get_fsmap(item)['mdsmap']['fs_name']
                global_metrics = metrics['global_metrics'].get(key, {})
                client_metadata = metrics['client_metadata'].get(key, {})
                if not len(global_metrics) >= client_count or not len(client_metadata) >= client_count:
                    return False
            return True
        return verify_metrics_cbk

    def tearDown(self):
        self._disable_mgr_stats_plugin()
        super(TestMetrics, self).tearDown()

class TestMDSMetrics(TestMetrics):
    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 3
    TEST_DIR_PREFIX = "test_mds_metrics"

    def setUp(self):
        super(TestMDSMetrics, self).setUp()
        self._start_with_single_active_mds()
        self._enable_mgr_stats_plugin()

    def _start_with_single_active_mds(self):
        curr_max_mds = self.fs.get_var('max_mds')
        if curr_max_mds > 1:
            self.fs.shrink(1)

    def _spread_directory_on_all_ranks(self, fscid):
        fs_status = self.fs.status()
        ranks = set([info['rank'] for info in fs_status.get_ranks(fscid)])
        # create a per-rank pinned directory
        for rank in ranks:
            dirname = "{0}_{1}".format(TestMDSMetrics.TEST_DIR_PREFIX, rank)
            self.mount_a.run_shell(["mkdir", dirname])
            self.mount_a.setfattr(dirname, "ceph.dir.pin", str(rank))
            log.info("pinning directory {0} to rank {1}".format(dirname, rank))
            for i in range(16):
                filename = "{0}.{1}".format("test", i)
                self.mount_a.write_n_mb(os.path.join(dirname, filename), 1)

    def _do_spread_io(self):
        # spread readdir I/O
        self.mount_b.run_shell(["find", "."])

    def _cleanup_test_dirs(self):
        dirnames = self.mount_a.run_shell(["ls"]).stdout.getvalue()
        for dirname in dirnames.split("\n"):
            if dirname.startswith(TestMDSMetrics.TEST_DIR_PREFIX):
                log.info("cleaning directory {}".format(dirname))
                self.mount_a.run_shell(["rm", "-rf", dirname])

    def _extract_mds_cpu_entries(self, metrics):
        global_metrics = metrics['global_metrics'].get(self.fs.name, {})
        cpu_metrics = global_metrics.get('mds_cpu_usage', [])
        entries = []
        for entry in cpu_metrics:
            percent = entry['counters'].get('percent_core_sum',
                                            entry['counters'].get('percent'))
            entries.append((entry['labels']['rank'], percent))
        return sorted(entries)

    def _extract_rank_perf_entries(self, perf_dump):
        cpu_entries = []
        open_entries = []
        for entry in perf_dump.get('mds_rank_perf', []):
            labels = entry.get('labels', {})
            counters = entry.get('counters', {})
            rank = labels.get('rank', 'unknown')
            percent = counters.get('cpu_usage', counters.get('percent_core_sum', counters.get('percent', 0)))
            open_requests = counters.get('open_requests', counters.get('count', 0))
            cpu_entries.append((rank, percent))
            open_entries.append((rank, open_requests))
        return sorted(cpu_entries), sorted(open_entries)

    def _get_rank_perf_entries_via_asok(self, rank=0):
        mds_info = self.fs.get_rank(rank=rank)
        mds_name = mds_info['name']
        counter_dump = self.fs.mds_asok(['counter', 'dump'], mds_id=mds_name)
        return self._extract_rank_perf_entries(counter_dump)

    def _wait_for_mds_rank_metrics(self, expected_count, rank=0, tries=30):
        cpu_entries = []
        open_entries = []
        action = f"wait for {expected_count} rank perf metrics entries (rank {rank})"
        with safe_while(sleep=1, tries=tries, action=action) as proceed:
            while proceed():
                cpu_entries, open_entries = self._get_rank_perf_entries_via_asok(rank=rank)
                if len(cpu_entries) >= expected_count and len(open_entries) >= expected_count:
                    return cpu_entries, open_entries
        raise RuntimeError(f"Failed to fetch {expected_count} rank perf metrics entries "
                           f"(rank {rank}); last entries: {cpu_entries!r}, {open_entries!r}")

    # basic check to verify if we get back metrics from each active mds rank

    def test_metrics_from_rank(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

    def test_metrics_post_client_disconnection(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        self.mount_a.umount_wait()

        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED - 1), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

    def test_metrics_mds_grow(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # grow the mds cluster
        self.fs.grow(2)

        fscid = self.fs.id
        # spread directory per rank
        self._spread_directory_on_all_ranks(fscid)

        # spread some I/O
        self._do_spread_io()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        valid, metrics = self._get_metrics(self.verify_mds_metrics(
            active_mds_count=2, client_count=TestMDSMetrics.CLIENTS_REQUIRED) , 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # cleanup test directories
        self._cleanup_test_dirs()

    def test_metrics_mds_grow_and_shrink(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # grow the mds cluster
        self.fs.grow(2)

        fscid = self.fs.id
        # spread directory per rank
        self._spread_directory_on_all_ranks(fscid)

        # spread some I/O
        self._do_spread_io()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(active_mds_count=2, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # shrink mds cluster
        self.fs.shrink(1)

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # cleanup test directories
        self._cleanup_test_dirs()

    def test_delayed_metrics(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # grow the mds cluster
        self.fs.grow(2)

        fscid = self.fs.id
        # spread directory per rank
        self._spread_directory_on_all_ranks(fscid)

        # spread some I/O
        self._do_spread_io()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(active_mds_count=2, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # do not give this mds any chance
        delayed_rank = 1
        mds_id_rank0 = self.fs.get_rank(rank=0)['name']
        mds_id_rank1 = self.fs.get_rank(rank=1)['name']

        self.fs.set_inter_mds_block(True, mds_id_rank0, mds_id_rank1)

        def verify_delayed_metrics(metrics):
            mds_metrics = metrics['metrics']
            r = mds_metrics.get("mds.{}".format(delayed_rank), None)
            if not r or not delayed_rank in mds_metrics['delayed_ranks']:
                return False
            return True
        # validate
        valid, metrics = self._get_metrics(verify_delayed_metrics, 30)
        log.debug("metrics={0}".format(metrics))

        self.assertTrue(valid)
        self.fs.set_inter_mds_block(False, mds_id_rank0, mds_id_rank1)

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(active_mds_count=2, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # cleanup test directories
        self._cleanup_test_dirs()

    def test_mds_perf_metrics(self):
        # Trigger some I/O so that CPU metrics are sampled
        self._do_spread_io_all_clients()

        cpu_entries, open_entries = self._wait_for_mds_rank_metrics(expected_count=1, rank=0, tries=30)
        self.assertEqual(len(cpu_entries), 1, cpu_entries)
        self.assertEqual(cpu_entries[0][0], '0')
        self.assertEqual(len(open_entries), 1, open_entries)
        self.assertEqual(open_entries[0][0], '0')

        # Grow the MDS cluster to include a second active rank
        self.fs.grow(2)

        fscid = self.fs.id
        self._spread_directory_on_all_ranks(fscid)
        self._do_spread_io_all_clients()

        cpu_entries, open_entries = self._wait_for_mds_rank_metrics(expected_count=2, rank=0, tries=30)
        self.assertEqual(len(cpu_entries), 2, cpu_entries)
        self.assertEqual(sorted(rank for rank, _ in cpu_entries), ['0', '1'])
        self.assertEqual(len(open_entries), 2, open_entries)
        self.assertEqual(sorted(rank for rank, _ in open_entries), ['0', '1'])

        # Cleanup: remove directories and shrink back to a single MDS
        self._cleanup_test_dirs()
        self.fs.shrink(1)

    def test_query_mds_filter(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # grow the mds cluster
        self.fs.grow(2)

        fscid = self.fs.id
        # spread directory per rank
        self._spread_directory_on_all_ranks(fscid)

        # spread some I/O
        self._do_spread_io()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(active_mds_count=2, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        filtered_mds = 1
        def verify_filtered_mds_rank_metrics(metrics):
        # checks if the metrics has only client_metadata and
        # global_metrics filtered using --mds_rank=1
            global_metrics = metrics['global_metrics'].get(self.fs.name, {})
            client_metadata = metrics['client_metadata'].get(self.fs.name, {})
            mds_metrics = metrics['metrics']
            if len(mds_metrics) != 2 or f"mds.{filtered_mds}" not in mds_metrics:
                return False
            if len(global_metrics) > TestMDSMetrics.CLIENTS_REQUIRED or\
                    len(client_metadata) > TestMDSMetrics.CLIENTS_REQUIRED:
                return False
            if len(set(global_metrics) - set(mds_metrics[f"mds.{filtered_mds}"])) or\
                    len(set(client_metadata) - set(mds_metrics[f"mds.{filtered_mds}"])):
                return False
            return True
        # initiate a new query with `--mds_rank` filter and validate if
        # we get metrics *only* from that mds.
        valid, metrics = self._get_metrics(verify_filtered_mds_rank_metrics, 30,
                                           f'--mds_rank={filtered_mds}')
        log.debug(f"metrics={metrics}")
        self.assertTrue(valid, "Incorrect 'ceph fs perf stats' output"
                        f" with filter '--mds_rank={filtered_mds}'")

    def test_query_client_filter(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        mds_metrics = metrics['metrics']
        # pick an random client
        client = random.choice(list(mds_metrics['mds.0'].keys()))
        # could have used regex to extract client id
        client_id = (client.split(' ')[0]).split('.')[-1]

        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=1), 30, '--client_id={}'.format(client_id))
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

    def test_query_client_ip_filter(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        client_matadata = metrics['client_metadata'][self.fs.name]
        # pick an random client
        client = random.choice(list(client_matadata.keys()))
        # get IP of client to use in filter
        client_ip = client_matadata[client]['IP']

        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=1), 30, '--client_ip={}'.format(client_ip))
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # verify IP from output with filter IP
        for i in metrics['client_metadata'][self.fs.name]:
            self.assertEqual(client_ip, metrics['client_metadata'][self.fs.name][i]['IP'])

    def test_query_mds_and_client_filter(self):
        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        # grow the mds cluster
        self.fs.grow(2)

        fscid = self.fs.id
        # spread directory per rank
        self._spread_directory_on_all_ranks(fscid)

        # spread some I/O
        self._do_spread_io_all_clients()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(active_mds_count=2, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

        mds_metrics = metrics['metrics']

        # pick an random client
        client = random.choice(list(mds_metrics['mds.1'].keys()))
        # could have used regex to extract client id
        client_id = (client.split(' ')[0]).split('.')[-1]
        filtered_mds = 1
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=1, ranks=[filtered_mds]),
            30, '--mds_rank={}'.format(filtered_mds), '--client_id={}'.format(client_id))
        log.debug("metrics={0}".format(metrics))
        self.assertTrue(valid)

    def test_for_invalid_mds_rank(self):
        invalid_mds_rank = "1,"
        # try, 'fs perf stat' command with invalid mds_rank
        try:
            self.run_ceph_cmd("fs", "perf", "stats", "--mds_rank", invalid_mds_rank)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise
        else:
            raise RuntimeError("expected the 'fs perf stat' command to fail for invalid mds_rank")

    def test_for_invalid_client_id(self):
        invalid_client_id = "abcd"
        # try, 'fs perf stat' command with invalid client_id
        try:
            self.run_ceph_cmd("fs", "perf", "stats", "--client_id", invalid_client_id)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise
        else:
            raise RuntimeError("expected the 'fs perf stat' command to fail for invalid client_id")

    def test_for_invalid_client_ip(self):
        invalid_client_ip = "1.2.3"
        # try, 'fs perf stat' command with invalid client_ip
        try:
            self.run_ceph_cmd("fs", "perf", "stats", "--client_ip", invalid_client_ip)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise
        else:
            raise RuntimeError("expected the 'fs perf stat' command to fail for invalid client_ip")

    def test_perf_stats_stale_metrics(self):
        """
        That `ceph fs perf stats` doesn't output stale metrics after the rank0 MDS failover
        """
        # validate
        valid, metrics = self._get_metrics(self.verify_mds_metrics(
            active_mds_count=1, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
        log.debug(f'metrics={metrics}')
        self.assertTrue(valid)

        # mount_a and mount_b are the clients mounted for TestMDSMetrics. So get their
        # entries from the global_metrics.
        client_a_name = f'client.{self.mount_a.get_global_id()}'
        client_b_name = f'client.{self.mount_b.get_global_id()}'

        global_metrics = metrics['global_metrics']
        client_a_metrics = global_metrics[self.fs.name][client_a_name]
        client_b_metrics = global_metrics[self.fs.name][client_b_name]

        # fail rank0 mds
        self.fs.rank_fail(rank=0)

        # Wait for rank0 up:active state
        self.fs.wait_for_state('up:active', rank=0, timeout=30)

        fscid = self.fs.id

        # spread directory per rank
        self._spread_directory_on_all_ranks(fscid)

        # spread some I/O
        self._do_spread_io_all_clients()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        try:
            valid, metrics_new = self._get_metrics(self.verify_mds_metrics(
                active_mds_count=1, client_count=TestMDSMetrics.CLIENTS_REQUIRED), 30)
            log.debug(f'metrics={metrics_new}')
            self.assertTrue(valid)

            client_metadata = metrics_new['client_metadata']
            client_a_metadata = client_metadata.get(self.fs.name, {}).get(client_a_name, {})
            client_b_metadata = client_metadata.get(self.fs.name, {}).get(client_b_name, {})

            global_metrics = metrics_new['global_metrics']
            client_a_metrics_new = global_metrics.get(self.fs.name, {}).get(client_a_name, {})
            client_b_metrics_new = global_metrics.get(self.fs.name, {}).get(client_b_name, {})

            # the metrics should be different for the test to succeed.
            self.assertTrue(client_a_metadata and client_b_metadata and
                            client_a_metrics_new and client_b_metrics_new and
                            (client_a_metrics_new != client_a_metrics) and
                            (client_b_metrics_new != client_b_metrics),
                            "Invalid 'ceph fs perf stats' metrics after rank0 mds failover")
        except MaxWhileTries:
            raise RuntimeError("Failed to fetch 'ceph fs perf stats' metrics")
        finally:
            # cleanup test directories
            self._cleanup_test_dirs()

    def _client_counter_label_sets(self, counter_dump):
        # one (client, rank) pair for each per-client counter set
        key = f"mds_client_metrics-{self.fs.name}"
        return [(c['labels']['client'], c['labels']['rank'])
                for c in counter_dump.get(key, [])]

    def _clients_with_counters_for_rank(self, counter_dump, rank):
        return set(client for client, r in self._client_counter_label_sets(counter_dump)
                   if r == str(rank))

    def _num_clients(self, counter_dump):
        return counter_dump['mds_client_metrics'][0]['counters']['num_clients']

    def _assert_no_stale_client_counters(self, counter_dump):
        # num_clients counts the {client, rank} pairs that rank 0 tracks, and
        # only a tracked pair has a counter set, so any set beyond that count
        # is stale
        label_sets = self._client_counter_label_sets(counter_dump)
        num_clients = self._num_clients(counter_dump)
        log.debug(f"num_clients={num_clients}, per-client counter sets={label_sets}")
        duplicates = [s for s, n in Counter(label_sets).items() if n > 1]
        self.assertEqual(duplicates, [],
                         f"duplicate per-client counter sets: {duplicates}")
        self.assertLessEqual(len(label_sets), num_clients,
                             f"{len(label_sets)} per-client counter sets for "
                             f"{num_clients} tracked clients: {label_sets}")

    def test_client_counters_after_rank_failover(self):
        """
        That a failover of a non-zero rank leaves no stale or duplicate
        per-client counter sets in rank 0's counter dump, and that a rank
        which stops for good leaves none of its sets behind
        """
        clients = {f'client.{self.mount_a.get_global_id()}',
                   f'client.{self.mount_b.get_global_id()}'}

        # grow the mds cluster and give both clients a session on rank 1
        self.fs.grow(2)
        self._spread_directory_on_all_ranks(self.fs.id)

        try:
            with safe_while(sleep=1, tries=60,
                            action='wait for rank 1 client counters') as proceed:
                while proceed():
                    self._do_spread_io_all_clients()
                    dump = self.fs.rank_tell(["counter", "dump"])
                    if clients <= self._clients_with_counters_for_rank(dump, 1):
                        break
        except MaxWhileTries:
            self.fail(f"not every client in {sorted(clients)} has rank 1 counters: "
                      f"{self._client_counter_label_sets(dump)}")
        self._assert_no_stale_client_counters(dump)

        # fail rank 1 over to the standby
        gid = self.fs.get_rank(rank=1)['gid']
        self.fs.rank_fail(rank=1)
        self.fs.wait_for_state('up:active', rank=1, timeout=60)
        self.assertNotEqual(self.fs.get_rank(rank=1)['gid'], gid)

        # rank 0 culled rank 1's clients before rank 1 went active again, so a
        # set left from the old rank 1 is a surplus set even before the new
        # rank 1 reports, and a duplicate after
        try:
            with safe_while(sleep=1, tries=60,
                            action='wait for rank 1 client counters after failover') as proceed:
                while proceed():
                    self._do_spread_io_all_clients()
                    dump = self.fs.rank_tell(["counter", "dump"])
                    if clients <= self._clients_with_counters_for_rank(dump, 1):
                        break
        except MaxWhileTries:
            self.fail(f"not every client in {sorted(clients)} has rank 1 counters "
                      f"after the failover: {self._client_counter_label_sets(dump)}")
        self._assert_no_stale_client_counters(dump)

        # stop rank 1 for good; its clients' sets must go away too
        self._cleanup_test_dirs()
        self.fs.shrink(1)
        try:
            with safe_while(sleep=1, tries=30,
                            action='wait for rank 1 client counters to go away') as proceed:
                while proceed():
                    dump = self.fs.rank_tell(["counter", "dump"])
                    if not self._clients_with_counters_for_rank(dump, 1):
                        break
        except MaxWhileTries:
            self.fail(f"rank 1 client counters remain after shrinking: "
                      f"{self._client_counter_label_sets(dump)}")
        self._assert_no_stale_client_counters(dump)

    def test_non_existing_mds_rank(self):
        def verify_filtered_metrics(metrics):
        # checks if the metrics has non empty client_metadata and global_metrics
            if metrics['client_metadata'].get(self.fs.name, {})\
              or metrics['global_metrics'].get(self.fs.name, {}):
                return True
            return False

        try:
            # validate
            filter_rank = random.randint(1, 10)
            valid, metrics = self._get_metrics(verify_filtered_metrics, 30,
                                               '--mds_rank={}'.format(filter_rank))
            log.info(f'metrics={metrics}')
            self.assertFalse(valid, "Fetched 'ceph fs perf stats' metrics using nonexistent MDS rank")
        except MaxWhileTries:
            # success
            pass

class TestMultiFSMetrics(TestMetrics):
    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 2
    REQUIRE_BACKUP_FILESYSTEM = True
    TEST_DIR_PREFIX = "test_multifs_metrics"

    def setUp(self):
        super(TestMultiFSMetrics, self).setUp()
        self.fs1 = self.fs
        self.fs2 = self.backup_fs
        self.mount_b.umount_wait() # fs1 was on mount_b as per CephFSTestCase
        self.mount_b.mount_wait(cephfs_name=self.fs2.name)
        self._enable_mgr_stats_plugin()

    def _spread_directory_on_all_mounts(self):
        for m in range(0, self.CLIENTS_REQUIRED):
            dirname = f"{self.TEST_DIR_PREFIX}_{m}"
            self.mounts[m].run_shell(["mkdir", dirname])
            for i in range(16):
                filename = "{0}.{1}".format("test", i)
                self.mounts[m].write_n_mb(os.path.join(dirname, filename), 1)

    def _cleanup_test_dirs(self):
        for m in range(0, self.CLIENTS_REQUIRED):
            dirnames = self.mounts[m].run_shell(["ls"]).stdout.getvalue()
            for dirname in dirnames.split("\n"):
                if dirname.startswith(self.TEST_DIR_PREFIX):
                    log.info("cleaning directory {}".format(dirname))
                    self.mounts[m].run_shell(["rm", "-rf", dirname])

    def test_client_metrics_and_metadata(self):
        # do some I/O on fs1
        self.mount_a.write_n_mb("pad.bin", 1)
        self.mount_a.write_n_mb("test.bin", 2)
        self.mount_a.path_to_ino("test.bin")
        self.mount_a.create_files()

        # do some I/O on fs2
        self.mount_b.write_n_mb("test.bin", 1)
        self.mount_b.path_to_ino("test.bin")
        self.mount_b.create_files()

        fscid_list = [self.fs1.id, self.fs2.id]

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=2, mul_fs=fscid_list), 30)
        log.debug(f"metrics={metrics}")
        self.assertTrue(valid)

        client_metadata_a = metrics['client_metadata'][f'{self.fs1.name}']
        client_metadata_b = metrics['client_metadata'][f'{self.fs2.name}']

        for i in client_metadata_a:
            if not (client_metadata_a[i]['hostname']):
                raise RuntimeError(f"hostname of {self.fs1.name} not found!")
            if not (client_metadata_a[i]['valid_metrics']):
                raise RuntimeError(f"valid_metrics of {self.fs1.name} not found!")

        for i in client_metadata_b:
            if not (client_metadata_b[i]['hostname']):
                raise RuntimeError(f"hostname of {self.fs2.name} not found!")
            if not (client_metadata_b[i]['valid_metrics']):
                raise RuntimeError(f"valid_metrics of {self.fs2.name} not found!")
        self._cleanup_test_dirs()

    def test_perf_stats_stale_metrics_with_multiple_filesystem(self):
        # do some I/O on fs1
        self.mount_a.write_n_mb("test.bin", 1)
        self.mount_a.path_to_ino("test.bin")
        self.mount_a.create_files()

        # do some I/O on fs2
        self.mount_b.write_n_mb("pad.bin", 1)
        self.mount_b.write_n_mb("test.bin", 2)
        self.mount_b.path_to_ino("test.bin")
        self.mount_b.create_files()

        fscid_list = [self.fs1.id, self.fs2.id]

        # validate
        valid, metrics = self._get_metrics(
            self.verify_mds_metrics(client_count=2, mul_fs=fscid_list), 30)
        log.debug(f"metrics={metrics}")
        self.assertTrue(valid)

        # get mounted client's entries from the global_metrics.
        client_b_name = f'client.{self.mount_b.get_global_id()}'
        global_metrics = metrics['global_metrics']
        client_b_metrics = global_metrics.get(self.fs2.name, {}).get(client_b_name, {})

        # fail active mds of fs2 (the filesystem created secondly).
        fs2_mds = self.fs2.get_active_names()[0]
        self.mds_cluster.mds_fail(fs2_mds)
        self.fs2.wait_for_state('up:active', rank=0, timeout=30)

        # spread directory per rank
        self._spread_directory_on_all_mounts()

        # spread some I/O
        self._do_spread_io_all_clients()

        # wait a bit for mgr to get updated metrics
        time.sleep(5)

        # validate
        try:
            valid, metrics_new = self._get_metrics(
                self.verify_mds_metrics(client_count=2, mul_fs=fscid_list), 30)
            log.debug(f'metrics={metrics_new}')
            self.assertTrue(valid)

            client_metadata = metrics_new['client_metadata']
            client_b_metadata = client_metadata.get(self.fs2.name, {}).get(client_b_name, {})

            global_metrics = metrics_new['global_metrics']
            client_b_metrics_new = global_metrics.get(self.fs2.name, {}).get(client_b_name, {})

            # the metrics should be different for the test to succeed.
            self.assertTrue(client_b_metadata and client_b_metrics_new
                            and (client_b_metrics_new != client_b_metrics),
                            "Invalid 'ceph fs perf stats' metrics after"
                            f" rank0 mds of {self.fs2.name} failover")
        except MaxWhileTries:
            raise RuntimeError("Failed to fetch `ceph fs perf stats` metrics")
        finally:
            # cleanup test directories
            self._cleanup_test_dirs()
