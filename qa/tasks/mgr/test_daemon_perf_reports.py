"""
Check that the perf counters OSDs and mons report to ceph-mgr (MMgrOpen /
MMgrReport, handled by DaemonServer) arrive intact: the schema the mgr exposes
to modules matches the daemon's own "perf schema", the values follow the
daemon's "perf dump", and mgr_stats_threshold limits what the daemons send.
"""

import json
import logging

from .mgr_test_case import MgrTestCase

log = logging.getLogger(__name__)

# From src/common/perf_counters.h
PERFCOUNTER_HISTOGRAM = 0x10
PRIO_USEFUL = 5
PRIO_CRITICAL = 10


class TestDaemonPerfReports(MgrTestCase):
    MGRS_REQUIRED = 1

    def setUp(self):
        super(TestDaemonPerfReports, self).setUp()
        self.setup_mgrs()
        # cli_api exposes the MgrModule API used by every module that reads
        # daemon counters (prometheus, influx, telegraf, ...) as
        # "ceph mgr cli <method>".
        self._load_module("cli_api")
        mons = json.loads(self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "mon", "dump", "--format=json"))["mons"]
        self.mon_id = mons[0]["name"]

    def tearDown(self):
        self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "config", "rm", "mgr", "mgr_stats_threshold")
        super(TestDaemonPerfReports, self).tearDown()

    def _mgr_cli(self, *args):
        return json.loads(self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "mgr", "cli", *args))

    def _mgr_schema(self, svc_type, svc_id):
        """
        The unlabeled counters the mgr knows for one daemon, as
        {path: (type, priority)}.
        """
        schema = self._mgr_cli("get_unlabeled_perf_schema", svc_type, svc_id)
        counters = schema.get("{0}.{1}".format(svc_type, svc_id), {})
        return {path: (c["type"], c["priority"])
                for path, c in counters.items()
                # the daemon's "perf schema" leaves histograms out
                if not c["type"] & PERFCOUNTER_HISTOGRAM}

    def _daemon_schema(self, svc_type, svc_id, threshold):
        """
        The unlabeled counters the daemon itself reports at or above
        threshold, as {path: type}, keyed by the same "<logger>.<counter>"
        path the mgr uses.
        """
        schema = json.loads(self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "tell", "{0}.{1}".format(svc_type, svc_id), "perf", "schema"))
        return {"{0}.{1}".format(logger, name): c["type"]
                for logger, counters in schema.items()
                for name, c in counters.items()
                if c["priority"] >= threshold}

    def _daemon_value(self, svc_type, svc_id, logger, counter):
        dump = json.loads(self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "tell", "{0}.{1}".format(svc_type, svc_id), "perf", "dump",
            logger, counter))
        return dump[logger][counter]

    def _mgr_value(self, svc_type, svc_id, path):
        latest = self._mgr_cli("get_latest_unlabeled_counter",
                               svc_type, svc_id, path)
        point = latest.get(path)
        return point[1] if point else None

    def _wait_for_schema(self, svc_type, svc_id, threshold):
        """
        Wait until the mgr exposes exactly the daemon's counters at or above
        threshold, with the types the daemon declared (the mgr decodes each
        report according to those types).

        Priorities are only checked against the threshold: the mgr keeps a
        single schema entry per counter path for all daemons, so for a path
        that several daemon types report (e.g. rocksdb.*, which the mons
        raise in priority) it shows the priority of the first declarer.
        """
        def matches():
            # Read both sides each time: a daemon can add loggers at runtime
            expected = self._daemon_schema(svc_type, svc_id, threshold)
            self.assertTrue(expected)
            mgr = self._mgr_schema(svc_type, svc_id)
            got = {path: tp for path, (tp, _) in mgr.items()}
            if got != expected:
                log.info("{0}.{1}: mgr is missing {2}, has extra {3}, "
                         "type differs for {4}".format(
                             svc_type, svc_id,
                             sorted(set(expected) - set(got)),
                             sorted(set(got) - set(expected)),
                             sorted(p for p in set(got) & set(expected)
                                    if got[p] != expected[p])))
                return False
            return True

        # Daemons report every mgr_stats_period (5s by default)
        self.wait_until_true(matches, timeout=60)

    def test_osd_schema(self):
        """
        The mgr exposes exactly the OSD counters at or above
        mgr_stats_threshold, with the type the OSD declared.
        """
        self._wait_for_schema("osd", "0", PRIO_USEFUL)

    def test_mon_schema(self):
        self._wait_for_schema("mon", self.mon_id, PRIO_USEFUL)

    def test_values_follow_daemon(self):
        """
        A counter's latest value in the mgr catches up with what the daemon
        reports, and never runs ahead of it.
        """
        # Every change to the config-key store is a paxos commit on the mons
        for i in range(3):
            self.mgr_cluster.mon_manager.raw_cluster_cmd(
                "config-key", "set", "test_daemon_perf_reports", str(i))
        self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "config-key", "rm", "test_daemon_perf_reports")

        before = self._daemon_value("mon", self.mon_id, "paxos", "commit")
        self.assertGreater(before, 0)

        def caught_up():
            value = self._mgr_value("mon", self.mon_id, "paxos.commit")
            log.info("paxos.commit: mon {0}, mgr {1}".format(before, value))
            return value is not None and value >= before
        self.wait_until_true(caught_up, timeout=60)

        after = self._daemon_value("mon", self.mon_id, "paxos", "commit")
        self.assertLessEqual(
            self._mgr_value("mon", self.mon_id, "paxos.commit"), after)

    def test_stats_threshold(self):
        """
        Raising mgr_stats_threshold makes the daemons send only their
        critical counters.
        """
        self.assertIn("paxos.commit", self._mgr_schema("mon", self.mon_id))

        self.mgr_cluster.mon_manager.raw_cluster_cmd(
            "config", "set", "mgr", "mgr_stats_threshold", str(PRIO_CRITICAL))
        # Counters a daemon undeclares stay in the mgr's view of its current
        # session, so start from a fresh session to see only what the
        # daemons send under the new threshold.
        self.mgr_cluster.mgr_fail()
        self.wait_until_true(
            lambda: self.mgr_cluster.get_mgr_map()["available"], timeout=60)

        self._wait_for_schema("osd", "0", PRIO_CRITICAL)
        self._wait_for_schema("mon", self.mon_id, PRIO_CRITICAL)
        for svc_type, svc_id in (("osd", "0"), ("mon", self.mon_id)):
            for path, (_, prio) in self._mgr_schema(svc_type, svc_id).items():
                self.assertGreaterEqual(prio, PRIO_CRITICAL, path)
        self.assertIn("osd.op", self._mgr_schema("osd", "0"))
        self.assertNotIn("paxos.commit", self._mgr_schema("mon", self.mon_id))
