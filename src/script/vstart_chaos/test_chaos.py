#!/usr/bin/env python3
# python3 -m unittest -v test_chaos (from this directory)
import os
import sys
import unittest

os.environ.setdefault("CEPH_BUILD", "/nonexistent")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import chaos  # noqa: E402


class WorkloadNames(unittest.TestCase):
    def test_names_match_whole(self):
        w = chaos.parse_workloads("ioseqsdrec,radossd")
        self.assertEqual(w, {"ioseqsdrec", "radossd"})
        self.assertNotIn("ioseq", w)
        self.assertNotIn("ioseqsd", w)
        self.assertNotIn("rados", w)

    def test_unknown_name_refused(self):
        with self.assertRaises(SystemExit):
            chaos.parse_workloads("rados,iosqe")


class InjectionBudget(unittest.TestCase):
    def test_no_injecting_workload(self):
        self.assertEqual(chaos.injection_budget(True, 1, 1, {"rados", "ioseqsd"}), 1)
        self.assertEqual(chaos.injection_budget(False, 0, 1, {"rados"}), 1)

    def test_ec_m1_refused(self):
        # k=2 m=1: the injected read error and one OSD out leave one shard
        with self.assertRaises(SystemExit):
            chaos.injection_budget(True, 1, 1, {"ioseqsdrec"})

    def test_replicated_refused(self):
        with self.assertRaises(SystemExit):
            chaos.injection_budget(False, 0, 1, {"ioseqrec"})

    def test_ec_keeps_one_shard(self):
        self.assertEqual(chaos.injection_budget(True, 2, 2, {"ioseqrec"}), 1)
        self.assertEqual(chaos.injection_budget(True, 3, 3, {"ioseqsdrec", "rados"}), 2)


if __name__ == "__main__":
    unittest.main()
