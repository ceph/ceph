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
        w = chaos.parse_workloads("ioseqrec,rbd")
        self.assertEqual(w, {"ioseqrec", "rbd"})
        self.assertNotIn("ioseq", w)

    def test_unknown_name_refused(self):
        with self.assertRaises(SystemExit):
            chaos.parse_workloads("rados,iosqe")


if __name__ == "__main__":
    unittest.main()
