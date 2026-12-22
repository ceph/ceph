# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.
"""
Unit tests for check-kclient-features.py.

They use small headers written here, and the two Ceph headers of this tree.
They do not use the network.

Run with:
    python3 -m unittest -v src/script/test_check_kclient_features.py
"""
import importlib.util
import io
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location(
    "check_kclient_features", HERE / "check-kclient-features.py")
ckf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ckf)

CEPH_FEATURES = """
// The first 5 bits are reserved for old ceph releases.
#define CEPHFS_FEATURE_JEWEL                5
#define CEPHFS_FEATURE_KRAKEN               6
#define CEPHFS_FEATURE_LUMINOUS             7
#define CEPHFS_FEATURE_MIMIC                8
#define CEPHFS_FEATURE_MULTI_RECONNECT      12
#define CEPHFS_FEATURE_NAUTILUS             12
#define CEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK  21
#define CEPHFS_FEATURE_CHARMAP              22
#define CEPHFS_FEATURE_BLOCKDIFF            23
#define CEPHFS_FEATURE_MAX                  23

#define CEPHFS_FEATURES_ALL {		\\
  0, 1, 2, 3, 4,			\\
  CEPHFS_FEATURE_JEWEL,			\\
}
"""

CEPH_METRICS = """
enum ClientMetricType {
  CLIENT_METRIC_TYPE_CAP_INFO,
  CLIENT_METRIC_TYPE_READ_LATENCY,
  CLIENT_METRIC_TYPE_WRITE_LATENCY, // a comment
};
"""

KERNEL_METRICS = """
enum ceph_metric_type {
	CLIENT_METRIC_TYPE_CAP_INFO,
	CLIENT_METRIC_TYPE_READ_LATENCY,
	CLIENT_METRIC_TYPE_WRITE_LATENCY,

	CLIENT_METRIC_TYPE_MAX = CLIENT_METRIC_TYPE_WRITE_LATENCY,
};
"""


def kernel_features(entries, supported):
    return ("/* a comment, with CEPHFS_FEATURE_FOO = 99 in it */\n"
            "enum unrelated { A = HZ, B };\n"
            "enum ceph_feature_type {\n" + entries + "};\n"
            "#define CEPHFS_FEATURES_CLIENT_SUPPORTED {\t\\\n" +
            supported + "}\n")


# what the kernel had before Linux 7.1
KERNEL_GOOD = kernel_features(
    "\tCEPHFS_FEATURE_MIMIC = 8,\n"
    "\tCEPHFS_FEATURE_MULTI_RECONNECT = 12,\n"
    "\tCEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK = 21,\n"
    "\tCEPHFS_FEATURE_MAX = CEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK,\n",
    "\t0, 1, 2, 3, 4, 5, 6, 7,\t\\\n"
    "\tCEPHFS_FEATURE_MIMIC,\t\\\n"
    "\tCEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK,\t\\\n")

# Linux 7.1: the next enumerator took bit 22
KERNEL_BIT22 = kernel_features(
    "\tCEPHFS_FEATURE_MIMIC = 8,\n"
    "\tCEPHFS_FEATURE_MDS_AUTH_CAPS_CHECK = 21,\n"
    "\tCEPHFS_FEATURE_SUBVOLUME_METRICS,\n"
    "\tCEPHFS_FEATURE_MAX = CEPHFS_FEATURE_SUBVOLUME_METRICS,\n",
    "\tCEPHFS_FEATURE_MIMIC,\t\\\n"
    "\tCEPHFS_FEATURE_SUBVOLUME_METRICS,\t\\\n")


def check(kernel_features_h, kernel_metrics_h=KERNEL_METRICS,
          ceph_features_h=CEPH_FEATURES, ceph_metrics_h=CEPH_METRICS):
    ceph = {ckf.FEATURES["ceph"]: ceph_features_h,
            ckf.METRICS["ceph"]: ceph_metrics_h}
    kernel = {ckf.FEATURES["kernel"]: kernel_features_h,
              ckf.METRICS["kernel"]: kernel_metrics_h}
    out = io.StringIO()
    n = ckf.run(ceph.__getitem__, kernel.__getitem__, out=out)
    return n, out.getvalue()


class TestParse(unittest.TestCase):
    def test_defines(self):
        v = ckf.parse_constants(CEPH_FEATURES, "CEPHFS_FEATURE_")
        self.assertEqual(v["CEPHFS_FEATURE_CHARMAP"], 22)
        self.assertEqual(v["CEPHFS_FEATURE_NAUTILUS"], 12)
        self.assertNotIn("CEPHFS_FEATURES_ALL", v)

    def test_enum_counts(self):
        v = ckf.parse_constants(KERNEL_BIT22, "CEPHFS_FEATURE_")
        self.assertEqual(v["CEPHFS_FEATURE_SUBVOLUME_METRICS"], 22)
        self.assertEqual(v["CEPHFS_FEATURE_MAX"], 22)
        self.assertNotIn("CEPHFS_FEATURE_FOO", v)
        v = ckf.parse_constants(KERNEL_METRICS, "CLIENT_METRIC_TYPE_")
        self.assertEqual(v["CLIENT_METRIC_TYPE_WRITE_LATENCY"], 2)

    def test_expressions(self):
        v = ckf.parse_constants(
            "#define X_A 0x10UL\n#define X_B (X_A << 1)\n"
            "enum e { X_C = X_B | 1, X_D };\n", "X_")
        self.assertEqual(v, {"X_A": 16, "X_B": 32, "X_C": 33, "X_D": 34})

    def test_cannot_evaluate(self):
        for text in ("#define X_A sizeof(int)\n",
                     "#define X_A UNKNOWN\n",
                     "enum e {\n X_A,\n#ifdef FOO\n X_B,\n#endif\n X_C };\n",
                     "#define X_A 1\n#define X_A 2\n"):
            with self.assertRaises(ckf.HeaderError, msg=text):
                ckf.parse_constants(text, "X_")

    def test_supported(self):
        known = ckf.parse_constants(KERNEL_GOOD, "CEPHFS_FEATURE_")
        bits = [b for _, b in ckf.parse_supported(KERNEL_GOOD, known)]
        self.assertEqual(bits, [0, 1, 2, 3, 4, 5, 6, 7, 8, 21])


class TestCheck(unittest.TestCase):
    def test_good(self):
        n, out = check(KERNEL_GOOD)
        self.assertEqual(n, 0, out)

    def test_bit22(self):
        n, out = check(KERNEL_BIT22)
        self.assertEqual(n, 2, out)
        self.assertIn("the kernel calls it CEPHFS_FEATURE_SUBVOLUME_METRICS",
                      out)
        self.assertIn("is CEPHFS_FEATURE_CHARMAP", out)
        self.assertIn("advertises CEPHFS_FEATURE_CHARMAP", out)

    def test_same_name_other_value(self):
        n, out = check(KERNEL_GOOD.replace("MULTI_RECONNECT = 12",
                                           "MULTI_RECONNECT = 13"))
        self.assertEqual(n, 1, out)
        self.assertIn("the kernel has 13, Ceph has 12", out)

    def test_unallocated(self):
        n, out = check(KERNEL_GOOD.replace(
            "\tCEPHFS_FEATURE_MAX", "\tCEPHFS_FEATURE_NEW = 30,\n"
            "\tCEPHFS_FEATURE_MAX"))
        self.assertEqual(n, 1, out)
        self.assertIn("is not allocated", out)

    def test_kernel_defines_as_ceph_does(self):
        kernel = ("#define CEPHFS_FEATURE_MIMIC 8\n"
                  "#define CEPHFS_FEATURE_CHARMAP 22\n"
                  "#define CEPHFS_FEATURE_MAX 22\n"
                  "#define CEPHFS_FEATURES_CLIENT_SUPPORTED { \\\n"
                  "\t0, CEPHFS_FEATURE_MIMIC, \\\n}\n")
        n, out = check(kernel)
        self.assertEqual(n, 0, out)
        # known, but must not be advertised
        n, out = check(kernel.replace("CEPHFS_FEATURE_MIMIC, \\",
                                      "CEPHFS_FEATURE_CHARMAP, \\"))
        self.assertEqual(n, 1, out)
        self.assertIn("which it must not", out)

    def test_advertises_undefined_number(self):
        n, out = check(KERNEL_GOOD.replace("5, 6, 7,", "5, 6, 7, 30,"))
        self.assertEqual(n, 1, out)
        self.assertIn("advertises feature bit 30", out)

    def test_metric_types(self):
        n, out = check(KERNEL_GOOD, KERNEL_METRICS.replace(
            "\tCLIENT_METRIC_TYPE_READ_LATENCY,\n", ""))
        self.assertEqual(n, 1, out)
        self.assertIn("CLIENT_METRIC_TYPE_WRITE_LATENCY: the kernel has 1, "
                      "Ceph has 2", out)

    def test_no_definitions(self):
        with self.assertRaises(ckf.HeaderError):
            check("#define CEPHFS_FEATURES_CLIENT_SUPPORTED { 0, }\n")


class TestCephHeaders(unittest.TestCase):
    """The headers of this tree are in a form the script can read."""

    def test_ceph_headers(self):
        top = HERE.parents[1]
        v = ckf.parse_constants((top / ckf.FEATURES["ceph"]).read_text(),
                                ckf.FEATURES["prefix"])
        self.assertEqual(v["CEPHFS_FEATURE_MIMIC"], 8)
        self.assertEqual(v["CEPHFS_FEATURE_CHARMAP"], 22)
        for name in ckf.NOT_FOR_KERNEL:
            self.assertIn(name, v)
        v = ckf.parse_constants((top / ckf.METRICS["ceph"]).read_text(),
                                ckf.METRICS["prefix"])
        self.assertEqual(v["CLIENT_METRIC_TYPE_CAP_INFO"], 0)
        self.assertEqual(v["CLIENT_METRIC_TYPE_SUBVOLUME_METRICS"], 16)


if __name__ == "__main__":
    unittest.main()
