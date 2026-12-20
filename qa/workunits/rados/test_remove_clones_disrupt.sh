#!/usr/bin/env bash
# the remove-clones tests that mark an OSD down: they need a cluster of
# exactly 3 OSDs to themselves
set -ex

CEPH_TEST_REMOVE_CLONES_DISRUPT=1 ceph_test_rados_api_remove_clones_pp \
    --gtest_filter='*ReplicaLost*'

echo OK
