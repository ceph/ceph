// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <chrono>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "common/TrackedOp.h"
#include "common/ceph_time.h"
#include "global/global_context.h"

class TestOp : public TrackedOp {
public:
  explicit TestOp(OpTracker *tracker) : TrackedOp(tracker, ceph_clock_now()) {}

protected:
  void _dump_op_descriptor(std::ostream &out) const override { out << "op"; }
};

// The op threads hand the ops they finish to the history thread. None of them
// may keep another from running, also when only one thread can run at a time
// (valgrind).
TEST(OpTracker, concurrent_history_insert) {
  OpTracker tracker(g_ceph_context, true, 1);
  tracker.set_history_size_and_duration(20, 600);

  std::vector<ceph::timespan> longest(4);
  std::vector<std::thread> threads;
  for (auto &l : longest) {
    threads.emplace_back([&tracker, &l] {
      for (int n = 0; n < 10000; ++n) {
        TrackedOpRef op(new TestOp(&tracker));
        op->tracking_start();
        auto start = ceph::mono_clock::now();
        op.reset();
        l = std::max(l, ceph::timespan(ceph::mono_clock::now() - start));
        // as an op thread waits for its next op
        std::this_thread::sleep_for(std::chrono::microseconds(200));
      }
    });
  }
  for (auto &t : threads)
    t.join();
  for (auto &l : longest)
    EXPECT_LT(l, std::chrono::seconds(5));
  tracker.on_shutdown();
}
