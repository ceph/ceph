// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <memory>
#include <utility>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/preempt.hh>
#include <seastar/util/later.hh>

#include "crimson/osd/send_in_order.h"
#include "test/crimson/gtest_seastar.h"

namespace {

// Makes seastar::need_preempt() true while it is in scope, as when the
// reactor's task quota runs out in the middle of a batch. It uses
// seastar::internal, so a seastar update may need it changed.
class force_preemption {
  seastar::internal::preemption_monitor monitor;
  const seastar::internal::preemption_monitor* saved;
public:
  force_preemption()
    : saved(seastar::internal::get_need_preempt_var()) {
    monitor.head.store(1);
    monitor.tail.store(0);
    seastar::internal::set_need_preempt_var(&monitor);
  }
  ~force_preemption() {
    seastar::internal::set_need_preempt_var(saved);
  }
};

} // namespace

// https://tracker.ceph.com/issues/84447: the EC primary sent a batch of
// sub-writes with seastar::do_for_each(); when the reactor wanted to preempt,
// the rest of the batch went out in a later task, after the next op's batch.
TEST_F(seastar_test_suite_t, send_all_in_order_under_preemption)
{
  run([] {
    // shared: with a chained loop, the sends left behind run after this
    // lambda returns
    auto sent = std::make_shared<std::vector<int>>();
    std::vector<std::pair<int, Message*>> batch;
    for (int osd = 0; osd < 4; ++osd) {
      batch.emplace_back(osd, nullptr);
    }
    {
      force_preemption preempt;
      EXPECT_TRUE(seastar::need_preempt());
      crimson::osd::send_all_in_order(batch, [sent](int osd, Message*) {
	// like ShardServices::send_to_osd(): sent at once, ready future
	sent->push_back(osd);
	return seastar::now();
      });
      // all of the batch went out before the call returned, in order
      EXPECT_EQ((std::vector<int>{0, 1, 2, 3}), *sent);
    }
    EXPECT_TRUE(batch.empty());
    return seastar::yield().then([sent] {
      EXPECT_EQ(4u, sent->size());
    });
  });
}
