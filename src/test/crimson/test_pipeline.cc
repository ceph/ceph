// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <array>
#include <tuple>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/util/later.hh>

#include "crimson/common/operation.h"

#include "test/crimson/gtest_seastar.h"

namespace {

class TestOp;

}

namespace crimson {

template <>
struct EventBackendRegistry<TestOp> {
  static std::tuple<> get_backends() {
    return {};
  }
};

}

namespace {

struct First : crimson::OrderedExclusivePhaseT<First> {
  static constexpr auto type_name = "First";
};
struct Second : crimson::OrderedExclusivePhaseT<Second> {
  static constexpr auto type_name = "Second";
};
struct Concurrent : crimson::OrderedConcurrentPhaseT<Concurrent> {
  static constexpr auto type_name = "Concurrent";
};

class TestOp final : public crimson::Operation {
public:
  crimson::PipelineHandle handle;

  template <typename StageT>
  seastar::future<> enter(StageT& stage) {
    using event_t = typename StageT::BlockingEvent;
    return handle.enter<TestOp>(
      stage,
      typename event_t::template Trigger<TestOp>{
	std::get<event_t>(events), *this});
  }

  unsigned get_type() const final {
    return 0;
  }
  const char *get_type_name() const final {
    return "TestOp";
  }
  void print(std::ostream&) const final {}

private:
  void dump_detail(ceph::Formatter*) const final {}

  std::tuple<
    First::BlockingEvent,
    Second::BlockingEvent,
    Concurrent::BlockingEvent> events;
};

}

struct pipeline_test_t : public seastar_test_suite_t {
  /// Declare it before the ops: they leave the stages when they go
  struct stages_t {
    First first;
    Second object, other_object;
    Concurrent concurrent;
  };

  /// Let whatever can go on do so
  static void settle() {
    for (int i = 0; i < 10; ++i) {
      seastar::yield().get();
    }
  }
};

// One stage for all ops (get_obc of a PG), then one per object (process): an
// op that waits for its object must not keep the others from theirs.
TEST_F(pipeline_test_t, waiting_op_leaves_previous_stage)
{
  run_async([] {
    stages_t stages;
    TestOp holder, waiter, passer;
    holder.enter(stages.first).get();
    holder.enter(stages.object).get();

    waiter.enter(stages.first).get();
    auto waiter_done = waiter.enter(stages.object);
    auto passer_done = passer.enter(stages.first).then([&] {
      return passer.enter(stages.other_object);
    });
    settle();
    EXPECT_FALSE(waiter_done.available());
    EXPECT_TRUE(passer_done.available());

    holder.handle.complete().get();
    waiter_done.get();
    passer_done.get();
    waiter.handle.complete().get();
    passer.handle.complete().get();
  });
}

// The ops get to the second stage in the order in which they were in the first
TEST_F(pipeline_test_t, waiting_ops_stay_in_order)
{
  run_async([] {
    stages_t stages;
    TestOp holder;
    std::array<TestOp, 4> ops;
    std::vector<seastar::future<>> done;
    std::vector<size_t> order;
    holder.enter(stages.first).get();
    holder.enter(stages.object).get();
    for (size_t i = 0; i < ops.size(); ++i) {
      done.push_back(ops[i].enter(stages.first).then([&, i] {
	return ops[i].enter(stages.object);
      }).then([&, i] {
	order.push_back(i);
	return seastar::yield();
      }).then([&, i] {
	return ops[i].handle.complete();
      }));
    }
    settle();
    EXPECT_TRUE(order.empty());
    holder.handle.complete().get();
    for (auto& fut : done) {
      fut.get();
    }
    EXPECT_EQ(order, (std::vector<size_t>{0, 1, 2, 3}));
  });
}

// The same for a stage that several ops can be in: they leave it in order,
// but do not wait for the first one to get into its next stage.
TEST_F(pipeline_test_t, waiting_op_leaves_concurrent_stage)
{
  run_async([] {
    stages_t stages;
    TestOp holder, waiter, passer;
    holder.enter(stages.object).get();

    waiter.enter(stages.concurrent).get();
    passer.enter(stages.concurrent).get();
    auto waiter_done = waiter.enter(stages.object);
    auto passer_done = passer.enter(stages.other_object);
    settle();
    EXPECT_FALSE(waiter_done.available());
    EXPECT_TRUE(passer_done.available());

    holder.handle.complete().get();
    waiter_done.get();
    passer_done.get();
    waiter.handle.complete().get();
    passer.handle.complete().get();
  });
}

// An op that is given up while it waits keeps its place until its turn comes,
// as after an interval change, and the next one gets the stage after it.
TEST_F(pipeline_test_t, abandoned_op_does_not_keep_stage)
{
  run_async([] {
    stages_t stages;
    TestOp holder, abandoned, waiter;
    holder.enter(stages.first).get();
    holder.enter(stages.object).get();
    abandoned.enter(stages.first).get();
    auto abandoned_done = abandoned.enter(stages.object);
    // it is in no stage now, so there is nothing to give back
    abandoned.handle.exit();
    auto waiter_done = waiter.enter(stages.first).then([&] {
      return waiter.enter(stages.object);
    });

    holder.handle.complete().get();
    abandoned_done.get();
    settle();
    EXPECT_FALSE(waiter_done.available());
    abandoned.handle.exit();
    waiter_done.get();
    waiter.handle.complete().get();
  });
}
