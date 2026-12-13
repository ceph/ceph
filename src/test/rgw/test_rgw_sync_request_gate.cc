// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_sync_request.h"

#include <atomic>
#include <chrono>
#include <concepts>
#include <future>
#include <latch>
#include <stdexcept>

#include <catch2/catch_test_macros.hpp>

namespace {

using namespace std::chrono_literals;

static_assert(!std::movable<rgw::sync_request_gate::scope>);
static_assert(!std::copy_constructible<rgw::sync_request_gate::scope>);

struct observed_request final
{
  std::atomic<unsigned>& stage;

  ~observed_request() { stage = 3; }

};

TEST_CASE("synchronous admission covers setup through request destruction", "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  std::atomic<unsigned> stage = 0;
  std::latch constructed {1};
  std::latch finish {1};

  auto reader = std::async(std::launch::async, [&] {
    auto admission = gate.enter();
    observed_request request {stage};
    stage = 1;
    constructed.count_down();
    finish.wait();
    stage = 2;

    return static_cast<bool>(admission);
  });
  constructed.wait();

  auto stopping = std::async(std::launch::async, [&] {
    gate.stop();

    return stage.load();
  });
  CHECK(std::future_status::timeout == stopping.wait_for(20ms));
  finish.count_down();

  CHECK(reader.get());
  CHECK(3 == stopping.get());
  CHECK_FALSE(static_cast<bool>(gate.enter()));
}

TEST_CASE("synchronous admission retains concurrent readers", "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  std::latch entered {2};
  std::latch finish {1};

  auto operation = [&] {
    auto admission = gate.enter();
    entered.count_down();
    finish.wait();

    return static_cast<bool>(admission);
  };
  auto first = std::async(std::launch::async, operation);
  auto second = std::async(std::launch::async, operation);
  entered.wait();
  finish.count_down();

  CHECK(first.get());
  CHECK(second.get());
}

TEST_CASE("synchronous pause drains current requests and stages the next generation",
          "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  std::future<void> pausing;
  {
    auto admission = gate.enter();
    pausing = std::async(std::launch::async, [&] { gate.pause(); });
    CHECK(std::future_status::timeout == pausing.wait_for(20ms));
  }
  pausing.get();

  std::atomic<unsigned> generation = 1;
  auto reader = std::async(std::launch::async, [&] {
    auto admission = gate.enter();

    return generation.load();
  });
  CHECK(std::future_status::timeout == reader.wait_for(20ms));
  generation = 2;
  gate.resume();

  CHECK(2 == reader.get());
}

TEST_CASE("synchronous callbacks can reenter during pause", "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  std::future<void> pausing;
  {
    auto outer = gate.enter();
    pausing = std::async(std::launch::async, [&] { gate.pause(); });
    CHECK(std::future_status::timeout == pausing.wait_for(20ms));

    auto nested = gate.enter();
    CHECK(static_cast<bool>(nested));
  }
  pausing.get();
  gate.resume();

  CHECK(static_cast<bool>(gate.enter()));
}

TEST_CASE("synchronous callbacks can finish reentry while stopping", "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  std::future<void> stopping;
  {
    auto outer = gate.enter();
    stopping = std::async(std::launch::async, [&] { gate.stop(); });
    CHECK(std::future_status::timeout == stopping.wait_for(20ms));

    auto nested = gate.enter();
    CHECK(static_cast<bool>(nested));
  }
  stopping.get();

  CHECK_FALSE(static_cast<bool>(gate.enter()));
}

TEST_CASE("synchronous callback nesting distinguishes gates", "[rgw][request-gate]")
{
  rgw::sync_request_gate first_gate;
  rgw::sync_request_gate second_gate;
  std::future<void> pausing;
  {
    auto first = first_gate.enter();
    auto second = second_gate.enter();
    pausing = std::async(std::launch::async, [&] { first_gate.pause(); });
    CHECK(std::future_status::timeout == pausing.wait_for(20ms));

    auto nested = first_gate.enter();
    CHECK(static_cast<bool>(nested));
  }
  pausing.get();
  first_gate.resume();

  CHECK(static_cast<bool>(second_gate.enter()));
}

TEST_CASE("synchronous stop releases paused entrants and cannot resume", "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  gate.pause();
  std::latch waiting {2};
  auto operation = [&] {
    waiting.count_down();
    auto admission = gate.enter();

    return static_cast<bool>(admission);
  };
  auto first = std::async(std::launch::async, operation);
  auto second = std::async(std::launch::async, operation);
  waiting.wait();
  CHECK(std::future_status::timeout == first.wait_for(20ms));
  CHECK(std::future_status::timeout == second.wait_for(20ms));
  gate.stop();

  CHECK_FALSE(first.get());
  CHECK_FALSE(second.get());
  gate.resume();
  gate.pause();
  gate.stop();

  CHECK_FALSE(static_cast<bool>(gate.enter()));
}

TEST_CASE("synchronous admission unwinds a failed callback", "[rgw][request-gate]")
{
  rgw::sync_request_gate gate;
  CHECK_THROWS_AS([&] {
    auto admission = gate.enter();
    throw std::runtime_error {"callback failure"};
  }(), std::runtime_error);

  gate.pause();
  gate.resume();

  CHECK(static_cast<bool>(gate.enter()));
}

TEST_CASE("synchronous rejection preserves another gate's callback scope", "[rgw][request-gate]")
{
  rgw::sync_request_gate first_gate;
  rgw::sync_request_gate stopped_gate;
  stopped_gate.stop();

  auto outer = first_gate.enter();
  auto rejected = stopped_gate.enter();
  CHECK_FALSE(static_cast<bool>(rejected));

  auto nested = first_gate.enter();
  CHECK(static_cast<bool>(nested));
}

} // anonymous namespace
