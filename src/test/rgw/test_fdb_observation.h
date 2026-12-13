// Native noncommitting owner contracts, independent of traversal adapters.
#pragma once

#include "test_fdb_common.h"
#include "rgw/ceph_fdb_execution.h"
#include <stop_token>

namespace lfdbx = ceph::libfdb::experimental;

template<typename ValueT>
auto observation_value(ValueT value)
{
 return lfdbx::operation {stdexec::just(std::move(value))};
}

TEST_CASE("Native observations do not commit staged writes", "[fdb][concurrency][observation]")
{
 janitor dbh;
 const auto key = test_key("native-observation");
 lfdb::set(dbh, key, std::string {"original"});
 auto body = [&key](auto& txn) {
  lfdb::set(txn, key, std::string {"changed"});
  return observation_value(std::make_unique<int>(42));
 };

 auto observed = lfdbx::wait(lfdbx::transact<lfdb::commit_after_op::no_commit>(
   lfdb::with_result, lfdb::retry_if<> {}, dbh, lfdb::transaction_options {}, body), null_yield);
 STATIC_REQUIRE(std::same_as<decltype(observed),
   lfdb::observation_result<std::tuple<std::unique_ptr<int>>>>);
 REQUIRE(observed);
 REQUIRE(std::get<0>(observed->value));
 CHECK(42 == *std::get<0>(observed->value));
 CHECK(1 == observed->status.attempts);
 CHECK(lfdb::commit_status::not_submitted == observed->status.commit);
 CHECK_FALSE(observed->status.has_unknown_commit());

 std::string stored;
 REQUIRE(lfdb::get(dbh, key, stored));
 CHECK("original" == stored);

 auto committed = lfdbx::wait(lfdbx::transact(lfdb::with_result, lfdb::retry_if<> {},
   dbh, lfdb::transaction_options {}, body), null_yield);
 REQUIRE(committed);
 CHECK(lfdb::commit_status::committed == committed->status.commit);
 REQUIRE(lfdb::get(dbh, key, stored));
 CHECK("changed" == stored);
}

TEST_CASE("Native observations retain stop and failure evidence", "[fdb][concurrency][observation]")
{
 janitor dbh;
 std::stop_source cancellation;
 int calls = 0;
 int decisions = 0;

 SECTION("stopped before transaction creation") {
  cancellation.request_stop();
  auto body = [&calls](auto&) { ++calls; return observation_value(42); };
  auto result = lfdbx::wait(lfdbx::transact<lfdb::commit_after_op::no_commit>(
    lfdb::with_result, lfdb::retry_if<> {}, dbh, lfdb::transaction_options {}, body),
    null_yield, cancellation.get_token());
  REQUIRE_FALSE(result);
  CHECK(0 == calls);
  CHECK(0 == result.error().status.attempts);
  CHECK(lfdb::transaction_phase::setup == result.error().phase);
  CHECK(lfdb::commit_status::not_submitted == result.error().status.commit);
 }

 SECTION("stopped after the body before publication") {
  auto body = [&cancellation](auto&) {
   cancellation.request_stop();
   return observation_value(42);
  };
  auto result = lfdbx::wait(lfdbx::transact<lfdb::commit_after_op::no_commit>(
    lfdb::with_result, lfdb::retry_if<> {}, dbh, lfdb::transaction_options {}, body),
    null_yield, cancellation.get_token());
  REQUIRE_FALSE(result);
  CHECK(1 == result.error().status.attempts);
  CHECK(lfdb::transaction_phase::body == result.error().phase);
  CHECK(lfdb::commit_status::not_submitted == result.error().status.commit);
 }

 SECTION("application failure is not replayed") {
  auto failure = std::make_exception_ptr(std::invalid_argument {"observation application"});
  auto body = [&failure](auto&) -> decltype(observation_value(42)) { std::rethrow_exception(failure); };
  auto result = lfdbx::wait(lfdbx::transact<lfdb::commit_after_op::no_commit>(
    lfdb::with_result, lfdb::retry_if {[&decisions](const auto&) { ++decisions; return true; }},
    dbh, lfdb::transaction_options {}, body), null_yield);
  REQUIRE_FALSE(result);
  CHECK(0 == decisions);
  CHECK(failure == std::get<std::exception_ptr>(result.error().cause));
  CHECK(lfdb::transaction_phase::body == result.error().phase);
  CHECK(lfdb::commit_status::not_submitted == result.error().status.commit);
 }

 SECTION("native failures use the existing replay owner") {
  auto body = [&calls](auto&) -> decltype(observation_value(42)) {
   if (0 == calls++) {
    throw lfdb::libfdb_exception {lfdb::fdb_error_code::not_committed};
   }
   return observation_value(42);
  };
  auto result = lfdbx::wait(lfdbx::transact<lfdb::commit_after_op::no_commit>(
    lfdb::with_result, lfdb::retry_if {[&decisions](const auto&) { ++decisions; return true; }},
    dbh, lfdb::transaction_options {}, body), null_yield);
  REQUIRE(result);
  CHECK(42 == std::get<0>(result->value));
  CHECK(2 == calls);
  CHECK(1 == decisions);
  CHECK(2 == result->status.attempts);
  CHECK(lfdb::commit_status::not_submitted == result->status.commit);
 }

 SECTION("empty successful completion needs no commit") {
  auto result = lfdbx::wait(lfdbx::transact<lfdb::commit_after_op::no_commit>(
    lfdb::with_result, lfdb::retry_if<> {}, dbh, lfdb::transaction_options {},
    [](auto&) { return lfdbx::operation {stdexec::just()}; }), null_yield);
  STATIC_REQUIRE(std::same_as<decltype(result), lfdb::observation_result<std::tuple<>>>);
  REQUIRE(result);
  CHECK(1 == result->status.attempts);
  CHECK(lfdb::commit_status::not_submitted == result->status.commit);
 }
}
