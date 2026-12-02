/*
 * Ceph - scalable distributed file system
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#include "test_fdb_common.h"

#include <catch2/catch_session.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace {

auto encoded(const std::string_view bytes)
{
 return lfdb::preencoded({reinterpret_cast<const std::uint8_t *>(std::data(bytes)), std::size(bytes)});
}

std::string read_bytes(lfdb::database_handle db, const std::string& key)
{
 std::string result;
 REQUIRE(lfdb::get(std::move(db), key, [&result](const std::span<const std::uint8_t> bytes) {
  result.assign(reinterpret_cast<const char *>(std::data(bytes)), std::size(bytes));
 }));

 return result;
}

template <typename T>
concept can_cancel = requires(T txn) { lfdb::cancel(txn); };

template <typename T>
concept can_set_options = requires(T txn, const lfdb::transaction_options& options) {
 lfdb::set_options(txn, options);
};

static_assert(can_cancel<lfdb::transaction_handle>);
static_assert(not can_cancel<lfdb::checked_transaction>);
static_assert(not can_cancel<lfdb::read_only_transaction>);
static_assert(not can_set_options<lfdb::checked_transaction>);
static_assert(not can_set_options<lfdb::read_only_transaction>);

} // anonymous namespace

TEST_CASE("selector endpoints own their keys and retain arbitrary ranks", "[fdb][primitives]")
{
 std::string key = "selector/key";
 const lfdb::key_selector selector {key, true, -3};
 key.assign("changed");

 CHECK("selector/key" == selector.key());
 CHECK(selector.or_equal());
 CHECK(-3 == selector.offset());
 CHECK(1 == lfdb::ceiling(key).offset());
 CHECK_FALSE(lfdb::ceiling(key).or_equal());
}

TEST_CASE("ranked selector traversal retains bounds across result windows", "[fdb][primitives]")
{
 janitor j;
 std::array<std::string, 8> keys;

 for (std::size_t i = 0; i < std::size(keys); ++i) {
  keys[i] = test_key("selectors/" + std::to_string(i));
  lfdb::set(j, keys[i], std::string(1024, 'x'));
 }

 for (const bool reverse : {false, true}) {
  auto txn = lfdb::make_transaction(j);
  lfdb::query::query_options options;
  options.result_limit = 3;
  options.target_bytes = 1;
  options.reverse_order = reverse;

  std::vector<std::string> actual;
  const auto count = lfdb::for_each(lfdb::raw, txn,
    lfdb::selector_range {{keys[0], false, 2}, {keys[7], false, 0}, options},
    [&actual](auto key, auto) {
     actual.emplace_back(reinterpret_cast<const char *>(std::data(key)), std::size(key));
    });

  const std::vector<std::string> expected = reverse
    ? std::vector<std::string> {keys[5], keys[4], keys[3]}
    : std::vector<std::string> {keys[1], keys[2], keys[3]};

  CHECK(3 == count);
  CHECK(expected == actual);
  CHECK(keys[3] == lfdb::get_key(txn, {keys[1], false, 3}));
 }
}

TEST_CASE("bounded selector reads omit dependencies beyond their returned rows", "[fdb][primitives]")
{
 janitor j;
 const auto lower = test_key("selector-conflict/c");
 const auto upper = test_key("selector-conflict/e");
 lfdb::set(j, lower, 1);
 lfdb::set(j, upper, 2);

 auto txn = lfdb::make_transaction(j);
 lfdb::query::query_options options;
 options.result_limit = 1;

 CHECK(1 == lfdb::for_each(lfdb::raw, txn,
              lfdb::selector_range {lfdb::ceiling(lower), lfdb::ceiling(upper), options},
              [](auto, auto) {}));

 lfdb::set(j, test_key("selector-conflict/d"), 3);
 lfdb::set(txn, test_key("selector-conflict/output"), 4);
 CHECK(lfdb::commit(txn));
}

TEST_CASE("raw numeric mutations retain nonstandard widths and blind updates", "[fdb][primitives]")
{
 janitor j;
 const auto key = test_key("atomic/three-bytes");
 const std::string zero(3, '\0');
 const std::string one {"\1\0\0", 3};
 const std::string two {"\2\0\0", 3};
 const std::string three {"\3\0\0", 3};

 lfdb::set(j, key, encoded(zero));
 auto txn = lfdb::make_transaction(j);
 lfdb::atomic::apply(lfdb::raw, txn, FDB_MUTATION_TYPE_ADD, key, one);
 lfdb::set(j, key, encoded(two));
 REQUIRE(lfdb::commit(txn));
 CHECK(three == read_bytes(j, key));

 const std::string carry {"\xff\xff\0", 3};
 const std::string carried {"\0\0\1", 3};
 lfdb::set(j, key, encoded(carry));
 txn = lfdb::make_transaction(j);
 lfdb::atomic::apply(lfdb::raw, txn, FDB_MUTATION_TYPE_ADD, key, one);
 REQUIRE(lfdb::commit(txn));
 CHECK(carried == read_bytes(j, key));

 const std::string bitmap(32, '\x55');
 lfdb::set(j, key, encoded(bitmap));
 txn = lfdb::make_transaction(j);
 lfdb::atomic::apply(lfdb::raw, txn, FDB_MUTATION_TYPE_BIT_XOR, key, bitmap);
 REQUIRE(lfdb::commit(txn));
 CHECK(std::string(32, '\0') == read_bytes(j, key));
}

TEST_CASE("operation-time options affect exactly the following write", "[fdb][primitives]")
{
 janitor j;
 const auto first = test_key("options/first");
 const auto second = test_key("options/second");
 lfdb::set(j, first, 0);
 lfdb::set(j, second, 0);

 for (const bool read_second : {false, true}) {
  auto reader = lfdb::make_transaction(j);
  int value = 0;
  REQUIRE(lfdb::get(reader, read_second ? second : first, value));

  auto writer = lfdb::make_transaction(j);
  lfdb::set_options(writer, {{FDB_TR_OPTION_NEXT_WRITE_NO_WRITE_CONFLICT_RANGE, lfdb::option_flag}});
  lfdb::set(writer, first, value + 1);
  lfdb::set(writer, second, value + 1);
  REQUIRE(lfdb::commit(writer));

  lfdb::set(reader, test_key("options/output"), value);
  const auto result = lfdb::commit(reader);
  CHECK((not read_second) == bool(result));

  if (read_second) {
   CHECK(lfdb::fdb_error_code::not_committed == native_failure(result).code);
  }
 }
}

TEST_CASE("selector callbacks preserve application exception origin", "[fdb][primitives]")
{
 janitor j;
 const auto key = test_key("selectors/callback");
 lfdb::set(j, key, 1);
 const auto original = std::make_exception_ptr(lfdb::libfdb_exception(lfdb::fdb_error_code::not_committed));
 int decisions = 0;

 const auto result = lfdb::make_transactor(j)(lfdb::retry_if([&decisions](const auto&) {
  ++decisions;

  return false;
 }), [&key, &original](auto& txn) {
  lfdb::for_each(lfdb::raw, txn, lfdb::selector_range {lfdb::ceiling(key), lfdb::higher(key)},
    [&original](auto, auto) { std::rethrow_exception(original); });
 });

 REQUIRE_FALSE(result);
 CHECK(0 == decisions);
 CHECK(original == std::get<std::exception_ptr>(result.error().cause));
}

TEST_CASE("operation-time risky options participate in commit knowledge", "[fdb][primitives]")
{
 janitor j;
 auto txn = lfdb::make_transaction(j);
 lfdb::set_options(txn, {{FDB_TR_OPTION_CAUSAL_WRITE_RISKY, lfdb::option_flag}});
 lfdb::set(txn, test_key("options/risky"), 1);
 const auto first = lfdb::commit(txn);
 REQUIRE(first);
 CHECK(first->status.duplicate_commit_possible);

 lfdb::reset_for_replay(txn, lfdb::fdb_error_code::not_committed, lfdb::recovery_mode::reuse_completed);
 lfdb::set(txn, test_key("options/risky"), 2);
 const auto second = lfdb::commit(txn);
 REQUIRE(second);
 CHECK_FALSE(second->status.duplicate_commit_possible);
}

TEST_CASE("deferred read conflicts preserve native read-version timing", "[fdb][primitives]")
{
 janitor j;
 const auto key = test_key("conflict/timing");

 for (const auto mode : {lfdb::read_conflict_mode::anchored, lfdb::read_conflict_mode::deferred}) {
  lfdb::set(j, key, 0);
  auto txn = lfdb::make_transaction(j);
  lfdb::mark_conflict_read(txn, lfdb::query::singleton(key), mode);
  lfdb::set(j, key, 1);

  int observed = -1;
  REQUIRE(lfdb::get(txn, key, observed));
  CHECK((lfdb::read_conflict_mode::deferred == mode ? 1 : 0) == observed);

  lfdb::set(txn, test_key("conflict/output"), observed);
  CHECK((lfdb::read_conflict_mode::deferred == mode) == bool(lfdb::commit(txn)));
 }
}

TEST_CASE("transaction cancellation follows aliases and completes observed failures", "[fdb][primitives]")
{
 janitor j;
 auto txn = lfdb::make_transaction(j);
 const auto alias = txn;
 auto watch = lfdb::make_watch(txn, test_key("cancel/watch"));
 lfdb::versionstamp stamp;
 lfdb::set(txn, lfdb::versioned(test_key("cancel/stamp"), "", stamp), 1);

 std::jthread([alias] { lfdb::cancel(alias); }).join();
 lfdb::cancel(alias);
 lfdb::cancel({});

 CHECK_THROWS_AS(lfdb::read_version(txn), lfdb::libfdb_exception);
 watch.cancel();

 try
  {
   const auto event = watch.wait_for_event();
   CHECK(lfdb::watch_event::cancelled == event);
  }
 catch (const lfdb::libfdb_exception& error)
  {
   CHECK(lfdb::fdb_error_code::transaction_cancelled == error.code());
  }

 const auto result = lfdb::commit(txn);
 REQUIRE_FALSE(result);
 CHECK(lfdb::fdb_error_code::transaction_cancelled == native_failure(result).code);
 REQUIRE(stamp.is_ready());
 CHECK(lfdb::fdb_error_code::transaction_cancelled == stamp.resolved_bytes(lfdb::with_result).error());
}

TEST_CASE("explicit completed-handle recovery preserves native retry budgets", "[fdb][primitives]")
{
 janitor j;
 auto txn = lfdb::make_transaction(j, {{FDB_TR_OPTION_RETRY_LIMIT, std::int64_t {1}}});
 lfdb::set(txn, test_key("recovery/reuse"), 1);
 REQUIRE(lfdb::commit(txn));
 CHECK_THROWS_AS(lfdb::reset_for_replay(txn, lfdb::fdb_error_code::not_committed), lfdb::libfdb_exception);

 lfdb::reset_for_replay(txn, lfdb::fdb_error_code::not_committed, lfdb::recovery_mode::reuse_completed);
 lfdb::set(txn, test_key("recovery/reuse"), 2);
 REQUIRE(lfdb::commit(txn));
 CHECK_THROWS_AS(lfdb::reset_for_replay(txn, lfdb::fdb_error_code::not_committed,
                                      lfdb::recovery_mode::reuse_completed), lfdb::libfdb_exception);
 int value = 0;
 REQUIRE(lfdb::get(j, test_key("recovery/reuse"), value));
 CHECK(2 == value);
}

int main(const int argc, char **argv)
{
 const int result = Catch::Session().run(argc, argv);
 lfdb::shutdown_libfdb();

 return result;
}
