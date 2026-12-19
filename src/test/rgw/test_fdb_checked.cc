/*
 * Ceph - scalable distributed file system
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#include "test_fdb_common.h"

#include <catch2/catch_session.hpp>
#include <catch2/matchers/catch_matchers.hpp>

#include <algorithm>
#include <array>
#include <concepts>
#include <cstdint>
#include <expected>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace lfdb = ceph::libfdb;

using rw = lfdb::checked_transaction;
using ro = lfdb::read_only_transaction;

template <typename T>
concept can_read = requires(T txn, const std::string& key, std::string& value) {
 lfdb::get(txn, key, value);
};
template <typename T>
concept can_write = requires(T txn, const std::string& key, const std::string& value) {
 lfdb::set(txn, key, value);
};
template <typename T>
concept can_erase = requires(T txn, const std::string& key) { lfdb::erase(txn, key); };
template <typename T>
concept can_commit = requires(T txn) { lfdb::commit(txn); };
template <typename T>
concept can_replay = requires(T txn, std::error_code error) { lfdb::reset_for_replay(txn, error); };
template <typename T>
concept can_auto_commit = requires(T txn, const std::string& key, const std::string& value) {
 lfdb::set(txn, key, value, lfdb::commit_after_op::commit);
};
template <typename T>
concept can_auto_commit_read = requires(T txn, const std::string& key, std::string& value) {
 lfdb::get(txn, key, value, lfdb::commit_after_op::commit);
};
template <typename T>
concept raw_access = requires(T txn) { txn.raw_handle(); };
template <typename T>
concept arrow_access = requires(T txn) { txn.operator->(); };
template <typename T>
concept can_adopt = requires(T handle) { lfdb::checked(handle); };

static_assert(can_read<rw> and can_read<ro>);
static_assert(can_write<rw> and not can_write<ro>);
static_assert(can_erase<rw> and not can_erase<ro>);
static_assert(not can_commit<rw> and not can_commit<ro>);
static_assert(not can_replay<rw> and not can_replay<ro>);
static_assert(not can_auto_commit<rw> and not can_auto_commit<ro>);
static_assert(not can_auto_commit_read<rw> and not can_auto_commit_read<ro>);
static_assert(not raw_access<rw> and not raw_access<ro>);
static_assert(not arrow_access<rw> and not arrow_access<ro>);
static_assert(not std::convertible_to<rw, lfdb::transaction_handle>);
static_assert(not std::convertible_to<ro, lfdb::transaction_handle>);
static_assert(not std::constructible_from<rw, lfdb::transaction_handle>);
static_assert(not std::constructible_from<rw, ro>);
static_assert(not std::default_initializable<rw> and not std::default_initializable<ro>);
static_assert(std::same_as<decltype(lfdb::read_only(std::declval<rw>())), ro>);
static_assert(std::same_as<decltype(lfdb::read_only(std::declval<ro>())), ro>);
static_assert(std::same_as<decltype(lfdb::checked(std::declval<lfdb::transactor>())),
                           lfdb::checked_transactor>);
static_assert(std::same_as<decltype(lfdb::checked(std::declval<lfdb::checked_transactor>())),
                           lfdb::checked_transactor>);
static_assert(not can_adopt<lfdb::transaction_handle>);

struct legacy_body final { int operator()(lfdb::transaction_handle&) const; };
struct checked_body final { int operator()(rw&) const; };
struct escaping_body final { rw operator()(rw&) const; };
struct expected_escape final { std::expected<rw, int> operator()(rw&) const; };
struct const_escape final { const rw operator()(rw&) const; };
struct const_expected_escape final { const std::expected<rw, int> operator()(rw&) const; };
static_assert(std::invocable<lfdb::transactor&, legacy_body>);
static_assert(not std::invocable<lfdb::checked_transactor&, legacy_body>);
static_assert(std::invocable<lfdb::checked_transactor&, checked_body>);
static_assert(not std::invocable<lfdb::checked_transactor&, escaping_body>);
static_assert(not std::invocable<lfdb::checked_transactor&, expected_escape>);
static_assert(not std::invocable<lfdb::checked_transactor&, const_escape>);
static_assert(not std::invocable<lfdb::checked_transactor&, const_expected_escape>);
static_assert(not std::invocable<lfdb::checked_transactor&, lfdb::transaction_handle&, checked_body>);
static_assert(std::same_as<decltype(lfdb::make_transaction({}, {})), lfdb::transaction_handle>);
static_assert(std::same_as<decltype(lfdb::commit({}, {})), lfdb::transaction_result<void>>);
using old_commit = lfdb::transaction_result<void>(*)(const lfdb::transaction_handle&) noexcept;
static_assert(std::same_as<decltype(static_cast<old_commit>(&lfdb::commit)), old_commit>);

template <typename T>
concept can_implicitly_commit_with_mode = requires(T txn, std::string& output) {
 lfdb::get(txn, "key", output, lfdb::read_mode::snapshot, lfdb::commit_after_op::commit);
};
template <typename T>
concept can_dereference = requires(T txn) { txn->raw_handle(); };

static_assert(not can_implicitly_commit_with_mode<rw> and not can_implicitly_commit_with_mode<ro>);
static_assert(not can_dereference<rw> and not can_dereference<ro>);

struct reference_result final { int& operator()(rw&) const; };
struct bare_unexpected final { std::unexpected<int> operator()(rw&) const; };
struct error_view final { std::expected<void, rw> operator()(rw&) const; };
struct value_view final { std::expected<const rw, int> operator()(rw&) const; };
struct normal_body final { void operator()(rw&) const; };

static_assert(not std::invocable<lfdb::checked_transactor&, reference_result>);
static_assert(not std::invocable<lfdb::checked_transactor&, bare_unexpected>);
static_assert(not std::invocable<lfdb::checked_transactor&, error_view>);
static_assert(not std::invocable<lfdb::checked_transactor&, value_view>);
static_assert(not std::invocable<lfdb::checked_transactor&, const lfdb::transaction_handle&,
                               normal_body>);
static_assert(not std::invocable<lfdb::checked_transactor&, lfdb::transaction_handle&&,
                               normal_body>);

using old_set = void(*)(lfdb::transaction_handle, const std::string&, const std::string&);
static_assert(std::same_as<decltype(static_cast<old_set>(&lfdb::set)), old_set>);

struct pointer_result final { rw *operator()(rw&) const; };
struct wrapped_result final { std::reference_wrapper<ro> operator()(rw&) const; };
struct expected_pointer final { std::expected<const ro *, int> operator()(rw&) const; };
static_assert(not std::invocable<lfdb::checked_transactor&, pointer_result>);
static_assert(not std::invocable<lfdb::checked_transactor&, wrapped_result>);
static_assert(not std::invocable<lfdb::checked_transactor&, expected_pointer>);
static_assert(std::invocable<lfdb::checked_transactor&, lfdb::retry_if<>, checked_body>);
static_assert(not std::invocable<lfdb::checked_transactor&, lfdb::retry_if<>, escaping_body>);

struct implicit_commit final
{
 operator lfdb::commit_after_op() const { return lfdb::commit_after_op::commit; }
};

template <typename T>
concept can_convert_commit_flag = requires(T txn) { lfdb::set(txn, "key", 42, implicit_commit {}); };

static_assert(not can_convert_commit_flag<rw> and not can_convert_commit_flag<ro>);

static auto checked_runner(const lfdb::database_handle& db, const std::int64_t retries = 3)
{
 return lfdb::checked(lfdb::make_transactor(db, lfdb::transaction_options {
  {FDB_TR_OPTION_RETRY_LIMIT, retries},
  {FDB_TR_OPTION_TIMEOUT, std::int64_t {5000}}
 }));
}

static bool rejected_read(const ro& view)
try
 {
  std::string value;
  lfdb::get(view, test_key("lifetime"), value);

  return false;
 }
catch (const lfdb::libfdb_exception& error)
 {
  return std::errc::invalid_argument == error.code();
 }

TEST_CASE("checked views read their own writes with typed codecs", "[fdb][checked]")
{
 janitor j;
 const auto key = test_key("checked/person");
 struct record final
 {
  std::string name;

  int year;

  std::vector<std::string> titles;

  public:
  bool operator==(const record&) const = default;

 };
 const record expected {"Frances Allen", 1932, {"computer scientist"}};
 const auto result = checked_runner(j.dbh())([&key, &expected](rw& txn) {
  lfdb::set(txn, key, expected);
  const auto read = lfdb::read_only(lfdb::read_only(txn));
  record found;
  CHECK(lfdb::get(read, key, found));

  return found;
 });
 REQUIRE(result);
 CHECK(expected == result->value);
 CHECK(lfdb::commit_status::committed == result->status.commit);
 record persisted;
 REQUIRE(lfdb::get(j, key, persisted));
 CHECK(expected == persisted);
}

TEST_CASE("checked views preserve missing point read output", "[fdb][checked]")
{
 janitor j;
 const auto result = checked_runner(j.dbh())([](auto& txn) {
  std::string output = "unchanged";
  CHECK_FALSE(lfdb::get(lfdb::read_only(txn), test_key("missing"), output));
  CHECK_FALSE(lfdb::key_exists(txn, test_key("missing")));

  return output;
 });
 CHECK("unchanged" == require_committed(result));
}

TEST_CASE("checked writes accept ranges and iterator pairs", "[fdb][checked]")
{
 janitor j;
 const auto values = make_monotonic_kvs(4, "checked/bulk");
 auto run = checked_runner(j.dbh());
 SECTION("range") {
  require_committed(run([&values](auto& txn) { lfdb::set(txn, values); }));
 }
 SECTION("iterators") {
  require_committed(run([&values](auto& txn) { lfdb::set(txn, values.begin(), values.end()); }));
 }
 for (const auto& [key, expected] : values) {
  std::string found;
  REQUIRE(lfdb::get(j, key, found));
  CHECK(expected == found);
 }
}

TEST_CASE("checked views materialize selections and initializer lists", "[fdb][checked]")
{
 janitor j;
 const auto values = make_monotonic_kvs(4, "checked/range");
 const auto result = checked_runner(j.dbh())([&values](auto& txn) {
  lfdb::set(txn, values);
  std::map<std::string, std::string> found;
  auto read = lfdb::read_only(txn);
  SECTION("selection range") {
   CHECK(lfdb::get(read, lfdb::query::prefix(make_key_prefix("checked/range")), found) == 4);
  }
  SECTION("selection iterator") {
   CHECK(lfdb::get(read, lfdb::query::prefix(make_key_prefix("checked/range")),
                   std::inserter(found, found.end()), lfdb::read_mode::snapshot) == 4);
  }
  SECTION("initializer list") {
   CHECK(lfdb::get(read, {make_key(0, "checked/range"),
                          make_key(4, "checked/range")}, found) == 4);
  }

  return found;
 });
 CHECK(values == require_committed(result));
}

TEST_CASE("checked grouped reads and selectors use the same transaction", "[fdb][checked]")
{
 janitor j;
 const auto first = test_key("checked/group/0");
 const auto second = test_key("checked/group/1");
 const auto result = checked_runner(j.dbh())([&first, &second](auto& txn) {
  lfdb::set(txn, first, 42);
  lfdb::set(txn, second, std::string {"value"});
  auto read = lfdb::read_only(txn);
  CHECK(lfdb::key_exists(read, first));
  CHECK(first == lfdb::get_key(read, lfdb::ceiling(first)));
  CHECK(second == lfdb::get_key(read, lfdb::higher(first), lfdb::read_mode::snapshot));

  return lfdb::get_all<int, std::string>(read, {first, second});
 });
 REQUIRE(result);
 REQUIRE(std::get<0>(result->value));
 REQUIRE(std::get<1>(result->value));
 CHECK(42 == *std::get<0>(result->value));
 CHECK("value" == *std::get<1>(result->value));
}

TEST_CASE("checked erase supports keys and selections", "[fdb][checked]")
{
 janitor j;
 const auto key = test_key("checked/erase/0");
 auto run = checked_runner(j.dbh());
 require_committed(run([&key](auto& txn) { lfdb::set(txn, key, 42); }));
 require_committed(run([&key](auto& txn) {
  SECTION("key") { lfdb::erase(txn, key); }
  SECTION("selection") { lfdb::erase(txn, lfdb::query::prefix(test_key("checked/erase/"))); }
  CHECK_FALSE(lfdb::key_exists(txn, key));
 }));
 CHECK_FALSE(lfdb::key_exists(j, key));
}

TEST_CASE("checked prepared values preserve exact bytes", "[fdb][checked]")
{
 janitor j;
 const auto key = test_key("checked/prepared");
 const std::array<std::uint8_t, 3> bytes {120, 0, 121};
 const auto result = checked_runner(j.dbh())([&key, &bytes](auto& txn) {
  lfdb::set(txn, key, lfdb::preencoded(bytes));
 });
 require_committed(result);
 std::vector<std::uint8_t> found;
 REQUIRE(lfdb::get(j, key, [&found](std::span<const std::uint8_t> raw) {
  found.assign(raw.begin(), raw.end());
 }));
 CHECK(std::ranges::equal(found, bytes));
 const auto read = checked_runner(j.dbh())([&key](auto& txn) {
  std::vector<std::uint8_t> raw_value;
  CHECK(lfdb::get(lfdb::read_only(txn), key, [&raw_value](std::span<const std::uint8_t> raw) {
   raw_value.assign(raw.begin(), raw.end());
  }));

  return raw_value;
 });
 CHECK(std::ranges::equal(require_committed(read), bytes));
}

TEST_CASE("checked versioned writes resolve on managed commit", "[fdb][checked]")
{
 janitor j;
 const auto key = test_key("checked/versioned");
 lfdb::versionstamp stamp;
 SECTION("value") {
  require_committed(checked_runner(j.dbh())([&key, &stamp](auto& txn) {
   lfdb::set(txn, key, lfdb::versioned("", stamp));
  }));
  REQUIRE(stamp.has_value());
  lfdb::versionstamp found;
  REQUIRE(lfdb::get(j, key, found));
  CHECK(stamp.resolved_bytes() == found.resolved_bytes());
 }
 SECTION("key") {
  require_committed(checked_runner(j.dbh())([&key, &stamp](auto& txn) {
   lfdb::set(txn, lfdb::versioned(key + "/", "/entry", stamp), std::string {"value"});
  }));
  REQUIRE(stamp.has_value());
  std::map<std::string, std::string> rows;
  CHECK(1 == lfdb::get(j, lfdb::query::prefix(key + "/"), rows));
  REQUIRE(1 == rows.size());
  CHECK("value" == rows.begin()->second);
 }
}

enum struct rejection { invalid };

TEST_CASE("checked application rejection publishes neither writes nor staged output", "[fdb][checked]")
{
 janitor j;
 const auto key = test_key("checked/rejected");
 int output = 7;
 const auto result = checked_runner(j.dbh())([&key](auto& txn, auto& staged_output)
   -> std::expected<void, rejection> {
  lfdb::set(txn, key, 42);
  staged_output = 99;

  return std::unexpected(rejection::invalid);
 }, lfdb::staged(output));
 REQUIRE_FALSE(result);
 const auto *application = std::get_if<lfdb::application_error<rejection>>(&result.error().cause);
 REQUIRE(application);
 CHECK(rejection::invalid == application->error);
 CHECK(lfdb::commit_status::not_submitted == result.error().status.commit);
 CHECK(7 == output);
 CHECK_FALSE(lfdb::key_exists(j, key));
}

TEST_CASE("checked successful expected results publish staged output", "[fdb][checked]")
{
 janitor j;
 int output = 7;
 const auto result = checked_runner(j.dbh())([](auto&, auto& staged_output)
   -> std::expected<std::string, rejection> {
  staged_output = 42;

  return "accepted";
 }, lfdb::staged(output));
 CHECK("accepted" == require_committed(result));
 CHECK(42 == output);
}

TEST_CASE("checked invocation borrows a mutable noncopyable body", "[fdb][checked]")
{
 janitor j;
 auto run = checked_runner(j.dbh());
 auto body = [state = std::make_unique<int>(0)](auto&) mutable { return ++*state; };
 CHECK(1 == require_committed(run(body)));
 CHECK(2 == require_committed(lfdb::checked(run)(body)));
 CHECK(3 == require_committed(run([state = std::make_unique<int>(3)](auto&) { return *state; })));
}

TEST_CASE("checked argument binding retains values and explicit reference wrappers", "[fdb][checked]")
{
 janitor j;
 int referenced = 3;
 const auto result = checked_runner(j.dbh())([](auto&, std::unique_ptr<int>& value, int& target) {
  target += *value;

  return target;
 }, std::make_unique<int>(4), std::ref(referenced));
 CHECK(7 == require_committed(result));
 CHECK(7 == referenced);
}

TEST_CASE("checked copies expire on every body exit path", "[fdb][checked][lifetime]")
{
 janitor j;
 std::optional<ro> saved;
 auto body = [&saved](auto& txn) -> std::expected<void, rejection> {
  saved.emplace(lfdb::read_only(txn));
  SECTION("success") { return {}; }
  SECTION("application rejection") { return std::unexpected(rejection::invalid); }
  SECTION("exception") { throw std::runtime_error("checked body exception"); }

  return {};
 };
 const auto result = checked_runner(j.dbh())(body);
 REQUIRE(saved);
 CHECK(rejected_read(*saved));
 if (not result) {
  CHECK(lfdb::commit_status::not_submitted == result.error().status.commit);
 }
}

TEST_CASE("checked exceptions retain identity and discard staged output", "[fdb][checked]")
{
 janitor j;
 int output = 7;
 const auto result = checked_runner(j.dbh())([](auto&, auto& staged_output) {
  staged_output = 99;
  throw std::runtime_error("distinct checked exception");
 }, lfdb::staged(output));
 CHECK(7 == output);
 CHECK_THROWS_WITH(rethrow_captured(result), "distinct checked exception");
}

TEST_CASE("checked view nested in application data expires safely", "[fdb][checked][lifetime]")
{
 janitor j;
 struct held_view final { ro value; };
 const auto result = checked_runner(j.dbh())([](auto& txn) {
  return held_view {lfdb::read_only(txn)};
 });
 REQUIRE(result);
 CHECK(rejected_read(result->value.value));
}

TEST_CASE("expired checked views reject every eager data entry point", "[fdb][checked][lifetime]")
{
 janitor j;
 std::optional<rw> saved;
 require_committed(checked_runner(j.dbh())([&saved](auto& txn) { saved.emplace(txn); }));
 REQUIRE(saved);
 const auto key = test_key("checked/expired");
 std::string output;
 std::map<std::string, std::string> rows;
 CHECK_THROWS_AS(lfdb::get(*saved, key, output), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::get(*saved, lfdb::query::prefix(key), rows), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::get(*saved, {key}, rows), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::get_all<int>(*saved, {key}), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::key_exists(*saved, key), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::get_key(*saved, lfdb::ceiling(key)), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::set(*saved, key, 42), lfdb::libfdb_exception);
 CHECK_THROWS_AS(lfdb::erase(*saved, key), lfdb::libfdb_exception);
 CHECK(output.empty());
 CHECK(rows.empty());
 CHECK_FALSE(lfdb::key_exists(j, key));
}

TEST_CASE("checked views stay tied to their original invocation", "[fdb][checked][lifetime]")
{
 janitor j;
 auto run = checked_runner(j.dbh());
 std::optional<ro> saved;
 require_committed(run([&saved](auto& txn) { saved.emplace(lfdb::read_only(txn)); }));
 REQUIRE(saved);
 require_committed(run([&saved](auto& txn) {
  CHECK(rejected_read(*saved));
  auto copy = txn;
  auto read = lfdb::read_only(std::move(copy));
  lfdb::set(txn, test_key("lifetime"), 42);
  CHECK(lfdb::key_exists(read, test_key("lifetime")));
 }));
 CHECK(rejected_read(*saved));
}

TEST_CASE("checked foreign-thread use rejects without invalidating the owner's view", "[fdb][checked]")
{
 janitor j;
 const auto key = test_key("checked/owner");
 const auto result = checked_runner(j.dbh())([&key](auto& txn) {
  lfdb::set(txn, key, std::string {"owner"});
  const auto view = lfdb::read_only(txn);
  bool rejected = false;
  std::jthread worker([&rejected, &view] { rejected = rejected_read(view); });
  worker.join();
  CHECK(rejected);
  std::string found;
  CHECK(lfdb::get(view, key, found));

  return found;
 });
 CHECK("owner" == require_committed(result));
}

TEST_CASE("checked runner copies support independent invoking threads", "[fdb][checked]")
{
 janitor j;
 const auto run = checked_runner(j.dbh());
 std::optional<lfdb::transaction_result<int>> first;
 std::optional<lfdb::transaction_result<int>> second;
 const auto first_key = test_key("checked/threads/first");
 const auto second_key = test_key("checked/threads/second");

 std::jthread first_worker([run, &first, &first_key] {
  first.emplace(run([&first_key](auto& txn) {
   lfdb::set(txn, first_key, 1);

   return 1;
  }));
 });
 std::jthread second_worker([run, &second, &second_key] {
  second.emplace(run([&second_key](auto& txn) {
   lfdb::set(txn, second_key, 2);

   return 2;
  }));
 });
 first_worker.join();
 second_worker.join();

 REQUIRE(first);
 REQUIRE(second);
 CHECK(1 == require_committed(*first));
 CHECK(2 == require_committed(*second));
 int value = 0;
 REQUIRE(lfdb::get(j, first_key, value));
 CHECK(1 == value);
 REQUIRE(lfdb::get(j, second_key, value));
 CHECK(2 == value);
}

TEST_CASE("checked real conflicts replay with fresh view identity and staged state", "[fdb][checked]")
{
 janitor j;
 const auto conflict = test_key("checked/conflict");
 const auto written = test_key("checked/retried");
 lfdb::set(j, conflict, 0);
 std::optional<ro> previous;
 unsigned attempts = 0;
 int output = 7;
 const auto result = checked_runner(j.dbh())([&](auto& txn, auto& staged_output) {
  ++attempts;
  if (previous) {
   CHECK(rejected_read(*previous));
  }
  previous.emplace(lfdb::read_only(txn));
  int observed = -1;
  CHECK(lfdb::get(txn, conflict, observed));
  if (1 == attempts) {
   lfdb::set(j, conflict, 1);
  }
  staged_output += 1;
  lfdb::set(txn, written, observed);

  return observed;
 }, lfdb::staged(output));
 REQUIRE(result);
 CHECK(1 == result->value);
 CHECK(2 == attempts);
 CHECK(2 == result->status.attempts);
 CHECK(8 == output);
 REQUIRE(previous);
 CHECK(rejected_read(*previous));
 int persisted = -1;
 REQUIRE(lfdb::get(j, written, persisted));
 CHECK(1 == persisted);
}

TEST_CASE("checked runner preserves zero retry limit", "[fdb][checked]")
{
 janitor j;
 const auto conflict = test_key("checked/limited");
 lfdb::set(j, conflict, 0);
 unsigned attempts = 0;
 const auto result = checked_runner(j.dbh(), 0)([&attempts, &conflict, &j](auto& txn) {
  ++attempts;
  int observed = -1;
  lfdb::get(txn, conflict, observed);
  lfdb::set(j, conflict, 1 + observed);
  lfdb::set(txn, test_key("checked/limit-output"), observed);
 });
 REQUIRE_FALSE(result);
 CHECK(1 == attempts);
 CHECK(1 == result.error().status.attempts);
 CHECK(lfdb::fdb_error_code::not_committed == native_failure(result).code);
}

TEST_CASE("checked per-call retry policy sees the ordinary native failure", "[fdb][checked]")
{
 janitor j;
 const auto conflict = test_key("checked/policy");
 lfdb::set(j, conflict, 0);
 unsigned decisions = 0;
 const auto result = checked_runner(j.dbh())(lfdb::retry_if(
  [&decisions, owned = std::make_unique<unsigned>(0)](const auto& failure) mutable {
   decisions = ++*owned;
   CHECK(1 == failure.status.attempts);

   return false;
 }), [&conflict, &j](auto& txn) {
  int observed = -1;
  lfdb::get(txn, conflict, observed);
  lfdb::set(j, conflict, 1 + observed);
  lfdb::set(txn, test_key("checked/policy-output"), observed);
 });
 REQUIRE_FALSE(result);
 CHECK(1 == decisions);
 CHECK(1 == result.error().status.attempts);
}

TEST_CASE("read-only authority preserves explicit read conflict mode", "[fdb][checked]")
{
 janitor j;
 const auto conflict = test_key("checked/read-mode");
 lfdb::set(j, conflict, 0);
 auto mode = lfdb::read_mode::serializable;
 bool succeeds = false;
 SECTION("snapshot") { mode = lfdb::read_mode::snapshot; succeeds = true; }
 SECTION("serializable") {}
 const auto result = checked_runner(j.dbh(), 0)([&conflict, &mode, &j](auto& txn) {
  int observed = -1;
  lfdb::get(lfdb::read_only(txn), conflict, observed, mode);
  lfdb::set(j, conflict, 1 + observed);
  lfdb::set(txn, test_key("checked/read-mode-output"), observed);
 });
 CHECK(succeeds == bool(result));
}

int main(const int argc, char **argv)
{
 const int result = Catch::Session().run(argc, argv);
 lfdb::shutdown_libfdb();

 return result;
}
