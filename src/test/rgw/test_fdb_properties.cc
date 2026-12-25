// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#include <catch2/catch_test_macros.hpp>
#include <rapidcheck.h>
#include <rapidcheck/state.h>

#include "rgw/fdb/content.h"
#include "rgw/fdb/conversion.h"
#include "rgw/fdb/query.h"

#include <algorithm>
#include <array>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

namespace lfdb = ceph::libfdb;
namespace content = ceph::libfdb::layer::content;
namespace q = ceph::libfdb::query;

auto binary_string()
{
 // RapidCheck's text generator excludes NUL, so generate individual bytes:
 return rc::gen::container<std::string>(rc::gen::arbitrary<char>());
}

std::string tuple_bytes(const std::string_view bytes)
{
 std::string encoded(1, '\x01');

 for (const char byte : bytes) {
  encoded.push_back(byte);

  if ('\0' == byte) {
   encoded.push_back('\xFF');
  }
 }

 encoded.push_back('\0');

 return encoded;
}

TEST_CASE("generated content keys retain binary segment bytes", "[fdb][property][content]")
{
 REQUIRE(rc::check("libfdb.content.binary-segments", [] {
  const auto root = *rc::gen::nonEmpty(binary_string());
  const auto children = *rc::gen::container<std::vector<std::string>>(binary_string());
  auto actual = content::key(root);
  auto expected = tuple_bytes(root);

  for (const auto& child : children) {
   actual /= child;
   expected += tuple_bytes(child);
  }

  RC_ASSERT(expected == libfdb_key_view(actual));
  RC_ASSERT(std::size(expected) == std::size(actual));
 }));
}

TEST_CASE("generated content keys preserve ordering and composition", "[fdb][property][content]")
{
 REQUIRE(rc::check("libfdb.content.order-and-composition", [] {
  const auto lhs = *binary_string();
  const auto rhs = *binary_string();
  const auto prefix = content::keyspace("properties");
  const auto left = prefix / lhs;
  const auto right = prefix / rhs;

  RC_ASSERT((lhs <=> rhs) == (left <=> right));
  RC_ASSERT(left == content::key("properties", lhs));
  RC_ASSERT(right == content::key("properties", rhs));
  RC_ASSERT(prefix == content::keyspace("properties"));
 }));
}

TEST_CASE("generated query prefixes follow binary membership", "[fdb][property][query]")
{
 REQUIRE(rc::check("libfdb.query.binary-prefix", [] {
  const auto prefix = *binary_string();
  const auto suffix = *binary_string();
  const auto unrelated = *binary_string();
  const auto selection = q::prefix(prefix);

  for (const auto& candidate : {prefix, prefix + suffix, unrelated}) {
   const bool expected = std::string_view(candidate) < "\xFF" and candidate.starts_with(prefix);

   RC_ASSERT(expected == q::contains(selection, candidate));
  }
 }));
}

using interval_input = std::tuple<std::string, std::string, bool, bool>;

constexpr std::string_view ordinary_key_limit("\xFF", 1);

auto byte_interval()
{
 return rc::gen::tuple(binary_string(), binary_string(),
                       rc::gen::arbitrary<bool>(), rc::gen::arbitrary<bool>());
}

q::interval selection(const interval_input& input)
{
 const auto& [lower, upper, includes_lower, includes_upper] = input;

 return q::interval {lower, upper, includes_lower, includes_upper};
}

bool byte_member(const std::string_view lower, const std::string_view upper,
                 const bool includes_lower, const bool includes_upper, const std::string_view key)
{
 return ordinary_key_limit > key and
        (lower < key or (includes_lower and lower == key)) and
        (upper > key or (includes_upper and upper == key));
}

bool byte_member(const interval_input& input, const std::string_view key)
{
 const auto& [lower, upper, includes_lower, includes_upper] = input;

 return byte_member(lower, upper, includes_lower, includes_upper, key);
}

q::query_options query_options()
{
 return q::query_options {
             .result_limit = *rc::gen::inRange(1, 1000).as("result limit"),
             .target_bytes = *rc::gen::inRange(0, 65'536).as("target bytes"),
             .reverse_order = *rc::gen::arbitrary<bool>().as("reverse order"),
             .streaming_mode = *rc::gen::element(FDB_STREAMING_MODE_ITERATOR,
                                                FDB_STREAMING_MODE_SMALL,
                                                FDB_STREAMING_MODE_WANT_ALL).as("streaming mode")
         };
}

void expect_invalid_argument(auto&& operation)
try
 {
  operation();
  RC_FAIL("expected libfdb invalid_argument");
 }
catch (const lfdb::libfdb_exception& error)
 {
  RC_ASSERT(std::make_error_code(std::errc::invalid_argument) == error.code());
 }

enum struct set_operation {
 unite, intersect, subtract, exclusive_or, complement,
 self_union, self_intersection, self_difference, self_xor
};

std::ostream& operator<<(std::ostream& out, const set_operation operation)
{
 constexpr std::array<std::string_view, 9> names {
  "union", "intersection", "difference", "xor", "complement",
  "self union", "self intersection", "self difference", "self xor"
 };

 return out << names[std::to_underlying(operation)];
}

void mutate(q::interval_set& selected, const set_operation operation, const q::interval& operand)
{
 switch (operation) {
 case set_operation::unite: selected |= operand; return;
 case set_operation::intersect: selected &= operand; return;
 case set_operation::subtract: selected -= operand; return;
 case set_operation::exclusive_or: selected ^= operand; return;
 case set_operation::complement: q::assign_complement(selected); return;
 case set_operation::self_union: selected |= selected; return;
 case set_operation::self_intersection: selected &= selected; return;
 case set_operation::self_difference: selected -= selected; return;
 case set_operation::self_xor: selected ^= selected; return;
 }
}

bool updated_membership(const bool selected, const set_operation operation, const bool operand)
{
 switch (operation) {
 case set_operation::unite: return selected or operand;
 case set_operation::intersect: return selected and operand;
 case set_operation::subtract: return selected and not operand;
 case set_operation::exclusive_or: return selected != operand;
 case set_operation::complement: return not selected;
 case set_operation::self_union:
 case set_operation::self_intersection: return selected;
 case set_operation::self_difference:
 case set_operation::self_xor: return false;
 }

 std::unreachable();
}

void check_query(const q::interval_set& selected, const q::query_options& options,
                  const std::vector<std::string>& witnesses, const std::vector<bool>& expected)
{
 RC_ASSERT(options == selected.options);
 const auto intervals = q::compile_intervals(selected);

 for (std::size_t i = 0; std::size(witnesses) > i; ++i) {
  const auto& key = witnesses[i];
  const bool materialized = std::ranges::any_of(intervals, [&key](const auto& part) {
   return byte_member(part.begin_key, part.end_key, part.begin_inclusive, part.end_inclusive, key);
  });

  RC_ASSERT(expected[i] == q::contains(selected, key));
  RC_ASSERT(expected[i] == materialized);
 }

 for (std::size_t i = 0; std::size(intervals) > i; ++i) {
  const auto& part = intervals[i];

  RC_ASSERT(options == part.options);
  RC_ASSERT(ordinary_key_limit > std::string_view(part.begin_key));
  RC_ASSERT(ordinary_key_limit >= std::string_view(part.end_key));
  RC_ASSERT(part.begin_key < part.end_key or
             (part.begin_key == part.end_key and part.begin_inclusive and part.end_inclusive));
  RC_ASSERT(ordinary_key_limit != part.end_key or not part.end_inclusive);

  if (0 == i) {
   continue;
  }

  const auto& previous = intervals[i - 1];

  RC_ASSERT(previous.end_key < part.begin_key or
             (previous.end_key == part.begin_key and
              not previous.end_inclusive and not part.begin_inclusive));
 }
}

TEST_CASE("generated query mutations follow an independent membership model", "[fdb][property][query]")
{
 REQUIRE(rc::check("libfdb.query.mutation-history", [] {
  using step = std::tuple<set_operation, interval_input>;

  const auto operation = rc::gen::element(set_operation::unite, set_operation::intersect,
   set_operation::subtract, set_operation::exclusive_or, set_operation::complement,
   set_operation::self_union, set_operation::self_intersection,
   set_operation::self_difference, set_operation::self_xor);
  const auto steps = *rc::gen::resize(24,
   rc::gen::container<std::vector<step>>(rc::gen::tuple(operation, byte_interval())));
  const auto options = query_options();
  auto witnesses = *rc::gen::container<std::vector<std::string>>(binary_string());
  witnesses.insert(witnesses.end(), {"", std::string(1, '\0'), "\xFE", "\xFF", "\xFFtail"});

  RC_CLASSIFY(not steps.empty(), "nonempty mutation history");
  RC_CLASSIFY(std::ranges::any_of(steps, [](const auto& item) {
   return set_operation::complement == std::get<0>(item);
  }), "complement in history");
  RC_CLASSIFY(std::ranges::any_of(steps, [](const auto& item) {
   return set_operation::self_union <= std::get<0>(item);
  }), "self-aliasing in history");

  for (const auto& item : steps) {
   const auto& lower = std::get<0>(std::get<1>(item));
   const auto& upper = std::get<1>(std::get<1>(item));
   witnesses.insert(witnesses.end(), {lower, lower + '\0', upper, upper + '\0'});
  }

  std::ranges::sort(witnesses);
  witnesses.erase(std::ranges::unique(witnesses).begin(), witnesses.end());

  std::vector<bool> expected(std::size(witnesses), false);
  q::interval_set selected {q::with_options(q::empty(), options)};
  check_query(selected, options, witnesses, expected);

  for (const auto& [change, input] : steps) {
   mutate(selected, change, selection(input));

   for (std::size_t i = 0; std::size(witnesses) > i; ++i) {
    expected[i] = ordinary_key_limit > std::string_view(witnesses[i]) and
                  updated_membership(expected[i], change, byte_member(input, witnesses[i]));
   }

   check_query(selected, options, witnesses, expected);
  }
 }));
}

TEST_CASE("generated conflicting query options leave geometry unchanged", "[fdb][property][query]")
{
 REQUIRE(rc::check("libfdb.query.conflicting-options", [] {
  const auto left = *byte_interval();
  const auto right = *byte_interval();
  const auto options = query_options();
  auto conflicting = options;
  ++conflicting.result_limit;

  q::interval_set selected {q::with_options(selection(left), options)};
  const auto operand = q::with_options(selection(right), conflicting);
  const auto before = q::compile_intervals(selected);

  for (const auto operation : {set_operation::unite, set_operation::intersect,
                              set_operation::exclusive_or}) {
   expect_invalid_argument([&selected, &operand, operation] { mutate(selected, operation, operand); });
   RC_ASSERT(options == selected.options);
   RC_ASSERT(before == q::compile_intervals(selected));
  }

  selected -= operand;
  RC_ASSERT(options == selected.options);
 }));
}

TEST_CASE("generated compound values round trip and reject truncated encodings", "[fdb][property][codec]")
{
 REQUIRE(rc::check("libfdb.codec.compound-round-trip", [] {
  const auto original = std::tuple {*rc::gen::arbitrary<std::int64_t>(),
                                    *rc::gen::arbitrary<std::vector<std::uint8_t>>(), *binary_string()};
  const auto encoded = lfdb::to::convert(original);
  std::remove_cv_t<decltype(original)> decoded;
  lfdb::from::convert(encoded, decoded);

  RC_ASSERT(original == decoded);

  const auto truncated_size = *rc::gen::inRange<std::size_t>(0, std::size(encoded));
  const auto truncated = std::span(encoded).first(truncated_size);

  RC_ASSERT_THROWS_AS(lfdb::from::convert(truncated, decoded), lfdb::libfdb_exception);
 }));
}

using stamp_bytes = lfdb::versionstamp::versionstamp_data_t;
using stamp_handles = std::vector<lfdb::versionstamp>;

struct stamp_model final
{
 std::optional<stamp_bytes> value;

 std::size_t aliases = 1;
};

void check_stamps(const stamp_model& model, const stamp_handles& handles)
{
 RC_ASSERT(model.aliases == std::size(handles));

 for (const auto& stamp : handles) {
  RC_ASSERT(model.value.has_value() == stamp.is_ready());
  RC_ASSERT(model.value.has_value() == stamp.has_value());

  if (not model.value) {
   expect_invalid_argument([&stamp] { stamp.resolved_bytes(); });

   continue;
  }

  RC_ASSERT(*model.value == stamp.resolved_bytes());

  const auto resolved = stamp.resolved_bytes(lfdb::with_result);

  RC_ASSERT(resolved);
  RC_ASSERT(std::ranges::equal(*model.value, *resolved));
 }
}

using stamp_command = rc::state::Command<stamp_model, stamp_handles>;

struct clone_stamp final : stamp_command
{
 std::size_t alias;

 public:
 explicit clone_stamp(const stamp_model& model)
  : alias(*rc::gen::inRange<std::size_t>(0, model.aliases))
 {}

 public:
 void checkPreconditions(const stamp_model& model) const override
 {
  RC_PRE(alias < model.aliases);
 }

 void apply(stamp_model& model) const override
 {
  ++model.aliases;
 }

 void run(const stamp_model& model, stamp_handles& handles) const override
 {
  handles.push_back(handles[alias]);
  check_stamps(nextState(model), handles);
 }

 void show(std::ostream& out) const override
 {
  out << "clone alias " << alias;
 }

};

struct resolve_stamp final : stamp_command
{
 std::size_t alias;

 stamp_bytes bytes;

 public:
 explicit resolve_stamp(const stamp_model& model)
  : alias(*rc::gen::inRange<std::size_t>(0, model.aliases)),
    bytes(*rc::gen::arbitrary<stamp_bytes>())
 {
  if (model.value and *rc::gen::arbitrary<bool>()) {
   bytes = *model.value;
  }
 }

 public:
 void checkPreconditions(const stamp_model& model) const override
 {
  RC_PRE(alias < model.aliases);
 }

 void apply(stamp_model& model) const override
 {
  if (not model.value) {
   model.value = bytes;
  }
 }

 void run(const stamp_model& model, stamp_handles& handles) const override
 {
  if (model.value and *model.value != bytes) {
   expect_invalid_argument([this, &handles] { lfdb::from::convert(bytes, handles[alias]); });
   check_stamps(model, handles);

   return;
  }

  lfdb::from::convert(bytes, handles[alias]);
  check_stamps(nextState(model), handles);
 }

 void show(std::ostream& out) const override
 {
  out << "resolve alias " << alias << " with ";
  rc::show(bytes, out);
 }

};

struct reject_stamp_size final : stamp_command
{
 std::size_t alias;

 std::vector<std::uint8_t> bytes;

 public:
 explicit reject_stamp_size(const stamp_model& model)
  : alias(*rc::gen::inRange<std::size_t>(0, model.aliases)),
    bytes(*rc::gen::container<std::vector<std::uint8_t>>(
     *rc::gen::element<std::size_t>(0, 1, 9, 11, 12, 20), rc::gen::arbitrary<std::uint8_t>()))
 {}

 public:
 void checkPreconditions(const stamp_model& model) const override
 {
  RC_PRE(alias < model.aliases);
 }

 void run(const stamp_model& model, stamp_handles& handles) const override
 {
  expect_invalid_argument([this, &handles] { lfdb::from::convert(bytes, handles[alias]); });
  check_stamps(model, handles);
 }

 void show(std::ostream& out) const override
 {
  out << "reject " << std::size(bytes) << " bytes on alias " << alias;
 }

};

TEST_CASE("generated unowned versionstamp histories preserve aliases", "[fdb][property][versionstamp]")
{
 REQUIRE(rc::check("libfdb.versionstamp.alias-history", [] {
  stamp_model model;
  stamp_handles handles(1);
  check_stamps(model, handles);

  rc::state::check(model, handles,
   rc::state::gen::execOneOfWithArgs<clone_stamp, resolve_stamp, reject_stamp_size>());

  RC_CLASSIFY(1 < std::size(handles), "multiple stamp aliases");
  RC_CLASSIFY(handles.front().is_ready(), "resolved stamp");
 }));
}

} // anonymous namespace
