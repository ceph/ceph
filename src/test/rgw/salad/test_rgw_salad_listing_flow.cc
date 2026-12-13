// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "operation/listing_page.h"

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstddef>
#include <iterator>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace data = rgw::salad::data;
namespace op = rgw::salad::operation;

namespace {

// A mutable, unsized input source exposes each row only during visitation:
struct listing_input final {
  std::span<const data::bucket_index_entry> rows;
  unsigned starts = 0;
  unsigned reads = 0;
  unsigned advances = 0;

  explicit listing_input(std::span<const data::bucket_index_entry> rows) : rows(rows) {}
  listing_input(const listing_input&) = delete;

  struct iterator final {
    using value_type = data::bucket_index_entry;
    using difference_type = std::ptrdiff_t;
    using iterator_concept = std::input_iterator_tag;

    listing_input* source;
    std::size_t index = 0;

    const value_type& operator*() const
    {
      ++source->reads;
      return source->rows[index];
    }

    iterator& operator++()
    {
      ++source->advances;
      ++index;
      return *this;
    }

    void operator++(int) { ++*this; }

    bool operator==(std::default_sentinel_t) const { return index == source->rows.size(); }
  };

  iterator begin() { ++starts; return {this}; }
  std::default_sentinel_t end() { return {}; }
};

static_assert(std::ranges::input_range<listing_input>);
static_assert(!std::ranges::forward_range<listing_input>);
static_assert(!std::ranges::range<const listing_input>);
static_assert(!std::ranges::sized_range<listing_input>);

struct listing_sink final {
  std::vector<std::string> values;
  bool fail = false;

  listing_sink() = default;
  listing_sink(const listing_sink&) = delete;

  const std::string& operator()(const data::bucket_index_entry& row)
  {
    if (fail && !values.empty()) {
      throw std::runtime_error {"listing sink failed"};
    }

    values.push_back(row.object.name);
    return values.back();
  }

  void operator()(data::common_prefix prefix) { values.push_back(std::move(prefix.prefix)); }
};

data::bucket_index_entry row(std::string name, const bool exists = true)
{
  return {
    .object = {.name = std::move(name)},
    .exists = exists,
    .visibility = data::version_visibility::current
  };
}

} // namespace

TEST_CASE("SALad listing lookahead counts results after filtering and grouping",
          "[rgw][salad][listing][flow]")
{
  const std::array rows {row("hidden", false), row("a/one"), row("a/two"),
                         row("b"), row("c/one"), row("d")};
  listing_input source {rows};
  listing_sink objects;
  listing_sink prefixes;
  const auto plan = op::plan_object_listing(data::object_list_query {.delimiter = "/", .limit = 2});
  const auto summary = op::list_objects_into(
    plan, source, op::detail::object_listing_accessor<> {}, objects, prefixes);

  CHECK(summary.emitted == 2);
  CHECK(summary.truncated);
  CHECK(summary.next_marker.name == "b");
  CHECK(objects.values == std::vector<std::string> {"b"});
  CHECK(prefixes.values == std::vector<std::string> {"a/"});
  CHECK(source.starts == 1);
  CHECK(source.reads == 5);
  CHECK(source.advances == 4);
  CHECK(rows[1].object.name == "a/one");
}

TEST_CASE("SALad a full listing page needs a distinct next result to truncate",
          "[rgw][salad][listing][flow]")
{
  const std::array rows {row("a/one"), row("a/two"), row("hidden", false)};
  listing_input source {rows};
  listing_sink objects;
  listing_sink prefixes;
  const auto plan = op::plan_object_listing(data::object_list_query {.delimiter = "/", .limit = 1});
  const auto summary = op::list_objects_into(
    plan, source, op::detail::object_listing_accessor<> {}, objects, prefixes);

  CHECK(summary.emitted == 1);
  CHECK_FALSE(summary.truncated);
  CHECK(summary.next_marker == data::object_list_cursor {});
  CHECK(prefixes.values == std::vector<std::string> {"a/"});
  CHECK(objects.values.empty());
  CHECK(source.reads == 3);
  CHECK(source.advances == 3);
}

TEST_CASE("SALad listing preserves sink effects and stops before advancing after an exception",
          "[rgw][salad][listing][flow]")
{
  const std::array rows {row("a"), row("b"), row("c")};
  listing_input source {rows};
  listing_sink objects;
  objects.fail = true;
  listing_sink prefixes;
  const auto plan = op::plan_object_listing(data::object_list_query {});

  CHECK_THROWS_AS(op::list_objects_into(
    plan, source, op::detail::object_listing_accessor<> {}, objects, prefixes), std::runtime_error);
  CHECK(objects.values == std::vector<std::string> {"a"});
  CHECK(source.reads == 2);
  CHECK(source.advances == 1);
  CHECK(rows[1].object.name == "b");
}

TEST_CASE("SALad an empty listing request never starts its input source",
          "[rgw][salad][listing][flow]")
{
  const std::array rows {row("a")};
  listing_input source {rows};
  listing_sink objects;
  listing_sink prefixes;
  const auto plan = op::plan_object_listing(data::object_list_query {.limit = 0});
  const auto summary = op::list_objects_into(
    plan, source, op::detail::object_listing_accessor<> {}, objects, prefixes);

  CHECK(summary.emitted == 0);
  CHECK_FALSE(summary.truncated);
  CHECK(source.starts == 0);
  CHECK(source.reads == 0);
  CHECK(objects.values.empty());
  CHECK(prefixes.values.empty());
}

TEST_CASE("SALad version continuation owns long names before emitted rows move",
          "[rgw][salad][listing][flow]")
{
  const std::string name(128, 'n');
  const std::string instance(96, 'v');
  std::vector rows {row(name), row(name)};
  rows[0].object.instance = instance;
  rows[0].epoch = 7;
  rows[1].object.instance = "older-version";
  rows[1].epoch = 5;
  rows[1].visibility = data::version_visibility::noncurrent;
  const auto plan = op::plan_object_listing(data::object_list_query {
    .include_versions = true, .limit = 1
  });
  const auto page = op::list_objects(plan, std::move(rows));

  REQUIRE(1 == page.objects.size());
  CHECK(page.truncated);
  CHECK(name == page.objects.front().object.name);
  CHECK(instance == page.objects.front().object.instance);
  CHECK(name == page.next_marker.name);
  CHECK(instance == page.next_marker.instance);
  CHECK(page.next_marker.exact_instance);
  CHECK(7 == page.next_marker.epoch);
}
