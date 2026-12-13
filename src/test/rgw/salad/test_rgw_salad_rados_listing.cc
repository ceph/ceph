// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "driver/rados/rgw_rados.h"
#include "services/svc_bi_rados.h"
#include "services/svc_zone.h"

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_multipart_meta_filter.h"

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <map>
#include <random>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace {

struct list_request final
{
  cls_rgw_obj_key after;

  std::string delimiter;

  std::uint32_t maximum;
};

struct transport final
{
  std::map<int, rgw_cls_list_ret> shards;

  std::map<std::string, int> disk_status;

  std::vector<list_request> requests;

  std::vector<std::string> checked;
  std::vector<std::string> suggested;

  bool paginate = false;

  int open_error = 0;
  int read_error = 0;
};

transport effect;

auto row(const std::string& name, const std::string& tag) -> rgw_bucket_dir_entry
{
  rgw_bucket_dir_entry entry;
  entry.key.name = name;
  entry.exists = true;
  entry.tag = tag;
  entry.meta.owner = std::string(96, 'o') + tag;
  entry.meta.user_data = std::string(96, 'd') + tag;
  entry.meta.size = tag.size();
  return entry;
}

auto encoded(const auto& value) -> std::string
{
  ceph::buffer::list wire;
  encode(value, wire);
  return wire.to_str();
}

struct fixture final
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};

  NoDoutPrefix dpp {&context, ceph_subsys_rgw};

  RGWRados rados;

  RGWSI_BucketIndex_RADOS index {&context};

  RGWSI_Zone zone {&context, nullptr, nullptr};

  RGWBucketInfo bucket;

public:
  fixture()
  {
    effect = {};
    rados.set_context(&context);
    rados.svc.bi_rados = &index;
    rados.svc.zone = &zone;
    bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
    REQUIRE(0 == context._conf.set_val("rgw_list_bucket_min_readahead", "8"));
  }

public:
  int merge(const std::uint32_t maximum, RGWRados::ent_map_t& output,
            bool& truncated, bool& filtered, rgw_obj_index_key& marker)
  {
    return rados.cls_bucket_list_ordered(&dpp, bucket, bucket.layout.current_index,
      RGW_NO_SHARD, {}, {}, {}, maximum, true, 0, output, &truncated, &filtered,
      &marker, null_yield, {}, 0);
  }

};

struct expected_merge final
{
  RGWRados::ent_map_t rows;

  rgw_obj_index_key marker {"unchanged"};

  bool truncated = false;
};

// A stable linear queue is an independent ordering oracle, without heap tickets:
auto linear_merge(const std::uint32_t maximum) -> expected_merge
{
  using position = RGWRados::ent_map_t::const_iterator;

  std::vector<std::pair<position, position>> streams;
  std::vector<bool> truncated;
  std::vector<std::size_t> queue;
  for (const auto& [id, shard] : effect.shards) {
    if (!shard.dir.m.empty()) {
      queue.push_back(streams.size());
    }
    streams.emplace_back(shard.dir.m.begin(), shard.dir.m.end());
    truncated.push_back(shard.is_truncated);
  }

  expected_merge output;
  while (output.rows.size() < maximum && !queue.empty()) {
    const auto selected = *std::ranges::min_element(queue, {}, [&streams](const auto index) {
      return std::string_view {streams[index].first->first};
    });
    const auto& chosen = *streams[selected].first;
    output.rows.insert_or_assign(chosen.first, chosen.second);
    output.marker = chosen.second.key;

    std::vector<std::size_t> equal;
    std::erase_if(queue, [&streams, &chosen, &equal](const auto index) {
      if (streams[index].first->first != chosen.first) {
        return false;
      }
      equal.push_back(index);
      return true;
    });

    bool stop = false;
    for (const auto index : equal) {
      auto& [cursor, limit] = streams[index];
      ++cursor;
      if (cursor != limit) {
        queue.push_back(index);
      }
      if (cursor == limit && truncated[index]) {
        stop = true;
        break;
      }
    }
    if (stop) {
      break;
    }
  }

  for (const auto& [index, stream] : std::views::enumerate(streams)) {
    output.truncated |= stream.first != stream.second || truncated[index];
  }
  return output;
}

} // anonymous namespace

// These definitions replace only storage/topology/repair effects in the shared library:
int RGWSI_BucketIndex_RADOS::open_bucket_index(
  const DoutPrefixProvider *, const RGWBucketInfo&, std::optional<int>,
  const rgw::bucket_index_layout_generation&, librados::IoCtx *,
  std::map<int, std::string> *objects, std::map<int, std::string> *)
{
  for (const auto& [id, shard] : effect.shards) {
    objects->emplace(id, "shard-" + std::to_string(id));
  }
  return effect.open_error;
}

int64_t librados::IoCtx::get_id()
{
  return 17;
}

int RGWSI_BucketIndex_RADOS::list_objects(
  const DoutPrefixProvider *, optional_yield, librados::IoCtx&,
  const std::map<int, std::string>&, const cls_rgw_obj_key& after,
  const std::string&, const std::string& delimiter, const std::uint32_t maximum,
  const bool, std::map<int, rgw_cls_list_ret>& results, std::optional<std::uint64_t> generation)
{
  CHECK(0 == generation);
  effect.requests.push_back({after, delimiter, maximum});
  if (effect.read_error) {
    return effect.read_error;
  }
  if (!effect.paginate) {
    results = effect.shards;
    return 0;
  }
  for (const auto& [id, shard] : effect.shards) {
    auto& output = results[id];
    output.cls_filtered = shard.cls_filtered;
    for (const auto& entry : shard.dir.m) {
      if (entry.second.key.name <= after.name) {
        continue;
      }
      if (output.dir.m.size() == maximum) {
        output.is_truncated = true;
        break;
      }
      output.dir.m.insert(entry);
    }
  }
  return 0;
}

int RGWRados::check_disk_state(
  const DoutPrefixProvider *, RGWBucketInfo&, const rgw_bucket_entry_ver& version,
  rgw_bucket_dir_entry& listed, rgw_bucket_dir_entry& repaired, ceph::buffer::list& updates,
  optional_yield, const bool, std::optional<std::uint64_t> generation)
{
  CHECK(17 == version.pool);
  CHECK(0 == generation);
  CHECK(&listed == &repaired);
  effect.checked.push_back(listed.tag);
  updates.append("repair");
  repaired.pending_map.clear();
  repaired.meta.etag = "repaired";
  return effect.disk_status[listed.tag];
}

int librados::IoCtx::aio_operate(const std::string& object, librados::AioCompletion *,
                                librados::ObjectWriteOperation *)
{
  effect.suggested.push_back(object);
  return 0;
}

TEST_CASE("RADOS ordered merge preserves late duplicate winners and native metadata",
          "[rgw][salad][rados][ordered]")
{
  fixture state;
  const auto truncated_shards = GENERATE(false, true);
  const std::vector<std::vector<std::string>> keys {{"a", "y"}, {"x", "y"}, {"y", "z"}};
  for (const auto& [index, names] : std::views::enumerate(keys)) {
    auto& shard = effect.shards[2 + 7 * index];
    shard.is_truncated = truncated_shards;
    for (const auto& key : names) {
      shard.dir.m.emplace(key, row(key, std::to_string(index) + key));
    }
  }
  auto& winner = effect.shards[16].dir.m.at("y");
  winner.key.instance = "instance";
  winner.flags = rgw_bucket_dir_entry::FLAG_VER | rgw_bucket_dir_entry::FLAG_CURRENT;
  winner.versioned_epoch = 42;
  winner.multipart_source_namespace = "source";
  const auto expected = linear_merge(10);
  REQUIRE("2y" == expected.rows.at("y").tag);

  RGWRados::ent_map_t output;
  bool truncated = false, filtered = true;
  rgw_obj_index_key marker {"unchanged"};
  REQUIRE(0 == state.merge(10, output, truncated, filtered, marker));
  CHECK(encoded(expected.rows) == encoded(output));
  CHECK(expected.marker == marker);
  CHECK(expected.truncated == truncated);
  CHECK(filtered);
  CHECK(effect.checked.empty());
}

TEST_CASE("RADOS merge retains incoming CLS filtering and empty truncated shard behavior",
          "[rgw][salad][rados][ordered]")
{
  fixture state;
  const auto incoming = GENERATE(false, true);
  const auto mixed = GENERATE(false, true);
  effect.shards[1].is_truncated = true;
  effect.shards[1].cls_filtered = !mixed;
  effect.shards[19].dir.m.emplace("a", row("a", "a"));
  RGWRados::ent_map_t output;
  bool truncated = false, filtered = incoming;
  rgw_obj_index_key marker;
  REQUIRE(0 == state.merge(10, output, truncated, filtered, marker));
  REQUIRE(1 == output.size());
  CHECK("a" == marker.name);
  CHECK(truncated);
  CHECK((incoming && !mixed) == filtered);
}

TEST_CASE("RADOS production merge agrees with a stable linear oracle",
          "[rgw][salad][rados][ordered]")
{
  fixture state;
  std::mt19937_64 random {0x5A1AD};
  for (unsigned test = 0; test < 300; ++test) {
    effect = {};
    const auto shard_count = 1 + random() % 17;
    for (unsigned index = 0; index < shard_count; ++index) {
      auto& shard = effect.shards[3 + 11 * index];
      shard.is_truncated = random() % 2;
      for (unsigned key = 0; key < 40; ++key) {
        if (0 != random() % 4) {
          continue;
        }
        std::string name(1 + random() % 3, static_cast<char>(7 * key));
        const auto tag = std::to_string(index) + "/" + std::to_string(key);
        auto entry = row(name, tag);
        entry.key.instance = "instance/" + tag;
        shard.dir.m.emplace(std::move(name), std::move(entry));
      }
    }
    const auto maximum = random() % 50;
    const auto expected = linear_merge(maximum);
    RGWRados::ent_map_t output;
    bool truncated = false, filtered = true;
    rgw_obj_index_key marker {"unchanged"};
    REQUIRE(0 == state.merge(maximum, output, truncated, filtered, marker));
    CHECK(encoded(expected.rows) == encoded(output));
    CHECK(expected.marker == marker);
    CHECK(expected.truncated == truncated);
  }
}

TEST_CASE("RADOS merge capacity follows materialized rows and reuses caller storage",
          "[rgw][salad][rados][ordered]")
{
  fixture state;
  const auto size = GENERATE(0U, 1U, 1001U);
  auto& shard = effect.shards[29];
  for (unsigned index = 0; index < size; ++index) {
    const auto key = std::to_string(10000 + index);
    shard.dir.m.emplace(key, row(key, key));
  }
  RGWRados::ent_map_t output;
  const auto reuse = GENERATE(false, true);
  if (reuse) {
    output.reserve(2000);
    output.emplace("old", row("old", "old"));
  }
  bool truncated = true, filtered = true;
  rgw_obj_index_key marker;
  REQUIRE(0 == state.merge(1001, output, truncated, filtered, marker));
  CHECK(size == output.size());
  CHECK((reuse ? 2000U : size) == output.capacity());
  CHECK_FALSE(truncated);
}

TEST_CASE("RADOS ordered merge preserves read errors and staged repair publication",
          "[rgw][salad][rados][ordered]")
{
  fixture state;
  auto& shard = effect.shards[7];
  auto pending = row("a", "a");
  pending.pending_map.emplace("pending", rgw_bucket_pending_info {});
  shard.dir.m.emplace("a", std::move(pending));
  auto missing = row("b", "b");
  missing.exists = false;
  shard.dir.m.emplace("b", std::move(missing));
  shard.dir.m.emplace("c", row("c", "c"));
  int expected = 0;
  SECTION("repair success") {}
  SECTION("missing row") { effect.disk_status["b"] = -ENOENT; }
  SECTION("fatal repair") { effect.disk_status["b"] = expected = -EIO; }
  SECTION("topology failure") { effect.open_error = expected = -EACCES; }
  SECTION("read failure") { effect.read_error = expected = -ESTALE; }

  RGWRados::ent_map_t output;
  bool truncated = false, filtered = true;
  rgw_obj_index_key marker {"unchanged"};
  REQUIRE(expected == state.merge(10, output, truncated, filtered, marker));
  if (0 != expected) {
    CHECK(effect.suggested.empty());
    CHECK("unchanged" == marker.name);
    return;
  }
  REQUIRE((std::vector<std::string> {"a", "b"}) == effect.checked);
  CHECK((std::vector<std::string> {"shard-7"}) == effect.suggested);
  CHECK("repaired" == output.at("a").meta.etag);
  CHECK(output.at("a").pending_map.empty());
  CHECK("c" == marker.name);
  CHECK((0 == effect.disk_status["b"]) == output.contains("b"));
}

TEST_CASE("RADOS merge returns the last missing native cursor on truncated exhaustion",
          "[rgw][salad][rados][ordered]")
{
  fixture state;
  auto& shard = effect.shards[37];
  shard.is_truncated = true;
  shard.dir.m.emplace("a", row("a", "a"));
  auto missing = row("z", "z");
  missing.key.instance = "missing-instance";
  missing.exists = false;
  shard.dir.m.emplace("z", std::move(missing));
  effect.disk_status["z"] = -ENOENT;
  RGWRados::ent_map_t output;
  bool truncated = false, filtered = true;
  rgw_obj_index_key marker;
  REQUIRE(0 == state.merge(10, output, truncated, filtered, marker));
  REQUIRE(1 == output.size());
  CHECK("z" == marker.name);
  CHECK("missing-instance" == marker.instance);
  CHECK(truncated);
  CHECK((std::vector<std::string> {"shard-37"}) == effect.suggested);
}

TEST_CASE("RADOS reader preserves filtering, delimiters, cursors and bounded output storage",
          "[rgw][salad][rados][ordered]")
{
  enum struct reader_case {
    plain, delimiter, prefix_filter, multipart_after, skip_namespace, empty_limit,
    current_rows, version_rows, cls_prefixes, prefix_bound, end_bound, rejected_rows,
    forced_repair, escaped_names, multipart_delimiter, long_names
  };
  using enum reader_case;

  fixture state;
  effect.paginate = true;
  auto& shard = effect.shards[9];
  const auto mode = GENERATE(plain, delimiter, prefix_filter, multipart_after, skip_namespace,
    empty_limit, current_rows, version_rows, cls_prefixes, prefix_bound, end_bound,
    rejected_rows, forced_repair, escaped_names, multipart_delimiter, long_names);
  RGWRados::Bucket::List listing {&state.rados, state.bucket, RGW_NO_SHARD, 0};
  std::vector<std::string> keys {"a", "b", "c"};
  std::vector<std::string> expected {"a", "b"};
  std::uint32_t maximum = 2;
  if (delimiter == mode) {
    keys = {"dir/a", "dir/b", "dir2/a"};
    listing.params.delim = "/";
    expected.clear();
  }
  if (prefix_filter == mode) {
    listing.params.access_list_filter = rgw::AccessListFilterPrefix("b");
    expected = {"b"};
  }
  if (multipart_after == mode) {
    keys = {"_multipart_a.upload.meta", "_multipart_b.upload.meta"};
    listing.params.ns = "multipart";
    listing.params.access_list_filter = MultipartMetaFilter;
    listing.params.after_key = "a";
    expected = {"_multipart_b.upload.meta"};
  }
  if (skip_namespace == mode) {
    keys = {"_bad", "_other_hidden", "a", "b", "c"};
  }
  if (empty_limit == mode) {
    maximum = 0;
    expected.clear();
  }
  if (current_rows == mode) {
    expected = {"b"};
  }
  if (version_rows == mode) {
    listing.params.list_versions = true;
  }
  if (cls_prefixes == mode) {
    keys = {"dir/", "dir2/"};
    listing.params.delim = "/";
    expected.clear();
  }
  if (prefix_bound == mode) {
    listing.params.prefix = "b";
    expected = {"b"};
  }
  if (end_bound == mode) {
    listing.params.end_marker.name = "b";
    expected = {"a"};
  }
  if (rejected_rows == mode) {
    listing.params.access_list_filter = [](const auto&, auto&) { return false; };
    expected.clear();
  }
  if (forced_repair == mode) {
    listing.params.force_check_filter = [](const auto& key) { return "b" == key; };
  }
  if (escaped_names == mode) {
    keys = {"__a", "__b", "__c"};
    expected = {"__a", "__b"};
  }
  if (multipart_delimiter == mode) {
    keys = {"_multipart_dir/a.upload.meta", "_multipart_dir/b.upload.meta"};
    listing.params.ns = "multipart";
    listing.params.access_list_filter = MultipartMetaFilter;
    listing.params.delim = "/";
    expected.clear();
  }
  if (long_names == mode) {
    const auto prefix = std::string(96, 'k');
    keys = {prefix + "a", prefix + "b", prefix + "c"};
    expected = {keys[0], keys[1]};
  }
  for (const auto& key : keys) {
    auto entry = row(key, key);
    if (current_rows == mode || version_rows == mode) {
      entry.key.instance = key + "-instance";
      entry.flags = rgw_bucket_dir_entry::FLAG_VER;
      if ("b" == key) {
        entry.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
      }
      if ("c" == key) {
        entry.flags |= rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
      }
    }
    if (cls_prefixes == mode) {
      entry.exists = false;
      entry.flags = rgw_bucket_dir_entry::FLAG_COMMON_PREFIX;
    }
    shard.dir.m.emplace(key, std::move(entry));
  }
  std::vector<rgw_bucket_dir_entry> output;
  std::map<std::string, bool> prefixes;
  bool truncated = false;
  REQUIRE(0 == listing.list_objects(&state.dpp, maximum, &output, &prefixes, &truncated, null_yield));
  CHECK(expected == std::ranges::to<std::vector>(output | std::views::transform(
    [](const auto& entry) { return entry.key.name; })));
  CHECK(output.size() <= output.capacity());
  CHECK(maximum >= output.capacity());
  REQUIRE_FALSE(effect.requests.empty());
  CHECK(9 == effect.requests.front().maximum);
  if (delimiter == mode || cls_prefixes == mode) {
    CHECK((std::map<std::string, bool> {{"dir/", true}, {"dir2/", true}}) == prefixes);
    CHECK(0 == output.capacity());
  }
  if (plain == mode || skip_namespace == mode || long_names == mode) {
    CHECK(truncated);
    CHECK(expected.back() == listing.get_next_marker().name);
    CHECK(2 == output.capacity());
    REQUIRE(0 == listing.list_objects(&state.dpp, maximum, &output, &prefixes, &truncated, null_yield));
    REQUIRE(1 == output.size());
    CHECK(keys.back() == output.front().key.name);
    CHECK_FALSE(truncated);
    CHECK(expected.back() == effect.requests.back().after.name);
  }
  if (multipart_after == mode) {
    REQUIRE(1 == effect.requests.size());
    CHECK(effect.requests.front().delimiter.empty());
    CHECK("b.upload.meta" == listing.get_next_marker().name);
    CHECK("multipart" == listing.get_next_marker().ns);
  }
  if (current_rows == mode || version_rows == mode) {
    CHECK("b-instance" == listing.get_next_marker().instance);
  }
  if (rejected_rows == mode) {
    CHECK(0 == output.capacity());
    CHECK("c" == listing.get_next_marker().name);
  }
  if (forced_repair == mode) {
    CHECK((std::vector<std::string> {"b"}) == effect.checked);
    REQUIRE(2 == output.size());
    CHECK("repaired" == output.back().meta.etag);
  }
  if (escaped_names == mode) {
    CHECK("_b" == listing.get_next_marker().name);
  }
  if (multipart_delimiter == mode) {
    CHECK((std::map<std::string, bool> {{"dir/", true}}) == prefixes);
    REQUIRE(1 == effect.requests.size());
    CHECK(effect.requests.front().delimiter.empty());
    CHECK(0 == output.capacity());
  }
}
