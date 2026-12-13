// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "operation/metadata_source_baseline.h"
#include "operation/metadata_source_repair.h"
#include "codec/zpp.h"
#include "render/metadata_source_repair.h"

#ifdef SALAD_HAVE_RAPIDCHECK
#include <rapidcheck.h>
#endif

#include <cstddef>
#include <cstdint>
#include <format>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace operation = rgw::salad::operation;
namespace render = datum::render;

static_assert(datum::serializable<operation::metadata_source_version> &&
              render::displayable<operation::metadata_source_version>);
static_assert(render::displayable<
                operation::metadata_source_baseline_record>);
static_assert(!datum::serializable<
                operation::metadata_source_baseline_record>);
static_assert(datum::serializable<
                operation::metadata_source_listing_projected> &&
              render::displayable<
                operation::metadata_source_listing_projected>);
static_assert(datum::serializable<
                operation::metadata_source_listing_fallback> &&
              render::displayable<
                operation::metadata_source_listing_fallback>);
static_assert(datum::serializable<
                operation::metadata_source_listing_removed> &&
              render::displayable<
                operation::metadata_source_listing_removed>);
static_assert(datum::serializable<
                operation::metadata_source_head_projected> &&
              render::displayable<operation::metadata_source_head_projected>);
static_assert(datum::serializable<operation::metadata_source_head_fallback> &&
              render::displayable<operation::metadata_source_head_fallback>);
static_assert(datum::serializable<
                operation::metadata_source_head_delete_marker> &&
              render::displayable<
                operation::metadata_source_head_delete_marker>);
static_assert(datum::serializable<
                operation::metadata_source_current_projected> &&
              render::displayable<
                operation::metadata_source_current_projected>);
static_assert(datum::serializable<
                operation::metadata_source_current_removed> &&
              render::displayable<
                operation::metadata_source_current_removed>);
static_assert(datum::serializable<operation::metadata_source_object_change> &&
              render::displayable<operation::metadata_source_object_change>);
static_assert(datum::serializable<operation::metadata_source_event> &&
              render::displayable<operation::metadata_source_event>);
static_assert(datum::serializable<
                operation::metadata_source_partition_state> &&
              render::displayable<
                operation::metadata_source_partition_state>);
static_assert(datum::serializable<operation::metadata_source_work_open> &&
              render::displayable<operation::metadata_source_work_open>);
static_assert(datum::serializable<
                operation::metadata_source_work_awaiting_join> &&
              render::displayable<
                operation::metadata_source_work_awaiting_join>);
static_assert(datum::serializable<
                operation::metadata_source_work_published> &&
              render::displayable<
                operation::metadata_source_work_published>);
static_assert(datum::serializable<operation::metadata_source_work_no_op> &&
              render::displayable<operation::metadata_source_work_no_op>);
static_assert(datum::serializable<
                operation::metadata_source_work_invalidated> &&
              render::displayable<
                operation::metadata_source_work_invalidated>);
static_assert(datum::serializable<operation::metadata_source_work> &&
              render::displayable<operation::metadata_source_work>);
static_assert(datum::serializable<operation::metadata_source_work_page> &&
              render::displayable<operation::metadata_source_work_page>);
static_assert(render::displayable<
                operation::metadata_source_work_transition>);
static_assert(!datum::serializable<
                operation::metadata_source_work_transition>);
static_assert(render::displayable<operation::metadata_source_publication>);
static_assert(!datum::serializable<operation::metadata_source_publication>);
static_assert(render::displayable<operation::metadata_source_repair_failure>);
static_assert(!datum::serializable<
                operation::metadata_source_repair_failure>);
static_assert(render::displayable<operation::metadata_source_repair_policy>);
static_assert(!datum::serializable<
                operation::metadata_source_repair_policy>);
static_assert(render::displayable<operation::metadata_source_repair_plan>);
static_assert(!datum::serializable<operation::metadata_source_repair_plan>);
static_assert(render::displayable<operation::metadata_source_repair_pass>);
static_assert(!datum::serializable<operation::metadata_source_repair_pass>);

struct memory_repair_partition final {
  operation::metadata_source_partition_state partition;
  std::vector<operation::metadata_source_work> work;

  operation::metadata_source_work& add(
    std::string token,
    data::object_identity object)
  {
    auto assigned = operation::assign_metadata_source_work(
      partition, std::nullopt, std::move(token), std::move(object),
      "locator", operation::metadata_source_work_kind::repair);
    partition = std::move(assigned.partition);
    work.push_back(std::move(assigned.work));

    return work.back();
  }

  operation::metadata_source_work_page read_open(
    const operation::metadata_source_work_position after,
    const std::uint32_t maximum)
  {
    operation::metadata_source_work_page page {
      .partition = partition,
      .after = after,
      .next = after
    };

    for (const auto& item : work) {
      if (item.position <= after ||
          operation::metadata_source_work_terminal(item)) {
        continue;
      }

      if (maximum == page.work.size()) {
        page.truncated = true;
        break;
      }

      page.next = item.position;
      page.work.push_back(item);
    }

    return page;
  }

  operation::metadata_source_work_transition observe_no_op(
    const operation::metadata_source_work& observed)
  {
    auto& current = find(observed);
    current = operation::complete_metadata_source_work(current);

    return {
      .partition = partition,
      .work = current,
      .replayed = true
    };
  }

  operation::metadata_source_work_transition defer(
    const operation::metadata_source_work& observed,
    const std::uint64_t retry_after)
  {
    auto& current = find(observed);
    if (current.attempts != observed.attempts) {
      throw std::runtime_error { "stale repair attempt" };
    }

    ++current.attempts;
    current.retry_after = retry_after;

    return {
      .partition = partition,
      .work = current
    };
  }

  operation::metadata_source_work_transition invalidate(
    const operation::metadata_source_work& observed,
    std::string reason)
  {
    auto& current = find(observed);
    auto invalidated = operation::invalidate_metadata_source_work(
      partition, current, std::move(reason));
    partition = std::move(invalidated.partition);
    current = std::move(invalidated.work);

    return {
      .partition = partition,
      .work = current,
      .replayed = invalidated.replayed
    };
  }

private:
  operation::metadata_source_work& find(
    const operation::metadata_source_work& observed)
  {
    const auto found = std::ranges::find(work, observed.token,
                                         &operation::metadata_source_work::token);
    if (std::ranges::end(work) == found ||
        !operation::same_metadata_source_work_identity(*found, observed)) {
      throw std::runtime_error { "unknown repair work" };
    }

    return *found;
  }
};

constexpr data::bucket_identity bucket()
{
  return {
    .tenant = "tenant",
    .name = "photos",
    .instance = "bucket-instance"
  };
}

constexpr data::object_identity object(
  std::string instance = "version-1")
{
  return {
    .bucket = bucket(),
    .name = "image.jpg",
    .instance = std::move(instance)
  };
}

constexpr data::bucket_index_entry listing(
  const data::version_visibility visibility =
    data::version_visibility::current,
  const data::object_kind kind = data::object_kind::normal)
{
  return {
    .object = object(),
    .epoch = 7,
    .exists = data::object_kind::normal == kind,
    .visibility = visibility,
    .kind = kind,
    .listing = {
      .category = data::object_category::main,
      .size = 1'024,
      .accounted_size = 1'024,
      .owner = {
        .id = "owner",
        .display_name = "Owner"
      },
      .etag = "etag",
      .content_type = "image/jpeg",
      .storage_class = "STANDARD"
    }
  };
}

inline data::bucket_index_entry projected_listing(
  const data::version_visibility visibility =
    data::version_visibility::current,
  const data::object_kind kind = data::object_kind::normal)
{
  return *operation::project_bucket_index_entry(listing(visibility, kind));
}

inline data::object_metadata_record projected_metadata()
{
  auto version = listing();
  data::object_metadata_record metadata {
    .version = {
      .object = version.object,
      .visibility = version.visibility,
      .kind = version.kind,
      .exists = version.exists,
      .listing = version.listing,
      .epoch = version.epoch
    },
    .storage = {
      .object = version.object,
      .storage_version = {
        .pool = 11,
        .epoch = 19
      }
    },
    .attrs = {
      {
        .name = "user.rgw.content_type",
        .value = {std::byte {0x69}}
      }
    }
  };

  return *operation::project_object_metadata(std::move(metadata));
}

inline data::object_current_pointer current_pointer(
  const data::object_kind kind = data::object_kind::normal)
{
  return {
    .object = operation::metadata_source_name_of(object()),
    .current_instance = object().instance,
    .kind = kind,
    .epoch = 7
  };
}

inline operation::metadata_source_epoch source_epoch()
{
  return {
    .scope = {
      .cluster_fsid = "cluster-a",
      .zone_id = "zone-a"
    },
    .epoch = "source-epoch",
    .bucket = bucket(),
    .bucket_marker = "bucket-marker",
    .bucket_instance_revision = {
      .version = 3,
      .tag = "bucket-revision"
    },
    .placement_configuration_revision = {
      .version = 5,
      .tag = "placement-revision"
    },
    .index = {
      .kind = data::bucket_index_kind::normal,
      .shards = 1
    },
    .index_pool = {
      .id = 7,
      .name = "default.rgw.buckets.index"
    },
    .data_pools = {
      {
        .id = 11,
        .name = "default.rgw.buckets.data"
      }
    },
    .partitions = {
      {
        .object = ".dir.bucket-instance"
      }
    }
  };
}

inline operation::metadata_source_baseline_record baseline_record(
  data::bucket_index_entry entry = listing())
{
  return {
    .listing = std::move(entry),
    .asserted_head_version = {
      .pool = 11,
      .epoch = 19
    }
  };
}

inline operation::metadata_source_event projected_event()
{
  const auto metadata = projected_metadata();

  return {
    .token = "work-1",
    .changes = {
      {
        .object = operation::metadata_source_name_of(metadata.version.object),
        .exact = {
          operation::metadata_source_listing_projected {
            .listing = projected_listing()
          }
        },
        .current = operation::metadata_source_current_projected {
          .current = current_pointer(),
          .head = operation::metadata_source_head_projected {
            .metadata = metadata
          }
        }
      }
    }
  };
}

TEST_CASE("SALad source producer values have canonical displays",
          "[rgw][salad][source-producer][display]")
{
  const auto event = projected_event();
  const auto standard = std::format("{}", event);

  CHECK(standard == fmt::format("{}", event));
  CHECK(std::string::npos != standard.find("metadata_source_event{"));
  CHECK(std::string::npos != standard.find(
          "metadata_source_listing_projected{"));
  CHECK(std::string::npos != standard.find("<redacted:1 bytes>"));
  CHECK("fallback" == fmt::format(
          "{}", operation::metadata_projection_disposition::fallback));
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<operation::metadata_source_work_kind>(255)));

  const auto baseline = fmt::format("{}", baseline_record());

  CHECK(std::string::npos != baseline.find(
          "metadata_source_baseline_record{listing=bucket_index_entry{"));
  CHECK(std::string::npos != baseline.find(
          "asserted_head_version=version_clock{pool=11, epoch=19}"));

  const auto assigned = operation::assign_metadata_source_work(
    operation::metadata_source_partition_state {}, std::nullopt,
    "write-1", object(), "locator", operation::metadata_source_work_kind::write);
  const auto transition = operation::metadata_source_work_transition {
    .partition = assigned.partition,
    .work = assigned.work,
    .replayed = assigned.replayed
  };
  const auto displayed_transition = fmt::format("{}", transition);

  CHECK(std::string::npos != displayed_transition.find(
          "metadata_source_work_transition{"));
  CHECK(std::string::npos != displayed_transition.find(
          "metadata_source_work_open{}"));
  CHECK(std::string::npos != displayed_transition.find("kind=write"));
}

TEST_CASE("SALad baseline projects one asserted current record",
          "[rgw][salad][source-producer]")
{
  CHECK(operation::metadata_source_baseline_needs_head(listing()));

  const auto projected = operation::project_metadata_source_baseline(
    source_epoch(), baseline_record(), projected_metadata());

  REQUIRE(projected);
  REQUIRE(*projected);
  const auto& change = **projected;

  CHECK_NOTHROW(operation::validate_metadata_source_object_change(change));
  REQUIRE(change.current);

  const auto& current =
    std::get<operation::metadata_source_current_projected>(
      *change.current);
  CHECK(std::holds_alternative<operation::metadata_source_head_projected>(
    current.head));
}

TEST_CASE("SALad baseline avoids unnecessary noncurrent and marker HEADs",
          "[rgw][salad][source-producer]")
{
  auto noncurrent = listing(data::version_visibility::noncurrent);
  CHECK_FALSE(operation::metadata_source_baseline_needs_head(noncurrent));

  auto projected = operation::project_metadata_source_baseline(
    source_epoch(), baseline_record(std::move(noncurrent)));

  REQUIRE(projected);
  REQUIRE(*projected);
  CHECK_FALSE((**projected).current);

  auto marker = listing(
    data::version_visibility::current, data::object_kind::delete_marker);
  marker.listing.category = data::object_category::none;
  CHECK_FALSE(operation::metadata_source_baseline_needs_head(marker));

  projected = operation::project_metadata_source_baseline(
    source_epoch(), baseline_record(std::move(marker)));

  REQUIRE(projected);
  REQUIRE(*projected);
  const auto& change = **projected;

  REQUIRE(change.current);
  const auto& exact = std::get<operation::metadata_source_listing_projected>(
    change.exact.front());
  CHECK(data::object_category::main == exact.listing.listing.category);

  const auto& current =
    std::get<operation::metadata_source_current_projected>(
      *change.current);
  CHECK(std::holds_alternative<
    operation::metadata_source_head_delete_marker>(current.head));
}

TEST_CASE("SALad baseline preserves explicit fallback and omission",
          "[rgw][salad][source-producer]")
{
  auto appendable = listing();
  appendable.listing.appendable = true;
  CHECK_FALSE(operation::metadata_source_baseline_needs_head(appendable));

  auto projected = operation::project_metadata_source_baseline(
    source_epoch(), baseline_record(std::move(appendable)));

  REQUIRE(projected);
  REQUIRE(*projected);
  const auto& change = **projected;

  REQUIRE(change.current);
  CHECK(std::holds_alternative<operation::metadata_source_listing_fallback>(
    change.exact.front()));

  const auto& current =
    std::get<operation::metadata_source_current_projected>(
      *change.current);
  CHECK(std::holds_alternative<operation::metadata_source_head_fallback>(
    current.head));

  auto internal = listing();
  internal.object.ns = "multipart";

  projected = operation::project_metadata_source_baseline(
    source_epoch(), baseline_record(std::move(internal)));

  REQUIRE(projected);
  CHECK_FALSE(*projected);
}

TEST_CASE("SALad baseline retains a listing when only HEAD must fall back",
          "[rgw][salad][source-producer]")
{
  auto head = projected_metadata();
  head.attrs.push_back({
    .name = "user.rgw.user_manifest"
  });

  const auto projected = operation::project_metadata_source_baseline(
    source_epoch(), baseline_record(), std::move(head));

  REQUIRE(projected);
  REQUIRE(*projected);
  const auto& change = **projected;

  CHECK(std::holds_alternative<operation::metadata_source_listing_projected>(
    change.exact.front()));
  REQUIRE(change.current);

  const auto& current =
    std::get<operation::metadata_source_current_projected>(
      *change.current);
  CHECK(std::holds_alternative<operation::metadata_source_head_fallback>(
    current.head));
}

TEST_CASE("SALad baseline rejects missing or mismatched HEAD evidence",
          "[rgw][salad][source-producer]")
{
  const auto check_invalid = [](
    operation::metadata_source_baseline_record record,
    std::optional<data::object_metadata_record> head = std::nullopt) {
    const auto projected = operation::project_metadata_source_baseline(
      source_epoch(), std::move(record), std::move(head));

    REQUIRE_FALSE(projected);
    CHECK(operation::metadata_projection_rejection::invalid_storage_witness ==
          projected.error());
  };

  check_invalid(baseline_record());

  auto unknown_pool = baseline_record();
  unknown_pool.asserted_head_version.pool = 12;
  check_invalid(std::move(unknown_pool), projected_metadata());

  auto changed_head = projected_metadata();
  ++changed_head.storage.storage_version.epoch;
  check_invalid(baseline_record(), std::move(changed_head));

  auto another_object = projected_metadata();
  another_object.storage.object.name = "another-object";
  check_invalid(baseline_record(), std::move(another_object));

  auto invalid_head = projected_metadata();
  invalid_head.version.exists = false;
  check_invalid(baseline_record(), std::move(invalid_head));

  auto another_bucket = baseline_record();
  another_bucket.listing.object.bucket.instance = "another-bucket";
  check_invalid(std::move(another_bucket), projected_metadata());
}

TEST_CASE("SALad source events carry complete current views",
          "[rgw][salad][source-producer]")
{
  const auto event = projected_event();

  CHECK_NOTHROW(operation::validate_metadata_source_event(event));
  CHECK(event == datum::from_bytes<operation::metadata_source_event>(
                   datum::to_bytes(event)));
}

static_assert(!std::is_constructible_v<operation::metadata_source_version_view,
                                       operation::metadata_source_version&&>);
static_assert(!std::is_constructible_v<operation::metadata_source_version_view,
                                       const operation::metadata_source_version&&>);
static_assert(!datum::owning_value<operation::metadata_source_version_view>);

TEST_CASE("SALad version comparisons borrow listing identities while durable records own them",
          "[rgw][salad][source-producer]")
{
  auto event = projected_event();
  auto& state = event.changes.front().exact.front();
  auto *object = &std::get<operation::metadata_source_listing_projected>(state).listing.object;
  SECTION("projected") {}
  SECTION("fallback") {
    state = operation::metadata_source_listing_fallback {
      .version = operation::metadata_source_version_value_of(state),
      .reason = operation::metadata_projection_rejection::manifest_object
    };
    object = &std::get<operation::metadata_source_listing_fallback>(state).version.object;
  }
  SECTION("removed") {
    state = operation::metadata_source_listing_removed {
      .version = operation::metadata_source_version_value_of(state)
    };
    object = &std::get<operation::metadata_source_listing_removed>(state).version.object;
  }
  const auto borrowed = operation::metadata_source_version_view_of(state);
  const auto owning = operation::metadata_source_version_value_of(state);
  CHECK(object == &borrowed.object);
  object->name.append(64, 'x');
  CHECK(object->name == borrowed.object.name);
  CHECK(owning.object.name != borrowed.object.name);
}

TEST_CASE("SALad version comparisons borrow every HEAD representation",
          "[rgw][salad][source-producer]")
{
  auto event = projected_event();
  auto& state = std::get<operation::metadata_source_current_projected>(
    *event.changes.front().current).head;
  auto *object = &std::get<operation::metadata_source_head_projected>(state).metadata.version.object;
  SECTION("projected") {}
  SECTION("fallback") {
    state = operation::metadata_source_head_fallback {
      .version = operation::metadata_source_version_value_of(state),
      .reason = operation::metadata_projection_rejection::manifest_object
    };
    object = &std::get<operation::metadata_source_head_fallback>(state).version.object;
  }
  SECTION("delete marker") {
    state = operation::metadata_source_head_delete_marker {
      .version = operation::metadata_source_version_value_of(state)
    };
    object = &std::get<operation::metadata_source_head_delete_marker>(state).version.object;
  }
  const auto borrowed = operation::metadata_source_version_view_of(state);
  CHECK(object == &borrowed.object);
  object->name.append(64, 'x');
  CHECK(object->name == borrowed.object.name);
}

TEST_CASE("SALad durable version construction consumes an owned identity",
          "[rgw][salad][source-producer]")
{
  auto source = listing();
  source.object.name.assign(128, 'x');
  const auto *payload = source.object.name.data();
  const auto version = operation::metadata_source_version_for(std::move(source));
  CHECK(payload == version.object.name.data());
  CHECK(128 == std::size(version.object.name));
}

TEST_CASE("SALad source events distinguish fallback and removal",
          "[rgw][salad][source-producer]")
{
  auto unsupported = listing();
  unsupported.listing.appendable = true;
  const auto version = operation::metadata_source_version_for(unsupported);
  const operation::metadata_source_event fallback {
    .token = "fallback",
    .changes = {
      {
        .object = operation::metadata_source_name_of(unsupported.object),
        .exact = {
          operation::metadata_source_listing_fallback {
            .version = version,
            .reason =
              operation::metadata_projection_rejection::appendable_object
          }
        },
        .current = operation::metadata_source_current_projected {
          .current = current_pointer(),
          .head = operation::metadata_source_head_fallback {
            .version = version,
            .reason =
              operation::metadata_projection_rejection::appendable_object
          }
        }
      }
    }
  };
  CHECK_NOTHROW(operation::validate_metadata_source_event(fallback));

  const operation::metadata_source_event removed {
    .token = "removed",
    .changes = {
      {
        .object = operation::metadata_source_name_of(unsupported.object),
        .exact = {
          operation::metadata_source_listing_removed {
            .version = version
          }
        },
        .current = operation::metadata_source_current_removed {}
      }
    }
  };
  CHECK_NOTHROW(operation::validate_metadata_source_event(removed));
}

TEST_CASE("SALad source events represent delete-marker selection",
          "[rgw][salad][source-producer]")
{
  const auto marker = projected_listing(
    data::version_visibility::current,
    data::object_kind::delete_marker);
  const auto version = operation::metadata_source_version_for(marker);
  const operation::metadata_source_event event {
    .token = "delete-marker",
    .changes = {
      {
        .object = operation::metadata_source_name_of(marker.object),
        .exact = {
          operation::metadata_source_listing_projected {
            .listing = marker
          }
        },
        .current = operation::metadata_source_current_projected {
          .current = current_pointer(data::object_kind::delete_marker),
          .head = operation::metadata_source_head_delete_marker {
            .version = version
          }
        }
      }
    }
  };

  CHECK_NOTHROW(operation::validate_metadata_source_event(event));
}

TEST_CASE("SALad source events replace one current version atomically",
          "[rgw][salad][source-producer]")
{
  auto event = projected_event();
  auto previous = listing();
  previous.object.instance = "version-0";
  previous.epoch = 6;
  event.changes.front().exact.insert(
    std::begin(event.changes.front().exact),
    operation::metadata_source_listing_removed {
      .version = operation::metadata_source_version_for(previous)
    });

  CHECK_NOTHROW(operation::validate_metadata_source_event(event));
}

TEST_CASE("SALad source events reject incoherent or duplicate views",
          "[rgw][salad][source-producer]")
{
  auto event = projected_event();
  auto& current = std::get<operation::metadata_source_current_projected>(
    *event.changes.front().current);
  current.current.current_instance = "another-version";
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  event.changes.front().exact.push_back(event.changes.front().exact.front());
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  auto duplicate_key = std::get<operation::metadata_source_listing_projected>(
    event.changes.front().exact.front());
  duplicate_key.listing.visibility = data::version_visibility::noncurrent;
  event.changes.front().exact.emplace_back(std::move(duplicate_key));
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  auto repeated_version =
    std::get<operation::metadata_source_listing_projected>(
      event.changes.front().exact.front());
  repeated_version.listing.epoch = 8;
  event.changes.front().exact.emplace_back(std::move(repeated_version));
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  event.changes.push_back(event.changes.front());
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  event.changes.front().current =
    operation::metadata_source_current_removed {};
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  event.changes.front().current.reset();
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  auto& exact = std::get<operation::metadata_source_listing_projected>(
    event.changes.front().exact.front());
  exact.listing.visibility = data::version_visibility::noncurrent;
  event.changes.front().current =
    operation::metadata_source_current_removed {};
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  auto& head = std::get<operation::metadata_source_head_projected>(
    std::get<operation::metadata_source_current_projected>(
      *event.changes.front().current).head);
  head.metadata.version.listing.size = 2'048;
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  const auto version = operation::metadata_source_version_for(
    std::get<operation::metadata_source_listing_projected>(
      event.changes.front().exact.front()).listing);
  event.changes.front().exact.front() =
    operation::metadata_source_listing_fallback {
      .version = version,
      .reason = operation::metadata_projection_rejection::appendable_object
    };
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  auto& fallback_current =
    std::get<operation::metadata_source_current_projected>(
      *event.changes.front().current);
  event.changes.front().exact.front() =
    operation::metadata_source_listing_fallback {
      .version = version,
      .reason = operation::metadata_projection_rejection::appendable_object
    };
  fallback_current.head = operation::metadata_source_head_fallback {
    .version = version,
    .reason = operation::metadata_projection_rejection::manifest_object
  };
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  auto another_current =
    std::get<operation::metadata_source_listing_projected>(
      event.changes.front().exact.front());
  another_current.listing.object.instance = "another-version";
  another_current.listing.epoch = 8;
  event.changes.front().exact.emplace_back(std::move(another_current));
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);

  event = projected_event();
  for (auto i = std::size_t {1};
       i <= operation::maximum_metadata_source_exact_changes; ++i) {
    auto extra = std::get<operation::metadata_source_listing_projected>(
      event.changes.front().exact.front());
    extra.listing.object.instance = "version-" + std::to_string(1 + i);
    extra.listing.epoch = 7 + i;
    extra.listing.visibility = data::version_visibility::noncurrent;
    event.changes.front().exact.emplace_back(std::move(extra));
  }
  CHECK_THROWS_AS(operation::validate_metadata_source_event(event),
                  std::invalid_argument);
}

TEST_CASE("SALad source work assignment is monotonic and replay-safe",
          "[rgw][salad][source-producer]")
{
  auto first = operation::assign_metadata_source_work(
    {}, std::nullopt, "work-1", object(), "locator",
    operation::metadata_source_work_kind::write);
  REQUIRE_FALSE(first.replayed);
  CHECK(1 == first.work.position.value);
  CHECK(1 == first.partition.work_high_water.value);

  const auto replay = operation::assign_metadata_source_work(
    first.partition, first.work, "work-1", object(), "locator",
    operation::metadata_source_work_kind::write);
  CHECK(replay.replayed);
  CHECK(first.work == replay.work);
  CHECK(first.partition == replay.partition);

  const auto second = operation::assign_metadata_source_work(
    replay.partition, std::nullopt, "work-2", object("version-2"),
    "locator", operation::metadata_source_work_kind::remove);
  CHECK(2 == second.work.position.value);

  CHECK_THROWS_AS(operation::assign_metadata_source_work(
                    second.partition, first.work, "work-1",
                    object("version-2"), "locator",
                    operation::metadata_source_work_kind::write),
                  std::invalid_argument);

  auto invalid_kind = second.work;
  invalid_kind.kind = static_cast<operation::metadata_source_work_kind>(91);
  CHECK_THROWS_AS(operation::validate_metadata_source_work(invalid_kind),
                  std::invalid_argument);
}

TEST_CASE("SALad source work has one idempotent terminal outcome",
          "[rgw][salad][source-producer]")
{
  const auto assigned = operation::assign_metadata_source_work(
    {}, std::nullopt, "work", object(), "locator",
    operation::metadata_source_work_kind::write);
  const auto awaiting = operation::await_metadata_source_join(assigned.work);
  CHECK(awaiting == operation::await_metadata_source_join(awaiting));

  auto event = projected_event();
  event.token = assigned.work.token;
  const auto published = operation::publish_metadata_source_event(
    assigned.partition, awaiting, event);
  CHECK(1 == published.partition.event_high_water.value);
  CHECK(operation::metadata_source_work_terminal(published.work));

  const auto replay = operation::publish_metadata_source_event(
    published.partition, published.work, event, published.event);
  CHECK(replay.replayed);
  CHECK(published.work == replay.work);

  const auto next_work = operation::assign_metadata_source_work(
    published.partition, std::nullopt, "work-2", object("version-2"),
    "locator", operation::metadata_source_work_kind::write);
  auto later_event = event;
  later_event.token = next_work.work.token;
  const auto later_publication = operation::publish_metadata_source_event(
    next_work.partition, next_work.work, later_event);
  const auto delayed_publication = operation::publish_metadata_source_event(
    later_publication.partition, published.work, event, published.event);
  const operation::metadata_source_work_transition delayed_transition {
    .partition = delayed_publication.partition,
    .work = delayed_publication.work,
    .replayed = delayed_publication.replayed
  };
  CHECK_NOTHROW(operation::validate_metadata_source_work_transition(
    assigned.work, later_publication.partition, delayed_transition));

  auto conflicting = event;
  conflicting.changes.front().current.reset();
  CHECK_THROWS_AS(operation::publish_metadata_source_event(
                    published.partition, published.work,
                    std::move(conflicting), published.event),
                  std::invalid_argument);
  CHECK_THROWS_AS(operation::complete_metadata_source_work(published.work),
                  std::logic_error);

  const auto no_op = operation::complete_metadata_source_work(assigned.work);
  CHECK(no_op == operation::complete_metadata_source_work(no_op));
  CHECK_THROWS_AS(operation::complete_metadata_source_work(awaiting),
                  std::logic_error);

  auto invalid_no_op = no_op;
  invalid_no_op.retry_after = 1;
  CHECK_THROWS_AS(operation::validate_metadata_source_work(invalid_no_op),
                  std::invalid_argument);

  CHECK_THROWS_AS(operation::invalidate_metadata_source_work(
                    assigned.partition, no_op, "cannot canonicalize"),
                  std::logic_error);

  const auto invalidated = operation::invalidate_metadata_source_work(
    assigned.partition, assigned.work, "cannot canonicalize");
  CHECK(1 == invalidated.partition.invalidation_generation);
  CHECK(invalidated.work ==
        datum::from_bytes<operation::metadata_source_work>(
          datum::to_bytes(invalidated.work)));

  auto acknowledged = invalidated.partition;
  acknowledged.invalidation_reason.clear();
  CHECK_NOTHROW(
    operation::validate_metadata_source_partition_state(acknowledged));

  const auto invalidation_replay =
    operation::invalidate_metadata_source_work(
      invalidated.partition, invalidated.work, "cannot canonicalize");
  CHECK(invalidation_replay.replayed);
  CHECK(invalidated.work == invalidation_replay.work);
  CHECK(1 == invalidation_replay.partition.invalidation_generation);

  const auto later_work = operation::assign_metadata_source_work(
    invalidated.partition, std::nullopt, "later-work",
    object("version-2"), "locator",
    operation::metadata_source_work_kind::remove);
  const auto later_invalidation = operation::invalidate_metadata_source_work(
    later_work.partition, later_work.work, "later invalidation");
  const auto delayed_replay = operation::invalidate_metadata_source_work(
    later_invalidation.partition, invalidated.work, "cannot canonicalize");
  CHECK(delayed_replay.replayed);
  CHECK(1 == std::get<operation::metadata_source_work_invalidated>(
               delayed_replay.work.state).generation);
  CHECK(2 == delayed_replay.partition.invalidation_generation);
  CHECK_NOTHROW(operation::validate_metadata_source_work_transition(
    assigned.work, assigned.partition, delayed_replay));
  CHECK_NOTHROW(operation::validate_metadata_source_work_transition(
    assigned.work, later_invalidation.partition, delayed_replay));

  auto stale_partition = invalidated.partition;
  stale_partition.invalidation_generation = 0;
  stale_partition.invalidation_reason.clear();
  CHECK_THROWS_AS(operation::invalidate_metadata_source_work(
                    stale_partition, invalidated.work,
                    "cannot canonicalize"),
                  std::invalid_argument);

  auto conflicting_partition = invalidated.partition;
  conflicting_partition.invalidation_reason = "another invalidation";
  CHECK_THROWS_AS(operation::invalidate_metadata_source_work(
                    conflicting_partition, invalidated.work,
                    "cannot canonicalize"),
                  std::invalid_argument);
}

TEST_CASE("SALad source work pages must make progress when truncated",
          "[rgw][salad][source-producer]")
{
  const operation::metadata_source_work_page stalled {
    .truncated = true
  };

  CHECK_THROWS_AS(operation::validate_metadata_source_work_page(stalled),
                  std::invalid_argument);
}

TEST_CASE("SALad source repair is bounded and backs off",
          "[rgw][salad][source-producer]")
{
  const operation::metadata_source_repair_policy policy {
    .maximum_attempts = 3,
    .initial_backoff = 10,
    .maximum_backoff = 25
  };
  auto work = operation::assign_metadata_source_work(
    {}, std::nullopt, "repair", object(), "locator",
    operation::metadata_source_work_kind::repair).work;

  auto plan = operation::defer_metadata_source_repair(work, policy, 100);
  CHECK(operation::metadata_source_repair_status::deferred == plan.status);
  CHECK(110 == plan.work.retry_after);
  CHECK(operation::metadata_source_repair_status::deferred ==
        operation::metadata_source_repair_status_for(
          plan.work, policy, 109));

  plan = operation::defer_metadata_source_repair(
    std::move(plan.work), policy, 110);
  CHECK(130 == plan.work.retry_after);
  plan = operation::defer_metadata_source_repair(
    std::move(plan.work), policy, 130);
  CHECK(operation::metadata_source_repair_status::exhausted == plan.status);
  CHECK(operation::metadata_source_repair_status::exhausted ==
        operation::metadata_source_repair_status_for(
          plan.work, policy, plan.work.retry_after));
}

TEST_CASE("SALad source repair values have canonical displays",
          "[rgw][salad][source-producer][display]")
{
  const auto failure = operation::metadata_source_repair_failure {
    .kind = operation::metadata_source_repair_failure_kind::invalidate,
    .reason = "malformed source metadata"
  };
  const auto standard = std::format("{}", failure);

  CHECK(standard == fmt::format("{}", failure));
  CHECK(std::string::npos != standard.find(
          "metadata_source_repair_failure{"));
  CHECK(std::string::npos != standard.find("kind=invalidate"));

  const auto pass = operation::metadata_source_repair_pass {
    .examined = 7,
    .resolved = 5,
    .deferred = 1,
    .invalidated = 1,
    .truncated = true
  };
  const auto displayed_pass = fmt::format("{}", pass);

  CHECK(std::string::npos != displayed_pass.find(
          "metadata_source_repair_pass{"));
  CHECK(std::string::npos != displayed_pass.find("resolved=5"));
  CHECK("unknown(255)" == fmt::format(
          "{}", static_cast<operation::metadata_source_repair_status>(255)));
}

TEST_CASE("SALad source repair passes are bounded, fair, and durable",
          "[rgw][salad][source-producer]")
{
  memory_repair_partition source;
  auto& waiting = source.add("waiting", object("version-1"));
  ++waiting.attempts;
  waiting.retry_after = 200;
  source.add("complete", object("version-2"));
  source.add("retry", object("version-3"));

  const operation::metadata_source_repair_policy policy {
    .maximum_attempts = 2,
    .initial_backoff = 10,
    .maximum_backoff = 20
  };
  auto resolve = [&source](const operation::metadata_source_work& work)
    -> operation::metadata_source_repair_result {
    if ("complete" == work.token) {
      return source.observe_no_op(work);
    }

    return std::unexpected { operation::metadata_source_repair_failure {
      .kind = operation::metadata_source_repair_failure_kind::retry,
      .reason = "head read unavailable"
    } };
  };

  auto first = operation::repair_metadata_source_partition(
    source, resolve, 100, policy, {}, 2);
  CHECK(2 == first.examined);
  CHECK(1 == first.waiting);
  CHECK(1 == first.resolved);
  CHECK(2 == first.next.value);
  CHECK(first.truncated);

  auto second = operation::repair_metadata_source_partition(
    source, resolve, 100, policy, first.next, 2);
  CHECK(1 == second.examined);
  CHECK(1 == second.deferred);
  CHECK(0 == second.next.value);
  CHECK_FALSE(second.truncated);
  CHECK(110 == source.work.back().retry_after);

  auto third = operation::repair_metadata_source_partition(
    source, resolve, 110, policy, first.next, 2);
  CHECK(1 == third.examined);
  CHECK(1 == third.invalidated);
  CHECK(1 == third.partition.invalidation_generation);
  CHECK(operation::metadata_source_work_terminal(source.work.back()));
}

TEST_CASE("SALad source repair rejects a resolver's mismatched transition",
          "[rgw][salad][source-producer]")
{
  memory_repair_partition source;
  const auto wrong = source.add("wrong", object("version-1"));
  source.add("expected", object("version-2"));

  auto resolve = [&source, wrong](const operation::metadata_source_work&)
    -> operation::metadata_source_repair_result {
    return source.observe_no_op(wrong);
  };

  CHECK_THROWS_AS(operation::repair_metadata_source_partition(
                    source, resolve, 100, {}, {1}, 1),
                  std::runtime_error);
}

TEST_CASE("SALad source repair accepts a concurrent terminal receipt",
          "[rgw][salad][source-producer]")
{
  memory_repair_partition source;
  source.add("concurrent", object());

  auto resolve = [&source](const operation::metadata_source_work& work)
    -> operation::metadata_source_repair_result {
    source.work.front().attempts = 2;

    return source.observe_no_op(work);
  };

  const auto pass = operation::repair_metadata_source_partition(
    source, resolve, 100);
  CHECK(1 == pass.resolved);
  CHECK(2 == source.work.front().attempts);
}

TEST_CASE("SALad source repair rejects malformed resolver outcomes",
          "[rgw][salad][source-producer]")
{
  memory_repair_partition source;
  source.add("expected", object());

  auto changes_attempts = [&source](
    const operation::metadata_source_work& work)
    -> operation::metadata_source_repair_result {
    auto result = source.invalidate(work, "cannot resolve work");
    ++result.work.attempts;

    return result;
  };
  CHECK_THROWS_AS(operation::repair_metadata_source_partition(
                    source, changes_attempts, 100),
                  std::runtime_error);

  memory_repair_partition invented_no_op_source;
  invented_no_op_source.add("invented-no-op", object());
  auto invented_no_op = [&invented_no_op_source](
    const operation::metadata_source_work& work)
    -> operation::metadata_source_repair_result {
    auto result = invented_no_op_source.observe_no_op(work);
    result.replayed = false;

    return result;
  };
  CHECK_THROWS_AS(operation::repair_metadata_source_partition(
                    invented_no_op_source, invented_no_op, 100),
                  std::runtime_error);

  memory_repair_partition invalid_failure_source;
  invalid_failure_source.add("invalid-failure", object());
  auto invalid_failure = [](const operation::metadata_source_work&)
    -> operation::metadata_source_repair_result {
    return std::unexpected { operation::metadata_source_repair_failure {
      .kind = static_cast<operation::metadata_source_repair_failure_kind>(91)
    } };
  };
  CHECK_THROWS_AS(operation::repair_metadata_source_partition(
                    invalid_failure_source, invalid_failure, 100),
                  std::runtime_error);
}

#ifdef SALAD_HAVE_RAPIDCHECK
TEST_CASE("SALad generated source work histories preserve their identity",
          "[rgw][salad][source-producer][property]")
{
  CHECK(rc::check("source work positions survive replay and completion",
                  [](const std::vector<std::uint8_t>& generated) {
    auto partition = operation::metadata_source_partition_state {};
    const auto count = std::min(generated.size(), std::size_t {64});

    for (auto i = std::size_t {0}; i < count; ++i) {
      auto assigned = operation::assign_metadata_source_work(
        partition, std::nullopt, "work-" + std::to_string(i),
        object("version-" + std::to_string(i)), "locator",
        0 == generated[i] % 2
          ? operation::metadata_source_work_kind::write
          : operation::metadata_source_work_kind::remove);
      partition = assigned.partition;
      RC_ASSERT(1 + i == assigned.work.position.value);

      const auto replay = operation::assign_metadata_source_work(
        partition, assigned.work, assigned.work.token,
        assigned.work.object, assigned.work.locator, assigned.work.kind);
      RC_ASSERT(replay.replayed);
      RC_ASSERT(assigned.work == replay.work);

      const auto terminal = operation::complete_metadata_source_work(
        replay.work);
      RC_ASSERT(operation::metadata_source_work_terminal(terminal));
    }
  }));
}
#endif
