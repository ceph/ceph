// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <datum/render/std_format.h>

#include <catch2/catch_test_macros.hpp>

#include "keyspace/object.h"
#include "operation/metadata.h"
#include "operation/bucket_tags.h"
#include "operation/bucket_versioning.h"
#include "operation/bucket_public_access.h"
#include "operation/object_read.h"
#include "operation/object_access.h"
#include "operation/resource_snapshot.h"
#include "operation/metadata_journal_storage.h"
#include "operation/metadata_source_repair.h"
#include "operation/metadata_source_storage.h"
#include "render/bucket_control.h"
#include "render/metadata_journal.h"
#include "render/object.h"
#include "render/resource_snapshot.h"

#include "test_rgw_salad_samples.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <format>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace op = rgw::salad::operation;
namespace render = datum::render;
namespace samples = rgw::salad::test;

namespace {

struct projected_names final {
  std::array<std::string, 2> names;
  std::vector<std::optional<std::string>> aliases;
};

struct borrowed_name final {
  std::string_view name;
};

struct nested_borrow final {
  std::vector<std::optional<borrowed_name>> names;
};

template <typename RecordT>
concept metadata_can_borrow = requires(RecordT&& record) {
  op::metadata_view_for(std::forward<RecordT>(record));
};

static_assert(metadata_can_borrow<data::object_metadata_record&>);
static_assert(metadata_can_borrow<const data::object_metadata_record&>);
static_assert(!metadata_can_borrow<data::object_metadata_record>);
static_assert(!metadata_can_borrow<const data::object_metadata_record>);
static_assert(datum::owning_value<data::object_metadata_record>);
static_assert(datum::owning_value<projected_names>);
static_assert(!datum::owning_value<nested_borrow>);
static_assert(!datum::owning_value<op::object_metadata_view>);
static_assert(!datum::owning_value<std::array<borrowed_name, 2>>);
static_assert(!datum::owning_value<
  std::variant<std::string, borrowed_name>>);

template <typename ResultT>
struct metadata_projector final {
  ResultT operator()(op::object_metadata_view) const;
};

static_assert(op::owning_metadata_projection<metadata_projector<std::string>>);
static_assert(op::owning_metadata_projection<metadata_projector<projected_names>>);
static_assert(!op::owning_metadata_projection<metadata_projector<void>>);
static_assert(!op::owning_metadata_projection<metadata_projector<std::string&>>);
static_assert(!op::owning_metadata_projection<metadata_projector<const char *>>);
static_assert(!op::owning_metadata_projection<metadata_projector<std::string_view>>);
static_assert(!op::owning_metadata_projection<
  metadata_projector<std::span<const data::object_attr>>>);
static_assert(!op::owning_metadata_projection<metadata_projector<nested_borrow>>);
static_assert(!op::owning_metadata_projection<metadata_projector<
  std::expected<std::string, borrowed_name>>>);

} // namespace

template <typename T>
concept durable_display =
  datum::serializable<T> && render::displayable<T>;

static_assert(durable_display<op::metadata_exact_upsert>);
static_assert(durable_display<op::metadata_exact_remove>);
static_assert(durable_display<op::metadata_current_set>);
static_assert(durable_display<op::metadata_current_clear>);
static_assert(render::displayable<op::metadata_journal_write>);
static_assert(render::displayable<op::metadata_journal_commit>);
static_assert(!datum::serializable<op::metadata_journal_commit>);
static_assert(render::displayable<op::bucket_public_access>);
static_assert(render::displayable<op::bucket_tag>);
static_assert(render::displayable<op::bucket_versioning_snapshot>);
static_assert(render::displayable<op::bucket_versioning_change>);
static_assert(render::displayable<op::bucket_versioning_plan>);
static_assert(render::displayable<op::bucket_versioning_state>);
static_assert(render::displayable<op::bucket_versioning_rejection>);
static_assert(!datum::serializable<op::bucket_public_access>);
static_assert(!datum::serializable<op::bucket_tag>);
static_assert(!datum::serializable<op::bucket_versioning_snapshot>);
static_assert(render::displayable<op::user_principal_identity>);
static_assert(render::displayable<op::account_principal_identity>);
static_assert(render::displayable<op::principal_snapshot>);
static_assert(render::displayable<op::bucket_snapshot>);
static_assert(!datum::serializable<op::principal_snapshot>);
static_assert(!datum::serializable<op::bucket_snapshot>);
static_assert(render::displayable<op::object_condition_outcome>);
static_assert(render::displayable<op::object_conditions_view>);
static_assert(render::displayable<op::object_representation_view>);
static_assert(render::displayable<op::object_metadata_status>);
static_assert(render::displayable<op::object_metadata_request>);
static_assert(render::displayable<op::object_metadata_view>);
static_assert(render::displayable<op::object_metadata_result>);
static_assert(render::displayable<op::object_byte_range>);
static_assert(render::displayable<op::mutation_failure_kind>);
static_assert(render::displayable<op::mutation_error>);
static_assert(render::displayable<op::object_write_disposition>);
static_assert(render::displayable<op::object_write_receipt>);
static_assert(render::displayable<op::object_delete_receipt>);
static_assert(render::displayable<op::multipart_upload_receipt>);
static_assert(render::displayable<op::multipart_part_receipt>);
static_assert(render::displayable<op::multipart_abort_receipt>);
static_assert(render::displayable<op::multipart_complete_receipt>);
static_assert(render::displayable<op::multipart_checksum>);
static_assert(render::displayable<op::multipart_checksum_spec>);
static_assert(render::displayable<op::multipart_part>);
static_assert(render::displayable<op::multipart_part_page>);
static_assert(!datum::serializable<op::object_conditions_view>);
static_assert(!datum::serializable<op::object_representation_view>);
static_assert(!datum::serializable<op::object_metadata_request>);
static_assert(!datum::serializable<op::object_metadata_view>);
static_assert(!datum::serializable<op::object_metadata_result>);
static_assert(!datum::serializable<op::object_byte_range>);
static_assert(!datum::serializable<op::mutation_error>);
static_assert(!datum::serializable<op::object_write_receipt>);
static_assert(!datum::serializable<op::object_delete_receipt>);
static_assert(!datum::serializable<op::multipart_complete_receipt>);
static_assert(!datum::serializable<op::multipart_part_page>);

TEST_CASE("SALad projected metadata outlives its source and result moves",
          "[rgw][salad][metadata][ownership]")
{
  for (const auto length : {0u, 8u, 256u}) {
    auto projected = [length] {
      data::object_metadata_record record;
      record.version.object.name = std::string(length, 'x');
      record.version.exists = true;
      record.storage.object = record.version.object;
      return op::project_metadata_result(
        op::metadata_result_for(std::move(record)),
        [](const op::object_metadata_view view) {
          return projected_names {
            .names = {view.version.object.name, view.storage.object.name},
            .aliases = {view.version.object.name}
          };
        });
    }();
    auto moved = std::move(projected);
    REQUIRE(moved.found());
    CHECK(moved.metadata->names[0] == std::string(length, 'x'));
    CHECK(moved.metadata->names[1] == moved.metadata->names[0]);
    CHECK(moved.metadata->aliases[0] == moved.metadata->names[0]);
  }

  bool invoked = false;
  const auto missing = op::project_metadata_result(
    op::object_metadata_result {.status = op::object_metadata_status::version_missing},
    [&invoked](op::object_metadata_view) {
      invoked = true;
      return std::string {};
    });
  CHECK_FALSE(invoked);
  CHECK_FALSE(missing.found());
  CHECK(missing.status == op::object_metadata_status::version_missing);
}

TEST_CASE("SALad bucket controls have canonical displays",
          "[rgw][salad][operation][bucket-control][display]")
{
  const auto access = op::bucket_public_access {
    .block_public_acls = true,
    .ignore_public_acls = true,
    .restrict_public_buckets = true
  };
  const auto standard = std::format("{}", access);

  CHECK(standard == fmt::format("{}", access));
  CHECK(std::string::npos != standard.find("block_public_acls=true"));
  CHECK(std::string::npos != standard.find("block_public_policy=false"));

  const auto change = op::bucket_versioning_change {
    .state = op::bucket_versioning_state::suspended
  };
  const auto displayed_change = fmt::format("{}", change);

  CHECK(std::string::npos != displayed_change.find("state=suspended"));
  CHECK(std::string::npos != displayed_change.find("mfa_delete=null"));
  CHECK("object_lock_requires_versioning" == fmt::format(
          "{}", op::bucket_versioning_rejection::object_lock_requires_versioning));

  const auto tag = op::bucket_tag {
    .key = "project",
    .value = "salad\nnext"
  };

  CHECK("bucket_tag{key=\"project\", value=\"salad\\nnext\"}" ==
        fmt::format("{}", tag));
}

TEST_CASE("SALad request resource snapshots have canonical displays",
          "[rgw][salad][operation][resource-snapshot][display]")
{
  const auto principal = op::principal_snapshot {
    .identity = op::user_principal_identity {
      .tenant = "tenant-a",
      .ns = "users",
      .id = "user-a"
    },
    .request_tenant = "tenant-a"
  };
  const auto displayed_principal = std::format("{}", principal);

  CHECK(displayed_principal == fmt::format("{}", principal));
  CHECK(std::string::npos != displayed_principal.find(
          "user_principal_identity{tenant=\"tenant-a\""));
  CHECK(std::string::npos != displayed_principal.find(
          "request_tenant=\"tenant-a\""));

  const auto bucket = op::bucket_snapshot {
    .identity = {
      .tenant = "tenant-a",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .suspended = true
  };
  const auto displayed_bucket = fmt::format("{}", bucket);

  CHECK(std::string::npos != displayed_bucket.find(
          "bucket_identity{tenant=\"tenant-a\", name=\"photos\""));
  CHECK(std::string::npos != displayed_bucket.find("suspended=true"));
}

TEST_CASE("SALad object operation values have canonical displays",
          "[rgw][salad][operation][object][display]")
{
  using namespace std::chrono_literals;

  const auto conditions = op::object_conditions_view {
    .if_match = "etag-a",
    .if_modified_since = data::object_time {7s}
  };
  const auto displayed_conditions = std::format("{}", conditions);

  CHECK(displayed_conditions == fmt::format("{}", conditions));
  CHECK(std::string::npos != displayed_conditions.find(
          "if_match=\"etag-a\""));
  CHECK(std::string::npos != displayed_conditions.find(
          "if_none_match=null"));
  CHECK(std::string::npos != displayed_conditions.find(
          "if_modified_since=7000000000ns"));

  CHECK("object_byte_range{first=4, last=12}" == fmt::format(
          "{}", op::object_byte_range {.first = 4, .last = 12}));
  CHECK("precondition_failed" == fmt::format(
          "{}", op::object_condition_outcome::precondition_failed));

  const auto error = op::mutation_error {
    .code = -5,
    .kind = op::mutation_failure_kind::indeterminate
  };

  CHECK("mutation_error{code=-5, kind=indeterminate}" ==
        fmt::format("{}", error));

  const auto write = op::object_write_receipt {
    .object = {
      .bucket = {
        .name = "photos",
        .instance = "bucket-instance"
      },
      .name = "sunset.jpg",
      .instance = "version-a"
    },
    .mtime = data::object_time {9s},
    .etag = "etag-b",
    .size = 4096,
    .disposition = op::object_write_disposition::superseded,
    .post_commit_error = -12
  };
  const auto displayed_write = fmt::format("{}", write);

  CHECK(std::string::npos != displayed_write.find(
          "object_write_receipt{object=object_identity{"));
  CHECK(std::string::npos != displayed_write.find(
          "name=\"sunset.jpg\""));
  CHECK(std::string::npos != displayed_write.find(
          "disposition=superseded"));
  CHECK(std::string::npos != displayed_write.find(
          "post_commit_error=-12"));

  CHECK("object_delete_receipt{delete_marker=true, "
        "version_id=\"version-b\", post_commit_error=null}" ==
        fmt::format("{}", op::object_delete_receipt {
          .delete_marker = true,
          .version_id = "version-b"
        }));
}

TEST_CASE("SALad metadata and multipart values have canonical displays",
          "[rgw][salad][operation][object][display]")
{
  using namespace std::chrono_literals;

  auto metadata = samples::sample_object_metadata_record();
  metadata.multipart_parts_count = 2;
  const auto view = op::metadata_view_for(metadata);
  const auto displayed_view = fmt::format("{}", view);

  CHECK(std::string::npos != displayed_view.find(
          "object_metadata_view{version=object_version_record{"));
  CHECK(std::string::npos != displayed_view.find(
          "object_attr{name=\"etag\", value=<redacted:2 bytes>}"));
  CHECK(std::string::npos != displayed_view.find(
          "multipart_parts_count=2"));

  const auto result = op::metadata_result_for(std::move(metadata));
  const auto displayed_result = std::format("{}", result);

  CHECK(displayed_result == fmt::format("{}", result));
  CHECK(std::string::npos != displayed_result.find(
          "object_metadata_result{status=found"));

  const auto page = op::multipart_part_page {
    .parts = {
      {
        .mtime = data::object_time {11s},
        .etag = "part-etag",
        .checksum = op::multipart_checksum {
          .element = "ChecksumSHA256",
          .value = "checksum-a"
        },
        .size = 8192,
        .number = 3
      }
    },
    .storage_class = "STANDARD",
    .checksum = op::multipart_checksum_spec {
      .algorithm = "SHA256",
      .type = "COMPOSITE"
    },
    .next_marker = 3,
    .truncated = true
  };
  const auto displayed_page = fmt::format("{}", page);

  CHECK(std::string::npos != displayed_page.find(
          "multipart_part{mtime=11000000000ns, etag=\"part-etag\""));
  CHECK(std::string::npos != displayed_page.find(
          "checksum=multipart_checksum{element=\"ChecksumSHA256\""));
  CHECK(std::string::npos != displayed_page.find(
          "checksum=multipart_checksum_spec{algorithm=\"SHA256\", type=\"COMPOSITE\"}"));
  CHECK(std::string::npos != displayed_page.find("truncated=true"));
}

TEST_CASE("SALad distinguishes absent and present bucket tag sets",
          "[rgw][salad][operation][bucket-tags]")
{
  const auto tags = op::bucket_tags {
    {.key = "department", .value = "engineering"},
    {.key = "department", .value = "operations"},
    {.key = "project", .value = "salad"}
  };
  const auto present = op::bucket_tags_state {tags};
  const auto empty = op::bucket_tags_state {op::bucket_tags {}};
  const op::bucket_tags_state absent;

  REQUIRE(present);
  CHECK(tags == *present);
  REQUIRE(empty);
  CHECK(empty->empty());
  CHECK_FALSE(absent);
}

constexpr bool bucket_public_access_is_compile_time_capable()
{
  constexpr op::bucket_public_access configuration {
    .block_public_acls = true,
    .block_public_policy = true
  };
  constexpr op::bucket_public_access_state present {configuration};
  constexpr op::bucket_public_access_state absent;

  return present && !absent && present->block_public_acls &&
         !present->ignore_public_acls && present->block_public_policy &&
         !present->restrict_public_buckets;
}

static_assert(bucket_public_access_is_compile_time_capable());

TEST_CASE("SALad represents optional bucket public-access configuration",
          "[rgw][salad][operation][bucket-public-access]")
{
  const auto configuration = op::bucket_public_access {
    .block_public_acls = true,
    .ignore_public_acls = true,
    .restrict_public_buckets = true
  };
  const auto present = op::bucket_public_access_state {configuration};
  const op::bucket_public_access_state absent;

  REQUIRE(present);
  CHECK(configuration == *present);
  CHECK_FALSE(absent);
}

constexpr bool bucket_versioning_is_compile_time_capable()
{
  using enum op::bucket_versioning_state;

  constexpr op::bucket_versioning_snapshot current {
    .state = unversioned
  };
  constexpr auto planned = op::plan_bucket_versioning_change(
    current, {.state = enabled}, false);

  return planned && planned->write_required &&
         enabled == planned->next.state &&
         op::versioned(planned->next) &&
         op::versioning_enabled(planned->next);
}

static_assert(bucket_versioning_is_compile_time_capable());

TEST_CASE("SALad plans bucket versioning changes",
          "[rgw][salad][operation][bucket-versioning]")
{
  using enum op::bucket_versioning_rejection;
  using enum op::bucket_versioning_state;

  const auto enabled_bucket = op::bucket_versioning_snapshot {
    .state = enabled
  };
  const auto suspend = op::plan_bucket_versioning_change(
    enabled_bucket, {.state = suspended}, false);

  REQUIRE(suspend);
  CHECK(suspend->write_required);
  CHECK(suspended == suspend->next.state);
  CHECK_FALSE(op::versioning_enabled(suspend->next));

  // An explicit state must reach the revision check even when it initially
  // matches; otherwise a concurrent update could silently supersede it:
  const auto reaffirm_enabled = op::plan_bucket_versioning_change(
    enabled_bucket, {.state = enabled}, false);

  REQUIRE(reaffirm_enabled);
  CHECK(reaffirm_enabled->write_required);

  const auto unchanged = op::plan_bucket_versioning_change(
    enabled_bucket, {}, false);

  REQUIRE(unchanged);
  CHECK_FALSE(unchanged->write_required);
  CHECK(enabled_bucket == unchanged->next);

  const auto object_locked = op::bucket_versioning_snapshot {
    .state = enabled,
    .object_lock = true
  };
  const auto locked_suspend = op::plan_bucket_versioning_change(
    object_locked, {.state = suspended}, true);

  REQUIRE_FALSE(locked_suspend);
  CHECK(object_lock_requires_versioning == locked_suspend.error());

  const auto locked_enable = op::plan_bucket_versioning_change(
    object_locked, {.state = enabled}, false);

  REQUIRE(locked_enable);
  CHECK(locked_enable->write_required);

  const auto mfa_protected = op::bucket_versioning_snapshot {
    .state = enabled,
    .mfa_delete = true
  };
  const auto unverified_suspend = op::plan_bucket_versioning_change(
    mfa_protected, {.state = suspended}, false);

  REQUIRE_FALSE(unverified_suspend);
  CHECK(mfa_required == unverified_suspend.error());

  const auto verified_suspend = op::plan_bucket_versioning_change(
    mfa_protected, {.state = suspended}, true);

  REQUIRE(verified_suspend);
  CHECK(suspended == verified_suspend->next.state);

  const auto mfa_change = op::plan_bucket_versioning_change(
    enabled_bucket, {.mfa_delete = true}, false);

  REQUIRE_FALSE(mfa_change);
  CHECK(mfa_required == mfa_change.error());

  const auto verified_mfa_change = op::plan_bucket_versioning_change(
    enabled_bucket, {.mfa_delete = true}, true);

  REQUIRE(verified_mfa_change);
  CHECK(verified_mfa_change->write_required);
  CHECK(verified_mfa_change->next.mfa_delete);
}

constexpr bool object_ranges_are_compile_time_capable()
{
  const auto complete = op::bounded_range_for(10, {});
  const auto suffix = op::bounded_range_for(10, {
    .first = -4
  });
  const auto clipped = op::bounded_range_for(10, {
    .first = 7,
    .last = 20
  });

  return complete && 0 == complete->first && 9 == complete->last &&
         suffix && 6 == suffix->first && 9 == suffix->last &&
         clipped && 7 == clipped->first && 9 == clipped->last;
}

static_assert(object_ranges_are_compile_time_capable());

TEST_CASE("SALad normalizes bounded object byte ranges",
          "[rgw][salad][operation][object-read]")
{
  CHECK(op::bounded_range_for(0, {}) == op::object_byte_range {});
  CHECK(op::bounded_range_for(10, {
          .first = -40
        }) == op::object_byte_range {
          .first = 0,
          .last = 9
        });
  CHECK_FALSE(op::bounded_range_for(10, {
                .first = 10,
                .last = 12
              }));
  CHECK_FALSE(op::bounded_range_for(
    1ULL + static_cast<std::uint64_t>(
      std::numeric_limits<std::int64_t>::max()), {}));
}

constexpr bool metadata_source_work_is_compile_time_capable()
{
  const auto assigned = op::assign_metadata_source_work(
    {}, {}, "operation-1",
    {
      .bucket = {
        .name = "bucket",
        .instance = "bucket-instance"
      },
      .name = "object",
      .instance = "version"
    },
    "native-locator", op::metadata_source_work_kind::write);
  const auto completed = op::complete_metadata_source_work(assigned.work);
  const auto invalidated = op::invalidate_metadata_source_work(
    assigned.partition, assigned.work, "source changed");
  const auto deferred = op::defer_metadata_source_repair(
    assigned.work,
    {
      .maximum_attempts = 3,
      .initial_backoff = 2,
      .maximum_backoff = 8
    },
    10);

  return 1 == assigned.work.position.value &&
         std::holds_alternative<op::metadata_source_work_no_op>(
           completed.state) &&
         1 == invalidated.partition.invalidation_generation &&
         std::holds_alternative<op::metadata_source_work_invalidated>(
           invalidated.work.state) &&
         1 == deferred.work.attempts &&
         12 == deferred.work.retry_after;
}

constexpr bool metadata_view_pipeline_is_compile_time_capable()
{
  data::object_identity object {
    .bucket = {
      .name = "bucket",
      .instance = "bucket-instance"
    },
    .name = "object",
    .instance = "version"
  };
  data::object_metadata_record metadata {
    .version = {
      .object = object,
      .visibility = data::version_visibility::current,
      .exists = true
    },
    .storage = {
      .object = object
    },
    .attrs = {
      {
        .name = "user.rgw.etag",
        .value = { std::byte { 0x31 } }
      }
    }
  };
  auto result = op::metadata_result_for(
    op::metadata_record_for(op::metadata_view_for(metadata)), object);
  const auto projected = op::project_metadata_result(
    std::move(result), [](const op::object_metadata_view view) {
      return std::size(view.attrs);
    });

  return projected.found() && 1 == *projected.metadata;
}

constexpr bool object_conditions_are_compile_time_capable()
{
  using namespace std::chrono_literals;

  constexpr op::object_representation_view representation {
    .last_modified = data::object_time {5s + 900ms},
    .etag = "etag-1"
  };

  return op::object_condition_outcome::satisfied ==
           op::evaluate_object_conditions({}, representation) &&
         op::object_condition_outcome::not_modified ==
           op::evaluate_object_conditions(
             {.if_none_match = "\"etag-1\""}, representation) &&
         op::object_condition_outcome::precondition_failed ==
           op::evaluate_object_conditions(
             {.if_match = "\"another-etag\""}, representation) &&
         op::object_condition_outcome::not_modified ==
           op::evaluate_object_conditions(
             {.if_modified_since = data::object_time {5s}}, representation);
}

constexpr bool resource_snapshots_are_compile_time_capable()
{
  op::principal_snapshot principal {
    .identity = op::account_principal_identity {
      .id = "account-a"
    },
    .request_tenant = "tenant-a"
  };
  op::bucket_snapshot bucket {
    .identity = {
      .tenant = "tenant-a",
      .name = "photos",
      .instance = "bucket-instance"
    },
    .suspended = true
  };

  const auto& account = std::get<op::account_principal_identity>(
    principal.identity);

  return "account-a" == account.id &&
         "photos" == bucket.identity.name &&
         bucket.suspended;
}

static_assert(metadata_source_work_is_compile_time_capable());
static_assert(metadata_view_pipeline_is_compile_time_capable());
static_assert(object_conditions_are_compile_time_capable());
static_assert(resource_snapshots_are_compile_time_capable());
TEST_CASE("SALad object access evaluates HTTP condition precedence",
          "[rgw][salad][operation][object-access]")
{
  using namespace std::chrono_literals;

  constexpr op::object_representation_view representation {
    .last_modified = data::object_time {20s + 800ms},
    .etag = "etag-20"
  };

  CHECK(op::object_condition_outcome::not_modified ==
        op::evaluate_object_conditions(
          {.if_none_match = "*"}, representation));
  CHECK(op::object_condition_outcome::precondition_failed ==
        op::evaluate_object_conditions(
          {.if_match = "\"wrong\""}, representation));
  CHECK(op::object_condition_outcome::satisfied ==
        op::evaluate_object_conditions(
          {.if_match = "*"}, representation));
  CHECK(op::object_condition_outcome::satisfied ==
        op::evaluate_object_conditions(
          {.if_match = "\"etag-20\"   "}, representation));
  CHECK(op::object_condition_outcome::satisfied ==
        op::evaluate_object_conditions(
          {
            .if_none_match = "\"other\"",
            .if_modified_since = data::object_time {30s}
          },
          representation));
  CHECK(op::object_condition_outcome::satisfied ==
        op::evaluate_object_conditions(
          {
            .if_match = "\"etag-20\"",
            .if_unmodified_since = data::object_time {10s}
          },
          representation));
}

TEST_CASE("SALad object access compares ordinary HTTP dates by seconds",
          "[rgw][salad][operation][object-access]")
{
  using namespace std::chrono_literals;

  constexpr op::object_representation_view representation {
    .last_modified = data::object_time {20s + 800ms},
    .etag = std::nullopt
  };

  CHECK(op::object_condition_outcome::not_modified ==
        op::evaluate_object_conditions(
          {.if_modified_since = data::object_time {20s}}, representation));
  CHECK(op::object_condition_outcome::satisfied ==
        op::evaluate_object_conditions(
          {.if_unmodified_since = data::object_time {20s}}, representation));
  CHECK(op::object_condition_outcome::precondition_failed ==
        op::evaluate_object_conditions(
          {.if_unmodified_since = data::object_time {19s}}, representation));
  CHECK(op::object_condition_outcome::precondition_failed ==
        op::evaluate_object_conditions(
          {.if_match = "\"missing\""}, representation));
  CHECK(op::object_condition_outcome::satisfied ==
        op::evaluate_object_conditions(
          {.if_none_match = "\"missing\""}, representation));
}

TEST_CASE("SALad metadata identities distinguish current from explicit versions",
          "[rgw][salad][operation]")
{
  const auto object = samples::sample_object();
  const auto name = key::name_of(object);
  const data::object_current_pointer current {
    .object = name,
    .current_instance = object.instance
  };

  CHECK(name == current.object);
  CHECK(object == op::current_object_version(current));
}

TEST_CASE("SALad metadata results reject mismatched record identities",
          "[rgw][salad][operation]")
{
  const auto object = samples::sample_object();
  auto metadata = samples::sample_object_metadata_record();
  metadata.storage.object.name = "2026/other.jpg";

  const auto result = op::metadata_result_for(std::move(metadata), object);

  CHECK_FALSE(result.found());
  CHECK(op::object_metadata_status::invalid == result.status);
}

TEST_CASE("SALad metadata transaction accounting rejects oversized totals",
          "[rgw][salad][operation]")
{
  auto bytes = op::maximum_metadata_transaction_bytes;
  CHECK_THROWS_AS(op::account_metadata_transaction_bytes(bytes, 1),
                  std::invalid_argument);

  bytes = 1 + op::maximum_metadata_transaction_bytes;
  CHECK_THROWS_AS(op::account_metadata_transaction_bytes(bytes, 0),
                  std::invalid_argument);
}
