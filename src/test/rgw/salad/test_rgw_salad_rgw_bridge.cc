// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <catch2/catch_test_macros.hpp>

#include "salad/integration/rados_metadata_journal.h"
#include "salad/integration/rados_object_metadata.h"
#include "salad/integration/rgw_metadata_outbox.h"
#include "salad/attachment/fdb_metadata_config.h"
#include "salad/attachment/rados/rgw_bucket_create_route.h"
#include "salad/attachment/rados/rgw_bucket_delete_route.h"
#include "salad/attachment/rados/rgw_multipart.h"
#include "salad/implementation/mutation.h"
#include "salad/attachment/rados/rgw_object_copy.h"
#include "salad/attachment/rados/rgw_object_delete.h"
#include "salad/attachment/rados/rgw_object_write.h"
#include "salad/attachment/rados/rgw_metadata_outbox_hook.h"
#include "salad/integration/rgw_metadata_source_work.h"
#include "salad/attachment/rados/rgw_object_metadata.h"
#include "salad/attachment/rados/rgw_object_read_internal.h"
#include "keyspace/object.h"
#include "test_rgw_salad_kv_source.h"
#include "operation/listing_scan.h"
#include "test_rgw_salad_memory_source.h"
#include "operation/metadata_projection.h"
#include "operation/resource_snapshot.h"
#include "plumbing/rgw_bridge.h"

#include "test_rgw_salad_samples.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <meta>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace attachment = rgw::salad::attachment;

namespace datum = ceph::salad::datum;

namespace data = rgw::salad::data;
namespace key = rgw::salad::key;
namespace attachment = rgw::salad::attachment;
namespace bridge = rgw::salad::plumbing::rgw_bridge;
namespace integration = rgw::salad::integration;
namespace op = rgw::salad::operation;
namespace samples = rgw::salad::test;

TEST_CASE("Native data admission binds the physical head, not the whole object",
          "[salad][read-fence]")
{
  RGWObjStateManifest selected;
  auto& state = selected.state;
  state.size = 8;
  state.is_atomic = true;
  CHECK_FALSE(integration::detail::has_bound_generation(state));
  CHECK_FALSE(integration::detail::has_bound_head(selected));

  state.obj_tag.append("atomic", 6);
  CHECK(integration::detail::has_bound_generation(state));
  CHECK(integration::detail::has_bound_head(selected));
  state.fake_tag = true;
  CHECK_FALSE(integration::detail::has_bound_generation(state));
  CHECK_FALSE(integration::detail::has_bound_head(selected));
  state.epoch = 17;
  CHECK(integration::detail::has_bound_generation(state));
  CHECK(integration::detail::has_bound_head(selected));
  state.is_atomic = false;
  CHECK_FALSE(integration::detail::has_bound_generation(state));
  CHECK_FALSE(integration::detail::has_bound_head(selected));

  state.epoch = 0;
  state.data.append("cached!!", 8);
  CHECK_FALSE(integration::detail::has_bound_generation(state));
  CHECK(integration::detail::has_bound_head(selected));
  selected.manifest.emplace();
  selected.manifest->set_head({}, {}, 4);
  state.size = 24;
  state.data.clear();
  state.data.append("head", 4);
  CHECK(integration::detail::has_bound_head(selected));
  state.data.clear();
  CHECK_FALSE(integration::detail::has_bound_head(selected));
  selected.manifest->set_head({}, {}, 0);
  CHECK(integration::detail::has_bound_head(selected));
}

namespace {

constexpr auto ordinary_s3_delete =
  integration::object_delete_route_features {.s3 = true};

static_assert(integration::supports_object_delete_route(ordinary_s3_delete));

constexpr auto ordinary_s3_bucket_create =
  integration::bucket_create_route_features {
    .s3 = true,
    .metadata_master = true
  };

constexpr auto ordinary_s3_bucket_delete =
  integration::bucket_delete_route_features {
    .s3 = true,
    .metadata_master = true,
    .local_bucket = true,
    .notification_v2 = true
  };

template <typename Features, std::size_t KnownMembers>
consteval bool all_route_feature_states(const auto& proof)
{
  static constexpr auto members = std::define_static_array(
    std::meta::nonstatic_data_members_of(
      ^^Features, std::meta::access_context::current()));
  static_assert(KnownMembers == members.size(),
                "Review added request-admission features.");

  for (auto bits = 0u; bits != (1u << members.size()); ++bits) {
    Features features;
    auto bit = 0u;
    template for (constexpr auto member : members) {
      static_assert(std::meta::type_of(member) == ^^bool);
      features.[:member:] = 0 != (bits & (1u << bit++));
    }
    if (!proof(features)) {
      return false;
    }
  }
  return true;
}

template <std::meta::info... Allowed>
consteval bool only_enabled_route_features(const auto& features)
{
  using features_type = std::remove_cvref_t<decltype(features)>;
  template for (constexpr auto member : std::define_static_array(
    std::meta::nonstatic_data_members_of(
      ^^features_type, std::meta::access_context::current()))) {
    if constexpr (((member != Allowed) && ...)) {
      if (features.[:member:]) {
        return false;
      }
    }
  }
  return true;
}

using delete_features = integration::object_delete_route_features;
static_assert(all_route_feature_states<delete_features, 8>(
  [](const delete_features features) consteval {
    return integration::supports_object_delete_route(features) ==
      ((features.s3 || features.swift) &&
       (!features.expiration || features.swift) &&
       only_enabled_route_features<^^delete_features::s3,
         ^^delete_features::swift, ^^delete_features::expiration>(features));
  }));

using write_features = integration::object_write_route_features;
static_assert(all_route_feature_states<write_features, 12>(
  [](const write_features features) consteval {
    const auto ordinary = (features.s3 || features.swift) &&
      only_enabled_route_features<^^write_features::s3, ^^write_features::append,
        ^^write_features::swift>(features);
    const auto part = features.s3 && features.multipart &&
      only_enabled_route_features<^^write_features::s3,
        ^^write_features::multipart,
        ^^write_features::copy,
        ^^write_features::vault_managed_bucket_key>(features);
    return integration::supports_object_write_route(features) == ordinary &&
           integration::supports_multipart_part_route(features) == part;
  }));

using copy_features = integration::object_copy_route_features;
static_assert(all_route_feature_states<copy_features, 8>(
  [](const copy_features features) consteval {
    return integration::supports_object_copy_route(features) ==
      (features.s3 && features.local_source &&
       only_enabled_route_features<^^copy_features::s3,
         ^^copy_features::local_source>(features));
  }));

static_assert(4 == std::size(std::meta::enumerators_of(^^rgw::mutation_state)),
              "Review new native mutation outcomes before accepting them.");
static_assert([] consteval {
  template for (constexpr auto enumerator : std::define_static_array(
    std::meta::enumerators_of(^^rgw::mutation_state))) {
    constexpr auto mutation = [:enumerator:];
    for (const auto code : {-EEXIST, -EIO, -ECANCELED, 0, 1}) {
      const auto outcome = salad::domain::rgw::mutation_outcome_for(mutation, code);
      if (rgw::mutation_state::committed == mutation) {
        if (!outcome || *outcome != (code < 0 ? std::optional {code} : std::nullopt)) {
          return false;
        }
        continue;
      }
      if (outcome || outcome.error().code != (code < 0 ? code : -EIO) ||
          outcome.error().kind != (rgw::mutation_state::not_committed == mutation
            ? op::mutation_failure_kind::not_committed
            : op::mutation_failure_kind::indeterminate)) {
        return false;
      }
    }
  }
  return true;
}());
static_assert(rgw::native_commit_known(rgw::mutation_state::publication_pending));
static_assert(!rgw::native_commit_known(rgw::mutation_state::indeterminate));

using multipart_features = integration::multipart_route_features;
static_assert(all_route_feature_states<multipart_features, 4>(
  [](const multipart_features features) consteval {
    const auto admitted = features.s3 &&
      only_enabled_route_features<^^multipart_features::s3>(features);
    if (integration::supports_multipart_route(features) != admitted) {
      return false;
    }
    for (const auto vault : {false, true}) {
      if (integration::supports_multipart_initiation_route(features, vault) !=
          (admitted && !vault)) {
        return false;
      }
    }
    return true;
  }));
static_assert(
  integration::supports_bucket_create_route(ordinary_s3_bucket_create));
static_assert(
  integration::supports_bucket_delete_route(ordinary_s3_bucket_delete));
static_assert(noexcept(bridge::object_identity_for(std::declval<rgw_obj&&>())));

TEST_CASE("SALad transfers an RGW object identity without copying",
          "[rgw][salad][bridge]")
{
  auto source = rgw_obj {
    rgw_bucket {
      "customer-tenant-with-a-long-name",
      "bucket-with-a-long-name",
      "bucket-instance-with-a-long-name"
    },
    rgw_obj_key {
      "object-with-a-long-name",
      "object-instance-with-a-long-name",
      "object-namespace-with-a-long-name"
    }
  };
  auto identity = bridge::object_identity_for(std::move(source));

  CHECK(identity.bucket.tenant == "customer-tenant-with-a-long-name");
  CHECK(identity.bucket.name == "bucket-with-a-long-name");
  CHECK(identity.bucket.instance == "bucket-instance-with-a-long-name");
  CHECK(identity.name == "object-with-a-long-name");
  CHECK(identity.instance == "object-instance-with-a-long-name");
  CHECK(identity.ns == "object-namespace-with-a-long-name");
}

TEST_CASE("SALad admits only ordinary local S3 CreateBucket",
          "[rgw][salad][create-bucket]")
{
  CHECK(integration::supports_bucket_create_route(
    ordinary_s3_bucket_create));

  for (const auto unsupported : {
         integration::bucket_create_route_features {
           .s3 = true, .metadata_master = true, .system_request = true
         },
         integration::bucket_create_route_features {
           .s3 = true, .metadata_master = true, .acl_grant_headers = true
         },
         integration::bucket_create_route_features {
           .s3 = true
         },
         integration::bucket_create_route_features {
           .metadata_master = true
         }
       }) {
    CHECK_FALSE(integration::supports_bucket_create_route(unsupported));
  }
}

TEST_CASE("SALad admits only ordinary local S3 DeleteBucket",
          "[rgw][salad][delete-bucket]")
{
  CHECK(integration::supports_bucket_delete_route(
    ordinary_s3_bucket_delete));

  for (const auto unsupported : {
         integration::bucket_delete_route_features {
           .s3 = true, .metadata_master = true, .system_request = true,
           .local_bucket = true, .notification_v2 = true
         },
         integration::bucket_delete_route_features {
           .s3 = true, .metadata_master = true, .notification_v2 = true
         },
         integration::bucket_delete_route_features {
           .s3 = true, .local_bucket = true, .notification_v2 = true
         },
         integration::bucket_delete_route_features {
           .metadata_master = true, .local_bucket = true,
           .notification_v2 = true
         },
         integration::bucket_delete_route_features {
           .s3 = true, .metadata_master = true, .local_bucket = true
         }
       }) {
    CHECK_FALSE(integration::supports_bucket_delete_route(unsupported));
  }
}

TEST_CASE("SALad admits only the narrow native DeleteObject route",
          "[rgw][salad][delete-object]")
{
  CHECK(integration::supports_object_delete_route(ordinary_s3_delete));

  for (const auto unsupported : {
         integration::object_delete_route_features {
           .s3 = true, .multipart = true
         },
         integration::object_delete_route_features {
           .s3 = true, .expiration = true
         },
         integration::object_delete_route_features {
           .s3 = true, .system_request = true
         },
         integration::object_delete_route_features {
           .s3 = true, .cache_request = true
         },
         integration::object_delete_route_features {
           .s3 = true, .website = true
         },
         integration::object_delete_route_features {
           .s3 = true, .swift_versioning = true
         }
       }) {
    CHECK_FALSE(integration::supports_object_delete_route(unsupported));
  }

  CHECK_FALSE(integration::supports_object_delete_route({}));
}

TEST_CASE("SALad authoritative FDB metadata requires its complete mode",
          "[rgw][salad][fdb][config]")
{
  for (auto bits = 0u; bits != 16u; ++bits) {
    const attachment::fdb_metadata_switches switches {
      .journal = 0 != (bits & 1u),
      .projection = 0 != (bits & 2u),
      .authoritative_head = 0 != (bits & 4u),
      .foundationdb_catalog = 0 != (bits & 8u)
    };
    const auto projection = switches.journal && switches.projection;

    CAPTURE(bits);
    CHECK((switches.projection || switches.authoritative_head || switches.foundationdb_catalog) ==
          attachment::fdb_metadata_requested(switches));
    CHECK(switches.projection ==
          attachment::fdb_metadata_projection_requested(switches));
    CHECK(projection ==
          attachment::fdb_metadata_projection_enabled(switches));
    CHECK((7u == (bits & 7u)) ==
          attachment::fdb_metadata_authoritative_head_enabled(switches));
  }
}

rgw_bucket_dir_entry rgw_object(std::string name,
                                std::string instance = "version-1",
                                uint16_t flags = 0)
{
  rgw_bucket_dir_entry entry;
  rgw_obj_key object { name, instance, "metadata" };
  object.get_index_key(&entry.key);
  entry.exists = true;
  entry.flags = flags;
  entry.versioned_epoch = 7;
  entry.meta.category = RGWObjCategory::Main;
  entry.meta.size = 512;
  entry.meta.accounted_size = 768;
  entry.meta.owner = "owner-a";
  entry.meta.owner_display_name = "Owner A";
  entry.meta.etag = "etag-a";
  entry.meta.content_type = "text/plain";
  entry.meta.storage_class = "STANDARD_IA";
  entry.meta.user_data = "user-data";
  entry.meta.appendable = true;
  entry.meta.restore_status = 2;
  return entry;
}

struct rgw_object_namespace final {
  data::bucket_identity bucket;
  std::vector<rgw_bucket_dir_entry> rows;

  auto scan(const op::object_listing_plan& plan)
  {
    return rows |
           std::views::transform([this, &plan](const auto& row) {
             return op::object_listing_scan_entry_for(
               op::index(plan), bridge::bucket_index_entry_for(bucket, row));
           }) |
           std::views::filter([&plan](const auto& row) {
             return op::object_listing_scan_contains(plan,
                                                     datum::key::key_view(row.storage_key));
           });
  }

  std::optional<data::version_epoch>
  resolve_object_listing_cursor(const op::object_listing_preplan& preplan,
                                const data::object_list_cursor& cursor) const
  {
    const auto matches = [this, &preplan, &cursor](const auto& row) {
      const auto object = bridge::object_identity_for(bucket, row.key);
      return object.bucket == preplan.query.bucket &&
             object.name == cursor.name &&
             object.ns == preplan.query.ns &&
             object.instance == cursor.instance;
    };
    const auto found = std::ranges::find_if(rows, matches);

    return std::ranges::end(rows) == found
      ? std::nullopt
      : std::optional { found->versioned_epoch };
  }
};

static_assert(op::object_listing_read_source<rgw_object_namespace>);

void check_delimiter_page(const data::object_list_page& page)
{
  CHECK(page.objects.empty());
  REQUIRE(std::size(page.common_prefixes) == 2);
  CHECK(page.common_prefixes[0].prefix == "photos/2026/");
  CHECK(page.common_prefixes[1].prefix == "photos/2027/");
  CHECK(page.truncated);
  CHECK(page.next_marker.name == "photos/2027/");
}

data::object_attr object_attr(std::string name)
{
  return {
    .name = std::move(name),
    .value = samples::sample_bytes("x")
  };
}

data::object_metadata_record admitted_object_metadata_record()
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.ns.clear();
  metadata.storage.object.ns.clear();

  return metadata;
}

rgw_bucket_dir_entry metadata_source_entry_for(
  const std::string& name,
  const std::string& instance,
  const uint16_t flags,
  const RGWObjCategory category = RGWObjCategory::Main,
  const uint64_t versioned_epoch = 7)
{
  rgw_bucket_dir_entry entry;
  rgw_obj_key {name, instance, {}}.get_index_key(&entry.key);
  entry.ver.pool = 4;
  entry.ver.epoch = 81;
  entry.exists = 0 == (flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER);
  entry.meta.category = category;
  entry.meta.size = 512;
  entry.meta.accounted_size = 768;
  entry.meta.owner = "owner-a";
  entry.meta.owner_display_name = "Owner A";
  entry.meta.etag = "etag-a";
  entry.meta.content_type = "text/plain";
  entry.meta.storage_class = "STANDARD_IA";
  entry.flags = flags;
  entry.versioned_epoch = versioned_epoch;

  return entry;
}

rgw_cls_salad_source_exact_change metadata_source_exact_change_for(
  const rgw_bucket_dir_entry& entry,
  const rgw_cls_salad_source_exact_action action =
    rgw_cls_salad_source_exact_action::upsert)
{
  return {
    .key = entry.key,
    .head_version = entry.ver,
    .locator = entry.locator,
    .exists = entry.exists,
    .meta = entry.meta,
    .flags = entry.flags,
    .versioned_epoch = entry.versioned_epoch,
    .action = action
  };
}

struct memory_rgw_source_repair_partition final {
  integration::rgw_metadata_source_work_detail detail;
  unsigned reads = 0;
  std::optional<rgw_cls_salad_outbox_entry> published_event;
  std::optional<rgw_cls_salad_source_assertion> published_assertion;

  integration::rgw_metadata_source_work_detail read_work(
    const std::string& token)
  {
    if (!detail.work || detail.work->token != token) {
      throw std::runtime_error {"unknown source work"};
    }

    ++reads;
    return detail;
  }

  op::metadata_source_repair_result publish(
    const op::metadata_source_work& work,
    rgw_cls_salad_outbox_entry event,
    rgw_cls_salad_source_assertion assertion)
  {
    static_cast<void>(integration::rgw_metadata_source_event_for(event));
    ++detail.partition.event_high_water.value;
    auto completed = work;
    completed.state = op::metadata_source_work_published {
      .event = detail.partition.event_high_water
    };
    completed.retry_after = 0;
    detail.work = completed;
    detail.staged.reset();
    published_event = std::move(event);
    published_assertion = std::move(assertion);

    return op::metadata_source_work_transition {
      .partition = detail.partition,
      .work = std::move(completed)
    };
  }
};

static_assert(integration::rgw_metadata_source_repair_partition<
              memory_rgw_source_repair_partition>);

template <typename RequestT>
uint8_t encoded_struct_version(const RequestT& request)
{
  buffer::list encoded;
  ::encode(request, encoded);
  auto input = std::cbegin(encoded);
  uint8_t version = 0;
  input.copy(sizeof(version), reinterpret_cast<char*>(&version));
  return version;
}

} // namespace

TEST_CASE("SALad RGW bridge projects principal snapshots",
          "[rgw][salad][bridge][resource]")
{
  const rgw_user user {"tenant-a", "user-a", "namespace-a"};
  const auto user_snapshot = bridge::principal_snapshot_for(
    rgw_owner {user}, "request-tenant");

  REQUIRE(std::holds_alternative<op::user_principal_identity>(
    user_snapshot.identity));
  const auto& projected_user = std::get<op::user_principal_identity>(
    user_snapshot.identity);

  CHECK("tenant-a" == projected_user.tenant);
  CHECK("namespace-a" == projected_user.ns);
  CHECK("user-a" == projected_user.id);
  CHECK("request-tenant" == user_snapshot.request_tenant);

  const rgw_account_id account {"RGW12345678901234567"};
  const auto account_snapshot = bridge::principal_snapshot_for(
    rgw_owner {account}, "account-tenant");

  REQUIRE(std::holds_alternative<op::account_principal_identity>(
    account_snapshot.identity));
  const auto& projected_account = std::get<op::account_principal_identity>(
    account_snapshot.identity);

  CHECK(account == projected_account.id);
  CHECK("account-tenant" == account_snapshot.request_tenant);
}

TEST_CASE("SALad RGW bridge maps bucket index entries",
          "[rgw][salad][bridge]")
{
  const auto bucket = samples::sample_bucket();
  const auto entry = rgw_object(
    "photos/2026/image.jpg",
    "version-2",
    rgw_bucket_dir_entry::FLAG_VER | rgw_bucket_dir_entry::FLAG_CURRENT);

  const auto record = bridge::bucket_index_entry_for(bucket, entry);

  CHECK(record.object.bucket == bucket);
  CHECK(record.object.name == "photos/2026/image.jpg");
  CHECK(record.object.ns == "metadata");
  CHECK(record.object.instance == "version-2");
  CHECK(record.epoch == 7);
  CHECK(record.exists);
  CHECK(record.visibility == data::version_visibility::current);
  CHECK(record.kind == data::object_kind::normal);
  CHECK(record.listing.category == data::object_category::main);
  CHECK(record.listing.size == 512);
  CHECK(record.listing.accounted_size == 768);
  CHECK(record.listing.owner.id == "owner-a");
  CHECK(record.listing.owner.display_name == "Owner A");
  CHECK(record.listing.etag == "etag-a");
  CHECK(record.listing.content_type == "text/plain");
  CHECK(record.listing.storage_class == "STANDARD_IA");
  CHECK(record.listing.user_data == "user-data");
  CHECK(record.listing.appendable);
  CHECK(record.listing.restore == data::restore_status::complete);
}

TEST_CASE("SALad RGW metadata bridge preserves binary attrs",
          "[rgw][salad][bridge][metadata]")
{
  const char raw[] = {
    'a',
    '\0',
    static_cast<char>(std::numeric_limits<unsigned char>::max())
  };
  buffer::list value;
  value.append(raw, sizeof(raw));

  const auto bytes = bridge::attr_value_for(value);

  REQUIRE(std::size(bytes) == sizeof(raw));
  CHECK(bytes[0] == std::byte { static_cast<unsigned char>('a') });
  CHECK(bytes[1] == std::byte { 0 });
  CHECK(bytes[2] == std::byte { std::numeric_limits<unsigned char>::max() });
}

TEST_CASE("SALad RGW metadata bridge shapes attrs",
          "[rgw][salad][bridge][metadata]")
{
  const char raw[] = { 'e', 't', 'a', 'g' };
  buffer::list value;
  value.append(raw, sizeof(raw));
  rgw::sal::Attrs attrs {
    { RGW_ATTR_ETAG, value }
  };

  const auto shaped = bridge::object_attrs_for(attrs);

  REQUIRE(std::size(shaped) == 1);
  CHECK(shaped.front().name == RGW_ATTR_ETAG);
  CHECK(std::ranges::equal(shaped.front().value,
                           bridge::attr_value_for(value)));
  CHECK(integration::attr_text_or_empty(attrs, RGW_ATTR_ETAG) == "etag");
  CHECK(integration::attr_text_or_empty(attrs, RGW_ATTR_CONTENT_TYPE).empty());
}

TEST_CASE("SALad projection uses RGW's durable attribute names",
          "[rgw][salad][bridge][projection]")
{
  constexpr std::array projected_attributes {
    std::string_view { RGW_ATTR_ACL },
    std::string_view { RGW_ATTR_CKSUM },
    std::string_view { RGW_ATTR_ETAG },
    std::string_view { RGW_ATTR_CONTENT_TYPE },
    std::string_view { RGW_ATTR_CACHE_CONTROL },
    std::string_view { RGW_ATTR_CONTENT_DISP },
    std::string_view { RGW_ATTR_CONTENT_ENC },
    std::string_view { RGW_ATTR_CONTENT_LANG },
    std::string_view { RGW_ATTR_EXPIRES },
    std::string_view { RGW_ATTR_STORAGE_CLASS },
    std::string_view { RGW_ATTR_X_ROBOTS_TAG },
    std::string_view { RGW_ATTR_OBJECT_RETENTION },
    std::string_view { RGW_ATTR_OBJECT_LEGAL_HOLD },
    std::string_view { RGW_ATTR_TAGS }
  };

  for (const auto name : projected_attributes) {
    CHECK(op::metadata_projection_preserves_attribute(name));
  }

  CHECK(op::metadata_projection_preserves_attribute(
    std::string_view { RGW_ATTR_META_PREFIX "custom" }));
  CHECK_FALSE(op::metadata_projection_preserves_attribute(
    std::string_view { RGW_ATTR_MANIFEST }));

  constexpr std::array rejected_attributes {
    std::pair {
      std::string_view { RGW_ATTR_MANIFEST },
      op::metadata_projection_rejection::manifest_object },
    std::pair {
      std::string_view { RGW_ATTR_USER_MANIFEST },
      op::metadata_projection_rejection::manifest_object },
    std::pair {
      std::string_view { RGW_ATTR_SLO_MANIFEST },
      op::metadata_projection_rejection::manifest_object },
    std::pair {
      std::string_view { RGW_ATTR_SLO_UINDICATOR },
      op::metadata_projection_rejection::manifest_object },
    std::pair {
      std::string_view { RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION },
      op::metadata_projection_rejection::manifest_object },
    std::pair {
      std::string_view { RGW_ATTR_COMPRESSION },
      op::metadata_projection_rejection::transformed_object },
    std::pair {
      std::string_view { RGW_ATTR_CRYPT_MODE },
      op::metadata_projection_rejection::transformed_object },
    std::pair {
      std::string_view { RGW_ATTR_CLOUDTIER_STORAGE_CLASS },
      op::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      std::string_view { RGW_ATTR_RESTORE_STATUS },
      op::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      std::string_view { RGW_ATTR_RESTORE_TYPE },
      op::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      std::string_view { RGW_ATTR_RESTORE_TIME },
      op::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      std::string_view { RGW_ATTR_RESTORE_EXPIRY_DATE },
      op::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      std::string_view { RGW_ATTR_RESTORE_VERSIONED_EPOCH },
      op::metadata_projection_rejection::cloud_tier_object },
    std::pair {
      std::string_view { RGW_ATTR_OBJ_REPLICATION_STATUS },
      op::metadata_projection_rejection::replication_metadata },
    std::pair {
      std::string_view { RGW_ATTR_OBJ_REPLICATION_TRACE },
      op::metadata_projection_rejection::replication_metadata },
    std::pair {
      std::string_view { RGW_ATTR_OBJ_REPLICATION_TIMESTAMP },
      op::metadata_projection_rejection::replication_metadata },
    std::pair {
      std::string_view { RGW_ATTR_APPEND_PART_NUM },
      op::metadata_projection_rejection::appendable_object }
  };

  for (const auto& [name, expected] : rejected_attributes) {
    auto metadata = samples::sample_object_metadata_record();
    metadata.version.object.ns.clear();
    metadata.version.visibility = data::version_visibility::current;
    metadata.version.kind = data::object_kind::normal;
    metadata.version.exists = true;
    metadata.version.listing.category = data::object_category::main;
    metadata.version.listing.appendable = false;
    metadata.version.listing.restore = data::restore_status::none;
    metadata.version.listing.restore_expiry.reset();
    metadata.storage.object = metadata.version.object;
    metadata.storage.storage_version = {
      .pool = 1,
      .epoch = 1
    };
    metadata.storage.hints.compressed = false;
    metadata.attrs = { object_attr(std::string { name }) };

    const auto rejected = op::metadata_projection_rejection_for(metadata);

    REQUIRE(rejected.has_value());
    CHECK(expected == *rejected);
  }
}

TEST_CASE("SALad source metadata separates private native state from its projection",
          "[rgw][salad][bridge][metadata]")
{
  const auto manifest_attr = [](const bool multipart) {
    constexpr auto max_head_size = 4u << 20;
    RGWObjManifest manifest;
    manifest.set_obj_size(16);

    if (multipart) {
      manifest.set_multipart_part_rule(16, 1);
    }

    if (!multipart) {
      manifest.set_head_size(16);
      manifest.set_trivial_rule(max_head_size, max_head_size);
    }

    std::map<std::string, buffer::list> attrs;
    attrs[RGW_ATTR_ETAG].append("etag");
    attrs[std::string {rgw::restore::publication_prefix} + "old-attempt"].append("private-proof");
    encode(manifest, attrs[RGW_ATTR_MANIFEST]);

    return attrs;
  };

  const auto ordinary = integration::metadata_source_attrs_for(
    manifest_attr(false));
  const auto multipart = integration::metadata_source_attrs_for(
    manifest_attr(true));
  const auto attr_name = [](const data::object_attr& attr) -> std::string_view {
    return attr.name;
  };
  const auto ordinary_count =
    integration::multipart_parts_count_for(manifest_attr(false));
  const auto multipart_count =
    integration::multipart_parts_count_for(manifest_attr(true));

  CHECK_FALSE(std::ranges::contains(
    ordinary, std::string_view {RGW_ATTR_MANIFEST}, attr_name));
  CHECK(std::ranges::contains(
    ordinary, std::string_view {RGW_ATTR_ETAG}, attr_name));
  CHECK_FALSE(std::ranges::contains(
    multipart, std::string_view {RGW_ATTR_MANIFEST}, attr_name));
  CHECK(1 == std::size(ordinary));
  CHECK(1 == std::size(multipart));
  CHECK(!ordinary_count);
  REQUIRE(multipart_count);
  CHECK(1 == *multipart_count);
}

TEST_CASE("SALad RGW metadata bridge restores attrs",
          "[rgw][salad][bridge][metadata]")
{
  constexpr auto binary_attr = "user.rgw.salad.binary";
  const std::vector<std::byte> binary {
    std::byte { static_cast<unsigned char>('a') },
    std::byte { 0 },
    std::byte { std::numeric_limits<unsigned char>::max() }
  };
  const std::vector<std::byte> first {
    std::byte { static_cast<unsigned char>('a') }
  };
  const std::vector<std::byte> second {
    std::byte { static_cast<unsigned char>('b') }
  };
  const std::vector<data::object_attr> attrs {
    {
      .name = binary_attr,
      .value = binary
    },
    {
      .name = RGW_ATTR_ETAG,
      .value = first
    },
    {
      .name = RGW_ATTR_ETAG,
      .value = second
    }
  };

  const auto restored = integration::rgw_attrs_for(attrs);

  REQUIRE(std::size(restored) == 2);
  const auto restored_binary = restored.find(binary_attr);
  REQUIRE(restored_binary != std::end(restored));
  CHECK(std::ranges::equal(bridge::attr_value_for(restored_binary->second),
                           binary));

  const auto etag = restored.find(RGW_ATTR_ETAG);
  REQUIRE(etag != std::end(restored));
  CHECK(std::ranges::equal(bridge::attr_value_for(etag->second), second));
}

TEST_CASE("SALad RGW metadata bridge shapes direct object state",
          "[rgw][salad][bridge][metadata]")
{
  buffer::list etag;
  etag.append("state-etag");
  buffer::list internal_mtime;
  const auto restored_at = ceph::real_time {std::chrono::seconds {83}};
  encode(restored_at, internal_mtime);

  RGWObjState state;
  state.obj.key = rgw_obj_key { "photos/state.jpg", "version-7", "metadata" };
  state.exists = true;
  state.is_atomic = true;
  state.has_data = true;
  state.prefetch_data = true;
  state.compressed = true;
  state.size = 2048;
  state.accounted_size = 4096;
  state.mtime = ceph::real_time { std::chrono::seconds { 73 } };
  state.epoch = 9;
  state.pg_ver = 11;
  state.zone_short_id = 13;
  state.attrset.emplace(RGW_ATTR_ETAG, std::move(etag));
  state.attrset.emplace(RGW_ATTR_INTERNAL_MTIME, std::move(internal_mtime));

  const auto bucket = samples::sample_bucket();
  const auto record = integration::object_metadata_record_for(bucket, state);
  const auto etag_data = std::begin(state.attrset.at(RGW_ATTR_ETAG)).get_current_ptr();
  CHECK_FALSE(integration::has_logical_manifest(state));

  const auto fields = integration::response_fields_for(std::move(state));

  CHECK("photos/state.jpg" == record.storage.object.name);
  CHECK("metadata" == record.storage.object.ns);
  CHECK("version-7" == record.storage.object.instance);
  CHECK(9 == record.storage.storage_version.epoch);
  CHECK(11 == record.storage.placement_group_version);
  CHECK(13 == record.storage.source_zone);
  CHECK(record.storage.hints.atomic);
  CHECK(record.storage.hints.compressed);
  CHECK(record.storage.hints.has_head_data);
  CHECK(record.storage.hints.prefetch_head_data);
  CHECK(2048 == record.version.listing.size);
  CHECK(4096 == record.version.listing.accounted_size);
  CHECK("state-etag" == record.version.listing.etag);
  CHECK(restored_at == fields.conditional_lastmod);
  REQUIRE(fields.attrs.contains(RGW_ATTR_ETAG));
  CHECK(std::begin(fields.attrs.at(RGW_ATTR_ETAG)).is_pointing_same_raw(
    etag_data));
}

TEST_CASE("SALad RGW metadata bridge detects logical manifests",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.attrs = { object_attr(RGW_ATTR_USER_MANIFEST) };

  CHECK(integration::has_logical_manifest(metadata));

  metadata.attrs = { object_attr(RGW_ATTR_SLO_MANIFEST) };
  CHECK(integration::has_logical_manifest(metadata));

  metadata.attrs = { object_attr(RGW_ATTR_MANIFEST) };
  CHECK_FALSE(integration::has_logical_manifest(metadata));
}

TEST_CASE("SALad RGW metadata bridge distinguishes current and exact requests",
          "[rgw][salad][bridge][metadata]")
{
  const auto bucket = samples::sample_bucket();

  const auto current = integration::object_metadata_request_for(
    bucket,
    rgw_obj_key { "photos/current.jpg", {}, "metadata" });

  REQUIRE(std::holds_alternative<data::object_name>(current.object));
  CHECK(std::get<data::object_name>(current.object) ==
        data::object_name {
          .bucket = bucket,
          .name = "photos/current.jpg",
          .ns = "metadata"
        });

  const auto exact = integration::object_metadata_request_for(
    bucket,
    rgw_obj_key { "photos/versioned.jpg", "version-1", "metadata" });

  REQUIRE(std::holds_alternative<data::object_identity>(exact.object));
  CHECK(std::get<data::object_identity>(exact.object) ==
        data::object_identity {
          .bucket = bucket,
          .name = "photos/versioned.jpg",
          .ns = "metadata",
          .instance = "version-1"
        });
}

TEST_CASE("SALad RGW metadata bridge shapes response fields",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "version-9";
  metadata.storage.object = metadata.version.object;
  metadata.version.listing.size = 4096;
  metadata.version.listing.mtime =
    data::object_time { std::chrono::seconds { 42 } };
  metadata.attrs = {
    data::object_attr {
      .name = RGW_ATTR_ETAG,
      .value = {
        std::byte { 'e' },
        std::byte { 't' },
        std::byte { 'a' },
        std::byte { 'g' }
      }
    }
  };
  const auto fields = integration::response_fields_for(metadata);

  CHECK(integration::rgw_object_metadata_status::found == fields.status);
  CHECK(fields.found());
  CHECK(fields.version_id == "version-9");
  CHECK(fields.size == 4096);
  CHECK(fields.lastmod == ceph::real_time { std::chrono::seconds { 42 } });
  const auto found = fields.attrs.find(RGW_ATTR_ETAG);
  REQUIRE(std::end(fields.attrs) != found);
  CHECK(found->second.to_str() == "etag");

  integration::rgw_object_metadata_result missing;
  CHECK_FALSE(missing.found());
  missing.status = integration::rgw_object_metadata_status::delete_marker;
  CHECK_FALSE(missing.found());
}

TEST_CASE("SALad RGW metadata bridge maps route misses to RGW errors",
          "[rgw][salad][bridge][metadata]")
{
  CHECK(integration::rgw_ret_for(op::object_metadata_status::found) == 0);
  CHECK(integration::rgw_ret_for(
          op::object_metadata_status::current_missing) == -ENOENT);
  CHECK(integration::rgw_ret_for(
          op::object_metadata_status::version_missing) == -ENOENT);
  CHECK(integration::rgw_ret_for(
          op::object_metadata_status::delete_marker) == -ENOENT);
}

TEST_CASE("SALad RGW metadata bridge publishes complete projected results",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "version-10";
  metadata.storage.object = metadata.version.object;
  metadata.storage.hints.compressed = false;
  metadata.version.listing.size = 8192;
  metadata.attrs = {
    object_attr(RGW_ATTR_CKSUM),
    object_attr(RGW_ATTR_ETAG)
  };

  auto projected = integration::projected_response_for({
    .status = op::object_metadata_status::found,
    .metadata = std::move(metadata)
  });

  REQUIRE(projected);
  REQUIRE(projected->found());
  CHECK("version-10" == projected->metadata->version_id);
  CHECK(8192 == projected->metadata->size);
  CHECK("x" ==
        projected->metadata->attrs.at(RGW_ATTR_ETAG).to_str());
  CHECK("x" ==
        projected->metadata->attrs.at(RGW_ATTR_CKSUM).to_str());
}

TEST_CASE("SALad native metadata hands its owning map to RGW without another payload copy",
          "[rgw][salad][bridge][metadata]")
{
  salad::rgw::object_metadata metadata;
  metadata.version.object.instance = "native-version";
  metadata.version.listing.size = 42;
  auto& value = metadata.attrs[RGW_ATTR_ETAG];
  value.append("native-etag");
  const auto* bytes = value.front().c_str();
  auto projected = integration::projected_response_for(op::metadata_result<salad::rgw::object_metadata>{
    .status = op::object_metadata_status::found, .metadata = std::move(metadata)});
  REQUIRE(projected);
  REQUIRE(projected->found());
  CHECK(projected->metadata->version_id == "native-version");
  CHECK(projected->metadata->size == 42);
  CHECK(projected->metadata->attrs.at(RGW_ATTR_ETAG).to_str() == "native-etag");
  CHECK(projected->metadata->attrs.at(RGW_ATTR_ETAG).front().c_str() == bytes);
}

TEST_CASE("SALad RGW metadata bridge preserves proved projected absence",
          "[rgw][salad][bridge][metadata]")
{
  const auto missing = integration::projected_response_for({
    .status = op::object_metadata_status::current_missing
  });
  const auto marker = integration::projected_response_for({
    .status = op::object_metadata_status::delete_marker
  });

  REQUIRE(missing);
  CHECK(op::object_metadata_status::current_missing == missing->status);
  REQUIRE(marker);
  CHECK(op::object_metadata_status::delete_marker == marker->status);
}

TEST_CASE("SALad RGW metadata bridge rejects invalid projected results",
          "[rgw][salad][bridge][metadata]")
{
  const auto incomplete = integration::projected_response_for({
    .status = op::object_metadata_status::found
  });
  const auto corrupt = integration::projected_response_for({
    .status = op::object_metadata_status::corrupt
  });
  const auto unsupported = integration::projected_response_for({
    .status = op::object_metadata_status::unsupported_schema
  });
  const auto contradictory = integration::projected_response_for({
    .status = op::object_metadata_status::current_missing,
    .metadata = samples::sample_object_metadata_record()
  });

  REQUIRE_FALSE(incomplete);
  CHECK(integration::object_metadata_fallback_reason::invalid_metadata ==
        incomplete.error());
  REQUIRE_FALSE(corrupt);
  CHECK(integration::object_metadata_fallback_reason::corrupt_metadata ==
        corrupt.error());
  REQUIRE_FALSE(unsupported);
  CHECK(integration::object_metadata_fallback_reason::unsupported_schema ==
        unsupported.error());
  REQUIRE_FALSE(contradictory);
  CHECK(integration::object_metadata_fallback_reason::invalid_metadata ==
        contradictory.error());
}

TEST_CASE("SALad RGW metadata bridge routes pending replication through compatibility",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "pending-replication";
  metadata.storage.object = metadata.version.object;
  metadata.attrs = {
    data::object_attr {
      .name = RGW_ATTR_OBJ_REPLICATION_STATUS,
      .value = samples::sample_bytes("PENDING")
    }
  };
  const data::object_name object {
    .bucket = metadata.storage.object.bucket,
    .name = metadata.storage.object.name,
    .ns = metadata.storage.object.ns
  };
  const data::object_current_pointer current {
    .object = object,
    .current_instance = metadata.storage.object.instance,
    .kind = data::object_kind::normal,
    .epoch = metadata.version.epoch
  };
  op::memory_read_source source {
    .current_pointers = {
      current
    },
    .metadata = {
      metadata
    }
  };
  const op::object_metadata_request request {
    .object = object
  };

  const auto projected = integration::projected_response_for({
    .status = op::object_metadata_status::found,
    .metadata = metadata
  });
  const auto route = integration::try_object_metadata_for(source, request);

  REQUIRE_FALSE(projected);
  CHECK(integration::object_metadata_fallback_reason::pending_replication ==
        projected.error());
  REQUIRE_FALSE(route);
  CHECK(integration::object_metadata_fallback_reason::pending_replication ==
        route.error());
  const auto attribute_projection = integration::projected_response_for({
    .status = op::object_metadata_status::found,
    .metadata = metadata
  }, integration::metadata_purpose::attribute_view);
  const auto attribute_route = integration::try_object_metadata_for(source, request,
    {.purpose = integration::metadata_purpose::attribute_view});
  REQUIRE(attribute_projection);
  REQUIRE(attribute_route);
  REQUIRE(attribute_projection->metadata.has_value());
  REQUIRE(attribute_route->metadata.has_value());
  CHECK(attribute_projection->metadata->attrs.contains(RGW_ATTR_OBJ_REPLICATION_STATUS));
  CHECK(attribute_route->metadata->attrs.contains(RGW_ATTR_OBJ_REPLICATION_STATUS));
}

TEST_CASE("SALad RGW metadata bridge shapes canonical metadata routes",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "version-11";
  metadata.storage.object = metadata.version.object;
  metadata.storage.hints.compressed = false;
  metadata.version.listing.size = 512;
  const data::object_name object {
    .bucket = metadata.storage.object.bucket,
    .name = metadata.storage.object.name,
    .ns = metadata.storage.object.ns
  };
  const data::object_current_pointer current {
    .object = object,
    .current_instance = metadata.storage.object.instance,
    .kind = data::object_kind::normal,
    .epoch = metadata.version.epoch
  };
  op::memory_read_source source {
    .current_pointers = {
      current
    },
    .metadata = {
      metadata
    }
  };
  const op::object_metadata_request request {
    .object = object
  };

  const auto route = integration::try_object_metadata_for(source, request);

  REQUIRE(route.has_value());
  REQUIRE(route->found());
  CHECK("version-11" == route->metadata->version_id);
  CHECK(512 == route->metadata->size);
  CHECK(0 == integration::rgw_ret_for(*route));
  CHECK(2 == source.object_metadata_metrics().backend_round_trips);
}

TEST_CASE("SALad RGW metadata bridge makes narrow-route fallback explicit",
          "[rgw][salad][bridge][metadata]")
{
  CHECK(!integration::fallback_reason_for({ .part_number = true }).has_value());
  CHECK(integration::object_metadata_fallback_reason::system_request ==
        *integration::fallback_reason_for({ .system_request = true }));
  CHECK(integration::object_metadata_fallback_reason::cache_request ==
        *integration::fallback_reason_for({ .cache_request = true }));
  CHECK_FALSE(integration::fallback_reason_for({ .auth_probe = true }).has_value());
  CHECK_FALSE(integration::fallback_reason_for({ .torrent = true }).has_value());
  CHECK(!integration::fallback_reason_for({ .read_data = true }).has_value());
  CHECK(!integration::fallback_reason_for({ .object_parts = true }).has_value());
  CHECK(!integration::fallback_reason_for({ .requires_native_response = true }).has_value());
  CHECK(!integration::fallback_reason_for({}).has_value());
}

TEST_CASE("SALad RGW metadata bridge routes clean STAT source misses",
          "[rgw][salad][bridge][metadata]")
{
  op::memory_read_source source;
  const op::object_metadata_request request {
    .object = data::object_name {
      .bucket = samples::sample_bucket(),
      .name = "missing.txt"
    }
  };

  const auto route = integration::try_object_metadata_for(source, request);

  REQUIRE(route.has_value());
  CHECK_FALSE(route->found());
  CHECK(op::object_metadata_status::current_missing ==
        route->status);
  CHECK(-ENOENT == integration::rgw_ret_for(*route));
  CHECK(1 == source.object_metadata_metrics().current_lookups);
}

TEST_CASE("SALad RGW metadata bridge falls back before source reads",
          "[rgw][salad][bridge][metadata]")
{
  op::memory_read_source source;
  const op::object_metadata_request request {
    .object = data::object_name {
      .bucket = samples::sample_bucket(),
      .name = "large.bin"
    }
  };

  const auto cache_route = integration::try_object_metadata_for(
    source, request, { .cache_request = true });

  REQUIRE_FALSE(cache_route.has_value());
  CHECK(integration::object_metadata_fallback_reason::cache_request ==
        cache_route.error());
  CHECK(0 == source.object_metadata_metrics().backend_round_trips);
}

TEST_CASE("SALad RGW metadata bridge admits part selection",
          "[rgw][salad][bridge][metadata]")
{
  op::memory_read_source source;
  const op::object_metadata_request request {
    .object = data::object_name {
      .bucket = samples::sample_bucket(),
      .name = "multipart.bin"
    }
  };

  const auto route = integration::try_object_metadata_for(
    source, request, { .part_number = true });

  REQUIRE(route.has_value());
  CHECK_FALSE(route->found());
  CHECK(1 == source.object_metadata_metrics().backend_round_trips);
}

TEST_CASE("SALad RGW metadata bridge falls back on metadata attrs",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "version-13";
  metadata.storage.object = metadata.version.object;
  metadata.attrs = { object_attr(RGW_ATTR_USER_MANIFEST) };
  const data::object_name object {
    .bucket = metadata.storage.object.bucket,
    .name = metadata.storage.object.name,
    .ns = metadata.storage.object.ns
  };
  const data::object_current_pointer current {
    .object = object,
    .current_instance = metadata.storage.object.instance,
    .kind = data::object_kind::normal,
    .epoch = metadata.version.epoch
  };
  op::memory_read_source source {
    .current_pointers = {
      current
    },
    .metadata = {
      metadata
    }
  };
  const op::object_metadata_request request {
    .object = object
  };

  const auto route = integration::try_object_metadata_for(source, request);

  REQUIRE_FALSE(route.has_value());
  CHECK(integration::object_metadata_fallback_reason::manifest ==
        route.error());
  CHECK(2 == source.object_metadata_metrics().backend_round_trips);
  const auto attributes = integration::try_object_metadata_for(source, request,
    {.purpose = integration::metadata_purpose::attribute_view});
  REQUIRE(attributes);
  REQUIRE(attributes->metadata.has_value());
  CHECK(attributes->metadata->attrs.contains(RGW_ATTR_USER_MANIFEST));
  CHECK(4 == source.object_metadata_metrics().backend_round_trips);
}

TEST_CASE("SALad RGW metadata bridge serves exact object versions",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "version-21";
  metadata.storage.object = metadata.version.object;
  metadata.storage.hints.compressed = false;
  op::memory_read_source source {
    .metadata = {
      metadata
    }
  };
  const op::object_metadata_request request {
    .object = metadata.version.object
  };

  const auto route = integration::try_object_metadata_for(source, request);

  REQUIRE(route);
  REQUIRE(route->found());
  CHECK("version-21" == route->metadata->version_id);
  CHECK(0 == source.object_metadata_metrics().current_lookups);
  CHECK(1 == source.object_metadata_metrics().version_lookups);
  CHECK(1 == source.object_metadata_metrics().backend_round_trips);
}

TEST_CASE("SALad RGW metadata bridge preserves current delete markers",
          "[rgw][salad][bridge][metadata]")
{
  auto metadata = samples::sample_object_metadata_record();
  metadata.version.object.instance = "version-14";
  metadata.storage.object = metadata.version.object;
  const data::object_name object {
    .bucket = metadata.storage.object.bucket,
    .name = metadata.storage.object.name,
    .ns = metadata.storage.object.ns
  };
  op::memory_read_source source {
    .current_pointers = {
      {
        .object = object,
        .current_instance = metadata.storage.object.instance,
        .kind = data::object_kind::delete_marker,
        .epoch = 42
      }
    },
    .metadata = {
      metadata
    }
  };
  const op::object_metadata_request request {
    .object = object
  };
  const auto route = integration::try_object_metadata_for(
    source, request);
  REQUIRE(route.has_value());
  CHECK(op::object_metadata_status::delete_marker == route->status);
  CHECK_FALSE(route->found());
  CHECK(1 == source.object_metadata_metrics().current_lookups);
  CHECK(0 == source.object_metadata_metrics().version_lookups);
}

TEST_CASE("SALad RGW bridge feeds object listing reads",
          "[rgw][salad][bridge]")
{
  const data::object_list_query query {
    .bucket = samples::sample_bucket(),
    .prefix = "photos/",
    .delimiter = "/",
    .ns = "metadata",
    .limit = 2
  };
  rgw_object_namespace source {
    .bucket = query.bucket,
    .rows = {
      rgw_object("notes/readme.txt"),
      rgw_object("photos/2026/a.jpg"),
      rgw_object("photos/2026/b.jpg"),
      rgw_object("photos/2027/a.jpg"),
      rgw_object("photos/2028/a.jpg")
    }
  };
  check_delimiter_page(op::read_object_listing(source, query));
}

TEST_CASE("SALad RGW bridge preserves version/delete marker state",
          "[rgw][salad][bridge]")
{
  const auto bucket = samples::sample_bucket();
  const auto version = rgw_object("photos/a.jpg",
                                  "version-1",
                                  rgw_bucket_dir_entry::FLAG_VER);
  const auto delete_marker = rgw_object(
    "photos/a.jpg",
    "version-2",
    rgw_bucket_dir_entry::FLAG_VER |
    rgw_bucket_dir_entry::FLAG_CURRENT |
    rgw_bucket_dir_entry::FLAG_DELETE_MARKER);

  const auto version_record = bridge::bucket_index_entry_for(bucket, version);
  const auto delete_record = bridge::bucket_index_entry_for(bucket, delete_marker);
  const auto canonical_delete =
    bridge::object_version_record_for(bucket, delete_marker);
  const auto canonical_row = op::object_listing_kv_row_for(
    op::object_listing_index::version, canonical_delete);

  CHECK(version_record.visibility == data::version_visibility::noncurrent);
  CHECK(version_record.kind == data::object_kind::normal);
  CHECK(delete_record.visibility == data::version_visibility::current);
  CHECK(delete_record.kind == data::object_kind::delete_marker);
  CHECK(canonical_delete.object == delete_record.object);
  CHECK(canonical_delete.visibility == delete_record.visibility);
  CHECK(canonical_delete.kind == delete_record.kind);
  CHECK(canonical_delete.epoch == delete_record.epoch);
  CHECK(op::object_listing_scan_entry_from_kv(canonical_row).has_value());
}

TEST_CASE("SALad RADOS journal adapter prepares one guarded OMAP operation",
          "[rgw][salad][bridge][metadata-journal]")
{
  const op::metadata_journal_commit commit {
    .expected_object_version = 7,
    .writes = {
      {
        .key = "state",
        .value = { 1, 2, 3 }
      }
    }
  };
  librados::ObjectWriteOperation write_operation;

  integration::prepare_rados_metadata_journal_commit(write_operation, commit);
  CHECK(0 < write_operation.size());

  op::metadata_journal_commit oversized {
    .writes = {
      {
        .key = "state",
        .value = datum::binary_buffer(
          op::maximum_metadata_transaction_bytes, 0)
      }
    }
  };
  librados::ObjectWriteOperation oversized_operation;
  CHECK_THROWS_AS(integration::prepare_rados_metadata_journal_commit(
                    oversized_operation, oversized),
                  std::invalid_argument);
}

TEST_CASE("SALad metadata conversion transfers binary keys and decodes fragmented values",
          "[rgw][salad][bridge][metadata-journal]")
{
  const auto state = samples::sample_object_metadata_record();
  const auto storage_key = key::object_record_key(state.version.object);
  const auto bytes = datum::to_bytes(state);
  buffer::list encoded;
  encoded.append(reinterpret_cast<const char *>(std::data(bytes)), std::size(bytes));
  const auto split = encoded.length() / 2;
  buffer::list first;
  buffer::list second;
  buffer::list fragmented;
  first.substr_of(encoded, 0, split);
  second.substr_of(encoded, split, encoded.length() - split);
  fragmented.append(first);
  fragmented.append(second);
  REQUIRE(1 < fragmented.get_num_buffers());

  integration::rados_metadata_journal_rows native {.object_version = 42};
  const auto stored = native.values.emplace(
    std::string {datum::key::key_view(storage_key)}, std::move(fragmented)).first;
  const auto *const owned_key = std::data(stored->first);
  const auto converted = integration::metadata_source_rows_from(std::move(native));

  REQUIRE(converted.object_version);
  CHECK(42 == *converted.object_version);
  REQUIRE(1 == std::size(converted.values));
  CHECK(owned_key == std::data(std::begin(converted.values)->first));
  CHECK(bytes == std::begin(converted.values)->second);
  const auto decoded = op::metadata_source_value<data::object_metadata_record>(
    converted, storage_key);
  REQUIRE(decoded.has_value());
  CHECK(bool {state == *decoded});
  CHECK_FALSE(op::metadata_source_value<data::object_metadata_record>(
    converted, datum::key::keyspace("absent")).has_value());
}

TEST_CASE("SALad CLS requests preserve earlier wire versions without an outbox",
          "[rgw][salad][bridge][metadata-journal]")
{
  rgw_cls_obj_prepare_op prepare;
  rgw_cls_obj_complete_op complete;
  rgw_cls_link_olh_op link;
  rgw_cls_unlink_instance_op unlink;

  CHECK(7 == encoded_struct_version(prepare));
  CHECK(9 == encoded_struct_version(complete));
  CHECK(5 == encoded_struct_version(link));
  CHECK(3 == encoded_struct_version(unlink));

  const rgw_cls_salad_outbox_entry outbox {
    .source = { .token = "operation-token" }
  };
  prepare.salad_source = outbox.source;
  complete.salad_outbox = outbox;
  link.salad_outbox = outbox;
  unlink.salad_outbox = outbox;

  CHECK(8 == encoded_struct_version(prepare));
  CHECK(10 == encoded_struct_version(complete));
  CHECK(6 == encoded_struct_version(link));
  CHECK(4 == encoded_struct_version(unlink));
}

TEST_CASE("SALad RGW bridge preserves ordered native source work",
          "[rgw][salad][bridge][metadata-source]")
{
  const rgw_cls_salad_source_work native {
    .position = 7,
    .identity = {
      .token = "operation-token",
      .tenant = "tenant-a",
      .bucket_name = "photos",
      .bucket_instance = "bucket-instance",
      .object_name = "object",
      .object_instance = "version-1",
      .locator = "locator",
      .kind = rgw_cls_salad_source_work_kind::link
    },
    .state = rgw_cls_salad_source_work_state::awaiting_join,
    .attempts = 2,
    .retry_after = 91
  };
  const rgw_cls_salad_source_work_list_ret native_page {
    .partition = {
      .work_high_water = 9,
      .event_high_water = 4
    },
    .work = { native },
    .truncated = true
  };

  const auto page = integration::metadata_source_work_page_for(
    op::metadata_source_work_position { 3 }, native_page);

  CHECK(3 == page.after.value);
  CHECK(7 == page.next.value);
  CHECK(page.truncated);
  REQUIRE(1 == page.work.size());
  CHECK("operation-token" == page.work.front().token);
  CHECK(op::metadata_source_work_kind::link == page.work.front().kind);
  CHECK(std::holds_alternative<op::metadata_source_work_awaiting_join>(
    page.work.front().state));

  auto invalidated = native;
  invalidated.state = rgw_cls_salad_source_work_state::invalidated;
  invalidated.retry_after = 0;
  invalidated.invalidation_generation = 7;
  invalidated.invalidation_reason = "cannot canonicalize";

  buffer::list encoded;
  ::encode(invalidated, encoded);
  auto input = std::cbegin(encoded);
  rgw_cls_salad_source_work decoded;
  ::decode(decoded, input);
  CHECK(invalidated == decoded);

  const auto converted = integration::metadata_source_work_for(decoded);
  const auto& receipt =
    std::get<op::metadata_source_work_invalidated>(converted.state);
  CHECK(7 == receipt.generation);
  CHECK("cannot canonicalize" == receipt.reason);
}

TEST_CASE("Native source work conversion preserves borrowed inputs and consumes owned inputs",
          "[rgw][salad][bridge][metadata-source][ownership]")
{
  for (const auto state : {rgw_cls_salad_source_work_state::open,
                           rgw_cls_salad_source_work_state::awaiting_join,
                           rgw_cls_salad_source_work_state::published,
                           rgw_cls_salad_source_work_state::no_op,
                           rgw_cls_salad_source_work_state::invalidated}) {
    const rgw_cls_salad_source_work native {
      .position = 7,
      .identity = {.token = "operation-token", .tenant = "tenant", .bucket_name = "bucket",
                   .bucket_instance = "bucket-instance", .object_name = "object",
                   .object_instance = "version", .locator = "locator",
                   .kind = rgw_cls_salad_source_work_kind::link},
      .state = state,
      .event_position = state == rgw_cls_salad_source_work_state::published ? 13u : 0u,
      .invalidation_generation = state == rgw_cls_salad_source_work_state::invalidated ? 3u : 0u,
      .invalidation_reason = state == rgw_cls_salad_source_work_state::invalidated
        ? "cannot canonicalize this native operation" : ""
    };
    const auto expected = integration::metadata_source_work_for(native);
    auto borrowed = native;
    CHECK(expected == integration::metadata_source_work_for(borrowed));
    CHECK(native == borrowed);
    auto owned = native;
    CHECK(expected == integration::metadata_source_work_for(std::move(owned)));
    const auto const_owned = native;
    CHECK(expected == integration::metadata_source_work_for(std::move(const_owned)));
    CHECK(native == const_owned);
  }
}

TEST_CASE("Native source work pages preserve borrowed bytes and move owned identities",
          "[rgw][salad][bridge][metadata-source][ownership]")
{
  const rgw_cls_salad_source_work native {
    .position = 7,
    .identity = {.token = "operation-token", .tenant = "tenant", .bucket_name = "bucket",
                 .bucket_instance = "bucket-instance", .object_name = "object",
                 .object_instance = "version", .kind = rgw_cls_salad_source_work_kind::link},
    .state = rgw_cls_salad_source_work_state::awaiting_join
  };
  const rgw_cls_salad_source_work_list_ret page {
    .partition = {.work_high_water = 9}, .work = {native}, .truncated = true
  };
  const auto expected = integration::metadata_source_work_page_for({3}, page);
  const auto matches_expected = [&](const op::metadata_source_work_page& actual) {
    CHECK(expected.partition == actual.partition);
    CHECK(expected.after == actual.after);
    CHECK(expected.next == actual.next);
    CHECK(bool {expected.work == actual.work});
    CHECK(expected.truncated == actual.truncated);
  };
  auto borrowed = page;
  buffer::list before;
  encode(borrowed, before);
  const auto copied = integration::metadata_source_work_page_for({3}, borrowed);
  matches_expected(copied);
  buffer::list after;
  encode(borrowed, after);
  CHECK(before.contents_equal(after));
  auto owned = page;
  matches_expected(integration::metadata_source_work_page_for({3}, std::move(owned)));
  const auto const_owned = page;
  matches_expected(integration::metadata_source_work_page_for({3}, std::move(const_owned)));
}

TEST_CASE("SALad RGW outbox decodes fragmented buffers without changing them",
          "[rgw][salad][bridge][metadata-journal]")
{
  const auto metadata = admitted_object_metadata_record();
  const std::vector<op::metadata_mutation> mutations {
    op::metadata_exact_upsert { .metadata = metadata }
  };
  CHECK(datum::to_bytes(mutations) == datum::to_bytes(
    std::span<const op::metadata_mutation> {mutations}));

  const auto encoded = integration::rgw_metadata_mutations_buffer(mutations);
  CHECK(1 == encoded.get_num_buffers());
  const auto split = encoded.length() / 2;
  buffer::list first;
  buffer::list second;
  buffer::list fragmented;
  first.substr_of(encoded, 0, split);
  second.substr_of(encoded, split, encoded.length() - split);
  fragmented.append(first);
  fragmented.append(second);

  REQUIRE(1 < fragmented.get_num_buffers());

  const auto decoded = integration::rgw_metadata_mutations_from(fragmented);

  CHECK(bool {mutations == decoded});
  CHECK(1 < fragmented.get_num_buffers());
  CHECK(fragmented.contents_equal(encoded));
}



TEST_CASE("SALad RGW outbox rejects empty and corrupt mutation payloads",
          "[rgw][salad][bridge][metadata-journal]")
{
  const buffer::list empty;
  buffer::list corrupt;
  corrupt.append("not a mutation encoding");

  for (const auto payload : {std::cref(empty), std::cref(corrupt)}) {
    try {
      static_cast<void>(integration::rgw_metadata_mutations_from(payload.get()));
      FAIL("Malformed mutation bytes were accepted");
    } catch (const std::system_error&) {
      FAIL("Malformed mutation bytes must not look like a backend failure");
    } catch (const std::runtime_error&) {
      SUCCEED("Malformed mutation bytes retain their domain classification");
    }
  }

  buffer::list oversized;
  oversized.append_zero(rgw_cls_salad_outbox_entry::maximum_mutation_bytes + 1);
  CHECK_THROWS_AS(integration::rgw_metadata_mutations_from(oversized), std::length_error);
}

TEST_CASE("SALad bounded outbox decoding accounts for decoded attribute overhead",
          "[rgw][salad][bridge][metadata-journal]")
{
  auto metadata = admitted_object_metadata_record();
  const auto count = rgw_cls_salad_outbox_entry::maximum_mutation_bytes /
    sizeof(data::object_attr) + 1;
  metadata.attrs.resize(count);
  const std::array mutations {
    op::metadata_mutation {op::metadata_exact_upsert {std::move(metadata)}}};
  const auto encoded = integration::rgw_metadata_mutations_buffer(mutations);
  CHECK(encoded.length() < rgw_cls_salad_outbox_entry::maximum_mutation_bytes);
  const auto decoded = integration::rgw_metadata_mutations_from(encoded);
  REQUIRE(1 == decoded.size());
  CHECK(count == std::get<op::metadata_exact_upsert>(decoded.front()).metadata.attrs.size());
}

TEST_CASE("SALad RGW source events contain full authoritative object state",
          "[rgw][salad][bridge][metadata-source]")
{
  const auto bucket_identity = data::bucket_identity {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto bucket = bridge::rgw_bucket_for(bucket_identity);
  const rgw_obj_key object {"image.jpg", "version-1", {}};
  auto entry = metadata_source_entry_for(
    object.name, object.instance,
    rgw_bucket_dir_entry::FLAG_VER |
      rgw_bucket_dir_entry::FLAG_CURRENT);
  std::map<std::string, buffer::list> attrs;
  attrs[RGW_ATTR_ETAG].append("etag-a");

  auto native = attachment::metadata_upsert_outbox_for(
    "write-tag", bucket, object, entry.meta, attrs,
    entry.ver.pool, entry.ver.epoch, 256, true, false);
  native.exact_changes.push_back(metadata_source_exact_change_for(entry));
  native.current_action = rgw_cls_salad_current_action::set;
  native.current_instance = object.instance;
  native.current_epoch = entry.versioned_epoch;
  native.exact_epoch = entry.versioned_epoch;

  const auto event = integration::rgw_metadata_source_event_for(native);
  REQUIRE(1 == event.changes.size());
  const auto& change = event.changes.front();
  REQUIRE(1 == change.exact.size());
  CHECK(std::holds_alternative<op::metadata_source_listing_projected>(
    change.exact.front()));
  REQUIRE(change.current.has_value());
  const auto& current =
    std::get<op::metadata_source_current_projected>(*change.current);
  const auto& head =
    std::get<op::metadata_source_head_projected>(current.head).metadata;
  CHECK(object.instance == current.current.current_instance);
  CHECK(entry.versioned_epoch == head.version.epoch);
  CHECK(entry.ver.pool == head.storage.storage_version.pool);
  CHECK(entry.ver.epoch == head.storage.storage_version.epoch);
}

TEST_CASE("SALad RGW source events preserve fallback and removal state",
          "[rgw][salad][bridge][metadata-source]")
{
  const auto bucket_identity = data::bucket_identity {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto bucket = bridge::rgw_bucket_for(bucket_identity);
  const rgw_obj_key object {"image.jpg", "version-1", {}};
  auto entry = metadata_source_entry_for(
    object.name, object.instance,
    rgw_bucket_dir_entry::FLAG_VER |
      rgw_bucket_dir_entry::FLAG_CURRENT);
  entry.meta.appendable = true;

  auto fallback = attachment::metadata_upsert_outbox_for(
    "fallback-tag", bucket, object, entry.meta, {},
    entry.ver.pool, entry.ver.epoch, 0, true, false);
  fallback.exact_changes.push_back(
    metadata_source_exact_change_for(entry));
  fallback.current_action = rgw_cls_salad_current_action::set;
  fallback.current_instance = object.instance;
  fallback.current_epoch = entry.versioned_epoch;
  fallback.exact_epoch = entry.versioned_epoch;

  const auto fallback_event =
    integration::rgw_metadata_source_event_for(fallback);
  const auto& fallback_change = fallback_event.changes.front();
  CHECK(std::holds_alternative<op::metadata_source_listing_fallback>(
    fallback_change.exact.front()));
  REQUIRE(fallback_change.current.has_value());
  CHECK(std::holds_alternative<op::metadata_source_head_fallback>(
    std::get<op::metadata_source_current_projected>(
      *fallback_change.current).head));

  auto removed = attachment::metadata_remove_outbox_for(
    "remove-tag", bucket, object, true);
  removed.exact_changes.push_back(metadata_source_exact_change_for(
    entry, rgw_cls_salad_source_exact_action::remove));
  removed.current_action = rgw_cls_salad_current_action::clear;

  const auto removed_event =
    integration::rgw_metadata_source_event_for(removed);
  const auto& removed_change = removed_event.changes.front();
  CHECK(std::holds_alternative<op::metadata_source_listing_removed>(
    removed_change.exact.front()));
  REQUIRE(removed_change.current.has_value());
  CHECK(std::holds_alternative<op::metadata_source_current_removed>(
    *removed_change.current));
}

TEST_CASE("SALad RGW source events represent a current delete marker",
          "[rgw][salad][bridge][metadata-source]")
{
  const auto bucket_identity = data::bucket_identity {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto bucket = bridge::rgw_bucket_for(bucket_identity);
  const rgw_obj_key object {"image.jpg", "delete-marker", {}};
  const auto entry = metadata_source_entry_for(
    object.name, object.instance,
    rgw_bucket_dir_entry::FLAG_VER |
      rgw_bucket_dir_entry::FLAG_CURRENT |
      rgw_bucket_dir_entry::FLAG_DELETE_MARKER);
  auto native = attachment::metadata_link_outbox_for(
    "delete-marker-tag", bucket, object, std::cref(entry.meta), true);
  native.exact_changes.push_back(metadata_source_exact_change_for(entry));
  native.current_action = rgw_cls_salad_current_action::set;
  native.current_instance = object.instance;
  native.current_delete_marker = true;
  native.current_epoch = entry.versioned_epoch;
  native.exact_epoch = entry.versioned_epoch;

  const auto event = integration::rgw_metadata_source_event_for(native);
  const auto& change = event.changes.front();
  REQUIRE(change.current.has_value());
  const auto& current =
    std::get<op::metadata_source_current_projected>(*change.current);
  CHECK(std::holds_alternative<op::metadata_source_head_delete_marker>(
    current.head));
}

TEST_CASE("SALad RGW source events reject an unproved current selection",
          "[rgw][salad][bridge][metadata-source]")
{
  const auto bucket_identity = data::bucket_identity {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto bucket = bridge::rgw_bucket_for(bucket_identity);
  const rgw_obj_key object {"image.jpg", "version-1", {}};
  const auto entry = metadata_source_entry_for(
    object.name, object.instance,
    rgw_bucket_dir_entry::FLAG_VER |
      rgw_bucket_dir_entry::FLAG_CURRENT);
  auto native = attachment::metadata_upsert_outbox_for(
    "write-tag", bucket, object, entry.meta, {},
    entry.ver.pool, entry.ver.epoch, 0, true, false);
  native.exact_changes.push_back(metadata_source_exact_change_for(entry));
  native.current_action = rgw_cls_salad_current_action::set;
  native.current_instance = "another-version";
  native.current_epoch = entry.versioned_epoch;
  native.exact_epoch = entry.versioned_epoch;

  CHECK_THROWS_AS(
    integration::rgw_metadata_source_event_for(native),
    std::runtime_error);
}

TEST_CASE("SALad RGW source repair supplies one asserted current HEAD",
          "[rgw][salad][bridge][metadata-source]")
{
  const data::bucket_identity bucket_identity {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto bucket = bridge::rgw_bucket_for(bucket_identity);
  const rgw_obj_key object {"image.jpg", "version-1", {}};
  const auto entry = metadata_source_entry_for(
    object.name, object.instance,
    rgw_bucket_dir_entry::FLAG_VER |
      rgw_bucket_dir_entry::FLAG_CURRENT);
  auto staged = attachment::metadata_upsert_outbox_for(
    "repair-tag", bucket, object, entry.meta, {},
    entry.ver.pool, entry.ver.epoch, 0, true, false);
  auto mutations = integration::rgw_metadata_mutations_from(staged.mutations);
  auto current_head =
    std::get<op::metadata_exact_upsert>(mutations.front()).metadata;

  staged.mutations = integration::rgw_metadata_mutations_buffer(
    std::span<const op::metadata_mutation> {});
  staged.exact_changes.push_back(metadata_source_exact_change_for(entry));
  staged.current_action = rgw_cls_salad_current_action::set;
  staged.current_instance = object.instance;
  staged.current_epoch = entry.versioned_epoch;
  staged.resolve_exact_epoch = true;
  staged.exact_epoch = entry.versioned_epoch;

  CHECK_THROWS_AS(
    integration::rgw_metadata_source_event_for(
      integration::rgw_metadata_source_repair_event_for(staged)),
    std::runtime_error);

  const auto repaired = integration::rgw_metadata_source_repair_event_for(
    staged, std::move(current_head));
  CHECK_FALSE(repaired.resolve_exact_epoch);
  CHECK(0 == repaired.exact_epoch);
  CHECK_NOTHROW(integration::rgw_metadata_source_event_for(repaired));

  staged.defer_until_link = true;
  CHECK_THROWS_AS(
    integration::rgw_metadata_source_repair_event_for(staged),
    std::logic_error);
}

TEST_CASE("SALad RGW source repair joins and publishes current HEAD",
          "[rgw][salad][bridge][metadata-source]")
{
  const data::bucket_identity bucket_identity {
    .tenant = "tenant-a",
    .name = "photos",
    .instance = "bucket-instance"
  };
  const auto bucket = bridge::rgw_bucket_for(bucket_identity);
  const rgw_obj_key object {"image.jpg", "version-1", {}};
  const auto entry = metadata_source_entry_for(
    object.name, object.instance,
    rgw_bucket_dir_entry::FLAG_VER |
      rgw_bucket_dir_entry::FLAG_CURRENT);
  auto staged = attachment::metadata_upsert_outbox_for(
    "repair-tag", bucket, object, entry.meta, {},
    entry.ver.pool, entry.ver.epoch, 0, true, false);
  auto mutations = integration::rgw_metadata_mutations_from(staged.mutations);
  auto current_head =
    std::get<op::metadata_exact_upsert>(mutations.front()).metadata;
  staged.mutations = integration::rgw_metadata_mutations_buffer(
    std::span<const op::metadata_mutation> {});
  staged.exact_changes.push_back(metadata_source_exact_change_for(entry));
  staged.current_action = rgw_cls_salad_current_action::set;
  staged.current_instance = object.instance;
  staged.current_epoch = entry.versioned_epoch;
  staged.exact_epoch = entry.versioned_epoch;

  const rgw_cls_salad_source_work native_work {
    .position = 1,
    .identity = staged.source,
    .state = rgw_cls_salad_source_work_state::awaiting_join
  };
  const auto work = integration::metadata_source_work_for(native_work);
  memory_rgw_source_repair_partition partition {
    .detail = {
      .partition = {
        .work_high_water = {1}
      },
      .work = work,
      .staged = staged
    }
  };

  auto joined_entry = entry;
  ++joined_entry.ver.epoch;
  joined_entry.meta.etag = "updated-after-staging";
  current_head.storage.storage_version.epoch = joined_entry.ver.epoch;
  current_head.version.listing.etag = joined_entry.meta.etag;
  auto read_join = [&current_head, &joined_entry](
    const op::metadata_source_work&,
    const rgw_cls_salad_outbox_entry&)
    -> integration::rgw_metadata_source_join_result {
    return integration::rgw_metadata_source_join {
      .metadata = current_head,
      .assertion = { .entry = joined_entry }
    };
  };

  auto incomplete = partition;
  incomplete.detail.work->state = op::metadata_source_work_open {};
  incomplete.detail.staged.reset();
  const auto incomplete_result =
    integration::resolve_rgw_metadata_source_work(
      incomplete, read_join, *incomplete.detail.work);
  REQUIRE_FALSE(incomplete_result.has_value());
  CHECK(op::metadata_source_repair_failure_kind::retry ==
        incomplete_result.error().kind);

  auto awaiting_link = partition;
  awaiting_link.detail.staged->defer_until_link = true;
  const auto awaiting_link_result =
    integration::resolve_rgw_metadata_source_work(
      awaiting_link, read_join, work);
  REQUIRE_FALSE(awaiting_link_result.has_value());
  CHECK(op::metadata_source_repair_failure_kind::retry ==
        awaiting_link_result.error().kind);

  op::metadata_source_repair_result resolved;
  SECTION("Observed work is read once") {
    resolved = integration::resolve_rgw_metadata_source_work(partition, read_join, work);
    CHECK(1 == partition.reads);
  }
  SECTION("Already-read work requires only a publisher") {
    struct publisher final {
      memory_rgw_source_repair_partition& target;

      op::metadata_source_repair_result publish(
        const op::metadata_source_work& current,
        rgw_cls_salad_outbox_entry event,
        rgw_cls_salad_source_assertion assertion)
      {
        return target.publish(current, std::move(event), std::move(assertion));
      }
    } sink {partition};
    resolved = integration::resolve_rgw_metadata_source_work(sink, read_join, partition.detail);
    CHECK(0 == partition.reads);
  }

  REQUIRE(resolved.has_value());
  CHECK(op::metadata_source_work_terminal(resolved->work));
  REQUIRE(partition.published_event.has_value());
  REQUIRE(partition.published_assertion.has_value());

  buffer::list encoded_entry;
  buffer::list encoded_assertion;
  ::encode(joined_entry, encoded_entry);
  ::encode(partition.published_assertion->entry, encoded_assertion);
  CHECK(encoded_entry.contents_equal(encoded_assertion));
  REQUIRE(1 == std::size(partition.published_event->exact_changes));
  const auto& exact = partition.published_event->exact_changes.front();
  CHECK(joined_entry.ver.epoch == exact.head_version.epoch);
  CHECK(joined_entry.meta.etag == exact.meta.etag);
  CHECK(entry.versioned_epoch == exact.versioned_epoch);

  CHECK_NOTHROW(integration::rgw_metadata_source_event_for(
    *partition.published_event));
}
