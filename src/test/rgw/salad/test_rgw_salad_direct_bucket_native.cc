#include "salad/attachment/rados/direct_bucket.h"
#include "salad/attachment/rados/direct_object.h"
#include "salad/attachment/fdb_metadata_runtime.h"
#include "salad/integration/libfdb_database.h"
#include "salad/integration/rados_publication.h"
#include "salad/integration/rados_io.h"
#include "operation/direct_bucket.h"
#include "driver/rados/buckets.h"
#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#include "driver/rados/rgw_tools.h"
#include "services/svc_bucket_sobj.h"
#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"
#include "common/async/context_pool.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "include/scope_guard.h"
#include "rgw_acl.h"
#include "rgw_public_access.h"
#include "rgw_tag.h"
#include "rgw_sal_config.h"

#ifdef WITH_RADOSGW_FDB
#include "fdb/interface.h"
#include "salad/integration/libfdb_async.h"
#include "salad/integration/libfdb_publication.h"
#endif

#include <catch2/catch_session.hpp>
#include <catch2/catch_test_macros.hpp>

#include <boost/asio/spawn.hpp>

#include <atomic>
#include <array>
#include <cstdlib>
#include <exception>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace attachment = rgw::salad::attachment;
namespace integration = rgw::salad::integration;
namespace direct = rgw::salad::direct;
namespace domain = ceph::salad::domain::rgw;

namespace {

std::atomic<bool> fail_publication = false;

enum struct fault { none, lost_instance_reply, lost_entrypoint_reply, entrypoint_failure };
std::atomic<fault> injected = fault::none;

} // anonymous namespace

extern "C" rgw::salad::operation::mutation_result<rgw::salad::publication::reply>
SALAD_DIRECT_PUBLISH_REAL(integration::rados_publication*,
  const rgw::salad::publication::prepared&, const rgw::salad::payload::creation_receipt&,
  optional_yield);

extern "C" rgw::salad::operation::mutation_result<rgw::salad::publication::reply>
SALAD_DIRECT_PUBLISH_WRAPPER(integration::rados_publication* catalog,
  const rgw::salad::publication::prepared& request,
  const rgw::salad::payload::creation_receipt& completed, const optional_yield y)
{
  if (fail_publication.exchange(false)) {
    return std::unexpected(rgw::salad::operation::mutation_error {
      -EAGAIN, rgw::salad::operation::mutation_failure_kind::not_committed});
  }

  return SALAD_DIRECT_PUBLISH_REAL(catalog, request, completed, y);
}

extern "C" int SALAD_BUCKET_PUT_REAL(const DoutPrefixProvider*, RGWSI_SysObj*, const rgw_pool&,
  const std::string&, ceph::buffer::list&, bool, RGWObjVersionTracker*, ceph::real_time,
  optional_yield, const std::map<std::string, ceph::buffer::list>*);

extern "C" int SALAD_BUCKET_PUT_WRAPPER(const DoutPrefixProvider* dpp, RGWSI_SysObj* service,
  const rgw_pool& pool, const std::string& key, ceph::buffer::list& bytes, const bool exclusive,
  RGWObjVersionTracker* version, const ceph::real_time created, const optional_yield y,
  const std::map<std::string, ceph::buffer::list>* attrs)
{
  const auto is_instance = key.starts_with(".bucket.meta.");
  if (!is_instance && fault::entrypoint_failure == injected) {
    injected = fault::none;
    return -EIO;
  }
  const auto status = SALAD_BUCKET_PUT_REAL(dpp, service, pool, key, bytes, exclusive,
    version, created, y, attrs);
  if (0 <= status && ((is_instance && fault::lost_instance_reply == injected) ||
      (!is_instance && fault::lost_entrypoint_reply == injected))) {
    injected = fault::none;
    return -ETIMEDOUT;
  }

  return status;
}

TEST_CASE("Fresh direct enrollment is replayable and ordinary native readers fail closed",
  "[.live][salad][direct-bucket][native]")
{
  const auto config = std::getenv("SALAD_INDEX_RADOS_CONF");
  const auto pool_name = std::getenv("SALAD_INDEX_RADOS_POOL");
  if (!config || !pool_name || !g_ceph_context) {
    SKIP("Select a disposable native cluster and existing pool");
  }
#ifndef WITH_RADOSGW_FDB
  REQUIRE_FALSE(std::getenv("SALAD_INDEX_FDB_CLUSTER"));
#endif
  auto& context = *g_ceph_context;
  const NoDoutPrefix dpp {&context, ceph_subsys_rgw};
#ifdef WITH_RADOSGW_FDB
  if (const auto fdb_config = std::getenv("SALAD_INDEX_FDB_CLUSTER")) {
    REQUIRE("foundationdb" == context._conf.get_val<std::string>("rgw_salad_catalog_store"));
    REQUIRE(fdb_config == context._conf.get_val<std::string>("rgw_salad_fdb_cluster_file"));
    REQUIRE_FALSE(context._conf.get_val<bool>("rgw_salad_metadata_journal"));
    REQUIRE_FALSE(context._conf.get_val<bool>("rgw_salad_fdb_metadata_projection"));
    REQUIRE_FALSE(context._conf.get_val<bool>("rgw_salad_fdb_metadata_authoritative_head"));
    rgw::salad::initialize_metadata_runtime(dpp, false);
    CHECK_FALSE(integration::fdb_metadata_database());
    rgw::salad::initialize_metadata_runtime(dpp, true);
    REQUIRE(integration::fdb_metadata_database());
    REQUIRE_NOTHROW(integration::initialize_fdb_metadata_runtime(fdb_config));
  }
#endif
  ceph::async::io_context_pool threads {2};
  auto cfg = DriverManager::get_config(true, &context);
  auto config_store = DriverManager::create_config_store(&dpp, "rados");
  REQUIRE(config_store);
  rgw::SiteConfig site;
  REQUIRE(0 == site.load(&dpp, null_yield, config_store.get()));
  auto* driver = DriverManager::get_storage(&dpp, &context, cfg, threads, site,
    false, false, false, false, false, false, false, false, false,
    null_yield, config_store.get(), true, false, true);
  REQUIRE(driver);
  const auto close = make_scope_guard([&] { DriverManager::close_storage(driver); });
  auto* store = dynamic_cast<rgw::sal::RadosStore*>(driver);
  REQUIRE(store);
  auto& rados = *store->getRados();
  librados::IoCtx pool;
  REQUIRE(0 == rados.get_rados_handle()->ioctx_create(pool_name, pool));
  std::string fsid;
  REQUIRE(0 == rados.get_rados_handle()->cluster_fsid(&fsid));
  const rgw_user owner {"direct-enrollment-owner"};
  const auto owner_object = rgwrados::buckets::get_owner_buckets_obj(
    *rados.svc.user, *rados.svc.zone, owner);
  std::vector<std::pair<direct::bucket_binding, RGWBucketInfo>> owned;
  std::array<unsigned, 2> qualified {};
  const auto cleanup = make_scope_guard([&] {
    injected = fault::none;
    for (const auto& [binding, bucket] : owned) {
      rgwrados::buckets::remove(&dpp, null_yield, *rados.get_rados_handle(),
        owner_object, bucket.bucket);
      const auto instance = rados.svc.bucket_sobj->instance_object(
        RGWSI_Bucket::get_bi_meta_key(bucket.bucket));
      rgw_delete_system_obj(&dpp, rados.svc.sysobj,
        instance.pool, instance.oid, nullptr, null_yield);
      const auto entrypoint = rados.svc.bucket_sobj->entrypoint_object(
        RGWSI_Bucket::get_entrypoint_meta_key(bucket.bucket));
      rgw_delete_system_obj(&dpp, rados.svc.sysobj,
        entrypoint.pool, entrypoint.oid, nullptr, null_yield);
      pool.set_namespace("salad-direct-catalog-v1");
      pool.remove("catalog/" + direct::scope_identity(binding));
      pool.set_namespace(binding.storage.ns);
      for (const auto token : {"first", "second", "conflict", "recreate", "pending", "resume"}) {
        pool.remove(std::string {"body/"} + token);
      }
    }
  });
  const auto qualify = [&](const optional_yield y) {
    for (const auto selected : {direct::catalog_backend::rados,
        direct::catalog_backend::foundationdb}) {
      if (direct::catalog_backend::foundationdb == selected) {
#ifdef WITH_RADOSGW_FDB
        if (!std::getenv("SALAD_INDEX_FDB_CLUSTER")) {
          continue;
        }
#endif
#ifndef WITH_RADOSGW_FDB
        continue;
#endif
      }
      for (const auto failure : {fault::none, fault::lost_instance_reply,
          fault::lost_entrypoint_reply, fault::entrypoint_failure}) {
        ++qualified[std::to_underlying(selected)];
        RGWBucketInfo bucket;
        rados.create_bucket_id(&bucket.bucket.bucket_id);
        bucket.bucket.marker = bucket.bucket.bucket_id;
        bucket.bucket.name = "salad-direct-" + bucket.bucket.bucket_id;
        bucket.owner = owner;
        bucket.zonegroup = site.get_zonegroup().id;
        bucket.creation_time = ceph::real_clock::now();
        bucket.flags = BUCKET_DATASYNC_DISABLED;
        bucket.has_instance_obj = true;
        bucket.layout.current_index.layout.type = rgw::BucketIndexType::Indexless;
        direct::bucket_binding binding {
          .bucket = {{}, bucket.bucket.name, bucket.bucket.bucket_id}, .cluster_fsid = fsid,
          .backend = selected,
          .metadata_pool = direct::catalog_backend::rados == selected ? pool.get_id() : -1,
          .storage = {1, pool.get_id(), {}}};
        binding.storage.ns = "salad-direct-v1/" + direct::scope_identity(binding);
        owned.emplace_back(binding, bucket);
        RGWAccessControlPolicy acl;
        acl.create_default(owner, "Direct owner");
        std::map<std::string, ceph::buffer::list> attrs;
        acl.encode(attrs[RGW_ATTR_ACL]);
        injected = failure;
        auto first = attachment::enroll_direct_bucket(dpp, rados, binding, bucket, attrs, y);
        CHECK((fault::none == failure) == bool(first));
        CHECK(fault::none == injected);
        if (!first) {
          CHECK(rgw::salad::operation::mutation_failure_kind::indeterminate == first.error().kind);
        }
        const auto before_retry = attachment::find_direct_bucket(dpp, rados, bucket.bucket, y);
        CHECK(bool(before_retry) ==
          (fault::lost_instance_reply != failure && fault::entrypoint_failure != failure));
        REQUIRE(attachment::enroll_direct_bucket(dpp, rados, binding, bucket, attrs, y));
        const auto observed = attachment::find_direct_bucket(dpp, rados,
          rgw_bucket {{}, bucket.bucket.name}, y);
        REQUIRE(observed);
        REQUIRE(observed->has_value());
        CHECK(binding == (**observed).binding);
        CHECK(bucket.owner == (**observed).native.bucket.owner);
        CHECK_FALSE((**observed).native.bucket.objv_tracker.read_version.tag.empty());
        auto control = (**observed).native;
        if (fault::none == failure) {
          const auto instance = rados.svc.bucket_sobj->instance_object(
            RGWSI_Bucket::get_bi_meta_key(bucket.bucket));
          const auto envelope = [&] {
            ceph::buffer::list bytes;
            auto object = rados.svc.sysobj->get_obj(instance);
            REQUIRE(0 <= object.rop().read(&dpp, &bytes, y));

            return bytes.to_str();
          };
          const auto original_envelope = envelope();
          auto stale_control = control;
          domain::bucket_attribute_change tagged;
          RGWObjTags tags {50};
          tags.add_tag("concurrent", "preserved");
          tags.encode(tagged.assigned[RGW_ATTR_TAGS]);
          REQUIRE(attachment::update_direct_bucket_attributes(dpp, rados, binding,
            control.bucket, control.bucket_attrs, tagged, y));

          // The stale version forces a native CAS failure and a fixed-instance refresh:
          domain::bucket_attribute_change policy;
          policy.assigned[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS].append('\0');
          const auto old_version = stale_control.bucket.objv_tracker.read_version;
          REQUIRE(attachment::update_direct_bucket_attributes(dpp, rados, binding,
            stale_control.bucket, stale_control.bucket_attrs, policy, y));
          CHECK(old_version.tag == stale_control.bucket.objv_tracker.read_version.tag);
          CHECK(2 + old_version.ver == stale_control.bucket.objv_tracker.read_version.ver);
          CHECK(stale_control.bucket_attrs.at(RGW_ATTR_TAGS).contents_equal(
            tagged.assigned.at(RGW_ATTR_TAGS)));
          CHECK(1 == stale_control.bucket_attrs.at(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS).length());
          CHECK(original_envelope == envelope());
          auto refreshed = attachment::find_direct_bucket(dpp, rados, bucket.bucket, y);
          REQUIRE(refreshed);
          REQUIRE(refreshed->has_value());
          CHECK(binding == (**refreshed).binding);
          CHECK((**refreshed).native.bucket_attrs.at(RGW_ATTR_TAGS).contents_equal(
            tagged.assigned.at(RGW_ATTR_TAGS)));
          CHECK((**refreshed).native.bucket_attrs.contains(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS));
          control = std::move((**refreshed).native);

          auto stale_policy = control;
          auto stale_acl = control;
          domain::bucket_attribute_change blocked_access;
          PublicAccessBlockConfiguration restrictions {.BlockPublicAcls = true, .BlockPublicPolicy = true};
          restrictions.encode(blocked_access.assigned[RGW_ATTR_PUBLIC_ACCESS]);
          REQUIRE(attachment::update_direct_bucket_attributes(dpp, rados, binding,
            control.bucket, control.bucket_attrs, blocked_access, y));
          const auto restricted_version = control.bucket.objv_tracker.read_version;

          // Both stale requests must recheck restrictions after their native CAS fails:
          domain::bucket_attribute_change public_policy;
          public_policy.assigned[RGW_ATTR_IAM_POLICY].append(
            R"({"Version":"2012-10-17","Statement":[)"
            R"({"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*"}]})");
          CHECK(-EACCES == attachment::update_direct_bucket_attributes(dpp, rados, binding,
            stale_policy.bucket, stale_policy.bucket_attrs, public_policy, y).error());
          auto public_acl = acl;
          ACLGrant grant;
          grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
          public_acl.get_acl().add_grant(grant);
          domain::bucket_attribute_change granted;
          public_acl.encode(granted.assigned[RGW_ATTR_ACL]);
          CHECK(-EACCES == attachment::update_direct_bucket_attributes(dpp, rados, binding,
            stale_acl.bucket, stale_acl.bucket_attrs, granted, y).error());
          refreshed = attachment::find_direct_bucket(dpp, rados, bucket.bucket, y);
          REQUIRE(refreshed);
          REQUIRE(refreshed->has_value());
          CHECK(restricted_version == (**refreshed).native.bucket.objv_tracker.read_version);
          CHECK_FALSE((**refreshed).native.bucket_attrs.contains(RGW_ATTR_IAM_POLICY));
          CHECK((**refreshed).native.bucket_attrs.at(RGW_ATTR_ACL).contents_equal(attrs.at(RGW_ATTR_ACL)));
          control = std::move((**refreshed).native);

          auto wrong_generation = binding;
          ++wrong_generation.storage.generation;
          const auto fenced = attachment::update_direct_bucket_attributes(dpp, rados,
            wrong_generation, control.bucket, control.bucket_attrs, tagged, y);
          REQUIRE_FALSE(fenced);
          CHECK(-ESTALE == fenced.error());
          domain::bucket_attribute_change unsupported;
          unsupported.assigned[RGW_ATTR_BUCKET_ENCRYPTION_POLICY].append("unsupported");
          CHECK(-EINVAL == attachment::update_direct_bucket_attributes(dpp, rados,
            binding, control.bucket, control.bucket_attrs, unsupported, y).error());
          RGWAccessControlPolicy other_owner;
          other_owner.create_default(rgw_user {"other-owner"}, "Other");
          domain::bucket_attribute_change foreign_acl;
          other_owner.encode(foreign_acl.assigned[RGW_ATTR_ACL]);
          CHECK(-EINVAL == attachment::update_direct_bucket_attributes(dpp, rados,
            binding, control.bucket, control.bucket_attrs, foreign_acl, y).error());
          refreshed = attachment::find_direct_bucket(dpp, rados, bucket.bucket, y);
          REQUIRE(refreshed);
          REQUIRE(refreshed->has_value());
          control = std::move((**refreshed).native);

          domain::bucket_attribute_change cleared;
          cleared.removed = {RGW_ATTR_TAGS, RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS, RGW_ATTR_PUBLIC_ACCESS};
          REQUIRE(attachment::update_direct_bucket_attributes(dpp, rados, binding,
            control.bucket, control.bucket_attrs, cleared, y));
          REQUIRE(attachment::update_direct_bucket_attributes(dpp, rados, binding,
            control.bucket, control.bucket_attrs, cleared, y));
          refreshed = attachment::find_direct_bucket(dpp, rados, bucket.bucket, y);
          REQUIRE(refreshed);
          REQUIRE(refreshed->has_value());
          CHECK(attrs == (**refreshed).native.bucket_attrs);
          CHECK(original_envelope == envelope());

          auto& cluster = *rados.get_rados_handle();
          const auto absent = attachment::read_direct_object(cluster, binding, "object", y);
          REQUIRE(absent);
          CHECK_FALSE(absent->current.has_value());
          CHECK(0 == absent->revision);
          attachment::direct_object_put request {.token = "first", .name = "object",
            .expected_revision = 0,
            .listing = {.category = rgw::salad::data::object_category::main,
              .size = 7, .accounted_size = 7, .etag = "etag"},
            .attrs = attrs, .bytes = "content"};
          request.attrs[RGW_ATTR_ETAG].append("etag\0", 5);
          const rgw::salad::payload::prepared_body unprepared {binding.storage.pool,
            binding.storage.ns, "body/first", request.bytes};
          const auto fabricated = attachment::put_direct_object(cluster, binding, request, y,
            rgw::salad::payload::creation_receipt {.body = unprepared.description(), .version = 19});
          REQUIRE_FALSE(fabricated);
          CHECK(-ENOENT == fabricated.error().cause.code);
          const auto first = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE(first);
          REQUIRE(0 == first->status);
          CHECK(1 == first->revision);
          const auto head = attachment::read_direct_object(cluster, binding, "object", y);
          REQUIRE(head);
          REQUIRE(head->current.has_value());
          CHECK(1 == head->revision);
          CHECK(request.attrs == head->current->attrs);
          const auto body = attachment::read_direct_body(cluster, binding, head->current->body, y);
          REQUIRE(body);
          CHECK("content" == *body);
          const auto replay = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE(replay);
          CHECK(replay->replayed);
          CHECK(1 == replay->revision);
          request.token = "second";
          request.expected_revision = 1;
          const auto replaced = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE(replaced);
          CHECK(0 == replaced->status);
          CHECK(2 == replaced->revision);
          request.token = "first";
          request.expected_revision = 0;
          const auto historical = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE(historical);
          CHECK(historical->replayed);
          CHECK(1 == historical->revision);
          request.token = "conflict";
          const auto conflict = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE(conflict);
          CHECK(-ECANCELED == conflict->status);
          CHECK(2 == attachment::read_direct_object(cluster, binding, "object", y)->revision);
          auto stale = binding;
          ++stale.storage.generation;
          CHECK(-ESTALE == attachment::read_direct_object(cluster, stale, "object", y).error());
          auto wrong_body = head->current->body;
          wrong_body.ns += "other";
          CHECK(-ESTALE == attachment::read_direct_body(cluster, binding, wrong_body, y).error());
          const auto removed = attachment::erase_direct_object(cluster, binding,
            "delete", "object", 2, y);
          REQUIRE(removed);
          CHECK(0 == removed->status);
          CHECK(3 == removed->revision);
          const auto tombstone = attachment::read_direct_object(cluster, binding, "object", y);
          REQUIRE(tombstone);
          CHECK_FALSE(tombstone->current.has_value());
          CHECK(3 == tombstone->revision);
          request.token = "recreate";
          request.expected_revision = tombstone->revision;
          const auto recreated = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE(recreated);
          CHECK(0 == recreated->status);
          CHECK(4 == recreated->revision);
          const auto delete_replay = attachment::erase_direct_object(cluster, binding,
            "delete", "object", 2, y);
          REQUIRE(delete_replay);
          CHECK(delete_replay->replayed);
          CHECK(3 == delete_replay->revision);
          CHECK(4 == attachment::read_direct_object(cluster, binding, "object", y)->revision);
          request.token = "pending";
          request.name = "pending";
          request.expected_revision = 0;
          const auto metadata = integration::encode_direct_object_attrs(request.attrs);
          REQUIRE(metadata);
          rgw::salad::payload::prepared_body pending_body {binding.storage.pool,
            binding.storage.ns, "body/pending", request.bytes};
          const rgw::salad::publication::prepared pending {binding.storage.generation,
            request.token, request.name, request.expected_revision,
            rgw::salad::publication::replacement {.listing = request.listing,
              .body = pending_body.description(), .metadata = *metadata}};
          if (direct::catalog_backend::rados == selected) {
            integration::rados_publication catalog {pool, direct::scope_identity(binding)};
            const auto admitted = catalog.prepare(pending, y);
            REQUIRE(admitted);
            REQUIRE(admitted->fresh);
          }
#ifdef WITH_RADOSGW_FDB
          if (direct::catalog_backend::foundationdb == selected) {
            integration::libfdb_publication catalog {integration::fdb_metadata_database(),
              direct::scope_identity(binding)};
            REQUIRE(integration::libfdb_async_detail::wait_task(catalog.prepare(pending), y).fresh);
          }
#endif
          const auto uncertain = attachment::put_direct_object(cluster, binding, request, y);
          REQUIRE_FALSE(uncertain);
          CHECK(-EINPROGRESS == uncertain.error().cause.code);
          CHECK(rgw::salad::operation::mutation_failure_kind::indeterminate ==
            uncertain.error().cause.kind);
          CHECK_FALSE(uncertain.error().completed.has_value());
          librados::IoCtx untouched;
          untouched.dup(pool);
          untouched.set_namespace(binding.storage.ns);
          uint64_t size = 0;
          time_t modified = 0;
          CHECK(-ENOENT == untouched.stat("body/pending", &size, &modified));
          if (direct::catalog_backend::rados == selected) {
            request.token = "resume";
            request.name = "resume";
            fail_publication = true;
            const auto failed = attachment::put_direct_object(cluster, binding, request, y);
            REQUIRE_FALSE(failed);
            CHECK_FALSE(fail_publication);
            CHECK(-EAGAIN == failed.error().cause.code);
            REQUIRE(failed.error().completed.has_value());
            auto invalid_completion = failed.error().completed;
            invalid_completion->version = 0;
            const auto rejected = attachment::put_direct_object(cluster, binding, request,
              y, invalid_completion);
            REQUIRE_FALSE(rejected);
            CHECK(-EINVAL == rejected.error().cause.code);
            const auto resumed = attachment::put_direct_object(cluster, binding, request,
              y, failed.error().completed);
            REQUIRE(resumed);
            CHECK(0 == resumed->status);
            CHECK(1 == resumed->revision);
            const auto resumed_head = attachment::read_direct_object(cluster, binding, "resume", y);
            REQUIRE(resumed_head);
            REQUIRE(resumed_head->current.has_value());
            CHECK("content" == *attachment::read_direct_body(cluster, binding,
              resumed_head->current->body, y));
          }
        }
        for (auto pass = 0; pass < 2; ++pass) {
          RGWBucketEntryPoint ordinary_entry;
          CHECK(-EIO == rados.svc.bucket_sobj->read_bucket_entrypoint_info(
            RGWSI_Bucket::get_entrypoint_meta_key(bucket.bucket), &ordinary_entry,
            nullptr, nullptr, nullptr, y, &dpp));
          RGWBucketInfo ordinary_instance;
          CHECK(-EIO == rados.svc.bucket_sobj->read_bucket_instance_info(
            RGWSI_Bucket::get_bi_meta_key(bucket.bucket), &ordinary_instance,
            nullptr, nullptr, y, &dpp));
        }
        rgw_rados_ref owner_ref;
        REQUIRE(0 == rados.get_raw_obj_ref(&dpp, owner_object, &owner_ref));
        const auto owner_version = [&] {
          librados::ObjectReadOperation read;
          uint64_t size = 0;
          struct timespec modified;
          read.stat2(&size, &modified, nullptr);
          const auto completed = integration::rados_io::operate(owner_ref.ioctx,
            owner_ref.obj.oid, std::move(read), y);
          REQUIRE(0 == completed.status);

          return completed.version;
        };
        const auto before_link = owner_version();
        REQUIRE(0 < before_link);
        CHECK(-EIO == rados.ctl.bucket->link_bucket(*rados.get_rados_handle(), bucket.owner,
          bucket.bucket, bucket.creation_time, y, &dpp, true));
        CHECK(-EIO == rados.ctl.bucket->unlink_bucket(*rados.get_rados_handle(), bucket.owner,
          bucket.bucket, y, &dpp, true));
        CHECK(before_link == owner_version());
        REQUIRE(attachment::find_direct_bucket(dpp, rados, bucket.bucket, y));
        auto changed = attrs;
        changed["user.rgw.unsupported"].append("feature");
        auto rejected = attachment::enroll_direct_bucket(dpp, rados, binding, bucket, changed, y);
        REQUIRE_FALSE(rejected);
        CHECK(-EINVAL == rejected.error().code);
        CHECK(rgw::salad::operation::mutation_failure_kind::not_committed == rejected.error().kind);
        if (fault::none == failure) {
          const auto nonempty = attachment::delete_direct_bucket(dpp, rados, binding, bucket, y);
          REQUIRE_FALSE(nonempty);
          CHECK(-ENOTEMPTY == nonempty.error().code);
          REQUIRE(attachment::erase_direct_object(*rados.get_rados_handle(), binding,
            "lifecycle-object", "object", 4, y));
          if (direct::catalog_backend::rados == selected) {
            REQUIRE(attachment::erase_direct_object(*rados.get_rados_handle(), binding,
              "lifecycle-resume", "resume", 1, y));
          }
        }
        REQUIRE(attachment::delete_direct_bucket(dpp, rados, binding, bucket, y));
        CHECK(-ENOENT == attachment::find_direct_bucket(dpp, rados, bucket.bucket, y).error());
        domain::bucket_attribute_change retired_change;
        retired_change.assigned[RGW_ATTR_ACL] = attrs.at(RGW_ATTR_ACL);
        CHECK(-ENOENT == attachment::update_direct_bucket_attributes(dpp, rados, binding,
          control.bucket, control.bucket_attrs, retired_change, y).error());
        if (fault::none == failure) {
          auto replacement = bucket;
          rados.create_bucket_id(&replacement.bucket.bucket_id);
          replacement.bucket.marker = replacement.bucket.bucket_id;
          auto replacement_binding = binding;
          replacement_binding.bucket.instance = replacement.bucket.bucket_id;
          replacement_binding.storage.ns = "salad-direct-v1/" + direct::scope_identity(replacement_binding);
          owned.emplace_back(replacement_binding, replacement);
          REQUIRE(attachment::enroll_direct_bucket(dpp, rados, replacement_binding, replacement, attrs, y));
          const auto before = attachment::find_direct_bucket(dpp, rados, replacement.bucket, y);
          REQUIRE(before);
          REQUIRE(before->has_value());

          CHECK(-ESTALE == attachment::update_direct_bucket_attributes(dpp, rados, binding,
            control.bucket, control.bucket_attrs, retired_change, y).error());
          const auto after = attachment::find_direct_bucket(dpp, rados, replacement.bucket, y);
          REQUIRE(after);
          REQUIRE(after->has_value());
          CHECK(replacement_binding == (**after).binding);
          CHECK((**before).native.bucket.objv_tracker.read_version ==
            (**after).native.bucket.objv_tracker.read_version);
          CHECK(attrs == (**after).native.bucket_attrs);
          REQUIRE(attachment::delete_direct_bucket(dpp, rados, replacement_binding, replacement, y));
        }
        const auto reopened = attachment::enroll_direct_bucket(dpp, rados, binding, bucket, attrs, y);
        REQUIRE_FALSE(reopened);
        CHECK(-ESHUTDOWN == reopened.error().code);
        CHECK(-ENOENT == attachment::find_direct_bucket(dpp, rados, bucket.bucket, y).error());
        CHECK(-ESHUTDOWN == attachment::read_direct_statistics(
          *rados.get_rados_handle(), binding, y).error());
      }
    }
  };
  qualify(null_yield);

  // Warming an ordinary decoded cache must not permit conversion of its instance:
  auto normal = owned.front().second;
  rados.create_bucket_id(&normal.bucket.bucket_id);
  normal.bucket.marker = normal.bucket.bucket_id;
  normal.bucket.name = "salad-ordinary-" + normal.bucket.bucket_id;
  auto collision = owned.front().first;
  collision.bucket = {{}, normal.bucket.name, normal.bucket.bucket_id};
  collision.storage.ns = "salad-direct-v1/" + direct::scope_identity(collision);
  owned.emplace_back(collision, normal);
  auto ordinary = normal;
  ordinary.flags = 0;
  ordinary.layout.current_index.layout.type = rgw::BucketIndexType::Normal;
  ceph::buffer::list native_info;
  encode(ordinary, native_info);
  const auto native_object = rados.svc.bucket_sobj->instance_object(
    RGWSI_Bucket::get_bi_meta_key(normal.bucket));
  RGWObjVersionTracker normal_version;
  normal_version.generate_new_write_ver(&context);
  REQUIRE(0 == rgw_put_system_obj(&dpp, rados.svc.sysobj, native_object.pool,
    native_object.oid, native_info, true, &normal_version,
    ordinary.creation_time, null_yield, nullptr));
  RGWBucketInfo cached;
  REQUIRE(0 == rados.svc.bucket_sobj->read_bucket_instance_info(
    RGWSI_Bucket::get_bi_meta_key(normal.bucket), &cached, nullptr, nullptr, null_yield, &dpp));
  auto rejected_conversion = attachment::enroll_direct_bucket(
    dpp, rados, collision, normal, {}, null_yield);
  REQUIRE_FALSE(rejected_conversion);
  CHECK(-EEXIST == rejected_conversion.error().code);
  CHECK(rgw::salad::operation::mutation_failure_kind::not_committed ==
    rejected_conversion.error().kind);
  REQUIRE(0 == rados.svc.bucket_sobj->read_bucket_instance_info(
    RGWSI_Bucket::get_bi_meta_key(normal.bucket), &cached, nullptr, nullptr, null_yield, &dpp));
  CHECK(0 == cached.flags);
  integration::rados_publication absent {pool, direct::scope_identity(collision)};
  const auto missing = absent.read("absent");
  REQUIRE_FALSE(missing);
  CHECK(-ENOENT == missing.error());

  // Shared native helpers must still link and unlink ordinary records:
  RGWBucketEntryPoint normal_entry;
  normal_entry.bucket = ordinary.bucket;
  normal_entry.owner = owner;
  normal_entry.creation_time = ordinary.creation_time;
  normal_entry.linked = true;
  ceph::buffer::list native_entry;
  encode(normal_entry, native_entry);
  const auto entry_object = rados.svc.bucket_sobj->entrypoint_object(
    RGWSI_Bucket::get_entrypoint_meta_key(ordinary.bucket));
  RGWObjVersionTracker entry_version;
  entry_version.generate_new_write_ver(&context);
  REQUIRE(0 == rgw_put_system_obj(&dpp, rados.svc.sysobj, entry_object.pool,
    entry_object.oid, native_entry, true, &entry_version,
    ordinary.creation_time, null_yield, nullptr));
  const auto declined = attachment::find_direct_bucket(dpp, rados, ordinary.bucket, null_yield);
  REQUIRE(declined);
  CHECK_FALSE(declined->has_value());
  REQUIRE(0 == rados.ctl.bucket->link_bucket(*rados.get_rados_handle(), owner,
    ordinary.bucket, ordinary.creation_time, null_yield, &dpp, true));
  REQUIRE(0 == rados.ctl.bucket->unlink_bucket(*rados.get_rados_handle(), owner,
    ordinary.bucket, null_yield, &dpp, true));
  REQUIRE(0 == rados.svc.bucket_sobj->read_bucket_entrypoint_info(
    RGWSI_Bucket::get_entrypoint_meta_key(ordinary.bucket), &normal_entry,
    nullptr, nullptr, nullptr, null_yield, &dpp));
  CHECK_FALSE(normal_entry.linked);

  boost::asio::io_context async;
  std::exception_ptr failure;
  boost::asio::spawn(async,
    [&](boost::asio::yield_context yield) { qualify(optional_yield {yield}); },
    [&](std::exception_ptr error) { failure = error; });
  async.run();
  if (failure) {
    std::rethrow_exception(failure);
  }
  CHECK(8 == qualified[0]);
#ifdef WITH_RADOSGW_FDB
  if (std::getenv("SALAD_INDEX_FDB_CLUSTER")) {
    CHECK(8 == qualified[1]);
  }
#endif

  // A published instance proves that G already existed; a retry cannot recreate it:
  const auto& [lost_binding, lost_bucket] = owned.front();
  librados::IoCtx lost;
  lost.dup(pool);
  lost.set_namespace("salad-direct-catalog-v1");
  const auto catalog_object = "catalog/" + direct::scope_identity(lost_binding);
  REQUIRE(0 == lost.remove(catalog_object));
  RGWAccessControlPolicy acl;
  acl.create_default(owner, "Direct owner");
  std::map<std::string, ceph::buffer::list> attrs;
  acl.encode(attrs[RGW_ATTR_ACL]);
  const auto missing_catalog = attachment::enroll_direct_bucket(
    dpp, rados, lost_binding, lost_bucket, attrs, null_yield);
  REQUIRE_FALSE(missing_catalog);
  CHECK(-ENOENT == missing_catalog.error().code);
  uint64_t size = 0;
  time_t modified = 0;
  CHECK(-ENOENT == lost.stat(catalog_object, &size, &modified));
#ifdef WITH_RADOSGW_FDB
  if (const auto fdb_config = std::getenv("SALAD_INDEX_FDB_CLUSTER")) {
    auto held = integration::fdb_metadata_database();
    REQUIRE(held);
    integration::shutdown_fdb_metadata_runtime();
    CHECK_FALSE(integration::fdb_metadata_database());
    const auto read_version = [](ceph::libfdb::transaction_handle txn)
      -> stdexec::task<std::int64_t> {
      co_return co_await ceph::libfdb::experimental::read_version(std::move(txn));
    };
    const auto active = integration::libfdb_async_detail::transact<
      ceph::libfdb::commit_after_op::no_commit>(held, {}, null_yield, read_version);
    CHECK(0 < active.value);
    CHECK_THROWS_AS(integration::initialize_fdb_metadata_runtime(fdb_config), std::logic_error);
    const auto bound = std::ranges::find_if(owned, [](const auto& item) {
      return direct::catalog_backend::foundationdb == item.first.backend;
    });
    REQUIRE(owned.end() != bound);
    CHECK(-EAGAIN == attachment::read_direct_object(*rados.get_rados_handle(),
      bound->first, "object", null_yield).error());
  }
#endif
}

int main(int argc, char** argv)
{
  boost::intrusive_ptr<CephContext> context;
  if (const auto config = std::getenv("SALAD_INDEX_RADOS_CONF")) {
    std::vector<const char*> arguments {"-c", config, "--no-mon-config"};
    std::map<std::string, std::string> defaults {{"rgw_thread_pool_size", "2"}};
#ifdef WITH_RADOSGW_FDB
    if (const auto fdb_config = std::getenv("SALAD_INDEX_FDB_CLUSTER")) {
      defaults.insert({{"rgw_salad_catalog_store", "foundationdb"},
        {"rgw_salad_fdb_cluster_file", fdb_config}, {"rgw_salad_metadata_journal", "false"},
        {"rgw_salad_fdb_metadata_projection", "false"},
        {"rgw_salad_fdb_metadata_authoritative_head", "false"}});
    }
#endif
    context = rgw_global_init(&defaults, arguments,
      CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY, 0);
    common_init_finish(context.get());
  }
  const auto result = Catch::Session().run(argc, argv);
#ifdef WITH_RADOSGW_FDB
  integration::shutdown_fdb_metadata_runtime();
  ceph::libfdb::shutdown_libfdb();
#endif
  return result;
}
