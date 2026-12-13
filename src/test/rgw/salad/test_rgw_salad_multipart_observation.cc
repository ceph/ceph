#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <utility>

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "cls/rgw/cls_rgw_client.h"
// Exercise the private observation primitive without a production API solely for tests.
#include "driver/rados/rgw_multipart_observation.cc"
#include "driver/rados/rgw_rados.h"
#include "rgw_acl.h"
#include "services/svc_tier_rados.h"

namespace multipart = rgw::multipart;
using bytes = ceph::buffer::list;
using namespace std::chrono_literals;

namespace {

struct native_effect final {
    bytes body;
    std::map<std::string, bytes> attrs;
    std::map<std::string, std::string> parts {{"part.1", "retained part"}};
    ceph::real_time mtime {99ns};
    std::uint64_t epoch = 17;
    obj_version version;
    bool exists = true;
    std::string source_namespace;
    std::string source_pool = "metadata-pool";
    std::string object_oid = "native-metadata";
    std::string locator;
    std::string cluster = "native-cluster";
    std::int64_t pool_id = 9;
    unsigned mappings = 0;
    unsigned head_resolutions = 0;
    int write_status = 0;
    bool commit_on_error = false;
    bool conflict_once = false;
    bool delete_on_write = false;
    bool corrupt_verification = false;
    unsigned reads = 0;
    unsigned writes = 0;
    unsigned prepares = 0;
    unsigned publications = 0;
    unsigned cancellations = 0;
    int prepare_status = 0;
    int publication_status = 0;
    int cancellation_status = 0;
    bool superseded = false;
    bool pending = false;
    std::function<void(multipart::multipart_publication::present&)> alter_publication;
    bool existence_guard = false;
    std::uint64_t expected_epoch = 0;
    bool version_increment = false;
    bool omit_version_increment = false;
    bool fence_expected = false;
    int version_read_status = 0;
    unsigned absence_confirmations = 0;
    bool full_body_write = false;
    unsigned full_body_writes = 0;
    bytes proposed;
    std::optional<ceph::real_time> restored_mtime;
    std::stop_source *cancellation = nullptr;
    unsigned cancel_on_read = 0;
    bool cancel_on_prepare = false;
    bool expect_source_binding = false;
    bool cancel_on_write = false;
};

native_effect effect;

void encode_version_four(const multipart_upload_info& information, bytes& body)
{
    ENCODE_START(4, 1, body);
    encode(information.dest_placement, body);
    encode(information.obj_retention_exist, body);
    encode(information.obj_legal_hold_exist, body);
    encode(information.obj_retention, body);
    encode(information.obj_legal_hold, body);
    encode(static_cast<std::uint16_t>(information.cksum_type), body);
    encode(information.cksum_flags, body);
    ENCODE_FINISH(body);
}

struct fixture final {
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    RGWBucketInfo bucket;
    RGWMPObj upload {"key.with.dots", std::string {"2~upload"}};
    rgw_bucket_dir_entry index;
    multipart_upload_info information;

public:
    fixture()
    {
        rados.set_context(&context);
        bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
        effect = {};
        effect.version.tag = "native-version";
        effect.version.ver = 7;
        effect.attrs["user.rgw.retained"].append("retained attribute");
        RGWAccessControlPolicy policy;
        policy.create_default(rgw_account_id {"RGW12345678901234567"}, "Stored Account");
        ::encode(policy, effect.attrs[RGW_ATTR_ACL]);
        index.key.name = "_multipart_key.with.dots.2~upload.meta";
        index.exists = true;
        index.ver.pool = 9;
        index.ver.epoch = 12;
        index.meta.mtime = ceph::real_time {13ns};
        index.meta.owner = "owner is not the actor";
        information.dest_placement.name = "placement";
        information.dest_placement.storage_class = "COLD";
        information.obj_retention_exist = true;
        information.obj_retention = RGWObjectRetention {
            "COMPLIANCE", ceph::real_time {ceph::real_clock::duration::max()}
        };
        information.obj_legal_hold_exist = true;
        information.obj_legal_hold = RGWObjectLegalHold {"ON"};
        information.cksum_type = rgw::cksum::Type::crc32c;
        information.cksum_flags = rgw::cksum::Cksum::FLAG_COMPOSITE;
        encode_version_four(information, effect.body);
    }

    auto freeze(const bool indexed = true, const unsigned attempts = 3,
                const std::stop_token cancellation_token = {})
        -> std::expected<multipart::multipart_upload_observation::present, int>
    {
        if (cancellation_token.stop_requested()) { return std::unexpected {-ECANCELED}; }
        if (0 == attempts) { return std::unexpected {-EAGAIN}; }
        std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> observed;
        if (indexed) {
            observed = std::cref(index);
        }
        auto reference = multipart::resolve_multipart_source(dpp, rados, bucket, upload, observed);
        if (!reference) { return std::unexpected {reference.error()}; }
        const bool bound = observed && 0 <= index.ver.pool && index.multipart_source_namespace.has_value();
        return multipart::observe_multipart_metadata(
            dpp, rados, *reference, observed, bound, attempts, null_yield, cancellation_token).and_then(
            [](auto&& result) -> std::expected<multipart::multipart_upload_observation::present, int> {
                if (auto *present = std::get_if<
                      multipart::multipart_upload_observation::present>(&result.source)) {
                    return std::move(*present);
                }
                return std::unexpected {-ERR_NO_SUCH_UPLOAD};
            });
    }

    auto publish(const unsigned attempts = 3, const std::stop_token cancellation_token = {})
    {
        return multipart::publish_multipart_observation(
            dpp, rados, bucket, upload, std::cref(index), attempts, null_yield, cancellation_token);
    }

    auto inventory_source() -> multipart::metadata_inventory_scope
    {
        const auto metadata = multipart::multipart_metadata_object(bucket, upload);
        get_obj_bucket_and_oid_loc(metadata, effect.object_oid, effect.locator);
        return {
            .cluster = effect.cluster,
            .pool = rgw_pool {effect.source_pool, effect.source_namespace},
            .pool_id = effect.pool_id,
            .bucket_key = bucket.bucket.get_key(),
            .prefix = effect.object_oid.substr(0, effect.object_oid.size() - upload.get_meta().size())
        };
    }

    auto publish(const multipart::metadata_inventory_scope& source, const bool indexed = true)
    {
        effect.expect_source_binding = !indexed ||
            (0 <= index.ver.pool && index.multipart_source_namespace.has_value());
        return multipart::publish_multipart_observation(
            source, dpp, rados, bucket, upload,
            indexed ? std::optional {std::cref(index)} : std::nullopt, 3, null_yield);
    }

    void prepare_candidate()
    {
        information.creation = multipart::creation_record {
            .initiated = index.meta.mtime, .observed = index.meta.mtime,
            .actor = multipart::initiator {"actual caller", "Caller"}
        };
        index.multipart = multipart::listing_descriptor {
            .creation = *information.creation,
            .storage_class = information.dest_placement.get_storage_class(),
            .checksum_type = information.cksum_type,
            .checksum_flags = information.cksum_flags
        };
        index.meta.owner = "RGW12345678901234567";
        effect.body.clear();
        encode(information, effect.body);
    }

    auto resolve(const unsigned attempts = 3)
    {
        return multipart::resolve_multipart_candidate(
            dpp, rados, bucket, std::move(index), attempts, null_yield);
    }
};

auto observation_error(const std::expected<multipart::multipart_upload_observation::present, int>& result) -> int
{
    REQUIRE_FALSE(result.has_value());
    return result.error();
}

} // anonymous namespace

// Replace the native submission boundary; the production freeze algorithm runs.
extern "C" bool SALAD_OBSERVATION_RAW(
    RGWRados *, const rgw_placement_rule&, const rgw_obj& metadata,
    rgw_raw_obj *raw)
{
    ++effect.mappings;
    CHECK("key.with.dots.2~upload.meta" == metadata.key.name);
    CHECK(RGW_OBJ_NS_MULTIPART == metadata.key.ns);
    CHECK("key.with.dots" == metadata.index_hash_source);
    raw->oid = "native-metadata";
    raw->pool = rgw_pool {"metadata-pool", effect.source_namespace};
    return true;
}

extern "C" int SALAD_OBSERVATION_HEAD(
    RGWRados *, const DoutPrefixProvider *, rgw_raw_obj raw, rgw_rados_ref *reference)
{
    ++effect.head_resolutions;
    CHECK(effect.object_oid == raw.oid);
    CHECK(effect.locator == raw.loc);
    CHECK(effect.source_pool == raw.pool.name);
    reference->obj = std::move(raw);
    return 0;
}

extern "C" std::int64_t SALAD_OBSERVATION_POOL(::librados::IoCtx *) { return effect.pool_id; }

extern "C" int SALAD_OBSERVATION_FSID(::librados::Rados *, std::string *cluster)
{
    *cluster = effect.cluster;
    return 0;
}

extern "C" int SALAD_OBSERVATION_PREPARE(
    RGWRados::Bucket::UpdateIndex *, const DoutPrefixProvider *, const RGWModifyOp operation,
    const std::string *tag, optional_yield,
    const std::optional<multipart::listing_descriptor>& descriptor, const int64_t source_pool,
    const std::string& source_namespace)
{
    CHECK(CLS_RGW_OP_OBSERVE == operation);
    CHECK(nullptr == tag);
    CHECK_FALSE(descriptor.has_value());
    CHECK((effect.expect_source_binding ? effect.pool_id : -1) == source_pool);
    CHECK((effect.expect_source_binding ? effect.source_namespace : std::string {}) == source_namespace);
    CHECK(0 == effect.reads);
    ++effect.prepares;
    if (effect.cancel_on_prepare) {
        effect.cancellation->request_stop();
    }
    return effect.prepare_status;
}

extern "C" auto SALAD_OBSERVATION_COMPLETE(
    RGWRados::Bucket::UpdateIndex *, const DoutPrefixProvider *,
    const multipart::multipart_upload_observation& source, optional_yield)
    -> std::expected<multipart::multipart_publication, int>
{
    REQUIRE(1 == effect.prepares);
    REQUIRE(0 < effect.reads);
    if (const auto *absent = std::get_if<multipart::multipart_upload_observation::absent>(&source.source)) {
        CHECK(9 == absent->pool);
        CHECK(effect.source_namespace == absent->source_namespace);
        ++effect.publications;
        if (effect.publication_status < 0) {
            return std::unexpected {effect.publication_status};
        }
        return multipart::multipart_publication {
            .outcome = multipart::multipart_publication::absent {.pending = effect.pending}
        };
    }
    const auto& observation = std::get<multipart::multipart_upload_observation::present>(source.source);
    REQUIRE(observation.upload.information.creation.has_value());
    CHECK(effect.fence_expected == observation.version_fenced);
    CHECK(effect.epoch == observation.epoch);
    CHECK(9 == observation.pool);
    CHECK(effect.source_namespace == observation.source_namespace);
    CHECK(effect.body.length() == observation.size);
    CHECK("COLD" == observation.upload.information.dest_placement.get_storage_class());
    CHECK(effect.mtime == observation.upload.mtime);
    CHECK("retained attribute" == observation.upload.attrs.at("user.rgw.retained").to_str());
    ++effect.publications;
    if (0 > effect.publication_status) {
        return std::unexpected {effect.publication_status};
    }
    rgw_cls_multipart_complete_ret reply;
    reply.ver.pool = observation.pool;
    reply.ver.epoch = observation.epoch + (effect.superseded ? 1 : 0);
    reply.published = !effect.superseded;
    reply.exists = true;
    reply.pending = effect.pending;
    rgw_obj_key metadata {"key.with.dots.2~upload.meta"};
    metadata.ns = RGW_OBJ_NS_MULTIPART;
    auto entry = observation.index_entry(metadata);
    if (!entry) {
        return std::unexpected {entry.error()};
    }
    const auto observed_version = entry->ver;
    multipart::multipart_publication::present result {.completion = reply, .entry = std::move(*entry)};
    if (effect.alter_publication) {
        effect.alter_publication(result);
    }
    bytes output;
    ::encode(result.completion, output);
    const auto decoded = cls_rgw_decode_multipart_reply(0, output, observed_version);
    if (!decoded) {
        return std::unexpected {decoded.error()};
    }
    return multipart::multipart_publication {.outcome = std::move(result)};
}

extern "C" int SALAD_OBSERVATION_CANCEL(
    RGWRados::Bucket::UpdateIndex *, const DoutPrefixProvider *,
    std::list<rgw_obj_index_key> *removed, optional_yield, const bool log_op)
{
    CHECK(1 == effect.prepares);
    CHECK(nullptr == removed);
    CHECK_FALSE(log_op);
    ++effect.cancellations;
    return effect.cancellation_status;
}

extern "C" int SALAD_OBSERVATION_STAT(
    RGWRados *, const DoutPrefixProvider *dpp, rgw_rados_ref& reference,
    std::uint64_t *size, ceph::real_time *mtime, std::uint64_t *epoch,
    std::map<std::string, bytes> *attrs, bytes *body,
    RGWObjVersionTracker *version, optional_yield)
{
    CHECK(effect.object_oid == reference.obj.oid);
    CHECK(effect.source_namespace == reference.obj.pool.ns);
    ++effect.reads;
    if (!version) { ++effect.absence_confirmations; }
    if (version && effect.version_read_status) { return effect.version_read_status; }
    if (effect.cancel_on_read == effect.reads) {
        effect.cancellation->request_stop();
    }
    if (!effect.exists) {
        return -ENOENT;
    }
    if (size) { *size = effect.body.length(); }
    if (mtime) { *mtime = effect.mtime; }
    if (epoch) { *epoch = effect.epoch; }
    if (attrs) { *attrs = effect.attrs; }
    if (body) {
        body->substr_of(effect.body, 0, std::min<std::uint64_t>(
            effect.body.length(), dpp->get_cct()->_conf->rgw_max_chunk_size));
    }
    if (version) { version->read_version = effect.version; }
    if (body && effect.corrupt_verification && effect.writes) {
        body->append("unexpected rewrite");
        *size = body->length();
    }
    return 0;
}

extern "C" void SALAD_OBSERVATION_EXISTS(::librados::ObjectOperation *)
{
    CHECK_FALSE(effect.existence_guard);
    effect.existence_guard = true;
}

extern "C" void SALAD_OBSERVATION_EPOCH(::librados::ObjectOperation *, const std::uint64_t epoch)
{
    effect.expected_epoch = epoch;
}

extern "C" void SALAD_OBSERVATION_BODY(::librados::ObjectWriteOperation *, const bytes& body)
{
    effect.proposed = body;
    effect.full_body_write = true;
    ++effect.full_body_writes;
}

extern "C" void SALAD_OBSERVATION_MTIME(::librados::ObjectWriteOperation *, timespec *mtime)
{
    effect.restored_mtime = ceph::real_clock::from_timespec(*mtime);
}

extern "C" void SALAD_OBSERVATION_VERSION(::librados::ObjectWriteOperation&)
{
    CHECK_FALSE(effect.version_increment);
    effect.version_increment = true;
}

extern "C" int SALAD_OBSERVATION_OPERATE(
    const DoutPrefixProvider *, ::librados::IoCtx&, const std::string& object,
    ::librados::ObjectWriteOperation&& operation, optional_yield, int,
    const jspan_context *, std::uint64_t *)
{
    CHECK(effect.object_oid == object);
    CHECK(0 == operation.size()); // No unobserved create/remove/OMAP/attribute operations.
    REQUIRE(effect.existence_guard);
    REQUIRE(effect.version_increment);
    const auto full_body_write = std::exchange(effect.full_body_write, false);
    REQUIRE(effect.restored_mtime.has_value());
    CHECK(*effect.restored_mtime == effect.mtime);
    ++effect.writes;
    if (effect.cancel_on_write) {
        effect.cancellation->request_stop();
    }
    effect.existence_guard = false;
    effect.version_increment = false;
    if (effect.delete_on_write) {
        effect.exists = false;
    }
    if (!effect.exists) {
        return -ENOENT;
    }
    if (effect.conflict_once) {
        effect.conflict_once = false;
        ++effect.epoch;
        effect.mtime = ceph::real_time {500ns};
        effect.parts["part.2"] = "concurrent part";
    }
    if (effect.expected_epoch < effect.epoch) {
        return -ERANGE;
    }
    if (effect.expected_epoch > effect.epoch) {
        return -EOVERFLOW;
    }
    if (0 == effect.write_status || effect.commit_on_error) {
        if (full_body_write) {
            effect.body = effect.proposed;
        }
        ++effect.epoch;
        if (!effect.omit_version_increment) {
            ++effect.version.ver;
            if (effect.version.tag.empty()) {
                effect.version.tag = "initialized-version";
            }
        }
    }
    return effect.write_status;
}

TEST_CASE("Older multipart bodies freeze the reported index observation without inventing an actor",
          "[rgw][multipart][observation]")
{
    fixture state;
    effect.body.append("\0\xFFopaque", 8);
    const auto result = state.freeze();
    REQUIRE(result.has_value());
    REQUIRE(result->upload.information.creation.has_value());
    const auto& creation = *result->upload.information.creation;
    CHECK(multipart::creation_origin::index_observation == creation.origin);
    CHECK(state.index.meta.mtime == creation.initiated);
    CHECK_FALSE(creation.actor.has_value());
    CHECK(ceph::real_clock::zero() < creation.observed);
    CHECK("COLD" == result->upload.information.dest_placement.get_storage_class());
    CHECK(state.information.cksum_type == result->upload.information.cksum_type);
    CHECK(state.information.cksum_flags == result->upload.information.cksum_flags);
    CHECK(result->upload.information.obj_retention_exist);
    CHECK("COMPLIANCE" == result->upload.information.obj_retention.get_mode());
    CHECK(state.information.obj_retention.get_retain_until_date() ==
          result->upload.information.obj_retention.get_retain_until_date());
    CHECK(result->upload.information.obj_legal_hold_exist);
    CHECK("ON" == result->upload.information.obj_legal_hold.get_status());
    CHECK(effect.body.to_str().ends_with(std::string {"\0\xFFopaque", 8}));
    CHECK("retained attribute" == effect.attrs.at("user.rgw.retained").to_str());
    CHECK("retained part" == effect.parts.at("part.1"));
    CHECK(ceph::real_time {99ns} == result->upload.mtime);
    CHECK(18 == result->epoch);
    CHECK(effect.body.length() == result->size);
    CHECK(8 == result->upload.version.read_version.ver);
    CHECK(1 == effect.writes);
    CHECK(2 == effect.reads);
}

TEST_CASE("Frozen multipart facts are retained across later observations",
          "[rgw][multipart][observation]")
{
    fixture state;
    const auto first = state.freeze();
    REQUIRE(first.has_value());
    state.index.meta.mtime = ceph::real_time {1ns};
    effect.mtime = ceph::real_time {900ns};
    const auto again = state.freeze();
    REQUIRE(again.has_value());
    CHECK((first->upload.information.creation == again->upload.information.creation));
    CHECK(1 == effect.writes);
    CHECK(3 == effect.reads);
}

TEST_CASE("Multipart metadata observations retry a part race within the caller budget",
          "[rgw][multipart][observation][race]")
{
    fixture state;
    effect.conflict_once = true;
    const auto result = state.freeze(false);
    REQUIRE(result.has_value());
    REQUIRE(result->upload.information.creation.has_value());
    CHECK(multipart::creation_origin::metadata_observation == result->upload.information.creation->origin);
    CHECK(ceph::real_time {500ns} == result->upload.information.creation->initiated);
    CHECK("concurrent part" == effect.parts.at("part.2"));
    CHECK(2 == effect.writes);
    CHECK(3 == effect.reads);
}

TEST_CASE("Existing initiation facts need no metadata rewrite",
          "[rgw][multipart][observation]")
{
    fixture state;
    state.information.creation = multipart::creation_record {
        .initiated = ceph::real_time {ceph::real_clock::duration::max()},
        .observed = ceph::real_time {ceph::real_clock::duration::max()},
        .origin = multipart::creation_origin::initiation,
        .actor = multipart::initiator {"caller", "Actual Caller"}
    };
    effect.body.clear();
    ::encode(state.information, effect.body);
    const auto result = state.freeze();
    REQUIRE(result.has_value());
    CHECK((state.information.creation == result->upload.information.creation));
    CHECK(17 == result->epoch);
    CHECK(1 == effect.reads);
    CHECK(0 == effect.writes);
}

TEST_CASE("Multipart observation exhaustion and retirement never recreate metadata",
          "[rgw][multipart][observation][failure]")
{
    fixture state;
    SECTION("No work budget performs no I/O") {
        CHECK(-EAGAIN == observation_error(state.freeze(true, 0)));
        CHECK(0 == effect.reads);
        CHECK(0 == effect.writes);
    }
    SECTION("A conflicting write exhausts a single attempt") {
        effect.conflict_once = true;
        CHECK(-EAGAIN == observation_error(state.freeze(false, 1)));
        CHECK(1 == effect.writes);
    }
    SECTION("A concurrent retirement is final for this observer") {
        effect.delete_on_write = true;
        CHECK(-ERR_NO_SUCH_UPLOAD == observation_error(state.freeze()));
        CHECK_FALSE(effect.exists);
        CHECK(1 == effect.writes);
    }
    SECTION("A mismatched primary observation is stale") {
        state.index.key.name = "other";
        CHECK(-ESTALE == observation_error(state.freeze()));
        CHECK(0 == effect.reads);
    }
    SECTION("A missing body cannot be silently backfilled") {
        effect.body.clear();
        CHECK(-EIO == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
    SECTION("A missing actual version cannot authorize a write") {
        effect.epoch = 0;
        CHECK(-EIO == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
    SECTION("A primary from a different pool cannot authorize a write") {
        state.index.ver.pool = 10;
        CHECK(-ESTALE == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
    SECTION("A primary newer than the body cannot authorize a write") {
        state.index.ver.epoch = 18;
        CHECK(-ESTALE == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
    SECTION("An extension cannot exceed the native read bound") {
        const auto maximum = state.context._conf->rgw_max_chunk_size;
        const std::string tail(maximum - effect.body.length(), 'x');
        effect.body.append(tail);
        CHECK(-E2BIG == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
    SECTION("A partial native read cannot authorize a truncated rewrite") {
        const std::string tail(state.context._conf->rgw_max_chunk_size, 'x');
        effect.body.append(tail);
        CHECK(-E2BIG == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
}

TEST_CASE("Multipart observation uncertainty is verified before returning stored facts",
          "[rgw][multipart][observation][failure]")
{
    fixture state;
    SECTION("An uncertain successful mutation is read on the next call") {
        effect.write_status = -ETIMEDOUT;
        effect.commit_on_error = true;
        CHECK(-ETIMEDOUT == observation_error(state.freeze()));
        CHECK(1 == effect.reads);
        CHECK(1 == effect.writes);
        effect.write_status = 0;
        state.index.meta.mtime = ceph::real_time {1000ns};
        const auto recovered = state.freeze();
        REQUIRE(recovered.has_value());
        CHECK(ceph::real_time {13ns} == recovered->upload.information.creation->initiated);
        CHECK(1 == effect.writes);
    }
    SECTION("A verification mismatch prevents publication") {
        effect.corrupt_verification = true;
        CHECK(-EIO == observation_error(state.freeze()));
        CHECK(1 == effect.writes);
    }
    SECTION("A compatible future body can be read but must not be rewritten") {
        effect.body.clear();
        ::encode(state.information, effect.body);
        const char future_version = 6;
        effect.body.begin().copy_in(1, &future_version);
        CHECK(-EOPNOTSUPP == observation_error(state.freeze()));
        CHECK(0 == effect.writes);
    }
}

TEST_CASE("Multipart native projection preserves the stored account and immutable facts",
          "[rgw][multipart][publication][projection]")
{
    fixture state;
    effect.attrs[RGW_ATTR_ETAG].append("metadata etag");
    effect.attrs[RGW_ATTR_CONTENT_TYPE].append("metadata type");
    SECTION("An historical actor remains absent") {}
    SECTION("An actual initiator remains different from the account owner") {
        state.information.creation = multipart::creation_record {
            .initiated = ceph::real_time {ceph::real_clock::duration::max()},
            .observed = ceph::real_time {ceph::real_clock::duration::max()},
            .actor = multipart::initiator {"actual caller", "Caller"}
        };
        effect.body.clear();
        ::encode(state.information, effect.body);
    }
    const auto observed = state.freeze();
    REQUIRE(observed.has_value());
    const auto reads = effect.reads;
    const auto writes = effect.writes;
    const auto metadata = multipart::multipart_metadata_object(state.bucket, state.upload);
    const auto projected = observed->index_entry(metadata.key);
    REQUIRE(projected.has_value());
    CHECK(state.index.key.name == projected->key.name);
    CHECK(projected->exists);
    CHECK(projected->pending_map.empty());
    CHECK(observed->pool == projected->ver.pool);
    CHECK(observed->epoch == projected->ver.epoch);
    CHECK("RGW12345678901234567" == projected->meta.owner);
    CHECK("Stored Account" == projected->meta.owner_display_name);
    CHECK(effect.body.length() == projected->meta.size);
    CHECK(0 == projected->meta.accounted_size);
    CHECK(RGWObjCategory::MultiMeta == projected->meta.category);
    CHECK(effect.mtime == projected->meta.mtime);
    CHECK("COLD" == projected->meta.storage_class);
    CHECK("metadata etag" == projected->meta.etag);
    CHECK("metadata type" == projected->meta.content_type);
    REQUIRE(projected->multipart.has_value());
    CHECK((observed->upload.information.creation == projected->multipart->creation));
    CHECK(state.information.cksum_type == projected->multipart->checksum_type);
    CHECK(state.information.cksum_flags == projected->multipart->checksum_flags);
    CHECK(reads == effect.reads);
    CHECK(writes == effect.writes);
}

TEST_CASE("Multipart native projection cannot invent ownership or publish incomplete evidence",
          "[rgw][multipart][publication][projection][failure]")
{
    fixture state;
    auto observed = state.freeze();
    REQUIRE(observed.has_value());
    auto metadata = multipart::multipart_metadata_object(state.bucket, state.upload).key;
    int expected = -EINVAL;
    SECTION("No creation facts") { observed->upload.information.creation.reset(); }
    SECTION("No actual pool") { observed->pool = -1; }
    SECTION("No actual epoch") { observed->epoch = 0; }
    SECTION("No coherent body size") { observed->size = 0; }
    SECTION("Ordinary object") { metadata.ns.clear(); }
    SECTION("Part object") { metadata.name = "key.with.dots.2~upload.1"; }
    SECTION("An instance is outside the metadata identity") { metadata.instance = "version"; }
    SECTION("Missing ACL") { observed->upload.attrs.erase(RGW_ATTR_ACL); expected = -EIO; }
    SECTION("Malformed ACL") {
        observed->upload.attrs[RGW_ATTR_ACL].clear();
        observed->upload.attrs[RGW_ATTR_ACL].append("corrupt");
        expected = -EIO;
    }
    SECTION("Empty stored owner") {
        RGWAccessControlPolicy policy;
        observed->upload.attrs[RGW_ATTR_ACL].clear();
        ::encode(policy, observed->upload.attrs[RGW_ATTR_ACL]);
        expected = -EIO;
    }
    const auto projected = observed->index_entry(metadata);
    REQUIRE_FALSE(projected.has_value());
    CHECK(expected == projected.error());
}

TEST_CASE("Multipart publication prepares before observing and returns only settled outcomes",
          "[rgw][multipart][publication]")
{
    fixture state;
    SECTION("Publication is acknowledged") {}
    SECTION("Other mutations remain pending") { effect.pending = true; }
    SECTION("A newer version supersedes the observer") { effect.superseded = true; }
    const auto result = state.publish();
    if (effect.pending || effect.superseded) {
        REQUIRE_FALSE(result.has_value());
        CHECK((effect.superseded ? -ESTALE : -EAGAIN) == result.error());
    } else {
        REQUIRE(result.has_value());
        REQUIRE(result->has_value());
        CHECK(state.index.key == (*result)->key);
        CHECK("Stored Account" == (*result)->meta.owner_display_name);
        REQUIRE((*result)->multipart.has_value());
        CHECK("COLD" == (*result)->multipart->storage_class);
    }
    CHECK(1 == effect.prepares);
    CHECK(1 == effect.publications);
    CHECK(0 == effect.cancellations);
}

TEST_CASE("Frozen multipart publication advances the native class version without rewriting facts",
          "[rgw][multipart][publication][source-fence]")
{
    fixture state;
    state.prepare_candidate();
    state.index.multipart_source_namespace = "";
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_RETIRE;
    state.index.pending_map.emplace("retirement", pending);
    effect.fence_expected = true;
    SECTION("The current frozen frame") {}
    SECTION("An INITIALIZE predicate also requires a real source version fence") {
        state.index.pending_map.clear();
        pending.op = CLS_RGW_OP_INITIALIZE;
        state.index.pending_map.emplace("initialization", pending);
    }
    SECTION("A compatible future frame keeps its opaque fields") {
        auto future = effect.body.to_str();
        future.front() = 6;
        effect.body.clear();
        effect.body.append(future);
        effect.body.append("opaque trailing bytes");
    }
    const auto body = effect.body;
    const auto attrs = effect.attrs;
    const auto parts = effect.parts;
    const auto result = state.publish();
    REQUIRE(result.has_value());
    CHECK(1 == effect.writes);
    CHECK(0 == effect.full_body_writes);
    CHECK(8 == effect.version.ver);
    REQUIRE(result->has_value());
    CHECK(18 == (*result)->ver.epoch);
    CHECK(body.contents_equal(effect.body));
    CHECK(attrs == effect.attrs);
    CHECK(parts == effect.parts);
}

TEST_CASE("Multipart publication cannot claim an unacknowledged or unverified version fence",
          "[rgw][multipart][publication][source-fence]")
{
    fixture state;
    state.prepare_candidate();
    state.index.multipart_source_namespace = "";
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_RETIRE;
    state.index.pending_map.emplace("retirement", pending);
    effect.fence_expected = true;
    int expected = -ESTALE;
    SECTION("The source version did not advance") { effect.omit_version_increment = true; }
    SECTION("The fence response timed out after a possible commit") {
        effect.write_status = expected = -ETIMEDOUT;
        effect.commit_on_error = true;
    }
    const auto result = state.publish();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(0 == effect.publications);
    CHECK(1 == effect.cancellations);
}

TEST_CASE("Unscoped source intents retain uncertainty without an ineffective fence",
          "[rgw][multipart][publication][source-fence]")
{
    fixture state;
    state.prepare_candidate();
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_RETIRE;
    SECTION("A retirement without a known namespace") {}
    SECTION("An imported initializer with unknown scope also remains pending") {
        pending.op = CLS_RGW_OP_INITIALIZE;
    }
    state.index.pending_map.emplace("unscoped source", pending);
    effect.pending = true;
    const auto body = effect.body;
    const auto result = state.publish();
    REQUIRE_FALSE(result.has_value());
    CHECK(-EAGAIN == result.error());
    CHECK(1 == effect.reads);
    CHECK(0 == effect.writes);
    CHECK(1 == effect.publications);
    CHECK(0 == effect.cancellations);
    CHECK(body.contents_equal(effect.body));
    CHECK(7 == effect.version.ver);
    CHECK(1 == state.index.pending_map.size());
}

TEST_CASE("Multipart publication does not preempt a peer before verified completion",
          "[rgw][multipart][observer][peer]")
{
    fixture state;
    rgw_bucket_pending_info observer;
    observer.op = CLS_RGW_OP_OBSERVE;
    state.index.pending_map.emplace("peer observer", observer);
    SECTION("Only derivative observer work remains") {}
    SECTION("Uncertain source mutations remain visible in the acknowledgement") {
        observer.op = CLS_RGW_OP_ADD;
        state.index.pending_map.emplace("uncertain creation", observer);
        effect.pending = true;
    }
    const auto published = state.publish();
    if (effect.pending) {
        REQUIRE_FALSE(published.has_value());
        CHECK(-EAGAIN == published.error());
    } else {
        REQUIRE(published.has_value());
        CHECK(published->has_value());
    }
    CHECK(1 == effect.prepares);
    CHECK(1 == effect.publications);
    CHECK(0 == effect.cancellations);
}

TEST_CASE("Multipart publication failures cannot expose an unverified observation",
          "[rgw][multipart][publication][failure]")
{
    fixture state;
    int expected = -EIO;
    unsigned publications = 0;
    unsigned cancellations = 1;
    SECTION("No caller budget performs no preparation") {
        const auto result = state.publish(0);
        REQUIRE_FALSE(result.has_value());
        CHECK(-EAGAIN == result.error());
        CHECK(0 == effect.prepares);
        CHECK(0 == effect.reads);
        CHECK(0 == effect.publications);
        return;
    }
    SECTION("Uncertain preparation does not start a body observation") {
        effect.prepare_status = -ETIMEDOUT;
        expected = -ETIMEDOUT;
        cancellations = 0;
    }
    SECTION("Retired metadata cannot be republished") {
        effect.exists = false;
        expected = -ERR_NO_SUCH_UPLOAD;
    }
    SECTION("An invalid metadata body is not publication evidence") { effect.body.clear(); }
    SECTION("An uncertain freeze can commit without publishing") {
        effect.write_status = -ETIMEDOUT;
        effect.commit_on_error = true;
        expected = -ETIMEDOUT;
    }
    SECTION("An uncertain index completion remains an error") {
        effect.publication_status = -ETIMEDOUT;
        expected = -ETIMEDOUT;
        publications = 1;
    }
    SECTION("A failed cleanup preserves the original publication error") {
        effect.publication_status = -ESTALE;
        effect.cancellation_status = -EAGAIN;
        expected = -ESTALE;
        publications = 1;
    }
    const auto result = state.publish();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(1 == effect.prepares);
    CHECK(publications == effect.publications);
    CHECK(cancellations == effect.cancellations);
    if (effect.prepare_status) {
        CHECK(0 == effect.reads);
    }
}

TEST_CASE("Committed multipart candidates move through admission without native I/O",
          "[rgw][multipart][candidate][admission]")
{
    fixture state;
    state.prepare_candidate();
    const auto *key_storage = state.index.key.name.data();
    const auto result = state.resolve(0);
    REQUIRE(result.has_value());
    CHECK((key_storage == result->key.name.data()));
    CHECK("RGW12345678901234567" == result->meta.owner);
    REQUIRE(result->multipart.has_value());
    CHECK((state.information.creation == result->multipart->creation));
    CHECK(0 == effect.reads);
    CHECK(0 == effect.writes);
    CHECK(0 == effect.prepares);
    CHECK(0 == effect.publications);
}

TEST_CASE("Pending multipart candidates require settled native publication of matching facts",
          "[rgw][multipart][candidate][admission]")
{
    fixture state;
    state.prepare_candidate();
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_OBSERVE;
    state.index.pending_map.emplace("earlier observer", pending);
    SECTION("The primary already exists") {}
    SECTION("The cached creation was not yet marked as existing") { state.index.exists = false; }
    const auto result = state.resolve();
    REQUIRE(result.has_value());
    CHECK(result->exists);
    CHECK(result->pending_map.empty());
    CHECK(effect.epoch == result->ver.epoch);
    CHECK("Stored Account" == result->meta.owner_display_name);
    REQUIRE(result->multipart.has_value());
    CHECK((state.information.creation == result->multipart->creation));
    CHECK("actual caller" == result->multipart->creation.actor->id);
    CHECK(state.information.cksum_type == result->multipart->checksum_type);
    CHECK(1 == effect.reads);
    CHECK(0 == effect.writes);
    CHECK(0 == effect.full_body_writes);
    CHECK(1 == effect.prepares);
    CHECK(1 == effect.publications);
    CHECK(0 == effect.cancellations);
}

TEST_CASE("Candidate admission cannot convert uncertain or superseded metadata into a listed upload",
          "[rgw][multipart][candidate][admission][failure]")
{
    fixture state;
    state.prepare_candidate();
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_ADD;
    state.index.pending_map.emplace("uncertain source mutation", pending);
    int expected = -ESTALE;
    unsigned attempts = 3;
    SECTION("A source mutation remains pending") { effect.pending = true; expected = -EAGAIN; }
    SECTION("A newer native observation supersedes this one") { effect.superseded = true; }
    SECTION("Retirement wins before index publication") {
        effect.alter_publication = [](auto& result) {
            result.completion.published = false;
            result.completion.exists = false;
        };
    }
    SECTION("The acknowledgement names another pool") {
        effect.alter_publication = [](auto& result) { ++result.completion.ver.pool; };
        expected = -EIO;
    }
    SECTION("The acknowledgement names another epoch") {
        effect.alter_publication = [](auto& result) { ++result.completion.ver.epoch; };
        expected = -EIO;
    }
    SECTION("An absent payload is not a positive publication") {
        effect.alter_publication = [](auto& result) { result.entry.exists = false; };
    }
    SECTION("The returned facts name another identity") {
        effect.alter_publication = [](auto& result) { result.entry.key.name = "other"; };
    }
    SECTION("The returned initiation position differs") {
        effect.alter_publication = [](auto& result) {
            result.entry.multipart->creation.initiated += 1ns;
        };
    }
    SECTION("Frozen response facts differ despite an equal position") {
        effect.alter_publication = [](auto& result) { result.entry.multipart->storage_class = "other"; };
    }
    SECTION("A missing body does not retire an uncertain creator") {
        effect.exists = false;
        expected = -EAGAIN;
    }
    SECTION("An uncertain preparation stays an error") {
        effect.prepare_status = -ETIMEDOUT;
        expected = -ETIMEDOUT;
    }
    SECTION("An uncertain completion stays an error") {
        effect.publication_status = -ETIMEDOUT;
        expected = -ETIMEDOUT;
    }
    SECTION("Exhausted metadata work does not skip the candidate") { expected = -EAGAIN; attempts = 0; }
    const auto result = state.resolve(attempts);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    if (0 == attempts) {
        CHECK(0 == effect.reads);
        CHECK(0 == effect.prepares);
    }
}

TEST_CASE("Candidate admission rejects malformed or uncommitted cached entries",
          "[rgw][multipart][candidate][admission][failure]")
{
    fixture state;
    state.prepare_candidate();
    int expected = -EIO;
    SECTION("An ordinary object is not multipart metadata") { state.index.key.name = "ordinary"; }
    SECTION("An empty logical key is not an upload") { state.index.key.name = "_multipart_.id.meta"; }
    SECTION("An empty upload ID is not an upload") { state.index.key.name = "_multipart_key..meta"; }
    SECTION("A versioned identity is not multipart metadata") { state.index.key.instance = "version"; }
    SECTION("Missing cached creation facts") { state.index.multipart.reset(); }
    SECTION("A delete marker is not an upload") { state.index.flags = rgw_bucket_dir_entry::FLAG_DELETE_MARKER; }
    SECTION("A version placeholder is not an upload") { state.index.flags = rgw_bucket_dir_entry::FLAG_VER_MARKER; }
    SECTION("A group is not an upload witness") { state.index.flags = rgw_bucket_dir_entry::FLAG_COMMON_PREFIX; }
    SECTION("An absent row is not a committed upload") { state.index.exists = false; expected = -EAGAIN; }
    SECTION("A committed row needs a pool") { state.index.ver.pool = -1; }
    SECTION("A committed row needs an epoch") { state.index.ver.epoch = 0; }
    SECTION("A committed row needs an owner") { state.index.meta.owner.clear(); }
    const auto result = state.resolve();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(0 == effect.reads);
    CHECK(0 == effect.prepares);
}

TEST_CASE("Multipart publication cancellation retains source facts and cleans only its observer",
          "[rgw][multipart][observation][publication][cancellation]")
{
    fixture state;
    std::stop_source cancellation;
    effect.cancellation = &cancellation;
    unsigned reads = 0;
    unsigned writes = 0;
    unsigned prepares = 1;
    bool frozen = false;
    SECTION("Already cancelled") { cancellation.request_stop(); prepares = 0; }
    SECTION("Cancelled after preparing") { effect.cancel_on_prepare = true; }
    SECTION("Cancelled during source observation") { effect.cancel_on_read = 1; reads = 1; }
    SECTION("Cancelled after a conflicting write does not retry") {
        effect.conflict_once = true;
        effect.cancel_on_write = true;
        reads = 1;
        writes = 1;
    }
    SECTION("Cancelled after a committed freeze does not start verification") {
        effect.cancel_on_write = true;
        reads = 1;
        writes = 1;
        frozen = true;
    }
    SECTION("Cancelled during verification preserves the frozen body for retry") {
        effect.cancel_on_read = 2;
        reads = 2;
        writes = 1;
        frozen = true;
    }
    const auto result = state.publish(3, cancellation.get_token());
    REQUIRE_FALSE(result.has_value());
    CHECK(-ECANCELED == result.error());
    CHECK(reads == effect.reads);
    CHECK(writes == effect.writes);
    CHECK(prepares == effect.prepares);
    CHECK(prepares == effect.cancellations);
    CHECK(0 == effect.publications);
    CHECK("retained part" == effect.parts.at("part.1"));
    if (frozen) {
        const auto retried = state.freeze();
        REQUIRE(retried.has_value());
        REQUIRE(retried->upload.information.creation.has_value());
        CHECK(state.index.meta.mtime == retried->upload.information.creation->initiated);
        CHECK_FALSE(retried->upload.information.creation->actor.has_value());
        CHECK(writes == effect.writes);
    }
}

TEST_CASE("Native observations retain only exact source-tag spellings for CREATE recovery",
          "[rgw][multipart][observation][source-tag]")
{
    fixture state;
    state.prepare_candidate();
    std::string tag;
    std::string expected;
    SECTION("Native NUL-terminated tag") { tag = std::string {"source-tag\0", 11}; expected = "source-tag"; }
    SECTION("Missing terminator") { tag = "source-tag"; }
    SECTION("Embedded NUL") { tag = std::string {"source\0tag\0", 11}; }
    SECTION("Empty attribute") {}
    effect.attrs[RGW_ATTR_ID_TAG].append(tag);
    const auto frozen = state.freeze();
    REQUIRE(frozen.has_value());
    const auto metadata = multipart::multipart_metadata_object(state.bucket, state.upload);
    const auto entry = frozen->index_entry(metadata.key);
    REQUIRE(entry.has_value());
    CHECK(expected == entry->tag);
    CHECK(tag == frozen->upload.attrs.at(RGW_ATTR_ID_TAG).to_str());
}

TEST_CASE("Multipart observation never mistakes an unfenced reservation for terminal absence", "[rgw][multipart][reservation]")
{
    fixture state;
    auto& marker = effect.attrs[multipart::metadata_reservation_attribute];
    marker.append("\1", 1);
    int expected = -EAGAIN;
    SECTION("An empty reservation still needs an active source fence") { effect.body.clear(); }
    SECTION("A nonempty reserved body is contradictory") { expected = -EIO; }
    SECTION("An empty marker is invalid") {
        effect.body.clear();
        marker.clear();
        expected = -EIO;
    }
    SECTION("An unknown marker value is invalid") {
        effect.body.clear();
        marker.clear();
        marker.append('\2');
        expected = -EIO;
    }
    SECTION("A marker with trailing bytes is invalid") {
        effect.body.clear();
        marker.append('\1');
        expected = -EIO;
    }
    const auto observed = state.freeze();
    REQUIRE_FALSE(observed.has_value());
    CHECK(expected == observed.error());
    CHECK(0 == effect.writes);
    CHECK(0 == effect.publications);
}

TEST_CASE("Multipart fencing binds the physical namespace before any read or mutation",
          "[rgw][multipart][publication][source-scope]")
{
    fixture state;
    state.prepare_candidate();
    effect.source_namespace = "actual namespace";
    state.index.multipart_source_namespace = effect.source_namespace;
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_INITIALIZE;
    state.index.pending_map.emplace("initializer", pending);
    effect.fence_expected = true;
    bool changed = false;
    SECTION("An exact namespace uses one resolved handle throughout") {}
    SECTION("A changed namespace in the same pool cannot supply the fence") {
        state.index.multipart_source_namespace = "other namespace";
        changed = true;
    }
    SECTION("A known default namespace differs from an unknown namespace") {
        state.index.multipart_source_namespace = "";
        changed = true;
    }
    const auto result = state.publish();
    CHECK(1 == effect.head_resolutions);
    if (changed) {
        REQUIRE_FALSE(result.has_value());
        CHECK(-ESTALE == result.error());
        CHECK(0 == effect.reads);
        CHECK(0 == effect.writes);
        CHECK(0 == effect.publications);
    } else {
        REQUIRE(result.has_value());
        REQUIRE(result->has_value());
        CHECK(effect.source_namespace == (*result)->multipart_source_namespace);
        CHECK(2 == effect.reads);
        CHECK(1 == effect.writes);
    }
}

TEST_CASE("Inventory publication freezes the enumerated physical source without current placement",
          "[rgw][multipart][publication][inventory][source-scope]")
{
    fixture state;
    effect.source_pool = "enumerated-pool";
    effect.source_namespace = "enumerated namespace";
    const auto source = state.inventory_source();
    bool frozen = false;
    SECTION("Freeze older metadata through one resolved source") {}
    SECTION("Reuse already frozen facts") { state.prepare_candidate(); frozen = true; }
    const auto result = state.publish(source);
    REQUIRE(result.has_value());
    REQUIRE(result->has_value());
    CHECK(9 == (*result)->ver.pool);
    CHECK(source.pool.ns == (*result)->multipart_source_namespace);
    CHECK(0 == effect.mappings);
    CHECK(1 == effect.head_resolutions);
    CHECK((frozen ? 1 : 2) == effect.reads);
    CHECK((frozen ? 0 : 1) == effect.writes);
    CHECK(1 == effect.publications);
}

TEST_CASE("Inventory source mismatches fail before reading or freezing metadata",
          "[rgw][multipart][publication][inventory][source-scope][failure]")
{
    fixture state;
    auto source = state.inventory_source();
    auto expected = -ESTALE;
    SECTION("Another cluster") { source.cluster = "other cluster"; }
    SECTION("Another bucket instance") { source.bucket_key = "other instance"; }
    SECTION("Another physical prefix") { source.prefix.append("other"); }
    SECTION("Changed bucket marker") { state.bucket.bucket.marker = "new marker"; }
    SECTION("Pool name reused for another pool") { ++effect.pool_id; }
    SECTION("Primary belongs to another pool") { ++state.index.ver.pool; }
    SECTION("Primary belongs to another namespace") {
        state.index.multipart_source_namespace = "other namespace";
    }
    SECTION("Missing cluster identity") { source.cluster.clear(); expected = -EINVAL; }
    SECTION("Missing pool name") { source.pool.name.clear(); expected = -EINVAL; }
    SECTION("Missing actual pool identity") { source.pool_id = -1; expected = -EINVAL; }
    const auto result = state.publish(source);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(0 == effect.mappings);
    CHECK(0 == effect.reads);
    CHECK(0 == effect.writes);
    CHECK(0 == effect.publications);
    CHECK(0 == effect.prepares);
    CHECK(0 == effect.cancellations);
}

TEST_CASE("Scoped inventory binds fresh sources before acknowledging absence",
          "[rgw][multipart][publication][inventory][absence]")
{
    fixture state;
    const auto source = state.inventory_source();
    state.index.multipart_source_namespace = source.pool.ns;
    auto expected = 0;
    bool indexed = true;
    SECTION("A bound missing object is confirmed independently") { effect.exists = false; }
    SECTION("A bound reservation is fenced before settlement") {
        effect.body.clear();
        effect.attrs[multipart::metadata_reservation_attribute].append(
            multipart::metadata_reservation_value);
        effect.fence_expected = true;
    }
    SECTION("An unindexed allocator remnant is bound and fenced") {
        effect.body.clear();
        effect.attrs[multipart::metadata_reservation_attribute].append(
            multipart::metadata_reservation_value);
        effect.version = {};
        indexed = false;
    }
    SECTION("An unindexed absent source is bound before confirmation") {
        effect.exists = false;
        indexed = false;
    }
    SECTION("A previously unbound primary cannot authorize reservation settlement") {
        effect.body.clear();
        effect.attrs[multipart::metadata_reservation_attribute].append(
            multipart::metadata_reservation_value);
        state.index.multipart_source_namespace.reset();
        expected = -EAGAIN;
    }
    SECTION("A concurrent unknown primary rejects the fresh scoped prepare") {
        indexed = false;
        effect.prepare_status = expected = -ESTALE;
    }
    const auto result = state.publish(source, indexed);
    if (expected) {
        REQUIRE_FALSE(result.has_value());
        CHECK(expected == result.error());
        CHECK(0 == effect.writes);
        CHECK(0 == effect.publications);
    } else {
        REQUIRE(result.has_value());
        CHECK_FALSE(result->has_value());
        CHECK(1 == effect.publications);
        if (effect.exists) {
            CHECK(1 == effect.writes);
            CHECK(0 == effect.full_body_writes);
            CHECK(0 < effect.version.ver);
            CHECK_FALSE(effect.version.tag.empty());
        } else {
            CHECK(1 == effect.absence_confirmations);
            CHECK(0 == effect.writes);
        }
    }
    CHECK(1 == effect.head_resolutions);
    CHECK(0 == effect.mappings);
}

TEST_CASE("Native recovery settles confirmed missing sources without a synthetic positive version",
          "[rgw][multipart][absence]")
{
    fixture state;
    state.prepare_candidate();
    state.index.multipart_source_namespace = "";
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_INITIALIZE;
    state.index.pending_map.emplace("initializer", pending);
    effect.exists = false;
    int expected = 0;
    SECTION("A stat-only confirmation establishes actual absence") {}
    SECTION("Only a lost derivative observer remains") {
        state.index.pending_map.clear();
        pending.op = CLS_RGW_OP_OBSERVE;
        state.index.pending_map.emplace("lost observer", pending);
    }
    SECTION("An older pending source still prevents candidate omission") {
        effect.pending = true;
        expected = -EAGAIN;
    }
    SECTION("A version-read ENOENT does not mean the object is absent") {
        effect.exists = true;
        effect.version_read_status = -ENOENT;
        expected = -EAGAIN;
    }
    SECTION("A failed completion cannot grant settlement") {
        effect.publication_status = expected = -ETIMEDOUT;
    }
    SECTION("A wrong pool cannot supply absence") {
        state.index.ver.pool = 8;
        expected = -ESTALE;
    }
    const auto result = state.resolve();
    if (expected) {
        REQUIRE_FALSE(result.has_value());
        CHECK(expected == result.error());
    } else {
        REQUIRE(result.has_value());
        CHECK_FALSE(result->exists);
        CHECK(result->pending_map.empty());
    }
    CHECK(0 == effect.writes);
    CHECK((expected == -ESTALE ? 0 : 1) == effect.absence_confirmations);
}

TEST_CASE("A reserved source requires an acknowledged class fence and unusable reread",
          "[rgw][multipart][absence][reservation]")
{
    fixture state;
    state.prepare_candidate();
    state.index.multipart_source_namespace = "";
    state.index.ver.epoch = 0;
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_INITIALIZE;
    state.index.pending_map.emplace("initializer", pending);
    effect.body.clear();
    effect.attrs[multipart::metadata_reservation_attribute].append("\1", 1);
    int expected = 0;
    SECTION("The acknowledged fence invalidates the delayed initializer") {}
    SECTION("The source caller finished, leaving only a derivative observer") {
        state.index.pending_map.clear();
        pending.op = CLS_RGW_OP_OBSERVE;
        state.index.pending_map.emplace("lost observer", pending);
    }
    SECTION("A removed source is confirmed separately after the failed fence") {
        effect.delete_on_write = true;
    }
    SECTION("An unusable reservation needs no ACL or fabricated creation facts") {
        effect.attrs.erase(RGW_ATTR_ACL);
    }
    SECTION("A corrupt verification is not an absence certificate") {
        effect.corrupt_verification = true;
        expected = -EIO;
    }
    SECTION("A lost fence acknowledgement cannot grant absence") {
        effect.write_status = expected = -ETIMEDOUT;
        effect.commit_on_error = true;
    }
    SECTION("A non-advancing class predicate cannot grant absence") {
        effect.omit_version_increment = true;
        expected = -ESTALE;
    }
    SECTION("A contradictory body cannot grant absence") {
        effect.body.append("body beside reservation");
        expected = -EIO;
    }
    SECTION("An unknown source namespace remains uncertain") {
        state.index.multipart_source_namespace.reset();
        expected = -EAGAIN;
    }
    const auto result = state.resolve();
    if (expected) {
        REQUIRE_FALSE(result.has_value());
        CHECK(expected == result.error());
        CHECK(0 == effect.publications);
    } else {
        REQUIRE(result.has_value());
        CHECK_FALSE(result->exists);
        CHECK(1 == effect.writes);
        CHECK(2 == effect.reads);
        CHECK(1 == effect.publications);
        CHECK(0 == effect.full_body_writes);
    }
}
