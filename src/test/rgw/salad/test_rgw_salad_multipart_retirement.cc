// Native readers/retry paths and the actual version CLS run with storage effects replaced.
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <meta>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <dlfcn.h>

#include <catch2/catch_test_macros.hpp>

#include "cls/version/cls_version_client.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#include "objclass/objclass.h"
#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"

namespace multipart = rgw::multipart;
using bytes = ceph::buffer::list;

extern "C" int SALAD_RETIREMENT_CHECK_DISK(
    RGWRados *, const DoutPrefixProvider *, RGWBucketInfo&, const rgw_bucket_entry_ver&,
    rgw_bucket_dir_entry&, rgw_bucket_dir_entry&, bytes&, optional_yield, bool,
    std::optional<std::uint64_t>);

namespace {

consteval std::meta::info zone_field(const std::string_view name)
{
    for (const auto member : std::meta::nonstatic_data_members_of(
             ^^RGWSI_Zone, std::meta::access_context::unchecked())) {
        if (name == std::meta::identifier_of(member)) {
            return member;
        }
    }
    throw "Required native zone member is absent";
}

cls_method_cxx_call_t check_version = nullptr;
cls_method_cxx_call_t increment_version = nullptr;
cls_method_cxx_call_t increment_read_version = nullptr;

struct storage_effect final
{
    bytes body;
    std::map<std::string, bytes> attrs;
    std::optional<obj_version> version;
    std::optional<obj_version> original_version;
    bool read_original_version = false;
    std::map<std::uint32_t, RGWUploadPartInfo> parts;
    std::vector<std::optional<obj_version>> predicates;
    ceph::real_time mtime {std::chrono::seconds {7}};
    std::uint64_t epoch = 17;
    unsigned reads = 0;
    unsigned part_reads = 0;
    unsigned part_deletes = 0;
    unsigned metadata_deletes = 0;
    unsigned object_writes = 0;
    unsigned lock_observations = 0;
    bool lose_lock_during_write = false;
    int object_write_status = 0;
    rgw::mutation_state object_write_mutation = rgw::mutation_state::committed;
    int read_status = 0;
    int delete_status = 0;
    int condition_status = 0;
    int version_write_status = 0;
    unsigned generated_versions = 0;
    rgw::mutation_state failed_mutation = rgw::mutation_state::not_committed;
    std::optional<std::uint64_t> reported_size;
    bool exists = true;
    bool publish_part_once = false;
    bool publish_part_always = false;
    bool renew_lock = false;
    bool lock_owned = true;
    bool capture_only = false;
    bool truncated_body = false;
    bool corrupt_version = false;
    bool reserving = false;
    bool reservation_exclusive = false;
    bool corrupt_reservation_reply = false;
    int reservation_status = 0;
    unsigned reservation_submissions = 0;
    bytes reservation_marker;
    bytes reservation_request;
    bytes reservation_response;
    bytes *reservation_reply = nullptr;
    int *reservation_method_status = nullptr;
};

storage_effect effect;

void publish_part()
{
    cls_version_inc_op request;
    bytes input;
    bytes output;
    encode(request, input);
    REQUIRE(0 == increment_version(&effect, &input, &output));
    ++effect.epoch;
    auto& part = effect.parts[1];
    part.num = 1;
    part.accounted_size = 11;
}

struct fixture
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    RGWSI_SysObj sysobj {&context};
    RGWBucketInfo bucket;
    RGWMPObj upload {"key.with.dots", std::string {"2~upload"}};
    std::unique_ptr<void, decltype([](void *p) noexcept { ::dlclose(p); })> plugin;

public:
    fixture()
      : plugin(::dlopen(SALAD_RETIREMENT_VERSION_PLUGIN, RTLD_NOW | RTLD_LOCAL))
    {
        if (!plugin) {
            FAIL(::dlerror());
        }
        const auto initialize = reinterpret_cast<void (*)()>(::dlsym(plugin.get(), "__cls_init"));
        REQUIRE(nullptr != initialize);
        initialize();
        REQUIRE(nullptr != check_version);
        REQUIRE(nullptr != increment_version);
        REQUIRE(nullptr != increment_read_version);
        effect = {};
        rados.set_context(&context);
        rados.svc.sysobj = &sysobj;
        bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
        multipart_upload_info information;
        information.dest_placement.name = "placement";
        information.dest_placement.storage_class = "COLD";
        information.cksum_type = rgw::cksum::Type::crc32c;
        // An older zero-part upload need not have either v5 facts or a class version.
        ENCODE_START(4, 1, effect.body);
        encode(information.dest_placement, effect.body);
        encode(information.obj_retention_exist, effect.body);
        encode(information.obj_legal_hold_exist, effect.body);
        encode(information.obj_retention, effect.body);
        encode(information.obj_legal_hold, effect.body);
        encode(static_cast<std::uint16_t>(information.cksum_type), effect.body);
        encode(information.cksum_flags, effect.body);
        ENCODE_FINISH(effect.body);
        effect.attrs["user.rgw.retained"].append("retained attribute");
    }

    ~fixture()
    {
        check_version = nullptr;
        increment_version = nullptr;
        increment_read_version = nullptr;
    }

public:
    auto read_upload()
    {
        return multipart::read_multipart_upload(dpp, rados, bucket, upload, null_yield);
    }

    auto abort()
    {
        return multipart::abort_multipart_upload(dpp, rados, bucket, upload,
                                                 std::nullopt, null_yield);
    }

    auto finish(multipart::multipart_complete_result& completion)
    {
        boost::asio::io_context io;
        multipart::multipart_metadata_lock lock {
            dpp, rados, bucket, multipart::multipart_metadata_object(bucket, upload),
            "completion", io.get_executor(), null_yield
        };
        return multipart::finish_multipart_upload(dpp, rados, bucket, upload,
                                                  completion, lock, null_yield);
    }

};

} // anonymous namespace

int cls_register(const char *, cls_handle_t *handle) { *handle = nullptr; return 0; }
int cls_log(int, const char *, ...) { return 0; }

namespace detail {

int cls_register_cxx_method_impl(cls_handle_t, const char *name, const int flags,
                                 cls_method_cxx_call_t method, cls_method_handle_t *handle)
{
    if ("check_conds" == std::string_view {name}) {
        check_version = method;
    }
    if ("inc" == std::string_view {name}) {
        increment_version = method;
    }
    if ("inc_read" == std::string_view {name}) {
        CHECK((CLS_METHOD_RD | CLS_METHOD_WR) == flags);
        increment_read_version = method;
    }
    *handle = nullptr;
    return 0;
}

} // namespace detail

int cls_cxx_getxattr(cls_method_context_t, const char *name, bytes *output)
{
    CHECK("ceph.objclass.version" == std::string_view {name});
    if (effect.corrupt_version) {
        output->append("bad version");
        return output->length();
    }
    const auto& stored = effect.read_original_version ? effect.original_version : effect.version;
    if (!stored) {
        return -ENODATA;
    }
    encode(*stored, *output);
    return output->length();
}

int cls_cxx_setxattr(cls_method_context_t, const char *name, bytes *input)
{
    CHECK("ceph.objclass.version" == std::string_view {name});
    if (effect.version_write_status) {
        return effect.version_write_status;
    }
    effect.version.emplace();
    auto position = input->cbegin();
    decode(*effect.version, position);
    return 0;
}

int cls_gen_rand_base64(char *output, int size)
{
    std::memset(output, 'a' + effect.generated_versions++, size - 1);
    output[size - 1] = '\0';
    return 0;
}

#define SALAD_RESERVATION_SYMBOL_TEXT_(symbol) #symbol
#define SALAD_RESERVATION_SYMBOL_TEXT(symbol) SALAD_RESERVATION_SYMBOL_TEXT_(symbol)

extern "C" int SALAD_RETIREMENT_RESERVE_HEAD(
    RGWRados *, const DoutPrefixProvider *, rgw_raw_obj raw, rgw_rados_ref *reference)
{
    REQUIRE(effect.reserving);
    CHECK(raw.oid.ends_with(".meta"));
    reference->obj = std::move(raw);
    return 0;
}

extern "C" void SALAD_RETIREMENT_RESERVE_CREATE(
    librados::ObjectWriteOperation *operation, const bool exclusive)
{
    if (effect.reserving) {
        CHECK(exclusive);
        effect.reservation_exclusive = exclusive;
        return;
    }
    const auto native = reinterpret_cast<decltype(&SALAD_RETIREMENT_RESERVE_CREATE)>(
        ::dlsym(RTLD_NEXT, SALAD_RESERVATION_SYMBOL_TEXT(SALAD_RETIREMENT_RESERVE_CREATE)));
    REQUIRE(nullptr != native);
    native(operation, exclusive);
}

extern "C" void SALAD_RETIREMENT_RESERVE_ATTR(
    librados::ObjectWriteOperation *operation, const char *name, const bytes& value)
{
    if (effect.reserving) {
        CHECK(multipart::metadata_reservation_attribute == std::string_view {name});
        CHECK(value.to_str() == std::string(1, '\1'));
        effect.reservation_marker = value;
        return;
    }
    const auto native = reinterpret_cast<decltype(&SALAD_RETIREMENT_RESERVE_ATTR)>(
        ::dlsym(RTLD_NEXT, SALAD_RESERVATION_SYMBOL_TEXT(SALAD_RETIREMENT_RESERVE_ATTR)));
    REQUIRE(nullptr != native);
    native(operation, name, value);
}

extern "C" void SALAD_RETIREMENT_RESERVE_BODY(
    librados::ObjectWriteOperation *operation, const bytes& value)
{
    if (effect.reserving) {
        FAIL("A metadata reservation must not submit a usable body");
        return;
    }
    const auto native = reinterpret_cast<decltype(&SALAD_RETIREMENT_RESERVE_BODY)>(
        ::dlsym(RTLD_NEXT, SALAD_RESERVATION_SYMBOL_TEXT(SALAD_RETIREMENT_RESERVE_BODY)));
    REQUIRE(nullptr != native);
    native(operation, value);
}

extern "C" void SALAD_RETIREMENT_RESERVE_EXEC(
    librados::ObjectOperation *operation, const char *class_name, const char *method,
    bytes& input, bytes *reply, int *method_status)
{
    if (effect.reserving) {
        CHECK("version" == std::string_view {class_name});
        CHECK("inc_read" == std::string_view {method});
        cls_version_inc_op request;
        auto cursor = input.cbegin();
        decode(request, cursor);
        CHECK(cursor.end());
        CHECK(request.conds.empty());
        effect.reservation_request = input;
        effect.reservation_reply = reply;
        effect.reservation_method_status = method_status;
        return;
    }
    const auto native = reinterpret_cast<decltype(&SALAD_RETIREMENT_RESERVE_EXEC)>(
        ::dlsym(RTLD_NEXT, SALAD_RESERVATION_SYMBOL_TEXT(SALAD_RETIREMENT_RESERVE_EXEC)));
    REQUIRE(nullptr != native);
    native(operation, class_name, method, input, reply, method_status);
}

extern "C" int SALAD_RETIREMENT_RESERVE_OPERATE(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string&,
    librados::ObjectWriteOperation&&, optional_yield, int flags, const jspan_context *, std::uint64_t *)
{
    REQUIRE(effect.reserving);
    CHECK(librados::OPERATION_RETURNVEC == flags);
    ++effect.reservation_submissions;
    REQUIRE(effect.reservation_exclusive);
    REQUIRE(nullptr != effect.reservation_reply);
    REQUIRE(nullptr != effect.reservation_method_status);
    if (effect.exists) {
        return -EEXIST;
    }
    effect.version.reset();
    effect.original_version.reset();
    effect.read_original_version = true;
    const auto status = increment_read_version(
        &effect, &effect.reservation_request, effect.reservation_reply);
    effect.read_original_version = false;
    *effect.reservation_method_status = status;
    if (status < 0) {
        return status;
    }
    effect.exists = true;
    effect.body.clear();
    effect.attrs.clear();
    effect.attrs[multipart::metadata_reservation_attribute] = effect.reservation_marker;
    if (effect.corrupt_reservation_reply) {
        effect.reservation_reply->clear();
    }
    effect.reservation_response = *effect.reservation_reply;
    return effect.reservation_status;
}

extern "C" bool SALAD_RETIREMENT_RAW(
    RGWRados *, const rgw_placement_rule&, const rgw_obj& object, rgw_raw_obj *raw)
{
    CHECK(RGW_OBJ_NS_MULTIPART == object.key.ns);
    if (effect.reserving) {
        CHECK(object.in_extra_data);
    }
    raw->oid = object.key.name;
    return true;
}

extern "C" int SALAD_RETIREMENT_STAT(
    RGWRados *, const DoutPrefixProvider *, rgw_raw_obj&, std::uint64_t *size,
    ceph::real_time *mtime, std::uint64_t *epoch, std::map<std::string, bytes> *attrs,
    bytes *body, RGWObjVersionTracker *version, optional_yield)
{
    ++effect.reads;
    REQUIRE(nullptr != epoch);
    if (effect.read_status) {
        return effect.read_status;
    }
    if (!effect.exists) {
        return -ENOENT;
    }
    *size = effect.reported_size.value_or(effect.body.length());
    *mtime = effect.mtime;
    *epoch = effect.epoch;
    *attrs = effect.attrs;
    if (body) {
        *body = effect.body;
        if (effect.truncated_body) {
            body->clear();
        }
    }
    if (version) {
        version->read_version = effect.version.value_or(obj_version {});
    }
    return 0;
}

extern "C" int SALAD_RETIREMENT_HEAD_IOCTX(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, const rgw_obj&,
    librados::IoCtx *)
{
    return 0;
}

extern "C" int SALAD_RETIREMENT_OMAP(
    RGWSI_SysObj::Obj::OmapOp *, const DoutPrefixProvider *, const std::string& marker,
    std::uint64_t maximum, std::map<std::string, bytes> *rows, bool *, optional_yield)
{
    CHECK(1001 == maximum);
    CHECK("part.00000000" == marker);
    ++effect.part_reads;
    for (const auto& [number, part] : effect.parts) {
        encode(part, (*rows)["part.0000000" + std::to_string(number)]);
    }
    return 0;
}

extern "C" void SALAD_RETIREMENT_EXEC(
    librados::ObjectOperation *, const char *class_name, const char *method, bytes& input)
{
    CHECK("version" == std::string_view {class_name});
    CHECK("check_conds" == std::string_view {method});
    bytes output;
    effect.condition_status = check_version(&effect, &input, &output);
}

extern "C" int SALAD_RETIREMENT_DELETE(
    RGWRados::Object::Delete *deletion, optional_yield, const DoutPrefixProvider *,
    bool, bool, bool)
{
    const auto *version = deletion->params.check_objv;
    effect.predicates.emplace_back(version ? std::optional {*version} : std::nullopt);
    deletion->result.mutation_state = rgw::mutation_state::not_committed;
    if (effect.capture_only) {
        return 0;
    }
    const auto& key = deletion->target->get_obj().key;
    if (!key.name.ends_with(".meta")) {
        ++effect.part_deletes;
        deletion->result.mutation_state = rgw::mutation_state::committed;
        return 0;
    }
    ++effect.metadata_deletes;
    if (effect.publish_part_once || effect.publish_part_always) {
        effect.publish_part_once = false;
        publish_part();
    }
    if (effect.renew_lock) {
        ++effect.epoch; // Lock xattrs change the object epoch, not the part version.
    }
    if (version) {
        librados::ObjectWriteOperation operation;
        effect.condition_status = -EIO;
        cls_version_check(operation, *deletion->params.check_objv, VER_COND_EQ);
        if (effect.condition_status < 0) {
            return effect.condition_status;
        }
    }
    if (effect.delete_status) {
        deletion->result.mutation_state = effect.failed_mutation;
        return effect.delete_status;
    }
    effect.exists = false;
    effect.parts.clear();
    deletion->result.mutation_state = rgw::mutation_state::committed;
    return 0;
}

extern "C" bool SALAD_RETIREMENT_POOL(
    RGWRados *, const rgw_placement_rule&, const rgw_obj&, rgw_pool *pool)
{
    pool->name = "metadata";
    return true;
}

extern "C" int SALAD_RETIREMENT_IOCTX(
    const DoutPrefixProvider *, librados::Rados *, const rgw_pool&, librados::IoCtx&,
    bool, bool, bool)
{
    return 0;
}

extern "C" bool SALAD_RETIREMENT_LOCK(const multipart::multipart_metadata_lock *)
{
    ++effect.lock_observations;
    return effect.lock_owned;
}

extern "C" int SALAD_RETIREMENT_WRITE_META(
    RGWRados::Object::Write *write, std::uint64_t size, std::uint64_t accounted_size,
    std::map<std::string, bytes>& attrs, const req_context&, jspan_context&, bool)
{
    ++effect.object_writes;
    CHECK(11 == size);
    CHECK(11 == accounted_size);
    CHECK(write->meta.completeMultipart);
    CHECK(write->meta.report_mutation_state);
    CHECK("59adb24ef3cdbe0297f05b395827453f-1" == attrs.at(RGW_ATTR_ETAG).to_str());
    if (effect.lose_lock_during_write) {
        effect.lock_owned = false;
    }
    write->result.mutation_state = effect.object_write_mutation;
    return effect.object_write_status;
}

extern "C" void SALAD_RETIREMENT_DISPOSE(
    RGWRados *, const DoutPrefixProvider *, cls_rgw_obj_chain&, const std::string&,
    optional_yield)
{
}

TEST_CASE_METHOD(fixture, "Multipart metadata facts and class version use one native read",
                 "[rgw][multipart][retirement]")
{
    const auto result = read_upload();
    REQUIRE(result);
    CHECK(1 == effect.reads);
    CHECK(0 == result->version.read_version.ver);
    CHECK(result->version.read_version.tag.empty());
    CHECK(effect.mtime == result->mtime);
    CHECK("COLD" == result->information.dest_placement.storage_class);
    CHECK(rgw::cksum::Type::crc32c == result->information.cksum_type);
    CHECK("retained attribute" == result->attrs.at("user.rgw.retained").to_str());
}

TEST_CASE_METHOD(fixture, "Completion distinguishes its lease observation from publication outcome",
                 "[rgw][multipart][completion][publication][lease]")
{
    RGWSI_Zone zone {&context, nullptr, nullptr};
    zone.[:zone_field("zonegroup"):] = new RGWZoneGroup;
    zone.[:zone_field("zone_params"):] = new RGWZoneParams;
    rados.svc.zone = &zone;
    auto state = read_upload();
    REQUIRE(state.has_value());
    state->information.cksum_type = rgw::cksum::Type::none;
    auto& part = effect.parts[1];
    part.num = 1;
    part.size = part.accounted_size = 11;
    part.etag = "d41d8cd98f00b204e9800998ecf8427e";
    part.manifest.set_trivial_rule(0, 4096);
    part.manifest.set_obj_size(11);
    std::map<int, std::string> requested {{1, part.etag}};
    RGWObjectCtx object_context {nullptr};
    const rgw_obj object {bucket.bucket, rgw_obj_key {"destination"}};
    const ACLOwner owner {rgw_user {"owner"}, "Owner"};
    std::string tag = "completion-tag";
    boost::asio::io_context io;
    multipart::multipart_metadata_lock lock {
        dpp, rados, bucket, multipart::multipart_metadata_object(bucket, upload),
        "completion", io.get_executor(), null_yield
    };
    jspan_context trace {false, false};
    bool submitted = true;
    int expected = 0;
    auto mutation = rgw::mutation_state::committed;
    SECTION("The observed lease remains owned") {}
    SECTION("A known lost lease prevents publication") {
        effect.lock_owned = false;
        submitted = false;
        expected = -ERR_INTERNAL_ERROR;
        mutation = rgw::mutation_state::not_committed;
    }
    SECTION("Lease loss inside the write cannot undo an acknowledged publication") {
        effect.lose_lock_during_write = true;
    }
    SECTION("An uncertain publication is never reported as a known noncommit") {
        effect.object_write_status = expected = -ETIMEDOUT;
        effect.object_write_mutation = mutation = rgw::mutation_state::indeterminate;
    }
    SECTION("A rejected conditional publication remains a known noncommit") {
        effect.object_write_status = expected = -ECANCELED;
        effect.object_write_mutation = mutation = rgw::mutation_state::not_committed;
    }
    const auto result = multipart::complete_multipart_upload(
        dpp, rados, bucket, upload, *state,
        multipart::multipart_complete_request {
            .part_etags = requested, .attrs = state->attrs, .context = object_context,
            .object = object, .owner = owner, .tag = tag, .commit_lock = std::cref(lock)
        }, trace, null_yield);
    CHECK(expected == result.code);
    CHECK(mutation == result.mutation);
    CHECK((submitted ? 1 : 0) == effect.object_writes);
    CHECK(1 == effect.lock_observations);
    CHECK(0 == effect.metadata_deletes);
    CHECK(0 == effect.part_deletes);
}

TEST_CASE_METHOD(fixture, "Coherent metadata reads retain native normalization and current facts",
                 "[rgw][multipart][retirement]")
{
    effect.attrs[RGW_ATTR_ETAG].append("etag\0", 5);
    multipart_upload_info information;
    information.creation = multipart::creation_record {
        .initiated = ceph::real_time {ceph::real_clock::duration {UINT64_MAX}},
        .observed = effect.mtime,
        .origin = multipart::creation_origin::initiation,
        .actor = multipart::initiator {"actor", "Actual Actor"}
    };
    effect.body.clear();
    encode(information, effect.body);
    effect.body.append("opaque tail");
    effect.version = obj_version {7, "existing"};
    const auto result = read_upload();
    REQUIRE(result);
    CHECK(static_cast<bool>(information.creation == result->information.creation));
    CHECK(*effect.version == result->version.read_version);
    CHECK("etag" == result->attrs.at(RGW_ATTR_ETAG).to_str());
    CHECK(1 == effect.reads);
}

TEST_CASE_METHOD(fixture, "Multipart metadata reads reject incomplete native observations",
                 "[rgw][multipart][retirement]")
{
    int expected = -EIO;
    SECTION("absent") { effect.exists = false; expected = -ERR_NO_SUCH_UPLOAD; }
    SECTION("empty") { effect.reported_size = 0; expected = -ERR_NO_SUCH_UPLOAD; }
    SECTION("truncated body") { effect.truncated_body = true; expected = -E2BIG; }
    SECTION("inconsistent size") { effect.reported_size = effect.body.length() - 1; }
    SECTION("malformed body") { effect.body.clear(); effect.body.append("bad metadata"); }
    SECTION("malformed native compression attribute") {
        effect.attrs[RGW_ATTR_COMPRESSION].append("bad compression");
    }
    SECTION("native failure") { effect.read_status = -EACCES; expected = -EACCES; }
    const auto result = read_upload();
    REQUIRE_FALSE(result);
    CHECK(expected == result.error());
}

TEST_CASE_METHOD(fixture, "Abort re-reads cleanup when an old upload gets its first part",
                 "[rgw][multipart][retirement]")
{
    effect.publish_part_once = true;
    const auto result = abort();
    CHECK(0 == result.code);
    CHECK(rgw::mutation_state::committed == result.mutation);
    CHECK(2 == effect.reads);
    CHECK(2 == effect.part_reads);
    CHECK(2 == effect.metadata_deletes);
    CHECK(1 == effect.part_deletes);
    REQUIRE(3 == effect.predicates.size());
    REQUIRE(effect.predicates[0].has_value());
    CHECK(0 == effect.predicates[0]->ver);
    CHECK_FALSE(effect.predicates[1].has_value()); // The unmanifested part delete.
    REQUIRE(effect.predicates[2].has_value());
    CHECK(2 == effect.predicates[2]->ver);
    CHECK_FALSE(effect.exists);
}

TEST_CASE_METHOD(fixture, "Retirement retains its observed version across lock renewal",
                 "[rgw][multipart][retirement]")
{
    SECTION("missing version") {}
    SECTION("initialized version") { effect.version = obj_version {7, "existing"}; }
    effect.renew_lock = true;
    const auto expected = effect.version.value_or(obj_version {});
    const auto result = abort();
    CHECK(0 == result.code);
    CHECK(1 == effect.reads);
    CHECK(1 == effect.metadata_deletes);
    REQUIRE(1 == effect.predicates.size());
    REQUIRE(effect.predicates.front().has_value());
    CHECK(expected == *effect.predicates.front());
    CHECK(18 == effect.epoch);
}

TEST_CASE_METHOD(fixture, "Abort preserves uncertain outcomes and bounds known-conflict retries",
                 "[rgw][multipart][retirement]")
{
    SECTION("timeout") {
        effect.delete_status = -ETIMEDOUT;
        effect.failed_mutation = rgw::mutation_state::indeterminate;
    }
    SECTION("uncertain cancellation") {
        effect.delete_status = -ECANCELED;
        effect.failed_mutation = rgw::mutation_state::indeterminate;
    }
    SECTION("known failure") { effect.delete_status = -EIO; }
    SECTION("continuous part updates") {
        effect.publish_part_always = true;
        const auto result = abort();
        CHECK(-ECANCELED == result.code);
        CHECK(rgw::mutation_state::not_committed == result.mutation);
        CHECK(15 == effect.reads);
        CHECK(15 == effect.metadata_deletes);
        CHECK(effect.exists);
        return;
    }
    const auto result = abort();
    CHECK(effect.delete_status == result.code);
    CHECK(effect.failed_mutation == result.mutation);
    CHECK(1 == effect.reads);
    CHECK(1 == effect.metadata_deletes);
    CHECK(effect.exists);
}

TEST_CASE_METHOD(fixture, "Completion retries retirement and cleans a newly published orphan",
                 "[rgw][multipart][retirement]")
{
    multipart::multipart_complete_result completion;
    effect.publish_part_once = true;
    CHECK(0 == finish(completion));
    CHECK(1 == effect.reads);
    CHECK(1 == effect.part_reads);
    CHECK(2 == effect.metadata_deletes);
    CHECK(1 == effect.part_deletes);
    REQUIRE(effect.predicates.front().has_value());
    CHECK(0 == effect.predicates.front()->ver);
    CHECK_FALSE(effect.exists);
}

TEST_CASE_METHOD(fixture, "Completion stops when the metadata lock or class version is invalid",
                 "[rgw][multipart][retirement]")
{
    multipart::multipart_complete_result completion;
    SECTION("lock lost") {
        effect.lock_owned = false;
        CHECK(-ERR_INTERNAL_ERROR == finish(completion));
        CHECK(0 == effect.metadata_deletes);
    }
    SECTION("invalid version attribute") {
        effect.corrupt_version = true;
        CHECK(-EIO == finish(completion));
        CHECK(effect.exists);
    }
    SECTION("no new part") {
        CHECK(0 == finish(completion));
        CHECK(0 == effect.reads);
        CHECK(1 == effect.metadata_deletes);
    }
}

TEST_CASE_METHOD(fixture, "Native SAL deletion preserves zero only for multipart metadata",
                 "[rgw][multipart][retirement]")
{
    librados::Rados client;
    REQUIRE(0 == client.init_with_context(&context));
    rgw::sal::RadosStore store {neorados::RADOS::make_with_librados(client)};
    auto *backend = new RGWRados;
    backend->set_context(&context);
    store.setRados(backend);
    rgw::sal::RadosBucket target_bucket {&store, bucket};
    RGWObjVersionTracker version;
    effect.capture_only = true;
    auto check = [&](rgw_obj_key key, RGWObjVersionTracker *tracker, bool predicate) {
        rgw::sal::RadosObject object {&store, key, &target_bucket};
        CHECK(0 == object.delete_object(&dpp, null_yield,
            rgw::sal::FLAG_PREVENT_VERSIONING, nullptr, tracker));
        REQUIRE_FALSE(effect.predicates.empty());
        CHECK(predicate == effect.predicates.back().has_value());
    };
    check({"key.2~upload.meta", {}, RGW_OBJ_NS_MULTIPART}, &version, true);
    check({"key.2~upload.1", {}, RGW_OBJ_NS_MULTIPART}, &version, false);
    check({"ordinary.meta"}, &version, false);
    check({"key.2~upload.meta", {}, RGW_OBJ_NS_MULTIPART}, nullptr, false);
    version.read_version = {9, "existing"};
    check({"ordinary"}, &version, true);
}

TEST_CASE_METHOD(fixture, "Native increment replies return the stored server version",
                 "[cls][version][increment-reply]")
{
    // OSD attribute reads see the original object, not writes staged in this operation.
    effect.read_original_version = true;
    effect.original_version = effect.version;
    cls_version_inc_op request;
    bytes input, output;
    encode(request, input);
    // The native typed write interface can capture the method's existing reply codec.
    bytes wire_reply;
    librados::ObjectWriteOperation operation;
    operation.exec(cls::version::method::inc_read, input, &wire_reply, nullptr);
    CHECK(1 == operation.size());
    REQUIRE(0 == increment_read_version(&effect, &input, &output));
    cls_version_read_ret reply;
    auto position = output.cbegin();
    decode(reply, position);
    CHECK(position.end());
    REQUIRE(effect.version.has_value());
    CHECK(reply.objv.compare(&*effect.version));
    CHECK_FALSE(reply.objv.tag.empty());
    CHECK(2 == reply.objv.ver);
    CHECK(1 == effect.generated_versions);

    const auto incarnation = reply.objv.tag;
    output.clear();
    effect.original_version = effect.version;
    REQUIRE(0 == increment_read_version(&effect, &input, &output));
    position = output.cbegin();
    decode(reply, position);
    CHECK(incarnation == reply.objv.tag);
    CHECK(3 == reply.objv.ver);
    CHECK(reply.objv.compare(&*effect.version));

    effect.version.reset();
    effect.original_version.reset();
    output.clear();
    REQUIRE(0 == increment_read_version(&effect, &input, &output));
    position = output.cbegin();
    decode(reply, position);
    CHECK(incarnation != reply.objv.tag);
    CHECK(2 == effect.generated_versions);
    CHECK(2 == reply.objv.ver);
    CHECK(reply.objv.compare(&*effect.version));
}

TEST_CASE_METHOD(fixture, "Native increment replies preserve conditional and failure outcomes",
                 "[cls][version][increment-reply]")
{
    effect.version = obj_version {7, "stored-incarnation"};
    cls_version_inc_op request;
    obj_version_cond condition;
    condition.cond = VER_COND_EQ;
    condition.ver = *effect.version;
    request.conds.push_back(condition);
    int expected = 0;
    bool malformed = false;
    SECTION("A matching native predicate") {}
    SECTION("A mismatched native predicate") {
        ++request.conds.front().ver.ver;
        expected = -ECANCELED;
    }
    SECTION("A failed attribute write") {
        effect.version_write_status = expected = -ENOSPC;
    }
    SECTION("A malformed native request") { malformed = true; expected = -EINVAL; }
    SECTION("An unreadable native version") { effect.corrupt_version = true; expected = -EIO; }
    bytes input, output;
    if (malformed) {
        input.append("x");
    } else {
        encode(request, input);
    }
    const auto body = effect.body;
    const auto attrs = effect.attrs;
    CHECK(expected == increment_read_version(&effect, &input, &output));
    CHECK((expected ? 7 : 8) == effect.version->ver);
    CHECK("stored-incarnation" == effect.version->tag);
    CHECK(body.contents_equal(effect.body));
    CHECK(attrs == effect.attrs);
    if (expected) {
        CHECK(0 == output.length());
        return;
    }
    cls_version_read_ret reply;
    auto position = output.cbegin();
    decode(reply, position);
    CHECK(position.end());
    CHECK(reply.objv.compare(&*effect.version));
}

TEST_CASE_METHOD(fixture, "Existing native increments retain empty replies",
                 "[cls][version][increment-reply][compatibility]")
{
    cls_version_inc_op request;
    bytes input, output;
    encode(request, input);
    REQUIRE(0 == increment_version(&effect, &input, &output));
    CHECK(0 == output.length());
    REQUIRE(effect.version.has_value());
    CHECK(2 == effect.version->ver);
    CHECK(1 == effect.generated_versions);
}

TEST_CASE("Native metadata reservations return the committed server incarnation", "[rgw][multipart][reservation]")
{
    fixture state;
    effect.exists = false;
    effect.reserving = true;
    auto allocated = multipart::reserve_multipart_metadata(
        state.dpp, state.rados, state.bucket, state.upload, null_yield);
    effect.reserving = false;
    REQUIRE(allocated.has_value());
    CHECK(2 == allocated->ver);
    CHECK_FALSE(allocated->tag.empty());
    CHECK(*allocated == *effect.version);
    CHECK(0 == effect.body.length());
    CHECK(effect.attrs.contains(multipart::metadata_reservation_attribute));
    CHECK(1 == effect.reservation_submissions);
}

TEST_CASE("Native reservations never adopt an existing body or an unacknowledged reply", "[rgw][multipart][reservation]")
{
    fixture state;
    int expected = -EEXIST;
    const auto previous = effect.body.to_str();
    SECTION("Exclusive allocation cannot replace an existing body") {}
    SECTION("A generated reply does not replace the complete write acknowledgement") {
        effect.exists = false;
        effect.reservation_status = expected = -ETIMEDOUT;
    }
    SECTION("A malformed committed reply cannot grant an initialization predicate") {
        effect.exists = false;
        effect.corrupt_reservation_reply = true;
        expected = -EIO;
    }
    effect.reserving = true;
    const auto result = multipart::reserve_multipart_metadata(
        state.dpp, state.rados, state.bucket, state.upload, null_yield);
    effect.reserving = false;
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    if (-EEXIST == expected) {
        CHECK(previous == effect.body.to_str());
    }
    if (-ETIMEDOUT == expected) {
        CHECK(effect.exists);
        CHECK(0 == effect.body.length());
        CHECK(0 < effect.reservation_response.length());
    }
}

TEST_CASE("Captured initialization predicates reject later versions and incarnations", "[rgw][multipart][reservation]")
{
    fixture state;
    effect.exists = false;
    effect.reserving = true;
    auto first = multipart::reserve_multipart_metadata(
        state.dpp, state.rados, state.bucket, state.upload, null_yield);
    effect.reserving = false;
    REQUIRE(first.has_value());
    SECTION("An active class-version fence invalidates the delayed initializer") {
        cls_version_inc_op request;
        bytes input;
        bytes output;
        encode(request, input);
        REQUIRE(0 == increment_version(&effect, &input, &output));
    }
    SECTION("A missing metadata object cannot satisfy its old predicate") {
        effect.exists = false;
        effect.version.reset();
    }
    SECTION("A replayed allocator creates only a new unusable incarnation") {
        effect.exists = false;
        effect.reserving = true;
        auto recreated = multipart::reserve_multipart_metadata(
            state.dpp, state.rados, state.bucket, state.upload, null_yield);
        effect.reserving = false;
        REQUIRE(recreated.has_value());
        CHECK(2 == recreated->ver);
        CHECK(first->tag != recreated->tag);
        CHECK(0 == effect.body.length());
        CHECK(effect.attrs.contains(multipart::metadata_reservation_attribute));
    }
    librados::ObjectWriteOperation initialize;
    cls_version_check(initialize, *first, VER_COND_EQ);
    CHECK(-ECANCELED == effect.condition_status);
}

TEST_CASE("Unusable metadata reservations cannot appear as uploads or clear pending work", "[rgw][multipart][reservation][listing]")
{
    fixture state;
    effect.attrs[multipart::metadata_reservation_attribute].append("\1", 1);
    bool contradictory = false;
    SECTION("An empty reservation has no upload body") { effect.body.clear(); }
    SECTION("A reservation flag beside a usable body is rejected") { contradictory = true; }
    const auto upload = state.read_upload();
    REQUIRE_FALSE(upload.has_value());
    CHECK((contradictory ? -EIO : -ERR_NO_SUCH_UPLOAD) == upload.error());

    state.bucket.layout.logs.emplace_back().layout.type = rgw::BucketLogType::FIFO;
    rgw_bucket_dir_entry listed;
    const auto metadata = multipart::multipart_metadata_object(state.bucket, state.upload);
    metadata.key.get_index_key(&listed.key);
    rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_INITIALIZE;
    listed.pending_map.emplace("initialize", pending);
    auto observed = listed;
    bytes suggestions;
    rgw_bucket_entry_ver index_version;
    index_version.pool = 9;
    index_version.epoch = 1;
    const auto status = SALAD_RETIREMENT_CHECK_DISK(&state.rados, &state.dpp, state.bucket,
        index_version, listed, observed, suggestions, null_yield, false, std::nullopt);
    CHECK((contradictory ? -EIO : -ENOENT) == status);
    CHECK(0 == suggestions.length());
    REQUIRE(1 == listed.pending_map.size());
    CHECK(CLS_RGW_OP_INITIALIZE == listed.pending_map.begin()->second.op);
}
