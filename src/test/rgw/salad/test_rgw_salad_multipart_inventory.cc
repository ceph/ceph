#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <stop_token>
#include <string>
#include <system_error>
#include <utility>
#include <variant>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_multipart_index.h"
#include "driver/rados/rgw_multipart_inventory.h"
#include "driver/rados/rgw_multipart_observation.h"
#include "driver/rados/rgw_rados.h"
#include "osd/osd_types.h"

namespace multipart = rgw::multipart;

namespace {

struct projection_effect final {
    std::int64_t pool_id = 73;
    std::string pool_namespace = "index-namespace";
    std::map<int, std::string> objects {{0, "index.0"}};
    std::vector<std::uint64_t> epochs {19};
    unsigned opens = 0;
    int open_status = 0;
    std::function<void()> after_open;
    int read_status = 0;
    unsigned operations = 0;
    std::map<std::string, ceph::buffer::list> *preflight_output = nullptr;
    ceph::buffer::list *preflight_header_output = nullptr;
    int *preflight_header_status = nullptr;
    std::map<std::string, ceph::buffer::list> preflight_headers;
    std::map<std::string, rgw_bucket_dir_header> headers;
    int *preflight_method_status = nullptr;
    int preflight_status = 0;
    int preflight_method_error = 0;
    std::map<std::string, ceph::buffer::list> preflight_raw;
    std::vector<std::string> preflight_objects;
    bool malformed_wire = false;
    using primary_request = cls::rgw::multipart_projection_request;
    using reverse_request = cls::rgw::multipart_candidates_request;
    std::variant<primary_request, reverse_request> staged;
    std::unique_ptr<librados::ObjectOperationCompletion> completion;
    std::unique_ptr<librados::ObjectOperationCompletion> admission_completion;
    cls::rgw::multipart_admission_request admission_request;
    std::map<std::string, cls::rgw::multipart_admission_record> admissions;
    std::vector<std::pair<std::string, cls::rgw::multipart_admission_request>> admission_reads;
    std::vector<std::pair<std::string, cls::rgw::multipart_admission_record>> admission_writes;
    std::optional<cls::rgw::multipart_admission_record> transition;
    std::optional<cls::rgw::multipart_projection_seal_request> seal;
    std::optional<std::uint64_t> reported_epoch;
    std::vector<std::string> seals;
    std::string layout_method;
    ceph::buffer::list layout_input;
    std::vector<std::pair<std::string, std::string>> layout_writes;
    int layout_status = 0;
    ceph::buffer::list *transition_output = nullptr;
    int *transition_method_status = nullptr;
    int transition_status = 0;
    int transition_method_error = 0;
    bool commit_transition_on_error = false;
    bool malformed_transition = false;
    std::stop_source *cancel_at_transition = nullptr;
    int pool_open_status = 0;
    std::vector<std::int64_t> opened_pool_ids;
    std::vector<std::string> selected_namespaces;
    std::vector<std::pair<std::string, primary_request>> primary_reads;
    std::vector<std::pair<std::string, reverse_request>> reverse_reads;
    std::vector<std::pair<std::string, std::uint64_t>> epoch_checks;
    std::function<void(cls::rgw::multipart_projection_reply&)> alter_primary;
    std::function<void(cls::rgw::multipart_candidates_reply&)> alter_reverse;
    std::stop_source *cancel_at_read = nullptr;
    std::function<void()> after_read;
};

struct control_effect final {
    bool exists = false;
    ceph::buffer::list body;
    std::uint64_t epoch = 1;
    unsigned reads = 0;
    unsigned writes = 0;
    int read_status = 0;
    int write_status = 0;
    bool commit_on_error = false;
    std::optional<std::uint64_t> reported_size;
    bool create = false;
    bool existence_guard = false;
    std::optional<std::uint64_t> expected_epoch;
    ceph::buffer::list proposed;
    std::function<void(const ceph::buffer::list&)> before_write;
    std::stop_source *cancel_on_commit = nullptr;
};

struct native_effect final {
    rgw_pool pool {"metadata-pool", "zone-namespace"};
    std::int64_t pool_id = 42;
    std::optional<rgw_pool> enumeration_pool;
    std::optional<std::int64_t> enumeration_pool_id;
    std::string cluster = "native-cluster";
    rgw_pool active_pool {"metadata-pool", "zone-namespace"};
    std::int64_t active_pool_id = 42;
    control_effect control;
    const librados::IoCtx *control_ioctx = nullptr;
    projection_effect projection;
    std::vector<std::string> objects;
    std::size_t offset = 0;
    std::string initial_cursor;
    unsigned mappings = 0;
    unsigned opens = 0;
    unsigned enumerations = 0;
    unsigned pages = 0;
    int resolve_status = 0;
    int page_status = 0;
    bool bad_projection = false;
    bool unfiltered = false;
    bool no_progress = false;
    bool throw_on_begin = false;
    std::stop_source *cancellation = nullptr;
    std::stop_source *cancel_at_begin = nullptr;
    std::map<std::string, rgw_bucket_dir_entry> primaries;
    unsigned index_reads = 0;
    int index_status = 0;
    int publication_status = 0;
    std::vector<std::string> published;
    std::vector<std::optional<rgw_bucket_dir_entry>> observed_indexes;
    std::function<void(rgw_cls_bi_entry&)> alter_index;
    std::function<void(std::expected<std::optional<rgw_bucket_dir_entry>, int>&)> alter_publication;
    std::stop_source *cancel_at_index = nullptr;
    std::stop_source *cancel_at_publication = nullptr;
};

native_effect effect;

auto cursor_at(const std::size_t offset, const std::optional<std::int64_t> pool_id = {}) -> ::librados::ObjectCursor
{
    hobject_t object;
    object.oid = object_t {std::to_string(offset)};
    object.pool = pool_id.value_or(effect.active_pool_id);
    std::ostringstream text;
    text << object;
    ::librados::ObjectCursor cursor;
    REQUIRE(cursor.from_str(text.str()));
    return cursor;
}

struct fixture final {
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    RGWSI_BucketIndex_RADOS index {&context};
    RGWBucketInfo bucket;
    rgw_rados_ref control;
    std::optional<multipart::metadata_inventory_scope> selected_source;

    fixture()
    {
        effect = {};
        rados.set_context(&context);
        rados.svc.bi_rados = &index;
        bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
        bucket.bucket.marker = "native_marker";
        control.obj = rgw_raw_obj {rgw_pool {"control-pool", "control-namespace"}, "inventory-control"};
        effect.control_ioctx = &control.ioctx;
        REQUIRE(0 == context._conf.set_val("rgw_bucket_index_max_aio", "2"));
    }

    auto physical(const std::string& key, const std::string& id) const -> std::string
    {
        const auto metadata = multipart::multipart_metadata_object(bucket, RGWMPObj {key, id});
        std::string oid, locator;
        get_obj_bucket_and_oid_loc(metadata, oid, locator);
        return oid;
    }

    auto page(const std::uint32_t maximum = 2,
              const std::optional<multipart::metadata_inventory_position> position = std::nullopt,
              const std::stop_token cancellation_token = {})
    {
        return multipart::read_metadata_inventory(
            selected_source ? std::optional {std::cref(*selected_source)} : std::nullopt,
            dpp, rados, bucket, position ? std::optional {std::cref(*position)} : std::nullopt,
            maximum, cancellation_token);
    }

    auto backfill(const std::uint32_t maximum = 2,
                  const std::optional<multipart::metadata_inventory_position> position = std::nullopt,
                  const std::stop_token cancellation_token = {}, const std::uint32_t attempts = 3)
    {
        return multipart::backfill_metadata_inventory(
            selected_source ? std::optional {std::cref(*selected_source)} : std::nullopt,
            dpp, rados, bucket, position ? std::optional {std::cref(*position)} : std::nullopt,
            maximum, attempts, null_yield, cancellation_token);
    }

    auto begin(const std::span<const multipart::metadata_inventory_scope> historical = {},
               const std::stop_token cancellation_token = {})
    {
        return multipart::begin_metadata_inventory(
            dpp, rados, bucket, control, historical, null_yield, cancellation_token);
    }

    auto advance(const std::uint32_t maximum = 2, const std::stop_token cancellation_token = {},
                 const std::uint32_t attempts = 3)
    {
        return multipart::advance_metadata_inventory(
            dpp, rados, bucket, control, maximum, attempts, null_yield, cancellation_token);
    }

    auto inspect(const std::stop_token cancellation_token = {})
    {
        return multipart::inspect_metadata_inventory(dpp, rados, bucket, control, null_yield,
                                                     cancellation_token);
    }

    auto project(const std::uint32_t maximum = 2, const std::uint32_t bytes = 1024,
                 const std::stop_token cancellation_token = {})
    {
        return multipart::advance_metadata_projection(
            dpp, rados, bucket, control, maximum, bytes, null_yield, cancellation_token);
    }

    auto quiesce(const std::stop_token cancellation_token = {})
    {
        return multipart::quiesce_metadata_inventory(
            dpp, rados, bucket, control, null_yield, cancellation_token);
    }

    int preflight()
    {
        const auto result = multipart::check_multipart_admission(dpp, rados, bucket, null_yield);
        return result ? 0 : result.error();
    }

    auto protect(const std::stop_token cancellation_token = {})
    {
        return multipart::protect_metadata_inventory(
            dpp, rados, bucket, control, null_yield, cancellation_token);
    }

    auto activate(const std::stop_token cancellation_token = {})
    {
        return multipart::activate_metadata_inventory(
            dpp, rados, bucket, control, null_yield, cancellation_token);
    }

    void protect_closed()
    {
        audit_closed();
        auto run = protect(); REQUIRE(run.has_value());
        while (run->projection->pass != multipart::metadata_projection_pass::protected_protocol) {
            run = protect(); REQUIRE(run.has_value());
        }
    }

    void audit_closed()
    {
        close_admissions();
        REQUIRE(advance().has_value());
        auto run = project();
        REQUIRE(run.has_value());
        for (unsigned step = 0; !run->projection->finished() && step < 32; ++step) {
            run = project(); REQUIRE(run.has_value());
        }
        REQUIRE(run->projection->finished());
    }

    auto release(const std::stop_token cancellation_token = {})
    {
        return multipart::release_metadata_inventory(
            dpp, rados, bucket, control, null_yield, cancellation_token);
    }

    void close_admissions()
    {
        REQUIRE(begin().has_value());
        auto run = quiesce();
        REQUIRE(run.has_value());
        while (!run->projection->quiesced()) {
            run = quiesce();
            REQUIRE(run.has_value());
        }
    }

    void prepare_admission()
    {
        REQUIRE(begin().has_value());
        REQUIRE(quiesce().has_value()); // Physical cleanup plan.
        REQUIRE(quiesce().has_value()); // Durable native revision precondition.
    }

    void finish_sources()
    {
        REQUIRE(begin().has_value());
        const auto done = advance();
        REQUIRE(done.has_value());
        REQUIRE(done->finished());
    }

    void prepare_epoch_checks(const unsigned count, const bool quiesced = false)
    {
        bucket.layout.current_index.layout.normal.num_shards = count;
        auto& native = effect.projection;
        native.objects.clear(); native.epochs.clear();
        for (unsigned ordinal = 0; ordinal < count; ++ordinal) {
            native.objects.emplace(ordinal, "index." + std::to_string(ordinal));
            native.epochs.push_back(19 + 10 * ordinal);
        }
        if (quiesced) {
            close_admissions(); REQUIRE(advance().has_value());
        } else {
            finish_sources();
        }
        for (unsigned pass = 0; pass < 2 * count; ++pass) { REQUIRE(project().has_value()); }
        const auto run = inspect();
        REQUIRE(run.has_value());
        REQUIRE(run->projection.has_value());
        REQUIRE(multipart::metadata_projection_pass::epochs == run->projection->pass);
    }

    auto primary(const std::string& key, const std::string& id) -> rgw_bucket_dir_entry&
    {
        const auto metadata = multipart::multipart_metadata_object(bucket, RGWMPObj {key, id});
        auto& entry = effect.primaries[metadata.key.get_index_key_name()];
        metadata.key.get_index_key(&entry.key);
        entry.exists = true;
        entry.ver.pool = effect.pool_id;
        entry.ver.epoch = 12;
        entry.meta.mtime = ceph::real_time {ceph::real_clock::duration {13}};
        return entry;
    }
};

} // anonymous namespace

extern "C" int SALAD_INVENTORY_OPEN(
    RGWSI_BucketIndex_RADOS *, const DoutPrefixProvider *, const RGWBucketInfo&,
    std::optional<int> shard_id, const rgw::bucket_index_layout_generation&,
    librados::IoCtx *, std::map<int, std::string> *objects, std::map<int, std::string> *instances)
{
    auto& native = effect.projection;
    ++native.opens;
    CHECK_FALSE(shard_id);
    CHECK(nullptr == instances);
    *objects = native.objects;
    effect.active_pool_id = native.pool_id;
    if (auto callback = std::exchange(native.after_open, {})) { callback(); }
    return native.open_status;
}

extern "C" auto SALAD_INVENTORY_NAMESPACE(const librados::IoCtx *pool) -> std::string
{
    if (pool == effect.control_ioctx) { return "control-namespace"; }
    return effect.projection.pool_namespace;
}

extern "C" int SALAD_INVENTORY_POOL_OPEN(librados::Rados *, const std::int64_t pool, librados::IoCtx&)
{
    effect.projection.opened_pool_ids.push_back(pool);
    effect.active_pool_id = pool;
    return effect.projection.pool_open_status;
}

extern "C" void SALAD_INVENTORY_SET_NAMESPACE(librados::IoCtx *, const std::string& space)
{
    effect.projection.selected_namespaces.push_back(space);
}

extern "C" void SALAD_INVENTORY_EXEC_WRITE(
    librados::ObjectOperation *, const char *class_name, const char *method,
    ceph::buffer::list& input, ceph::buffer::list *output, int *status)
{
    CHECK("rgw" == std::string_view {class_name});
    auto& native = effect.projection;
    REQUIRE_FALSE(native.transition.has_value());
    REQUIRE_FALSE(native.seal.has_value());
    auto position = input.cbegin();
    if (std::string_view {method} == "bucket_seal_multipart_projection") {
        decode(native.seal.emplace(), position);
    } else {
        CHECK("bucket_set_multipart_admission" == std::string_view {method});
        decode(native.transition.emplace(), position);
    }
    CHECK(position.end());
    native.transition_output = output;
    native.transition_method_status = status;
}

extern "C" void SALAD_INVENTORY_EXEC_LAYOUT(
    librados::ObjectOperation *, const char *class_name, const char *method, ceph::buffer::list& input)
{
    CHECK("rgw" == std::string_view {class_name});
    auto& native = effect.projection;
    CHECK(native.layout_method.empty());
    native.layout_method = method;
    native.layout_input = input;
}

extern "C" int SALAD_INVENTORY_AIO_WRITE(
    librados::IoCtx *, const std::string& object, librados::AioCompletion *completion,
    librados::ObjectWriteOperation *, int flags, const jspan_context *)
{
    CHECK(0 == flags);
    REQUIRE(std::exchange(effect.control.existence_guard, false));
    auto& native = effect.projection;
    auto method = std::exchange(native.layout_method, {});
    native.layout_writes.emplace_back(object, method);
    if (method == "bucket_require_multipart_protocol" || method == "bucket_require_multipart_listing") {
        CHECK(0 == native.layout_input.length());
    } else {
        CHECK("set_bucket_multipart_resharding" == method);
        auto input = native.layout_input.cbegin();
        cls_rgw_set_bucket_resharding_op request;
        decode(request, input);
        CHECK(cls_rgw_reshard_status::IN_LOGRECORD == request.entry.reshard_status);
        CHECK(input.end());
    }
    native.layout_input.clear();
    rgw_complete_aio_completion(completion, native.layout_status);
    return 0;
}

extern "C" void SALAD_INVENTORY_OMAP_HEADER(
    librados::ObjectReadOperation *, ceph::buffer::list *header, int *status)
{
    auto& native = effect.projection;
    REQUIRE(nullptr == native.preflight_header_output);
    native.preflight_header_output = header;
    native.preflight_header_status = status;
}

extern "C" void SALAD_INVENTORY_OMAP(
    librados::ObjectReadOperation *, const std::set<std::string>& keys,
    std::map<std::string, ceph::buffer::list> *values, int *status)
{
    CHECK((keys == std::set<std::string> {std::string {cls::rgw::multipart_admission_prefix} + "state"}));
    auto& native = effect.projection;
    REQUIRE(nullptr == native.preflight_output);
    native.preflight_output = values;
    native.preflight_method_status = status;
}

extern "C" int SALAD_INVENTORY_AIO(
    librados::IoCtx *, const std::string& object, librados::AioCompletion *completion,
    librados::ObjectReadOperation *, int flags, ceph::buffer::list *)
{
    CHECK(0 == flags);
    auto& native = effect.projection;
    REQUIRE(nullptr != native.preflight_output);
    auto *values = std::exchange(native.preflight_output, nullptr);
    auto *status = std::exchange(native.preflight_method_status, nullptr);
    *status = native.preflight_method_error;
    auto *header = std::exchange(native.preflight_header_output, nullptr);
    auto *header_status = std::exchange(native.preflight_header_status, nullptr);
    REQUIRE(nullptr != header); REQUIRE(nullptr != header_status);
    *header_status = 0;
    if (const auto encoded = native.preflight_headers.find(object); encoded != native.preflight_headers.end()) {
        *header = encoded->second;
    } else { encode(native.headers[object], *header); }
    native.preflight_objects.push_back(object);
    const auto key = std::string {cls::rgw::multipart_admission_prefix} + "state";
    if (const auto raw = native.preflight_raw.find(object); raw != native.preflight_raw.end()) {
        values->emplace(key, raw->second);
    } else if (const auto record = native.admissions.find(object);
               record != native.admissions.end() && record->second.revision) {
        encode(record->second, (*values)[key]);
    }
    rgw_complete_aio_completion(completion, native.preflight_status);
    return 0;
}

extern "C" void SALAD_INVENTORY_EXEC(
    librados::ObjectOperation *, const char *class_name, const char *method,
    ceph::buffer::list& input, librados::ObjectOperationCompletion *completion)
{
    CHECK("rgw" == std::string_view {class_name});
    auto& native = effect.projection;
    auto position = input.cbegin();
    if (std::string_view {method} == "bucket_get_multipart_admission") {
        REQUIRE_FALSE(native.admission_completion);
        native.admission_completion.reset(completion);
        decode(native.admission_request, position);
        CHECK(position.end());
        return;
    }
    REQUIRE_FALSE(native.completion);
    native.completion.reset(completion);
    if (std::string_view {method} == "bucket_check_multipart_projection") {
        projection_effect::primary_request request;
        decode(request, position);
        native.staged = std::move(request);
    } else {
        REQUIRE("bucket_list_multipart_candidates" == std::string_view {method});
        projection_effect::reverse_request request;
        decode(request, position);
        native.staged = std::move(request);
    }
    CHECK(position.end());
}

extern "C" int SALAD_INVENTORY_READ(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string& object,
    librados::ObjectReadOperation&& operation, ceph::buffer::list *output,
    optional_yield, int flags, const jspan_context *, std::uint64_t *)
{
    CHECK(0 == operation.size());
    CHECK(nullptr == output);
    CHECK(0 == flags);
    auto& native = effect.projection;
    const auto expected = std::exchange(effect.control.expected_epoch, std::nullopt);
    const auto exists = std::exchange(effect.control.existence_guard, false);
    REQUIRE((expected || native.completion || native.admission_completion));
    ++native.operations;
    auto status = native.read_status;
    if (expected) {
        REQUIRE(exists);
        CHECK_FALSE(native.completion);
        CHECK_FALSE(native.admission_completion);
        native.epoch_checks.emplace_back(object, *expected);
        const auto found = std::ranges::find(native.objects, object,
            [](const auto& pair) -> const std::string& { return pair.second; });
        REQUIRE(found != native.objects.end());
        const auto actual = native.epochs.at(found->first);
        if (status >= 0 && *expected < actual) { status = -ERANGE; }
        if (status >= 0 && *expected > actual) { status = -EOVERFLOW; }
    } else {
        CHECK_FALSE(exists);
    }
    if (native.admission_completion) {
        const auto& record = native.admissions[object];
        const auto& request = native.admission_request;
        native.admission_reads.emplace_back(object, request);
        if (!request.owner.empty() && (!record.closed || record.owner != request.owner ||
                                       record.revision != request.revision)) {
            status = -ESTALE;
        }
        ceph::buffer::list body;
        encode(record, body);
        if (native.malformed_wire) { body.clear(); }
        auto callback = std::move(native.admission_completion);
        callback->handle_completion(status, body);
    }
    if (!native.completion) {
        if (native.cancel_at_read) { native.cancel_at_read->request_stop(); }
        if (auto callback = std::exchange(native.after_read, {})) { callback(); }
        return status;
    }
    const auto found = std::ranges::find(native.objects, object,
        [](const auto& pair) -> const std::string& { return pair.second; });
    REQUIRE(found != native.objects.end());
    const auto epoch = native.epochs.at(found->first);
    ceph::buffer::list body;
    std::visit([&](const auto& request) {
        if (request.expected_epoch && request.expected_epoch != epoch) { status = -ESTALE; }
        using request_type = std::decay_t<decltype(request)>;
        if constexpr (std::same_as<request_type, projection_effect::primary_request>) {
            native.primary_reads.emplace_back(object, request);
            cls::rgw::multipart_projection_reply reply {.epoch = epoch};
            if (native.alter_primary) { native.alter_primary(reply); }
            encode(reply, body);
        } else {
            native.reverse_reads.emplace_back(object, request);
            cls::rgw::multipart_candidates_reply reply {.epoch = epoch};
            if (native.alter_reverse) { native.alter_reverse(reply); }
            encode(reply, body);
        }
    }, native.staged);
    if (native.malformed_wire) { body.clear(); }
    auto callback = std::move(native.completion);
    callback->handle_completion(status, body);
    if (native.cancel_at_read) { native.cancel_at_read->request_stop(); }
    if (auto callback = std::exchange(native.after_read, {})) { callback(); }
    return status;
}

// Native I/O is controlled; native cursor/OID/name codecs execute unchanged.
extern "C" bool SALAD_INVENTORY_RAW(
    RGWRados *, const rgw_placement_rule&, const rgw_obj& metadata, rgw_raw_obj *raw)
{
    CHECK(metadata.is_in_extra_data());
    CHECK(RGW_OBJ_NS_MULTIPART == metadata.key.ns);
    get_obj_bucket_and_oid_loc(metadata, raw->oid, raw->loc);
    raw->pool = effect.pool;
    ++effect.mappings;
    if (effect.bad_projection && 1 < effect.mappings) {
        raw->oid.append("different mapping");
    }
    return true;
}

extern "C" int SALAD_INVENTORY_FSID(::librados::Rados *, std::string *cluster)
{
    *cluster = effect.cluster;
    return 0;
}

extern "C" int SALAD_INVENTORY_REF(
    RGWRados *, const DoutPrefixProvider *, rgw_raw_obj raw, rgw_rados_ref *reference)
{
    ++effect.opens;
    effect.active_pool = raw.pool;
    if (raw.pool == effect.pool) {
        effect.active_pool_id = effect.pool_id;
    } else {
        REQUIRE(effect.enumeration_pool.has_value());
        CHECK(*effect.enumeration_pool == raw.pool);
        effect.active_pool_id = effect.enumeration_pool_id.value_or(effect.pool_id);
    }
    reference->obj = std::move(raw);
    return effect.resolve_status;
}

extern "C" std::int64_t SALAD_INVENTORY_POOL(::librados::IoCtx *pool)
{
    if (pool == effect.control_ioctx) { return 53; }
    return effect.active_pool_id;
}

extern "C" auto SALAD_INVENTORY_BEGIN(::librados::IoCtx *) -> ::librados::ObjectCursor
{
    return cursor_at(0);
}

extern "C" auto SALAD_INVENTORY_OBJECTS(
    ::librados::IoCtx *, const ::librados::ObjectCursor& cursor,
    const ceph::buffer::list& filter) -> ::librados::NObjectIterator
{
    ++effect.enumerations;
    CHECK(0 == filter.length());
    effect.initial_cursor = cursor.to_str();
    if (effect.throw_on_begin) {
        throw std::system_error {std::make_error_code(std::errc::resource_unavailable_try_again)};
    }
    hobject_t object;
    REQUIRE(object.parse(cursor.to_str()));
    const auto& position = object.oid.name;
    const auto decoded = std::from_chars(position.data(), position.data() + position.size(), effect.offset);
    REQUIRE(std::errc {} == decoded.ec);
    if (effect.cancel_at_begin) {
        effect.cancel_at_begin->request_stop();
    }
    return {};
}

extern "C" int SALAD_INVENTORY_PAGE(
    RGWRados *, const DoutPrefixProvider *, const std::string& prefix, const int maximum,
    RGWListRawObjsCtx& context, std::list<std::string>& objects, bool *more)
{
    REQUIRE(context.initialized);
    ++effect.pages;
    if (effect.page_status) {
        return effect.page_status;
    }
    unsigned visited = 0;
    while (effect.objects.size() > effect.offset && static_cast<unsigned>(maximum) > visited) {
        const auto& oid = effect.objects[effect.offset++];
        ++visited;
        if (effect.unfiltered || oid.starts_with(prefix)) {
            objects.push_back(oid);
        }
    }
    *more = effect.objects.size() > effect.offset;
    if (effect.cancellation) {
        effect.cancellation->request_stop();
    }
    return objects.size();
}

extern "C" auto SALAD_INVENTORY_CURSOR(RGWRados *, RGWListRawObjsCtx&) -> std::string
{
    return effect.no_progress ? effect.initial_cursor : cursor_at(effect.offset).to_str();
}

extern "C" int SALAD_INVENTORY_INDEX(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, const rgw_obj& metadata,
    const BIIndexType type, rgw_cls_bi_entry *stored, optional_yield)
{
    CHECK(BIIndexType::Plain == type);
    CHECK(metadata.is_in_extra_data());
    ++effect.index_reads;
    if (effect.cancel_at_index) {
        effect.cancel_at_index->request_stop();
    }
    if (effect.index_status) {
        return effect.index_status;
    }
    const auto key = metadata.key.get_index_key_name();
    const auto found = effect.primaries.find(key);
    if (std::end(effect.primaries) == found) {
        return -ENOENT;
    }
    stored->type = type;
    stored->idx = key;
    encode(found->second, stored->data);
    if (effect.alter_index) {
        effect.alter_index(*stored);
    }
    return 0;
}

// The inventory and page coordinator execute; freezing/publication have their
// own native-effect tests in test_rgw_salad_multipart_observation.cc.
extern "C" auto SALAD_INVENTORY_PUBLISH(
    const multipart::metadata_inventory_scope& source,
    const DoutPrefixProvider&, RGWRados&, const RGWBucketInfo& bucket, const RGWMPObj& upload,
    const std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
    const std::uint32_t attempts, optional_yield, const std::stop_token cancellation_token)
    -> std::expected<std::optional<rgw_bucket_dir_entry>, int>
{
    CHECK(3 == attempts);
    CHECK(source.cluster == effect.cluster);
    CHECK(source.pool == effect.active_pool);
    CHECK(source.pool_id == effect.active_pool_id);
    CHECK(source.bucket_key == bucket.bucket.get_key());
    if (cancellation_token.stop_requested()) {
        return std::unexpected {-ECANCELED};
    }
    effect.published.push_back(upload.get_key());
    effect.observed_indexes.push_back(index ? std::optional {index->get()} : std::nullopt);
    if (effect.publication_status) {
        return std::unexpected {effect.publication_status};
    }
    if (index && !index->get().pending_map.empty()) {
        return std::unexpected {-EAGAIN};
    }
    rgw_bucket_dir_entry entry;
    const auto metadata = multipart::multipart_metadata_object(bucket, upload);
    metadata.key.get_index_key(&entry.key);
    entry.exists = true;
    entry.multipart.emplace();
    entry.ver.pool = source.pool_id;
    entry.multipart_source_namespace = source.pool.ns;
    std::expected<std::optional<rgw_bucket_dir_entry>, int> result {std::move(entry)};
    if (effect.alter_publication) {
        effect.alter_publication(result);
    }
    if (effect.cancel_at_publication) {
        effect.cancel_at_publication->request_stop();
    }
    return result;
}

extern "C" int SALAD_INVENTORY_STAT(
    RGWRados *, const DoutPrefixProvider *dpp, rgw_rados_ref& control, std::uint64_t *size,
    ceph::real_time *mtime, std::uint64_t *epoch, std::map<std::string, ceph::buffer::list> *attrs,
    ceph::buffer::list *body, RGWObjVersionTracker *version, optional_yield)
{
    CHECK("inventory-control" == control.obj.oid);
    CHECK(nullptr == mtime);
    CHECK(nullptr == attrs);
    CHECK(nullptr == version);
    auto& record = effect.control;
    ++record.reads;
    if (record.read_status) { return record.read_status; }
    if (!record.exists) { return -ENOENT; }
    *size = record.reported_size.value_or(record.body.length());
    *epoch = record.epoch;
    body->substr_of(record.body, 0, std::min<std::uint64_t>(
        record.body.length(), dpp->get_cct()->_conf->rgw_max_chunk_size));
    return 0;
}

extern "C" void SALAD_INVENTORY_CREATE(librados::ObjectWriteOperation *, const bool exclusive)
{
    REQUIRE(exclusive);
    effect.control.create = true;
}

extern "C" void SALAD_INVENTORY_EXISTS(librados::ObjectOperation *)
{
    effect.control.existence_guard = true;
}

extern "C" void SALAD_INVENTORY_EPOCH(librados::ObjectOperation *, const std::uint64_t epoch)
{
    effect.control.expected_epoch = epoch;
}

extern "C" void SALAD_INVENTORY_BODY(librados::ObjectWriteOperation *, const ceph::buffer::list& body)
{
    effect.control.proposed = body;
}

extern "C" int SALAD_INVENTORY_OPERATE(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string& object,
    librados::ObjectWriteOperation&& operation, optional_yield, int flags,
    const jspan_context *, std::uint64_t *epoch)
{
    auto& native = effect.projection;
    if (native.seal) {
        CHECK(librados::OPERATION_RETURNVEC == flags);
        REQUIRE(std::exchange(effect.control.existence_guard, false));
        const auto request = *std::exchange(native.seal, std::nullopt);
        auto *output = std::exchange(native.transition_output, nullptr);
        auto *method_status = std::exchange(native.transition_method_status, nullptr);
        native.seals.push_back(object);
        auto& record = native.admissions[object];
        auto& header = native.headers[object];
        const auto shard = object == "index.0" ? 0 : 1;
        auto& actual = native.epochs.at(shard);
        auto error = native.transition_method_error;
        const bool replay = record.source_protocol_required && header.multipart_ordered == request.ordered_listing &&
            record.revision == request.admission.revision + 1;
        if (!error && (!record.closed || record.owner != request.admission.owner ||
            (!replay && (record.revision != request.admission.revision || actual != request.expected_epoch)))) {
            error = -ESTALE;
        }
        *method_status = error;
        if ((!native.transition_status || native.commit_transition_on_error) && !error) {
            if (!record.source_protocol_required || (request.ordered_listing && !header.multipart_ordered)) {
                ++record.revision; record.source_protocol_required = true;
                header.multipart_ordered = header.multipart_ordered || request.ordered_listing;
            }
            actual += 7; // Native versions are opaque receipts, never logical revision + 1.
        }
        if (epoch) { *epoch = native.reported_epoch.value_or(actual); }
        if (!native.malformed_transition) { encode(record.revision, *output); }
        CHECK(output->length() <= 64); // The default native RETURNVEC bound.
        if (native.cancel_at_transition) { native.cancel_at_transition->request_stop(); }
        return native.transition_status;
    }
    if (native.transition) {
        CHECK(librados::OPERATION_RETURNVEC == flags);
        REQUIRE(std::exchange(effect.control.existence_guard, false));
        const auto request = *std::exchange(native.transition, std::nullopt);
        auto *output = std::exchange(native.transition_output, nullptr);
        auto *method_status = std::exchange(native.transition_method_status, nullptr);
        native.admission_writes.emplace_back(object, request);
        auto& record = native.admissions[object];
        auto error = native.transition_method_error;
        const bool repeated = record.owner == request.owner && record.closed == request.closed;
        if (!error && !repeated && request.revision != record.revision) { error = -ESTALE; }
        *method_status = error;
        if ((!native.transition_status || native.commit_transition_on_error) && !error) {
            if (!repeated) {
                record = {.revision = record.revision + 1, .owner = request.owner, .closed = request.closed,
                          .source_protocol_required = record.source_protocol_required};
            }
            // Even idempotent RDWR CLS calls advance the native user version.
            const auto found = std::ranges::find(native.objects, object,
                [](const auto& pair) -> const std::string& { return pair.second; });
            if (found != native.objects.end()) { ++native.epochs.at(found->first); }
        }
        if (!native.malformed_transition) { encode(record.revision, *output); }
        CHECK(output->length() <= 64);
        if (native.cancel_at_transition) { native.cancel_at_transition->request_stop(); }
        return native.transition_status;
    }
    CHECK(0 == flags);
    CHECK("inventory-control" == object);
    CHECK(0 == operation.size());
    auto& record = effect.control;
    ++record.writes;
    const auto create = std::exchange(record.create, false);
    const auto exists = std::exchange(record.existence_guard, false);
    const auto expected = std::exchange(record.expected_epoch, std::nullopt);
    auto proposed = std::exchange(record.proposed, {});
    if (record.before_write) { record.before_write(proposed); }
    if (expected) {
        CHECK_FALSE(create);
        REQUIRE(exists);
        if (!record.exists) { return -ENOENT; }
        if (*expected < record.epoch) { return -ERANGE; }
        if (*expected > record.epoch) { return -EOVERFLOW; }
    } else {
        CHECK_FALSE(exists);
        REQUIRE(create);
        if (record.exists) { return -EEXIST; }
    }
    if (!record.write_status || record.commit_on_error) {
        record.body = std::move(proposed);
        record.exists = true;
        ++record.epoch;
        if (record.cancel_on_commit) { record.cancel_on_commit->request_stop(); }
    }
    return record.write_status;
}

TEST_CASE("Native metadata inventory advances filtered pages without consulting primary rows",
          "[rgw][multipart][inventory]")
{
    fixture state;
    auto part = state.physical("part", "2~part");
    part.replace(part.size() - 5, 5, ".1");
    effect.objects = {"foreign object", part, state.physical("key.with.dots", "2~id"), state.physical("κ/資料", "2/old")};
    const auto first = state.page();
    REQUIRE(first.has_value());
    CHECK(first->candidates.empty());
    REQUIRE(first->next.has_value());
    CHECK(effect.cluster == first->source.cluster);
    CHECK(effect.pool == first->source.pool);
    CHECK(effect.pool_id == first->source.pool_id);
    CHECK(state.bucket.bucket.get_key() == first->source.bucket_key);
    const auto checkpoint = *first->next;
    const auto second = state.page(2, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE(second.has_value());
    REQUIRE(2 == second->candidates.size());
    CHECK("key.with.dots" == second->candidates[0].get_key());
    CHECK("2~id" == second->candidates[0].get_upload_id());
    CHECK("κ/資料" == second->candidates[1].get_key());
    CHECK("2/old" == second->candidates[1].get_upload_id());
    CHECK_FALSE(second->next.has_value());
    CHECK(effect.cluster == second->source.cluster);
    CHECK(effect.pool == second->source.pool);
    CHECK(effect.pool_id == second->source.pool_id);
    CHECK(first->source.prefix == second->source.prefix);
    CHECK(checkpoint == *first->next);
    CHECK(2 == effect.pages);
}

TEST_CASE("Native metadata inventory preserves the empty bucket-marker mapping",
          "[rgw][multipart][inventory]")
{
    fixture state;
    state.bucket.bucket.marker.clear();
    effect.objects = {state.physical("key", "id")};
    const auto page = state.page();
    REQUIRE(page.has_value());
    REQUIRE(1 == page->candidates.size());
    CHECK("key" == page->candidates[0].get_key());
    CHECK("id" == page->candidates[0].get_upload_id());
}

TEST_CASE("Native metadata inventory binds resumption to the same source",
          "[rgw][multipart][inventory][scope]")
{
    fixture state;
    effect.objects = {"foreign a", "foreign b"};
    auto first = state.page(1);
    REQUIRE(first.has_value());
    REQUIRE(first->next.has_value());
    auto position = multipart::metadata_inventory_position {first->source, *first->next};
    int expected = -ESTALE;
    SECTION("Cluster") { position.source.cluster = "other cluster"; }
    SECTION("Pool name") { position.source.pool.name = "other pool"; }
    SECTION("Pool namespace") { position.source.pool.ns = "other namespace"; }
    SECTION("Recreated pool") { ++effect.pool_id; }
    SECTION("Bucket instance") { position.source.bucket_key = "other bucket"; }
    SECTION("Physical bucket prefix") { position.source.prefix = "other prefix"; }
    SECTION("Empty cursor") { position.cursor.clear(); expected = -EINVAL; }
    SECTION("Malformed native cursor") { position.cursor = "malformed"; expected = -EINVAL; }
    SECTION("Missing actual pool") { position.source.pool_id = -1; expected = -EINVAL; }
    const auto scans = effect.pages;
    const auto enumerations = effect.enumerations;
    const auto resumed = state.page(1, position);
    REQUIRE_FALSE(resumed.has_value());
    CHECK(expected == resumed.error());
    CHECK(scans == effect.pages);
    CHECK(enumerations == effect.enumerations);
}

TEST_CASE("Native metadata inventory budgets and cancellation do not consume a checkpoint",
          "[rgw][multipart][inventory][cancellation]")
{
    fixture state;
    effect.objects = {state.physical("key", "id")};
    std::stop_source cancellation;
    SECTION("Cancelled before mapping") {
        cancellation.request_stop();
        const auto result = state.page(1, std::nullopt, cancellation.get_token());
        REQUIRE_FALSE(result.has_value());
        CHECK(-ECANCELED == result.error());
        CHECK(0 == effect.mappings);
    }
    SECTION("Cancelled during a native page and retried from its input") {
        effect.cancellation = &cancellation;
        const auto result = state.page(1, std::nullopt, cancellation.get_token());
        REQUIRE_FALSE(result.has_value());
        CHECK(-ECANCELED == result.error());
        effect.cancellation = nullptr;
        const auto retried = state.page(1);
        REQUIRE(retried.has_value());
        REQUIRE(1 == retried->candidates.size());
        CHECK("id" == retried->candidates.front().get_upload_id());
    }
    SECTION("Cancelled after native iterator initialization") {
        effect.cancel_at_begin = &cancellation;
        const auto result = state.page(1, std::nullopt, cancellation.get_token());
        REQUIRE_FALSE(result.has_value());
        CHECK(-ECANCELED == result.error());
        CHECK(0 == effect.pages);
    }
    SECTION("No raw visit budget") {
        const auto result = state.page(0);
        REQUIRE_FALSE(result.has_value());
        CHECK(-EAGAIN == result.error());
        CHECK(0 == effect.opens);
    }
    SECTION("An unnamed bucket cannot identify an inventory source") {
        state.bucket.bucket.name.clear();
        const auto result = state.page(1);
        REQUIRE_FALSE(result.has_value());
        CHECK(-EINVAL == result.error());
        CHECK(0 == effect.mappings);
    }
    SECTION("The native signed visit count must represent the bound") {
        const auto result = state.page(std::numeric_limits<std::uint32_t>::max());
        REQUIRE_FALSE(result.has_value());
        CHECK(-E2BIG == result.error());
        CHECK(0 == effect.opens);
    }
}

TEST_CASE("Native metadata inventory refuses corrupt identities and unverified progress",
          "[rgw][multipart][inventory][failure]")
{
    fixture state;
    effect.objects = {state.physical("key", "id")};
    int expected = -EIO;
    SECTION("Malformed metadata identity") {
        auto malformed = state.physical("key", "id");
        malformed.replace(malformed.size() - 11, 11, "broken.meta");
        effect.objects = {malformed};
    }
    SECTION("Native placement round trip changed") { effect.bad_projection = true; expected = -ESTALE; }
    SECTION("An unfiltered foreign object cannot cross the source boundary") {
        effect.unfiltered = true;
        effect.objects = {"foreign object"};
    }
    SECTION("A native page error") { effect.page_status = -EAGAIN; expected = -EAGAIN; }
    SECTION("A native begin exception") { effect.throw_on_begin = true; expected = -EAGAIN; }
    SECTION("Missing cluster identity") { effect.cluster.clear(); }
    SECTION("Missing metadata pool") { effect.pool.name.clear(); }
    SECTION("Missing resolved pool identity") { effect.pool_id = -1; }
    SECTION("Object context resolution error") { effect.resolve_status = -EACCES; expected = -EACCES; }
    const auto result = state.page();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
}

TEST_CASE("Native metadata inventory requires continuation progress and recognizes native EOF",
          "[rgw][multipart][inventory][failure]")
{
    fixture state;
    effect.objects = {"foreign a", "foreign b", "foreign c"};
    const auto first = state.page(1);
    REQUIRE(first.has_value());
    REQUIRE(first->next.has_value());
    effect.no_progress = true;
    const auto stuck = state.page(1, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE_FALSE(stuck.has_value());
    CHECK(-EIO == stuck.error());
    effect.page_status = -ENOENT;
    const auto ended = state.page(1, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE(ended.has_value());
    CHECK(ended->candidates.empty());
    CHECK_FALSE(ended->next.has_value());
    CHECK(first->source.cluster == ended->source.cluster);
    CHECK(first->source.pool == ended->source.pool);
    CHECK(first->source.pool_id == ended->source.pool_id);
    CHECK(first->source.prefix == ended->source.prefix);
}

TEST_CASE("Empty terminal metadata inventory pages retain their physical scope",
          "[rgw][multipart][inventory][scope]")
{
    fixture state;
    SECTION("Empty source") {}
    SECTION("Filtered source") { effect.objects = {"foreign object"}; }
    const auto page = state.page();
    REQUIRE(page.has_value());
    CHECK(page->candidates.empty());
    CHECK_FALSE(page->next.has_value());
    CHECK(effect.cluster == page->source.cluster);
    CHECK(effect.pool == page->source.pool);
    CHECK(effect.pool_id == page->source.pool_id);
    CHECK(state.bucket.bucket.get_key() == page->source.bucket_key);
    CHECK_FALSE(page->source.prefix.empty());
}

TEST_CASE("Scoped absence settlement lets raw backfill advance past retained reservations",
          "[rgw][multipart][inventory][backfill][absence]")
{
    fixture state;
    effect.objects = {state.physical("key", "id")};
    effect.alter_publication = [](auto& result) { result = std::nullopt; };
    const auto page = state.backfill();
    REQUIRE(page.has_value());
    CHECK_FALSE(page->next.has_value());
    CHECK((effect.published == std::vector<std::string> {"key"}));
    CHECK(effect.pool == page->source.pool);
    CHECK(effect.pool_id == page->source.pool_id);
}

TEST_CASE("Explicit historical inventory keeps its source across placement changes",
          "[rgw][multipart][inventory][scope][historical]")
{
    fixture state;
    const auto current = state.page();
    REQUIRE(current.has_value());
    state.selected_source = current->source;
    state.selected_source->pool = rgw_pool {"historical pool", "historical namespace"};
    state.selected_source->pool_id = 57;
    effect.enumeration_pool = state.selected_source->pool;
    effect.enumeration_pool_id = state.selected_source->pool_id;
    effect.objects = {state.physical("a", "id-a"), "foreign object", state.physical("b", "id-b")};
    const auto mappings = effect.mappings;
    const auto first = state.page(1);
    REQUIRE(first.has_value());
    REQUIRE(first->next.has_value());
    REQUIRE(1 == first->candidates.size());
    CHECK("a" == first->candidates[0].get_key());
    CHECK(*state.selected_source == first->source);
    effect.pool = rgw_pool {"new current pool", "new current namespace"};
    effect.pool_id = 108;
    const auto second = state.page(
        2, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE(second.has_value());
    CHECK_FALSE(second->next.has_value());
    REQUIRE(1 == second->candidates.size());
    CHECK("b" == second->candidates[0].get_key());
    CHECK(first->source == second->source);
    CHECK(mappings == effect.mappings);
}

TEST_CASE("Historical inventory verifies physical identity before enumeration",
          "[rgw][multipart][inventory][scope][historical][failure]")
{
    fixture state;
    const auto current = state.page();
    REQUIRE(current.has_value());
    state.selected_source = current->source;
    state.selected_source->pool = rgw_pool {"historical pool", "historical namespace"};
    state.selected_source->pool_id = 57;
    effect.enumeration_pool = state.selected_source->pool;
    effect.enumeration_pool_id = state.selected_source->pool_id;
    auto position = multipart::metadata_inventory_position {*state.selected_source, cursor_at(0, state.selected_source->pool_id).to_str()};
    auto expected = -ESTALE;
    SECTION("Another cluster") { state.selected_source->cluster = "another cluster"; }
    SECTION("Another bucket instance") { state.selected_source->bucket_key = "another instance"; }
    SECTION("Another physical prefix") { state.selected_source->prefix.append("other"); }
    SECTION("Reused pool name") { ++*effect.enumeration_pool_id; }
    SECTION("Missing actual pool ID") { state.selected_source->pool_id = -1; expected = -EINVAL; }
    SECTION("Missing pool name") { state.selected_source->pool.name.clear(); expected = -EINVAL; }
    SECTION("Missing cluster") { state.selected_source->cluster.clear(); expected = -EINVAL; }
    SECTION("Continuation from another namespace") { position.source.pool.ns = "other namespace"; }
    SECTION("Continuation from another actual pool") { ++position.source.pool_id; }
    const auto enumerations = effect.enumerations;
    const auto pages = effect.pages;
    const auto result = state.page(1, position);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(enumerations == effect.enumerations);
    CHECK(pages == effect.pages);
}

TEST_CASE("Backfill publishes historical candidates against their enumerated source",
          "[rgw][multipart][inventory][backfill][historical]")
{
    fixture state;
    const auto current = state.page();
    REQUIRE(current.has_value());
    state.selected_source = current->source;
    state.selected_source->pool = rgw_pool {"historical pool", "historical namespace"};
    state.selected_source->pool_id = 57;
    effect.enumeration_pool = state.selected_source->pool;
    effect.enumeration_pool_id = state.selected_source->pool_id;
    effect.objects = {state.physical("key", "id")};
    SECTION("Present publication") {}
    SECTION("Settled absence") { effect.alter_publication = [](auto& result) { result = std::nullopt; }; }
    const auto mappings = effect.mappings;
    const auto page = state.backfill();
    REQUIRE(page.has_value());
    CHECK_FALSE(page->next.has_value());
    CHECK(*state.selected_source == page->source);
    CHECK((effect.published == std::vector<std::string> {"key"}));
    CHECK(mappings == effect.mappings);
}

TEST_CASE("Metadata backfill walks bounded raw pages and preserves available index observations",
          "[rgw][multipart][inventory][backfill]")
{
    fixture state;
    auto part = state.physical("part", "2~part");
    part.replace(part.size() - 5, 5, ".1");
    effect.objects = {"foreign object", part, state.physical("a", "id-a"),
                      state.physical("b", "id-b"), state.physical("c", "id-c")};
    const auto recorded = state.primary("a", "id-a").meta.mtime;
    const auto first = state.backfill();
    REQUIRE(first.has_value());
    CHECK(first->candidates.empty());
    REQUIRE(first->next.has_value());
    CHECK(0 == effect.index_reads);
    CHECK(effect.published.empty());
    const auto checkpoint = *first->next;
    const auto second = state.backfill(2, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE(second.has_value());
    REQUIRE(2 == second->candidates.size());
    REQUIRE(second->next.has_value());
    CHECK((effect.published == std::vector<std::string> {"a", "b"}));
    REQUIRE(2 == effect.observed_indexes.size());
    REQUIRE(effect.observed_indexes[0].has_value());
    CHECK(recorded == effect.observed_indexes[0]->meta.mtime);
    CHECK_FALSE(effect.observed_indexes[1].has_value());
    CHECK(checkpoint == *first->next);
    const auto third = state.backfill(2, multipart::metadata_inventory_position {second->source, *second->next});
    REQUIRE(third.has_value());
    CHECK_FALSE(third->next.has_value());
    CHECK((effect.published == std::vector<std::string> {"a", "b", "c"}));
    CHECK(3 == effect.index_reads);
}

TEST_CASE("Metadata backfill rejects unreadable or mismatched primary evidence before publication",
          "[rgw][multipart][inventory][backfill][failure]")
{
    fixture state;
    effect.objects = {state.physical("key", "id")};
    auto& primary = state.primary("key", "id");
    int expected = -EIO;
    SECTION("Native index read error") { effect.index_status = -EACCES; expected = -EACCES; }
    SECTION("Another index family") {
        effect.alter_index = [](auto& stored) { stored.type = BIIndexType::Instance; };
    }
    SECTION("Another physical index key") {
        effect.alter_index = [](auto& stored) { stored.idx = "other"; };
    }
    SECTION("Another decoded identity") { primary.key.name = "other"; expected = -ESTALE; }
    SECTION("A versioned decoded identity") { primary.key.instance = "version"; expected = -ESTALE; }
    SECTION("Malformed primary") { effect.alter_index = [](auto& stored) { stored.data.clear(); }; }
    SECTION("Trailing primary bytes") {
        effect.alter_index = [](auto& stored) { stored.data.append("trailing"); };
    }
    const auto result = state.backfill();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(1 == effect.index_reads);
    CHECK(effect.published.empty());
}

TEST_CASE("Metadata backfill withholds progress for uncertain or superseded publication",
          "[rgw][multipart][inventory][backfill][failure]")
{
    fixture state;
    effect.objects = {"foreign object", state.physical("key", "id")};
    const auto first = state.page(1);
    REQUIRE(first.has_value());
    REQUIRE(first->next.has_value());
    const auto checkpoint = *first->next;
    auto& primary = state.primary("key", "id");
    int expected = -ESTALE;
    SECTION("An unknown ADD is unresolved") {
        rgw_bucket_pending_info pending;
        pending.op = CLS_RGW_OP_ADD;
        primary.pending_map.emplace("old creator", pending);
        expected = -EAGAIN;
    }
    SECTION("An unknown DEL is unresolved") {
        rgw_bucket_pending_info pending;
        pending.op = CLS_RGW_OP_DEL;
        primary.pending_map.emplace("old retirement", pending);
        expected = -EAGAIN;
    }
    SECTION("A raw inventory candidate disappeared") {
        effect.publication_status = -ERR_NO_SUCH_UPLOAD;
        expected = -EAGAIN;
    }
    SECTION("An uncertain publication") {
        effect.publication_status = -ETIMEDOUT;
        expected = -ETIMEDOUT;
    }
    SECTION("Publication was superseded") { effect.publication_status = -ESTALE; }
    SECTION("Another returned identity") {
        effect.alter_publication = [](auto& result) { (**result).key.name = "other"; };
    }
    SECTION("Missing frozen facts") {
        effect.alter_publication = [](auto& result) { (**result).multipart.reset(); };
    }
    SECTION("A coherent publication from another pool cannot advance this source") {
        effect.alter_publication = [](auto& result) { ++(**result).ver.pool; };
    }
    SECTION("A publication from another namespace cannot advance this source") {
        effect.alter_publication = [](auto& result) {
            (**result).multipart_source_namespace = "another namespace";
        };
    }
    const auto result = state.backfill(1, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(checkpoint == *first->next);
    CHECK((effect.published == std::vector<std::string> {"key"}));
}

TEST_CASE("A backfill page retries its original input after an acknowledged prefix and later failure",
          "[rgw][multipart][inventory][backfill][retry]")
{
    fixture state;
    effect.objects = {"foreign object", state.physical("a", "id-a"), state.physical("b", "id-b")};
    const auto first = state.page(1);
    REQUIRE(first.has_value());
    REQUIRE(first->next.has_value());
    const auto checkpoint = *first->next;
    effect.alter_publication = [](auto& result) {
        if (2 == effect.published.size()) {
            result = std::unexpected {-EAGAIN};
        }
    };
    const auto failed = state.backfill(2, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE_FALSE(failed.has_value());
    CHECK(-EAGAIN == failed.error());
    CHECK(checkpoint == *first->next);
    effect.alter_publication = {};
    const auto retried = state.backfill(2, multipart::metadata_inventory_position {first->source, *first->next});
    REQUIRE(retried.has_value());
    CHECK_FALSE(retried->next.has_value());
    CHECK((effect.published == std::vector<std::string> {"a", "b", "a", "b"}));
}

TEST_CASE("Metadata backfill budgets and cancellation never acknowledge a partial page",
          "[rgw][multipart][inventory][backfill][cancellation]")
{
    fixture state;
    effect.objects = {state.physical("key", "id")};
    std::stop_source cancellation;
    auto expected = -ECANCELED;
    unsigned visits = 1;
    unsigned attempts = 3;
    unsigned publications = 0;
    SECTION("Cancelled before inventory") { cancellation.request_stop(); }
    SECTION("No publication attempts") { attempts = 0; expected = -EAGAIN; }
    SECTION("No raw visits") { visits = 0; expected = -EAGAIN; }
    SECTION("Cancellation from index I/O reaches the observer") { effect.cancel_at_index = &cancellation; }
    SECTION("Cancellation after durable publication withholds its position") {
        effect.cancel_at_publication = &cancellation;
        publications = 1;
    }
    const auto result = state.backfill(visits, std::nullopt, cancellation.get_token(), attempts);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(publications == effect.published.size());
    if (0 == visits || 0 == attempts || (!effect.cancel_at_index && !effect.cancel_at_publication)) {
        CHECK(0 == effect.pages);
        CHECK(0 == effect.index_reads);
    }
}

TEST_CASE("Durable inventory resumes a canonical multi-source manifest without resetting progress",
          "[rgw][multipart][inventory][control][restart]")
{
    fixture state;
    const auto described = state.page();
    REQUIRE(described.has_value());
    auto first_history = described->source;
    first_history.pool = rgw_pool {"history-a", "history namespace"};
    first_history.pool_id = 57;
    auto second_history = first_history;
    second_history.pool = rgw_pool {"history-b", "other namespace"};
    second_history.pool_id = 58;
    const std::array history {second_history, first_history};
    const auto begun = state.begin(history);
    REQUIRE(begun.has_value());
    REQUIRE(3 == begun->sources.size());
    CHECK(42 == begun->sources[0].pool_id);
    CHECK(57 == begun->sources[1].pool_id);
    CHECK(58 == begun->sources[2].pool_id);
    CHECK_FALSE(begun->finished());
    effect.objects = {"foreign object", state.physical("current", "id")};
    const auto filtered = state.advance(1);
    REQUIRE(filtered.has_value());
    CHECK(0 == filtered->source);
    REQUIRE(filtered->cursor.has_value());
    const auto resumed = state.inspect();
    REQUIRE(resumed.has_value());
    CHECK(filtered->cursor == resumed->cursor);
    const auto current_done = state.advance(1);
    REQUIRE(current_done.has_value());
    CHECK(1 == current_done->source);
    CHECK_FALSE(current_done->cursor.has_value());
    effect.enumeration_pool = first_history.pool;
    effect.enumeration_pool_id = first_history.pool_id;
    effect.objects = {state.physical("historical", "id")};
    const auto history_done = state.advance(1);
    REQUIRE(history_done.has_value());
    CHECK(2 == history_done->source);
    effect.enumeration_pool = second_history.pool;
    effect.enumeration_pool_id = second_history.pool_id;
    effect.objects.clear();
    const auto finished = state.advance(1);
    REQUIRE(finished.has_value());
    CHECK(finished->finished());
    CHECK_FALSE(finished->cursor.has_value());
    const auto pages = effect.pages;
    const auto writes = effect.control.writes;
    const auto repeated = state.begin(history);
    REQUIRE(repeated.has_value());
    CHECK(repeated->finished());
    REQUIRE(state.advance().has_value());
    CHECK(pages == effect.pages);
    CHECK(writes == effect.control.writes);
    CHECK((effect.published == std::vector<std::string> {"current", "historical"}));
}

TEST_CASE("One pool can contribute distinct namespaces to a durable inventory",
          "[rgw][multipart][inventory][control][namespace]")
{
    fixture state;
    const auto current = state.page();
    REQUIRE(current.has_value());
    auto historical = current->source;
    historical.pool.ns = "historical namespace";
    const std::array history {historical};
    REQUIRE(state.begin(history).has_value());
    const auto current_done = state.advance();
    REQUIRE(current_done.has_value());
    CHECK(1 == current_done->source);
    effect.enumeration_pool = historical.pool;
    effect.enumeration_pool_id = historical.pool_id;
    effect.objects = {state.physical("historical", "id")};
    const auto finished = state.advance();
    REQUIRE(finished.has_value());
    CHECK(finished->finished());
    CHECK((effect.published == std::vector<std::string> {"historical"}));
}

TEST_CASE("Durable inventory rejects foreign or duplicate source manifests",
          "[rgw][multipart][inventory][control][manifest]")
{
    fixture state;
    const auto described = state.page();
    REQUIRE(described.has_value());
    auto historical = described->source;
    auto expected = -EINVAL;
    SECTION("A repeated current physical source") {}
    SECTION("Another alias for the same physical pool and namespace") { historical.pool.name = "alias"; }
    SECTION("Another cluster") { historical.cluster = "other cluster"; }
    SECTION("Another bucket") { historical.bucket_key = "other bucket"; }
    SECTION("Another prefix") { historical.prefix = "other prefix"; }
    SECTION("Unknown actual pool") { historical.pool_id = -1; }
    SECTION("Unbounded text") {
        historical.prefix.assign(multipart::maximum_metadata_inventory_control_bytes + 1, 'x');
        expected = -E2BIG;
    }
    const std::array history {historical};
    const auto result = state.begin(history);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK_FALSE(effect.control.exists);
    CHECK(0 == effect.control.writes);
}

TEST_CASE("The durable source-count bound includes its mandatory current source",
          "[rgw][multipart][inventory][control][bounds]")
{
    fixture state;
    const auto current = state.page();
    REQUIRE(current.has_value());
    std::vector<multipart::metadata_inventory_scope> history;
    for (auto ordinal = std::size_t {1}; ordinal < multipart::maximum_metadata_inventory_sources; ++ordinal) {
        auto source = current->source;
        source.pool.ns = "historical-" + std::to_string(ordinal);
        history.push_back(std::move(source));
    }
    const auto full = state.begin(history);
    REQUIRE(full.has_value());
    CHECK(multipart::maximum_metadata_inventory_sources == full->sources.size());
    history.push_back(current->source);
    const auto too_many = state.begin(history);
    REQUIRE_FALSE(too_many.has_value());
    CHECK(-E2BIG == too_many.error());
    CHECK(1 == effect.control.writes);
}

TEST_CASE("An existing inventory manifest is immutable and its layout observation must remain valid",
          "[rgw][multipart][inventory][control][generation]")
{
    fixture state;
    const auto initial = state.begin();
    REQUIRE(initial.has_value());
    const auto prior = effect.control.body;
    const auto pages = effect.pages;
    auto expected = -ESTALE;
    SECTION("Layout generation changed") { ++state.bucket.layout.current_index.gen; }
    SECTION("Shard count changed") { ++state.bucket.layout.current_index.layout.normal.num_shards; }
    SECTION("Bucket instance changed") { state.bucket.bucket.bucket_id = "another instance"; }
    SECTION("Bucket marker changed") { state.bucket.bucket.marker = "another marker"; }
    SECTION("Cluster changed") { effect.cluster = "another cluster"; }
    SECTION("Current pool was recreated") { ++effect.pool_id; }
    SECTION("Current namespace changed") { effect.pool.ns = "another namespace"; }
    SECTION("Reshard is active") {
        state.bucket.layout.resharding = rgw::BucketReshardState::InProgress;
        expected = -EBUSY;
    }
    SECTION("A target generation is present") {
        state.bucket.layout.target_index = state.bucket.layout.current_index;
        expected = -EBUSY;
    }
    SECTION("The bucket became indexless") {
        state.bucket.layout.current_index.layout.type = rgw::BucketIndexType::Indexless;
        expected = -ENOTSUP;
    }
    const auto result = state.advance();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    CHECK(pages == effect.pages);
    CHECK(1 == effect.control.writes);
}

TEST_CASE("Beginning an inventory again cannot add a source or erase its cursor",
          "[rgw][multipart][inventory][control][manifest]")
{
    fixture state;
    const auto initial = state.begin();
    REQUIRE(initial.has_value());
    effect.objects = {"foreign a", "foreign b"};
    const auto advanced = state.advance(1);
    REQUIRE(advanced.has_value());
    REQUIRE(advanced->cursor.has_value());
    auto historical = initial->sources.front();
    historical.pool.name = "historical pool";
    historical.pool_id = 57;
    const std::array history {historical};
    const auto changed = state.begin(history);
    REQUIRE_FALSE(changed.has_value());
    CHECK(-ESTALE == changed.error());
    const auto stored = state.inspect();
    REQUIRE(stored.has_value());
    CHECK(advanced->cursor == stored->cursor);
}

TEST_CASE("A failed source-page suffix preserves the durable inventory checkpoint",
          "[rgw][multipart][inventory][control][retry]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    effect.objects = {"foreign object", state.physical("a", "id-a"), state.physical("b", "id-b")};
    const auto first = state.advance(1);
    REQUIRE(first.has_value());
    REQUIRE(first->cursor.has_value());
    const auto prior = effect.control.body;
    effect.alter_publication = [](auto& result) {
        if (2 == effect.published.size()) { result = std::unexpected {-EAGAIN}; }
    };
    const auto failed = state.advance(2);
    REQUIRE_FALSE(failed.has_value());
    CHECK(-EAGAIN == failed.error());
    CHECK(prior.contents_equal(effect.control.body));
    effect.alter_publication = {};
    const auto retried = state.advance(2);
    REQUIRE(retried.has_value());
    CHECK(retried->finished());
    CHECK((effect.published == std::vector<std::string> {"a", "b", "a", "b"}));
}

TEST_CASE("A concurrent control update cannot acknowledge an older inventory page",
          "[rgw][multipart][inventory][control][conflict]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    effect.objects = {state.physical("key", "id")};
    const auto prior = effect.control.body;
    effect.control.before_write = [](const auto&) { ++effect.control.epoch; };
    const auto conflicted = state.advance();
    REQUIRE_FALSE(conflicted.has_value());
    CHECK(-EAGAIN == conflicted.error());
    CHECK(prior.contents_equal(effect.control.body));
    effect.control.before_write = {};
    const auto retried = state.advance();
    REQUIRE(retried.has_value());
    CHECK(retried->finished());
    CHECK((effect.published == std::vector<std::string> {"key", "key"}));
}

TEST_CASE("Uncertain inventory control writes recover by reading their actual durable outcome",
          "[rgw][multipart][inventory][control][uncertainty]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    effect.objects = {state.physical("key", "id")};
    bool committed = false;
    SECTION("The control write did not commit") {}
    SECTION("The control write committed before its reply was lost") {
        effect.control.commit_on_error = true;
        committed = true;
    }
    effect.control.write_status = -ETIMEDOUT;
    const auto uncertain = state.advance();
    REQUIRE_FALSE(uncertain.has_value());
    CHECK(-ETIMEDOUT == uncertain.error());
    const auto observed = state.inspect();
    REQUIRE(observed.has_value());
    CHECK(committed == observed->finished());
    effect.control.write_status = 0;
    const auto retried = state.advance();
    REQUIRE(retried.has_value());
    CHECK(retried->finished());
    CHECK((committed ? 1 : 2) == effect.published.size());
}

TEST_CASE("Inventory initialization recovers a lost create acknowledgement and a concurrent creator",
          "[rgw][multipart][inventory][control][create]")
{
    fixture state;
    SECTION("A committed create lost its reply") {
        effect.control.write_status = -ETIMEDOUT;
        effect.control.commit_on_error = true;
        const auto uncertain = state.begin();
        REQUIRE_FALSE(uncertain.has_value());
        CHECK(-ETIMEDOUT == uncertain.error());
        CHECK(effect.control.exists);
        effect.control.write_status = 0;
    }
    SECTION("A matching concurrent creator won") {
        effect.control.before_write = [](const auto& proposed) {
            effect.control.exists = true;
            effect.control.body = proposed;
            ++effect.control.epoch;
        };
    }
    const auto recovered = state.begin();
    REQUIRE(recovered.has_value());
    CHECK_FALSE(recovered->finished());
    CHECK(0 == recovered->source);
    CHECK(1 == effect.control.writes);
}

TEST_CASE("Inventory cancellation preserves uncommitted progress and confirmed control commits",
          "[rgw][multipart][inventory][control][cancellation]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    effect.objects = {state.physical("key", "id")};
    std::stop_source cancellation;
    bool committed = false;
    SECTION("Cancelled before the step") { cancellation.request_stop(); }
    SECTION("Cancelled after source publication") { effect.cancel_at_publication = &cancellation; }
    SECTION("Cancellation after a confirmed control commit retains its receipt") {
        effect.control.cancel_on_commit = &cancellation;
        committed = true;
    }
    const auto result = state.advance(2, cancellation.get_token());
    if (committed) {
        REQUIRE(result.has_value());
        CHECK(result->finished());
    } else {
        REQUIRE_FALSE(result.has_value());
        CHECK(-ECANCELED == result.error());
    }
    const auto observed = state.inspect();
    REQUIRE(observed.has_value());
    CHECK(committed == observed->finished());
}

TEST_CASE("Inventory control failures and exhausted budgets never grant progress",
          "[rgw][multipart][inventory][control][failure]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    effect.objects = {state.physical("key", "id")};
    const auto prior = effect.control.body;
    auto expected = -EAGAIN;
    auto visits = std::uint32_t {2};
    auto attempts = std::uint32_t {3};
    SECTION("No raw visit budget") { visits = 0; }
    SECTION("No observation attempt budget") { attempts = 0; }
    SECTION("The control read failed") { effect.control.read_status = expected = -EACCES; }
    SECTION("The control write failed") { effect.control.write_status = expected = -ENOSPC; }
    const auto result = state.advance(visits, {}, attempts);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    if (!visits || !attempts) {
        CHECK(1 == effect.control.reads);
        CHECK(1 == effect.control.writes);
        CHECK(effect.published.empty());
    }
}

TEST_CASE("Malformed or future inventory control state cannot be overwritten",
          "[rgw][multipart][inventory][control][wire]")
{
    fixture state;
    const auto initial = state.begin();
    REQUIRE(initial.has_value());
    auto invalid = *initial;
    auto expected = -EIO;
    bool reencode = true;
    SECTION("Empty manifest") { invalid.sources.clear(); }
    SECTION("Position beyond the manifest") { invalid.source = 2; }
    SECTION("An empty continuation") { invalid.cursor = ""; }
    SECTION("A finished run still has a cursor") { invalid.source = 1; invalid.cursor = "cursor"; }
    SECTION("Duplicate physical source") { invalid.sources.push_back(invalid.sources.front()); }
    SECTION("Unknown source pool") { invalid.sources.front().pool_id = -1; }
    SECTION("Missing actual control epoch") { effect.control.epoch = 0; reencode = false; }
    SECTION("Partial native read") {
        effect.control.reported_size = effect.control.body.length() + 1;
        expected = -E2BIG;
        reencode = false;
    }
    SECTION("Oversized control state") {
        effect.control.reported_size = multipart::maximum_metadata_inventory_control_bytes + 1;
        expected = -E2BIG;
        reencode = false;
    }
    SECTION("A future compatible frame must not lose unknown fields") {
        auto body = effect.control.body.to_str();
        body.front() = 5;
        effect.control.body.clear();
        effect.control.body.append(body);
        expected = -EOPNOTSUPP;
        reencode = false;
    }
    SECTION("Trailing bytes") { effect.control.body.append("trailing"); reencode = false; }
    SECTION("Empty object data") { effect.control.body.clear(); reencode = false; }
    SECTION("Malformed count is rejected before vector allocation") {
        ceph::buffer::list bad;
        ENCODE_START(1, 1, bad);
        rgw::encode(invalid.layout, bad);
        encode(std::numeric_limits<std::uint32_t>::max(), bad);
        ENCODE_FINISH(bad);
        effect.control.body = std::move(bad);
        reencode = false;
    }
    SECTION("Malformed text is rejected before allocation") {
        ceph::buffer::list bad;
        ENCODE_START(1, 1, bad);
        rgw::encode(invalid.layout, bad);
        encode(std::uint32_t {1}, bad);
        encode(std::numeric_limits<std::uint32_t>::max(), bad);
        ENCODE_FINISH(bad);
        effect.control.body = std::move(bad);
        reencode = false;
    }
    if (reencode) {
        effect.control.body.clear();
        encode(invalid, effect.control.body);
    }
    const auto prior = effect.control.body;
    const auto result = state.advance();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    CHECK(1 == effect.control.writes);
    CHECK(effect.published.empty());
}

TEST_CASE("Maintenance control names distinguish every zone bucket and run component",
          "[rgw][multipart][inventory][control][identity]")
{
    fixture state;
    const auto original = multipart::metadata_inventory_control_object("zone", state.bucket, 1);
    REQUIRE(original.has_value());
    const auto repeated = multipart::metadata_inventory_control_object("zone", state.bucket, 1);
    REQUIRE(repeated.has_value());
    CHECK(*original == *repeated);
    std::string zone = "zone";
    std::uint64_t run = 1;
    auto expected = 0;
    SECTION("Another zone") { zone = "other"; }
    SECTION("Another tenant") { state.bucket.bucket.tenant = "other"; }
    SECTION("Another bucket name") { state.bucket.bucket.name = "other"; }
    SECTION("Another bucket instance") { state.bucket.bucket.bucket_id = "other"; }
    SECTION("Another run") { run = 2; }
    SECTION("A delimiter cannot merge components") { zone += "4:tenant"; state.bucket.bucket.tenant.clear(); }
    SECTION("An empty zone") { zone.clear(); expected = -EINVAL; }
    SECTION("An empty bucket name") { state.bucket.bucket.name.clear(); expected = -EINVAL; }
    SECTION("An empty bucket instance") { state.bucket.bucket.bucket_id.clear(); expected = -EINVAL; }
    SECTION("A zero run") { run = 0; expected = -EINVAL; }
    SECTION("An oversized component") { zone.assign(1025, 'z'); expected = -E2BIG; }
    SECTION("An oversized complete name") {
        zone.assign(1024, 'z');
        state.bucket.bucket.tenant.assign(1024, 't');
        expected = -E2BIG;
    }
    const auto changed = multipart::metadata_inventory_control_object(zone, state.bucket, run);
    if (expected) {
        REQUIRE_FALSE(changed.has_value());
        CHECK(expected == changed.error());
    } else {
        REQUIRE(changed.has_value());
        CHECK(*original != *changed);
    }
}

TEST_CASE("Source description resolves physical identity without enumeration",
          "[rgw][multipart][inventory][description]")
{
    fixture state;
    const auto source = multipart::describe_metadata_inventory_source(state.dpp, state.rados, state.bucket);
    REQUIRE(source.has_value());
    CHECK(effect.pool_id == source->pool_id);
    CHECK(effect.pool == source->pool);
    CHECK(effect.cluster == source->cluster);
    CHECK(0 == effect.enumerations);
    CHECK(0 == effect.pages);
    const auto page = state.page();
    REQUIRE(page.has_value());
    CHECK(*source == page->source);
}

TEST_CASE("Durable projection walks both directions of each shard at one native epoch",
          "[rgw][multipart][inventory][projection][restart]")
{
    fixture state;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    auto& native = effect.projection;
    native.objects.emplace(1, "index.1");
    native.epochs.push_back(29);
    state.finish_sources();
    using enum multipart::metadata_projection_pass;
    native.alter_primary = [](auto& page) {
        page.visited = 2;
        page.truncated = true;
        page.next = "_multipart_part.id.1"; // Filtered pages still advance raw work.
    };
    auto result = state.project();
    REQUIRE(result.has_value());
    REQUIRE(result->projection.has_value());
    CHECK(primary == result->projection->pass);
    CHECK("_multipart_part.id.1" == result->projection->after);
    CHECK(19 == result->projection->shards[0].epoch);
    CHECK(0 == native.primary_reads.back().second.expected_epoch);
    CHECK(2 == native.primary_reads.back().second.maximum);
    CHECK(1024 == native.primary_reads.back().second.byte_limit);
    CHECK(2 == static_cast<unsigned char>(effect.control.body[0]));
    CHECK(2 == static_cast<unsigned char>(effect.control.body[1]));
    REQUIRE(state.begin().has_value()); // Idempotent begin preserves version-2 progress.
    native.alter_primary = {};
    result = state.project();
    REQUIRE(result.has_value());
    CHECK(reverse == result->projection->pass);
    CHECK(19 == native.primary_reads.back().second.expected_epoch);
    CHECK("_multipart_part.id.1" == native.primary_reads.back().second.after);
    const auto order = multipart::encode_upload_order("key", 5, "id");
    REQUIRE(order.has_value());
    native.alter_reverse = [&](auto& page) {
        page.candidates.emplace_back();
        page.next = *order;
        page.truncated = true;
    };
    result = state.project();
    REQUIRE(result.has_value());
    CHECK(*order == result->projection->after);
    CHECK(19 == native.reverse_reads.back().second.expected_epoch);
    native.alter_reverse = {};
    result = state.project();
    REQUIRE(result.has_value());
    CHECK(primary == result->projection->pass);
    CHECK(1 == result->projection->shard);
    CHECK(*order == native.reverse_reads.back().second.after);
    result = state.project();
    REQUIRE(result.has_value());
    CHECK(reverse == result->projection->pass);
    CHECK("index.1" == native.primary_reads.back().first);
    CHECK(0 == native.primary_reads.back().second.expected_epoch);
    result = state.project();
    REQUIRE(result.has_value());
    CHECK(epochs == result->projection->pass);
    CHECK(0 == result->projection->shard);
    result = state.project(1);
    REQUIRE(result.has_value());
    CHECK(1 == result->projection->shard);
    REQUIRE(1 == native.epoch_checks.size());
    CHECK("index.0" == native.epoch_checks.back().first);
    CHECK(19 == native.epoch_checks.back().second);
    result = state.project();
    REQUIRE(result.has_value());
    CHECK(result->projection->finished());
    REQUIRE(2 == native.epoch_checks.size());
    CHECK("index.1" == native.epoch_checks.back().first);
    CHECK(29 == native.epoch_checks.back().second);
    const auto writes = effect.control.writes;
    const auto reads = native.operations;
    REQUIRE(state.project().has_value());
    const auto inspected = state.inspect();
    REQUIRE(inspected.has_value());
    REQUIRE(inspected->projection.has_value());
    CHECK(inspected->projection->finished());
    CHECK(writes == effect.control.writes);
    CHECK(reads == native.operations);
}

TEST_CASE("Projection cannot start before every declared source was walked",
          "[rgw][multipart][inventory][projection][eligibility]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    const auto prior = effect.control.body;
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value());
    CHECK(-EAGAIN == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    CHECK(0 == effect.projection.opens);
}

TEST_CASE("Projection failures preserve the durable audit cursor",
          "[rgw][multipart][inventory][projection][failure]")
{
    fixture state;
    state.finish_sources();
    auto& native = effect.projection;
    auto visits = std::uint32_t {2};
    auto bytes = std::uint32_t {1024};
    auto expected = -EIO;
    SECTION("No record budget") { visits = 0; expected = -EINVAL; }
    SECTION("Too many records") { visits = 1025; expected = -EINVAL; }
    SECTION("No byte budget") { bytes = 0; expected = -EINVAL; }
    SECTION("Too many bytes") { bytes = (1 << 20) + 1; expected = -EINVAL; }
    SECTION("Index resolution failed") { native.open_status = expected = -EACCES; }
    SECTION("The server found a pending source intent") { native.read_status = expected = -EBUSY; }
    SECTION("The server found an unsettled primary") { native.read_status = expected = -EAGAIN; }
    SECTION("The server found a broken projection") { native.read_status = -EIO; }
    SECTION("The class reply is malformed") { native.malformed_wire = true; }
    SECTION("A zero epoch") { native.epochs[0] = 0; }
    SECTION("A page exceeds its record budget") { native.alter_primary = [](auto& p) { p.visited = 3; }; }
    SECTION("Verified exceeds visited") { native.alter_primary = [](auto& p) { p.verified = 1; }; }
    SECTION("A truncated page did no work") {
        native.alter_primary = [](auto& p) { p.truncated = true; p.next = "_multipart_part"; };
    }
    SECTION("A truncated page lacks a cursor") {
        native.alter_primary = [](auto& p) { p.visited = 1; p.truncated = true; };
    }
    SECTION("A truncated page left the physical prefix") {
        native.alter_primary = [](auto& p) { p.visited = 1; p.truncated = true; p.next = "foreign"; };
    }
    SECTION("A terminal page retains a cursor") { native.alter_primary = [](auto& p) { p.next = "cursor"; }; }
    SECTION("Concurrent control progress won") { effect.control.before_write = [](const auto&) { ++effect.control.epoch; }; expected = -EAGAIN; }
    const auto prior = effect.control.body;
    const auto result = state.project(visits, bytes);
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    if (!visits || visits > 1024 || !bytes || bytes > (1 << 20)) {
        CHECK(0 == native.opens);
    }
}

TEST_CASE("Projection receipts bind the exact physical index topology",
          "[rgw][multipart][inventory][projection][scope]")
{
    fixture state;
    state.finish_sources();
    REQUIRE(state.project().has_value());
    auto& native = effect.projection;
    auto expected = -ESTALE;
    SECTION("Index pool name was reused") { ++native.pool_id; }
    SECTION("Index namespace changed") { native.pool_namespace += "other"; }
    SECTION("Index object changed") { native.objects[0] += "other"; }
    SECTION("Index generation changed") { ++state.bucket.layout.current_index.gen; }
    SECTION("Native shard resolution is incomplete") { native.objects.clear(); expected = -EIO; }
    SECTION("Native shard IDs are not contiguous") { native.objects = {{1, "index.0"}}; expected = -EIO; }
    SECTION("The bucket is resharding") { state.bucket.layout.resharding = rgw::BucketReshardState::InProgress; expected = -EBUSY; }
    const auto prior = effect.control.body;
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
}

TEST_CASE("Each audit continuation and direction change rejects native epoch drift",
          "[rgw][multipart][inventory][projection][epoch]")
{
    fixture state;
    state.finish_sources();
    auto& native = effect.projection;
    SECTION("A primary continuation") {
        native.alter_primary = [](auto& p) { p.visited = 1; p.truncated = true; p.next = "_multipart_part"; };
        REQUIRE(state.project().has_value());
        native.alter_primary = {};
    }
    SECTION("Between primary and reverse") { REQUIRE(state.project().has_value()); }
    SECTION("The final epoch pass revisits completed shards") {
        REQUIRE(state.project().has_value());
        REQUIRE(state.project().has_value());
    }
    ++native.epochs[0];
    const auto prior = effect.control.body;
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value());
    CHECK(-ESTALE == result.error());
    CHECK(prior.contents_equal(effect.control.body));
}

TEST_CASE("Reverse audit continuations are bounded and must advance canonically",
          "[rgw][multipart][inventory][projection][reverse]")
{
    fixture state;
    state.finish_sources();
    REQUIRE(state.project().has_value());
    auto& native = effect.projection;
    native.alter_reverse = [](auto& p) { p.truncated = true; };
    SECTION("A truncated empty page") {}
    SECTION("A truncated malformed cursor") {
        native.alter_reverse = [](auto& p) { p.truncated = true; p.next = "foreign"; p.candidates.emplace_back(); };
    }
    SECTION("A terminal cursor") { native.alter_reverse = [](auto& p) { p.next = "cursor"; }; }
    SECTION("An oversized page") { native.alter_reverse = [](auto& p) { p.candidates.resize(3); }; }
    SECTION("A repeated continuation") {
        const auto order = multipart::encode_upload_order("key", 1, "id");
        REQUIRE(order.has_value());
        native.alter_reverse = [cursor = *order](auto& p) {
            p.truncated = true; p.next = cursor; p.candidates.emplace_back();
        };
        REQUIRE(state.project().has_value());
    }
    const auto prior = effect.control.body;
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value());
    CHECK(-EIO == result.error());
    CHECK(prior.contents_equal(effect.control.body));
}

TEST_CASE("Audit cancellation and uncertain writes require inspecting durable progress",
          "[rgw][multipart][inventory][projection][commit]")
{
    fixture state;
    state.finish_sources();
    std::stop_source cancellation;
    auto expected = -ECANCELED;
    bool committed = false;
    SECTION("Cancelled before reading") { cancellation.request_stop(); }
    SECTION("Cancelled after native verification") { effect.projection.cancel_at_read = &cancellation; }
    SECTION("Cancelled after a confirmed control commit") {
        effect.control.cancel_on_commit = &cancellation;
        committed = true;
        expected = 0;
    }
    SECTION("A lost write did not commit") { effect.control.write_status = expected = -ETIMEDOUT; }
    SECTION("A lost write committed") {
        effect.control.write_status = expected = -ETIMEDOUT;
        effect.control.commit_on_error = committed = true;
    }
    const auto result = state.project(2, 1024, cancellation.get_token());
    if (expected) {
        REQUIRE_FALSE(result.has_value());
        CHECK(expected == result.error());
    } else {
        REQUIRE(result.has_value());
    }
    const auto recovered = state.inspect();
    REQUIRE(recovered.has_value());
    CHECK(committed == recovered->projection.has_value());
    if (recovered->projection) {
        CHECK(multipart::metadata_projection_pass::reverse == recovered->projection->pass);
    }
}

TEST_CASE("Malformed persisted projection progress cannot be rewritten",
          "[rgw][multipart][inventory][projection][wire]")
{
    fixture state;
    state.finish_sources();
    auto result = state.project();
    REQUIRE(result.has_value());
    auto invalid = *result;
    auto& progress = *invalid.projection;
    bool corrupt_count = false;
    bool corrupt_text = false;
    SECTION("Unknown pass") { progress.pass = static_cast<multipart::metadata_projection_pass>(255); }
    SECTION("Missing native epoch") { progress.shards[0].epoch = 0; }
    SECTION("Missing physical object") { progress.shards[0].object.clear(); }
    SECTION("Missing pool identity") { progress.pool_id = -1; }
    SECTION("A shard beyond the topology") { progress.shard = 2; }
    SECTION("Premature completion") { progress.pass = multipart::metadata_projection_pass::complete; }
    SECTION("Foreign reverse cursor") { progress.after = "foreign"; }
    SECTION("A projection before source completion") { invalid.source = 0; }
    SECTION("A shard count is checked before allocation") { corrupt_count = true; }
    SECTION("A shard object length is checked before allocation") { corrupt_text = true; }
    effect.control.body.clear();
    encode(invalid, effect.control.body);
    if (corrupt_count || corrupt_text) {
        auto body = effect.control.body.to_str();
        const auto namespace_end = body.find(progress.pool_namespace) + progress.pool_namespace.size();
        REQUIRE(namespace_end < body.size());
        body.replace(namespace_end + (corrupt_text ? 4 : 0), 4, 4, '\xff');
        effect.control.body.clear();
        effect.control.body.append(body);
    }
    const auto prior = effect.control.body;
    const auto writes = effect.control.writes;
    result = state.project();
    REQUIRE_FALSE(result.has_value());
    CHECK(-EIO == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    CHECK(writes == effect.control.writes);
}

TEST_CASE("Quiescence records cleanup bindings before closing bounded shard admissions",
          "[rgw][multipart][inventory][admission]")
{
    fixture state;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    auto& native = effect.projection;
    native.objects.emplace(1, "index.1");
    native.epochs.push_back(29);
    REQUIRE(state.begin().has_value());
    auto run = state.quiesce();
    REQUIRE(run.has_value());
    REQUIRE(run->projection.has_value());
    CHECK(run->projection->admission_required);
    CHECK_FALSE(run->projection->quiesced());
    CHECK(native.admission_writes.empty());
    CHECK(3 == static_cast<unsigned char>(effect.control.body[0]));
    CHECK(3 == static_cast<unsigned char>(effect.control.body[1]));
    run = state.quiesce();
    REQUIRE(run.has_value());
    CHECK(native.admission_writes.empty());
    run = state.quiesce();
    REQUIRE(run.has_value());
    CHECK_FALSE(run->projection->quiesced());
    CHECK(1 == native.admission_writes.size());
    const auto blocked = state.advance();
    REQUIRE_FALSE(blocked.has_value());
    CHECK(-EBUSY == blocked.error());
    CHECK(0 == effect.pages);
    run = state.quiesce();
    REQUIRE(run.has_value());
    CHECK(1 == native.admission_writes.size());
    run = state.quiesce();
    REQUIRE(run.has_value());
    CHECK(run->projection->quiesced());
    CHECK(2 == native.admission_writes.size());
    const auto sources = state.advance();
    REQUIRE(sources.has_value());
    CHECK(sources->finished());
    const auto operations = native.operations;
    run = state.project();
    REQUIRE(run.has_value());
    CHECK(operations + 1 == native.operations); // Owner guard and primary page share one native read.
    CHECK(native.admissions.at("index.0").owner == native.admission_reads.back().second.owner);
    CHECK(1 == native.admission_reads.back().second.revision);
    for (unsigned step = 0; step < 5; ++step) {
        run = state.project();
        REQUIRE(run.has_value());
    }
    CHECK(run->projection->finished());
    run = state.release();
    REQUIRE(run.has_value());
    CHECK(multipart::metadata_projection_pass::release == run->projection->pass);
    CHECK(2 == native.admission_writes.size()); // Abandon before removing any native barrier.
    REQUIRE_FALSE(state.advance().has_value());
    REQUIRE_FALSE(state.project().has_value());
    REQUIRE_FALSE(state.quiesce().has_value());
    run = state.release();
    REQUIRE(run.has_value());
    CHECK(1 == run->projection->shard);
    CHECK_FALSE(native.admissions.at("index.0").closed);
    CHECK(native.admissions.at("index.1").closed);
    run = state.release();
    REQUIRE(run.has_value());
    CHECK(2 == run->projection->shard);
    CHECK_FALSE(native.admissions.at("index.1").closed);
    const auto opens = native.opened_pool_ids.size();
    REQUIRE(state.release().has_value());
    CHECK(opens == native.opened_pool_ids.size());
}

TEST_CASE("Admission cannot be added retroactively to a walked source run",
          "[rgw][multipart][inventory][admission][eligibility]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    SECTION("A partial source page") {
        effect.objects = {state.physical("one", "id"), state.physical("two", "id")};
        REQUIRE(state.advance(1).has_value());
    }
    SECTION("A finished source walk") { REQUIRE(state.advance().has_value()); }
    SECTION("An existing unguarded projection audit") {
        REQUIRE(state.advance().has_value());
        REQUIRE(state.project().has_value());
    }
    const auto prior = effect.control.body;
    const auto result = state.quiesce();
    REQUIRE_FALSE(result.has_value());
    CHECK(-ESTALE == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    CHECK(effect.projection.admission_writes.empty());
}

TEST_CASE("An uncertain quiescence plan never installs an unrecorded physical destination",
          "[rgw][multipart][inventory][admission][plan]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    bool committed = false;
    SECTION("The plan did not commit") {}
    SECTION("The plan committed with a lost reply") { effect.control.commit_on_error = committed = true; }
    effect.control.write_status = -ETIMEDOUT;
    const auto result = state.quiesce();
    REQUIRE_FALSE(result.has_value());
    CHECK(-ETIMEDOUT == result.error());
    CHECK(effect.projection.admission_reads.empty());
    CHECK(effect.projection.admission_writes.empty());
    const auto actual = state.inspect();
    REQUIRE(actual.has_value());
    CHECK(committed == actual->projection.has_value());
}

TEST_CASE("Lost native or control replies recover the already installed admission barrier",
          "[rgw][multipart][inventory][admission][commit]")
{
    fixture state;
    state.prepare_admission();
    auto& native = effect.projection;
    bool native_committed = false;
    bool progress_committed = false;
    SECTION("The native write failed before committing") { native.transition_status = -ETIMEDOUT; }
    SECTION("The native write committed with a lost reply") {
        native.transition_status = -ETIMEDOUT;
        native.commit_transition_on_error = native_committed = true;
    }
    SECTION("The progress write failed before committing") {
        native_committed = true;
        effect.control.write_status = -ETIMEDOUT;
    }
    SECTION("The progress write committed with a lost reply") {
        native_committed = true;
        effect.control.write_status = -ETIMEDOUT;
        effect.control.commit_on_error = true;
        progress_committed = true;
    }
    const auto uncertain = state.quiesce();
    REQUIRE_FALSE(uncertain.has_value());
    CHECK(-ETIMEDOUT == uncertain.error());
    CHECK(native_committed == native.admissions.at("index.0").closed);
    const auto writes = native.admission_writes.size();
    native.transition_status = effect.control.write_status = 0;
    auto recovered = state.quiesce();
    REQUIRE(recovered.has_value());
    CHECK(recovered->projection->quiesced());
    CHECK(writes + (progress_committed ? 0 : 1) == native.admission_writes.size());
    CHECK(1 == native.admissions.at("index.0").revision);
}

TEST_CASE("Release finds closures whose progress never committed and preserves foreign owners",
          "[rgw][multipart][inventory][admission][release]")
{
    fixture state;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    auto& native = effect.projection;
    native.objects.emplace(1, "index.1");
    native.epochs.push_back(29);
    REQUIRE(state.begin().has_value());
    REQUIRE(state.quiesce().has_value());
    REQUIRE(state.quiesce().has_value());
    effect.control.before_write = [](const auto&) { ++effect.control.epoch; };
    const auto conflict = state.quiesce();
    REQUIRE_FALSE(conflict.has_value());
    CHECK(-EAGAIN == conflict.error());
    effect.control.before_write = {};
    REQUIRE(native.admissions.at("index.0").closed);
    const auto recorded = state.inspect();
    REQUIRE(recorded.has_value());
    CHECK_FALSE(recorded->projection->shards[0].admission_confirmed);
    native.admissions["index.1"] = {.revision = 9, .owner = "another run", .closed = true};
    REQUIRE(state.release().has_value());
    REQUIRE(state.release().has_value());
    REQUIRE(state.release().has_value());
    CHECK_FALSE(native.admissions.at("index.0").closed);
    CHECK(native.admissions.at("index.1").closed);
    CHECK(9 == native.admissions.at("index.1").revision);
    CHECK("another run" == native.admissions.at("index.1").owner);
    CHECK(2 == native.admission_writes.size());
}

TEST_CASE("Admission cleanup opens saved physical bindings after current topology changes",
          "[rgw][multipart][inventory][admission][scope]")
{
    fixture state;
    state.close_admissions();
    auto& native = effect.projection;
    const auto pool = native.pool_id;
    const auto space = native.pool_namespace;
    const auto resolver_opens = native.opens;
    ++state.bucket.layout.current_index.gen;
    native.pool_id = 99;
    native.pool_namespace = "replacement namespace";
    native.objects = {{0, "replacement index"}};
    REQUIRE(state.release().has_value());
    const auto released = state.release();
    REQUIRE(released.has_value());
    CHECK(1 == released->projection->shard);
    CHECK((native.opened_pool_ids == std::vector<std::int64_t> {pool}));
    CHECK((native.selected_namespaces == std::vector<std::string> {space}));
    CHECK(resolver_opens == native.opens);
    CHECK_FALSE(native.admissions.at("index.0").closed);
}

TEST_CASE("Release distinguishes deleted physical pools from inaccessible ones",
          "[rgw][multipart][inventory][admission][pool]")
{
    fixture state;
    state.close_admissions();
    REQUIRE(state.release().has_value());
    bool deleted = false;
    SECTION("The recorded physical pool was deleted") {
        deleted = true; effect.projection.pool_open_status = -ENOENT;
    }
    SECTION("Pool access was denied") { effect.projection.pool_open_status = -EACCES; }
    const auto prior = effect.control.body;
    const auto result = state.release();
    if (deleted) {
        REQUIRE(result.has_value());
        CHECK(1 == result->projection->shard);
    } else {
        REQUIRE_FALSE(result.has_value());
        CHECK(-EACCES == result.error());
        CHECK(prior.contents_equal(effect.control.body));
    }
    CHECK(1 == effect.projection.admission_writes.size());
}

TEST_CASE("Guarded projection pages require their exact native admission owner and revision",
          "[rgw][multipart][inventory][admission][guard]")
{
    fixture state;
    state.close_admissions();
    REQUIRE(state.advance().has_value());
    auto& native = effect.projection;
    auto expected = -ESTALE;
    SECTION("The barrier was released") { native.admissions["index.0"].closed = false; }
    SECTION("The owner changed") { native.admissions["index.0"].owner = "foreign"; }
    SECTION("The admission revision changed") { ++native.admissions["index.0"].revision; }
    SECTION("The guard reply is malformed") { native.malformed_wire = true; expected = -EIO; }
    const auto prior = effect.control.body;
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
}

TEST_CASE("Cancelled native admission effects remain recoverable through the saved plan",
          "[rgw][multipart][inventory][admission][cancellation]")
{
    fixture state;
    state.prepare_admission();
    std::stop_source cancellation;
    SECTION("Before the native write") { cancellation.request_stop(); }
    SECTION("After a committed native barrier") { effect.projection.cancel_at_transition = &cancellation; }
    const auto result = state.quiesce(cancellation.get_token());
    REQUIRE_FALSE(result.has_value());
    CHECK(-ECANCELED == result.error());
    effect.projection.cancel_at_read = nullptr;
    effect.projection.cancel_at_transition = nullptr;
    REQUIRE(state.release().has_value());
    const auto released = state.release();
    REQUIRE(released.has_value());
    CHECK(1 == released->projection->shard);
    CHECK_FALSE(effect.projection.admissions.at("index.0").closed);
}

TEST_CASE("A lost release acknowledgement cannot reopen or steal a later owner's barrier",
          "[rgw][multipart][inventory][admission][release][commit]")
{
    fixture state;
    state.close_admissions();
    REQUIRE(state.release().has_value());
    effect.control.write_status = -ETIMEDOUT;
    const auto uncertain = state.release();
    REQUIRE_FALSE(uncertain.has_value());
    CHECK(-ETIMEDOUT == uncertain.error());
    CHECK_FALSE(effect.projection.admissions.at("index.0").closed);
    effect.projection.admissions["index.0"] = {.revision = 3, .owner = "new run", .closed = true};
    effect.control.write_status = 0;
    const auto writes = effect.projection.admission_writes.size();
    const auto result = state.release();
    REQUIRE(result.has_value());
    CHECK(1 == result->projection->shard);
    CHECK(writes == effect.projection.admission_writes.size());
    CHECK(effect.projection.admissions.at("index.0").closed);
    CHECK("new run" == effect.projection.admissions.at("index.0").owner);
}

TEST_CASE("Quiescence propagates native admission and method failures without granting closure",
          "[rgw][multipart][inventory][admission][failure]")
{
    fixture state;
    state.prepare_admission();
    auto expected = -EBUSY;
    SECTION("Another owner already closed admission") {
        effect.projection.admissions["index.0"] = {.revision = 9, .owner = "foreign", .closed = true};
        effect.projection.transition_method_error = -EBUSY;
    }
    SECTION("Per-method failure") { effect.projection.transition_method_error = expected = -EACCES; }
    SECTION("Native operation failure") { effect.projection.transition_status = expected = -ENOSPC; }
    SECTION("Malformed transition receipt") { effect.projection.malformed_transition = true; expected = -EIO; }
    const auto prior = effect.control.body;
    const auto result = state.quiesce();
    REQUIRE_FALSE(result.has_value());
    CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
}

TEST_CASE("A source cursor cannot precede its recorded admission closure",
          "[rgw][multipart][inventory][admission][wire]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    auto run = state.quiesce();
    REQUIRE(run.has_value());
    run->source = 1;
    effect.control.body.clear();
    encode(*run, effect.control.body);
    const auto result = state.inspect();
    REQUIRE_FALSE(result.has_value());
    CHECK(-EIO == result.error());
    CHECK(effect.projection.admission_writes.empty());
}

TEST_CASE("Release fences delayed quiescence before and after its native revision was captured",
          "[rgw][multipart][inventory][admission][race]")
{
    fixture state;
    REQUIRE(state.begin().has_value());
    REQUIRE(state.quiesce().has_value());
    bool captured = true, later_owner = false;
    SECTION("Release races with the first native revision read") { captured = false; }
    SECTION("Release overtakes a close with a persisted revision") {}
    SECTION("A later owner closes and releases before the stale close resumes") { later_owner = true; }
    if (captured) { REQUIRE(state.quiesce().has_value()); }
    auto finish_release = [&] {
        REQUIRE(state.release().has_value());
        const auto released = state.release();
        REQUIRE(released.has_value());
        CHECK(1 == released->projection->shard);
        CHECK_FALSE(effect.projection.admissions.at("index.0").closed);
        if (later_owner) {
            effect.projection.admissions["index.0"] = {.revision = 3, .owner = "later run", .closed = false};
        }
    };
    if (captured) { effect.projection.after_open = finish_release; }
    else { effect.projection.after_read = finish_release; }
    const auto delayed = state.quiesce();
    REQUIRE_FALSE(delayed.has_value());
    CHECK((captured ? -ESTALE : -EAGAIN) == delayed.error());
    CHECK_FALSE(effect.projection.admissions.at("index.0").closed);
    const auto actual = state.inspect();
    REQUIRE(actual.has_value());
    CHECK(multipart::metadata_projection_pass::release == actual->projection->pass);
    CHECK(1 == actual->projection->shard);
    if (later_owner) {
        CHECK("later run" == effect.projection.admissions.at("index.0").owner);
        CHECK(3 == effect.projection.admissions.at("index.0").revision);
    }
}

TEST_CASE("Guarded audit rejects an altered native admission precondition",
          "[rgw][multipart][inventory][admission][wire]")
{
    fixture state;
    state.close_admissions();
    REQUIRE(state.advance().has_value());
    auto run = state.inspect();
    REQUIRE(run.has_value());
    run->projection->shards[0].admission_precondition = 4;
    effect.control.body.clear();
    encode(*run, effect.control.body);
    const auto invalid = state.project();
    REQUIRE_FALSE(invalid.has_value());
    CHECK(-ESTALE == invalid.error());
}

TEST_CASE("Reshard preflight observes all current shard barriers through native OMAP",
          "[rgw][multipart][inventory][admission][reshard]")
{
    fixture state;
    state.bucket.layout.current_index.layout.normal.num_shards = 3;
    auto& native = effect.projection;
    native.objects = {{0, "index.0"}, {1, "index.1"}, {2, "index.2"}};
    auto expected = 0;
    SECTION("Un-enrolled shards have no admission records") {}
    SECTION("Released owners do not block reshards") {
        native.admissions["index.1"] = {.revision = 2, .owner = "released", .closed = false};
    }
    SECTION("Any closed shard blocks target publication") {
        native.admissions["index.2"] = {.revision = 1, .owner = "maintenance", .closed = true};
        expected = -EBUSY;
    }
    SECTION("Missing lazy index objects contain no barrier") { native.preflight_status = -ENOENT; }
    SECTION("A native read failure") { native.preflight_status = expected = -EACCES; }
    SECTION("An OMAP method failure") { native.preflight_method_error = expected = -EIO; }
    CHECK(expected == state.preflight());
    CHECK(0 == effect.mappings);
    CHECK(native.admission_reads.empty()); // No dependency on a new object-class method.
    CHECK(native.admission_writes.empty());
    if (!native.preflight_status || native.preflight_status == -ENOENT) {
        CHECK(3 == native.preflight_objects.size());
    }
}

TEST_CASE("Malformed reshard admission records fail closed under bounded native reads",
          "[rgw][multipart][inventory][admission][reshard][wire]")
{
    fixture state;
    auto& bytes = effect.projection.preflight_raw["index.0"];
    cls::rgw::multipart_admission_record record {.revision = 1, .owner = "owner", .closed = false};
    SECTION("Malformed data") { bytes.append("bad"); }
    SECTION("A future compatible record") {
        encode(record, bytes);
        auto body = bytes.to_str(); body.front() = 3;
        bytes.clear(); bytes.append(body);
    }
    SECTION("Trailing record data") { encode(record, bytes); bytes.append("tail"); }
    SECTION("An oversized record") {
        bytes.append(std::string(cls::rgw::maximum_multipart_admission_owner_bytes + 65, 'x'));
    }
    SECTION("An absent native revision") { record.revision = 0; encode(record, bytes); }
    SECTION("An absent owner") { record.owner.clear(); encode(record, bytes); }
    CHECK(-EIO == state.preflight());
    CHECK(1 == effect.projection.preflight_objects.size());
}

TEST_CASE("Reshard preflight respects topology and configured native I/O bounds",
          "[rgw][multipart][inventory][admission][reshard][bounds]")
{
    fixture state;
    int expected = 0;
    SECTION("An unsharded native layout") {
      state.bucket.layout.current_index.layout.normal.num_shards = 0;
    }
    SECTION("A noncontiguous shard resolver") { effect.projection.objects = {{1, "index.0"}}; expected = -EIO; }
    SECTION("An incomplete shard resolver") { effect.projection.objects.clear(); expected = -EIO; }
    SECTION("A duplicate physical index object") {
        state.bucket.layout.current_index.layout.normal.num_shards = 2;
        effect.projection.objects.emplace(1, "index.0"); expected = -EIO;
    }
    SECTION("No allowed native I/O concurrency") {
        REQUIRE(0 == state.context._conf.set_val("rgw_bucket_index_max_aio", "0")); expected = -EINVAL;
    }
    CHECK(expected == state.preflight());
    CHECK(effect.projection.admission_writes.empty());
    if (expected) { CHECK(effect.projection.preflight_objects.empty()); }
}

TEST_CASE("Protection persists its bounded plan and actual native version before release",
          "[rgw][multipart][inventory][floor]")
{
    fixture state;
    auto& native = effect.projection;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    native.objects.emplace(1, "index.1"); native.epochs.push_back(29);
    state.audit_closed();
    auto run = state.protect();
    REQUIRE(run.has_value());
    CHECK(multipart::metadata_projection_pass::protect == run->projection->pass);
    CHECK(native.seals.empty());
    CHECK(4 == effect.control.body.to_str().front());
    CHECK(-EBUSY == state.project().error());
    run = state.protect();
    REQUIRE(run.has_value());
    CHECK(1 == run->projection->shard);
    CHECK(27 == run->projection->shards[0].epoch);
    CHECK(1 == *run->projection->shards[0].admission_precondition);
    CHECK(native.admissions.at("index.0").source_protocol_required);
    CHECK_FALSE(native.admissions.at("index.1").source_protocol_required);
    CHECK(-EBUSY == state.preflight());
    run = state.protect();
    REQUIRE(run.has_value());
    CHECK(run->projection->finished());
    CHECK(multipart::metadata_projection_pass::protected_protocol == run->projection->pass);
    CHECK(37 == run->projection->shards[1].epoch);
    const auto writes = native.seals.size();
    REQUIRE(state.protect().has_value());
    REQUIRE(state.project().has_value());
    CHECK(writes == native.seals.size());
    REQUIRE(state.release().has_value());
    REQUIRE(state.release().has_value());
    REQUIRE(state.release().has_value());
    CHECK_FALSE(native.admissions.at("index.0").closed);
    CHECK_FALSE(native.admissions.at("index.1").closed);
    CHECK(native.admissions.at("index.0").source_protocol_required);
    CHECK(native.admissions.at("index.1").source_protocol_required);
    auto preflight = multipart::check_multipart_admission(state.dpp, state.rados, state.bucket, null_yield);
    REQUIRE(preflight.has_value()); CHECK(multipart::metadata_index_mode::source_protocol == *preflight);
    CHECK(-EBUSY == state.protect().error());
}

TEST_CASE("Protection recovers a committed first floor without predicting its native version",
          "[rgw][multipart][inventory][floor][commit]")
{
    fixture state;
    state.audit_closed();
    REQUIRE(state.protect().has_value());
    auto& native = effect.projection;
    bool committed = true, progress = false;
    SECTION("Native reply lost after install") {
        native.transition_status = -ETIMEDOUT; native.commit_transition_on_error = true;
    }
    SECTION("Native write never committed") { committed = false; native.transition_status = -EACCES; }
    SECTION("Control reply lost after commit") {
        effect.control.write_status = -ETIMEDOUT; effect.control.commit_on_error = true; progress = true;
    }
    SECTION("Control write never committed") { effect.control.write_status = -EACCES; }
    const auto failed = state.protect();
    REQUIRE_FALSE(failed.has_value());
    CHECK(committed == native.admissions.at("index.0").source_protocol_required);
    native.transition_status = 0; effect.control.write_status = 0;
    const auto calls = native.seals.size();
    const auto recovered = state.protect();
    REQUIRE(recovered.has_value());
    CHECK(recovered->projection->finished());
    CHECK(calls + (progress ? 0 : 1) == native.seals.size());
    CHECK(2 == native.admissions.at("index.0").revision);
    CHECK(native.epochs[0] == recovered->projection->shards[0].epoch);
}

TEST_CASE("Protection fails closed for stale guards and invalid actual version receipts",
          "[rgw][multipart][inventory][floor][guard]")
{
    fixture state;
    state.audit_closed();
    REQUIRE(state.protect().has_value());
    auto& native = effect.projection;
    auto expected = -ESTALE;
    SECTION("Mutation after audit") { ++native.epochs[0]; }
    SECTION("Released owner") { native.admissions.at("index.0").closed = false; }
    SECTION("Foreign owner") { native.admissions.at("index.0").owner = "other"; }
    SECTION("Foreign revision") { native.admissions.at("index.0").revision += 3; }
    SECTION("Changed current generation") { ++state.bucket.layout.current_index.gen; }
    SECTION("Missing native version receipt") { native.reported_epoch = 0; expected = -EIO; }
    SECTION("Regressed native version receipt") { native.reported_epoch = 18; expected = -EIO; }
    SECTION("Invalid native wire receipt") { native.malformed_transition = true; expected = -EIO; }
    const auto body = effect.control.body;
    const auto result = state.protect();
    REQUIRE_FALSE(result.has_value()); CHECK(expected == result.error());
    CHECK(body.contents_equal(effect.control.body));
}

TEST_CASE("Protection requires closed admission and the completed local projection audit",
          "[rgw][multipart][inventory][floor][eligibility]")
{
    fixture state;
    SECTION("Unquiesced inventory") { state.finish_sources(); REQUIRE(state.project().has_value()); }
    SECTION("Unwalked sources") { state.close_admissions(); }
    SECTION("Incomplete projection audit") {
        state.close_admissions(); REQUIRE(state.advance().has_value()); REQUIRE(state.project().has_value());
    }
    const auto result = state.protect();
    REQUIRE_FALSE(result.has_value()); CHECK(-EBUSY == result.error());
    CHECK(effect.projection.seals.empty());
}

TEST_CASE("Native target generation initializes every shard floor before caller publication",
          "[rgw][multipart][inventory][floor][generation]")
{
    fixture state;
    auto target = state.bucket.layout.current_index;
    target.gen += 1; target.layout.normal.num_shards = 2;
    effect.projection.objects.emplace(1, "index.1");
    auto expected = 0;
    SECTION("Every target shard") {}
    SECTION("Native failure") { effect.projection.layout_status = expected = -EACCES; }
    SECTION("Incomplete target binding") { effect.projection.objects.erase(1); expected = -EIO; }
    SECTION("No permitted target I/O concurrency") {
        REQUIRE(0 == state.context._conf.set_val("rgw_bucket_index_max_aio", "0")); expected = -EINVAL;
    }
    const auto status = multipart::require_multipart_protocol(state.dpp, state.rados, state.bucket, target,
        multipart::metadata_index_mode::source_protocol, null_yield);
    CHECK(expected == status);
    if (!expected) { CHECK(2 == effect.projection.layout_writes.size()); }
    CHECK(effect.projection.admission_writes.empty());
}

TEST_CASE("Cancellation after native floor installation retains its recovery path",
          "[rgw][multipart][inventory][floor][cancellation]")
{
    fixture state;
    state.audit_closed();
    REQUIRE(state.protect().has_value());
    std::stop_source cancellation;
    effect.projection.cancel_at_transition = &cancellation;
    const auto cancelled = state.protect(cancellation.get_token());
    REQUIRE_FALSE(cancelled.has_value()); CHECK(-ECANCELED == cancelled.error());
    CHECK(effect.projection.admissions.at("index.0").source_protocol_required);
    effect.projection.cancel_at_transition = nullptr;
    const auto recovered = state.protect();
    REQUIRE(recovered.has_value()); CHECK(recovered->projection->finished());
    CHECK(2 == effect.projection.admissions.at("index.0").revision);
}

TEST_CASE("Release covers an unrecorded floor and fences a delayed protection attempt",
          "[rgw][multipart][inventory][floor][race]")
{
    fixture state;
    state.audit_closed();
    REQUIRE(state.protect().has_value());
    bool sealed = false, released = false;
    auto cleanup = [&] {
        REQUIRE(state.release().has_value()); // Abandon the control first.
        REQUIRE(state.release().has_value()); // Visit even an unrecorded native floor.
        released = true;
    };
    SECTION("Release overtakes the seal") { effect.projection.after_open = cleanup; }
    SECTION("Seal commits before release abandons its control") {
        sealed = true;
        effect.control.before_write = [&](const auto&) {
            if (released) { return; }
            released = true; // Avoid recursive control-write hooks during cleanup.
            cleanup();
        };
    }
    const auto result = state.protect();
    REQUIRE_FALSE(result.has_value()); CHECK((sealed ? -EAGAIN : -ESTALE) == result.error());
    REQUIRE(released);
    effect.control.before_write = {};
    const auto& admission = effect.projection.admissions.at("index.0");
    CHECK_FALSE(admission.closed);
    CHECK(sealed == admission.source_protocol_required);
    const auto run = state.inspect();
    REQUIRE(run.has_value());
    CHECK(multipart::metadata_projection_pass::release == run->projection->pass);
    CHECK(1 == run->projection->shard);
    CHECK(-EBUSY == state.protect().error());
}

TEST_CASE("Floor-aware source reshard requests use the native status wire type",
          "[rgw][multipart][inventory][floor][reshard]")
{
    fixture state;
    CHECK(0 == multipart::set_multipart_resharding(state.dpp, state.rados, state.bucket,
        cls_rgw_reshard_status::IN_LOGRECORD, null_yield));
    REQUIRE(1 == effect.projection.layout_writes.size());
    CHECK("set_bucket_multipart_resharding" == effect.projection.layout_writes[0].second);
}

TEST_CASE("Reshard preflight inherits the strongest source floor even with an ownerless genesis",
          "[rgw][multipart][inventory][floor][preflight]")
{
    fixture state;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    effect.projection.objects.emplace(1, "index.1");
    effect.projection.admissions["index.1"] = {.revision = 1, .source_protocol_required = true};
    const auto floor = multipart::check_multipart_admission(state.dpp, state.rados, state.bucket, null_yield);
    REQUIRE(floor.has_value()); CHECK(multipart::metadata_index_mode::source_protocol == *floor);
    CHECK(2 == effect.projection.preflight_objects.size());
}

TEST_CASE("Final epoch checks need no projection scan or repeated admission reply",
          "[rgw][multipart][inventory][projection][epoch-assertion]")
{
    fixture state;
    bool quiesced = false;
    SECTION("An ordinary audit") {}
    SECTION("An audit behind owned admission") { quiesced = true; }
    if (quiesced) {
        state.close_admissions(); REQUIRE(state.advance().has_value());
    } else {
        state.finish_sources();
    }
    REQUIRE(state.project().has_value());
    const auto walked = state.project();
    REQUIRE(walked.has_value());
    CHECK(multipart::metadata_projection_pass::epochs == walked->projection->pass);
    auto& native = effect.projection;
    const auto primary_reads = native.primary_reads.size();
    const auto reverse_reads = native.reverse_reads.size();
    const auto admission_reads = native.admission_reads.size();
    const auto epoch = native.epochs[0];
    native.malformed_wire = true; // There is no remaining CLS payload to decode.
    const auto complete = state.project(1, 1);
    REQUIRE(complete.has_value()); CHECK(complete->projection->finished());
    REQUIRE(1 == native.epoch_checks.size());
    CHECK(epoch == native.epoch_checks[0].second);
    CHECK(epoch == complete->projection->shards[0].epoch);
    CHECK(primary_reads == native.primary_reads.size());
    CHECK(reverse_reads == native.reverse_reads.size());
    CHECK(admission_reads == native.admission_reads.size());
    CHECK_FALSE(effect.control.existence_guard);
    CHECK_FALSE(effect.control.expected_epoch.has_value());
}

TEST_CASE("Native epoch checks normalize version conflicts and retain other errors",
          "[rgw][multipart][inventory][projection][epoch-assertion][failure]")
{
    fixture state;
    state.finish_sources();
    REQUIRE(state.project().has_value()); REQUIRE(state.project().has_value());
    auto& native = effect.projection;
    auto expected = -ESTALE;
    SECTION("A newer native version") { ++native.epochs[0]; }
    SECTION("A regressed native version") { --native.epochs[0]; }
    SECTION("A missing physical index object") { native.read_status = expected = -ENOENT; }
    SECTION("A native permission error") { native.read_status = expected = -EACCES; }
    SECTION("An unknown read outcome") { native.read_status = expected = -ETIMEDOUT; }
    const auto prior = effect.control.body;
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value()); CHECK(expected == result.error());
    CHECK(prior.contents_equal(effect.control.body));
    CHECK(1 == native.epoch_checks.size());
}

TEST_CASE("Epoch binding and control CAS cover release on either side of the final native check",
          "[rgw][multipart][inventory][projection][epoch-assertion][release]")
{
    fixture state;
    state.close_admissions(); REQUIRE(state.advance().has_value());
    REQUIRE(state.project().has_value()); REQUIRE(state.project().has_value());
    auto& native = effect.projection;
    const auto epoch = native.epochs[0];
    auto expected = -ESTALE;
    bool reopen = true, after_read = false;
    SECTION("Admission reopens before the version check") {}
    SECTION("Only control abandonment precedes the check") { reopen = false; expected = -EAGAIN; }
    SECTION("Admission reopens after the version check") { after_read = true; expected = -EAGAIN; }
    auto cleanup = [&] {
        REQUIRE(state.release().has_value());
        if (reopen) { REQUIRE(state.release().has_value()); }
    };
    if (after_read) { native.after_read = cleanup; }
    else { native.after_open = cleanup; }
    const auto result = state.project();
    REQUIRE_FALSE(result.has_value()); CHECK(expected == result.error());
    REQUIRE(1 == native.epoch_checks.size()); CHECK(epoch == native.epoch_checks[0].second);
    CHECK(reopen == (epoch < native.epochs[0]));
    const auto abandoned = state.inspect();
    REQUIRE(abandoned.has_value());
    CHECK(multipart::metadata_projection_pass::release == abandoned->projection->pass);
    CHECK((reopen ? 1 : 0) == abandoned->projection->shard);
}

TEST_CASE("Final native epoch checks preserve cancellation and unknown control-write recovery",
          "[rgw][multipart][inventory][projection][epoch-assertion][recovery]")
{
    fixture state;
    state.finish_sources();
    REQUIRE(state.project().has_value()); REQUIRE(state.project().has_value());
    std::stop_source cancellation;
    auto expected = -ECANCELED;
    bool committed = false;
    SECTION("Cancellation after the native check") { effect.projection.cancel_at_read = &cancellation; }
    SECTION("Control write failed without a commit") { effect.control.write_status = expected = -EACCES; }
    SECTION("Control write committed but its acknowledgement was lost") {
        effect.control.write_status = expected = -ETIMEDOUT;
        effect.control.commit_on_error = committed = true;
    }
    const auto prior = effect.control.body;
    const auto result = state.project(2, 1024, cancellation.get_token());
    REQUIRE_FALSE(result.has_value()); CHECK(expected == result.error());
    CHECK(committed != prior.contents_equal(effect.control.body));
    effect.projection.cancel_at_read = nullptr; effect.control.write_status = 0;
    const auto recovered = state.project();
    REQUIRE(recovered.has_value()); CHECK(recovered->projection->finished());
    CHECK((committed ? 1 : 2) == effect.projection.epoch_checks.size());
}

TEST_CASE("Final epoch groups respect the work limit and save one control per group",
          "[rgw][multipart][inventory][projection][epoch-batch]")
{
    std::uint32_t maximum = 2;
    SECTION("A bounded intermediate group") {}
    SECTION("One shard per call") { maximum = 1; }
    SECTION("A group larger than the remaining shards") { maximum = 1024; }
    for (const auto quiesced : std::array {false, true}) {
        fixture state;
        state.prepare_epoch_checks(5, quiesced);
        auto& native = effect.projection;
        const auto writes = effect.control.writes;
        const auto primary_reads = native.primary_reads.size();
        const auto reverse_reads = native.reverse_reads.size();
        const auto admission_reads = native.admission_reads.size();
        unsigned calls = 0;
        auto run = state.inspect();
        REQUIRE(run.has_value());
        while (!run->projection->finished()) {
            const auto previous = run->projection->shard;
            run = state.project(maximum, 1);
            REQUIRE(run.has_value());
            const auto expected = std::min<std::uint32_t>(5, previous + maximum);
            CHECK(expected == run->projection->shard);
            CHECK(expected == native.epoch_checks.size());
            ++calls;
            CHECK(writes + calls == effect.control.writes);
        }
        CHECK((5 + maximum - 1) / maximum == calls);
        CHECK(primary_reads == native.primary_reads.size());
        CHECK(reverse_reads == native.reverse_reads.size());
        CHECK(admission_reads == native.admission_reads.size());
        for (unsigned ordinal = 0; ordinal < 5; ++ordinal) {
            CHECK("index." + std::to_string(ordinal) == native.epoch_checks[ordinal].first);
            CHECK(native.epochs[ordinal] == native.epoch_checks[ordinal].second);
        }
    }
}

TEST_CASE("A failed member retains the whole prior epoch-group cursor",
          "[rgw][multipart][inventory][projection][epoch-batch][failure]")
{
    fixture state;
    state.prepare_epoch_checks(5);
    REQUIRE(state.project(2).has_value());
    auto& native = effect.projection;
    auto expected = -ESTALE;
    SECTION("A later shard changed") { native.after_read = [&] { ++native.epochs[3]; }; }
    SECTION("A later shard cannot be read") {
        expected = -EACCES; native.after_read = [&] { native.read_status = -EACCES; };
    }
    SECTION("A later shard disappeared") {
        expected = -ENOENT; native.after_read = [&] { native.read_status = -ENOENT; };
    }
    const auto prior = effect.control.body;
    const auto writes = effect.control.writes;
    const auto failed = state.project(2);
    REQUIRE_FALSE(failed.has_value()); CHECK(expected == failed.error());
    CHECK(prior.contents_equal(effect.control.body)); CHECK(writes == effect.control.writes);
    REQUIRE(4 == native.epoch_checks.size());
    CHECK("index.2" == native.epoch_checks[2].first);
    CHECK("index.3" == native.epoch_checks[3].first);
    const auto retained = state.inspect();
    REQUIRE(retained.has_value()); CHECK(2 == retained->projection->shard);
    if (expected != -ESTALE) {
        native.read_status = 0;
        const auto retried = state.project(2);
        REQUIRE(retried.has_value()); CHECK(4 == retried->projection->shard);
        CHECK("index.2" == native.epoch_checks[4].first);
    }
}

TEST_CASE("Epoch groups recover lost progress receipts from the durable cursor",
          "[rgw][multipart][inventory][projection][epoch-batch][commit]")
{
    fixture state;
    state.prepare_epoch_checks(5);
    bool committed = false;
    SECTION("A failed control write did not commit") { effect.control.write_status = -EACCES; }
    SECTION("A committed control acknowledgement was lost") {
        committed = effect.control.commit_on_error = true;
        effect.control.write_status = -ETIMEDOUT;
    }
    const auto result = state.project(2);
    REQUIRE_FALSE(result.has_value());
    CHECK((committed ? -ETIMEDOUT : -EACCES) == result.error());
    const auto recorded = state.inspect();
    REQUIRE(recorded.has_value()); CHECK((committed ? 2 : 0) == recorded->projection->shard);
    effect.control.write_status = 0;
    const auto recovered = state.project(2);
    REQUIRE(recovered.has_value()); CHECK((committed ? 4 : 2) == recovered->projection->shard);
    REQUIRE(4 == effect.projection.epoch_checks.size());
    CHECK((committed ? "index.2" : "index.0") == effect.projection.epoch_checks[2].first);
}

TEST_CASE("Epoch-group cancellation stops native work before any cursor commit",
          "[rgw][multipart][inventory][projection][epoch-batch][cancellation]")
{
    fixture state;
    state.prepare_epoch_checks(5);
    auto& native = effect.projection;
    std::stop_source cancellation;
    unsigned reads = 1;
    SECTION("Before the first member") { cancellation.request_stop(); reads = 0; }
    SECTION("After the first member") { native.cancel_at_read = &cancellation; }
    SECTION("After the last permitted member") {
        reads = 2; native.after_read = [&] { native.cancel_at_read = &cancellation; };
    }
    const auto prior = effect.control.body;
    const auto writes = effect.control.writes;
    const auto result = state.project(2, 1, cancellation.get_token());
    REQUIRE_FALSE(result.has_value()); CHECK(-ECANCELED == result.error());
    CHECK(prior.contents_equal(effect.control.body)); CHECK(writes == effect.control.writes);
    CHECK(reads == native.epoch_checks.size());
    native.cancel_at_read = nullptr;
    const auto recovered = state.project(3);
    REQUIRE(recovered.has_value()); CHECK(3 == recovered->projection->shard);
    const auto completed = state.project(3);
    REQUIRE(completed.has_value()); CHECK(completed->projection->finished());
}

TEST_CASE("Release racing an epoch group cannot restore an abandoned control",
          "[rgw][multipart][inventory][projection][epoch-batch][release]")
{
    fixture state;
    state.prepare_epoch_checks(3, true);
    bool reopen = false;
    SECTION("Abandonment precedes the remaining checks") {}
    SECTION("Release changes a member not yet checked") { reopen = true; }
    auto& native = effect.projection;
    native.after_read = [&] {
        REQUIRE(state.release().has_value());
        if (reopen) {
            for (unsigned ordinal = 0; ordinal < 3; ++ordinal) { REQUIRE(state.release().has_value()); }
        }
    };
    const auto result = state.project(3);
    REQUIRE_FALSE(result.has_value()); CHECK((reopen ? -ESTALE : -EAGAIN) == result.error());
    CHECK((reopen ? 2 : 3) == native.epoch_checks.size());
    const auto abandoned = state.inspect();
    REQUIRE(abandoned.has_value());
    CHECK(multipart::metadata_projection_pass::release == abandoned->projection->pass);
    CHECK((reopen ? 3 : 0) == abandoned->projection->shard);
}

TEST_CASE("Activation persists its plan and installs the native format after the held audit",
          "[rgw][multipart][inventory][activation]")
{
    fixture state;
    auto& native = effect.projection;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    native.objects.emplace(1, "index.1"); native.epochs.push_back(29);
    SECTION("Activate directly after the completed held audit") { state.audit_closed(); }
    SECTION("Activate after optional protocol protection") { state.protect_closed(); }
    const auto seals = native.seals.size();
    auto run = state.activate();
    REQUIRE(run.has_value());
    CHECK(multipart::metadata_projection_pass::activate == run->projection->pass);
    CHECK(4 == effect.control.body.to_str()[0]); CHECK(4 == effect.control.body.to_str()[1]);
    CHECK(seals == native.seals.size());
    CHECK(-EBUSY == state.project().error());
    run = state.activate(); REQUIRE(run.has_value());
    CHECK(1 == run->projection->shard); CHECK(native.headers["index.0"].multipart_ordered);
    CHECK(native.admissions["index.0"].source_protocol_required);
    CHECK_FALSE(native.headers["index.1"].multipart_ordered);
    const auto mixed = multipart::multipart_upload_listing_mode(state.dpp, state.rados, state.bucket, null_yield);
    REQUIRE_FALSE(mixed.has_value()); CHECK(-EAGAIN == mixed.error());
    run = state.activate(); REQUIRE(run.has_value());
    CHECK(multipart::metadata_projection_pass::active == run->projection->pass);
    CHECK(run->projection->finished());
    const auto active = multipart::multipart_upload_listing_mode(state.dpp, state.rados, state.bucket, null_yield);
    REQUIRE(active.has_value()); CHECK(multipart::metadata_index_mode::ordered_v1 == *active);
    CHECK(-EBUSY == state.preflight());
    REQUIRE(state.release().has_value());
    REQUIRE(state.release().has_value()); REQUIRE(state.release().has_value());
    CHECK(native.headers["index.0"].multipart_ordered); CHECK(native.headers["index.1"].multipart_ordered);
    const auto released = state.inspect(); REQUIRE(released.has_value());
    CHECK(3 == effect.control.body.to_str()[0]);
    const auto inherited = multipart::check_multipart_admission(state.dpp, state.rados, state.bucket, null_yield);
    REQUIRE(inherited.has_value()); CHECK(multipart::metadata_index_mode::ordered_v1 == *inherited);
}

TEST_CASE("Activation requires a completed audit behind held admission",
          "[rgw][multipart][inventory][activation][guard]")
{
    fixture state;
    SECTION("No projection audit") { REQUIRE(state.begin().has_value()); }
    SECTION("Sources have not finished") { state.close_admissions(); }
    SECTION("The final epoch checks have not finished") { state.prepare_epoch_checks(1, true); }
    SECTION("A completed audit without held admission") {
        state.finish_sources();
        auto run = state.project(); REQUIRE(run.has_value());
        while (!run->projection->finished()) { run = state.project(); REQUIRE(run.has_value()); }
    }
    SECTION("The audited run was abandoned") { state.audit_closed(); REQUIRE(state.release().has_value()); }
    const auto before = effect.control.body;
    const auto seals = effect.projection.seals.size();
    const auto result = state.activate();
    REQUIRE_FALSE(result.has_value()); CHECK(-EBUSY == result.error());
    CHECK(before.contents_equal(effect.control.body)); CHECK(seals == effect.projection.seals.size());
    CHECK_FALSE(effect.projection.headers["index.0"].multipart_ordered);
}

TEST_CASE("Activation recovers an uncertain plan before attempting native changes",
          "[rgw][multipart][inventory][activation][plan]")
{
    fixture state;
    state.audit_closed();
    bool committed = false;
    SECTION("The plan was not committed") { effect.control.write_status = -EACCES; }
    SECTION("The plan committed but its reply was lost") {
        effect.control.write_status = -ETIMEDOUT; effect.control.commit_on_error = committed = true;
    }
    const auto result = state.activate(); REQUIRE_FALSE(result.has_value());
    CHECK(effect.projection.seals.empty());
    CHECK_FALSE(effect.projection.headers["index.0"].multipart_ordered);
    effect.control.write_status = 0;
    auto run = state.activate(); REQUIRE(run.has_value());
    if (!committed) { CHECK(effect.projection.seals.empty()); run = state.activate(); REQUIRE(run.has_value()); }
    CHECK(multipart::metadata_projection_pass::active == run->projection->pass);
    CHECK(1 == effect.projection.seals.size());
    CHECK(2 == effect.projection.admissions["index.0"].revision);
}

TEST_CASE("Activation recovers native and control commits with lost receipts",
          "[rgw][multipart][inventory][activation][commit]")
{
    fixture state;
    state.audit_closed(); REQUIRE(state.activate().has_value());
    auto& native = effect.projection;
    bool installed = true, saved = false;
    SECTION("Native install committed but reply was lost") {
        native.transition_status = -ETIMEDOUT; native.commit_transition_on_error = true;
    }
    SECTION("Native install did not commit") { native.transition_status = -EACCES; installed = false; }
    SECTION("Control write did not commit") { effect.control.write_status = -EACCES; }
    SECTION("Control commit reply was lost") {
        effect.control.write_status = -ETIMEDOUT; effect.control.commit_on_error = saved = true;
    }
    const auto failed = state.activate(); REQUIRE_FALSE(failed.has_value());
    CHECK(installed == native.headers["index.0"].multipart_ordered);
    const auto seals = native.seals.size();
    native.transition_status = 0; effect.control.write_status = 0;
    const auto recovered = state.activate(); REQUIRE(recovered.has_value());
    CHECK(multipart::metadata_projection_pass::active == recovered->projection->pass);
    CHECK(seals + (saved ? 0 : 1) == native.seals.size());
    CHECK(2 == native.admissions["index.0"].revision);
    CHECK(native.epochs[0] == recovered->projection->shards[0].epoch);
}

TEST_CASE("Release fences delayed activation and preserves an unrecorded installed format",
          "[rgw][multipart][inventory][activation][release]")
{
    fixture state;
    state.audit_closed(); REQUIRE(state.activate().has_value());
    bool installed = false, released = false;
    auto cleanup = [&] {
        REQUIRE(state.release().has_value()); REQUIRE(state.release().has_value()); released = true;
    };
    SECTION("Release overtakes activation") { effect.projection.after_open = cleanup; }
    SECTION("Activation commits before control abandonment") {
        installed = true;
        effect.control.before_write = [&](const auto&) {
            if (released) { return; }
            released = true; cleanup();
        };
    }
    const auto result = state.activate(); REQUIRE_FALSE(result.has_value());
    CHECK((installed ? -EAGAIN : -ESTALE) == result.error());
    effect.control.before_write = {};
    CHECK(installed == effect.projection.headers["index.0"].multipart_ordered);
    CHECK_FALSE(effect.projection.admissions["index.0"].closed);
    const auto run = state.inspect(); REQUIRE(run.has_value());
    CHECK(multipart::metadata_projection_pass::release == run->projection->pass);
}

TEST_CASE("Native listing selection rejects mixed or malformed active generations",
          "[rgw][multipart][inventory][activation][mode]")
{
    fixture state;
    auto& native = effect.projection;
    state.bucket.layout.current_index.layout.normal.num_shards = 2;
    native.objects.emplace(1, "index.1"); native.epochs.push_back(29);
    for (const auto& [id, object] : native.objects) {
        native.headers[object].multipart_ordered = true;
        native.admissions[object] = {.revision = 1, .source_protocol_required = true};
    }
    auto expected = 0;
    SECTION("Every shard is active") {}
    SECTION("One shard remains protected") { native.headers["index.1"].multipart_ordered = false; expected = -EAGAIN; }
    SECTION("An active header has no protocol floor") { native.admissions.erase("index.1"); expected = -EIO; }
    SECTION("An active header is malformed") { native.preflight_headers["index.1"].append("bad"); expected = -EIO; }
    SECTION("A protected shard lost its header") { native.preflight_headers["index.1"] = {}; expected = -EIO; }
    const auto selected = multipart::multipart_upload_listing_mode(state.dpp, state.rados, state.bucket, null_yield);
    if (expected) { REQUIRE_FALSE(selected.has_value()); CHECK(expected == selected.error()); }
    else { REQUIRE(selected.has_value()); CHECK(multipart::metadata_index_mode::ordered_v1 == *selected); }
}

TEST_CASE("Native target initialization preserves the active listing format",
          "[rgw][multipart][inventory][activation][generation]")
{
    fixture state;
    auto target = state.bucket.layout.current_index; ++target.gen;
    CHECK(0 == multipart::require_multipart_protocol(state.dpp, state.rados, state.bucket, target,
        multipart::metadata_index_mode::ordered_v1, null_yield));
    REQUIRE(1 == effect.projection.layout_writes.size());
    CHECK("bucket_require_multipart_listing" == effect.projection.layout_writes[0].second);
}
