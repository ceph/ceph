// RGW CLS boundary tests: actual plugin registration, native wire and read effects.
// Controlled OMAP admission replaces I/O, without claiming live OSD coverage.
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_const.h"
#include "cls/rgw/cls_rgw_protocol.h"
#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "rgw/datum/adapters/cls/write.h"
#include "cls/rgw/cls_rgw_gc_protocol.h"
#include "cls/typed_client.h"
#include "common/config_proxy.h"
#include "common/ceph_json.h"
#include "osd/osd_types.h"
#include "driver/rados/rgw_multipart_index.h"
#include "cls/typed_server.h"
#include "objclass/objclass.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <dlfcn.h>
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <vector>

namespace {
using bytes = ::ceph::buffer::list;
using rows = std::map<std::string, bytes>;
const std::string instance_prefix {"\x80" "1000_"};
const std::string olh_prefix {"\x80" "1001_"};
const std::string outbox_prefix {"\x80" "3000_"};

struct read_effect final {
    bool exact;
    std::string after;
    std::string prefix;
    uint64_t maximum;
    bool keys_only = false;
};

struct storage final {
    ConfigProxy configuration {false};

    object_info_t information;
    rows values;
    rows attrs;
    bytes header;
    std::vector<read_effect> effects;
    uint64_t byte_limit = std::numeric_limits<uint64_t>::max();
    int fail_call = -1;
    int header_read_status = 0;
    int header_write_status = 0;
    unsigned header_writes = 0;
    int write_status = 0;
    unsigned row_writes = 0;
    int fail_write_call = -1;
    int by_keys_status = 0;
    uint64_t key_entry_limit = std::numeric_limits<uint64_t>::max();
    uint64_t ranged_value_bytes = 0;
    unsigned row_removals = 0;
    unsigned xattr_writes = 0;
};

::cls_method_cxx_call_t list_method = nullptr;
::cls_method_cxx_call_t check_method = nullptr;
::cls_method_cxx_call_t rebuild_method = nullptr;
::cls_method_cxx_call_t bucket_method = nullptr;
::cls_method_cxx_call_t guarded_bucket_method = nullptr;
::cls_method_cxx_call_t multipart_candidates_method = nullptr;
::cls_method_cxx_call_t multipart_projection_method = nullptr;
::cls_method_cxx_call_t multipart_admission_method = nullptr;
::cls_method_cxx_call_t multipart_admission_transition_method = nullptr;
::cls_method_cxx_call_t set_resharding_method = nullptr;
::cls_method_cxx_call_t multipart_seal_method = nullptr;
::cls_method_cxx_call_t multipart_require_protocol_method = nullptr;
::cls_method_cxx_call_t multipart_require_listing_method = nullptr;
::cls_method_cxx_call_t multipart_resharding_method = nullptr;
::cls_method_cxx_call_t bilog_method = nullptr;
::cls_method_cxx_call_t olh_method = nullptr;
::cls_method_cxx_call_t gc_method = nullptr;
::cls_method_cxx_call_t prepare_method = nullptr;
::cls_method_cxx_call_t complete_method = nullptr;
::cls_method_cxx_call_t link_method = nullptr;
::cls_method_cxx_call_t unlink_method = nullptr;
::cls_method_cxx_call_t work_get_method = nullptr;
::cls_method_cxx_call_t cancel_observer_method = nullptr;
::cls_method_cxx_call_t complete_create_method = nullptr;
::cls_method_cxx_call_t complete_initialize_method = nullptr;
::cls_method_cxx_call_t complete_absence_method = nullptr;
::cls_method_cxx_call_t complete_retire_method = nullptr;
::cls_method_cxx_call_t suggest_method = nullptr;
::cls_method_cxx_call_t put_method = nullptr;
::cls_method_cxx_call_t put_entries_method = nullptr;
cls_method_cxx_call_t outbox_ack_method = nullptr;
cls_method_cxx_call_t store_pg_ver_method = nullptr;

struct staged_read final {
    std::string class_name;
    std::string method;
    bytes input;
    std::unique_ptr<::librados::ObjectOperationCompletion> callback;
    bytes *reply = nullptr;
};
staged_read staged;

using bucket_protocol = ::cls::rgw::bucket_list_protocol;
static_assert(::cls::read_outcome_protocol<bucket_protocol>);
static_assert(!::cls::read_protocol<bucket_protocol>);
static_assert(!::cls::read_outcome_protocol<int>);
static_assert(::cls::read_protocol<::cls::rgw::bilog_list_protocol>);
static_assert(::cls::read_protocol<::cls::rgw::read_olh_log_protocol>);
static_assert(::cls::read_protocol<::cls::rgw::multipart_candidates_protocol>);
static_assert(::cls::read_protocol<::cls::rgw::multipart_projection_protocol>);
struct incomplete_record;
static_assert(!::cls::native_record<incomplete_record>);
static_assert(!::cls::native_record<void>);
static_assert(!::cls::native_record<const ::rgw_cls_list_op>);
static_assert(!::cls::native_record<::rgw_cls_list_op&>);
constexpr auto bucket_handler = [](::cls::read_context&, const ::rgw_cls_list_op&) {
    return ::rgw_cls_list_ret {};
};
static_assert(!::cls::read_handler<bucket_protocol, bucket_handler>);

struct throwing_bucket_callback final {
    void operator()(bucket_protocol::completion_type) const {}
};
static_assert(!::cls::read_completion<bucket_protocol, throwing_bucket_callback>);

struct bucket_callback final {
    void operator()(bucket_protocol::completion_type) const noexcept {}
};
template <typename Request>
concept can_append_bucket = requires(::librados::ObjectReadOperation& operation,
                                     const Request& request) {
    ::cls::append(operation, ::cls::rgw::bucket_list, request, bucket_callback {});
};
struct derived_bucket_request : ::rgw_cls_list_op {};
static_assert(can_append_bucket<::rgw_cls_list_op>);
static_assert(!can_append_bucket<derived_bucket_request>);
static_assert(!can_append_bucket<::rgw_cls_bi_list_op>);

std::string version_key(const std::string& name, const std::string& instance = {}) {
    return instance_prefix + name + std::string("\0i", 2) + instance;
}

bytes directory(const std::string& name, const std::string& instance = {}) {
    ::rgw_bucket_dir_entry entry;
    entry.key = {name, instance};
    entry.exists = true;
    entry.meta.category = RGWObjCategory::Main;
    entry.meta.size = 17;
    entry.meta.accounted_size = 19;
    bytes encoded;
    ::encode(entry, encoded);
    encoded.append("\0\xFFtail", 6);
    return encoded;
}

bytes logical_head(const std::string& name) {
    ::rgw_bucket_olh_entry entry;
    entry.key.name = name;
    bytes encoded;
    ::encode(entry, encoded);
    encoded.append("opaque", 6);
    return encoded;
}

class IndexData {
    std::unique_ptr<void, int (*)(void *) noexcept> plugin {nullptr, &::dlclose};

protected:
    storage context;

public:
    IndexData() {
        const auto override_path = std::getenv("CLS_RGW_TEST_PLUGIN");
        plugin.reset(::dlopen(override_path ? override_path : CLS_RGW_PLUGIN_PATH, RTLD_LAZY | RTLD_LOCAL));
        if (!plugin) { FAIL(::dlerror()); }
        const auto initialize = reinterpret_cast<void (*)()>(::dlsym(plugin.get(), "__cls_init"));
        if (!initialize) { FAIL(::dlerror()); }
        initialize();
        REQUIRE(list_method != nullptr);
        REQUIRE(check_method != nullptr);
        REQUIRE(rebuild_method != nullptr);
        REQUIRE(bucket_method != nullptr);
        REQUIRE(multipart_candidates_method != nullptr);
        REQUIRE(multipart_projection_method != nullptr);
        REQUIRE(multipart_admission_method != nullptr);
        REQUIRE(multipart_admission_transition_method != nullptr);
        REQUIRE(set_resharding_method != nullptr);
        REQUIRE(multipart_seal_method != nullptr);
        REQUIRE(multipart_require_protocol_method != nullptr);
        REQUIRE(multipart_require_listing_method != nullptr);
        REQUIRE(multipart_resharding_method != nullptr);
        REQUIRE(complete_create_method != nullptr);
        REQUIRE(complete_initialize_method != nullptr);
        REQUIRE(complete_absence_method != nullptr);
        REQUIRE(complete_retire_method != nullptr);
        REQUIRE(bilog_method != nullptr);
        REQUIRE(olh_method != nullptr);
        REQUIRE(gc_method != nullptr);
        REQUIRE(prepare_method != nullptr);
        REQUIRE(complete_method != nullptr);
        REQUIRE(link_method != nullptr);
        REQUIRE(unlink_method != nullptr);
        REQUIRE(work_get_method != nullptr);
        REQUIRE(suggest_method != nullptr);
        REQUIRE(put_method != nullptr);
        REQUIRE(put_entries_method != nullptr);
        REQUIRE(outbox_ack_method != nullptr);
        ::encode(::rgw_bucket_dir_header {}, context.header);
    }

    ~IndexData() {
        list_method = nullptr;
        check_method = nullptr;
        rebuild_method = nullptr;
        bucket_method = nullptr;
        guarded_bucket_method = nullptr;
        multipart_candidates_method = nullptr;
        multipart_projection_method = nullptr;
        multipart_admission_method = nullptr;
        multipart_admission_transition_method = nullptr;
        set_resharding_method = nullptr;
        multipart_seal_method = nullptr;
        multipart_require_protocol_method = nullptr;
        multipart_require_listing_method = nullptr;
        multipart_resharding_method = nullptr;
        complete_create_method = nullptr;
        complete_initialize_method = nullptr;
        complete_absence_method = nullptr;
        complete_retire_method = nullptr;
        bilog_method = nullptr;
        olh_method = nullptr;
        gc_method = nullptr;
        prepare_method = nullptr;
        complete_method = nullptr;
        link_method = nullptr;
        unlink_method = nullptr;
        work_get_method = nullptr;
        suggest_method = nullptr;
        put_method = nullptr;
        put_entries_method = nullptr;
        outbox_ack_method = nullptr;
        store_pg_ver_method = nullptr;
        staged = {};
    }

protected:
    int invoke(const ::cls_method_cxx_call_t method, const auto& request) {
        bytes output;
        return invoke(method, request, output);
    }

    int invoke(const ::cls_method_cxx_call_t method, const auto& request, bytes& output) {
        bytes input;
        using ::encode;
        encode(request, input);
        const auto before = context.values;
        const auto header = context.header;
        const auto attrs = context.attrs;
        auto result = method(&context, &input, &output);
        // Enforce the OSD write-reply bound for index and OLH completion:
        if (0 <= result &&
            (method == complete_method || method == link_method || method == unlink_method ||
             method == store_pg_ver_method) &&
            context.configuration->osd_max_write_op_reply_len < output.length()) {
            result = -EOVERFLOW;
        }

        // Emulate the OSD operation's transaction boundary, retaining effects.
        if (0 > result) {
            context.values = before;
            context.header = header;
            context.attrs = attrs;
        }
        return result;
    }

    auto stored_entry(const std::string& key) const {
        ::rgw_bucket_dir_entry entry;
        auto cursor = context.values.at(key).cbegin();
        ::decode(entry, cursor);
        REQUIRE(cursor.end());
        return entry;
    }

    auto stored_work(const std::string& token) {
        bytes output;
        const rgw_cls_salad_source_work_get_op request {
            .token = token, .include_staged = false, .include_event = false
        };
        REQUIRE(0 == invoke(work_get_method, request, output));
        rgw_cls_salad_source_work_get_ret result;
        auto cursor = output.cbegin();
        decode(result, cursor);
        REQUIRE(cursor.end());
        REQUIRE(result.work.has_value());

        return std::move(*result.work);
    }

    int suggest(const uint8_t operation, const ::rgw_bucket_dir_entry& entry) {
        bytes input, output;
        ::ceph::encode(operation, input);
        ::encode(entry, input);
        return suggest_method(&context, &input, &output);
    }

    int list(const ::rgw_cls_bi_list_op& request, ::rgw_cls_bi_list_ret& reply) {
        bytes input, output;
        ::encode(request, input);
        const int status = list_method(&context, &input, &output);
        if (0 == status) {
            auto cursor = output.cbegin();
            ::decode(reply, cursor);
        }
        return status;
    }
};


namespace {

rgw_cls_obj_complete_op catalog_completion()
{
    rgw_cls_obj_complete_op request;
    request.key = {"direct-object", {}};
    request.op_tag = "direct-token";
    request.ver.pool = 7;
    request.ver.epoch = 11;
    request.meta.category = RGWObjCategory::Main;
    request.meta.size = 17;
    request.meta.accounted_size = 17;
    request.catalog_reply = true;
    request.salad_outbox.emplace().source = {
        .token = request.op_tag,
        .bucket_name = "bucket",
        .bucket_instance = "bucket-instance",
        .object_name = request.key.name
    };

    return request;
}

rgw_cls_obj_prepare_op catalog_prepare(const rgw_cls_obj_complete_op& completion)
{
    rgw_cls_obj_prepare_op request;
    request.op = completion.op;
    request.key = completion.key;
    request.tag = completion.op_tag;
    request.salad_source = completion.salad_outbox->source;

    return request;
}

rgw_cls_link_olh_op captured_link()
{
    rgw_cls_link_olh_op request;
    request.key = {"versioned-object", "version-1"};
    request.op_tag = "link-token";
    request.olh_tag = "olh-tag";
    request.olh_epoch = 17;
    request.delete_marker = true;
    request.meta.category = RGWObjCategory::Main;
    request.salad_outbox.emplace().source = {
        .token = request.op_tag,
        .bucket_name = "bucket",
        .bucket_instance = "bucket-instance",
        .object_name = request.key.name,
        .object_instance = request.key.instance,
        .kind = rgw_cls_salad_source_work_kind::link
    };

    return request;
}

rgw_cls_obj_prepare_op olh_prepare(const RGWModifyOp operation)
{
    const auto link = captured_link();
    rgw_cls_obj_prepare_op request;
    request.op = operation;
    request.key = link.key;
    request.tag = link.op_tag;
    request.salad_source = link.salad_outbox->source;
    request.require_catalog_reply = true;
    if (CLS_RGW_OP_UNLINK_INSTANCE == operation) {
        request.salad_source->kind = rgw_cls_salad_source_work_kind::unlink;
    }
    return request;
}

cls::rgw::salad::completion_reply completion_reply(const bytes& output)
{
    cls::rgw::salad::completion_reply reply;
    auto cursor = output.cbegin();
    reply.decode(cursor);
    REQUIRE(cursor.end());

    return reply;
}

uint64_t returned_olh_epoch(const bytes& output, const bool canonical = false)
{
    if (canonical) {
        cls::rgw::salad::olh_completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        REQUIRE(cursor.end());
        REQUIRE(reply.epoch.has_value());

        return *reply.epoch;
    }

    REQUIRE(sizeof(uint64_t) == output.length());
    uint64_t epoch;
    auto cursor = output.cbegin();
    decode(epoch, cursor);
    REQUIRE(cursor.end());

    return epoch;
}

} // anonymous namespace

TEST_CASE_METHOD(IndexData, "Native completion returns the canonical event without another OMAP read",
                 "[cls][salad][completion]") {
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "1M"));
    auto request = catalog_completion();
    bool removing = false;
    SECTION("An ordinary write") {}
    SECTION("A native deletion") {
        removing = true;
        context.values.emplace(request.key.name, directory(request.key.name));
        request.op = CLS_RGW_OP_DEL;
        request.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::remove;
    }
    REQUIRE(0 == invoke(prepare_method, catalog_prepare(request)));
    context.effects.clear();
    bytes output;
    REQUIRE(0 == invoke(complete_method, request, output));
    auto reply = completion_reply(output);
    CHECK(rgw_cls_salad_source_work_state::published == reply.state);
    CHECK(1 == reply.event_position);
    REQUIRE(reply.event.has_value());
    CHECK(request.op_tag == reply.event->source.token);
    REQUIRE(1 == reply.event->exact_changes.size());
    CHECK((removing ? rgw_cls_salad_source_exact_action::remove
                    : rgw_cls_salad_source_exact_action::upsert) ==
          reply.event->exact_changes.front().action);
    CHECK((removing ? rgw_cls_salad_current_action::clear : rgw_cls_salad_current_action::set) ==
          reply.event->current_action);
    bytes canonical;
    encode(*reply.event, canonical);
    CHECK(canonical.contents_equal(context.values.at(outbox_prefix + "0000000000000001")));
    CHECK(std::ranges::none_of(context.effects, [](const auto& effect) {
        return effect.exact && effect.after.starts_with(outbox_prefix);
    }));

    const auto writes = context.row_writes;
    context.effects.clear();
    context.values.erase(outbox_prefix + "0000000000000001");
    output.clear();
    REQUIRE(0 == invoke(complete_method, request, output));
    reply = completion_reply(output);
    CHECK(rgw_cls_salad_source_work_state::published == reply.state);
    CHECK(1 == reply.event_position);
    CHECK_FALSE(reply.event.has_value());
    CHECK(writes == context.row_writes);
    CHECK(std::ranges::none_of(context.effects, [](const auto& effect) {
        return effect.exact && effect.after.starts_with(outbox_prefix);
    }));
}

TEST_CASE_METHOD(IndexData, "Native completion reports nonpublished dispositions and keeps capture optional",
                 "[cls][salad][completion]") {
    auto request = catalog_completion();
    auto expected = rgw_cls_salad_source_work_state::no_op;
    SECTION("A noncatalog category completes as a no-op") {
        request.meta.category = RGWObjCategory::None;
        request.salad_outbox->apply_mutations = false;
    }
    SECTION("A visible native write cannot claim no-op completion") {
        expected = rgw_cls_salad_source_work_state::invalidated;
        request.salad_outbox->apply_mutations = false;
    }
    SECTION("A newer native version suppresses this completion") {
        rgw_bucket_dir_entry entry;
        entry.key = request.key;
        entry.ver.pool = request.ver.pool;
        entry.ver.epoch = request.ver.epoch + 1;
        entry.exists = true;
        entry.meta = request.meta;
        encode(entry, context.values[request.key.name]);
    }
    SECTION("A version waits for its logical head join") {
        expected = rgw_cls_salad_source_work_state::awaiting_join;
        request.key.instance = "v1";
        request.salad_outbox->source.object_instance = "v1";
        request.salad_outbox->defer_until_link = true;
    }
    SECTION("Invalidation cannot claim publication") {
        expected = rgw_cls_salad_source_work_state::invalidated;
        request.salad_outbox->apply_mutations = false;
        request.salad_outbox->invalidation_reason = "untracked native change";
    }
    SECTION("Capture without foreground delivery returns no reply") {
        request.catalog_reply = false;
        expected = rgw_cls_salad_source_work_state::published;
    }
    REQUIRE(0 == invoke(prepare_method, catalog_prepare(request)));
    bytes output;
    REQUIRE(0 == invoke(complete_method, request, output));
    if (!request.catalog_reply) {
        CHECK(0 == output.length());
        CHECK(context.values.contains(outbox_prefix + "0000000000000001"));
        return;
    }
    const auto reply = completion_reply(output);
    CHECK(expected == reply.state);
    CHECK(0 == reply.event_position);
    CHECK_FALSE(reply.event.has_value());
    output.clear();
    REQUIRE(0 == invoke(complete_method, request, output));
    CHECK(expected == completion_reply(output).state);
}

TEST_CASE_METHOD(IndexData, "Native direct completion rejects missing source work and old wire consumers",
                 "[cls][salad][completion][wire]") {
    auto request = catalog_completion();
    bytes encoded;
    encode(request, encoded);
    CHECK(15 == static_cast<unsigned char>(encoded[0]));
    CHECK(15 == static_cast<unsigned char>(encoded[1]));
    const auto old_decoder = [](const bytes& input) {
        auto cursor = input.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(14, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(old_decoder(encoded), ceph::buffer::malformed_input);

    librados::ObjectWriteOperation operation;
    bytes client_reply;
    client_reply.append("old reply");
    cls_rgw_bucket_complete_op(
        operation, request.op, request.op_tag, request.ver, request.key, request.meta,
        nullptr, false, 0, nullptr, {}, &*request.salad_outbox, std::nullopt, &client_reply);
    CHECK(0 == client_reply.length());
    CHECK(&client_reply == staged.reply);
    CHECK("bucket_complete_op" == staged.method);
    CHECK(staged.input.contents_equal(encoded));

    request.salad_outbox.reset();
    bytes output;
    CHECK(-EINVAL == invoke(complete_method, request, output));
    CHECK(context.values.empty());
    CHECK(0 == context.row_writes);
}

TEST_CASE_METHOD(IndexData, "Native prepare requires completion support before head commit",
                 "[cls][salad][prepare][capability]") {
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "1M"));
    auto completion = catalog_completion();
    SECTION("Write completion") {}
    SECTION("Delete completion") {
        completion.op = CLS_RGW_OP_DEL;
        completion.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::remove;
        context.values.emplace(completion.key.name, directory(completion.key.name));
    }
    auto request = catalog_prepare(completion);
    request.require_catalog_reply = true;
    librados::ObjectWriteOperation operation;
    cls_rgw_bucket_prepare_op(
        operation, request.op, request.tag, request.key, request.locator,
        request.salad_source, std::nullopt, -1, {}, true);
    bytes expected;
    encode(request, expected);
    CHECK(expected.contents_equal(staged.input));
    CHECK("bucket_prepare_op" == staged.method);
    CHECK(16 == static_cast<unsigned char>(staged.input[0]));
    CHECK(16 == static_cast<unsigned char>(staged.input[1]));

    const auto before = context.values;
    const auto old_prepare = [](const bytes& input) {
        auto cursor = input.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(15, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(old_prepare(staged.input), ceph::buffer::malformed_input);
    CHECK(before == context.values);
    CHECK(context.effects.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);

    REQUIRE(0 == invoke(prepare_method, request));
    CHECK(stored_entry(request.key.name).pending_map.contains(request.tag));
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    const auto reply = completion_reply(output);
    CHECK(rgw_cls_salad_source_work_state::published == reply.state);
    REQUIRE(reply.event.has_value());
    CHECK(1 == reply.event_position);
}

TEST_CASE_METHOD(IndexData, "Completion-capable prepare cannot omit durable source work",
                 "[cls][salad][prepare][capability]") {
    auto request = catalog_prepare(catalog_completion());
    request.require_catalog_reply = true;
    request.salad_source.reset();
    CHECK(-EINVAL == invoke(prepare_method, request));
    CHECK(context.values.empty());
    CHECK(context.effects.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "Native canonical completion fits the default OSD reply budget",
                 "[cls][salad][completion][budget]") {
    REQUIRE(64 == context.configuration->osd_max_write_op_reply_len);
    auto completion = catalog_completion();
    SECTION("Write completion") {}
    SECTION("Delete completion") {
        completion.op = CLS_RGW_OP_DEL;
        completion.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::remove;
        context.values.emplace(completion.key.name, directory(completion.key.name));
    }
    auto request = catalog_prepare(completion);
    request.require_catalog_reply = true;
    REQUIRE(0 == invoke(prepare_method, request));
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    CHECK(cls::rgw::salad::minimum_completion_reply_bytes == output.length());
    const auto reply = completion_reply(output);
    CHECK(rgw_cls_salad_source_work_state::published == reply.state);
    CHECK(1 == reply.event_position);
    CHECK_FALSE(reply.event.has_value());

    const auto& encoded = context.values.at(outbox_prefix + "0000000000000001");
    CHECK(64 < encoded.length());
    rgw_cls_salad_outbox_entry event;
    auto cursor = encoded.cbegin();
    decode(event, cursor);
    CHECK(cursor.end());
    CHECK(completion.salad_outbox->source == event.source);
    REQUIRE(1 == event.exact_changes.size());
    CHECK((CLS_RGW_OP_DEL == completion.op ? rgw_cls_salad_source_exact_action::remove
                                        : rgw_cls_salad_source_exact_action::upsert)
          == event.exact_changes.front().action);
}

TEST_CASE_METHOD(IndexData, "Native prepare refuses an unusable reply budget before head commit",
                 "[cls][salad][prepare][capability][budget]") {
    std::string maximum = "0";
    SECTION("No write replies fit") {}
    SECTION("One byte short of the fixed reply") { maximum = "15"; }
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", maximum));
    auto completion = catalog_completion();
    auto request = catalog_prepare(completion);
    request.require_catalog_reply = true;
    CHECK(-EOPNOTSUPP == invoke(prepare_method, request));
    CHECK(context.values.empty());
    CHECK(context.effects.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);

    request.require_catalog_reply = false;
    REQUIRE(0 == invoke(prepare_method, request));
    completion.catalog_reply = false;
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    CHECK(0 == output.length());
    CHECK(context.values.contains(outbox_prefix + "0000000000000001"));
}

TEST_CASE_METHOD(IndexData, "A reply budget shrink retains prepared work for a later completion",
                 "[cls][salad][completion][budget][retry]") {
    auto completion = catalog_completion();
    auto request = catalog_prepare(completion);
    request.require_catalog_reply = true;
    REQUIRE(0 == invoke(prepare_method, request));
    const auto before = context.values;
    context.effects.clear();
    context.row_writes = 0;
    context.header_writes = 0;
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "15"));
    CHECK(-EOPNOTSUPP == invoke(complete_method, completion));
    CHECK(before == context.values);
    CHECK(context.effects.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
    CHECK(stored_entry(request.key.name).pending_map.contains(request.tag));

    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "64"));
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    const auto reply = completion_reply(output);
    CHECK(rgw_cls_salad_source_work_state::published == reply.state);
    CHECK(1 == reply.event_position);
    CHECK_FALSE(reply.event.has_value());
}

TEST_CASE_METHOD(IndexData, "Canonical OLH prepare records only useful durable intent",
                 "[cls][salad][olh][prepare][capability]") {
    const auto operation = GENERATE(CLS_RGW_OP_LINK_OLH, CLS_RGW_OP_LINK_OLH_DM,
                                    CLS_RGW_OP_UNLINK_INSTANCE);
    const auto request = olh_prepare(operation);
    librados::ObjectWriteOperation native;
    cls_rgw_bucket_prepare_op(native, request.op, request.tag, request.key, request.locator,
                             request.salad_source, std::nullopt, -1, {}, true);
    bytes expected;
    encode(request, expected);
    CHECK(expected.contents_equal(staged.input));
    CHECK(17 == static_cast<unsigned char>(staged.input[0]));
    CHECK(17 == static_cast<unsigned char>(staged.input[1]));
    const auto old_prepare = [](const bytes& input) {
        auto cursor = input.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(16, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(old_prepare(staged.input), ceph::buffer::malformed_input);
    CHECK(context.values.empty());

    REQUIRE(0 == invoke(prepare_method, request));
    CHECK(3 == context.values.size());
    CHECK(3 == context.row_writes);
    CHECK(0 == context.header_writes);
    CHECK_FALSE(context.values.contains(request.key.name));
    CHECK_FALSE(context.values.contains(version_key(request.key.name, request.key.instance)));
    const auto work = stored_work(request.tag);
    CHECK(*request.salad_source == work.identity);
    CHECK(1 == work.position);
    CHECK(rgw_cls_salad_source_work_state::open == work.state);
    CHECK_FALSE(work.olh_epoch.has_value());

    const auto before = context.values;
    context.row_writes = 0;
    REQUIRE(0 == invoke(prepare_method, request));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
    CHECK(work.position == stored_work(request.tag).position);

    auto conflicting = request;
    conflicting.key.instance = "another-version";
    conflicting.salad_source->object_instance = conflicting.key.instance;
    CHECK(-EINVAL == invoke(prepare_method, conflicting));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
}

TEST_CASE_METHOD(IndexData, "Canonical OLH preparation rejects insufficient replies before I/O",
                 "[cls][salad][olh][prepare][budget]") {
    const auto operation = GENERATE(CLS_RGW_OP_LINK_OLH, CLS_RGW_OP_LINK_OLH_DM,
                                    CLS_RGW_OP_UNLINK_INSTANCE);
    const auto maximum = GENERATE("0", "16", "24");
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", maximum));
    CHECK(-EOPNOTSUPP == invoke(prepare_method, olh_prepare(operation)));
    CHECK(context.values.empty());
    CHECK(context.effects.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "OLH intent requires its exact canonical operation identity",
                 "[cls][salad][olh][prepare][identity]") {
    const auto operation = GENERATE(CLS_RGW_OP_LINK_OLH, CLS_RGW_OP_LINK_OLH_DM,
                                    CLS_RGW_OP_UNLINK_INSTANCE);
    auto request = olh_prepare(operation);
    SECTION("No source") { request.salad_source.reset(); }
    SECTION("Different source kind") { request.salad_source->kind = rgw_cls_salad_source_work_kind::write; }
    SECTION("Different token") { request.salad_source->token = "another-token"; }
    SECTION("Different object") { request.salad_source->object_instance = "another-version"; }
    SECTION("No canonical protocol requirement") { request.require_catalog_reply = false; }
    SECTION("A multipart descriptor") { request.multipart.emplace(); }
    CHECK(-EINVAL == invoke(prepare_method, request));
    CHECK(context.values.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "OLH completion consumes its prepared identity without assigning new work",
                 "[cls][salad][olh][prepare][completion]") {
    auto link = captured_link();
    link.catalog_reply = true;
    const auto unlink = GENERATE(false, true);
    auto request = olh_prepare(unlink ? CLS_RGW_OP_UNLINK_INSTANCE : CLS_RGW_OP_LINK_OLH_DM);
    if (unlink) {
        REQUIRE(0 == invoke(link_method, link));
        request.tag = "unlink-token";
        request.salad_source->token = request.tag;
    }
    REQUIRE(0 == invoke(prepare_method, request));
    const auto intent = stored_work(request.tag);
    bytes output;
    if (!unlink) {
        REQUIRE(0 == invoke(link_method, link, output));
    }
    if (unlink) {
        rgw_cls_unlink_instance_op removal;
        removal.key = link.key;
        removal.op_tag = request.tag;
        removal.olh_tag = link.olh_tag;
        removal.olh_epoch = 18;
        removal.salad_outbox = link.salad_outbox;
        removal.salad_outbox->source = *request.salad_source;
        removal.catalog_reply = true;
        REQUIRE(0 == invoke(unlink_method, removal, output));
    }
    const auto completed = stored_work(request.tag);
    CHECK(intent.position == completed.position);
    CHECK(rgw_cls_salad_source_work_state::published == completed.state);
    CHECK((unlink ? 18u : 17u) == completed.olh_epoch);
    cls::rgw::salad::olh_completion_reply reply;
    auto cursor = output.cbegin();
    reply.decode(cursor);
    CHECK(cursor.end());
    CHECK(completed.olh_epoch == reply.epoch);
    CHECK(completed.event_position == reply.completion.event_position);
    const auto before = context.values;
    context.row_writes = 0;
    CHECK(-EALREADY == invoke(prepare_method, request));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
}

TEST_CASE_METHOD(IndexData, "A definitely unsubmitted OLH intent can be cancelled without a data row",
                 "[cls][salad][olh][prepare][cancel]") {
    const auto operation = GENERATE(CLS_RGW_OP_LINK_OLH, CLS_RGW_OP_LINK_OLH_DM,
                                    CLS_RGW_OP_UNLINK_INSTANCE);
    const auto request = olh_prepare(operation);
    REQUIRE(0 == invoke(prepare_method, request));
    const auto intent = stored_work(request.tag);
    rgw_cls_obj_complete_op cancel;
    cancel.op = CLS_RGW_OP_CANCEL;
    cancel.key = request.key;
    cancel.op_tag = request.tag;
    cancel.locator = request.locator;
    context.row_writes = context.header_writes = 0;
    REQUIRE(0 == invoke(complete_method, cancel));
    CHECK(1 == context.row_writes);
    CHECK(0 == context.header_writes);
    CHECK_FALSE(context.values.contains(request.key.name));
    CHECK_FALSE(context.values.contains(version_key(request.key.name, request.key.instance)));
    const auto cancelled = stored_work(request.tag);
    CHECK(intent.position == cancelled.position);
    CHECK(rgw_cls_salad_source_work_state::no_op == cancelled.state);
    CHECK(0 == cancelled.olh_epoch);
    const auto before = context.values;
    context.row_writes = 0;
    REQUIRE(0 == invoke(complete_method, cancel));
    CHECK(-EALREADY == invoke(prepare_method, request));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);

    context.header_read_status = -EIO;
    bytes output;
    if (CLS_RGW_OP_UNLINK_INSTANCE != operation) {
        auto delayed = captured_link();
        delayed.delete_marker = CLS_RGW_OP_LINK_OLH_DM == operation;
        delayed.catalog_reply = true;
        REQUIRE(0 == invoke(link_method, delayed, output));
    }
    if (CLS_RGW_OP_UNLINK_INSTANCE == operation) {
        rgw_cls_unlink_instance_op delayed;
        delayed.key = request.key;
        delayed.op_tag = request.tag;
        delayed.salad_outbox = captured_link().salad_outbox;
        delayed.salad_outbox->source = *request.salad_source;
        delayed.catalog_reply = true;
        REQUIRE(0 == invoke(unlink_method, delayed, output));
    }
    cls::rgw::salad::olh_completion_reply replay;
    auto cursor = output.cbegin();
    replay.decode(cursor);
    CHECK(cursor.end());
    CHECK(0 == replay.epoch);
    CHECK(rgw_cls_salad_source_work_state::no_op == replay.completion.state);
    CHECK(0 == replay.completion.event_position);
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
}

TEST_CASE_METHOD(IndexData, "An OLH cancellation must match its prepared identity and remain retryable",
                 "[cls][salad][olh][prepare][cancel][failure]") {
    const auto request = olh_prepare(CLS_RGW_OP_LINK_OLH_DM);
    REQUIRE(0 == invoke(prepare_method, request));
    rgw_cls_obj_complete_op cancel;
    cancel.op = CLS_RGW_OP_CANCEL;
    cancel.key = request.key;
    cancel.op_tag = request.tag;
    auto expected = -EINVAL;
    SECTION("Different object") { cancel.key.instance = "another-version"; }
    SECTION("Different locator") { cancel.locator = "another-locator"; }
    SECTION("Source work cannot be persisted") { context.write_status = expected = -ENOSPC; }
    const auto before = context.values;
    CHECK(expected == invoke(complete_method, cancel));
    CHECK(before == context.values);
    CHECK(rgw_cls_salad_source_work_state::open == stored_work(request.tag).state);
    context.write_status = 0;
    cancel.key = request.key;
    cancel.locator = request.locator;
    REQUIRE(0 == invoke(complete_method, cancel));
    CHECK(rgw_cls_salad_source_work_state::no_op == stored_work(request.tag).state);
}

TEST_CASE_METHOD(IndexData, "A staged or committed OLH result cannot be readmitted or cancelled",
                 "[cls][salad][olh][prepare][join]") {
    auto link = captured_link();
    auto expected = rgw_cls_salad_source_work_state::published;
    SECTION("Published delete marker") {}
    SECTION("Data version awaiting its HEAD join") {
        link.delete_marker = false;
        expected = rgw_cls_salad_source_work_state::awaiting_join;
        auto data = catalog_completion();
        data.key = link.key;
        data.op_tag = "put-version";
        data.salad_outbox.reset();
        data.catalog_reply = false;
        rgw_cls_obj_prepare_op prepared;
        prepared.op = CLS_RGW_OP_ADD;
        prepared.key = data.key;
        prepared.tag = data.op_tag;
        REQUIRE(0 == invoke(prepare_method, prepared));
        REQUIRE(0 == invoke(complete_method, data));
    }
    const auto request = olh_prepare(link.delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH);
    REQUIRE(0 == invoke(prepare_method, request));
    REQUIRE(0 == invoke(link_method, link));
    REQUIRE(expected == stored_work(request.tag).state);
    const auto before = context.values;
    context.row_writes = context.header_writes = 0;
    CHECK(-EALREADY == invoke(prepare_method, request));
    rgw_cls_obj_complete_op cancel;
    cancel.op = CLS_RGW_OP_CANCEL;
    cancel.key = request.key;
    cancel.op_tag = request.tag;
    CHECK(-EINVAL == invoke(complete_method, cancel));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "An OLH budget shrink preserves its admitted intent",
                 "[cls][salad][olh][prepare][retry]") {
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "25"));
    const auto request = olh_prepare(CLS_RGW_OP_LINK_OLH_DM);
    REQUIRE(0 == invoke(prepare_method, request));
    const auto before = context.values;
    context.effects.clear();
    context.row_writes = 0;
    auto link = captured_link();
    link.catalog_reply = true;
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "24"));
    CHECK(-EOPNOTSUPP == invoke(link_method, link));
    CHECK(before == context.values);
    CHECK(context.effects.empty());
    CHECK(0 == context.row_writes);
    REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "25"));
    REQUIRE(0 == invoke(link_method, link));
    CHECK(1 == stored_work(request.tag).position);
    CHECK(rgw_cls_salad_source_work_state::published == stored_work(request.tag).state);
}

TEST_CASE_METHOD(IndexData, "Captured OLH links replay their original epoch without current index data",
                 "[cls][salad][olh][epoch][replay]") {
    auto request = captured_link();
    request.catalog_reply = GENERATE(false, true);
    auto expected = rgw_cls_salad_source_work_state::published;
    SECTION("A published delete marker") {}
    SECTION("A server-selected epoch") { request.olh_epoch = 0; }
    SECTION("A data version awaits its metadata join") {
        request.delete_marker = false;
        expected = rgw_cls_salad_source_work_state::awaiting_join;
        auto completion = catalog_completion();
        completion.key = request.key;
        completion.op_tag = "put-version";
        completion.salad_outbox.reset();
        completion.catalog_reply = false;
        rgw_cls_obj_prepare_op prepared;
        prepared.op = CLS_RGW_OP_ADD;
        prepared.key = completion.key;
        prepared.tag = completion.op_tag;
        REQUIRE(0 == invoke(prepare_method, prepared));
        REQUIRE(0 == invoke(complete_method, completion));
    }
    bytes output;
    REQUIRE(0 == invoke(link_method, request, output));
    const auto original_epoch = returned_olh_epoch(output, request.catalog_reply);
    CHECK(0 < original_epoch);
    if (request.catalog_reply) {
        CHECK(25 == output.length());
        cls::rgw::salad::olh_completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        CHECK(cursor.end());
        CHECK(stored_work(request.op_tag).state == reply.completion.state);
    }

    const auto work = stored_work(request.op_tag);
    CHECK(expected == work.state);
    CHECK(original_epoch == work.olh_epoch);

    REQUIRE(0 == invoke(outbox_ack_method, rgw_cls_salad_outbox_range_op {
        .marker = "0000000000000001", .maximum = 10
    }));
    CHECK_FALSE(context.values.contains(outbox_prefix + "0000000000000001"));
    context.values.erase(olh_prefix + request.key.name);
    context.values.erase(version_key(request.key.name, request.key.instance));
    std::erase_if(context.values, [&request](const auto& row) {
        return row.first.starts_with(request.key.name);
    });
    const auto before = context.values;
    context.header_read_status = -EIO;
    context.effects.clear();
    context.row_writes = context.header_writes = 0;
    context.row_removals = 0;
    request.olh_epoch = 999;
    output.clear();
    REQUIRE(0 == invoke(link_method, request, output));
    CHECK(original_epoch == returned_olh_epoch(output, request.catalog_reply));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
    CHECK(0 == context.row_removals);
    CHECK(std::ranges::none_of(context.effects, [&request](const auto& effect) {
        return effect.after.starts_with(request.key.name) || effect.after.starts_with(olh_prefix) ||
            effect.after.starts_with(instance_prefix) || effect.after.starts_with(outbox_prefix);
    }));
}

TEST_CASE_METHOD(IndexData, "Captured OLH unlinks replay their epoch after event collection",
                 "[cls][salad][olh][epoch][replay]") {
    const auto linked = captured_link();
    REQUIRE(0 == invoke(link_method, linked));
    rgw_cls_unlink_instance_op request;
    request.catalog_reply = GENERATE(false, true);
    request.key = linked.key;
    request.op_tag = "unlink-token";
    request.olh_tag = linked.olh_tag;
    request.olh_epoch = 18;
    request.salad_outbox = linked.salad_outbox;
    request.salad_outbox->source.token = request.op_tag;
    request.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::unlink;
    SECTION("A supplied epoch") {}
    SECTION("A server-selected epoch") { request.olh_epoch = 0; }
    bytes output;
    REQUIRE(0 == invoke(unlink_method, request, output));
    const auto original_epoch = returned_olh_epoch(output, request.catalog_reply);
    if (request.catalog_reply) {
        CHECK(25 == output.length());
        cls::rgw::salad::olh_completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        CHECK(cursor.end());
        CHECK(stored_work(request.op_tag).state == reply.completion.state);
    }

    const auto work = stored_work(request.op_tag);
    CHECK(rgw_cls_salad_source_work_state::published == work.state);
    CHECK(original_epoch == work.olh_epoch);

    REQUIRE(0 == invoke(outbox_ack_method, rgw_cls_salad_outbox_range_op {
        .marker = "0000000000000002", .maximum = 10
    }));
    CHECK_FALSE(context.values.contains(outbox_prefix + "0000000000000002"));
    context.values.erase(olh_prefix + request.key.name);
    std::erase_if(context.values, [&request](const auto& row) {
        return row.first.starts_with(request.key.name);
    });
    const auto before = context.values;
    context.header_read_status = -EIO;
    context.effects.clear();
    context.row_writes = context.header_writes = 0;
    context.row_removals = 0;
    request.olh_epoch = 999;
    output.clear();
    REQUIRE(0 == invoke(unlink_method, request, output));
    CHECK(original_epoch == returned_olh_epoch(output, request.catalog_reply));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
    CHECK(0 == context.row_removals);
    CHECK(std::ranges::none_of(context.effects, [&request](const auto& effect) {
        return effect.after.starts_with(request.key.name) || effect.after.starts_with(olh_prefix) ||
            effect.after.starts_with(instance_prefix) || effect.after.starts_with(outbox_prefix);
    }));
}

TEST_CASE_METHOD(IndexData, "Older OLH receipts do not fabricate replay epochs",
                 "[cls][salad][olh][epoch][compatibility]") {
    auto request = captured_link();
    REQUIRE(0 == invoke(link_method, request));
    auto work = stored_work(request.op_tag);
    work.olh_epoch.reset();
    auto& encoded = context.values.at(std::string {"\x80" "3003_"} + request.op_tag);
    encoded.clear();
    encode(work, encoded);
    CHECK(2 == encoded[0]);
    request.olh_epoch = 999;
    context.header_read_status = -EIO;
    bytes output;
    REQUIRE(0 == invoke(link_method, request, output));
    CHECK(0 == output.length());
    request.catalog_reply = true;
    REQUIRE(0 == invoke(link_method, request, output));
    cls::rgw::salad::olh_completion_reply reply;
    auto cursor = output.cbegin();
    reply.decode(cursor);
    CHECK(cursor.end());
    CHECK_FALSE(reply.epoch.has_value());
    CHECK(rgw_cls_salad_source_work_state::published == reply.completion.state);
    CHECK(1 == reply.completion.event_position);
}

TEST_CASE_METHOD(IndexData, "A rejected OLH mutation cannot retain a result epoch",
                 "[cls][salad][olh][epoch][failure]") {
    auto request = captured_link();
    REQUIRE(0 == invoke(link_method, request));
    request.op_tag = request.salad_outbox->source.token = "rejected-link";
    request.olh_tag = "another-generation";
    request.olh_epoch = 18;
    const auto before = context.values;
    CHECK(-ECANCELED == invoke(link_method, request));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Conditional OLH links report a durable no-bilog result",
                 "[cls][salad][olh][epoch][no-op]") {
    auto request = captured_link();
    request.catalog_reply = GENERATE(false, true);
    request.meta.mtime = ceph::real_clock::from_time_t(200);
    request.log_op = true;
    REQUIRE(0 == invoke(link_method, request));
    request.op_tag = request.salad_outbox->source.token = "conditional-link";
    request.unmod_since = ceph::real_clock::from_time_t(150);
    request.olh_epoch = 18;
    SECTION("Captured source work") {}
    SECTION("Native RADOS without capture") {
        request.salad_outbox.reset();
        request.catalog_reply = false;
    }
    const auto bilog_rows = std::ranges::count_if(context.values, [](const auto& row) {
        return row.first.starts_with("\x80" "0_");
    });
    REQUIRE(0 < bilog_rows);

    bytes output;
    REQUIRE(0 == invoke(link_method, request, output));
    CHECK(0 == returned_olh_epoch(output, request.catalog_reply));
    CHECK(bilog_rows == std::ranges::count_if(context.values, [](const auto& row) {
        return row.first.starts_with("\x80" "0_");
    }));
    if (!request.salad_outbox) {
        return;
    }

    if (request.catalog_reply) {
        CHECK(25 == output.length());
        cls::rgw::salad::olh_completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        CHECK(cursor.end());
        CHECK(stored_work(request.op_tag).state == reply.completion.state);
    }

    const auto work = stored_work(request.op_tag);
    CHECK(rgw_cls_salad_source_work_state::no_op == work.state);
    CHECK(0 == work.olh_epoch);
    const auto before = context.values;
    context.header_read_status = -EIO;
    context.row_writes = context.header_writes = 0;
    request.olh_epoch = 999;
    output.clear();
    REQUIRE(0 == invoke(link_method, request, output));
    CHECK(0 == returned_olh_epoch(output, request.catalog_reply));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "A skipped OLH link can still publish staged version metadata",
                 "[cls][salad][olh][epoch][no-op][join]") {
    auto request = captured_link();
    request.catalog_reply = GENERATE(false, true);
    request.delete_marker = false;
    request.unmod_since = ceph::real_clock::from_time_t(150);
    request.log_op = true;
    auto completion = catalog_completion();
    completion.key = request.key;
    completion.op_tag = "staged-data";
    completion.meta.mtime = ceph::real_clock::from_time_t(200);
    completion.salad_outbox->source.token = completion.op_tag;
    completion.salad_outbox->source.object_name = request.key.name;
    completion.salad_outbox->source.object_instance = request.key.instance;
    completion.salad_outbox->defer_until_link = true;

    auto original = completion;
    original.op_tag = "original-data";
    original.catalog_reply = false;
    original.salad_outbox.reset();
    rgw_cls_obj_prepare_op prepared;
    prepared.op = CLS_RGW_OP_ADD;
    prepared.key = original.key;
    prepared.tag = original.op_tag;
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, original));
    auto initial_link = request;
    initial_link.unmod_since = {};
    initial_link.salad_outbox.reset();
    initial_link.catalog_reply = false;
    initial_link.log_op = false;
    REQUIRE(0 == invoke(link_method, initial_link));
    ++completion.ver.epoch;

    REQUIRE(0 == invoke(prepare_method, catalog_prepare(completion)));
    REQUIRE(0 == invoke(complete_method, completion));
    REQUIRE(rgw_cls_salad_source_work_state::awaiting_join == stored_work(completion.op_tag).state);

    bytes output;
    REQUIRE(0 == invoke(link_method, request, output));
    CHECK(0 == returned_olh_epoch(output, request.catalog_reply));
    if (request.catalog_reply) {
        CHECK(25 == output.length());
        cls::rgw::salad::olh_completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        CHECK(cursor.end());
        CHECK(stored_work(request.op_tag).state == reply.completion.state);
    }

    const auto work = stored_work(request.op_tag);
    CHECK(rgw_cls_salad_source_work_state::published == work.state);
    CHECK(0 < work.event_position);
    CHECK(0 == work.olh_epoch);
    CHECK(rgw_cls_salad_source_work_state::published == stored_work(completion.op_tag).state);
    CHECK(std::ranges::none_of(context.values, [](const auto& row) {
        return row.first.starts_with("\x80" "0_");
    }));

    REQUIRE(0 == invoke(outbox_ack_method, rgw_cls_salad_outbox_range_op {
        .marker = "0000000000000001", .maximum = 10
    }));
    const auto before = context.values;
    context.header_read_status = -EIO;
    request.olh_epoch = 999;
    output.clear();
    REQUIRE(0 == invoke(link_method, request, output));
    CHECK(0 == returned_olh_epoch(output, request.catalog_reply));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Stale delete-marker unlinks suppress bilog independently of publication",
                 "[cls][salad][olh][epoch][no-op][unlink]") {
    auto linked = captured_link();
    linked.log_op = true;
    REQUIRE(0 == invoke(link_method, linked));
    auto newer = linked;
    newer.key.instance = newer.salad_outbox->source.object_instance = "version-2";
    newer.op_tag = newer.salad_outbox->source.token = "newer-marker";
    newer.olh_epoch = 20;
    REQUIRE(0 == invoke(link_method, newer));
    rgw_cls_unlink_instance_op request;
    request.catalog_reply = GENERATE(false, true);
    request.key = linked.key;
    request.op_tag = "stale-unlink";
    request.olh_tag = linked.olh_tag;
    request.olh_epoch = 18;
    request.log_op = true;
    request.salad_outbox = linked.salad_outbox;
    request.salad_outbox->source.token = request.op_tag;
    request.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::unlink;
    SECTION("Captured source work") {}
    SECTION("Native RADOS without capture") {
        request.salad_outbox.reset();
        request.catalog_reply = false;
    }
    const auto bilog_rows = std::ranges::count_if(context.values, [](const auto& row) {
        return row.first.starts_with("\x80" "0_");
    });
    REQUIRE(0 < bilog_rows);

    bytes output;
    REQUIRE(0 == invoke(unlink_method, request, output));
    CHECK(0 == returned_olh_epoch(output, request.catalog_reply));
    CHECK(bilog_rows == std::ranges::count_if(context.values, [](const auto& row) {
        return row.first.starts_with("\x80" "0_");
    }));
    if (!request.salad_outbox) {
        return;
    }

    if (request.catalog_reply) {
        CHECK(25 == output.length());
        cls::rgw::salad::olh_completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        CHECK(cursor.end());
        CHECK(stored_work(request.op_tag).state == reply.completion.state);
    }

    const auto work = stored_work(request.op_tag);
    CHECK(rgw_cls_salad_source_work_state::published == work.state);
    CHECK(0 == work.olh_epoch);
    REQUIRE(0 == invoke(outbox_ack_method, rgw_cls_salad_outbox_range_op {
        .marker = "0000000000000003", .maximum = 10
    }));
    context.values.erase(olh_prefix + request.key.name);
    context.values.erase(version_key(request.key.name, request.key.instance));
    const auto before = context.values;
    context.header_read_status = -EIO;
    context.row_writes = context.header_writes = 0;
    request.olh_epoch = 999;
    output.clear();
    REQUIRE(0 == invoke(unlink_method, request, output));
    CHECK(0 == returned_olh_epoch(output, request.catalog_reply));
    CHECK(before == context.values);
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "Public OLH builders preserve borrowed wire and optional epoch output",
                 "[cls][salad][write][olh][client]") {
    for (unsigned mode = 0; mode < 32; ++mode) {
        INFO("mode=" << mode);
        const bool with_metadata = mode & 1;
        const bool with_outbox = mode & 2;
        const bool with_output = mode & 4;
        rgw_cls_link_olh_op link;
        link.catalog_reply = mode & 16;
        link.key = {"object", "version"};
        link.olh_tag = std::string {"olh\0tag", 7};
        link.op_tag = "operation";
        link.delete_marker = mode & 8;
        link.high_precision_time = true;
        link.log_op = true;
        link.olh_epoch = 17;
        link.unmod_since = ceph::real_clock::from_time_t(123);
        link.zones_trace.insert("zone", "location");
        if (with_metadata) {
            link.meta.category = RGWObjCategory::Main;
            link.meta.size = 17;
            link.meta.owner = "owner";
        }
        if (with_outbox) {
            link.salad_outbox.emplace().source.token = link.op_tag;
            link.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::link;
            link.salad_outbox->mutations.append("canonical mutations");
        }
        bytes tag;
        for (const char byte : link.olh_tag) {
            tag.append(ceph::buffer::copy(&byte, 1));
        }
        bytes output;
        auto *reply = with_output ? &output : nullptr;
        librados::ObjectWriteOperation link_operation;
        cls_rgw_bucket_link_olh(
            link_operation, link.key, tag, link.delete_marker, link.op_tag,
            with_metadata ? &link.meta : nullptr, link.olh_epoch, link.unmod_since,
            link.high_precision_time, link.log_op, link.zones_trace, reply,
            link.salad_outbox ? &*link.salad_outbox : nullptr, link.catalog_reply);
        CHECK("bucket_link_olh" == staged.method);
        CHECK(reply == staged.reply);
        bytes expected;
        encode(link, expected);
        CHECK(expected.contents_equal(staged.input));

        rgw_cls_unlink_instance_op unlink;
        unlink.catalog_reply = link.catalog_reply;
        unlink.key = link.key;
        unlink.op_tag = link.op_tag;
        unlink.olh_tag = link.olh_tag;
        unlink.olh_epoch = link.olh_epoch;
        unlink.log_op = mode & 8;
        unlink.bilog_flags = 0xFEDC;
        unlink.zones_trace = link.zones_trace;
        unlink.salad_outbox = link.salad_outbox;
        if (unlink.salad_outbox) {
            unlink.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::unlink;
        }
        librados::ObjectWriteOperation unlink_operation;
        cls_rgw_bucket_unlink_instance(
            unlink_operation, unlink.key, unlink.op_tag, unlink.olh_tag, unlink.olh_epoch,
            unlink.log_op, unlink.bilog_flags, unlink.zones_trace, reply,
            unlink.salad_outbox ? &*unlink.salad_outbox : nullptr, unlink.catalog_reply);
        CHECK("bucket_unlink_instance" == staged.method);
        CHECK(reply == staged.reply);
        expected.clear();
        encode(unlink, expected);
        CHECK(expected.contents_equal(staged.input));
    }
}

TEST_CASE_METHOD(IndexData, "Outbox acknowledgement reads keys without unused event values",
                 "[cls][salad][ack]") {
    bytes opaque;
    opaque.append(std::string(65'536, 'v'));
    for (const auto marker : {"0000000000000001", "0000000000000002", "0000000000000003"}) {
        context.values.emplace(outbox_prefix + marker, opaque);
    }
    rgw_cls_salad_outbox_range_op request {.marker = "0000000000000003", .maximum = 10};
    unsigned removed = 3;
    bool truncated = false;
    SECTION("All eligible records") {}
    SECTION("Inclusive requested marker") { request.marker = "0000000000000001"; removed = 1; }
    SECTION("One removal leaves eligible records") { request.maximum = removed = 1; truncated = true; }
    SECTION("Two removals leave an eligible record") { request.maximum = removed = 2; truncated = true; }
    SECTION("A later event is not eligible") { request.marker = "0000000000000000"; removed = 0; }
    bytes output;
    REQUIRE(0 == invoke(outbox_ack_method, request, output));
    rgw_cls_salad_outbox_ack_ret reply;
    auto cursor = output.cbegin();
    decode(reply, cursor);
    CHECK(cursor.end());
    CHECK(truncated == reply.truncated);
    CHECK(removed == context.row_removals);
    CHECK(3 - removed == context.values.size());
    CHECK(0 == context.ranged_value_bytes);
    CHECK(std::ranges::none_of(context.effects, [](const auto& effect) {
        return !effect.exact && !effect.keys_only && effect.prefix == outbox_prefix;
    }));
    CHECK(1 == std::ranges::count_if(context.effects, [](const auto& effect) {
        return effect.keys_only;
    }));
}

TEST_CASE_METHOD(IndexData, "Outbox key traversal preserves adjacent OMAP regions",
                 "[cls][salad][ack]") {
    std::string successor {"\x80" "3001_0000000000000000"};
    bool with_event = true;
    SECTION("The next native region") {}
    SECTION("A shorter foreign key") { successor = "\x81"; }
    SECTION("No events precede the next region") { with_event = false; }
    SECTION("Capped lookahead reaches another region") { context.byte_limit = 1; }
    bytes opaque;
    opaque.append("opaque");
    context.values.emplace("before-event-region", opaque);
    context.values.emplace(outbox_prefix, opaque);
    context.values.emplace(successor, opaque);
    if (with_event) {
        context.values.emplace(outbox_prefix + "0000000000000001", opaque);
    }
    bytes output;
    REQUIRE(0 == invoke(outbox_ack_method,
                       rgw_cls_salad_outbox_range_op {.marker = "ffffffffffffffff", .maximum = 10}, output));
    rgw_cls_salad_outbox_ack_ret reply;
    auto cursor = output.cbegin();
    decode(reply, cursor);
    CHECK_FALSE(reply.truncated);
    CHECK((with_event ? 1u : 0u) == context.row_removals);
    CHECK(3 == context.values.size());
    CHECK(context.values.contains(successor));
    CHECK(context.values.contains(outbox_prefix));
    CHECK(context.values.contains("before-event-region"));
}

TEST_CASE_METHOD(IndexData, "Outbox capped lookahead respects eligibility and retention",
                 "[cls][salad][ack]") {
    bytes opaque;
    opaque.append("opaque");
    for (const auto marker : {"0000000000000001", "0000000000000002", "0000000000000003"}) {
        context.values.emplace(outbox_prefix + marker, opaque);
    }
    context.byte_limit = 1;
    rgw_cls_salad_outbox_range_op request {.marker = "0000000000000003", .maximum = 10};
    bool truncated = true;
    SECTION("Byte cap leaves an eligible record") {}
    SECTION("Entry cap leaves an eligible record") {
        context.byte_limit = std::numeric_limits<uint64_t>::max();
        context.key_entry_limit = 1;
    }
    SECTION("Requested marker excludes the lookahead") { request.marker = "0000000000000001"; truncated = false; }
    SECTION("An active retention excludes the lookahead") {
        rgw_cls_salad_source_partition partition {.event_high_water = 3};
        encode(partition, context.values["\x80" "3005_"]);
        rgw_cls_salad_retention retention {.capture = "capture", .event_lower = 1};
        encode(retention, context.values["\x80" "3006_1_0000000000000001capture"]);
        truncated = false;
    }
    bytes output;
    REQUIRE(0 == invoke(outbox_ack_method, request, output));
    rgw_cls_salad_outbox_ack_ret reply;
    auto cursor = output.cbegin();
    decode(reply, cursor);
    CHECK(truncated == reply.truncated);
    CHECK(1 == context.row_removals);
    CHECK_FALSE(context.values.contains(outbox_prefix + "0000000000000001"));
    CHECK(context.values.contains(outbox_prefix + "0000000000000002"));
    CHECK(context.values.contains(outbox_prefix + "0000000000000003"));
    CHECK(2 == std::ranges::count_if(context.effects, [](const auto& effect) {
        return effect.keys_only;
    }));
}

TEST_CASE_METHOD(IndexData, "Outbox failed or non-progressing probes stage no removals",
                 "[cls][salad][ack]") {
    bytes opaque;
    opaque.append("opaque");
    context.values.emplace(outbox_prefix + "0000000000000001", opaque);
    context.values.emplace(outbox_prefix + "0000000000000002", opaque);
    context.byte_limit = 1;
    SECTION("Initial key read failure") { context.fail_call = 3; }
    SECTION("Lookahead failure") { context.fail_call = 4; }
    SECTION("Zero byte cap cannot establish eligibility") { context.byte_limit = 0; }
    SECTION("Zero entry cap cannot establish eligibility") { context.key_entry_limit = 0; }
    bytes output;
    CHECK(-EAGAIN == invoke(outbox_ack_method,
                           rgw_cls_salad_outbox_range_op {.marker = "0000000000000002", .maximum = 10}, output));
    CHECK(0 == output.length());
    CHECK(0 == context.row_removals);
    CHECK(2 == context.values.size());
}

TEST_CASE_METHOD(IndexData, "IndexData.OrderedRegionsRetainOpaquePayloads", "[cls][protocol]") {
    context.values.emplace("a", directory("a"));
    context.values.emplace(version_key("a"), directory("a"));
    context.values.emplace(olh_prefix + "a", logical_head("a"));
    context.values.emplace("\xFF", directory("\xFF"));
    ::rgw_cls_bi_list_op request;
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(list(request, reply) == 0);
    REQUIRE(reply.entries.size() == 4u);
    const std::vector<BIIndexType> types {
        BIIndexType::Plain, BIIndexType::Instance, BIIndexType::OLH, BIIndexType::Plain
    };
    size_t index = 0;
    for (const auto& entry : reply.entries) {
        CHECK(entry.type == types[index++]);
        CHECK(entry.data.contents_equal(context.values.at(entry.idx)));
    }
    CHECK_FALSE(reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "IndexData.ExactInstanceCapacityPreservesNativeContinuation", "[cls][protocol]") {
    context.values.emplace(version_key("a"), directory("a"));
    context.values.emplace(version_key("a", "v1"), directory("a", "v1"));
    ::rgw_cls_bi_list_op request;
    request.name_filter = "a";
    request.max = 1;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(list(request, reply) == 0);
    REQUIRE(reply.entries.size() == 1u);
    CHECK_FALSE(reply.is_truncated);
    CHECK(reply.entries.front().idx == version_key("a"));
}

TEST_CASE_METHOD(IndexData, "IndexData.ExactOlhZeroCapacityPreservesReadEffects", "[cls][protocol]") {
    context.values.emplace(olh_prefix + "a", logical_head("a"));
    ::rgw_cls_bi_list_op request;
    request.name_filter = "a";
    request.max = 0;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(list(request, reply) == 0);
    CHECK(reply.entries.empty());
    CHECK(reply.is_truncated);
    CHECK((std::ranges::any_of(context.effects, [](const read_effect& effect) {
        return !effect.exact && UINT32_MAX == effect.maximum;
    })));
}

TEST_CASE_METHOD(IndexData, "IndexData.DecodedNamePredicateStopsWithinPhysicalPrefix", "[cls][protocol]") {
    context.values.emplace(olh_prefix + "a", logical_head("ab"));
    context.values.emplace(olh_prefix + "ab", logical_head("a"));
    ::rgw_cls_bi_list_op request;
    request.name_filter = "a";
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(list(request, reply) == 0);
    CHECK(reply.entries.empty());
    CHECK_FALSE(reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "IndexData.CorruptSelectedRowFails", "[cls][protocol]") {
    context.values.emplace(version_key("a"), bytes {});
    ::rgw_cls_bi_list_op request;
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    CHECK(list(request, reply) == -EIO);
}

TEST_CASE_METHOD(IndexData, "IndexData.PlainNameFilterUsesNativeUpperPredicate", "[cls][protocol]") {
    context.values.emplace("a", directory("0"));
    context.values.emplace("ab", directory("ab"));
    ::rgw_cls_bi_list_op request;
    request.name_filter = "a";
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(list(request, reply) == 0);
    REQUIRE(reply.entries.size() == 1u);
    CHECK(reply.entries.front().idx == "a");
    CHECK(reply.entries.front().type == BIIndexType::Plain);
    CHECK_FALSE(reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "IndexData.LateMarkerStillPerformsExactRead", "[cls][protocol]") {
    context.fail_call = 1;
    ::rgw_cls_bi_list_op request;
    request.marker = "\xFF\xFF";
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    CHECK(list(request, reply) == -EAGAIN);
    REQUIRE(context.effects.size() == 1u);
    CHECK(context.effects.front().exact);
}

TEST_CASE_METHOD(IndexData, "IndexData.BackendByteAdmissionCanReturnNoProgress", "[cls][protocol]") {
    context.values.emplace("a", directory("a"));
    context.byte_limit = 0;
    ::rgw_cls_bi_list_op request;
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(list(request, reply) == 0);
    CHECK(reply.entries.empty());
    CHECK(reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "IndexData.IndexCheckUsesSharedInstanceScan", "[cls][protocol]") {
    context.values.emplace("a", directory("a"));
    context.values.emplace(version_key("b", "v1"), directory("b", "v1"));
    bytes input, output;
    REQUIRE(check_method(&context, &input, &output) == 0);
    ::rgw_cls_check_index_ret reply;
    auto cursor = output.cbegin();
    ::decode(reply, cursor);
    const auto& stats = reply.calculated_header.stats.at(RGWObjCategory::Main);
    CHECK(stats.num_entries == 2u);
    CHECK(stats.total_size == 38u);
    CHECK(stats.actual_size == 34u);
}

TEST_CASE_METHOD(IndexData, "IndexData.StatisticsKeepNativeEligibilityCategoryAndRoundingRules", "[cls][protocol]") {
    auto add = [&](const std::string& key, const bool exists, const uint16_t flags,
                   const RGWObjCategory category, const uint64_t size) {
        ::rgw_bucket_dir_entry entry;
        entry.key.name = key;
        entry.exists = exists;
        entry.flags = flags;
        entry.meta.category = category;
        entry.meta.size = size;
        entry.meta.accounted_size = size;
        entry.encode(context.values[key]);
    };
    add("a", true, 0, RGWObjCategory::Main, 4097);
    add("b", false, 0, RGWObjCategory::Main, 77);
    add("c", true, 1, RGWObjCategory::Main, 88);
    add(version_key("d", "v1"), true, 1, RGWObjCategory::Shadow, 4095);
    add("\xff", true, 0, RGWObjCategory::Main, 0);
    context.values.emplace(olh_prefix + "ignored", logical_head("ignored"));
    bytes input, output;
    REQUIRE(check_method(&context, &input, &output) == 0);
    ::rgw_cls_check_index_ret reply;
    auto cursor = output.cbegin();
    reply.decode(cursor);
    const auto& main = reply.calculated_header.stats.at(RGWObjCategory::Main);
    CHECK(main.num_entries == 2);
    CHECK(main.total_size == 4097);
    CHECK(main.total_size_rounded == 8192);
    const auto& shadow = reply.calculated_header.stats.at(RGWObjCategory::Shadow);
    CHECK(shadow.num_entries == 1);
    CHECK(shadow.actual_size == 4095);
    CHECK(shadow.total_size_rounded == 4096);
    CHECK(context.header_writes == 0);
}

TEST_CASE_METHOD(IndexData, "IndexData.MultiPageCheckAndRebuildPublishNativeHeaderFields", "[cls][protocol]") {
    ::rgw_bucket_dir_header existing;
    existing.ver = 23;
    existing.tag_timeout = 17;
    existing.syncstopped = true;
    existing.stats[RGWObjCategory::Main].num_entries = 911;
    context.header.clear();
    existing.encode(context.header);
    for (unsigned i = 0; i < 1005; ++i) {
        const auto name = "key/" + std::to_string(10000 + i);
        context.values.emplace(name, directory(name));
        context.values.emplace(version_key(name, "v1"), directory(name, "v1"));
    }
    context.values.emplace("\xff", directory("\xff"));
    bytes input, output;
    REQUIRE(check_method(&context, &input, &output) == 0);
    ::rgw_cls_check_index_ret reply;
    auto cursor = output.cbegin();
    reply.decode(cursor);
    CHECK(reply.calculated_header.stats.at(RGWObjCategory::Main).num_entries == 2011);
    CHECK(reply.calculated_header.ver == 23);
    CHECK(reply.calculated_header.tag_timeout == 17);
    CHECK(reply.calculated_header.syncstopped);
    CHECK(context.header_writes == 0);
    REQUIRE(rebuild_method(&context, &input, &output) == 0);
    CHECK(context.header_writes == 1);
    ::rgw_bucket_dir_header rebuilt;
    cursor = context.header.cbegin();
    rebuilt.decode(cursor);
    CHECK(rebuilt.ver == 24);
    reply.calculated_header.ver = 24;
    bytes expected;
    reply.calculated_header.encode(expected);
    CHECK(context.header.contents_equal(expected));
}

TEST_CASE_METHOD(IndexData, "IndexData.IncompleteStatisticsNeverPublishAReplyOrRebuiltHeader", "[cls][protocol]") {
    context.values.emplace("a", directory("a"));
    context.values[version_key("bad", "v1")].append("bad frame");
    const bytes original_header = context.header;
    bytes input, output;
    output.append("unchanged");
    CHECK(check_method(&context, &input, &output) == -EIO);
    CHECK(output.to_str() == "unchanged");
    CHECK(rebuild_method(&context, &input, &output) == -EIO);
    CHECK(context.header_writes == 0);
    CHECK(context.header.contents_equal(original_header));
    context.values.erase(version_key("bad", "v1"));
    context.effects.clear();
    context.fail_call = 2;
    CHECK(rebuild_method(&context, &input, &output) == -EAGAIN);
    CHECK(context.header_writes == 0);
    CHECK(context.header.contents_equal(original_header));
}

TEST_CASE_METHOD(IndexData, "IndexData.NativeRebuildGuardAndHeaderFailuresRemainAtTheBoundary", "[cls][protocol]") {
    bytes input, output;
    context.header_read_status = -EIO;
    CHECK(check_method(&context, &input, &output) == -EIO);
    CHECK(rebuild_method(&context, &input, &output) == -EIO);
    CHECK(context.effects.empty());
    context.header_read_status = 0;
    ::rgw_bucket_dir_header blocked;
    blocked.new_instance.set_status(::cls_rgw_reshard_status::IN_PROGRESS);
    context.header.clear();
    blocked.encode(context.header);
    CHECK(rebuild_method(&context, &input, &output) == -CLS_RGW_ERR_BUSY_RESHARDING);
    CHECK(context.effects.empty());
    context.header.clear();
    ::rgw_bucket_dir_header {}.encode(context.header);
    const bytes original = context.header;
    context.header_write_status = -ENOSPC;
    CHECK(rebuild_method(&context, &input, &output) == -ENOSPC);
    CHECK(context.header_writes == 1);
    CHECK(context.header.contents_equal(original));
}

TEST_CASE_METHOD(IndexData, "Bucket pages retain owning metadata and delimiter continuation",
                 "[cls][protocol][bucket-list]") {
    rgw_cls_list_op request;
    request.num_entries = 2;
    std::vector<std::string> names;
    std::vector<std::vector<std::string>> expected_pages;

    SECTION("Ordinary rows") {
        names = {"a-long-object-name", "b-long-object-name", "c-long-object-name"};
        expected_pages = {{names[0], names[1]}, {names[2]}};
    }

    SECTION("Grouped prefixes followed by an ordinary row") {
        names = {"a-long-common-prefix/one", "a-long-common-prefix/two",
                 "b-long-common-prefix/one", "z-ordinary-object-name"};
        request.delimiter = "/";
        expected_pages = {{"a-long-common-prefix/", "b-long-common-prefix/"}, {names[3]}};
    }

    for (const auto& name : names) {
        rgw_bucket_dir_entry entry;
        entry.key.name = name;
        entry.exists = true;
        entry.meta.category = RGWObjCategory::Main;
        entry.meta.size = entry.meta.accounted_size = 4096;
        entry.meta.etag = "0123456789ABCDEF0123456789ABCDEF";
        entry.meta.owner = "a-persisted-owner-with-an-owning-string";
        entry.meta.owner_display_name = "a persisted owner display name";
        encode(entry, context.values[name]);
    }
    const auto original = context.values;

    for (std::size_t page = 0; page < expected_pages.size(); ++page) {
        bytes output;
        REQUIRE(0 == invoke(bucket_method, request, output));
        REQUIRE(guarded_bucket_method);
        bytes guarded;
        REQUIRE(0 == invoke(guarded_bucket_method,
          cls::rgw::guarded_bucket_list_request {0, request}, guarded));
        CHECK(output.contents_equal(guarded));
        rgw_cls_list_ret reply;
        auto cursor = output.cbegin();
        decode(reply, cursor);
        REQUIRE(cursor.end());
        output.clear();

        REQUIRE(expected_pages[page].size() == reply.dir.m.size());
        CHECK(reply.is_truncated == (page + 1 < expected_pages.size()));
        std::size_t row = 0;
        for (const auto& [key, entry] : reply.dir.m) {
            CHECK(expected_pages[page][row++] == key);
            CHECK(key == entry.key.name);
            CHECK(entry.is_common_prefix() == key.ends_with('/'));
            if (entry.is_common_prefix()) {
                continue;
            }

            bytes encoded;
            encode(entry, encoded);
            CHECK(encoded.contents_equal(original.at(key)));
        }
        CHECK(original == context.values);
        request.start_obj = reply.marker;
    }
}

TEST_CASE_METHOD(IndexData, "Guarded bucket pages fence before listing", "[cls][protocol][guard]") {
    REQUIRE(guarded_bucket_method);
    const std::string generation_key {"\x80" "3007_"};
    cls::rgw::guarded_bucket_list_request request;
    request.expected_generation = 7;
    request.listing.num_entries = 1;
    rgw_cls_salad_catalog_generation generation {.active_generation = 7};
    int expected = 0;

    SECTION("Matching generation") {}
    SECTION("Another generation") { request.expected_generation = 8; expected = -ESTALE; }
    SECTION("Fenced shard") { generation.active_generation.reset(); expected = -ESTALE; }
    SECTION("Unknown schema") { ++generation.schema_version; expected = -EIO; }
    SECTION("Generation read failure") { context.fail_call = 1; expected = -EAGAIN; }
    encode(generation, context.values[generation_key]);

    bytes output;
    CHECK(expected == invoke(guarded_bucket_method, request, output));
    REQUIRE_FALSE(context.effects.empty());
    CHECK(context.effects.front().exact);
    CHECK(generation_key == context.effects.front().after);
    CHECK(0 == context.header_writes);
    CHECK(0 == context.row_writes);
    if (expected < 0) {
        CHECK(1 == context.effects.size());
        CHECK(output.length() == 0);
        return;
    }
    const auto page = cls::detail::decode_completion<cls::rgw::guarded_bucket_list_protocol>(0, output);
    REQUIRE(page);
    CHECK(page->reply.dir.m.empty());
    CHECK_FALSE(page->reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "Guarded bucket requests reject malformed framing", "[cls][protocol][guard]") {
    REQUIRE(guarded_bucket_method);
    bytes input;
    cls::rgw::guarded_bucket_list_request request;
    encode(request, input);
    SECTION("Truncated request") {
        bytes truncated;
        truncated.substr_of(input, 0, input.length() - 1);
        input = std::move(truncated);
    }
    SECTION("Trailing bytes") { input.append("x", 1); }
    SECTION("Legacy request on guarded method") { input.clear(); encode(request.listing, input); }
    bytes output;
    CHECK(-EINVAL == guarded_bucket_method(&context, &input, &output));
    CHECK(context.effects.empty());
    CHECK(0 == output.length());
}

TEST_CASE_METHOD(IndexData, "Guarded bucket client preserves retry and unsupported-server errors",
                 "[cls][protocol][guard]") {
    rgw_cls_list_ret reply;
    reply.marker.name = "previous";
    librados::ObjectReadOperation operation;
    cls_rgw_bucket_list_op(operation, {}, {}, {}, 1, false, &reply, 7);
    CHECK(staged.method == "bucket_list_guarded");
    cls::rgw::guarded_bucket_list_request request;
    auto cursor = staged.input.cbegin();
    decode(request, cursor);
    CHECK(cursor.end());
    CHECK(7 == request.expected_generation);
    CHECK(1 == request.listing.num_entries);

    int status = -EOPNOTSUPP;
    bytes output;
    SECTION("Older server has no guarded method") {}
    SECTION("Advance and retry") {
        status = RGWBIAdvanceAndRetryError;
        rgw_cls_list_ret progress;
        progress.marker.name = "next";
        progress.is_truncated = true;
        encode(progress, output);
    }
    if (status == -EOPNOTSUPP) {
        const auto result = cls::detail::decode_completion<cls::rgw::guarded_bucket_list_protocol>(
          status, output);
        REQUIRE_FALSE(result);
        CHECK(status == result.error());
    }
    staged.callback->handle_completion(status, output);
    CHECK(reply.marker.name == (status == RGWBIAdvanceAndRetryError ? "next" : "previous"));
}

TEST_CASE_METHOD(IndexData, "IndexData.BucketRetryCarriesOwnedProgress", "[cls][protocol]") {
    for (unsigned i = 0; i < 9; ++i) {
        const auto name = "invalid/" + std::to_string(100 + i);
        ::rgw_bucket_dir_entry entry;
        entry.key.name = name;
        entry.flags = ::rgw_bucket_dir_entry::FLAG_VER_MARKER;
        entry.encode(context.values[name]);
    }
    ::rgw_cls_list_op request;
    request.num_entries = 1;
    std::optional<bucket_protocol::completion_type> completed;
    ::librados::ObjectReadOperation operation;
    ::cls::append(operation, ::cls::rgw::bucket_list, request,
        [&completed](bucket_protocol::completion_type result) noexcept {
            completed.emplace(std::move(result));
        });
    bytes expected;
    request.encode(expected);
    CHECK(expected.contents_equal(staged.input));
    CHECK(staged.class_name == "rgw");
    CHECK(staged.method == "bucket_list");
    bytes output;
    const int status = bucket_method(&context, &staged.input, &output);
    REQUIRE(status == RGWBIAdvanceAndRetryError);
    staged.callback->handle_completion(status, output);
    output.clear();
    REQUIRE((completed && *completed));
    CHECK((*completed)->action == ::cls::rgw::bucket_scan_action::advance_and_retry);
    CHECK((*completed)->reply.marker.name == "invalid/107");
    CHECK((*completed)->reply.is_truncated);
    CHECK((*completed)->reply.dir.m.empty());
    CHECK(context.effects.size() == 8u);

    request.start_obj = (*completed)->reply.marker;
    bytes input;
    request.encode(input);
    CHECK(bucket_method(&context, &input, &output) == 0);
    const auto final = ::cls::detail::decode_completion<bucket_protocol>(0, output);
    REQUIRE(final);
    CHECK(final->action == ::cls::rgw::bucket_scan_action::deliver);
    CHECK_FALSE(final->reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "IndexData.BucketRetryReachesExistingCaller", "[cls][protocol]") {
    ::rgw_cls_list_ret reply;
    ::librados::ObjectReadOperation operation;
    cls_rgw_bucket_list_op(operation, {}, {}, {}, 1, false, &reply);
    ::rgw_cls_list_ret progress;
    progress.marker.name = "next";
    progress.is_truncated = true;
    bytes output;
    progress.encode(output);
    staged.callback->handle_completion(RGWBIAdvanceAndRetryError, output);
    output.clear();
    CHECK(reply.marker.name == "next");
    CHECK(reply.is_truncated);
}

TEST_CASE_METHOD(IndexData, "IndexData.BucketMalformedReplyLeavesExistingCallerUnchanged", "[cls][protocol]") {
    ::rgw_cls_list_ret reply;
    reply.marker.name = "previous";
    ::librados::ObjectReadOperation operation;
    cls_rgw_bucket_list_op(operation, {}, {}, {}, 1, false, &reply);
    ::rgw_cls_list_ret partial;
    partial.marker.name = "next";
    bytes encoded, truncated;
    partial.encode(encoded);
    truncated.substr_of(encoded, 0, encoded.length() - 1);
    staged.callback->handle_completion(0, truncated);
    CHECK(reply.marker.name == "previous");
}

TEST_CASE_METHOD(IndexData, "IndexData.BucketOutcomeDistinguishesErrorsAndMalformedRetry", "[cls][protocol]") {
    for (const int status : {-ENOENT, -EAGAIN, -EIO}) {
        const auto result = ::cls::detail::decode_completion<bucket_protocol>(status, {});
        REQUIRE_FALSE(result);
        CHECK(result.error() == status);
    }
    for (const int status : {0, RGWBIAdvanceAndRetryError}) {
        const auto result = ::cls::detail::decode_completion<bucket_protocol>(status, {});
        REQUIRE_FALSE(result);
        CHECK(result.error() == -EIO);
    }
}

TEST_CASE_METHOD(IndexData, "IndexData.BilogNativePageReachesExistingCaller", "[cls][protocol]") {
    ::rgw_bi_log_entry entry;
    entry.id = "01";
    entry.object = "object";
    entry.encode(context.values["\x80" "0_01"]);
    ::cls_rgw_bi_log_list_ret reply;
    int result = 7;
    ::librados::ObjectReadOperation operation;
    cls_rgw_bilog_list(operation, {}, 20, &reply, &result);
    CHECK(staged.method == "bi_log_list");
    bytes output;
    REQUIRE(bilog_method(&context, &staged.input, &output) == 0);
    staged.callback->handle_completion(0, output);
    output.clear();
    CHECK(result == 0);
    REQUIRE(reply.entries.size() == 1u);
    CHECK(reply.entries.front().id == "01");
    CHECK(reply.entries.front().object == "object");
}

TEST_CASE_METHOD(IndexData, "IndexData.OlhNativePageKeepsEpochGroupingAndStaleEntries", "[cls][protocol]") {
    ::rgw_bucket_olh_entry entry;
    entry.key.name = "object";
    entry.tag = "tag";
    entry.pending_log[11].resize(2);
    entry.pending_log[11][0].op = CLS_RGW_OLH_OP_STALE;
    entry.pending_log[11][1].op = CLS_RGW_OLH_OP_LINK_OLH;
    entry.encode(context.values[olh_prefix + "object"]);
    ::rgw_cls_read_olh_log_ret reply;
    int result = 7;
    ::librados::ObjectReadOperation operation;
    cls_rgw_get_olh_log(operation, cls_rgw_obj_key {"object"}, 10, "tag", reply, result);
    CHECK(staged.method == "bucket_read_olh_log");
    ::rgw_cls_read_olh_log_op request;
    auto cursor = staged.input.cbegin();
    request.decode(cursor);
    CHECK(request.get_stales);
    bytes output;
    REQUIRE(olh_method(&context, &staged.input, &output) == 0);
    staged.callback->handle_completion(0, output);
    output.clear();
    CHECK(result == 0);
    REQUIRE(reply.log.size() == 1u);
    REQUIRE(reply.log.at(11).size() == 2u);
    CHECK(reply.log.at(11)[0].op == CLS_RGW_OLH_OP_STALE);
}

TEST_CASE_METHOD(IndexData, "IndexData.OrdinaryLogErrorsPreserveNativeStatus", "[cls][protocol]") {
    for (const int status : {-EAGAIN, -ECANCELED, RGWBIAdvanceAndRetryError}) {
        ::librados::ObjectReadOperation operation;
        ::cls_rgw_bi_log_list_ret reply;
        reply.entries.emplace_back().id = "previous";
        int result = 7;
        cls_rgw_bilog_list(operation, {}, 20, &reply, &result);
        bytes output;
        staged.callback->handle_completion(status, output);
        CHECK(result == status);
        REQUIRE(reply.entries.size() == 1u);
        CHECK(reply.entries.front().id == "previous");
        staged = {};
    }
}

TEST_CASE_METHOD(IndexData, "IndexData.MalformedLogReplyDoesNotPublishPartialPage", "[cls][protocol]") {
    ::cls_rgw_bi_log_list_ret reply;
    reply.entries.emplace_back().id = "previous";
    int result = 7;
    ::librados::ObjectReadOperation operation;
    cls_rgw_bilog_list(operation, {}, 20, &reply, &result);
    bytes output;
    {
        ENCODE_START(1, 1, output);
        ::ceph::encode(uint32_t {1}, output); // Declared row, missing native row frame.
        ENCODE_FINISH(output);
    }
    staged.callback->handle_completion(0, output);
    CHECK(result == -EIO);
    REQUIRE(reply.entries.size() == 1u);
    CHECK(reply.entries.front().id == "previous");
}

TEST_CASE_METHOD(IndexData, "IndexData.BilogStatusStorageIsOptional", "[cls][protocol]") {
    ::cls_rgw_bi_log_list_ret reply, offered;
    offered.entries.emplace_back().id = "one";
    ::librados::ObjectReadOperation operation;
    cls_rgw_bilog_list(operation, {}, 20, &reply, nullptr);
    bytes output;
    offered.encode(output);
    staged.callback->handle_completion(0, output);
    REQUIRE(reply.entries.size() == 1u);
    CHECK(reply.entries.front().id == "one");
}
TEST_CASE_METHOD(IndexData, "IndexData.GarbageCollectionPagesPreserveNativeDefaultAndContinuation", "[cls][protocol]") {
    ::cls_rgw_gc_obj_info info;
    info.tag = std::string(128, 'T');
    info.chain.objs.emplace_back().pool = std::string(128, 'P');
    for (const auto& key : {"0_name", "1_00000000001.000000000", "1_00000000002.000000000"}) {
        info.encode(context.values[key]);
    }
    for (const uint32_t maximum : {0, 1, 2}) {
        bytes input, output;
        ::cls::rgw::gc_list_wire::encode_request({{}, maximum, false}, input);
        REQUIRE(gc_method(&context, &input, &output) == 0);
        auto result = ::cls::decode_reply<::cls::rgw::gc_list_protocol>(0, output);
        REQUIRE(result);
        CHECK(result->entries.size() == (maximum == 1 ? 1u : 2u));
        CHECK(result->truncated == (maximum == 1));
        CHECK(result->next_marker == (maximum == 1 ? "1_00000000001.000000000" : ""));
        CHECK(result->entries.front().tag == info.tag);
        CHECK(result->entries.front().chain.objs.front().pool == info.chain.objs.front().pool);
        CHECK(context.effects.back().maximum == (maximum ? maximum : 128));
    }
}

TEST_CASE_METHOD(IndexData, "IndexData.GarbageCollectionExpiryStopsWithoutInventingProgress", "[cls][protocol]") {
    ::cls_rgw_gc_obj_info info;
    info.encode(context.values["1_00000000001.000000000"]);
    info.encode(context.values["1_99999999999.000000000"]);
    bytes input, output;
    ::cls::rgw::gc_list_wire::encode_request({{}, 2, true}, input);
    REQUIRE(gc_method(&context, &input, &output) == 0);
    auto result = ::cls::decode_reply<::cls::rgw::gc_list_protocol>(0, output);
    REQUIRE(result);
    CHECK(result->entries.size() == 1u);
    CHECK_FALSE(result->truncated);
    CHECK(result->next_marker.empty());
}

TEST_CASE_METHOD(IndexData, "IndexData.GarbageCollectionMalformedRowsAndStorageFailuresStayNative", "[cls][protocol]") {
    context.values["1_00000000001.000000000"].append("corrupt");
    bytes input, output;
    ::cls::rgw::gc_list_wire::encode_request({{}, 2, false}, input);
    CHECK(gc_method(&context, &input, &output) == -EIO);
    CHECK((output.length() == 0));
    context.effects.clear();
    context.fail_call = 1;
    CHECK(gc_method(&context, &input, &output) == -EAGAIN);
    CHECK((output.length() == 0));
}

auto multipart_prepare() -> ::rgw_cls_obj_prepare_op {
    ::rgw_cls_obj_prepare_op request;
    request.op = CLS_RGW_OP_ADD;
    request.key.name = "_multipart_key.with.dots.2~upload.meta";
    request.tag = "creation-attempt";
    request.multipart = ::rgw::multipart::listing_descriptor {
        .creation = {
            .initiated = ::ceph::real_time {::ceph::real_clock::duration {UINT64_MAX}},
            .observed = ::ceph::real_time {::ceph::real_clock::duration {UINT64_MAX}},
            .actor = ::rgw::multipart::initiator {.id = "actual actor", .display_name = "name"}
        },
        .storage_class = "COLD",
        .checksum_type = ::rgw::cksum::Type::crc32c,
        .checksum_flags = ::rgw::cksum::Cksum::FLAG_FULL_OBJECT
    };
    return request;
}

auto multipart_complete(const ::rgw_cls_obj_prepare_op& prepared) -> ::rgw_cls_obj_complete_op {
    ::rgw_cls_obj_complete_op request;
    request.key = prepared.key;
    request.op_tag = prepared.tag;
    request.ver.pool = 1;
    request.ver.epoch = 1;
    request.meta.category = RGWObjCategory::MultiMeta;
    request.meta.owner = "RGW12345678901234567";
    request.meta.owner_display_name = "account owner";
    request.meta.mtime = ::ceph::real_time {std::chrono::seconds {99}};
    return request;
}

TEST_CASE("Multipart prepare fences older decoders and retains ordinary native bytes",
          "[cls][multipart][wire]") {
    auto request = multipart_prepare();
    bytes extended;
    ::encode(request, extended);
    CHECK(9 == static_cast<unsigned char>(extended.to_str()[0]));
    CHECK(9 == static_cast<unsigned char>(extended.to_str()[1]));
    const auto old_decoder = [](const bytes& input) {
        auto cursor = input.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(8, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(old_decoder(extended), ::ceph::buffer::malformed_input);
    ::rgw_cls_obj_prepare_op decoded;
    auto cursor = extended.cbegin();
    ::decode(decoded, cursor);
    CHECK((decoded.multipart == request.multipart));
    CHECK_FALSE(decoded.salad_source.has_value());

    request.multipart.reset();
    bytes ordinary;
    ::encode(request, ordinary);
    CHECK(7 == static_cast<unsigned char>(ordinary.to_str()[0]));
    CHECK(5 == static_cast<unsigned char>(ordinary.to_str()[1]));
    cursor = ordinary.cbegin();
    ::decode(decoded, cursor);
    CHECK_FALSE(decoded.multipart.has_value());
    CHECK_NOTHROW(old_decoder(ordinary));
}

TEST_CASE_METHOD(IndexData, "Multipart prepare stores cached facts before visibility and rejects collisions",
                 "[cls][multipart][prepare]") {
    const auto request = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, request));
    const auto entry = stored_entry(request.key.name);
    CHECK_FALSE(entry.exists);
    CHECK((entry.multipart == request.multipart));
    CHECK(1 == entry.pending_map.count(request.tag));
    CHECK(entry.multipart_initiated() == request.multipart->creation.initiated);
    CHECK(2 == context.row_writes);

    auto collision = request;
    collision.multipart->creation.initiated = {};
    CHECK(-EEXIST == invoke(prepare_method, collision));
    CHECK(2 == context.row_writes);
    CHECK((stored_entry(request.key.name).multipart == request.multipart));

    context.write_status = -ENOSPC;
    auto failed = request;
    failed.key.name = "_multipart_other.2~upload.meta";
    CHECK(-ENOSPC == invoke(prepare_method, failed));
    CHECK_FALSE(context.values.contains(failed.key.name));
}

TEST_CASE_METHOD(IndexData, "Multipart prepare rejects descriptors outside the native upload identity",
                 "[cls][multipart][prepare]") {
    for (const auto name : {"ordinary.2~upload.meta", "_multipart_part.2~upload.1"}) {
        auto request = multipart_prepare();
        request.key.name = name;
        CHECK(-EINVAL == invoke(prepare_method, request));
    }
    auto request = multipart_prepare();
    request.key.instance = "version";
    CHECK(-EINVAL == invoke(prepare_method, request));
    request.key.instance.clear();
    request.op = CLS_RGW_OP_DEL;
    CHECK(-EINVAL == invoke(prepare_method, request));
    request.op = CLS_RGW_OP_ADD;
    request.salad_source.emplace();
    CHECK(-EINVAL == invoke(prepare_method, request));
    CHECK(context.values.empty());
}

TEST_CASE_METHOD(IndexData, "Multipart completion and mutable index repair preserve creation facts",
                 "[cls][multipart][repair]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    const auto completed = stored_entry(prepared.key.name);
    CHECK(completed.exists);
    CHECK(completed.pending_map.empty());
    CHECK((completed.multipart == prepared.multipart));
    CHECK("RGW12345678901234567" == completed.meta.owner);
    CHECK(completed.meta.mtime != completed.multipart_initiated());

    auto repaired = completed;
    repaired.multipart.reset(); // A metadata stat does not reconstruct the cache.
    repaired.meta.mtime = ::ceph::real_time {std::chrono::seconds {777}};
    REQUIRE(0 == suggest(CEPH_RGW_UPDATE, repaired));
    const auto current = stored_entry(prepared.key.name);
    CHECK((current.multipart == prepared.multipart));
    CHECK(current.meta.mtime == repaired.meta.mtime);
    CHECK(current.multipart_initiated() == completed.multipart_initiated());

    repaired.multipart = prepared.multipart;
    repaired.multipart->creation.initiated = {};
    CHECK(-EINVAL == suggest(CEPH_RGW_UPDATE, repaired));
    CHECK((stored_entry(prepared.key.name).multipart == prepared.multipart));
}

TEST_CASE_METHOD(IndexData, "Multipart pending expiry cannot erase a delayed creation",
                 "[cls][multipart][uncertainty]") {
    auto prepared = multipart_prepare();
    auto repair = CEPH_RGW_REMOVE;
    SECTION("A cached creation retains its attempt") {
        REQUIRE(prepared.multipart.has_value());
    }
    SECTION("An older creation has no cached listing facts") {
        prepared.multipart.reset();
        repair = CEPH_RGW_UPDATE;
    }
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto pending = stored_entry(prepared.key.name);
    pending.pending_map.begin()->second.timestamp = {};
    context.values[prepared.key.name].clear();
    ::encode(pending, context.values[prepared.key.name]);
    auto observed = pending;
    observed.pending_map.clear();
    observed.multipart.reset();
    observed.exists = CEPH_RGW_UPDATE == repair;
    REQUIRE(0 == suggest(repair, observed));
    REQUIRE(context.values.contains(prepared.key.name));
    CHECK(1 == stored_entry(prepared.key.name).pending_map.count(prepared.tag));
    CHECK((stored_entry(prepared.key.name).multipart == prepared.multipart));

    // The actual late completion still finds the original pending attempt.
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    CHECK(stored_entry(prepared.key.name).exists);
}

TEST_CASE_METHOD(IndexData, "Multipart terminal cancellation and deletion retire the identity row",
                 "[cls][multipart][retirement]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto canceled = multipart_complete(prepared);
    canceled.op = CLS_RGW_OP_CANCEL;
    REQUIRE(0 == invoke(complete_method, canceled));
    CHECK_FALSE(context.values.contains(prepared.key.name));

    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    auto deletion = prepared;
    deletion.multipart.reset();
    deletion.op = CLS_RGW_OP_DEL;
    deletion.tag = "delete-attempt";
    REQUIRE(0 == invoke(prepare_method, deletion));
    auto removed = multipart_complete(deletion);
    removed.op = CLS_RGW_OP_DEL;
    removed.ver.epoch = 2;
    REQUIRE(0 == invoke(complete_method, removed));
    CHECK_FALSE(context.values.contains(prepared.key.name));
}

TEST_CASE_METHOD(IndexData, "Multipart cancellation retains the retirement epoch across sibling attempts",
                 "[cls][multipart][retirement][fence]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    auto first = prepared;
    first.multipart.reset();
    first.tag = "first-observer";
    REQUIRE(0 == invoke(prepare_method, first));
    auto second = first;
    second.tag = "second-observer";
    REQUIRE(0 == invoke(prepare_method, second));
    auto deletion = first;
    deletion.op = CLS_RGW_OP_DEL;
    deletion.tag = "retirement";
    REQUIRE(0 == invoke(prepare_method, deletion));
    auto retired = multipart_complete(deletion);
    retired.op = CLS_RGW_OP_DEL;
    retired.ver.epoch = 20;
    REQUIRE(0 == invoke(complete_method, retired));

    auto late = multipart_complete(first);
    SECTION("A stale ADD cannot lower the fence") {
        late.ver.epoch = 11;
    }
    SECTION("An explicit CANCEL cannot erase the fence") {
        late.op = CLS_RGW_OP_CANCEL;
        late.ver.pool = -1;
        late.ver.epoch = 0;
    }
    REQUIRE(0 == invoke(complete_method, late));
    const auto retained = stored_entry(prepared.key.name);
    CHECK_FALSE(retained.exists);
    CHECK(1 == retained.ver.pool);
    CHECK(20 == retained.ver.epoch);
    CHECK(1 == retained.pending_map.count(second.tag));
    auto last = multipart_complete(second);
    last.ver.epoch = 12;
    REQUIRE(0 == invoke(complete_method, last));
    CHECK_FALSE(context.values.contains(prepared.key.name));
}

TEST_CASE_METHOD(IndexData, "Unfenced multipart retirement cannot bypass pending observers",
                 "[cls][multipart][retirement][fence]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    auto observer = prepared;
    observer.multipart.reset();
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    const auto before = context.values.at(prepared.key.name);
    auto deletion = multipart_complete(prepared);
    deletion.op = CLS_RGW_OP_DEL;
    deletion.op_tag.clear();
    SECTION("Administrative deletion has neither pool nor epoch") {
        deletion.ver.pool = -1;
        deletion.ver.epoch = 0;
    }
    SECTION("A known pool alone does not fence a deletion") {
        deletion.ver.epoch = 0;
    }
    SECTION("An epoch from an unknown pool is not comparable") {
        deletion.ver.pool = -1;
        deletion.ver.epoch = 20;
    }
    CHECK(-EBUSY == invoke(complete_method, deletion));
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
    CHECK(stored_entry(prepared.key.name).exists);
}

TEST_CASE_METHOD(IndexData, "An unfenced multipart deletion cannot consume its own pending attempt",
                 "[cls][multipart][retirement][fence]") {
    auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_DEL;
    prepared.tag = "retirement";
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values.at(prepared.key.name);
    auto deletion = multipart_complete(prepared);
    deletion.op = CLS_RGW_OP_DEL;
    deletion.ver.epoch = 0;
    CHECK(-EBUSY == invoke(complete_method, deletion));
    REQUIRE(context.values.contains(prepared.key.name));
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
}

TEST_CASE_METHOD(IndexData, "Unfenced cleanup can still remove a settled multipart row",
                 "[cls][multipart][retirement][fence]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    auto deletion = multipart_complete(prepared);
    deletion.op = CLS_RGW_OP_DEL;
    deletion.op_tag.clear();
    deletion.ver.pool = -1;
    deletion.ver.epoch = 0;
    REQUIRE(0 == invoke(complete_method, deletion));
    CHECK_FALSE(context.values.contains(prepared.key.name));
}

TEST_CASE("Multipart primary descriptors survive native and administrative JSON round trips",
          "[cls][multipart][wire][json]") {
    const auto prepared = multipart_prepare();
    ::rgw_bucket_dir_entry entry;
    entry.key = prepared.key;
    entry.multipart = prepared.multipart;
    bytes encoded;
    ::encode(entry, encoded);
    CHECK(9 == static_cast<unsigned char>(encoded.to_str()[0]));
    CHECK(3 == static_cast<unsigned char>(encoded.to_str()[1]));
    ::rgw_bucket_dir_entry decoded;
    auto cursor = encoded.cbegin();
    ::decode(decoded, cursor);
    CHECK((entry.multipart == decoded.multipart));

    for (const auto origin : {::rgw::multipart::creation_origin::initiation,
                              ::rgw::multipart::creation_origin::index_observation,
                              ::rgw::multipart::creation_origin::metadata_observation}) {
        entry.multipart->creation.origin = origin;
        if (::rgw::multipart::creation_origin::metadata_observation == origin) {
            entry.multipart->creation.actor.reset();
        }
        ::ceph::JSONFormatter formatter;
        formatter.open_object_section("entry");
        entry.dump(&formatter);
        formatter.close_section();
        std::ostringstream json;
        formatter.flush(json);
        JSONParser parser;
        REQUIRE(parser.parse(json.str().data(), json.str().size()));
        decoded.decode_json(&parser);
        CHECK((entry.multipart == decoded.multipart));
    }

    entry.multipart.reset();
    encoded.clear();
    ::encode(entry, encoded);
    CHECK(8 == static_cast<unsigned char>(encoded.to_str()[0]));
    cursor = encoded.cbegin();
    ::decode(decoded, cursor);
    CHECK_FALSE(decoded.multipart.has_value());
    CHECK(decoded.multipart_initiated() == decoded.meta.mtime);
}

auto prepared_order_key() -> std::string {
    const auto encoded = ::rgw::multipart::encode_upload_order(
        "key.with.dots", UINT64_MAX, "2~upload");
    REQUIRE(encoded.has_value());
    return *encoded;
}

auto publication_reply(const bytes& encoded) -> ::rgw_cls_multipart_complete_ret {
    ::rgw_cls_multipart_complete_ret reply;
    auto cursor = encoded.cbegin();
    ::decode(reply, cursor);
    REQUIRE(cursor.end());
    return reply;
}

// Retain the prior writer independently of the new descriptor extension.
void encode_prior_completion(const ::rgw_cls_obj_complete_op& request, bytes& encoded) {
    ENCODE_START(request.salad_outbox ? 10 : 9, 7, encoded);
    encode(static_cast<std::uint8_t>(request.op), encoded);
    encode(request.ver.epoch, encoded);
    encode(request.meta, encoded);
    encode(request.op_tag, encoded);
    encode(request.locator, encoded);
    encode(request.remove_objs, encoded);
    encode(request.ver, encoded);
    encode(request.log_op, encoded);
    encode(request.key, encoded);
    encode(request.bilog_flags, encoded);
    encode(request.zones_trace, encoded);
    if (request.salad_outbox) {
        encode(request.salad_outbox, encoded);
    }
    ENCODE_FINISH(encoded);
}

TEST_CASE("Multipart completion fences older decoders and retains ordinary wire bytes",
          "[cls][multipart][publication][wire]") {
    const auto prepared = multipart_prepare();
    auto request = multipart_complete(prepared);
    request.locator = "locator";
    request.log_op = true;
    request.bilog_flags = 17;
    const auto prior_decoder = [](const bytes& encoded) {
        auto cursor = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(10, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    bytes plain, prior;
    ::encode(request, plain);
    encode_prior_completion(request, prior);
    CHECK(plain.contents_equal(prior));
    CHECK_NOTHROW(prior_decoder(plain));
    request.salad_outbox.emplace();
    bytes outbox;
    prior.clear();
    ::encode(request, outbox);
    encode_prior_completion(request, prior);
    CHECK(outbox.contents_equal(prior));
    CHECK_NOTHROW(prior_decoder(outbox));

    request.salad_outbox.reset();
    request.multipart = prepared.multipart;
    bytes extended;
    ::encode(request, extended);
    CHECK(11 == static_cast<unsigned char>(extended[0]));
    CHECK(11 == static_cast<unsigned char>(extended[1]));
    CHECK_THROWS_AS(prior_decoder(extended), ::ceph::buffer::malformed_input);
    ::rgw_cls_obj_complete_op decoded;
    auto cursor = extended.cbegin();
    ::decode(decoded, cursor);
    REQUIRE(cursor.end());
    CHECK((decoded.multipart == request.multipart));
    CHECK_FALSE(decoded.salad_outbox.has_value());
    cursor = outbox.cbegin();
    ::decode(decoded, cursor);
    CHECK_FALSE(decoded.multipart.has_value());
    CHECK(decoded.salad_outbox.has_value());
    cursor = plain.cbegin();
    ::decode(decoded, cursor);
    CHECK_FALSE(decoded.multipart.has_value());
    CHECK_FALSE(decoded.salad_outbox.has_value());
}

TEST_CASE("Multipart completion acknowledgement rejects absent or inconsistent evidence",
          "[cls][multipart][publication][wire]") {
    ::rgw_cls_multipart_complete_ret reply;
    reply.ver.pool = INT64_MAX;
    reply.ver.epoch = UINT64_MAX;
    reply.published = true;
    reply.exists = true;
    reply.pending = true;
    bytes encoded;
    ::encode(reply, encoded);
    const auto decoded = publication_reply(encoded);
    CHECK(reply.ver.pool == decoded.ver.pool);
    CHECK(reply.ver.epoch == decoded.ver.epoch);
    CHECK(decoded.published);
    CHECK(decoded.exists);
    CHECK(decoded.pending);
    for (std::size_t size = 0; encoded.length() > size; ++size) {
        bytes truncated;
        truncated.substr_of(encoded, 0, size);
        ::rgw_cls_multipart_complete_ret incomplete;
        auto cursor = truncated.cbegin();
        CHECK_THROWS_AS(::decode(incomplete, cursor), ::ceph::buffer::error);
    }
    SECTION("A published observation must remain visible") {
        reply.exists = false;
    }
    SECTION("A pool is required for a comparable version") {
        reply.ver.pool = -1;
    }
    SECTION("An actual version is required") {
        reply.ver.epoch = 0;
    }
    encoded.clear();
    ::encode(reply, encoded);
    auto cursor = encoded.cbegin();
    ::rgw_cls_multipart_complete_ret invalid;
    CHECK_THROWS_AS(::decode(invalid, cursor), ::ceph::buffer::malformed_input);
}

// Retain the prepare writer from before observer intents were introduced.
void encode_prior_prepare(const ::rgw_cls_obj_prepare_op& request, bytes& encoded) {
    ENCODE_START(request.multipart ? 9 : request.salad_source ? 8 : 7,
                 request.multipart ? 9 : 5, encoded);
    encode(static_cast<std::uint8_t>(request.op), encoded);
    encode(request.tag, encoded);
    encode(request.locator, encoded);
    encode(request.log_op, encoded);
    encode(request.key, encoded);
    encode(request.bilog_flags, encoded);
    encode(request.zones_trace, encoded);
    if (request.salad_source || request.multipart) {
        encode(request.salad_source, encoded);
    }
    if (request.multipart) {
        encode(request.multipart, encoded);
    }
    ENCODE_FINISH(encoded);
}

TEST_CASE("Multipart observer prepare fences older decoders without changing other prepare bytes",
          "[cls][multipart][observer][wire]") {
    auto prepared = multipart_prepare();
    for (const auto version : {7, 8, 9}) {
        if (7 == version || 8 == version) {
            prepared.multipart.reset();
        }
        if (8 == version) {
            prepared.salad_source.emplace();
        }
        if (9 == version) {
            prepared = multipart_prepare();
        }
        bytes actual, prior;
        ::encode(prepared, actual);
        encode_prior_prepare(prepared, prior);
        CHECK(actual.contents_equal(prior));
    }
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    bytes encoded;
    ::encode(prepared, encoded);
    CHECK(10 == static_cast<unsigned char>(encoded[0]));
    CHECK(10 == static_cast<unsigned char>(encoded[1]));
    const auto prior_decoder = [](const bytes& input) {
        auto cursor = input.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(9, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(prior_decoder(encoded), ::ceph::buffer::malformed_input);
    auto decoded = multipart_prepare();
    decoded.salad_source.emplace();
    auto cursor = encoded.cbegin();
    ::decode(decoded, cursor);
    CHECK(cursor.end());
    CHECK(CLS_RGW_OP_OBSERVE == decoded.op);
    CHECK_FALSE(decoded.multipart.has_value());
    CHECK_FALSE(decoded.salad_source.has_value());
    CHECK("observe" == to_string(decoded.op));
    CHECK(CLS_RGW_OP_OBSERVE == parse_modify_op("observe"));
}

TEST_CASE_METHOD(IndexData, "Multipart observer intent persists before verified publication",
                 "[cls][multipart][observer]") {
    auto prepared = multipart_prepare();
    auto completed = multipart_complete(prepared);
    completed.multipart = prepared.multipart;
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto stored = stored_entry(prepared.key.name);
    REQUIRE(1 == stored.pending_map.count(prepared.tag));
    CHECK(CLS_RGW_OP_OBSERVE == stored.pending_map.find(prepared.tag)->second.op);
    CHECK_FALSE(context.values.contains(prepared_order_key()));
    REQUIRE(0 == invoke(prepare_method, prepared)); // Retry retains its role.
    CHECK(1 == stored_entry(prepared.key.name).pending_map.size());
    bytes encoded;
    REQUIRE(0 == invoke(complete_method, completed, encoded));
    const auto reply = publication_reply(encoded);
    CHECK(reply.published);
    CHECK(reply.exists);
    CHECK_FALSE(reply.pending);
    CHECK((completed.multipart == stored_entry(prepared.key.name).multipart));
    CHECK(context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Cancelled multipart observers cannot publish a delayed snapshot",
                 "[cls][multipart][observer][race]") {
    auto prepared = multipart_prepare();
    auto late = multipart_complete(prepared);
    late.multipart = prepared.multipart;
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto cancelled = multipart_complete(prepared);
    cancelled.op = CLS_RGW_OP_CANCEL;
    REQUIRE(0 == invoke(complete_method, cancelled));
    CHECK_FALSE(context.values.contains(prepared.key.name));
    bytes encoded;
    CHECK(-EINVAL == invoke(complete_method, late, encoded));
    CHECK(0 == encoded.length());
    CHECK_FALSE(context.values.contains(prepared.key.name));
    CHECK_FALSE(context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Multipart observers reject unrelated identities and unverified facts",
                 "[cls][multipart][observer][failure]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    SECTION("Ordinary objects have no observer intent") { prepared.key.name = "ordinary"; }
    SECTION("Part objects have no observer intent") { prepared.key.name = "_multipart_key.id.1"; }
    SECTION("Empty logical key") { prepared.key.name = "_multipart_.id.meta"; }
    SECTION("Empty upload ID") { prepared.key.name = "_multipart_key..meta"; }
    SECTION("Instance") { prepared.key.instance = "version"; }
    SECTION("Cached facts are not verified by preparation") { prepared.multipart = multipart_prepare().multipart; }
    SECTION("Source work belongs to another protocol") { prepared.salad_source.emplace(); }
    CHECK(-EINVAL == invoke(prepare_method, prepared));
    CHECK(context.values.empty());
}

TEST_CASE_METHOD(IndexData, "Multipart observer tags cannot change role or consume foreign work",
                 "[cls][multipart][observer][failure]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values.at(prepared.key.name);
    auto completed = multipart_complete(prepared);
    SECTION("Plain ADD cannot complete an observation") {}
    SECTION("DEL cannot complete an observation") { completed.op = CLS_RGW_OP_DEL; }
    SECTION("The preparation role is not a completion operation") { completed.op = CLS_RGW_OP_OBSERVE; }
    SECTION("Cancellation cannot remove other identities") {
        completed.op = CLS_RGW_OP_CANCEL;
        completed.remove_objs.emplace_back("ordinary");
    }
    SECTION("Cancellation cannot finish source work") {
        completed.op = CLS_RGW_OP_CANCEL;
        completed.salad_outbox.emplace();
    }
    SECTION("An ADD tag cannot replace an observer tag") {
        prepared.op = CLS_RGW_OP_ADD;
        CHECK(-EINVAL == invoke(prepare_method, prepared));
    }
    bytes encoded;
    CHECK(-EINVAL == invoke(complete_method, completed, encoded));
    CHECK(0 == encoded.length());
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
}

TEST_CASE_METHOD(IndexData, "Multipart observer preparation cannot adopt an uncertain creation tag",
                 "[cls][multipart][observer][failure]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values.at(prepared.key.name);
    prepared.op = CLS_RGW_OP_OBSERVE;
    CHECK(-EINVAL == invoke(prepare_method, prepared));
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
}

TEST_CASE_METHOD(IndexData, "Native observer cancellation is role bound and idempotent",
                 "[cls][multipart][observer][recovery]") {
    auto observed = multipart_prepare();
    observed.multipart.reset();
    observed.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, observed));
    auto creator = observed;
    creator.op = CLS_RGW_OP_ADD;
    creator.tag = "unknown creation";
    REQUIRE(0 == invoke(prepare_method, creator));
    auto retirement = creator;
    retirement.op = CLS_RGW_OP_DEL;
    retirement.tag = "unknown retirement";
    REQUIRE(0 == invoke(prepare_method, retirement));
    auto row = stored_entry(observed.key.name);
    row.pending_map.emplace(observed.tag, row.pending_map.find(observed.tag)->second);
    context.values[observed.key.name].clear();
    ::encode(row, context.values[observed.key.name]);
    const auto ordinary_work = std::string {"\x80" "3003_"} + observed.tag;
    context.values[ordinary_work].append("outside observer authority");
    context.effects.clear();
    auto cancelled = multipart_complete(observed);
    cancelled.op = CLS_RGW_OP_CANCEL;
    REQUIRE(cancel_observer_method);
    REQUIRE(0 == invoke(cancel_observer_method, cancelled));
    const auto retained = stored_entry(observed.key.name);
    CHECK(0 == retained.pending_map.count(observed.tag));
    CHECK(1 == retained.pending_map.count(creator.tag));
    CHECK(1 == retained.pending_map.count(retirement.tag));
    const auto before = context.values.at(observed.key.name);
    const auto writes = context.row_writes;
    REQUIRE(0 == invoke(cancel_observer_method, cancelled));
    CHECK(before.contents_equal(context.values.at(observed.key.name)));
    CHECK(writes == context.row_writes);
    CHECK(std::none_of(std::cbegin(context.effects), std::cend(context.effects),
        [&](const auto& effect) { return effect.after == ordinary_work; }));
}

TEST_CASE_METHOD(IndexData, "Native observer cancellation never adopts another pending role",
                 "[cls][multipart][observer][recovery][failure]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    SECTION("Uncertain creation") { prepared.op = CLS_RGW_OP_ADD; }
    SECTION("Uncertain retirement") { prepared.op = CLS_RGW_OP_DEL; }
    SECTION("A mixed imported tag cannot hide a foreign role") { prepared.op = CLS_RGW_OP_OBSERVE; }
    REQUIRE(0 == invoke(prepare_method, prepared));
    if (CLS_RGW_OP_OBSERVE == prepared.op) {
        auto row = stored_entry(prepared.key.name);
        auto foreign = row.pending_map.find(prepared.tag)->second;
        foreign.op = CLS_RGW_OP_ADD;
        row.pending_map.emplace(prepared.tag, foreign);
        context.values[prepared.key.name].clear();
        ::encode(row, context.values[prepared.key.name]);
    }
    const auto before = context.values.at(prepared.key.name);
    auto cancelled = multipart_complete(prepared);
    cancelled.op = CLS_RGW_OP_CANCEL;
    CHECK(-EINVAL == invoke(cancel_observer_method, cancelled));
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
}

TEST_CASE_METHOD(IndexData, "Native observer cancellation cannot expand its identity or effects",
                 "[cls][multipart][observer][recovery][scope]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto cancelled = multipart_complete(prepared);
    cancelled.op = CLS_RGW_OP_CANCEL;
    SECTION("Ordinary identity") { cancelled.key.name = "ordinary"; }
    SECTION("Part identity") { cancelled.key.name = "_multipart_key.id.1"; }
    SECTION("Empty logical key") { cancelled.key.name = "_multipart_.id.meta"; }
    SECTION("Empty upload ID") { cancelled.key.name = "_multipart_key..meta"; }
    SECTION("Instance") { cancelled.key.instance = "version"; }
    SECTION("Missing tag") { cancelled.op_tag.clear(); }
    SECTION("Publication") { cancelled.op = CLS_RGW_OP_ADD; }
    SECTION("Descriptor") { cancelled.multipart = multipart_prepare().multipart; }
    SECTION("Ordinary source work") { cancelled.salad_outbox.emplace(); }
    SECTION("Other identities") { cancelled.remove_objs.emplace_back("ordinary"); }
    const auto before = context.values.at(prepared.key.name);
    context.effects.clear();
    CHECK(-EINVAL == invoke(cancel_observer_method, cancelled));
    CHECK(context.effects.empty());
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
}

TEST_CASE_METHOD(IndexData, "Native observer cancellation cannot create an absent row",
                 "[cls][multipart][observer][recovery]") {
    auto cancelled = multipart_complete(multipart_prepare());
    cancelled.op = CLS_RGW_OP_CANCEL;
    CHECK(0 == invoke(cancel_observer_method, cancelled));
    CHECK(context.values.empty());
    CHECK(0 == context.row_writes);
    CHECK(0 == context.header_writes);
}

TEST_CASE_METHOD(IndexData, "Observer cancellation failures retain the durable intent",
                 "[cls][multipart][observer][recovery][failure]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values.at(prepared.key.name);
    SECTION("Primary removal fails") { context.write_status = -ENOSPC; }
    SECTION("Header commit fails") { context.header_write_status = -ENOSPC; }
    auto cancelled = multipart_complete(prepared);
    cancelled.op = CLS_RGW_OP_CANCEL;
    CHECK(-ENOSPC == invoke(cancel_observer_method, cancelled));
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
}

TEST_CASE_METHOD(IndexData, "Native observer issuer chooses the role-bound cancellation method",
                 "[cls][multipart][observer][recovery][client]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    ::CLSRGWCompleteModifyOp<CLS_RGW_OP_OBSERVE> issuer {
        false, prepared.key, prepared.tag, nullptr, 0
    };
    ::librados::ObjectWriteOperation operation;
    issuer.complete_op(operation, {}, {}, nullptr, {});
    CHECK("bucket_cancel_multipart_observer" == staged.method);
    ::rgw_cls_obj_complete_op decoded;
    auto position = staged.input.cbegin();
    ::decode(decoded, position);
    CHECK(CLS_RGW_OP_CANCEL == decoded.op);
    CHECK(prepared.tag == decoded.op_tag);
    REQUIRE(0 == invoke(cancel_observer_method, decoded));
    CHECK_FALSE(context.values.contains(prepared.key.name));
}

TEST_CASE_METHOD(IndexData, "Accepted multipart publication subsumes peer observers only",
                 "[cls][multipart][observer][peer]") {
    auto prepared = multipart_prepare();
    auto completed = multipart_complete(prepared);
    completed.multipart = prepared.multipart;
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto peer = prepared;
    peer.tag = "peer observer";
    REQUIRE(0 == invoke(prepare_method, peer));
    bool unknown = false;
    SECTION("Derivative observers alone need no further publication") {}
    SECTION("Unknown creation and retirement remain unsettled") {
        auto source = prepared;
        source.op = CLS_RGW_OP_ADD;
        source.tag = "unknown creation";
        REQUIRE(0 == invoke(prepare_method, source));
        source.op = CLS_RGW_OP_DEL;
        source.tag = "unknown retirement";
        REQUIRE(0 == invoke(prepare_method, source));
        unknown = true;
    }
    bytes output;
    REQUIRE(0 == invoke(complete_method, completed, output));
    const auto reply = publication_reply(output);
    CHECK(reply.published);
    CHECK(unknown == reply.pending);
    const auto stored = stored_entry(prepared.key.name);
    CHECK(0 == stored.pending_map.count(peer.tag));
    CHECK((unknown ? 2u : 0u) == stored.pending_map.size());
    completed.op_tag = peer.tag;
    CHECK(-EINVAL == invoke(complete_method, completed));
    CHECK((stored.multipart == stored_entry(prepared.key.name).multipart));
}

TEST_CASE_METHOD(IndexData, "Unaccepted multipart publication cannot discard peer observers",
                 "[cls][multipart][observer][peer]") {
    auto prepared = multipart_prepare();
    auto completed = multipart_complete(prepared);
    completed.multipart = prepared.multipart;
    prepared.multipart.reset();
    prepared.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto peer = prepared;
    peer.tag = "peer observer";
    REQUIRE(0 == invoke(prepare_method, peer));
    bool superseded = false;
    SECTION("A newer primary supersedes the snapshot") {
        auto newer = prepared;
        newer.tag = "newer source";
        newer.op = CLS_RGW_OP_ADD;
        REQUIRE(0 == invoke(prepare_method, newer));
        auto latest = multipart_complete(newer);
        latest.ver.epoch = 2;
        REQUIRE(0 == invoke(complete_method, latest));
        superseded = true;
    }
    SECTION("The publication header fails") { context.header_write_status = -ENOSPC; }
    bytes output;
    CHECK((superseded ? 0 : -ENOSPC) == invoke(complete_method, completed, output));
    const auto stored = stored_entry(prepared.key.name);
    CHECK(1 == stored.pending_map.count(peer.tag));
    CHECK((superseded ? 0u : 1u) == stored.pending_map.count(prepared.tag));
    if (superseded) {
        CHECK_FALSE(publication_reply(output).published);
    }
    CHECK_FALSE(stored.multipart.has_value());
}

TEST_CASE_METHOD(IndexData, "Verified older multipart facts publish only through tagged completion",
                 "[cls][multipart][publication]") {
    auto prepared = multipart_prepare();
    auto completion = multipart_complete(prepared);
    completion.multipart = prepared.multipart;
    completion.multipart->creation.origin = ::rgw::multipart::creation_origin::index_observation;
    completion.multipart->creation.actor.reset();
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    CHECK_FALSE(context.values.contains(prepared_order_key()));
    bool pending = false;
    SECTION("The observed attempt is the last pending mutation") {
        CHECK(1 == stored_entry(prepared.key.name).pending_map.size());
    }
    SECTION("Another mutation remains unresolved") {
        auto sibling = prepared;
        sibling.tag = "sibling";
        REQUIRE(0 == invoke(prepare_method, sibling));
        pending = true;
    }
    bytes encoded;
    REQUIRE(0 == invoke(complete_method, completion, encoded));
    const auto reply = publication_reply(encoded);
    CHECK(reply.published);
    CHECK(reply.exists);
    CHECK(pending == reply.pending);
    CHECK(completion.ver.pool == reply.ver.pool);
    CHECK(completion.ver.epoch == reply.ver.epoch);
    const auto stored = stored_entry(prepared.key.name);
    CHECK((completion.multipart == stored.multipart));
    CHECK(completion.meta.owner == stored.meta.owner);
    CHECK(pending == !stored.pending_map.empty());
    CHECK(prepared.key.name == context.values.at(prepared_order_key()).to_str());
}

TEST_CASE("Native multipart replies require actual complete and comparable acknowledgements",
          "[cls][multipart][publication][client]") {
    ::rgw_bucket_entry_ver observed;
    observed.pool = 9;
    observed.epoch = 17;
    ::rgw_cls_multipart_complete_ret offered;
    offered.ver = observed;
    offered.exists = true;
    offered.published = true;
    bool valid = true;
    bool status_only = false;
    bytes output;
    SECTION("Accepted publication") {}
    SECTION("A newer retained live state supersedes the snapshot") {
        offered.published = false;
        offered.pending = true;
        ++offered.ver.epoch;
    }
    SECTION("A retained retirement supersedes the snapshot") {
        offered.published = false;
        offered.exists = false;
        ++offered.ver.epoch;
    }
    SECTION("A different pool cannot be compared") { ++offered.ver.pool; valid = false; }
    SECTION("A regressing acknowledgement is invalid") { --offered.ver.epoch; valid = false; }
    SECTION("Publication must acknowledge the observed epoch") { ++offered.ver.epoch; valid = false; }
    SECTION("A status-only success cannot acknowledge publication") { valid = false; status_only = true; }
    if (!status_only) {
        ::encode(offered, output);
    }
    const auto decoded = cls_rgw_decode_multipart_reply(0, output, observed);
    CHECK(valid == decoded.has_value());
    if (decoded) {
        CHECK(offered.ver.pool == decoded->ver.pool);
        CHECK(offered.ver.epoch == decoded->ver.epoch);
        CHECK(offered.exists == decoded->exists);
        CHECK(offered.published == decoded->published);
        CHECK(offered.pending == decoded->pending);
    }
    if (!decoded) {
        CHECK(-EIO == decoded.error());
    }
    const auto failed = cls_rgw_decode_multipart_reply(-ETIMEDOUT, output, observed);
    REQUIRE_FALSE(failed.has_value());
    CHECK(-ETIMEDOUT == failed.error());
    for (std::size_t size = 0; output.length() > size; ++size) {
        bytes truncated;
        truncated.substr_of(output, 0, size);
        CHECK_FALSE(cls_rgw_decode_multipart_reply(0, truncated, observed).has_value());
    }
    output.append("trailing");
    CHECK_FALSE(cls_rgw_decode_multipart_reply(0, output, observed).has_value());
}

TEST_CASE_METHOD(IndexData, "Native multipart client retains the descriptor and reply destination",
                 "[cls][multipart][publication][client]") {
    const auto prepared = multipart_prepare();
    auto completed = multipart_complete(prepared);
    completed.multipart = prepared.multipart;
    REQUIRE(0 == invoke(prepare_method, prepared));
    ::CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD> issuer {
        false, completed.key, completed.op_tag, nullptr, 0
    };
    ::librados::ObjectWriteOperation operation;
    bytes reply;
    issuer.complete_op(operation, completed.ver, completed.meta, nullptr, {}, nullptr,
                       ::rgw_cls_multipart_publication {*completed.multipart, reply});
    CHECK("rgw" == staged.class_name);
    CHECK("bucket_complete_op" == staged.method);
    REQUIRE(&reply == staged.reply);
    auto position = staged.input.cbegin();
    ::rgw_cls_obj_complete_op decoded;
    ::decode(decoded, position);
    CHECK((completed.multipart == decoded.multipart));
    CHECK(completed.ver.pool == decoded.ver.pool);
    CHECK(completed.ver.epoch == decoded.ver.epoch);
    CHECK(completed.op_tag == decoded.op_tag);
    REQUIRE(0 == invoke(complete_method, decoded, *staged.reply));
    const auto acknowledged = cls_rgw_decode_multipart_reply(0, reply, completed.ver);
    REQUIRE(acknowledged.has_value());
    CHECK(acknowledged->published);
    CHECK(acknowledged->exists);
}

TEST_CASE_METHOD(IndexData, "Verified equal-version multipart observations fill only visible caches",
                 "[cls][multipart][publication][repair]") {
    auto original = multipart_prepare();
    const auto descriptor = original.multipart;
    original.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, original));
    auto current = multipart_complete(original);
    REQUIRE(0 == invoke(complete_method, current));
    auto observer = original;
    observer.tag = "observer";
    observer.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, observer));
    auto observed = multipart_complete(observer);
    observed.multipart = descriptor;
    bool retired = false;
    SECTION("A visible same-epoch repair can populate missing facts") {}
    SECTION("An equal-epoch tombstone cannot be revived") {
        current.op_tag.clear();
        current.op = CLS_RGW_OP_DEL;
        ++current.ver.epoch;
        REQUIRE(0 == invoke(complete_method, current));
        observed.ver = current.ver;
        retired = true;
    }
    bytes output;
    REQUIRE(0 == invoke(complete_method, observed, output));
    const auto reply = publication_reply(output);
    CHECK(!retired == reply.published);
    CHECK(!retired == reply.exists);
    CHECK_FALSE(reply.pending);
    CHECK(!retired == context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Multipart observations cannot overwrite an incomparable primary pool",
                 "[cls][multipart][publication][race]") {
    const auto created = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, created));
    REQUIRE(0 == invoke(complete_method, multipart_complete(created)));
    auto observer = created;
    observer.multipart.reset();
    observer.tag = "observer";
    observer.op = CLS_RGW_OP_OBSERVE;
    REQUIRE(0 == invoke(prepare_method, observer));
    const auto before = context.values.at(created.key.name);
    auto observed = multipart_complete(observer);
    observed.multipart = created.multipart;
    observed.ver.pool = 2;
    observed.ver.epoch = 30;
    bytes output;
    CHECK(-ESTALE == invoke(complete_method, observed, output));
    CHECK(0 == output.length());
    CHECK(before.contents_equal(context.values.at(created.key.name)));
}

TEST_CASE_METHOD(IndexData, "Late multipart publication acknowledges the retained retirement fence",
                 "[cls][multipart][publication][race]") {
    auto prepared = multipart_prepare();
    auto late = multipart_complete(prepared);
    late.multipart = prepared.multipart;
    late.ver.epoch = 11;
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto successor = prepared;
    successor.tag = "successor";
    REQUIRE(0 == invoke(prepare_method, successor));
    auto current = multipart_complete(successor);
    current.ver.epoch = 20;
    bool retired = false;
    SECTION("A newer retirement supersedes the observation") {
        current.op = CLS_RGW_OP_DEL;
        retired = true;
    }
    SECTION("A newer publication supersedes the observation") {
        current.meta.owner = "newer owner";
    }
    REQUIRE(0 == invoke(complete_method, current));
    const auto ordinary_work = std::string {"\x80" "3003_"} + prepared.tag;
    context.values[ordinary_work].append("ordinary source work is outside multipart authority");
    context.effects.clear();
    bytes encoded;
    REQUIRE(0 == invoke(complete_method, late, encoded));
    const auto reply = publication_reply(encoded);
    CHECK_FALSE(reply.published);
    CHECK(!retired == reply.exists);
    CHECK_FALSE(reply.pending);
    CHECK(current.ver.pool == reply.ver.pool);
    CHECK(current.ver.epoch == reply.ver.epoch);
    CHECK("ordinary source work is outside multipart authority" ==
          context.values.at(ordinary_work).to_str());
    CHECK(std::none_of(context.effects.begin(), context.effects.end(), [&ordinary_work](const auto& effect) {
        return effect.after == ordinary_work;
    }));
    CHECK_FALSE(context.values.contains(prepared_order_key()));
    if (retired) {
        CHECK_FALSE(context.values.contains(prepared.key.name));
    }
    if (!retired) {
        const auto stored = stored_entry(prepared.key.name);
        CHECK_FALSE(stored.multipart.has_value());
        CHECK(current.meta.owner == stored.meta.owner);
    }
}

TEST_CASE_METHOD(IndexData, "Explicit multipart cancellation cannot reach ordinary source work",
                 "[cls][multipart][publication][scope]") {
    auto prepared = multipart_prepare();
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto ordinary_work = std::string {"\x80" "3003_"} + prepared.tag;
    context.values[ordinary_work].append("ordinary source work is outside multipart authority");
    context.effects.clear();
    auto cancelled = multipart_complete(prepared);
    cancelled.op = CLS_RGW_OP_CANCEL;
    REQUIRE(0 == invoke(complete_method, cancelled));
    CHECK_FALSE(context.values.contains(prepared.key.name));
    CHECK("ordinary source work is outside multipart authority" ==
          context.values.at(ordinary_work).to_str());
    CHECK(std::none_of(context.effects.begin(), context.effects.end(), [&ordinary_work](const auto& effect) {
        return effect.after == ordinary_work;
    }));
}

TEST_CASE_METHOD(IndexData, "Multipart publication does not acknowledge partial native writes",
                 "[cls][multipart][publication][failure]") {
    auto prepared = multipart_prepare();
    auto completion = multipart_complete(prepared);
    completion.multipart = prepared.multipart;
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values.at(prepared.key.name);
    SECTION("The derived candidate write fails") {
        context.write_status = -ENOSPC;
    }
    SECTION("The header commit fails after row writes") {
        context.header_write_status = -ENOSPC;
    }
    bytes encoded;
    CHECK(-ENOSPC == invoke(complete_method, completion, encoded));
    CHECK(0 == encoded.length());
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
    CHECK_FALSE(context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Multipart publication cannot replace existing immutable facts",
                 "[cls][multipart][publication][failure]") {
    const auto created = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, created));
    REQUIRE(0 == invoke(complete_method, multipart_complete(created)));
    auto observer = created;
    observer.multipart.reset();
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completion = multipart_complete(observer);
    completion.ver.epoch = 2;
    completion.multipart = created.multipart;
    completion.multipart->creation.initiated = {};
    bytes encoded;
    CHECK(-EINVAL == invoke(complete_method, completion, encoded));
    CHECK(0 == encoded.length());
    const auto retained = stored_entry(created.key.name);
    CHECK((created.multipart == retained.multipart));
    CHECK(1 == retained.pending_map.count(observer.tag));
    CHECK(context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Multipart publication requires a native metadata ADD attempt and version",
                 "[cls][multipart][publication][failure]") {
    auto prepared = multipart_prepare();
    auto completion = multipart_complete(prepared);
    completion.multipart = prepared.multipart;
    prepared.multipart.reset();
    SECTION("The pending attempt belongs to a deletion") {
        prepared.op = CLS_RGW_OP_DEL;
    }
    SECTION("An empty tag cannot identify the attempt") { completion.op_tag.clear(); }
    SECTION("An unprepared tag cannot identify the attempt") { completion.op_tag = "other"; }
    SECTION("The completion itself must be an ADD") { completion.op = CLS_RGW_OP_DEL; }
    SECTION("The key must name native multipart metadata") { completion.key.name = "ordinary"; }
    SECTION("An empty logical key is not an upload") { completion.key.name = "_multipart_.id.meta"; }
    SECTION("An empty upload ID is not an upload") { completion.key.name = "_multipart_key..meta"; }
    SECTION("Multipart metadata has no instance") { completion.key.instance = "version"; }
    SECTION("A pool is required") { completion.ver.pool = -1; }
    SECTION("An actual metadata epoch is required") { completion.ver.epoch = 0; }
    SECTION("Observation cannot expand ordinary source work") { completion.salad_outbox.emplace(); }
    SECTION("Observation cannot remove other identities") { completion.remove_objs.emplace_back("part"); }
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values.at(prepared.key.name);
    bytes encoded;
    CHECK(-EINVAL == invoke(complete_method, completion, encoded));
    CHECK(0 == encoded.length());
    CHECK(before.contents_equal(context.values.at(prepared.key.name)));
    CHECK_FALSE(context.values.contains(prepared_order_key()));
}

auto single_import(const ::rgw_cls_bi_entry& entry) -> ::rgw_cls_bi_put_op {
    ::rgw_cls_bi_put_op request;
    request.entry = entry;
    return request;
}

auto imported_multipart() -> ::rgw_cls_bi_entry {
    const auto prepared = multipart_prepare();
    ::rgw_bucket_dir_entry row;
    row.key = prepared.key;
    row.multipart = prepared.multipart;
    ::rgw_bucket_pending_info pending;
    pending.op = CLS_RGW_OP_ADD;
    row.pending_map.emplace(prepared.tag, pending);
    ::rgw_cls_bi_entry imported;
    imported.type = BIIndexType::Plain;
    imported.idx = prepared.key.name;
    ::encode(row, imported.data);
    imported.data.append("opaque-tail");
    return imported;
}

TEST_CASE_METHOD(IndexData, "Multipart raw imports cannot bypass an active reshard generation",
                 "[cls][multipart][import][reshard]") {
    const auto imported = imported_multipart();
    for (const auto status : {::cls_rgw_reshard_status::IN_PROGRESS,
                              ::cls_rgw_reshard_status::IN_LOGRECORD,
                              ::cls_rgw_reshard_status::DONE}) {
        for (const bool batch : {false, true}) {
            CAPTURE(status, batch);
            context.values.clear();
            context.row_writes = 0;
            context.header_writes = 0;
            ::rgw_bucket_dir_header header;
            header.new_instance.reshard_status = status;
            context.header.clear();
            encode(header, context.header);
            bytes output;
            if (batch) {
                ::rgw_cls_bi_put_entries_op request;
                request.entries = {imported};
                CHECK(-CLS_RGW_ERR_BUSY_RESHARDING == invoke(put_entries_method, request, output));
            } else {
                CHECK(-CLS_RGW_ERR_BUSY_RESHARDING == invoke(put_method, single_import(imported), output));
            }
            CHECK(context.values.empty());
            CHECK(0 == context.row_writes);
            CHECK(0 == context.header_writes);
            CHECK(0 == output.length());
        }
    }
}

TEST_CASE_METHOD(IndexData, "Single multipart imports require a readable generation header",
                 "[cls][multipart][import][header]") {
    auto imported = imported_multipart();
    context.header_read_status = -EAGAIN;
    SECTION("Multipart import preserves the native error") {
        CHECK(-EAGAIN == invoke(put_method, single_import(imported)));
        CHECK(context.values.empty());
        CHECK(0 == context.row_writes);
    }
    SECTION("Ordinary raw import retains its existing behavior") {
        imported.idx = "ordinary";
        CHECK(0 == invoke(put_method, single_import(imported)));
        REQUIRE(context.values.contains("ordinary"));
        CHECK(imported.data == context.values.at("ordinary"));
    }
}

TEST_CASE_METHOD(IndexData, "Multipart candidates precede visibility and are omitted from reshard enumeration",
                 "[cls][multipart][index]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(2 == context.values.size());
    CHECK(prepared.key.name == context.values.at(prepared_order_key()).to_str());
    ::rgw_cls_bi_list_op request;
    request.max = 20;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(0 == list(request, reply));
    REQUIRE(1 == reply.entries.size());
    CHECK(BIIndexType::Plain == reply.entries.front().type);
    CHECK(prepared.key.name == reply.entries.front().idx);

    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    CHECK(2 == context.values.size());
    auto remove = multipart_complete(prepared);
    remove.op = CLS_RGW_OP_CANCEL;
    // A completed attempt cannot be canceled by inventing a new pending tag.
    CHECK(-EINVAL == invoke(complete_method, remove));
    CHECK(context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Multipart projection failure aborts the native operation",
                 "[cls][multipart][index][failure]") {
    context.fail_write_call = 2; // Candidate succeeds, then primary write fails.
    CHECK(-ENOSPC == invoke(prepare_method, multipart_prepare()));
    CHECK(context.values.empty());
    CHECK(2 == context.row_writes);
}

TEST_CASE_METHOD(IndexData, "Multipart import reconstructs candidates and preserves opaque primary bytes",
                 "[cls][multipart][index][import]") {
    auto imported = imported_multipart();
    REQUIRE(0 == invoke(put_method, single_import(imported)));
    CHECK(context.values.at(imported.idx).contents_equal(imported.data));
    CHECK(imported.idx == context.values.at(prepared_order_key()).to_str());

    auto changed = imported;
    ::rgw_bucket_dir_entry row;
    auto position = imported.data.cbegin();
    ::decode(row, position);
    row.multipart.reset();
    changed.data.clear();
    ::encode(row, changed.data);
    CHECK(-EINVAL == invoke(put_method, single_import(changed)));
    CHECK(context.values.at(imported.idx).contents_equal(imported.data));

    ::rgw_cls_bi_entry removed;
    removed.type = BIIndexType::ReshardDeleted;
    removed.idx = imported.idx;
    CHECK(-EBUSY == invoke(put_method, single_import(removed)));
    CHECK(context.values.contains(prepared_order_key()));

    ::rgw_cls_bi_put_entries_op replay;
    replay.entries = {removed};
    replay.check_existing = true;
    CHECK(-EBUSY == invoke(put_entries_method, replay));
    replay.multipart_replay = true;
    REQUIRE(0 == invoke(put_entries_method, replay));
    CHECK(context.values.empty());
}

TEST_CASE_METHOD(IndexData, "Multipart replay applies the last mutation of each identity",
                 "[cls][multipart][index][import]") {
    const auto imported = imported_multipart();
    ::rgw_cls_bi_entry removed;
    removed.type = BIIndexType::ReshardDeleted;
    removed.idx = imported.idx;
    ::rgw_cls_bi_put_entries_op replay;
    replay.check_existing = true;
    replay.multipart_replay = true;
    replay.entries = {imported, removed};
    REQUIRE(0 == invoke(put_entries_method, replay));
    CHECK(context.values.empty());
    replay.entries = {removed, imported};
    REQUIRE(0 == invoke(put_entries_method, replay));
    CHECK(2 == context.values.size());
    CHECK(context.values.at(imported.idx).contents_equal(imported.data));
    CHECK(context.values.contains(prepared_order_key()));
}

TEST_CASE_METHOD(IndexData, "Multipart derived entries cannot be imported as authority",
                 "[cls][multipart][index][import]") {
    ::rgw_cls_bi_entry candidate;
    candidate.type = BIIndexType::MultipartOrder;
    candidate.idx = prepared_order_key();
    CHECK(-EINVAL == invoke(put_method, single_import(candidate)));
    candidate.type = BIIndexType::Plain;
    CHECK(-EINVAL == invoke(put_method, single_import(candidate)));
    CHECK(context.values.empty());

    candidate.idx = "ordinary";
    context.effects.clear();
    REQUIRE(0 == invoke(put_method, single_import(candidate)));
    CHECK(context.effects.empty());
    CHECK(1 == context.values.size());
    context.write_status = -ENOSPC;
    CHECK(-ENOSPC == invoke(put_method, single_import(candidate)));
}

TEST_CASE_METHOD(IndexData, "Multipart replay counts a repeated committed identity once",
                 "[cls][multipart][index][import][stats]") {
    auto imported = imported_multipart();
    ::rgw_bucket_dir_entry row;
    auto position = imported.data.cbegin();
    ::decode(row, position);
    row.exists = true;
    row.meta.category = RGWObjCategory::MultiMeta;
    row.meta.size = 3;
    row.meta.accounted_size = 5;
    imported.data.clear();
    ::encode(row, imported.data);
    auto replacement = imported;
    row.meta.size = 7;
    row.meta.accounted_size = 9;
    replacement.data.clear();
    ::encode(row, replacement.data);
    ::rgw_cls_bi_put_entries_op replay;
    replay.check_existing = true;
    replay.multipart_replay = true;
    replay.entries = {imported, replacement};
    REQUIRE(0 == invoke(put_entries_method, replay));
    ::rgw_bucket_dir_header header;
    position = context.header.cbegin();
    ::decode(header, position);
    CHECK(1 == header.stats[RGWObjCategory::MultiMeta].num_entries);
    CHECK(9 == header.stats[RGWObjCategory::MultiMeta].total_size);
    CHECK(7 == header.stats[RGWObjCategory::MultiMeta].actual_size);
    CHECK(2 == context.values.size());
    ::rgw_cls_bi_entry removed;
    removed.type = BIIndexType::ReshardDeleted;
    removed.idx = imported.idx;
    replay.entries = {removed};
    REQUIRE(0 == invoke(put_entries_method, replay));
    position = context.header.cbegin();
    ::decode(header, position);
    CHECK(0 == header.stats[RGWObjCategory::MultiMeta].num_entries);
    CHECK(0 == header.stats[RGWObjCategory::MultiMeta].total_size);
    CHECK(context.values.empty());
}

TEST_CASE_METHOD(IndexData, "Replay retains nonadjacent final mutations without duplicating statistics",
                 "[cls][multipart][index][import][stats]") {
    const auto upload = [](const std::string& name, const std::uint64_t size) {
        auto imported = imported_multipart();
        ::rgw_bucket_dir_entry entry;
        auto position = imported.data.cbegin();
        decode(entry, position);
        imported.idx = "_multipart_" + name + ".2~upload.meta";
        entry.key.name = imported.idx;
        entry.exists = true;
        entry.pending_map.clear();
        entry.meta.category = RGWObjCategory::MultiMeta;
        entry.meta.size = size;
        imported.data.clear();
        encode(entry, imported.data);
        imported.data.append("opaque", 6);
        return imported;
    };
    const auto first = upload("a", 3);
    const auto second = upload("b", 5);
    auto ordinary = first;
    ordinary.idx = "ordinary";
    ordinary.data = directory("ordinary");
    ::rgw_cls_bi_put_entries_op replay;
    replay.check_existing = true;
    replay.multipart_replay = true;
    replay.entries = {first, second, ordinary};
    REQUIRE(0 == invoke(put_entries_method, replay));

    auto superseded = first;
    superseded.data.clear(); // An earlier discarded mutation need not be decoded.
    const auto replacement = upload("a", 7);
    ::rgw_cls_bi_entry removed;
    removed.type = BIIndexType::ReshardDeleted;
    removed.idx = second.idx;
    auto ordinary_replacement = ordinary;
    ordinary_replacement.data.append("last", 4);
    replay.entries = {second, superseded, ordinary, replacement, removed, ordinary_replacement};
    REQUIRE(0 == invoke(put_entries_method, replay));
    REQUIRE(3 == context.values.size());
    CHECK(context.values.at(first.idx).contents_equal(replacement.data));
    CHECK(context.values.at(ordinary.idx).contents_equal(ordinary_replacement.data));
    CHECK_FALSE(context.values.contains(second.idx));
    ::rgw_bucket_dir_header header;
    auto position = context.header.cbegin();
    decode(header, position);
    CHECK(1 == header.stats[RGWObjCategory::MultiMeta].num_entries);
    CHECK(7 == header.stats[RGWObjCategory::MultiMeta].actual_size);
    CHECK(1 == header.stats[RGWObjCategory::Main].num_entries);
    CHECK(17 == header.stats[RGWObjCategory::Main].actual_size);
}

TEST_CASE_METHOD(IndexData, "Multipart cleanup cannot discard an unresolved creation",
                 "[cls][multipart][index][failure]") {
    const auto pending = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, pending));
    auto other = pending;
    other.key.name = "_multipart_other.2~upload.meta";
    other.tag = "other-attempt";
    REQUIRE(0 == invoke(prepare_method, other));
    auto completion = multipart_complete(other);
    completion.remove_objs.push_back(pending.key);
    CHECK(-EBUSY == invoke(complete_method, completion));
    CHECK_FALSE(stored_entry(other.key.name).exists);
    CHECK(1 == stored_entry(pending.key.name).pending_map.size());
    CHECK(context.values.contains(prepared_order_key()));
}

TEST_CASE("Multipart replay requires a decoder that understands its retirement claim",
          "[cls][multipart][index][wire]") {
    ::rgw_cls_bi_put_entries_op replay;
    replay.check_existing = true;
    replay.multipart_replay = true;
    bytes encoded;
    ::encode(replay, encoded);
    const auto older_decoder = [](const bytes& input) {
        auto position = input.cbegin();
        DECODE_START(1, position);
        DECODE_FINISH(position);
    };
    CHECK_THROWS_AS(older_decoder(encoded), ::ceph::buffer::malformed_input);
    ::rgw_cls_bi_put_entries_op decoded;
    auto position = encoded.cbegin();
    ::decode(decoded, position);
    CHECK(decoded.multipart_replay);
    replay.multipart_replay = false;
    encoded.clear();
    ::encode(replay, encoded);
    position = encoded.cbegin();
    ::decode(decoded, position);
    CHECK_FALSE(decoded.multipart_replay);
    CHECK_NOTHROW(older_decoder(encoded));
}

class MultipartCandidates : public IndexData {
protected:
    using request_type = ::cls::rgw::multipart_candidates_request;
    using reply_type = ::cls::rgw::multipart_candidates_reply;
    std::vector<std::string> order;
    std::vector<std::string> identities;

    MultipartCandidates() {
        context.information.user_version = 41;
        const std::vector<::rgw::multipart::upload_order_position> positions {
            {.key = "a", .initiated_ns = 9, .upload_id = "z"},
            {.key = "a", .initiated_ns = 10, .upload_id = "a"},
            {.key = "a", .initiated_ns = 10, .upload_id = "b"},
            {.key = "a/é", .initiated_ns = 0, .upload_id = "2~first"},
            {.key = "b", .initiated_ns = UINT64_MAX, .upload_id = "last"}
        };
        for (const auto& position : positions) {
            auto prepared = multipart_prepare();
            prepared.key.name = "_multipart_" + position.key + "." + position.upload_id + ".meta";
            prepared.tag = position.upload_id;
            prepared.multipart->creation.initiated = ::ceph::real_time {
                ::ceph::real_clock::duration {position.initiated_ns}};
            prepared.multipart->creation.observed = prepared.multipart->creation.initiated;
            REQUIRE(0 == invoke(prepare_method, prepared));
            if (!order.empty()) {
                REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
            }
            const auto key = ::rgw::multipart::encode_upload_order(
                position.key, position.initiated_ns, position.upload_id);
            REQUIRE(key.has_value());
            order.push_back(*key);
            identities.push_back(prepared.key.name);
        }
        // Native imports may preserve an opaque extension after the framed row.
        context.values.at(identities.back()).append("opaque", 6);
        context.effects.clear();
    }

    auto page(const request_type& request) -> reply_type {
        const auto rows_before = context.values;
        const auto header_before = context.header;
        const auto writes_before = context.row_writes;
        bytes output;
        REQUIRE(0 == invoke(multipart_candidates_method, request, output));
        CHECK(request.byte_limit >= output.length());
        CHECK(rows_before == context.values);
        CHECK(header_before == context.header);
        CHECK(writes_before == context.row_writes);
        reply_type reply;
        auto input = output.cbegin();
        decode(reply, input);
        CHECK(input.end());
        CHECK(41 == reply.epoch);
        return reply;
    }
};

TEST_CASE_METHOD(MultipartCandidates, "Ordered multipart pages preserve primary facts and pending state",
                 "[cls][multipart][candidates]") {
    request_type request;
    request.maximum = 2;
    const auto first = page(request);
    REQUIRE(2 == first.candidates.size());
    CHECK(identities[0] == first.candidates[0].key.name);
    CHECK(identities[1] == first.candidates[1].key.name);
    CHECK_FALSE(first.candidates[0].exists);
    CHECK(1 == first.candidates[0].pending_map.size());
    CHECK(first.candidates[1].exists);
    CHECK(first.candidates[1].pending_map.empty());
    CHECK("RGW12345678901234567" == first.candidates[1].meta.owner);
    REQUIRE(first.candidates[1].multipart.has_value());
    REQUIRE(first.candidates[1].multipart->creation.actor.has_value());
    CHECK("actual actor" == first.candidates[1].multipart->creation.actor->id);
    CHECK("COLD" == first.candidates[1].multipart->storage_class);
    CHECK(first.truncated);
    CHECK(order[1] == first.next);

    request.after = first.next;
    request.expected_epoch = first.epoch;
    request.maximum = 3;
    const auto second = page(request);
    REQUIRE(3 == second.candidates.size());
    CHECK(identities[2] == second.candidates[0].key.name);
    CHECK(identities[3] == second.candidates[1].key.name);
    CHECK(identities[4] == second.candidates[2].key.name);
    REQUIRE(second.candidates[2].multipart.has_value());
    CHECK(UINT64_MAX == second.candidates[2].multipart->creation.initiated.time_since_epoch().count());
    CHECK_FALSE(second.truncated);
    CHECK(second.next.empty());
    CHECK(2 == context.effects.size());
}

TEST_CASE_METHOD(MultipartCandidates, "Native multipart continuation can rebind after its candidate is retired",
                 "[cls][multipart][candidates][retire]") {
    request_type request;
    request.maximum = 2;
    const auto first = page(request);
    ::rgw_cls_obj_prepare_op retirement;
    retirement.op = CLS_RGW_OP_DEL;
    retirement.key.name = identities[1];
    retirement.tag = "retire-previous-page";
    REQUIRE(0 == invoke(prepare_method, retirement));
    auto completion = multipart_complete(retirement);
    completion.op = CLS_RGW_OP_DEL;
    completion.ver.epoch = 2;
    REQUIRE(0 == invoke(complete_method, completion));
    CHECK_FALSE(context.values.contains(first.next));
    context.information.user_version = 42;
    request.after = first.next;
    request.expected_epoch = first.epoch;
    bytes output;
    output.append("retained", 8);
    CHECK(-ESTALE == invoke(multipart_candidates_method, request, output));
    CHECK("retained" == output.to_str());

    request.expected_epoch = 0;
    request.maximum = 3;
    output.clear();
    REQUIRE(0 == invoke(multipart_candidates_method, request, output));
    reply_type reply;
    auto input = output.cbegin();
    decode(reply, input);
    CHECK(input.end());
    CHECK(42 == reply.epoch);
    REQUIRE(3 == reply.candidates.size());
    CHECK(identities[2] == reply.candidates.front().key.name);
    CHECK(identities[4] == reply.candidates.back().key.name);
    CHECK_FALSE(reply.truncated);
}

TEST_CASE_METHOD(MultipartCandidates, "Native candidate selection seeks logical key and prefix bounds",
                 "[cls][multipart][candidates][bounds]") {
    struct selection final {
        std::string prefix;
        std::string key_marker;
        std::string after;
        bool inclusive;
        std::vector<std::size_t> rows;
    };
    for (const auto& wanted : std::vector<selection> {
        {"a", {}, {}, false, {0, 1, 2, 3}},
        {"a", "a", {}, false, {3}},
        {"a", "a", {}, true, {0, 1, 2, 3}},
        {"b", "a", {}, false, {4}},
        {"a", "b", {}, false, {}},
        {"a", {}, order[1], false, {2, 3}},
        {"a", {}, order[1], true, {1, 2, 3}},
        {"b", {}, order[1], true, {4}},
        {"a", {}, order.back(), true, {}},
        {"a/é", {}, {}, false, {3}},
        {"a/ñ", {}, {}, false, {}}
    }) {
        request_type request;
        request.prefix = wanted.prefix;
        request.key_marker = wanted.key_marker;
        request.after = wanted.after;
        request.inclusive = wanted.inclusive;
        const auto reply = page(request);
        REQUIRE(wanted.rows.size() == reply.candidates.size());
        for (std::size_t row = 0; wanted.rows.size() > row; ++row) {
            CHECK(identities[wanted.rows[row]] == reply.candidates[row].key.name);
        }
        CHECK_FALSE(reply.truncated);
        CHECK(reply.next.empty());
    }
}

TEST_CASE_METHOD(MultipartCandidates, "Key-only seeks retain keys extended by escaped NULs",
                 "[cls][multipart][candidates][bounds]") {
    for (const auto& key : {std::string {"a\0", 2}, std::string {"a\0\xFF", 3}}) {
        auto prepared = multipart_prepare();
        prepared.key.name = "_multipart_" + key + ".id.meta";
        prepared.multipart->creation.initiated = ::ceph::real_time {
            ::ceph::real_clock::duration {UINT64_MAX}};
        prepared.multipart->creation.observed = prepared.multipart->creation.initiated;
        REQUIRE(0 == invoke(prepare_method, prepared));
        REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    }
    context.effects.clear();
    request_type request;
    request.prefix = "a";
    request.key_marker = "a";
    const auto reply = page(request);
    REQUIRE(3 == reply.candidates.size());
    CHECK(std::string {"_multipart_a\0.id.meta", 21} == reply.candidates[0].key.name);
    CHECK(std::string {"_multipart_a\0\xFF.id.meta", 22} == reply.candidates[1].key.name);
    CHECK(identities[3] == reply.candidates[2].key.name);
    REQUIRE(1 == context.effects.size());
    CHECK_FALSE(context.effects.front().exact);
    CHECK(order[2] < context.effects.front().after);
}

TEST_CASE_METHOD(MultipartCandidates, "Inclusive tuple starts stay bounded and survive a deleted tuple",
                 "[cls][multipart][candidates][bounds]") {
    request_type request;
    request.prefix = "a";
    request.after = order[1];
    request.inclusive = true;
    request.maximum = 1;
    auto reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK(identities[1] == reply.candidates.front().key.name);
    CHECK(reply.truncated);
    CHECK(order[1] == reply.next);
    request.inclusive = false;
    request.after = reply.next;
    reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK(identities[2] == reply.candidates.front().key.name);
    CHECK(reply.truncated);
    CHECK(order[2] == reply.next);

    request.after = order[1];
    request.inclusive = true;
    context.values.erase(order[1]);
    reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK(identities[2] == reply.candidates.front().key.name);
    CHECK(reply.truncated);
    CHECK(order[2] == reply.next);

    request.prefix.clear();
    request.after = order.back();
    reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK(identities.back() == reply.candidates.front().key.name);
    CHECK_FALSE(reply.truncated);
    CHECK(reply.next.empty());
}

TEST_CASE_METHOD(MultipartCandidates, "Grouped-prefix seeks bypass all members in one native range read",
                 "[cls][multipart][candidates][bounds]") {
    std::string group;
    SECTION("Delimiter prefix") { group = "a/"; }
    SECTION("Escaped NUL prefix") { group = std::string {"a\0", 2}; }
    for (unsigned i = 0; 32 > i; ++i) {
        const auto key = group + std::to_string(i);
        auto prepared = multipart_prepare();
        prepared.key.name = "_multipart_" + key + ".id.meta";
        REQUIRE(0 == invoke(prepare_method, prepared));
        REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    }
    context.effects.clear();
    request_type request;
    request.key_marker = group;
    request.skip_key_prefix = true;
    request.maximum = 1;
    const auto reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK((std::string {"a/"} == group ? identities.back() : identities[3]) ==
          reply.candidates.front().key.name);
    REQUIRE(1 == context.effects.size());
    CHECK_FALSE(context.effects.front().exact);
    CHECK(2 == context.effects.front().maximum);
    for (unsigned i = 0; 32 > i; ++i) {
        const auto skipped = ::rgw::multipart::encode_upload_order(
            group + std::to_string(i), UINT64_MAX, "last");
        REQUIRE(skipped.has_value());
        CHECK(*skipped < context.effects.front().after);
    }
    request.prefix = group;
    const auto empty = page(request);
    CHECK(empty.candidates.empty());
    CHECK_FALSE(empty.truncated);
    CHECK(empty.next.empty());
}

TEST_CASE("Bounded candidate wire requires a decoder that honors the bounds",
          "[cls][multipart][candidates][wire]") {
    using request_type = ::cls::rgw::multipart_candidates_request;
    request_type request;
    request.after = "native tuple";
    bytes original;
    {
        ENCODE_START(1, 1, original);
        encode(request.after, original);
        encode(request.expected_epoch, original);
        encode(request.maximum, original);
        encode(request.byte_limit, original);
        ENCODE_FINISH(original);
    }
    bytes current;
    encode(request, current);
    CHECK(original == current);
    const auto older_decoder = [](const bytes& input) {
        auto position = input.cbegin();
        DECODE_START(1, position);
        DECODE_FINISH(position);
    };
    CHECK_NOTHROW(older_decoder(current));
    SECTION("Logical prefix") { request.prefix = "a"; }
    SECTION("Logical key") { request.key_marker = "a"; request.after.clear(); }
    SECTION("Included native tuple") { request.inclusive = true; }
    current.clear();
    encode(request, current);
    CHECK_THROWS_AS(older_decoder(current), ::ceph::buffer::malformed_input);
    request_type decoded;
    auto input = current.cbegin();
    decode(decoded, input);
    CHECK(input.end());
    CHECK(request.after == decoded.after);
    CHECK(request.prefix == decoded.prefix);
    CHECK(request.key_marker == decoded.key_marker);
    CHECK(request.inclusive == decoded.inclusive);
    input = original.cbegin();
    decode(decoded, input);
    CHECK(input.end());
    CHECK(decoded.prefix.empty());
    CHECK(decoded.key_marker.empty());
    CHECK_FALSE(decoded.inclusive);
}

TEST_CASE("Grouped-prefix wire requires support while preserving earlier request encodings",
          "[cls][multipart][candidates][wire]") {
    ::cls::rgw::multipart_candidates_request request;
    request.key_marker = "a/";
    bytes version_two;
    {
        ENCODE_START(2, 2, version_two);
        encode(request.after, version_two);
        encode(request.expected_epoch, version_two);
        encode(request.maximum, version_two);
        encode(request.byte_limit, version_two);
        encode(request.prefix, version_two);
        encode(request.key_marker, version_two);
        encode(request.inclusive, version_two);
        ENCODE_FINISH(version_two);
    }
    bytes current;
    encode(request, current);
    CHECK(version_two == current);
    const auto earlier_decoder = [](const bytes& input) {
        auto position = input.cbegin();
        DECODE_START(2, position);
        DECODE_FINISH(position);
    };
    CHECK_NOTHROW(earlier_decoder(current));
    request.skip_key_prefix = true;
    current.clear();
    encode(request, current);
    CHECK_THROWS_AS(earlier_decoder(current), ::ceph::buffer::malformed_input);
    decltype(request) decoded;
    auto input = current.cbegin();
    decode(decoded, input);
    CHECK(input.end());
    CHECK(request.key_marker == decoded.key_marker);
    CHECK(decoded.skip_key_prefix);
    bytes version_one;
    encode(decltype(request) {}, version_one);
    for (const auto& earlier : {version_one, version_two}) {
        decoded.skip_key_prefix = true;
        input = earlier.cbegin();
        decode(decoded, input);
        CHECK(input.end());
        CHECK_FALSE(decoded.skip_key_prefix);
    }
}

TEST_CASE_METHOD(MultipartCandidates, "Multipart candidate byte budgets retain an advancing continuation",
                 "[cls][multipart][candidates][budget]") {
    request_type request;
    bytes envelope, row;
    encode(reply_type {}, envelope);
    encode(stored_entry(identities.front()), row);
    request.byte_limit = envelope.length() + row.length() + order.front().size();
    const auto reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK(reply.truncated);
    CHECK(order.front() == reply.next);
    --request.byte_limit;
    bytes output;
    CHECK(-E2BIG == invoke(multipart_candidates_method, request, output));
    CHECK(0 == output.length());

    request = {};
    context.byte_limit = 1;
    const auto native_short_page = page(request);
    REQUIRE(1 == native_short_page.candidates.size());
    CHECK(native_short_page.truncated);
    CHECK(order.front() == native_short_page.next);
    context.byte_limit = 0;
    CHECK(-EIO == invoke(multipart_candidates_method, request));
}

TEST_CASE_METHOD(MultipartCandidates, "Candidate byte accounting includes expansion of older nested metadata",
                 "[cls][multipart][candidates][budget]") {
    const auto entry = stored_entry(identities.front());
    bytes older;
    {
        ENCODE_START(9, 3, older);
        encode(entry.key.name, older);
        encode(entry.ver.epoch, older);
        encode(entry.exists, older);
        {
            ENCODE_START(3, 3, older);
            encode(entry.meta.category, older);
            encode(entry.meta.size, older);
            encode(entry.meta.mtime, older);
            encode(entry.meta.etag, older);
            encode(entry.meta.owner, older);
            encode(entry.meta.owner_display_name, older);
            encode(entry.meta.content_type, older);
            ENCODE_FINISH(older);
        }
        encode(entry.pending_map, older);
        encode(entry.locator, older);
        encode(entry.ver, older);
        ::encode_packed_val(entry.index_ver, older);
        encode(entry.tag, older);
        encode(entry.key.instance, older);
        encode(entry.flags, older);
        encode(entry.versioned_epoch, older);
        encode(entry.multipart, older);
        ENCODE_FINISH(older);
    }
    context.values[identities.front()] = older;
    bytes current;
    encode(stored_entry(identities.front()), current);
    REQUIRE(older.length() < current.length());

    bytes envelope;
    encode(reply_type {}, envelope);
    request_type request;
    request.maximum = 1;
    request.byte_limit = envelope.length() + older.length() + order.front().size();
    bytes output;
    CHECK(-E2BIG == invoke(multipart_candidates_method, request, output));
    CHECK(0 == output.length());
    request.byte_limit += current.length() - older.length();
    const auto reply = page(request);
    REQUIRE(1 == reply.candidates.size());
    CHECK(reply.truncated);
    CHECK(order.front() == reply.next);
    CHECK(identities.front() == reply.candidates.front().key.name);
}

TEST_CASE_METHOD(MultipartCandidates, "Multipart candidate admission rejects changed or invalid cursors",
                 "[cls][multipart][candidates][fence]") {
    request_type request;
    int expected = -EINVAL;
    SECTION("Foreign namespace") { request.after = "ordinary"; }
    SECTION("Incomplete native tuple") { request.after = order.front().substr(0, 8); }
    SECTION("Empty logical key") {
        request.after = *::rgw::multipart::encode_upload_order({}, 0, "id");
    }
    SECTION("Empty upload ID") {
        request.after = *::rgw::multipart::encode_upload_order("key", 0, {});
    }
    SECTION("Conflicting bounds") { request.after = order.front(); request.key_marker = "a"; }
    SECTION("Inclusion without a bound") { request.inclusive = true; }
    SECTION("Group seek without a group") { request.skip_key_prefix = true; }
    SECTION("Group seek with inclusion") {
        request.key_marker = "a/";
        request.inclusive = true;
        request.skip_key_prefix = true;
    }
    SECTION("Group seek with a tuple") {
        request.after = order.front();
        request.skip_key_prefix = true;
    }
    SECTION("Zero records") { request.maximum = 0; }
    SECTION("Too many records") { request.maximum = 1 + request.maximum_records; }
    SECTION("Zero byte budget") { request.byte_limit = 0; }
    SECTION("Too large byte budget") { request.byte_limit = 1 + request.maximum_bytes; }
    SECTION("Changed object epoch") { request.expected_epoch = 42; expected = -ESTALE; }
    SECTION("Missing actual object epoch") { context.information.user_version = 0; expected = -EIO; }
    SECTION("Header read failure") { context.header_read_status = -EAGAIN; expected = -EAGAIN; }
    SECTION("Native candidate read failure") { context.fail_call = 1; expected = -EAGAIN; }
    SECTION("Included tuple read failure") {
        request.after = order.front();
        request.inclusive = true;
        context.fail_call = 2;
        expected = -EAGAIN;
    }
    SECTION("Native primary batch failure") { context.by_keys_status = -EAGAIN; expected = -EAGAIN; }
    SECTION("Reshard write barrier") {
        ::rgw_bucket_dir_header header;
        header.new_instance.reshard_status = ::cls_rgw_reshard_status::IN_PROGRESS;
        context.header.clear();
        encode(header, context.header);
        expected = -CLS_RGW_ERR_BUSY_RESHARDING;
    }
    bytes output;
    CHECK(expected == invoke(multipart_candidates_method, request, output));
    CHECK(0 == output.length());
}

TEST_CASE_METHOD(MultipartCandidates, "Multipart candidate corruption cannot be mistaken for a complete page",
                 "[cls][multipart][candidates][corrupt]") {
    SECTION("Missing primary") { context.values.erase(identities.front()); }
    SECTION("Malformed primary") { context.values[identities.front()] = {}; }
    SECTION("Missing descriptor") {
        auto entry = stored_entry(identities.front());
        entry.multipart.reset();
        context.values[identities.front()] = {};
        encode(entry, context.values[identities.front()]);
    }
    SECTION("Mismatched immutable time") {
        auto entry = stored_entry(identities.front());
        entry.multipart->creation.initiated += ::ceph::real_clock::duration {1};
        context.values[identities.front()] = {};
        encode(entry, context.values[identities.front()]);
    }
    SECTION("Mismatched primary identity") {
        auto entry = stored_entry(identities.front());
        entry.key.name = identities.back();
        context.values[identities.front()] = {};
        encode(entry, context.values[identities.front()]);
    }
    SECTION("Malformed candidate value") { context.values[order.front()] = {}; }
    SECTION("Trailing candidate value") { context.values.at(order.front()).append("x", 1); }
    SECTION("Duplicate primary alias") {
        context.values[order[1]] = context.values.at(order.front());
    }
    bytes output;
    CHECK(-EIO == invoke(multipart_candidates_method, request_type {}, output));
    CHECK(0 == output.length());
}

TEST_CASE_METHOD(IndexData, "Empty multipart candidate pages retain native epoch and no physical continuation",
                 "[cls][multipart][candidates][empty]") {
    context.information.user_version = 73;
    ::cls::rgw::multipart_candidates_request request;
    bytes output;
    REQUIRE(0 == invoke(multipart_candidates_method, request, output));
    ::cls::rgw::multipart_candidates_reply reply;
    auto input = output.cbegin();
    decode(reply, input);
    CHECK(input.end());
    CHECK(73 == reply.epoch);
    CHECK(reply.candidates.empty());
    CHECK_FALSE(reply.truncated);
    CHECK(reply.next.empty());

    bytes encoded;
    encode(request, encoded);
    encoded.append("x", 1);
    output.clear();
    CHECK(-EINVAL == multipart_candidates_method(&context, &encoded, &output));
    CHECK(0 == output.length());
}

TEST_CASE_METHOD(IndexData, "Exclusive CREATE intents preserve their source role across retries",
                 "[cls][multipart][creation-role]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_CREATE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto stored = stored_entry(prepared.key.name);
    REQUIRE(1 == stored.pending_map.size());
    CHECK(CLS_RGW_OP_CREATE == stored.pending_map.begin()->second.op);
    const auto before = context.values;
    auto competing = prepared;
    competing.tag = "other-create";
    CHECK(-EEXIST == invoke(prepare_method, competing));
    competing = prepared;
    competing.multipart->creation.initiated = {};
    CHECK(-EEXIST == invoke(prepare_method, competing));
    for (const auto operation : {CLS_RGW_OP_ADD, CLS_RGW_OP_DEL}) {
        competing = prepared;
        competing.op = operation;
        competing.tag = "other-mutation";
        competing.multipart.reset();
        CHECK(-EBUSY == invoke(prepare_method, competing));
    }
    auto completion = multipart_complete(prepared);
    CHECK(-EINVAL == invoke(complete_method, completion));
    completion.op = CLS_RGW_OP_CANCEL;
    CHECK(-EINVAL == invoke(complete_method, completion));
    completion.op = CLS_RGW_OP_DEL;
    completion.op_tag.clear();
    CHECK(-EBUSY == invoke(complete_method, completion));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Exclusive CREATE cannot adopt an older persisted intent",
                 "[cls][multipart][creation-role]") {
    auto prepared = multipart_prepare();
    SECTION("Older ADD") {}
    SECTION("Older DEL") { prepared.op = CLS_RGW_OP_DEL; prepared.multipart.reset(); }
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values;
    auto current = multipart_prepare();
    current.op = CLS_RGW_OP_CREATE;
    CHECK(-EINVAL == invoke(prepare_method, current));
    current.tag = "new-tag";
    CHECK(-EEXIST == invoke(prepare_method, current));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Exclusive CREATE completion and cancellation require the stored role",
                 "[cls][multipart][creation-role]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_CREATE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto completion = multipart_complete(prepared);
    SECTION("Source commit publishes and retries idempotently") {
        REQUIRE(0 == invoke(complete_create_method, completion));
        CHECK(stored_entry(prepared.key.name).exists);
        CHECK(stored_entry(prepared.key.name).pending_map.empty());
        CHECK(0 == invoke(complete_create_method, completion));
    }
    SECTION("Known source noncommit cancels without late publication") {
        completion.op = CLS_RGW_OP_CANCEL;
        REQUIRE(0 == invoke(complete_create_method, completion));
        CHECK_FALSE(context.values.contains(prepared.key.name));
        CHECK(0 == invoke(complete_create_method, completion));
        completion.op = CLS_RGW_OP_ADD;
        CHECK(-EINVAL == invoke(complete_create_method, completion));
    }
}

TEST_CASE_METHOD(IndexData, "Verified source tags retain CREATE until its source is acknowledged",
                 "[cls][multipart][creation-role][observer]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_CREATE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto observer = prepared;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completion = multipart_complete(observer);
    completion.multipart = prepared.multipart;
    completion.creation_tag = prepared.tag;
    bool acknowledge_source = false;
    bool published = true;
    SECTION("The exclusive source submission is observed") {}
    SECTION("The source caller later acknowledges its terminal outcome") {
        acknowledge_source = true;
    }
    SECTION("A missing source tag proves no CREATE outcome") {
        completion.creation_tag.clear();
    }
    SECTION("An unrelated body tag proves no CREATE outcome") {
        completion.creation_tag = "different-tag";
    }
    SECTION("An older publication cannot resolve the intent") {
        auto entry = stored_entry(prepared.key.name);
        entry.ver = completion.ver;
        ++entry.ver.epoch;
        entry.exists = true;
        context.values[prepared.key.name] = {};
        encode(entry, context.values[prepared.key.name]);
        published = false;
    }
    SECTION("An ambiguous imported tag retains every role") {
        auto entry = stored_entry(prepared.key.name);
        entry.pending_map.emplace(prepared.tag, rgw_bucket_pending_info {});
        context.values[prepared.key.name] = {};
        encode(entry, context.values[prepared.key.name]);
    }
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    const auto reply = publication_reply(output);
    CHECK(published == reply.published);
    CHECK(reply.pending);
    const auto stored = stored_entry(prepared.key.name);
    CHECK(1 == std::count_if(stored.pending_map.begin(), stored.pending_map.end(),
        [](const auto& pending) { return CLS_RGW_OP_CREATE == pending.second.op; }));
    auto retirement = prepared;
    retirement.op = CLS_RGW_OP_DEL;
    retirement.tag = "retirement";
    retirement.multipart.reset();
    CHECK(-EBUSY == invoke(prepare_method, retirement));
    if (published && completion.creation_tag == prepared.tag) {
        CHECK(prepared.tag == stored.tag);
    }
    if (acknowledge_source) {
        CHECK(0 == invoke(complete_create_method, multipart_complete(prepared)));
        CHECK(stored_entry(prepared.key.name).pending_map.empty());
    }
}

TEST_CASE_METHOD(IndexData, "A matching source tag never relabels an older ADD or DEL",
                 "[cls][multipart][creation-role][observer]") {
    auto prepared = multipart_prepare();
    SECTION("Older ADD") {}
    SECTION("Older DEL") { prepared.op = CLS_RGW_OP_DEL; prepared.multipart.reset(); }
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto observer = prepared;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completion = multipart_complete(observer);
    completion.multipart = multipart_prepare().multipart;
    completion.creation_tag = prepared.tag;
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    CHECK(publication_reply(output).pending);
    const auto stored = stored_entry(prepared.key.name);
    REQUIRE(1 == stored.pending_map.count(prepared.tag));
    CHECK(prepared.op == stored.pending_map.find(prepared.tag)->second.op);
    auto cancel = multipart_complete(prepared);
    cancel.op = CLS_RGW_OP_CANCEL;
    CHECK(-EINVAL == invoke(complete_create_method, cancel));
}

TEST_CASE("CREATE and source-correlation requests fence older native decoders",
          "[cls][multipart][creation-role][wire]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_CREATE;
    bytes encoded;
    encode(prepared, encoded);
    auto prior_prepare = [&] {
        auto input = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(10, 3, 3, input);
        DECODE_FINISH(input);
    };
    CHECK_THROWS_AS(prior_prepare(), ceph::buffer::error);
    rgw_cls_obj_prepare_op decoded;
    auto input = encoded.cbegin();
    decode(decoded, input);
    CHECK(CLS_RGW_OP_CREATE == decoded.op);
    CHECK((decoded.multipart == prepared.multipart));
    auto complete = multipart_complete(prepared);
    complete.multipart = prepared.multipart;
    complete.creation_tag = prepared.tag;
    encoded.clear();
    encode(complete, encoded);
    auto prior_complete = [&] {
        auto cursor = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(11, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(prior_complete(), ceph::buffer::error);
    rgw_cls_obj_complete_op roundtrip;
    input = encoded.cbegin();
    decode(roundtrip, input);
    CHECK(prepared.tag == roundtrip.creation_tag);
    complete.creation_tag.clear();
    encoded.clear();
    encode(complete, encoded);
    input = encoded.cbegin();
    decode(roundtrip, input);
    CHECK(roundtrip.creation_tag.empty());
}

TEST_CASE("Native creation issuers use the role-bound method and ordinary business opcodes",
          "[cls][multipart][creation-role][client]") {
    const auto prepared = multipart_prepare();
    const auto completion = multipart_complete(prepared);
    for (const auto role : {CLS_RGW_OP_CREATE, CLS_RGW_OP_CANCEL_CREATE}) {
        CLSRGWCompleteModifyOpBase issuer {false, prepared.key, prepared.tag, nullptr, 0, role};
        librados::ObjectWriteOperation operation;
        issuer.complete_op(operation, completion.ver, completion.meta, nullptr, {});
        CHECK("bucket_complete_multipart_create" == staged.method);
        rgw_cls_obj_complete_op request;
        auto input = staged.input.cbegin();
        decode(request, input);
        CHECK((CLS_RGW_OP_CREATE == role ? CLS_RGW_OP_ADD : CLS_RGW_OP_CANCEL) == request.op);
        CHECK(prepared.tag == request.op_tag);
    }
    staged = {};
}

TEST_CASE("Native verified publications transmit their observed source tag",
          "[cls][multipart][creation-role][client]") {
    const auto prepared = multipart_prepare();
    const auto completion = multipart_complete(prepared);
    CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD> issuer {
        false, prepared.key, "observer", nullptr, 0
    };
    librados::ObjectWriteOperation operation;
    bytes reply;
    issuer.complete_op(operation, completion.ver, completion.meta, nullptr, {}, nullptr,
                       rgw_cls_multipart_publication {*prepared.multipart, reply, prepared.tag});
    rgw_cls_obj_complete_op request;
    auto input = staged.input.cbegin();
    decode(request, input);
    CHECK(prepared.tag == request.creation_tag);
    CHECK((prepared.multipart == request.multipart));
    CHECK(&reply == staged.reply);
    staged = {};
}

TEST_CASE_METHOD(IndexData, "CREATE preparation rejects unsupported source contracts",
                 "[cls][multipart][creation-role][failure]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_CREATE;
    SECTION("Missing facts") { prepared.multipart.reset(); }
    SECTION("Historical observation is not new creation") {
        prepared.multipart->creation.origin = ::rgw::multipart::creation_origin::index_observation;
    }
    SECTION("Ordinary namespace") { prepared.key.name = "ordinary"; }
    SECTION("Versioned metadata") { prepared.key.instance = "version"; }
    SECTION("Missing tag") { prepared.tag.clear(); }
    SECTION("Cancellation is never prepared") { prepared.op = CLS_RGW_OP_CANCEL_CREATE; }
    const auto before = context.values;
    CHECK(-EINVAL == invoke(prepare_method, prepared));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Cancelled or failed observers retain a current CREATE intent",
                 "[cls][multipart][creation-role][failure]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_CREATE;
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto observer = prepared;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completion = multipart_complete(observer);
    completion.multipart = prepared.multipart;
    completion.creation_tag = prepared.tag;
    SECTION("Observer cancellation invalidates its late source observation") {
        auto cancel = multipart_complete(observer);
        cancel.op = CLS_RGW_OP_CANCEL;
        REQUIRE(0 == invoke(cancel_observer_method, cancel));
        CHECK(-EINVAL == invoke(complete_method, completion));
    }
    SECTION("A failed publication cannot consume peers") {
        context.write_status = -ENOSPC;
        bytes output;
        CHECK(-ENOSPC == invoke(complete_method, completion, output));
        CHECK(0 == output.length());
    }
    const auto current = stored_entry(prepared.key.name);
    REQUIRE(1 == current.pending_map.count(prepared.tag));
    CHECK(CLS_RGW_OP_CREATE == current.pending_map.find(prepared.tag)->second.op);
}

TEST_CASE_METHOD(IndexData, "Version-fenced RETIRE preserves its stored source role",
                 "[cls][multipart][retirement-role]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_RETIRE;
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto before = context.values;
    CHECK(0 == invoke(prepare_method, prepared));
    CHECK(1 == stored_entry(prepared.key.name).pending_map.size());
    for (const auto role : {CLS_RGW_OP_ADD, CLS_RGW_OP_DEL, CLS_RGW_OP_OBSERVE}) {
        auto conflicting = prepared;
        conflicting.op = role;
        CHECK(-EINVAL == invoke(prepare_method, conflicting));
    }
    auto competing = prepared;
    competing.tag = "other-retirement";
    CHECK(-EBUSY == invoke(prepare_method, competing));
    auto completed = multipart_complete(prepared);
    completed.op = CLS_RGW_OP_DEL;
    CHECK(-EBUSY == invoke(complete_method, completed));
    completed.op = CLS_RGW_OP_CANCEL;
    CHECK(-EINVAL == invoke(complete_method, completed));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "RETIRE cannot cross an observer or an older source intent",
                 "[cls][multipart][retirement-role]") {
    auto prior = multipart_prepare();
    prior.multipart.reset();
    SECTION("An observation barrier") { prior.op = CLS_RGW_OP_OBSERVE; }
    SECTION("An older ADD") { prior.op = CLS_RGW_OP_ADD; }
    SECTION("An older DEL") { prior.op = CLS_RGW_OP_DEL; }
    REQUIRE(0 == invoke(prepare_method, prior));
    auto retirement = prior;
    retirement.tag = "new-retirement";
    retirement.op = CLS_RGW_OP_RETIRE;
    CHECK(-EBUSY == invoke(prepare_method, retirement));
    CHECK(prior.op == stored_entry(prior.key.name).pending_map.begin()->second.op);
}

TEST_CASE_METHOD(IndexData, "RETIRE terminal completion is role-bound and idempotent",
                 "[cls][multipart][retirement-role]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_RETIRE;
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto completed = multipart_complete(prepared);
    SECTION("An acknowledged source deletion") { completed.op = CLS_RGW_OP_DEL; }
    SECTION("A known source noncommit") { completed.op = CLS_RGW_OP_CANCEL; }
    REQUIRE(0 == invoke(complete_retire_method, completed));
    CHECK_FALSE(context.values.contains(prepared.key.name));
    CHECK(0 == invoke(complete_retire_method, completed));
}

TEST_CASE_METHOD(IndexData, "Only an accepted source-fenced observation resolves RETIRE peers",
                 "[cls][multipart][retirement-role][observer]") {
    auto retirement = multipart_prepare();
    const auto descriptor = retirement.multipart;
    retirement.op = CLS_RGW_OP_RETIRE;
    retirement.source_pool = 1;
    retirement.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, retirement));
    auto observer = retirement;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.source_pool = -1;
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completed = multipart_complete(observer);
    completed.multipart = descriptor;
    completed.source_fenced = true;
    completed.source_namespace = "";
    bool resolved = true;
    bool other_pending = false;
    bool published = true;
    SECTION("The source predicate was advanced after preparing the observer") {}
    SECTION("An older observer does not establish a source fence") {
        completed.source_fenced = false;
        completed.source_namespace.reset();
        resolved = false;
    }
    SECTION("A superseded source observation cannot resolve peers") {
        auto entry = stored_entry(retirement.key.name);
        entry.ver = completed.ver;
        ++entry.ver.epoch;
        entry.exists = true;
        context.values[entry.key.name] = {};
        encode(entry, context.values[entry.key.name]);
        resolved = published = false;
    }
    SECTION("Older ADD, DEL, and CREATE retain their uncertainty") {
        auto entry = stored_entry(retirement.key.name);
        for (const auto role : {CLS_RGW_OP_ADD, CLS_RGW_OP_DEL, CLS_RGW_OP_CREATE}) {
            rgw_bucket_pending_info pending;
            pending.op = role;
            entry.pending_map.emplace(std::to_string(role), pending);
        }
        context.values[entry.key.name] = {};
        encode(entry, context.values[entry.key.name]);
        other_pending = true;
    }
    bytes output;
    REQUIRE(0 == invoke(complete_method, completed, output));
    const auto reply = publication_reply(output);
    CHECK(published == reply.published);
    CHECK((!resolved || other_pending) == reply.pending);
    const auto entry = stored_entry(retirement.key.name);
    CHECK((resolved ? 0 : 1) == entry.pending_map.count(retirement.tag));
    CHECK((other_pending ? 3 : resolved ? 0 : 1) == entry.pending_map.size());
}

TEST_CASE_METHOD(IndexData, "A failed source-fenced publication retains RETIRE",
                 "[cls][multipart][retirement-role][failure]") {
    auto retirement = multipart_prepare();
    const auto descriptor = retirement.multipart;
    retirement.op = CLS_RGW_OP_RETIRE;
    retirement.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, retirement));
    auto observer = retirement;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completed = multipart_complete(observer);
    completed.multipart = descriptor;
    completed.source_fenced = true;
    context.write_status = -ENOSPC;
    bytes output;
    CHECK(-ENOSPC == invoke(complete_method, completed, output));
    CHECK(0 == output.length());
    CHECK(1 == stored_entry(retirement.key.name).pending_map.count(retirement.tag));
}

TEST_CASE("RETIRE and source-fenced publication reject older wire decoders",
          "[cls][multipart][retirement-role][wire]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_RETIRE;
    prepared.multipart.reset();
    bytes encoded;
    encode(prepared, encoded);
    const auto prior_prepare = [&] {
        auto input = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(11, 3, 3, input);
        DECODE_FINISH(input);
    };
    CHECK_THROWS_AS(prior_prepare(), ceph::buffer::error);
    auto completed = multipart_complete(prepared);
    completed.multipart = multipart_prepare().multipart;
    completed.source_fenced = true;
    encoded.clear();
    encode(completed, encoded);
    const auto prior_complete = [&] {
        auto input = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(12, 3, 3, input);
        DECODE_FINISH(input);
    };
    CHECK_THROWS_AS(prior_complete(), ceph::buffer::error);
    rgw_cls_obj_complete_op decoded;
    auto input = encoded.cbegin();
    decode(decoded, input);
    CHECK(decoded.source_fenced);
    completed.source_fenced = false;
    encoded.clear();
    encode(completed, encoded);
    input = encoded.cbegin();
    decode(decoded, input);
    CHECK_FALSE(decoded.source_fenced);
}

TEST_CASE_METHOD(IndexData, "RETIRE completion and cancellation retain only native part cleanup",
                 "[cls][multipart][retirement-role][parts]") {
    auto part = multipart_prepare();
    part.key.name = "_multipart_key.with.dots.2~upload.1";
    part.tag = "part";
    part.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, part));
    auto part_complete = multipart_complete(part);
    part_complete.meta.category = RGWObjCategory::MultiPart;
    REQUIRE(0 == invoke(complete_method, part_complete));
    auto retirement = multipart_prepare();
    retirement.op = CLS_RGW_OP_RETIRE;
    retirement.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, retirement));
    auto completed = multipart_complete(retirement);
    completed.remove_objs.push_back(part.key);
    bool permitted = true;
    SECTION("Acknowledged deletion") { completed.op = CLS_RGW_OP_DEL; }
    SECTION("Known conditional noncommit still removes already-cleaned part indices") {
        completed.op = CLS_RGW_OP_CANCEL;
    }
    SECTION("Ordinary object authority is unchanged") {
        completed.remove_objs.front().name = "ordinary";
        permitted = false;
    }
    SECTION("Other multipart metadata cannot be removed") {
        completed.remove_objs.front().name = "_multipart_other.upload.meta";
        permitted = false;
    }
    if (!permitted) {
        completed.op = CLS_RGW_OP_DEL;
    }
    CHECK((permitted ? 0 : -EINVAL) == invoke(complete_retire_method, completed));
    CHECK(!permitted == context.values.contains(part.key.name));
    CHECK(!permitted == context.values.contains(retirement.key.name));
}

TEST_CASE_METHOD(IndexData, "RETIRE rejects unsupported preparation and publication contracts",
                 "[cls][multipart][retirement-role][failure]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_RETIRE;
    prepared.multipart.reset();
    SECTION("A descriptor cannot relabel a retirement") { prepared.multipart.emplace(); }
    SECTION("An ordinary object has no multipart retirement role") { prepared.key.name = "ordinary"; }
    SECTION("An internal publication role cannot be prepared") {
        prepared.op = CLS_RGW_OP_PUBLISH_FENCED;
    }
    SECTION("An internal cancellation role cannot be prepared") {
        prepared.op = CLS_RGW_OP_CANCEL_RETIRE;
    }
    SECTION("A missing tag cannot be prepared") { prepared.tag.clear(); }
    CHECK(-EINVAL == invoke(prepare_method, prepared));
    CHECK(context.values.empty());
}

TEST_CASE("Native retirement and fenced-publication issuers preserve business opcodes",
          "[cls][multipart][retirement-role][client]") {
    const auto prepared = multipart_prepare();
    const auto completed = multipart_complete(prepared);
    for (const auto role : {CLS_RGW_OP_RETIRE, CLS_RGW_OP_CANCEL_RETIRE,
                            CLS_RGW_OP_PUBLISH_FENCED}) {
        CLSRGWCompleteModifyOpBase issuer {false, prepared.key, prepared.tag, nullptr, 0, role};
        librados::ObjectWriteOperation operation;
        bytes reply;
        issuer.complete_op(operation, completed.ver, completed.meta, nullptr, {}, nullptr,
                           CLS_RGW_OP_PUBLISH_FENCED == role
                             ? std::optional {rgw_cls_multipart_publication {*prepared.multipart, reply}}
                             : std::nullopt);
        rgw_cls_obj_complete_op decoded;
        auto input = staged.input.cbegin();
        decode(decoded, input);
        CHECK(complete_modify_op(role) == decoded.op);
        CHECK((CLS_RGW_OP_PUBLISH_FENCED == role) == decoded.source_fenced);
        CHECK((CLS_RGW_OP_PUBLISH_FENCED == role ? "bucket_complete_op" :
               "bucket_complete_multipart_retire") == staged.method);
    }
    staged = {};
}

class MultipartProjection : public MultipartCandidates {
protected:
    using projection_request = ::cls::rgw::multipart_projection_request;
    using projection_reply = ::cls::rgw::multipart_projection_reply;

    MultipartProjection() {
        auto entry = stored_entry(identities.front());
        entry.exists = true;
        entry.pending_map.clear();
        entry.ver.pool = 9;
        entry.ver.epoch = 17;
        entry.meta.owner = "owner";
        context.values[identities.front()] = {};
        encode(entry, context.values[identities.front()]);
    }

    auto verify(const projection_request& request = {}) -> projection_reply {
        const auto before = context.values;
        const auto header = context.header;
        const auto writes = context.row_writes;
        bytes output;
        REQUIRE(0 == invoke(multipart_projection_method, request, output));
        CHECK(before == context.values);
        CHECK(header == context.header);
        CHECK(writes == context.row_writes);
        projection_reply reply;
        auto input = output.cbegin();
        decode(reply, input);
        CHECK(input.end());
        CHECK(41 == reply.epoch);
        return reply;
    }
};

TEST_CASE_METHOD(MultipartProjection, "Primary multipart verification walks one stable native epoch",
                 "[cls][multipart][projection]") {
    projection_request request {.maximum = 1};
    std::uint32_t verified = 0;
    std::string previous;
    for (unsigned page = 0; page < 10; ++page) {
        const auto reply = verify(request);
        CHECK(1 == reply.visited);
        verified += reply.verified;
        if (!reply.truncated) {
            CHECK(reply.next.empty());
            break;
        }
        CHECK(previous < reply.next);
        previous = reply.next;
        request.after = reply.next;
        request.expected_epoch = reply.epoch;
    }
    CHECK(5 == verified);
}

TEST_CASE_METHOD(MultipartProjection, "Primary verification charges visits before metadata filtering",
                 "[cls][multipart][projection][bounds]") {
    context.values["_multipart_!.part.1"] = {};
    const auto first = verify({.maximum = 1});
    CHECK(1 == first.visited);
    CHECK(0 == first.verified);
    CHECK(first.truncated);
    CHECK("_multipart_!.part.1" == first.next);
    const auto rest = verify({.after = first.next, .expected_epoch = first.epoch});
    CHECK(5 == rest.verified);
    CHECK_FALSE(rest.truncated);
    const auto changed = context.information.user_version++;
    bytes output;
    CHECK(-ESTALE == invoke(multipart_projection_method,
          projection_request {.after = first.next, .expected_epoch = changed}, output));
    CHECK(0 == output.length());
}

TEST_CASE_METHOD(MultipartProjection, "Primary verification rejects uncertainty and missing projection",
                 "[cls][multipart][projection][failure]") {
    int expected = -EIO;
    auto entry = stored_entry(identities.front());
    bool malformed = false;
    SECTION("Missing Q row") { context.values.erase(order.front()); }
    SECTION("Wrong Q reference") { context.values[order.front()] = {}; }
    SECTION("Malformed primary") { malformed = true; }
    SECTION("Missing frozen facts") {
        entry.multipart.reset();
        expected = -EAGAIN;
    }
    SECTION("Unsettled existence") {
        entry.exists = false;
        expected = -EAGAIN;
    }
    SECTION("Unknown ADD") {
        entry.pending_map.emplace("pending", ::rgw_bucket_pending_info {});
        expected = -EBUSY;
    }
    SECTION("Unknown DEL") {
        entry.pending_map.emplace("pending", ::rgw_bucket_pending_info {})->second.op = CLS_RGW_OP_DEL;
        expected = -EBUSY;
    }
    SECTION("An observer still needs acknowledgement") {
        entry.pending_map.emplace("pending", ::rgw_bucket_pending_info {})->second.op = CLS_RGW_OP_OBSERVE;
        expected = -EBUSY;
    }
    SECTION("An invalid visibility witness") {
        entry.flags = rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
    }
    SECTION("No source epoch") {
        entry.ver.epoch = 0;
    }
    context.values[identities.front()] = {};
    if (!malformed) {
        encode(entry, context.values[identities.front()]);
    }
    const auto before = context.values;
    bytes output;
    CHECK(expected == invoke(multipart_projection_method, projection_request {}, output));
    CHECK(0 == output.length());
    CHECK(before == context.values);
}

TEST_CASE_METHOD(MultipartProjection, "Primary verification bounds native input and scan work",
                 "[cls][multipart][projection][bounds]") {
    projection_request request;
    int expected = -EINVAL;
    SECTION("No records") { request.maximum = 0; }
    SECTION("Too many records") { request.maximum = 1 + request.maximum_records; }
    SECTION("No bytes") { request.byte_limit = 0; }
    SECTION("Too many bytes") { request.byte_limit = 1 + request.maximum_bytes; }
    SECTION("Foreign cursor") { request.after = "ordinary"; request.expected_epoch = 41; }
    SECTION("Unpinned continuation") { request.after = identities.front(); }
    SECTION("A stored row exceeds the work budget") { request.byte_limit = 1; expected = -E2BIG; }
    SECTION("Changed epoch") { request.expected_epoch = 42; expected = -ESTALE; }
    SECTION("Missing epoch") { context.information.user_version = 0; expected = -EIO; }
    SECTION("Header read fails") { context.header_read_status = expected = -EAGAIN; }
    SECTION("Native range read fails") { context.fail_call = 1; expected = -EAGAIN; }
    SECTION("Resharding is active") {
        ::rgw_bucket_dir_header header;
        header.new_instance.reshard_status = ::cls_rgw_reshard_status::IN_PROGRESS;
        context.header.clear();
        encode(header, context.header);
        expected = -CLS_RGW_ERR_BUSY_RESHARDING;
    }
    bytes output;
    CHECK(expected == invoke(multipart_projection_method, request, output));
    CHECK(0 == output.length());
}

TEST_CASE_METHOD(IndexData, "Empty primary verification reports the native epoch without readiness",
                 "[cls][multipart][projection][empty]") {
    context.information.user_version = 41;
    ::cls::rgw::multipart_projection_request request;
    bytes output;
    REQUIRE(0 == invoke(multipart_projection_method, request, output));
    ::cls::rgw::multipart_projection_reply reply;
    auto position = output.cbegin();
    decode(reply, position);
    CHECK(41 == reply.epoch);
    CHECK(0 == reply.visited);
    CHECK(0 == reply.verified);
    CHECK_FALSE(reply.truncated);
    CHECK(reply.next.empty());
    bytes input;
    encode(request, input);
    input.append("x", 1);
    output.clear();
    CHECK(-EINVAL == multipart_projection_method(&context, &input, &output));
    CHECK(0 == output.length());
}


TEST_CASE_METHOD(IndexData, "PG version return shares the exact native xattr value",
                 "[cls][object][pg-version][reply]") {
    REQUIRE(nullptr != store_pg_ver_method);
    for (const auto value : {uint64_t {0}, uint64_t {11}, std::numeric_limits<uint64_t>::max()}) {
        for (const bool report : {false, true}) {
            INFO("value=" << value << " report=" << report);
            context.information.version.version = value;
            librados::ObjectWriteOperation operation;
            bytes output;
            if (report) {
                cls_rgw_obj_store_pg_ver(operation, "user.rgw.pg_ver", output);
            }
            if (!report) {
                cls_rgw_obj_store_pg_ver(operation, "user.rgw.pg_ver");
            }
            CHECK("rgw" == staged.class_name);
            CHECK("obj_store_pg_ver" == staged.method);
            CHECK((report ? &output : nullptr) == staged.reply);
            const auto before = context.xattr_writes;
            REQUIRE(0 == store_pg_ver_method(&context, &staged.input, &output));
            CHECK(before + 1 == context.xattr_writes);
            bytes expected;
            encode(value, expected);
            CHECK(expected.contents_equal(context.attrs.at("user.rgw.pg_ver")));
            CHECK((report ? expected.length() : 0u) == output.length());
            if (report) {
                CHECK(expected.contents_equal(output));
            }
            staged = {};
        }
    }
}

TEST_CASE_METHOD(IndexData, "Required PG version return rejects an insufficient budget before xattrs",
                 "[cls][object][pg-version][budget]") {
    REQUIRE(nullptr != store_pg_ver_method);
    for (const auto maximum : {0u, 7u, 8u, 64u}) {
        for (const bool report : {false, true}) {
            INFO("maximum=" << maximum << " report=" << report);
            REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len",
                                                       std::to_string(maximum)));
            auto input = cls::rgw::write_datum::encode_store_pg_ver("user.rgw.pg_ver", report);
            bytes output;
            const auto before = context.xattr_writes;
            const auto rejected = report && maximum < sizeof(uint64_t);
            CHECK((rejected ? -EOPNOTSUPP : 0) == store_pg_ver_method(&context, &input, &output));
            CHECK(before + (rejected ? 0u : 1u) == context.xattr_writes);
            CHECK((report && !rejected ? sizeof(uint64_t) : 0u) == output.length());
        }
    }
}

TEST_CASE_METHOD(IndexData, "Failed PG version xattr writes return no successful scalar",
                 "[cls][object][pg-version][failure]") {
    REQUIRE(nullptr != store_pg_ver_method);
    auto input = cls::rgw::write_datum::encode_store_pg_ver("user.rgw.pg_ver", true);
    context.write_status = -EIO;
    bytes output;
    CHECK(-EIO == store_pg_ver_method(&context, &input, &output));
    CHECK(output.length() == 0);
    CHECK(context.attrs.empty());
}

} // namespace

int cls_register(const char *, cls_handle_t *handle) { *handle = nullptr; return 0; }
int cls_log(int, const char *, ...) { return 0; }

uint64_t cls_current_version(cls_method_context_t context) {
    return static_cast<storage *>(context)->information.version.version;
}

// Each fixture invocation contains one CLS operation:
int cls_current_subop_num(cls_method_context_t) { return 0; }

int cls_register_cxx_filter(cls_handle_t, const std::string&,
                            cls_cxx_filter_factory_t, cls_filter_handle_t *) { return 0; }

namespace detail {
int cls_register_cxx_method_impl(cls_handle_t, const char *name, const int flags,
                                 cls_method_cxx_call_t call, cls_method_handle_t *handle) {
    if (std::string_view {name} == "obj_store_pg_ver") {
        CHECK(0 != (flags & CLS_METHOD_WR));
        store_pg_ver_method = call;
    }
    if (std::string_view {name} == "bi_list") {
        CHECK(flags == CLS_METHOD_RD);
        list_method = call;
    }
    if (std::string_view {name} == "bucket_check_index") {
        CHECK(flags == CLS_METHOD_RD);
        check_method = call;
    }
    if (std::string_view {name} == "bucket_rebuild_index") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        rebuild_method = call;
    }
    if (std::string_view {name} == "bucket_list") {
        CHECK(flags == CLS_METHOD_RD);
        bucket_method = call;
    }
    if (std::string_view {name} == "bucket_list_guarded") {
        CHECK(flags == CLS_METHOD_RD);
        guarded_bucket_method = call;
    }
    if (std::string_view {name} == "bucket_list_multipart_candidates") {
        CHECK(flags == CLS_METHOD_RD);
        multipart_candidates_method = call;
    }
    if (std::string_view {name} == "bucket_check_multipart_projection") {
        CHECK(flags == CLS_METHOD_RD);
        multipart_projection_method = call;
    }
    if (std::string_view {name} == "bucket_get_multipart_admission") {
        CHECK(flags == CLS_METHOD_RD);
        multipart_admission_method = call;
    }
    if (std::string_view {name} == "bucket_set_multipart_admission") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        multipart_admission_transition_method = call;
    }
    if (std::string_view {name} == "set_bucket_resharding") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        set_resharding_method = call;
    }
    if (std::string_view {name} == "bucket_seal_multipart_projection") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        multipart_seal_method = call;
    }
    if (std::string_view {name} == "bucket_require_multipart_protocol") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        multipart_require_protocol_method = call;
    }
    if (std::string_view {name} == "bucket_require_multipart_listing") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        multipart_require_listing_method = call;
    }
    if (std::string_view {name} == "set_bucket_multipart_resharding") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        multipart_resharding_method = call;
    }
    if (std::string_view {name} == "bucket_complete_multipart_absence") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        complete_absence_method = call;
    }
    if (std::string_view {name} == "bucket_complete_multipart_initialize") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        complete_initialize_method = call;
    }
    if (std::string_view {name} == "bucket_complete_multipart_create") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        complete_create_method = call;
    }
    if (std::string_view {name} == "bucket_complete_multipart_retire") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        complete_retire_method = call;
    }
    if (std::string_view {name} == "bi_log_list") {
        CHECK(flags == CLS_METHOD_RD);
        bilog_method = call;
    }
    if (std::string_view {name} == "bucket_read_olh_log") {
        CHECK(flags == CLS_METHOD_RD);
        olh_method = call;
    }
    if (std::string_view {name} == "gc_list") {
        CHECK(flags == CLS_METHOD_RD);
        gc_method = call;
    }
    if (std::string_view {name} == "bucket_prepare_op") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        prepare_method = call;
    }
    if (std::string_view {name} == "bucket_complete_op") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        complete_method = call;
    }
    if (std::string_view {name} == "bucket_link_olh") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        link_method = call;
    }
    if (std::string_view {name} == "bucket_unlink_instance") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        unlink_method = call;
    }
    if (std::string_view {name} == "bucket_salad_source_work_get") {
        CHECK(flags == CLS_METHOD_RD);
        work_get_method = call;
    }
    if (std::string_view {name} == "bucket_cancel_multipart_observer") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        cancel_observer_method = call;
    }
    if (std::string_view {name} == "dir_suggest_changes") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        suggest_method = call;
    }
    if (std::string_view {name} == "bi_put") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        put_method = call;
    }
    if (std::string_view {name} == "bi_put_entries") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        put_entries_method = call;
    }
    if (std::string_view {name} == RGW_BUCKET_SALAD_OUTBOX_ACK) {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        outbox_ack_method = call;
    }
    *handle = nullptr;
    return 0;
}
} // namespace detail

int cls_cxx_setxattr(cls_method_context_t context, const char *name, bytes *input) {
    auto& target = *static_cast<storage *>(context);
    ++target.xattr_writes;
    if (target.write_status < 0) {
        return target.write_status;
    }
    target.attrs.insert_or_assign(name, *input);
    return 0;
}

int cls_cxx_map_get_val(cls_method_context_t context, const std::string& key, bytes *output) {
    auto& source = *static_cast<storage *>(context);
    source.effects.push_back({true, key, {}, 1});
    if (int(source.effects.size()) == source.fail_call) {
        return -EAGAIN;
    }
    const auto found = source.values.find(key);
    if (std::end(source.values) == found) {
        return -ENOENT;
    }
    *output = found->second;
    return 0;
}

int cls_cxx_map_get_vals(cls_method_context_t context, const std::string& after,
                         const std::string& prefix, const uint64_t maximum,
                         rows *output, bool *more) {
    auto& source = *static_cast<storage *>(context);
    source.effects.push_back({false, after, prefix, maximum});
    if (int(source.effects.size()) == source.fail_call) {
        return -EAGAIN;
    }
    *more = false;
    uint64_t wire_size = 0;
    auto current = prefix > after ? source.values.lower_bound(prefix) : source.values.upper_bound(after);
    for (; current != std::end(source.values) && current->first.starts_with(prefix); ++current) {
        if (output->size() >= maximum || wire_size >= source.byte_limit) {
            *more = true;
            break;
        }
        output->insert(*current);
        source.ranged_value_bytes += current->second.length();
        wire_size += 8 + current->first.size() + current->second.length();
    }
    return output->size();
}

int cls_cxx_map_get_keys(cls_method_context_t context, const std::string& after,
                         const uint64_t maximum, std::set<std::string> *output, bool *more) {
    auto& source = *static_cast<storage *>(context);
    source.effects.push_back({false, after, {}, maximum, true});
    if (int(source.effects.size()) == source.fail_call) {
        return -EAGAIN;
    }
    *more = false;
    uint64_t wire_size = 0;
    for (auto current = source.values.upper_bound(after); current != source.values.end(); ++current) {
        if (output->size() >= std::min(maximum, source.key_entry_limit) ||
            wire_size >= source.byte_limit) {
            *more = true;
            break;
        }
        output->insert(current->first);
        wire_size += 4 + current->first.size();
    }
    return output->size();
}

int cls_cxx_map_read_header(cls_method_context_t context, bytes *output) {
    auto& source = *static_cast<storage *>(context);
    if (source.header_read_status < 0) {
        return source.header_read_status;
    }
    *output = source.header;
    return 0;
}

int cls_cxx_map_set_val(cls_method_context_t context, const std::string& key, bytes *input) {
    auto& target = *static_cast<storage *>(context);
    ++target.row_writes;
    if (int(target.row_writes) == target.fail_write_call) {
        return -ENOSPC;
    }
    if (0 > target.write_status) {
        return target.write_status;
    }
    target.values[key] = *input;
    return 0;
}

int cls_cxx_map_get_vals_by_keys(cls_method_context_t context,
                                 const std::set<std::string>& keys, rows *output) {
    const auto& source = *static_cast<storage *>(context);
    if (source.by_keys_status < 0) {
        return source.by_keys_status;
    }
    for (const auto& key : keys) {
        if (const auto found = source.values.find(key); source.values.end() != found) {
            output->insert(*found);
        }
    }
    return 0;
}

int cls_cxx_map_set_vals(cls_method_context_t context, const rows *input) {
    for (const auto& [key, value] : *input) {
        auto owned = value;
        const auto result = cls_cxx_map_set_val(context, key, &owned);
        if (0 > result) {
            return result;
        }
    }
    return 0;
}

int cls_cxx_map_remove_key(cls_method_context_t context, const std::string& key) {
    auto& target = *static_cast<storage *>(context);
    ++target.row_removals;
    if (0 > target.write_status) {
        return target.write_status;
    }
    target.values.erase(key);
    return 0;
}

const object_info_t& cls_get_object_info(cls_method_context_t context) {
    return static_cast<storage *>(context)->information;
}

int cls_cxx_map_write_header(cls_method_context_t context, bytes *input) {
    auto& source = *static_cast<storage *>(context);
    ++source.header_writes;
    if (source.header_write_status < 0) {
        return source.header_write_status;
    }
    source.header = *input;
    return 0;
}

const ConfigProxy& cls_get_config(const ::cls_method_context_t context) {
    return static_cast<storage *>(context)->configuration;
}

extern "C" void CLS_RGW_EXEC_WRAPPER(::librados::ObjectOperation *, const char *class_name,
                                     const char *method, bytes& input,
                                     ::librados::ObjectOperationCompletion *callback) {
    CHECK_FALSE(staged.callback);
    staged = {class_name, method, input,
              std::unique_ptr<::librados::ObjectOperationCompletion> {callback}};
}

extern "C" void CLS_RGW_OUTPUT_WRAPPER(::librados::ObjectOperation *, const char *class_name,
                                       const char *method, bytes& input, bytes *reply, int *status) {
    CHECK_FALSE(staged.callback);
    CHECK(nullptr == status);
    staged = {class_name, method, input, {}, reply};
}

extern "C" void CLS_RGW_WRITE_WRAPPER(::librados::ObjectOperation *, const char *class_name,
                                      const char *method, bytes& input) {
    CHECK_FALSE(staged.callback);
    staged = {class_name, method, input, {}, nullptr};
}

TEST_CASE_METHOD(IndexData, "INITIALIZE retains its distinct durable role and terminal acknowledgement",
                 "[cls][multipart][initialization-role]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_INITIALIZE;
    prepared.source_pool = 1;
    REQUIRE(0 == invoke(prepare_method, prepared));
    CHECK(CLS_RGW_OP_INITIALIZE == stored_entry(prepared.key.name).pending_map.begin()->second.op);
    auto completion = multipart_complete(prepared);
    const auto before = context.values;
    CHECK(-EINVAL == invoke(complete_create_method, completion));
    CHECK(-EINVAL == invoke(complete_method, completion));
    CHECK(before == context.values);
    SECTION("An acknowledged body completes its own role idempotently") {
        REQUIRE(0 == invoke(complete_initialize_method, completion));
        CHECK(stored_entry(prepared.key.name).exists);
        CHECK(stored_entry(prepared.key.name).pending_map.empty());
        CHECK(0 == invoke(complete_initialize_method, completion));
    }
    SECTION("A known noncommit cannot later publish") {
        completion.op = CLS_RGW_OP_CANCEL;
        REQUIRE(0 == invoke(complete_initialize_method, completion));
        CHECK_FALSE(context.values.contains(prepared.key.name));
        CHECK(0 == invoke(complete_initialize_method, completion));
        completion.op = CLS_RGW_OP_ADD;
        CHECK(-EINVAL == invoke(complete_initialize_method, completion));
    }
}

TEST_CASE_METHOD(IndexData, "Only accepted source fences settle INITIALIZE without claiming old creator drain",
                 "[cls][multipart][initialization-role][observer]") {
    auto initialized = multipart_prepare();
    initialized.op = CLS_RGW_OP_INITIALIZE;
    initialized.source_pool = 1;
    REQUIRE(0 == invoke(prepare_method, initialized));
    auto observer = initialized;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.source_pool = -1;
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    auto completion = multipart_complete(observer);
    completion.multipart = initialized.multipart;
    completion.creation_tag = initialized.tag;
    completion.source_fenced = true;
    completion.source_namespace = "";
    bool resolved = true;
    bool legacy = false;
    SECTION("An acknowledged source fence covers the initialized body") {}
    SECTION("A mere observation cannot settle the initializer") {
        completion.source_fenced = false;
        completion.source_namespace.reset();
        resolved = false;
    }
    SECTION("Superseded publication cannot settle the initializer") {
        auto entry = stored_entry(initialized.key.name);
        entry.ver = completion.ver;
        ++entry.ver.epoch;
        entry.exists = true;
        context.values[entry.key.name] = {};
        encode(entry, context.values[entry.key.name]);
        resolved = false;
    }
    SECTION("Older unsafe source roles survive even the active fence") {
        auto entry = stored_entry(initialized.key.name);
        for (const auto role : {CLS_RGW_OP_ADD, CLS_RGW_OP_DEL, CLS_RGW_OP_CREATE}) {
            rgw_bucket_pending_info pending;
            pending.op = role;
            entry.pending_map.emplace(std::to_string(role), pending);
        }
        rgw_bucket_pending_info unknown;
        unknown.op = 255;
        entry.pending_map.emplace("future source role", unknown);
        context.values[entry.key.name] = {};
        encode(entry, context.values[entry.key.name]);
        legacy = true;
    }
    bytes output;
    REQUIRE(0 == invoke(complete_method, completion, output));
    CHECK((!resolved || legacy) == publication_reply(output).pending);
    const auto stored = stored_entry(initialized.key.name);
    CHECK((resolved ? 0 : 1) == stored.pending_map.count(initialized.tag));
    CHECK((legacy ? 4 : resolved ? 0 : 1) == stored.pending_map.size());
}

TEST_CASE("INITIALIZE wire frames and client methods preserve the source contract", "[cls][multipart][initialization-role]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_INITIALIZE;
    prepared.source_pool = 1;
    bytes encoded;
    encode(prepared, encoded);
    CHECK(13 == encoded[0]);
    CHECK(13 == encoded[1]);
    auto older = [&] {
        auto cursor = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(12, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(older(), ceph::buffer::error);
    const auto completion = multipart_complete(prepared);
    for (const auto role : {CLS_RGW_OP_INITIALIZE, CLS_RGW_OP_CANCEL_INITIALIZE}) {
        CLSRGWCompleteModifyOpBase issuer {false, prepared.key, prepared.tag, nullptr, 0, role};
        librados::ObjectWriteOperation operation;
        issuer.complete_op(operation, completion.ver, completion.meta, nullptr, {});
        CHECK("bucket_complete_multipart_initialize" == staged.method);
        rgw_cls_obj_complete_op decoded;
        auto cursor = staged.input.cbegin();
        decode(decoded, cursor);
        CHECK((role == CLS_RGW_OP_INITIALIZE ? CLS_RGW_OP_ADD : CLS_RGW_OP_CANCEL) == decoded.op);
    }
    staged = {};
}

TEST_CASE_METHOD(IndexData, "INITIALIZE binds the actual source pool before the body can run",
                 "[cls][multipart][initialization-role][pool]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_INITIALIZE;
    CHECK(-EINVAL == invoke(prepare_method, prepared));
    prepared.source_pool = 1;
    REQUIRE(0 == invoke(prepare_method, prepared));
    CHECK(1 == stored_entry(prepared.key.name).ver.pool);
    CHECK(0 == invoke(prepare_method, prepared));
    auto rebound = prepared;
    rebound.source_pool = 2;
    CHECK(-EEXIST == invoke(prepare_method, rebound));
    auto wrong = multipart_complete(prepared);
    wrong.ver.pool = 2;
    CHECK(-ESTALE == invoke(complete_initialize_method, wrong));
    auto observer = prepared;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.tag = "observer";
    observer.multipart.reset();
    observer.source_pool = -1;
    REQUIRE(0 == invoke(prepare_method, observer));
    auto publication = multipart_complete(observer);
    publication.multipart = prepared.multipart;
    publication.source_fenced = true;
    publication.ver.pool = 2;
    const auto before = context.values;
    CHECK(-ESTALE == invoke(complete_method, publication));
    CHECK(before == context.values);
    CHECK(1 == stored_entry(prepared.key.name).pending_map.count(prepared.tag));
}

TEST_CASE_METHOD(IndexData, "Source fences require the namespace bound by prepare",
                 "[cls][multipart][source-scope]") {
    auto source = multipart_prepare();
    const auto descriptor = source.multipart;
    source.op = CLS_RGW_OP_INITIALIZE;
    source.source_pool = 1;
    source.source_namespace = "source namespace";
    bool unscoped = false;
    SECTION("INITIALIZE binds its actual source") {}
    SECTION("RETIRE binds its actual source") {
        source.op = CLS_RGW_OP_RETIRE;
        source.multipart.reset();
    }
    SECTION("Older RETIRE remains uncertain even after a current source fence") {
        source.op = CLS_RGW_OP_RETIRE;
        source.multipart.reset();
        source.source_pool = -1;
        source.source_namespace.clear();
        unscoped = true;
    }
    REQUIRE(0 == invoke(prepare_method, source));
    const auto original = stored_entry(source.key.name);
    CHECK((!unscoped) == original.multipart_source_namespace.has_value());
    if (!unscoped) {
        CHECK(source.source_namespace == original.multipart_source_namespace);
        auto rebound = source;
        rebound.source_namespace = "different namespace";
        CHECK((source.op == CLS_RGW_OP_INITIALIZE ? -EEXIST : -ESTALE) == invoke(prepare_method, rebound));
        bytes encoded;
        encode(original, encoded);
        CHECK(10 == encoded[0]);
        CHECK(10 == encoded[1]);
        auto old_reader = [&] {
            auto cursor = encoded.cbegin();
            DECODE_START_LEGACY_COMPAT_LEN(9, 3, 3, cursor);
            DECODE_FINISH(cursor);
        };
        CHECK_THROWS_AS(old_reader(), ceph::buffer::error);
    }
    auto observer = source;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.tag = "observer";
    observer.multipart.reset();
    observer.source_pool = -1;
    observer.source_namespace.clear();
    REQUIRE(0 == invoke(prepare_method, observer));
    auto publication = multipart_complete(observer);
    publication.multipart = descriptor;
    publication.source_fenced = true;
    publication.source_namespace = "different namespace";
    if (!unscoped) {
        const auto before = context.values;
        CHECK(-ESTALE == invoke(complete_method, publication));
        CHECK(before == context.values);
        publication.source_namespace.reset();
        CHECK(-ESTALE == invoke(complete_method, publication));
        CHECK(before == context.values);
        publication.source_namespace = source.source_namespace;
    }
    bytes frame;
    encode(publication, frame);
    CHECK(14 == frame[0]);
    CHECK(14 == frame[1]);
    auto older_publisher = [&] {
        auto cursor = frame.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(13, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(older_publisher(), ceph::buffer::error);
    bytes output;
    REQUIRE(0 == invoke(complete_method, publication, output));
    CHECK(unscoped == publication_reply(output).pending);
    CHECK((unscoped ? 1 : 0) == stored_entry(source.key.name).pending_map.count(source.tag));
}

TEST_CASE("Scoped observer frames require the source-binding contract", "[cls][multipart][observer][wire]") {
    auto observer = multipart_prepare();
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.source_pool = 1;
    observer.source_namespace = "enumerated source";
    bytes frame;
    encode(observer, frame);
    CHECK(15 == frame[0]);
    CHECK(15 == frame[1]);
    const auto older = [&] {
        auto cursor = frame.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(14, 3, 3, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(older(), ceph::buffer::error);
    rgw_cls_obj_prepare_op decoded;
    auto cursor = frame.cbegin();
    decode(decoded, cursor);
    CHECK(cursor.end());
    CHECK(observer.source_pool == decoded.source_pool);
    CHECK(observer.source_namespace == decoded.source_namespace);
    observer.source_pool = -1;
    observer.source_namespace.clear();
    frame.clear();
    encode(observer, frame);
    CHECK(10 == frame[0]);
    CHECK(10 == frame[1]);
}

TEST_CASE_METHOD(IndexData, "A scoped observer binds a fresh row before allocator-remnant settlement",
                 "[cls][multipart][observer][source-scope][absence]") {
    auto initialization = multipart_prepare();
    initialization.op = CLS_RGW_OP_INITIALIZE;
    initialization.source_pool = 1;
    initialization.source_namespace = "enumerated source";
    auto observer = initialization;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.tag = "inventory observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    const auto entry = stored_entry(observer.key.name);
    CHECK_FALSE(entry.exists);
    CHECK(1 == entry.ver.pool);
    CHECK(observer.source_namespace == entry.multipart_source_namespace);
    CHECK(1 == entry.pending_map.size());
    CHECK(CLS_RGW_OP_OBSERVE == entry.pending_map.begin()->second.op);
    CHECK(0 == invoke(prepare_method, observer));
    CHECK(1 == stored_entry(observer.key.name).pending_map.size());
    CHECK(-EEXIST == invoke(prepare_method, initialization));
    const ::cls::rgw::multipart_absence_request absent {
        .key = observer.key, .observer = observer.tag, .pool = observer.source_pool,
        .source_namespace = observer.source_namespace
    };
    bytes output;
    REQUIRE(0 == invoke(complete_absence_method, absent, output));
    CHECK_FALSE(context.values.contains(observer.key.name));
    ::cls::rgw::multipart_absence_reply reply;
    auto cursor = output.cbegin();
    decode(reply, cursor);
    CHECK_FALSE(reply.pending);
    CHECK(-ESTALE == invoke(complete_absence_method, absent));
    REQUIRE(0 == invoke(prepare_method, initialization));
    CHECK(1 == stored_entry(initialization.key.name).pending_map.count(initialization.tag));
}

TEST_CASE_METHOD(IndexData, "Scoped observers never adopt an existing unknown or changed source",
                 "[cls][multipart][observer][source-scope][failure]") {
    auto source = multipart_prepare();
    source.op = CLS_RGW_OP_INITIALIZE;
    source.source_pool = 1;
    source.source_namespace = "enumerated source";
    REQUIRE(0 == invoke(prepare_method, source));
    auto entry = stored_entry(source.key.name);
    auto observer = source;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.tag = "inventory observer";
    SECTION("Known pool with unknown namespace") { entry.multipart_source_namespace.reset(); }
    SECTION("Completely unknown physical source") {
        entry.ver.pool = -1;
        entry.multipart_source_namespace.reset();
    }
    SECTION("Another pool") { ++observer.source_pool; }
    SECTION("Another namespace") { observer.source_namespace = "another namespace"; }
    SECTION("A replay cannot upgrade an unbound observer") {
        entry.multipart_source_namespace.reset();
        rgw_bucket_pending_info pending;
        pending.op = CLS_RGW_OP_OBSERVE;
        entry.pending_map.emplace(observer.tag, pending);
    }
    context.values[source.key.name] = {};
    encode(entry, context.values[source.key.name]);
    const auto before = context.values;
    CHECK(-ESTALE == invoke(prepare_method, observer));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Matching scoped observers preserve unrelated source intents",
                 "[cls][multipart][observer][source-scope][pending]") {
    auto source = multipart_prepare();
    source.op = CLS_RGW_OP_INITIALIZE;
    source.source_pool = 1;
    source.source_namespace = "enumerated source";
    REQUIRE(0 == invoke(prepare_method, source));
    auto entry = stored_entry(source.key.name);
    for (const auto role : {CLS_RGW_OP_CREATE, CLS_RGW_OP_ADD, CLS_RGW_OP_DEL, CLS_RGW_OP_UNKNOWN}) {
        rgw_bucket_pending_info pending;
        pending.op = role;
        entry.pending_map.emplace("unresolved " + std::to_string(role), pending);
    }
    context.values[source.key.name] = {};
    encode(entry, context.values[source.key.name]);
    auto observer = source;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.multipart.reset();
    observer.tag = "inventory observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    CHECK(entry.pending_map.size() + 1 == stored_entry(source.key.name).pending_map.size());
    const ::cls::rgw::multipart_absence_request absent {
        .key = observer.key, .observer = observer.tag, .pool = observer.source_pool,
        .source_namespace = observer.source_namespace
    };
    bytes output;
    REQUIRE(0 == invoke(complete_absence_method, absent, output));
    ::cls::rgw::multipart_absence_reply reply;
    auto cursor = output.cbegin();
    decode(reply, cursor);
    CHECK(reply.pending);
    const auto retained = stored_entry(source.key.name);
    CHECK(4 == retained.pending_map.size());
    CHECK(0 == retained.pending_map.count(source.tag));
    CHECK(0 == retained.pending_map.count(observer.tag));
}

TEST_CASE_METHOD(IndexData, "Confirmed source absence removes only cooperating intents",
                 "[cls][multipart][absence]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_INITIALIZE;
    prepared.source_pool = 1;
    prepared.source_namespace = "physical source";
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto observer = prepared;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.tag = "observer";
    observer.multipart.reset();
    observer.source_pool = -1;
    observer.source_namespace.clear();
    REQUIRE(0 == invoke(prepare_method, observer));
    ::cls::rgw::multipart_absence_request request {
        .key = prepared.key, .observer = observer.tag, .pool = 1,
        .source_namespace = prepared.source_namespace
    };
    bool legacy = false;
    int expected = 0;
    SECTION("Matching native scope settles the initializer and all observers") {}
    SECTION("Only derivative observers remain after a known source noncommit") {
        auto cancellation = multipart_complete(prepared);
        cancellation.op = CLS_RGW_OP_CANCEL;
        REQUIRE(0 == invoke(complete_initialize_method, cancellation));
    }
    SECTION("Unsafe and unknown source roles retain uncertainty") {
        auto entry = stored_entry(prepared.key.name);
        for (const auto role : {CLS_RGW_OP_ADD, CLS_RGW_OP_DEL, CLS_RGW_OP_CREATE}) {
            rgw_bucket_pending_info pending;
            pending.op = role;
            entry.pending_map.emplace(std::to_string(role), pending);
        }
        rgw_bucket_pending_info unknown;
        unknown.op = 255;
        entry.pending_map.emplace("future writer", unknown);
        context.values[entry.key.name] = {};
        encode(entry, context.values[entry.key.name]);
        legacy = true;
    }
    SECTION("Wrong pool") { request.pool = 2; expected = -ESTALE; }
    SECTION("The stored identity must match its metadata key") {
        auto entry = stored_entry(prepared.key.name);
        entry.key.name = "other identity";
        context.values[prepared.key.name] = {};
        encode(entry, context.values[prepared.key.name]);
        expected = -EIO;
    }
    SECTION("A delete marker is not a metadata row") {
        auto entry = stored_entry(prepared.key.name);
        entry.flags = rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
        context.values[prepared.key.name] = {};
        encode(entry, context.values[prepared.key.name]);
        expected = -EIO;
    }
    SECTION("A delimiter group is not a metadata row") {
        auto entry = stored_entry(prepared.key.name);
        entry.flags = rgw_bucket_dir_entry::FLAG_COMMON_PREFIX;
        context.values[prepared.key.name] = {};
        encode(entry, context.values[prepared.key.name]);
        expected = -EIO;
    }
    SECTION("Wrong namespace in the same pool") {
        request.source_namespace = "other source";
        expected = -ESTALE;
    }
    SECTION("A source tag cannot impersonate an observer") {
        request.observer = prepared.tag;
        expected = -EINVAL;
    }
    SECTION("An absent observer cannot authorize settlement") {
        request.observer = "unknown observer";
        expected = -ESTALE;
    }
    SECTION("A failed storage mutation cannot acknowledge absence") {
        context.write_status = -ENOSPC;
        expected = -ENOSPC;
        legacy = true;
        auto entry = stored_entry(prepared.key.name);
        rgw_bucket_pending_info unknown;
        unknown.op = CLS_RGW_OP_CREATE;
        entry.pending_map.emplace("old creator", unknown);
        context.values[entry.key.name] = {};
        encode(entry, context.values[entry.key.name]);
    }
    const auto before = context.values;
    bytes output;
    CHECK(expected == invoke(complete_absence_method, request, output));
    if (expected < 0) {
        CHECK(before == context.values);
        CHECK(0 == output.length());
    } else {
        auto reply = ::cls::decode_reply<::cls::rgw::multipart_absence_protocol>(0, output);
        REQUIRE(reply.has_value());
        CHECK(legacy == reply->pending);
        CHECK(legacy == context.values.contains(prepared.key.name));
        const auto late = multipart_complete(prepared);
        CHECK(-EINVAL == invoke(complete_initialize_method, late));
        if (legacy) {
            const auto entry = stored_entry(prepared.key.name);
            CHECK_FALSE(entry.exists);
            CHECK(4 == entry.pending_map.size());
            CHECK(0 == entry.pending_map.count(prepared.tag));
            CHECK(0 == entry.pending_map.count(observer.tag));
        }
    }
}

TEST_CASE_METHOD(IndexData, "Unscoped retirements cannot acquire an absence receipt",
                 "[cls][multipart][absence]") {
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_RETIRE;
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto observer = prepared;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.tag = "observer";
    REQUIRE(0 == invoke(prepare_method, observer));
    const auto before = context.values;
    ::cls::rgw::multipart_absence_request request {
        .key = prepared.key, .observer = observer.tag, .pool = 1
    };
    CHECK(-ESTALE == invoke(complete_absence_method, request));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Confirmed absence unaccounts a live upload and removes its Q projection",
                 "[cls][multipart][absence][projection]") {
    const auto created = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, created));
    REQUIRE(0 == invoke(complete_method, multipart_complete(created)));
    REQUIRE(stored_entry(created.key.name).exists);
    const auto ordered = ::rgw::multipart::encode_upload_order("key.with.dots", UINT64_MAX, "2~upload");
    REQUIRE(ordered.has_value());
    REQUIRE(context.values.contains(*ordered));
    auto retirement = created;
    retirement.op = CLS_RGW_OP_RETIRE;
    retirement.multipart.reset();
    retirement.source_pool = 1;
    retirement.source_namespace = "physical source";
    retirement.tag = "retirement";
    REQUIRE(0 == invoke(prepare_method, retirement));
    auto observer = retirement;
    observer.op = CLS_RGW_OP_OBSERVE;
    observer.tag = "observer";
    observer.source_pool = -1;
    observer.source_namespace.clear();
    REQUIRE(0 == invoke(prepare_method, observer));
    ::rgw_bucket_dir_header before;
    auto cursor = context.header.cbegin();
    decode(before, cursor);
    CHECK(1 == before.stats[RGWObjCategory::MultiMeta].num_entries);
    ::cls::rgw::multipart_absence_request request {
        .key = created.key, .observer = observer.tag, .pool = 1,
        .source_namespace = retirement.source_namespace
    };
    REQUIRE(0 == invoke(complete_absence_method, request));
    CHECK_FALSE(context.values.contains(created.key.name));
    CHECK_FALSE(context.values.contains(*ordered));
    ::rgw_bucket_dir_header after;
    cursor = context.header.cbegin();
    decode(after, cursor);
    CHECK(0 == after.stats[RGWObjCategory::MultiMeta].num_entries);
    const auto values = context.values;
    CHECK(-ESTALE == invoke(complete_absence_method, request));
    CHECK(values == context.values);
}

namespace {
using admission_record = ::cls::rgw::multipart_admission_record;
using admission_request = ::cls::rgw::multipart_admission_request;
const std::string admission_key = std::string {::cls::rgw::multipart_admission_prefix} + "state";

auto decoded_admission(const bytes& body) -> admission_record {
    auto input = body.cbegin();
    admission_record record;
    decode(record, input);
    REQUIRE(input.end());
    return record;
}

auto decoded_admission_revision(const bytes& body) -> std::uint64_t {
    const auto result = ::cls::decode_reply<::cls::rgw::multipart_admission_transition_protocol>(0, body);
    REQUIRE(result.has_value());
    CHECK(body.length() <= 64); // Native osd_max_write_op_reply_len defaults to 64 bytes.
    return result->revision;
}
} // anonymous namespace

TEST_CASE_METHOD(IndexData, "Admission write receipts fit native limits with full physical owners",
                 "[cls][multipart][admission][returnvec]") {
    const std::string owner(::cls::rgw::maximum_multipart_admission_owner_bytes, 'o');
    admission_record close {.owner = owner, .closed = true};
    bytes output;
    REQUIRE(0 == invoke(multipart_admission_transition_method, close, output));
    CHECK(1 == decoded_admission_revision(output));
    CHECK(context.values.at(admission_key).length() > 64);
    CHECK(owner == decoded_admission(context.values.at(admission_key)).owner);
    output.clear();
    REQUIRE(0 == invoke(multipart_admission_transition_method, close, output));
    CHECK(1 == decoded_admission_revision(output));
    context.information.user_version = 19;
    const ::cls::rgw::multipart_projection_seal_request seal {19, {owner, 1}, true};
    output.clear();
    REQUIRE(0 == invoke(multipart_seal_method, seal, output));
    auto sealed = ::cls::decode_reply<::cls::rgw::multipart_projection_seal_protocol>(0, output);
    REQUIRE(sealed.has_value()); CHECK(2 == sealed->revision); CHECK(output.length() <= 64);
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
    context.information.user_version = 23;
    output.clear();
    REQUIRE(0 == invoke(multipart_seal_method, seal, output));
    CHECK(2 == decoded_admission_revision(output));
    output.clear();
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = owner, .closed = false}, output));
    CHECK(3 == decoded_admission_revision(output));
    const auto released = decoded_admission(context.values.at(admission_key));
    CHECK(owner == released.owner); CHECK_FALSE(released.closed); CHECK(released.source_protocol_required);
}

TEST_CASE("Admission write receipts reject incomplete and incompatible payloads",
          "[cls][multipart][admission][wire]") {
    for (const auto length : {0, 7, 9}) {
        bytes body;
        body.append(std::string(length, '\0'));
        const auto result = ::cls::decode_reply<::cls::rgw::multipart_admission_transition_protocol>(0, body);
        REQUIRE_FALSE(result.has_value()); CHECK(-EIO == result.error());
    }
    bytes previous;
    encode(admission_record {.revision = 1, .owner = "previous", .closed = true}, previous);
    const auto result = ::cls::decode_reply<::cls::rgw::multipart_projection_seal_protocol>(0, previous);
    REQUIRE_FALSE(result.has_value()); CHECK(-EIO == result.error());
}

TEST_CASE_METHOD(IndexData, "Multipart admission revisions fence competing and delayed transitions",
                 "[cls][multipart][admission]") {
    admission_record close {.owner = "run A", .closed = true};
    bytes output;
    REQUIRE(0 == invoke(multipart_admission_transition_method, close, output));
    CHECK(1 == decoded_admission_revision(output));
    const auto writes = context.row_writes;
    output.clear();
    REQUIRE(0 == invoke(multipart_admission_transition_method, close, output));
    CHECK(1 == decoded_admission_revision(output));
    CHECK(writes == context.row_writes);
    CHECK(0 == context.header_writes);
    CHECK(-EBUSY == invoke(multipart_admission_transition_method,
        admission_record {.revision = 1, .owner = "run B", .closed = true}));
    CHECK(-ESTALE == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run A", .closed = false}));
    const admission_record release {.revision = 1, .owner = "run A", .closed = false};
    output.clear();
    REQUIRE(0 == invoke(multipart_admission_transition_method, release, output));
    CHECK(2 == decoded_admission_revision(output));
    REQUIRE(0 == invoke(multipart_admission_transition_method, release));
    CHECK(-ESTALE == invoke(multipart_admission_transition_method, close));
    CHECK(-ESTALE == invoke(multipart_admission_transition_method,
        admission_record {.revision = 1, .owner = "run B", .closed = true}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = "run B", .closed = true}));
    CHECK(-ESTALE == invoke(multipart_admission_transition_method, release));
    output.clear();
    REQUIRE(0 == invoke(multipart_admission_method, admission_request {"run B", 3}, output));
    CHECK(decoded_admission(output).closed);
    CHECK(-ESTALE == invoke(multipart_admission_method, admission_request {"run A", 1}));
    CHECK(-ESTALE == invoke(multipart_admission_method, admission_request {"run B", 2}));
    CHECK(-EINVAL == invoke(multipart_admission_method, admission_request {"", 3}));
    CHECK(-EINVAL == invoke(multipart_admission_method, admission_request {"run B", 0}));
}

TEST_CASE_METHOD(IndexData, "Closed admission blocks source prepares and untracked completions",
                 "[cls][multipart][admission][prepare]") {
    auto prepared = multipart_prepare();
    auto expected = -EBUSY;
    bool ordinary = false;
    bool observer = false;
    bool complete = false;
    SECTION("A new ADD") {}
    SECTION("A legacy ADD without cached facts") { prepared.multipart.reset(); }
    SECTION("An exclusive CREATE") { prepared.op = CLS_RGW_OP_CREATE; }
    SECTION("An already prepared ADD cannot submit another source retry") {
        REQUIRE(0 == invoke(prepare_method, prepared));
    }
    SECTION("A new DELETE") { prepared.op = CLS_RGW_OP_DEL; prepared.multipart.reset(); }
    SECTION("A new scoped INITIALIZE") {
        prepared.op = CLS_RGW_OP_INITIALIZE;
        prepared.source_pool = 1;
    }
    SECTION("A new RETIRE") { prepared.op = CLS_RGW_OP_RETIRE; prepared.multipart.reset(); }
    SECTION("An untracked ADD completion") { complete = true; }
    SECTION("An untracked DELETE completion") { complete = true; prepared.op = CLS_RGW_OP_DEL; }
    SECTION("Ordinary objects remain admitted") {
        ordinary = true; prepared.key.name = "ordinary"; prepared.multipart.reset(); expected = 0;
    }
    SECTION("Observers can still recover existing source state") {
        observer = true; prepared.op = CLS_RGW_OP_OBSERVE; prepared.multipart.reset(); expected = 0;
    }
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    const auto before = context.values;
    int status;
    if (complete) {
        auto completed = multipart_complete(prepared);
        completed.op = prepared.op;
        completed.op_tag.clear();
        status = invoke(complete_method, completed);
    } else {
        status = invoke(prepare_method, prepared);
    }
    CHECK(expected == status);
    if (!ordinary && !observer) { CHECK(before == context.values); }
}

TEST_CASE_METHOD(IndexData, "Admission closure preserves outstanding intents until real settlement",
                 "[cls][multipart][admission][pending]") {
    const auto prepared = multipart_prepare();
    REQUIRE(0 == invoke(prepare_method, prepared));
    const auto pending = context.values.at(prepared.key.name);
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    CHECK(pending.contents_equal(context.values.at(prepared.key.name)));
    context.information.user_version = 19;
    ::cls::rgw::multipart_projection_request check;
    CHECK(-EBUSY == invoke(multipart_projection_method, check));
    REQUIRE(0 == invoke(complete_method, multipart_complete(prepared)));
    CHECK(stored_entry(prepared.key.name).pending_map.empty());
    CHECK(decoded_admission(context.values.at(admission_key)).closed);
}

TEST_CASE_METHOD(IndexData, "Closed admission rejects multipart imports and protects its reserved record",
                 "[cls][multipart][admission][import]") {
    ::rgw_cls_bi_put_op put;
    put.entry.type = BIIndexType::Plain;
    put.entry.idx = multipart_prepare().key.name;
    put.entry.data = directory(put.entry.idx);
    bool batch = false;
    auto expected = -EBUSY;
    SECTION("Single import") {}
    SECTION("Batch import") { batch = true; }
    SECTION("Batch replay") { batch = true; }
    SECTION("Direct control overwrite") { put.entry.idx = admission_key; expected = -EINVAL; }
    SECTION("Direct control removal") {
        put.entry.idx = admission_key; put.entry.type = BIIndexType::ReshardDeleted; expected = -EINVAL;
    }
    SECTION("Batch control overwrite") { batch = true; put.entry.idx = admission_key; expected = -EINVAL; }
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    const auto before = context.values;
    if (batch) {
        ::rgw_cls_bi_put_entries_op request;
        request.check_existing = true;
        request.multipart_replay = true;
        request.entries.push_back({BIIndexType::Plain, "ordinary", directory("ordinary")});
        request.entries.push_back(put.entry);
        CHECK(expected == invoke(put_entries_method, request));
    } else {
        CHECK(expected == invoke(put_method, put));
    }
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Owned barriers block reshard entry and remain releasable for recovery",
                 "[cls][multipart][admission][reshard]") {
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    ::cls_rgw_set_bucket_resharding_op request;
    request.entry.reshard_status = ::cls_rgw_reshard_status::IN_LOGRECORD;
    CHECK(-EBUSY == invoke(set_resharding_method, request));
    ::rgw_bucket_dir_header header;
    header.new_instance.set_status(::cls_rgw_reshard_status::IN_PROGRESS);
    context.header.clear();
    encode(header, context.header); // Recovery must not require the original layout to stay current.
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 1, .owner = "run", .closed = false}));
    CHECK(-CLS_RGW_ERR_BUSY_RESHARDING == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = "other", .closed = true}));
}

TEST_CASE_METHOD(IndexData, "Malformed admission state fails closed without affecting ordinary index access",
                 "[cls][multipart][admission][wire]") {
    admission_record record {.revision = 1, .owner = "run", .closed = true};
    bool future = false, trailing = false, oversized = false, flag = false, text = false;
    SECTION("A future compatible record") { future = true; }
    SECTION("Trailing record bytes") { trailing = true; }
    SECTION("Oversized stored record") { oversized = true; }
    SECTION("Invalid boolean") { flag = true; }
    SECTION("Unbounded owner length") { text = true; }
    SECTION("Missing owner") { record.owner.clear(); }
    SECTION("Missing revision") { record.revision = 0; }
    encode(record, context.values[admission_key]);
    auto body = context.values[admission_key].to_str();
    if (future) { body.front() = 3; }
    if (trailing) { body += "tail"; }
    if (oversized) { body.assign(::cls::rgw::maximum_multipart_admission_owner_bytes + 65, 'x'); }
    if (flag) { body.back() = 2; }
    if (text) { body.replace(14, 4, 4, '\xff'); }
    context.values[admission_key].clear();
    context.values[admission_key].append(body);
    const auto before = context.values;
    CHECK(-EIO == invoke(multipart_admission_method, admission_request {}));
    CHECK(-EIO == invoke(prepare_method, multipart_prepare()));
    CHECK(before == context.values);
    auto ordinary = multipart_prepare();
    ordinary.key.name = "ordinary";
    ordinary.multipart.reset();
    CHECK(0 == invoke(prepare_method, ordinary));
}

TEST_CASE_METHOD(IndexData, "Admission records survive native listing statistics and rebuild",
                 "[cls][multipart][admission][maintenance]") {
    context.values["ordinary"] = directory("ordinary");
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    const auto barrier = context.values.at(admission_key);
    ::rgw_cls_bi_list_op request;
    request.max = 10;
    ::rgw_cls_bi_list_ret reply;
    REQUIRE(0 == list(request, reply));
    CHECK(1 == reply.entries.size());
    CHECK("ordinary" == reply.entries.front().idx);
    bytes input, output;
    REQUIRE(0 == check_method(&context, &input, &output));
    REQUIRE(0 == rebuild_method(&context, &input, &output));
    CHECK(barrier.contents_equal(context.values.at(admission_key)));
    REQUIRE(0 == invoke(multipart_admission_method, admission_request {"run", 1}));
}

TEST_CASE_METHOD(IndexData, "Admission transition errors cannot reset ownership or wrap revision",
                 "[cls][multipart][admission][failure]") {
    admission_record request {.owner = "run", .closed = true};
    int expected = -ENOSPC;
    SECTION("Failed durable write") { context.write_status = -ENOSPC; }
    SECTION("Revision exhausted") {
        admission_record previous {.revision = UINT64_MAX, .owner = "prior", .closed = false};
        encode(previous, context.values[admission_key]);
        request.revision = UINT64_MAX;
        expected = -EOVERFLOW;
    }
    SECTION("Closing must leave a revision for release") {
        admission_record previous {.revision = UINT64_MAX - 1, .owner = "prior", .closed = false};
        encode(previous, context.values[admission_key]);
        request.revision = previous.revision;
        expected = -EOVERFLOW;
    }
    SECTION("A transition lacks an owner") { request.owner.clear(); expected = -EINVAL; }
    const auto before = context.values;
    CHECK(expected == invoke(multipart_admission_transition_method, request));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Release tombstones fence closes that have not reached the shard yet",
                 "[cls][multipart][admission][race]") {
    const admission_record delayed {.owner = "delayed", .closed = true};
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "delayed", .closed = false}));
    CHECK(-ESTALE == invoke(multipart_admission_transition_method, delayed));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 1, .owner = "later", .closed = true}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = "later", .closed = false}));
    CHECK(-ESTALE == invoke(multipart_admission_transition_method, delayed));
    CHECK(3 == decoded_admission(context.values.at(admission_key)).revision);
}

TEST_CASE("Admission wire decoding replaces reusable owner storage",
          "[cls][multipart][admission][wire]") {
    const admission_record record {.revision = 7, .owner = "owner", .closed = true};
    bytes encoded;
    encode(record, encoded);
    admission_record restored;
    for (unsigned repeat = 0; repeat < 2; ++repeat) {
        auto input = encoded.cbegin();
        decode(restored, input);
        CHECK(record.owner == restored.owner);
        CHECK(record.revision == restored.revision);
    }
    encoded.clear();
    const admission_request request {"owner", 7};
    encode(request, encoded);
    admission_request destination;
    for (unsigned repeat = 0; repeat < 2; ++repeat) {
        auto input = encoded.cbegin();
        decode(destination, input);
        CHECK(request.owner == destination.owner);
        CHECK(request.revision == destination.revision);
    }
}

TEST_CASE_METHOD(IndexData, "Protocol floors require an empty new shard or its owned audited epoch",
                 "[cls][multipart][floor][seal]") {
    bytes empty, output;
    bool genesis = false;
    auto expected = 0;
    ::cls::rgw::multipart_projection_seal_request request {19, {"run", 1}};
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    context.information.user_version = 19;
    SECTION("Install at the audited epoch") {}
    SECTION("A different epoch") { ++request.expected_epoch; expected = -ESTALE; }
    SECTION("A different owner") { request.admission.owner = "other"; expected = -ESTALE; }
    SECTION("A different logical revision") { ++request.admission.revision; expected = -ESTALE; }
    SECTION("An absent epoch") { request.expected_epoch = 0; expected = -EINVAL; }
    SECTION("Genesis cannot bypass an owned barrier") { genesis = true; expected = -EBUSY; }
    const auto before = context.values;
    CHECK(expected == (genesis ? multipart_require_protocol_method(&context, &empty, &output)
                              : invoke(multipart_seal_method, request, output)));
    if (expected) { CHECK(before == context.values); return; }
    CHECK(2 == decoded_admission_revision(output));
    auto record = decoded_admission(context.values.at(admission_key));
    CHECK(record.source_protocol_required);
    CHECK(record.closed);
    CHECK(2 == record.revision);
    CHECK(2 == context.values.at(admission_key).to_str().front());
    context.information.user_version = 23;
    output.clear();
    REQUIRE(0 == invoke(multipart_seal_method, request, output)); // Lost first receipt.
    CHECK(2 == decoded_admission_revision(output));
    request.admission.revision = 2;
    CHECK(-ESTALE == invoke(multipart_seal_method, request));
    request.expected_epoch = 23;
    REQUIRE(0 == invoke(multipart_seal_method, request));
    output.clear();
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = "run", .closed = false}, output));
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
    CHECK(3 == decoded_admission_revision(output));
    CHECK(-ESTALE == invoke(multipart_seal_method, request));
}

TEST_CASE_METHOD(IndexData, "New generation floors reject existing multipart namespace rows",
                 "[cls][multipart][floor][generation]") {
    bytes input, output;
    int expected = 0;
    SECTION("Empty new shard") {}
    SECTION("Ordinary keys") { context.values["ordinary"] = directory("ordinary"); }
    SECTION("Multipart metadata") {
        context.values[multipart_prepare().key.name] = directory(multipart_prepare().key.name);
        expected = -EBUSY;
    }
    SECTION("Multipart parts") {
        context.values["_multipart_key.upload.1"] = directory("_multipart_key.upload.1"); expected = -EBUSY;
    }
    SECTION("Malformed namespace root") { context.values["_multipart_"] = {}; expected = -EBUSY; }
    SECTION("Unexpected input") { input.append("x"); expected = -EINVAL; }
    const auto before = context.values;
    CHECK(expected == multipart_require_protocol_method(&context, &input, &output));
    if (expected) { CHECK(before == context.values); return; }
    const auto record = decoded_admission(context.values.at(admission_key));
    CHECK(record.source_protocol_required);
    CHECK_FALSE(record.closed);
    CHECK(record.owner.empty());
    CHECK(1 == record.revision);
    REQUIRE(0 == multipart_require_protocol_method(&context, &input, &output));
    CHECK(1 == decoded_admission(context.values.at(admission_key)).revision);
    ::cls_rgw_set_bucket_resharding_op request;
    request.entry.reshard_status = ::cls_rgw_reshard_status::IN_LOGRECORD;
    CHECK(-EOPNOTSUPP == invoke(set_resharding_method, request));
    REQUIRE(0 == invoke(multipart_resharding_method, request));
    request.entry.reshard_status = ::cls_rgw_reshard_status::NOT_RESHARDING;
    REQUIRE(0 == invoke(set_resharding_method, request));
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
}

TEST_CASE_METHOD(IndexData, "Released protocol floors admit scoped source roles and reject older writes",
                 "[cls][multipart][floor][prepare]") {
    bytes input, output;
    REQUIRE(0 == multipart_require_protocol_method(&context, &input, &output));
    auto prepared = multipart_prepare();
    bool complete = false;
    int expected = -EOPNOTSUPP;
    SECTION("Legacy ADD") {}
    SECTION("Legacy CREATE") { prepared.op = CLS_RGW_OP_CREATE; }
    SECTION("Legacy DELETE") { prepared.op = CLS_RGW_OP_DEL; prepared.multipart.reset(); }
    SECTION("Unscoped RETIRE") { prepared.op = CLS_RGW_OP_RETIRE; prepared.multipart.reset(); }
    SECTION("Scoped INITIALIZE") { prepared.op = CLS_RGW_OP_INITIALIZE; prepared.source_pool = 1; expected = 0; }
    SECTION("Scoped RETIRE") {
        prepared.op = CLS_RGW_OP_RETIRE; prepared.multipart.reset(); prepared.source_pool = 1; expected = 0;
    }
    SECTION("Observer") { prepared.op = CLS_RGW_OP_OBSERVE; prepared.multipart.reset(); expected = 0; }
    SECTION("Tagless ADD completion") { complete = true; }
    SECTION("Ordinary writes") { prepared.key.name = "ordinary"; prepared.multipart.reset(); expected = 0; }
    const auto before = context.values;
    if (complete) {
        auto request = multipart_complete(prepared); request.op_tag.clear();
        CHECK(expected == invoke(complete_method, request));
    } else {
        CHECK(expected == invoke(prepare_method, prepared));
    }
    if (expected) { CHECK(before == context.values); }
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
}

TEST_CASE_METHOD(IndexData, "Protocol floors reject imported metadata without frozen listing facts",
                 "[cls][multipart][floor][import]") {
    bytes input, output;
    REQUIRE(0 == multipart_require_protocol_method(&context, &input, &output));
    ::rgw_cls_bi_put_op request;
    request.entry.type = BIIndexType::Plain;
    request.entry.idx = multipart_prepare().key.name;
    SECTION("A valid metadata identity without facts") {}
    SECTION("A malformed metadata identity") { request.entry.idx = "_multipart_.meta"; }
    request.entry.data = directory(request.entry.idx);
    const auto before = context.values;
    CHECK(-EOPNOTSUPP == invoke(put_method, request));
    CHECK(before == context.values);
    ::rgw_cls_bi_put_entries_op batch;
    batch.entries.push_back(request.entry);
    CHECK(-EOPNOTSUPP == invoke(put_entries_method, batch));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "Protected initialize and retire keep their native terminal acknowledgements",
                 "[cls][multipart][floor][lifecycle]") {
    bytes input, output;
    REQUIRE(0 == multipart_require_protocol_method(&context, &input, &output));
    auto prepared = multipart_prepare();
    prepared.op = CLS_RGW_OP_INITIALIZE;
    prepared.source_pool = 1;
    prepared.source_namespace = "source namespace";
    REQUIRE(0 == invoke(prepare_method, prepared));
    auto completion = multipart_complete(prepared);
    REQUIRE(0 == invoke(complete_initialize_method, completion));
    CHECK((stored_entry(prepared.key.name).multipart == prepared.multipart));
    ::rgw_cls_bi_list_op listing;
    listing.max = 100;
    ::rgw_cls_bi_list_ret entries;
    REQUIRE(0 == list(listing, entries));
    REQUIRE(1 == entries.entries.size()); // Private floor/Q rows are not raw reshard authority.
    CHECK(prepared.key.name == entries.entries.front().idx);
    auto imported = stored_entry(prepared.key.name);
    ::rgw_cls_bi_put_op put;
    put.entry.type = BIIndexType::Plain;
    put.entry.idx = prepared.key.name;
    SECTION("Supported replay preserves frozen facts") {}
    SECTION("A legacy pending source cannot enter through import") {
        imported.pending_map.emplace("old", rgw_bucket_pending_info {})->second.op = CLS_RGW_OP_ADD;
        encode(imported, put.entry.data);
        CHECK(-EOPNOTSUPP == invoke(put_method, put));
        return;
    }
    encode(imported, put.entry.data);
    REQUIRE(0 == invoke(put_method, put));
    prepared.op = CLS_RGW_OP_RETIRE;
    prepared.tag = "retire";
    prepared.multipart.reset();
    REQUIRE(0 == invoke(prepare_method, prepared));
    completion = multipart_complete(prepared);
    completion.op = CLS_RGW_OP_DEL;
    completion.ver.epoch = 2; // The acknowledged deletion is newer than the creation.
    REQUIRE(0 == invoke(complete_retire_method, completion));
    CHECK_FALSE(context.values.contains(prepared.key.name));
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
}

TEST_CASE("Protocol floor wire frames retain legacy bytes and validate the monotonic bit",
          "[cls][multipart][floor][wire]") {
    admission_record record {.revision = 1, .owner = "owner"};
    bytes encoded;
    encode(record, encoded);
    CHECK(1 == encoded.to_str().front());
    record.source_protocol_required = true;
    encoded.clear(); encode(record, encoded);
    CHECK(2 == encoded.to_str().front());
    auto restored = decoded_admission(encoded);
    CHECK(restored.source_protocol_required);
    const auto old_reader = [&] {
        auto input = encoded.cbegin();
        DECODE_START(1, input);
        DECODE_FINISH(input);
    };
    CHECK_THROWS_AS(old_reader(), ceph::buffer::error);
    auto body = encoded.to_str();
    body.back() = 0;
    bytes invalid; invalid.append(body);
    auto invalid_input = invalid.cbegin();
    CHECK_THROWS_AS(decode(restored, invalid_input), ceph::buffer::error);
    record.source_protocol_required = false;
    encoded.clear(); encode(record, encoded);
    auto position = encoded.cbegin(); decode(restored, position);
    CHECK_FALSE(restored.source_protocol_required);
}

TEST_CASE_METHOD(IndexData, "Admission requests cannot install or remove the audited source floor",
                 "[cls][multipart][floor][monotonic]") {
    bytes output;
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true, .source_protocol_required = true}, output));
    CHECK_FALSE(decoded_admission(context.values.at(admission_key)).source_protocol_required);
    CHECK(1 == decoded_admission_revision(output));
    context.information.user_version = 19;
    REQUIRE(0 == invoke(multipart_seal_method,
        ::cls::rgw::multipart_projection_seal_request {19, {"run", 1}}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = "run", .closed = false}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 3, .owner = "other", .closed = true}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 4, .owner = "other", .closed = false}));
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
    CHECK(5 == decoded_admission(context.values.at(admission_key)).revision);
}

TEST_CASE_METHOD(IndexData, "Protocol floor installation never wraps its native logical revision",
                 "[cls][multipart][floor][overflow]") {
    admission_record record {.revision = UINT64_MAX, .owner = "run", .closed = true};
    bool genesis = false;
    auto expected = -EOVERFLOW;
    SECTION("An audited first installation") {}
    SECTION("An installation must reserve a release revision") { --record.revision; }
    SECTION("An empty target first installation") { record.closed = false; genesis = true; }
    SECTION("An existing floor needs no new logical revision") {
        record.source_protocol_required = true; expected = 0;
    }
    encode(record, context.values[admission_key]);
    context.information.user_version = 19;
    const auto before = context.values;
    bytes input, output;
    CHECK(expected == (genesis ? multipart_require_protocol_method(&context, &input, &output)
        : invoke(multipart_seal_method, ::cls::rgw::multipart_projection_seal_request {19, {"run", record.revision}})));
    CHECK(before == context.values);
}

TEST_CASE_METHOD(IndexData, "An almost exhausted barrier can still release after protection is refused",
                 "[cls][multipart][floor][overflow][release]") {
    const admission_record original {.revision = UINT64_MAX - 2, .owner = "prior"};
    encode(original, context.values[admission_key]);
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = original.revision, .owner = "run", .closed = true}));
    context.information.user_version = 19;
    CHECK(-EOVERFLOW == invoke(multipart_seal_method,
        ::cls::rgw::multipart_projection_seal_request {19, {"run", UINT64_MAX - 1}}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = UINT64_MAX - 1, .owner = "run", .closed = false}));
    const auto released = decoded_admission(context.values.at(admission_key));
    CHECK_FALSE(released.closed);
    CHECK(UINT64_MAX == released.revision);
}

TEST_CASE_METHOD(IndexData, "Ordered activation binds a protected owner and native epoch",
                 "[cls][multipart][activation]") {
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.owner = "run", .closed = true}));
    context.information.user_version = 19;
    REQUIRE(0 == invoke(multipart_seal_method,
        ::cls::rgw::multipart_projection_seal_request {19, {"run", 1}}));
    context.information.user_version = 27;
    ::cls::rgw::multipart_projection_seal_request activation {27, {"run", 2}, true};
    int expected = 0;
    SECTION("Activate the audited protected shard") {}
    SECTION("A stale native epoch") { activation.expected_epoch = 26; expected = -ESTALE; }
    SECTION("A different owner") { activation.admission.owner = "other"; expected = -ESTALE; }
    SECTION("A different revision") { activation.admission.revision = 9; expected = -ESTALE; }
    const auto before = context.header;
    bytes output;
    CHECK(expected == invoke(multipart_seal_method, activation, output));
    if (expected) { CHECK(before.contents_equal(context.header)); return; }
    CHECK(3 == decoded_admission_revision(output));
    CHECK(9 == context.header.to_str()[0]); CHECK(9 == context.header.to_str()[1]);
    ::rgw_bucket_dir_header header;
    auto input = context.header.cbegin(); decode(header, input);
    CHECK(header.multipart_ordered); CHECK(input.end());
    context.information.user_version = 34;
    output.clear();
    REQUIRE(0 == invoke(multipart_seal_method, activation, output)); // Recover a lost first receipt.
    CHECK(3 == decoded_admission_revision(output));
    CHECK(-ESTALE == invoke(multipart_seal_method,
        ::cls::rgw::multipart_projection_seal_request {27, {"run", 2}}));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 3, .owner = "run", .closed = false}));
    input = context.header.cbegin(); decode(header, input);
    CHECK(header.multipart_ordered);
    bytes empty, rebuilt;
    REQUIRE(0 == rebuild_method(&context, &empty, &rebuilt));
    input = context.header.cbegin(); decode(header, input);
    CHECK(header.multipart_ordered); CHECK(9 == context.header.to_str()[1]);
}

TEST_CASE_METHOD(IndexData, "Ordered activation installs protection atomically and retains release",
                 "[cls][multipart][activation][direct]") {
    admission_record record {.revision = 1, .owner = "run", .closed = true};
    auto expected = 0;
    SECTION("An audited shard without a separate protection pass") {}
    SECTION("An open barrier") { record.closed = false; expected = -ESTALE; }
    SECTION("A foreign barrier") { record.owner = "other"; expected = -ESTALE; }
    SECTION("An exhausted unprotected revision") { record.revision = UINT64_MAX - 1; expected = -EOVERFLOW; }
    SECTION("An exhausted protected revision") {
        record.source_protocol_required = true; record.revision = UINT64_MAX - 1; expected = -EOVERFLOW;
    }
    encode(record, context.values[admission_key]);
    context.information.user_version = 19;
    const auto header = context.header;
    bytes output;
    const ::cls::rgw::multipart_projection_seal_request activation {19, {"run", record.revision}, true};
    CHECK(expected == invoke(multipart_seal_method, activation, output));
    if (expected) { CHECK(header.contents_equal(context.header)); return; }
    CHECK(2 == decoded_admission_revision(output));
    auto installed = decoded_admission(context.values.at(admission_key));
    CHECK(2 == installed.revision); CHECK(installed.source_protocol_required);
    rgw_bucket_dir_header active;
    auto cursor = context.header.cbegin(); decode(active, cursor);
    CHECK(active.multipart_ordered);
    context.information.user_version = 27;
    output.clear(); REQUIRE(0 == invoke(multipart_seal_method, activation, output));
    CHECK(2 == decoded_admission_revision(output));
    REQUIRE(0 == invoke(multipart_admission_transition_method,
        admission_record {.revision = 2, .owner = "run", .closed = false}));
    CHECK_FALSE(decoded_admission(context.values.at(admission_key)).closed);
}

TEST_CASE_METHOD(IndexData, "Empty reshard targets inherit ordered format before publication",
                 "[cls][multipart][activation][generation]") {
    bytes input, output;
    bool nonempty = false;
    SECTION("An empty target") {}
    SECTION("An already protected empty target") {
        REQUIRE(0 == multipart_require_protocol_method(&context, &input, &output));
    }
    SECTION("A target with multipart rows") {
        const auto name = multipart_prepare().key.name; context.values[name] = directory(name); nonempty = true;
    }
    CHECK((nonempty ? -EBUSY : 0) == multipart_require_listing_method(&context, &input, &output));
    if (nonempty) { return; }
    ::rgw_bucket_dir_header header;
    auto cursor = context.header.cbegin(); decode(header, cursor);
    CHECK(header.multipart_ordered);
    CHECK(decoded_admission(context.values.at(admission_key)).source_protocol_required);
    const auto revision = decoded_admission(context.values.at(admission_key)).revision;
    REQUIRE(0 == multipart_require_listing_method(&context, &input, &output));
    CHECK(revision == decoded_admission(context.values.at(admission_key)).revision);
}

TEST_CASE("Ordered headers fence older decoders and retain ordinary native bytes",
          "[cls][multipart][activation][wire]") {
    rgw_bucket_dir_header header;
    bytes encoded; encode(header, encoded);
    CHECK(8 == encoded.to_str()[0]); CHECK(2 == encoded.to_str()[1]);
    const auto older = [&] {
        auto cursor = encoded.cbegin();
        DECODE_START_LEGACY_COMPAT_LEN(8, 2, 2, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_NOTHROW(older());
    header.multipart_ordered = true;
    encoded.clear(); encode(header, encoded);
    CHECK_THROWS_AS(older(), ceph::buffer::error);
    auto body = encoded.to_str(); body.back() = 0;
    bytes malformed; malformed.append(body);
    auto cursor = malformed.cbegin();
    CHECK_THROWS_AS(decode(header, cursor), ceph::buffer::error);
    header.multipart_ordered = false;
    encoded.clear(); encode(header, encoded);
    header.multipart_ordered = true;
    cursor = encoded.cbegin(); decode(header, cursor);
    CHECK_FALSE(header.multipart_ordered);
}

TEST_CASE_METHOD(IndexData, "Canonical OLH replies share the published event within the reply budget",
                 "[cls][salad][olh][completion][budget]") {
    auto request = captured_link();
    request.catalog_reply = true;
    SECTION("Default bounded position-only result") {}
    SECTION("Full event when explicitly permitted") {
        REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "1M"));
    }
    bytes output;
    REQUIRE(0 == invoke(link_method, request, output));
    cls::rgw::salad::olh_completion_reply reply;
    auto cursor = output.cbegin();
    reply.decode(cursor);
    REQUIRE(cursor.end());
    CHECK(17 == reply.epoch);
    CHECK(rgw_cls_salad_source_work_state::published == reply.completion.state);
    CHECK(1 == reply.completion.event_position);
    const bool full = 64 < context.configuration->osd_max_write_op_reply_len;
    CHECK(full == reply.completion.event.has_value());
    if (reply.completion.event) {
        bytes canonical;
        encode(*reply.completion.event, canonical);
        CHECK(canonical.contents_equal(context.values.at(outbox_prefix + "0000000000000001")));
    }
    CHECK(std::ranges::none_of(context.effects, [](const auto& effect) {
        return effect.after.starts_with(outbox_prefix);
    }));
}

TEST_CASE_METHOD(IndexData, "Canonical OLH profiles reject missing work and insufficient budgets before I/O",
                 "[cls][salad][olh][completion][admission]") {
    for (const bool unlink : {false, true}) {
        for (const unsigned budget : {0u, 24u, 25u, 64u}) {
            INFO("unlink=" << unlink << " budget=" << budget);
            REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", "64"));
            auto link = captured_link();
            link.op_tag = link.salad_outbox->source.token = "admission-link-" + std::to_string(budget);
            link.key.instance = link.salad_outbox->source.object_instance = std::to_string(budget);
            if (unlink) {
                REQUIRE(0 == invoke(link_method, link));
            }
            link.catalog_reply = true;
            rgw_cls_unlink_instance_op removal;
            removal.key = link.key;
            removal.op_tag = "admission-unlink-" + std::to_string(budget);
            removal.olh_tag = link.olh_tag;
            removal.salad_outbox = link.salad_outbox;
            removal.salad_outbox->source.token = removal.op_tag;
            removal.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::unlink;
            removal.catalog_reply = true;
            REQUIRE(0 == context.configuration.set_val("osd_max_write_op_reply_len", std::to_string(budget)));
            const auto before = context.values;
            context.effects.clear();
            context.row_writes = context.header_writes = 0;
            bytes output;
            const auto status = unlink ? invoke(unlink_method, removal, output)
                                       : invoke(link_method, link, output);
            if (25 > budget) {
                CHECK(-EOPNOTSUPP == status);
                CHECK(context.effects.empty());
                CHECK(0 == context.row_writes);
                CHECK(0 == context.header_writes);
                CHECK(before == context.values);
                continue;
            }
            REQUIRE(0 == status);
            CHECK(25 == output.length());
        }
    }
    auto link = captured_link();
    link.catalog_reply = true;
    link.salad_outbox.reset();
    context.effects.clear();
    CHECK(-EINVAL == invoke(link_method, link));
    CHECK(context.effects.empty());
    rgw_cls_unlink_instance_op removal;
    removal.catalog_reply = true;
    CHECK(-EINVAL == invoke(unlink_method, removal));
    CHECK(context.effects.empty());
}
