// User CLS boundary tests: actual plugin registration, native wire and typed client.
// Controlled OMAP and exec symbols replace external effects without production seams.

#include "cls/typed_client.h"
#include "cls/typed_status_client.h"
#include "cls/typed_server.h"
#include "cls/user/cls_user_client.h"
#include "cls/user/cls_user_protocol.h"
#include "objclass/objclass.h"

#include <catch2/catch_test_macros.hpp>
#include <dlfcn.h>

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace {
using protocol = ::cls::user::list_buckets_protocol;
using completion = protocol::completion_type;
using bytes = ::ceph::buffer::list;

using mutation_protocol = ::cls::user::account_resource_add_protocol;
using mutation_view = mutation_protocol::input_type;
static_assert(::cls::status_mutation<mutation_protocol>);
extern const bytes compile_time_status_bytes;
static_assert(mutation_protocol::decode_completion(0, compile_time_status_bytes).has_value());
static_assert(mutation_protocol::decode_completion(-EIO, compile_time_status_bytes).error() == -EIO);
static_assert(!::cls::read_protocol<mutation_protocol>);
static_assert(!std::constructible_from<mutation_view, cls_user_account_resource&&, bool, uint32_t>);
static_assert(!std::constructible_from<mutation_view, const cls_user_account_resource&&, bool, uint32_t>);
template <typename Operation, typename Input>
concept can_append_mutation = requires(Operation& operation, const Input& input) {
    ::cls::append(operation, ::cls::user::add_account_resource, input);
};
static_assert(can_append_mutation<::librados::ObjectWriteOperation, mutation_view>);
static_assert(!can_append_mutation<::librados::ObjectReadOperation, mutation_view>);
static_assert(!can_append_mutation<::librados::ObjectWriteOperation, mutation_protocol::request_type>);

using resource_list = ::cls::user::account_resource_list_protocol;
struct publish_resource_list {
    void operator()(resource_list::reply_type&&) noexcept;
};
struct throwing_publication {
    void operator()(resource_list::reply_type&&);
};
struct nonvoid_publication {
    bool operator()(resource_list::reply_type&&) noexcept;
};
template <typename Request, typename Publication>
concept can_publish = requires(::librados::ObjectReadOperation& operation,
                               const Request& request, Publication publish) {
    ::cls::append_reply(operation, resource_list {}, request, publish, nullptr);
};
static_assert(can_publish<resource_list::request_type, publish_resource_list>);
static_assert(!can_publish<resource_list::request_type, throwing_publication>);
static_assert(!can_publish<resource_list::request_type, nonvoid_publication>);
static_assert(!can_publish<cls_user_account_resource_get_op, publish_resource_list>);

struct completed_page {
    void operator()(completion) const noexcept {}
};
struct throwing_completion {
    void operator()(completion) const {}
};
struct nonvoid_completion {
    bool operator()(completion) const noexcept { return true; }
};
struct wrong_completion {
    void operator()(const cls_user_get_header_ret&) const {}
};
template <typename P, typename Request, typename Callback>
concept can_append = requires(::librados::ObjectReadOperation& operation,
                              const Request& request, Callback callback) {
    ::cls::append(operation, P {}, request, std::move(callback));
};
struct derived_request : cls_user_list_buckets_op {};
static_assert(::cls::read_protocol<protocol>);
static_assert(!::cls::read_protocol<int>);
static_assert(can_append<protocol, cls_user_list_buckets_op, completed_page>);
static_assert(!can_append<protocol, derived_request, completed_page>);
static_assert(!can_append<protocol, cls_user_get_header_op, completed_page>);
static_assert(!can_append<protocol, cls_user_list_buckets_op, wrong_completion>);
static_assert(!can_append<protocol, cls_user_list_buckets_op, throwing_completion>);
static_assert(!can_append<protocol, cls_user_list_buckets_op, nonvoid_completion>);
static_assert(std::is_nothrow_move_constructible_v<completion>);
static_assert(noexcept(std::declval<::cls::detail::reply_completion<protocol, completed_page>&>()
    .handle_completion(0, std::declval<bytes&>())));

constexpr auto owning_handler = [](::cls::read_context&, const cls_user_list_buckets_op&) {
    return cls_user_list_buckets_ret {};
};
constexpr auto borrowed_handler = [](::cls::read_context&, const cls_user_list_buckets_op&)
    -> const cls_user_list_buckets_ret& {
    static const cls_user_list_buckets_ret reply;
    return reply;
};
constexpr auto wrong_reply = [](::cls::read_context&, const cls_user_list_buckets_op&) {
    return cls_user_get_header_ret {};
};
constexpr auto wrong_request = [](::cls::read_context&, const cls_user_get_header_op&) {
    return cls_user_list_buckets_ret {};
};
static_assert(::cls::read_handler<protocol, owning_handler>);
static_assert(!::cls::read_handler<protocol, borrowed_handler>);
static_assert(!::cls::read_handler<protocol, wrong_reply>);
static_assert(!::cls::read_handler<protocol, wrong_request>);

struct write_protocol {
    using request_type = protocol::request_type;
    using reply_type = protocol::reply_type;
    using wire_type = protocol::wire_type;
    using completion_type = completion;
    static constexpr auto method = ::ClsMethod<::WrTag, ::cls::user::ClassId>("write");
};
static_assert(!::cls::read_protocol<write_protocol>);
static_assert(!can_append<write_protocol, cls_user_list_buckets_op, completed_page>);

struct mutable_wire {
    static void encode_request(const cls_user_list_buckets_op&, bytes&);
    static void encode_reply(const cls_user_list_buckets_ret&, bytes&);
    static cls_user_list_buckets_op decode_request(bytes&);
    static cls_user_list_buckets_ret decode_reply(bytes&);
};
struct wrong_reply_wire : mutable_wire {
    static cls_user_list_buckets_op decode_request(const bytes&);
    static cls_user_get_header_ret decode_reply(const bytes&);
};
template <typename Wire>
struct wire_protocol {
    using request_type = protocol::request_type;
    using reply_type = protocol::reply_type;
    using completion_type = completion;
    using wire_type = Wire;
    static constexpr auto method = protocol::method;
};
static_assert(::cls::read_protocol<wire_protocol<protocol::wire_type>>);
static_assert(std::same_as<::cls::protocol_input_t<wire_protocol<protocol::wire_type>>,
                           protocol::request_type>);
struct incomplete_input;
struct incomplete_input_protocol : wire_protocol<protocol::wire_type> {
    using input_type = incomplete_input;
};
struct const_input_protocol : wire_protocol<protocol::wire_type> {
    using input_type = const protocol::request_type;
};
static_assert(!::cls::read_protocol<incomplete_input_protocol>);
static_assert(!::cls::read_protocol<const_input_protocol>);
static_assert(!::cls::read_protocol<wire_protocol<mutable_wire>>);
static_assert(!::cls::read_protocol<wire_protocol<wrong_reply_wire>>);

struct forwarded_wire {
    static constexpr auto encode_request = &protocol::wire_type::encode_request;
    static constexpr auto encode_reply = &protocol::wire_type::encode_reply;
    static constexpr auto decode_request = &protocol::wire_type::decode_request;
};

struct staged_call {
    std::string cls;
    std::string method;
    bytes input;
    std::unique_ptr<::librados::ObjectOperationCompletion> callback;
};
staged_call staged;
::cls_method_cxx_call_t list_method = nullptr;
int list_flags = 0;
::cls_method_cxx_call_t account_add_method = nullptr;
::cls_method_cxx_call_t account_get_method = nullptr;
::cls_method_cxx_call_t account_list_method = nullptr;
::cls_method_cxx_call_t account_remove_method = nullptr;
int account_add_flags = 0;

struct omap_reader {
    std::map<std::string, bytes> rows;
    bytes header;
    uint64_t requested = 0;
    unsigned calls = 0;
    int status = 0;
    int header_read_status = 0;
    int row_write_status = 0;
    int header_write_status = 0;
    unsigned header_reads = 0;
    unsigned row_writes = 0;
    int row_remove_status = 0;
    unsigned row_removes = 0;
    unsigned header_writes = 0;
};

class UserProtocol {
    std::unique_ptr<void, int (*)(void *) noexcept> plugin {nullptr, &::dlclose};

protected:
    omap_reader storage;

public:
    UserProtocol() {
        const auto override_path = std::getenv("CLS_USER_TEST_PLUGIN");
        plugin.reset(::dlopen(override_path ? override_path : CLS_USER_PLUGIN_PATH, RTLD_LAZY | RTLD_LOCAL));
        if (!plugin) { FAIL(::dlerror()); }
        const auto initialize = reinterpret_cast<void (*)()>(::dlsym(plugin.get(), "__cls_init"));
        if (!initialize) { FAIL(::dlerror()); }
        list_method = nullptr;
        account_add_method = nullptr;
        initialize();
        REQUIRE(list_method != nullptr);
        REQUIRE(list_flags == CLS_METHOD_RD);
        REQUIRE(account_add_method != nullptr);
        REQUIRE(account_get_method != nullptr);
        REQUIRE(account_list_method != nullptr);
        REQUIRE(account_remove_method != nullptr);
        REQUIRE(account_add_flags == (CLS_METHOD_RD | CLS_METHOD_WR));
    }

    ~UserProtocol() {
        staged = {};
        list_method = nullptr;
        account_add_method = nullptr;
        account_get_method = nullptr;
        account_list_method = nullptr;
        account_remove_method = nullptr;
    }

protected:
    void add(const std::string& key) {
        cls_user_bucket_entry entry;
        entry.bucket.name = key;
        entry.bucket.bucket_id = "id/" + key;
        entry.creation_time = ::ceph::real_time {};
        encode(entry, storage.rows[key]);
    }

    completion page(const int maximum, const std::string& marker = {},
                    const std::string& end_marker = {}) {
        cls_user_list_buckets_op request;
        request.marker = marker;
        request.end_marker = end_marker;
        request.max_entries = maximum;
        std::optional<completion> completed;
        ::librados::ObjectReadOperation operation;
        ::cls::append(operation, ::cls::user::list_buckets, request,
            [&completed](completion result) noexcept { completed.emplace(std::move(result)); });
        bytes output;
        const int status = list_method(&storage, &staged.input, &output);
        auto callback = std::move(staged.callback);
        callback->handle_completion(status, output);
        output.clear();
        return std::move(*completed);
    }

    int mutate(const cls_user_account_resource& entry, const bool exclusive,
               const uint32_t limit) {
        ::librados::ObjectWriteOperation operation;
        cls_user_account_resource_add(operation, entry, exclusive, limit);
        CHECK(staged.cls == "user");
        CHECK(staged.method == "account_resource_add");
        CHECK_FALSE(staged.callback);
        bytes output;
        const int status = account_add_method(&storage, &staged.input, &output);
        CHECK(output.length() == 0);
        return status;
    }

    int complete_account(const ::cls_method_cxx_call_t method) {
        bytes output;
        const int status = method(&storage, &staged.input, &output);
        auto callback = std::move(staged.callback);
        callback->handle_completion(status, output);
        output.clear();
        return status;
    }

    void set_count(const uint32_t count) {
        cls_user_account_header header;
        header.count = count;
        storage.header.clear();
        encode(header, storage.header);
    }

    uint32_t count() const {
        cls_user_account_header header;
        auto cursor = storage.header.cbegin();
        decode(header, cursor);
        return header.count;
    }
};

TEST_CASE_METHOD(UserProtocol, "UserProtocol.request_wire_order_and_v1_compatibility", "[cls][protocol]") {
    cls_user_list_buckets_op request;
    request.marker = "first";
    request.end_marker = "last";
    request.max_entries = 17;
    bytes legacy;
    {
        ENCODE_START(2, 1, legacy);
        encode(request.marker, legacy);
        encode(request.max_entries, legacy);
        encode(request.end_marker, legacy);
        ENCODE_FINISH(legacy);
    }
    bytes typed;
    protocol::wire_type::encode_request(request, typed);
    CHECK(typed.contents_equal(legacy));

    bytes v1;
    {
        ENCODE_START(1, 1, v1);
        encode(request.marker, v1);
        encode(request.max_entries, v1);
        ENCODE_FINISH(v1);
    }
    const auto decoded = protocol::wire_type::decode_request(v1);
    CHECK(decoded.marker == request.marker);
    CHECK(decoded.max_entries == request.max_entries);
    CHECK(decoded.end_marker.empty());
    add("middle");
    bytes output;
    CHECK(list_method(&storage, &v1, &output) == 0);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.reply_preserves_legacy_list_frames_and_owns_data", "[cls][protocol]") {
    add("bucket");
    auto result = page(1);
    REQUIRE(result);
    REQUIRE(result->entries.size() == 1);
    CHECK(result->entries.front().bucket.name == "bucket");
    CHECK(result->entries.front().bucket.bucket_id == "id/bucket");
    CHECK(staged.cls == "user");
    CHECK(staged.method == "list_buckets");
    const std::list<cls_user_bucket_entry> legacy_entries {
        result->entries.begin(), result->entries.end()};
    bytes legacy;
    ENCODE_START(1, 1, legacy);
    encode(legacy_entries, legacy);
    encode(result->marker, legacy);
    encode(result->truncated, legacy);
    ENCODE_FINISH(legacy);
    bytes typed;
    protocol::wire_type::encode_reply(*result, typed);
    CHECK(typed.contents_equal(legacy));
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.scan_markers_survive_corrupt_rows_and_exclusive_bounds", "[cls][protocol]") {
    add("a");
    storage.rows["b"].append("bad");
    storage.rows["c"].append("bad");
    add("d");
    const auto first = page(1);
    REQUIRE(first);
    REQUIRE(first->entries.size() == 1);
    CHECK(first->entries.front().bucket.name == "a");
    CHECK(first->marker == "a");
    CHECK(first->truncated);
    const auto skipped = page(2, first->marker);
    REQUIRE(skipped);
    CHECK(skipped->entries.empty());
    CHECK(skipped->marker == "c");
    CHECK(skipped->truncated);
    const auto last = page(2, skipped->marker);
    REQUIRE(last);
    REQUIRE(last->entries.size() == 1);
    CHECK(last->entries.front().bucket.name == "d");
    CHECK_FALSE(last->truncated);
    CHECK(last->marker.empty());
    const auto bounded = page(3, "a", "d");
    REQUIRE(bounded);
    CHECK(bounded->entries.empty());
    CHECK_FALSE(bounded->truncated);
    CHECK(bounded->marker.empty());
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.native_zero_negative_and_capped_limits_are_unchanged", "[cls][protocol]") {
    for (unsigned i = 0; i < 1002; ++i) {
        add("key/" + std::to_string(i));
    }
    const auto empty = page(0);
    REQUIRE(empty);
    CHECK(storage.requested == 0);
    CHECK(empty->entries.empty());
    CHECK(empty->truncated);
    CHECK(empty->marker.empty());
    for (const int maximum : {1000, 1001, -1}) {
        const auto capped = page(maximum);
        REQUIRE(capped);
        CHECK(storage.requested == 1000);
        CHECK(capped->entries.size() == 1000);
        CHECK(capped->truncated);
        CHECK_FALSE(capped->marker.empty());
    }
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.malformed_request_never_reads_storage_or_publishes_reply", "[cls][protocol]") {
    bytes input;
    bytes output;
    output.append("unchanged");
    CHECK(list_method(&storage, &input, &output) == -EINVAL);
    CHECK(storage.calls == 0);
    CHECK(output.to_str() == "unchanged");
    for (const int status : {-ENOENT, -EIO, -ECANCELED}) {
        storage.status = status;
        const auto failed = page(3);
        REQUIRE_FALSE(failed);
        CHECK(failed.error() == status);
    }
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.completion_is_atomic_and_reply_bytes_do_not_escape", "[cls][protocol]") {
    add("owned");
    cls_user_list_buckets_ret reply;
    auto cursor = storage.rows["owned"].cbegin();
    reply.entries.emplace_back().decode(cursor);
    reply.marker = "scan/owned";
    reply.truncated = true;
    bytes encoded;
    protocol::wire_type::encode_reply(reply, encoded);
    std::optional<completion> result;
    unsigned calls = 0;
    int observed_token = 0;
    auto callback = [&result, &calls, &observed_token, token = std::make_unique<int>(7)]
        (completion page) noexcept {
        observed_token = *token;
        ++calls;
        result.emplace(std::move(page));
    };
    ::cls::detail::reply_completion<protocol, decltype(callback)> decoder {std::move(callback)};
    // Truncate after a complete row, before the rest of the reply completes.
    bytes partial;
    partial.substr_of(encoded, 0, encoded.length() - 1);
    decoder.handle_completion(0, partial);
    CHECK(observed_token == 7);
    REQUIRE(result.has_value());
    REQUIRE_FALSE(*result);
    CHECK(result->error() == -EIO);
    CHECK(calls == 1);
    encoded.append("trailing bytes accepted by the native decoder");
    decoder.handle_completion(0, encoded);
    CHECK(observed_token == 7);
    encoded.clear();
    REQUIRE(*result);
    CHECK(result->value().entries.front().bucket.name == "owned");
    CHECK(result->value().marker == "scan/owned");
    CHECK(calls == 2);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.append_owns_callback_and_encodes_request_synchronously", "[cls][protocol]") {
    std::optional<completion> completed;
    int observed_token = 0;
    ::librados::ObjectReadOperation operation;
    {
        cls_user_list_buckets_op request;
        request.marker = "start";
        request.max_entries = 3;
        ::cls::append(operation, ::cls::user::list_buckets, request,
            [&completed, &observed_token, token = std::make_unique<int>(9)](completion result) noexcept {
                observed_token = *token;
                completed.emplace(std::move(result));
            });
        request.marker = "changed";
    }
    CHECK(protocol::wire_type::decode_request(staged.input).marker == "start");
    CHECK_FALSE(completed.has_value());
    bytes ignored;
    staged.callback->handle_completion(-EACCES, ignored);
    CHECK(observed_token == 9);
    REQUIRE(completed.has_value());
    REQUIRE_FALSE(*completed);
    CHECK(completed->error() == -EACCES);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.allocation_failure_is_delivered_without_unwinding_completion", "[cls][protocol]") {
    struct allocation_failure_wire : forwarded_wire {
        static cls_user_list_buckets_ret decode_reply(const bytes&) { throw std::bad_alloc {}; }
    };
    std::optional<completion> completed;
    unsigned calls = 0;
    ::librados::ObjectReadOperation operation;
    ::cls::append(operation, wire_protocol<allocation_failure_wire> {},
        cls_user_list_buckets_op {}, [&completed, &calls](completion result) noexcept {
            ++calls;
            completed.emplace(std::move(result));
        });
    bytes output;
    CHECK_NOTHROW(staged.callback->handle_completion(0, output));
    REQUIRE(completed.has_value());
    REQUIRE_FALSE(*completed);
    CHECK(completed->error() == -ENOMEM);
    CHECK(calls == 1);
    // A native failure bypasses the decoder and retains its own status.
    CHECK_NOTHROW(staged.callback->handle_completion(-EACCES, output));
    CHECK(completed->error() == -EACCES);
    CHECK(calls == 2);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.unexpected_decode_exceptions_are_delivered_as_io_failure", "[cls][protocol]") {
    struct standard_failure_wire : forwarded_wire {
        static cls_user_list_buckets_ret decode_reply(const bytes&) {
            throw std::runtime_error {"unexpected decode failure"};
        }
    };
    struct nonstandard_failure_wire : forwarded_wire {
        static cls_user_list_buckets_ret decode_reply(const bytes&) { throw 7; }
    };
    bytes output;
    unsigned calls = 0;
    int status = 0;
    auto callback = [&calls, &status](completion result) noexcept {
        ++calls;
        status = result ? 0 : result.error();
    };
    ::cls::detail::reply_completion<wire_protocol<standard_failure_wire>, decltype(callback)>
        standard_decoder {callback};
    CHECK_NOTHROW(standard_decoder.handle_completion(0, output));
    CHECK(status == -EIO);
    CHECK(calls == 1);
    ::cls::detail::reply_completion<wire_protocol<nonstandard_failure_wire>, decltype(callback)>
        nonstandard_decoder {callback};
    CHECK_NOTHROW(nonstandard_decoder.handle_completion(0, output));
    CHECK(status == -EIO);
    CHECK(calls == 2);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.reply_construction_failure_is_contained_before_publication", "[cls][protocol]") {
    struct reply {
        reply() = default;
        reply(reply&&) { throw std::bad_alloc {}; }
    };
    struct move_failure_wire {
        static void encode_request(const cls_user_list_buckets_op&, bytes&);
        static void encode_reply(const reply&, bytes&);
        static cls_user_list_buckets_op decode_request(const bytes&);
        static reply decode_reply(const bytes&) { return {}; }
    };
    struct move_failure_protocol : wire_protocol<move_failure_wire> {
        using reply_type = reply;
        using completion_type = std::expected<reply, int>;
    };
    static_assert(::cls::read_protocol<move_failure_protocol>);
    static_assert(!std::is_nothrow_move_constructible_v<move_failure_protocol::completion_type>);
    unsigned calls = 0;
    int status = 0;
    auto callback = [&calls, &status](const move_failure_protocol::completion_type& result) noexcept {
        ++calls;
        status = result ? 0 : result.error();
    };
    ::cls::detail::reply_completion<move_failure_protocol, decltype(callback)> decoder {callback};
    bytes output;
    CHECK_NOTHROW(decoder.handle_completion(0, output));
    CHECK(status == -ENOMEM);
    CHECK(calls == 1);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.legacy_helper_preserves_outputs_on_failed_decode", "[cls][protocol]") {
    std::vector<cls_user_bucket_entry> entries(1);
    entries.front().bucket.name = "original";
    std::string marker = "original";
    bool truncated = true;
    int status = 0;
    ::librados::ObjectReadOperation operation;
    cls_user_bucket_list(operation, {}, {}, 3, entries, &marker, &truncated, &status);
    bytes invalid;
    staged.callback->handle_completion(0, invalid);
    CHECK(status == -EIO);
    REQUIRE(entries.size() == 1);
    CHECK(entries.front().bucket.name == "original");
    CHECK(marker == "original");
    CHECK(truncated);
    add("replacement");
    bytes output;
    REQUIRE(list_method(&storage, &staged.input, &output) == 0);
    staged.callback->handle_completion(0, output);
    CHECK(status == 0);
    REQUIRE(entries.size() == 1);
    CHECK(entries.front().bucket.name == "replacement");
    CHECK(marker.empty());
    CHECK_FALSE(truncated);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_wire_matches_native_resource_envelope", "[cls][protocol]") {
    for (const auto size : {0u, 2u, 128u, 4096u}) {
        cls_user_account_resource entry;
        entry.name.assign(size, 'N');
        entry.path.assign(size, 'P');
        entry.metadata.push_back(::ceph::buffer::copy("\0\xff", 2));
        entry.metadata.push_back(::ceph::buffer::copy("opaque", 6));
        for (const bool exclusive : {false, true}) {
            ::librados::ObjectWriteOperation operation;
            cls_user_account_resource_add(operation, entry, exclusive, 0x12345678);
            cls_user_account_resource_add_op legacy {entry, exclusive, 0x12345678};
            bytes expected;
            encode(legacy, expected);
            CHECK(staged.input.contents_equal(expected));
            CHECK(staged.method == "account_resource_add");
        }
    }
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.resource_get_keeps_native_identity_and_owning_metadata", "[cls][protocol]") {
    cls_user_account_resource offered;
    offered.name = "Alice";
    offered.path = "/team/";
    offered.metadata.append("opaque");
    REQUIRE(mutate(offered, false, 7) == 0);
    cls_user_account_resource destination;
    int status = 17;
    ::librados::ObjectReadOperation operation;
    cls_user_account_resource_get(operation, "ALICE", destination, &status);
    bytes expected;
    cls_user_account_resource_get_op {"ALICE"}.encode(expected);
    CHECK(staged.input.contents_equal(expected));
    CHECK(staged.method == "account_resource_get");
    REQUIRE(complete_account(account_get_method) == 0);
    storage.rows.clear();
    CHECK(status == 0);
    CHECK(destination.name == "Alice");
    CHECK(destination.path == "/team/");
    CHECK(destination.metadata.to_str() == "opaque");
    cls_user_account_resource_get(operation, "missing", destination, &status);
    CHECK(complete_account(account_get_method) == -ENOENT);
    CHECK(status == -ENOENT);
    CHECK(destination.name == "Alice");
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.borrowed_name_inputs_match_native_frames_and_decode_owning_requests", "[cls][protocol]") {
    using get = ::cls::user::account_resource_get_protocol;
    using erase = ::cls::user::account_resource_remove_protocol;
    static_assert(::cls::status_mutation<erase>);
    static_assert(std::same_as<::cls::protocol_input_t<get>, std::string_view>);
    static_assert(std::same_as<get::request_type, cls_user_account_resource_get_op>);
    for (const std::string& name : {std::string {}, std::string {"Alice"},
                                   std::string {"A\0b", 3}, std::string(4096, 'N')}) {
        bytes input, expected;
        get::wire_type::encode_request(std::string_view {name}, input);
        get::request_type {name}.encode(expected);
        CHECK(input.contents_equal(expected));
        auto owned_get = get::wire_type::decode_request(input);
        input.clear();
        expected.clear();
        erase::wire_type::encode_request(std::string_view {name}, input);
        erase::request_type {name}.encode(expected);
        CHECK(input.contents_equal(expected));
        auto owned_remove = erase::wire_type::decode_request(input);
        input.clear();
        CHECK(owned_get.name == name);
        CHECK(owned_remove.name == name);
    }
    std::string source = "original";
    ::librados::ObjectWriteOperation operation;
    cls_user_account_resource_rm(operation, source);
    source.clear();
    CHECK(erase::wire_type::decode_request(staged.input).name == "original");
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.account_remove_keeps_native_identity_missing_and_count_rules", "[cls][protocol]") {
    cls_user_account_resource resource;
    resource.name = "Alice";
    REQUIRE(mutate(resource, false, 7) == 0);
    ::librados::ObjectWriteOperation operation;
    cls_user_account_resource_rm(operation, "ALICE");
    CHECK(staged.method == "account_resource_rm");
    bytes output;
    CHECK(account_remove_method(&storage, &staged.input, &output) == 0);
    CHECK(storage.rows.empty());
    CHECK(count() == 0);
    const auto reads = storage.header_reads;
    cls_user_account_resource_rm(operation, "missing");
    CHECK(account_remove_method(&storage, &staged.input, &output) == -ENOENT);
    CHECK(storage.header_reads == reads);
    REQUIRE(mutate(resource, false, 7) == 0);
    set_count(0);
    cls_user_account_resource_rm(operation, "Alice");
    CHECK(account_remove_method(&storage, &staged.input, &output) == 0);
    CHECK(count() == 0);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.account_remove_failure_order_remains_native_not_a_wire_transaction", "[cls][protocol]") {
    cls_user_account_resource resource;
    resource.name = "Alice";
    REQUIRE(mutate(resource, false, 7) == 0);
    ::librados::ObjectWriteOperation operation;
    bytes output;
    storage.row_remove_status = -ENOSPC;
    const auto reads = storage.header_reads;
    cls_user_account_resource_rm(operation, "Alice");
    CHECK(account_remove_method(&storage, &staged.input, &output) == -ENOSPC);
    CHECK(storage.header_reads == reads);
    CHECK(storage.rows.contains("alice"));
    storage.row_remove_status = 0;
    storage.header_read_status = -EIO;
    const auto writes = storage.header_writes;
    CHECK(account_remove_method(&storage, &staged.input, &output) == -EIO);
    CHECK(storage.header_writes == writes);
    // This raw effect harness does not emulate OSD transaction rollback.
    CHECK_FALSE(storage.rows.contains("alice"));
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.resource_list_marker_tracks_scanned_rows_including_filtered_rows", "[cls][protocol]") {
    for (const std::string_view name : {"Alice", "Bob", "Carol"}) {
        cls_user_account_resource entry;
        entry.name = name;
        entry.path = name == "Alice" ? "/other/" : "/team/";
        REQUIRE(mutate(entry, false, 7) == 0);
    }
    std::vector<cls_user_account_resource> entries;
    std::string marker;
    bool truncated = false;
    int status = 17;
    ::librados::ObjectReadOperation operation;
    cls_user_account_resource_list(operation, {}, "/team/", 1, entries, &truncated, &marker, &status);
    CHECK(staged.method == "account_resource_list");
    REQUIRE(complete_account(account_list_method) == 0);
    CHECK(status == 0);
    CHECK(entries.empty());
    CHECK(truncated);
    CHECK(marker == "alice");
    cls_user_account_resource_list(operation, marker, "/team/", 1, entries, &truncated, &marker, &status);
    REQUIRE(complete_account(account_list_method) == 0);
    REQUIRE(entries.size() == 1);
    CHECK(entries.front().name == "Bob");
    CHECK(truncated);
    CHECK(marker == "bob");
    cls_user_account_resource_list(operation, marker, "/team/", 1, entries, &truncated, &marker, &status);
    REQUIRE(complete_account(account_list_method) == 0);
    REQUIRE(entries.size() == 1);
    CHECK(entries.front().name == "Carol");
    CHECK_FALSE(truncated);
    CHECK(marker == "carol");
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.resource_reads_preserve_destinations_on_backend_and_decode_failure", "[cls][protocol]") {
    cls_user_account_resource destination;
    destination.name = "original";
    std::vector<cls_user_account_resource> entries {destination};
    std::string marker = "original";
    bool truncated = true;
    int status = 17;
    ::librados::ObjectReadOperation operation;
    storage.status = -EAGAIN;
    cls_user_account_resource_get(operation, "missing", destination, &status);
    CHECK(complete_account(account_get_method) == -EAGAIN);
    CHECK(status == -EAGAIN);
    CHECK(destination.name == "original");
    storage.status = 0;
    for (const bool malformed : {false, true}) {
        cls_user_account_resource_list(operation, {}, {}, 7, entries, &truncated, &marker, &status);
        cls_user_account_resource_list_ret offered;
        offered.entries.emplace_back().name = "replacement";
        bytes full, payload;
        offered.encode(full);
        if (malformed) {
            payload.substr_of(full, 0, full.length() - 1);
        }
        auto callback = std::move(staged.callback);
        callback->handle_completion(malformed ? 0 : -ECANCELED, payload);
        CHECK(status == (malformed ? -EIO : -ECANCELED));
        REQUIRE(entries.size() == 1);
        CHECK(entries.front().name == "original");
        CHECK(marker == "original");
        CHECK(truncated);
    }
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.resource_list_keeps_zero_capacity_and_native_cap_with_optional_outputs", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "one";
    REQUIRE(mutate(entry, false, 7) == 0);
    std::vector<cls_user_account_resource> entries;
    std::string marker;
    bool truncated = false;
    int status = 17;
    ::librados::ObjectReadOperation operation;
    cls_user_account_resource_list(operation, {}, {}, 0, entries, &truncated, &marker, &status);
    REQUIRE(complete_account(account_list_method) == 0);
    CHECK(storage.requested == 0);
    CHECK(entries.empty());
    CHECK(truncated);
    CHECK(marker.empty());
    cls_user_account_resource_list(operation, {}, {}, 1001, entries, nullptr, nullptr, nullptr);
    REQUIRE(complete_account(account_list_method) == 0);
    CHECK(storage.requested == 1000);
    REQUIRE(entries.size() == 1);
    CHECK(entries.front().name == "one");
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.borrowed_mutation_decodes_to_an_independent_owning_request", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "owned";
    entry.path = "/team/";
    entry.metadata.append("opaque");
    ::librados::ObjectWriteOperation operation;
    ::cls::append(operation, ::cls::user::add_account_resource, mutation_view {entry, true, 17});
    auto owned = mutation_protocol::wire_type::decode_request(staged.input);
    entry = {};
    staged.input.clear();
    CHECK(owned.entry.name == "owned");
    CHECK(owned.entry.path == "/team/");
    CHECK(owned.entry.metadata.to_str() == "opaque");
    CHECK(owned.exclusive);
    CHECK(owned.limit == 17);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.status_only_completion_preserves_errors_without_decoding_payload", "[cls][protocol]") {
    bytes ignored;
    ignored.append("not a reply frame");
    for (const int status : {0, 1, -EINVAL, -EEXIST, -EDQUOT, -EIO, -ENOMEM}) {
        const auto result = mutation_protocol::decode_completion(status, ignored);
        CHECK(result.has_value() == (status >= 0));
        if (!result) {
            CHECK(result.error() == status);
        }
    }
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_input_outlives_source_and_preserves_fragment_payloads", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "Resource";
    entry.path = "/team/";
    for (unsigned index = 0; index < 16; ++index) {
        entry.metadata.push_back(::ceph::buffer::copy("\0\xff opaque", 9));
    }
    bytes original_metadata = entry.metadata;
    ::librados::ObjectWriteOperation operation;
    cls_user_account_resource_add(operation, entry, false, 1);
    for (const auto& fragment : entry.metadata.buffers()) {
        const auto shared = std::ranges::find_if(staged.input.buffers(), [&](const auto& output) {
            return output.c_str() == fragment.c_str() && output.length() == fragment.length();
        });
        CHECK(shared != staged.input.buffers().end());
    }
    entry = {};
    bytes output;
    REQUIRE(account_add_method(&storage, &staged.input, &output) == 0);
    cls_user_account_resource stored;
    auto cursor = storage.rows.at("resource").cbegin();
    decode(stored, cursor);
    CHECK(stored.name == "Resource");
    CHECK(stored.path == "/team/");
    CHECK(stored.metadata.contents_equal(original_metadata));
    CHECK(count() == 1);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_overwrites_case_insensitive_identity_without_header_read", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "ALIce";
    entry.path = "/original/";
    REQUIRE(mutate(entry, false, 1) == 0);
    REQUIRE(count() == 1);
    entry.name = "alice";
    entry.path = "/updated/";
    storage.header_read_status = -EIO;
    REQUIRE(mutate(entry, false, 0) == 0);
    CHECK(storage.rows.size() == 1);
    CHECK(storage.header_reads == 1);
    CHECK(storage.header_writes == 1);
    CHECK(count() == 1);
    cls_user_account_resource stored;
    auto cursor = storage.rows.at("alice").cbegin();
    decode(stored, cursor);
    CHECK(stored.name == "alice");
    CHECK(stored.path == "/updated/");
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_preserves_exclusive_and_quota_statuses", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "name";
    CHECK(mutate(entry, false, 0) == -EUSERS);
    CHECK(storage.rows.empty());
    REQUIRE(mutate(entry, true, 1) == 0);
    CHECK(mutate(entry, true, 0) == -EEXIST);
    entry.name = "another";
    CHECK(mutate(entry, false, 1) == -EUSERS);
    CHECK(count() == 1);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_preserves_native_storage_errors", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "name";
    for (auto failure : {&omap_reader::status, &omap_reader::header_read_status,
                         &omap_reader::row_write_status, &omap_reader::header_write_status}) {
        storage = {};
        storage.*failure = -EACCES;
        CHECK(mutate(entry, false, 1) == -EACCES);
    }
    // The controlled context exposes staged effects, not an OSD commit. The
    // late header error follows the row write and must still reach the caller.
    CHECK(storage.row_writes == 1);
    CHECK(storage.header_writes == 1);
    storage = {};
    storage.header.append("bad");
    CHECK(mutate(entry, false, 1) == -EIO);
    CHECK(storage.row_writes == 0);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_count_increment_does_not_overflow", "[cls][protocol]") {
    cls_user_account_resource entry;
    entry.name = "last";
    constexpr auto maximum = std::numeric_limits<uint32_t>::max();
    set_count(maximum - 1);
    REQUIRE(mutate(entry, false, maximum) == 0);
    CHECK(count() == maximum);
    entry.name = "too-many";
    CHECK(mutate(entry, false, maximum) == -EUSERS);
    CHECK(count() == maximum);
}

TEST_CASE_METHOD(UserProtocol, "UserProtocol.mutation_preserves_native_frame_compatibility_and_decode_errors", "[cls][protocol]") {
    cls_user_account_resource_add_op owner;
    owner.entry.name = "future";
    owner.limit = 1;
    bytes future;
    {
        ENCODE_START(2, 1, future);
        encode(owner.entry, future);
        encode(owner.exclusive, future);
        encode(owner.limit, future);
        future.append("future fields");
        ENCODE_FINISH(future);
    }
    future.append("native trailing bytes");
    bytes output;
    REQUIRE(account_add_method(&storage, &future, &output) == 0);
    CHECK(count() == 1);
    bytes invalid;
    CHECK(account_add_method(&storage, &invalid, &output) == -EINVAL);
    CHECK(storage.row_writes == 1);
}
} // namespace

// The plugin's ordinary registration ABI supplies the handler under test.
int cls_register(const char *name, cls_handle_t *handle) {
    CHECK((name && std::string_view {name} == "user"));
    *handle = nullptr;
    return 0;
}
int cls_log(int, const char *, ...) { return 0; }

namespace detail {
int cls_register_cxx_method_impl(cls_handle_t, const char *method, const int flags,
                                cls_method_cxx_call_t handler, cls_method_handle_t *handle) {
    if (std::string_view {method} == "list_buckets") {
        list_method = handler;
        list_flags = flags;
    }
    if (std::string_view {method} == "account_resource_add") {
        account_add_method = handler;
        account_add_flags = flags;
    }
    if (std::string_view {method} == "account_resource_get") {
        CHECK(flags == CLS_METHOD_RD);
        account_get_method = handler;
    }
    if (std::string_view {method} == "account_resource_list") {
        CHECK(flags == CLS_METHOD_RD);
        account_list_method = handler;
    }
    if (std::string_view {method} == "account_resource_rm") {
        CHECK(flags == (CLS_METHOD_RD | CLS_METHOD_WR));
        account_remove_method = handler;
    }
    *handle = nullptr;
    return 0;
}
} // namespace detail

int cls_cxx_map_get_vals(cls_method_context_t context, const std::string& start_after,
                        const std::string& prefix, const uint64_t maximum,
                        std::map<std::string, bytes> *rows, bool *more) {
    auto& storage = *static_cast<omap_reader *>(context);
    ++storage.calls;
    storage.requested = maximum;
    CHECK(prefix.empty());
    if (storage.status < 0) {
        return storage.status;
    }
    auto cursor = storage.rows.upper_bound(start_after);
    for (uint64_t count = 0; count < maximum && cursor != storage.rows.end(); ++count, ++cursor) {
        rows->insert(*cursor);
    }
    *more = cursor != storage.rows.end();
    return 0;
}

extern "C" void CLS_USER_EXEC_WRAPPER(::librados::ObjectOperation *, const char *class_name,
                                     const char *method, bytes& input,
                                     ::librados::ObjectOperationCompletion *callback) {
    CHECK_FALSE(staged.callback);
    staged = {class_name, method, input,
              std::unique_ptr<::librados::ObjectOperationCompletion> {callback}};
}

extern "C" void CLS_USER_WRITE_EXEC_WRAPPER(::librados::ObjectOperation *, const char *class_name,
                                            const char *method, bytes& input) {
    CHECK_FALSE(staged.callback);
    staged = {class_name, method, input, {}};
}

int cls_cxx_map_get_val(cls_method_context_t context, const std::string& key, bytes *value) {
    auto& storage = *static_cast<omap_reader *>(context);
    if (storage.status < 0) { return storage.status; }
    const auto row = storage.rows.find(key);
    if (row == storage.rows.end()) { return -ENOENT; }
    *value = row->second;
    return 0;
}

int cls_cxx_map_read_header(cls_method_context_t context, bytes *value) {
    auto& storage = *static_cast<omap_reader *>(context);
    ++storage.header_reads;
    if (storage.header_read_status < 0) { return storage.header_read_status; }
    *value = storage.header;
    return 0;
}

int cls_cxx_map_set_val(cls_method_context_t context, const std::string& key, bytes *value) {
    auto& storage = *static_cast<omap_reader *>(context);
    ++storage.row_writes;
    if (storage.row_write_status < 0) { return storage.row_write_status; }
    storage.rows[key] = *value;
    return 0;
}

int cls_cxx_map_remove_key(cls_method_context_t context, const std::string& key) {
    auto& storage = *static_cast<omap_reader *>(context);
    ++storage.row_removes;
    if (storage.row_remove_status < 0) { return storage.row_remove_status; }
    storage.rows.erase(key);
    return 0;
}

int cls_cxx_map_write_header(cls_method_context_t context, bytes *value) {
    auto& storage = *static_cast<omap_reader *>(context);
    ++storage.header_writes;
    if (storage.header_write_status < 0) { return storage.header_write_status; }
    storage.header = *value;
    return 0;
}
