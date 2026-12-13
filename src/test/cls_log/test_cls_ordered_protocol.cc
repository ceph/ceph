// Ordered CLS boundary tests: actual plugins, native wire and staged clients.
// Controlled OMAP effects preserve native time/cursor policy without an OSD.
#include "cls/log/cls_log_protocol.h"
#include "cls/log/cls_log_client.h"
#include "cls/timeindex/cls_timeindex_protocol.h"
#include "cls/timeindex/cls_timeindex_client.h"
#include "cls/typed_client.h"
#include "objclass/objclass.h"
#include <catch2/catch_test_macros.hpp>
#include <optional>
#include <chrono>
#include <cstdlib>
#include <dlfcn.h>
#include <cstdio>
#include <iterator>
#include <string_view>
#include <map>
#include <memory>
#include <string>

namespace {
using bytes = ::ceph::buffer::list;
using log_profile = ::cls::log::list_protocol;
using time_profile = ::cls::timeindex::list_protocol;
using rows = std::map<std::string, bytes>;
struct storage { rows values; bytes header; uint64_t requested = 0; int failure = 0; };
std::string registering_class;
std::map<std::string, ::cls_method_cxx_call_t> methods;
std::unique_ptr<::librados::ObjectOperationCompletion> callback;
bytes staged;
std::string staged_class, staged_method;
} // namespace

int cls_register(const char *name, cls_handle_t *handle) {
    registering_class = name;
    *handle = nullptr;
    return 0;
}
int cls_log(int, const char *, ...) { return 0; }
namespace detail {
int cls_register_cxx_method_impl(cls_handle_t, const char *name, const int flags,
                                 cls_method_cxx_call_t handler, cls_method_handle_t *handle) {
    if (std::string_view {name} == "list" || std::string_view {name} == "info") {
        CHECK(flags == CLS_METHOD_RD);
        methods[registering_class + '/' + name] = handler;
    }
    *handle = nullptr;
    return 0;
}
}
int cls_cxx_map_get_vals(cls_method_context_t context, const std::string& after,
                         const std::string& prefix, const uint64_t maximum,
                         rows *output, bool *more) {
    auto& source = *static_cast<storage *>(context);
    source.requested = maximum;
    if (source.failure < 0) { return source.failure; }
    auto it = source.values.upper_bound(after);
    if (prefix > after) { it = source.values.lower_bound(prefix); }
    for (; it != source.values.end() && it->first.starts_with(prefix); ++it) {
        if (output->size() >= maximum) { break; }
        output->insert(*it);
    }
    *more = it != source.values.end() && it->first.starts_with(prefix);
    return 0;
}
int cls_cxx_map_read_header(cls_method_context_t context, bytes *output) {
    auto& source = *static_cast<storage *>(context);
    if (source.failure < 0) { return source.failure; }
    *output = source.header;
    return 0;
}
extern "C" void CLS_ORDERED_EXEC_WRAPPER(
    ::librados::ObjectOperation *, const char *cls, const char *method, bytes& input,
    ::librados::ObjectOperationCompletion *completion) {
    callback.reset(completion);
    staged = input;
    staged_class = cls;
    staged_method = method;
}

extern "C" void CLS_ORDERED_WRITE_EXEC_WRAPPER(
    ::librados::ObjectOperation *, const char *cls, const char *method, bytes& input) {
    CHECK_FALSE(callback);
    staged = input;
    staged_class = cls;
    staged_method = method;
}

namespace {
std::string key(const unsigned second) {
    char text[40];
    std::snprintf(text, sizeof(text), "1_%010u.000000_key", second);
    return text;
}
template <typename Profile>
void append_compatibility(::librados::ObjectReadOperation& operation,
                          const typename Profile::request_type& request,
                          typename Profile::reply_type& destination) {
    if constexpr (std::same_as<Profile, log_profile>) {
        cls_log_list(operation, request.from_time, request.to_time, request.marker,
                     request.max_entries, destination.entries, &destination.marker,
                     &destination.truncated);
    } else {
        cls_timeindex_list(operation, request.from_time, request.to_time, request.marker,
                           request.max_entries, destination.entries, &destination.marker,
                           &destination.truncated);
    }
}

template <typename Profile>
void expect_native_page(const typename Profile::request_type& request, storage context) {
    ::librados::ObjectReadOperation operation;
    typename Profile::reply_type destination;
    append_compatibility<Profile>(operation, request, destination);
    bytes encoded;
    request.encode(encoded);
    CHECK(staged.contents_equal(encoded));
    CHECK(staged_class == Profile::method.cls);
    CHECK(staged_method == Profile::method.name);
    bytes output;
    REQUIRE(methods.at(staged_class + '/' + staged_method)(&context, &staged, &output) == 0);
    callback->handle_completion(0, output);
    callback.reset();
    bytes actual;
    destination.encode(actual);
    CHECK(output.contents_equal(actual));
}

template <typename Profile>
typename Profile::completion_type typed_page(const typename Profile::request_type& request,
                                             storage& context) {
    std::optional<typename Profile::completion_type> result;
    ::librados::ObjectReadOperation operation;
    ::cls::append(operation, Profile {}, request,
        [&result](typename Profile::completion_type&& completed) noexcept {
            result.emplace(std::move(completed));
        });
    bytes output;
    const int status = methods.at(staged_class + '/' + staged_method)(&context, &staged, &output);
    callback->handle_completion(status, output);
    callback.reset();
    output.clear();
    return std::move(*result);
}

static_assert(::cls::read_protocol<log_profile> && ::cls::read_protocol<time_profile>);
using log_destination = ::cls::page_destination<std::vector<::cls::log::entry>>;
static_assert(std::is_nothrow_invocable_v<log_destination&, log_profile::reply_type&&>);
static_assert(!std::invocable<log_destination&, log_profile::reply_type&>);
static_assert(!std::invocable<log_destination&, const log_profile::reply_type&&>);
static_assert(!std::invocable<log_destination&, time_profile::reply_type&&>);
using prepare_const = void (*)(::cls_timeindex_entry&, const utime_t&,
                              const std::string&, const bytes&);
using prepare_mutable = void (*)(::cls_timeindex_entry&, const utime_t&,
                                const std::string&, bytes&);
static_assert(std::same_as<decltype(static_cast<prepare_const>(cls_timeindex_add_prepare_entry)),
                           prepare_const>);
static_assert(std::same_as<decltype(static_cast<prepare_mutable>(cls_timeindex_add_prepare_entry)),
                           prepare_mutable>);

static_assert([] {
    struct page {
        std::vector<int> entries;
        std::string marker;
        bool truncated;
    };
    std::vector<int> entries;
    std::string marker;
    bool truncated = false;
    const ::cls::page_destination publish {entries, &marker, &truncated};
    publish(page {{19}, "cursor", true});
    return entries.front() == 19 && marker == "cursor" && truncated;
}());


class OrderedPages {
    std::unique_ptr<void, int (*)(void *) noexcept> log {nullptr, &::dlclose};
    std::unique_ptr<void, int (*)(void *) noexcept> time {nullptr, &::dlclose};
protected:
    storage logs, times;
public:
    OrderedPages() {
        log.reset(::dlopen(LOG_PLUGIN, RTLD_LAZY | RTLD_LOCAL));
        if (!log) { FAIL(::dlerror()); }
        time.reset(::dlopen(TIME_PLUGIN, RTLD_LAZY | RTLD_LOCAL));
        if (!time) { FAIL(::dlerror()); }
        const auto init_log = reinterpret_cast<void (*)()>(::dlsym(log.get(), "__cls_init"));
        const auto init_time = reinterpret_cast<void (*)()>(::dlsym(time.get(), "__cls_init"));
        REQUIRE(init_log != nullptr);
        REQUIRE(init_time != nullptr);
        init_log();
        init_time();
        REQUIRE(methods.contains("log/list"));
        REQUIRE(methods.contains("log/info"));
        REQUIRE(methods.contains("timeindex/list"));
        for (unsigned second = 1; second <= 3; ++second) {
            ::cls::log::entry entry;
            entry.id = key(second);
            entry.name = "name";
            entry.timestamp = ::ceph::real_time {std::chrono::seconds {second}};
            entry.data.append("\0\xffopaque", 8);
            entry.encode(logs.values[key(second)]);
            times.values[key(second)].append("\0\xffopaque", 8);
        }
    }
    ~OrderedPages() {
        callback.reset();
        staged.clear();
        methods.clear();
    }
};

TEST_CASE_METHOD(OrderedPages, "OrderedPages.NativeWireAndPagesCoverTimestampMarkerAndCapacityForms", "[cls][protocol]") {
    for (const int maximum : {0, 1, 2, -1, 1001}) {
        for (const unsigned from : {0, 1}) {
            for (const unsigned to : {0, 2}) {
                for (const bool with_marker : {false, true}) {
                    ::cls::log::ops::list_op request;
                    request.from_time = ::ceph::real_time {std::chrono::seconds {from}};
                    request.to_time = ::ceph::real_time {std::chrono::seconds {to}};
                    request.max_entries = maximum;
                    if (with_marker) { request.marker = key(1); }
                    expect_native_page<log_profile>(request, logs);
                    ::cls_timeindex_list_op time_request;
                    time_request.from_time = utime_t(from, 0);
                    time_request.to_time = utime_t(to, 0);
                    time_request.max_entries = maximum;
                    time_request.marker = request.marker;
                    expect_native_page<time_profile>(time_request, times);
                }
            }
        }
    }
}

TEST_CASE_METHOD(OrderedPages, "OrderedPages.ImmutableTimeindexMutationInputsMatchTheirPublicDeclarations", "[cls][protocol]") {
    const bytes payload = [] {
        bytes value;
        value.append("opaque");
        return value;
    }();
    ::cls_timeindex_entry prepared;
    cls_timeindex_add_prepare_entry(prepared, utime_t(1, 0), "name", payload);
    CHECK(prepared.key_ts == utime_t(1, 0));
    CHECK(prepared.key_ext == "name");
    CHECK(payload.contents_equal(prepared.value));
    const ::cls_timeindex_entry entry = prepared;
    const std::list<::cls_timeindex_entry> entries {entry};
    ::librados::ObjectWriteOperation operation;
    for (const bool multiple : {false, true}) {
        if (multiple) {
            cls_timeindex_add(operation, entries);
        } else {
            cls_timeindex_add(operation, entry);
        }
        CHECK(staged_class == "timeindex");
        CHECK(staged_method == "add");
        ::cls_timeindex_add_op expected;
        expected.entries = entries;
        bytes native;
        expected.encode(native);
        CHECK(native.contents_equal(staged));
    }
    cls_timeindex_add(operation, entry.key_ts, entry.key_ext, entry.value);
    ::cls_timeindex_add_op expected;
    expected.entries = entries;
    bytes native;
    expected.encode(native);
    CHECK(native.contents_equal(staged));
    bytes mutable_payload = payload;
    const prepare_mutable prepare = cls_timeindex_add_prepare_entry;
    prepare(prepared, utime_t(2, 0), "mutable", mutable_payload);
    CHECK(prepared.key_ext == "mutable");
}

TEST_CASE_METHOD(OrderedPages, "OrderedPages.PublicTimeindexCompletionRetainsOptionalDestinationsAndFailures", "[cls][protocol]") {
    ::cls_timeindex_list_ret reply;
    reply.entries.emplace_back().key_ext = std::string(128, 'N');
    reply.marker = "next";
    reply.truncated = true;
    bytes encoded;
    reply.encode(encoded);
    std::string marker = "unchanged";
    bool truncated = false;
    ::TimeindexListCtx completion {nullptr, &marker, &truncated};
    bytes invalid;
    completion.handle_completion(0, invalid);
    completion.handle_completion(-EIO, encoded);
    CHECK(marker == "unchanged");
    CHECK_FALSE(truncated);
    completion.handle_completion(0, encoded);
    CHECK(marker == "next");
    CHECK(truncated);
    std::list<::cls_timeindex_entry> entries;
    ::TimeindexListCtx only_entries {&entries, nullptr, nullptr};
    only_entries.handle_completion(0, encoded);
    REQUIRE(entries.size() == 1u);
    CHECK(entries.front().key_ext == reply.entries.front().key_ext);
}

TEST_CASE_METHOD(OrderedPages, "OrderedPages.NativeZeroLimitAndUpperBoundCursorPoliciesRemainDistinct", "[cls][protocol]") {
    ::cls::log::ops::list_op log_request;
    auto log_reply = typed_page<log_profile>(log_request, logs);
    REQUIRE(log_reply);
    CHECK(log_reply->entries.size() == 3);
    CHECK(logs.requested == 1000);
    ::cls_timeindex_list_op time_request;
    auto time_reply = typed_page<time_profile>(time_request, times);
    REQUIRE(time_reply);
    CHECK(time_reply->entries.empty());
    CHECK(time_reply->truncated);
    CHECK(time_reply->marker.empty());
    CHECK(times.requested == 0);
    log_request.from_time = ::ceph::real_time {std::chrono::seconds {1}};
    log_request.to_time = ::ceph::real_time {std::chrono::seconds {2}};
    log_request.max_entries = 7;
    log_reply = typed_page<log_profile>(log_request, logs);
    REQUIRE(log_reply);
    CHECK(log_reply->entries.size() == 1);
    CHECK(log_reply->marker == key(2));
    CHECK_FALSE(log_reply->truncated);
    time_request.from_time = utime_t(1, 0);
    time_request.to_time = utime_t(2, 0);
    time_request.max_entries = 7;
    time_reply = typed_page<time_profile>(time_request, times);
    REQUIRE(time_reply);
    CHECK(time_reply->entries.size() == 1);
    CHECK(time_reply->marker == key(1));
    CHECK_FALSE(time_reply->truncated);
}

TEST_CASE_METHOD(OrderedPages, "OrderedPages.PayloadOwnersSurviveNativeReplyAndStorageBytes", "[cls][protocol]") {
    ::cls::log::ops::list_op log_request;
    log_request.max_entries = 7;
    auto log_reply = typed_page<log_profile>(log_request, logs);
    ::cls_timeindex_list_op time_request;
    time_request.from_time = utime_t(1, 0);
    time_request.max_entries = 7;
    auto time_reply = typed_page<time_profile>(time_request, times);
    logs.values.clear();
    times.values.clear();
    REQUIRE(log_reply);
    REQUIRE(time_reply);
    REQUIRE(log_reply->entries.size() == 3);
    REQUIRE(time_reply->entries.size() == 3);
    CHECK(log_reply->entries.front().data.to_str() == std::string("\0\xffopaque", 8));
    CHECK(time_reply->entries.front().value.to_str() == std::string("\0\xffopaque", 8));
}

template <typename Profile>
void expect_failed_publication() {
    ::librados::ObjectReadOperation operation;
    typename Profile::request_type request;
    typename Profile::reply_type destination;
    destination.marker = "original";
    destination.truncated = true;
    bytes original;
    destination.encode(original);
    for (const bool malformed : {false, true}) {
        append_compatibility<Profile>(operation, request, destination);
        typename Profile::reply_type offered;
        offered.entries.emplace_back();
        bytes full, payload;
        offered.encode(full);
        if (malformed) { payload.substr_of(full, 0, full.length() - 1); }
        callback->handle_completion(malformed ? 0 : -EAGAIN, payload);
        callback.reset();
        bytes after;
        destination.encode(after);
        CHECK(original.contents_equal(after));
    }
}
TEST_CASE_METHOD(OrderedPages, "OrderedPages.NativeFailureAndMalformedReplyNeverPublishPartialPages", "[cls][protocol]") {
    expect_failed_publication<log_profile>();
    expect_failed_publication<time_profile>();
    logs.failure = -ECANCELED;
    times.failure = -EIO;
    const auto log = typed_page<log_profile>({}, logs);
    const auto time = typed_page<time_profile>({}, times);
    REQUIRE_FALSE(log);
    REQUIRE_FALSE(time);
    CHECK(log.error() == -ECANCELED);
    CHECK(time.error() == -EIO);
}

TEST_CASE_METHOD(OrderedPages, "OrderedPages.LogSkipsCorruptStoredRecordsWhileTimeindexPayloadIsOpaque", "[cls][protocol]") {
    logs.values[key(2)].clear();
    logs.values[key(2)].append("bad frame");
    ::cls::log::ops::list_op request;
    request.max_entries = 7;
    auto reply = typed_page<log_profile>(request, logs);
    REQUIRE(reply);
    CHECK(reply->entries.size() == 2);
    CHECK(reply->marker == key(3));
    times.values[key(2)].clear();
    times.values[key(2)].append("bad frame");
    ::cls_timeindex_list_op time_request;
    time_request.from_time = utime_t(1, 0);
    time_request.max_entries = 7;
    auto time = typed_page<time_profile>(time_request, times);
    REQUIRE(time);
    REQUIRE(time->entries.size() == 3);
    CHECK(std::next(time->entries.begin())->value.to_str() == "bad frame");
}

TEST_CASE_METHOD(OrderedPages, "OrderedPages.LogInfoOwnsHeaderAndKeepsOptionalOutputAndFailureSemantics", "[cls][protocol]") {
    ::cls::log::header offered;
    offered.max_marker = "owned-marker";
    offered.encode(logs.header);
    ::cls::log::header destination;
    ::librados::ObjectReadOperation operation;
    cls_log_info(operation, &destination);
    bytes output;
    REQUIRE(methods.at("log/info")(&logs, &staged, &output) == 0);
    callback->handle_completion(0, output);
    callback.reset();
    output.clear();
    CHECK(destination.max_marker == "owned-marker");
    cls_log_info(operation, &destination);
    callback->handle_completion(0, output);
    callback.reset();
    CHECK(destination.max_marker == "owned-marker");
    cls_log_info(operation, nullptr);
    offered.encode(output);
    CHECK_NOTHROW(callback->handle_completion(0, output));
}

} // namespace
