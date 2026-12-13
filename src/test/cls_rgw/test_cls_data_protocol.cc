// Native data boundary tests: borrowed frames, raw staging and owning receipts.
// These tests replace librados submission; storage/transaction policy stays native.
#include "cls/rgw/cls_rgw_gc_protocol.h"
#include "cls/rgw/cls_rgw_data_protocol.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw_gc/cls_rgw_gc_client.h"
#include "cls/queue/cls_queue_protocol.h"
#include "cls/queue/cls_queue_client.h"
#include "cls/2pc_queue/cls_2pc_queue_client.h"
#include "cls/fifo/cls_fifo_protocol.h"
#include "cls/typed_client.h"
#include <catch2/catch_test_macros.hpp>
#include <array>
#include <climits>

namespace {
using bytes = ::ceph::buffer::list;
using reserve = ::cls::tpc_queue::reserve_protocol;
bytes staged;
bytes *destination = nullptr;
int *result_status = nullptr;
std::string staged_method;
bytes execute_output;
int execute_status = 0;
int operated_flags = 0;
static_assert(::cls::reply_protocol<reserve> && !::cls::read_protocol<reserve>);
static_assert(::cls::status_outcome_protocol<::rados::cls::fifo::push_protocol>);
static_assert(!::cls::status_protocol<::rados::cls::fifo::push_protocol>);
template <typename Operation>
concept admits_reserve = requires(Operation& op, bytes& out, int& status) {
    ::cls::append_raw(op, reserve {}, ::cls_2pc_queue_reserve_op {}, &out, &status);
};
static_assert(admits_reserve<::librados::ObjectWriteOperation>);
static_assert(!admits_reserve<::librados::ObjectReadOperation>);
static_assert(!admits_reserve<::librados::ObjectOperation>);
struct reference_request {
    using request_type = ::cls_2pc_queue_reserve_op&;
    using input_type = ::cls_2pc_queue_reserve_op;
    using wire_type = reserve::wire_type;
    static constexpr auto method = reserve::method;
};
struct const_reply : ::cls::native_reply_protocol<::cls_2pc_queue_reserve_op, ::cls_2pc_queue_reserve_ret> {
    using reply_type = const ::cls_2pc_queue_reserve_ret;
    static constexpr auto method = reserve::method;
};
static_assert(!::cls::request_protocol<reference_request>);
static_assert(!::cls::reply_wire_protocol<const_reply>);
static_assert(!std::constructible_from<::cls::rgw::gc_entry_view, uint32_t, ::cls_rgw_gc_obj_info&&>);
static_assert(!std::constructible_from<::rados::cls::fifo::push_view, std::deque<bytes>&&>);
const bytes compile_time_bytes;
static_assert(::rados::cls::fifo::push_protocol::decode_completion(17, compile_time_bytes)->count == 17);
static_assert(::rados::cls::fifo::push_protocol::decode_completion(-EIO, compile_time_bytes).error() == -EIO);

template <typename Native, typename Wire, typename Input>
void same_wire(const Native& native, const Input& input) {
    bytes expected, actual;
    native.encode(expected);
    Wire::encode_request(input, actual);
    CHECK(expected.contents_equal(actual));
    auto owned = Wire::decode_request(actual);
    actual.clear();
    bytes reencoded;
    owned.encode(reencoded);
    CHECK(expected.contents_equal(reencoded));
}
}
extern "C" void CLS_DATA_WRITE_WRAPPER(::librados::ObjectOperation *, const char *,
                                        const char *method, bytes& input) {
    staged = input;
    staged_method = method;
}
extern "C" void CLS_DATA_RAW_WRAPPER(::librados::ObjectOperation *, const char *,
                                      const char *method, bytes& input, bytes *output, int *status) {
    staged = input;
    staged_method = method;
    destination = output;
    result_status = status;
}

extern "C" int CLS_DATA_IO_EXEC_WRAPPER(::librados::IoCtx *, const std::string&,
                                         const char *, const char *method, bytes& input, bytes& output) {
    staged = input;
    staged_method = method;
    output = execute_output;
    return execute_status;
}
extern "C" int CLS_DATA_OPERATE_WRAPPER(::librados::IoCtx *, const std::string&,
                                         ::librados::ObjectWriteOperation *, const int flags) {
    operated_flags = flags;
    if (destination) { *destination = execute_output; }
    if (result_status) { *result_status = execute_status; }
    return execute_status;
}

TEST_CASE("CLSData.GCChainFramesAndDeferredFramesAreCompatible", "[cls][protocol]") {
    for (const unsigned count : {0, 1, 64}) {
        ::cls_rgw_gc_obj_info info;
        info.tag = std::string(128, 'T');
        info.time = ::ceph::real_time {std::chrono::seconds {33}};
        for (unsigned i = 0; i < count; ++i) {
            auto& object = info.chain.objs.emplace_back();
            object.pool = std::string(128, 'P');
            object.key.name = std::string(128, 'K');
        }
        for (const uint32_t expiry : {0u, 1u, UINT32_MAX}) {
            ::cls_rgw_gc_set_entry_op set;
            set.expiration_secs = expiry;
            set.info = info;
            const ::cls::rgw::gc_entry_view view {expiry, info};
            same_wire<::cls_rgw_gc_set_entry_op, ::cls::rgw::gc_entry_wire>(set, view);
            ::cls_rgw_gc_queue_defer_entry_op deferred;
            deferred.expiration_secs = expiry;
            deferred.info = info;
            same_wire<::cls_rgw_gc_queue_defer_entry_op, ::cls::rgw_gc::defer_wire>(deferred, view);
            ::librados::ObjectWriteOperation operation;
            cls_rgw_gc_set_entry(operation, expiry, info);
            bytes expected;
            set.encode(expected);
            CHECK(expected.contents_equal(staged));
            cls_rgw_gc_queue_enqueue(operation, expiry, info);
            CHECK(expected.contents_equal(staged));
            cls_rgw_gc_queue_defer_entry(operation, expiry, info);
            CHECK(expected.contents_equal(staged));
        }
    }
}

TEST_CASE("CLSData.BorrowedGCTagsAndCursorPreserveWire", "[cls][protocol]") {
    for (const std::string& tag : {std::string {}, std::string("a\0b", 3), std::string(128, 'T')}) {
        ::cls_rgw_gc_defer_entry_op deferred;
        deferred.expiration_secs = 33;
        deferred.tag = tag;
        same_wire<::cls_rgw_gc_defer_entry_op, ::cls::rgw::gc_defer_wire>(
            deferred, ::cls::rgw::gc_defer_view {33, tag});
        ::cls_rgw_gc_remove_op remove;
        remove.tags = {tag, tag};
        same_wire<::cls_rgw_gc_remove_op, ::cls::rgw::gc_remove_wire>(
            remove, std::span<const std::string> {remove.tags});
        ::cls_rgw_gc_list_op list;
        list.marker = tag;
        list.max = UINT32_MAX;
        list.expired_only = false;
        same_wire<::cls_rgw_gc_list_op, ::cls::rgw::gc_list_wire>(
            list, ::cls::rgw::gc_list_view {tag, UINT32_MAX, false});
    }
}

TEST_CASE("CLSData.QueuePayloadsAndFIFORequiredTagPreserveWire", "[cls][protocol]") {
    for (const unsigned count : {0, 1, 64}) {
        std::vector<bytes> entries(count);
        for (auto& entry : entries) { entry.append("\0\xffpayload", 9); }
        ::cls_queue_enqueue_op enqueue;
        enqueue.bl_data_vec = entries;
        same_wire<::cls_queue_enqueue_op, ::cls::queue::enqueue_wire>(
            enqueue, std::span<const bytes> {entries});
        ::cls_2pc_queue_commit_op commit;
        commit.id = 65535;
        commit.bl_data_vec = entries;
        same_wire<::cls_2pc_queue_commit_op, ::cls::tpc_queue::commit_wire>(
            commit, ::cls::tpc_queue::commit_view {65535, entries});
        const std::deque<bytes> deque {entries.begin(), entries.end()};
        ::rados::cls::fifo::op::push_part push;
        push.data_bufs = deque;
        push.total_len = 9 * count;
        same_wire<::rados::cls::fifo::op::push_part, ::rados::cls::fifo::push_wire>(
            push, ::rados::cls::fifo::push_view {deque});
    }
}

TEST_CASE("CLSData.QueueCursorVersionsAndCountNarrowingRemainNative", "[cls][protocol]") {
    ::cls_queue_list_op list;
    list.max = UINT64_MAX;
    list.start_marker = std::string(128, 'S');
    list.end_marker = std::string(128, 'E');
    same_wire<::cls_queue_list_op, ::cls::queue::list_wire>(
        list, ::cls::queue::list_view {list.max, list.start_marker, list.end_marker});
    // Version 1 list requests have no end marker; owning native decode keeps it empty.
    bytes old;
    {
        ENCODE_START(1, 1, old);
        encode(list.max, old);
        encode(list.start_marker, old);
        ENCODE_FINISH(old);
    }
    CHECK(::cls::queue::list_wire::decode_request(old).end_marker.empty());
    ::librados::ObjectWriteOperation operation;
    cls_2pc_queue_remove_entries(operation, list.end_marker, UINT64_MAX);
    auto removed = ::cls::tpc_queue::remove_wire::decode_request(staged);
    CHECK(removed.entries_to_remove == UINT32_MAX);
    CHECK(removed.end_marker == list.end_marker);
}

TEST_CASE("CLSData.RawStagingKeepsEmptyPayloadOutputStatusAndWriteAdmission", "[cls][protocol]") {
    ::librados::ObjectReadOperation read;
    ::librados::ObjectWriteOperation write;
    bytes output;
    int status = 7;
    cls_2pc_queue_get_capacity(read, &output, &status);
    CHECK((staged.length() == 0));
    CHECK(destination == &output);
    CHECK(result_status == &status);
    cls_2pc_queue_list_reservations(read, nullptr, nullptr);
    CHECK((staged.length() == 0));
    CHECK(destination == nullptr);
    CHECK(result_status == nullptr);
    cls_2pc_queue_reserve(write, UINT64_MAX, UINT32_MAX, &output, &status);
    auto request = reserve::wire_type::decode_request(staged);
    CHECK(request.size == UINT64_MAX);
    CHECK(request.entries == UINT32_MAX);
    CHECK(destination == &output);
    CHECK(result_status == &status);
    cls_2pc_queue_list_entries(write, "marker", 17, &output, &status);
    CHECK(::cls::queue::list_wire::decode_request(staged).start_marker == "marker");
}

TEST_CASE("CLSData.OwningReceiptAndPagePublicationDoNotChangeOutputsOnFailure", "[cls][protocol]") {
    ::cls_2pc_reservation::id_t id = 7;
    bytes malformed;
    CHECK(cls_2pc_queue_reserve_result(malformed, id) == -EIO);
    CHECK(id == 7);
    ::cls_2pc_queue_reserve_ret receipt;
    receipt.id = 65535;
    bytes encoded;
    receipt.encode(encoded);
    REQUIRE(cls_2pc_queue_reserve_result(encoded, id) == 0);
    CHECK(id == receipt.id);
    CHECK(::cls::decode_reply<reserve>(-EAGAIN, malformed).error() == -EAGAIN);
    ::cls_queue_list_ret page;
    page.entries.emplace_back().data.append("opaque");
    page.is_truncated = true;
    page.next_marker = std::string(128, 'M');
    encoded.clear();
    page.encode(encoded);
    std::vector<::cls_queue_entry> entries;
    bool truncated = false;
    std::string marker = "previous";
    REQUIRE(cls_2pc_queue_list_entries_result(encoded, entries, &truncated, marker) == 0);
    encoded.clear();
    REQUIRE(entries.size() == 1u);
    CHECK(entries.front().data.to_str() == "opaque");
    CHECK(marker == page.next_marker);
    CHECK(truncated);
    CHECK(cls_2pc_queue_list_entries_result(malformed, entries, &truncated, marker) == -EIO);
    CHECK(entries.size() == 1u);
    CHECK(marker == page.next_marker);
}

TEST_CASE("CLSData.FIFOPushReceiptPreservesAcceptedCountAndNativeErrors", "[cls][protocol]") {
    for (const int status : {-EIO, -ERANGE, 0, 1, 64, INT_MAX}) {
        const auto result = ::rados::cls::fifo::push_protocol::decode_completion(status, {});
        if (status < 0) {
            REQUIRE_FALSE(result);
            CHECK(result.error() == status);
        } else {
            REQUIRE(result);
            CHECK(result->count == status);
        }
    }
}

TEST_CASE("CLSData.ScalarStatusCallsKeepNativeFramesAndMethodIdentity", "[cls][protocol]") {
    ::librados::ObjectWriteOperation operation;
    cls_queue_init(operation, "unused", UINT64_MAX);
    auto queue = ::cls::queue::init_protocol::wire_type::decode_request(staged);
    CHECK(queue.queue_size == UINT64_MAX);
    CHECK(queue.max_urgent_data_size == 0u);
    CHECK(staged_method == ::cls::queue::method::init.name);
    cls_2pc_queue_init(operation, "unused", 17);
    CHECK(::cls::tpc_queue::init_protocol::wire_type::decode_request(staged).queue_size == 17u);
    CHECK(staged_method == ::cls::tpc_queue::method::init.name);
    cls_2pc_queue_abort(operation, 65535);
    CHECK(::cls::tpc_queue::abort_protocol::wire_type::decode_request(staged).id == 65535);
    cls_2pc_queue_expire_reservations(operation, ::ceph::coarse_real_clock::zero());
    CHECK(::cls::tpc_queue::expire_protocol::wire_type::decode_request(staged).stale_time == ::ceph::coarse_real_clock::zero());
    cls_rgw_gc_queue_init(operation, UINT64_MAX, 33);
    auto gc = ::cls::rgw_gc::init_protocol::wire_type::decode_request(staged);
    CHECK(gc.size == UINT64_MAX);
    CHECK(gc.num_deferred_entries == 33u);
    cls_rgw_gc_queue_remove_entries(operation, UINT32_MAX);
    CHECK(::cls::rgw_gc::remove_protocol::wire_type::decode_request(staged).num_entries == UINT32_MAX);
}

TEST_CASE("CLSData.UsageAndReshardBorrowingPreserveNativeVersionedWire", "[cls][protocol]") {
    ::cls_rgw_reshard_entry entry;
    entry.tenant = std::string(128, 'T');
    entry.bucket_name = std::string(128, 'N');
    entry.bucket_id = std::string(128, 'I');
    ::cls_rgw_reshard_add_op add;
    add.entry = entry;
    add.create_only = true;
    same_wire<::cls_rgw_reshard_add_op, ::cls::rgw::reshard_add_wire>(
        add, ::cls::rgw::reshard_add_view {entry, true});
    ::cls_rgw_reshard_get_op get;
    get.entry = entry;
    same_wire<::cls_rgw_reshard_get_op, ::cls::rgw::reshard_get_wire>(get, std::cref(entry));
    ::rgw_cls_usage_log_read_op read;
    read.start_epoch = 17;
    read.end_epoch = 33;
    read.owner = "owner";
    read.bucket = "bucket";
    read.iter = "iter";
    read.max_entries = UINT32_MAX;
    same_wire<::rgw_cls_usage_log_read_op, ::cls::rgw::usage_read_wire>(read,
        ::cls::rgw::usage_read_view {17, 33, read.owner, read.bucket, read.iter, UINT32_MAX});
    ::rgw_usage_log_info info;
    ::rgw_cls_usage_log_add_op usage;
    usage.info = info;
    same_wire<::rgw_cls_usage_log_add_op, ::cls::rgw::usage_add_wire>(usage, std::cref(info));
    bytes old;
    {
        ENCODE_START(1, 1, old);
        encode(entry, old);
        ENCODE_FINISH(old);
    }
    CHECK_FALSE(::cls::rgw::reshard_add_wire::decode_request(old).create_only);
}

TEST_CASE("CLSData.UsagePublicationKeepsNativeErrorAndOptionalOutputPolicy", "[cls][protocol]") {
    ::librados::IoCtx io;
    ::rgw_cls_usage_log_read_ret reply;
    reply.usage[::rgw_user_bucket {"owner", "bucket"}].total_usage.bytes_sent = 33;
    reply.truncated = true;
    reply.next_iter = std::string(128, 'M');
    execute_output.clear();
    reply.encode(execute_output);
    execute_status = 0;
    std::map<::rgw_user_bucket, ::rgw_usage_log_entry> usage;
    std::string iter = "input";
    bool truncated = false;
    REQUIRE(cls_rgw_usage_log_read(io, "oid", "owner", "bucket", 17, 33, 20,
                                       iter, usage, &truncated) == 0);
    CHECK(::cls::rgw::usage_read_wire::decode_request(staged).iter == "input");
    execute_output.clear();
    REQUIRE(usage.size() == 1u);
    CHECK(usage.begin()->second.total_usage.bytes_sent == 33u);
    CHECK(iter == reply.next_iter);
    CHECK(truncated);
    CHECK(cls_rgw_usage_log_read(io, "oid", "owner", "bucket", 17, 33, 20,
                                            iter, usage, &truncated) == -EINVAL);
    CHECK(iter == reply.next_iter);
    CHECK(usage.size() == 1u);
    CHECK_FALSE(truncated);
    execute_status = -EAGAIN;
    CHECK(cls_rgw_usage_log_read(io, "oid", "owner", "bucket", 17, 33, 20,
                                            iter, usage, nullptr) == -EAGAIN);
    execute_status = 0;
}

TEST_CASE("CLSData.ReshardPublicationLeavesListMarkerAndFailedOwnersUnchanged", "[cls][protocol]") {
    ::librados::IoCtx io;
    ::cls_rgw_reshard_list_ret page;
    page.entries.emplace_back().bucket_name = std::string(128, 'N');
    page.is_truncated = true;
    execute_output.clear();
    page.encode(execute_output);
    execute_status = 0;
    std::string marker = "input";
    bool truncated = false;
    std::list<::cls_rgw_reshard_entry> entries;
    REQUIRE(cls_rgw_reshard_list(io, "oid", marker, 20, entries, &truncated) == 0);
    CHECK(marker == "input");
    REQUIRE(entries.size() == 1u);
    CHECK(truncated);
    ::cls_rgw_reshard_get_ret reply;
    reply.entry = entries.front();
    execute_output.clear();
    reply.encode(execute_output);
    ::cls_rgw_reshard_entry entry;
    REQUIRE(cls_rgw_reshard_get(io, "oid", entry) == 0);
    execute_output.clear();
    CHECK(entry.bucket_name == page.entries.front().bucket_name);
    CHECK(cls_rgw_reshard_get(io, "oid", entry) == -EIO);
    CHECK(entry.bucket_name == page.entries.front().bucket_name);
}

TEST_CASE("CLSData.ReservationSyncWrapperRetainsReturnVectorFlag", "[cls][protocol]") {
    ::librados::IoCtx io;
    ::cls_2pc_queue_reserve_ret receipt;
    receipt.id = 17;
    execute_output.clear();
    receipt.encode(execute_output);
    execute_status = 0;
    ::cls_2pc_reservation::id_t id = 0;
    REQUIRE(cls_2pc_queue_reserve(io, "oid", 33, 1, id) == 0);
    CHECK(id == 17);
    CHECK(operated_flags == ::librados::OPERATION_RETURNVEC);
    execute_output.clear();
    destination = nullptr;
    result_status = nullptr;
}
