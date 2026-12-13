// Native CLS observations: exercise Datum's generic views on real Ceph records.
// Native constructors and wire enrollment remain independent of public views.

#include "cls/user/cls_user_protocol.h"
#include <datum/record.h>
#include <datum/codec/zpp.h>
#include "codec/zpp.h"
#include <catch2/catch_test_macros.hpp>

namespace data = rgw::salad::data;

TEST_CASE("Datum views observe native CLS op/res without wire enrollment", "[salad][datum][cls]")
{
    namespace datum = ceph::salad::datum;
    cls_user_list_buckets_op request;
    request.marker = "from";
    request.end_marker = "until";
    request.max_entries = 17;
    struct request_view : datum::view_of<cls_user_list_buckets_op> {
        using datum::view_of<cls_user_list_buckets_op>::view_of;
    };
    const request_view input {request};
    static_assert(!std::is_aggregate_v<cls_user_list_buckets_op>);
    static_assert(!std::constructible_from<request_view, cls_user_list_buckets_op&&>);
    static_assert(std::is_nothrow_constructible_v<request_view, const cls_user_list_buckets_op&>);
    static_assert(std::same_as<decltype(input.marker), const std::string&>);
    static_assert(!datum::binary_record<cls_user_list_buckets_op>);
    CHECK(&input.marker == &request.marker);
    CHECK(input.end_marker == "until");
    CHECK(input.max_entries == 17);
    constexpr datum::member_lens<&cls_user_list_buckets_op::marker> marker;
    CHECK(&marker(input) == &request.marker);

    cls_user_list_buckets_ret reply;
    reply.entries.emplace_back().bucket.name = "bucket";
    const datum::view_of page {reply};
    const datum::view_of row {page.entries.front()};
    CHECK(&page.entries == &reply.entries);
    CHECK(&row.bucket == &reply.entries.front().bucket);
    CHECK(row.bucket.name == "bucket");
}

TEST_CASE("SALAD's owning schema observes its view with identical field encoding", "[salad][datum][cls]")
{
    namespace datum = ceph::salad::datum;
    using record = data::object_version_record;
    record value;
    value.object.bucket.tenant = "tenant";
    value.object.bucket.name = "bucket";
    value.object.name = "object";
    value.object.instance = "version";
    value.exists = true;
    value.epoch = 42;
    value.listing.size = 137;
    value.listing.mtime = data::object_time {std::chrono::nanoseconds {1234567}};
    value.listing.restore_expiry = value.listing.mtime;
    value.listing.owner.id = "owner";
    value.listing.etag = "etag";
    const datum::view_of view {value};
    static_assert(!datum::serializable<decltype(view)>);
    datum::binary_buffer observed;
    zpp::bits::out output {observed};
    datum::binary_schema<record>::fields::observe(
        view, [&output](const auto& field) {
            datum::serialize_field(output, field).or_throw();
        });
    CHECK(observed == datum::to_bytes(value));
    CHECK(datum::from_bytes<record>(observed) == value);
}
