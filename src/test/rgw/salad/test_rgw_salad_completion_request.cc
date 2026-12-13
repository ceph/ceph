// Execute the native completion entry with only its transport effects interposed
#include "driver/rados/rgw_rados.h"
#include "services/svc_zone.h"
#include "rgw_zone.h"
#include "common/ceph_context.h"
#include "common/dout.h"

#include <catch2/catch_test_macros.hpp>

#include <cerrno>
#include <optional>
#include <string>
#include <string_view>

namespace {

struct effects final
{
    std::optional<rgw_cls_obj_complete_op> completion;

    unsigned zone_reads = 0;
    unsigned submissions = 0;

    int status = 0;
};

effects observed;

struct native_rados final : RGWRados
{
public:
    native_rados(CephContext& context, RGWSI_Zone& zone)
    {
        set_context(&context);
        svc.zone = &zone;
    }
};

auto encoded(const auto& value) -> ceph::buffer::list
{
    ceph::buffer::list output;
    encode(value, output);
    return output;
}

} // anonymous namespace

const RGWZone& RGWSI_Zone::get_zone() const
{
    ++observed.zone_reads;
    static const RGWZone zone;
    return zone;
}

void librados::ObjectOperation::exec_impl(
    const char *class_name, const char *method, ceph::buffer::list& input,
    ceph::buffer::list *, int *)
{
    CHECK("rgw" == std::string_view {class_name});
    if ("bucket_complete_op" == std::string_view {method}) {
        observed.completion.emplace();
        auto cursor = input.cbegin();
        decode(*observed.completion, cursor);
        CHECK(cursor.end());
    }
}

void librados::ObjectOperation::exec_impl(
    const char *class_name, const char *method, ceph::buffer::list& input)
{
    exec_impl(class_name, method, input, nullptr, nullptr);
}

int rgw_rados_operate(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string&,
    librados::ObjectWriteOperation&&, optional_yield, int, const jspan_context *, version_t *)
{
    ++observed.submissions;
    return observed.status;
}

TEST_CASE("Native completion preserves metadata without gathering disabled bilog fields",
          "[rgw][salad][completion][metadata][logging]")
{
    for (const bool fifo : {false, true}) {
        for (const bool override_category : {false, true}) {
            for (const auto status : {0, -EIO, -ETIMEDOUT}) {
                INFO("fifo=" << fifo << " override=" << override_category << " status=" << status);
                observed = {.status = status};
                CephContext context {CEPH_ENTITY_TYPE_CLIENT};
                REQUIRE(0 == context._conf.set_val("debug_rgw", "0/0"));
                NoDoutPrefix dpp {&context, ceph_subsys_rgw};
                RGWSI_Zone zone {&context, nullptr, nullptr};
                native_rados rados {context, zone};
                RGWBucketInfo bucket;
                bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
                if (fifo) {
                    bucket.layout.logs.emplace_back().layout.type = rgw::BucketLogType::FIFO;
                }
                const rgw_obj object {bucket.bucket, rgw_obj_key {"object", "version"}};
                RGWRados::BucketShard shard {&rados};
                shard.bucket = bucket.bucket;
                rgw_bucket_dir_entry entry;
                entry.key = {"object", "version"};
                entry.meta.category = RGWObjCategory::Main;
                entry.meta.size = 17;
                entry.meta.accounted_size = 19;
                entry.meta.etag = std::string {"e\0tag", 5};
                entry.meta.owner = std::string(257, 'o');
                entry.meta.owner_display_name = "owner";
                entry.meta.content_type = "application/example";
                rgw_zone_set upstream;
                upstream.insert("source-zone", "source-bucket");
                const auto original_trace = encoded(upstream);
                const auto original_metadata = encoded(entry.meta);
                const auto category = override_category ? RGWObjCategory::None : entry.meta.category;
                auto expected = entry.meta;
                expected.category = category;
                const std::string tag {"completion-attempt"};

                CHECK(status == rados.cls_obj_complete_op<CLSRGWCompleteModifyOp<CLS_RGW_OP_ADD>>(
                    &dpp, bucket, shard, object, tag, 7, 11, entry, category, nullptr, 0,
                    null_yield, &upstream, false, nullptr, std::nullopt, true));
                REQUIRE(observed.completion.has_value());
                CHECK(CLS_RGW_OP_ADD == observed.completion->op);
                CHECK(entry.key == observed.completion->key);
                CHECK(tag == observed.completion->op_tag);
                CHECK(7 == observed.completion->ver.pool);
                CHECK(11 == observed.completion->ver.epoch);
                CHECK(encoded(expected).contents_equal(encoded(observed.completion->meta)));
                CHECK(original_metadata.contents_equal(encoded(entry.meta)));
                CHECK(original_trace.contents_equal(encoded(upstream)));
                CHECK_FALSE(observed.completion->log_op);
                CHECK(observed.completion->zones_trace.entries.empty());
                CHECK(0 == observed.zone_reads);
                CHECK(1 == observed.submissions);
            }
        }
    }
}
