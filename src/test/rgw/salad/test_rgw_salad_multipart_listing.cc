#include <cerrno>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_multipart_inventory.h"
#include "driver/rados/rgw_multipart_pages.h"
#include "rgw_multipart_marker.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_sal_filter.h"
#include "salad/implementation/multipart.h"
#include "salad/attachment/rados/rgw_multipart.h"
#include "include/scope_guard.h"
#include "salad/attachment/s3/list_multipart_uploads.h"

namespace multipart = rgw::multipart;

namespace {

struct listing_effect final
{
    std::vector<rgw_bucket_dir_entry> rows;
    std::map<std::string, bool> prefixes;
    std::string prefix;
    std::string delimiter;
    std::string marker;
    std::string after_key;
    std::int64_t maximum = 0;
    unsigned calls = 0;
    bool truncated = false;
    int status = 0;
    multipart::metadata_index_mode mode = multipart::metadata_index_mode::physical;
    int mode_status = 0;
    unsigned mode_calls = 0;
    unsigned ordered_calls = 0;
    std::size_t marker_budget = 0;
    multipart::upload_listing_page ordered_page;
};

listing_effect effect;

int part_read_status = 0;
unsigned part_reads = 0;
bool intercept_part_reads = false;

struct fixture final
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    RGWBucketInfo bucket;

public:
    fixture()
    {
        rados.set_context(&context);
        bucket.bucket = rgw_bucket {"tenant", "uploads", "instance"};
        effect = {};
    }

    auto list(const multipart::upload_listing_request& request = {})
    {
        return multipart::read_multipart_upload_listing(dpp, rados, bucket, request, null_yield);
    }

};

auto native_row(const std::string& key, const std::string& id) -> rgw_bucket_dir_entry
{
    rgw_bucket_dir_entry row;
    row.key.name = "_multipart_" + key + "." + id + ".meta";
    row.meta.owner = "RGW12345678901234567";
    row.meta.owner_display_name = "resource owner";
    row.meta.mtime = ceph::real_time {std::chrono::seconds {99}};
    row.meta.storage_class = "ARCHIVE";
    return row;
}

class adapter_bucket final : public rgw::sal::FilterBucket
{
public:
    std::string marker;
    std::string prefix;
    std::string delimiter;
    int maximum = 0;
    int status = 0;
    unsigned calls = 0;

public:
    adapter_bucket() : FilterBucket(nullptr) {}

    auto get_multipart_upload(const std::string& key, std::optional<std::string> id,
                              ACLOwner owner, ceph::real_time mtime)
        -> std::unique_ptr<rgw::sal::MultipartUpload> override
    {
        return std::make_unique<rgw::sal::RadosMultipartUpload>(
            nullptr, this, key, std::move(id), std::move(owner), mtime);
    }

    int list_multiparts(const DoutPrefixProvider *, const std::string& wanted_prefix,
                       std::string& wanted_marker, const std::string& wanted_delimiter,
                       const int& wanted_maximum,
                       std::vector<std::unique_ptr<rgw::sal::MultipartUpload>>& uploads,
                       std::map<std::string, bool> *prefixes, bool *truncated,
                       optional_yield) override
    {
        ++calls;
        marker = wanted_marker;
        prefix = wanted_prefix;
        delimiter = wanted_delimiter;
        maximum = wanted_maximum;
        if (0 > status) {
            return status;
        }
        uploads.push_back(get_multipart_upload("a", std::string {"2~id"},
            ACLOwner {.id = rgw_user {"owner"}}, ceph::real_time {std::chrono::seconds {7}}));
        prefixes->emplace("z/", true);
        *truncated = true;
        return 0;
    }

};

} // anonymous namespace

// Keep native marker setup and response materialization; replace only index I/O.
extern "C" auto SALAD_MULTIPART_MODE(
    const DoutPrefixProvider&, RGWRados&, const RGWBucketInfo&, optional_yield)
    -> std::expected<multipart::metadata_index_mode, int>
{
    ++effect.mode_calls;
    return effect.mode_status ? std::expected<multipart::metadata_index_mode, int> {
        std::unexpected {effect.mode_status}} : effect.mode;
}

extern "C" auto SALAD_MULTIPART_ORDERED(
    const DoutPrefixProvider&, RGWRados&, const RGWBucketInfo&,
    const rgw::bucket_index_layout_generation&, const multipart::upload_listing_request& request,
    const multipart::ordered_listing_limits&, optional_yield)
    -> std::expected<multipart::upload_listing_page, int>
{
    ++effect.ordered_calls;
    effect.marker = request.upload_id_marker;
    effect.marker_budget = request.maximum_continuation_bytes;
    return effect.ordered_page;
}

extern "C" int SALAD_MULTIPART_LIST_WRAPPER(
    RGWRados::Bucket::List *listing, const DoutPrefixProvider *, const std::int64_t maximum,
    std::vector<rgw_bucket_dir_entry> *rows, std::map<std::string, bool> *prefixes,
    bool *truncated, optional_yield)
{
    ++effect.calls;
    CHECK(RGW_OBJ_NS_MULTIPART == listing->params.ns);
    CHECK(listing->params.access_list_filter);
    effect.prefix = listing->params.prefix;
    effect.delimiter = listing->params.delim;
    effect.marker = listing->params.marker.name;
    effect.after_key = listing->params.after_key;
    effect.maximum = maximum;
    *rows = effect.rows;
    *prefixes = effect.prefixes;
    *truncated = effect.truncated;
    return effect.status;
}

TEST_CASE("Native public pages retain frozen facts and distinguish older observations",
          "[rgw][multipart][listing][facts]")
{
    fixture state;
    auto row = native_row("key.with.dots", "2~id");
    row.multipart = multipart::listing_descriptor {
        .creation = {
            .initiated = ceph::real_time {std::chrono::seconds {7}},
            .observed = ceph::real_time {std::chrono::seconds {8}},
            .actor = multipart::initiator {.id = "actual actor", .display_name = "actor name"}
        },
        .storage_class = "COLD",
        .checksum_type = rgw::cksum::Type::crc32c,
        .checksum_flags = rgw::cksum::Cksum::FLAG_FULL_OBJECT
    };
    effect.rows = {row, native_row("z", "older")};
    const auto page = state.list();
    REQUIRE(page.has_value());
    REQUIRE(2 == page->uploads.size());
    const auto& upload = page->uploads.front();
    CHECK("key.with.dots" == upload.key);
    CHECK("2~id" == upload.upload_id);
    CHECK(rgw_owner {rgw_account_id {"RGW12345678901234567"}} == upload.owner.id);
    CHECK("resource owner" == upload.owner.display_name);
    REQUIRE(upload.descriptor.has_value());
    CHECK(*row.multipart == *upload.descriptor);
    CHECK(upload.fallback_storage_class.empty());
    CHECK_FALSE(page->uploads.back().descriptor.has_value());
    CHECK(row.meta.mtime == page->uploads.back().fallback_mtime);
    CHECK("ARCHIVE" == page->uploads.back().fallback_storage_class);
    CHECK("z" == page->next_key_marker);
    CHECK("older" == page->next_upload_id_marker);
    CHECK(1 == effect.calls);
}

TEST_CASE("Public native markers stay logical until physical listing admission",
          "[rgw][multipart][listing][marker]")
{
    fixture state;
    multipart::upload_listing_request request {
        .prefix = "prefix/", .delimiter = "/", .key_marker = "key.with.dots", .maximum = 7
    };
    SECTION("Raw selection") { request.upload_id_marker = "2~raw"; }
    SECTION("Key-only selection") {}
    SECTION("Missing key ignores even a malformed reserved ID") {
        request.key_marker = {};
        request.upload_id_marker = "MPUv1.invalid";
    }
    const auto page = state.list(request);
    REQUIRE(page.has_value());
    CHECK("prefix/" == effect.prefix);
    CHECK("/" == effect.delimiter);
    CHECK(7 == effect.maximum);
    if (request.key_marker.empty()) {
        CHECK(effect.marker.empty());
        CHECK(effect.after_key.empty());
    } else if (request.upload_id_marker.empty()) {
        CHECK(request.key_marker == effect.marker);
        CHECK(request.key_marker == effect.after_key);
    } else {
        CHECK("key.with.dots.2~raw.meta" == effect.marker);
        CHECK(effect.after_key.empty());
    }
}

TEST_CASE("Physical public readers reject reserved continuations before I/O",
          "[rgw][multipart][listing][marker]")
{
    fixture state;
    adapter_bucket fallback;
    for (const auto id : {"MPUv1.invalid", "MPUv2.", "MPUv99999999999999999999.body"}) {
        const multipart::upload_listing_request request {.key_marker = "key", .upload_id_marker = id};
        const auto native = state.list(request);
        CHECK_FALSE(native.has_value());
        CHECK(-EINVAL == native.error());
        const auto adapted = salad::rgw::prepared_multipart_uploads(state.dpp, fallback, request, null_yield);
        CHECK_FALSE(adapted.has_value());
        CHECK(-EINVAL == adapted.error());
    }
    CHECK(0 == effect.calls);
    CHECK(0 == effect.mode_calls);
    CHECK(0 == fallback.calls);
}

TEST_CASE("Public page failures propagate without a partial result",
          "[rgw][multipart][listing][failure]")
{
    fixture state;
    SECTION("Native I/O failure") { effect.status = -EAGAIN; }
    SECTION("Malformed identity") { effect.rows.push_back(native_row("", "id")); }
    SECTION("Foreign namespace") {
        auto row = native_row("key", "id");
        row.key.name = "_other_key.id.meta";
        effect.rows.push_back(std::move(row));
    }
    SECTION("Versioned metadata") {
        auto row = native_row("key", "id");
        row.key.instance = "version";
        effect.rows.push_back(std::move(row));
    }
    const auto page = state.list();
    CHECK_FALSE(page.has_value());
    CHECK((effect.status ? effect.status : -EIO) == page.error());
}

TEST_CASE("Default public adaptation retains backend markers and honest fallback facts",
          "[rgw][multipart][listing][adapter]")
{
    fixture state;
    adapter_bucket bucket;
    const multipart::upload_listing_request request {
        .prefix = "prefix/", .delimiter = "/", .key_marker = "key.with.dots",
        .upload_id_marker = "2~raw", .maximum = 7
    };
    const auto page = salad::rgw::prepared_multipart_uploads(state.dpp, bucket, request, null_yield);
    REQUIRE(page.has_value());
    CHECK("key.with.dots.2~raw.meta" == bucket.marker);
    CHECK("prefix/" == bucket.prefix);
    CHECK("/" == bucket.delimiter);
    CHECK(7 == bucket.maximum);
    REQUIRE(1 == page->uploads.size());
    CHECK_FALSE(page->uploads.front().descriptor.has_value());
    CHECK(ceph::real_time {std::chrono::seconds {7}} == page->uploads.front().fallback_mtime);
    CHECK("z/" == page->next_key_marker);
    CHECK(page->next_upload_id_marker.empty());
    CHECK(page->truncated);
    bucket.status = -EAGAIN;
    const auto failed = salad::rgw::prepared_multipart_uploads(state.dpp, bucket, request, null_yield);
    CHECK_FALSE(failed.has_value());
    CHECK(-EAGAIN == failed.error());
}

extern "C" int SALAD_MULTIPART_PREPARE(RGWRados::Object::Read *, optional_yield,
  const DoutPrefixProvider *)
{
  REQUIRE(intercept_part_reads);
  return 0;
}

extern "C" int SALAD_MULTIPART_READ(RGWRados::Object::Read *, std::int64_t, std::int64_t,
  bufferlist&, optional_yield, const DoutPrefixProvider *)
{
  REQUIRE(intercept_part_reads);
  ++part_reads;
  return part_read_status;
}

TEST_CASE("Native ListParts distinguishes read failures from an absent upload",
          "[rgw][multipart][listing][parts][read-errors]")
{
  fixture context;
  intercept_part_reads = true;
  const auto reset = make_scope_guard([] { intercept_part_reads = false; });
  for (const auto status : {-EIO, -ETIMEDOUT, -ECANCELED, -ENOENT, 0}) {
    const rgw_obj_key key {"key"};
    const std::string upload_id {"upload"};
    auto session = rgw::salad::integration::prepare_rados_multipart_listing(
      context.dpp, context.rados, {context.bucket, key, upload_id}, null_yield);
    REQUIRE(session);
    part_read_status = status;
    part_reads = 0;
    const auto page = session->list_parts(context.dpp, 10, 0, null_yield);
    REQUIRE_FALSE(page);
    CHECK((status && status != -ENOENT ? status : -ERR_NO_SUCH_UPLOAD) == page.error());
    CHECK(1 == part_reads);
  }
}

TEST_CASE("Prepared parts retain the provider response ACL snapshot and required decode errors",
          "[rgw][multipart][listing][parts][adapter]")
{
  fixture context;
  struct parts_bucket final : rgw::sal::FilterBucket
  {
    rgw::sal::Attrs attrs;
    rgw_placement_rule placement {"default", "ARCHIVE"};
    int info_status = 0;
    int parts_status = 0;
    unsigned reads = 0;
    unsigned pages = 0;

    parts_bucket() : FilterBucket(nullptr) {}

    auto get_multipart_upload(const std::string& key, std::optional<std::string> id,
      ACLOwner, ceph::real_time) -> std::unique_ptr<rgw::sal::MultipartUpload> override
    {
      CHECK("key" == key);
      CHECK(std::optional<std::string> {"upload"} == id);
      struct parts_upload final : rgw::sal::FilterMultipartUpload
      {
        parts_bucket& source;

        explicit parts_upload(parts_bucket& source)
          : FilterMultipartUpload(nullptr, &source), source(source) {}

        int get_info(const DoutPrefixProvider *, optional_yield,
          rgw_placement_rule** rule, rgw::sal::Attrs* attrs) override
        {
          ++source.reads;
          *rule = &source.placement;
          *attrs = source.attrs;
          return source.info_status;
        }

        int list_parts(const DoutPrefixProvider *, CephContext *, const int maximum,
          const int marker, int *, bool* truncated, optional_yield,
          bool) override
        {
          ++source.pages;
          CHECK(7 == maximum);
          CHECK(3 == marker);
          *truncated = false;
          return source.parts_status;
        }

      };
      return std::make_unique<parts_upload>(*this);
    }

  };
  RGWProcessEnv process;
  RGWEnv environment;
  req_state state {&context.context, process, &environment, 0};
  auto bucket = std::make_unique<parts_bucket>();
  auto& source = *bucket;
  state.bucket = std::move(bucket);
  state.object_key.name = "key";
  state.object_acl.set_owner(ACLOwner {.id = rgw_user {"authorization"}});
  int expected = 0;
  bool response_acl = true;
  SECTION("A distinct response ACL snapshot") {}
  SECTION("Absent response ACL preserves the empty response owner") { response_acl = false; }
  SECTION("Malformed response ACL fails before listing") {
    source.attrs[RGW_ATTR_ACL].append("invalid");
    expected = -EIO;
  }
  SECTION("Upload info failure is retained") { expected = source.info_status = -ETIMEDOUT; }
  SECTION("Part page failure is retained") { expected = source.parts_status = -EAGAIN; }
  if (response_acl && !source.attrs.contains(RGW_ATTR_ACL)) {
    RGWAccessControlPolicy policy;
    policy.set_owner(ACLOwner {.id = rgw_user {"response"}, .display_name = "Response owner"});
    policy.encode(source.attrs[RGW_ATTR_ACL]);
  }
  ACLOwner owner;
  const auto page = salad::rgw::prepared_multipart_parts(
    context.dpp, state, "upload", 7, 3, owner, null_yield);
  CHECK(1 == source.reads);
  CHECK((source.info_status || -EIO == expected ? 0u : 1u) == source.pages);
  if (expected) {
    REQUIRE_FALSE(page);
    CHECK(expected == page.error());
    return;
  }
  REQUIRE(page);
  CHECK("ARCHIVE" == page->storage_class);
  CHECK((response_acl ? rgw_owner {rgw_user {"response"}} : rgw_owner {rgw_user {}}) == owner.id);
  CHECK((response_acl ? "Response owner" : "") == owner.display_name);
  CHECK(page->parts.empty());
}

TEST_CASE("Prepared provider adaptation preserves transparent filter forwarding",
          "[rgw][multipart][listing][adapter]")
{
    fixture context;
    auto source = std::make_unique<adapter_bucket>();
    auto& backend = *source;
    rgw::sal::FilterBucket filter {std::move(source)};
    const multipart::upload_listing_request request {
        .key_marker = "key.with.dots", .upload_id_marker = "raw.id.with.dots", .maximum = 7
    };
    SECTION("Success") {}
    SECTION("Transient failure") { backend.status = -EAGAIN; }
    SECTION("Other failure") { backend.status = -EIO; }
    const auto result = salad::rgw::prepared_multipart_uploads(
        context.dpp, filter, request, null_yield);
    CHECK(1 == backend.calls);
    CHECK("key.with.dots.raw.id.with.dots.meta" == backend.marker);
    CHECK(7 == backend.maximum);
    if (backend.status) {
        REQUIRE_FALSE(result.has_value());
        CHECK(backend.status == result.error());
        return;
    }
    REQUIRE(result.has_value());
    CHECK("z/" == result->next_key_marker);
    CHECK(result->next_upload_id_marker.empty());
    CHECK(result->truncated);
}

TEST_CASE("Filtered RADOS keeps native logical upload pages after removing the SAL response virtual",
          "[rgw][multipart][listing][adapter]")
{
    fixture context;
    librados::Rados client;
    REQUIRE(0 == client.init_with_context(&context.context));
    rgw::sal::RadosStore store {neorados::RADOS::make_with_librados(client)};
    auto* backend = new RGWRados;
    backend->set_context(&context.context);
    store.setRados(backend);
    rgw::sal::FilterBucket filter {
        std::make_unique<rgw::sal::RadosBucket>(&store, context.bucket)};
    effect.mode = multipart::metadata_index_mode::ordered_v1;
    effect.ordered_page.next_key_marker = "exact returned key";
    effect.ordered_page.next_upload_id_marker = "MPUv2.exact-returned-marker";
    effect.ordered_page.truncated = true;
    const multipart::upload_listing_request request {.maximum = 7};
    const auto result = salad::rgw::prepared_multipart_uploads(
        context.dpp, filter, request, null_yield);
    REQUIRE(result.has_value());
    CHECK(1 == effect.ordered_calls);
    CHECK(0 == effect.calls);
    CHECK("exact returned key" == result->next_key_marker);
    CHECK("MPUv2.exact-returned-marker" == result->next_upload_id_marker);
    CHECK(result->truncated);
}

TEST_CASE("Raw public continuations advance across mixed and prefix-only pages",
          "[rgw][multipart][listing][continuation]")
{
    multipart::upload_listing_page page;
    page.uploads.push_back({.key = "a", .upload_id = "id"});
    page.common_prefixes.emplace("z/", true);
    page.set_raw_next_marker();
    CHECK("z/" == page.next_key_marker);
    CHECK(page.next_upload_id_marker.empty());
    page.uploads.clear();
    page.set_raw_next_marker();
    CHECK("z/" == page.next_key_marker);
    CHECK(page.next_upload_id_marker.empty());
    page.uploads.push_back({.key = "zz", .upload_id = "last"});
    page.set_raw_next_marker();
    CHECK("zz" == page.next_key_marker);
    CHECK("last" == page.next_upload_id_marker);
    page.uploads.clear();
    page.common_prefixes.clear();
    page.set_raw_next_marker();
    CHECK(page.next_key_marker.empty());
    CHECK(page.next_upload_id_marker.empty());
}

TEST_CASE("SALAD public execution uses the shared native page without a SAL bucket",
          "[rgw][multipart][listing][dispatch]")
{
    fixture context;
    RGWProcessEnv process;
    process.salad_rados = std::ref(context.rados);
    RGWEnv environment;
    req_state state {&context.context, process, &environment, 0};
    state.salad_native_bucket = std::make_unique<RGWBucketInfo>(context.bucket);
    auto row = native_row("key", "2~actual");
    row.multipart.emplace();
    effect.rows.push_back(std::move(row));
    effect.prefixes.emplace("z/", true);
    effect.truncated = true;
    state.info.args.set("uploads&prefix=prefix%2F&key-marker=key.with.dots&upload-id-marker=raw.id.with.dots&max-uploads=7");
    REQUIRE(0 == state.info.args.parse(&state));
    rgw::salad::attachment::s3::list_multipart_uploads operation;
    operation.init(nullptr, &state, nullptr);
    operation.execute(null_yield);
    REQUIRE(0 == operation.get_ret());
    CHECK_FALSE(state.bucket);
    CHECK(1 == effect.calls);
    CHECK("prefix/" == effect.prefix);
    CHECK("key.with.dots.raw.id.with.dots.meta" == effect.marker);
    CHECK(7 == effect.maximum);
    // Full page/marker publication is checked through the native request and
    // response tests; this check needs no access to private response storage.
}

TEST_CASE("Public native selection uses the generation format and propagates uncertainty",
          "[rgw][multipart][listing][activation]")
{
    fixture state;
    multipart::upload_listing_request request {.key_marker = "key", .maximum_continuation_bytes = 901};
    const auto encoded = multipart::encode_upload_continuation({.key = "key", .upload_id = "id"}, 4096);
    REQUIRE(encoded.has_value());
    effect.ordered_page.next_key_marker = "next key";
    effect.ordered_page.next_upload_id_marker = "exact service marker";
    effect.ordered_page.truncated = true;
    int expected = 0;
    SECTION("Active format") { effect.mode = multipart::metadata_index_mode::ordered_v1; }
    SECTION("An active service continuation retains its exact spelling") {
        effect.mode = multipart::metadata_index_mode::ordered_v1;
        request.upload_id_marker = *encoded;
    }
    SECTION("Source floor retains physical listing") { effect.mode = multipart::metadata_index_mode::source_protocol; }
    SECTION("Mixed generation fails closed") { expected = effect.mode_status = -EAGAIN; }
    SECTION("Corrupt native mode fails closed") { expected = effect.mode_status = -EIO; }
    SECTION("A service continuation cannot fall back to physical listing") {
        request.upload_id_marker = *encoded;
        expected = -EINVAL;
    }
    const auto page = state.list(request);
    CHECK(1 == effect.mode_calls);
    if (expected) {
        REQUIRE_FALSE(page.has_value());
        CHECK(expected == page.error());
        CHECK(0 == effect.calls);
        CHECK(0 == effect.ordered_calls);
    } else if (multipart::metadata_index_mode::ordered_v1 == effect.mode) {
        REQUIRE(page.has_value());
        CHECK(0 == effect.calls);
        CHECK(1 == effect.ordered_calls);
        CHECK(901 == effect.marker_budget);
        CHECK(request.upload_id_marker == effect.marker);
        CHECK("next key" == page->next_key_marker);
        CHECK(effect.ordered_page.next_upload_id_marker == page->next_upload_id_marker);
        CHECK(page->truncated);
    } else {
        REQUIRE(page.has_value());
        CHECK(1 == effect.calls);
        CHECK(0 == effect.ordered_calls);
    }
}

TEST_CASE("SALAD public execution passes the frontend request budget to ordered listing",
          "[rgw][multipart][listing][dispatch][budget]")
{
    fixture context;
    RGWProcessEnv process;
    process.salad_rados = std::ref(context.rados);
    RGWEnv environment;
    const std::string target = "/bucket?uploads&prefix=prefix%2F&key-marker=old&upload-id-marker=old";
    environment.set("REQUEST_URI", target);
    environment.set("RGW_REQUEST_TARGET_LIMIT", "1000");
    req_state state {&context.context, process, &environment, 0};
    state.salad_native_bucket = std::make_unique<RGWBucketInfo>(context.bucket);
    effect.mode = multipart::metadata_index_mode::ordered_v1;
    effect.ordered_page.next_key_marker = "next key";
    effect.ordered_page.next_upload_id_marker = "service marker";
    effect.ordered_page.truncated = true;
    SECTION("Known frontend limit") {}
    SECTION("Unknown frontend limit") { environment.set("RGW_REQUEST_TARGET_LIMIT", ""); }
    SECTION("Invalid frontend limit") { environment.set("RGW_REQUEST_TARGET_LIMIT", "1000junk"); }
    state.info.args.set("uploads&prefix=prefix%2F&max-uploads=7");
    REQUIRE(0 == state.info.args.parse(&state));
    rgw::salad::attachment::s3::list_multipart_uploads operation;
    operation.init(nullptr, &state, nullptr);
    operation.execute(null_yield);
    REQUIRE(0 == operation.get_ret());
    CHECK(1 == effect.ordered_calls);
    CHECK(0 == effect.calls);
    CHECK((std::string_view {environment.get("RGW_REQUEST_TARGET_LIMIT")} == "1000" ?
        multipart::continuation_request_budget(target, 1000) : 0) == effect.marker_budget);
}
