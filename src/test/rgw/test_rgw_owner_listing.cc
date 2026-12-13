// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <cerrno>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <boost/coroutine/exceptions.hpp>

#include "common/XMLFormatter.h"
#include "common/ceph_json.h"
#include "driver/rados/rgw_rados.h"
#include "global/global_context.h"
#include "include/scope_guard.h"
#include "rgw_auth.h"
#include "rgw_formats.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest_swift.h"
#include "rgw_rest_s3.h"
#include "rgw_sal_filter.h"
#include "salad/attachment/sal/owner_buckets.h"
#include "services/svc_user_rados.h"

namespace sal = rgw::sal;

namespace {

struct OwnerXMLFormatter final : ceph::XMLFormatter
{
  unsigned& names;

public:
  explicit OwnerXMLFormatter(unsigned& names) : names(names)
  {}

public:
  void dump_string(std::string_view name, std::string_view value) override
  {
    names += "Name" == name;
    XMLFormatter::dump_string(name, value);
  }
};

struct OwnerClient final : rgw::io::RestfulClient
{
  RGWEnv& environment;

  std::map<std::string, std::string> headers;

  std::string body;

  int status = 0;

  unsigned completed_headers = 0;

public:
  explicit OwnerClient(RGWEnv& env) : environment(env)
  {}

public:
  int init_env(CephContext *) override { return 0; }
  RGWEnv& get_env() noexcept override { return environment; }
  size_t complete_request() override { return body.size(); }
  size_t send_100_continue() override { return 0; }
  size_t send_status(const int value, const char *) override
  {
    status = value;

    return 0;
  }

  size_t send_header(const std::string_view& name, const std::string_view& value) override
  {
    headers.emplace(name, value);

    return 0;
  }

  size_t send_content_length(const uint64_t value) override
  {
    headers.emplace("Content-Length", std::to_string(value));

    return 0;
  }

  size_t complete_header() override
  {
    ++completed_headers;

    return 0;
  }

  size_t recv_body(char *, size_t) override { return 0; }
  size_t send_body(const char *data, const size_t length) override
  {
    REQUIRE(completed_headers == 1);
    body.append(data, length);

    return length;
  }

  void flush() override {}

};

struct OwnerZoneGroup final : sal::FilterZoneGroup
{
  OwnerZoneGroup() : FilterZoneGroup(nullptr)
  {}

public:
  void get_placement_target_names(std::set<std::string>& names) const override
  {
    names = {"standard", "unused"};
  }

};

struct OwnerZone final : sal::Zone
{
  OwnerZoneGroup group;

  const std::string id = "test-zone";

  const RGWAccessKey key;

public:
  std::unique_ptr<sal::Zone> clone() override { return std::make_unique<OwnerZone>(); }
  sal::ZoneGroup& get_zonegroup() override { return group; }
  const std::string& get_id() override { return id; }
  const std::string& get_name() const override { return id; }
  bool is_writeable() override { return true; }
  bool get_redirect_endpoint(std::string *) override { return false; }
  const std::string& get_current_period_id() override { return id; }
  const RGWAccessKey& get_system_key() override { return key; }
  const std::string& get_realm_name() override { return id; }
  const std::string& get_realm_id() override { return id; }
  const std::string_view get_tier_type() override { return {}; }
  RGWBucketSyncPolicyHandlerRef get_sync_policy_handler() override { return {}; }

};

struct OwnerUser final : sal::FilterUser
{
  RGWUserInfo info;

  sal::Attrs attrs;

  unsigned attr_reads = 0;

  int attr_error = 0;

  std::optional<std::string> display_override;
  std::optional<int32_t> maximum_override;

public:
  OwnerUser() : FilterUser(nullptr)
  {
    info.user_id = rgw_user {"tenant", "owner"};
    info.display_name = "owner";
    info.type = TYPE_RGW;
  }

public:
  RGWUserInfo& get_info() override { return info; }
  const RGWUserInfo& get_info() const override { return info; }
  const rgw_user& get_id() const override { return info.user_id; }
  const std::string& get_tenant() override { return info.user_id.tenant; }
  std::string& get_display_name() override
  {
    return display_override ? *display_override : info.display_name;
  }
  int32_t get_max_buckets() const override { return maximum_override.value_or(info.max_buckets); }
  sal::Attrs& get_attrs() override { return attrs; }
  int read_attrs(const DoutPrefixProvider *, optional_yield) override
  {
    ++attr_reads;

    return attr_error;
  }

};

struct OwnerAccountService final : RGWSI_User_RADOS
{
  RGWUserInfo info;
  sal::Attrs attrs;
  unsigned reads = 0;
  int failure = 0;

public:
  explicit OwnerAccountService(CephContext& context) : RGWSI_User_RADOS(&context)
  {}

public:
  int read_user_info(const rgw_user& user, RGWUserInfo *out, RGWObjVersionTracker *,
                    ceph::real_time *, rgw_cache_entry_info *, sal::Attrs *attributes,
                    optional_yield, const DoutPrefixProvider *) override
  {
    ++reads;
    CHECK(info.user_id == user);
    *out = info;
    *attributes = attrs;

    return failure;
  }
};

struct OwnerDriver final : sal::FilterDriver
{
  OwnerZone zone;

  std::vector<std::string> names {"aa", "bb", "cc", "dd", "ee"};

  unsigned calls = 0;
  unsigned sal_calls = 0;
  unsigned zone_reads = 0;
  unsigned fail_on_page = 0;
  unsigned throw_on_page = 0;
  unsigned cancel_on_page = 0;

  bool repeat_marker = false;

  std::function<void()> on_page;

  std::vector<bool> stats_requests;
  std::vector<std::string> tenants;

  std::vector<rgw::salad::owner_bucket_details> detail_requests;

  std::string missing_metadata;

public:
  OwnerDriver() : FilterDriver(nullptr)
  {}

public:
  sal::Zone *get_zone() override
  {
    ++zone_reads;
    return &zone;
  }

  int list_buckets(const DoutPrefixProvider *, const rgw_owner&, const std::string& tenant,
                   const std::string& marker, const std::string& end_marker, const uint64_t maximum,
                   const bool need_stats, sal::BucketList& listing, optional_yield) override
  {
    ++sal_calls;
    return read_page(tenant, marker, end_marker, maximum, need_stats,
                      listing.buckets, listing.next_marker);
  }

  int read_page(const std::string& tenant, const std::string& marker,
                const std::string& end_marker, uint64_t maximum, bool need_stats,
                std::vector<RGWBucketEnt>& buckets, std::string& next_marker)
  {
    ++calls;
    if (on_page) {
      on_page();
    }
    stats_requests.push_back(need_stats);
    tenants.push_back(tenant);
    if (calls == cancel_on_page) {
      throw boost::coroutines::detail::forced_unwind {};
    }
    if (calls == throw_on_page) {
      throw std::runtime_error {"owner page failure"};
    }
    if (calls == fail_on_page) {
      return -EIO;
    }

    const auto start = marker;
    buckets.clear();
    next_marker.clear();
    auto position = std::upper_bound(names.begin(), names.end(), start);
    for (; position != names.end() && buckets.size() < maximum; ++position) {
      if (!end_marker.empty() && *position >= end_marker) {
        break;
      }
      auto& row = buckets.emplace_back();
      row.bucket.tenant = tenant;
      row.bucket.name = *position;
      if (need_stats) {
        row.placement_rule.name = "standard";
      }
      row.count = need_stats ? 3 : 1;
      row.size = need_stats ? 17 : 7;
      row.size_rounded = 4096;
    }
    if (position != names.end() && (end_marker.empty() || *position < end_marker)) {
      next_marker = buckets.back().bucket.name;
      if (repeat_marker && !start.empty()) {
        next_marker = start;
      }
    }
    return 0;
  }

};

class OwnerListing
{
protected:
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};

  scope_guard<std::function<void()>> restore_context {
      std::in_place, [prior = std::exchange(TOPNSPC::global::g_ceph_context, &context)] {
        TOPNSPC::global::g_ceph_context = prior;
      }};

  RGWProcessEnv process;

  RGWEnv environment;

  OwnerClient client {environment};

  RGWRestfulIO io {&context, &client};

  req_state state {&context, process, &environment, 0};

  OwnerDriver driver;

  OwnerAccountService account_service {context};
  RGWRados native_rados;
  std::unique_ptr<rgw::SiteConfig> site {rgw::SiteConfig::make_fake()};

  int listing_result = 0;

  unsigned formatted_names = 0;

public:
  OwnerListing()
  {
    REQUIRE(0 == context._conf.set_val("rgw_list_buckets_max_chunk", "2"));
    REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "ordinary-s3"));
    context._conf.apply_changes(nullptr);
    state.user = std::make_unique<OwnerUser>();
    state.owner.id = state.user->get_id();
    state.cio = &io;
    state.auth.identity = std::make_unique<rgw::auth::LocalApplier>(
        &context, std::make_unique<OwnerUser>(), std::nullopt, std::vector<rgw::IAM::Policy> {}, "",
        std::nullopt, "");
  }

public:
  OwnerUser& owner_user() { return static_cast<OwnerUser&>(*state.user); }

  void check_native_directory_statistics(const bool live) const
  {
    const auto details = live ? rgw::salad::owner_bucket_details::live_stats
                              : rgw::salad::owner_bucket_details::cached;
    CHECK(0 == driver.sal_calls);
    CHECK((driver.detail_requests == std::vector(3, details)));
    CHECK(client.headers.at("X-Account-Object-Count") == (live ? "15" : "5"));
    CHECK(client.headers.at("X-Account-Bytes-Used") == (live ? "85" : "35"));
    CHECK(client.headers.at("X-Account-Storage-Policy-Standard-Container-Count")
          == (live ? "5" : "0"));
  }

  void use_bound_reader(bool bound)
  {
    if (!bound) {
      return;
    }
    account_service.info = owner_user().info;
    account_service.attrs = owner_user().attrs;
    native_rados.svc.user = &account_service;
    process.owner_user = rgw::salad::bind_owner_user(native_rados);
    process.site = site.get();
    auto& group = const_cast<RGWZoneGroup&>(site->get_zonegroup());
    group.placement_targets["standard"] = {};
    group.placement_targets["unused"] = {};
    process.owner_buckets = [this](const DoutPrefixProvider *, const optional_yield&,
                                   const rgw::salad::owner_bucket_request& request,
                                   std::vector<RGWBucketEnt>& buckets, std::string& cursor) {
      CHECK(request.owner == state.owner.id);
      driver.detail_requests.push_back(request.details);
      const int ret = driver.read_page(request.tenant, request.marker, request.end_marker,
          request.maximum, rgw::salad::owner_bucket_details::live_stats == request.details,
          buckets, cursor);
      if (ret < 0) {
        return ret;
      }
      if (rgw::salad::owner_bucket_details::metadata == request.details) {
        for (auto& row : buckets) {
          if (row.bucket.name == driver.missing_metadata) {
            row.placement_rule.storage_class = "COLD";
            continue;
          }
          row.placement_rule.name = "standard";
        }
      }
      return 0;
    };
  }

  ~OwnerListing()
  {
    if (!driver.detail_requests.empty()) {
      CHECK(0 == driver.sal_calls);
    }
  }

  void s3(const std::string& query, const RGWFormat format,
          const bool bound = true, const std::string_view profile = "ordinary-s3")
  {
    REQUIRE(0 == context._conf.set_val("rgw_salad_profile", std::string {profile}));
    context._conf.apply_changes(nullptr);
    use_bound_reader(bound);
    state.dialect = "s3";
    state.prot_flags = RGW_REST_S3;
    state.format = format;
    if (RGWFormat::XML == format) {
      state.formatter = new OwnerXMLFormatter(formatted_names);
    }
    if (RGWFormat::JSON == format) {
      state.formatter = new ceph::JSONFormatter(false);
    }
    state.info.args.set(query);
    REQUIRE(0 == state.info.args.parse(&state));

    RGWListBuckets_ObjStore_S3 op;
    op.init(&driver, &state, nullptr);
    op.execute(null_yield);
    listing_result = op.get_ret();
  }

  void swift(const std::string& query, const RGWFormat format, const bool content_length)
  {
    REQUIRE(context._conf.set_val("rgw_swift_enforce_content_length",
                                  content_length ? "true" : "false") == 0);
    context._conf.apply_changes(nullptr);
    state.dialect = "swift";
    state.prot_flags = RGW_REST_SWIFT;
    state.format = format;
    switch (format) {
    default:
      FAIL("unsupported test response format");
    case RGWFormat::JSON:
      state.formatter = new ceph::JSONFormatter(false);
      break;
    case RGWFormat::XML:
      state.formatter = new ceph::XMLFormatter(false);
      break;
    case RGWFormat::PLAIN:
      state.formatter = new RGWFormatter_Plain;
      break;
    }
    state.info.args.set(query);
    REQUIRE(0 == state.info.args.parse(&state));

    RGWListBuckets_ObjStore_SWIFT op;
    op.init(&driver, &state, nullptr);
    op.execute(null_yield);
  }

  std::vector<std::string> response_names(const RGWFormat format)
  {
    std::vector<std::pair<std::size_t, std::string>> positions;
    for (const auto& name : driver.names) {
      std::string token = "\"" + name + "\"";
      if (RGWFormat::JSON == format && "s3" == state.dialect) {
        token = "\"Name\":\"" + name + "\"";
      }
      if (format == RGWFormat::XML) {
        token = "<name>" + name + "</name>";
        if ("s3" == state.dialect) {
          token = "<Name>" + name + "</Name>";
        }
      }
      if (format == RGWFormat::PLAIN) {
        token = name;
      }
      const auto position = client.body.find(token);
      if (position != std::string::npos) {
        CHECK(client.body.find(token, position + token.size()) == std::string::npos);
        if (format == RGWFormat::PLAIN) {
          CHECK((position == 0 || client.body[position - 1] == '\n'));
          CHECK((position + token.size() == client.body.size() ||
                 client.body[position + token.size()] == '\n'));
        }
        positions.emplace_back(position, name);
      }
    }
    std::sort(positions.begin(), positions.end());
    std::vector<std::string> names;
    for (const auto& [position, name] : positions) {
      names.push_back(name);
    }
    return names;
  }

};

struct StoppingOwnerListing final : RGWListBuckets
{
  std::vector<std::string> names;

  std::size_t stop_after = std::numeric_limits<std::size_t>::max();

  unsigned begins = 0;
  unsigned ends = 0;

  int64_t requested_limit = -1;

  std::string requested_marker;

public:
  int get_params(optional_yield) override
  {
    limit = requested_limit;
    marker = requested_marker;
    return 0;
  }

  bool handle_listing_chunk(std::span<RGWBucketEnt> buckets) override
  {
    for (const auto& row : buckets) {
      names.push_back(row.bucket.name);
      if (names.size() == stop_after) {
        return false;
      }
    }
    return true;
  }

  void send_response_begin(bool) override { ++begins; }
  void send_response_data(std::span<const RGWBucketEnt>) override {}
  void send_response_end() override { ++ends; }

};

TEST_CASE_METHOD(OwnerListing, "owner listing stops fetching when its consumer stops",
                 "[rgw][owner-listing]")
{
  use_bound_reader(GENERATE(false, true));
  const auto accepted = GENERATE(1u, 2u, 3u);
  StoppingOwnerListing op;
  op.stop_after = accepted;
  op.init(&driver, &state, nullptr);
  op.execute(null_yield);

  CHECK(0 == op.get_ret());
  CHECK(op.names ==
        std::vector<std::string>(driver.names.begin(), driver.names.begin() + accepted));
  CHECK(driver.calls == (accepted + 1) / 2);
  CHECK(1 == op.begins);
  CHECK(1 == op.ends);
}

TEST_CASE_METHOD(OwnerListing, "owner listing completes or honors its explicit limit",
                 "[rgw][owner-listing]")
{
  use_bound_reader(GENERATE(false, true));
  const auto limit = GENERATE(-1, 0, 1, 2, 4);
  StoppingOwnerListing op;
  op.requested_limit = limit;
  op.init(&driver, &state, nullptr);
  op.execute(null_yield);

  const auto expected = limit < 0 ? driver.names.size() : static_cast<std::size_t>(limit);
  CHECK(0 == op.get_ret());
  CHECK(op.names.size() == expected);
  CHECK(driver.calls == (expected + 1) / 2);
  CHECK(1 == op.begins);
  CHECK(1 == op.ends);
}

TEST_CASE_METHOD(OwnerListing, "Swift HEAD preserves enumeration errors before reading metadata",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(GENERATE(false, true));
  driver.fail_on_page = GENERATE(1u, 2u);
  RGWStatAccount_ObjStore_SWIFT op;
  op.init(&driver, &state, nullptr);
  op.execute(null_yield);

  CHECK(op.get_ret() == -EIO);
  CHECK(driver.calls == driver.fail_on_page);
  CHECK(0 == owner_user().attr_reads);
}

TEST_CASE_METHOD(OwnerListing, "owner listing resumes after the last accepted row",
                 "[rgw][owner-listing]")
{
  use_bound_reader(GENERATE(false, true));
  StoppingOwnerListing first;
  first.stop_after = GENERATE(1u, 2u, 3u);
  first.init(&driver, &state, nullptr);
  first.execute(null_yield);
  REQUIRE(first.names.size() == first.stop_after);

  StoppingOwnerListing second;
  second.requested_marker = first.names.back();
  second.init(&driver, &state, nullptr);
  second.execute(null_yield);
  first.names.insert(first.names.end(), second.names.begin(), second.names.end());

  CHECK(0 == second.get_ret());
  CHECK(first.names == driver.names);
}

TEST_CASE_METHOD(OwnerListing, "Swift HEAD retains metadata success and failure",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(GENERATE(false, true));
  owner_user().attr_error = GENERATE(0, -EACCES);
  RGWStatAccount_ObjStore_SWIFT op;
  op.init(&driver, &state, nullptr);
  op.execute(null_yield);

  CHECK(op.get_ret() == owner_user().attr_error);
  CHECK(3 == driver.calls);
  CHECK(1 == owner_user().attr_reads);
}

TEST_CASE_METHOD(OwnerListing, "Swift account headers cover every page and response window",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(GENERATE(false, true));
  const auto content_length = GENERATE(false, true);
  const auto format = GENERATE(RGWFormat::JSON, RGWFormat::XML, RGWFormat::PLAIN);
  const auto window = GENERATE(0u, 1u, 2u, 3u, 4u, 5u, 6u, 7u);
  const std::vector<std::string> queries {"",
                                          "limit=0",
                                          "limit=1",
                                          "marker=bb&end_marker=ee",
                                          "prefix=d&limit=1",
                                          "reverse&limit=2",
                                          "reverse&marker=dd&limit=1",
                                          "prefix=z"};
  const std::vector<std::vector<std::string>> expected {
      {"aa", "bb", "cc", "dd", "ee"}, {}, {"aa"}, {"cc", "dd"}, {"dd"}, {"ee", "dd"}, {"cc"}, {}};

  swift(queries[window], format, content_length);

  CHECK(3 == driver.calls);
  CHECK("5" == client.headers.at("X-Account-Container-Count"));
  CHECK("15" == client.headers.at("X-Account-Object-Count"));
  CHECK("85" == client.headers.at("X-Account-Bytes-Used"));
  CHECK("20480" == client.headers.at("X-Account-Bytes-Used-Actual"));
  CHECK("5" == client.headers.at("X-Account-Storage-Policy-Standard-Container-Count"));
  CHECK("0" == client.headers.at("X-Account-Storage-Policy-Unused-Container-Count"));
  CHECK(response_names(format) == expected[window]);
  CHECK(1 == client.completed_headers);
  CHECK(client.status == (format == RGWFormat::PLAIN && expected[window].empty() ? 204 : 200));
  CHECK(client.headers.contains("Content-Length") == content_length);
}

TEST_CASE_METHOD(OwnerListing, "Swift stats false keeps cached enumeration and omits row counters",
                 "[rgw][owner-listing][swift]")
{
  const auto bound = GENERATE(false, true);
  use_bound_reader(bound);
  swift("stats=false&prefix=d&limit=1", RGWFormat::JSON, false);

  CHECK(driver.stats_requests == std::vector<bool> {false, false, false});
  CHECK("5" == client.headers.at("X-Account-Container-Count"));
  CHECK("5" == client.headers.at("X-Account-Object-Count"));
  CHECK("35" == client.headers.at("X-Account-Bytes-Used"));
  CHECK((driver.detail_requests.empty() ? "0" : "5")
        == client.headers.at("X-Account-Storage-Policy-Standard-Container-Count"));
  CHECK_FALSE(client.headers.contains("X-Account-Storage-Policy--Container-Count"));
  CHECK(response_names(RGWFormat::JSON) == std::vector<std::string> {"dd"});
  CHECK(client.body.find("\"count\"") == std::string::npos);
  CHECK(client.body.find("\"bytes\"") == std::string::npos);
  if (!driver.detail_requests.empty()) {
    CHECK(3 == driver.detail_requests.size());
    CHECK(std::ranges::all_of(driver.detail_requests, [](const auto details) {
      return rgw::salad::owner_bucket_details::metadata == details;
    }));
  }
}

TEST_CASE_METHOD(OwnerListing, "Swift cached policy totals retain unclassified directory rows",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(true);
  driver.missing_metadata = "cc";
  swift("stats=false", RGWFormat::JSON, false);
  CHECK("5" == client.headers.at("X-Account-Container-Count"));
  CHECK("5" == client.headers.at("X-Account-Object-Count"));
  CHECK("35" == client.headers.at("X-Account-Bytes-Used"));
  CHECK("4" == client.headers.at("X-Account-Storage-Policy-Standard-Container-Count"));
  CHECK("4" == client.headers.at("X-Account-Storage-Policy-Standard-Object-Count"));
  CHECK("28" == client.headers.at("X-Account-Storage-Policy-Standard-Bytes-Used"));
  CHECK_FALSE(client.headers.contains("X-Account-Storage-Policy--Container-Count"));
  CHECK(response_names(RGWFormat::JSON) == driver.names);
  for (const auto& [name, value] : client.headers) {
    if (name.starts_with("X-Account-Storage-Policy-")) {
      CHECK((name.starts_with("X-Account-Storage-Policy-Standard-") ||
             name.starts_with("X-Account-Storage-Policy-Unused-")));
    }
  }
}

TEST_CASE_METHOD(OwnerListing, "Swift HEAD rejects a nonadvancing page before metadata work",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(GENERATE(false, true));
  driver.repeat_marker = true;
  driver.fail_on_page = 3;
  RGWStatAccount_ObjStore_SWIFT op;
  op.init(&driver, &state, nullptr);
  op.execute(null_yield);
  CHECK(-EIO == op.get_ret());
  CHECK(2 == driver.calls);
  CHECK(0 == owner_user().attr_reads);
}

TEST_CASE_METHOD(OwnerListing,
                 "Swift empty and page-boundary accounts retain their complete totals",
                 "[rgw][owner-listing][swift]")
{
  const auto count = GENERATE(0u, 1u, 2u, 3u);
  const auto format = GENERATE(RGWFormat::JSON, RGWFormat::XML, RGWFormat::PLAIN);
  const auto content_length = GENERATE(false, true);
  driver.names.resize(count);
  swift("", format, content_length);

  CHECK(driver.calls == std::max(1u, (count + 1) / 2));
  CHECK(client.headers.at("X-Account-Container-Count") == std::to_string(count));
  CHECK(client.headers.at("X-Account-Object-Count") == std::to_string(count * 3));
  CHECK(client.headers.at("X-Account-Bytes-Used") == std::to_string(count * 17));
  CHECK(response_names(format) == driver.names);
  CHECK(client.status == (format == RGWFormat::PLAIN && count == 0 ? 204 : 200));
}

TEST_CASE_METHOD(OwnerListing, "Swift rejects invalid limits before enumerating an account",
                 "[rgw][owner-listing][swift]")
{
  const auto query = GENERATE("limit=-1", "limit=10001", "limit=bad");
  swift(query, RGWFormat::JSON, false);

  CHECK(0 == driver.calls);
  CHECK(0 == driver.sal_calls);
  CHECK(0 == driver.zone_reads);
  CHECK(0 == owner_user().attr_reads);
  CHECK(client.status == (std::string_view {query} == "limit=bad" ? 400 : 412));
}

TEST_CASE_METHOD(OwnerListing, "Swift does not publish a successful partial account response",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(GENERATE(false, true));
  driver.fail_on_page = GENERATE(1u, 2u, 3u);
  const auto content_length = GENERATE(false, true);
  const auto query = GENERATE("", "stats=false");
  swift(query, RGWFormat::JSON, content_length);

  CHECK(500 == client.status);
  CHECK(response_names(RGWFormat::JSON).empty());
  CHECK(1 == client.completed_headers);
}

TEST_CASE_METHOD(OwnerListing, "Swift rejects a provider that repeats its continuation marker",
                 "[rgw][owner-listing][swift]")
{
  use_bound_reader(GENERATE(false, true));
  driver.repeat_marker = true;
  swift("", RGWFormat::JSON, false);

  CHECK(2 == driver.calls);
  CHECK(500 == client.status);
  CHECK(response_names(RGWFormat::JSON).empty());
  CHECK(1 == client.completed_headers);
}

TEST_CASE_METHOD(OwnerListing, "S3 owner listing uses native pages without SAL enumeration",
                 "[rgw][owner-listing][s3]")
{
  const auto format = GENERATE(RGWFormat::XML, RGWFormat::JSON);
  const auto window = GENERATE(0u, 1u, 2u);
  const std::vector<std::string> queries {"", "max-buckets=1",
                                         "max-buckets=2&continuation-token=bb"};
  const std::vector<std::vector<std::string>> expected {
    {"aa", "bb", "cc", "dd", "ee"}, {"aa"}, {"cc", "dd"}};
  s3(queries[window], format);

  CHECK(0 == listing_result);
  CHECK(200 == client.status);
  CHECK(driver.calls == (0 == window ? 3 : 1));
  CHECK(0 == driver.sal_calls);
  CHECK(0 == driver.zone_reads);
  CHECK(0 == owner_user().attr_reads);
  CHECK(response_names(format) == expected[window]);
  if (RGWFormat::JSON == format) {
    JSONParser parser;
    CHECK(parser.parse(client.body.data(), static_cast<int>(client.body.size())));
  }
}

TEST_CASE_METHOD(OwnerListing, "S3 owner listing retains its backend across experimental profiles",
                 "[rgw][owner-listing][s3]")
{
  const auto format = GENERATE(RGWFormat::XML, RGWFormat::JSON);
  const auto native = GENERATE(false, true);
  const auto profile = GENERATE("none", "ordinary-s3");
  const auto window = GENERATE(0u, 1u, 2u);
  const std::vector<std::string> queries {"", "max-buckets=1",
                                         "max-buckets=2&continuation-token=bb"};
  const std::vector<std::vector<std::string>> expected {
    {"aa", "bb", "cc", "dd", "ee"}, {"aa"}, {"cc", "dd"}};
  s3(queries[window], format, native, profile);

  CHECK(0 == listing_result);
  CHECK(200 == client.status);
  CHECK(driver.calls == (0 == window ? 3 : 1));
  CHECK(driver.sal_calls == (native ? 0 : driver.calls));
  CHECK(driver.detail_requests.size() == (native ? driver.calls : 0));
  CHECK(0 == driver.zone_reads);
  CHECK(response_names(format) == expected[window]);
  CHECK(0 == owner_user().attr_reads);
  CHECK(driver.stats_requests == std::vector<bool>(driver.calls, false));
  CHECK(1 == client.completed_headers);
}

TEST_CASE_METHOD(OwnerListing, "S3 validates listing parameters before either backend reads",
                 "[rgw][owner-listing][s3]")
{
  const auto query = GENERATE("max-buckets=0", "max-buckets=-1", "max-buckets=10001",
                               "max-buckets=bad");
  const auto native = GENERATE(false, true);
  const auto profile = GENERATE("none", "ordinary-s3");
  s3(query, RGWFormat::XML, native, profile);

  CHECK(-EINVAL == listing_result);
  CHECK(400 == client.status);
  CHECK(0 == driver.calls);
  CHECK(0 == driver.sal_calls);
  CHECK(0 == driver.zone_reads);
  CHECK(response_names(RGWFormat::XML).empty());
  CHECK(1 == client.completed_headers);
}

TEST_CASE_METHOD(OwnerListing, "S3 retains empty and page-boundary owner listings on either path",
                 "[rgw][owner-listing][s3]")
{
  const auto count = GENERATE(0u, 1u, 2u, 3u, 5u);
  const auto format = GENERATE(RGWFormat::XML, RGWFormat::JSON);
  const auto bound = GENERATE(false, true);
  driver.names.resize(count);
  s3("", format, bound);

  CHECK(0 == listing_result);
  CHECK(200 == client.status);
  CHECK(response_names(format) == driver.names);
  CHECK(driver.calls == std::max(1u, (count + 1) / 2));
  CHECK(driver.sal_calls == (bound ? 0 : driver.calls));
  CHECK(0 == driver.zone_reads);
  CHECK(1 == client.completed_headers);
}

TEST_CASE_METHOD(OwnerListing, "S3 owner listing preserves backend failures across profiles",
                 "[rgw][owner-listing][s3]")
{
  const auto native = GENERATE(false, true);
  const auto profile = GENERATE("none", "ordinary-s3");
  driver.fail_on_page = 1;
  s3("", RGWFormat::XML, native, profile);

  CHECK(-EIO == listing_result);
  CHECK(500 == client.status);
  CHECK(1 == driver.calls);
  CHECK(driver.sal_calls == (native ? 0 : 1));
  CHECK(response_names(RGWFormat::XML).empty());
  CHECK(1 == client.completed_headers);
}

TEST_CASE_METHOD(OwnerListing, "native S3 listing failures never retry through SAL",
                 "[rgw][owner-listing][s3]")
{
  driver.fail_on_page = GENERATE(1u, 2u, 3u);
  s3("", GENERATE(RGWFormat::XML, RGWFormat::JSON));

  CHECK(-EIO == listing_result);
  CHECK(0 == driver.sal_calls);
  CHECK(driver.calls == driver.fail_on_page);
  CHECK(client.body.find("</ListAllMyBucketsResult>") == std::string::npos);
  if (1 < driver.fail_on_page && RGWFormat::JSON == state.format) {
    JSONParser parser;
    CHECK_FALSE(parser.parse(client.body.data(), static_cast<int>(client.body.size())));
  }
}

TEST_CASE_METHOD(OwnerListing, "native S3 listing rejects nonadvancing continuation",
                 "[rgw][owner-listing][s3]")
{
  driver.repeat_marker = true;
  s3("", RGWFormat::XML);

  CHECK(-EIO == listing_result);
  CHECK(2 == driver.calls);
  CHECK(0 == driver.sal_calls);
}

TEST_CASE_METHOD(OwnerListing, "S3 owner listing preserves native exception error semantics",
                 "[rgw][owner-listing][s3]")
{
  const auto format = GENERATE(RGWFormat::XML, RGWFormat::JSON);
  driver.throw_on_page = GENERATE(1u, 2u, 3u);
  s3("", format);

  CHECK(-EIO == listing_result);
  CHECK(0 == driver.sal_calls);
  CHECK(driver.throw_on_page == driver.calls);
  CHECK(1 == client.completed_headers);
  CHECK(client.body.find("</ListAllMyBucketsResult>") == std::string::npos);
  if (1 < driver.throw_on_page && RGWFormat::JSON == format) {
    JSONParser parser;
    CHECK_FALSE(parser.parse(client.body.data(), static_cast<int>(client.body.size())));
  }
}

TEST_CASE_METHOD(OwnerListing, "S3 owner cancellation unwinds without finishing a response",
                 "[rgw][owner-listing][s3]")
{
  const auto format = GENERATE(RGWFormat::XML, RGWFormat::JSON);
  driver.cancel_on_page = GENERATE(1u, 2u, 3u);
  REQUIRE_THROWS_AS(s3("", format), boost::coroutines::detail::forced_unwind);

  CHECK(0 == driver.sal_calls);
  CHECK(driver.cancel_on_page == driver.calls);
  CHECK(client.completed_headers == (1 == driver.cancel_on_page ? 0 : 1));
  CHECK(client.body.find("</ListAllMyBucketsResult>") == std::string::npos);
  if (RGWFormat::JSON == format) {
    JSONParser parser;
    CHECK_FALSE(parser.parse(client.body.data(), static_cast<int>(client.body.size())));
  }
}

TEST_CASE_METHOD(OwnerListing, "bound owner capability is authoritative across remaining feature controls",
                 "[rgw][owner-listing][routing]")
{
  const auto bound = GENERATE(false, true);
  const auto profile = GENERATE("none", "ordinary-s3");
  const bool native = bound;
  s3("", RGWFormat::XML, bound, profile);

  CHECK(0 == listing_result);
  CHECK(response_names(RGWFormat::XML) == driver.names);
  CHECK(driver.sal_calls == (native ? 0 : 3));
  CHECK(driver.detail_requests.size() == (native ? 3 : 0));
  CHECK(formatted_names == (native ? 0 : driver.names.size()));
}

TEST_CASE_METHOD(OwnerListing, "owner request keeps its backend and formatter across runtime changes",
                 "[rgw][owner-listing][routing]")
{
  const auto native = GENERATE(false, true);
  driver.on_page = [this, native] {
    REQUIRE(0 == context._conf.set_val("rgw_salad_profile", native ? "none" : "ordinary-s3"));
    context._conf.apply_changes(nullptr);
  };
  s3("", RGWFormat::XML, native, native ? "ordinary-s3" : "none");

  CHECK(0 == listing_result);
  CHECK(response_names(RGWFormat::XML) == driver.names);
  CHECK(driver.sal_calls == (native ? 0 : 3));
  CHECK(driver.detail_requests.size() == (native ? 3 : 0));
  CHECK(formatted_names == (native ? 0 : driver.names.size()));
}

TEST_CASE_METHOD(OwnerListing, "owner generator selects before its first suspension",
                 "[rgw][owner-listing][routing]")
{
  const auto native = GENERATE(false, true);
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", native ? "ordinary-s3" : "none"));
  context._conf.apply_changes(nullptr);
  use_bound_reader(native);
  auto pages = rgw::salad::owner_bucket_pages(process.owner_buckets, driver, &state, null_yield,
    state.owner.id, "tenant", 2, rgw::salad::owner_bucket_details::cached);
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", native ? "none" : "ordinary-s3"));
  context._conf.apply_changes(nullptr);

  unsigned count = 0;
  for (auto page : pages) {
    REQUIRE(page);
    count += page->size();
  }

  CHECK(driver.names.size() == count);
  CHECK(driver.sal_calls == (native ? 0 : 3));
  CHECK(driver.detail_requests.size() == (native ? 3 : 0));
}

TEST_CASE_METHOD(OwnerListing, "Swift metadata preparation does not replace its native directory",
                 "[rgw][owner-listing][swift][routing]")
{
  const auto live = GENERATE(false, true);
  use_bound_reader(true);
  process.owner_user = nullptr;
  swift(live ? "stats=true" : "stats=false", RGWFormat::JSON, false);

  CHECK(200 == client.status);
  CHECK(0 == account_service.reads);
  CHECK(1 == owner_user().attr_reads);
  CHECK(1 == driver.zone_reads);
  check_native_directory_statistics(live);
  CHECK(response_names(RGWFormat::JSON) == driver.names);
}

TEST_CASE_METHOD(OwnerListing, "native Swift account preparation and response avoid SAL user and zone reads",
                 "[rgw][owner-listing][swift][routing]")
{
  use_bound_reader(true);
  const auto content_length = GENERATE(false, true);
  owner_user().attr_error = -EACCES;
  owner_user().maximum_override = 71;
  account_service.info.max_buckets = 37;
  account_service.info.temp_url_keys[0] = "native-temp-url";
  account_service.attrs[RGW_ATTR_META_PREFIX "source"].append("native-view");
  state.perm_mask = RGW_PERM_FULL_CONTROL;
  swift("stats=false", RGWFormat::JSON, content_length);

  CHECK(200 == client.status);
  CHECK(1 == account_service.reads);
  CHECK(0 == owner_user().attr_reads);
  CHECK(0 == driver.zone_reads);
  CHECK(0 == driver.sal_calls);
  CHECK("37" == client.headers.at("X-Account-Meta-Quota-Containers"));
  CHECK("native-temp-url" == client.headers.at("X-Account-Meta-Temp-Url-Key"));
  CHECK("native-view" == client.headers.at("X-Account-Meta-Source"));
  CHECK("5" == client.headers.at("X-Account-Storage-Policy-Standard-Container-Count"));
  CHECK(response_names(RGWFormat::JSON) == driver.names);
}

TEST_CASE_METHOD(OwnerListing, "other backplanes preserve SAL display and limit overrides",
                 "[rgw][owner-listing][swift][routing]")
{
  use_bound_reader(false);
  context._conf.apply_changes(nullptr);
  owner_user().display_override = "legacy-display";
  owner_user().maximum_override = 71;
  swift("", RGWFormat::XML, GENERATE(false, true));

  CHECK(200 == client.status);
  CHECK(0 == account_service.reads);
  CHECK(1 == owner_user().attr_reads);
  CHECK(3 == driver.sal_calls);
  CHECK("71" == client.headers.at("X-Account-Meta-Quota-Containers"));
  CHECK(client.body.contains("name=\"legacy-display\""));
}

TEST_CASE_METHOD(OwnerListing, "native account preparation failure never retries through SAL",
                 "[rgw][owner-listing][swift][routing]")
{
  use_bound_reader(true);
  account_service.failure = -EIO;
  swift("", RGWFormat::JSON, GENERATE(false, true));

  CHECK(500 == client.status);
  CHECK(1 == account_service.reads);
  CHECK(0 == owner_user().attr_reads);
  CHECK(0 == driver.zone_reads);
  CHECK(0 == driver.calls);
  CHECK(0 == driver.sal_calls);
  CHECK(response_names(RGWFormat::JSON).empty());
}
TEST_CASE_METHOD(OwnerListing, "cross-account Swift keeps its metadata target with native enumeration",
                 "[rgw][owner-listing][swift][routing]")
{
  const auto live = GENERATE(false, true);
  use_bound_reader(true);
  const rgw_user target {"metadata", "target"};
  state.account_name = target.to_str();
  owner_user().info.user_id = target;
  owner_user().display_override = "target-display";
  owner_user().info.temp_url_keys[0] = "target-temp-url";
  owner_user().attrs[RGW_ATTR_META_PREFIX "source"].append("target-view");
  state.perm_mask = RGW_PERM_FULL_CONTROL;
  swift(live ? "stats=true" : "stats=false", RGWFormat::XML, GENERATE(false, true));

  CHECK(200 == client.status);
  CHECK(0 == account_service.reads);
  CHECK(1 == owner_user().attr_reads);
  check_native_directory_statistics(live);
  CHECK("target-view" == client.headers.at("X-Account-Meta-Source"));
  CHECK("target-temp-url" == client.headers.at("X-Account-Meta-Temp-Url-Key"));
  CHECK(client.body.contains("name=\"target-display\""));
}

TEST_CASE_METHOD(OwnerListing, "owner account pages preserve the selected tenant contract",
                 "[rgw][owner-listing][swift][routing]")
{
  const auto native = GENERATE(false, true);
  const rgw_user target {"metadata", "target"};
  state.owner.id = target;
  state.account_name = target.to_str();
  state.system_request = true;
  owner_user().info.user_id = target;
  use_bound_reader(native);
  REQUIRE(0 == context._conf.set_val("rgw_salad_profile", "none"));
  context._conf.apply_changes(nullptr);
  swift("stats=false", RGWFormat::JSON, false);

  CHECK(200 == client.status);
  CHECK(driver.tenants == std::vector<std::string>(3, native ? "metadata" : "tenant"));
  CHECK(driver.sal_calls == (native ? 0 : 3));
  CHECK(account_service.reads == (native ? 1 : 0));
}

TEST_CASE_METHOD(OwnerListing, "non-RGW account metadata preserves native directory enumeration",
                 "[rgw][owner-listing][swift][routing]")
{
  const auto live = GENERATE(false, true);
  const auto kind = GENERATE(TYPE_KEYSTONE, TYPE_LDAP, TYPE_ROLE, TYPE_WEB, TYPE_ROOT);
  auto identity_user = std::make_unique<OwnerUser>();
  identity_user->info.type = kind;
  state.auth.identity = std::make_unique<rgw::auth::LocalApplier>(
    &context, std::move(identity_user), std::nullopt, std::vector<rgw::IAM::Policy> {}, "",
    std::nullopt, "");
  use_bound_reader(true);
  swift(live ? "stats=true" : "stats=false", RGWFormat::JSON, false);

  CHECK(200 == client.status);
  CHECK(0 == account_service.reads);
  CHECK(1 == owner_user().attr_reads);
  check_native_directory_statistics(live);
}

} // anonymous namespace
