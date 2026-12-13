// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/owner_bucket_pages.h"
#include "rgw_common.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <stdexcept>
#include <utility>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <boost/coroutine/exceptions.hpp>

namespace {

namespace salad = rgw::salad;

struct SourcePage final {
  std::vector<std::string> names;

  std::string cursor;
};

struct PageSource final
{
  std::vector<SourcePage> replies {{{"aa", "bb"}, "bb"}, {{"cc"}, ""}};

  std::vector<rgw_owner> owners;

  std::vector<std::string> tenants;

  std::vector<std::string> markers;
  std::vector<std::string> upper_bounds;

  std::vector<uint64_t> limits;

  std::vector<salad::owner_bucket_details> details;

  unsigned fail_at = 0;
  unsigned calls = 0;

public:
  salad::owner_bucket_reader reader()
  {
    return [this](const DoutPrefixProvider *, const optional_yield&,
                   const salad::owner_bucket_request& request,
                   std::vector<RGWBucketEnt>& rows, std::string& cursor) {
      ++calls;
      owners.push_back(request.owner);
      tenants.push_back(request.tenant);
      markers.push_back(request.marker);
      upper_bounds.push_back(request.end_marker);
      limits.push_back(request.maximum);
      details.push_back(request.details);
      if (calls == fail_at) {
        return -EACCES;
      }

      REQUIRE(calls <= replies.size());
      rows.clear();
      for (const auto& name : replies[calls - 1].names) {
        auto& row = rows.emplace_back();
        row.bucket.name = name;
      }
      cursor = replies[calls - 1].cursor;
      return 0;
    };
  }

};

TEST_CASE("owner page generator freezes selection before lazy iteration",
          "[rgw][owner-buckets][generator]")
{
  PageSource source;
  rgw_owner owner {rgw_user {"owner-tenant", "owner", "namespace"}};
  std::string tenant {"output-tenant"};
  auto pages = salad::owner_bucket_pages(source.reader(), nullptr, null_yield,
      owner, tenant, 2, salad::owner_bucket_details::cached);
  CHECK(0 == source.calls);

  owner = rgw_account_id {"changed-owner"};
  tenant = "changed-tenant";
  std::vector<std::string> names;
  const RGWBucketEnt *buffer = nullptr;
  for (auto page : pages) {
    REQUIRE(page);
    if (!buffer) {
      buffer = page->data();
    }
    CHECK(buffer == page->data());
    for (auto& row : *page) {
      names.push_back(row.bucket.name);
      row.count = 17;
    }
  }

  CHECK(names == std::vector<std::string> {"aa", "bb", "cc"});
  CHECK(2 == source.owners.size());
  CHECK(std::ranges::all_of(source.owners, [](const auto& value) {
    return rgw_owner {rgw_user {"owner-tenant", "owner", "namespace"}} == value;
  }));
  CHECK(source.tenants == std::vector<std::string>(2, "output-tenant"));
  CHECK(source.markers == std::vector<std::string> {"", "bb"});
  CHECK(source.upper_bounds == std::vector<std::string>(2, ""));
  CHECK(source.limits == std::vector<uint64_t>(2, 2));
  CHECK(2 == source.details.size());
  CHECK(std::ranges::all_of(source.details, [](const auto value) {
    return salad::owner_bucket_details::cached == value;
  }));
}

TEST_CASE("owner page generator stops reading when its consumer stops",
          "[rgw][owner-buckets][generator]")
{
  PageSource source;
  for (auto page : salad::owner_bucket_pages(source.reader(), nullptr, null_yield,
      rgw_user {"owner"}, "tenant", 2, salad::owner_bucket_details::cached)) {
    REQUIRE(page);
    CHECK(2 == page->size());
    break;
  }
  CHECK(1 == source.calls);
}

TEST_CASE("owner page generator reports errors after already consumed pages",
          "[rgw][owner-buckets][generator]")
{
  PageSource source;
  source.fail_at = GENERATE(1u, 2u);
  unsigned accepted = 0;
  unsigned errors = 0;
  for (auto page : salad::owner_bucket_pages(source.reader(), nullptr, null_yield,
      rgw_user {"owner"}, "tenant", 2, salad::owner_bucket_details::live_stats)) {
    if (!page) {
      CHECK(-EACCES == page.error());
      ++errors;
      continue;
    }
    accepted += page->size();
  }
  CHECK(1 == errors);
  CHECK((1 == source.fail_at ? 0 : 2) == accepted);
  CHECK(source.fail_at == source.calls);
}

TEST_CASE("owner page generator rejects oversized or nonadvancing provider pages",
          "[rgw][owner-buckets][generator]")
{
  PageSource source;
  const auto fault = GENERATE(0, 1, 2);
  source.replies = {{{"aa"}, "aa"}, {{"bb"}, 0 == fault ? "aa" : "0"}};
  if (2 == fault) {
    source.replies = {{{"bb", "cc", "dd"}, "dd"}};
  }
  unsigned errors = 0;
  unsigned accepted = 0;
  for (auto page : salad::owner_bucket_pages(source.reader(), nullptr, null_yield,
      rgw_user {"owner"}, "tenant", 2, salad::owner_bucket_details::cached)) {
    if (page) {
      accepted += page->size();
      continue;
    }
    CHECK(-EIO == page.error());
    ++errors;
  }
  CHECK(1 == errors);
  CHECK((2 == fault ? 1 : 2) == source.calls);
  CHECK((2 == fault ? 0 : 1) == accepted);
}

TEST_CASE("owner page generator retains empty advancing and terminal pages",
          "[rgw][owner-buckets][generator]")
{
  PageSource source;
  source.replies = {{{}, "aa"}, {{"bb"}, "bb"}, {{}, ""}};
  std::vector<std::size_t> sizes;
  for (auto page : salad::owner_bucket_pages(source.reader(), nullptr, null_yield,
      rgw_account_id {"account"}, "tenant",
      std::numeric_limits<uint64_t>::max(), salad::owner_bucket_details::metadata)) {
    REQUIRE(page);
    sizes.push_back(page->size());
  }
  CHECK(sizes == std::vector<std::size_t> {0, 1, 0});
  CHECK(source.markers == std::vector<std::string> {"", "aa", "bb"});
}

TEST_CASE("owner page generator rejects missing operations and zero page sizes",
          "[rgw][owner-buckets][generator]")
{
  PageSource source;
  const auto missing = GENERATE(false, true);
  unsigned errors = 0;
  for (auto page : salad::owner_bucket_pages(missing ? salad::owner_bucket_reader {} : source.reader(),
      nullptr, null_yield, rgw_user {"owner"}, "tenant",
      missing ? 2 : 0, salad::owner_bucket_details::cached)) {
    REQUIRE_FALSE(page);
    CHECK(-EINVAL == page.error());
    ++errors;
  }
  CHECK(1 == errors);
  CHECK(0 == source.calls);
}

TEST_CASE("owner bucket limits retain deny unlimited and threshold semantics with bounded reads",
          "[rgw][owner-buckets][limits]")
{
  const auto maximum = GENERATE(-1, 0, 1, 2, 3, 4, 5, 6, 100);
  const auto account = GENERATE(false, true);
  const rgw_owner owner = account ? rgw_owner {rgw_account_id {"account"}}
                                  : rgw_owner {rgw_user {"tenant", "owner", "namespace"}};
  const std::vector<std::string> names {"aa", "bb", "cc", "dd", "ee"};
  unsigned calls = 0;
  std::size_t consumed = 0;
  salad::owner_bucket_reader reader = [&](const DoutPrefixProvider *, const optional_yield&,
      const salad::owner_bucket_request& request, std::vector<RGWBucketEnt>& rows,
      std::string& cursor) {
    ++calls;
    CHECK(bool(owner == request.owner));
    CHECK("output-tenant" == request.tenant);
    CHECK(request.maximum <= 2);
    CHECK(request.maximum > 0);
    CHECK(request.maximum <= static_cast<uint64_t>(maximum) - consumed);
    CHECK(bool(salad::owner_bucket_details::cached == request.details));
    rows.clear();
    auto position = std::ranges::upper_bound(names, request.marker);
    for (; position != names.end() && rows.size() < request.maximum; ++position) {
      rows.emplace_back().bucket.name = *position;
    }
    cursor.clear();
    if (position != names.end()) {
      cursor = rows.back().bucket.name;
    }
    consumed += rows.size();
    return 0;
  };
  const int result = salad::check_owner_bucket_limit(
      reader, nullptr, null_yield, owner, "output-tenant", maximum, 2);
  if (maximum < 0) {
    CHECK(-EPERM == result);
    CHECK(0 == calls);
    return;
  }
  if (0 == maximum) {
    CHECK(0 == result);
    CHECK(0 == calls);
    return;
  }
  CHECK((maximum <= 5 ? -ERR_TOO_MANY_BUCKETS : 0) == result);
  CHECK(calls == static_cast<unsigned>(std::min(maximum, 6) + 1) / 2);
}

TEST_CASE("owner bucket limits preserve enumeration errors without retries",
          "[rgw][owner-buckets][limits]")
{
  PageSource source;
  source.fail_at = GENERATE(1u, 2u);
  auto reader = source.reader();
  CHECK(-EACCES == salad::check_owner_bucket_limit(
      reader, nullptr, null_yield, rgw_user {"owner"}, "tenant", 5, 2));
  CHECK(source.calls == source.fail_at);
}

TEST_CASE("positive owner limits reject missing operations or a zero chunk without reading",
          "[rgw][owner-buckets][limits]")
{
  PageSource source;
  const auto missing = GENERATE(false, true);
  auto reader = missing ? salad::owner_bucket_reader {} : source.reader();
  CHECK(-EINVAL == salad::check_owner_bucket_limit(
      reader, nullptr, null_yield, rgw_user {"owner"}, "tenant", 5, missing ? 2 : 0));
  CHECK(0 == source.calls);
}

TEST_CASE("native owner pages translate ordinary backend exceptions into I/O errors",
          "[rgw][owner-buckets][generator]")
{
  salad::owner_bucket_reader reader = [](const DoutPrefixProvider *, const optional_yield&,
      const salad::owner_bucket_request&, std::vector<RGWBucketEnt>&, std::string&) -> int {
    throw std::runtime_error {"backend page error"};
  };
  unsigned errors = 0;
  for (auto page : salad::owner_bucket_pages(std::cref(reader), nullptr, null_yield,
      rgw_user {"owner"}, "tenant", 2, salad::owner_bucket_details::cached)) {
    REQUIRE_FALSE(page);
    CHECK(-EIO == page.error());
    ++errors;
  }
  CHECK(1 == errors);
  CHECK(-EIO == salad::check_owner_bucket_limit(
      reader, nullptr, null_yield, rgw_user {"owner"}, "tenant", 3, 2));
}

TEST_CASE("native owner page cancellation unwinds through generator and limit traversal",
          "[rgw][owner-buckets][generator]")
{
  salad::owner_bucket_reader reader = [](const DoutPrefixProvider *, const optional_yield&,
      const salad::owner_bucket_request&, std::vector<RGWBucketEnt>&, std::string&) -> int {
    throw boost::coroutines::detail::forced_unwind {};
  };
  auto pages = salad::owner_bucket_pages(std::cref(reader), nullptr, null_yield,
      rgw_user {"owner"}, "tenant", 2, salad::owner_bucket_details::cached);
  CHECK_THROWS_AS(pages.begin(), boost::coroutines::detail::forced_unwind);
  CHECK_THROWS_AS(salad::check_owner_bucket_limit(
      reader, nullptr, null_yield, rgw_user {"owner"}, "tenant", 3, 2),
      boost::coroutines::detail::forced_unwind);
}

} // anonymous namespace
