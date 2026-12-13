// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cerrno>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_sal_rados.h"
#ifdef WITH_RADOSGW_DBSTORE
#include "rgw_sal_dbstore.h"
#endif
#include "rgw_sal_filter.h"
#include "rgw_zone.h"
#include "salad/integration/request_user.h"

namespace {

struct FactoryEffects final
{
  librados::Rados *client = nullptr;

  rgw::salad::owner_bucket_reader *reader = nullptr;
  rgw::salad::owner_user_reader *user_reader = nullptr;
  rgw::salad::request_services *native_requests = nullptr;

  rgw::sal::Driver *provider = nullptr;
  rgw::sal::Driver *filter = nullptr;

  RGWRados *backend = nullptr;

  unsigned step = 0;

  unsigned fail_at = 0;

  unsigned providers_destroyed = 0;
  unsigned filters_destroyed = 0;

  int advance()
  {
    if (reader) {
      CHECK_FALSE(*reader);
    }
    if (user_reader) {
      CHECK_FALSE(*user_reader);
    }
    if (native_requests) {
      CHECK_FALSE(*native_requests);
      CHECK_FALSE(native_requests->fixed_bucket_location);
    }
    ++step;

    return fail_at == step ? -EIO : 0;
  }

};

FactoryEffects effect;

struct OwnerStore final : rgw::sal::RadosStore
{
public:
  explicit OwnerStore(librados::Rados& client)
    : RadosStore(neorados::RADOS::make_with_librados(client))
  {
    setRados(new RGWRados);
    effect.backend = getRados();
    effect.provider = this;
  }

  ~OwnerStore() override
  {
    ++effect.providers_destroyed;
    effect.provider = nullptr;
  }

public:
  int initialize(CephContext *, const DoutPrefixProvider *) override
  {
    return effect.advance();
  }

};

struct OwnerFilter final : rgw::sal::FilterDriver
{
public:
  explicit OwnerFilter(rgw::sal::Driver& next) : FilterDriver(&next)
  {
    effect.filter = this;
  }

  ~OwnerFilter() override
  {
    ++effect.filters_destroyed;
    effect.filter = nullptr;
  }

public:
  int initialize(CephContext *, const DoutPrefixProvider *) override
  {
    return effect.advance();
  }

};

#ifdef WITH_RADOSGW_DBSTORE
struct FixedLocationDBStore final : rgw::sal::DBStore {
  FixedLocationDBStore() { effect.provider = this; }
  ~FixedLocationDBStore() override {
    ++effect.providers_destroyed;
    effect.provider = nullptr;
  }
  int initialize(CephContext *, const DoutPrefixProvider *) override { return effect.advance(); }
};
#endif

#ifdef WITH_RADOSGW_POSIX
struct FixedLocationStore final : rgw::sal::FilterDriver {
  FixedLocationStore() : FilterDriver(nullptr) { effect.provider = this; }
  ~FixedLocationStore() override {
    ++effect.providers_destroyed;
    effect.provider = nullptr;
  }
  int initialize(CephContext *, const DoutPrefixProvider *) override { return effect.advance(); }
};
#endif

class OwnerBinding
{
protected:
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};

  DoutPrefix prefix {&context, ceph_subsys_rgw, "owner binding: "};

  librados::Rados client;

  boost::asio::io_context io_context;

  rgw::SiteConfig site;

  rgw::salad::owner_bucket_reader reader {
    [](const DoutPrefixProvider *, const optional_yield&,
       const rgw::salad::owner_bucket_request&, std::vector<RGWBucketEnt>&,
       std::string&) { return -ESTALE; }};

  rgw::salad::owner_user_reader user_reader {
    [](const DoutPrefixProvider *, const optional_yield&, const rgw_user&,
       RGWUserInfo&, rgw::sal::Attrs&) { return -ESTALE; }};

  rgw::salad::request_services native_requests {
    .user = [](const DoutPrefixProvider *, const optional_yield&, std::string_view,
               rgw::salad::request_user&) { return -ESTALE; },
    .ids = [](uint64_t) { return rgw::salad::request_ids {}; },
    .limits = [](RGWRateLimitInfo&, RGWRateLimitInfo&,
                 RGWRateLimitInfo&, RGWRateLimitInfo&) {},
    .fixed_bucket_location = "stale-region"
  };

public:
  OwnerBinding()
  {
    effect = {};
    REQUIRE(0 == client.init_with_context(&context));
    effect.client = &client;
    effect.reader = &reader;
    effect.user_reader = &user_reader;
    effect.native_requests = &native_requests;
  }

  ~OwnerBinding()
  {
    reader = nullptr;
    user_reader = nullptr;
    native_requests = {};
    delete effect.filter;
    delete effect.provider;
    effect = {};
  }

public:
  rgw::sal::Driver *create(DriverManager::Config config, bool bind = true)
  {
    effect.reader = bind ? &reader : nullptr;
    config.owner_buckets = effect.reader;
    effect.user_reader = bind ? &user_reader : nullptr;
    config.owner_user = effect.user_reader;
    effect.native_requests = bind ? &native_requests : nullptr;
    config.native_requests = effect.native_requests;

    return DriverManager::get_storage(&prefix, &context, config, io_context, site,
      false, false, false, false, false, false, false, false, false,
      null_yield, nullptr);
  }

};

TEST_CASE_METHOD(OwnerBinding, "owner factory output survives a transparent filter",
                 "[rgw][owner-binding]")
{
  const auto filtered = GENERATE(false, true);
  auto *const driver = create({"rados", filtered ? "base" : "none"});
  REQUIRE(nullptr != driver);
  REQUIRE(reader);
  REQUIRE(user_reader);
  REQUIRE(native_requests);
  CHECK_FALSE(native_requests.fixed_bucket_location);
  rgw::salad::request_user observed;
  CHECK(-EIO == native_requests.user(&prefix, null_yield, "access", observed));
  RGWUserInfo info;
  rgw::sal::Attrs attrs;
  CHECK(-EIO == user_reader(&prefix, null_yield, rgw_user {"owner"}, info, attrs));
  std::vector<RGWBucketEnt> buckets;
  std::string cursor;
  const rgw_owner owner {rgw_user {"owner"}};
  const std::string empty;
  const rgw::salad::owner_bucket_request request {
    owner, empty, empty, empty, 1, rgw::salad::owner_bucket_details::cached};
  CHECK(0 == reader(&prefix, null_yield, request, buckets, cursor));
  CHECK(effect.step == (filtered ? 4 : 3));
  CHECK(0 == effect.providers_destroyed);
  CHECK(0 == effect.filters_destroyed);
  if (filtered) {
    CHECK(driver == effect.filter);
    CHECK(nullptr == dynamic_cast<rgw::sal::RadosStore *>(driver));
    return;
  }

  CHECK(driver == effect.provider);
}

#if defined(WITH_RADOSGW_DBSTORE) || defined(WITH_RADOSGW_POSIX)
TEST_CASE_METHOD(OwnerBinding, "fixed-provider location is published only after successful construction",
                 "[rgw][owner-binding][get-location]")
{
#if defined(WITH_RADOSGW_DBSTORE) && defined(WITH_RADOSGW_POSIX)
  const auto store = GENERATE("dbstore", "posix");
#elif defined(WITH_RADOSGW_DBSTORE)
  const auto store = "dbstore";
#else
  const auto store = "posix";
#endif
  const auto filtered = GENERATE(false, true);
  const auto fail = GENERATE(false, true);
  effect.fail_at = fail ? (filtered ? 2 : 1) : 0;
  auto* driver = create({store, filtered ? "base" : "none"});
  CHECK_FALSE(reader);
  CHECK_FALSE(user_reader);
  CHECK_FALSE(native_requests);
  if (fail) {
    CHECK(nullptr == driver);
    CHECK_FALSE(native_requests.fixed_bucket_location);
    CHECK(1 == effect.providers_destroyed);
  } else {
    REQUIRE(driver);
    REQUIRE(native_requests.fixed_bucket_location);
    CHECK("default" == *native_requests.fixed_bucket_location);
    CHECK(effect.step == (filtered ? 2 : 1));
  }
}
#endif

TEST_CASE_METHOD(OwnerBinding, "failed owner provider construction publishes no native output",
                 "[rgw][owner-binding]")
{
  effect.fail_at = GENERATE(1u, 2u, 3u, 4u);
  CHECK(nullptr == create({"rados", "base"}));

  CHECK_FALSE(reader);
  CHECK_FALSE(user_reader);
  CHECK_FALSE(native_requests);
  CHECK(effect.step == effect.fail_at);
  CHECK(1 == effect.providers_destroyed);
  CHECK(effect.filters_destroyed == (4 == effect.fail_at ? 1 : 0));
  CHECK(nullptr == effect.provider);
  CHECK(nullptr == effect.filter);
}

TEST_CASE_METHOD(OwnerBinding, "owner factory output remains optional for existing callers",
                 "[rgw][owner-binding]")
{
  REQUIRE(nullptr != create({"rados", "none"}, false));

  REQUIRE(reader);
  REQUIRE(user_reader);
  REQUIRE(native_requests);
  rgw::salad::request_user observed;
  CHECK(-ESTALE == native_requests.user(&prefix, null_yield, "access", observed));
  CHECK("stale-region" == native_requests.fixed_bucket_location);
  RGWUserInfo info;
  rgw::sal::Attrs attrs;
  CHECK(-ESTALE == user_reader(&prefix, null_yield, rgw_user {"owner"}, info, attrs));
  std::vector<RGWBucketEnt> buckets;
  std::string cursor;
  const rgw_owner owner {rgw_user {"owner"}};
  const std::string empty;
  const rgw::salad::owner_bucket_request request {
    owner, empty, empty, empty, 1, rgw::salad::owner_bucket_details::cached};
  CHECK(-ESTALE == reader(&prefix, null_yield, request, buckets, cursor));
  CHECK(3 == effect.step);
}

TEST_CASE_METHOD(OwnerBinding, "failed D3N or unavailable providers clear stale native output",
                 "[rgw][owner-binding]")
{
  const auto store = GENERATE("d3n", "unavailable");
  CHECK(nullptr == create({store, "none"}));

  CHECK_FALSE(reader);
  CHECK_FALSE(user_reader);
  CHECK_FALSE(native_requests);
  CHECK(0 == effect.step);
  CHECK(nullptr == effect.provider);
}

TEST_CASE_METHOD(OwnerBinding, "raw construction clears a stale owner page operation",
                 "[rgw][owner-binding]")
{
  DriverManager::Config config {"unavailable", "none"};
  config.owner_buckets = &reader;
  config.owner_user = &user_reader;
  config.native_requests = &native_requests;
  CHECK(nullptr == DriverManager::init_raw_storage_provider(
      &prefix, &context, config, io_context, site, nullptr));
  CHECK_FALSE(reader);
  CHECK_FALSE(user_reader);
  CHECK_FALSE(native_requests);
  CHECK(0 == effect.step);
}

} // anonymous namespace

extern "C" rgw::salad::owner_bucket_reader RGW_OWNER_BIND_WRAPPER(RGWRados& backend)
{
  CHECK(3 == effect.step);
  CHECK(&backend == effect.backend);
  if (effect.reader) {
    CHECK_FALSE(*effect.reader);
  }
  return [&backend](const DoutPrefixProvider *, const optional_yield&,
                    const rgw::salad::owner_bucket_request&,
                    std::vector<RGWBucketEnt>&, std::string&) {
    CHECK(&backend == effect.backend);
    CHECK(0 == effect.providers_destroyed);
    return 0;
  };
}

extern "C" rgw::sal::Driver *__wrap_newRadosStore(void *, CephContext *)
{
  REQUIRE(nullptr != effect.client);

  return new OwnerStore(*effect.client);
}

extern "C" rgw::sal::Driver *__wrap_newBaseFilter(rgw::sal::Driver *next)
{
  REQUIRE(nullptr != next);

  return new OwnerFilter(*next);
}

#ifdef WITH_RADOSGW_DBSTORE
extern "C" rgw::sal::Driver *__wrap_newDBStore(CephContext *)
{
  return new FixedLocationDBStore;
}
#endif

#ifdef WITH_RADOSGW_POSIX
extern "C" rgw::sal::Driver *__wrap_newPOSIXDriver(CephContext *)
{
  return new FixedLocationStore;
}
#endif

extern "C" int RGW_OWNER_INIT_BEGIN_WRAPPER(RGWRados *backend, CephContext *context,
  const DoutPrefixProvider *, bool, const rgw::SiteConfig&, rgw::sal::ConfigStore *)
{
  backend->set_context(context);

  return effect.advance();
}

extern "C" int RGW_OWNER_INIT_COMPLETE_WRAPPER(RGWRados *, const DoutPrefixProvider *,
  optional_yield, rgw::sal::ConfigStore *, bool)
{
  return effect.advance();
}

extern "C" std::optional<neorados::RADOS> RGW_OWNER_NEORADOS_WRAPPER(
  CephContext *, boost::asio::io_context&, std::optional<std::string>)
{
  if (effect.reader) {
    CHECK_FALSE(*effect.reader);
  }

  return std::nullopt;
}
