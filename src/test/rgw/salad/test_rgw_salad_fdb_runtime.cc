// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <catch2/catch_test_macros.hpp>

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <boost/uuid/uuid_generators.hpp>

#include "salad/integration/libfdb_metadata_runtime.h"
#include "fdb/interface.h"
#include "include/scope_guard.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <exception>
#include <latch>
#include <memory>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

namespace op = rgw::salad::operation;
namespace data = rgw::salad::data;
namespace fdb = ceph::libfdb;

namespace integration = rgw::salad::integration;

TEST_CASE("SALad FDB runtime serializes ownership and defers shutdown",
          "[rgw][salad][fdb][runtime]")
{
  constexpr auto borrower_count = 8uz;
  auto process_shutdown = make_scope_guard([] {
    try {
      fdb::shutdown_libfdb();
    } catch (...) {
      // Test cleanup cannot recover from an FDB network error.
    }
  });
  auto independent_database = fdb::create_database();

  REQUIRE_FALSE(integration::fdb_metadata_database());
  CHECK_NOTHROW(integration::shutdown_fdb_metadata_runtime());

  std::array<const fdb::database *, borrower_count>
    initialized_addresses {};
  std::latch initialize_ready {borrower_count};
  std::latch initialize {1};
  std::vector<std::jthread> initializers;
  initializers.reserve(borrower_count);

  for (auto index = 0uz; index < borrower_count; ++index) {
    initializers.emplace_back([&initialized_addresses,
                               &initialize_ready,
                               &initialize,
                               index] {
      initialize_ready.count_down();
      initialize.wait();

      try {
        integration::initialize_fdb_metadata_runtime({});
        initialized_addresses[index] =
          integration::fdb_metadata_database().get();
      } catch (...) {
      }
    });
  }

  initialize_ready.wait();
  initialize.count_down();
  initializers.clear();

  REQUIRE(std::ranges::all_of(initialized_addresses, [](const auto *address) {
    return nullptr != address;
  }));
  CHECK(std::ranges::all_of(
    initialized_addresses, [&initialized_addresses](const auto *address) {
      return initialized_addresses.front() == address;
    }));

  CHECK_NOTHROW(integration::initialize_fdb_metadata_runtime({}));
  CHECK_THROWS_AS(
    integration::initialize_fdb_metadata_runtime("/another/cluster.file"),
    std::invalid_argument);

  auto database = integration::fdb_metadata_database();
  REQUIRE(database);

  const data::metadata_source_scope scope {
    .cluster_fsid = "salad-runtime-errors",
    .zone_id = "test-zone"
  };
  const data::bucket_identity bucket {
    .name = "test-bucket",
    .instance = "test-instance"
  };
  const op::catalog_authority_binding<
    op::foundationdb_catalog_store> binding {
    .generation = {.value = 7}
  };
  const auto read_catalog = [&](const auto& selected_database,
                                const auto& selected_bucket,
                                const auto deadline,
                                const std::stop_token cancellation = {}) {
    return integration::read_fdb_catalog_object_listing(
      selected_database, scope, binding, {.bucket = selected_bucket},
      deadline, cancellation);
  };
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::seconds {30};
  const auto inactive = read_catalog(database, bucket, deadline);
  REQUIRE_FALSE(inactive);
  CHECK(-ESTALE == inactive.error());

  const auto invalid = read_catalog(
    database, data::bucket_identity {}, deadline);
  REQUIRE_FALSE(invalid);
  CHECK(-EINVAL == invalid.error());

  const auto invalid_query = integration::read_fdb_catalog_object_listing(
    database, scope, binding, {
      .bucket = bucket,
      .delimiter = "/",
      .order = data::listing_order::unordered
    }, deadline, {});
  REQUIRE_FALSE(invalid_query);
  CHECK(-EINVAL == invalid_query.error());

  const auto no_database = read_catalog(
    fdb::database_handle {}, bucket, deadline);
  REQUIRE_FALSE(no_database);
  CHECK(-EINVAL == no_database.error());

  std::stop_source cancellation;
  cancellation.request_stop();
  const auto cancelled = read_catalog(
    database, bucket, deadline, cancellation.get_token());
  REQUIRE_FALSE(cancelled);
  CHECK(-ECANCELED == cancelled.error());

  const auto expired = read_catalog(
    database, bucket, std::chrono::steady_clock::now());
  REQUIRE_FALSE(expired);
  CHECK(-ETIMEDOUT == expired.error());

  std::array<const fdb::database *, borrower_count> addresses {};
  std::array<const fdb::database *, borrower_count> raced_addresses {};
  std::latch borrowed {borrower_count};
  std::latch begin_shutdown {1};
  std::latch raced {borrower_count};
  std::latch release {1};
  std::vector<std::jthread> borrowers;
  borrowers.reserve(borrower_count);

  for (auto index = 0uz; index < borrower_count; ++index) {
    borrowers.emplace_back([&addresses,
                            &raced_addresses,
                            &borrowed,
                            &begin_shutdown,
                            &raced,
                            &release,
                            index] {
      const auto borrowed_database = integration::fdb_metadata_database();
      addresses[index] = borrowed_database.get();
      borrowed.count_down();

      begin_shutdown.wait();
      const auto raced_database = integration::fdb_metadata_database();
      raced_addresses[index] = raced_database.get();
      raced.count_down();

      release.wait();
    });
  }

  borrowed.wait();
  CHECK(std::ranges::all_of(addresses, [&database](const auto *address) {
    return database.get() == address;
  }));

  begin_shutdown.count_down();
  integration::shutdown_fdb_metadata_runtime();
  raced.wait();

  CHECK_FALSE(integration::fdb_metadata_database());
  CHECK(database);
  CHECK(std::ranges::all_of(raced_addresses, [&database](const auto *address) {
    return nullptr == address || database.get() == address;
  }));

  release.count_down();
  borrowers.clear();

  const auto key = std::string {"salad/runtime-ownership/"} +
                   boost::uuids::to_string(
                     boost::uuids::random_generator()());
  const auto borrowed_value = std::string {"borrowed-after-shutdown"};
  CHECK_NOTHROW(fdb::set(database, key, borrowed_value));

  std::string observed;
  REQUIRE(fdb::get(independent_database, key, observed));
  CHECK(borrowed_value == observed);
  CHECK_NOTHROW(fdb::erase(independent_database, key));

  database.reset();

  const auto expected = std::string {"independent-after-shutdown"};
  CHECK_NOTHROW(fdb::set(independent_database, key, expected));

  observed.clear();
  REQUIRE(fdb::get(independent_database, key, observed));
  CHECK(expected == observed);
  CHECK_NOTHROW(fdb::erase(independent_database, key));
  CHECK_NOTHROW(fdb::create_database());

  CHECK_NOTHROW(integration::shutdown_fdb_metadata_runtime());
  CHECK_THROWS_AS(
    integration::initialize_fdb_metadata_runtime({}), std::logic_error);

  independent_database.reset();

  constexpr auto creator_count = 32uz;
  std::atomic<std::size_t> created = 0;
  std::atomic<std::size_t> rejected = 0;
  std::atomic<std::size_t> unexpected = 0;
  std::latch race_ready {1 + creator_count};
  std::latch race_start {1};
  std::vector<std::jthread> creators;
  creators.reserve(creator_count);

  for (auto index = 0uz; index < creator_count; ++index) {
    creators.emplace_back([&] {
      race_ready.count_down();
      race_start.wait();

      try {
        std::ignore = fdb::create_database();
        ++created;
      } catch (const fdb::libfdb_exception&) {
        ++rejected;
      } catch (...) {
        ++unexpected;
      }
    });
  }

  std::jthread shutdown {[&] {
    race_ready.count_down();
    race_start.wait();

    try {
      fdb::shutdown_libfdb();
    } catch (...) {
      ++unexpected;
    }
  }};

  race_ready.wait();
  race_start.count_down();
  creators.clear();
  shutdown.join();

  CHECK(0 == unexpected);
  CHECK(creator_count == created + rejected);
  CHECK_NOTHROW(fdb::shutdown_libfdb());
  CHECK_THROWS_AS(fdb::create_database(),
                  fdb::libfdb_exception);
}
