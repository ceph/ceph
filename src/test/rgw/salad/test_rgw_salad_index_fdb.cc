// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/libfdb_index_mutation.h"
#include "index_mutation_test.h"

#include <catch2/catch_session.hpp>
#include <cstdlib>
#include <filesystem>

namespace integration = rgw::salad::integration;

TEST_CASE("FoundationDB native index mutation provider", "[.live][salad][index][fdb]")
{
  const auto cluster_file = std::getenv("SALAD_INDEX_FDB_CLUSTER");
  const auto root = std::getenv("SALAD_INDEX_FDB_PREFIX");
  if (!cluster_file || !root) {
    SKIP("Select a disposable FoundationDB cluster and reserved prefix");
  }
  auto database = ceph::libfdb::create_database(ceph::libfdb::connection_source {
    std::filesystem::path {cluster_file}});
  const auto catalog = std::string {root} + unique_name() + "/";
  integration::libfdb_index_mutation provider {database, catalog,
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {120}}};
  qualify(provider);
  integration::libfdb_index_mutation neighbor {database, catalog + "Ckey",
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {120}}};
  neighbor.initialize(17);
  CHECK_FALSE(provider.apply(make_batch("prefix-guard", {put("keyG", "prefix-guard")}, 18)).replayed);
  CHECK_FALSE(neighbor.apply(make_batch("neighbor", {put("child", "neighbor")})).replayed);
  CHECK(0 == provider.read("child").revision);
  CHECK(0 == neighbor.read("a").revision);
  CHECK((std::array<std::uint64_t, 4> {1, 10, 20, 4096}) == neighbor.stats());

  std::stop_source stop;
  stop.request_stop();
  integration::libfdb_index_mutation cancelled {database, catalog, {.stop = stop.get_token()}};
  const auto rejected = make_batch("rejected", {put("rejected", "rejected")}, 18);
  CHECK_THROWS_MATCHES(cancelled.apply(rejected), std::system_error, has_errno(ECANCELED));
  integration::libfdb_index_mutation expired {database, catalog,
    {.deadline = std::chrono::steady_clock::now() - std::chrono::seconds {1}}};
  CHECK_THROWS_MATCHES(expired.apply(rejected), std::system_error, has_errno(ETIMEDOUT));
  CHECK(0 == provider.read("rejected").revision);
}
int main(int argc, char** argv)
{
  const auto result = Catch::Session().run(argc, argv);
  ceph::libfdb::shutdown_libfdb();
  return result;
}
