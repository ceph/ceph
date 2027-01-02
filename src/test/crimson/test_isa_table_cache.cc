// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <array>
#include <atomic>
#include <memory>

#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>

#include "crimson/common/config_proxy.h"
#include "test/crimson/gtest_seastar.h"
#include "test/erasure-code/IsaTableCacheTester.h"

struct isa_table_cache_test_t : public seastar_test_suite_t {};

// The reactors share the plugin, so its caches need a lock that is one in a
// crimson build too. ceph::mutex is not.
TEST_F(isa_table_cache_test_t, reactors_share_the_caches)
{
  run_async([] {
    if (seastar::this_smp_shard_count() < 2) {
      GTEST_SKIP() << "needs --smp 2 or more";
    }
    // the test main() only starts the sharded conf; make its config visible
    // on the other shards, as the plugin asks for the debug level there
    crimson::common::sharded_conf().invoke_on(
      0, &crimson::common::ConfigProxy::start).get();

    auto tester = std::make_unique<IsaTableCacheTester>();
    std::array<std::atomic<unsigned>, IsaTableCacheTester::ROUNDS> arrived{};
    seastar::smp::invoke_on_all([&tester, &arrived] {
      return seastar::async([&tester, &arrived] {
        tester->run([&arrived](int round) {
          ++arrived[round];
          // yield, as this reactor may have to start the others
          while (arrived[round] < seastar::this_smp_shard_count()) {
            seastar::thread::yield();
          }
        });
      });
    }).get();
  });
}
