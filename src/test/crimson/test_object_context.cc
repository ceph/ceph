// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstring>
#include <memory>
#include <new>

#include "crimson/common/config_proxy.h"
#include "crimson/osd/object_context.h"
#include "test/crimson/gtest_seastar.h"

using crimson::common::local_conf;
using crimson::osd::ObjectContextRegistry;

struct object_context_test_t : public seastar_test_suite_t {};

// Each PG has a registry, and a PG can be gone long before the OSD stops. Then
// a change of the configuration must not reach its registry any more.
TEST_F(object_context_test_t, registry_that_is_gone_does_not_observe)
{
  run_async([] {
    alignas(ObjectContextRegistry) char memory[sizeof(ObjectContextRegistry)];
    auto registry = new (memory) ObjectContextRegistry(local_conf());
    local_conf().set_val("crimson_osd_obc_lru_size", "100").get();
    std::destroy_at(registry);
    // a call would find no vtable here, and crash
    std::memset(memory, 0, sizeof(memory));
    local_conf().set_val("crimson_osd_obc_lru_size", "200").get();
    EXPECT_EQ(200u, local_conf().get_val<uint64_t>("crimson_osd_obc_lru_size"));
  });
}
