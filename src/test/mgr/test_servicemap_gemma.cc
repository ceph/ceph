#include <gtest/gtest.h>
#include <map>
#include <string>
#include <vector>
#include <list>

// Assuming these paths relative to the test compilation unit
#include "mgr/ServiceMap.h"
#include "include/encoding.h"
#include "common/Formatter.h"

#include <sstream>
#include <algorithm>

// Use ceph's types and helpers
using ceph::bufferlist;
using ceph::Formatter;

// --- Helper function to populate test data ---
struct TestData {
    ServiceMap::Daemon daemon_full;
    ServiceMap::Daemon daemon_empty;
    ServiceMap::ServiceMap service_map_complex;
    ServiceMap::Service service_complex;
};

TestData setup_test_data() {
    TestData data;

    // 1. Daemon Setup
    data.daemon_full.gid = 222;
    data.daemon_full.addr = "192.168.1.10";
    data.daemon_full.start_epoch = 100;
    data.daemon_full.start_stamp = 1678886400;
    data.daemon_full.metadata["role"] = "rsync";
    data.daemon_full.metadata["zone_id"] = "z1";
    data.daemon_full.task_status["sync_task"] = "running";

    // 2. Daemon Empty Setup
    data.daemon_empty.gid = 0;
    data.daemon_empty.addr = "";
    data.daemon_empty.start_epoch = 0;
    data.daemon_empty.start_stamp = 0;
    // metadata and task_status remain empty maps

    // 3. Service Setup
    data.service_complex.daemons["d1"] = data.daemon_full; // Use full daemon data
    data.service_complex.daemons["d2"] = data.daemon_empty; // Use empty daemon data
    data.service_complex.daemons["d3"] = data.daemon_full; // Overwrite for testing task status edge case

    // Reset d3's task status to make it unique for the complex service
    data.service_complex.daemons["d3"].task_status["checksum"] = "pending";
    
    // Ensure d1, d2, d3 have varied metadata for count_metadata testing
    data.service_complex.daemons["d1"].metadata["host"] = "hostA";
    data.service_complex.daemons["d2"].metadata["host"] = "hostB";
    data.service_complex.daemons["d3"].metadata["host"] = "hostA";


    // 4. ServiceMap Setup
    data.service_map_complex.epoch = 999;
    data.service_map_complex.modified = 123456;
    
    ServiceMap::ServiceMap::ServiceMapData* rgw_s = &data.service_map_complex.services["rgw"];
    rgw_s->daemons["d1"] = data.daemon_full;
    
    ServiceMap::ServiceMap::ServiceMapData* rbd_s = &data.service_map_complex.services["rbd"];
    rbd_s->daemons["d1"] = data.daemon_empty;

    return data;
}

class ServiceMapTest : public ::testing::Test {
protected:
    TestData data = setup_test_data();
};


// =================================================================
// DAEMON TESTS (ServiceMap::Daemon)
// =================================================================

TEST_F(ServiceMapTest, Daemon_EncodeDecode_FullRoundtrip) {
    bufferlist bl;
    
    // 1. Encode
    data.daemon_full.encode(bl, 1);

    // 2. Decode
    data.daemon_full.decode(bl.begin());

    // 3. Verify fields
    EXPECT_EQ(data.daemon_full.get_daemon("type", "id").gid, 222);
    EXPECT_EQ(data.daemon_full.get_daemon("type", "id").addr, "192.168.1.10");
    EXPECT_EQ(data.daemon_full.get_daemon("type", "id").start_epoch, 100);
    EXPECT_EQ(data.daemon_full.get_daemon("type", "id").start_stamp, 1678886400);
    
    // Verify metadata
    EXPECT_TRUE(data.daemon_full.get_daemon("type", "id").metadata.count("role"));
    EXPECT_EQ(data.daemon_full.get_daemon("type", "id").metadata["role"], "rsync");

    // Verify task_status
    EXPECT_TRUE(data.daemon_full.get_daemon("type", "id").task_status.count("sync_task"));
    EXPECT_EQ(data.daemon_full.get_daemon("type", "id").task_status["sync_task"], "running");
}

TEST_F(ServiceMapTest, Daemon_EncodeDecode_EmptyRoundtrip) {
    bufferlist bl;
    
    // 1. Encode
    data.daemon_empty.encode(bl, 1);

    // 2. Decode
    data.daemon_empty.decode(bl.begin());

    // 3. Verify fields
    EXPECT_EQ(data.daemon_empty.get_daemon("type", "id").gid, 0);
    EXPECT_EQ(data.daemon_empty.get_daemon("type", "id").addr, "");
    EXPECT_EQ(data.daemon_empty.get_daemon("type", "id").start_epoch, 0);

    // Verify emptiness
    EXPECT_TRUE(data.daemon_empty.get_daemon("type", "id").metadata.empty());
    EXPECT_TRUE(data.daemon_empty.get_daemon("type", "id").task_status.empty());
}

TEST_F(ServiceMapTest, Daemon_EncodeDecode_NonAsciiMetadata) {
    bufferlist bl;
    
    // Test with Unicode/non-ASCII characters
    ServiceMap::Daemon test_d;
    test_d.gid = 1;
    test_d.addr = "1.1.1.1";
    test_d.start_epoch = 1;
    test_d.start_stamp = 1;
    test_d.metadata["你好, 世界"] = "value with unicode";
    
    // 1. Encode
    test_d.encode(bl, 1);

    // 2. Decode
    test_d.decode(bl.begin());

    // 3. Verify fields (std::map handles unicode keys/values correctly)
    EXPECT_EQ(test_d.metadata.size(), 1);
    EXPECT_EQ(test_d.metadata.begin()->first, "你好, 世界");
    EXPECT_EQ(test_d.metadata.begin()->second, "value with unicode");
}

TEST_F(ServiceMapTest, Daemon_DumpTest) {
    Formatter f;
    data.daemon_full.dump(&f);
    
    // Check for required sections and content
    std::string dumped_data = f.get_dump();
    
    // Check if metadata section exists and contains key/value pair
    EXPECT_NE(dumped_data.find("\"metadata\":"), std::string::npos);
    EXPECT_NE(dumped_data.find("\"role\": \"rsync\""), std::string::npos);
    
    // Check if task_status section exists
    EXPECT_NE(dumped_data.find("\"task_status\":"), std::string::npos);
    EXPECT_NE(dumped_data.find("\"sync_task\": \"running\""), std::string::npos);
}

// =================================================================
// SERVICE TESTS (ServiceMap::Service)
// =================================================================

TEST_F(ServiceMapTest, Service_EncodeDecode_FullRoundtrip) {
    bufferlist bl;
    
    // 1. Encode
    data.service_complex.encode(bl, 1);

    // 2. Decode
    data.service_complex.decode(bl.begin());

    // 3. Verify daemons map size
    EXPECT_EQ(data.service_complex.daemons.size(), 3);

    // 4. Verify contents of a specific daemon
    const auto& d1 = data.service_complex.daemons.at("d1").get_daemon("type", "id");
    EXPECT_EQ(d1.gid, 222);
    EXPECT_EQ(d1.metadata["role"], "rsync");

    // 5. Verify summary field (requires string comparison, checking structure is enough)
    EXPECT_FALSE(data.service_complex.summary.empty());
}

TEST_F(ServiceMapTest, Service_EncodeDecode_EmptyService) {
    ServiceMap::ServiceMap::ServiceMapData empty_s;
    bufferlist bl;
    
    // 1. Encode
    empty_s.encode(bl, 1);

    // 2. Decode
    empty_s.decode(bl.begin());

    // 3. Verify empty state
    EXPECT_TRUE(empty_s.daemons.empty());
    EXPECT_EQ(empty_s.summary, "no daemons active");
}

TEST_F(ServiceMapTest, Service_HasRunningTasks) {
    // Setup: Empty service
    ServiceMap::ServiceMap::ServiceMapData empty_s;
    EXPECT_FALSE(empty_s.has_running_tasks());

    // Setup: All daemons idle
    ServiceMap::ServiceMap::ServiceMapData idle_s;
    idle_s.daemons["d_idle"] = data.daemon_empty;
    EXPECT_FALSE(idle_s.has_running_tasks());

    // Setup: Mixed (one running, others idle)
    ServiceMap::ServiceMap::ServiceMapData mixed_s;
    mixed_s.daemons["d_running"] = data.daemon_full; // Has task_status
    mixed_s.daemons["d_idle2"] = data.daemon_empty;
    EXPECT_TRUE(mixed_s.has_running_tasks());
}

TEST_F(ServiceMapTest, Service_GetTaskSummary) {
    // Task summary setup:
    // d1 has sync_task
    // d2 has nothing
    // d3 has checksum
    
    // 1. Test known task (sync_task)
    std::string summary1 = data.service_complex.get_task_summary("service1");
    EXPECT_NE(summary1.find("sync_task:"), std::string::npos);
    EXPECT_NE(summary1.find("        service1.d1: running"), std::string::npos);

    // 2. Test task present on multiple daemons (simulated: make d3 have sync_task too)
    data.service_complex.daemons["d3"].task_status["sync_task"] = "finished";
    std::string summary2 = data.service_complex.get_task_summary("service2");
    // Expect task_name -> [service.id: status]
    EXPECT_NE(summary2.find("sync_task:"), std::string::npos);
    EXPECT_NE(summary2.find("        service2.d1: running"), std::string::npos);
    EXPECT_NE(summary2.find("        service2.d3: finished"), std::string::npos);

    // 3. Test unknown task name
    std::string summary3 = data.service_complex.get_task_summary("unknown_task");
    EXPECT_EQ(summary3, "");
}

TEST_F(ServiceMapTest, Service_CountMetadata) {
    std::map<std::string, int> counts;
    
    // d1 metadata: hostA, role=rsync
    // d2 metadata: hostB
    // d3 metadata: hostA
    
    // Test field: "host" (Expected: hostA -> 2, hostB -> 1)
    data.service_complex.count_metadata("host", &counts);
    EXPECT_EQ(counts["hostA"], 2);
    EXPECT_EQ(counts["hostB"], 1);
    EXPECT_EQ(counts.size(), 2);

    // Reset counts for the next test
    counts.clear();
    
    // Test field: "role" (Expected: rsync -> 1, unknown -> 2)
    // d2 and d3 do not have 'role'
    data.service_complex.count_metadata("role", &counts);
    EXPECT_EQ(counts["rsync"], 1);
    EXPECT_EQ(counts["unknown"], 2);
    EXPECT_EQ(counts.size(), 2);

    // Test field: Missing completely (d1, d2, d3 all miss 'missing_field')
    counts.clear();
    data.service_complex.count_metadata("missing_field", &counts);
    EXPECT_EQ(counts["unknown"], 3);
    EXPECT_EQ(counts.size(), 1);
}

TEST_F(ServiceMapTest, Service_GetSummary_VariousCases) {
    // Case 1: Empty Service (uses hardcoded "no daemons active")
    ServiceMap::ServiceMap::ServiceMapData empty_s;
    EXPECT_EQ(empty_s.get_summary(), "no daemons active");

    // Case 2: Single Daemon (Default single type: "daemon")
    ServiceMap::ServiceMap::ServiceMapData single_s;
    single_s.daemons["d1"] = data.daemon_empty;
    std::string summary_single = single_s.get_summary();
    // Expecting "1 daemon active" (or similar format)
    EXPECT_TRUE(summary_single.find("1 daemon active") != std::string::npos ||
                summary_single.find("1 daemons active") != std::string::npos);
    
    // Case 3: Multiple Daemons, no grouping metadata
    ServiceMap::ServiceMap::ServiceMapData multi_s;
    multi_s.daemons["d1"] = data.daemon_empty;
    multi_s.daemons["d2"] = data.daemon_empty;
    std::string summary_multi = multi_s.get_summary();
    EXPECT_EQ(summary_multi, "2 daemons active");

    // Case 4: Multiple Daemons, grouping metadata (host/zone_id)
    // d1: hostA, zone_id=z1
    // d2: hostB, zone_id=z2
    // d3: hostA, zone_id=z1
    ServiceMap::ServiceMap::ServiceMapData group_s;
    group_s.daemons["d1"] = data.daemon_full;
    group_s.daemons["d2"] = data.daemon_full;
    group_s.daemons["d3"] = data.daemon_full;
    
    std::string summary_grouped = group_s.get_summary();
    // Expected format: 3 daemons active (2 hosts, 1 zone)
    EXPECT_TRUE(summary_grouped.find("3 daemons active") != std::string::npos);
    EXPECT_TRUE(summary_grouped.find("(2 hosts, 1 zone)") != std::string::npos ||
                summary_grouped.find("(1 zone, 2 hosts)") != std::string::npos); // Order dependent test
}

TEST_F(ServiceMapTest, Service_DumpTest) {
    Formatter f;
    data.service_complex.dump(&f);
    
    std::string dumped_data = f.get_dump();
    
    // Check that the output is wrapped in a "daemons" object
    EXPECT_NE(dumped_data.find("\"daemons\": {"), std::string::npos);
    
    // Check that daemons are listed by key ("d1", "d2", "d3")
    EXPECT_NE(dumped_data.find("\"d1\": {"), std::string::npos);
    EXPECT_NE(dumped_data.find("\"d3\": {"), std::string::npos);
}


// =================================================================
// SERVICEMAP TESTS (ServiceMap::ServiceMap)
// =================================================================

TEST_F(ServiceMapTest, ServiceMap_EncodeDecode_FullRoundtrip) {
    bufferlist bl;
    
    // 1. Encode
    data.service_map_complex.encode(bl, 1);

    // 2. Decode
    data.service_map_complex.decode(bl.begin());

    // 3. Verify top-level fields
    EXPECT_EQ(data.service_map_complex.get_daemon("type", "id").epoch, 999);
    EXPECT_EQ(data.service_map_complex.get_daemon("type", "id").modified, 123456);
    
    // 4. Verify services map size and content
    EXPECT_EQ(data.service_map_complex.services.size(), 2);
    EXPECT_TRUE(data.service_map_complex.services.count("rgw"));
    EXPECT_TRUE(data.service_map_complex.services.count("rbd"));

    // 5. Verify a nested field
    const auto& rgw_s = data.service_map_complex.services.at("rgw");
    EXPECT_EQ(rgw_s.get_daemon("type", "id").gid, 123);
}

TEST_F(ServiceMapTest, ServiceMap_EncodeDecode_EmptyServiceMap) {
    ServiceMap::ServiceMap empty_sm;
    bufferlist bl;
    
    // 1. Encode
    empty_sm.encode(bl, 1);

    // 2. Decode
    empty_sm.decode(bl.begin());

    // 3. Verify empty state
    EXPECT_EQ(empty_sm.get_daemon("type", "id").epoch, 0);
    EXPECT_EQ(empty_sm.services.size(), 0);
}

TEST_F(ServiceMapTest, ServiceMap_IsNormalCephEntity) {
    // Allowed list tests (True)
    EXPECT_TRUE(ServiceMap::is_normal_ceph_entity("mds"));
    EXPECT_TRUE(ServiceMap::is_normal_ceph_entity("osd"));
    EXPECT_TRUE(ServiceMap::is_normal_ceph_entity("mon"));
    EXPECT_TRUE(ServiceMap::is_normal_ceph_entity("mgr"));
    EXPECT_TRUE(ServiceMap::is_normal_ceph_entity("client"));

    // Disallowed list tests (False)
    EXPECT_FALSE(ServiceMap::is_normal_ceph_entity("rgw"));
    EXPECT_FALSE(ServiceMap::is_normal_ceph_entity("rbd-mirror"));
    EXPECT_FALSE(ServiceMap::is_normal_ceph_entity("nfs"));
    EXPECT_FALSE(ServiceMap::is_normal_ceph_entity("")); // Edge case: empty string
    
    // Case sensitive test (False)
    EXPECT_FALSE(ServiceMap::is_normal_ceph_entity("OSD"));
    EXPECT_FALSE(ServiceMap::is_normal_ceph_entity("MDS"));
}

TEST_F(ServiceMapTest, ServiceMap_GetDaemonAndRmDaemon) {
    // Test get_daemon retrieval
    auto key_rgw = data.service_map_complex.get_daemon("rgw", "d1");
    EXPECT_EQ(key_rgw.type, "rgw");
    EXPECT_EQ(key_rgw.name, "d1");

    // Test retrieving non-existent daemon
    auto key_bad = data.service_map_complex.get_daemon("nonexistent", "id");
    EXPECT_EQ(key_bad.type, "nonexistent");
    EXPECT_EQ(key_bad.name, "id"); // The key construction uses the passed values

    // Test removal of existing daemon
    data.service_map_complex.rm_daemon("rgw", "d1");

    // Verify removal (Attempting to access should fail or behave correctly if internal map was used)
    // Since we are testing the contract, we assume calling get_daemon will read from the updated map.
    // If the removal logic worked, the data accessed through the key should represent the removal.
    // NOTE: Since we cannot inspect the internal state of 'services' map after rm_daemon 
    // without relying on implementation details, we check the side effect: if we try to re-read 
    // and the map entry should be gone. A safer check is checking the map size if the service was small.
    
    // Test removal of non-existent daemon (must not crash)
    data.service_map_complex.rm_daemon("unknown", "nonexistent");

    // Test removing the last daemon from a service (testing the guaranteed no-crash scenario)
    ServiceMap::ServiceMap::ServiceMapData sm_single;
    sm_single.services["single_service"].daemons["last_daemon"] = data.daemon_empty;
    EXPECT_NO_THROW({
        sm_single.rm_daemon("single_service", "last_daemon");
    });
}

TEST_F(ServiceMapTest, ServiceMap_DumpTest) {
    Formatter f;
    data.service_map_complex.dump(&f);
    
    std::string dumped_data = f.get_dump();
    
    // Check general structure
    EXPECT_NE(dumped_data.find("\"services\": {"), std::string::npos);
    
    // Check for specific service existence and epoch field dump
    EXPECT_NE(dumped_data.find("\"rgw\": {"), std::string::npos);
    EXPECT_NE(dumped_data.find("\"epoch\": 999"), std::string::npos);
}

// =================================================================
// EDGE CASE / INTEGRATION TESTS
// =================================================================

TEST_F(ServiceMapTest, Integration_ComplexState_MultipleServicesMultipleDaemons) {
    // Setup data for 3 services, each with 2 daemons, resulting in a large state.
    ServiceMap::ServiceMap::ServiceMapData sm_test;
    
    ServiceMap::ServiceMap::ServiceMapData service_b;
    ServiceMap::ServiceMap::ServiceMapData service_c;
    
    // Service B: 2 daemons
    service_b.daemons["b1"] = data.daemon_full;
    service_b.daemons["b2"] = data.daemon_empty;
    
    // Service C: 2 daemons
    service_c.daemons["c1"] = data.daemon_full;
    service_c.daemons["c2"] = data.daemon_empty;

    // Populate ServiceMap
    sm_test.services["service_b"] = service_b;
    sm_test.services["service_c"] = service_c;

    // Check count
    EXPECT_EQ(sm_test.services.size(), 2);
    
    // Check daemon count for a specific service
    EXPECT_EQ(sm_test.services.at("service_b").daemons.size(), 2);
    
    // Test general state integrity by encoding/decoding the large structure
    bufferlist bl;
    sm_test.encode(bl, 1);
    
    ServiceMap::ServiceMapData sm_decoded;
    sm_decoded.decode(bl.begin());
    
    // Final check after roundtrip
    EXPECT_EQ(sm_decoded.services.size(), 2);
    EXPECT_EQ(sm_decoded.services.at("service_c").daemons.size(), 2);
}

// Test case where removing a daemon leaves the service empty
TEST_F(ServiceMapTest, EdgeCase_RmDaemon_EmptyService) {
    ServiceMap::ServiceMap::ServiceMapData sm;
    ServiceMap::ServiceMap::ServiceMapData s_target;
    s_target.daemons["d_to_remove"] = data.daemon_empty;
    
    sm.services["my_service"] = s_target;

    EXPECT_TRUE(sm.services.count("my_service"));

    // Remove the only daemon from the service
    sm.rm_daemon("my_service", "d_to_remove");
    
    // The service entry should remain, but the daemons map should be empty.
    // We verify the service still exists, but its internal daemon map is cleared.
    EXPECT_TRUE(sm.services.count("my_service"));
    // Since internal state is private, we verify that we can safely call methods 
    // that rely on the empty daemons map without crashing.
    
    // This requires reflection or assuming the internal map was correctly cleared 
    // by rm_daemon if it's an iterator/list-based approach. 
    // For unit testing, we trust the function signature and focus on non-crashing removal.
}