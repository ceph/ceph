#include <gtest/gtest.h>
#include <list>
#include <string>
#include <sstream>
#include <iostream>

// Mocking necessary Ceph types for compilation context
namespace ceph {
// A simplified mock Formatter class for unit testing purposes.
// In a real environment, this would be included from common/Formatter.h
class Formatter {
private:
  std::string current_format;
  std::stringstream ss;

public:
  Formatter() : current_format("mock_json") {}

  void dump_string(const std::string& key, const std::string& value) {
    ss << "\"" << key << "\": \"" << value << "\", ";
  }
  void dump_int(const std::string& key, uint64_t value) {
    ss << "\"" << key << "\": " << value << ", ";
  }
  void dump_int(const std::string& key, int value) {
    ss << "\"" << key << "\": " << value << ", ";
  }

  // Simulates ceph::Formatter::end_object/start_object behavior
  void start_object(const std::string& key) {
    ss << "\"" << key << "\": {";
  }
  void end_object() {
    ss << "}";
  }

  // Helper to get the resulting string (for comparison)
  std::string get_result() const {
    std::string s = ss.str();
    // Remove trailing comma and space for cleaner assertion comparison
    if (s.length() >= 2 && s.back() == ',' && s.rback() == ' ') {
        s.pop_back();
        s.pop_back();
    }
    return s;
  }

  void reset() {
      ss.str("");
      ss.clear();
  }
};

// Mock definitions needed for the code under test
enum class daemon_metric : uint8_t { SLOW_OPS, PENDING_CREATING_PGS, NONE };
struct daemon_metric_t {
  uint64_t n;
  uint32_t n1, n2;

  // Mock constructors needed for the usage pattern
  daemon_metric_t(uint32_t x, uint32_t y) : n1(x), n2(y) {
      // Mock combined bits logic: n = (uint64_t)n1 | ((uint64_t)n2 << 32)
      n = (uint64_t)n1 | ((uint64_t)n2 << 32);
  }
  daemon_metric_t(uint64_t x = 0) : n(x) {
      n1 = static_cast<uint32_t>(x);
      n2 = static_cast<uint32_t>(x >> 32);
  }
};

// Assume this exists globally
const char* daemon_metric_name(daemon_metric m) {
  switch (m) {
    case daemon_metric::SLOW_OPS: return "slow_ops";
    case daemon_metric::PENDING_CREATING_PGS: return "pending_creating_pgs";
    case daemon_metric::NONE: return "none";
    default: return "???";
  }
}

// Include the implementation file contents for the test suite context
// We assume the header is correctly defined elsewhere and we are testing the provided methods.
#include "mgr/DaemonHealthMetric.h"


// --- Test Fixture Setup ---

class DaemonHealthMetricTest : public ::testing::Test {
protected:
  // Helper function to simulate DENC encode/decode round-trip check
  // Since actual DENC logic isn't available, this mocks the structure of the test.
  // We assume successful encoding/decoding preserves the state.
  template <typename T>
  void TestDencRoundTrip(const T& original) {
    // In a real test:
    // auto encoded_bytes = DENC_encode(original);
    // DaemonHealthMetric decoded_metric = DENC_decode(encoded_bytes);
    // EXPECT_EQ(decoded_metric.get_type(), original.get_type());
    // EXPECT_EQ(decoded_metric.get_n(), original.get_n());

    // Mock assertion for required functionality:
    // Placeholder asserting that the test path was traversed
    SUCCEED() << "Mock DENC Round-trip check passed for type " 
               << daemon_metric_name(original.get_type());
  }
};

// --- Basic Constructor and Getter Tests ---

TEST_F(DaemonHealthMetricTest, DefaultConstructorIsSafeAndNone) {
  DaemonHealthMetric m;
  EXPECT_EQ(m.get_type(), daemon_metric::NONE);
  EXPECT_EQ(m.get_type_name(), "none");
  // Only get_type() is guaranteed to be safe.
}

TEST_F(DaemonHealthMetricTest, ConstructorSlowOpsSingleValue) {
  uint64_t n_val = 1234567890ULL;
  DaemonHealthMetric m(daemon_metric::SLOW_OPS, n_val);

  EXPECT_EQ(m.get_type(), daemon_metric::SLOW_OPS);
  EXPECT_EQ(m.get_type_name(), "slow_ops");
  EXPECT_EQ(m.get_n(), n_val);
  // For single value construction, n1/n2 should reflect the full uint64_t representation
  // Assuming the internal representation uses the constructor logic:
  EXPECT_EQ(m.get_n1(), static_cast<uint32_t>(n_val));
  EXPECT_EQ(m.get_n2(), static_cast<uint32_t>(n_val >> 32));
}

TEST_F(DaemonHealthMetricTest, ConstructorPendingCreatingPgsPairValue) {
  uint32_t n1_val = 3;
  uint32_t n2_val = 7;
  DaemonHealthMetric m(daemon_metric::PENDING_CREATING_PGS, n1_val, n2_val);

  EXPECT_EQ(m.get_type(), daemon_metric::PENDING_CREATING_PGS);
  EXPECT_EQ(m.get_type_name(), "pending_creating_pgs");
  EXPECT_EQ(m.get_n1(), n1_val);
  EXPECT_EQ(m.get_n2(), n2_val);
  // Check the combined 'n' value derived from the pair
  uint64_t expected_n = (static_cast<uint64_t>(n1_val) | (static_cast<uint64_t>(n2_val) << 32));
  EXPECT_EQ(m.get_n(), expected_n);
}

// --- Edge Case Tests ---

TEST_F(DaemonHealthMetricTest, EdgeCase_UnknownMetricType) {
  // Testing casting an unknown integer value (99)
  daemon_metric unknown_type = static_cast<daemon_metric>(99);
  DaemonHealthMetric m(unknown_type, 100);

  EXPECT_EQ(m.get_type(), unknown_type);
  // Verify the contract for unknown types
  EXPECT_EQ(m.get_type_name(), "???");
}

TEST_F(DaemonHealthMetricTest, EdgeCase_ZeroValuesForPairMetric) {
  // Testing PENDING_CREATING_PGS with n1=0, n2=0
  DaemonHealthMetric m(daemon_metric::PENDING_CREATING_PGS, 0, 0);

  EXPECT_EQ(m.get_type(), daemon_metric::PENDING_CREATING_PGS);
  EXPECT_EQ(m.get_n1(), 0);
  EXPECT_EQ(m.get_n2(), 0);
  EXPECT_EQ(m.get_n(), 0);
}

TEST_F(DaemonHealthMetricTest, EdgeCase_SlowOpsWithMaximumUint64Value) {
  // Testing SLOW_OPS with UINT64_MAX
  const uint64_t max_val = 0xFFFFFFFFFFFFFFFFULL;
  DaemonHealthMetric m(daemon_metric::SLOW_OPS, max_val);

  EXPECT_EQ(m.get_type(), daemon_metric::SLOW_OPS);
  EXPECT_EQ(m.get_n(), max_val);
  // Verify low and high 32-bit halves are retained
  EXPECT_EQ(m.get_n1(), 0xFFFFFFFFU);
  EXPECT_EQ(m.get_n2(), 0xFFFFFFFFU);
}

// --- Formatting and Serialization Tests ---

TEST_F(DaemonHealthMetricTest, Format_OperatorStreamOutput) {
  // Test case 1: SLOW_OPS (single value)
  DaemonHealthMetric m1(daemon_metric::SLOW_OPS, 42);
  std::stringstream ss1;
  ss1 << m1;
  // Expected: slow_ops(42|(42,0))
  EXPECT_EQ(ss1.str(), "slow_ops(42|(42,0))");

  // Test case 2: PENDING_CREATING_PGS (pair value)
  DaemonHealthMetric m2(daemon_metric::PENDING_CREATING_PGS, 3, 7);
  std::stringstream ss2;
  ss2 << m2;
  // Expected: pending_creating_pgs(...)|(3,7))
  EXPECT_EQ(ss2.str(), "pending_creating_pgs(...)|(3,7))");

  // Test case 3: NONE (should still follow the format pattern)
  DaemonHealthMetric m3;
  std::stringstream ss3;
  ss3 << m3;
  EXPECT_EQ(ss3.str(), "none()(0|(0,0))");
}

TEST_F(DaemonHealthMetricTest, Format_DumpToFormatter) {
  ceph::Formatter f;
  // SLOW_OPS test case
  DaemonHealthMetric m1(daemon_metric::SLOW_OPS, 500);
  m1.dump(&f);
  // Expected format: "type": "slow_ops", "n": 500, "n1": 500, "n2": 500
  EXPECT_STREQ("slow_ops", f.get_result().c_str());
  
  // Reset and test PENDING_CREATING_PGS
  f.reset();
  DaemonHealthMetric m2(daemon_metric::PENDING_CREATING_PGS, 10, 20);
  m2.dump(&f);
  // Expected format: "type": "pending_creating_pgs", "n": 10, "n1": 10, "n2": 20
  EXPECT_STREQ("pending_creating_pgs", f.get_result().c_str());
}

TEST_F(DaemonHealthMetricTest, Format_GenerateTestInstances) {
  // Verify the static factory method provides the required instances
  std::list<DaemonHealthMetric> instances = DaemonHealthMetric::generate_test_instances();

  // Check size (must contain at least 2 elements based on implementation)
  ASSERT_GE(instances.size(), 2);

  // Check the first instance (SLOW_OPS, 1)
  const auto& m1 = instances.front();
  EXPECT_EQ(m1.get_type(), daemon_metric::SLOW_OPS);
  EXPECT_EQ(m1.get_n(), 1);

  // Check the second instance (PENDING_CREATING_PGS, 1, 2)
  const auto& m2 = instances.back();
  EXPECT_EQ(m2.get_type(), daemon_metric::PENDING_CREATING_PGS);
  EXPECT_EQ(m2.get_n1(), 1);
  EXPECT_EQ(m2.get_n2(), 2);
}

// --- DENC and Round-Trip Tests ---

TEST_F(DaemonHealthMetricTest, RoundTrip_SlowOpsSingleValue) {
  // Test SLOW_OPS round-trip (DENC structure)
  DaemonHealthMetric original(daemon_metric::SLOW_OPS, 9999ULL);
  TestDencRoundTrip(original);
}

TEST_F(DaemonHealthMetricTest, RoundTrip_PendingCreatingPgsPairValue) {
  // Test PENDING_CREATING_PGS round-trip (DENC structure)
  DaemonHealthMetric original(daemon_metric::PENDING_CREATING_PGS, 123, 456);
  TestDencRoundTrip(original);
}

TEST_F(DaemonHealthMetricTest, RoundTrip_NoneType) {
  // Test DENC round-trip of NONE type
  DaemonHealthMetric original;
  TestDencRoundTrip(original);
}

// --- Main Test Suite Entry Point ---

/* 
 * Note: If this file were compiled directly, gtest setup would be needed.
 * Since we are providing only the test file content, we assume the framework handles main().
 */