#include <gtest/gtest.h>
#include "mgr/DaemonKey.h"
#include <string>
#include <map>
#include <set>

// Helper structure for easier setup
struct DaemonKeyTest : public ::testing::Test {};

// =================================================================
// 1. parse() Tests (Input String -> DaemonKey)
// =================================================================

TEST_F(DaemonKeyTest, ParseNormalCase) {
  // osd.1
  auto result = DaemonKey::parse("osd.1");
  EXPECT_TRUE(result.second);
  EXPECT_EQ(result.first.type, "osd");
  EXPECT_EQ(result.first.name, "1");
}

TEST_F(DaemonKeyTest, ParseNameContainsDots) {
  // osd.1.extra (Name contains dots, should be preserved)
  auto result = DaemonKey::parse("osd.1.extra");
  EXPECT_TRUE(result.second);
  EXPECT_EQ(result.first.type, "osd");
  EXPECT_EQ(result.first.name, "1.extra");
}

TEST_F(DaemonKeyTest, ParseEmptyType) {
  // .foo
  auto result = DaemonKey::parse(".foo");
  EXPECT_TRUE(result.second);
  EXPECT_EQ(result.first.type, "");
  EXPECT_EQ(result.first.name, "foo");
}

TEST_F(DaemonKeyTest, ParseEmptyName) {
  // foo.
  auto result = DaemonKey::parse("foo.");
  EXPECT_TRUE(result.second);
  EXPECT_EQ(result.first.type, "foo");
  EXPECT_EQ(result.first.name, "");
}

TEST_F(DaemonKeyTest, ParseEmptyFields) {
  // . (Both fields empty)
  auto result = DaemonKey::parse(".");
  EXPECT_TRUE(result.second);
  EXPECT_EQ(result.first.type, "");
  EXPECT_EQ(result.first.name, "");
}

TEST_F(DaemonKeyTest, ParseNoDot_Failure) {
  // nodot (No dot present)
  auto result = DaemonKey::parse("nodot");
  EXPECT_FALSE(result.second);
  // Check that the key returned on failure is default initialized
  EXPECT_EQ(result.first.type, "");
  EXPECT_EQ(result.first.name, "");
}

TEST_F(DaemonKeyTest, ParseEmptyString_Failure) {
  // "" (Empty string)
  auto result = DaemonKey::parse("");
  EXPECT_FALSE(result.second);
  EXPECT_EQ(result.first.type, "");
  EXPECT_EQ(result.first.name, "");
}

// =================================================================
// 2. operator<< and ceph::to_string Consistency Tests
// =================================================================

TEST_F(DaemonKeyTest, OperatorStreamAndTo_StringConsistency) {
  DaemonKey key = {"client", "admin"};

  // Check output stream operator<<
  std::stringstream ss_stream;
  ss_stream << key;
  EXPECT_EQ(ss_stream.str(), "client.admin");

  // Check ceph::to_string
  std::string to_string_result = ceph::to_string(key);
  EXPECT_EQ(to_string_result, "client.admin");
}

TEST_F(DaemonKeyTest, OutputWithEmptyFields) {
  DaemonKey key = {"", "foo"};
  std::stringstream ss_stream;
  ss_stream << key;
  EXPECT_EQ(ss_stream.str(), ".foo");
}


// =================================================================
// 3. operator< (Ordering) Tests
// =================================================================

TEST_F(DaemonKeyTest, OrderingPrimaryKeyType) {
  // Type is primary key ("mon" < "osd")
  DaemonKey key1 = {"mon", "a"};
  DaemonKey key2 = {"osd", "1"};
  EXPECT_TRUE(key1 < key2);
}

TEST_F(DaemonKeyTest, OrderingSecondaryKeyName) {
  // Type is equal, name breaks ties ("osd", "0" < "osd", "1")
  DaemonKey key1 = {"osd", "0"};
  DaemonKey key2 = {"osd", "1"};
  EXPECT_TRUE(key1 < key2);
}

TEST_F(DaemonKeyTest, OrderingIrreflexivity) {
  // Not strictly less than self
  DaemonKey key = {"osd", "1"};
  EXPECT_FALSE(key < key);
}

// =================================================================
// 4. Round-trip Property Tests
// =================================================================

TEST_F(DaemonKeyTest, RoundTripStandardKey) {
  // Standard case
  DaemonKey k = {"osd", "1"};
  auto parsed = DaemonKey::parse(ceph::to_string(k));
  EXPECT_TRUE(parsed.second);
  EXPECT_EQ(parsed.first.type, k.type);
  EXPECT_EQ(parsed.first.name, k.name);
}

TEST_F(DaemonKeyTest, RoundTripNameWithDots) {
  // Ensure the name field (which may contain dots) is preserved
  DaemonKey k = {"osd", "1.extra"};
  auto parsed = DaemonKey::parse(ceph::to_string(k));
  EXPECT_TRUE(parsed.second);
  EXPECT_EQ(parsed.first.type, k.type);
  EXPECT_EQ(parsed.first.name, k.name);
}

TEST_F(DaemonKeyTest, RoundTripEmptyFields) {
  // Test round trip with empty parts
  DaemonKey k = {"foo", ""};
  auto parsed = DaemonKey::parse(ceph::to_string(k));
  EXPECT_TRUE(parsed.second);
  EXPECT_EQ(parsed.first.type, k.type);
  EXPECT_EQ(parsed.first.name, k.name);
}

// =================================================================
// 5. Container Usage and Ordering Tests (std::map/std::set)
// =================================================================

TEST_F(DaemonKeyTest, MapOrderingVerification) {
  std::map<DaemonKey, int> key_map;
  
  // Insert keys in non-lexicographic order
  key_map[{"osd", "1"}];
  key_map[{"mon", "b"}];
  key_map[{"client", "admin"}];
  key_map[{"osd", "0"}];

  // Verify iteration order (must be lexicographical: client -> mon -> osd)
  auto it = key_map.begin();
  
  // 1. "client", "admin"
  EXPECT_EQ(it->first.type, "client");
  EXPECT_EQ(it->first.name, "admin");
  ++it;

  // 2. "mon", "b"
  EXPECT_EQ(it->first.type, "mon");
  EXPECT_EQ(it->first.name, "b");
  ++it;
  
  // 3. "osd", "0" (Name tiebreaker)
  EXPECT_EQ(it->first.type, "osd");
  EXPECT_EQ(it->first.name, "0");
  ++it;

  // 4. "osd", "1"
  EXPECT_EQ(it->first.type, "osd");
  EXPECT_EQ(it->first.name, "1");
}

TEST_F(DaemonKeyTest, SetDeduplication) {
  std::set<DaemonKey> key_set;
  
  // Insert duplicates and various types
  key_set.insert({"osd", "1"});
  key_set.insert({"osd", "1"}); // Duplicate
  key_set.insert({"mon", "a"});
  key_set.insert({"osd", "2"});

  // Check size (deduplication success)
  EXPECT_EQ(key_set.size(), 3); 
  
  // Check content
  EXPECT_TRUE(key_set.count({"mon", "a"}"));
  EXPECT_TRUE(key_set.count({"osd", "1"}));
  EXPECT_TRUE(key_set.count({"osd", "2"}));
}