// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 IBM
 * Copyright (C) 2018 Red Hat Inc.
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#include <errno.h>
#include <gtest/gtest.h>

#include "common/ceph_json.h"
#include "common/Clock.h"
#include "common/JSONFormatter.h"
#include "common/StackStringStream.h"

#include <compare>
#include <cstring>
#include <limits>
#include <memory>
#include <sstream>

#ifndef _WIN32
#include <sys/mman.h>
#include <unistd.h>
#endif

using namespace std;

const string outstring = 
"{\"pg_ready\":true, \"pg_stats\":[ { \"pgid\":\"1.0\", \"version\":\"16'56\",\"reported_seq\":\"62\",\"reported_epoch\":\"20\",\"state\":\"active+clean+inconsistent\",\"last_fresh\":\"2018-12-18 15:21:22.173804\",\"last_change\":\"2018-12-18 15:21:22.173804\",\"last_active\":\"2018-12-18 15:21:22.173804\",\"last_peered\":\"2018-12-18 15:21:22.173804\",\"last_clean\":\"2018-12-18 15:21:22.173804\",\"last_became_active\":\"2018-12-18 15:21:21.347685\",\"last_became_peered\":\"2018-12-18 15:21:21.347685\",\"last_unstale\":\"2018-12-18 15:21:22.173804\",\"last_undegraded\":\"2018-12-18 15:21:22.173804\",\"last_fullsized\":\"2018-12-18 15:21:22.173804\",\"mapping_epoch\":19,\"log_start\":\"0'0\",\"ondisk_log_start\":\"0'0\",\"created\":7,\"last_epoch_clean\":20,\"parent\":\"0.0\",\"parent_split_bits\":0,\"last_scrub\":\"16'56\",\"last_scrub_stamp\":\"2018-12-18 15:21:22.173684\",\"last_deep_scrub\":\"0'0\",\"last_deep_scrub_stamp\":\"2018-12-18 15:21:06.514438\",\"last_clean_scrub_stamp\":\"2018-12-18 15:21:06.514438\",\"log_size\":56,\"ondisk_log_size\":56,\"stats_invalid\":false,\"dirty_stats_invalid\":false,\"omap_stats_invalid\":false,\"hitset_stats_invalid\":false,\"hitset_bytes_stats_invalid\":false,\"pin_stats_invalid\":false,\"manifest_stats_invalid\":false,\"snaptrimq_len\":0,\"stat_sum\":{\"num_bytes\":24448,\"num_objects\":36,\"num_object_clones\":20,\"num_object_copies\":36,\"num_objects_missing_on_primary\":0,\"num_objects_missing\":0,\"num_objects_degraded\":0,\"num_objects_misplaced\":0,\"num_objects_unfound\":0,\"num_objects_dirty\":36,\"num_whiteouts\":3,\"num_read\":0,\"num_read_kb\":0,\"num_write\":36,\"num_write_kb\":50,\"num_scrub_errors\":20,\"num_shallow_scrub_errors\":20,\"num_deep_scrub_errors\":0,\"num_objects_recovered\":0,\"num_bytes_recovered\":0,\"num_keys_recovered\":0,\"num_objects_omap\":0,\"num_objects_hit_set_archive\":0,\"num_bytes_hit_set_archive\":0,\"num_flush\":0,\"num_flush_kb\":0,\"num_evict\":0,\"num_evict_kb\":0,\"num_promote\":0,\"num_flush_mode_high\":0,\"num_flush_mode_low\":0,\"num_evict_mode_some\":0,\"num_evict_mode_full\":0,\"num_objects_pinned\":0,\"num_legacy_snapsets\":0,\"num_large_omap_objects\":0,\"num_objects_manifest\":0},\"up\":[0],\"acting\":[0],\"blocked_by\":[],\"up_primary\":0,\"acting_primary\":0,\"purged_snaps\":[] }]}";

TEST(formatter, bug_37706) {
  vector<std::string> pgs;

   JSONParser parser;
   ASSERT_TRUE(parser.parse(outstring.c_str(), outstring.size()));

   vector<string> v;

   ASSERT_TRUE (!parser.is_array());

   JSONObj *pgstat_obj = parser.find_obj("pg_stats");
   ASSERT_TRUE (!!pgstat_obj);
   auto s = pgstat_obj->get_data();

   ASSERT_TRUE(!s.empty());
   JSONParser pg_stats;
   ASSERT_TRUE(pg_stats.parse(s.c_str(), s.length()));
   v = pg_stats.get_array_elements();

   for (auto i : v) {
     JSONParser pg_json;
     ASSERT_TRUE(pg_json.parse(i.c_str(), i.length()));
     string pgid;
     JSONDecoder::decode_json("pgid", pgid, &pg_json);
     pgs.emplace_back(std::move(pgid));
   }

   ASSERT_EQ(pgs.back(), "1.0");
}

static size_t count_members(JSONObj *obj, const std::string& name)
{
  size_t n = 0;
  for (auto iter = obj->find(name); !iter.end(); ++iter) {
    ++n;
  }
  return n;
}

// radosgw's bucket stats writes each bucket tag key as a member name
TEST(formatter, escape_member_names)
{
  const std::string key = "x\":\"1\"},\"owner\":\"bob\",\"tagset\":{\"y";
  JSONFormatter formatter;
  formatter.open_object_section("stats");
  formatter.dump_string("owner", "alice");
  formatter.open_object_section("tagset");
  formatter.dump_string(key, "v");
  formatter.close_section();
  formatter.close_section();
  bufferlist bl;
  formatter.flush(bl);
  const std::string out(bl.c_str(), bl.length());

  EXPECT_EQ("{\"owner\":\"alice\",\"tagset\":{"
            "\"x\\\":\\\"1\\\"},\\\"owner\\\":\\\"bob\\\",\\\"tagset\\\":{\\\"y\":\"v\"}}",
            out);

  JSONParser parser;
  ASSERT_TRUE(parser.parse(out.c_str(), out.size()));
  EXPECT_EQ(1u, count_members(&parser, "owner"));
  EXPECT_EQ(1u, count_members(&parser, "tagset"));
  EXPECT_EQ("alice", parser.find_obj("owner")->get_data());
  JSONObj *tagset = parser.find_obj("tagset");
  ASSERT_NE(nullptr, tagset);
  JSONObj *tag = tagset->find_obj(key);
  ASSERT_NE(nullptr, tag);
  EXPECT_EQ("v", tag->get_data());
}

TEST(formatter, escape_member_name_controls)
{
  JSONFormatter formatter;
  formatter.open_object_section("o");
  formatter.dump_string("back\\slash", "a");
  formatter.dump_string("new\nline", "b");
  formatter.dump_int("bell\x07", 1);
  formatter.dump_stream("tab\t") << "c";
  formatter.close_section();
  bufferlist bl;
  formatter.flush(bl);
  const std::string out(bl.c_str(), bl.length());

  EXPECT_EQ("{\"back\\\\slash\":\"a\",\"new\\nline\":\"b\",\"bell\\u0007\":1,"
            "\"tab\\t\":\"c\"}", out);

  JSONParser parser;
  ASSERT_TRUE(parser.parse(out.c_str(), out.size()));
  for (const auto& [name, value] : {std::pair{"back\\slash", "a"},
                                    std::pair{"new\nline", "b"},
                                    std::pair{"tab\t", "c"}}) {
    JSONObj *obj = parser.find_obj(name);
    ASSERT_NE(nullptr, obj) << name;
    EXPECT_EQ(value, obj->get_data());
  }
}

// names that need no escaping are written as before
TEST(formatter, plain_member_names_unchanged)
{
  JSONFormatter formatter;
  formatter.open_object_section("tagset");
  formatter.dump_string("env", "prod");
  formatter.dump_string("my key", "1");
  formatter.dump_string("a+b-c=d.e_f:g/h@i", "2");
  formatter.dump_string("caf\xc3\xa9", "3");
  formatter.close_section();
  bufferlist bl;
  formatter.flush(bl);

  EXPECT_EQ("{\"env\":\"prod\",\"my key\":\"1\",\"a+b-c=d.e_f:g/h@i\":\"2\","
            "\"caf\xc3\xa9\":\"3\"}", std::string(bl.c_str(), bl.length()));
}

TEST(formatter, utime)
{
  JSONFormatter formatter;

  utime_t input = ceph_clock_now();
  input.gmtime_nsec(formatter.dump_stream("timestamp"));

  bufferlist bl;
  formatter.flush(bl);

  JSONParser parser;
  EXPECT_TRUE(parser.parse(bl.c_str(), bl.length()));

  cout << input << " -> '" << std::string(bl.c_str(), bl.length())
       << std::endl;

  utime_t output;
  decode_json_obj(output, &parser);
  cout << " -> " << output << std::endl;
  EXPECT_EQ(input.sec(), output.sec());
  EXPECT_EQ(input.nsec(), output.nsec());
}

TEST(formatter, numeric_time)
{
  const struct {
    string_view json;
    uint32_t seconds;
    uint32_t nanoseconds;
  } cases[] = {
    {"0", 0, 0},
    {"0.000000000", 0, 0},
    {"-0.000000000", 0, 0},
    {"1", 1, 0},
    {"1.000000000", 1, 0},
    {"0.100000000", 0, 100'000'000},
    {"0.000001000", 0, 1'000},
    {"1e-9", 0, 1},
    {"1E-6", 0, 1'000},
    {"1.234567891", 1, 234'567'891},
    {"1.000000001", 1, 1},
    {"9.99999999e-1", 0, 999'999'999},
    {"4e-10", 0, 0},
    {"6e-10", 0, 1},
    {"1.5e-9", 0, 2},
    {"1e-30", 0, 0},
    {"0.9999999996", 1, 0},
    {"1e3", 1'000, 0},
    {"4294967295", numeric_limits<uint32_t>::max(), 0},
    {"1700000000.125", 1'700'000'000, 125'000'000},
    {"4294967295.9", numeric_limits<uint32_t>::max(), 900'000'000}
  };

  for (const auto& [json, seconds, nanoseconds] : cases) {
    SCOPED_TRACE(json);
    JSONParser parser;
    ASSERT_TRUE(parser.parse(string{"{\"time\":"} + string{json} + "}"));

    utime_t time;
    ceph::real_time real;
    ceph::coarse_real_time coarse;
    ASSERT_NO_THROW(JSONDecoder::decode_json("time", time, &parser, true));
    ASSERT_NO_THROW(JSONDecoder::decode_json("time", real, &parser, true));
    ASSERT_NO_THROW(JSONDecoder::decode_json("time", coarse, &parser, true));

    EXPECT_EQ(seconds, time.sec());
    EXPECT_EQ(nanoseconds, time.nsec());
    const auto expected = std::chrono::seconds{seconds} + std::chrono::nanoseconds{nanoseconds};
    EXPECT_EQ(expected, real.time_since_epoch());
    EXPECT_EQ(expected, coarse.time_since_epoch());
  }
}

TEST(formatter, invalid_numeric_time)
{
  for (const string_view json : {
         "-1", "-4e-10", "-0.000000001", "1e30", "18446744074", "18446744073.709553",
         "true", "false", "null", "[]", "{}", R"("not-a-date")"}) {
    SCOPED_TRACE(json);
    JSONParser parser;
    ASSERT_TRUE(parser.parse(string{"{\"time\":"} + string{json} + "}"));

    utime_t time{1, 2};
    ceph::real_time real{std::chrono::nanoseconds{3}};
    ceph::coarse_real_time coarse{std::chrono::nanoseconds{4}};
    EXPECT_THROW(JSONDecoder::decode_json("time", time, &parser, true), JSONDecoder::err);
    EXPECT_THROW(JSONDecoder::decode_json("time", real, &parser, true), JSONDecoder::err);
    EXPECT_THROW(JSONDecoder::decode_json("time", coarse, &parser, true), JSONDecoder::err);
    EXPECT_EQ(utime_t(1, 2), time);
    EXPECT_EQ(3u, real.time_since_epoch().count());
    EXPECT_EQ(4u, coarse.time_since_epoch().count());
  }

  const struct {
    string_view json;
    uint64_t nanoseconds;
  } wide_cases[] = {
    {"4294967296", 4'294'967'296'000'000'000ULL},
    {"18446744073", 18'446'744'073'000'000'000ULL},
    {"18446744073.70955", 18'446'744'073'709'550'000ULL}
  };

  for (const auto& [json, nanoseconds] : wide_cases) {
    SCOPED_TRACE(json);
    JSONParser parser;
    ASSERT_TRUE(parser.parse(string{"{\"time\":"} + string{json} + "}"));
    utime_t time;
    EXPECT_THROW(JSONDecoder::decode_json("time", time, &parser, true), JSONDecoder::err);

    ceph::real_time real;
    ceph::coarse_real_time coarse;
    ASSERT_NO_THROW(JSONDecoder::decode_json("time", real, &parser, true));
    ASSERT_NO_THROW(JSONDecoder::decode_json("time", coarse, &parser, true));
    EXPECT_EQ(ceph::timespan{nanoseconds}, real.time_since_epoch());
    EXPECT_EQ(ceph::timespan{nanoseconds}, coarse.time_since_epoch());
  }
}

TEST(formatter, date_string_time)
{
  const utime_t input{1'700'000'000, 123'456'789};
  JSONFormatter formatter;
  formatter.open_object_section("root");
  input.gmtime_nsec(formatter.dump_stream("time"));
  formatter.close_section();
  ostringstream out;
  formatter.flush(out);

  JSONParser parser;
  ASSERT_TRUE(parser.parse(out.str()));
  utime_t time;
  ceph::real_time real;
  ceph::coarse_real_time coarse;
  ASSERT_NO_THROW(JSONDecoder::decode_json("time", time, &parser, true));
  ASSERT_NO_THROW(JSONDecoder::decode_json("time", real, &parser, true));
  ASSERT_NO_THROW(JSONDecoder::decode_json("time", coarse, &parser, true));
  EXPECT_EQ(input, time);
  EXPECT_EQ(input, utime_t{real});
  EXPECT_EQ(input, utime_t{coarse});
}

TEST(formatter, dump_inf_or_nan)
{
  JSONFormatter formatter;
  formatter.open_object_section("inf_and_nan");
  double inf = std::numeric_limits<double>::infinity();
  formatter.dump_float("positive_infinity", inf);
  formatter.dump_float("negative_infinity", -inf);
  formatter.dump_float("nan_val", std::numeric_limits<double>::quiet_NaN());
  formatter.dump_float("nan_val_alt", std::nan(""));
  formatter.close_section();
  bufferlist bl;
  formatter.flush(bl);
  std::cout << std::string(bl.c_str(), bl.length()) << std::endl;
  JSONParser parser;
  parser.parse(bl.c_str(), bl.length());
  EXPECT_TRUE(parser.parse(bl.c_str(), bl.length()));
  EXPECT_EQ(parser.find_obj("positive_infinity")->get_data(), "null");
  EXPECT_EQ(parser.find_obj("negative_infinity")->get_data(), "null");
  EXPECT_EQ(parser.find_obj("nan_val")->get_data(), "null");
  EXPECT_EQ(parser.find_obj("nan_val_alt")->get_data(), "null");
}

TEST(formatter, dump_large_item) {
  JSONFormatter formatter;
  formatter.open_object_section("large_item");

  std::string base_url("http://example.com");
  std::string bucket_name("bucket");
  std::string object_key(1024, 'a');

  std::string full_url = base_url + "/" + bucket_name + "/" + object_key;
  formatter.dump_format("Location", "%s/%s/%s", base_url.c_str(), bucket_name.c_str(), object_key.c_str());

  formatter.close_section();
  bufferlist bl;
  formatter.flush(bl);

  // std::cout << std::string(bl.c_str(), bl.length()) << std::endl;

  JSONParser parser;
  parser.parse(bl.c_str(), bl.length());

  EXPECT_TRUE(parser.parse(bl.c_str(), bl.length()));
  EXPECT_EQ(parser.find_obj("Location")->get_data(), full_url);
}

TEST(formatter, parse_types) {
  // Check that JSONParser::parse() works with expected data types 
  // (otherwise at least indirectly tested elsewhere):

  const auto json_input = R"({"expiration": "2025-01-17T10:26:46Z", "conditions": [{"bucket": "user-hqfadib9zxyj2pygevewzf45t-1"}, ["starts-with", "$key", "foo"], {"acl": "private"}, ["starts-with", "$Content-Type", "text/plain"], ["content-length-range", 0, 1024]]})";
  
  { 
  JSONParser parser;

  ASSERT_TRUE(parser.parse(outstring));

  JSONObj *pgstat_obj = parser.find_obj("pg_stats");
  EXPECT_TRUE(pgstat_obj);
  }

  { 
  JSONParser parser;

  ASSERT_TRUE(parser.parse(std::string_view { outstring }));

  JSONObj *pgstat_obj = parser.find_obj("pg_stats");
  EXPECT_TRUE(pgstat_obj);
  }

  {
  JSONParser parser;

  buffer::list bl;
  bl.append(outstring);
  EXPECT_TRUE(parser.parse(bl.c_str(), bl.length()));
  
  JSONObj *pgstat_obj = parser.find_obj("pg_stats");
  EXPECT_TRUE(pgstat_obj);
  }

  {
  JSONParser parser;
 
  buffer::list bl;
  bl.append(json_input);

  ASSERT_TRUE(parser.parse(bl.c_str(), bl.length()));

  JSONObjIter oi = parser.find_first();

  JSONObj *o0 = *oi;
  ASSERT_TRUE(nullptr != o0);

  ++oi;
  JSONObj *o1 = *oi;
  ASSERT_TRUE(nullptr != o1);
  JSONObj *conditions = parser.find_obj("conditions");
  ASSERT_TRUE(nullptr != conditions);

  JSONObj *expiration = parser.find_obj("expiration");
  ASSERT_TRUE(nullptr != expiration);
  }
}

/* JFW: both of these fail again, AS THEY SHOULD:
    -- IMO we need to fix any b0rken feeds
    -- but, let's re-run this in the test suite so that we can get a comparison
    before we patch things...
TEST(formatter, malformed_input_as_string) {

  // A couple of the common error cases I see now that we're using a more conformant JSON parser come
  // from differences in what malformed input should be accepted as. The two most common cases are:
  // 1) parsing fails at first character, a non-delimited field meant to be a string;
  // 2) parsing fails just before the end, extra NULL byte
  // ...ceph_json should honor these gnarly inputs, at least for now.

  const string_view bare_url = "http://turkey.straw.com";
  const char garbage_at_end[] = { 's', 't', 'r', '\x00', '\x00' };

 JFW: tmp
  {
  JSONParser parser;
  ASSERT_TRUE(parser.parse(bare_url));
  }
 
  {
  JSONParser parser;
  ASSERT_TRUE(parser.parse(garbage_at_end));
  }
}*/

namespace json_test_codec {

struct record {
  int id;
  auto operator<=>(const record&) const = default;
};

void encode_json(const char *name, const record& value, ceph::Formatter *f)
{
  f->dump_string(name, "custom:" + std::to_string(value.id));
}

} // namespace json_test_codec

namespace {

void assert_parse(JSONParser& parser, std::string_view json)
{
  ASSERT_TRUE(parser.parse(json.data(), json.size())) << json;
}

JSONObj* assert_find(JSONObj& obj, const char *name)
{
  auto *child = obj.find_obj(name);
  EXPECT_NE(nullptr, child) << name;
  return child;
}

void expect_bounded_json(string_view input, bool valid, ceph_json::parse_options options)
{
  SCOPED_TRACE(input);
  SCOPED_TRACE(options.validate_trailing_whitespace);

  ceph_json::value value;
  EXPECT_EQ(valid, ceph_json::parse(input, value, options));
  if (valid) {
    EXPECT_NO_THROW(ceph_json::parse(input, options));
  }
  if (!valid) {
    EXPECT_THROW(ceph_json::parse(input, options), JSONDecoderErr);
  }

  JSONParser parser(options);
  EXPECT_EQ(valid, parser.parse(input));
  EXPECT_EQ(valid, parser.parse(input.data(), static_cast<int>(input.size())));

  buffer::list buffers;
  buffers.append(buffer::ptr {
    buffer::create_static(input.size(), const_cast<char*>(input.data()))});
  EXPECT_EQ(valid, ceph_json::parse(buffers, value, options));
  EXPECT_EQ(valid, parser.parse(buffers));
  if (valid) {
    EXPECT_NO_THROW(ceph_json::parse(buffers, options));
  }
  if (!valid) {
    EXPECT_THROW(ceph_json::parse(buffers, options), JSONDecoderErr);
  }
}

struct compat_record {
  string name;
  int count = 0;
  bool enabled = false;
  vector<int> values;
  map<string, int> by_name;

  void dump(Formatter *f) const {
    encode_json("name", name, f);
    encode_json("count", count, f);
    encode_json("enabled", enabled, f);
    encode_json("values", values, f);
    encode_json("by_name", by_name, f);
  }

  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("name", name, obj, true);
    JSONDecoder::decode_json("count", count, obj, true);
    JSONDecoder::decode_json("enabled", enabled, obj, true);
    JSONDecoder::decode_json("values", values, obj, true);
    JSONDecoder::decode_json("by_name", by_name, obj, true);
  }
};

} // anonymous namespace

TEST(formatter, ceph_json_scalar_root_compatibility)
{
  struct scalar_case {
    string_view input;
    string_view data;
    bool quoted;
  };

  const scalar_case cases[] = {
    {R"("plain string")", "plain string", true},
    {"-42", "-42", false},
    {"42", "42", false},
    {"true", "true", false},
    {"false", "false", false},
    {"null", "null", false},
  };

  for (const auto& c : cases) {
    JSONParser parser;
    assert_parse(parser, c.input);

    EXPECT_FALSE(parser.is_array()) << c.input;
    EXPECT_FALSE(parser.is_object()) << c.input;
    EXPECT_EQ(c.data, parser.get_data()) << c.input;
    EXPECT_EQ(c.quoted, parser.get_data_val().quoted) << c.input;
  }
}

TEST(formatter, ceph_json_direct_api)
{
  constexpr string_view json =
    R"({"name":"fast","enabled":true,"nested":{"secret":"open"},)"
    R"("values":["a","b"],"keys":[{"kid":"kid-a","x5c":["cert-a",)"
    R"("cert-b"]},{"kid":"kid-b","kty":"RSA","n":"modulus",)"
    R"("e":"AQAB"}],"large":18446744073709551615})";

  ceph_json::value root;
  ASSERT_TRUE(ceph_json::parse(json, root));
  EXPECT_EQ("fast", ceph_json::require<string>(root, "name"));
  EXPECT_TRUE(ceph_json::require<bool>(root, "enabled"));
  EXPECT_EQ("open", ceph_json::require<string>(
    ceph_json::require_object(root, "nested"), "secret"));

  const auto values = ceph_json::require_array(root, "values");
  ASSERT_EQ(2uz, values.size());
  EXPECT_EQ("a", ceph_json::decode_value<string>(values.front()));
  EXPECT_EQ("b", ceph_json::decode_value<string>(values.back()));

  const auto keys = ceph_json::require_array(root, "keys");
  ASSERT_EQ(2uz, keys.size());
  EXPECT_EQ("kid-a", ceph_json::require<string>(keys.front(), "kid"));
  const auto certificates =
    ceph_json::field<vector<string>>(keys.front(), "x5c");
  ASSERT_TRUE(certificates);
  EXPECT_EQ((vector<string> {"cert-a", "cert-b"}), *certificates);
  EXPECT_EQ(nullopt, ceph_json::field<string>(keys.back(), "x5c"));

  EXPECT_EQ(numeric_limits<uint64_t>::max(),
            ceph_json::require<uint64_t>(root, "large"));
  EXPECT_EQ(nullopt, ceph_json::field<string>(root, "missing"));

  EXPECT_THROW(ceph_json::require<string>(root, "missing"), JSONDecoder::err);
  EXPECT_THROW(ceph_json::require<int>(root, "name"), JSONDecoder::err);
  EXPECT_THROW(ceph_json::field<int>(root, "name"), JSONDecoder::err);
  EXPECT_THROW(ceph_json::require_object(root, "name"), JSONDecoder::err);
  EXPECT_THROW(ceph_json::require_array(root, "name"), JSONDecoder::err);

  ceph_json::value malformed;
  EXPECT_FALSE(ceph_json::parse(R"({"unterminated":)", malformed));
  EXPECT_THROW(ceph_json::parse(R"({"unterminated":)"), JSONDecoder::err);

  bufferlist bl;
  bl.append(json);
  bl.append("\0", 1);
  EXPECT_EQ("fast", ceph_json::require<string>(ceph_json::parse(bl), "name"));
}

TEST(formatter, ceph_json_parse_validation)
{
  constexpr ceph_json::parse_options permissive {
    .validate_trailing_whitespace = false
  };

  for (const string_view input : {
         "truegarbage", "nullgarbage", R"({"key":1}garbage)"}) {
    SCOPED_TRACE(input);
    ceph_json::value parsed;
    EXPECT_FALSE(ceph_json::parse(input, parsed));
    EXPECT_THROW(ceph_json::parse(input), JSONDecoderErr);

    EXPECT_TRUE(ceph_json::parse(input, parsed, permissive));

    JSONParser strict_parser;
    EXPECT_FALSE(strict_parser.parse(input));

    JSONParser permissive_parser(permissive);
    EXPECT_TRUE(permissive_parser.parse(input));
  }

  ceph_json::value parsed;
  EXPECT_TRUE(ceph_json::parse("1234 \t\n", parsed));

  for (const bool strict : {true, false}) {
    const ceph_json::parse_options options {.validate_trailing_whitespace = strict};
    expect_bounded_json(" \t\r\n", false, options);
    expect_bounded_json(" \t\r\nnull", true, options);

    // Permissive trailing data does not make an incomplete number valid:
    for (const string_view input : {"1e", "1e+", "1e-", "1."}) {
      expect_bounded_json(input, false, options);
    }

    const auto numbers = ceph_json::parse("[18446744073709551615,-9223372036854775808,1.25]",
                                         options);
    const auto* array = ceph_json::array(numbers);
    ASSERT_NE(nullptr, array);
    ASSERT_EQ(3uz, array->size());
    EXPECT_EQ(numeric_limits<uint64_t>::max(), array->at(0).get<uint64_t>());
    EXPECT_EQ(numeric_limits<int64_t>::min(), array->at(1).get<int64_t>());
    EXPECT_DOUBLE_EQ(1.25, array->at(2).get<double>());
  }

  // Reusing the output must not carry object keys between documents:
  EXPECT_TRUE(ceph_json::parse(R"({"same":1})", parsed));
  EXPECT_TRUE(ceph_json::parse(R"({"same":2})", parsed));

  constexpr string_view duplicate = R"({"outer":{"key":1,"key":2}})";
  EXPECT_FALSE(ceph_json::parse(duplicate, parsed));
  EXPECT_THROW(ceph_json::parse(duplicate), JSONDecoderErr);

  buffer::list buffers;
  buffers.append(R"({"name":"with terminator"})");
  buffers.append("\0", 1);

  EXPECT_TRUE(ceph_json::parse(buffers, parsed));

  JSONParser parser;
  EXPECT_TRUE(parser.parse(buffers));
  EXPECT_FALSE(parser.parse("[]", -1));

  EXPECT_NO_THROW(JSONDecoder decoder(buffers));

  buffer::list empty;
  EXPECT_FALSE(ceph_json::parse(empty, parsed));
  EXPECT_FALSE(parser.parse(empty));
}

TEST(formatter, ceph_json_bounded_input)
{
  for (const string_view json : {
         "[]\n", "{}\n", "true\n", "false\n", "null\n", "1234\n", "-1.25e+3\n",
         "\"escaped\\nstring\"\n",
         "[{\"name\":\"a\",\"hostname\":\"mon-a\"},"
         "{\"name\":\"b\",\"hostname\":\"mon-b\"},"
         "{\"name\":\"c\",\"hostname\":\"mon-c\"}]\n"}) {
    for (const string_view suffix : {" X", " \t\r\nX", "X", "0"}) {
      for (size_t alignment = 0; alignment < 16; ++alignment) {
        string backing(alignment, 'X');
        backing += json;
        backing += suffix;
        const string_view input {backing.data() + alignment, json.size()};

        for (const bool strict : {true, false}) {
          expect_bounded_json(input, true, {.validate_trailing_whitespace = strict});
        }
      }
    }
  }

  // A number must end at the view's boundary even when more digits follow it.
  const string backing = "123456789";
  const string_view number {backing.data(), 2};
  EXPECT_EQ(12, ceph_json::decode_value<int>(ceph_json::parse(number)));

  // Garbage inside the view must retain the selected validation policy.
  for (const bool strict : {true, false}) {
    expect_bounded_json("[]\nX", !strict, {.validate_trailing_whitespace = strict});
  }
}

TEST(formatter, ceph_json_bounded_truncated_input)
{
  const string json = R"({"nested":[true,false,null,-123.5e+6,"escaped\n\u1234"]})";
  for (size_t length = 0; length < json.size(); ++length) {
    const string_view prefix {json.data(), length};
    for (const bool strict : {true, false}) {
      // The remaining bytes in the allocation must not complete a truncated document.
      expect_bounded_json(prefix, false, {.validate_trailing_whitespace = strict});
    }
  }
}

#ifndef _WIN32
TEST(formatter, ceph_json_guarded_input)
{
  const long page_size = sysconf(_SC_PAGESIZE);
  ASSERT_GT(page_size, 0);
  const auto mapping_length = 2 * static_cast<size_t>(page_size);
  auto *mapping = static_cast<char*>(mmap(
    nullptr, mapping_length, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
  ASSERT_NE(MAP_FAILED, mapping);
  const auto unmap = [mapping_length](char *p) { munmap(p, mapping_length); };
  const unique_ptr<char, decltype(unmap)> pages {mapping, unmap};
  char *boundary = mapping + page_size;
  ASSERT_EQ(0, mprotect(boundary, page_size, PROT_NONE));

  for (const string_view json : {
         "[]\n", "{}", "true", "false", "null", "1234", "-1.25e+3",
         "18446744073709551615", "-9223372036854775808",
         "\"escaped\\nstring\"", "\"utf8 \xE2\x82\xAC\"",
         R"({"nested":[true,false,null,-123.5e+6,"escaped\n\u1234"]})"}) {
    ASSERT_LE(json.size(), static_cast<size_t>(page_size));
    auto *input = boundary - json.size();
    memcpy(input, json.data(), json.size());
    for (const bool strict : {true, false}) {
      expect_bounded_json({input, json.size()}, true, {.validate_trailing_whitespace = strict});
    }
  }

  // Exercise string scanning across word boundaries without readable padding.
  for (size_t length = 0; length < 256; ++length) {
    const string json = '"' + string(length, 'a') + '"';
    ASSERT_LE(json.size(), static_cast<size_t>(page_size));
    auto *input = boundary - json.size();
    memcpy(input, json.data(), json.size());
    for (const bool strict : {true, false}) {
      expect_bounded_json({input, json.size()}, true, {.validate_trailing_whitespace = strict});
    }
  }

  // Exercise Glaze's nesting limit without readable padding past the input:
  for (const size_t depth : {128uz, 255uz, 256uz, 257uz, 512uz}) {
    const string json = string(depth, '[') + '0' + string(depth, ']');
    ASSERT_LE(json.size(), static_cast<size_t>(page_size));
    auto *input = boundary - json.size();
    memcpy(input, json.data(), json.size());
    for (const bool strict : {true, false}) {
      expect_bounded_json({input, json.size()}, depth <= 256,
                          {.validate_trailing_whitespace = strict});
    }
  }

  for (const string_view json : {
         R"({"nested":[true,false,null,-123.5e+6,"escaped\n\u1234"]})",
         "\"escaped\\n\\u1234\""}) {
    for (size_t length = 0; length < json.size(); ++length) {
      auto *input = boundary - length;
      memcpy(input, json.data(), length);
      for (const bool strict : {true, false}) {
        expect_bounded_json({input, length}, false, {.validate_trailing_whitespace = strict});
      }
    }
  }

  for (const string_view json : {
         "tru", "fals", "nul", "-", "1.", "1e", "1e+", "1e-", "[1e]", "[1,]", "{]"}) {
    auto *input = boundary - json.size();
    memcpy(input, json.data(), json.size());
    for (const bool strict : {true, false}) {
      expect_bounded_json({input, json.size()}, false, {.validate_trailing_whitespace = strict});
    }
  }
}
#endif

TEST(formatter, ceph_json_duplicate_metadata_compatibility)
{
  // RGW validates duplicate metadata fields after parsing and names the field
  // in its error response. Both members must reach that validation:
  constexpr string_view metadata =
    R"({"color":"red","genre":"rock","color":"blue","genre":"jazz"})";

  JSONParser parser;
  ASSERT_TRUE(parser.parse(metadata.data(), metadata.size()));

  vector<pair<string, string>> members;
  for (auto it = parser.find_first(); !it.end(); ++it) {
    members.emplace_back((*it)->get_name(), (*it)->get_data());
  }
  EXPECT_EQ((vector<pair<string, string>> {
              {"color", "red"}, {"color", "blue"},
              {"genre", "rock"}, {"genre", "jazz"}}), members);

  vector<string> colors;
  for (auto it = parser.find("color"); !it.end(); ++it) {
    colors.push_back((*it)->get_data());
  }
  EXPECT_EQ((vector<string> {"red", "blue"}), colors);
}

TEST(formatter, ceph_json_duplicate_members_round_trip)
{
  constexpr string_view json =
    R"([{"metadata":{"color":"red","color":"blue"}}])";

  JSONParser array;
  ASSERT_TRUE(array.parse(json));
  const auto elements = array.get_array_elements();
  ASSERT_EQ(1u, elements.size());

  JSONParser element;
  ASSERT_TRUE(element.parse(elements.front()));
  auto *metadata = element.find_obj("metadata");
  ASSERT_NE(nullptr, metadata);

  JSONParser reparsed;
  ASSERT_TRUE(reparsed.parse(metadata->get_data()));
  vector<string> colors;
  for (auto it = reparsed.find("color"); !it.end(); ++it) {
    colors.push_back((*it)->get_data());
  }
  EXPECT_EQ((vector<string> {"red", "blue"}), colors);
}

TEST(formatter, ceph_json_object_tree_compatibility)
{
  constexpr string_view json =
    R"({"name":"main","nested":{"n":7,"flag":false},)"
    R"("array":[1,"two",{"three":3},null],"empty":[]})";

  JSONParser parser;
  assert_parse(parser, json);

  ASSERT_TRUE(parser.is_object());

  auto *name = assert_find(parser, "name");
  ASSERT_NE(nullptr, name);
  EXPECT_EQ("main", name->get_data());
  EXPECT_TRUE(name->get_data_val().quoted);

  JSONObj::data_val name_attr;
  ASSERT_TRUE(name->get_attr("name", name_attr));
  EXPECT_EQ("main", name_attr.str);
  EXPECT_TRUE(name_attr.quoted);

  auto *nested = assert_find(parser, "nested");
  ASSERT_NE(nullptr, nested);
  EXPECT_TRUE(nested->is_object());

  int n = 0;
  ASSERT_TRUE(JSONDecoder::decode_json("n", n, nested, true));
  EXPECT_EQ(7, n);

  bool flag = true;
  ASSERT_TRUE(JSONDecoder::decode_json("flag", flag, nested, true));
  EXPECT_FALSE(flag);

  auto *missing = parser.find_obj("missing");
  EXPECT_EQ(nullptr, missing);
}

TEST(formatter, ceph_json_array_elements_compatibility)
{
  constexpr string_view json =
    R"({"array":[1,"two",{"three":3},[4,5],null],"empty":[]})";

  JSONParser parser;
  assert_parse(parser, json);

  auto *array = assert_find(parser, "array");
  ASSERT_NE(nullptr, array);
  ASSERT_TRUE(array->is_array());

  const auto elements = array->get_array_elements();
  ASSERT_EQ(5u, elements.size());
  EXPECT_EQ("1", elements[0]);
  EXPECT_EQ(R"("two")", elements[1]);
  EXPECT_EQ("null", elements[4]);

  JSONParser object_element;
  assert_parse(object_element, elements[2]);
  int three = 0;
  ASSERT_TRUE(JSONDecoder::decode_json("three", three, &object_element, true));
  EXPECT_EQ(3, three);

  JSONParser array_element;
  assert_parse(array_element, elements[3]);
  vector<int> nested;
  decode_json_obj(nested, &array_element);
  ASSERT_EQ(2u, nested.size());
  EXPECT_EQ(4, nested[0]);
  EXPECT_EQ(5, nested[1]);

  auto *empty = assert_find(parser, "empty");
  ASSERT_NE(nullptr, empty);
  EXPECT_TRUE(empty->get_array_elements().empty());
}

TEST(formatter, ceph_json_decoder_compatibility)
{
  constexpr string_view json =
    R"({"s":"text","i":-42,"u":42,"b_true":true,"b_false":false,)"
    R"("b_num":1,"values":[1,2,3],)"
    R"("by_name":[{"key":"alpha","val":10},{"key":"beta","val":20}],)"
    R"("maybe":99})";

  JSONParser parser;
  assert_parse(parser, json);

  string s;
  ASSERT_TRUE(JSONDecoder::decode_json("s", s, &parser, true));
  EXPECT_EQ("text", s);

  int i = 0;
  ASSERT_TRUE(JSONDecoder::decode_json("i", i, &parser, true));
  EXPECT_EQ(-42, i);

  unsigned u = 0;
  ASSERT_TRUE(JSONDecoder::decode_json("u", u, &parser, true));
  EXPECT_EQ(42u, u);

  bool b = false;
  ASSERT_TRUE(JSONDecoder::decode_json("b_true", b, &parser, true));
  EXPECT_TRUE(b);

  b = true;
  ASSERT_TRUE(JSONDecoder::decode_json("b_false", b, &parser, true));
  EXPECT_FALSE(b);

  b = false;
  ASSERT_TRUE(JSONDecoder::decode_json("b_num", b, &parser, true));
  EXPECT_TRUE(b);

  vector<int> values;
  ASSERT_TRUE(JSONDecoder::decode_json("values", values, &parser, true));
  ASSERT_EQ(3u, values.size());
  EXPECT_EQ(1, values[0]);
  EXPECT_EQ(2, values[1]);
  EXPECT_EQ(3, values[2]);

  map<string, int> by_name;
  ASSERT_TRUE(JSONDecoder::decode_json("by_name", by_name, &parser, true));
  ASSERT_EQ(2u, by_name.size());
  EXPECT_EQ(10, by_name["alpha"]);
  EXPECT_EQ(20, by_name["beta"]);

  boost::optional<int> maybe;
  ASSERT_TRUE(JSONDecoder::decode_json("maybe", maybe, &parser, true));
  ASSERT_TRUE(maybe);
  EXPECT_EQ(99, *maybe);

  int missing = 123;
  EXPECT_FALSE(JSONDecoder::decode_json("missing", missing, &parser));
  EXPECT_EQ(0, missing);

  boost::optional<int> missing_optional = 7;
  EXPECT_FALSE(JSONDecoder::decode_json("missing_optional", missing_optional, &parser));
  EXPECT_FALSE(missing_optional);

  EXPECT_THROW(JSONDecoder::decode_json("missing_required", missing, &parser, true),
               JSONDecoder::err);
}

TEST(formatter, ceph_json_encode_decode_compatibility)
{
  compat_record input;
  input.name = "encoded";
  input.count = 17;
  input.enabled = true;
  input.values = {3, 5, 8};
  input.by_name = {{"first", 1}, {"second", 2}};

  JSONFormatter formatter;
  formatter.open_object_section("root");
  encode_json("record", input, &formatter);
  formatter.close_section();

  stringstream ss;
  formatter.flush(ss);

  JSONParser parser;
  assert_parse(parser, ss.str());

  auto *record_obj = assert_find(parser, "record");
  ASSERT_NE(nullptr, record_obj);

  compat_record output;
  decode_json_obj(output, record_obj);

  EXPECT_EQ(input.name, output.name);
  EXPECT_EQ(input.count, output.count);
  EXPECT_EQ(input.enabled, output.enabled);
  EXPECT_EQ(input.values, output.values);
  EXPECT_EQ(input.by_name, output.by_name);
}

TEST(formatter, ceph_json_container_custom_encoders)
{
  const vector<json_test_codec::record> sequence {{7}, {9}};
  const map<json_test_codec::record, json_test_codec::record> mapping {{{1}, {7}}};
  JSONFormatter formatter;
  formatter.open_object_section("root");
  encode_json("sequence", sequence, &formatter);
  encode_json("mapping", mapping, &formatter);
  formatter.close_section();

  ostringstream out;
  formatter.flush(out);
  EXPECT_EQ(R"({"sequence":["custom:7","custom:9"],)"
            R"("mapping":[{"key":"custom:1","val":"custom:7"}]})", out.str());
}

TEST(formatter, ceph_json_legacy_integer_strings)
{
  const auto check = []<typename IntegerT> {
    for (const string_view text : {"42", "+42", " 42", "42 ", " \t+42\r\n", "0042", "-0"}) {
      SCOPED_TRACE(text);
      JSONFormatter formatter;
      formatter.open_object_section("root");
      encode_json("n", text, &formatter);
      formatter.close_section();
      ostringstream out;
      formatter.flush(out);

      JSONParser parser;
      ASSERT_TRUE(parser.parse(out.str()));
      IntegerT value {};
      EXPECT_NO_THROW(JSONDecoder::decode_json("n", value, &parser, true));
      EXPECT_EQ(text == "-0" ? IntegerT {} : IntegerT {42}, value);
    }

    for (const auto value : {numeric_limits<IntegerT>::min(), numeric_limits<IntegerT>::max()}) {
      const string json = "{\"n\":\"" + to_string(value) + "\"}";
      JSONParser parser;
      ASSERT_TRUE(parser.parse(json));
      IntegerT decoded {};
      EXPECT_NO_THROW(JSONDecoder::decode_json("n", decoded, &parser, true));
      EXPECT_EQ(value, decoded);
    }

    for (const string_view text : {"+", "+-1", "-+1", "+ 42", "42x", " "}) {
      SCOPED_TRACE(text);
      const string json = "{\"n\":\"" + string(text) + "\"}";
      JSONParser parser;
      ASSERT_TRUE(parser.parse(json));
      IntegerT value {};
      EXPECT_THROW(JSONDecoder::decode_json("n", value, &parser, true), JSONDecoder::err);
    }
  };
  check.operator()<int>();
  check.operator()<unsigned>();
  check.operator()<long>();
  check.operator()<unsigned long>();
  check.operator()<long long>();
  check.operator()<unsigned long long>();

  JSONParser parser;
  ASSERT_TRUE(parser.parse(R"({"n":"-1"})"));
  unsigned long native {};
  unsigned long long wide {};
  EXPECT_NO_THROW(JSONDecoder::decode_json("n", native, &parser, true));
  EXPECT_NO_THROW(JSONDecoder::decode_json("n", wide, &parser, true));
  EXPECT_EQ(numeric_limits<unsigned long>::max(), native);
  EXPECT_EQ(numeric_limits<unsigned long long>::max(), wide);

  unsigned narrow {};
  if constexpr (numeric_limits<unsigned long>::max() > numeric_limits<unsigned>::max()) {
    EXPECT_THROW(JSONDecoder::decode_json("n", narrow, &parser, true), JSONDecoder::err);
  }
  if constexpr (numeric_limits<unsigned long>::max() == numeric_limits<unsigned>::max()) {
    EXPECT_NO_THROW(JSONDecoder::decode_json("n", narrow, &parser, true));
    EXPECT_EQ(numeric_limits<unsigned>::max(), narrow);
  }

  for (const string_view json : {
         R"({"n":"18446744073709551616"})", R"({"n":"42\u0000junk"})"}) {
    JSONParser invalid;
    ASSERT_TRUE(invalid.parse(json));
    EXPECT_THROW(JSONDecoder::decode_json("n", wide, &invalid, true), JSONDecoder::err);
  }
}
