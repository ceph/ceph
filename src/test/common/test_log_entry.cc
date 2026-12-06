// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <limits>
#include <sstream>
#include <string>

#include <gtest/gtest.h>

#include "common/Formatter.h"
#include "common/JSONFormatter.h"
#include "common/LogEntry.h"
#include "include/ceph_features.h"
#include "include/encoding.h"
#include "json_spirit/json_spirit.h"

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

namespace {

json_spirit::mObject parse_object(const std::string& s)
{
  json_spirit::mValue v;
  EXPECT_TRUE(json_spirit::read(s, v)) << s;
  EXPECT_EQ(json_spirit::obj_type, v.type()) << s;
  return v.get_obj();
}

LogEntry make_entry()
{
  LogEntry e;
  e.name.set(CEPH_ENTITY_TYPE_MON, "a");
  e.rank = entity_name_t::MON(0);
  e.stamp = utime_t(1764756245, 512000000);
  e.seq = 812;
  e.prio = CLOG_INFO;
  e.channel = CLOG_CHANNEL_AUDIT;
  e.msg = "from='client.4100' entity='client.admin' cmd='frob': finished";
  e.payload = LogEntry::make_payload("test", [](ceph::Formatter *f) {
    f->dump_string("cmd", "frob");
    f->dump_int("cmd_retval", 0);
  });
  return e;
}

void expect_same(const LogEntry& a, const LogEntry& b)
{
  EXPECT_EQ(a.name, b.name);
  EXPECT_EQ(a.rank, b.rank);
  EXPECT_EQ(a.stamp, b.stamp);
  EXPECT_EQ(a.seq, b.seq);
  EXPECT_EQ(a.prio, b.prio);
  EXPECT_EQ(a.channel, b.channel);
  EXPECT_EQ(a.msg, b.msg);
}

// a LogEntry as encoded before it had a payload
void encode_v5(const LogEntry& e, bufferlist& bl)
{
  ENCODE_START(5, 5, bl);
  __u16 t = e.prio;
  encode(e.name, bl);
  encode(e.rank, bl);
  encode(e.addrs, bl, CEPH_FEATURES_ALL);
  encode(e.stamp, bl);
  encode(e.seq, bl);
  encode(t, bl);
  encode(e.msg, bl);
  encode(e.channel, bl);
  ENCODE_FINISH(bl);
}

// a LogEntry as decoded by a daemon that predates the payload
void decode_v5(LogEntry& e, bufferlist::const_iterator& p)
{
  DECODE_START(5, p);
  __u16 t;
  decode(e.name, p);
  decode(e.rank, p);
  decode(e.addrs, p);
  decode(e.stamp, p);
  decode(e.seq, p);
  decode(t, p);
  e.prio = (clog_type)t;
  decode(e.msg, p);
  decode(e.channel, p);
  DECODE_FINISH(p);
}

// e as "ceph log last --format=json" shows it
std::string dump_entry(const LogEntry& e)
{
  ceph::JSONFormatter f;
  f.open_object_section("entry");
  e.dump(&f);
  f.close_section();
  std::ostringstream os;
  f.flush(os);
  return os.str();
}

} // anonymous namespace

TEST(LogEntry, NoPayloadByDefault)
{
  EXPECT_TRUE(LogEntry().payload.empty());
}

TEST(LogEntry, MakePayload)
{
  auto payload = LogEntry::make_payload("test", [](ceph::Formatter *f) {
    f->dump_string("cmd", "frob");
    f->dump_int("cmd_retval", -13);
    f->open_object_section("args");
    f->dump_bool("force", true);
    f->dump_string("text", "a \"quoted\"\nline");
    f->close_section();
  });

  auto o = parse_object(payload);
  ASSERT_EQ(2u, o.size()) << payload;
  EXPECT_EQ("test", o.at("type").get_str());
  auto& data = o.at("data").get_obj();
  EXPECT_EQ("frob", data.at("cmd").get_str());
  EXPECT_EQ(-13, data.at("cmd_retval").get_int());
  auto& args = data.at("args").get_obj();
  EXPECT_TRUE(args.at("force").get_bool());
  EXPECT_EQ("a \"quoted\"\nline", args.at("text").get_str());
}

TEST(LogEntry, MakePayloadNoData)
{
  auto o = parse_object(LogEntry::make_payload("test", [](ceph::Formatter*) {}));
  EXPECT_EQ("test", o.at("type").get_str());
  EXPECT_TRUE(o.at("data").get_obj().empty());
}

TEST(LogEntry, EncodeDecode)
{
  auto e = make_entry();
  bufferlist bl;
  encode(e, bl, CEPH_FEATURES_ALL);

  LogEntry d;
  auto p = bl.cbegin();
  decode(d, p);
  EXPECT_TRUE(p.end());
  expect_same(e, d);
  EXPECT_EQ(e.payload, d.payload);
}

TEST(LogEntry, DecodeWithoutPayload)
{
  // an entry from a daemon that predates the payload has none
  auto e = make_entry();
  bufferlist bl;
  encode_v5(e, bl);

  LogEntry d;
  auto p = bl.cbegin();
  decode(d, p);
  EXPECT_TRUE(p.end());
  expect_same(e, d);
  EXPECT_TRUE(d.payload.empty());
}

TEST(LogEntry, OldDecoderSkipsPayload)
{
  // a daemon that predates the payload decodes the rest of the entry and
  // skips the payload, also when more follows the entry, as in an MLog
  auto e = make_entry();
  bufferlist bl;
  encode(e, bl, CEPH_FEATURES_ALL);
  encode(uint32_t(0xfeedface), bl);

  LogEntry d;
  auto p = bl.cbegin();
  decode_v5(d, p);
  expect_same(e, d);
  uint32_t next;
  decode(next, p);
  EXPECT_EQ(0xfeedfaceu, next);
  EXPECT_TRUE(p.end());
}

TEST(LogEntry, Dump)
{
  auto e = make_entry();
  auto out = dump_entry(e);
  auto o = parse_object(out);
  EXPECT_EQ(e.msg, o.at("message").get_str());
  // the payload is dumped as an object, just as make_payload() made it
  EXPECT_NE(std::string::npos, out.find("\"payload\":" + e.payload)) << out;
  ASSERT_EQ(json_spirit::obj_type, o.at("payload").type()) << out;
  EXPECT_EQ(parse_object(e.payload), o.at("payload").get_obj());
  EXPECT_FALSE(o.count("payload_raw"));

  e.payload.clear();
  o = parse_object(dump_entry(e));
  EXPECT_FALSE(o.count("payload"));
  EXPECT_FALSE(o.count("payload_raw"));
}

TEST(LogEntry, DumpPayloadValues)
{
  auto e = make_entry();
  e.payload = LogEntry::make_payload("test", [](ceph::Formatter *f) {
    // not in alphabetical order, to check that the order is kept
    f->dump_string("text", "a \"quoted\"\nline");
    f->dump_int("neg", -13);
    f->dump_unsigned("big", std::numeric_limits<uint64_t>::max());
    f->dump_bool("yes", true);
    f->dump_bool("no", false);
    f->dump_null("none");
    f->dump_float("half", 0.5);
    f->open_array_section("list");
    f->dump_int("item", 1);
    f->dump_string("item", "x");
    f->open_object_section("item");
    f->dump_string("k", "v");
    f->close_section();
    f->open_array_section("item");
    f->close_section();
    f->close_section();
    f->open_object_section("empty");
    f->close_section();
  });

  auto out = dump_entry(e);
  EXPECT_NE(std::string::npos, out.find("\"payload\":" + e.payload)) << out;
}

TEST(LogEntry, DumpPayloadRaw)
{
  // anything make_payload() could not have made is dumped as a string under
  // "payload_raw", so that "payload" is always an object; that includes a
  // payload nested deeper than any real one
  auto e = make_entry();
  const std::string deep = std::string(10000, '[') + std::string(10000, ']');
  for (const auto& p : {std::string("not json"), std::string("[1,2]"),
                        std::string("\"text\""), std::string("{"), deep}) {
    e.payload = p;
    auto o = parse_object(dump_entry(e));
    EXPECT_FALSE(o.count("payload")) << p.substr(0, 20);
    ASSERT_TRUE(o.count("payload_raw")) << p.substr(0, 20);
    EXPECT_EQ(p, o.at("payload_raw").get_str());
  }
}
