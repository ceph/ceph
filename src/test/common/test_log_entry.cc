// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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
  auto dump = [](const LogEntry& e) {
    ceph::JSONFormatter f;
    f.open_object_section("entry");
    e.dump(&f);
    f.close_section();
    std::ostringstream os;
    f.flush(os);
    return parse_object(os.str());
  };

  auto e = make_entry();
  auto o = dump(e);
  EXPECT_EQ(e.msg, o.at("message").get_str());
  ASSERT_TRUE(o.count("payload"));
  EXPECT_EQ(e.payload, o.at("payload").get_str());

  e.payload.clear();
  EXPECT_FALSE(dump(e).count("payload"));
}
