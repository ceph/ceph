// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"

#include "mgr/MDSPerfMetricTypes.h"
#include "mgr/MetricTypes.h"
#include "mgr/OSDPerfMetricCollector.h"
#include "mgr/OSDPerfMetricTypes.h"

#include <regex>
#include <string>
#include <vector>

using ceph::bufferlist;

namespace {

OSDPerfMetricKeyDescriptor encode_decode(const OSDPerfMetricKeyDescriptor &in)
{
  bufferlist bl;
  encode(in, bl);
  OSDPerfMetricKeyDescriptor out;
  auto p = bl.cbegin();
  decode(out, p);
  return out;
}

// Mirrors how the OSD builds a sub key from a descriptor (see
// DynamicPerfStats::add_to_reports): every capture group of the first match
// becomes one element of the sub key, and a regex without a match, or
// without capture groups, does not produce a key.
bool match_sub_key(const OSDPerfMetricSubKeyDescriptor &d,
                   const std::string &match_string,
                   OSDPerfMetricSubKey *sub_key)
{
  std::smatch match;
  if (!std::regex_search(match_string, match, d.regex)) {
    return false;
  }
  if (match.size() <= 1) {
    return false;
  }
  for (size_t i = 1; i < match.size(); i++) {
    sub_key->push_back(match[i].str());
  }
  return true;
}

struct CountingListener : MetricListener {
  int updates = 0;
  void handle_query_updated() override {
    ++updates;
  }
};

// OSDPerfMetricLimit has no operator==, so compare the max counts
std::vector<uint64_t> max_counts(const OSDPerfMetricLimits &limits)
{
  std::vector<uint64_t> v;
  for (auto &limit : limits) {
    v.push_back(limit.max_count);
  }
  return v;
}

bufferlist pack(const OSDPerfMetricQuery &query,
                const PerformanceCounters &counters)
{
  bufferlist bl;
  query.pack_counters(counters, &bl);
  return bl;
}

} // anonymous namespace

TEST(OSDPerfMetricKeyDescriptor, DecodeCompilesRegex)
{
  OSDPerfMetricKeyDescriptor in{
    {OSDPerfMetricSubKeyType::CLIENT_ID, "^client\\.(\\d+)$"},
    {OSDPerfMetricSubKeyType::POOL_ID, "^(.*)$"},
  };
  auto out = encode_decode(in);
  ASSERT_EQ(2u, out.size());
  EXPECT_EQ(OSDPerfMetricSubKeyType::CLIENT_ID, out[0].type);
  EXPECT_EQ("^client\\.(\\d+)$", out[0].regex_str);
  EXPECT_EQ(1u, out[0].regex.mark_count());
  EXPECT_EQ(OSDPerfMetricSubKeyType::POOL_ID, out[1].type);

  // the decoded regex is the one the OSD matches requests against
  OSDPerfMetricSubKey sub_key;
  ASSERT_TRUE(match_sub_key(out[0], "client.4123", &sub_key));
  EXPECT_EQ(OSDPerfMetricSubKey{"4123"}, sub_key);
  sub_key.clear();
  EXPECT_FALSE(match_sub_key(out[0], "osd.3", &sub_key));
  EXPECT_TRUE(sub_key.empty());
}

TEST(OSDPerfMetricKeyDescriptor, BoundCoversLongerLaterRegex)
{
  // the encoder reserves bound_encode() bytes up front and writes the
  // descriptors into them, so the bound has to cover every regex, not
  // only the first one (the prometheus module's rbd stats query has a
  // short pool regex first and a long object name regex last)
  OSDPerfMetricKeyDescriptor in{
    {OSDPerfMetricSubKeyType::POOL_ID, "^(2)$"},
    {OSDPerfMetricSubKeyType::NAMESPACE, "^(.*)$"},
    {OSDPerfMetricSubKeyType::OBJECT_NAME,
     "^(?:rbd|journal)_data\\.(?:([0-9]+)\\.)?([^.]+)\\."},
  };
  size_t bound = 0;
  denc(in, bound);
  bufferlist bl;
  encode(in, bl);
  EXPECT_GE(bound, bl.length());

  auto out = encode_decode(in);
  ASSERT_EQ(3u, out.size());
  EXPECT_EQ(in[2].regex_str, out[2].regex_str);
}

TEST(MDSPerfMetricKeyDescriptor, BoundCoversLongerLaterRegex)
{
  MDSPerfMetricKeyDescriptor in{
    {MDSPerfMetricSubKeyType::MDS_RANK, "^(0)$"},
    {MDSPerfMetricSubKeyType::CLIENT_ID, "^(client\\.[0-9]+)$"},
    {MDSPerfMetricSubKeyType::SUBVOLUME_PATH, "^(/volumes/[^/]+/[^/]+)$"},
  };
  size_t bound = 0;
  denc(in, bound);
  bufferlist bl;
  encode(in, bl);
  EXPECT_GE(bound, bl.length());

  MDSPerfMetricKeyDescriptor out;
  auto p = bl.cbegin();
  decode(out, p);
  ASSERT_EQ(3u, out.size());
  EXPECT_EQ(in[2].regex_str, out[2].regex_str);
}

TEST(OSDPerfMetricKeyDescriptor, DecodeMultipleCaptureGroups)
{
  OSDPerfMetricKeyDescriptor in{
    {OSDPerfMetricSubKeyType::OBJECT_NAME, "^rbd_data\\.([0-9a-f]+)\\.([0-9a-f]+)$"},
  };
  auto out = encode_decode(in);
  ASSERT_EQ(1u, out.size());
  OSDPerfMetricSubKey sub_key;
  ASSERT_TRUE(match_sub_key(out[0], "rbd_data.10226b8b4567.0000000000000003",
                            &sub_key));
  EXPECT_EQ((OSDPerfMetricSubKey{"10226b8b4567", "0000000000000003"}), sub_key);
}

TEST(OSDPerfMetricKeyDescriptor, DecodeRejectsRegexWithoutCaptureGroup)
{
  // a regex without a capture group could never produce a sub key, so the
  // whole descriptor is dropped and the OSD ignores the query
  OSDPerfMetricKeyDescriptor in{
    {OSDPerfMetricSubKeyType::CLIENT_ID, "^(.*)$"},
    {OSDPerfMetricSubKeyType::POOL_ID, ".*"},
  };
  EXPECT_TRUE(encode_decode(in).empty());
}

TEST(OSDPerfMetricKeyDescriptor, DecodeRejectsInvalidRegex)
{
  OSDPerfMetricKeyDescriptor in{
    {OSDPerfMetricSubKeyType::CLIENT_ID, "^(.*)$"},
    {OSDPerfMetricSubKeyType::NAMESPACE, "^(unbalanced$"},
  };
  EXPECT_TRUE(encode_decode(in).empty());
}

TEST(OSDPerfMetricKeyDescriptor, DecodeRejectsUnsupportedType)
{
  OSDPerfMetricKeyDescriptor in{
    {OSDPerfMetricSubKeyType::CLIENT_ID, "^(.*)$"},
    {static_cast<OSDPerfMetricSubKeyType>(42), "^(.*)$"},
  };
  EXPECT_TRUE(encode_decode(in).empty());
}

TEST(OSDPerfMetricQuery, GetKey)
{
  OSDPerfMetricQuery query(
    encode_decode({{OSDPerfMetricSubKeyType::CLIENT_ID, "^client\\.(\\d+)$"},
                   {OSDPerfMetricSubKeyType::POOL_ID, "^(.*)$"}}),
    {PerformanceCounterType::OPS});
  ASSERT_EQ(2u, query.key_descriptor.size());

  std::map<OSDPerfMetricSubKeyType, std::string> request = {
    {OSDPerfMetricSubKeyType::CLIENT_ID, "client.15"},
    {OSDPerfMetricSubKeyType::POOL_ID, "2"},
  };
  auto get_sub_key = [&request](const OSDPerfMetricSubKeyDescriptor &d,
                                OSDPerfMetricSubKey *sub_key) {
    return match_sub_key(d, request[d.type], sub_key);
  };

  OSDPerfMetricKey key;
  ASSERT_TRUE(query.get_key(get_sub_key, &key));
  EXPECT_EQ((OSDPerfMetricKey{{"15"}, {"2"}}), key);

  // if any sub key does not match, the request is not counted for the query
  request[OSDPerfMetricSubKeyType::CLIENT_ID] = "mds.a";
  key.clear();
  EXPECT_FALSE(query.get_key(get_sub_key, &key));
}

TEST(PerformanceCounterDescriptor, PackUnpack)
{
  // ops and bytes counters only carry the value, latency counters also
  // carry the number of samples so the mgr can compute an average
  for (auto type : {PerformanceCounterType::OPS,
                    PerformanceCounterType::WRITE_OPS,
                    PerformanceCounterType::READ_OPS,
                    PerformanceCounterType::BYTES,
                    PerformanceCounterType::WRITE_BYTES,
                    PerformanceCounterType::READ_BYTES,
                    PerformanceCounterType::LATENCY,
                    PerformanceCounterType::WRITE_LATENCY,
                    PerformanceCounterType::READ_LATENCY}) {
    PerformanceCounterDescriptor d(type);
    bufferlist bl;
    d.pack_counter({1000, 7}, &bl);
    PerformanceCounter c{0, 0};
    auto p = bl.cbegin();
    d.unpack_counter(p, &c);
    EXPECT_TRUE(p.end()) << d;
    EXPECT_EQ(1000u, c.first) << d;
    bool is_latency = type == PerformanceCounterType::LATENCY ||
                      type == PerformanceCounterType::WRITE_LATENCY ||
                      type == PerformanceCounterType::READ_LATENCY;
    EXPECT_EQ(is_latency ? 7u : 0u, c.second) << d;
  }
}

TEST(OSDPerfMetricQuery, PackCountersPadsMissing)
{
  OSDPerfMetricQuery query({}, {PerformanceCounterType::OPS,
                                PerformanceCounterType::LATENCY});
  // the OSD may not have a value for every counter yet; the report still
  // has to carry one entry per descriptor so the mgr can unpack it
  auto bl = pack(query, {{5, 0}});
  auto p = bl.cbegin();
  PerformanceCounter ops{0, 0}, lat{1, 1};
  query.performance_counter_descriptors[0].unpack_counter(p, &ops);
  query.performance_counter_descriptors[1].unpack_counter(p, &lat);
  EXPECT_TRUE(p.end());
  EXPECT_EQ(PerformanceCounter(5, 0), ops);
  EXPECT_EQ(PerformanceCounter(0, 0), lat);
}

TEST(OSDPerfMetricCollector, AggregatesReports)
{
  CountingListener listener;
  OSDPerfMetricCollector collector(listener);

  OSDPerfMetricQuery query(
    {{OSDPerfMetricSubKeyType::CLIENT_ID, "^(.*)$"}},
    {PerformanceCounterType::WRITE_OPS, PerformanceCounterType::WRITE_LATENCY});
  auto id = collector.add_query(query, std::nullopt);
  EXPECT_EQ(1, listener.updates);

  OSDPerfMetricKey a{{"client.1"}};
  OSDPerfMetricKey b{{"client.2"}};

  // reports from two OSDs for the same query are summed per key
  OSDPerfMetricReport osd0;
  osd0.performance_counter_descriptors = query.performance_counter_descriptors;
  osd0.group_packed_performance_counters[a] = pack(query, {{3, 0}, {300, 3}});
  osd0.group_packed_performance_counters[b] = pack(query, {{1, 0}, {50, 1}});
  OSDPerfMetricReport osd1;
  osd1.performance_counter_descriptors = query.performance_counter_descriptors;
  osd1.group_packed_performance_counters[a] = pack(query, {{2, 0}, {100, 2}});

  collector.process_reports(OSDMetricPayload({{query, osd0}}));
  collector.process_reports(OSDMetricPayload({{query, osd1}}));

  OSDPerfCollector c(id);
  ASSERT_EQ(0, collector.get_counters(&c));
  ASSERT_EQ(2u, c.counters.size());
  EXPECT_EQ((PerformanceCounters{{5, 0}, {400, 5}}), c.counters[a]);
  EXPECT_EQ((PerformanceCounters{{1, 0}, {50, 1}}), c.counters[b]);

  // counters are handed out once and then start from zero again
  OSDPerfCollector again(id);
  ASSERT_EQ(0, collector.get_counters(&again));
  EXPECT_TRUE(again.counters.empty());
}

TEST(OSDPerfMetricCollector, SameQueryTwoIds)
{
  CountingListener listener;
  OSDPerfMetricCollector collector(listener);

  OSDPerfMetricQuery query({{OSDPerfMetricSubKeyType::POOL_ID, "^(.*)$"}},
                           {PerformanceCounterType::OPS});
  auto id1 = collector.add_query(query, std::nullopt);
  auto id2 = collector.add_query(query, std::nullopt);
  EXPECT_NE(id1, id2);
  // the OSDs already run this query, so the second one needs no update
  EXPECT_EQ(1, listener.updates);
  EXPECT_EQ(1u, collector.get_queries().size());

  OSDPerfMetricKey key{{"1"}};
  OSDPerfMetricReport report;
  report.performance_counter_descriptors = query.performance_counter_descriptors;
  report.group_packed_performance_counters[key] = pack(query, {{9, 0}});
  collector.process_reports(OSDMetricPayload({{query, report}}));

  // each query id gets its own copy of the counters
  OSDPerfCollector c1(id1), c2(id2);
  ASSERT_EQ(0, collector.get_counters(&c1));
  ASSERT_EQ(0, collector.get_counters(&c2));
  EXPECT_EQ((PerformanceCounters{{9, 0}}), c1.counters[key]);
  EXPECT_EQ((PerformanceCounters{{9, 0}}), c2.counters[key]);

  // removing one id keeps the query running for the other
  ASSERT_EQ(0, collector.remove_query(id1));
  EXPECT_EQ(1, listener.updates);
  EXPECT_EQ(1u, collector.get_queries().size());
  OSDPerfCollector gone(id1);
  EXPECT_EQ(-ENOENT, collector.get_counters(&gone));

  ASSERT_EQ(0, collector.remove_query(id2));
  EXPECT_EQ(2, listener.updates);
  EXPECT_TRUE(collector.get_queries().empty());
  EXPECT_EQ(-ENOENT, collector.remove_query(id2));
}

TEST(OSDPerfMetricCollector, ReportWithFewerCounters)
{
  CountingListener listener;
  OSDPerfMetricCollector collector(listener);

  OSDPerfMetricQuery query({{OSDPerfMetricSubKeyType::OSD_ID, "^(.*)$"}},
                           {PerformanceCounterType::OPS,
                            PerformanceCounterType::BYTES});
  auto id = collector.add_query(query, std::nullopt);

  // an OSD drops counter types it does not support when it decodes the
  // query, so its report can describe fewer counters than the query; the
  // values it does send must still land in the right slot
  OSDPerfMetricQuery osd_query({}, {PerformanceCounterType::BYTES});
  OSDPerfMetricKey key{{"0"}};
  OSDPerfMetricReport report;
  report.performance_counter_descriptors = osd_query.performance_counter_descriptors;
  report.group_packed_performance_counters[key] = pack(osd_query, {{4096, 0}});
  collector.process_reports(OSDMetricPayload({{query, report}}));

  OSDPerfCollector c(id);
  ASSERT_EQ(0, collector.get_counters(&c));
  EXPECT_EQ((PerformanceCounters{{0, 0}, {4096, 0}}), c.counters[key]);
}

TEST(OSDPerfMetricCollector, LimitedQueryNotifies)
{
  CountingListener listener;
  OSDPerfMetricCollector collector(listener);

  OSDPerfMetricQuery query({{OSDPerfMetricSubKeyType::CLIENT_ID, "^(.*)$"}},
                           {PerformanceCounterType::OPS});
  OSDPerfMetricLimit top10(PerformanceCounterType::OPS, 10);
  OSDPerfMetricLimit top20(PerformanceCounterType::OPS, 20);
  auto id10 = collector.add_query(query, top10);
  EXPECT_EQ(1, listener.updates);
  // another limit on a limited query changes what the OSDs report, so they
  // have to get the new set of limits
  auto id20 = collector.add_query(query, top20);
  EXPECT_EQ(2, listener.updates);

  auto queries = collector.get_queries();
  ASSERT_EQ(1u, queries.size());
  EXPECT_EQ((std::vector<uint64_t>{10, 20}), max_counts(queries.begin()->second));

  ASSERT_EQ(0, collector.remove_query(id20));
  EXPECT_EQ(3, listener.updates);
  queries = collector.get_queries();
  ASSERT_EQ(1u, queries.size());
  EXPECT_EQ(std::vector<uint64_t>{10}, max_counts(queries.begin()->second));

  ASSERT_EQ(0, collector.remove_query(id10));
  EXPECT_EQ(4, listener.updates);
}
