// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mon/ConfigMap.h"
#include "mon/ConfigMonitor.h"

#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>
#include "crush/CrushWrapper.h"
#include "common/Formatter.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "global/global_context.h"
#include "gtest/gtest.h"


TEST(ConfigMap, parse_key)
{
  ConfigMap cm;
  {
    std::string name, who;
    cm.parse_key("global/foo", &name, &who);
    ASSERT_EQ("foo", name);
    ASSERT_EQ("global", who);
  }
  {
    std::string name, who;
    cm.parse_key("mon/foo", &name, &who);
    ASSERT_EQ("foo", name);
    ASSERT_EQ("mon", who);
  }
  {
    std::string name, who;
    cm.parse_key("mon.a/foo", &name, &who);
    ASSERT_EQ("foo", name);
    ASSERT_EQ("mon.a", who);
  }
  {
    std::string name, who;
    cm.parse_key("mon.a/mgr/foo", &name, &who);
    ASSERT_EQ("mgr/foo", name);
    ASSERT_EQ("mon.a", who);
  }
  {
    std::string name, who;
    cm.parse_key("mon.a/a=b/foo", &name, &who);
    ASSERT_EQ("foo", name);
    ASSERT_EQ("mon.a/a=b", who);
  }
  {
    std::string name, who;
    cm.parse_key("mon.a/a=b/c=d/foo", &name, &who);
    ASSERT_EQ("foo", name);
    ASSERT_EQ("mon.a/a=b/c=d", who);
  }
}

TEST(ConfigMap, parse_mask)
{
  {
    std::string section;
    OptionMask mask;
    ASSERT_TRUE(ConfigMap::parse_mask("osd.2", &section, &mask));
    ASSERT_EQ("osd.2", section);
  }
  {
    std::string section;
    OptionMask mask;
    ASSERT_TRUE(ConfigMap::parse_mask("osd.2  ", &section, &mask));
    ASSERT_EQ("osd.2", section);
  }
  {
    std::string section;
    OptionMask mask;
    ASSERT_TRUE(ConfigMap::parse_mask("  osd.2", &section, &mask));
    ASSERT_EQ("osd.2", section);
  }
  {
    std::string section;
    OptionMask mask;
    ASSERT_TRUE(ConfigMap::parse_mask(" global ", &section, &mask));
    ASSERT_EQ("global", section);
  }
}

TEST(ConfigMap, add_option_who_whitespace)
{
  ConfigMap cm;
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  auto crush = std::make_unique<CrushWrapper>();
  crush->finalize();

  int r = cm.add_option(
    cct.get(), "debug_ms", "osd.2  ", "1/1",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.by_id.size());
  ASSERT_EQ(1, cm.by_id["osd.2"].options.size());

  EntityName n;
  n.set(CEPH_ENTITY_TYPE_OSD, "2");
  auto c = cm.generate_entity_map(n, {}, crush.get(), "none", nullptr);
  ASSERT_EQ(1, c.size());
  ASSERT_EQ("1/1", c["debug_ms"]);

  r = cm.add_option(
    cct.get(), "foo", "osd.2", "clean",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);

  ASSERT_EQ(1, cm.by_id.size());
  ASSERT_EQ(2, cm.by_id["osd.2"].options.size());
}

TEST(ConfigMap, add_option)
{
  ConfigMap cm;
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  int r;

  r = cm.add_option(
    cct.get(), "foo", "global", "fooval",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.global.options.size());

  r = cm.add_option(
    cct.get(), "foo", "mon", "fooval",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.by_type.size());
  ASSERT_EQ(1, cm.by_type["mon"].options.size());
  
  r = cm.add_option(
    cct.get(), "foo", "mon.a", "fooval",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.by_id.size());
  ASSERT_EQ(1, cm.by_id["mon.a"].options.size());
}


TEST(ConfigMap, result_sections)
{
  ConfigMap cm;
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  auto crush = std::make_unique<CrushWrapper>();
  crush->finalize();

  int r;

  r = cm.add_option(
    cct.get(), "foo", "global", "g",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.global.options.size());

  r = cm.add_option(
    cct.get(), "foo", "mon", "m",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.by_type.size());
  ASSERT_EQ(1, cm.by_type["mon"].options.size());

  r = cm.add_option(
    cct.get(), "foo", "mon.a", "a",
    [&](const std::string& name) {
      return nullptr;
    });
  ASSERT_EQ(0, r);
  ASSERT_EQ(1, cm.by_id.size());
  ASSERT_EQ(1, cm.by_id["mon.a"].options.size());

  EntityName n;
  n.set(CEPH_ENTITY_TYPE_MON, "a");
  auto c = cm.generate_entity_map(
    n, {}, crush.get(), "none", nullptr);
  ASSERT_EQ(1, c.size());
  ASSERT_EQ("a", c["foo"]);

  n.set(CEPH_ENTITY_TYPE_MON, "b");
  c = cm.generate_entity_map(
    n, {}, crush.get(), "none", nullptr);
  ASSERT_EQ(1, c.size());
  ASSERT_EQ("m", c["foo"]);

  n.set(CEPH_ENTITY_TYPE_MDS, "c");
  c = cm.generate_entity_map(
    n, {}, crush.get(), "none", nullptr);
  ASSERT_EQ(1, c.size());
  ASSERT_EQ("g", c["foo"]);
}

TEST(ConfigMap, result_sources)
{
  ConfigMap cm;
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  auto crush = std::make_unique<CrushWrapper>();
  crush->finalize();

  for (auto [who, value] : {std::pair{"global", "g"}, std::pair{"mon", "m"},
                            std::pair{"mon.a", "a"}}) {
    ASSERT_EQ(0, cm.add_option(
      cct.get(), "foo", who, value,
      [&](const std::string& name) {
        return nullptr;
      }));
  }
  ASSERT_EQ(0, cm.add_option(
    cct.get(), "bar", "global", "g",
    [&](const std::string& name) {
      return nullptr;
    }));

  // the source is the section that gives the value
  EntityName n;
  n.set(CEPH_ENTITY_TYPE_MON, "a");
  std::unordered_map<std::string, ConfigMap::ValueSource> src;
  auto c = cm.generate_entity_map(n, {}, crush.get(), "none", &src);
  ASSERT_EQ("a", c["foo"]);
  ASSERT_EQ("mon.a", src["foo"].section);
  ASSERT_EQ("a", src["foo"].option->raw_value);
  ASSERT_EQ("global", src["bar"].section);

  n.set(CEPH_ENTITY_TYPE_MON, "b");
  src.clear();
  c = cm.generate_entity_map(n, {}, crush.get(), "none", &src);
  ASSERT_EQ("m", c["foo"]);
  ASSERT_EQ("mon", src["foo"].section);

  n.set(CEPH_ENTITY_TYPE_MDS, "c");
  src.clear();
  c = cm.generate_entity_map(n, {}, crush.get(), "none", &src);
  ASSERT_EQ("g", c["foo"]);
  ASSERT_EQ("global", src["foo"].section);
}

TEST(ConfigMonitor, format_entity_config_sources)
{
  ConfigMap cm;
  boost::intrusive_ptr<CephContext> cct{new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  auto crush = std::make_unique<CrushWrapper>();
  crush->finalize();

  struct Case {
    const char *option;
    const char *who;
    const char *value;
    const char *expected_section;
    const char *expected_mask;
    const char *expected_level;
    bool expected_runtime;
  };
  const Case cases[] = {
    {"debug_osd", "global", "1/5", "global", "", "advanced", true},
    {"osd_max_backfills", "osd/class:ssd", "2", "osd", "class:ssd", "advanced", true},
    {"osd_memory_target", "osd.0", "2147483648", "osd.0", "", "basic", true},
    {"osd_op_num_shards", "osd", "8", "osd", "", "advanced", false},
  };

  for (const auto& tc : cases) {
    ASSERT_EQ(0, cm.add_option(
      cct.get(), tc.option, tc.who, tc.value,
      [&](const std::string& name) {
        return cct->_conf.find_option(name);
      }));
  }

  EntityName n;
  n.set(CEPH_ENTITY_TYPE_OSD, "0");
  std::unordered_map<std::string, ConfigMap::ValueSource> src;
  auto config = cm.generate_entity_map(n, {}, crush.get(), "ssd", &src);
  ASSERT_EQ(std::size(cases), config.size());

  // JSON output
  ceph::JSONFormatter jf;
  ceph::buffer::list json_bl;
  ConfigMonitor::format_entity_config(config, src, &jf, &json_bl);

  JSONParser parser;
  ASSERT_TRUE(parser.parse(json_bl.c_str(), json_bl.length()));
  for (const auto& tc : cases) {
    JSONObj *obj = parser.find_obj(tc.option);
    ASSERT_NE(nullptr, obj) << tc.option;
    std::string val, section;
    bool runtime = false;
    ASSERT_TRUE(JSONDecoder::decode_json("value", val, obj));
    ASSERT_TRUE(JSONDecoder::decode_json("section", section, obj));
    ASSERT_TRUE(JSONDecoder::decode_json("can_update_at_runtime", runtime, obj));
    EXPECT_EQ(tc.value, val) << tc.option;
    EXPECT_EQ(tc.expected_section, section) << tc.option;
    EXPECT_EQ(tc.expected_runtime, runtime) << tc.option;
    JSONObj *mask_obj = obj->find_obj("mask");
    ASSERT_NE(nullptr, mask_obj) << tc.option;
    if (std::string(tc.expected_mask).empty()) {
      EXPECT_EQ(nullptr, mask_obj->find_obj("device_class")) << tc.option;
    } else {
      std::string dev_class;
      ASSERT_TRUE(JSONDecoder::decode_json("device_class", dev_class, mask_obj));
      EXPECT_EQ("ssd", dev_class) << tc.option;
    }
  }

  // Plain-text table output
  ceph::buffer::list text_bl;
  ConfigMonitor::format_entity_config(config, src, nullptr, &text_bl);
  std::istringstream iss(text_bl.to_str());
  std::string line;
  ASSERT_TRUE(std::getline(iss, line)); // header
  for (const auto& tc : cases) {
    ASSERT_TRUE(std::getline(iss, line)) << tc.option;
    std::istringstream row_ss(line);
    std::vector<std::string> cols;
    for (std::string tok; row_ss >> tok;) {
      cols.push_back(std::move(tok));
    }
    std::vector<std::string> expected_cols = {tc.expected_section};
    if (*tc.expected_mask != '\0') {
      expected_cols.emplace_back(tc.expected_mask);
    }
    expected_cols.emplace_back(tc.expected_level);
    expected_cols.emplace_back(tc.option);
    expected_cols.emplace_back(tc.value);
    if (!tc.expected_runtime) {
      expected_cols.emplace_back("*");
    }
    EXPECT_EQ(expected_cols, cols) << line;
  }
  EXPECT_FALSE(std::getline(iss, line));
}
