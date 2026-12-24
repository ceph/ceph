// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Cluster.h"

#include <algorithm>
#include <array>
#include <iostream>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include "common/ceph_json.h"
#include "common/config_proxy.h"
#include "common/errno.h"
#include "common/perf_counters_collection.h"
#include "common/strtol.h"
#include "global/global_context.h"
#include "osd/OSDMap.h"

#include "Checker.h"
#include "ClsHost.h"

namespace client_ops {

using std::string;
using namespace std::chrono_literals;

int Client::connect(const std::vector<std::pair<string, string>>& options)
{
  // Everything that was on the command line or in the environment is in the
  // global configuration already.
  auto& conf = g_ceph_context->_conf;
  int r = rados.init2(conf->name.to_cstr(), conf->cluster.c_str(), 0);
  if (r < 0) {
    return r;
  }
  r = rados.conf_read_file(nullptr);
  if (r < 0) {
    return r;
  }
  rados.conf_parse_env(nullptr);
  for (const char *key : {"mon_host", "keyring", "key"}) {
    string value;
    if (conf.get_val(key, &value) == 0 && !value.empty()) {
      rados.conf_set(key, value.c_str());
    }
  }
  // Clients say with each read whether a replica may answer it. The checker has
  // to know, so ceph.conf must not decide it.
  rados.conf_set("rados_replica_read_policy", "default");
  for (auto& [key, value] : options) {
    r = rados.conf_set(key.c_str(), value.c_str());
    if (r < 0) {
      std::cerr << "cannot set " << key << " to " << value << std::endl;
      return r;
    }
  }
  r = rados.connect();
  if (r < 0) {
    return r;
  }
  string twice;
  rados.conf_get("objecter_retry_writes_after_first_reply", twice);
  sends_writes_twice = twice == "true";
  inst.name = entity_name_t::CLIENT(rados.get_instance_id());
  entity_addrvec_t addrs;
  if (!addrs.parse(rados.get_addrs().c_str())) {
    std::cerr << "cannot parse my own address " << rados.get_addrs() << std::endl;
    return -EINVAL;
  }
  inst.addr = addrs.front();
  return 0;
}

librados::IoCtx Client::ioctx(const Pool& pool, const string& nspace,
                              const string& locator)
{
  librados::IoCtx io;
  int r = rados.ioctx_create2(pool.id, io);
  ceph_assert(r == 0);
  io.set_namespace(nspace);
  io.locator_set_key(locator);
  return io;
}

uint64_t Client::resends()
{
  auto cct = reinterpret_cast<CephContext*>(rados.cct());
  uint64_t n = 0;
  cct->get_perfcounters_collection()->with_counters([&n] (auto& counters) {
    auto c = counters.find("objecter.op_resend");
    ceph_assert(c != counters.end());
    n = c->second.data->u64;
  });
  return n;
}

namespace {

/// The latest one, if epoch is 0
int get_map(librados::Rados& rados, epoch_t epoch, OSDMap *map)
{
  bufferlist out;
  string status;
  const string cmd = R"({"prefix": "osd getmap")" +
    (epoch ? ", \"epoch\": " + std::to_string(epoch) : string()) + "}";
  int r = rados.mon_command(string(cmd), {}, &out, &status);
  if (r < 0) {
    std::cerr << cmd << ": " << status << std::endl;
    return r;
  }
  map->decode(out);
  return 0;
}

} // anonymous namespace

void FullPools::look(const OSDMap& map)
{
  const Time made = map.get_modified().to_real_time();
  if (gap) {
    gaps.push_back({last, made});
    gap = false;
  }
  last = made;
  for (auto& [pool, spans] : full) {
    spans.back().to = std::min(spans.back().to, made);
  }
  auto add = [&] (int64_t pool) {
    auto& spans = full[pool];
    if (spans.empty() || spans.back().to != made) {
      spans.push_back({made, {}});
    }
    spans.back().to = Time::max();
  };
  if (map.test_flag(CEPH_OSDMAP_FULL)) {
    add(-1);
  }
  for (auto& [id, pool] : map.get_pools()) {
    if (pool.has_flag(pg_pool_t::FLAG_FULL)) {
      add(id);
    }
  }
}

bool FullPools::any(const std::vector<Span>& spans, Time from, Time to)
{
  // How long the OSDs and the clients may go on with an old map
  constexpr auto late = 60s;
  return std::ranges::any_of(spans, [&] (const Span& s) {
    return s.from <= to + clock_skew && from - late <= s.to;
  });
}

bool FullPools::was_full(int64_t pool, Time from, Time to) const
{
  return std::ranges::any_of(std::array{pool, int64_t(-1)}, [&] (int64_t id) {
    auto p = full.find(id);
    return p != full.end() && any(p->second, from, to);
  });
}

int FullPools::update(librados::Rados& rados)
{
  OSDMap last;
  int r = get_map(rados, 0, &last);
  if (r < 0) {
    return r;
  }
  for (; next < last.get_epoch(); ++next) {
    OSDMap map;
    r = get_map(rados, next, &map);
    if (r == -ENOENT) {
      ++missed;
      gap = true;
    } else if (r < 0) {
      return r;
    } else {
      look(map);
    }
  }
  if (next == last.get_epoch()) {
    look(last);
    ++next;
  }
  return 0;
}

void ask_osd_limits(librados::Rados& rados, OsdLimits *limits)
{
  OSDMap map;
  if (get_map(rados, 0, &map) < 0) {
    return;
  }
  // What an option is in an OSD
  string osd_says, mgr_says = "there is no active mgr";
  auto ask_osd = [&] (int osd, const char *name) -> string {
    bufferlist out;
    string status;
    const int r = rados.osd_command(
      osd, fmt::format(R"({{"prefix": "config get", "var": "{}"}})", name), {}, &out, &status);
    JSONParser parser;
    if (r < 0 || !parser.parse(out.c_str(), out.length())) {
      osd_says = fmt::format("osd.{}: {} {}", osd, cpp_strerror(r), status);
      return {};
    }
    auto field = parser.find_obj(name);
    return field ? field->get_data() : string();
  };
  // The OSDs tell the mgr. It does not know the options of one that it has not
  // heard from yet, and then has no default either.
  auto ask_mgr = [&] (int osd, const char *name) -> string {
    bufferlist out;
    string status;
    const int r = rados.mgr_command(
      fmt::format(R"({{"prefix": "config show", "who": "osd.{}", "key": "{}"}})", osd, name),
      {}, &out, &status);
    if (r < 0) {
      mgr_says = fmt::format("{} {}", cpp_strerror(r), status);
      return {};
    }
    const string text = out.to_str();
    return text.substr(0, text.find('\n'));
  };
  auto ask_one = [&] (auto& ask, int osd) {
    OsdLimits found = *limits;
    for (auto& [name, value] : OsdLimits::options) {
      const string text = ask(osd, name);
      string bad;
      found.*value = strict_iecstrtoll(text, &bad);
      if (text.empty() || !bad.empty()) {
        return false;
      }
    }
    *limits = found;
    return true;
  };
  bool found = false;
  for (int osd = 0; osd < map.get_max_osd() && !found; ++osd) {
    found = map.is_up(osd) && ask_one(ask_osd, osd);
  }
  // Only a client with "osd allow *" may do that. Any may ask the mgr, but if
  // there is none, a command would wait for it.
  if (!found) {
    bufferlist out;
    string status;
    JSONParser parser;
    const int r = rados.mon_command(R"({"prefix": "mgr stat", "format": "json"})", {}, &out,
                                    &status);
    auto there = r == 0 && parser.parse(out.c_str(), out.length())
      ? parser.find_obj("available") : nullptr;
    if (there && there->get_data() == "true") {
      for (int osd = 0; osd < map.get_max_osd() && !found; ++osd) {
        found = map.is_up(osd) && ask_one(ask_mgr, osd);
      }
    }
  }
  if (!found) {
    std::cout << "nobody tells the limits of the OSDs: taking those of ceph.conf (" << osd_says
              << "; mgr: " << mgr_says << ")" << std::endl;
  }

  bufferlist out;
  string status;
  JSONParser parser;
  int r = rados.mon_command(R"({"prefix": "osd metadata", "format": "json"})", {}, &out, &status);
  if (r < 0 || !parser.parse(out.c_str(), out.length())) {
    std::cout << "cannot get the metadata of the OSDs: " << status << std::endl;
    return;
  }
  std::set<string> sizes;
  for (auto i = parser.find_first(); !i.end(); ++i) {
    // One that has not started yet has none, and other stores have no such unit
    if (auto field = (*i)->find_obj("bluestore_min_alloc_size"); field) {
      sizes.insert(field->get_data());
    }
  }
  if (sizes.size() > 1) {
    std::cout << "the OSDs do not have the same bluestore_min_alloc_size: "
              << fmt::format("{}", fmt::join(sizes, ", ")) << std::endl;
    limits->min_alloc_size = 0;
  } else if (!sizes.empty()) {
    limits->min_alloc_size = std::stoull(*sizes.begin());
  }
}

int describe_pool(librados::Rados& rados, const string& name, Pool *pool,
                  OsdLimits *limits)
{
  OSDMap map;
  int r = get_map(rados, 0, &map);
  if (r < 0) {
    return r;
  }
  const int64_t id = map.lookup_pg_pool_name(name);
  if (id < 0) {
    std::cerr << "there is no pool " << name << std::endl;
    return -ENOENT;
  }
  const pg_pool_t& p = *map.get_pg_pool(id);
  pool->epoch = map.get_epoch();
  pool->id = id;
  pool->name = name;
  pool->erasure = p.is_erasure();
  pool->ec_optimizations = p.allows_ecoptimizations();
  pool->supports_omap = p.supports_omap();
  pool->overwrites = !p.is_erasure() || p.allows_ecoverwrites();
  pool->required_alignment = p.requires_aligned_append() ? p.required_alignment() : 0;
  pool->stripe_width = p.get_stripe_width();
  limits->require_osd_release = map.require_osd_release;
  limits->min_compat_client = map.get_require_min_compat_client();
  return 0;
}

} // namespace client_ops
