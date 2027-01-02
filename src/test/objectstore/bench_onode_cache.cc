// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Hit ratio of the BlueStore onode cache under two mixed loads.
 *
 *  (a) hot load: random accesses over a working set that is larger than the
 *      cache, with a skewed (Zipf) distribution, so some onodes are used
 *      again and again;
 *  (b) scan: a traversal that uses every onode once and never again, as a
 *      deep scrub or a backfill does.
 *
 * A fraction of all accesses belongs to the scan. The benchmark reports the
 * hit ratio of the hot load only: a scan access always misses, so counting
 * it would only blur the number. A row with no scan shows what a cache type
 * costs when there is nothing to filter out.
 *
 * It drives one onode cache shard through OnodeSpace, as BlueStore does:
 * every access is a lookup that pins the onode and unpins it again, and a
 * miss adds the onode and lets the shard trim. Age bins rotate once per
 * --per-bin accesses; that stands for the passing of one
 * bluestore_cache_age_bin_interval at a given rate of lookups per shard.
 *
 * Run it without arguments for the default sweep; --help lists the options.
 */

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include <boost/algorithm/string.hpp>

#include "common/ceph_argparse.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "onode_cache_fixture.h"

namespace {

/// Zipf-distributed ranks in [0, n): rank r is drawn with weight 1/(r+1)^skew
class Zipf {
  std::vector<double> cdf;
public:
  Zipf(uint64_t n, double skew) : cdf(n) {
    double sum = 0;
    for (uint64_t r = 0; r < n; r++) {
      sum += 1.0 / std::pow(double(r + 1), skew);
      cdf[r] = sum;
    }
    for (auto& c : cdf) {
      c /= sum;
    }
  }
  template <typename G>
  uint64_t operator()(G& gen) const {
    double u = std::uniform_real_distribution<double>(0, 1)(gen);
    auto it = std::lower_bound(cdf.begin(), cdf.end(), u);
    return std::min<uint64_t>(it - cdf.begin(), cdf.size() - 1);
  }
};

struct Params {
  std::string type;          // onode cache type
  uint64_t working_set;      // onodes the hot load draws from
  uint64_t cache;            // shard limit, in onodes
  double scan_share;         // fraction of accesses that are the scan's
  uint64_t per_bin;          // accesses per age bin rotation
  uint64_t warmup;           // hot accesses before the measurement
  uint64_t accesses;         // measured accesses, hot and scan together
  double skew;
  uint64_t seed;
  double probation_ratio;    // what the 2q type's probation may hold: a share
  uint64_t probation_floor;  // of the shard, and a floor in onodes
  uint32_t bins;             // age bins of the shard
};

struct Result {
  uint64_t hot = 0, hot_hits = 0, scan = 0;
  double ns_per_access = 0;
  double hit_ratio() const {
    return hot ? double(hot_hits) / hot : 0;
  }
};

Result run(const Params& p, const Zipf& zipf)
{
  OnodeCacheFixture f(p.type);
  f.oc->set_max(p.cache);
  f.oc->set_bin_count(p.bins);
  f.oc->set_probation(p.probation_ratio, p.probation_floor);
  std::mt19937_64 gen(p.seed);
  std::bernoulli_distribution is_scan(p.scan_share);
  uint64_t next_scan = p.working_set;  // scan onodes never meet the hot ones
  uint64_t ticks = 0;
  auto tick = [&] {
    if (++ticks % p.per_bin == 0) {
      f.oc->shift_bins();
    }
  };

  for (uint64_t i = 0; i < p.warmup; i++) {
    f.access(zipf(gen));
    tick();
  }

  Result r;
  auto start = std::chrono::steady_clock::now();
  for (uint64_t i = 0; i < p.accesses; i++) {
    if (is_scan(gen)) {
      f.access(next_scan++);
      r.scan++;
    } else {
      r.hot_hits += f.access(zipf(gen));
      r.hot++;
    }
    tick();
  }
  std::chrono::duration<double, std::nano> d =
    std::chrono::steady_clock::now() - start;
  r.ns_per_access = d.count() / p.accesses;
  return r;
}

template <typename T, typename F>
std::vector<T> parse_list(const std::string& s, F conv)
{
  std::vector<std::string> parts;
  boost::split(parts, s, boost::is_any_of(","));
  std::vector<T> out;
  for (auto& x : parts) {
    out.push_back(conv(x));
  }
  return out;
}

void usage()
{
  std::cout <<
    "usage: ceph_bench_onode_cache [options]\n"
    "  --types <list>        onode cache types (default: lru,2q)\n"
    "  --working-set <n>     onodes the hot load draws from (default: 200000)\n"
    "  --cache-pct <list>    cache size, % of the working set (default: 1,5,20)\n"
    "  --scan-pct <list>     share of accesses that are the scan's, % (default: 0,10,50)\n"
    "  --per-bin <list>      accesses per age bin rotation (default: 100,1000)\n"
    "  --skew <f>            Zipf exponent of the hot load (default: 0.9)\n"
    "  --warmup <n>          hot accesses before measuring (default: 500000)\n"
    "  --accesses <n>        measured accesses (default: 1000000)\n"
    "  --seed <n>            random seed (default: 1)\n"
    "  --probation-ratio <f> bluestore_onode_cache_probation_ratio (default: 0.1)\n"
    "  --probation-floor <n> bluestore_onode_cache_probation_floor (default: 1024)\n"
    "  --bins <n>            age bins of the shard (default: 720, what the default\n"
    "                        bluestore_cache_age_bins_meta gives)\n";
}

} // anonymous namespace

int main(int argc, char **argv)
{
  auto args = argv_to_vec(argc, argv);
  std::string types = "lru,2q", cache_pct = "1,5,20", scan_pct = "0,10,50",
    per_bin = "100,1000";
  uint64_t working_set = 200000, warmup = 500000, accesses = 1000000, seed = 1;
  uint64_t probation_floor = 1024, bins = 720;
  double skew = 0.9, probation_ratio = 0.1;
  std::string val;
  for (auto i = args.begin(); i != args.end();) {
    if (ceph_argparse_flag(args, i, "--help", "-h", (char*)nullptr)) {
      usage();
      return 0;
    } else if (ceph_argparse_witharg(args, i, &val, "--types", (char*)nullptr)) {
      types = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--cache-pct", (char*)nullptr)) {
      cache_pct = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--scan-pct", (char*)nullptr)) {
      scan_pct = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--per-bin", (char*)nullptr)) {
      per_bin = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--working-set", (char*)nullptr)) {
      working_set = std::stoull(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--warmup", (char*)nullptr)) {
      warmup = std::stoull(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--accesses", (char*)nullptr)) {
      accesses = std::stoull(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--seed", (char*)nullptr)) {
      seed = std::stoull(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--skew", (char*)nullptr)) {
      skew = std::stod(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--probation-ratio", (char*)nullptr)) {
      probation_ratio = std::stod(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--probation-floor", (char*)nullptr)) {
      probation_floor = std::stoull(val);
    } else if (ceph_argparse_witharg(args, i, &val, "--bins", (char*)nullptr)) {
      bins = std::stoull(val);
    } else {
      ++i;
    }
  }
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);

  auto to_d = [](const std::string& s) { return std::stod(s); };
  auto to_u = [](const std::string& s) { return (uint64_t)std::stoull(s); };
  auto to_s = [](const std::string& s) { return s; };
  Zipf zipf(working_set, skew);

  std::printf("working set %llu onodes, Zipf skew %.2f, %llu warm-up + %llu "
              "measured accesses, seed %llu\n",
              (unsigned long long)working_set, skew,
              (unsigned long long)warmup, (unsigned long long)accesses,
              (unsigned long long)seed);
  std::printf("%-6s %9s %8s %9s %10s %10s\n",
              "type", "cache %", "scan %", "per bin", "hot hit %", "ns/access");
  for (double cpct : parse_list<double>(cache_pct, to_d)) {
    for (double spct : parse_list<double>(scan_pct, to_d)) {
      for (uint64_t pb : parse_list<uint64_t>(per_bin, to_u)) {
        for (auto& type : parse_list<std::string>(types, to_s)) {
          Params p{type, working_set,
                   std::max<uint64_t>(1, working_set * cpct / 100),
                   spct / 100, pb, warmup, accesses, skew, seed,
                   probation_ratio, probation_floor, (uint32_t)bins};
          Result r = run(p, zipf);
          std::printf("%-6s %9.1f %8.1f %9llu %10.2f %10.0f\n",
                      type.c_str(), cpct, spct, (unsigned long long)pb,
                      100 * r.hit_ratio(), r.ns_per_access);
          std::fflush(stdout);
        }
      }
    }
  }
  return 0;
}
