// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * perf-crimson-config
 *
 * Times reading configuration options through crimson's ConfigProxy: by
 * name (get_val<T>("name")), and by a hashed key (get_val<T>("name"_ckey)).
 *
 * The options are the ones read on the OSD's I/O path. Apart from a row per
 * option, a few composite rows replay a call site as it is written, and the
 * last rows time the first read of an option after a configuration change,
 * which is when the hashed flavour has to refill its cache.
 *
 * Some of the options are "legacy" ones, i.e. they also have a member in
 * ConfigValues (conf->name), which is read with no lookup at all. For these,
 * the last column has the time of reading that member. For a composite row,
 * it has the time of reading the members where there are ones, and by a
 * hashed key otherwise, which is how the call sites are written.
 *
 * The by-name half also builds on a tree that has no hashed keys, to tell
 * whether the by-name path was affected by their introduction.
 *
 *   perf-crimson-config --smp 1 [--iterations N] [--repeats R]
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <boost/program_options.hpp>
#include <fmt/format.h>
#include <seastar/core/app-template.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/thread.hh>

#include "common/config.h"
#include "crimson/common/config_proxy.h"

#if __has_include("crimson/common/config_key.h")
#include "crimson/common/config_key.h"
#endif

using namespace std::literals;
#ifdef HAVE_CONF_CKEY
using namespace crimson::common::literals;
#endif

using Config = crimson::common::ConfigProxy;

namespace {

using clock_type = std::chrono::steady_clock;

// make the compiler assume that all memory was modified, so that a lookup
// can't be hoisted out of the loop that times it
inline void clobber_memory()
{
  asm volatile("" : : : "memory");
}

inline uint64_t fold(uint64_t v) { return v; }
inline uint64_t fold(bool v) { return v ? 1 : 0; }
inline uint64_t fold(double v) { return static_cast<uint64_t>(v * 1000); }
inline uint64_t fold(const Option::size_t& v) { return v.value; }

uint64_t checksum = 0;

/// ns per call of f(), which performs 'lookups_per_call' lookups: the
/// median of 'repeats' runs of 'iterations' calls each
template <typename F>
double time_lookups(F&& f, uint64_t iterations, unsigned repeats)
{
  std::vector<double> results;
  for (unsigned r = 0; r < repeats; ++r) {
    uint64_t sum = 0;
    const auto start = clock_type::now();
    for (uint64_t i = 0; i < iterations; ++i) {
      sum += f();
      clobber_memory();
    }
    const std::chrono::duration<double, std::nano> elapsed =
      clock_type::now() - start;
    checksum += sum;
    results.push_back(elapsed.count() / iterations);
    // let the reactor breathe between the runs
    seastar::thread::yield();
  }
  std::sort(results.begin(), results.end());
  return results[results.size() / 2];
}

void print_separator()
{
  fmt::print("{:-<103}\n", "");
}

void print_header()
{
  fmt::print("{:<46} {:>8} {:>12} {:>12} {:>8} {:>12}\n",
             "what", "lookups", "by-name(ns)", "hashed(ns)", "ratio",
             "legacy(ns)");
  print_separator();
}

// the times are for the whole row, i.e. for all of its lookups. The ratio
// is that of the by-name time to the hashed one.
void print_row(std::string_view what,
               unsigned lookups,
               double by_name,
               std::optional<double> hashed,
               std::optional<double> legacy)
{
  const auto ns = [](std::optional<double> t) {
    return t ? fmt::format("{:.1f}", *t) : "-"s;
  };
  fmt::print("{:<46} {:>8} {:>12.1f} {:>12} {:>8} {:>12}\n",
             what, lookups, by_name, ns(hashed),
             hashed ? fmt::format("{:.1f}x", by_name / *hashed) : "-"s,
             ns(legacy));
}

// The readers. An option is named by an identifier, not by a string, as
// that is how the legacy flavour names it.

#define BY_NAME_READ(conf, type, name) \
  fold((conf).get_val<type>(#name))

#define TIME(body) \
  time_lookups([&conf] { return body; }, iterations, repeats)

#ifdef HAVE_CONF_CKEY
#define CKEY(str) str ## _ckey
#define HASHED_READ(conf, type, name) \
  fold((conf).get_val<type>(CKEY(#name)))
#define TIME_HASHED(body) std::optional<double>{TIME(body)}
// what a call site would use for an option that has no member
#define NON_LEGACY_READ HASHED_READ
#else
#define TIME_HASHED(body) std::optional<double>{}
#define NON_LEGACY_READ BY_NAME_READ
#endif

// the option's member in ConfigValues. Only a legacy option has one.
#define LEGACY_READ(conf, type, name) \
  fold((conf)->name)

// a row for a single option
#define OPTION_ROW(type, name)                                          \
  do {                                                                  \
    const double by_name = TIME(BY_NAME_READ(conf, type, name));        \
    const auto hashed = TIME_HASHED(HASHED_READ(conf, type, name));     \
    print_row(#name, 1, by_name, hashed, std::nullopt);                 \
  } while (0)

// ...and for a legacy one
#define LEGACY_OPTION_ROW(type, name)                                   \
  do {                                                                  \
    const double by_name = TIME(BY_NAME_READ(conf, type, name));        \
    const auto hashed = TIME_HASHED(HASHED_READ(conf, type, name));     \
    const double legacy = TIME(LEGACY_READ(conf, type, name));          \
    print_row(#name, 1, by_name, hashed, legacy);                       \
  } while (0)

// The call sites. READ reads an option that has no member in ConfigValues,
// LREAD reads a legacy one.

// PG::get_target_pg_log_entries()
#define PG_LOG_READS(READ, LREAD, conf)                                 \
  (LREAD(conf, uint64_t, osd_target_pg_log_entries_per_osd) +           \
   LREAD(conf, uint64_t, osd_min_pg_log_entries) +                      \
   LREAD(conf, uint64_t, osd_max_pg_log_entries))

// SeaStore's read path
#define READ_PATH_READS(READ, LREAD, conf)                              \
  (READ(conf, bool, seastore_debug_inject_read_err) +                   \
   READ(conf, bool, seastore_debug_inject_read_err) +                   \
   READ(conf, bool, seastore_debug_inject_read_err))

// what one small write reads, once each
#define WRITE_PATH_READS(READ, LREAD, conf)                             \
  (PG_LOG_READS(READ, LREAD, conf) +                                    \
   READ(conf, Option::size_t, seastore_data_delta_based_overwrite) +    \
   LREAD(conf, double, osd_failsafe_full_ratio) +                       \
   READ(conf, uint64_t, seastore_default_max_object_size) +             \
   READ(conf, bool, osd_skip_data_digest))

// all of the options above, once each
#define ALL_READS(READ, LREAD, conf)                                    \
  (WRITE_PATH_READS(READ, LREAD, conf) +                                \
   READ(conf, uint64_t, crimson_osd_max_send_buffers) +                 \
   READ(conf, bool, seastore_debug_inject_read_err))
constexpr unsigned ALL_READS_COUNT = 9;

// a row for a call site that reads no legacy option
#define COMPOSITE_ROW(what, lookups, READS)                             \
  do {                                                                  \
    const double by_name =                                              \
      TIME(READS(BY_NAME_READ, BY_NAME_READ, conf));                    \
    const auto hashed =                                                 \
      TIME_HASHED(READS(HASHED_READ, HASHED_READ, conf));               \
    print_row(what, lookups, by_name, hashed, std::nullopt);            \
  } while (0)

// ...and for one that does
#define LEGACY_COMPOSITE_ROW(what, lookups, READS)                      \
  do {                                                                  \
    const double by_name =                                              \
      TIME(READS(BY_NAME_READ, BY_NAME_READ, conf));                    \
    const auto hashed =                                                 \
      TIME_HASHED(READS(HASHED_READ, HASHED_READ, conf));               \
    const double legacy =                                               \
      TIME(READS(NON_LEGACY_READ, LEGACY_READ, conf));                  \
    print_row(what, lookups, by_name, hashed, legacy);                  \
  } while (0)

/// ns per lookup for the first read of each of the options after a
/// configuration change. Only the reads are timed, not the change.
template <typename F>
double time_after_change(Config& conf, F&& read_all, unsigned changes)
{
  std::chrono::duration<double, std::nano> elapsed{0};
  uint64_t sum = 0;
  for (unsigned i = 0; i < changes; ++i) {
    conf.set_val("osd_max_pgls", std::to_string(1000 + (i & 1))).get();
    const auto start = clock_type::now();
    sum += read_all();
    clobber_memory();
    elapsed += clock_type::now() - start;
  }
  checksum += sum;
  return elapsed.count() / changes / ALL_READS_COUNT;
}

void run(uint64_t iterations, unsigned repeats, unsigned changes)
{
  auto& conf = crimson::common::local_conf();

  fmt::print("{} iterations per run, the median of {} runs. "
             "Times are per row, for the number of lookups shown.\n\n",
             iterations, repeats);
  print_header();

  LEGACY_OPTION_ROW(uint64_t, osd_target_pg_log_entries_per_osd);
  LEGACY_OPTION_ROW(uint64_t, osd_min_pg_log_entries);
  LEGACY_OPTION_ROW(uint64_t, osd_max_pg_log_entries);
  OPTION_ROW(Option::size_t, seastore_data_delta_based_overwrite);
  LEGACY_OPTION_ROW(double, osd_failsafe_full_ratio);
  OPTION_ROW(uint64_t, crimson_osd_max_send_buffers);
  OPTION_ROW(uint64_t, seastore_default_max_object_size);
  OPTION_ROW(bool, osd_skip_data_digest);
  OPTION_ROW(bool, seastore_debug_inject_read_err);

  // for scale: the cost of the timing loop itself
  {
    uint64_t dummy = 1;
    const double empty = time_lookups(
      [&dummy] { return dummy; }, iterations, repeats);
    print_row("(the timing loop alone)", 0, empty, std::nullopt, std::nullopt);
  }

  print_separator();
  LEGACY_COMPOSITE_ROW("PG::get_target_pg_log_entries()", 3, PG_LOG_READS);
  COMPOSITE_ROW("read path: inject_read_err x3", 3, READ_PATH_READS);
  LEGACY_COMPOSITE_ROW("one 4k write", 7, WRITE_PATH_READS);

  print_separator();
  {
    const double by_name = time_after_change(
      conf,
      [&conf] { return ALL_READS(BY_NAME_READ, BY_NAME_READ, conf); },
      changes);
#ifdef HAVE_CONF_CKEY
    const std::optional<double> hashed = time_after_change(
      conf,
      [&conf] { return ALL_READS(HASHED_READ, HASHED_READ, conf); },
      changes);
#else
    const std::optional<double> hashed;
#endif
    const double legacy = time_after_change(
      conf,
      [&conf] { return ALL_READS(NON_LEGACY_READ, LEGACY_READ, conf); },
      changes);
    print_row(fmt::format("first read after set_val() ({} changes)", changes),
              1, by_name, hashed, legacy);
  }
  fmt::print("\n(checksum: {})\n", checksum);
}

} // anonymous namespace

int main(int argc, char** argv)
{
  namespace bpo = boost::program_options;
  seastar::app_template app;
  app.add_options()
    ("iterations", bpo::value<uint64_t>()->default_value(10'000'000),
     "lookups (or call site replays) per timed run")
    ("repeats", bpo::value<unsigned>()->default_value(5),
     "timed runs per row; the median is reported")
    ("changes", bpo::value<unsigned>()->default_value(20'000),
     "configuration changes for the 'first read after set_val()' row");
  return app.run(argc, argv, [&app] {
    const auto& opts = app.configuration();
    const auto iterations = opts["iterations"].as<uint64_t>();
    const auto repeats = std::max(1u, opts["repeats"].as<unsigned>());
    const auto changes = std::max(1u, opts["changes"].as<unsigned>());
    return crimson::common::sharded_conf().start(
      EntityName{}, "ceph"sv
    ).then([] {
      return crimson::common::sharded_conf().invoke_on(0, &Config::start);
    }).then([=] {
      return seastar::async([=] {
        run(iterations, repeats, changes);
      });
    }).finally([] {
      return crimson::common::sharded_conf().stop();
    });
  });
}
