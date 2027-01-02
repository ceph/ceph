// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <sstream>
#include <string>
#include <string_view>

#include "ceph_release.h"
#include "common/ceph_releases.h"
#include "include/feature_set.h"

/*
 * The extended feature registry.
 *
 * Extended features have numbers without a limit.  They are exchanged in
 * msgr2 when both peers support CEPH_MSGR2_FEATURE_EXTENDED_FEATURES.  A
 * peer that cannot exchange them (msgr1, earlier releases, kernel
 * clients that have not learnt to) has none of them.
 *
 * Each row is X(number, NAME, "name", peers, release):
 *
 *  number   Allocated in order, from 0.  Never reused, renumbered or
 *           redefined: an incompatible change takes a new number
 *           (FOO_V2), and a feature that is no longer needed keeps its
 *           row.  The top bit of every 64-bit word (63, 127, ...) is
 *           kept for GREASE and never allocated.
 *  NAME     CEPH_FEATURE_EXT_<NAME> is the number, and
 *           HAVE_FEATURE_EXT(set, NAME) tests it.
 *  "name"   what commands, options and logs show.
 *  peers    which peers the contract concerns: CLIENT, MON, OSD, MDS
 *           and MGR, joined with |.  Requiring a release requires the
 *           rows for that kind of peer.  TEST_ONLY rows are never
 *           required.
 *  release  the first release that ships the feature, as a
 *           ceph_release_t name.  A build advertises the rows whose
 *           release is not later than its own.  A reserved row is
 *           UNRELEASED, so no build advertises it; the pull request that
 *           implements the feature sets the release that main is
 *           building.
 *
 * The comment after a row states its contract: what a peer that
 * advertises the feature promises to understand or do.  It links the
 * tracker issue or pull request.
 *
 * A number is reserved by a pull request to main that adds its row as
 * UNRELEASED.  That pull request must merge before any build that carries
 * the number is released.  A build with a backported feature moves it to
 * another release in include/ceph_release_local.h, never here.
 * src/script/check_features_ext.py checks in CI that rows are only added,
 * and that a release changes only from UNRELEASED.  See
 * doc/dev/feature-registry.rst.
 */
#define CEPH_FEATURES_EXT_LIST(X)                                         \
  X(0, DEV_TEST_A, "dev_test_a", TEST_ONLY, vampire) /* for tests only */ \
  X(1, DEV_TEST_B, "dev_test_b", TEST_ONLY, vampire) /* for tests only */

/*
 * X(NAME, NEEDS): a peer that advertises NAME also advertises NEEDS.  The
 * build fails if NAME ships in an earlier release than NEEDS, here or
 * after include/ceph_release_local.h moves it.
 */
#define CEPH_FEATURES_EXT_DEPS(X)                       \
  X(DEV_TEST_B, DEV_TEST_A) /* for tests only */

/*
 * X(word, "vendor") delegates numbers 64 * word to 64 * word + 62 to a
 * vendor, who allocates them in CEPH_FEATURES_EXT_VENDOR_LIST in its own
 * tree (see include/ceph_release_local.h).  CEPH_FEATURES_EXT_LIST never
 * uses them.  Other peers know nothing about such numbers, and never
 * require them.
 */
#define CEPH_FEATURES_EXT_VENDOR_BLOCKS(X)      \
  X(63, "dev_test") /* for tests only */

#ifndef CEPH_FEATURES_EXT_SKIP_LOCAL_HOOK
#include "include/ceph_release_local.h"
#endif
#ifndef CEPH_FEATURES_EXT_LOCAL_RELEASES
#define CEPH_FEATURES_EXT_LOCAL_RELEASES(X)
#endif
#ifndef CEPH_FEATURES_EXT_VENDOR_LIST
#define CEPH_FEATURES_EXT_VENDOR_LIST(X)
#endif

#define CEPH_FEATURE_EXT_DEFINE_(bit, name, str, peers, release) \
  CEPH_FEATURE_EXT_##name = bit,
enum : unsigned {
  CEPH_FEATURES_EXT_LIST(CEPH_FEATURE_EXT_DEFINE_)
  CEPH_FEATURES_EXT_VENDOR_LIST(CEPH_FEATURE_EXT_DEFINE_)
};
#undef CEPH_FEATURE_EXT_DEFINE_

/// The top bit of every 64-bit word is never allocated.  Peers may
/// advertise such bits at random, so that receivers which mishandle
/// unknown bits, or sets longer than they know, are caught by tests.
constexpr bool ceph_feature_ext_is_grease(unsigned bit) {
  return bit % ceph::feature_set_t::bits_per_block ==
    ceph::feature_set_t::bits_per_block - 1;
}

/// the GREASE bit of word @p word
constexpr unsigned ceph_feature_ext_grease_bit(unsigned word) {
  return word * ceph::feature_set_t::bits_per_block +
    ceph::feature_set_t::bits_per_block - 1;
}

namespace ceph::features_ext {

/// the kinds of peer a feature's contract concerns
enum peer_t : unsigned {
  TEST_ONLY = 0,
  CLIENT = 1u << 0,
  MON = 1u << 1,
  OSD = 1u << 2,
  MDS = 1u << 3,
  MGR = 1u << 4,
};

/// the release of a reserved row: later than any release
inline constexpr ceph_release_t UNRELEASED = ceph_release_t::max;

/// the release this build is
inline constexpr ceph_release_t build_release =
  static_cast<ceph_release_t>(CEPH_RELEASE);

namespace detail {

// Rows name releases and peers without prefixes.
using enum ceph_release_t;
using enum peer_t;

struct row_t {
  unsigned bit;
  std::string_view name;
  unsigned peers;
  ceph_release_t release;  // after any local move
  bool vendor;
};

constexpr bool later(ceph_release_t a, ceph_release_t b) {
  return static_cast<std::uint8_t>(a) > static_cast<std::uint8_t>(b);
}

constexpr ceph_release_t local_release(unsigned bit, ceph_release_t r) {
#define CEPH_FEATURE_EXT_LOCAL_(name, release) \
  if (bit == CEPH_FEATURE_EXT_##name) return release;
  CEPH_FEATURES_EXT_LOCAL_RELEASES(CEPH_FEATURE_EXT_LOCAL_)
#undef CEPH_FEATURE_EXT_LOCAL_
  return r;
}

#define CEPH_FEATURE_EXT_COUNT_(...) + 1
inline constexpr std::size_t num_rows =
  0 CEPH_FEATURES_EXT_LIST(CEPH_FEATURE_EXT_COUNT_)
  CEPH_FEATURES_EXT_VENDOR_LIST(CEPH_FEATURE_EXT_COUNT_);
inline constexpr std::size_t num_vendor_blocks =
  0 CEPH_FEATURES_EXT_VENDOR_BLOCKS(CEPH_FEATURE_EXT_COUNT_);
#undef CEPH_FEATURE_EXT_COUNT_

#define CEPH_FEATURE_EXT_ROW_(bit, name, str, peers, release) \
  row_t{bit, str, peers, local_release(bit, release), false},
#define CEPH_FEATURE_EXT_VENDOR_ROW_(bit, name, str, peers, release) \
  row_t{bit, str, peers, local_release(bit, release), true},
inline constexpr std::array<row_t, num_rows> rows = {
  CEPH_FEATURES_EXT_LIST(CEPH_FEATURE_EXT_ROW_)
  CEPH_FEATURES_EXT_VENDOR_LIST(CEPH_FEATURE_EXT_VENDOR_ROW_)
};
#undef CEPH_FEATURE_EXT_ROW_
#undef CEPH_FEATURE_EXT_VENDOR_ROW_

#define CEPH_FEATURE_EXT_BLOCK_(word, str) unsigned(word),
inline constexpr std::array<unsigned, num_vendor_blocks> vendor_blocks = {
  CEPH_FEATURES_EXT_VENDOR_BLOCKS(CEPH_FEATURE_EXT_BLOCK_)
};
#undef CEPH_FEATURE_EXT_BLOCK_

constexpr bool in_vendor_block(unsigned bit) {
  for (auto word : vendor_blocks) {
    if (bit / ceph::feature_set_t::bits_per_block == word) {
      return true;
    }
  }
  return false;
}

constexpr ceph_release_t release_of(unsigned bit) {
  for (const auto& row : rows) {
    if (row.bit == bit) {
      return row.release;
    }
  }
  return unknown;
}

constexpr bool ascending() {
  bool first = true;
  unsigned last = 0;
  for (const auto& row : rows) {
    if (row.vendor) {
      continue;
    }
    if (!first && row.bit <= last) {
      return false;
    }
    first = false;
    last = row.bit;
  }
  return true;
}

constexpr bool unique_numbers_and_names() {
  for (std::size_t i = 0; i < rows.size(); ++i) {
    for (std::size_t j = i + 1; j < rows.size(); ++j) {
      if (rows[i].bit == rows[j].bit || rows[i].name == rows[j].name) {
        return false;
      }
    }
  }
  return true;
}

constexpr bool valid_vendor_blocks() {
  for (std::size_t i = 0; i < vendor_blocks.size(); ++i) {
    if (vendor_blocks[i] >= ceph::feature_set_t::max_blocks) {
      return false;
    }
    for (std::size_t j = i + 1; j < vendor_blocks.size(); ++j) {
      if (vendor_blocks[i] == vendor_blocks[j]) {
        return false;
      }
    }
  }
  return true;
}

} // namespace detail
} // namespace ceph::features_ext

#define CEPH_FEATURE_EXT_CHECK_(bit, name, str, peers, release)           \
  static_assert(!ceph_feature_ext_is_grease(bit), #name " is a GREASE bit"); \
  static_assert((bit) < ceph::feature_set_t::max_bits,                    \
                #name " is beyond the numbers peers decode");             \
  static_assert(!ceph::features_ext::detail::in_vendor_block(bit),        \
                #name " is in a vendor block");
CEPH_FEATURES_EXT_LIST(CEPH_FEATURE_EXT_CHECK_)
#undef CEPH_FEATURE_EXT_CHECK_

#define CEPH_FEATURE_EXT_CHECK_(bit, name, str, peers, release)           \
  static_assert(!ceph_feature_ext_is_grease(bit), #name " is a GREASE bit"); \
  static_assert(ceph::features_ext::detail::in_vendor_block(bit),         \
                #name " is outside the vendor blocks");
CEPH_FEATURES_EXT_VENDOR_LIST(CEPH_FEATURE_EXT_CHECK_)
#undef CEPH_FEATURE_EXT_CHECK_

#define CEPH_FEATURE_EXT_CHECK_(name, needs)                            \
  static_assert(!ceph::features_ext::detail::later(                     \
                  ceph::features_ext::detail::release_of(               \
                    CEPH_FEATURE_EXT_##needs),                          \
                  ceph::features_ext::detail::release_of(               \
                    CEPH_FEATURE_EXT_##name)),                          \
                #name " ships before " #needs ", which it needs");
CEPH_FEATURES_EXT_DEPS(CEPH_FEATURE_EXT_CHECK_)
#undef CEPH_FEATURE_EXT_CHECK_

static_assert(ceph::features_ext::detail::ascending(),
              "CEPH_FEATURES_EXT_LIST numbers must ascend");
static_assert(ceph::features_ext::detail::unique_numbers_and_names(),
              "two extended features share a number or a name");
static_assert(ceph::features_ext::detail::valid_vendor_blocks(),
              "a vendor block is repeated or beyond the numbers peers decode");

/// The release that ships extended feature @p bit in this build:
/// UNRELEASED for a reservation, unknown for a number this build does
/// not know.
constexpr ceph_release_t ceph_feature_ext_release(unsigned bit) {
  return ceph::features_ext::detail::release_of(bit);
}

/// the extended features a build of release @p r advertises
inline ceph::feature_set_t ceph_features_ext_of_release(ceph_release_t r) {
  ceph::feature_set_t s;
  for (const auto& row : ceph::features_ext::detail::rows) {
    if (!ceph::features_ext::detail::later(row.release, r)) {
      s.insert(row.bit);
    }
  }
  return s;
}

/// What requiring release @p r of peers of kind @p peer requires: the
/// rows for that kind of peer that ship in @p r or earlier.
inline ceph::feature_set_t ceph_features_ext_required_by_release(
  ceph_release_t r, ceph::features_ext::peer_t peer)
{
  ceph::feature_set_t s;
  for (const auto& row : ceph::features_ext::detail::rows) {
    if ((row.peers & peer) &&
        !ceph::features_ext::detail::later(row.release, r)) {
      s.insert(row.bit);
    }
  }
  return s;
}

/// every extended feature this build supports
inline const ceph::feature_set_t& ceph_features_ext_supported() {
  static const ceph::feature_set_t all =
    ceph_features_ext_of_release(ceph::features_ext::build_release);
  return all;
}

/// the name of a known extended feature, or nullptr
inline const char* ceph_feature_ext_name(unsigned bit) {
#define CEPH_FEATURE_EXT_NAME_(b, name, str, peers, release) case b: return str;
  switch (bit) {
    CEPH_FEATURES_EXT_LIST(CEPH_FEATURE_EXT_NAME_)
    CEPH_FEATURES_EXT_VENDOR_LIST(CEPH_FEATURE_EXT_NAME_)
  }
#undef CEPH_FEATURE_EXT_NAME_
  return nullptr;
}

#define HAVE_FEATURE_EXT(set, name) ((set).test(CEPH_FEATURE_EXT_##name))

/// the number of a known extended feature, or -1
inline int ceph_feature_ext_from_name(std::string_view name) {
#define CEPH_FEATURE_EXT_FROM_NAME_(b, n, str, peers, release) \
  if (name == str) return b;
  CEPH_FEATURES_EXT_LIST(CEPH_FEATURE_EXT_FROM_NAME_)
  CEPH_FEATURES_EXT_VENDOR_LIST(CEPH_FEATURE_EXT_FROM_NAME_)
#undef CEPH_FEATURE_EXT_FROM_NAME_
  return -1;
}

/// Parse comma-separated extended feature numbers or names (from options
/// and commands); unknown, out-of-range and GREASE entries are skipped and
/// returned in @p bad.
inline ceph::feature_set_t ceph_parse_features_ext(std::string_view s,
                                                   std::string *bad = nullptr)
{
  ceph::feature_set_t r;
  while (!s.empty()) {
    auto comma = s.find(',');
    auto item = s.substr(0, comma);
    s = comma == std::string_view::npos ? std::string_view{} : s.substr(comma + 1);
    while (!item.empty() && item.front() == ' ') item.remove_prefix(1);
    while (!item.empty() && item.back() == ' ') item.remove_suffix(1);
    if (item.empty()) {
      continue;
    }
    if (int named = ceph_feature_ext_from_name(item); named >= 0) {
      r.insert(named);
      continue;
    }
    unsigned bit = 0;
    auto [p, ec] = std::from_chars(item.data(), item.data() + item.size(), bit);
    if (ec != std::errc() || p != item.data() + item.size() ||
        bit >= ceph::feature_set_t::max_bits || ceph_feature_ext_is_grease(bit)) {
      if (bad) {
        *bad += (bad->empty() ? "" : ",") + std::string(item);
      }
      continue;
    }
    r.insert(bit);
  }
  return r;
}

/// "features 0x10 and extended features {3}", naming what a peer lacks
inline std::string ceph_describe_missing_features(
  uint64_t missing, const ceph::feature_set_t& missing_ext)
{
  std::ostringstream ss;
  if (missing) {
    ss << "features 0x" << std::hex << missing << std::dec;
  }
  if (!missing_ext.empty()) {
    ss << (missing ? " and " : "") << "extended features " << missing_ext;
  }
  return ss.str();
}
