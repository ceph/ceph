// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "erasure-code/isa/ErasureCodeIsa.h"
#include "gtest/gtest.h"

/*
 * Has several threads use the table caches of the ISA plugin at the same time.
 * The threads are those of the classic OSD (TestErasureCodeIsa.cc) or the
 * reactors of crimson (test_isa_table_cache.cc), which each link their own
 * build of the plugin.
 */
struct IsaTableCacheTester {
  static constexpr int ROUNDS = 200;
  static constexpr int SIGNATURES_PER_ROUND = 64;

  // a new cache for each round, as a table is only added to it once
  std::array<ErasureCodeIsaTableCache, ROUNDS> encoding;
  // one for all rounds, so that it gets full and has to drop old tables
  ErasureCodeIsaTableCache decoding;

  /// to be called by each thread. sync(round) returns when all threads have
  /// called it.
  template <typename Sync>
  void run(Sync&& sync)
  {
    for (int round = 0; round < ROUNDS; ++round) {
      sync(round);
      use_encoding_tables(encoding[round]);
      // half of the signatures are those of the round before
      use_decoding_tables(decoding, round * SIGNATURES_PER_ROUND / 2);
    }
  }

private:
  static std::unique_ptr<ErasureCodeIsaDefault> make_codec(
    ErasureCodeIsaTableCache& cache, int matrix, int k, int m)
  {
    const std::string technique =
      matrix == ErasureCodeIsaDefault::kCauchy ? "cauchy" : "reed_sol_van";
    auto codec =
      std::make_unique<ErasureCodeIsaDefault>(cache, technique, matrix);
    ceph::ErasureCodeProfile profile;
    profile["k"] = std::to_string(k);
    profile["m"] = std::to_string(m);
    profile["technique"] = technique;
    EXPECT_EQ(0, codec->init(profile, &std::cerr));
    return codec;
  }

  // As when an OSD loads its PGs: all need the same few tables, and the first
  // one adds them.
  static void use_encoding_tables(ErasureCodeIsaTableCache& cache)
  {
    for (int matrix : {ErasureCodeIsaDefault::kVandermonde,
                       ErasureCodeIsaDefault::kCauchy}) {
      for (int k = 2; k <= 8; ++k) {
        for (int m = 1; m <= 3; ++m) {
          ErasureCodeIsaTableCache own_cache;
          auto expected = make_codec(own_cache, matrix, k, m);
          auto codec = make_codec(cache, matrix, k, m);
          ASSERT_EQ(0, memcmp(expected->encode_coeff, codec->encode_coeff,
                              k * (k + m)));
          ASSERT_EQ(0, memcmp(expected->encode_tbls, codec->encode_tbls,
                              k * m * 32));
        }
      }
    }
  }

  // As when an OSD reads from or recovers degraded PGs. The content of a table
  // is made up here, and tells which signature it belongs to.
  static void use_decoding_tables(ErasureCodeIsaTableCache& cache, int first)
  {
    const int matrix = ErasureCodeIsaDefault::kCauchy;
    for (int i = first; i < first + SIGNATURES_PER_ROUND; ++i) {
      // pools with different profiles have tables of different sizes
      const int k = 2 + i % 4;
      const int m = 1 + i % 2;
      std::string signature = "test" + std::to_string(i);
      std::vector<unsigned char> expected(k * (m + k) * 32, i % 251);
      std::vector<unsigned char> table(expected.size());
      unsigned char* p = table.data();
      if (cache.getDecodingTableFromCache(signature, p, matrix, k, m)) {
        ASSERT_EQ(expected, table) << signature;
      } else {
        p = expected.data();
        cache.putDecodingTableToCache(signature, p, matrix, k, m);
      }
    }
  }
};
