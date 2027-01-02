// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@ibm.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "bit_reverse.hpp"
#include "ref_tag.hpp"

#include <arpa/inet.h>
#include <bitset>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <endian.h>
#include <iostream>
#include <set>
#include <string>

namespace {

using kvrgw::bit_reverse64;
using kvrgw::kRefTagSize;

void test_bit_reverse64()
{
  assert(bit_reverse64(0) == 0);
  assert(bit_reverse64(1) == 0x8000000000000000ULL);
  assert(bit_reverse64(0x8000000000000000ULL) == 1);
  assert(bit_reverse64(0x00000000000000FFULL) == 0xFF00000000000000ULL);
  assert(bit_reverse64(0x0123456789ABCDEFULL) == 0xF7B3D591E6A2C480ULL);
  for (uint64_t v : {0ULL, 1ULL, 2ULL, 12345ULL, 0xFFFFFFFFFFFFFFFFULL, 0xDEADBEEFCAFEF00DULL}) {
    assert(bit_reverse64(bit_reverse64(v)) == v);
  }
  std::cout << "test_bit_reverse64 OK\n";
}

// RefTagGenerator is a process singleton, so every generator check runs
// against this one instance.
void test_generator()
{
  constexpr uint32_t kRgwId = 0x01020304;
  constexpr uint64_t kCount = 4096;
  kvrgw::RefTagGenerator gen(kRgwId);

  std::set<std::string> seen;
  std::set<uint8_t> first_seq_bytes_256;
  uint8_t prev_first = 0;
  uint64_t adjacent_same_first_byte = 0;

  for (uint64_t seq = 0; seq < kCount; ++seq) {
    const kvrgw::RefTag tag = gen.next();
    const std::string_view v = tag.view();
    assert(v.size() == kRefTagSize);

    // rgw_id prefix: 4B big-endian, unchanged.
    uint32_t rgw_net{};
    std::memcpy(&rgw_net, v.data(), sizeof(rgw_net));
    assert(ntohl(rgw_net) == kRgwId);

    // Sequence part: big-endian bit-reversed counter.
    uint64_t seq_net{};
    std::memcpy(&seq_net, v.data() + sizeof(rgw_net), sizeof(seq_net));
    assert(be64toh(seq_net) == bit_reverse64(seq));

    // Unique.
    assert(seen.insert(std::string(v)).second);

    const uint8_t first = static_cast<uint8_t>(v[sizeof(rgw_net)]);
    if (seq < 256) {
      first_seq_bytes_256.insert(first);
    }
    if (seq > 0 && first == prev_first) {
      ++adjacent_same_first_byte;
    }
    prev_first = first;
  }

  // The first 256 tags land on 256 distinct leading sequence bytes, i.e. they
  // spread over the whole key range instead of appending at its tail.
  assert(first_seq_bytes_256.size() == 256);
  // Consecutive tags never share the leading sequence byte.
  assert(adjacent_same_first_byte == 0);

  std::cout << "test_generator OK\n";
}

} // namespace

int main()
{
  test_bit_reverse64();
  test_generator();
  std::cout << "ref_tag_test OK\n";
  return 0;
}
