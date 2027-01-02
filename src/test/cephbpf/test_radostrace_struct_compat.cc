/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Dongdong Tao <dongdong.tao@canonical.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/**
 * @file test_radostrace_struct_compat.cc
 *
 * This test verifies that data structures used by radostrace BPF tracing
 * still have the expected field names and hierarchy. The radostrace tool
 * depends on specific struct layouts and field names that it discovers
 * via DWARF debug info at runtime.
 *
 * If any of these tests fail, it means someone has renamed or restructured
 * a field that radostrace depends on. The radostrace.cc file's rados_probes
 * definition must be updated to match the new field names.
 *
 */

#include "gtest/gtest.h"

// Ceph headers that define the structures radostrace depends on
#include "osdc/Objecter.h"
#include "mon/MonClient.h"
#include "osd/osd_types.h"
#include "include/object.h"
#include "include/rados.h"
#include "include/buffer.h"
#include "include/buffer_raw.h"

#include <cstdint>
#include <cstring>
#include <type_traits>
#include <vector>
#include <string>
#include <string_view>

using namespace std;

namespace {

// ISO C++ [temp.explicit] exempts explicit instantiations from access
// checking, allowing compile-time verification of private members that
// DWARF probes depend on without modifying production headers.
template <typename Tag, typename Expected, auto MemberPtr>
struct PrivateMemberTypeCheck {
  static_assert(std::is_same_v<decltype(MemberPtr), Expected>,
                "Private member type changed - update radostrace.cc");
};

struct MonClientGlobalIdTag {};
template struct PrivateMemberTypeCheck<
    MonClientGlobalIdTag, uint64_t MonClient::*, &MonClient::global_id>;

struct BufferRawLayoutProbe : ceph::buffer::raw {
  BufferRawLayoutProbe() : ceph::buffer::raw(0) {}

  static void check() {
    static_assert(std::is_same_v<decltype(BufferRawLayoutProbe::data), char*>,
                  "ceph::buffer::raw::data type changed - update radostrace.cc");
    BufferRawLayoutProbe probe;
    const auto base = reinterpret_cast<uintptr_t>(&probe);
    const auto bptr_off = reinterpret_cast<uintptr_t>(&probe.bptr_storage) - base;
    const auto data_off = reinterpret_cast<uintptr_t>(&probe.data) - base;
    EXPECT_EQ(bptr_off, sizeof(void*));
    EXPECT_EQ(data_off, sizeof(void*) + sizeof(ceph::buffer::ptr_node));
  }
};

struct PtrNodeLayoutProbe : ceph::buffer::ptr {
  static void check() {
    constexpr auto raw_member = &PtrNodeLayoutProbe::_raw;
    constexpr auto off_member = &PtrNodeLayoutProbe::_off;
    static_assert(
        std::is_same_v<decltype(&PtrNodeLayoutProbe::_raw),
                       ceph::buffer::raw* ceph::buffer::ptr::*>,
        "ceph::buffer::ptr::_raw type changed - update radostrace.cc");
    static_assert(
        std::is_same_v<decltype(&PtrNodeLayoutProbe::_off),
                       unsigned ceph::buffer::ptr::*>,
        "ceph::buffer::ptr::_off type changed - update radostrace.cc");
    static_assert(sizeof(PtrNodeLayoutProbe::_off) == sizeof(uint32_t),
                  "ceph::buffer::ptr::_off size changed - update radostrace.bpf.c");
    auto node = ceph::buffer::ptr_node::create(ceph::buffer::create(1));
    const ceph::buffer::ptr* ptr_subobj = node.get();
    const auto base = reinterpret_cast<uintptr_t>(node.get());
    const auto raw_off =
        reinterpret_cast<uintptr_t>(&(ptr_subobj->*raw_member)) - base;
    const auto off_off =
        reinterpret_cast<uintptr_t>(&(ptr_subobj->*off_member)) - base;
    EXPECT_EQ(raw_off, sizeof(ceph::buffer::ptr_hook));
    EXPECT_EQ(off_off, sizeof(ceph::buffer::ptr_hook) + sizeof(void*));
  }
};

} // namespace

/**
 * Test that Objecter::Op has the expected fields.
 *
 * radostrace.cc rados_probes uses:
 *   {"op", "tid"}
 *   {"op", "target", ...}
 *   {"op", "ops", ...}
 */
TEST(RadostraceStructCompat, ObjecterOpFields)
{
  // Verify Op::tid exists and is the expected type
  static_assert(std::is_same_v<decltype(Objecter::Op::tid), ceph_tid_t>,
                "Objecter::Op::tid type changed - update radostrace.cc");

  // Verify Op::target exists and is op_target_t
  static_assert(std::is_same_v<decltype(Objecter::Op::target), Objecter::op_target_t>,
                "Objecter::Op::target type changed - update radostrace.cc");

  // Verify Op::ops is boost::container::small_vector<OSDOp, ...>
  static_assert(
      std::is_same_v<decltype(Objecter::Op::ops),
                     boost::container::small_vector<OSDOp, osdc_opvec_len>>,
      "Objecter::Op::ops type changed - update radostrace.cc");
}

/**
 * Test that Objecter::op_target_t has the expected fields.
 *
 * radostrace.cc rados_probes uses:
 *   {"op", "target", "osd"}
 *   {"op", "target", "base_oid", ...}
 *   {"op", "target", "flags"}
 *   {"op", "target", "actual_pgid", ...}
 *   {"op", "target", "acting", ...}
 */
TEST(RadostraceStructCompat, OpTargetFields)
{
  // Verify op_target_t::osd exists and is int
  static_assert(std::is_same_v<decltype(Objecter::op_target_t::osd), int>,
                "op_target_t::osd type changed - update radostrace.cc");

  // Verify op_target_t::base_oid exists and is object_t
  static_assert(std::is_same_v<decltype(Objecter::op_target_t::base_oid), object_t>,
                "op_target_t::base_oid type changed - update radostrace.cc");

  // Verify op_target_t::flags exists and is int
  static_assert(std::is_same_v<decltype(Objecter::op_target_t::flags), int>,
                "op_target_t::flags type changed - update radostrace.cc");

  // Verify op_target_t::actual_pgid exists and is spg_t
  static_assert(std::is_same_v<decltype(Objecter::op_target_t::actual_pgid), spg_t>,
                "op_target_t::actual_pgid type changed - update radostrace.cc");

  // Verify op_target_t::acting exists and is std::vector<int>
  static_assert(std::is_same_v<decltype(Objecter::op_target_t::acting), std::vector<int>>,
                "op_target_t::acting type changed - update radostrace.cc");
}

/**
 * Test that object_t has the expected fields.
 *
 * radostrace.cc rados_probes uses:
 *   {"op", "target", "base_oid", "name", ...}
 */
TEST(RadostraceStructCompat, ObjectTFields)
{
  // Verify object_t::name exists and is std::string
  static_assert(std::is_same_v<decltype(object_t::name), std::string>,
                "object_t::name type changed - update radostrace.cc");
}

/**
 * Test that spg_t and pg_t have the expected fields.
 *
 * radostrace.cc rados_probes uses:
 *   {"op", "target", "actual_pgid", "pgid", "m_pool"}
 *   {"op", "target", "actual_pgid", "pgid", "m_seed"}
 */
TEST(RadostraceStructCompat, PgFields)
{
  // Verify spg_t::pgid exists and is pg_t
  static_assert(std::is_same_v<decltype(spg_t::pgid), pg_t>,
                "spg_t::pgid type changed - update radostrace.cc");

  // Verify pg_t::m_pool exists and is uint64_t
  static_assert(std::is_same_v<decltype(pg_t::m_pool), uint64_t>,
                "pg_t::m_pool type changed - update radostrace.cc");

  // Verify pg_t::m_seed exists and is uint32_t
  static_assert(std::is_same_v<decltype(pg_t::m_seed), uint32_t>,
                "pg_t::m_seed type changed - update radostrace.cc");
}

/**
 * Test that ceph_osd_op has the expected fields.
 *
 * radostrace.cc set_ceph_offsets() uses:
 *   offsetof(struct ceph_osd_op, extent.offset)
 *   offsetof(struct ceph_osd_op, extent.length)
 *   offsetof(struct ceph_osd_op, cls.class_len)
 *   offsetof(struct ceph_osd_op, cls.method_len)
 */
TEST(RadostraceStructCompat, CephOsdOpFields)
{
  // radostrace.bpf.c reads val->ops[i] directly at m_start (offset 0)
  static_assert(offsetof(struct ceph_osd_op, op) == 0,
                "ceph_osd_op::op must remain at offset 0 - update radostrace.bpf.c");
  static_assert(sizeof(ceph_osd_op::op) == sizeof(uint16_t),
                "ceph_osd_op::op size changed - update radostrace.bpf.c");
  static_assert(sizeof(ceph_osd_op::extent.offset) == sizeof(uint64_t),
                "ceph_osd_op::extent.offset size changed - update radostrace.bpf.c");
  static_assert(sizeof(ceph_osd_op::extent.length) == sizeof(uint64_t),
                "ceph_osd_op::extent.length size changed - update radostrace.bpf.c");
  static_assert(sizeof(ceph_osd_op::cls.class_len) == sizeof(uint8_t),
                "ceph_osd_op::cls.class_len size changed - update radostrace.bpf.c");
  static_assert(sizeof(ceph_osd_op::cls.method_len) == sizeof(uint8_t),
                "ceph_osd_op::cls.method_len size changed - update radostrace.bpf.c");

  // These offsetof calls will fail to compile if the fields don't exist
  [[maybe_unused]] size_t extent_offset = offsetof(struct ceph_osd_op, extent.offset);
  [[maybe_unused]] size_t extent_length = offsetof(struct ceph_osd_op, extent.length);
  [[maybe_unused]] size_t cls_class_len = offsetof(struct ceph_osd_op, cls.class_len);
  [[maybe_unused]] size_t cls_method_len = offsetof(struct ceph_osd_op, cls.method_len);

  // Note: ceph_osd_op size is already verified by static_assert in rados.h
}

/**
 * Test that Objecter::monc and MonClient::global_id have the expected types.
 *
 * radostrace.cc rados_probes uses:
 *   {"this", "monc", "global_id"}
 */
TEST(RadostraceStructCompat, ObjecterMonClientFields)
{
  static_assert(std::is_same_v<decltype(Objecter::monc), MonClient*>,
                "Objecter::monc type changed - update radostrace.cc");
  // MonClient::global_id existence and uint64_t type are verified at compile
  // time via PrivateMemberTypeCheck above.
}

/**
 * Test OSDOp::indata and the buffer::list / buffer::ptr_node / buffer::raw
 * layout assumptions hard-coded in radostrace.cc set_ceph_offsets().
 */
TEST(RadostraceStructCompat, OsdOpAndBufferLayout)
{
  static_assert(std::is_same_v<decltype(OSDOp::op), ceph_osd_op>,
                "OSDOp::op type changed - update radostrace.bpf.c");
  static_assert(offsetof(OSDOp, op) == 0,
                "OSDOp::op must remain at offset 0 - update radostrace.bpf.c");
  static_assert(std::is_same_v<decltype(OSDOp::indata), ceph::buffer::list>,
                "OSDOp::indata type changed - update radostrace.cc");

  BufferRawLayoutProbe::check();
  PtrNodeLayoutProbe::check();

  // Mirror set_ceph_offsets() and radostrace.bpf.c's CEPH_OSD_OP_CALL walk:
  //   OSDOp -> indata._buffers._root.next -> (_raw->data + _off)
  const size_t head_off = offsetof(OSDOp, indata);
  constexpr size_t raw_off = sizeof(ceph::buffer::ptr_hook);
  constexpr size_t off_off = sizeof(ceph::buffer::ptr_hook) + sizeof(void*);
  constexpr size_t data_off = sizeof(void*) + sizeof(ceph::buffer::ptr_node);

  auto read_first_payload = [&](const OSDOp& op, size_t len) -> std::string_view {
    const auto* base = reinterpret_cast<const char*>(&op);
    const auto* head_addr = base + head_off;
    const auto* node = *reinterpret_cast<const char* const*>(head_addr);
    if (node == nullptr || node == head_addr) {
      return {};
    }
    const auto* raw = *reinterpret_cast<const char* const*>(node + raw_off);
    if (raw == nullptr) {
      return {};
    }
    uint32_t ptr_off = 0;
    std::memcpy(&ptr_off, node + off_off, sizeof(ptr_off));
    const char* data = *reinterpret_cast<const char* const*>(raw + data_off);
    if (data == nullptr) {
      return {};
    }
    return std::string_view(data + ptr_off, len);
  };

  // Empty buffer::list points _buffers._root.next back to &_buffers._root
  OSDOp empty_op;
  EXPECT_TRUE(read_first_payload(empty_op, 1).empty());

  // Direct append path
  constexpr std::string_view payload = "cls_test_payload";
  OSDOp osd_op;
  osd_op.indata.append(payload.data(), payload.size());
  EXPECT_EQ(read_first_payload(osd_op, payload.size()), payload);

  // Copy-constructed OSDOp (resets _carriage to always_empty_bptr)
  OSDOp copied_op(osd_op);
  EXPECT_EQ(read_first_payload(copied_op, payload.size()), payload);

  // Sliced buffer::ptr with non-zero ptr::_off
  constexpr std::string_view prefixed = "PREFIXcls_test_payload";
  ceph::buffer::ptr full_ptr = ceph::buffer::copy(prefixed.data(), prefixed.size());
  ceph::buffer::ptr sliced_ptr(full_ptr, 6, payload.size());
  OSDOp sliced_op;
  sliced_op.indata.push_back(sliced_ptr);
  EXPECT_EQ(read_first_payload(sliced_op, payload.size()), payload);
}
