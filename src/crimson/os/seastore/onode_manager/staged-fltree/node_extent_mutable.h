// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstring>
#include <vector>

#include "fwd.h"

#pragma once

namespace crimson::os::seastore::onode {

class SeastoreNodeExtent;

/**
 * extent_undo_log_t
 *
 * Byte-range undo log recorded by NodeExtentMutable when mutating a
 * borrowed-buffer SeastoreNodeExtent in place. Replaying recorded ranges
 * in reverse restores the buffer bit-for-bit to its pre-transaction contents.
 */
struct extent_undo_log_t {
  struct entry_t {
    uint32_t offset;
    uint32_t length;
    uint32_t data_pos;
  };
  bool active = false;
  bool full_snapshot = false;
  std::vector<entry_t> entries;
  std::vector<char> data;

  void record(uint32_t offset, const void* cur_bytes, uint32_t len,
              const char* base, uint32_t extent_len) {
    if (!active || full_snapshot || len == 0) {
      return;
    }
    assert(offset + len <= extent_len);
    for (const auto& e : entries) {
      if (e.offset <= offset && e.offset + e.length >= offset + len) {
        return;
      }
    }
    if (entries.empty() && len == extent_len) {
      entries.push_back(entry_t{0, extent_len, 0});
      data.assign(base, base + extent_len);
      full_snapshot = true;
      return;
    }
    uint32_t pos = static_cast<uint32_t>(data.size());
    entries.push_back(entry_t{offset, len, pos});
    const char* p = static_cast<const char*>(cur_bytes);
    data.insert(data.end(), p, p + len);
  }

  void replay_reverse(char* buf) const {
    for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
      std::memcpy(buf + it->offset, data.data() + it->data_pos, it->length);
    }
  }

  void clear() {
    entries.clear();
    data.clear();
    full_snapshot = false;
    active = false;
  }
};

/**
 * NodeExtentMutable
 *
 * A thin wrapper of NodeExtent to make sure that only the newly allocated
 * or the duplicated NodeExtent is mutable, and the memory modifications are
 * safe within the extent range.
 */
class NodeExtentMutable {
 public:
  void copy_in_absolute(void* dst, const void* src, extent_len_t len) {
    assert(is_safe(dst, len));
    record_undo(dst, len);
    std::memcpy(dst, src, len);
  }
  template <typename T>
  void copy_in_absolute(void* dst, const T& src) {
    copy_in_absolute(dst, &src, sizeof(T));
  }

  const void* copy_in_relative(
      extent_len_t dst_offset, const void* src, extent_len_t len) {
    auto dst = p_start + dst_offset;
    copy_in_absolute(dst, src, len);
    return dst;
  }
  template <typename T>
  const T* copy_in_relative(
      extent_len_t dst_offset, const T& src) {
    auto dst = copy_in_relative(dst_offset, &src, sizeof(T));
    return static_cast<const T*>(dst);
  }

  void shift_absolute(const void* src, extent_len_t len, int offset) {
    assert(is_safe(src, len));
    char* to = (char*)src + offset;
    assert(is_safe(to, len));
    if (len != 0) {
      record_undo(to, len);
      std::memmove(to, src, len);
    }
  }
  void shift_relative(extent_len_t src_offset, extent_len_t len, int offset) {
    shift_absolute(p_start + src_offset, len, offset);
  }

  void set_absolute(void* dst, int value, extent_len_t len) {
    assert(is_safe(dst, len));
    record_undo(dst, len);
    std::memset(dst, value, len);
  }
  void set_relative(extent_len_t dst_offset, int value, extent_len_t len) {
    auto dst = p_start + dst_offset;
    set_absolute(dst, value, len);
  }

  const char* get_read() const { return p_start; }
  char* get_write() {
    record_undo(p_start, length);
    return p_start;
  }
  extent_len_t get_length() const {
#ifndef NDEBUG
    if (node_offset == 0) {
      assert(is_valid_node_size(length));
    }
#endif
    return length;
  }
  node_offset_t get_node_offset() const { return node_offset; }

  NodeExtentMutable get_mutable_absolute(const void* dst, node_offset_t len) const {
    assert(node_offset == 0);
    assert(is_safe(dst, len));
    assert((const char*)dst != get_read());
    auto ret = *this;
    node_offset_t offset = (const char*)dst - get_read();
    assert(offset != 0);
    ret.p_start += offset;
    ret.length = len;
    ret.node_offset = offset;
    return ret;
  }
  NodeExtentMutable get_mutable_relative(
      node_offset_t offset, node_offset_t len) const {
    return get_mutable_absolute(get_read() + offset, len);
  }

 private:
  NodeExtentMutable(char* p_start, extent_len_t length,
                    extent_undo_log_t* undo_log = nullptr)
    : p_start{p_start},
      base_start{p_start},
      length{length},
      extent_length{length},
      undo_log{undo_log} {}

  void record_undo(const void* dst, extent_len_t len) {
    if (undo_log && undo_log->active) {
      uint32_t off = static_cast<uint32_t>(
        static_cast<const char*>(dst) - base_start);
      undo_log->record(off, dst, len, base_start, extent_length);
    }
  }

  bool is_safe(const void* src, extent_len_t len) const {
    return ((const char*)src >= p_start) &&
           ((const char*)src + len <= p_start + length);
  }

  char* p_start;
  char* base_start;
  extent_len_t length;
  extent_len_t extent_length;
  node_offset_t node_offset = 0;
  extent_undo_log_t* undo_log = nullptr;

  friend class NodeExtent;
  friend class SeastoreNodeExtent;
};

}
