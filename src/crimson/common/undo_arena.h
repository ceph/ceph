// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

namespace crimson::common {

/**
 * UndoArena
 *
 * Shard-local bump-pointer arena for borrowed-buffer zero-COW undo records.
 * Because at most one MUTATE transaction owns borrowed buffers per shard at
 * any time, all undo records are allocated with zero heap churn from a
 * pre-allocated base chunk and discarded together in O(1) via reset() once
 * no borrowed extents remain active.
 *
 * Overflow chunks are allocated via std::unique_ptr<char[]> so previously
 * returned pointers remain stable even if a large transaction grows past the
 * base chunk. All objects placed in the arena must be trivially destructible.
 */
class UndoArena {
public:
  static constexpr size_t DEFAULT_CHUNK_SIZE = 256 * 1024;

  explicit UndoArena(size_t initial_cap = DEFAULT_CHUNK_SIZE)
    : base_chunk_(initial_cap), cur_(&base_chunk_) {}

  UndoArena(const UndoArena&) = delete;
  UndoArena& operator=(const UndoArena&) = delete;

  void *alloc(size_t size, size_t align = alignof(std::max_align_t)) {
    assert(align > 0 && (align & (align - 1)) == 0);
    assert(align <= alignof(std::max_align_t));
    size_t aligned = (cur_->used + align - 1) & ~(align - 1);
    if (__builtin_expect(aligned + size <= cur_->cap, 1)) {
      void *p = cur_->data.get() + aligned;
      cur_->used = aligned + size;
      return p;
    }
    return alloc_slow(size, align);
  }

  template <typename T, typename... Args>
  T *make(Args&&... args) {
    static_assert(std::is_trivially_destructible_v<T>);
    void *p = alloc(sizeof(T), alignof(T));
    return new (p) T(std::forward<Args>(args)...);
  }

  void reset() {
    base_chunk_.used = 0;
    if (__builtin_expect(!overflow_chunks_.empty(), 0)) {
      overflow_chunks_.clear();
    }
    cur_ = &base_chunk_;
  }

  size_t used_bytes() const {
    size_t total = base_chunk_.used;
    for (const auto &c : overflow_chunks_) {
      total += c.used;
    }
    return total;
  }

private:
  struct chunk_t {
    std::unique_ptr<char[]> data;
    size_t cap = 0;
    size_t used = 0;

    explicit chunk_t(size_t c)
      : data(std::make_unique<char[]>(c)), cap(c), used(0) {}
  };

  void *alloc_slow(size_t size, size_t align) {
    size_t next_cap = std::max(base_chunk_.cap, size + align);
    overflow_chunks_.emplace_back(next_cap);
    cur_ = &overflow_chunks_.back();
    size_t aligned = (cur_->used + align - 1) & ~(align - 1);
    void *p = cur_->data.get() + aligned;
    cur_->used = aligned + size;
    return p;
  }

  chunk_t base_chunk_;
  std::vector<chunk_t> overflow_chunks_;
  chunk_t *cur_;
};

} // namespace crimson::common
