// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_BUFFER_RAW_H
#define CEPH_BUFFER_RAW_H

#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <new>
#include <utility>
#include <type_traits>
#include "common/ceph_atomic.h"
#include "include/buffer.h"
#include "include/mempool.h"
#include "include/spinlock.h"

namespace ceph::buffer {
inline namespace v15_2_0 {

  class raw {
  public:
    struct alignas(uint64_t) slice_crc_cache_t {
      uint16_t chunk_shift;
      uint16_t num_chunks;
      uint32_t phase;

      static slice_crc_cache_t* create(unsigned shift,
                                       unsigned nchunks,
                                       unsigned phase) noexcept {
        static_assert(sizeof(slice_crc_cache_t) == sizeof(uint64_t));
        static_assert(alignof(std::pair<uint32_t, uint32_t>) <= alignof(uint64_t));
        const size_t nwords = (size_t{nchunks} + 63u) >> 6;
        const size_t bytes =
          sizeof(slice_crc_cache_t) +
          nwords * sizeof(uint64_t) +
          size_t{nchunks} * sizeof(std::pair<uint32_t, uint32_t>);
        void* mem = ::operator new(bytes, std::nothrow);
        if (!mem) {
          return nullptr;
        }
        auto* p = new (mem) slice_crc_cache_t{
          static_cast<uint16_t>(shift),
          static_cast<uint16_t>(nchunks),
          static_cast<uint32_t>(phase)};
        std::memset(p->valid_words(), 0, nwords * sizeof(uint64_t));
        return p;
      }
      static void destroy(slice_crc_cache_t* p) noexcept {
        p->~slice_crc_cache_t();
        ::operator delete(p);
      }

      uint64_t* valid_words() noexcept {
        return reinterpret_cast<uint64_t*>(this + 1);
      }
      const uint64_t* valid_words() const noexcept {
        return reinterpret_cast<const uint64_t*>(this + 1);
      }
      std::pair<uint32_t, uint32_t>* entries() noexcept {
        const size_t nwords = (size_t{num_chunks} + 63u) >> 6;
        return reinterpret_cast<std::pair<uint32_t, uint32_t>*>(
          valid_words() + nwords);
      }
      const std::pair<uint32_t, uint32_t>* entries() const noexcept {
        const size_t nwords = (size_t{num_chunks} + 63u) >> 6;
        return reinterpret_cast<const std::pair<uint32_t, uint32_t>*>(
          valid_words() + nwords);
      }

      bool get(unsigned off, unsigned end,
               std::pair<uint32_t, uint32_t>* crc) const noexcept {
        const unsigned csize = 1u << chunk_shift;
        if ((end - off) != csize || off < phase ||
            ((off - phase) & (csize - 1u)) != 0) {
          return false;
        }
        const unsigned idx = (off - phase) >> chunk_shift;
        if (idx >= num_chunks) {
          return false;
        }
        if (!(valid_words()[idx >> 6] & (uint64_t{1} << (idx & 63u)))) {
          return false;
        }
        *crc = entries()[idx];
        return true;
      }

      bool set(unsigned off, unsigned end,
               const std::pair<uint32_t, uint32_t>& crc) noexcept {
        const unsigned csize = 1u << chunk_shift;
        if ((end - off) != csize || off < phase ||
            ((off - phase) & (csize - 1u)) != 0) {
          return false;
        }
        const unsigned idx = (off - phase) >> chunk_shift;
        if (idx >= num_chunks) {
          return false;
        }
        entries()[idx] = crc;
        valid_words()[idx >> 6] |= (uint64_t{1} << (idx & 63u));
        return true;
      }
    };

    // In the future we might want to have a slab allocator here with few
    // embedded slots. This would allow to avoid the "if" in dtor of ptr_node.
    struct alignas(ptr_node) {
      unsigned char data[sizeof(ptr_node)];
    } bptr_storage;
  protected:
    char *data;
    unsigned len;
  public:
    ceph::atomic<unsigned> nref { 0 };
    int mempool;

    unsigned last_crc_off { std::numeric_limits<unsigned>::max() };
    unsigned last_crc_end { std::numeric_limits<unsigned>::max() };
    std::pair<uint32_t, uint32_t> last_crc_val;
    slice_crc_cache_t* slice_crc_cache { nullptr };

    mutable ceph::spinlock crc_spinlock;

    explicit raw(unsigned l, int mempool=mempool::mempool_buffer_anon)
      : data(nullptr), len(l), nref(0), mempool(mempool) {
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(1, len);
    }
    raw(char *c, unsigned l, int mempool=mempool::mempool_buffer_anon)
      : data(c), len(l), nref(0), mempool(mempool) {
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(1, len);
    }
    virtual ~raw() {
      if (slice_crc_cache) {
        slice_crc_cache_t::destroy(slice_crc_cache);
      }
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(
	-1, -(int)len);
    }

    void _set_len(unsigned l) {
      invalidate_crc();
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(
	-1, -(int)len);
      len = l;
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(1, len);
    }

    void reassign_to_mempool(int pool) {
      if (pool == mempool) {
	return;
      }
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(
	-1, -(int)len);
      mempool = pool;
      mempool::get_pool(mempool::pool_index_t(pool)).adjust_count(1, len);
    }

    void try_assign_to_mempool(int pool) {
      if (mempool == mempool::mempool_buffer_anon) {
	reassign_to_mempool(pool);
      }
    }

private:
    // no copying.
    // cppcheck-suppress noExplicitConstructor
    raw(const raw &other) = delete;
    const raw& operator=(const raw &other) = delete;
public:
    char *get_data() const {
      return data;
    }
    unsigned get_len() const {
      return len;
    }
    bool get_crc(const std::pair<size_t, size_t> &fromto,
		 std::pair<uint32_t, uint32_t> *crc) const {
      if (__builtin_expect(fromto.first >= fromto.second ||
                           fromto.second > len, 0)) {
        return false;
      }
      const unsigned off = static_cast<unsigned>(fromto.first);
      const unsigned end = static_cast<unsigned>(fromto.second);
      std::lock_guard lg(crc_spinlock);
      if (last_crc_off == off && last_crc_end == end) {
        *crc = last_crc_val;
        return true;
      }
      if (__builtin_expect(slice_crc_cache != nullptr, 0)) {
        return slice_crc_cache->get(off, end, crc);
      }
      return false;
    }
    void set_crc(const std::pair<size_t, size_t> &fromto,
		 const std::pair<uint32_t, uint32_t> &crc) {
      if (__builtin_expect(fromto.first >= fromto.second ||
                           fromto.second > len, 0)) {
        return;
      }
      const unsigned off = static_cast<unsigned>(fromto.first);
      const unsigned end = static_cast<unsigned>(fromto.second);
      const unsigned slice_len = end - off;
      unsigned promote_shift = 0;
      unsigned promote_nchunks = 0;
      unsigned promote_phase = 0;
      unsigned prev_off = 0;
      unsigned prev_end = 0;
      std::pair<uint32_t, uint32_t> prev_val;
      {
        std::lock_guard lg(crc_spinlock);
        if (__builtin_expect(slice_len < len && slice_len >= 512u, 0)) {
          if (slice_crc_cache) {
            slice_crc_cache->set(off, end, crc);
          } else {
            const unsigned mask = slice_len - 1u;
            const unsigned p = off & mask;
            if (last_crc_off != std::numeric_limits<unsigned>::max() &&
                (last_crc_off != off || last_crc_end != end) &&
                (slice_len & mask) == 0 &&
                (last_crc_end - last_crc_off) == slice_len &&
                (last_crc_off & mask) == p) {
              const unsigned shift = static_cast<unsigned>(std::countr_zero(slice_len));
              const unsigned nchunks = (len - p) >> shift;
              if (nchunks >= 2u && nchunks <= 4096u) {
                promote_shift = shift;
                promote_nchunks = nchunks;
                promote_phase = p;
                prev_off = last_crc_off;
                prev_end = last_crc_end;
                prev_val = last_crc_val;
              }
            }
          }
        }
        last_crc_off = off;
        last_crc_end = end;
        last_crc_val = crc;
      }
      // Allocate outside crc_spinlock (nothrow so crc32c() stays infallible).
      if (__builtin_expect(promote_nchunks != 0, 0)) {
        slice_crc_cache_t* fresh =
          slice_crc_cache_t::create(promote_shift, promote_nchunks, promote_phase);
        if (fresh) {
          {
            std::lock_guard lg(crc_spinlock);
            if (!slice_crc_cache &&
                last_crc_off == off && last_crc_end == end &&
                last_crc_val == crc) {
              fresh->set(prev_off, prev_end, prev_val);
              fresh->set(off, end, crc);
              slice_crc_cache = fresh;
              fresh = nullptr;
            }
          }
          if (fresh) {
            slice_crc_cache_t::destroy(fresh);
          }
        }
      }
    }
    void invalidate_crc() {
      slice_crc_cache_t* to_free = nullptr;
      {
        std::lock_guard lg(crc_spinlock);
        last_crc_off = std::numeric_limits<unsigned>::max();
        last_crc_end = std::numeric_limits<unsigned>::max();
        to_free = slice_crc_cache;
        slice_crc_cache = nullptr;
      }
      if (to_free) {
        slice_crc_cache_t::destroy(to_free);
      }
    }
    // Returns true iff this raw buffer is safe to adopt long-term on the
    // current thread/shard (owning memory, no hidden external deleter sharing,
    // and allocated on the local Seastar shard when applicable).
    virtual bool is_adoptable_local() const noexcept {
      return true;
    }
  };

} // inline namespace v15_2_0
} // namespace ceph::buffer

#endif // CEPH_BUFFER_RAW_H
