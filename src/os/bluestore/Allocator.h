// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_OS_BLUESTORE_ALLOCATOR_H
#define CEPH_OS_BLUESTORE_ALLOCATOR_H

#include <atomic>
#include <functional>
#include <ostream>
#include <utility>
#include <vector>
#include "include/ceph_assert.h"
#include "bluestore_types.h"
#include "common/ceph_mutex.h"

typedef interval_set<uint64_t> release_set_t;
typedef release_set_t::value_type release_set_entry_t;

// A batch of free extents as (offset, length) pairs, matching the
// (offset, length) convention used by foreach()/notify throughout the
// allocators. Returned via the out-param of Allocator::get_free_extents().
typedef std::vector<bluestore_interval_t<uint64_t, uint64_t>> free_extent_vector_t;

// ---------------------------------------------------------------------------
// alloc_tag_t — classifies the data that will occupy an allocated extent.
//
// Bit layout:
//   [63:60]  kind          — top-level category (alloc_tag_kind_t)
//   [59:0]   kind-specific — layout defined per kind; zero if unused
//
// kind = BLUEFS (0x2):
//   [59:56]  subkind       — alloc_tag_bluefs_t
//   [55:0]   reserved/zero
//
// kind = PG (0x3):
//   [59:52]  reserved/zero
//   [51:32]  pool_id       — pg_t::m_pool (low 20 bits)
//   [31:0]   pg_seed       — pg_t::m_seed
//
// A zero-initialised alloc_tag_t is UNKNOWN and is always safe to pass.
// Allocators that do not understand tags ignore it.
// ---------------------------------------------------------------------------

enum class alloc_tag_kind_t : uint8_t {
  UNKNOWN        = 0x0,  // zero-init, safe default; allocator ignores tag
  BLUESTORE_META = 0x1,  // label, reserved regions
  BLUEFS         = 0x2,  // all BlueFS allocations
  PG             = 0x3,  // RADOS object data (PG collections)
  // 0x4..0xF reserved
};

// subkind for kind == BLUEFS, stored in bits [59:56]
enum class alloc_tag_bluefs_t : uint8_t {
  OTHER = 0x0,  // unknown / other BlueFS files
  WAL   = 0x1,  // RocksDB WAL (.log files)
  SST   = 0x2,  // RocksDB SST (.sst files)
  LOG   = 0x3,  // BlueFS journal (ino == 1)
  // 0x4..0xF reserved
};

struct alloc_tag_t {
  uint64_t v = 0; // ZERO UNKNOWN

  static constexpr int      KIND_SHIFT       = 60;
  static constexpr uint64_t KIND_MASK        = 0xFULL << KIND_SHIFT;
  // BLUEFS subkind lives at [59:56]
  static constexpr int      BLUEFS_SK_SHIFT  = 56;
  static constexpr uint64_t BLUEFS_SK_MASK   = 0xFULL << BLUEFS_SK_SHIFT;
  // PG pool_id lives at [51:32] (20 bits), pg_seed at [31:0]
  static constexpr int      PG_POOL_SHIFT    = 32;
  static constexpr uint64_t PG_POOL_MASK     = 0xFFFFFULL << PG_POOL_SHIFT;
  static constexpr uint64_t PG_SEED_MASK     = 0xFFFFFFFFULL;

  static alloc_tag_t unknown() { return {}; }

  static alloc_tag_t bluestore_meta() {
    alloc_tag_t t;
    t.v = (uint64_t)alloc_tag_kind_t::BLUESTORE_META << KIND_SHIFT;
    return t;
  }

  static alloc_tag_t bluefs(alloc_tag_bluefs_t sk) {
    alloc_tag_t t;
    t.v = ((uint64_t)alloc_tag_kind_t::BLUEFS  << KIND_SHIFT) |
          ((uint64_t)sk << BLUEFS_SK_SHIFT);
    return t;
  }

  // pool_id: pg_t::m_pool (only low 20 bits stored)
  // pg_seed: pg_t::m_seed
  static alloc_tag_t pg(uint64_t pool_id, uint32_t pg_seed) {
    alloc_tag_t t;
    t.v = ((uint64_t)alloc_tag_kind_t::PG << KIND_SHIFT) |
          ((pool_id & 0xFFFFFULL) << PG_POOL_SHIFT) |
          (uint64_t)pg_seed;
    return t;
  }

  alloc_tag_kind_t kind() const {
    return (alloc_tag_kind_t)((v & KIND_MASK) >> KIND_SHIFT);
  }

  alloc_tag_bluefs_t bluefs_subkind() const {
    return (alloc_tag_bluefs_t)((v & BLUEFS_SK_MASK) >> BLUEFS_SK_SHIFT);
  }

  uint32_t pg_pool_id() const { return (uint32_t)((v & PG_POOL_MASK) >> PG_POOL_SHIFT); }
  uint32_t pg_seed() const { return (uint32_t)(v & PG_SEED_MASK); }

  bool is_unknown() const { return v == 0; }
  bool is_bluefs() const { return kind() == alloc_tag_kind_t::BLUEFS; }
  bool is_pg() const { return kind() == alloc_tag_kind_t::PG; }

  bool operator==(const alloc_tag_t&) const = default;
};

class Allocator {
public:
  Allocator(std::string_view name,
	    int64_t _capacity,
	    int64_t _block_size);
  virtual ~Allocator();

  /*
  * returns allocator type name as per names in config
  */
  virtual const char* get_type() const = 0;

  /*
   * Allocate required number of blocks in n number of extents.
   * Min and Max number of extents are limited by:
   * a. alloc unit
   * b. max_alloc_size.
   * as no extent can be lesser than block_size and greater than max_alloc size.
   * Apart from that extents can vary between these lower and higher limits according
   * to free block search algorithm and availability of contiguous space.
   */
  virtual int64_t allocate(uint64_t want_size, uint64_t block_size,
	                        uint64_t max_alloc_size, int64_t hint,
	                        alloc_tag_t tag,
	                        PExtentVector *extents) = 0;

  int64_t allocate(uint64_t want_size, uint64_t block_size,
                  uint64_t max_alloc_size, int64_t hint,
                  PExtentVector *extents) {
    return allocate(want_size, block_size, max_alloc_size, hint,
                    alloc_tag_t::unknown(), extents);
  }

  int64_t allocate(uint64_t want_size, uint64_t block_size,
                  int64_t hint, PExtentVector *extents) {
    return allocate(want_size, block_size, want_size, hint,
                    alloc_tag_t::unknown(), extents);
  }

  int64_t allocate(uint64_t want_size, uint64_t block_size,
                  int64_t hint, alloc_tag_t tag,
                  PExtentVector *extents) {
    return allocate(want_size, block_size, want_size, hint, tag, extents);
  }

  /*
   * Claim an exact range of disk space, whatever its current state.
   *
   * Unlike allocate(), where 'hint' is advisory, [offset, offset + length)
   * is binding: no space outside it is ever touched, and no space inside it
   * is ever skipped.
   *
   * Returns the number of bytes newly allocated by this call. Zero means
   * the range was fully allocated (or length was 0) and caller has nothing
   * to do.
   *
   * POSTCONDITION
   *   On return, every byte of [offset, offset + length) is allocated. The
   *   parts that were already allocated are left as they were; the parts
   *   that were free have been allocated by this call and are the ones
   *   reported back.
   *
   * OUTPUT
   *   Extents are appended to *extents, preserving existing entries as
   *   allocate() does; callers should pass a fresh vector. Returned extents are
   *   neither sorted nor coalesced. Extents are split at p2align(UINT32_MAX,
   *   block_size) because bluestore_pextent_t::length is 32-bit.
   *
   * PRECONDITIONS (asserted - these are caller bugs, not runtime states)
   *   - offset and length are multiples of block_size. 
   *   - offset + length does not exceed the device capacity.
   * 
   *   Note this differs from init_rm_free(), which asserts on *state* (the
   *   range not being free). claim_range() never asserts on state: any mix
   *   of free and allocated space in the range is legal input.
   *
   * ATOMICITY
   *   The whole operation runs under the allocator lock, so the range is
   *   fully allocated by the time this returns and no concurrent allocate()
   *   can hand out any part of it. This is why the interface exists at all:
   *   the equivalent foreach() + init_rm_free() sequence has a window
   *   between the two calls in which the free space can be given away.
   *
   * PERSISTENCE
   *   Space claimed here is not recorded in the FreelistManager. On an
   *   unclean shutdown it is simply free again after the allocator is
   *   rebuilt at mount, which is the desired behaviour for transient
   *   claims.
   *
   * INTENDED USE
   *   Temporarily taking back space that was released but not yet acted on
   *   - e.g. deferring BlockDevice::discard() past Allocator::release().
   *   The range may by then be free, fully re-allocated, or partly both;
   *   claim_range() pins whatever is still free so it cannot be handed out
   *   while the operation is in flight, and reports exactly that subset so
   *   the caller can release it again afterwards.
   */
  virtual int64_t claim_range(uint64_t offset, uint64_t length,
                              alloc_tag_t tag,
                              PExtentVector *extents) = 0;

  int64_t claim_range(uint64_t offset, uint64_t length,
                      PExtentVector *extents) {
    return claim_range(offset, length, alloc_tag_t::unknown(), extents);
  }

  /* Bulk release. Implementations may override this method to handle the whole
   * set at once. This could save e.g. unnecessary mutex dance. */
  virtual void release(const release_set_t& release_set) = 0;
  void release(const PExtentVector& release_set);

  virtual void dump() = 0;
  virtual void foreach(
    std::function<void(uint64_t offset, uint64_t length)> notify) = 0;

  /*
   * Retrieves free extents from [range_begin, range_end) window. Up to max_count
   * extents are to be retrieved. 
   * 
   * Returned value is a cursor to pass as range_begin to the next call:
   *   - cursor >= range_end: the window is fully enumerated, stop.
   *   - cursor < range_end: pass it as range_begin to resume. The cursor is a
   *     valid resume point but is NOT guaranteed there are any free extents in
   *     the range  [cursor, range_end)
   *
   * Unlike foreach(), which holds the allocator lock for the entire walk, this
   * call takes the lock only for the duration of a single batch. The extents
   * might not be gloablly consistent between each lock. 
   *
   * Note, when allocator is idle the batches received via foreach() and
   * get_free_extents()  will give the same result.
   *
   * Consistency guarantees::
   *   - The result is NOT a point-in-time snapshot of all the extents present
   *     on the disk. It's only a snapshot of the extents present in the range
   *     given to the function. Each batch observes the allocator state as of
   *     its own lock acquisition;
   *   - Extents within a single batch are mutually consistent and returned in
   *     ascending offset order, clipped to [range_begin, range_end).
   *
   * Therefore the union of all batches is an APPROXIMATION of the free space:
   * off by at most the extents concurrently allocated/released during
   * enumeration. 
   *
   * This is intended for statistical/best-effort consumers (e.g. fragmentation
   * scoring, defrag planning, emergency discard). For an exact, consistent
   * enumeration use foreach() instead.
   *
   * Caveats:
   *   - *out is appended to, not cleared. The caller owns
   *     preallocating/clearing/reusing. 
  *   - max_count bounds extents per batch, not bytes; passing 0 means
  *     unbounded for this call. A single returned extent may be arbitrarily
  *     large (it is the clipped span of one free extent).
   *   - The cursor is an opaque offset; do not assume it lands on a free
   *     extent or even on a block boundary. Only the >= range_end termination
   *     test is meaningful.
   *
   * Preconditions: 
  *    - range_begin <= range_end.
   */
  virtual uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) = 0;

  /*
   * Weakly-consistent counterpart to foreach()
   * 
   * visit every free extent by driving get_free_extents() in bounded 
   * batches over [0, device_size), so the allocator lock is only held 
   * for one batch at a time instead of the whole walk. 
   * 
   * See get_free_extents() for the weak-consistency contract;
   * use foreach() when an exact, consistent snapshot is required.
   */
  void foreach_interruptible(
    std::function<void(uint64_t offset, uint64_t length)> notify);

  virtual void init_add_free(uint64_t offset, uint64_t length) = 0;
  virtual void init_rm_free(uint64_t offset, uint64_t length) = 0;

  virtual uint64_t get_free() = 0;
  virtual double get_fragmentation()
  {
    return 0.0;
  }
  virtual double get_fragmentation_score();
  virtual void shutdown() = 0;

  static Allocator *create(
    CephContext* cct,
    std::string_view type,
    int64_t size,
    int64_t block_size,
    const std::string_view name = ""
    );


  virtual const std::string& get_name() const = 0;
  int64_t get_capacity() const
  {
    return device_size.load();
  }
  int64_t get_block_size() const
  {
    return block_size;
  }
  virtual void expand(int64_t new_size){
    ceph_assert(new_size >= device_size.load());
    device_size.store(new_size);
  }

protected:
  void check_claim_range_args(uint64_t offset, uint64_t length) const
  {
    ceph_assert(p2aligned(offset, (uint64_t)block_size));
    ceph_assert(p2aligned(length, (uint64_t)block_size));
    ceph_assert(offset <= uint64_t(device_size));
    ceph_assert(length <= uint64_t(device_size) - offset);
  }

  std::atomic<int64_t> device_size{0};
  const int64_t block_size = 0;
};

#endif
