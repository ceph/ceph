// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

//
#include "avlallocator.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

void AvlAllocator::mark_extent_used(rbm_abs_addr addr, size_t size) 
{
  LOG_PREFIX(AvlAllocator::mark_extent_used);
  DEBUG("addr: {}, size: {}, avail: {}", addr, size, available_size);
  _remove_from_tree(addr, size);
}

void AvlAllocator::init(rbm_abs_addr addr, size_t size, size_t b_size) 
{
  LOG_PREFIX(AvlAllocator::init);
  DEBUG("addr: {}, size: {}", addr, size);
  auto r = new extent_range_t{ addr, addr + size };
  extent_tree.insert(*r);
  extent_size_tree.insert(*r);
  available_size = size;
  block_size = b_size;
  total_size = size;
  base_addr = addr;
  alloc_cursor = base_addr;
}

void AvlAllocator::_remove_from_tree(rbm_abs_addr start, rbm_abs_addr size)
{
  LOG_PREFIX(AvlAllocator::_remove_from_tree);
  rbm_abs_addr end = start + size;

  ceph_assert(size != 0);
  ceph_assert(size <= available_size);

  auto rs = extent_tree.find(extent_range_t{start, end}, extent_tree.key_comp());
  DEBUG("rs start: {}, rs end: {}", rs->start, rs->end);
  ceph_assert(rs != extent_tree.end());
  ceph_assert(rs->start <= start);
  ceph_assert(rs->end >= end);

  bool left_over = (rs->start != start);
  bool right_over = (rs->end != end);

  auto range = extent_range_t{rs->start, rs->end};
  _extent_size_tree_rm(*rs);
  auto insert_pos = extent_tree.erase_and_dispose(rs, dispose_rs{});

  if (left_over && right_over) {
    auto prange = new extent_range_t(range);
    auto old_right_end = prange->end;
    prange->end = start;

    auto r = new extent_range_t{end, old_right_end};
    insert_pos = extent_tree.insert_before(insert_pos, *r);
    extent_tree.insert_before(insert_pos, *prange);
    _extent_size_tree_try_insert(*r);
    _extent_size_tree_try_insert(*prange);
  } else if (left_over) {
    auto prange = new extent_range_t(range);
    assert(is_aligned(start, block_size));
    prange->end = start;
    extent_tree.insert_before(insert_pos, *prange);
    _extent_size_tree_try_insert(*prange);
  } else if (right_over) {
    auto prange = new extent_range_t(range);
    assert(is_aligned(end, block_size));
    prange->start = end;
    extent_tree.insert_before(insert_pos, *prange);
    _extent_size_tree_try_insert(*prange);
  }
}

rbm_abs_addr AvlAllocator::find_next_fit(size_t size)
{
  // Limit the number of free extents examined by next-fit.
  //
  // An exhaustive next-fit search would make the best-fit fallback
  // , since failure would already imply that no contiguous
  // free extent can satisfy the request.
  //
  // Bounding the search allows us to favor physical locality while
  // avoiding a linear scan of the entire address tree on fragmented
  // devices. If the search fails, the caller can fall back to the
  // size-ordered tree for an O(log n) best-fit lookup.
  unsigned probes = 8;

  const auto compare = extent_tree.key_comp();
  auto rs = extent_tree.lower_bound(
    extent_range_t{alloc_cursor, alloc_cursor + block_size},
    compare);

  // Search from the current allocation cursor.
  for (; rs != extent_tree.end() && probes; ++rs, --probes) {
    rbm_abs_addr offset = std::max(alloc_cursor, rs->start);

    if (size <= rs->end - offset) {
      return offset;
    }
  }

  // Wrap around and search from the beginning.
  for (rs = extent_tree.begin();
       rs != extent_tree.end() &&
       rs->start < alloc_cursor &&
       probes;
       ++rs, --probes) {
    if (size <= rs->length()) {
      return rs->start;
    }
  }

  return get_end();
}

rbm_abs_addr AvlAllocator::find_block(size_t size)
{
  // Try next-fit first.
  if (auto start = find_next_fit(size); start != get_end()) {
    return start;
  }

  // Fall back to best-fit.
  const auto comp = extent_size_tree.key_comp();
  auto iter = extent_size_tree.lower_bound(
    extent_range_t{base_addr, base_addr + size}, comp);
  for (; iter != extent_size_tree.end(); ++iter) {
    assert(is_aligned(iter->start, block_size));
    rbm_abs_addr off = iter->start;
    if (off + size <= iter->end) {
      return off;
    } 
  }
  return get_end();
}

extent_len_t AvlAllocator::find_block(
  size_t size,
  rbm_abs_addr &start)
{
  if (start != 0 &&
     is_aligned(start, block_size) &&
     is_free_extent(start, size)) {
    return size;
  }

  // Try next-fit first.
  if (auto pos = find_next_fit(size); pos != get_end()) {
    start = pos;
    return size;
  }

  uint64_t max_size = 0;
  auto p = extent_size_tree.rbegin();
  if (p != extent_size_tree.rend()) {
    max_size = p->end - p->start;
  }

  assert(max_size);
  if (max_size <= size) {
    start = p->start;
    return max_size;
  }

  // Fall back to best-fit.
  const auto comp = extent_size_tree.key_comp();
  auto iter = extent_size_tree.lower_bound(
    extent_range_t{base_addr, base_addr + size}, comp);
  ceph_assert(iter != extent_size_tree.end());
  ceph_assert(is_aligned(iter->start, block_size));
  ceph_assert(size <= iter->length());
  start = iter->start;
  return size;
}


void AvlAllocator::_add_to_tree(rbm_abs_addr start, rbm_abs_addr size)
{
  LOG_PREFIX(AvlAllocator::_add_to_tree);
  ceph_assert(size != 0);
  DEBUG("addr: {}, size: {}", start, size);

  rbm_abs_addr end = start + size;

  auto rs_after = extent_tree.upper_bound(extent_range_t{start, end},
					 extent_tree.key_comp());

  auto rs_before = extent_tree.end();
  if (rs_after != extent_tree.begin()) {
    rs_before = std::prev(rs_after);
  }

  bool merge_before = (rs_before != extent_tree.end() && rs_before->end == start);
  bool merge_after = (rs_after != extent_tree.end() && rs_after->start == end);

  if (merge_before && merge_after) {
    auto range = new extent_range_t{rs_before->start, rs_after->end};
    _extent_size_tree_rm(*rs_before);
    _extent_size_tree_rm(*rs_after);
    rs_after = extent_tree.erase_and_dispose(rs_before, dispose_rs{});
    auto insert_pos = extent_tree.erase_and_dispose(rs_after, dispose_rs{});
    _extent_size_tree_try_insert(*range);
    extent_tree.insert_before(insert_pos, *range);
  } else if (merge_before) {
    auto range = new extent_range_t{rs_before->start, end};
    _extent_size_tree_rm(*rs_before);
    _extent_size_tree_try_insert(*range);
    auto insert_pos = extent_tree.erase_and_dispose(rs_before, dispose_rs{});
    extent_tree.insert_before(insert_pos, *range);
  } else if (merge_after) {
    auto range = new extent_range_t{start, rs_after->end};
    _extent_size_tree_rm(*rs_after);
    _extent_size_tree_try_insert(*range);
    auto insert_pos = extent_tree.erase_and_dispose(rs_after, dispose_rs{});
    extent_tree.insert_before(insert_pos, *range);
  } else {
    auto r = new extent_range_t{start, end};
    extent_tree.insert(*r);
    _extent_size_tree_try_insert(*r);
  }
}

std::optional<interval_set<rbm_abs_addr>> AvlAllocator::alloc_extent(
  size_t size)
{
  LOG_PREFIX(AvlAllocator::alloc_extent);
  if (available_size < size) {
    return std::nullopt;
  }
  if (extent_size_tree.empty()) {
    return std::nullopt;
  }
  ceph_assert(size > 0);
  ceph_assert(is_aligned(size, block_size));
  ceph_assert(size <= max_alloc_size);

  interval_set<rbm_abs_addr> result;

  auto try_to_alloc_block = [this, &result, FNAME] (uint64_t alloc_size) -> uint64_t
  {
    rbm_abs_addr start = find_block(alloc_size);
    if (start != get_end()) {
      _remove_from_tree(start, alloc_size);
      advance_cursor(start + alloc_size);
      DEBUG("allocate addr: {}, allocate size: {}, available size: {}",
	start, alloc_size, available_size);
      result.insert(start, alloc_size);
      return alloc_size;
    }
    return 0;
  };
  
  rbm_abs_addr ret = try_to_alloc_block(size);
  if (ret == 0) {
    return std::nullopt;
  }

  assert(!result.empty());
  assert(result.num_intervals() == 1);
  for (auto p : result) {
    DEBUG("result start: {}, end: {}", p.first, p.first + p.second);
    if (detailed) {
      assert(!reserved_extent_tracker.contains(p.first, p.second));
      reserved_extent_tracker.insert(p.first, p.second);
    }
  }
  return result;
}

std::optional<interval_set<rbm_abs_addr>> AvlAllocator::alloc_extents(
  size_t size, rbm_abs_addr hint, alloc_window_t window)
{
  LOG_PREFIX(AvlAllocator::alloc_extents);
  if (available_size < size) {
    return std::nullopt;
  }
  if (extent_size_tree.empty()) {
    return std::nullopt;
  }
  ceph_assert(size > 0);
  ceph_assert(is_aligned(size, block_size));

  interval_set<rbm_abs_addr> result;

  if (hint == 0 && size <= max_alloc_size) {
    const auto expected = window.expected_object_size;
    const auto offset = window.logical_offset;
    if (offset < expected && size <= expected - offset &&
       is_aligned(expected, block_size) &&
       is_aligned(offset, block_size)) {
      const auto base = find_next_fit(expected);
      if (base != get_end()) {
        const auto start = base + offset;
        _remove_from_tree(start, size);
        result.insert(start, size);
        advance_cursor(base + expected);
      }
    }
  }

  auto try_to_alloc_block = [this, hint, &result, FNAME] (uint64_t alloc_size)
  {
    while (alloc_size) {
      const rbm_abs_addr target = result.empty() ? hint : 0;
      rbm_abs_addr start = target;
      extent_len_t len = find_block(std::min(max_alloc_size, alloc_size), start);
      ceph_assert(len);
      _remove_from_tree(start, len);
      // Preserve the cursor only if the entire request matches the hint
      if (!target || start != target || len != alloc_size) {
        advance_cursor(start + len);
      }
      DEBUG("allocate addr: {}, allocate size: {}, available size: {}",
	start, len, available_size);
      result.insert(start, len);
      alloc_size -= len;
    }
    return 0;
  };
  
  if (result.empty()) {
    try_to_alloc_block(size);
  }

  assert(!result.empty());
  for (auto p : result) {
    DEBUG("result start: {}, end: {}", p.first, p.first + p.second);
    if (detailed) {
      assert(!reserved_extent_tracker.contains(p.first, p.second));
      reserved_extent_tracker.insert(p.first, p.second);
    }
  }
  return result;
}

void AvlAllocator::free_extent(rbm_abs_addr addr, size_t size)
{
  assert(total_size);
  assert(total_size > available_size);
  _add_to_tree(addr, size);
  if (detailed && reserved_extent_tracker.contains(addr, size)) {
    reserved_extent_tracker.erase(addr, size);
  }
}

bool AvlAllocator::is_free_extent(rbm_abs_addr start, size_t size)
{
  rbm_abs_addr end = start + size;
  ceph_assert(size != 0);
  if (start < base_addr || get_end() < end) {
    return false;
  }

  auto rs = extent_tree.find(extent_range_t{start, end}, extent_tree.key_comp());
  if (rs != extent_tree.end() && rs->start <= start && rs->end >= end) {
    return true;
  }
  return false;
}
}
