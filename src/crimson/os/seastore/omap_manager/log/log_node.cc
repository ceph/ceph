// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#include <algorithm>
#include <string>
#include <vector>

#include "crimson/common/log.h"
#include "crimson/os/seastore/seastore_types.h"
#include "log_node.h"

namespace crimson::os::seastore::log_manager{

void delta_t::replay(LogKVNodeLayout &l) {
  if (op == op_t::APPEND) {
    l._append(key, val);
    return;
  } else if (op == op_t::ADD_PREV) {
    l.set_prev_node(prev);
  } else if (op == op_t::ADD_DUP_ADDR) {
    l.set_dup_head(prev);
  } else if (op == op_t::INIT) {
    // as LogNode::set_init_vars() applies it
    l.init_vars();
  } else if (op == op_t::REMOVE) {
    d_bitmap_t bitmap;
    auto biter = val.cbegin();
    ceph::decode(bitmap, biter);
    l._set_d_bitmap(bitmap);
  } else if (op == op_t::OVERWRITE) {
    l._overwrite(key, val);
  }
}

void LogNode::append_multi_block_kv(Transaction &t, const std::string &key,
  const ceph::bufferlist &val, const uint16_t idx) {
  assert(!maybe_get_delta_buffer());
  _append_multi_block_kv(key, val, idx);
}

// A changed LogNode has its own buffer (see the copy constructor), so each
// change below goes into the buffer at once; while the node is changed in a
// transaction, it is also recorded for the journal.

void LogNode::append_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val) {
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_append(key, val);
  }
  append(key, val);
}

void LogNode::overwrite_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val) {
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_overwrite(key, val);
  }
  overwrite(key, val);
}

void LogNode::set_prev_addr(laddr_t l) {
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_prev_addr(l);
  }
  set_prev_node(l);
}

void LogNode::set_dup_head_addr(laddr_t l) {
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_dup_head_addr(l);
  }
  set_dup_head(l);
}

void LogNode::set_init_vars() {
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_init();
  }
  init_vars();
}

void LogNode::append_remove(ceph::bufferlist bl) {
  if (auto p = maybe_get_delta_buffer()) {
    p->insert_remove(bl);
  }
  d_bitmap_t bitmap;
  auto biter = bl.cbegin();
  decode(bitmap, biter);
  _set_d_bitmap(bitmap);
}

bool LogNode::is_removable() {
  return get_d_bitmap().is_all_set(get_size());
}

void LogNode::set_cur_bitmap(uint32_t begin, uint32_t end) {
  d_bitmap_t bitmap = get_d_bitmap();
  bitmap.set_bitmap_range(begin, end);
  bufferlist bl;
  encode(bitmap, bl);
  append_remove(bl);
}

void LogNode::set_bitmap(d_bitmap_t map) {
  bufferlist bl;
  encode(map, bl);
  append_remove(bl);
}

void LogNode::list(const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  std::map<std::string, bufferlist> &kvs) const
{
  std::vector<const_iterator> entries;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    const auto k = ent.get_key_view();
    if (ent.get_chunk_idx() == 0 &&
	(!first || k >= *first) && (!last || k <= *last)) {
      entries.push_back(ent);
    }
    return false;
  });
  // from the newest entry to the oldest one, as the caller visits the nodes
  for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
    auto [kv, inserted] = kvs.try_emplace(it->get_key());
    if (inserted) {
      kv->second = it->get_val();
    }
  }
}

std::optional<LogNode::const_iterator>
LogNode::find_live_entry(std::string_view key) const
{
  std::optional<const_iterator> found;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    if (ent.get_key_view() == key) {
      found = ent;
    }
    return false;
  });
  return found;
}

std::optional<LogNode::const_iterator> LogNode::get_live_chunk() const
{
  if (get_size() == 0 || get_d_bitmap().is_set(0)) {
    return std::nullopt;
  }
  const_iterator iter = iter_begin();
  if (iter.get_chunk_idx() == 0) {
    return std::nullopt;
  }
  return iter;
}

LogNode::get_value_ret LogNode::get_value(const std::string &key, copy_t c)
{
  bufferlist bl;
  bool found = false;
  for_each_live_entry([&](const auto& ent, uint32_t index) -> bool {
    const auto k = ent.get_key_view();
    if (k == key) {
      if (c == copy_t::SHALLOW) {
	bl = ent.get_val_shallow();
      } else {
	bl = ent.get_val();
      }
      found = true;
      /* If key is time-series log,
       * duplicate does not exist. In this case, return latest one */
      if (is_log_key(k)) {
	found = true;
	return true;
      }
    }
    return false;
  });
  if (bl.length() > 0 || found) {
    return get_value_ret(
      interruptible::ready_future_marker{},
      std::move(bl));
  }

  return get_value_ret(
    interruptible::ready_future_marker{},
    std::nullopt);
}

bool LogNode::remove_entry(std::string_view key)
{
  auto iter = iter_begin();
  uint32_t index = 0;
  bool removed = false;
  while(iter != iter_end()) {
    if (iter->get_key_view() == key) {
      set_cur_bitmap(index, index);
      // Duplicate keys may exist if the old entry was removed.
      removed = true;
    }
    index++;
    iter++;
  };
  return removed;
}

void LogNode::remove_last_entry()
{
  const uint32_t size = get_size();
  assert(size > 0);
  set_cur_bitmap(size - 1, size - 1);
}

bool LogNode::log_less_than(std::string_view str) const
{
  if (get_size() == 0) {
    return false;
  }
  // the live log keys of a node are in order, so a live last key is enough
  d_bitmap_t bitmap = get_d_bitmap();
  std::string_view last_key = iter_rbegin()->get_key_view();
  if (!bitmap.is_set(get_size() - 1) && is_log_key(last_key)) {
    return last_key < str;
  }
  bool all_less = false;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    std::string_view key = ent.get_key_view();
    if (!is_log_key(key)) {
      return false;
    }
    all_less = key < str;
    return !all_less;
  });
  return all_less;
}

bool LogNode::log_has_larger_than(std::string_view str) const
{
  // return true if the first live log entry > str
  bool larger = false;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    std::string_view key = ent.get_key_view();
    if (!is_log_key(key)) {
      return false;
    }
    larger = key > str;
    return true;
  });
  return larger;
}

bool LogNode::can_ow()
{
  // The newest entry must be a live _fastinfo: overwriting a removed one
  // would leave the new entry removed.
  const uint32_t size = get_size();
  if (size == 0 || get_d_bitmap().is_set(size - 1)) {
    return false;
  }
  return is_ow_key(get_last_key());
}

int LogKVNodeLayout::_ow_gap_from_last_entry(const size_t key, const size_t val)
{
  iterator iter(this, get_last_pos());
  auto last = iter->get_node_key();
  assert(iter->get_key() == get_ow_key());
  return get_entry_size(key, val) 
    - get_entry_size(last.key_len, last.val_len);
}


bool LogNode::expect_overflow(const std::string &key,
  size_t vsize, bool can_ow) {
  size_t ksize = key.size();
  if (can_ow) { 
    // Reserve only the additional space required by the overwrite.
    int gap = ow_gap_from_last_entry(ksize, vsize);
    return gap > 0 && free_space() < static_cast<size_t>(gap);
  } else if (get_size() + 1 > d_bitmap_t::MAX_ENTRY) {
    return true;
  } else if (is_ow_key(key) && !can_ow) {
    // guess there is enough space to store further entry in this node.
    // this makes sure that the last entry of this node is non-ow entry,
    // leading to reducing garbage collection for _fastinfo
    size_t next_expected_size = get_entry_size(ksize, vsize);
    return free_space() < get_entry_size(ksize, vsize) + next_expected_size;
  }
  return free_space() < get_entry_size(ksize, vsize);
}

// The space an overwrite of the newest entry (the _fastinfo) by an entry of
// this size needs in addition to the entry it replaces; 0 if it needs none.
int LogNode::ow_gap_from_last_entry(const size_t key, const size_t val) {
  return std::max(_ow_gap_from_last_entry(key, val), 0);
}

LogNode::range_t LogNode::has_between(const std::optional<std::string>& start,
  const std::optional<std::string>& end) {
  assert(start);
  if (get_size() == 0) {
    return range_t::NO_BETWEEN;
  }
  std::string_view s(*start);
  auto in_range = [&](std::string_view k) {
    return k >= s && (!end || k <= std::string_view(*end));
  };
  
  // The newest entry is the one the loop below reaches last, so test it up
  // front: trimming the most recent keys is the common case and this answers
  // it without a scan.
  if (in_range(get_last_key())) {
    return range_t::HAS_BETWEEN;
  }
  for (auto iter = iter_begin(); iter != iter_end(); ++iter) {
    if (in_range(iter->get_key())) {
      return range_t::HAS_BETWEEN;
    }
  }
  return range_t::NO_BETWEEN;
}

}
