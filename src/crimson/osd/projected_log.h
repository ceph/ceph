// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>

#include "include/ceph_assert.h"
#include "osd/osd_types.h"

namespace crimson::osd {

/**
 * Lightweight in-flight primary log tracking entries submitted to the backend
 * that have not yet been committed via PG::log_operation().
 *
 * Unlike PGLog::IndexedLog, ProjectedLog retains no dups list, dup index, or
 * per-object/reqid hash maps: trimmed entries move synchronously into
 * PeeringState::pg_log in the same reactor turn, and typical in-flight depth
 * fits within the inline small_vector buffer without heap allocations.
 */
class ProjectedLog {
public:
  using container_t = boost::container::small_vector<pg_log_entry_t, 8>;
  using const_iterator = container_t::const_iterator;
  using const_reverse_iterator = container_t::const_reverse_iterator;

  void add(const pg_log_entry_t& e) {
    add_impl(e);
  }

  void add(pg_log_entry_t&& e) {
    add_impl(std::move(e));
  }

  void trim(const eversion_t& s) {
    while (head_idx < entries.size() && entries[head_idx].version <= s) {
      ++head_idx;
    }
    if (head_idx == entries.size()) {
      entries.clear();
      head_idx = 0;
    } else if (head_idx >= 8 && head_idx * 2 >= entries.size()) {
      entries.erase(entries.begin(), entries.begin() + head_idx);
      head_idx = 0;
    }
    if (tail < s) {
      tail = s;
    }
  }

  void clear() {
    entries.clear();
    head_idx = 0;
    head = eversion_t();
    tail = eversion_t();
  }

  bool empty() const noexcept {
    return head_idx == entries.size();
  }

  std::size_t size() const noexcept {
    return entries.size() - head_idx;
  }

  const eversion_t& get_head() const noexcept {
    return head;
  }

  const eversion_t& get_tail() const noexcept {
    return tail;
  }

  const_iterator begin() const noexcept {
    return entries.begin() + head_idx;
  }
  const_iterator end() const noexcept {
    return entries.end();
  }
  const_iterator cbegin() const noexcept {
    return begin();
  }
  const_iterator cend() const noexcept {
    return end();
  }

  const_reverse_iterator rbegin() const noexcept {
    return entries.rbegin();
  }
  const_reverse_iterator rend() const noexcept {
    return entries.rend() - static_cast<container_t::difference_type>(head_idx);
  }
  const_reverse_iterator crbegin() const noexcept {
    return rbegin();
  }
  const_reverse_iterator crend() const noexcept {
    return rend();
  }

  template <typename Func>
  void scan_log_after(const eversion_t& bound, Func&& f) const {
    auto iter = crbegin();
    const auto r_end = crend();
    while (iter != r_end && iter->version > bound) {
      ++iter;
    }
    for (auto fwd = iter.base(), fwd_end = cend(); fwd != fwd_end; ++fwd) {
      f(*fwd);
    }
  }

  bool get_request(
    const osd_reqid_t& r,
    eversion_t* version,
    version_t* user_version,
    int* return_code,
    std::vector<pg_log_op_return_item_t>* op_returns) const
  {
    ceph_assert(version);
    ceph_assert(user_version);
    ceph_assert(return_code);
    bool has_extra = false;
    for (auto it = crbegin(), r_end = crend(); it != r_end; ++it) {
      const auto& e = *it;
      if (!e.extra_reqids.empty()) {
        has_extra = true;
      }
      if (e.reqid_is_indexed() && e.reqid == r) {
        *version = e.version;
        *user_version = e.user_version;
        *return_code = e.return_code;
        if (op_returns) {
          *op_returns = e.op_returns;
        }
        return true;
      }
    }
    if (!has_extra) {
      return false;
    }
    for (auto it = cbegin(), f_end = cend(); it != f_end; ++it) {
      const auto& e = *it;
      uint32_t idx = 0;
      for (const auto& extra : e.extra_reqids) {
        if (extra.first == r) {
          *version = e.version;
          *user_version = extra.second;
          *return_code = e.return_code;
          if (op_returns) {
            *op_returns = e.op_returns;
          }
          if (*return_code >= 0) {
            auto rc_it = e.extra_reqid_return_codes.find(idx);
            if (rc_it != e.extra_reqid_return_codes.end()) {
              *return_code = rc_it->second;
            }
          }
          return true;
        }
        ++idx;
      }
    }
    return false;
  }

private:
  template <typename Entry>
  void add_impl(Entry&& e) {
    ceph_assert(e.version > head);
    ceph_assert(head.version == 0 || e.version.version > head.version);
    head = e.version;
    if (head_idx > 0 && entries.size() >= entries.capacity()) {
      entries.erase(entries.begin(), entries.begin() + head_idx);
      head_idx = 0;
    }
    entries.push_back(std::forward<Entry>(e));
  }

  container_t entries;
  std::size_t head_idx = 0;
  eversion_t head;
  eversion_t tail;
};

} // namespace crimson::osd
