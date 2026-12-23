// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sys/mman.h>
#include <memory>
#include <string.h>

#include <fmt/ostream.h>

#include "include/buffer.h"

#include "crimson/common/fixed_kv_node_layout.h"
#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/cached_extent.h"

#include "crimson/os/seastore/btree/btree_types.h"
#include "crimson/os/seastore/btree/fixed_kv_btree.h"
#include "crimson/os/seastore/btree/fixed_kv_node.h"

namespace crimson::os::seastore {
class LogicalChildNode;
}

namespace crimson::os::seastore::lba {
struct LBALeafNode;
}

// declared ahead of the struct so the consteval {fmt} check sees it from
// LBALeafNode's own inline logging methods.
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::lba::LBALeafNode> : fmt::ostream_formatter {};
#endif

namespace crimson::os::seastore::lba {

using LBANode = FixedKVNode<laddr_t>;

class BtreeLBAMapping;
class BtreeLBAManager;

constexpr size_t LBA_BLOCK_SIZE = 4096;

using lba_node_meta_t = fixed_kv_node_meta_t<laddr_t>;

using lba_node_meta_le_t = fixed_kv_node_meta_le_t<laddr_le_t>;

/**
 * LBAInternalNode
 *
 * Abstracts operations on and layout of internal nodes for the
 * LBA Tree.
 *
 * Layout (4KiB):
 *   checksum   : ceph_le32[1]               4B
 *   size       : ceph_le32[1]               4B
 *   meta       : lba_node_meta_le_t[1]      36B
 *   keys       : laddr_le_t[CAPACITY]       (168*16)B
 *   values     : paddr_le_t[CAPACITY]       (168*8)B
 *                                           = 4076B

 * TODO: make the above capacity calculation part of FixedKVNodeLayout
 * TODO: the above alignment probably isn't portable without further work
 */
constexpr size_t INTERNAL_NODE_CAPACITY = 168;
struct LBAInternalNode
  : FixedKVInternalNode<
      INTERNAL_NODE_CAPACITY,
      laddr_t, laddr_le_t,
      LBA_BLOCK_SIZE,
      LBAInternalNode> {
  static_assert(
    check_capacity(LBA_BLOCK_SIZE),
    "INTERNAL_NODE_CAPACITY doesn't fit in LBA_BLOCK_SIZE");
  using Ref = TCachedExtentRef<LBAInternalNode>;
  using internal_iterator_t = const_iterator;
  using key_type = laddr_t;
  template <typename... T>
  LBAInternalNode(T&&... t) :
    FixedKVInternalNode(std::forward<T>(t)...) {}
  static constexpr uint32_t CHILD_VEC_UNIT = 0;

  static constexpr extent_types_t TYPE = extent_types_t::LADDR_INTERNAL;

  extent_types_t get_type() const final {
    return TYPE;
  }
};
using LBAInternalNodeRef = LBAInternalNode::Ref;

/**
 * LBALeafNode
 *
 * Abstracts operations on and layout of leaf nodes for the
 * LBA Tree.
 *
 * Layout (4KiB):
 *   checksum   : ceph_le32[1]                4B
 *   size       : ceph_le32[1]                4B
 *   meta       : lba_node_meta_le_t[1]       36B
 *   keys       : laddr_le_t[CAPACITY]        (88*16)B
 *   values     : lba_map_val_le_t[CAPACITY]  (88*30)B
 *                                            = 4092B
 *
 * TODO: update FixedKVNodeLayout to handle the above calculation
 * TODO: the above alignment probably isn't portable without further work
 */
constexpr size_t LEAF_NODE_CAPACITY = 88;

struct LBALeafNode
  : FixedKVLeafNode<
      LEAF_NODE_CAPACITY,
      laddr_t, laddr_le_t,
      lba_map_val_t, lba_map_val_le_t,
      LBA_BLOCK_SIZE,
      LBAInternalNode,
      LBALeafNode>,
    ParentNode<LBALeafNode, laddr_t> {
  static_assert(
    check_capacity(LBA_BLOCK_SIZE),
    "LEAF_NODE_CAPACITY doesn't fit in LBA_BLOCK_SIZE");
  using Ref = TCachedExtentRef<LBALeafNode>;
  using parent_type_t = FixedKVLeafNode<
			  LEAF_NODE_CAPACITY,
			  laddr_t, laddr_le_t,
			  lba_map_val_t, lba_map_val_le_t,
			  LBA_BLOCK_SIZE,
			  LBAInternalNode,
			  LBALeafNode>;
  using internal_const_iterator_t =
    typename parent_type_t::node_layout_t::const_iterator;
  using internal_iterator_t =
    typename parent_type_t::node_layout_t::iterator;
  using key_type = laddr_t;
  using parent_node_t = ParentNode<LBALeafNode, laddr_t>;
  using child_t = LogicalChildNode;
  static constexpr uint32_t CHILD_VEC_UNIT = 0;
  LBALeafNode(ceph::bufferptr &&ptr)
    : parent_type_t(std::move(ptr)),
      parent_node_t(LEAF_NODE_CAPACITY) {}
  explicit LBALeafNode(extent_len_t length)
    : parent_type_t(length),
      parent_node_t(LEAF_NODE_CAPACITY) {}
  LBALeafNode(const LBALeafNode &rhs)
    : parent_type_t(rhs),
      parent_node_t(rhs) {}

  static constexpr extent_types_t TYPE = extent_types_t::LADDR_LEAF;

  void update(
    internal_const_iterator_t iter,
    lba_map_val_t val,
    modification_t mod) final;

  internal_const_iterator_t insert(
    internal_const_iterator_t iter,
    laddr_t addr,
    lba_map_val_t val) final;

  void replace(
    internal_const_iterator_t iter,
    laddr_t pivot,
    lba_map_val_t val) {
    LOG_PREFIX(FixedKVInternalNode::replace);
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, old key {}, key {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      iter.get_key(),
      pivot);
    this->on_modify();
    return this->journal_replace(
      iter,
      pivot,
      std::move(val),
      maybe_get_delta_buffer());
  }

  void remove(internal_const_iterator_t iter) final {
    LOG_PREFIX(LBALeafNode::remove);
    assert(this->t != nullptr);
    SUBTRACE(seastore_fixedkv_tree, "trans.{}, pos {}, key {}",
      this->t->get_trans_id(),
      iter.get_offset(),
      iter.get_key());
    assert(iter != this->end());
    this->on_modify();
    this->remove_child_ptr(iter.get_offset());
    return this->journal_remove(
      iter,
      this->maybe_get_delta_buffer());
  }

  // See LBAInternalNode, same concept
  void resolve_relative_addrs(paddr_t base) final;
  void node_resolve_vals(
    internal_iterator_t from,
    internal_iterator_t to) const final
  {
    if (this->is_initial_pending()) {
      for (auto i = from; i != to; ++i) {
	auto val = i->get_val();
	if (val.pladdr.is_paddr()
	    && val.pladdr.get_paddr().is_relative()) {
	  assert(val.pladdr.get_paddr().is_block_relative());
	  val.pladdr = this->get_paddr().add_relative(val.pladdr.get_paddr());
	  i->set_val(val);
	}
      }
    }
  }
  void node_unresolve_vals(
    internal_iterator_t from,
    internal_iterator_t to) const final
  {
    if (this->is_initial_pending()) {
      for (auto i = from; i != to; ++i) {
	auto val = i->get_val();
	if (val.pladdr.is_paddr()
	    && val.pladdr.get_paddr().is_relative()) {
	  assert(val.pladdr.get_paddr().is_record_relative());
	  val.pladdr = val.pladdr.get_paddr().block_relative_to(this->get_paddr());
	  i->set_val(val);
	}
      }
    }
  }

  extent_types_t get_type() const final {
    return TYPE;
  }

  void do_on_rewrite(Transaction &t, CachedExtent &extent) final {
    this->parent_node_t::on_rewrite(t, static_cast<LBALeafNode&>(extent));
  }

  void do_on_replace_prior() final {
    this->parent_node_t::on_replace_prior();
  }

  void do_prepare_commit() final {
    this->parent_node_t::prepare_commit();
  }

  bool is_child_stable(
    op_context_t c,
    uint16_t pos,
    laddr_t key) const {
    return parent_node_t::is_child_stable(c.trans, c.cache, pos, key);
  }
  bool is_child_data_stable(
    op_context_t c,
    uint16_t pos,
    laddr_t key) const {
    return parent_node_t::is_child_stable(c.trans, c.cache, pos, key, true);
  }
  bool is_child_initial_pending(
    op_context_t c,
    uint16_t pos,
    laddr_t key) const {
    return parent_node_t::is_child_initial_pending(
      c.trans, c.cache, pos, key);
  }

  void on_split(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->split_child_ptrs(t, left, right);
  }
  void adjust_copy_src_dest_on_split(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->parent_node_t::adjust_copy_src_dest_on_split(t, left, right);
  }

  void on_merge(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->merge_child_ptrs(t, left, right);
  }
  void adjust_copy_src_dest_on_merge(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right) final {
    this->parent_node_t::adjust_copy_src_dest_on_merge(t, left, right);
  }

  void on_balance(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right,
    uint32_t pivot_idx,
    LBALeafNode &replacement_left,
    LBALeafNode &replacement_right) final {
    // We should do full merge if pivot_idx == right.get_size().
    ceph_assert(pivot_idx != right.get_size());
    this->balance_child_ptrs(
      t, left, right, pivot_idx, replacement_left, replacement_right);
  }
  void adjust_copy_src_dest_on_balance(
    Transaction &t,
    LBALeafNode &left,
    LBALeafNode &right,
    uint32_t pivot_idx,
    LBALeafNode &replacement_left,
    LBALeafNode &replacement_right) final {
    this->parent_node_t::adjust_copy_src_dest_on_balance(
      t, left, right, pivot_idx, replacement_left, replacement_right);
  }

  CachedExtentRef duplicate_for_write(Transaction&) final {
    return CachedExtentRef(new LBALeafNode(*this));
  }

  std::ostream &print_detail(std::ostream &out) const final;

  // Hands what a rewrite has changed in this leaf over to pending_version. old
  // is the content before the rewrite, it has the same keys.
  std::map<laddr_t, lba_map_val_t> merge_content_to(
    Transaction &t,
    const node_layout_t &old,
    LBALeafNode &pending_version,
    iterator &iter)
  {
    LOG_PREFIX(LBALeafNode::merge_content_to);
    SUBTRACET(seastore_lba, "merging with {}", t, pending_version);
    std::map<laddr_t, lba_map_val_t> modified;
    auto it = pending_version.begin();
    while (it != pending_version.end() && iter != this->end()) {
      const auto &v1 = iter->get_val();
      if (v1.pladdr.is_laddr() ||
          v1.pladdr.get_paddr().is_zero()) {
        iter++;
        continue;
      }
      const auto &v2 = it->get_val();
      if (v2.pladdr.is_laddr() || v2.pladdr.get_paddr().is_zero()) {
        it++;
        continue;
      }
      auto child = pending_version.children[it->get_offset()];
      if (unlikely(is_reserved_ptr(child))) {
        SUBERRORT(seastore_lba, "unexpected reserved ptr for {}, {}",
          t, it->get_key(), pending_version);
        ceph_abort();
      }
      if (is_valid_child_ptr(child)) {
        if (// skip the ones that the pending version is also modifying.
           // EXIST_MUTATION_PENDING ones are still part of the stable extent.
           (child->_is_mutable() && !child->_is_exist_mutation_pending()) ||
           child->_is_pending_io() ||
           // EXIST_CLEAN extents created by DEMOTE transactions also
           // updates their paddrs, so they should also be skpped.
           (pending_version.t->get_src() == transaction_type_t::DEMOTE)) {
          SUBTRACET(seastore_lba, "skipping {}~{}", t, it->get_key(), it->get_val());
          it++;
          continue;
        } else {
          assert(child->_is_exist_clean() ||
                 child->_is_exist_mutation_pending() ||
                 // a pending child might have been invalidated and
                 // its corresponding mapping has not been removed
                 !child->_is_valid());
        }
      }
      SUBTRACET(seastore_lba, "examing v2: {}~{}, v1: {}~{}",
        t, it->get_key(), it->get_val(), iter->get_key(), iter->get_val());
      auto pending_key = it->get_key();
      auto stable_key = iter->get_key();
      auto stable_end = stable_key + v1.len;
      if (pending_key < stable_end && pending_key >= stable_key) {
        auto off = pending_key.get_byte_distance<extent_len_t>(stable_key);
        auto old_iter = old.iter_idx(iter->get_offset());
        assert(old_iter->get_key() == stable_key);
        const auto v0 = old_iter->get_val();
        if (is_valid_child_ptr(child) &&
            v2.pladdr.get_paddr() != v0.pladdr.get_paddr() + off) {
          // An extent that was moved here. If it is the rewritten one, see
          // BtreeLBAManager::update_paddr_sync()
          it++;
          continue;
        }
        auto pending_end = pending_key + v2.len;
        assert(pending_end <= stable_end);
        if (pending_key != stable_key) {
          assert(is_valid_child_ptr(child));
          assert(child->_is_exist_clean() ||
                 child->_is_exist_mutation_pending() ||
                 !child->_is_valid());
        }
        // Only take what t has changed. If the pending version belongs to a
        // rewrite too, it may have changed the rest itself, e.g. the checksum
        // of an extent that it rewrites inplace.
        auto m_v2 = v2;
        if (v1.pladdr != v0.pladdr) {
          m_v2.pladdr = v1.pladdr.get_paddr() + off;
        }
        if (v1.shadow_paddr != v0.shadow_paddr) {
          m_v2.shadow_paddr = v1.shadow_paddr == P_ADDR_NULL
            ? P_ADDR_NULL
            : v1.shadow_paddr + off;
        }
        if (v1.checksum != v0.checksum &&
            // exclude the mappings whose children are EXIST_* ones
            !is_valid_child_ptr(child)) {
          m_v2.checksum = v1.checksum;
        }
        if (m_v2 != v2) {
          SUBTRACET(seastore_lba, "merging to {}, {} -> {}",
            t, pending_version, v2, m_v2);
          it->set_val(m_v2);
          auto [_it, inserted] = modified.emplace(it->get_key(), m_v2);
          ceph_assert(inserted);
        }
        it++;
        if (pending_end == stable_end) {
          iter++;
        }
      } else if (pending_key > stable_key) {
        iter++;
      } else {
        it++;
      }
    }
    if (pending_version.is_initial_pending() &&
        pending_version.get_last_committed_crc()) {
      // if pending_version has already calculated its crc,
      // calculate it again and keep the on-page checksum in sync.
      auto crc = pending_version.calc_crc32c();
      pending_version.set_last_committed_crc(crc);
      pending_version.update_in_extent_chksum_field(crc);
    }
    return modified;
  }

  template <template <typename...> typename Container, typename... T>
  void merge_content_to(
    Transaction &t,
    const node_layout_t &old,
    Container<T...> &container)
  {
    auto iter = this->begin();
    for (auto &copy_dest : container) {
      auto &pending_version = static_cast<LBALeafNode&>(*copy_dest);
      std::ignore = this->merge_content_to(t, old, pending_version, iter);
    }
  }

  void merge_content_to_pending_versions(
    Transaction &t,
    const node_layout_t &old)
  {
    this->for_each_copy_dest_set(t, [this, &t, &old](auto &copy_dests) {
#ifndef NDEBUG
      for (auto &copy_dest : copy_dests.dests_by_key) {
        auto &pending_version = static_cast<LBALeafNode&>(*copy_dest);
        assert(pending_version.is_pending());
      }
#endif
      this->merge_content_to(t, old, copy_dests.dests_by_key);
    });
  }

  template <typename Func>
  void adjust_delta(Func &&f) {
    ceph_assert(this->is_mutation_pending());
    this->delta_buffer.for_each(std::forward<Func>(f));
  }
};
using LBALeafNodeRef = TCachedExtentRef<LBALeafNode>;

struct LBACursor : BtreeCursor<laddr_t, lba::lba_map_val_t, LBALeafNode> {
  using Base = BtreeCursor<laddr_t, lba::lba_map_val_t, LBALeafNode>;
  using Base::BtreeCursor;
  bool is_indirect() const {
    assert(is_viewable());
    return !is_end() && iter.get_val().pladdr.is_laddr();
  }
  bool is_direct() const {
    assert(is_viewable());
    return !is_end() && iter.get_val().pladdr.is_paddr();
  }
  laddr_t get_laddr() const {
    return key;
  }
  paddr_t get_paddr() const {
    assert(is_viewable());
    assert(!is_indirect());
    assert(!is_end());
    auto ret = iter.get_val().pladdr.get_paddr();
    return ret.maybe_relative_to(parent->get_paddr());
  }
  laddr_t get_intermediate_key() const {
    assert(is_viewable());
    assert(is_indirect());
    assert(!is_end());
    if (likely(!hobject_t::is_temp_pool(get_key().get_pool()))) {
      return iter.get_val().pladdr.build_laddr(key);
    } else {
      auto k = key;
      k.set_pool(hobject_t::POOL_TEMP_START - key.get_pool());
      return iter.get_val().pladdr.build_laddr(k);
    }
  }
  checksum_t get_checksum() const {
    assert(is_viewable());
    assert(!is_end());
    return iter.get_val().checksum;
  }
  bool contains(laddr_t laddr) const {
    assert(is_viewable());
    return get_laddr() <= laddr && get_laddr() + get_length() > laddr;
  }
  extent_ref_count_t get_refcount() const {
    assert(is_viewable());
    assert(!is_end());
    return iter.get_val().refcount;
  }

  extent_types_t get_extent_type() const {
    assert(iter.get_val().type != extent_types_t::NONE);
    assert(is_viewable());
    assert(!is_end());
    assert(iter.get_val().type != extent_types_t::NONE);
    return iter.get_val().type;
  }

  bool has_shadow_paddr() const {
    return iter.get_val().shadow_paddr != P_ADDR_NULL;
  }

  paddr_t get_shadow_paddr() const {
    assert(has_shadow_paddr());
    return iter.get_val().shadow_paddr;
  }

  base_iertr::future<> refresh();
private:

  pladdr_t get_pladdr() const {
    return std::move(iter.get_val().pladdr);
  }
  friend class BtreeLBAManager;
};
using LBACursorRef = boost::intrusive_ptr<LBACursor>;

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::lba::lba_node_meta_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::lba::LBAInternalNode> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::lba::LBACursor> : fmt::ostream_formatter {};
#endif
