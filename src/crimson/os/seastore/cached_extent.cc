// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/transaction.h"

#include "crimson/common/log.h"

#include "crimson/os/seastore/btree/fixed_kv_node.h"
#include "crimson/os/seastore/lba_mapping.h"
#include "crimson/os/seastore/logical_child_node.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore_tm);
  }
}

SET_SUBSYS(seastore_cache);

namespace crimson::os::seastore {

#ifdef DEBUG_CACHED_EXTENT_REF

void intrusive_ptr_add_ref(CachedExtent *ptr)
{
  intrusive_ptr_add_ref(
    static_cast<boost::intrusive_ref_counter<
    CachedExtent,
    boost::thread_unsafe_counter>*>(ptr));
    logger().debug("intrusive_ptr_add_ref: {}", *ptr);
}

void intrusive_ptr_release(CachedExtent *ptr)
{
  logger().debug("intrusive_ptr_release: {}", *ptr);
  intrusive_ptr_release(
    static_cast<boost::intrusive_ref_counter<
    CachedExtent,
    boost::thread_unsafe_counter>*>(ptr));
}

#endif

std::ostream &operator<<(std::ostream &out, CachedExtent::extent_state_t state)
{
  switch (state) {
  case CachedExtent::extent_state_t::INITIAL_WRITE_PENDING:
    return out << "INITIAL_WRITE_PENDING";
  case CachedExtent::extent_state_t::MUTATION_PENDING:
    return out << "MUTATION_PENDING";
  case CachedExtent::extent_state_t::CLEAN:
    return out << "CLEAN";
  case CachedExtent::extent_state_t::DIRTY:
    return out << "DIRTY";
  case CachedExtent::extent_state_t::EXIST_CLEAN:
    return out << "EXIST_CLEAN";
  case CachedExtent::extent_state_t::EXIST_MUTATION_PENDING:
    return out << "EXIST_MUTATION_PENDING";
  case CachedExtent::extent_state_t::INVALID:
    return out << "INVALID";
  default:
    return out << "UNKNOWN";
  }
}

std::ostream &operator<<(std::ostream &out, const extent_pin_state_t &s) {
  switch (s) {
  case extent_pin_state_t::Fresh:
    return out << "Fresh";
  case extent_pin_state_t::PendingPromote:
    return out << "PendingPromote";
  case extent_pin_state_t::Promoting:
    return out << "Promoting";
  case extent_pin_state_t::WarmIn:
    return out << "WarmIn";
  case extent_pin_state_t::Hot:
    return out << "Hot";
  case extent_pin_state_t::Max:
    return out << "Max";
  default:
    __builtin_unreachable();
    return out;
  }
}

std::ostream &operator<<(std::ostream &out, const CachedExtent &ext)
{
  return ext.print(out);
}

trans_spec_view_t::trans_spec_view_t(
  Transaction &t) : t(&t) {}

bool trans_spec_view_t::cmp_t::operator()(
  const trans_spec_view_t &lhs,
  const trans_spec_view_t &rhs) const
{
  transaction_id_t l = ((lhs.t == nullptr) ? 0 : lhs.t->get_trans_id());
  transaction_id_t r = ((rhs.t == nullptr) ? 0 : rhs.t->get_trans_id());
  return l < r;
}

bool trans_spec_view_t::cmp_t::operator()(
  const transaction_id_t &lhs,
  const trans_spec_view_t &rhs) const
{
  transaction_id_t r = ((rhs.t == nullptr) ? 0 : rhs.t->get_trans_id());
  return lhs < r;
}

bool trans_spec_view_t::cmp_t::operator()(
  const trans_spec_view_t &lhs,
  const transaction_id_t &rhs) const
{
  transaction_id_t l = ((lhs.t == nullptr) ? 0 : lhs.t->get_trans_id());
  return l < rhs;
}

CachedExtent::~CachedExtent()
{
  if (parent_index) {
    assert(is_linked_to_index());
    parent_index->erase(*this);
  }
}
CachedExtent* CachedExtent::maybe_get_transactional_view(Transaction &t) {
  if (t.is_weak()) {
    return this;
  }

  auto tid = t.get_trans_id();
  if (is_pending()) {
    ceph_assert(is_pending_in_trans(tid));
    return this;
  }

  if (!mutation_pending_extents.empty()) {
    auto it = mutation_pending_extents.find(tid, trans_spec_view_t::cmp_t());
    if (it != mutation_pending_extents.end()) {
      return (CachedExtent*)&(*it);
    }
  }

  if (!retired_transactions.empty()) {
    auto it = retired_transactions.find(tid, trans_spec_view_t::cmp_t());
    if (it != retired_transactions.end()) {
      return nullptr;
    }
  }

  return this;
}

bool CachedExtent::is_pending_in_trans(transaction_id_t id) const {
  auto trans_id = ((t == nullptr) ? 0 : t->get_trans_id());
  return is_pending() && trans_id == id;
}

std::ostream &CachedExtent::print(std::ostream &out) const {
  std::string prior_poffset_str = prior_poffset
    ? fmt::format("{}", *prior_poffset)
    : "nullopt";
  out << "CachedExtent(addr=" << this
      << ", type=" << get_type()
      << ", trans=" << ((t == nullptr) ? 0 : t->get_trans_id())
      << ", version=" << version
      << ", dirty_from=" << dirty_from
      << ", modify_time=" << sea_time_point_printer_t{modify_time}
      << ", paddr=" << get_paddr()
      << ", prior_paddr=" << prior_poffset_str
      << std::hex << ", length=0x" << get_length()
      << ", loaded=0x" << get_loaded_length() << std::dec
      << ", state=" << state
      << ", pin_state=" << pin_state
      << ", last_committed_crc=" << last_committed_crc
      << (is_unreadable() ? ", UNREADABLE" : is_damaged() ? ", DAMAGED" : "")
      << ", refcount=" << use_count()
      << ", user_hint=" << user_hint
      << ", write_policy=" << write_policy
      << ", rewrite_gen=" << rewrite_gen_printer_t{rewrite_generation}
      << ", pending_io=";
  if (is_pending_io()) {
    out << io_wait->from_state;
  } else {
    out << "N/A";
  }
  if (is_valid() && is_fully_loaded() && !is_stable_clean_pending()) {
    print_detail(out);
  }
  return out << ")";
}

std::ostream &LogicalCachedExtent::print_detail(std::ostream &out) const
{
  out << ", laddr=" << laddr
      << ", seen=" << seen_by_users;
  return print_detail_l(out);
}

void CachedExtent::set_invalid(Transaction &t) {
  state = extent_state_t::INVALID;
  if (trans_view_hook.is_linked()) {
    trans_view_hook.unlink();
  }
  on_invalidated(t);
}

std::pair<bool, CachedExtent::viewable_state_t>
CachedExtent::is_viewable_by_trans(Transaction &t) {
  ceph_assert(is_valid());

  auto trans_id = t.get_trans_id();
  if (is_pending()) {
    ceph_assert(is_pending_in_trans(trans_id));
    return std::make_pair(true, viewable_state_t::pending);
  }

  // shared by multiple transactions
  assert(t.is_in_read_set(this));
  assert(is_stable_ready());

  auto cmp = trans_spec_view_t::cmp_t();
  if (mutation_pending_extents.find(trans_id, cmp) !=
      mutation_pending_extents.end()) {
    return std::make_pair(false, viewable_state_t::stable_become_pending);
  }

  if (retired_transactions.find(trans_id, cmp) !=
      retired_transactions.end()) {
    assert(t.is_stable_extent_retired(get_paddr(), get_length()));
    return std::make_pair(false, viewable_state_t::stable_become_retired);
  }

  return std::make_pair(true, viewable_state_t::stable);
}

std::ostream &operator<<(
  std::ostream &out,
  CachedExtent::viewable_state_t state)
{
  switch(state) {
  case CachedExtent::viewable_state_t::stable:
    return out << "stable";
  case CachedExtent::viewable_state_t::pending:
    return out << "pending";
  case CachedExtent::viewable_state_t::stable_become_retired:
    return out << "stable_become_retired";
  case CachedExtent::viewable_state_t::stable_become_pending:
    return out << "stable_become_pending";
  default:
    __builtin_unreachable();
  }
}

bool BufferSpace::is_range_loaded(extent_len_t offset, extent_len_t length) const
{
  assert(length > 0);
  auto i = buffer_map.upper_bound(offset);
  if (i == buffer_map.begin()) {
    return false;
  }
  --i;
  auto& [i_offset, i_bl] = *i;
  assert(offset >= i_offset);
  assert(i_bl.length() > 0);
  if (offset + length > i_offset + i_bl.length()) {
    return false;
  } else {
    return true;
  }
}

ceph::bufferlist BufferSpace::get_buffer(extent_len_t offset, extent_len_t length) const
{
  assert(length > 0);
  auto i = buffer_map.upper_bound(offset);
  assert(i != buffer_map.begin());
  --i;
  auto& [i_offset, i_bl] = *i;
  assert(offset >= i_offset);
  assert(i_bl.length() > 0);
  assert(offset + length <= i_offset + i_bl.length());
  ceph::bufferlist res;
  res.substr_of(i_bl, offset - i_offset, length);
  return res;
}

load_ranges_t BufferSpace::load_ranges(extent_len_t offset, extent_len_t length)
{
  assert(length > 0);
  load_ranges_t ret;
  auto next = buffer_map.upper_bound(offset);

  // must be assigned for the main-loop
  map_t::iterator previous;
  extent_len_t range_offset;
  extent_len_t range_length;

  // returns whether to proceed main-loop or not
  auto f_merge_next_check_hole = [this, &next, &range_offset, &range_length](
      ceph::bufferlist& previous_bl,
      extent_len_t hole_length,
      extent_len_t next_offset,
      const ceph::bufferlist& next_bl) {
    range_length -= hole_length;
    previous_bl.append(next_bl);
    if (range_length <= next_bl.length()) {
      // "next" end includes or beyonds the range
      buffer_map.erase(next);
      return false;
    } else {
      range_offset = next_offset + next_bl.length();
      range_length -= next_bl.length();
      // erase next should destruct next_bl
      next = buffer_map.erase(next);
      return true;
    }
  };

  // returns whether to proceed main-loop or not
  auto f_prepare_without_merge_previous = [
      this, offset, length,
      &ret, &previous, &next, &range_length,
      &f_merge_next_check_hole]() {
    if (next == buffer_map.end()) {
      // "next" reaches end,
      // range has no "next" to merge
      create_hole_insert_map(ret, offset, length, next);
      return false;
    }
    // "next" is valid
    auto& [n_offset, n_bl] = *next;
    // next is from upper_bound()
    assert(offset < n_offset);
    extent_len_t hole_length = n_offset - offset;
    if (length < hole_length) {
      // "next" is beyond the range end,
      // range has no "next" to merge
      create_hole_insert_map(ret, offset, length, next);
      return false;
    }
    // length >= hole_length
    // insert hole as "previous"
    previous = create_hole_insert_map(ret, offset, hole_length, next);
    auto& p_bl = previous->second;
    range_length = length;
    return f_merge_next_check_hole(p_bl, hole_length, n_offset, n_bl);
  };

  /*
   * prepare main-loop
   */
  if (next == buffer_map.begin()) {
    // "previous" is invalid
    if (!f_prepare_without_merge_previous()) {
      return ret;
    }
  } else {
    // "previous" is valid
    previous = std::prev(next);
    auto& [p_offset, p_bl] = *previous;
    assert(offset >= p_offset);
    extent_len_t p_end = p_offset + p_bl.length();
    if (offset <= p_end) {
      // "previous" is adjacent or overlaps the range
      range_offset = p_end;
      assert(offset + length > p_end);
      range_length = offset + length - p_end;
      // start the main-loop (merge "previous")
    } else {
      // "previous" is not adjacent to the range
      // range and buffer_map should not overlap
      assert(offset > p_end);
      if (!f_prepare_without_merge_previous()) {
        return ret;
      }
    }
  }

  /*
   * main-loop: merge the range with "previous" and look at "next"
   *
   * "previous": the previous buffer_map entry, must be valid, must be mergable
   * "next": the next buffer_map entry, maybe end, maybe mergable
   * range_offset/length: the current range right after "previous"
   */
  assert(std::next(previous) == next);
  auto& [p_offset, p_bl] = *previous;
  assert(range_offset == p_offset + p_bl.length());
  assert(range_length > 0);
  while (next != buffer_map.end()) {
    auto& [n_offset, n_bl] = *next;
    assert(range_offset < n_offset);
    extent_len_t hole_length = n_offset - range_offset;
    if (range_length < hole_length) {
      // "next" offset is beyond the range end
      break;
    }
    // range_length >= hole_length
    create_hole_append_bl(ret, p_bl, range_offset, hole_length);
    if (!f_merge_next_check_hole(p_bl, hole_length, n_offset, n_bl)) {
      return ret;
    }
    assert(std::next(previous) == next);
    assert(range_offset == p_offset + p_bl.length());
    assert(range_length > 0);
  }
  // range has no "next" to merge:
  // 1. "next" reaches end
  // 2. "next" offset is beyond the range end
  create_hole_append_bl(ret, p_bl, range_offset, range_length);
  return ret;
}

ceph::bufferptr BufferSpace::to_full_ptr(extent_len_t length)
{
  assert(length > 0);
  assert(buffer_map.size() == 1);
  auto it = buffer_map.begin();
  auto& [i_off, i_buf] = *it;
  assert(i_off == 0);
  if (!i_buf.is_contiguous()) {
    // Rebuild into a single page-aligned (DMA-capable under SPDK) buffer;
    // also see create_extent_ptr_rand().
    bufferlist new_bl;
    new_bl.append(ceph::bufferptr(alloc_dma_or_page_aligned(length)));
    i_buf.begin().copy(length, new_bl.c_str());
    i_buf = std::move(new_bl);
  }
  assert(i_buf.get_num_buffers() == 1);
  ceph::bufferptr ptr(i_buf.front());
  assert(ptr.is_page_aligned());
  assert(ptr.length() == length);
  buffer_map.clear();
  return ptr;
}

void ExtentCommitter::sync_version() {
  assert(extent.prior_instance);
  auto &prior = *extent.prior_instance;
  for (auto &mext : prior.mutation_pending_extents) {
    auto &mextent = static_cast<CachedExtent&>(mext);
    mextent.version = extent.version + 1;
  }
}

void ExtentCommitter::sync_dirty_from() {
  assert(extent.prior_instance);
  auto &prior = *extent.prior_instance;
  for (auto &mext : prior.mutation_pending_extents) {
    auto &mextent = static_cast<CachedExtent&>(mext);
    assert(mextent.dirty_from < extent.dirty_from ||
      mextent.dirty_from == JOURNAL_SEQ_NULL);
    mextent.dirty_from = extent.dirty_from;
  }
}

void ExtentCommitter::sync_checksum() {
  assert(extent.prior_instance);
  auto &prior = *extent.prior_instance;
  for (auto &mext : prior.mutation_pending_extents) {
    auto &mextent = static_cast<CachedExtent&>(mext);
    mextent.set_last_committed_crc(extent.last_committed_crc);
  }
}

void ExtentCommitter::commit_data() {
  assert(extent.prior_instance);
  // extent and its prior are sharing the same bptr content
  auto &prior = *extent.prior_instance;
  auto old_bptr = prior.get_bptr();
  prior.set_bptr(extent.get_bptr());
  prior.on_data_commit();
  _share_prior_data_to_mutations(old_bptr);
  _share_prior_data_to_pending_versions(old_bptr);
}

void ExtentCommitter::commit_state() {
  LOG_PREFIX(CachedExtent::commit_state_to_prior);
  assert(extent.prior_instance);
  SUBTRACET(seastore_cache, "{} prior={}",
    t, extent, *extent.prior_instance);
  auto &prior = *extent.prior_instance;
  prior.t = extent.t;
  prior.modify_time = extent.modify_time;
  prior.last_committed_crc = extent.last_committed_crc;
  prior.dirty_from = extent.dirty_from;
  prior.length = extent.length;
  // XXX: at present, zero loaded_length extents here
  // must have been created by promoting/demoting them.
  if (likely(extent.loaded_length != 0)) {
    assert(prior.loaded_length == extent.loaded_length);
    prior.buffer_space = std::move(extent.buffer_space);
  }
  // XXX: We can go ahead and change the prior's version because
  // transactions don't hold a local view of the version field,
  // unlike FixedKVLeafNode::modifications
  prior.version = extent.version;
  prior.user_hint = extent.user_hint;
  prior.rewrite_generation = extent.rewrite_generation;
  prior.state = extent.state;
  extent.on_state_commit();
}

void ExtentCommitter::maybe_sync_copied_lba_key() {
  ceph_assert(extent.is_logical());
  auto &lextent = static_cast<LogicalChildNode&>(extent);
  auto &prior = *extent.prior_instance;
  for (auto &item : prior.read_transactions) {
    switch (t.get_src()) {
    case transaction_type_t::PROMOTE:
      {
        auto &shadow = *lextent.get_shadow();
        item.t->maybe_sync_copied_lba_key(
          lextent.get_laddr(),
          lextent.get_length(),
          lextent.get_paddr(),
          shadow.get_paddr());
        break;
      }
    case transaction_type_t::DEMOTE:
      item.t->maybe_sync_copied_lba_key(
        lextent.get_laddr(),
        lextent.get_length(),
        lextent.get_paddr(),
        P_ADDR_NULL);
      break;
    default:
      item.t->maybe_sync_copied_lba_key(
        lextent.get_laddr(),
        lextent.get_length(),
        lextent.get_paddr(),
        std::nullopt);
      break;
    }
  }
}

void ExtentCommitter::commit_and_share_paddr() {
  auto &prior = *extent.prior_instance;
  auto old_paddr = prior.get_prior_paddr_and_reset();
  if (prior.get_paddr() == extent.get_paddr()) {
    return;
  }
  if (prior.read_transactions.empty()) {
    prior.set_paddr(extent.get_paddr());
    return;
  }
  // The transactions keep their extents sorted by paddr, so all of them must
  // take the prior out before its paddr changes.
  std::vector<bool> retired_by_trans;
  for (auto &item : prior.read_transactions) {
    auto [removed, retired] = item.t->pre_stable_extent_paddr_mod(item);
    retired_by_trans.push_back(retired);
  }
  prior.set_paddr(extent.get_paddr());
  auto retired = retired_by_trans.begin();
  for (auto &item : prior.read_transactions) {
    item.t->post_stable_extent_paddr_mod(item, *retired);
    ++retired;
    item.t->maybe_update_pending_paddr(
      old_paddr, extent.get_paddr(), extent.get_length());
  }
}

void ExtentCommitter::_share_prior_data_to_mutations(
  ceph::bufferptr &old_bptr)
{
  LOG_PREFIX(ExtentCommitter::_share_prior_data_to_mutations);
  ceph_assert(is_lba_backref_node(extent.get_type()));
  auto &prior = *extent.prior_instance;
  for (auto &mext : prior.mutation_pending_extents) {
    if (extent.get_type() == extent_types_t::LADDR_LEAF) {
      // LBA leaf mappings contains other fields than just pladdr, which
      // may also be modified. In this case, we can just overwrite the
      // whole contents of the leaf node and reapply deltas like what
      // we do for internal nodes.
      auto &mextent = static_cast<lba::LBALeafNode&>(mext);
      auto &me = static_cast<lba::LBALeafNode&>(extent);
      TRACE("{} -> {}", me, mextent);
      lba::LBALeafNode::node_layout_t old;
      old.set_layout_buf(old_bptr.c_str());
      auto iter = me.begin();
      auto merged = me.merge_content_to(t, old, mextent, iter);
      mextent.adjust_delta([&](auto &buf) {
        if (buf.op == lba::LBALeafNode::delta_t::op_t::UPDATE ||
            // only remapping extents can create a delta with op
            // INSERT and the corresponding mapping in "merged"
            buf.op == lba::LBALeafNode::delta_t::op_t::INSERT) {
          auto it = merged.find(buf.key);
          if (it != merged.end()) {
            TRACE("{} -> {}, {} -> {}",
              me, mextent, (pladdr_t)buf.val.pladdr, it->second);
            buf.val = lba::lba_map_val_le_t(it->second);
          }
        }
      });
      // The crc also covers bytes behind the last mapping, e.g. what is left
      // of removed ones. The replay applies the delta to "me", so do the same.
      me.get_bptr().copy_out(
        0, me.get_length(), mextent.get_bptr().c_str());
      mextent.reapply_delta();
      // "me" is the actual prev of mextent, so before mextent enters
      // the "prepare" pipeline phase, its last_committed_crc should be
      // that of "me"'s
      mextent.set_last_committed_crc(me.get_last_committed_crc());
    } else {
      auto &mextent = static_cast<CachedExtent&>(mext);
      TRACE("{} -> {}", extent, mextent);
      extent.get_bptr().copy_out(
        0, extent.get_length(), mextent.get_bptr().c_str());
      mextent.on_data_commit();
      mextent.reapply_delta();
      mextent.set_last_committed_crc(extent.get_last_committed_crc());
    }
  }
}

void ExtentCommitter::_share_prior_data_to_pending_versions(
  ceph::bufferptr &old_bptr)
{
  ceph_assert(is_lba_backref_node(extent.get_type()));
  auto &prior = *extent.prior_instance;
  switch (extent.get_type()) {
  case extent_types_t::LADDR_LEAF:
    {
      lba::LBALeafNode::node_layout_t old;
      old.set_layout_buf(old_bptr.c_str());
      static_cast<lba::LBALeafNode&>(
        prior).merge_content_to_pending_versions(t, old);
      break;
    }
  case extent_types_t::LADDR_INTERNAL:
    static_cast<lba::LBAInternalNode&>(prior
      ).merge_content_to_pending_versions(t);
    break;
  case extent_types_t::BACKREF_INTERNAL:
    static_cast<backref::BackrefInternalNode&>(prior
      ).merge_content_to_pending_versions(t);
    break;
  default:
    break;
  }
}

void CachedExtent::new_committer(Transaction &t) {
  ceph_assert(should_use_no_conflict_publish(t, this->get_type()));
  ceph_assert(!committer);
  committer = new ExtentCommitter(*this, t);
  assert(prior_instance);
  assert(!prior_instance->committer);
  prior_instance->committer = committer;
}

void ExtentCommitter::commit_shadow_demote(Transaction &t) {
  LOG_PREFIX(ExtentCommitter::commit_shadow_demote);
  assert(t.get_src() == transaction_type_t::DEMOTE);
  auto &prior = *extent.prior_instance->template cast<LogicalChildNode>();
  auto shadow = prior.get_shadow();
  assert(shadow);
  for (auto &trans_view : prior.retired_transactions) {
    assert(trans_view.t != nullptr);
    auto view_tid = trans_view.t->get_trans_id();
    if (view_tid == t.get_trans_id()) {
      continue;
    }
    TRACET("removing shadow {} from retired_set of t.{}", t, *shadow, view_tid);
    [[maybe_unused]] bool removed =
      trans_view.t->remove_from_retired_set(*shadow);
    assert(removed);
    trans_view.t->for_each_remapped_extent(
      prior.get_paddr(), prior.get_length(),
      [](CachedExtent &remapped) {
        static_cast<LogicalChildNode&>(remapped).reset_shadow();
      });
    trans_view.t->remove_shadow_from_write_set(
      shadow->get_paddr(), shadow->get_length());
  }
}

void ExtentCommitter::commit_shadow_promote(Transaction &t, Cache &cache) {
  LOG_PREFIX(ExtentCommitter::commit_shadow_promote);
  assert(t.get_src() == transaction_type_t::PROMOTE);
  assert(extent.is_logical());
  auto &lprior = static_cast<LogicalChildNode&>(*extent.prior_instance);
  ceph_assert(lprior.get_pin_state() == extent_pin_state_t::Promoting);
  auto &lext = static_cast<LogicalChildNode&>(extent);
  auto shadow = lext.get_shadow();
  assert(shadow);
  assert(shadow->is_shadow_extent());
  lprior.set_shadow(shadow);
  for (auto &trans_view : lprior.retired_transactions) {
    assert(trans_view.t != nullptr);
    auto view_tid = trans_view.t->get_trans_id();
    if (view_tid == t.get_trans_id()) {
      continue;
    }
    TRACET("adding shadow {} from t.{}", t, *shadow, view_tid);
    auto &other = *trans_view.t;
    other.add_absent_to_retired_set(shadow);
    // The mappings of the extents that the transaction has made from the prior
    // have got the cold copy as their shadow, so it must keep that space too.
    std::vector<LogicalChildNodeRef> remapped_extents;
    other.for_each_remapped_extent(
      lprior.get_paddr(), lprior.get_length(),
      [&remapped_extents](CachedExtent &remapped) {
        remapped_extents.emplace_back(
          &static_cast<LogicalChildNode&>(remapped));
      });
    for (auto &remapped : remapped_extents) {
      auto off = Transaction::get_remapped_offset(
        *remapped, lprior.get_paddr(), lprior.get_length());
      auto remapped_shadow = cache.alloc_remapped_extent_by_type(
        other, remapped->get_type(), remapped->get_laddr(),
        shadow->get_paddr().add_offset(off), off, remapped->get_length(),
        std::nullopt)->cast<LogicalChildNode>();
      remapped_shadow->set_shadow_extent(true);
      remapped->set_shadow(remapped_shadow);
    }
  }
  lprior.set_pin_state(extent_pin_state_t::Fresh);
}

}
