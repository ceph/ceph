// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#include <algorithm>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crimson/common/log.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "log_manager.h"
#include "log_node.h"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"

SET_SUBSYS(seastore_omap);

namespace crimson::os::seastore::log_manager{

base_iertr::future<laddr_t> LogManager::get_dup_addr_from_root(Transaction &t, laddr_t addr) {
  auto ext = co_await log_load_extent<LogNode>(
    t, addr, BEGIN_KEY, END_KEY);
  assert(ext);
  co_return ext->get_dup_head_addr();
}

LogManager::LogManager(
  TransactionManager &tm)
  : tm(tm) {}

LogManager::omap_set_key_iertr::future<laddr_t>
LogManager::link_new_node_to(Transaction &t, LogNodeRef node)
{
  LOG_PREFIX(LogManager::link_new_node_to);
  if (!node->is_removable()) {
    co_return node->get_laddr();
  }
  // No live entries: nothing will ever remove an entry of the node, so it
  // would stay in its chain for good. The new node takes its place.
  DEBUGT("unlink empty {}", t, *node);
  laddr_t prev = node->get_prev_addr();
  co_await tm.remove(t, node->get_laddr()
  ).handle_error_interruptible(
    omap_set_key_iertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in link_new_node_to")
  );
  co_return prev;
}

LogManager::initialize_omap_ret
LogManager::initialize_omap(
  Transaction &t,
  laddr_hint_t hint,
  omap_type_t omap_type)
{
  LOG_PREFIX(LogManager::initialize_omap);
  DEBUGT("hint: {}", t, hint);
  auto extent = co_await tm.alloc_non_data_extent<LogNode>(
    t, hint, LOG_NODE_BLOCK_SIZE
  ).handle_error_interruptible(
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  // for dup list
  auto d_extent = co_await tm.alloc_non_data_extent<LogNode>(
    t, hint, LOG_NODE_BLOCK_SIZE
  ).handle_error_interruptible(
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  extent->set_dup_head_addr(d_extent->get_laddr());

  omap_root_t omap_root;
  omap_root.update(extent->get_laddr(), 1, hint,
    omap_type_t::LOG);
  t.get_omap_tree_stats().extents_num_delta++;
  co_return std::move(omap_root);
}

LogManager::omap_set_keys_ret
LogManager::omap_set_keys(
  omap_root_t &log_root,
  Transaction &t, std::map<std::string, ceph::bufferlist> kvs)
{
  LOG_PREFIX(LogManager::omap_set_keys);
  DEBUGT("enter kv size {}", t, kvs.size());
  assert(log_root.get_type() == omap_type_t::LOG);

  auto ext = co_await log_load_extent<LogNode>(
    t, log_root.addr, BEGIN_KEY, END_KEY);
  ceph_assert(ext);
  auto resync_log_node = [&](LogNodeRef e)
    -> log_load_extent_iertr::future<CachedExtentRef> {
    CachedExtentRef node;
    // Look for a mutable version already tracked by this transaction.
    auto ret = t.get_extent(e->get_paddr(), &node);
    // ABSENT is expected when the target LogNode was newly created and is
    // not yet tracked in the transaction's extent cache; fall through to a
    // full reload below. RETIRED would mean the caller is resyncing an
    // extent already removed in this transaction, which is a real logic bug.
    ceph_assert(ret != Transaction::get_extent_ret::RETIRED);
    if (!node) {
      // Do full reload if not cached
      node = co_await log_load_extent<LogNode>(
	t, e->get_laddr(), BEGIN_KEY, END_KEY);
    }
    ceph_assert(node);
    co_return std::move(node);
  };
  auto set_log_node_entry = [&](const std::string &k, const bufferlist &v) 
    -> omap_set_key_ret {
    CachedExtentRef node = co_await resync_log_node(ext);
    LogNodeRef log_node = node->template cast<LogNode>();
    // If multiple blocks are needed to store the kv pair
    if (log_node->get_max_val_length(k.size()) < v.length()) {
      co_await _log_set_multi_block_key(log_root, t, log_node, k, v);
      co_return;
    }
    co_await _log_set_key(log_root, t, log_node, k, v);
    co_return;
  };
  auto alloc_log_node = [&](laddr_t prev_laddr)
    -> omap_set_key_iertr::future<LogNodeRef> {
    return tm.alloc_non_data_extent<LogNode>(
      t, log_root.hint, LOG_NODE_BLOCK_SIZE
    ).handle_error_interruptible(
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      omap_set_key_iertr::pass_further{}
    ).si_then([prev_laddr](auto ext) {
      assert(ext);
      ext->set_prev_addr(prev_laddr);
      return omap_set_key_iertr::make_ready_future<LogNodeRef>(ext);
    });
  };
  /*
   * Fast path:
   * During a normal write transaction, pgmeta_oid receives two key–value pairs:
   * _fastinfo and pg_log_entry. Unlike pg_log_entry, _fastinfo is likely to be
   * overwritten in the near future. Storing _fastinfo in an append-only manner
   * within a LogNode causes unnecessary space overhead and requires garbage
   * collection.
   * To mitigate this, LogManager adjusts the write sequence of _fastinfo and
   * pg_log_entry by placing _fastinfo at the last position of the LogNode.
   * As a result, _fastinfo can be overwritten by the next pg_log_entry, and a new
   * _fastinfo is appended afterward.
   *
   * | pg_log_entry #1 | _fastinfo #1 | ->
   * | pg_log_entry #1 | pg_log_entry #2 | _fastinfo #2 |
   *
   * Furthermore, if we ensure that the last entry of each LogNode is always
   * _fastinfo, garbage collection is unnecessary, because the new _fastinfo
   * will be appended to a new LogNode.
   *
   * The same applies to a LogNode created in this transaction, because
   * several client writes to the same collection can be merged into one
   * transaction. If a pg_log_entry cannot go over the _fastinfo (it does not
   * fit, or it needs multiple blocks), the old _fastinfo is marked removed
   * before the entry goes to a new LogNode. Otherwise the old LogNode keeps a
   * live entry and is never freed.
   */
  if (kvs.size() == OW_SIZE &&
      is_pg_log_key(kvs.begin()->first) &&
      is_ow_key(kvs.rbegin()->first)) {
    LogNodeRef cur = ext;
    if (!cur->can_ow()) {
      pending_keys_t pending(std::vector<std::string_view>{fastinfo_key});
      co_await remove_kv_set(t, log_root.addr, pending, false);
      CachedExtentRef node = co_await resync_log_node(cur);
      cur = node->template cast<LogNode>();
    }
    for (auto &[key, val] : kvs) {
      const bool ends_with_ow_key = is_log_key(key) &&
	cur->get_size() > 0 && cur->can_ow();
      const bool multi_block =
	cur->get_max_val_length(key.size()) < val.length();
      const bool can_reuse_ow_slot = ends_with_ow_key && !multi_block &&
	!cur->expect_overflow(key, val.length(), true);
      if (ends_with_ow_key && !can_reuse_ow_slot) {
	if (!cur->is_initial_pending()) {
	  cur = tm.get_mutable_extent(t, cur)->template cast<LogNode>();
	}
	cur->remove_last_entry();
      }
      if (multi_block) {
	co_await _log_set_multi_block_key(log_root, t, cur, key, val);
	cur = co_await log_load_extent<LogNode>(
	  t, log_root.addr, BEGIN_KEY, END_KEY);
	continue;
      }
      if (!can_reuse_ow_slot &&
	  cur->expect_overflow(key, val.length(), false)) {
	laddr_t dup_addr = cur->get_dup_head_addr();
	cur = co_await alloc_log_node(co_await link_new_node_to(t, cur));
	cur->set_dup_head_addr(dup_addr);
	log_root.update(cur->get_laddr(), log_root.depth,
	  log_root.hint, log_root.type);
      }
      if (!cur->is_initial_pending()) {
	cur = tm.get_mutable_extent(t, cur)->template cast<LogNode>();
      }
      if (can_reuse_ow_slot) {
	cur->overwrite_kv(t, key, val);
      } else {
	cur->append_kv(t, key, val);
      }
    }
    co_return;
  }

  /*
   * A non-log key must not be left duplicated in the chain, so the previous
   * instance of every such key has to be removed before the new one is
   * appended. Do all of them up front in a single backward traversal:
   * removing them one at a time rescans the chain per key - and a key that is
   * not there at all always walks it to the end - which is O(keys * chain
   * length). A pgmeta transaction setting thousands of missing/... keys pays
   * that cost in full.
   */
  // kvs was moved into this coroutine's frame and std::map keys are stable,
  // so views into them stay valid for the traversal.
  auto non_log = kvs | std::views::keys
		     | std::views::filter([](const auto &k) {
			 return !is_log_key(k);
		       });
  std::vector<std::string_view> non_log_keys(non_log.begin(), non_log.end());

  if (!non_log_keys.empty()) {
    pending_keys_t pending(std::move(non_log_keys));
    co_await remove_kv_set(t, log_root.addr, pending, false);
    // reload ext, it may have been mutated by the removals above
    CachedExtentRef node = co_await resync_log_node(ext);
    ext = node->template cast<LogNode>();
  }

  std::map<std::string, ceph::bufferlist> dup_kvs;
  if (kvs.size() > BATCH_CREATE_SIZE) {
    LogNodeRef e = ext;
    LogNodeRef dup_e;
    laddr_t dup_head = co_await get_dup_addr_from_root(t, ext->get_laddr());
    for (auto &[key, val] : kvs) {
      LogNodeRef cur = e;
      if (is_dup_log_key(key)) {
	if (!dup_e) {
	  auto old_head = co_await log_load_extent<LogNode>(
	    t, dup_head, BEGIN_KEY, END_KEY);
	  dup_e = co_await alloc_log_node(
	    co_await link_new_node_to(t, old_head));
	}
	cur = dup_e;
      }
      if (e->get_max_val_length(key.size()) < val.length()) {
	co_await _log_set_multi_block_key(log_root, t, cur, key, val);
	// a dup key changes the log head too: it has the dup head's address
	e = co_await log_load_extent<LogNode>(
	  t, log_root.addr, BEGIN_KEY, END_KEY);
	if (is_dup_log_key(key)) {
	  dup_e = co_await log_load_extent<LogNode>(
	    t, e->get_dup_head_addr(), BEGIN_KEY, END_KEY);
	}
	continue;
      }
      if (cur->expect_overflow(key.size(), val.length())) {
	cur = co_await alloc_log_node(co_await link_new_node_to(t, cur));
	if (!is_dup_log_key(key)) {
	  e = cur;
	  log_root.update(e->get_laddr(), log_root.depth,
	    log_root.hint, log_root.type);
	} else {
	  dup_e = cur;
	}
      }
      if (cur->is_initial_pending()) {
	cur->append_kv(t, key, val);
      } else {
	assert(!is_dup_log_key(key));
	auto mut = tm.get_mutable_extent(t, cur)->cast<LogNode>();
	mut->append_kv(t, key, val);
	e = mut;
      }
    }
    laddr_t new_dup_head = dup_e ? dup_e->get_laddr() : dup_head;
    if (e->get_dup_head_addr() != new_dup_head) {
      if (e->is_initial_pending()) {
	e->set_dup_head_addr(new_dup_head);
      } else {
	tm.get_mutable_extent(t, e)->cast<LogNode>()->set_dup_head_addr(new_dup_head);
      }
    }
    co_return;
  }

  for (auto &[key, val] : kvs) {
    if (is_dup_log_key(key)) {
      dup_kvs[key] = val;
      continue;
    }
    laddr_t last_addr = log_root.addr;
    co_await set_log_node_entry(key, val);
    if (last_addr != log_root.addr) {
      ext = co_await log_load_extent<LogNode>(
	t, log_root.addr, BEGIN_KEY, END_KEY);
      last_addr = log_root.addr;
    }
  }

  if (!dup_kvs.empty()) {
    laddr_t last_addr = ext->get_dup_head_addr();
    ext = co_await log_load_extent<LogNode>(t, last_addr, BEGIN_KEY, END_KEY);
    for (auto &[key, val]: dup_kvs) {
      co_await set_log_node_entry(key, val);
      if (&key != &dup_kvs.rbegin()->first) {
	laddr_t current_addr = co_await get_dup_addr_from_root(t, log_root.addr);
	if (last_addr != current_addr) {
	  ext = co_await log_load_extent<LogNode>(t, current_addr, BEGIN_KEY, END_KEY);
	  last_addr = current_addr;
	}
      }
    }
  }
  co_return;
}

LogManager::omap_set_key_ret 
LogManager::omap_set_key(
  omap_root_t &log_root,
  Transaction &t,
  std::string key, ceph::bufferlist value)
{
  LOG_PREFIX(LogManager::omap_set_key);
  DEBUGT("enter k={}", t, key);
  assert(log_root.get_type() == omap_type_t::LOG);

  std::map<std::string, ceph::bufferlist> kvs;
  kvs.emplace(key, value);
  co_return co_await omap_set_keys(log_root, t, std::move(kvs));
}

LogManager::omap_set_key_ret
LogManager::_log_set_multi_block_key(omap_root_t &log_root,
  Transaction &t, LogNodeRef head,
  const std::string &key, const ceph::bufferlist &value)
{
  LOG_PREFIX(LogManager::_log_set_multi_block_key);
  DEBUGT("enter key={}", t, key);
  size_t length = value.length();
  size_t max_val_length = head->get_max_val_length(key.size());
  assert(max_val_length > 0);
  uint16_t idx = 1;
  size_t offset = 0;
  LogNodeRef first_extent, cur_extent;

  while (offset < length) {
    size_t chunk_len = std::min(max_val_length, length - offset);
      ceph::bufferlist chunk;
    auto extent = co_await tm.alloc_non_data_extent<LogNode>(
      t, log_root.hint, LOG_NODE_BLOCK_SIZE
    ).handle_error_interruptible(
      crimson::ct_error::enospc::assert_failure("unexpected enospc"),
      omap_set_key_iertr::pass_further{}
    );
    assert(extent);
    chunk.substr_of(value, offset, chunk_len);
    DEBUGT("offset={}, chunk_len={}, idx={}, value length={}",
         t, offset, chunk_len, idx, value.length());
    extent->append_multi_block_kv(t, key, chunk, idx);
    if (cur_extent) {
      extent->set_prev_addr(cur_extent->get_laddr());
    } else {
      first_extent = extent;
    }
    cur_extent = extent;
    offset += chunk_len;
    idx++;
  }
  if (!is_dup_log_key(key)) {
    log_root.update(cur_extent->get_laddr(), log_root.depth,
      log_root.hint, log_root.type);
    cur_extent->set_dup_head_addr(head->get_dup_head_addr());
  } else {
    auto ext = co_await log_load_extent<LogNode>(
      t, log_root.addr, BEGIN_KEY, END_KEY);
    auto mut = tm.get_mutable_extent(t, ext)->cast<LogNode>();
    mut->set_dup_head_addr(cur_extent->get_laddr());
  }
  // Not before the chunks are allocated: the last one could get the address of
  // @head, and omap_set_keys() compares addresses to see that the head is new.
  first_extent->set_prev_addr(co_await link_new_node_to(t, head));
  co_return;
}

LogManager::omap_set_key_ret
LogManager::_log_set_key(omap_root_t &log_root,
  Transaction &t, LogNodeRef head,
  const std::string &key, const ceph::bufferlist &value)
{
  LOG_PREFIX(LogManager::_log_set_key);
  DEBUGT("enter key={}", t, key);
  assert(head);
  if (!head->expect_overflow(key.size(), value.length())) {
    auto mut = tm.get_mutable_extent(t, head)->cast<LogNode>();
    mut->append_kv(t, key, value);
    co_return;
  }

  auto extent = co_await tm.alloc_non_data_extent<LogNode>(
    t, log_root.hint, LOG_NODE_BLOCK_SIZE
  ).handle_error_interruptible(
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    omap_set_key_iertr::pass_further{}
  );
  assert(extent);
  if (!is_dup_log_key(key)) {
    // Normal log key:
    // Advance the log_root to the new head extent.
    // Preserve the existing dup head by inheriting it from the previous head.
    log_root.update(extent->get_laddr(), log_root.depth,
      log_root.hint, log_root.type);
    assert(head->get_dup_head_addr() != L_ADDR_NULL);
    extent->set_dup_head_addr(head->get_dup_head_addr());
  } else {
    // Dup log key:
    // Update the dup head pointer in the current log head
    //   to point to the newly created dup extent.
    auto ext = co_await log_load_extent<LogNode>(
      t, log_root.addr, BEGIN_KEY, END_KEY);
    auto mut = tm.get_mutable_extent(t, ext)->cast<LogNode>();
    mut->set_dup_head_addr(extent->get_laddr());
  }
  extent->append_kv(t, key, value);
  extent->set_prev_addr(co_await link_new_node_to(t, head));
  co_return;
}

std::ostream &LogNode::print_detail_l(std::ostream &out) const
{
  laddr_t l = this->get_prev_addr();
  out << ", prev=" << l
      << ", num=" << this->get_size()
      << ", used_space=" << this->use_space()
      << ", capacity=" << this->get_capacity()
      << ", last_pos=" << this->get_last_pos()
      << ", first_key=" << this->iter_cbegin().get_key()
      << ", last_key=" << this->get_last_key();
  if (has_laddr()) {
    out << ", begin=" << get_begin()
	<< ", end=" << get_end();
  }
  return out;
}

template <typename T>
requires std::is_same_v<LogNode, T>
LogManager::log_load_extent_iertr::future<TCachedExtentRef<T>> 
LogManager::log_load_extent(
  Transaction &t,
  laddr_t laddr,
  std::string begin,
  std::string end)
{
  LOG_PREFIX(LogManager::log_load_extent);
  DEBUGT("laddr={}", t, laddr);
  assert(end <= END_KEY);
  auto size = LOG_NODE_BLOCK_SIZE;
  auto maybe_indirect_extent = co_await tm.read_extent<T>(t, laddr, size,
    [begin=std::move(begin), end=std::move(end)](T &extent) mutable {
      assert(!extent.is_seen_by_users());
      extent.init_range(std::move(begin), std::move(end));
    }
  ).handle_error_interruptible(
    log_load_extent_iertr::pass_further{},
    crimson::ct_error::assert_all( "Invalid error in log_load_extent" )
  );

  assert(!maybe_indirect_extent.is_indirect());
  assert(!maybe_indirect_extent.is_clone);
  co_return std::move(maybe_indirect_extent.extent);
}

LogManager::omap_get_value_ret
LogManager::omap_get_value(
  const omap_root_t &log_root, Transaction &t, std::string key)
{
  LOG_PREFIX(LogManager::omap_get_value);
  DEBUGT("key={}", t, key);
  assert(log_root.get_type() == omap_type_t::LOG);
  if (!is_dup_log_key(key)) {
    co_return co_await find_kv(t, log_root.addr, key);
  }
  co_return co_await find_kv(t, 
    co_await get_dup_addr_from_root(t, log_root.addr), key);
}

LogManager::omap_list_ret
LogManager::omap_list(
  const omap_root_t &log_root,
  Transaction &t,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  OMapManager::omap_list_config_t config)
{
  LOG_PREFIX(LogManager::omap_list);
  DEBUGT("first={}, last={}", t, first, last);
  assert(log_root.get_type() == omap_type_t::LOG);
  std::map<std::string, bufferlist> kvs;
  co_await find_kvs(t, log_root.addr, first, last, kvs);
  // for dup list
  co_await find_kvs(t,
    co_await get_dup_addr_from_root(t, log_root.addr), first, last, kvs);
  // find_kvs() takes both bounds as inclusive and has no limit
  auto ret = omap_list_bare_ret(true, {});
  auto &[complete, result] = ret;
  for (auto &[key, val] : kvs) {
    if ((first && !config.first_inclusive && key == *first) ||
	(last && !config.last_inclusive && key == *last)) {
      continue;
    }
    if (result.size() >= config.max_result_size) {
      complete = false;
      break;
    }
    result.emplace(key, val);
  }
  co_return std::move(ret);
}

LogManager::omap_list_iertr::future<>
LogManager::find_kvs(Transaction &t, laddr_t dst,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  std::map<std::string, bufferlist> &kvs)
{
  LOG_PREFIX(LogManager::find_kvs);
  DEBUGT("first={}, last={}, dst={}", t, first, last, dst);
  auto in_range = [&](std::string_view key) {
    return (!first || key >= *first) && (!last || key <= *last);
  };
  // from the newest entry to the oldest one: a key in kvs has a newer value
  while (dst != L_ADDR_NULL) {
    auto extent = co_await log_load_extent<LogNode>(
      t, dst, BEGIN_KEY, END_KEY);
    extent->list(first, last, kvs);
    // the chunk is the first, so the oldest, entry of its node
    auto chunk = extent->get_live_chunk();
    if (chunk && in_range(chunk->get_key_view())) {
      auto [it, inserted] = kvs.try_emplace(chunk->get_key());
      if (inserted) {
	extent = co_await read_multi_block_val(t, extent, it->second);
      }
    }
    dst = extent->get_prev_addr();
  }
  co_return;
}

LogManager::omap_get_value_ret
LogManager::find_kv(Transaction &t, laddr_t dst, const std::string &key)
{
  LOG_PREFIX(LogManager::find_kv);
  DEBUGT("key={}, dst={}", t, key, dst);

  while (dst != L_ADDR_NULL) {
    auto extent = co_await log_load_extent<LogNode>(
      t, dst, BEGIN_KEY, END_KEY);
    if (auto ent = extent->find_live_entry(key)) {
      bufferlist val;
      if (ent->get_chunk_idx() == 0) {
	val = ent->get_val();
      } else {
	co_await read_multi_block_val(t, extent, val);
      }
      co_return std::move(val);
    }
    dst = extent->get_prev_addr();
  }
  co_return std::nullopt;
}

LogManager::omap_list_iertr::future<LogNodeRef>
LogManager::read_multi_block_val(
  Transaction &t, LogNodeRef extent, bufferlist &val)
{
  LOG_PREFIX(LogManager::read_multi_block_val);
  auto chunk = extent->get_live_chunk();
  ceph_assert(chunk);
  const std::string key = chunk->get_key();
  auto idx = chunk->get_chunk_idx();
  DEBUGT("key={}, dst={}, chunks={}", t, key, extent->get_laddr(), idx);
  val = chunk->get_val();
  while (idx > 1) {
    --idx;
    ceph_assert(extent->get_prev_addr() != L_ADDR_NULL);
    extent = co_await log_load_extent<LogNode>(
      t, extent->get_prev_addr(), BEGIN_KEY, END_KEY);
    chunk = extent->get_live_chunk();
    // the chunks of a value are written and removed together
    ceph_assert(chunk && chunk->get_chunk_idx() == idx &&
      chunk->get_key_view() == key);
    bufferlist bl = chunk->get_val();
    bl.claim_append(val);
    val = std::move(bl);
  }
  co_return std::move(extent);
}

LogManager::omap_rm_key_iertr::future<LogNodeRef>
LogManager::remove_node(Transaction &t, LogNodeRef mut, LogNodeRef next)
{
  LOG_PREFIX(LogManager::remove_node);
  if (next == nullptr) {
    // This is the head, so just reinitialize the LogNode.
    // A LogNode for the pg log should preserve the dup head.
    laddr_t prev_addr = mut->get_prev_addr();
    laddr_t dup_head_addr = mut->get_dup_head_addr();
    mut->set_init_vars();
    mut->set_prev_addr(prev_addr);
    mut->set_dup_head_addr(dup_head_addr);
    co_return std::move(mut);
  }
  assert(mut);
  DEBUGT("mut={}, next={}", t, *mut, *next);
  laddr_t prev_addr = mut->get_prev_addr();
  co_await tm.remove(t, mut->get_laddr()
  ).handle_error_interruptible(
    omap_rm_key_iertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in remove_node")
  );
  auto mut_next = tm.get_mutable_extent(t, next)->template cast<LogNode>();
  assert(mut_next);
  mut_next->set_prev_addr(prev_addr);
  co_return std::move(mut_next);
}

LogManager::omap_rm_key_ret
LogManager::remove_kv_set(
  Transaction &t,
  laddr_t dst,
  pending_keys_t &keys,
  bool all_copies,
  bool clean)
{
  LOG_PREFIX(LogManager::remove_kv_set);
  DEBUGT("key size={}, all_copies={}, clean={}, dst={}",
    t, keys.size(), all_copies, clean, dst);
  assert(all_copies || !clean);

  // Iterative rather than recursive: the chain can hold a hundred nodes or
  // more, and there is nothing to do on the way back up.
  LogNodeRef next;
  clean_state_t clean_state;
  std::vector<std::string_view> found;
  // the value whose last chunk was removed, and its chunk in the next node
  std::string chunk_key;
  uint64_t chunk_idx = 0;
  while (dst != L_ADDR_NULL &&
	 (all_copies || !keys.empty() || chunk_idx > 0)) {
    auto extent = co_await log_load_extent<LogNode>(
      t, dst, BEGIN_KEY, END_KEY);
    dst = extent->get_prev_addr();

    // One pass over the node answers the lookup for every key still pending.
    // found holds views into the node's buffer, which extent keeps alive;
    // removing an entry only flips bits in the deletion bitmap, so they stay
    // valid while we act on them below.
    found.clear();
    const auto next_chunk = std::exchange(chunk_idx, 0);
    extent->for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
      auto key = ent.get_key_view();
      const auto idx = ent.get_chunk_idx();
      const bool rest_of_value =
	idx > 0 && idx == next_chunk && key == chunk_key;
      if (rest_of_value ||
	  (all_copies ? keys.contains(key) : keys.take(key))) {
	found.push_back(key);
	if (idx > 1) {
	  chunk_key = key;
	  chunk_idx = idx - 1;
	}
      }
      return !all_copies && keys.empty();
    });

    LogNodeRef node = extent;
    bool changed = false;
    if (!found.empty()) {
      node = tm.get_mutable_extent(t, extent)->template cast<LogNode>();
      for (const auto &key : found) {
	node->remove_entry(key);
      }
      changed = true;
      DEBUGT("removed {} keys from {}", t, found.size(), *node);
    }
    if (clean) {
      clean_node(t, clean_state, node, changed, next == nullptr);
    }
    if (changed && node->is_removable()) {
      next = co_await remove_node(t, node, next);
    } else {
      next = node;
    }
  }
  co_return;
}

std::vector<std::string_view> stale_keys_t::visit(const LogNode &node)
{
  std::vector<std::string_view> live, stale;
  const auto next_chunk = std::exchange(chunk_idx, 0);
  stale_value_goes_on = false;
  node.for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    auto key = ent.get_key_view();
    if (is_log_key(key)) {
      return false;
    }
    const auto idx = ent.get_chunk_idx();
    const bool rest_of_value =
      idx > 0 && idx == next_chunk && key == chunk_key;
    if (!rest_of_value && newer.contains(key)) {
      stale.push_back(key);
      stale_value_goes_on |= idx > 1;
      return false;
    }
    live.push_back(key);
    if (idx > 1) {
      chunk_key = key;
      chunk_idx = idx - 1;
    }
    return false;
  });
  for (const auto &key : live) {
    newer.emplace(key);
  }
  return stale;
}

void LogManager::clean_node(
  Transaction &t,
  clean_state_t &state,
  LogNodeRef &node,
  bool &changed,
  bool is_head)
{
  LOG_PREFIX(LogManager::clean_node);
  if ((state.cleaned >= MAX_CLEANED_NODES &&
       !state.stale_keys.in_stale_value()) ||
      (changed && node->is_removable())) {
    return;
  }
  // the views are in the buffer of this LogNode, keep it
  const LogNodeRef visited = node;
  const auto stale = state.stale_keys.visit(*visited);
  if (!stale.empty()) {
    DEBUGT("{} old copies in {}", t, stale.size(), *node);
    node = tm.get_mutable_extent(t, node)->template cast<LogNode>();
    for (const auto &key : stale) {
      node->remove_entry(key);
    }
  } else if (!changed && !is_head && node->is_removable()) {
    DEBUGT("no live entry in {}", t, *node);
  } else {
    return;
  }
  changed = true;
  ++state.cleaned;
}

LogManager::omap_rm_key_ret
LogManager::remove_kvs(Transaction &t, laddr_t dst,
  std::string first, std::string last)
{
  LOG_PREFIX(LogManager::remove_kvs);
  DEBUGT("first={}, last={}, dst={}", t, first, last, dst);

  LogNodeRef next;
  clean_state_t clean_state;
  while (dst != L_ADDR_NULL) {
    auto extent = co_await log_load_extent<LogNode>(
      t, dst, BEGIN_KEY, END_KEY);
    dst = extent->get_prev_addr();

    bool in_range = true;
    if (is_log_key(first)) {
      // skip to search due to out of range
      if (extent->log_has_larger_than(last)) {
	in_range = false;
      // If time-seris log, we don't need traversal anymore
      } else if (extent->log_less_than(first)) {
	co_return;
      }
    }

    LogNodeRef node = extent;
    bool changed = false;
    if (in_range &&
	extent->has_between(first, last) == LogNode::range_t::HAS_BETWEEN) {
      node = tm.get_mutable_extent(t, extent)->template cast<LogNode>();
      [[maybe_unused]] auto ret = node->remove_entries(first, last);
      assert(ret);
      changed = true;
      DEBUGT("removed keys from {}", t, *node);
    }

    clean_node(t, clean_state, node, changed, next == nullptr);
    if (changed && node->is_removable()) {
      next = co_await remove_node(t, node, next);
    } else {
      next = node;
    }
  }
  co_return;
}

LogManager::omap_rm_key_ret 
LogManager::omap_rm_key(
  omap_root_t &log_root,
  Transaction &t,
  std::string key)
{
  LOG_PREFIX(LogManager::omap_rm_key);
  DEBUGT("key={}", t, key);
  assert(log_root.get_type() == omap_type_t::LOG);
  laddr_t addr = log_root.addr;
  if (is_dup_log_key(key)) {
    addr = co_await get_dup_addr_from_root(t, log_root.addr);
  }
  pending_keys_t pending(std::vector<std::string_view>{key});
  co_await remove_kv_set(t, addr, pending, !is_log_key(key));
  co_return;
}

static inline bool add_decimal_string(std::string& s, size_t add)
{
  size_t carry = add;
  for (int i = (int)s.size() - 1; i >= 0 && carry > 0; --i) {
    char c = s[i];
    if (c < '0' || c > '9')
      continue;
    int sum = (c - '0') + (int)(carry % 10);
    carry /= 10;
    s[i] = char('0' + (sum % 10));
    carry += (size_t)(sum / 10);
  }
  return carry == 0;
}

bool is_continuous_fixed_width(const std::set<std::string>& keys)
{
  // only log keys are numbers: two missing/<object> keys can look like a range
  if (keys.empty() ||
      !is_log_key(*keys.begin()) ||
      !is_log_key(*keys.rbegin())) {
    return false;
  }

  const auto& first = *keys.begin();
  const auto& last  = *keys.rbegin();

  auto dot1 = first.find('.');
  auto dot2 = last.find('.');
  if (dot1 == std::string::npos || dot2 == std::string::npos) return false;

  std::string seq = first.substr(dot1 + 1);
  if (!add_decimal_string(seq, keys.size() - 1)) return false;

  if (seq == last.substr(dot2 + 1)) {
    // First we check equality (same epoch),
    // then we increment it by 1 to check the rollover case.
    std::string_view before_dot2 = std::string_view(last).substr(0, dot2);
    std::string before_dot1 = first.substr(0, dot1);
    if (before_dot1 == before_dot2) {
      return true;
    }
    if (!add_decimal_string(before_dot1, 1)) return false;
    if (before_dot1 == before_dot2) {
      return true;
    }
  }
  return false;
}

LogManager::omap_rm_keys_ret
LogManager::omap_rm_keys(
  omap_root_t& log_root,
  Transaction& t,
  std::set<std::string> keys)
{
  LOG_PREFIX(LogManager::omap_rm_keys);
  DEBUGT("key size={}", t, keys.size());
  assert(log_root.get_type() == omap_type_t::LOG);

  std::set<std::string> dup_keys;
  auto begin = keys.lower_bound("dup_");
  auto end   = keys.lower_bound("dup`");
  while (begin != end) {
    auto nh = keys.extract(begin++);
    dup_keys.insert(std::move(nh));
  }

  // Deletion of pg_log_entry_t entries is performed by omap_rm_keys using a set.
  // For example, omap_rm_keys might be called with a set containing
  // pg_log_entry_t entries ranging from 0011.0001 to 0011.0010.
  // In this case, calling omap_rm_key individually for each entry is inefficient,
  // because each call triggers a traversal of the entire list.
  auto remove_key_set = [&](auto& key_set, laddr_t addr) -> omap_rm_key_ret {
    if (key_set.empty())
      co_return;

    bool continuous = is_continuous_fixed_width(key_set);
    if (continuous) {
      // fast path
      co_await remove_kvs(
	t, addr,
	*key_set.begin(),
	*key_set.rbegin());
    } else {
      // Not a range, but still only one traversal: remove_kv_set() matches
      // the whole set as it walks the chain. The trim of a pg log comes here if
      // it also removes other keys, or if the log of an EC shard has gaps.
      pending_keys_t pending(
	std::vector<std::string_view>(key_set.begin(), key_set.end()));
      const bool has_log_key = std::ranges::any_of(
	key_set, [](const auto &k) { return is_log_key(k); });
      co_await remove_kv_set(t, addr, pending, true, has_log_key);
    }
  };
  co_await remove_key_set(keys, log_root.addr);
  co_await remove_key_set(dup_keys,
    co_await get_dup_addr_from_root(t, log_root.addr));
  co_return;
}

LogManager::omap_rm_key_range_ret 
LogManager::omap_rm_key_range(
  omap_root_t &log_root,
  Transaction &t,
  const std::string &first,
  const std::string &last)
{
  LOG_PREFIX(LogManager::omap_rm_key_range);
  DEBUGT("first={}, last={}", t, first, last);
  assert(log_root.get_type() == omap_type_t::LOG);
  co_await remove_kvs(t, log_root.addr, first, last);
  // for dup list
  co_await remove_kvs(t, 
    co_await get_dup_addr_from_root(t, log_root.addr),
    first, last);
  co_return;
}

LogManager::omap_clear_ret
LogManager::omap_clear(omap_root_t &root, Transaction &t)
{
  LOG_PREFIX(LogManager::omap_clear);
  DEBUGT("enter", t);
  assert(root.get_type() == omap_type_t::LOG);
  auto free_list = [&](laddr_t addr) -> omap_clear_ret {
    while (addr != L_ADDR_NULL) {
      auto extent = co_await log_load_extent<LogNode>(
	t, addr, BEGIN_KEY, END_KEY);
      // only this LogNode knows the address of the next older one
      const laddr_t prev_addr = extent->get_prev_addr();
      co_await tm.remove(t, addr
      ).handle_error_interruptible(
	omap_clear_iertr::pass_further{},
	crimson::ct_error::assert_all("Invalid error in omap_clear")
      );
      addr = prev_addr;
    }
  };
  // the dup list first: its address is in the head of the log list
  const laddr_t dup_addr = co_await get_dup_addr_from_root(t, root.addr);
  co_await free_list(dup_addr);
  co_await free_list(root.addr);
  root.update(
    L_ADDR_NULL,
    0,
    laddr_hint_t::create_as_fixed(L_ADDR_MIN),
    root.get_type());
  co_return;
}

LogManager::omap_iterate_ret 
LogManager::omap_iterate(
  const omap_root_t &log_root,
  Transaction &t,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(LogManager::omap_iterate);
  DEBUGT("start={}", t, start_from.seek_position);
  assert(log_root.get_type() == omap_type_t::LOG);

  std::string s = start_from.seek_position;
  std::map<std::string, bufferlist> kvs;
  co_await find_kvs(t, log_root.addr, std::optional<std::string>(s),
    std::optional<std::string>(std::nullopt), kvs);
  co_await find_kvs(t,
    co_await get_dup_addr_from_root(t, log_root.addr),
    std::optional<std::string>(s),
    std::optional<std::string>(std::nullopt), kvs);
  if (start_from.seek_type == ObjectStore::omap_iter_seek_t::UPPER_BOUND) {
    auto it = kvs.find(s);
    if (it != kvs.end()) {
      kvs.erase(it);
    }
  }

  // if kvs is empty, the loop never runs and never sets ret
  auto ret = ObjectStore::omap_iter_ret_t::NEXT;
  for (auto &[key, val] : kvs) {
    std::string result(val.c_str(), val.length());
    ret = callback(key, result);
    if (ret == ObjectStore::omap_iter_ret_t::STOP) {
      break;
    }
  }
  co_return co_await omap_iterate_iertr::make_ready_future<
    ObjectStore::omap_iter_ret_t>(std::move(ret));
}


}
