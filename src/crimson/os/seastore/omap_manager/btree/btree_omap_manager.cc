// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string.h>

#include "crimson/common/log.h"

#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"

SET_SUBSYS(seastore_omap);

namespace crimson::os::seastore::omap_manager {

BtreeOMapManager::BtreeOMapManager(
  TransactionManager &tm)
  : tm(tm) {}

BtreeOMapManager::initialize_omap_ret
BtreeOMapManager::initialize_omap(
  Transaction &t,
  laddr_hint_t hint,
  omap_type_t type)
{
  LOG_PREFIX(BtreeOMapManager::initialize_omap);
  DEBUGT("hint: {}", t, hint);
  auto root_extent = co_await tm.alloc_non_data_extent<OMapLeafNode>(
    t, hint, get_leaf_size(type)
  ).handle_error_interruptible(
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  root_extent->set_size(0);
  root_extent->init_range(BEGIN_KEY, END_KEY);
  omap_node_meta_t meta{1};
  root_extent->set_meta(meta);
  omap_root_t omap_root;
  laddr_t root_laddr = root_extent->get_laddr();
  auto new_hint = laddr_hint_t::create_object_md_hint(
    root_laddr.get_clone_prefix(), hint.block_size);
  omap_root.update(root_laddr, 1, new_hint, type);
  t.set_omap_root(root_laddr, root_extent);
  t.get_omap_tree_stats().depth = 1u;
  t.get_omap_tree_stats().extents_num_delta++;
  co_return omap_root;
}

OMapNodeRef
BtreeOMapManager::find_txn_root(omap_context_t oc, const omap_root_t &omap_root)
{
  auto view = oc.t.get_omap_root_view(omap_root.get_location());
  if (!view) {
    return OMapNodeRef();
  }
  auto node = view->cast<OMapNode>();
  ceph_assert(node->get_node_meta().depth == omap_root.get_depth());
  oc.tm.get_cache()->account_omap_root_txn_hit(oc.t, view->get_type());
  return node;
}

BtreeOMapManager::get_root_ret
BtreeOMapManager::get_omap_root(omap_context_t oc, const omap_root_t &omap_root)
{
  assert(omap_root.get_location() != L_ADDR_NULL);
  laddr_t laddr = omap_root.get_location();
  if (auto node = find_txn_root(oc, omap_root)) {
#ifndef NDEBUG
    // the LBA walk must reach the same extent
    auto walked = co_await load_omap_root(oc, omap_root);
    assert(walked == node);
#endif
    co_return node;
  }
  auto node = co_await load_omap_root(oc, omap_root);
  oc.t.set_omap_root(laddr, node);
  co_return node;
}

BtreeOMapManager::get_root_ret
BtreeOMapManager::load_omap_root(omap_context_t oc, const omap_root_t &omap_root)
{
  laddr_t laddr = omap_root.get_location();
  if (omap_root.get_depth() > 1) {
    auto extent = co_await omap_load_extent<OMapInnerNode>(
      oc, laddr, omap_root.get_depth(), BEGIN_KEY, END_KEY);
    co_return extent->cast<OMapNode>();
  }
  auto extent = co_await omap_load_extent<OMapLeafNode>(
    oc, laddr, omap_root.get_depth(), BEGIN_KEY, END_KEY);
  co_return extent->cast<OMapNode>();
}

BtreeOMapManager::handle_root_split_ret
BtreeOMapManager::handle_root_split(
  omap_context_t oc,
  omap_root_t &omap_root,
  const OMapNode::mutation_result_t& mresult)
{
  LOG_PREFIX(BtreeOMapManager::handle_root_split);
  DEBUGT("{}", oc.t, omap_root);
  oc.t.drop_omap_root(omap_root.get_location());
  auto nroot = co_await oc.tm.alloc_non_data_extent<OMapInnerNode>(
    oc.t, omap_root.hint, OMAP_INNER_BLOCK_SIZE
  ).handle_error_interruptible(
    crimson::ct_error::enospc::assert_failure("unexpected enospc"),
    TransactionManager::alloc_extent_iertr::pass_further{}
  );
  auto [left, right, pivot] = *(mresult.split_tuple);
  omap_node_meta_t meta{omap_root.depth + 1};
  nroot->init_range(BEGIN_KEY, END_KEY);
  nroot->set_meta(meta);
  nroot->insert_child_ptr(
    nroot->iter_begin().get_offset(),
    dynamic_cast<BaseChildNode<OMapInnerNode, std::string>*>(left.get()));
  nroot->journal_inner_insert(nroot->iter_begin(), left->get_laddr().get_offset_blocks(),
                              BEGIN_KEY, nroot->maybe_get_delta_buffer());
  nroot->insert_child_ptr(
    (nroot->iter_begin() + 1).get_offset(),
    dynamic_cast<BaseChildNode<OMapInnerNode, std::string>*>(right.get()));
  nroot->journal_inner_insert(nroot->iter_begin() + 1, right->get_laddr().get_offset_blocks(),
                              pivot, nroot->maybe_get_delta_buffer());
  omap_root.update(nroot->get_laddr(), omap_root.get_depth() + 1, omap_root.hint,
    omap_root.get_type());
  oc.t.set_omap_root(nroot->get_laddr(), nroot);
  oc.t.get_omap_tree_stats().depth = omap_root.depth;
  ++(oc.t.get_omap_tree_stats().extents_num_delta);
  DEBUGT("l {}, r {}", oc.t, *left, *right);
}

BtreeOMapManager::handle_root_merge_ret
BtreeOMapManager::handle_root_merge(
  omap_context_t oc,
  omap_root_t &omap_root, 
  OMapNode::mutation_result_t mresult)
{
  LOG_PREFIX(BtreeOMapManager::handle_root_merge);
  DEBUGT("{}", oc.t, omap_root);
  auto old_root = *(mresult.need_merge);
  oc.t.drop_omap_root(omap_root.get_location());
  auto iter = old_root->cast<OMapInnerNode>()->iter_begin();
  omap_root.update(
    omap_root.addr.with_offset_by_blocks(iter->get_val()),
    omap_root.depth -= 1,
    omap_root.hint,
    omap_root.get_type());
  oc.t.get_omap_tree_stats().depth = omap_root.depth;
  oc.t.get_omap_tree_stats().extents_num_delta--;
  co_await oc.tm.remove(oc.t, old_root->get_laddr()
  ).handle_error_interruptible(
    handle_root_merge_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in handle_root_merge"
    )
  );
}

BtreeOMapManager::omap_get_value_ret
BtreeOMapManager::omap_get_value(
  const omap_root_t &omap_root,
  Transaction &t,
  std::string key)
{
  LOG_PREFIX(BtreeOMapManager::omap_get_value);
  DEBUGT("key={}", t, key);
  auto extent = co_await get_omap_root(get_omap_context(t, omap_root), omap_root); 
  co_return co_await extent->get_value(get_omap_context(t, omap_root), key);
}

BtreeOMapManager::omap_set_keys_ret
BtreeOMapManager::omap_set_keys(
  omap_root_t &omap_root,
  Transaction &t,
  std::map<std::string, ceph::bufferlist> keys)
{
  LOG_PREFIX(BtreeOMapManager::omap_set_keys);
  for (auto &p: keys) {
    DEBUGT("set key={}", t, p.first);
    co_await omap_set_key(omap_root, t, p.first, p.second);
  }
}

BtreeOMapManager::omap_set_key_ret
BtreeOMapManager::omap_set_key(
  omap_root_t &omap_root,
  Transaction &t,
  std::string key,
  ceph::bufferlist value)
{
  LOG_PREFIX(BtreeOMapManager::omap_set_key);
  DEBUGT("{} -> 0x{:x} value", t, key, value.length());
  // #FIXME: heap buffer overflow during logging if value is long (e.g. 1020B) 
  // https://tracker.ceph.com/issues/71524
  // DEBUGT("{} -> {}", t, key, value);
  auto root = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
  auto mresult = co_await root->insert(get_omap_context(t, omap_root), key, value);
  if (mresult.status == mutation_status_t::WAS_SPLIT) {
    co_await handle_root_split(get_omap_context(t, omap_root), omap_root, mresult);
  }
}

BtreeOMapManager::omap_rm_key_ret
BtreeOMapManager::omap_rm_key(
  omap_root_t &omap_root,
  Transaction &t,
  std::string key)
{
  LOG_PREFIX(BtreeOMapManager::omap_rm_key);
  DEBUGT("{}", t, key);
  auto root = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
  auto mresult = co_await root->rm_key(get_omap_context(t, omap_root), key);
  
  if (mresult.status == mutation_status_t::WAS_SPLIT) {
    co_await handle_root_split(get_omap_context(t, omap_root), omap_root, mresult);
  } else if (mresult.status == mutation_status_t::NEED_MERGE) {
    auto root = *(mresult.need_merge);
    if (root->get_node_size() == 1 && omap_root.depth != 1) {
      co_await handle_root_merge(get_omap_context(t, omap_root), omap_root, mresult);
    }
  }
}

BtreeOMapManager::omap_rm_keys_ret
BtreeOMapManager::omap_rm_keys(
  omap_root_t &omap_root,
  Transaction &t,
  std::set<std::string> keys)
{
  LOG_PREFIX(BtreeOMapManager::omap_rm_keys);
  auto type = omap_root.get_type();
  for (auto &p: keys) {
    DEBUGT("{} remove key={} ...", t, type, p);
    co_await omap_rm_key(omap_root, t, p);
  }
}

BtreeOMapManager::omap_rm_key_range_ret
BtreeOMapManager::omap_rm_key_range(
  omap_root_t &omap_root,
  Transaction &t,
  const std::string &first,
  const std::string &last)
{
  LOG_PREFIX(BtreeOMapManager::omap_rm_key_range);
  DEBUGT("{} ~ {}", t, first, last);
  assert(first <= last);
  assert(last != "");
  key_range_t key_range(first, last, 0, false, false);
  while (key_range.total_complete == false) {
    auto root = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
    key_range.root_depth = omap_root.depth;
    auto mresult = co_await root->rm_key_range(get_omap_context(t, omap_root), key_range);
    if (mresult.status == mutation_status_t::SUCCESS) {
      continue;
    } else if (mresult.status == mutation_status_t::WAS_SPLIT) {
      co_await handle_root_split(get_omap_context(t, omap_root), omap_root, mresult);
    } else if (mresult.status == mutation_status_t::NEED_MERGE) {
      auto root = *(mresult.need_merge);
      if (root->get_node_size() == 1 && omap_root.depth != 1) {
        co_await handle_root_merge(get_omap_context(t, omap_root), omap_root, mresult);
      }
    }
  }
}

BtreeOMapManager::omap_iterate_ret
BtreeOMapManager::omap_iterate(
  const omap_root_t &omap_root,
  Transaction &t,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(BtreeOMapManager::omap_iterate);
  DEBUGT("{}, {}", t, omap_root, start_from);
  return get_omap_root(
    get_omap_context(t, omap_root),
    omap_root
  ).si_then([this, &t, &start_from, callback, &omap_root](auto extent) {
    return extent->iterate(
      get_omap_context(t, omap_root),
      start_from,
      callback);
  });
}

BtreeOMapManager::omap_list_ret
BtreeOMapManager::omap_list(
  const omap_root_t &omap_root,
  Transaction &t,
  const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  omap_list_config_t config)
{
  LOG_PREFIX(BtreeOMapManager::omap_list);
  if (first && last) {
    DEBUGT("{}, first: {}, last: {}", t, omap_root, *first, *last);
    assert(last >= first);
  } else if (first) {
    DEBUGT("{}, first: {}", t, omap_root, *first);
  } else if (last) {
    DEBUGT("{}, last: {}", t, omap_root, *last);
  } else {
    DEBUGT("{}", t, omap_root);
  }

  return get_omap_root(
    get_omap_context(t, omap_root),
    omap_root
  ).si_then([this, config, &t, &first, &last, &omap_root](auto extent) {
    return extent->list(
      get_omap_context(t, omap_root),
      first,
      last,
      config);
  });
}

BtreeOMapManager::omap_clear_ret
BtreeOMapManager::omap_clear(
  omap_root_t &omap_root,
  Transaction &t)
{
  LOG_PREFIX(BtreeOMapManager::omap_clear);
  DEBUGT("{}", t, omap_root);
  auto extent = co_await get_omap_root(get_omap_context(t, omap_root), omap_root);
  co_await extent->clear(get_omap_context(t, omap_root));
  t.drop_omap_root(omap_root.get_location());
  co_await tm.remove(t, omap_root.get_location()
  ).handle_error_interruptible(
    omap_clear_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in BtreeOMapManager::omap_clear"
    )
  );
  omap_root.update(
    L_ADDR_NULL,
    0, LADDR_HINT_NULL, omap_root.get_type());
}

}
