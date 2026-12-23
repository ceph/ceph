// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#pragma once

#include <algorithm>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "include/denc.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/omap_manager.h"
#include "log_node.h"

namespace crimson::os::seastore::log_manager{

class LogNode;
using LogNodeRef = TCachedExtentRef<LogNode>;
constexpr uint8_t OW_SIZE = 2;
constexpr uint8_t BATCH_CREATE_SIZE = 50;
// how many LogNodes left behind by older versions one walk over a list
// cleans at most, to keep the transaction small. See LogManager::clean_node()
constexpr unsigned MAX_CLEANED_NODES = 64;

/**
 * pending_keys_t
 *
 * The set of keys remove_kv_set() is still looking for. It is probed once per
 * live entry of every LogNode it walks - a chain of a hundred nodes holding
 * ~62 entries each is thousands of probes per traversal - so the layout
 * matters more than the interface:
 *
 *  - the keys are views into storage the caller already owns, so building the
 *    set copies no strings and allocates once,
 *  - they sit in a single sorted vector, so a probe is a binary search over
 *    contiguous memory rather than a walk down a red-black tree whose nodes
 *    (and, for keys past the SSO limit, whose key buffers) are scattered,
 *  - striking a key off flips a bit instead of shifting the tail, so clearing
 *    all K keys is O(K) rather than the O(K^2) a flat_set erase() would cost.
 *
 * The referenced keys must outlive the pending_keys_t.
 */
class pending_keys_t {
public:
  explicit pending_keys_t(std::vector<std::string_view> &&keys)
    : keys(std::move(keys)) {
    // Sources are ordered containers, so this is a scan in the common case.
    std::sort(this->keys.begin(), this->keys.end());
    assert(std::adjacent_find(this->keys.begin(), this->keys.end()) ==
      this->keys.end());
    live.assign(this->keys.size(), true);
    remaining = this->keys.size();
  }

  bool empty() const { return remaining == 0; }
  size_t size() const { return remaining; }

  // Whether @key was in the set at the start, struck off or not.
  bool contains(std::string_view key) const {
    return std::binary_search(keys.begin(), keys.end(), key);
  }

  // Strike @key off the set, reporting whether it was still in it.
  bool take(std::string_view key) {
    auto iter = std::lower_bound(keys.begin(), keys.end(), key);
    if (iter == keys.end() || *iter != key) {
      return false;
    }
    auto index = iter - keys.begin();
    if (!live[index]) {
      return false;
    }
    live[index] = false;
    --remaining;
    return true;
  }

private:
  std::vector<std::string_view> keys;
  std::vector<bool> live;
  size_t remaining = 0;
};

/**
 * stale_keys_t
 *
 * Finds the non-log keys that are live more than once in a list. visit() the
 * LogNodes from the head to the tail: the first copy is the valid one. Log and
 * dup keys are never written twice, so they are not looked at.
 */
class stale_keys_t {
public:
  // The keys of @node of which a LogNode visited before has a newer live copy.
  // Views into the buffer of @node.
  std::vector<std::string_view> visit(const LogNode &node);

  // Whether visit() just returned a chunk of a value that goes on in the next
  // older LogNode.
  bool in_stale_value() const { return stale_value_goes_on; }

private:
  // live keys of the LogNodes visited so far
  std::set<std::string, std::less<>> newer;
  // A multi-block value has one chunk in each of several LogNodes: they are one
  // copy. The chunk that the next LogNode must have to belong to it.
  std::string chunk_key;
  uint64_t chunk_idx = 0;
  bool stale_value_goes_on = false;
};

/*
 * 
 * LogManager aims to handle key-value pairs for pgmeta_oid,
 * specialized in handling pg_log_entry_t.
 *
 *
 * To support ranged operations (insertion and deletion),
 * LogManager maintains two singl linked lists:
 *
 *   1) pg_log_entry_t list (including all KV entries except pg_log_dup_t)
 *   2) pg_log_dup_t list (duplicate entries only)
 *
 * Head and tail have the same meaning as in pg_log_t: the head is the
 * newest LogNode of a list and the tail is the oldest one. Each LogNode
 * points to the next older LogNode with its prev address, so a walk from
 * the head goes back in time and ends at the tail, whose prev address is
 * L_ADDR_NULL. New entries are always written to the head, either
 * appended or, for _fastinfo, overwritten in place.
 *
 * The ONode (omap_root_t::addr) points to the head of the pg_log_entry_t
 * list. That LogNode, in turn, holds the address of the head of the
 * pg_log_dup_t list (dup head).
 *
 * Layout:
 *
 *                +----------------+
 *                |     ONode      |
 *                +----------------+
 *                        |
 *                        v
 *        +----------------------------------+
 *    <-  | LogNode (latest pg_log_entry_t)  |  head of the log list
 *        +----------------------------------+
 *                        |
 *                        v
 *        +----------------------------------+
 *    <-  | LogNode (latest pg_log_dup_t)    |  head of the dup list
 *        +----------------------------------+
 *
 *    <-  : prev address, to the next older LogNode of the same list
 *
 * This separation allows efficient ranged updates while
 * avoiding full traversal of duplicate entries.
 */
class LogManager : public OMapManager {
public:
  LogManager(TransactionManager &tm);
  initialize_omap_ret initialize_omap(
    Transaction &t,
    laddr_hint_t hint,
    omap_type_t type) final;

  /**
   * omap_set_keys
   *
   *  Load the LOG head extent and, for each (key, value):
   *    - If the key belongs to the LOG node, write via _log_set_key().
   *
   * @param root   LOG root the higher layer passed in.
   * @param t      Transaction context
   * @param _kvs   Batch of keys to set
   */
  omap_set_keys_ret omap_set_keys(omap_root_t &log_root,
    Transaction &t, std::map<std::string, ceph::bufferlist> kvs) final;

  // see omap_set_keys
  omap_set_key_ret omap_set_key(
    omap_root_t &log_root,
    Transaction &t,
    std::string key,
    ceph::bufferlist value) final;

  /**
   * omap_get_value
   *
   * get a key-value pair in either object's LOG root
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   * @param key        The key to retrieve
   *
   */
  omap_get_value_ret
  omap_get_value(const omap_root_t &log_root, Transaction &t,
    std::string key) final;

  /**
   * omap_list
   *
   *  1) Resolve LOG from onode.
   *  2) Collect LOG list's key–values in the range [first, last] with find_kvs().
   *  3) Return the first of them, as many as @config allows, and whether these
   *     are all.
   *
   * @param root    LOG root the higher layer passed in.
   * @param t       Transaction context
   * @param first   Optional lower bound key
   * @param last    Optional upper bound key
   * @param config  see OMapManager
   */
  omap_list_ret omap_list(
    const omap_root_t &log_root,
    Transaction &t,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    OMapManager::omap_list_config_t config =
    OMapManager::omap_list_config_t()) final;

  /**
   * omap_rm_key_range
   *
   * - Remove entries in the LOG list within [first, last] by walking the LOG list.
   *
   * @param root    LOG root the higher layer passed in.
   * @param t       Transaction context 
   * @param first   Lower key bound for removal.
   * @param last    Upper key bound for removal.
   * @param config  see OMapManager
   */

  omap_rm_key_range_ret omap_rm_key_range(
    omap_root_t &log_root,
    Transaction &t,
    const std::string &first,
    const std::string &last) final;

  /**
   * omap_rm_key
   *
   * clear a key in either object's LOG list 
   *
   *  - If the key can be satisfied by the LOG list — i.e., the LOG list
   *    contains the relevant entry — remove from the LOG by walking the
   *    list and stop.
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   * @param key        The key to remove.
   *
   */
  omap_rm_key_ret omap_rm_key(
    omap_root_t &log_root,
    Transaction &t,
    std::string key) final;


  omap_rm_keys_ret omap_rm_keys(
    omap_root_t &omap_root,
    Transaction &t,
    std::set<std::string> keys) final;

  /**
   * omap_clear
   *
   * Remove all entries of the object and free every LogNode of both lists,
   * the heads included.
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   *
   */
  omap_clear_ret omap_clear(omap_root_t &log_root,
    Transaction &t) final;


  /**
   * omap_iterate
   *
   * This routine first consults the LOG list (omap_type_t::LOG) to
   * perform a traveral, invoking the user-provided callback on
   * those entries
   *
   * Ordering & range:
   *  - If start_from.seek_type == LOWER_BOUND, we fetch keys in the half-open
   *    range [s, end) from the LOG list.
   *  - If start_from.seek_type == UPPER_BOUND, we fetch keys in the range
   *    (start, s] from the LOG list.
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   * @param start_from Seek hint: position string and LOWER/UPPER bound type.
   * @param callback  
   *
   */
  omap_iterate_ret omap_iterate(
    const omap_root_t &log_root,
    Transaction &t,
    ObjectStore::omap_iter_seek_t &start_from,
    omap_iterate_cb_t callback
  ) final;


  /**
   * find_kvs
   *
   * Add the live entries of the list at @dst with a key in [first, last] to
   * @kvs. If a key is live more than once, its newest value counts.
   */
  omap_list_iertr::future<>
  find_kvs(Transaction &t, laddr_t dst, const std::optional<std::string> &first,
    const std::optional<std::string> &last, std::map<std::string, bufferlist> &kvs);

  using log_load_extent_iertr = base_iertr;
  template <typename T>
  requires std::is_same_v<LogNode, T>
  log_load_extent_iertr::future<TCachedExtentRef<T>> log_load_extent(
    Transaction &t, laddr_t laddr, std::string begin, std::string end);

  // The newest live value of @key in the list at @dst
  omap_get_value_ret find_kv(Transaction &t, laddr_t dst, const std::string &key);

  /**
   * _log_set_key
   *
   *  - Fast path: if the current LOG node (head) has enough space for (key,value),
   *    get a mutable view within this transaction and append in place.
   *  - Split path: if appending would overflow the LOG node, allocate
   *  	a fresh LogNode extent, append the KV there, and link @head via
   *    prev_addr. For a normal log key, the new node becomes the new LOG
   *    head (update log_root) and inherits the dup head address. For a dup
   *    key, log_root does not change: the new node becomes the dup head,
   *    and the LOG head records its address.
   *
   * @param log_root  LOG root descriptor
   * @param t         Transaction context
   * @param head      Current append target
   * @param key       Key to set/append.
   * @param value     Value to set/append.
   *
   */
  omap_set_key_ret _log_set_key(omap_root_t &log_root,
    Transaction &t, LogNodeRef head, const std::string &key,
    const ceph::bufferlist &value);

  /**
   * link_new_node
   *
   * Put @node, a new LogNode, on top of @head. A head without live entries is
   * kept for the next entry, see remove_node(), but once it is not the head any
   * more, nothing goes into it and nothing is found in it, so nothing would
   * ever free it. If @head has no live entry, free it now, and let @node point
   * to the next older LogNode.
   *
   * Allocate all the LogNodes that go on top of @head before this call: one of
   * them could get the address of @head otherwise, and a caller that compares
   * addresses would not see that the head is a new one.
   *
   * @param t     Transaction context.
   * @param node  The new LogNode. The caller makes it the head.
   * @param head  The head of the list so far. Do not use it after this call.
   */
  omap_rm_key_ret link_new_node(Transaction &t, LogNodeRef node,
    LogNodeRef head);

  /**
   * remove_kv_set
   *
   * Remove the keys in @keys, which need not be a range, from the list at
   * @dst. This walks the list once for all the keys, because a walk for each
   * key costs O(keys * chain length), which dominates large pgmeta
   * transactions, and a key that is not there always costs a whole walk.
   *
   * An entry is marked as removed in the deletion bitmap of its LogNode. A
   * LogNode without other live entries is freed by remove_node(). If the value
   * of a key spans several LogNodes, all its chunks are removed.
   *
   * Unlike remove_kvs(), this does not delete a key range: only keys present
   * in @keys are removed, so keys that merely sort between them are left
   * alone.
   *
   * There should be one live copy of a key, but a list written by an older
   * version can have older copies of a non-log key. They do no harm while
   * there is a newer copy, so a caller that sets the key again only needs the
   * newest copy removed, and the walk ends when all keys are found. A caller
   * that removes a key for good needs @all_copies: the next older copy would
   * take the place of the removed one.
   *
   * @param t           Transaction context.
   * @param dst         Logical address of the head of the list.
   * @param keys        In/out. Keys to remove. Unless @all_copies, each key
   *                    found and removed is struck off, so on return the set
   *                    holds the keys that were not present.
   * @param all_copies  Walk the whole list and remove every copy.
   * @param clean       Also clean the LogNodes, see clean_node(). Only with
   *                    @all_copies.
   */
  omap_rm_key_ret remove_kv_set(Transaction &t, laddr_t dst,
    pending_keys_t &keys, bool all_copies, bool clean = false);

  // what clean_node() knows of the LogNodes it has seen in a walk
  struct clean_state_t {
    stale_keys_t stale_keys;
    unsigned cleaned = 0;
  };

  /**
   * clean_node
   *
   * Clean what older versions left behind in @node:
   *  - old copies of non-log keys that also have a newer live copy. A LogNode
   *    that began with the last chunk of a large value kept every copy of
   *    _fastinfo, can_rollback_to etc. that was ever written to it.
   *  - a LogNode without any live entry that is not the head.
   * Such LogNodes were never freed, and there can be very many, so one walk
   * cleans MAX_CLEANED_NODES of them at most, and the rest of the last value:
   * no transaction leaves a value without its last chunks.
   *
   * The trim of the pg log walks the whole list again and again, so that is
   * where this is called, for each LogNode from the head on.
   *
   * @param t        Transaction context.
   * @param state    In/out. One for the whole walk.
   * @param node     In/out. The LogNode, after the caller removed what it has
   *                 to. Its mutable version if this changes it.
   * @param changed  In/out. Whether there is something to do for the caller: if
   *                 @node has no live entry then, call remove_node().
   * @param is_head  Whether @node is the head.
   */
  void clean_node(Transaction &t, clean_state_t &state, LogNodeRef &node,
    bool &changed, bool is_head);

  /**
   * remove_kvs
   *
   * Remove the entries with a key in [first, last] from the list at @dst, and
   * free the LogNodes that have no live entry any more (see remove_node()).
   * This walks the list to its tail, unless @first is a log key: then it ends
   * at the first LogNode whose log entries are all older than @first.
   *
   * The LogNodes on the way are cleaned, see clean_node().
   *
   * @param t       Transaction context.
   * @param dst     Logical address of the head of the list
   * @param first   lower key bound. An empty string is before all keys.
   * @param last    upper key bound. Nothing is removed if it is before @first.
   *
   * @return omap_rm_key_ret 
   */
  omap_rm_key_ret remove_kvs(Transaction &t, laddr_t dst,
    std::string first, std::string last);

  
  /**
   * remove_node
   *
   * If @next is nullptr, the node is the head of the chain. In this case,
   * the node is not physically removed; instead, it is re-initialized
   * while preserving its prev pointer (if any) and its dup head address.
   *
   * Otherwise, the node is physically removed from the transaction manager,
   * and the next newer node (@next) is updated to bypass the removed node
   * by inheriting its prev address.
   *
   * @param t     Transaction context.
   * @param mut   The LogNode to be removed or re-initialized.
   * @param next  The next newer LogNode, whose prev address is @mut
   *              (nullptr if @mut is the head).
   *
   * @return the LogNode that now precedes the next older one: @next, as
   *         changed here, or @mut if it is the head
   */
  omap_rm_key_iertr::future<LogNodeRef> remove_node(Transaction &t,
    LogNodeRef mut,
    LogNodeRef next);

  base_iertr::future<laddr_t> get_dup_addr_from_root(Transaction &t, laddr_t addr);

  /**
   *
   * Support for multi-block KV pairs
   *
   * Each log_key_t contains a chunk_idx field to manage values
   * that span multiple LogNodes when the value size exceeds the
   * maximum capacity of a single LogNode.
   * For simplicity, we always create separate blocks for each chunk,
   * even if this may introduce some internal fragmentation.
   * TODO: Implement block packing to improve space efficiency.
   *
   * Layout example:
   *
   *                     log_root
   *                         |
   *                         v
   *        +-------------------------------+
   *        |  LogNode (1 KV, chunk_idx:2)  |
   *        |        (later chunk)          |
   *        +-------------------------------+
   *                         |
   *                         v
   *        +-------------------------------+
   *        |  LogNode (1 KV, chunk_idx:1)  |
   *        |        (earlier chunk)        |
   *        +-------------------------------+
   *
   * A chunk is always the first entry of its LogNode. The LogNode with the
   * last chunk becomes the head of the list, so later entries, of any key,
   * can follow the chunk in it. The other LogNodes have no other entry.
   */
  /**
   * read_multi_block_val
   *
   * Read the value whose last chunk is in @extent: the chunks before it are in
   * the next older LogNodes, one in each.
   *
   * @param t       Transaction context.
   * @param extent  LogNode with the last chunk, which must be live.
   * @param val     Out. The value.
   *
   * @return the LogNode with the first chunk, the oldest one of the value
   */
  omap_list_iertr::future<LogNodeRef>
  read_multi_block_val(Transaction &t, LogNodeRef extent, bufferlist &val);
  omap_set_key_ret
  _log_set_multi_block_key(omap_root_t &log_root,
    Transaction &t, LogNodeRef head,
    const std::string &key, const ceph::bufferlist &value);


  TransactionManager &tm;
};

// length of eversion_t::get_key_name(), "%010u.%020llu"
constexpr size_t PG_LOG_KEY_LEN = 10 + 1 + 20;

inline bool is_log_key(std::string_view s) {
  return (s.size() == PG_LOG_KEY_LEN &&
      (s[0] >= (0 + '0') && s[0] <= (9 + '0'))) ||
      s.starts_with("dup_");
}

inline bool is_pg_log_key(const std::string &s) {
  return (s.size() == PG_LOG_KEY_LEN &&
      (s[0] >= (0 + '0') && s[0] <= (9 + '0')));
}

inline bool is_dup_log_key(const std::string &s) {
  return s.starts_with("dup_");
}

inline bool is_ow_key(const std::string &s) {
  return s == fastinfo_key;
}

inline std::string get_ow_key() {
  return std::string(fastinfo_key);
}

bool is_continuous_fixed_width(const std::set<std::string>& keys);

}
