// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// In-tree (not installed) Boost.Asio / optional_yield adapter for
// librados-percolator, for callers such as RGW that run on coroutines:
//
//   int r = rados::percolator::run(client, y, [&](Txn& txn) { ... });
//
// With a yield context in `y`, the request is submitted with
// Client::run_async() (or snapshot_*_async()) and the coroutine is suspended;
// it is resumed on its own executor when the request completes, and the
// completion holds work on that executor meanwhile, so its io_context does not
// run out of work. The calling thread is never blocked. With an empty
// optional_yield (null_yield), the blocking Client call is made instead.
//
// Because the coroutine stays suspended until the request completes, the body
// may capture the caller's locals by reference, as with the blocking call. The
// body itself runs on a library worker thread, not on the caller's executor:
// it must not use `y` or anything else bound to the caller's executor (pass
// null_yield to blocking calls made in it). The body is stored in a
// std::function, so it must be copyable.
//
// Exceptions thrown by the body propagate to the caller in both modes.
// Cancellation (asio cancellation slots) is not supported: once submitted, a
// request runs to completion.
//
// If the Client refuses the request (-EBUSY when its pool and queue are full,
// -ESHUTDOWN), the coroutine is still suspended once and resumed with that
// error, as librados_asio.h does for failed submissions.

#pragma once

#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>

#include <boost/asio/async_result.hpp>
#include <boost/asio/execution/executor.hpp>

#include "common/async/completion.h"
#include "common/async/yield_context.h"
#include "include/rados/librados_percolator.hpp"

namespace rados::percolator {

namespace detail {

// Hands a ceph::async::Completion to a copyable std::function and posts it
// exactly once. The Completion holds work guards on the submitting executor and
// on the handler's executor until it is posted.
template <typename Signature>
struct SharedCompletion {
  using Ptr = std::unique_ptr<ceph::async::Completion<Signature>>;
  std::shared_ptr<Ptr> p;

  template <typename Executor, typename Handler>
  SharedCompletion(const Executor& ex, Handler&& h)
    : p(std::make_shared<Ptr>(
          ceph::async::Completion<Signature>::create(ex, std::forward<Handler>(h)))) {}

  template <typename... Args>
  void post(Args&&... args) const {
    ceph::async::post(std::move(*p), std::forward<Args>(args)...);
  }
};

} // namespace detail

/// Asio initiating function for Client::run_async(). Completion signature:
/// void(std::exception_ptr, int r, TxnStats). The exception_ptr carries an
/// exception thrown by the body (r is then -EIO); with a yield_context token
/// it is rethrown in the coroutine and the call returns tuple<int, TxnStats>.
template <boost::asio::execution::executor Executor, typename CompletionToken>
auto async_run(Executor ex, Client& client, TxnBody body, int max_retries,
               TxnOptions opts, CompletionToken&& token)
{
  return async_run(ex, client, std::move(body), TxnOnCommit{}, max_retries, opts,
                   std::forward<CompletionToken>(token));
}

/// async_run() with an on_commit callable (see Client::run_async()). It runs
/// on the library worker that ran the body, with the committed attempt only;
/// an exception it throws reaches the caller through the exception_ptr (r is
/// then 0 and the transaction is committed).
template <boost::asio::execution::executor Executor, typename CompletionToken>
auto async_run(Executor ex, Client& client, TxnBody body, TxnOnCommit on_commit,
               int max_retries, TxnOptions opts, CompletionToken&& token)
{
  using Signature = void(std::exception_ptr, int, TxnStats);
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, Executor ex, Client* client, TxnBody body,
          TxnOnCommit on_commit, int max_retries, TxnOptions opts) {
        detail::SharedCompletion<Signature> c(ex, std::move(handler));
        auto eptr = std::make_shared<std::exception_ptr>();
        TxnBody guarded = [body = std::move(body), eptr](Txn& txn) -> int {
          try {
            return body(txn);
          } catch (...) {
            *eptr = std::current_exception();
            return -EIO;
          }
        };
        TxnOnCommit guarded_oc;
        if (on_commit) {
          guarded_oc = [oc = std::move(on_commit), eptr](Txn& txn) {
            try {
              oc(txn);
            } catch (...) {
              *eptr = std::current_exception();
            }
          };
        }
        int r = client->run_async(
            std::move(guarded), std::move(guarded_oc),
            [c, eptr](int r, TxnStats stats) { c.post(*eptr, r, stats); },
            max_retries, opts);
        if (r < 0) {
          // Not accepted: the completion above will never run.
          c.post(std::exception_ptr{}, r, TxnStats{});
        }
      }, token, ex, &client, std::move(body), std::move(on_commit), max_retries, opts);
}

/// Asio initiating function for Client::snapshot_get_async(). Completion
/// signature: void(int r, SnapshotGetResult).
template <boost::asio::execution::executor Executor, typename CompletionToken>
auto async_snapshot_get(Executor ex, Client& client, const std::string& pool,
                        const std::string& oid, const std::string& key,
                        CompletionToken&& token)
{
  using Signature = void(int, SnapshotGetResult);
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, Executor ex, Client* client, const std::string& pool,
          const std::string& oid, const std::string& key) {
        detail::SharedCompletion<Signature> c(ex, std::move(handler));
        int r = client->snapshot_get_async(
            pool, oid, key,
            [c](int r, SnapshotGetResult res) { c.post(r, std::move(res)); });
        if (r < 0) {
          c.post(r, SnapshotGetResult{});
        }
      }, token, ex, &client, pool, oid, key);
}

/// Asio initiating function for Client::snapshot_scan_async(). Completion
/// signature: void(int r, SnapshotScanResult).
template <boost::asio::execution::executor Executor, typename CompletionToken>
auto async_snapshot_scan(Executor ex, Client& client, const std::string& pool,
                         const std::string& oid, const std::string& prefix,
                         uint32_t max_items, CompletionToken&& token)
{
  using Signature = void(int, SnapshotScanResult);
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, Executor ex, Client* client, const std::string& pool,
          const std::string& oid, const std::string& prefix, uint32_t max_items) {
        detail::SharedCompletion<Signature> c(ex, std::move(handler));
        int r = client->snapshot_scan_async(
            pool, oid, prefix, max_items,
            [c](int r, SnapshotScanResult res) { c.post(r, std::move(res)); });
        if (r < 0) {
          c.post(r, SnapshotScanResult{});
        }
      }, token, ex, &client, pool, oid, prefix, max_items);
}

/// optional_yield counterpart of Client::run(): same arguments, result and
/// out_stats. Suspends the coroutine instead of blocking when `y` is set.
template <typename Fn>
int run(Client& client, optional_yield y, Fn&& body, int max_retries = 20,
        TxnOptions opts = {}, TxnStats* out_stats = nullptr)
{
  if (y) {
    auto& yield = y.get_yield_context();
    auto [r, stats] = async_run(yield.get_executor(), client,
                                TxnBody(std::forward<Fn>(body)),
                                max_retries, opts, yield);
    if (out_stats) {
      *out_stats = stats;
    }
    return r;
  }
  return client.run(std::forward<Fn>(body), max_retries, opts, out_stats);
}

/// optional_yield counterpart of the two-callable Client::run(): on_commit
/// sees the committed attempt only. With a yield context it runs on the
/// library worker that ran the body (so, like the body, it must not use `y`);
/// with null_yield on the calling thread. Its exceptions propagate.
template <typename Fn, typename OnCommit,
          std::enable_if_t<std::is_invocable_v<OnCommit&, Txn&>, int> = 0>
int run(Client& client, optional_yield y, Fn&& body, OnCommit&& on_commit,
        int max_retries = 20, TxnOptions opts = {}, TxnStats* out_stats = nullptr)
{
  if (y) {
    auto& yield = y.get_yield_context();
    auto [r, stats] = async_run(yield.get_executor(), client,
                                TxnBody(std::forward<Fn>(body)),
                                TxnOnCommit(std::forward<OnCommit>(on_commit)),
                                max_retries, opts, yield);
    if (out_stats) {
      *out_stats = stats;
    }
    return r;
  }
  return client.run(std::forward<Fn>(body), std::forward<OnCommit>(on_commit),
                    max_retries, opts, out_stats);
}

/// optional_yield counterpart of Client::snapshot_get().
inline int snapshot_get(Client& client, optional_yield y,
                        const std::string& pool, const std::string& oid,
                        const std::string& key, ceph::bufferlist& out_val,
                        bool& out_found, uint64_t* out_read_ts = nullptr,
                        uint64_t* out_commit_ts = nullptr)
{
  if (y) {
    auto& yield = y.get_yield_context();
    auto [r, res] = async_snapshot_get(yield.get_executor(), client,
                                       pool, oid, key, yield);
    out_val = std::move(res.value);
    out_found = res.found;
    if (out_read_ts) *out_read_ts = res.read_ts;
    if (out_commit_ts) *out_commit_ts = res.commit_ts;
    return r;
  }
  return client.snapshot_get(pool, oid, key, out_val, out_found,
                             out_read_ts, out_commit_ts);
}

/// optional_yield counterpart of Client::snapshot_scan().
inline int snapshot_scan(Client& client, optional_yield y,
                         const std::string& pool, const std::string& oid,
                         const std::string& prefix,
                         std::map<std::string, ceph::bufferlist>& out_items,
                         uint32_t max_items = 1000,
                         uint64_t* out_read_ts = nullptr,
                         bool* out_more = nullptr)
{
  if (y) {
    auto& yield = y.get_yield_context();
    auto [r, res] = async_snapshot_scan(yield.get_executor(), client,
                                        pool, oid, prefix, max_items, yield);
    out_items = std::move(res.items);
    if (out_read_ts) *out_read_ts = res.read_ts;
    if (out_more) *out_more = res.more;
    return r;
  }
  return client.snapshot_scan(pool, oid, prefix, out_items, max_items,
                              out_read_ts, out_more);
}

} // namespace rados::percolator
