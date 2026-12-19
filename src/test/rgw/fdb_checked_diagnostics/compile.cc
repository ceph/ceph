/*
 * Ceph - scalable distributed file system
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#include "rgw/fdb/checked.h"
#include "rgw/fdb/fdb.h"

#include <expected>
#include <functional>
#include <map>
#include <string>
#include <system_error>

namespace lfdb = ceph::libfdb;
using rw = lfdb::checked_transaction;
using ro = lfdb::read_only_transaction;

#if BAD_CASE == 1
 void invalid(ro txn) { lfdb::set(txn, "key", 1); }
#endif
#if BAD_CASE == 2
 void invalid(ro txn) { lfdb::erase(txn, "key"); }
#endif
#if BAD_CASE == 3
 void invalid(rw txn) { lfdb::commit(txn); }
#endif
#if BAD_CASE == 4
 void invalid(rw txn) { lfdb::reset_for_replay(txn, std::error_code{}); }
#endif
#if BAD_CASE == 5
 void invalid(rw txn) { lfdb::set(txn, "key", 1, lfdb::commit_after_op::commit); }
#endif
#if BAD_CASE == 6
 void invalid(rw txn, std::string& output)
 {
  lfdb::get(txn, "key", output, lfdb::commit_after_op::commit);
 }
#endif
#if BAD_CASE == 7
 void invalid(rw txn, std::string& output)
 {
  lfdb::get(txn, "key", output, lfdb::read_mode::snapshot, lfdb::commit_after_op::commit);
 }
#endif
#if BAD_CASE == 8
 void invalid(rw txn) { txn.raw_handle(); }
#endif
#if BAD_CASE == 9
 void invalid(rw txn) { txn->raw_handle(); }
#endif
#if BAD_CASE == 10
 void invalid(lfdb::checked_transactor& run)
 {
  run([](lfdb::transaction_handle&) {});
 }
#endif
#if BAD_CASE == 11
 void invalid(lfdb::checked_transactor& run) { run([](auto& txn) { return txn; }); }
#endif
#if BAD_CASE == 12
 void invalid(lfdb::checked_transactor& run, int& output)
 {
  run([&output](auto&) -> int& { return output; });
 }
#endif
#if BAD_CASE == 13
 void invalid(lfdb::transaction_handle txn) { lfdb::checked(txn); }
#endif
#if BAD_CASE == 14
 void invalid(lfdb::checked_transactor& run, lfdb::transaction_handle txn)
 {
  run(txn, [](auto&) {});
 }
#endif
#if BAD_CASE == 15
 void invalid(lfdb::checked_transactor& run)
 {
  run([](auto& txn) -> const std::expected<rw, int> { return txn; });
 }
#endif
#if BAD_CASE == 16
 void invalid(lfdb::checked_transactor& run)
 {
  run([](auto&) { return std::unexpected(42); });
 }
#endif
#if BAD_CASE == 17
 struct throwing_move final
 {
  throwing_move() = default;
  throwing_move(throwing_move&&) noexcept(false);
 };
 void invalid(lfdb::checked_transactor& run)
 {
  run([](auto&) { return throwing_move{}; });
 }
#endif

#if BAD_CASE == 0
 void valid(lfdb::checked_transactor& run)
 {
  const auto result = run([](auto& txn) {
   lfdb::set(txn, "key", 42);
   int value = 0;
   lfdb::get(lfdb::read_only(txn), "key", value);
   return value;
  });
  (void)result;
 }
#endif
#if BAD_CASE == 18
 void invalid(lfdb::checked_transactor& run) { run([](auto& txn) { return &txn; }); }
#endif
#if BAD_CASE == 19
 void invalid(lfdb::checked_transactor& run) { run([](auto& txn) { return std::ref(txn); }); }
#endif
#if BAD_CASE == 20
 void invalid(rw txn) { lfdb::erase(txn, "key", lfdb::commit_after_op::commit); }
#endif
#if BAD_CASE == 21
 void invalid(ro txn) { lfdb::commit(txn); }
#endif
#if BAD_CASE == 22
 void invalid(lfdb::checked_transactor& run)
 {
  run([](auto& txn) -> std::expected<void, rw> { return std::unexpected(txn); });
 }
#endif
#if BAD_CASE == 23
 void invalid(rw txn) { lfdb::set(txn, "key", 42, lfdb::commit_after_op::no_commit); }
#endif
#if BAD_CASE == 24
 struct implicit_commit final
 {
  operator lfdb::commit_after_op() const { return lfdb::commit_after_op::commit; }
 };
 void invalid(rw txn) { lfdb::set(txn, "key", 42, implicit_commit {}); }
#endif
#if BAD_CASE == 25
 void invalid(rw txn, lfdb::commit_after_op& flag)
 {
  lfdb::erase(txn, "key", std::ref(flag));
 }
#endif
#if BAD_CASE == 26
 void invalid(ro txn, std::map<std::string, std::string>& output)
 {
  lfdb::get(txn, {"key"}, output, lfdb::read_mode::snapshot, lfdb::commit_after_op::commit);
 }
#endif
#if BAD_CASE == 27
 void invalid(ro txn) { lfdb::set(txn, "key", 42, lfdb::commit_after_op::commit); }
#endif
#if BAD_CASE == 28
 void invalid(rw txn) { lfdb::cancel(txn); }
#endif
#if BAD_CASE == 29
 void invalid(rw txn) { lfdb::set_options(txn, {}); }
#endif
#if BAD_CASE == 30
 void invalid(rw txn)
 {
  lfdb::reset_for_replay(txn, lfdb::fdb_error_code::not_committed,
                         lfdb::recovery_mode::reuse_completed);
 }
#endif
