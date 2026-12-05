// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- // vim: ts=8 sw=2 smarttab ft=cpp
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#ifndef CEPH_FDB_INTERFACE_H
 #define CEPH_FDB_INTERFACE_H

#include "conversion.h"
#include "transaction.h"

#include <boost/container/small_vector.hpp>

#include <array>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <algorithm>
#include <iterator>
#include <ranges>

#include <concepts>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>
#include <type_traits>
#include <utility>

namespace ceph::libfdb {

namespace concepts {

template <typename ValueT>
concept point_read_value =
 std::default_initializable<ValueT> and
 (value_callback<ValueT> or decoded_value_sink<ValueT&>) and
 std::is_move_constructible_v<std::optional<ValueT>>;

template <typename IteratorT>
concept key_value_iterator =
 std::input_iterator<IteratorT> and
 requires(std::iter_reference_t<IteratorT> kv) {
  requires libfdb_key<decltype(kv.first)>;
  requires std::is_object_v<std::remove_reference_t<decltype(kv.second)>>;
 };

template <typename RangeT>
concept key_value_range =
 std::ranges::input_range<RangeT> and
 key_value_iterator<std::ranges::iterator_t<RangeT>>;

template <typename RangeT>
concept key_value_forward_range =
 std::ranges::forward_range<RangeT> and
 key_value_iterator<std::ranges::iterator_t<RangeT>>;

} // namespace concepts

/* This should be called when the application is all done with FoundationDB: */
inline void shutdown_libfdb()
{
 ::ceph::libfdb::detail::database_system::shutdown_fdb();
}

// By default, libfdb applies its internal database defaults:
inline database_handle create_database()
{
 return std::make_shared<database>();
}

inline database_handle create_database(connection_source source)
{
 return std::make_shared<database>(std::move(source), database_options {});
}

inline database_handle create_database(connection_source source,
                                       const database_options& dbopts,
                                       const network_options& netopts)
{
 return std::make_shared<database>(std::move(source), dbopts, netopts);
}

inline database_handle create_database(const database_options& dbopts,
                                       const network_options& netopts)
{
 return std::make_shared<database>(dbopts, netopts);
}

inline database_handle create_database(const database_options& opts)
{
 return create_database(opts, network_options{});
}

// Typed network options leave create_database({}) unambiguous:
inline database_handle create_database(const std::same_as<network_options> auto& opts)
{
 return create_database({}, opts);
}

inline database_handle create_database(connection_source source,
                                       const database_options& dbopts)
{
 return create_database(std::move(source), dbopts, network_options{});
}

namespace api {

[[nodiscard]] inline std::string client_version()
{
 const auto *version = fdb_get_client_version();

 if (nullptr == version) {
  throw libfdb_exception(libfdb_error_code::invalid_result, "invalid FDB client version");
 }

 return std::string(version);
}

[[nodiscard]] inline int max_version() noexcept
{
 return fdb_get_max_api_version();
}

} // namespace api

namespace system {

[[nodiscard]] inline double client_network_load(database_handle dbh)
{
 return detail::database_or_throw(dbh).client_network_load();
}

[[nodiscard]] inline std::string client_status_json(database_handle dbh)
{
 return detail::database_or_throw(dbh).client_status_json();
}

[[nodiscard]] inline std::uint64_t server_protocol(
  database_handle dbh,
  const std::uint64_t expected_version = 0)
{
 return detail::database_or_throw(dbh).server_protocol(expected_version);
}

inline void reboot_worker(database_handle dbh,
                          std::string_view address,
                          const bool check,
                          const int duration)
{
 detail::database_or_throw(dbh).reboot_worker(address, check, duration);
}

inline void force_recovery_with_data_loss(database_handle dbh,
                                          std::string_view dcid)
{
 detail::database_or_throw(dbh).force_recovery_with_data_loss(dcid);
}

inline void create_snapshot(database_handle dbh,
                            std::string_view uid,
                            std::string_view snap_command)
{
 detail::database_or_throw(dbh).create_snapshot(uid, snap_command);
}

} // namespace system

namespace detail {

// Scalar writes keep typical metadata encodings local while retaining heap fallback:
using scalar_encoding_buffer = boost::container::small_vector<std::uint8_t, 256>;

inline auto encode_scalar_value(const auto& value, scalar_encoding_buffer& buffer)
{
 return convert_to_buffer(value, buffer, zpp::bits::exact_enlarger {});
}

// String-like values share the length-prefixed byte encoding, including literals:
inline auto encode_scalar_value(const concepts::stringview_convertible auto& value,
                                scalar_encoding_buffer& buffer)
{
 return convert_to_buffer(std::string_view(value), buffer, zpp::bits::exact_enlarger {});
}

inline auto encode_scalar_value(const preencoded_value_view value, scalar_encoding_buffer&) noexcept
{
 return value.bytes;
}

template <typename OutValuesT>
struct value_collector_t final
{
 OutValuesT& out_values;

 void operator()(std::span<const std::uint8_t> out_data) const;
};

template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>>
decltype(auto) get_output_for(OutputTargetOrFnT&& output_target_or_fn)
{
 return std::forward<OutputTargetOrFnT>(output_target_or_fn);
}

template <typename OutputTargetOrFnT>
requires (not concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>>)
auto get_output_for(OutputTargetOrFnT&& output_target_or_fn)
{
 return value_collector_t {output_target_or_fn};
}

template <typename ValueT>
std::optional<ValueT> extract_optional_value(future_value future)
{
 std::optional<ValueT> value;

 extract_value(std::move(future), [&value](const auto bytes) {
  decltype(auto) decode = get_output_for(value.emplace());

  invoke_user_callback(decode, bytes);
 });

 return value;
}

template <typename ...ValueTs, std::size_t ...Indexes>
auto get_all_values(const transaction_handle& txn,
                     const std::array<std::string_view, sizeof...(ValueTs)>& keys,
                     const read_mode mode, std::index_sequence<Indexes...>)
{
 // Issue every read before waiting for any result:
 auto futures = std::array {transaction_get_value(*txn, as_byte_view(keys[Indexes]), mode)...};

 return std::tuple {extract_optional_value<ValueTs>(std::move(futures[Indexes]))...};
}

} // namespace detail

// Read independent keys in one transaction snapshot without serializing their submission:
template <concepts::point_read_value ...ValueTs>
requires (sizeof...(ValueTs) > 0)
[[nodiscard]] auto get_all(const transaction_handle& txn,
                           const std::array<std::string_view, sizeof...(ValueTs)>& keys,
                           const read_mode mode = read_mode::serializable)
{
 if (not txn or not *txn) {
  throw libfdb_exception(std::errc::invalid_argument, "get_all requires a transaction");
 }

 return detail::get_all_values<ValueTs...>(txn, keys, mode, std::index_sequence_for<ValueTs...> {});
}

[[nodiscard]] inline watch_handle make_watch(database_handle dbh,
                                             const transaction_options& options,
                                             const concepts::libfdb_key auto& key)
{
 return detail::in_transaction(std::move(dbh), options,
          [&key](transaction_handle& txn) {
            return make_watch(txn, key);
          });
}

[[nodiscard]] inline watch_handle make_watch(database_handle dbh,
                                             const concepts::libfdb_key auto& key)
{
 return make_watch(std::move(dbh), transaction_options {}, key);
}

[[nodiscard]] inline std::string get_key(database_handle dbh,
                                         const transaction_options& options,
                                         const key_selector& selector,
                                         const read_mode mode = read_mode::serializable)
{
 return detail::in_read_transaction(dbh, options,
          [&selector, mode](transaction_handle& txn) {
            return get_key(txn, selector, mode);
          });
}

[[nodiscard]] inline std::string get_key(database_handle dbh,
                                         const key_selector& selector,
                                         const read_mode mode = read_mode::serializable)
{
 return get_key(std::move(dbh), transaction_options {}, selector, mode);
}

template <typename FnT>
concept watch_callback =
 std::invocable<FnT&, std::string_view> &&
 std::is_void_v<std::invoke_result_t<FnT&, std::string_view>>;

template <typename FnT>
requires watch_callback<FnT>
void watched_loop(database_handle dbh,
                  const transaction_options& options,
                  const concepts::libfdb_key auto& key,
                  std::stop_token stop_token,
                  FnT&& fn)
{
 std::string watched_key(detail::as_libfdb_key_view(key));

 while (not stop_token.stop_requested() &&
        watch_event::changed ==
          make_watch(dbh, options, watched_key).wait_for_event(stop_token)) {
  std::invoke(fn, std::string_view(watched_key));
 }
}

template <typename FnT>
requires watch_callback<FnT>
void watched_loop(database_handle dbh,
                  const concepts::libfdb_key auto& key,
                  std::stop_token stop_token,
                  FnT&& fn)
{
 return watched_loop(std::move(dbh), transaction_options {}, key,
                     stop_token, std::forward<FnT>(fn));
}

/* watched_loop() runs until the watch is cancelled or an exception escapes.
 * For more complex stop behavior, see make_watch(), ready(), cancel(), and
 * wait_for_event(): */
template <typename FnT>
requires watch_callback<FnT>
void watched_loop(database_handle dbh,
                  const transaction_options& options,
                  const concepts::libfdb_key auto& key,
                  FnT&& fn)
{
 return watched_loop(std::move(dbh), options, key,
                     std::stop_token {}, std::forward<FnT>(fn));
}

template <typename FnT>
requires watch_callback<FnT>
void watched_loop(database_handle dbh, const concepts::libfdb_key auto& key, FnT&& fn)
{
 return watched_loop(std::move(dbh), transaction_options {}, key,
                     std::forward<FnT>(fn));
}

inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k, const auto& v,
                const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k), &v](const transaction_handle& active_txn) {
            detail::scalar_encoding_buffer encoded;

            return detail::transaction_set_kv_bytes(
              active_txn, key, detail::encode_scalar_value(v, encoded));
          });
}

// If someone gives us an explicit transaction handle, they almost certainly don't want to commit
// it (though they can always specify otherwise):
inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const auto& v)
{
 return set(txn, k, v, commit_after_op::no_commit);
}

// ...conversely, with a database handle given, we can assume they DO want to auto-commit:
inline void set(database_handle dbh,
                const transaction_options& options,
                const concepts::libfdb_key auto& k, const auto& v)
{
 return detail::in_transaction(std::move(dbh), options,
          detail::invoke_user_callback(std::in_place, [&k, &v](transaction_handle& txn) {
            return set(txn, k, v, commit_after_op::no_commit);
          }));
}

inline void set(database_handle dbh,
                const concepts::libfdb_key auto& k, const auto& v)
{
 return set(std::move(dbh), transaction_options {}, k, v);
}

template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
inline void set(transaction_handle txn,
                IteratorT b, SentinelT e,
                const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [&b, &e](const transaction_handle& active_txn) {
            detail::scalar_encoding_buffer encoded;

            for (; b != e; ++b) {
             const auto& kv = *b;
             detail::transaction_set_kv_bytes(active_txn,
                       detail::as_byte_view(kv.first),
                       detail::encode_scalar_value(kv.second, encoded));
            }
          });
}

template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
inline void set(transaction_handle txn, IteratorT b, SentinelT e)
{
 return set(std::move(txn), std::move(b), std::move(e), commit_after_op::no_commit);
}

template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
requires std::forward_iterator<IteratorT>
inline void set(database_handle dbh,
                const transaction_options& options,
                IteratorT b, SentinelT e)
{
 return detail::in_transaction(std::move(dbh), options,
          detail::invoke_user_callback(std::in_place, [b, e](transaction_handle& txn) {
            return set(txn, b, e, commit_after_op::no_commit);
          }));
}

template <concepts::key_value_iterator IteratorT, std::sentinel_for<IteratorT> SentinelT>
requires std::forward_iterator<IteratorT>
inline void set(database_handle dbh, IteratorT b, SentinelT e)
{
 return set(std::move(dbh), transaction_options {}, b, e);
}

inline void set(transaction_handle txn,
                concepts::key_value_range auto&& kvs,
                const commit_after_op commit_after)
{
 return set(txn,
            std::ranges::begin(kvs),
            std::ranges::end(kvs),
            commit_after);
}

inline void set(transaction_handle txn, concepts::key_value_range auto&& kvs)
{
 return set(txn, kvs, commit_after_op::no_commit);
}

inline void set(database_handle dbh,
                const transaction_options& options,
                concepts::key_value_forward_range auto&& kvs)
{
 // Database-handle operations may replay on retry, so the range must be multipass.
 return set(std::move(dbh), options, std::ranges::begin(kvs), std::ranges::end(kvs));
}

inline void set(database_handle dbh, concepts::key_value_forward_range auto&& kvs)
{
 return set(std::move(dbh), transaction_options {},
            std::forward<decltype(kvs)>(kvs));
}

inline void set(transaction_handle txn,
                const versioned_bytes& k,
                const auto& v,
                const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [&k, &v](const transaction_handle& active_txn) {
            detail::scalar_encoding_buffer encoded;

            return active_txn->set(k, detail::encode_scalar_value(v, encoded));
          });
}

inline void set(transaction_handle txn,
                const versioned_bytes& k,
                const auto& v)
{
 return set(txn, k, v, commit_after_op::no_commit);
}

inline void set(database_handle dbh,
                const transaction_options& options,
                const versioned_bytes& k,
                const auto& v)
{
 return detail::in_transaction(std::move(dbh), options,
          detail::invoke_user_callback(std::in_place, [&k, &v](transaction_handle& txn) {
            return set(txn, k, v, commit_after_op::no_commit);
          }));
}

inline void set(database_handle dbh,
                const versioned_bytes& k,
                const auto& v)
{
 return set(std::move(dbh), transaction_options {}, k, v);
}

// Version-stamped keys and values are strictly an either/or choice for a single set():
inline void set(transaction_handle,
                const versioned_bytes&,
                const versioned_bytes&,
                const commit_after_op) = delete;

inline void set(transaction_handle,
                const versioned_bytes&,
                const versioned_bytes&) = delete;

inline void set(database_handle,
                const transaction_options&,
                const versioned_bytes&,
                const versioned_bytes&) = delete;

inline void set(database_handle,
                const versioned_bytes&,
                const versioned_bytes&) = delete;

inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const versioned_bytes& v,
                const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k), &v](const transaction_handle& active_txn) {
            return active_txn->set(key, v);
          });
}

inline void set(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const versioned_bytes& v)
{
 return set(txn, k, v, commit_after_op::no_commit);
}

inline void set(database_handle dbh,
                const transaction_options& options,
                const concepts::libfdb_key auto& k,
                const versioned_bytes& v)
{
 return detail::in_transaction(std::move(dbh), options,
          detail::invoke_user_callback(std::in_place, [&k, &v](transaction_handle& txn) {
            return set(txn, k, v, commit_after_op::no_commit);
          }));
}

inline void set(database_handle dbh,
                const concepts::libfdb_key auto& k,
                const versioned_bytes& v)
{
 return set(std::move(dbh), transaction_options {}, k, v);
}

} // namespace ceph::libfdb

namespace ceph::libfdb::detail {

template <typename ValueT>
concept fdb_integer_value =
 std::integral<ValueT> and
 not std::same_as<std::remove_cv_t<ValueT>, bool>;

template <fdb_integer_value ValueT>
constexpr auto little_endian_integer(const std::span<const std::uint8_t> bytes)
{
 if (sizeof(ValueT) < std::size(bytes)) {
  throw libfdb_exception {std::errc::invalid_argument, "FoundationDB integer value is too large"};
 }

 using unsigned_t = std::make_unsigned_t<ValueT>;

 unsigned_t out = 0;

 for (auto byte : bytes | std::views::reverse) {
  out <<= 8;
  out |= static_cast<unsigned_t>(byte);
 }

 return static_cast<ValueT>(out);
}

} // namespace ceph::libfdb::detail

namespace ceph::libfdb {

// Atomic operations enqueue FoundationDB server-side value mutations:
namespace atomic {

namespace detail {

inline auto byte_span(const std::string_view bytes)
{
 return ::ceph::libfdb::detail::as_byte_view(bytes);
}

template <typename FDBBytesT>
requires (not concepts::stringview_convertible<FDBBytesT>) and
         std::constructible_from<std::span<const std::uint8_t>, const FDBBytesT&>
inline auto byte_span(const FDBBytesT& bytes)
{
 return std::span<const std::uint8_t>(bytes);
}

inline constexpr auto integral_param =
 []<typename ValueT>(const ValueT value)
 requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
 {
  return ::ceph::libfdb::detail::little_endian_bytes(value);
 };

inline constexpr auto byte_param =
 []<typename FDBBytesT>(const FDBBytesT& value)
 requires requires(const FDBBytesT& x) { byte_span(x); }
 {
  return byte_span(value);
 };

inline void apply_atomic(transaction_handle txn, const concepts::libfdb_key auto& k,
                          const std::span<const std::uint8_t> operand,
                          const FDBMutationType kind, const commit_after_op commit_after)
{
 if (not txn or not *txn) {
  throw libfdb_exception(std::errc::invalid_argument, "atomic mutation requires a transaction");
 }

 return ceph::libfdb::detail::commit_noreplay(txn, commit_after,
          [key = ceph::libfdb::detail::as_byte_view(k), operand, kind]
          (const transaction_handle& active_txn) {
            return ceph::libfdb::detail::transaction_atomic_op(
             active_txn, key, operand, kind);
          });
}

template <FDBMutationType MutationKind, auto MaterializeParam, typename ParamT>
requires requires(const ParamT& value) { MaterializeParam(value); }
inline void atomic_op(transaction_handle txn, const concepts::libfdb_key auto& k,
                      const ParamT& param, const commit_after_op commit_after)
{
 const auto operand = MaterializeParam(param);

 return apply_atomic(std::move(txn), k, std::span<const std::uint8_t>(operand),
                       MutationKind, commit_after);
}

template <FDBMutationType MutationKind, auto MaterializeParam, typename ParamT>
requires requires(const ParamT& value) { MaterializeParam(value); }
inline void managed_atomic_op(database_handle dbh,
                              const transaction_options& options,
                              const concepts::libfdb_key auto& k,
                              const ParamT& param)
{
 return ceph::libfdb::detail::in_transaction(std::move(dbh), options,
          [&k, &param](transaction_handle& txn) {
            return atomic_op<MutationKind, MaterializeParam>(
             txn, k, param, commit_after_op::no_commit);
          });
}

template <FDBMutationType MutationKind, auto MaterializeParam, typename ParamT>
requires requires(const ParamT& value) { MaterializeParam(value); }
inline void atomic_op(database_handle dbh,
                       const concepts::libfdb_key auto& k, const ParamT& param)
{
 return managed_atomic_op<MutationKind, MaterializeParam>(
          std::move(dbh), transaction_options {}, k, param);
}

} // namespace detail

// Preserve exact byte widths and native mutation semantics without decoding or read/modify/write:
template <typename OperandT>
requires requires(const OperandT& bytes) { detail::byte_span(bytes); }
inline void apply(raw_t, transaction_handle txn, const FDBMutationType kind,
                   const concepts::libfdb_key auto& key, const OperandT& operand,
                   const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::apply_atomic(std::move(txn), key, detail::byte_span(operand), kind, commit_after);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void add(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const ValueT value,
                const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_ADD, detail::integral_param>(
  txn, k, value, commit_after);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void add(database_handle dbh,
                const transaction_options& options,
                const concepts::libfdb_key auto& k,
                const ValueT value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_ADD, detail::integral_param>(
  std::move(dbh), options, k, value);
}

template <typename ValueT>
requires ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void add(database_handle dbh,
                const concepts::libfdb_key auto& k,
                const ValueT value)
{
 return add(std::move(dbh), transaction_options {}, k, value);
}

template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void min(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const ValueT value,
                const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_MIN, detail::integral_param>(
  txn, k, value, commit_after);
}

template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void min(database_handle dbh,
                const transaction_options& options,
                const concepts::libfdb_key auto& k,
                const ValueT value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_MIN, detail::integral_param>(
  std::move(dbh), options, k, value);
}

template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void min(database_handle dbh,
                const concepts::libfdb_key auto& k,
                const ValueT value)
{
 return min(std::move(dbh), transaction_options {}, k, value);
}

template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void max(transaction_handle txn,
                const concepts::libfdb_key auto& k,
                const ValueT value,
                const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_MAX, detail::integral_param>(
  txn, k, value, commit_after);
}

template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void max(database_handle dbh,
                const transaction_options& options,
                const concepts::libfdb_key auto& k,
                const ValueT value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_MAX, detail::integral_param>(
  std::move(dbh), options, k, value);
}

template <typename ValueT>
requires (std::unsigned_integral<ValueT> && not std::same_as<ValueT, bool>)
inline void max(database_handle dbh,
                const concepts::libfdb_key auto& k,
                const ValueT value)
{
 return max(std::move(dbh), transaction_options {}, k, value);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_and(transaction_handle txn,
                    const concepts::libfdb_key auto& k,
                    const ValueT value,
                    const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_AND, detail::integral_param>(
  txn, k, value, commit_after);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_and(database_handle dbh,
                    const transaction_options& options,
                    const concepts::libfdb_key auto& k,
                    const ValueT value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_BIT_AND, detail::integral_param>(
  std::move(dbh), options, k, value);
}

template <typename ValueT>
requires ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_and(database_handle dbh,
                    const concepts::libfdb_key auto& k,
                    const ValueT value)
{
 return bit_and(std::move(dbh), transaction_options {}, k, value);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_or(transaction_handle txn,
                   const concepts::libfdb_key auto& k,
                   const ValueT value,
                   const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_OR, detail::integral_param>(
  txn, k, value, commit_after);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_or(database_handle dbh,
                   const transaction_options& options,
                   const concepts::libfdb_key auto& k,
                   const ValueT value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_BIT_OR, detail::integral_param>(
  std::move(dbh), options, k, value);
}

template <typename ValueT>
requires ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_or(database_handle dbh,
                   const concepts::libfdb_key auto& k,
                   const ValueT value)
{
 return bit_or(std::move(dbh), transaction_options {}, k, value);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_xor(transaction_handle txn,
                    const concepts::libfdb_key auto& k,
                    const ValueT value,
                    const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BIT_XOR, detail::integral_param>(
  txn, k, value, commit_after);
}

template <typename ValueT>
requires ::ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_xor(database_handle dbh,
                    const transaction_options& options,
                    const concepts::libfdb_key auto& k,
                    const ValueT value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_BIT_XOR, detail::integral_param>(
  std::move(dbh), options, k, value);
}

template <typename ValueT>
requires ceph::libfdb::detail::fdb_integer_value<ValueT>
inline void bit_xor(database_handle dbh,
                    const concepts::libfdb_key auto& k,
                    const ValueT value)
{
 return bit_xor(std::move(dbh), transaction_options {}, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_min(transaction_handle txn,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value,
                     const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BYTE_MIN, detail::byte_param>(
  txn, k, value, commit_after);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_min(database_handle dbh,
                     const transaction_options& options,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_BYTE_MIN, detail::byte_param>(
  std::move(dbh), options, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_min(database_handle dbh,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value)
{
 return byte_min(std::move(dbh), transaction_options {}, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_max(transaction_handle txn,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value,
                     const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_BYTE_MAX, detail::byte_param>(
  txn, k, value, commit_after);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_max(database_handle dbh,
                     const transaction_options& options,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_BYTE_MAX, detail::byte_param>(
  std::move(dbh), options, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void byte_max(database_handle dbh,
                     const concepts::libfdb_key auto& k,
                     const FDBBytesT& value)
{
 return byte_max(std::move(dbh), transaction_options {}, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void append_if_fits(transaction_handle txn,
                           const concepts::libfdb_key auto& k,
                           const FDBBytesT& value,
                           const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_APPEND_IF_FITS, detail::byte_param>(
  txn, k, value, commit_after);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void append_if_fits(database_handle dbh,
                           const transaction_options& options,
                           const concepts::libfdb_key auto& k,
                           const FDBBytesT& value)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_APPEND_IF_FITS, detail::byte_param>(
  std::move(dbh), options, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void append_if_fits(database_handle dbh,
                           const concepts::libfdb_key auto& k,
                           const FDBBytesT& value)
{
 return append_if_fits(std::move(dbh), transaction_options {}, k, value);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void compare_and_clear(transaction_handle txn,
                              const concepts::libfdb_key auto& k,
                              const FDBBytesT& expected,
                              const commit_after_op commit_after = commit_after_op::no_commit)
{
 return detail::atomic_op<FDB_MUTATION_TYPE_COMPARE_AND_CLEAR, detail::byte_param>(
  txn, k, expected, commit_after);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void compare_and_clear(database_handle dbh,
                              const transaction_options& options,
                              const concepts::libfdb_key auto& k,
                              const FDBBytesT& expected)
{
 return detail::managed_atomic_op<FDB_MUTATION_TYPE_COMPARE_AND_CLEAR, detail::byte_param>(
  std::move(dbh), options, k, expected);
}

template <typename FDBBytesT>
requires requires(const FDBBytesT& value) { detail::byte_span(value); }
inline void compare_and_clear(database_handle dbh,
                              const concepts::libfdb_key auto& k,
                              const FDBBytesT& expected)
{
 return compare_and_clear(std::move(dbh), transaction_options {}, k, expected);
}

} // namespace atomic

} // namespace ceph::libfdb

namespace ceph::libfdb {
// erase() in libfdb is clear() in FDB parlance:
inline void erase(::ceph::libfdb::transaction_handle txn, const query::expression auto& selection,
                  const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [&selection](const transaction_handle& active_txn) {
            query::for_each_interval(selection, [&active_txn](const ::ceph::libfdb::select& interval) {
              detail::transaction_clear_range(active_txn, interval);
            });
          });
}

inline void erase(::ceph::libfdb::transaction_handle txn, const query::expression auto& selection)
{
 return erase(txn, selection, commit_after_op::no_commit);
}

inline void erase(ceph::libfdb::database_handle dbh,
                  const transaction_options& options,
                  const query::expression auto& selection)
{
 return detail::in_transaction(std::move(dbh), options,
          [&selection](transaction_handle& txn) {
            return erase(txn, selection, commit_after_op::no_commit);
          });
}

inline void erase(ceph::libfdb::database_handle dbh,
                  const query::expression auto& selection)
{
 return erase(std::move(dbh), transaction_options {}, selection);
}

inline void erase(ceph::libfdb::transaction_handle txn,
                  const concepts::libfdb_key auto& k,
                  const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k)](const transaction_handle& active_txn) {
            return detail::transaction_clear_key_bytes(active_txn, key);
          });
}

inline void erase(::ceph::libfdb::transaction_handle txn, const concepts::libfdb_key auto& k)
{
 return erase(txn, k, commit_after_op::no_commit);
}

inline void erase(ceph::libfdb::database_handle dbh,
                  const transaction_options& options,
                  const concepts::libfdb_key auto& k)
{
 return detail::in_transaction(std::move(dbh), options,
          [&k](transaction_handle& txn) {
            return erase(txn, k, commit_after_op::no_commit);
          });
}

inline void erase(ceph::libfdb::database_handle dbh,
                  const concepts::libfdb_key auto& k)
{
 return erase(std::move(dbh), transaction_options {}, k);
}

namespace detail {

inline void mark_conflict(transaction_handle txn,
                          const query::expression auto& selection,
                          const FDBConflictRangeType type,
                          const read_conflict_mode mode = read_conflict_mode::anchored)
{
 bool marked = false;

 query::for_each_interval(selection, [&txn, &marked, type, mode](const ::ceph::libfdb::select& interval) {
  transaction_mark_conflict_range(txn, interval, type, mode);
  marked = true;
 });

 if (not marked) {
  throw libfdb_exception(std::errc::invalid_argument,
    "conflict expression must contain a non-empty range");
 }
}

} // namespace detail

// Mark explicit conflict ranges when transaction correctness depends on data
// that was not read or written through the ordinary libfdb operation path:
inline void mark_conflict_read(transaction_handle txn,
                                const query::expression auto& selection,
                                const read_conflict_mode mode)
{
 return detail::mark_conflict(std::move(txn), selection, FDB_CONFLICT_RANGE_TYPE_READ, mode);
}

inline void mark_conflict_read(transaction_handle txn,
                               const query::expression auto& selection)
{
 return detail::mark_conflict(txn, selection, FDB_CONFLICT_RANGE_TYPE_READ);
}

inline void mark_conflict_write(transaction_handle txn,
                                const query::expression auto& selection)
{
 return detail::mark_conflict(txn, selection, FDB_CONFLICT_RANGE_TYPE_WRITE);
}

inline void mark_conflict_read(transaction_handle txn,
                               const concepts::libfdb_key auto& lower_key,
                               const concepts::libfdb_key auto& upper_key)
{
 return mark_conflict_read(txn, query::between(lower_key, upper_key));
}

inline void mark_conflict_write(transaction_handle txn,
                                const concepts::libfdb_key auto& lower_key,
                                const concepts::libfdb_key auto& upper_key)
{
 return mark_conflict_write(txn, query::between(lower_key, upper_key));
}

inline void mark_conflict_read(transaction_handle txn,
                               const concepts::libfdb_key auto& key)
{
 return mark_conflict_read(txn, query::singleton(key));
}

inline void mark_conflict_write(transaction_handle txn,
                                const concepts::libfdb_key auto& key)
{
 return mark_conflict_write(txn, query::singleton(key));
}

template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::transaction_handle txn,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode, const commit_after_op commit_after)
{
 return detail::commit_noreplay(
   txn, commit_after,
   [key = detail::as_byte_view(key),
    &output_target_or_fn,
    mode](const transaction_handle& active_txn) {
     return active_txn->get(
       key, detail::get_output_for(output_target_or_fn), mode);
   });
}

template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::transaction_handle txn,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const commit_after_op commit_after)
{
 return get(txn, key, std::forward<OutputTargetOrFnT>(output_target_or_fn),
            read_mode::serializable, commit_after);
}

template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(::ceph::libfdb::transaction_handle txn,
                const concepts::libfdb_key auto& key, OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode = read_mode::serializable)
{
 return get(txn, key, std::forward<OutputTargetOrFnT>(output_target_or_fn),
            mode, commit_after_op::no_commit);
}

template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(ceph::libfdb::database_handle dbh,
                const transaction_options& options,
                const concepts::libfdb_key auto& key,
                OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode = read_mode::serializable)
{
 return detail::in_read_transaction(dbh, options,
          [&key, &output_target_or_fn, mode](transaction_handle& txn) {
            auto&& output = detail::get_output_for(output_target_or_fn);

            return get(txn, key,
                       detail::invoke_user_callback(std::in_place, std::ref(output)),
                       mode,
                       commit_after_op::no_commit);
          });
}

template <typename OutputTargetOrFnT>
requires concepts::value_callback<std::remove_reference_t<OutputTargetOrFnT>> or
         concepts::decoded_value_sink<OutputTargetOrFnT&&>
inline bool get(ceph::libfdb::database_handle dbh,
                const concepts::libfdb_key auto& key,
                OutputTargetOrFnT&& output_target_or_fn,
                const read_mode mode = read_mode::serializable)
{
 return get(std::move(dbh), transaction_options {}, key,
            std::forward<OutputTargetOrFnT>(output_target_or_fn), mode);
}

// Adapt "out" to FDB's raw little-endian representation used by numeric atomic
// mutations, bypassing libfdb's ordinary decoding. With get(), a missing key
// leaves "out" unchanged; a value wider than ValueT throws:
template <detail::fdb_integer_value ValueT>
[[nodiscard]] constexpr auto as_fdb_integer(ValueT& out) noexcept
{
 return [&out](const std::span<const std::uint8_t> bytes) {
  out = detail::little_endian_integer<ValueT>(bytes);
 };
}

} // namespace ceph::libfdb

namespace ceph::libfdb {

// Does a key exist?
inline bool key_exists(transaction_handle txn,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode,
                       const commit_after_op commit_after)
{
 return detail::commit_noreplay(txn, commit_after,
          [key = detail::as_byte_view(k), mode](const transaction_handle& active_txn) {
            return active_txn->key_exists(key, mode);
          });
}

inline bool key_exists(transaction_handle txn,
                       const concepts::libfdb_key auto& k,
                       const commit_after_op commit_after)
{
 return key_exists(txn, k, read_mode::serializable, commit_after);
}

inline bool key_exists(transaction_handle txn,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode = read_mode::serializable)
{
 return key_exists(txn, k, mode, commit_after_op::no_commit);
}

inline bool key_exists(database_handle dbh,
                       const transaction_options& options,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode = read_mode::serializable)
{
 return detail::in_read_transaction(dbh, options,
          [&k, mode](transaction_handle& txn) {
            return key_exists(txn, k, mode, commit_after_op::no_commit);
          });
}

inline bool key_exists(database_handle dbh,
                       const concepts::libfdb_key auto& k,
                       const read_mode mode = read_mode::serializable)
{
 return key_exists(std::move(dbh), transaction_options {}, k, mode);
}

namespace detail {

template <typename OutValuesT>
void value_collector_t<OutValuesT>::operator()(std::span<const std::uint8_t> out_data) const
{
 ::ceph::libfdb::from::convert(out_data, out_values);
}

} // namespace detail

} // namespace ceph::libfdb

#endif
