/*
 * Ceph - scalable distributed file system
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 * SPDX-License-Identifier: LGPL-2.1-or-later
 */

#ifndef CEPH_RGW_FDB_CHECKED_H
 #define CEPH_RGW_FDB_CHECKED_H

#include "interface.h"
#include "scan.h"

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <functional>
#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>

namespace ceph::libfdb {

enum struct checked_access { read, read_write };
template <checked_access Access> class checked_view;
class checked_transactor;

namespace checked_detail {

// Literal-bearing deleted signatures explain misuse while remaining uncallable:
template <std::size_t N>
struct diagnostic_text final
{
 char value[N];

 public:
 consteval diagnostic_text(const char (&text)[N])
 {
  std::ranges::copy(text, value);
 }

};

template <diagnostic_text Explanation> struct rejected_operation final {};

inline constexpr diagnostic_text mutation_reason {
 "libfdb checked: cannot modify a read-only view; use the read/write callback view"
};
inline constexpr diagnostic_text commit_reason {
 "libfdb checked: the transactor owns commit; return from the callback instead"
};
inline constexpr diagnostic_text implicit_commit_reason {
 "libfdb checked: the transactor owns commit; omit commit_after_op from the data operation"
};
inline constexpr diagnostic_text recovery_reason {
 "libfdb checked: the transactor owns recovery; do not reset a callback view"
};
inline constexpr diagnostic_text control_reason {
 "libfdb checked: the transactor owns lifecycle and configuration; views provide data access only"
};
inline constexpr diagnostic_text callback_reason {
 "libfdb checked: callback must accept auto& or checked_transaction&; "
 "transaction_handle& is unrestricted"
};
inline constexpr diagnostic_text result_reason {
 "libfdb checked: return non-reference data or std::expected<T,E> with nothrow moves; "
 "bare unexpected is not a complete result"
};
inline constexpr diagnostic_text escape_reason {
 "libfdb checked: callback cannot return a transaction view, pointer or reference wrapper; "
 "return application data instead"
};

struct attempt final
{
 transaction_handle handle;

 const std::thread::id owner = std::this_thread::get_id();

 // A rejected foreign-thread caller may briefly retain the block after body exit:
 bool active = true;
};

class retire_attempt final
{
 attempt& current;

 public:
 explicit retire_attempt(attempt& state) noexcept : current(state)
 {}

 retire_attempt(const retire_attempt&) = delete;

 public:
 retire_attempt& operator=(const retire_attempt&) = delete;

 public:
 ~retire_attempt() { current.active = false; }

};

template <typename Fn> class invocation;

template <typename ...Args>
concept data_arguments = (not std::convertible_to<Args, commit_after_op> and ...);

template <typename ...Args>
concept get_arguments = data_arguments<Args...> and
 requires(transaction_handle handle, Args&& ...args) {
  ceph::libfdb::get(handle, std::forward<Args>(args)...);
 };

template <typename ...Args>
concept set_arguments = data_arguments<Args...> and
 requires(transaction_handle handle, Args&& ...args) {
  ceph::libfdb::set(handle, std::forward<Args>(args)...);
 };

template <typename ...Args>
concept erase_arguments = data_arguments<Args...> and
 requires(transaction_handle handle, Args&& ...args) {
  ceph::libfdb::erase(handle, std::forward<Args>(args)...);
 };

} // namespace checked_detail

template <checked_access Access, typename ...Args>
requires checked_detail::get_arguments<Args...>
decltype(auto) get(const checked_view<Access> txn, Args&& ...args);

template <typename ...Args>
requires checked_detail::set_arguments<Args...>
void set(checked_view<checked_access::read_write> txn, Args&& ...args);

template <typename ...Args>
requires checked_detail::erase_arguments<Args...>
void erase(checked_view<checked_access::read_write> txn, Args&& ...args);

template <checked_access Access, typename Output>
requires checked_detail::get_arguments<std::initializer_list<std::string_view>, Output&, read_mode>
decltype(auto) get(const checked_view<Access> txn, std::initializer_list<std::string_view> keys,
                   Output& output, read_mode mode = read_mode::serializable);

template <concepts::point_read_value ...Values, checked_access Access>
requires (0 < sizeof...(Values))
auto get_all(const checked_view<Access> txn,
              const std::array<std::string_view, sizeof...(Values)>& keys,
              read_mode mode = read_mode::serializable);

template <checked_access Access>
bool key_exists(const checked_view<Access> txn, const concepts::libfdb_key auto& key,
                 read_mode mode = read_mode::serializable);

template <checked_access Access>
std::string get_key(const checked_view<Access> txn, const key_selector& selector,
                     read_mode mode = read_mode::serializable);

template <checked_access Access>
checked_view<checked_access::read> read_only(const checked_view<Access> txn) noexcept;

// Views share attempt identity, but only the owning transactor controls its lifetime:
template <checked_access Access>
class checked_view final
{
 std::weak_ptr<checked_detail::attempt> origin;

 private:
 explicit checked_view(std::weak_ptr<checked_detail::attempt> current) noexcept
  : origin(std::move(current))
 {}

 public:
 checked_view(const checked_view&) noexcept = default;
 checked_view(checked_view&&) noexcept = default;

 public:
 checked_view& operator=(const checked_view&) noexcept = default;
 checked_view& operator=(checked_view&&) noexcept = default;

 public:
 auto raw_handle() const -> checked_detail::rejected_operation<
  "libfdb checked: a data view does not expose a native handle; use an unrestricted transaction">
  = delete;

 auto operator->() const -> checked_detail::rejected_operation<
  "libfdb checked: use get(txn, key, output); views do not expose a transaction handle"> = delete;

 private:
 auto lock() const
 {
  auto current = origin.lock();

  if (not current) {
   throw libfdb_exception(std::errc::invalid_argument,
                          "checked transaction view's attempt has expired");
  }

  // Reject other threads before reading the owner-thread-only active flag:
  if (current->owner != std::this_thread::get_id()) {
   throw libfdb_exception(std::errc::invalid_argument,
                          "synchronous checked transaction view used from another thread");
  }

  if (not current->active) {
   throw libfdb_exception(std::errc::invalid_argument,
                          "checked transaction view's attempt is closed");
  }

  return current;
 }

 template <typename Fn> friend class checked_detail::invocation;

 template <checked_access A, typename ...Args>
 requires checked_detail::get_arguments<Args...>
 friend decltype(auto) get(checked_view<A>, Args&& ...);

 template <typename ...Args>
 requires checked_detail::set_arguments<Args...>
 friend void set(checked_view<checked_access::read_write>, Args&& ...);

 template <typename ...Args>
 requires checked_detail::erase_arguments<Args...>
 friend void erase(checked_view<checked_access::read_write>, Args&& ...);

 template <checked_access A, typename Output>
 requires checked_detail::get_arguments<std::initializer_list<std::string_view>, Output&, read_mode>
 friend decltype(auto) get(checked_view<A>, std::initializer_list<std::string_view>, Output&, read_mode);

 template <concepts::point_read_value ...Values, checked_access A>
 requires (0 < sizeof...(Values))
 friend auto get_all(checked_view<A>,
                       const std::array<std::string_view, sizeof...(Values)>&, read_mode);

 template <checked_access A>
 friend bool key_exists(checked_view<A>, const concepts::libfdb_key auto&, read_mode);

 template <checked_access A>
 friend std::string get_key(checked_view<A>, const key_selector&, read_mode);

 template <checked_access A>
 friend checked_view<checked_access::read> read_only(checked_view<A>) noexcept;

};

using checked_transaction = checked_view<checked_access::read_write>;
using read_only_transaction = checked_view<checked_access::read>;

template <checked_access Access, typename ...Args>
requires checked_detail::get_arguments<Args...>
decltype(auto) get(const checked_view<Access> txn, Args&& ...args)
{
 auto current = txn.lock();

 return get(current->handle, std::forward<Args>(args)...);
}

template <typename ...Args>
requires checked_detail::set_arguments<Args...>
void set(const checked_transaction txn, Args&& ...args)
{
 auto current = txn.lock();

 set(current->handle, std::forward<Args>(args)...);
}

template <typename ...Args>
requires checked_detail::erase_arguments<Args...>
void erase(const checked_transaction txn, Args&& ...args)
{
 auto current = txn.lock();

 erase(current->handle, std::forward<Args>(args)...);
}

template <checked_access Access, typename Output>
requires checked_detail::get_arguments<std::initializer_list<std::string_view>, Output&, read_mode>
decltype(auto) get(const checked_view<Access> txn, std::initializer_list<std::string_view> keys,
                   Output& output, const read_mode mode)
{
 auto current = txn.lock();

 return get(current->handle, keys, output, mode);
}

template <concepts::point_read_value ...Values, checked_access Access>
requires (0 < sizeof...(Values))
auto get_all(const checked_view<Access> txn,
              const std::array<std::string_view, sizeof...(Values)>& keys, const read_mode mode)
{
 auto current = txn.lock();

 return get_all<Values...>(current->handle, keys, mode);
}

template <checked_access Access>
bool key_exists(const checked_view<Access> txn, const concepts::libfdb_key auto& key, const read_mode mode)
{
 auto current = txn.lock();

 return key_exists(current->handle, key, mode);
}

template <checked_access Access>
std::string get_key(const checked_view<Access> txn, const key_selector& selector, const read_mode mode)
{
 auto current = txn.lock();

 return get_key(current->handle, selector, mode);
}

template <checked_access Access>
read_only_transaction read_only(const checked_view<Access> txn) noexcept
{
 return read_only_transaction {txn.origin};
}

template <typename ...Args>
requires checked_detail::data_arguments<Args...>
auto set(read_only_transaction, Args&& ...)
 -> checked_detail::rejected_operation<checked_detail::mutation_reason> = delete;

template <typename ...Args>
requires checked_detail::data_arguments<Args...>
auto erase(read_only_transaction, Args&& ...)
 -> checked_detail::rejected_operation<checked_detail::mutation_reason> = delete;

template <checked_access Access>
auto commit(checked_view<Access>)
 -> checked_detail::rejected_operation<checked_detail::commit_reason> = delete;

template <checked_access Access>
auto reset_for_replay(checked_view<Access>, std::error_code)
 -> checked_detail::rejected_operation<checked_detail::recovery_reason> = delete;

template <checked_access Access>
auto reset_for_replay(checked_view<Access>, std::error_code, recovery_mode)
 -> checked_detail::rejected_operation<checked_detail::recovery_reason> = delete;

template <checked_access Access>
auto cancel(checked_view<Access>)
 -> checked_detail::rejected_operation<checked_detail::control_reason> = delete;

template <checked_access Access>
auto set_options(checked_view<Access>, const transaction_options&)
 -> checked_detail::rejected_operation<checked_detail::control_reason> = delete;

template <checked_access Access, typename ...Args>
requires (not checked_detail::data_arguments<Args...>)
auto set(checked_view<Access>, Args&& ...)
 -> checked_detail::rejected_operation<checked_detail::implicit_commit_reason> = delete;

template <checked_access Access, typename ...Args>
requires (not checked_detail::data_arguments<Args...>)
auto get(checked_view<Access>, Args&& ...)
 -> checked_detail::rejected_operation<checked_detail::implicit_commit_reason> = delete;

template <checked_access Access, typename Output, typename ...Flags>
requires (not checked_detail::data_arguments<Flags...>)
auto get(checked_view<Access>, std::initializer_list<std::string_view>, Output&, Flags&& ...)
 -> checked_detail::rejected_operation<checked_detail::implicit_commit_reason> = delete;

template <checked_access Access, typename ...Args>
requires (not checked_detail::data_arguments<Args...>)
auto erase(checked_view<Access>, Args&& ...)
 -> checked_detail::rejected_operation<checked_detail::implicit_commit_reason> = delete;

namespace checked_detail {

template <typename T> inline constexpr bool retains_view = false;
template <checked_access Access> inline constexpr bool retains_view<checked_view<Access>> = true;
template <typename T> inline constexpr bool retains_view<T *> = retains_view<std::remove_cv_t<T>>;
template <typename T>
inline constexpr bool retains_view<std::reference_wrapper<T>> = retains_view<std::remove_cv_t<T>>;

template <typename Fn, typename ...Args>
using body_result = std::invoke_result_t<Fn&, checked_transaction&, std::decay_t<Args>&...>;

template <typename Fn, typename ...Args>
concept accepts_view = std::invocable<Fn&, checked_transaction&, std::decay_t<Args>&...>;

template <typename Fn, typename ...Args>
concept delivers_result = accepts_view<Fn, Args...> and
 concepts::supported_invocation_result<body_result<Fn, Args...>>;

template <typename Fn, typename ...Args>
concept body = delivers_result<Fn, Args...> and
 not retains_view<std::remove_cv_t<typename detail::invocation_result_traits<
   std::remove_cv_t<body_result<Fn, Args...>>>::value_type>> and
 not retains_view<std::remove_cv_t<typename detail::invocation_result_traits<
   std::remove_cv_t<body_result<Fn, Args...>>>::error_type>>;

template <typename Fn, typename ...Args>
consteval auto body_rejection()
{
 if constexpr (not accepts_view<Fn, Args...>) {
  return std::type_identity<rejected_operation<callback_reason>> {};
 }

 if constexpr (accepts_view<Fn, Args...> and not delivers_result<Fn, Args...>) {
  return std::type_identity<rejected_operation<result_reason>> {};
 }

 if constexpr (delivers_result<Fn, Args...>) {
  return std::type_identity<rejected_operation<escape_reason>> {};
 }
}

template <typename Fn, typename ...Args>
using rejected_body = typename decltype(body_rejection<Fn, Args...>())::type;

// The existing transactor owns binding, staged publication, native recovery, and commit:
template <typename Fn>
class invocation final
{
 std::reference_wrapper<Fn> fn;

 private:
 explicit invocation(Fn& callable) noexcept : fn(callable)
 {}

 friend class ceph::libfdb::checked_transactor;

 public:
 template <typename ...Args>
 requires std::invocable<Fn&, checked_transaction&, Args&...>
 decltype(auto) operator()(transaction_handle& handle, Args& ...args) const
 {
  auto current = std::make_shared<attempt>(handle);
  retire_attempt retirement {*current};
  checked_transaction txn {current};

  return std::invoke(fn.get(), txn, args...);
 }

};

} // namespace checked_detail

class checked_transactor final
{
 transactor ordinary;

 private:
 explicit checked_transactor(transactor runner)
  : ordinary(std::move(runner))
 {}

 friend checked_transactor checked(transactor);

 public:
 template <typename Fn, typename ...Args>
 requires checked_detail::body<Fn, Args...>
 [[nodiscard]] auto operator()(Fn&& fn, Args&& ...args) const noexcept
 {
  auto invocation = checked_detail::invocation<std::remove_reference_t<Fn>> {fn};

  return ordinary(invocation, std::forward<Args>(args)...);
 }

 template <typename Policy, typename Fn, typename ...Args>
 requires checked_detail::body<Fn, Args...>
 [[nodiscard]] auto operator()(retry_if<Policy> policy, Fn&& fn, Args&& ...args) const noexcept
 {
  auto invocation = checked_detail::invocation<std::remove_reference_t<Fn>> {fn};

  return ordinary(std::move(policy), invocation, std::forward<Args>(args)...);
 }

 template <typename Fn, typename ...Args>
 requires (not checked_detail::body<Fn, Args...>)
 auto operator()(Fn&&, Args&& ...) const -> checked_detail::rejected_body<Fn, Args...> = delete;

 template <typename Policy, typename Fn, typename ...Args>
 requires (not checked_detail::body<Fn, Args...>)
 auto operator()(retry_if<Policy>, Fn&&, Args&& ...) const
  -> checked_detail::rejected_body<Fn, Args...> = delete;

 template <typename Handle, typename Fn, typename ...Args>
 requires std::same_as<std::remove_cvref_t<Handle>, transaction_handle>
 auto operator()(Handle&&, Fn&&, Args&& ...) const -> checked_detail::rejected_operation<
  "libfdb checked: cannot borrow an unchecked shared handle; invoke the owning checked runner"> = delete;

};

[[nodiscard]] inline checked_transactor checked(transactor runner)
{
 return checked_transactor {std::move(runner)};
}

[[nodiscard]] inline checked_transactor checked(checked_transactor runner)
{
 return runner;
}

auto checked(transaction_handle) -> checked_detail::rejected_operation<
 "libfdb checked: a shared handle may have aliases; use checked(make_transactor(db))"> = delete;

} // namespace ceph::libfdb

#endif
