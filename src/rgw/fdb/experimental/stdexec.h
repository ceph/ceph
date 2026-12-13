// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 International Business Machines Corp. (IBM)
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_RGW_FDB_EXPERIMENTAL_STDEXEC_H
 #define CEPH_RGW_FDB_EXPERIMENTAL_STDEXEC_H

#if !defined(CEPH_LIBFDB_EXPERIMENTAL_NVIDIA_STDEXEC)

static_assert(false,
 "libfdb experimental concurrency requires LIBFDB_EXPERIMENTAL_CONCURRENCY=NVIDIA_STDEXEC");

#else

#include "operation.h"
#include "requests.h"
#include "../interface.h"

#include <exec/completion_signatures.hpp>
#include <exec/trampoline_scheduler.hpp>

#include <stdexec/execution.hpp>

#include <atomic>
#include <concepts>
#include <exception>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace ceph::libfdb::experimental {

namespace detail {

template <typename RequestT, typename ReceiverT>
class future_operation final
{
 using value_t = typename RequestT::value_type;

 struct stop_request final
 {
  future_operation& operation;

  void operator()() const noexcept
  {
   operation.cancellation_requested.store(true, std::memory_order_release);

   // Cancellation may complete inline and destroy the operation:
   RequestT::cancel(operation.state);
  }

 };

 using stop_token_t = std::conditional_t<RequestT::cancellable,
   stdexec::stop_token_of_t<stdexec::env_of_t<ReceiverT>>, stdexec::never_stop_token>;
 using stop_callback_t = stdexec::stop_callback_for_t<stop_token_t, stop_request>;

 RequestT request;

 ReceiverT receiver;

 typename RequestT::state_type state;

 std::optional<stop_callback_t> stop_callback;
 std::atomic_bool cancellation_requested = false;

 static void on_ready(FDBFuture *, void *context) noexcept
 {
  static_cast<future_operation *>(context)->complete();
 }

 void await_future() noexcept
 {
  FDBFuture *future = nullptr;

  try {
   future = request.pending_future(state);

   // An empty selection completes without manufacturing a database request.
   if (nullptr == future) {
    complete();
    return;
   }

   if constexpr (RequestT::cancellable) {
    stop_callback.emplace(stdexec::get_stop_token(stdexec::get_env(receiver)),
                          stop_request {*this});
   }
  } catch (...) {
   stop_callback.reset();
   stdexec::set_error(std::move(receiver), std::current_exception());
   return;
  }

  // Successful registration may complete inline and destroy this state:
  const auto error = fdb_future_set_callback(future, on_ready, this);

  if (0 != error) {
   complete(error);
  }
 }

 void complete(const fdb_error_t wait_error = 0) noexcept
 {
  // Synchronize cancellation before transferring future ownership to a result:
  stop_callback.reset();

  try {
   auto value = ::ceph::libfdb::experimental::detail::advance(request, state, wait_error);

   if (not value) {
    await_future();
    return;
   }

   if constexpr (std::same_as<value_t, std::tuple<>>) {
    stdexec::set_value(std::move(receiver));
    return;
   }

   if constexpr (not std::same_as<value_t, std::tuple<>>) {
    stdexec::set_value(std::move(receiver), std::move(*value));
   }
  } catch (const libfdb_exception& error) {
   if (fdb_error_code::operation_cancelled == error.code() and
       cancellation_requested.load(std::memory_order_acquire)) {
    stdexec::set_stopped(std::move(receiver));
    return;
   }

   stdexec::set_error(std::move(receiver), std::current_exception());
  } catch (...) {
   stdexec::set_error(std::move(receiver), std::current_exception());
  }
 }

 public:
 using operation_state_concept = stdexec::operation_state_tag;

 future_operation(RequestT request, ReceiverT receiver)
  : request(std::move(request)),
    receiver(std::move(receiver))
 {}

 future_operation(future_operation&&) = delete;

 future_operation& operator=(future_operation&&) = delete;

 public:
 void start() & noexcept
 {
  const auto token = stdexec::get_stop_token(stdexec::get_env(receiver));

  if (token.stop_requested()) {
   request.cancel_before_start();
   stdexec::set_stopped(std::move(receiver));
   return;
  }

  try {
   request.start(state);
  } catch (...) {
   stdexec::set_error(std::move(receiver), std::current_exception());
   return;
  }

  // Submitted commits and replay preparation retain their actual disposition:
  await_future();
 }

};

template <typename RequestT>
class future_sender final
{
 RequestT request;

 public:
 using sender_concept = stdexec::sender_tag;
 using value_t = typename RequestT::value_type;
 using completion_signatures = stdexec::completion_signatures<
   std::conditional_t<std::same_as<value_t, std::tuple<>>,
                      stdexec::set_value_t(), stdexec::set_value_t(value_t)>,
   stdexec::set_error_t(std::exception_ptr),
   stdexec::set_stopped_t()>;

 explicit future_sender(RequestT request)
  : request(std::move(request))
 {}

 public:
 template <stdexec::receiver_of<completion_signatures> ReceiverT>
 auto connect(ReceiverT receiver) &&
 {
  return future_operation<RequestT, ReceiverT> {std::move(request), std::move(receiver)};
 }

 [[nodiscard]] stdexec::env<> get_env() const noexcept { return {}; }

};

template <typename>
struct transaction_value_traits final
{
 static constexpr bool valid_shape = false;
 static constexpr bool supported = false;

 using stored_t = std::tuple<>;
};

template <typename ...ValueTs>
struct transaction_value_traits<std::variant<std::tuple<ValueTs...>>> final
{
 static constexpr bool valid_shape = true;
 static constexpr bool supported =
  ((not std::is_reference_v<ValueTs> and
    std::move_constructible<std::decay_t<ValueTs>>) and ...);

 using stored_t = std::tuple<std::decay_t<ValueTs>...>;
};

template <typename RequestT>
auto make_future_operation(RequestT request)
{
 return operation {future_sender {std::move(request)}};
}

template <typename FnT, typename ...ArgTs>
concept transaction_invocation =
 std::invocable<FnT&, transaction_handle&, ArgTs&...> and
 stdexec::sender<std::remove_cvref_t<
   std::invoke_result_t<FnT&, transaction_handle&, ArgTs&...>>>;

template <typename ...EnvTs>
using transaction_environment_t =
 std::tuple_element_t<0, std::tuple<EnvTs..., stdexec::env<>>>;

template <commit_after_op Completion, typename ValueT>
using owned_transaction_result = std::conditional_t<commit_after_op::commit == Completion,
 transaction_result<ValueT>, observation_result<ValueT>>;

template <bool WithResult, commit_after_op Completion, typename BodySenderT, typename ...EnvTs>
consteval auto transaction_completion_signatures()
{
 if constexpr (sizeof...(EnvTs) == 0 and stdexec::dependent_sender<BodySenderT>) {
  // Preserve the query until the receiver supplies the body's environment.
  return stdexec::get_completion_signatures<BodySenderT>();
 } else {
  using value_variants_t = stdexec::value_types_of_t<
   BodySenderT, transaction_environment_t<EnvTs...>, std::tuple, std::variant>;
  using value_traits_t = transaction_value_traits<value_variants_t>;

  static_assert(value_traits_t::valid_shape,
                "transaction bodies need exactly one successful completion shape");
  static_assert(not value_traits_t::valid_shape or value_traits_t::supported,
                "transaction sender results must be owning and movable");

  auto transform_values = []<typename ...ValueTs>() {
   if constexpr (WithResult) {
    using values_t = std::tuple<std::decay_t<ValueTs>...>;
    static_assert(std::is_nothrow_move_constructible_v<values_t>,
                  "structured transaction results must be nothrow movable");
    return stdexec::completion_signatures<
      stdexec::set_value_t(owned_transaction_result<Completion, values_t>)> {};
   }
   if constexpr (not WithResult) {
    return stdexec::completion_signatures<
      stdexec::set_value_t(std::decay_t<ValueTs>...)> {};
   }
  };
  auto transform_errors = []<typename ErrorT>() {
   static_assert(not WithResult or std::same_as<ErrorT, std::exception_ptr>,
                 "structured asynchronous bodies report errors as exception_ptr");
   return stdexec::completion_signatures<stdexec::set_error_t(ErrorT)> {};
  };

  return ::exec::transform_completion_signatures(
    stdexec::get_completion_signatures<BodySenderT, EnvTs...>(),
    transform_values,
    transform_errors,
    ::exec::keep_completion<stdexec::set_stopped_t> {},
    stdexec::completion_signatures<
      stdexec::set_error_t(std::exception_ptr),
      stdexec::set_stopped_t()> {});
 }
}

template <bool WithResult, typename InvocationT, typename ReceiverT, typename PolicyT,
          typename CommitRequestT, commit_after_op Completion>
class transaction_operation final
{
 using body_sender_t = std::remove_cvref_t<
   std::invoke_result_t<InvocationT&, transaction_handle&>>;
 using receiver_env_t = stdexec::env_of_t<ReceiverT>;
 using value_traits_t =
  transaction_value_traits<stdexec::value_types_of_t<
    body_sender_t, receiver_env_t, std::tuple, std::variant>>;
 using stored_values_t = typename value_traits_t::stored_t;

 ReceiverT receiver;

 transaction_handle txn;
 transaction_status status;

 database_handle dbh;
 std::optional<transaction_options> opts;

 InvocationT invocation;
 [[no_unique_address]] retry_if<PolicyT> policy;

 std::optional<stored_values_t> pending_values;
 [[no_unique_address]] std::conditional_t<WithResult,
   std::optional<transaction_failure<>>, std::monostate> recovery_failure;

 class attempt;

 struct body_receiver final
 {
  using receiver_concept = stdexec::receiver_tag;

  transaction_operation& operation;
  attempt& transaction_attempt;

  template <typename ...ValueTs>
  void set_value(ValueTs&& ...values) noexcept
  {
   operation.body_succeeded(transaction_attempt, std::forward<ValueTs>(values)...);
  }

  template <typename ErrorT>
  void set_error(ErrorT&& error) noexcept
  {
   operation.body_failed(std::forward<ErrorT>(error));
  }

  void set_stopped() noexcept { operation.body_stopped(); }

  [[nodiscard]] decltype(auto) get_env() const noexcept
  {
   return stdexec::get_env(operation.receiver);
  }

 };

 struct commit_receiver final
 {
  using receiver_concept = stdexec::receiver_tag;

  transaction_operation& operation;

  void set_value(const transaction_result<void> result) noexcept
  {
   operation.commit_completed(result);
  }

  void set_error(std::exception_ptr error) noexcept
  {
   operation.commit_failed(std::move(error));
  }

  void set_stopped() noexcept { operation.commit_stopped(); }

  [[nodiscard]] decltype(auto) get_env() const noexcept
  {
   return stdexec::get_env(operation.receiver);
  }

 };

 using body_operation_t =
  stdexec::connect_result_t<body_sender_t, body_receiver>;
 using commit_operation_t =
  stdexec::connect_result_t<future_sender<CommitRequestT>, commit_receiver>;
 using commit_state_t = std::conditional_t<commit_after_op::commit == Completion,
   commit_operation_t, std::monostate>;

 struct replay_receiver final
 {
  using receiver_concept = stdexec::receiver_tag;

  transaction_operation& operation;
  fdb_error_t error;

  void set_value() noexcept { operation.replay(error); }

  void set_error(std::exception_ptr failure) noexcept
  {
   operation.recovery_failed(std::move(failure));
  }

  void set_stopped() noexcept
  {
   operation.recovery_failed(cancelled_exception());
  }

  [[nodiscard]] decltype(auto) get_env() const noexcept
  {
   return stdexec::get_env(operation.receiver);
  }

 };

 class replay_operation_t final
 {
  using state_type = stdexec::connect_result_t<
   decltype(stdexec::starts_on(::exec::trampoline_scheduler {},
                              std::declval<future_sender<replay_request>>()) |
            stdexec::unstoppable),
   replay_receiver>;

  state_type state;

  public:
  // Finish on_error even when stopping: its disposition decides whether an
  // uncertain commit must be preserved instead of reporting cancellation.
  explicit replay_operation_t(transaction_operation& parent, const fdb_error_t error)
   : state(stdexec::connect(
     stdexec::starts_on(::exec::trampoline_scheduler {},
                       future_sender {replay_request {{}, parent.txn,
                         std::error_code(error, ::ceph::libfdb::fdb_error_category())}}) |
       stdexec::unstoppable,
     replay_receiver {parent, error}))
  {}

  void start() & noexcept { stdexec::start(state); }

 };

 class attempt final
 {
  body_operation_t body;

  commit_state_t commit;

  static commit_state_t connect_commit(transaction_operation& parent)
  {
   if constexpr (commit_after_op::commit == Completion) {
    return stdexec::connect(future_sender {CommitRequestT {parent.txn}},
                            commit_receiver {parent});
   }

   if constexpr (commit_after_op::no_commit == Completion) {
    return {};
   }
  }

  public:
  // connect() is lazy: the self-reference cannot be observed before start().
  explicit attempt(transaction_operation& parent)
   : body(stdexec::connect(parent.invocation(parent.txn),
                           body_receiver {parent, *this})),
     commit(connect_commit(parent))
  {}

  attempt(const attempt&) = delete;
  attempt(attempt&&) = delete;

  attempt& operator=(const attempt&) = delete;
  attempt& operator=(attempt&&) = delete;

  public:
  void start() noexcept { stdexec::start(body); }

  void start_commit() noexcept requires (commit_after_op::commit == Completion)
  {
   stdexec::start(commit);
  }

 };

 // Completion may destroy a child. Preserve body results in the parent before
 // replacing its operation; the trampoline bounds inline retry recursion.
 std::variant<std::monostate, attempt, replay_operation_t> active_operation;

 [[nodiscard]] bool stop_requested() const noexcept
 {
  return stdexec::get_stop_token(stdexec::get_env(receiver)).stop_requested();
 }

 void start_attempt() noexcept
 {
  pending_values.reset();

  try {
   core::next_attempt(status);
   ::ceph::libfdb::detail::prepare_invocation(invocation);
   active_operation.template emplace<attempt>(*this).start();
  } catch (...) {
   body_failed(std::current_exception());
  }
 }

 template <typename ...ValueTs>
 void body_succeeded(attempt& active_attempt, ValueTs&& ...values) noexcept
 {
  try {
   pending_values.emplace(std::forward<ValueTs>(values)...);
  } catch (...) {
   finish_error(std::current_exception());
   return;
  }

  if (stop_requested()) {
   body_stopped();
   return;
  }

  if constexpr (commit_after_op::no_commit == Completion) {
   core::publish_invocation(invocation);
   stdexec::set_value(std::move(receiver), observation_result<stored_values_t> {
     std::in_place, std::move(*pending_values), status});
   return;
  }

  if constexpr (commit_after_op::commit == Completion) {
   if constexpr (WithResult) {
    // Until the commit request reports its actual disposition, retain uncertainty.
    status.commit = commit_status::unconfirmed;
   }
   active_attempt.start_commit();
  }
 }

 template <typename ErrorT>
 void body_failed(ErrorT&& error) noexcept
 {
  pending_values.reset();

  if constexpr (WithResult) {
   static_assert(std::same_as<std::remove_cvref_t<ErrorT>, std::exception_ptr>);
   consider_failure(core::exception_failure(error, transaction_phase::body, status));
   return;
  }

  if constexpr (std::same_as<std::remove_cvref_t<ErrorT>, std::exception_ptr> or
                std::same_as<std::remove_cvref_t<ErrorT>, libfdb_exception>) {
   try {
    if (const auto replay_error = retryable_error(error, policy, status)) {
     prepare_replay(*replay_error);
     return;
    }
   } catch (...) {
    finish_error(std::current_exception());
    return;
   }
  }

  finish_error(std::forward<ErrorT>(error));
 }

 // The structured owner retains the original cause while policy/on_error run.
 void consider_failure(transaction_failure<> failure) noexcept
 {
  try {
   if (const auto error = core::retryable_error(failure, policy)) {
    if constexpr (WithResult) {
     recovery_failure.emplace(std::move(failure));
    }
    prepare_replay(*error);
    return;
   }
  } catch (...) {
   std::get<fdb_error>(failure.cause).retry_error = std::current_exception();
  }
  finish_failure(std::move(failure));
 }

 void finish_failure(transaction_failure<> failure) noexcept
 {
  core::finish_failed_attempt(txn, failure);
  pending_values.reset();
  if constexpr (WithResult) {
   stdexec::set_value(std::move(receiver),
     owned_transaction_result<Completion, stored_values_t> {std::unexpected(std::move(failure))});
  }
  if constexpr (not WithResult) {
   finish_error(core::failure_exception(failure));
  }
 }

 void commit_failed(std::exception_ptr error) noexcept
 {
  if constexpr (WithResult) {
   finish_failure(core::exception_failure(error, transaction_phase::commit_observation, status));
  }
  if constexpr (not WithResult) {
   finish_error(std::move(error));
  }
 }

 void commit_stopped() noexcept
 {
  if constexpr (WithResult) {
   // The request cannot stop after submission: this is a pre-start stop.
   status.commit = commit_status::not_submitted;
   finish_failure(core::exception_failure(cancelled_exception(), transaction_phase::commit, status));
   return;
  }
  body_stopped();
 }

 void recovery_failed(std::exception_ptr error) noexcept
 {
  if constexpr (WithResult) {
   auto failure = std::move(*recovery_failure);
   auto& native = std::get<fdb_error>(failure.cause);
   try {
    std::rethrow_exception(error);
   } catch (const libfdb_exception& recovery) {
    native.retry_error = recovery.code();
   } catch (...) {
    native.retry_error = std::move(error);
   }
   finish_failure(std::move(failure));
  }
  if constexpr (not WithResult) {
   finish_error(std::move(error));
  }
 }

 void prepare_replay(const fdb_error_t error) noexcept
 {
  pending_values.reset();

  if (stop_requested()) {
   replay(error);
   return;
  }

  try {
   active_operation.template emplace<replay_operation_t>(*this, error).start();
  } catch (...) {
   recovery_failed(std::current_exception());
  }
 }

 void body_stopped() noexcept
 {
  if constexpr (WithResult) {
   finish_failure(core::exception_failure(cancelled_exception(),
     txn ? transaction_phase::body : transaction_phase::setup, status));
   return;
  }
  if (txn) {
   ceph::libfdb::detail::finish_version_stamps(
     *txn, std::make_error_code(std::errc::operation_canceled));
  }
  pending_values.reset();
  stdexec::set_stopped(std::move(receiver));
 }

 void commit_completed(const transaction_result<void> commit) noexcept
 {
  core::observe_commit(status, commit ? commit->status : commit.error().status);
  if (commit) {
   ::ceph::libfdb::detail::publish_invocation(invocation);

   if constexpr (WithResult) {
    stdexec::set_value(std::move(receiver), transaction_result<stored_values_t> {
      std::in_place, std::move(*pending_values), status});
   }
   if constexpr (not WithResult) {
    std::apply([this](auto&& ...values) noexcept {
      stdexec::set_value(std::move(receiver), std::forward<decltype(values)>(values)...);
    }, std::move(*pending_values));
   }
   return;
  }

  auto failure = commit.error();
  failure.status = status;
  if constexpr (WithResult) {
   consider_failure(std::move(failure));
   return;
  }
  try {
   if (const auto replay_error = core::retryable_error(failure, policy)) {
    prepare_replay(*replay_error);
    return;
   }
  } catch (...) {
   finish_error(std::current_exception());
   return;
  }

  finish_error(core::failure_exception(failure));
 }

 void replay(const fdb_error_t error) noexcept
 {
  pending_values.reset();

  if (not stop_requested()) {
   start_attempt();
   return;
  }

  if constexpr (WithResult) {
   recovery_failed(cancelled_exception());
   return;
  }

  if (retryable_not_committed(std::error_code(error, ::ceph::libfdb::fdb_error_category()))) {
   stdexec::set_stopped(std::move(receiver));
   return;
  }

  finish_error(make_fdb_exception_ptr(error));
 }

 template <typename ErrorT>
 void finish_error(ErrorT&& error) noexcept
 {
  if constexpr (WithResult) {
   static_assert(std::same_as<std::remove_cvref_t<ErrorT>, std::exception_ptr>);
   finish_failure(core::exception_failure(error,
     txn ? transaction_phase::body : transaction_phase::setup, status));
   return;
  }
  if (txn) {
   ::ceph::libfdb::detail::finish_version_stamps(
    *txn, std::make_error_code(std::errc::operation_canceled));
  }

  pending_values.reset();
  stdexec::set_error(std::move(receiver), std::forward<ErrorT>(error));
 }

 public:
 using operation_state_concept = stdexec::operation_state_tag;

 transaction_operation(database_handle database, std::optional<transaction_options> options,
                       InvocationT bound_invocation, retry_if<PolicyT> retry,
                       ReceiverT transaction_receiver)
  : receiver(std::move(transaction_receiver)),
    dbh(std::move(database)),
    opts(std::move(options)),
    invocation(std::move(bound_invocation)),
    policy(std::move(retry))
 {}

 transaction_operation(transaction_operation&&) = delete;

 transaction_operation& operator=(transaction_operation&&) = delete;

 public:
 void start() & noexcept
 {
  if (stop_requested()) {
   body_stopped();
   return;
  }

  try {
   txn = opts ? ::ceph::libfdb::make_transaction(std::move(dbh), std::move(*opts))
              : ::ceph::libfdb::make_transaction(std::move(dbh));
   opts.reset();
  } catch (...) {
   finish_error(std::current_exception());
   return;
  }

  start_attempt();
 }

};

template <bool WithResult, typename InvocationT, typename PolicyT, typename CommitRequestT,
          commit_after_op Completion>
class transaction_sender final
{
 using body_sender_t = std::remove_cvref_t<
   std::invoke_result_t<InvocationT&, transaction_handle&>>;

 database_handle dbh;
 std::optional<transaction_options> opts;

 InvocationT invocation;
 [[no_unique_address]] retry_if<PolicyT> policy;

 public:
 using sender_concept = stdexec::sender_tag;

 template <typename SelfT, typename ...EnvTs>
 static consteval auto get_completion_signatures()
 {
  return transaction_completion_signatures<WithResult, Completion, body_sender_t, EnvTs...>();
 }

 transaction_sender(database_handle database, std::optional<transaction_options> options,
                    InvocationT bound_invocation, retry_if<PolicyT> retry)
  : dbh(std::move(database)),
    opts(std::move(options)),
    invocation(std::move(bound_invocation)),
    policy(std::move(retry))
 {}

 public:
 template <stdexec::receiver ReceiverT>
 auto connect(ReceiverT receiver) &&
 {
  return transaction_operation<WithResult, InvocationT, ReceiverT, PolicyT, CommitRequestT, Completion> {
   std::move(dbh), std::move(opts),
   std::move(invocation), std::move(policy), std::move(receiver)
  };
 }

 [[nodiscard]] stdexec::env<> get_env() const noexcept { return {}; }

};

template <bool WithResult = false, typename CommitRequestT = commit_request<true>,
          commit_after_op Completion = commit_after_op::commit,
          typename InvocationT, typename PolicyT = void>
auto make_transaction_operation(database_handle dbh, std::optional<transaction_options> options,
                                 InvocationT invocation, retry_if<PolicyT> policy = {})
{
 static_assert(WithResult or commit_after_op::commit == Completion,
               "noncommitting transactions return structured owning observations");

 return operation {transaction_sender<WithResult, InvocationT, PolicyT, CommitRequestT, Completion> {
  std::move(dbh), std::move(options), std::move(invocation), std::move(policy)
 }};
}

} // namespace detail

} // namespace ceph::libfdb::experimental

#include "operations.h"

#endif // CEPH_LIBFDB_EXPERIMENTAL_NVIDIA_STDEXEC

#endif
