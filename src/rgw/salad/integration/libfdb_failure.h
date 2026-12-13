// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_FAILURE_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_FAILURE_H

#include "fdb/transaction_result.h"

#include <fmt/format.h>

#include <cerrno>
#include <concepts>
#include <exception>
#include <expected>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

namespace rgw::salad::integration::libfdb_failure {

namespace fdb = ceph::libfdb;

enum struct kind {
  backend,
  malformed_state,
  cancelled,
  timed_out,
  outcome_unknown,
  may_complete_later
};

// Error categories are part of the contract; a native number is not an errno.
inline int errno_for(const std::error_code code) noexcept
{
  if (code.value() > 0 &&
      (code.category() == std::generic_category() || code.category() == std::system_category())) {
    return -code.value();
  }

  return -EIO;
}

inline std::error_code exception_code(const std::exception_ptr& exception) noexcept
{
  if (!exception) {
    return {};
  }

  try {
    std::rethrow_exception(exception);
  } catch (const std::system_error& error) {
    return error.code();
  } catch (...) {
    return {};
  }
}

inline std::error_code control_code(const fdb::transaction_failure<>& failure) noexcept
{
  if (const auto* native = std::get_if<fdb::fdb_error>(&failure.cause)) {
    if (const auto* exception = std::get_if<std::exception_ptr>(&native->retry_error)) {
      const auto code = exception_code(*exception);
      // Recovery exceptions retain application origin; native recovery codes
      // have their own error_code alternative.
      return code.category() == fdb::fdb_error_category() ? std::error_code {} : code;
    }

    if (const auto* code = std::get_if<std::error_code>(&native->retry_error)) {
      return *code;
    }

    return native->code;
  }

  return exception_code(std::get<std::exception_ptr>(failure.cause));
}

inline kind classify(const fdb::transaction_failure<>& failure) noexcept
{
  if (failure.status.may_commit_later()) {
    return kind::may_complete_later;
  }

  if (failure.status.has_unknown_commit()) {
    return kind::outcome_unknown;
  }

  if (failure.status.commit == fdb::commit_status::committed) {
    return kind::backend;
  }

  const auto code = control_code(failure);

  if (code == std::errc::operation_canceled) {
    return kind::cancelled;
  }

  if (code == std::errc::timed_out ||
      (std::holds_alternative<fdb::fdb_error>(failure.cause) &&
       code == fdb::fdb_error_code::transaction_timed_out)) {
    return kind::timed_out;
  }

  if (failure.phase == fdb::transaction_phase::body) {
    const auto* native = std::get_if<fdb::fdb_error>(&failure.cause);

    if (!native || native->code.category() != fdb::fdb_error_category()) {
      return kind::malformed_state;
    }
  }

  return kind::backend;
}

inline std::string exception_message(const std::exception_ptr& exception)
{
  if (!exception) {
    return "no exception detail";
  }

  try {
    std::rethrow_exception(exception);
  } catch (const std::exception& error) {
    return error.what();
  } catch (...) {
    return "nonstandard exception";
  }
}

inline std::string code_message(const std::error_code code)
{
  return fmt::format("{}:{} ({})", code.category().name(), code.value(), code.message());
}

inline constexpr std::string_view phase_name(const fdb::transaction_phase phase) noexcept
{
  switch (phase) {
  case fdb::transaction_phase::setup: return "setup";
  case fdb::transaction_phase::body: return "body";
  case fdb::transaction_phase::commit: return "commit";
  case fdb::transaction_phase::commit_observation: return "commit observation";
  }

  std::unreachable();
}

inline constexpr std::string_view commit_name(const fdb::commit_status status) noexcept
{
  switch (status) {
  case fdb::commit_status::not_submitted: return "not submitted";
  case fdb::commit_status::not_committed: return "not committed";
  case fdb::commit_status::committed: return "committed";
  case fdb::commit_status::unknown_result: return "unknown result";
  case fdb::commit_status::unconfirmed: return "unconfirmed";
  }

  std::unreachable();
}

inline std::string describe(const fdb::transaction_failure<>& failure)
{
  auto cause = std::string {};
  auto recovery = std::string {"none"};

  if (const auto* native = std::get_if<fdb::fdb_error>(&failure.cause)) {
    cause = code_message(native->code);

    if (native->exception) {
      cause.append(": ").append(exception_message(native->exception));
    }

    std::visit([&recovery](const auto& value) {
      using value_type = std::remove_cvref_t<decltype(value)>;

      if constexpr (std::same_as<value_type, std::error_code>) {
        recovery = code_message(value);
      }

      if constexpr (std::same_as<value_type, std::exception_ptr>) {
        recovery = exception_message(value);
      }
    }, native->retry_error);
  }

  if (const auto* exception = std::get_if<std::exception_ptr>(&failure.cause)) {
    cause = exception_message(*exception);
  }

  return fmt::format(
    "libfdb {} failure after {} attempt(s): {}; commit={}; prior unknown={}; "
    "first unknown={}; duplicate possible={}; may complete later={}; recovery={}",
    phase_name(failure.phase), failure.status.attempts, cause, commit_name(failure.status.commit),
    failure.status.prior_unknown_commit
      ? commit_name(*failure.status.prior_unknown_commit) : "none",
    failure.status.first_unknown_commit_error
      ? code_message(*failure.status.first_unknown_commit_error) : "none",
    failure.status.duplicate_commit_possible, failure.status.may_commit_later(), recovery);
}

inline int errno_for(const fdb::transaction_failure<>& failure) noexcept
{
  switch (classify(failure)) {
  case kind::cancelled: return -ECANCELED;
  case kind::timed_out: return -ETIMEDOUT;
  case kind::outcome_unknown:
  case kind::may_complete_later:
  case kind::malformed_state: return -EIO;
  case kind::backend: break;
  }

  const auto* native = std::get_if<fdb::fdb_error>(&failure.cause);

  if (native && native->code.category() == fdb::fdb_error_category() &&
      failure.phase != fdb::transaction_phase::commit_observation &&
      (failure.status.commit == fdb::commit_status::not_submitted ||
       failure.status.commit == fdb::commit_status::not_committed) &&
      fdb::retryable(native->code)) {
    if (std::holds_alternative<std::monostate>(native->retry_error)) {
      return -EAGAIN;
    }

    if (const auto* recovery = std::get_if<std::error_code>(&native->retry_error);
        recovery && recovery->category() == fdb::fdb_error_category() && fdb::retryable(*recovery)) {
      return -EAGAIN;
    }
  }

  return -EIO;
}

// The mapped code serves errno-only callers; the complete evidence stays owned.
class error final : public std::system_error {
  fdb::transaction_failure<> evidence;

 public:
  explicit error(fdb::transaction_failure<> failure)
    : std::system_error(std::error_code {-errno_for(failure), std::generic_category()},
                        describe(failure)),
      evidence(std::move(failure))
  {}

  const fdb::transaction_failure<>& details() const noexcept { return evidence; }
  kind classification() const noexcept { return classify(evidence); }
};

[[noreturn]] inline void raise(fdb::transaction_failure<> failure)
{
  // Preserve domain exception identity only when this attempt is known not to
  // have committed and no earlier submission remains uncertain.
  if (!failure.status.has_unknown_commit() && failure.phase == fdb::transaction_phase::body &&
      (failure.status.commit == fdb::commit_status::not_submitted ||
       failure.status.commit == fdb::commit_status::not_committed)) {
    if (const auto* exception = std::get_if<std::exception_ptr>(&failure.cause);
        exception && *exception) {
      try {
        std::rethrow_exception(*exception);
      } catch (const fdb::libfdb_exception&) {
        // Application-origin native-looking exceptions must not become retryable native failures.
      } catch (const std::system_error& error) {
        if (error.code().category() == std::generic_category() ||
            error.code().category() == std::system_category()) {
          throw;
        }
      } catch (const std::exception&) {
        throw;
      } catch (...) {
        // Preserve the nonstandard exception in the structured evidence.
      }
    }
  }

  throw error {std::move(failure)};
}

template <typename ValueT>
ValueT take_result(std::expected<ValueT, fdb::transaction_failure<>>&& result)
{
  if (!result) {
    raise(std::move(result.error()));
  }

  return std::move(*result);
}

inline int errno_for(const std::exception_ptr& exception) noexcept
{
  try {
    if (exception) {
      std::rethrow_exception(exception);
    }
  } catch (const error& failure) {
    return -failure.code().value();
  } catch (const fdb::libfdb_exception&) {
    // Unstructured library exceptions cannot establish completion knowledge.
    return -EIO;
  } catch (const std::system_error& failure) {
    return errno_for(failure.code());
  } catch (const std::invalid_argument&) {
    return -EINVAL;
  } catch (...) {
    return -EIO;
  }

  return -EIO;
}

} // namespace rgw::salad::integration::libfdb_failure

#endif // RGW_SALAD_INTEGRATION_LIBFDB_FAILURE_H
