// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/libfdb_transaction.h"

#include "salad/integration/libfdb_metadata_projection.h"
#include "render/metadata_continuous_convergence.h"
#include "worker/metadata_projection.h"

#include <datum/render/fmt.h>
#include <catch2/catch_test_macros.hpp>

#include <cerrno>
#include <exception>
#include <expected>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <variant>

namespace fdb = ceph::libfdb;
namespace failure = rgw::salad::integration::libfdb_failure;
namespace projection = rgw::salad::integration::libfdb_metadata_projection_detail;
namespace transactions = rgw::salad::integration::libfdb_transaction_detail;
namespace op = rgw::salad::operation;
namespace worker = rgw::salad::worker;

namespace {

auto native_failure(const fdb::fdb_error_code code = fdb::fdb_error_code::not_committed,
                    const fdb::commit_status commit = fdb::commit_status::not_submitted)
{
  return fdb::transaction_failure<> {
    .cause = fdb::fdb_error {fdb::make_error_code(code), {}},
    .phase = fdb::transaction_phase::body,
    .status = {.attempts = 1, .commit = commit}
  };
}

class foreign_category final : public std::error_category {
 public:
  const char* name() const noexcept override { return "foreign"; }
  std::string message(int) const override { return "foreign failure"; }
};

struct domain_rejection final : std::runtime_error {
  using std::runtime_error::runtime_error;
};

template <typename BodyT>
concept accepted_body = requires(BodyT body, fdb::database_handle database,
                                 transactions::control control) {
  transactions::transact(database, control, body);
};

static_assert(accepted_body<decltype([](fdb::transaction_handle&) { return 1; })>);
static_assert(accepted_body<decltype([](fdb::transaction_handle&) {})>);
// This adapter has a plain-value/exception contract, not an expected nested inside a value.
static_assert(!accepted_body<decltype([](fdb::transaction_handle&) {
  return std::expected<int, int> {1};
})>);

} // namespace

TEST_CASE("SALAD preserves uncertain effects before classifying native errors", "[rgw][salad][fdb-failure]")
{
  for (const auto state : {fdb::commit_status::unknown_result, fdb::commit_status::unconfirmed}) {
    auto details = native_failure(fdb::fdb_error_code::transaction_timed_out, state);
    details.phase = fdb::transaction_phase::commit;
    details.status.attempts = 3;
    details.status.first_unknown_commit_error = fdb::make_error_code(
      fdb::fdb_error_code::commit_unknown_result);
    std::get<fdb::fdb_error>(details.cause).retry_error = std::make_exception_ptr(
      std::system_error {std::make_error_code(std::errc::operation_canceled)});
    const failure::error error {details};
    const auto pending = state == fdb::commit_status::unconfirmed;

    CHECK(error.classification() == (pending ? failure::kind::may_complete_later
                                           : failure::kind::outcome_unknown));
    CHECK(error.code() == std::errc::io_error);
    CHECK(error.details().phase == fdb::transaction_phase::commit);
    CHECK(error.details().status.attempts == 3);
    CHECK(error.details().status.first_unknown_commit_error ==
          fdb::fdb_error_code::commit_unknown_result);

    auto generated = projection::fdb_failure(error);
    REQUIRE_FALSE(generated);
    const auto& domain = std::get<op::metadata_generation_failure>(generated.error());
    CHECK(domain.kind == (pending ? op::metadata_generation_failure_kind::may_complete_later
                                 : op::metadata_generation_failure_kind::outcome_unknown));
    const auto continuous = projection::continuous_failure(std::move(generated.error()));
    CHECK(continuous.error().kind == (pending ? op::metadata_continuous_failure_kind::may_complete_later
                                             : op::metadata_continuous_failure_kind::outcome_unknown));
    CHECK(worker::metadata_projection_detail::status_for(continuous.error()).condition ==
          worker::metadata_projection_condition::failed);
    CHECK(std::string {error.what()}.find("recovery=") != std::string::npos);
    CHECK(std::string {error.what()}.find("first unknown=") != std::string::npos);
  }
}

TEST_CASE("SALAD retains earlier uncertainty and duplicate guarantees", "[rgw][salad][fdb-failure]")
{
  auto details = native_failure();
  details.status.prior_unknown_commit = fdb::commit_status::unconfirmed;
  CHECK(failure::classify(details) == failure::kind::may_complete_later);
  details.status.prior_unknown_commit = fdb::commit_status::unknown_result;
  CHECK(failure::classify(details) == failure::kind::outcome_unknown);
  details.status.prior_unknown_commit.reset();
  details.status.duplicate_commit_possible = true;
  CHECK(failure::classify(details) == failure::kind::may_complete_later);

  const auto exception = std::make_exception_ptr(domain_rejection {"application rejection"});
  details.cause = exception;
  try {
    failure::raise(details);
    FAIL("uncertainty was discarded");
  } catch (const failure::error& error) {
    CHECK(std::get<std::exception_ptr>(error.details().cause) == exception);
    CHECK(error.classification() == failure::kind::may_complete_later);
  }
}

TEST_CASE("SALAD keeps operation and recovery failures separate", "[rgw][salad][fdb-failure]")
{
  auto details = native_failure();
  details.status.attempts = 10;
  auto& native = std::get<fdb::fdb_error>(details.cause);
  native.exception = std::make_exception_ptr(fdb::libfdb_exception {
    native.code, "read projection evidence"
  });
  native.retry_error = fdb::make_error_code(fdb::fdb_error_code::transaction_timed_out);
  const failure::error timed_out {details};
  CHECK(timed_out.classification() == failure::kind::timed_out);
  CHECK(timed_out.code() == std::errc::timed_out);
  const auto& retained = std::get<fdb::fdb_error>(timed_out.details().cause);
  CHECK(retained.code == fdb::fdb_error_code::not_committed);
  CHECK(std::get<std::error_code>(retained.retry_error) == fdb::fdb_error_code::transaction_timed_out);
  CHECK(std::string {timed_out.what()}.find("read projection evidence") != std::string::npos);
  CHECK(std::string {timed_out.what()}.find("10 attempt(s)") != std::string::npos);

  native.retry_error = native.code;
  const failure::error stopped {details};
  CHECK(stopped.code() == std::errc::resource_unavailable_try_again);
  const auto generated = projection::fdb_failure(stopped);
  CHECK(std::get<op::metadata_generation_failure>(generated.error()).kind ==
        op::metadata_generation_failure_kind::target_unavailable);

  native.retry_error = std::make_error_code(std::errc::permission_denied);
  CHECK(failure::error {details}.code() == std::errc::io_error);
  native.retry_error = std::make_exception_ptr(std::runtime_error {"recovery policy failed"});
  CHECK(failure::error {details}.code() == std::errc::io_error);
  native.retry_error = std::make_exception_ptr(fdb::libfdb_exception {
    fdb::fdb_error_code::transaction_timed_out
  });
  CHECK(failure::error {details}.classification() == failure::kind::backend);
  CHECK(failure::error {details}.code() == std::errc::io_error);

  native.retry_error = std::make_exception_ptr(std::system_error {
    std::make_error_code(std::errc::operation_canceled)
  });
  CHECK(failure::error {details}.classification() == failure::kind::cancelled);
  CHECK(failure::error {details}.code() == std::errc::operation_canceled);
}

TEST_CASE("SALAD distinguishes domain exceptions from backend failures", "[rgw][salad][fdb-failure]")
{
  auto details = native_failure();
  details.cause = std::make_exception_ptr(domain_rejection {"contradiction"});
  CHECK_THROWS_AS(failure::raise(details), domain_rejection);
  details.cause = std::make_exception_ptr(std::system_error {
    std::error_code {ESTALE, std::generic_category()}
  });
  try {
    failure::raise(details);
    FAIL("stale domain request succeeded");
  } catch (const std::system_error& error) {
    CHECK(error.code() == std::error_code {ESTALE, std::generic_category()});
  }

  details.cause = std::make_exception_ptr(fdb::libfdb_exception {
    fdb::fdb_error_code::transaction_timed_out
  });
  try {
    failure::raise(details);
    FAIL("native-looking application error escaped its origin");
  } catch (const failure::error& error) {
    CHECK(error.classification() == failure::kind::malformed_state);
    CHECK(error.code() == std::errc::io_error);
    CHECK(std::holds_alternative<std::exception_ptr>(error.details().cause));
  }

  details.cause = fdb::fdb_error {std::make_error_code(std::errc::result_out_of_range), {}};
  const failure::error decode {details};
  CHECK(decode.classification() == failure::kind::malformed_state);
  CHECK(std::get<op::metadata_generation_failure>(projection::fdb_failure(decode).error()).kind ==
        op::metadata_generation_failure_kind::malformed_state);
  details.phase = fdb::transaction_phase::setup;
  CHECK(failure::classify(details) == failure::kind::backend);
}

TEST_CASE("SALAD errno boundaries reject native numbers and foreign categories", "[rgw][salad][fdb-failure]")
{
  const foreign_category foreign;
  CHECK(failure::errno_for(std::error_code {EAGAIN, foreign}) == -EIO);
  CHECK(failure::errno_for(std::make_exception_ptr(std::system_error {
    std::error_code {ESTALE, foreign}
  })) == -EIO);
  CHECK(failure::errno_for(std::make_exception_ptr(std::system_error {
    std::error_code {ESTALE, std::generic_category()}
  })) == -ESTALE);
  CHECK(failure::errno_for(std::make_exception_ptr(std::invalid_argument {"request"})) == -EINVAL);

  for (const auto native : {fdb::fdb_error_code::commit_unknown_result,
                            fdb::fdb_error_code::not_committed,
                            fdb::fdb_error_code::transaction_timed_out}) {
    CHECK(failure::errno_for(std::make_exception_ptr(fdb::libfdb_exception {native})) == -EIO);
  }

  auto details = native_failure(fdb::fdb_error_code::commit_unknown_result,
                                 fdb::commit_status::unknown_result);
  CHECK(failure::errno_for(std::make_exception_ptr(failure::error {details})) == -EIO);
  details = native_failure();
  CHECK(failure::errno_for(std::make_exception_ptr(failure::error {details})) == -EAGAIN);
}

TEST_CASE("SALAD publishes confirmed move-only and void results", "[rgw][salad][fdb-failure]")
{
  fdb::transaction_status committed {.attempts = 2, .commit = fdb::commit_status::committed};
  auto result = failure::take_result(fdb::transaction_result<std::unique_ptr<int>> {
    std::in_place, std::make_unique<int>(42), committed
  });
  REQUIRE(result.value);
  CHECK(*result.value == 42);
  CHECK(result.status.attempts == 2);
  CHECK(result.status.commit == fdb::commit_status::committed);
  CHECK(failure::take_result(fdb::transaction_result<void> {
    std::in_place, committed
  }).status.commit == fdb::commit_status::committed);

  auto observed = failure::take_result(fdb::observation_result<std::unique_ptr<int>> {
    std::in_place, std::make_unique<int>(17), fdb::transaction_status {.attempts = 1}
  });
  REQUIRE(observed.value);
  CHECK(*observed.value == 17);
  CHECK(observed.status.commit == fdb::commit_status::not_submitted);

  CHECK(fmt::format("{}", op::metadata_generation_failure_kind::outcome_unknown) == "outcome_unknown");
  CHECK(fmt::format("{}", op::metadata_continuous_failure_kind::may_complete_later) == "may_complete_later");
}
