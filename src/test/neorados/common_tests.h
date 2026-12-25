// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <chrono>
#include <concepts>
#include <coroutine>
#include <cstdlib>
#include <cstddef>
#include <exception>
#include <initializer_list>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <boost/asio/experimental/co_composed.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include "include/neorados/RADOS.hpp"

#include "common/dout.h"

#include "gtest/gtest.h"

/// \file test/neorados/common_tests.h
///
/// \brief Tools for testing neorados code
///
/// This is a set of utilities for testing code using the neorados
/// library, as well as for tests using C++20 Coroutines more generally.

/// \brief Get a random, unique pool name
///
/// Return a uniquified pool name specific to the host on which we are running.
///
/// \param prefix A prefix for the returned pool name
///
/// \return A unique pool name
std::string get_temp_pool_name(std::string_view prefix = {});

/// \brief Return a builder initialized with the test environment's client ID
inline neorados::RADOS::Builder create_test_builder() {
  auto b = neorados::RADOS::Builder{};
  if (const char* env_id = std::getenv("CEPH_CLIENT_ID")) {
    b.set_name(env_id);
  }
  return b;
}

/// \brief Create a RADOS pool
///
/// Create a RADOS pool, returning its ID on success.
///
/// \param r RADOS handle
/// \param pname Pool name
/// \param token Boost.Asio completion token
///
/// \return The ID of the newly created pool

// This is a bug in Boost. It's fixed in 1.87 and these pragmata can
// be removed then.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wmismatched-new-delete"
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, int64_t)> CompletionToken>
auto create_pool(neorados::RADOS& r,
		 std::string pname,
		 CompletionToken&& token)
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using boost::system::system_error;

  return asio::async_initiate<CompletionToken, void(error_code, int64_t)>
    (asio::experimental::co_composed<void(error_code, int64_t)>
     ([](auto state, neorados::RADOS& r, std::string pname) -> void {
       try {
	 co_await r.create_pool(pname, std::nullopt, asio::deferred);
	 auto pool = co_await r.lookup_pool(pname, asio::deferred);
	 co_return {error_code{}, pool};
       } catch (const system_error& e) {
	 co_return {e.code(), int64_t{}};
       }
     }, r.get_executor()),
     token, std::ref(r), std::move(pname));
}
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

/// \brief Create a FastEC pool with overwrites enabled
///
/// Creates an erasure-coded pool with k=2, m=1, and enables
/// ec_overwrites and ec_optimizations.
///
/// \param r RADOS handle
/// \param pname Pool name
/// \param token Boost.Asio completion token
///
/// \return The ID of the newly created pool
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wmismatched-new-delete"
template<boost::asio::completion_token_for<
           void(boost::system::error_code, int64_t)> CompletionToken>
auto create_fast_ec_pool(neorados::RADOS& r,
                         std::string pname,
                         CompletionToken&& token)
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using boost::system::system_error;

  return asio::async_initiate<CompletionToken, void(error_code, int64_t)>(
    asio::experimental::co_composed<void(error_code, int64_t)>(
      [](auto state, neorados::RADOS& r, std::string pname) -> void {
        try {
          // Create EC profile with k=2, m=1
          std::vector<std::string> profile_set = {
            fmt::format(
              R"({{"prefix": "osd erasure-code-profile set", "name": "testprofile-{}", )"
              R"( "profile": [ "k=2", "m=1", "crush-failure-domain=osd"]}})",
              pname)
          };
          co_await r.mon_command(std::move(profile_set), {}, nullptr, nullptr,
                                 asio::deferred);

          // Create EC pool
          std::vector<std::string> pool_create = {
            fmt::format(
              R"({{"prefix": "osd pool create", "pool": "{}", "pool_type":"erasure", )"
              R"("pg_num":8, "pgp_num":8, "erasure_code_profile":"testprofile-{}"}})",
              pname, pname)
          };
          co_await r.mon_command(std::move(pool_create), {}, nullptr, nullptr,
                                 asio::deferred);

          // Enable ec_overwrites
          std::vector<std::string> set_overwrites = {
            fmt::format(
              R"({{"prefix": "osd pool set", "pool": "{}", "var": "allow_ec_overwrites", "val": "true"}})",
              pname)
          };
          co_await r.mon_command(std::move(set_overwrites), {}, nullptr, nullptr,
                                 asio::deferred);

          // Enable ec_optimisations
          std::vector<std::string> set_optimisations = {
            fmt::format(
              R"({{"prefix": "osd pool set", "pool": "{}", "var": "allow_ec_optimizations", "val": "true"}})",
              pname)
          };
          co_await r.mon_command(std::move(set_optimisations), {}, nullptr, nullptr,
                                 asio::deferred);

          // Wait for OSD map to propagate to prevent race conditions
          co_await r.wait_for_latest_osd_map(asio::deferred);

          auto pool = co_await r.lookup_pool(pname, asio::deferred);
          co_return {error_code{}, pool};
        } catch (const system_error& e) {
          co_return {e.code(), int64_t{}};
        }
      }, r.get_executor()),
    token, std::ref(r), std::move(pname));
}
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

/// \brief Delete a FastEC pool and its profile
///
/// \param r RADOS handle
/// \param pool_id Pool ID to delete
/// \param pname Pool name (used for profile cleanup)
/// \param token Boost.Asio completion token
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wmismatched-new-delete"
template<boost::asio::completion_token_for<
           void(boost::system::error_code)> CompletionToken>
auto delete_fast_ec_pool(neorados::RADOS& r,
                         int64_t pool_id,
                         std::string pname,
                         CompletionToken&& token)
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using boost::system::system_error;

  return asio::async_initiate<CompletionToken, void(error_code)>(
    asio::experimental::co_composed<void(error_code)>(
      [](auto state, neorados::RADOS& r, int64_t pool_id, std::string pname) -> void {
        try {
          co_await r.delete_pool(pool_id, asio::deferred);

          std::vector<std::string> profile_rm = {
            fmt::format(
              R"({{"prefix": "osd erasure-code-profile rm", "name": "testprofile-{}"}})",
              pname)
          };
          co_await r.mon_command(std::move(profile_rm), {}, nullptr, nullptr,
                                 asio::deferred);

          std::vector<std::string> rule_rm = {
            fmt::format(
              R"({{"prefix": "osd crush rule rm", "name":"{}"}})",
              pname)
          };
          co_await r.mon_command(std::move(rule_rm), {}, nullptr, nullptr,
                                 asio::deferred);

          co_return {error_code{}};
        } catch (const system_error& e) {
          co_return {e.code()};
        }
      }, r.get_executor()),
    token, std::ref(r), pool_id, std::move(pname));
}
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

/// \brief Create a new, empty RADOS object
///
/// \param r RADOS handle
/// \param oid Object name
/// \param ioc Locator
/// \param token Boost.Asio completion token
template<boost::asio::completion_token_for<
  void(boost::system::error_code)> CompletionToken>
auto create_obj(neorados::RADOS& r, std::string_view oid,
		const neorados::IOContext& ioc,
		CompletionToken&& token)
{
  neorados::WriteOp op;
  op.create(true);
  return r.execute(oid, ioc, std::move(op),
		   std::forward<CompletionToken>(token));
}

/// \brief Expect one of several errors from a coroutine
///
/// \param coro Awaitable coroutine
/// \param ec Valid errors
boost::asio::awaitable<void>
expect_error_code(auto&& coro, auto ...ecs) {
  bool failed = false;
  try {
    co_await std::move(coro);
  } catch (const boost::system::system_error& e) {
    failed = true;
    auto h = [c = e.code()](auto t) -> bool { return t == c; };
    EXPECT_TRUE((h(ecs) || ...))
      << "Got unexpected error code " << e.code().message() << ".";
  }
  EXPECT_TRUE(failed) << "Operation did not error at all.";
  co_return;
}

/// \brief Test harness for C++20 Coroutines
///
/// C++20 coroutines are better than what we had before, but don't
/// play well with RAII. There's no good way to run a coroutine from a
/// destructor, especially in a single-threaded, non-blocking
/// program.
///
/// To be fair to C++20, this is difficult and even rust doesn't have
/// async drop yet.
///
/// GTest has explicit SetUp and TearDown methods, however they're
/// just regular functions. So we get Coroutine analogues of SetUp and
/// TearDown that we then call from our custom TestBody. The user
/// writes their tests in CoTestBody.
class CoroTest : public testing::Test {
private:
  std::exception_ptr eptr;
protected:
  boost::asio::io_context asio_context; ///< The context on which the
					///  coroutine runs.
public:
  /// Final override that does nothing. Actual setup code should go in CoSetUp
  void SetUp() override final { };
  /// Final override that does nothing. Actual teardown code should go
  /// in CotearDown.
  void TearDown() override final { };

  /// \brief SetUp coroutine
  ///
  /// Called before the test body. Indicate failure by throwing
  /// an exception. If an exception is thrown, neither the test body
  /// nor teardown code are run.
  virtual boost::asio::awaitable<void> CoSetUp() {
    co_return;
  }

  /// \brief TearDown coroutine
  ///
  /// Called after the test body exits.
  ///
  /// \note This function is not run if CoSetup fails
  virtual boost::asio::awaitable<void> CoTearDown() {
    co_return;
  }

  /// \brief TestBody coroutine
  ///
  /// Run after setup.
  virtual boost::asio::awaitable<void> CoTestBody() = 0;

  /// \brief Run our coroutines
  ///
  /// This is marked final, since the actual test body belongs in
  /// CoTestBody.
  ///
  /// Run CoSetUp and, if CoSetUp succeeded, CoTestBody and
  /// CoTearDown.
  ///
  /// Error reporting of failures in CoSetUp and CoTearDown leaves
  /// something to be desired as GTest thinks everything is the test
  /// proper.
  void TestBody() override final {
    boost::asio::co_spawn(
      asio_context,
      [](CoroTest* t) -> boost::asio::awaitable<void> {
	co_await t->CoSetUp();
	try {
	  co_await t->CoTestBody();
	} catch (...) {
	  t->eptr = std::current_exception();
	}
	co_await t->CoTearDown();
	if (t->eptr) {
	  std::rethrow_exception(t->eptr);
	}
	co_return;
      }(this),
      [](std::exception_ptr e) {
	if (e) std::rethrow_exception(e);
      });
    asio_context.run();
  }
};

/// \brief C++20 coroutine test harness for NeoRados
///
/// CoTestBody has access to `rados`, a `neorados::RADOS` handle, and
/// `pool`, a `neorados::IOContext` representing a pool that will be
/// destroyed when the test exits.
///
/// Derived classes must define `create_pool()` and `clean_pool()`.
class NeoRadosTestBase : public CoroTest {
private:
  const std::string prefix_{std::string{"test framework "} +
			    testing::UnitTest::GetInstance()->
			    current_test_info()->name() +
			    std::string{": "}};

  std::optional<neorados::RADOS> rados_;
  neorados::IOContext pool_;
  const std::string pool_name_ = get_temp_pool_name(
    testing::UnitTest::GetInstance()->current_test_info()->name());
  std::unique_ptr<DoutPrefix> dpp_;

  virtual boost::asio::awaitable<uint64_t> create_pool() = 0;
  virtual boost::asio::awaitable<void> clean_pool() = 0;

protected:

  /// \brief Return reference to RADOS
  ///
  /// \warning This function should only be called from test bodies
  /// (i.e. after `CoSetUp()`)
  neorados::RADOS& rados() noexcept { return *rados_; }

  /// \brief Return name of created pool
  ///
  /// \warning This function should only be called from test bodies
  /// (i.e. after `CoSetUp()`)
  const std::string& pool_name() const noexcept { return pool_name_; }

  /// \brief Return reference to pool
  ///
  /// \warning This function should only be called from test bodies
  /// (i.e. after `CoSetUp()`)
  const neorados::IOContext& pool() const noexcept { return pool_; }

  /// \brief Return prefix for this test run
  std::string_view prefix() const noexcept { return prefix_; }

  /// \brief Return DoutPrefixProvider*
  ///
  /// \warning This function should only be called from test bodies
  /// (i.e. after `CoSetUp()`)
  const DoutPrefixProvider* dpp() const noexcept { return dpp_.get(); }

  auto execute(std::string_view oid, neorados::WriteOp&& op,
	       std::uint64_t* ver = nullptr) {
    return rados().execute(oid, pool(), std::move(op),
			   boost::asio::use_awaitable, ver);
  }

  auto execute(std::string_view oid, neorados::ReadOp&& op,
	       std::uint64_t* ver = nullptr) {
    return rados().execute(oid, pool(), std::move(op), nullptr,
			   boost::asio::use_awaitable, ver);
  }

  auto execute(std::string_view oid, neorados::WriteOp&& op,
	       neorados::IOContext ioc, std::uint64_t* ver = nullptr) {
    return rados().execute(oid, std::move(ioc), std::move(op),
			   boost::asio::use_awaitable, ver);
  }

  auto execute(std::string_view oid, neorados::ReadOp&& op,
	       neorados::IOContext ioc, std::uint64_t* ver = nullptr) {
    return rados().execute(oid, std::move(ioc), std::move(op), nullptr,
			   boost::asio::use_awaitable, ver);
  }

  boost::asio::awaitable<ceph::buffer::list>
  read(std::string_view oid, std::uint64_t off = 0, std::uint64_t len = 0) {
    ceph::buffer::list bl;
    neorados::ReadOp op;
    op.read(off, len, &bl);
    co_await rados().execute(oid, pool(), std::move(op),
			     nullptr, boost::asio::use_awaitable);
    co_return bl;
  }

  boost::asio::awaitable<ceph::buffer::list>
  read(std::string_view oid, neorados::IOContext ioc, std::uint64_t off = 0,
       std::uint64_t len = 0) {
    ceph::buffer::list bl;
    neorados::ReadOp op;
    op.read(off, len, &bl);
    co_await rados().execute(oid, std::move(ioc), std::move(op),
			     nullptr, boost::asio::use_awaitable);
    co_return bl;
  }

  boost::asio::awaitable<void>
  create_obj(std::string_view oid) {
    neorados::WriteOp op;
    op.create(true);
    co_return co_await rados().execute(oid, pool(), std::move(op),
				       boost::asio::use_awaitable);
  }

public:

  /// \brief Create RADOS handle and pool for the test
  boost::asio::awaitable<void> CoSetUp() override {
    auto b = create_test_builder();
    rados_ = co_await b.build(asio_context, boost::asio::use_awaitable);
    dpp_ = std::make_unique<DoutPrefix>(rados().cct(), 0, prefix().data());
    pool_.set_pool(co_await create_pool());
    co_return;
  }

  ~NeoRadosTestBase() override = default;

  /// \brief Delete pool used for testing
  boost::asio::awaitable<void> CoTearDown() override {
    co_await clean_pool();
    co_return;
  }
};

/// \brief C++20 coroutine test harness for NeoRados on normal pools
///
/// The supplied pool is not erasure coded.
class NeoRadosTest : public NeoRadosTestBase {
private:
  boost::asio::awaitable<uint64_t> create_pool() override {
    co_return co_await ::create_pool(rados(), pool_name(),
				     boost::asio::use_awaitable);
  }

  boost::asio::awaitable<void> clean_pool() override {
    co_await rados().delete_pool(pool().get_pool(),
				boost::asio::use_awaitable);
  }
};

/// \brief C++20 coroutine test harness for NeoRados on erasure-coded
/// pools
///
/// The supplied pool is erasure coded (legacy, no ec_overwrites)
class NeoRadosECTest : public NeoRadosTestBase {
private:
  boost::asio::awaitable<uint64_t> create_pool() override;
  boost::asio::awaitable<void> clean_pool() override;
};

/// \brief C++20 coroutine test harness for NeoRados on fast erasure-coded
/// pools
///
/// The supplied pool is erasure coded with ec_overwrites enabled
class NeoRadosFastECTest : public NeoRadosTestBase {
private:
  boost::asio::awaitable<uint64_t> create_pool() override;
  boost::asio::awaitable<void> clean_pool() override;
};

/// \brief Pool type enumeration for parameterized tests
enum class PoolType {
  REPLICATED,
  FAST_EC
};

/// \brief Parameterized test fixture for running tests on both Replicated and FastEC pools
///
/// This fixture allows tests to run on both replicated and fast erasure-coded pools
/// using GoogleTest's parameterized test framework. Use with CORO_TEST_P macro.
///
/// Example usage:
/// \code
/// INSTANTIATE_TEST_SUITE_P(
///     ,
///     NeoRadosPoolTypeTest,
///     ::testing::Values(PoolType::REPLICATED, PoolType::FAST_EC),
///     [](const ::testing::TestParamInfo<PoolType>& info) {
///       return info.param == PoolType::REPLICATED ? "Replicated" : "FastEC";
///     });
///
/// CORO_TEST_P(NeoRadosPoolTypeTest, my_test) {
///   // Test code here - runs on both pool types
/// }
/// \endcode
class NeoRadosPoolTypeTest : public NeoRadosTestBase,
                              public ::testing::WithParamInterface<PoolType> {
private:
  boost::asio::awaitable<uint64_t> create_pool() override {
    PoolType type = GetParam();
    if (type == PoolType::REPLICATED) {
      co_return co_await ::create_pool(rados(), pool_name(),
                                       boost::asio::use_awaitable);
    } else { // FAST_EC
      co_return co_await ::create_fast_ec_pool(rados(), pool_name(),
                                               boost::asio::use_awaitable);
    }
  }

  boost::asio::awaitable<void> clean_pool() override {
    PoolType type = GetParam();
    if (type == PoolType::REPLICATED) {
      co_await rados().delete_pool(pool().get_pool(),
                                   boost::asio::use_awaitable);
    } else { // FAST_EC
      co_await ::delete_fast_ec_pool(rados(), pool().get_pool(),
                                     pool_name(), boost::asio::use_awaitable);
    }
  }

protected:
  // Throws on an unexpected reply, so a bad probe fails instead of skipping.
  boost::asio::awaitable<bool> pool_supports_omap() {
    std::vector<std::string> command = {
      fmt::format(
        R"({{"prefix": "osd pool get", "pool": "{}", "var": "supports_omap"}})",
        pool_name())
    };
    ceph::buffer::list out;
    co_await rados().mon_command(std::move(command), {}, nullptr, &out,
                                 boost::asio::use_awaitable);
    const auto reply = out.to_str();
    if (reply.find("supports_omap: true") != std::string::npos) {
      co_return true;
    }
    if (reply.find("supports_omap: false") != std::string::npos) {
      co_return false;
    }
    throw std::runtime_error(
      fmt::format("unexpected supports_omap reply for pool {}: '{}'",
                  pool_name(), reply));
  }
};

/// \brief Helper macro for defining coroutine tests with a fixture
///
/// Defines a test using a coroutine fixture for
/// SetUp/TearDown. Fixtures must be descendants of `CoroTest`.
///
/// \note Uses more of GTest's internals that I would like.
///
/// \warning Use `EXPECT_*` only, not `ASSERT_*`. `ASSERT_` macros
/// return from the calling function and will not work in a
/// coroutine.
///
/// \param test_suite_name Name of the test suite
/// \param test_name Name of the test
/// \param fixture Fixture class to use (descendent of CoroTest)
#define CORO_TEST_F(test_suite_name, test_name, fixture)                       \
  static_assert(sizeof(GTEST_STRINGIFY_(test_suite_name)) > 1,                 \
		"test_suite_name must not be empty");                          \
  static_assert(sizeof(GTEST_STRINGIFY_(test_name)) > 1,                       \
		"test_name must not be empty");                                \
  class GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)                     \
    : public fixture, private ::testing::internal::GTestNonCopyable {          \
  public:                                                                      \
    GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)() = default;            \
    ~GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)() override = default;  \
									       \
  private:                                                                     \
    boost::asio::awaitable<void> CoTestBody() override;                        \
    [[maybe_unused]] static ::testing::TestInfo *const test_info_;             \
  };                                                                           \
									       \
  ::testing::TestInfo *const GTEST_TEST_CLASS_NAME_(test_suite_name,           \
						    test_name)::test_info_ =   \
      ::testing::internal::MakeAndRegisterTestInfo(                            \
	  #test_suite_name, #test_name, nullptr, nullptr,                      \
	  ::testing::internal::CodeLocation(__FILE__, __LINE__),               \
	  (::testing::internal::GetTypeId<fixture>()),                         \
	  ::testing::internal::SuiteApiResolver<fixture>::GetSetUpCaseOrSuite( \
	      __FILE__, __LINE__),                                             \
	  ::testing::internal::SuiteApiResolver<                               \
	      fixture>::GetTearDownCaseOrSuite(__FILE__, __LINE__),            \
	  new ::testing::internal::TestFactoryImpl<GTEST_TEST_CLASS_NAME_(     \
	      test_suite_name, test_name)>);                                   \
  boost::asio::awaitable<void> GTEST_TEST_CLASS_NAME_(test_suite_name,         \
						      test_name)::CoTestBody()

/// \brief Helper macro for defining parameterized coroutine tests
///
/// Defines a parameterized test using a coroutine fixture. The fixture
/// must be a descendant of `CoroTest` and `::testing::WithParamInterface<T>`.
///
/// Use with `INSTANTIATE_TEST_SUITE_P` to specify parameter values.
///
/// \warning Use `EXPECT_*` only, not `ASSERT_*`. `ASSERT_` macros
/// return from the calling function and will not work in a
/// coroutine.
///
/// \param test_suite_name Name of the test suite (must be a parameterized fixture)
/// \param test_name Name of the test
#define CORO_TEST_P(test_suite_name, test_name)                                \
  static_assert(sizeof(GTEST_STRINGIFY_(test_suite_name)) > 1,                 \
                "test_suite_name must not be empty");                          \
  static_assert(sizeof(GTEST_STRINGIFY_(test_name)) > 1,                       \
                "test_name must not be empty");                                \
  class GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)                     \
    : public test_suite_name, private ::testing::internal::GTestNonCopyable {  \
  public:                                                                      \
    GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)() = default;            \
    ~GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)() override = default;  \
                                                                               \
  private:                                                                     \
    boost::asio::awaitable<void> CoTestBody() override;                        \
    [[maybe_unused]] static int AddToRegistry() {                              \
      ::testing::UnitTest::GetInstance()                                       \
          ->parameterized_test_registry()                                      \
          .GetTestSuitePatternHolder<test_suite_name>(                         \
              #test_suite_name,                                                \
              ::testing::internal::CodeLocation(__FILE__, __LINE__))           \
          ->AddTestPattern(                                                    \
              GTEST_STRINGIFY_(test_suite_name), GTEST_STRINGIFY_(test_name),  \
              new ::testing::internal::TestMetaFactory<GTEST_TEST_CLASS_NAME_( \
                  test_suite_name, test_name)>(),                              \
              ::testing::internal::CodeLocation(__FILE__, __LINE__));          \
      return 0;                                                                \
    }                                                                          \
    [[maybe_unused]] static int gtest_registering_dummy_;                      \
  };                                                                           \
  int GTEST_TEST_CLASS_NAME_(test_suite_name,                                  \
                             test_name)::gtest_registering_dummy_ =            \
      GTEST_TEST_CLASS_NAME_(test_suite_name, test_name)::AddToRegistry();     \
  boost::asio::awaitable<void> GTEST_TEST_CLASS_NAME_(test_suite_name,         \
                                                      test_name)::CoTestBody()

/// \brief Helper macro for defining coroutine tests
///
/// Tests created this way are direct descendants of `CoroTest`.
///
/// The Boost.Asio IO Context is `io_context`.
///
/// \warning Use `EXPECT_*` only, not `ASSERT_*`. `ASSERT_` macros
/// return from the calling function and will not work in a
/// coroutine.
///
/// \param test_suite_name Name of the test suite
/// \param test_name Name of the test
#define CORO_TEST(test_suite_name, test_name)                                  \
  CORO_TEST_F(test_suite_name, test_name, CoroTest)

/// \brief Generate buffer::list filled with repeating byte
///
/// \param c Byte with which to fill
/// \param s Number of bites
///
/// \return A buffer::list filled with `s` copies of `c`
inline auto filled_buffer_list(char c, std::size_t s) {
  ceph::buffer::ptr bp{buffer::create(s)};
  std::memset(bp.c_str(), c, bp.length());
  ceph::buffer::list bl;
  bl.push_back(std::move(bp));
  return bl;
};

/// \brief Create buffer::list with specified bytes
///
/// \param cs Bytes the buffer::list should contain
///
/// \return A buffer::list containing the bytes in `cs`
inline auto to_buffer_list(std::initializer_list<unsigned char> cs) {
  ceph::buffer::ptr bp{buffer::create(cs.size())};
  auto ci = cs.begin();
  for (auto i = 0; i < std::ssize(cs); ++i, ++ci) {
    bp[i] = *ci;
  }
  ceph::buffer::list bl;
  bl.push_back(std::move(bp));
  return bl;
};

/// \brief Create buffer::list with the content of a string_view
///
/// \param s View with data to copy
///
/// \return A buffer::list containing a copy of `s`.
inline auto to_buffer_list(std::string_view s) {
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
};

/// \brief Create buffer::list with the content of a span
///
/// \param s Span with data to copy
///
/// \return A buffer::list containing a copy of `s`.
inline auto to_buffer_list(std::span<char> s) {
  ceph::buffer::list bl;
  bl.append(s.data(), s.size());
  return bl;
};

/// \brief Create buffer::list containing integer
///
/// \param n Integer with which to fill the list
///
/// \return A buffer::list containing the encoded `n`
inline auto to_buffer_list(std::integral auto n) {
  ceph::buffer::list bl;
  encode(n, bl);
  return bl;
};

/// \brief Return value contained by buffer::list
///
/// \param bl List with encoded value
///
/// \return The value encoded in `bl`.
template<std::default_initializable T>
inline auto from_buffer_list(const ceph::buffer::list& bl)
{
  using ceph::decode;
  T t;
  auto bi = bl.begin();
  decode(t, bi);
  return t;
}

inline bool is_crimson_cluster() {
  return getenv("CRIMSON_COMPAT") != nullptr;
}

// Yet more nonsense caused by Google's ridiculous except-o-phobia.

#define SKIP_IF_CRIMSON()                                                      \
  if (is_crimson_cluster()) {                                                  \
    std::cerr << "Not supported by crimson yet. Skipped" << std::endl;         \
    co_return;                                                                 \
  }

// Coroutine version of SKIP_IF_OMAP_NOT_SUPPORTED(); GTEST_SKIP() can't co_return.
#define CO_SKIP_IF_OMAP_NOT_SUPPORTED()                                        \
  if (!(co_await pool_supports_omap())) {                                      \
    GTEST_MESSAGE_("Pool does not support omap. Skipped",                      \
                   ::testing::TestPartResult::kSkip);                          \
    co_return;                                                                 \
  }

/// \brief Wait for a specified time
///
/// \param dur Time to wait.
template<typename Rep, typename Period>
boost::asio::awaitable<void> wait_for(std::chrono::duration<Rep, Period> dur)
{
  boost::asio::steady_timer t(co_await boost::asio::this_coro::executor, dur);
  co_return co_await t.async_wait(boost::asio::use_awaitable);
}
