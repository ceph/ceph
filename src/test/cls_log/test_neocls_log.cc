// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * See file COPYING for license information.
 *
 */

#include "neorados/cls/log.h"

#include <coroutine>
#include <chrono>
#include <map>
#include <string>
#include <string_view>

#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/redirect_error.hpp>

#include <boost/system/errc.hpp>
#include <boost/system/error_code.hpp>

#include <fmt/format.h>

#include "include/neorados/RADOS.hpp"

#include "cls/version/cls_version_types.h"

#include "test/neorados/common_tests.h"

#include "gtest/gtest.h"

using namespace std::literals;

namespace chrono = std::chrono;

namespace asio = boost::asio;

namespace buffer = ceph::buffer;

using boost::system::error_code;
using boost::system::system_error;
using boost::system::errc::no_message_available;
using ceph::real_clock;
using ceph::real_time;

using neorados::RADOS;
using neorados::IOContext;
using neorados::Object;
using neorados::WriteOp;
using neorados::ReadOp;

namespace l = neorados::cls::log;

static const std::string section{"global"};
inline constexpr auto oid = "obj"sv;

template<typename T>
auto encode(const T& v)
{
  using ceph::encode;
  buffer::list bl;
  encode(v, bl);
  return bl;
}

template<typename T>
auto decode(const buffer::list& bl)
{
  using ceph::decode;
  T v;
  auto bi = bl.cbegin();
  decode(v, bi);
  return v;
}

auto get_time(real_time start_time, chrono::seconds i, bool modify_time)
{
  return modify_time ? start_time + real_clock::duration{i} : start_time;
}

auto get_name(int i)
{
  static constexpr auto prefix = "data-source-"sv;
  return fmt::format("{}{}", prefix, i);
}

template<boost::asio::completion_token_for<void(error_code)> CompletionToken>
auto generate_log(RADOS& r, Object oid, IOContext ioc,
		  int max, real_time start_time,
		  bool modify_time, CompletionToken&& token)
{
// In this case, the warning is spurious as the 'mismatched' `operator
// new` calls directly into the matching `operator new`, returning its
// result.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
  return asio::async_initiate<CompletionToken, void(error_code)>
    (asio::experimental::co_composed<void(error_code)>
     ([](auto state, RADOS& r, Object oid, IOContext ioc,
	 int max, real_time start_time, bool modify_time) -> void {
       static constexpr auto maxops = 50;
       try {
	 for (auto i = 0; i < max;) {
	   std::vector<l::entry> entries;
	   for (auto ops = 0; (ops < maxops) && (i < max); ++i, ++ops) {
	     entries.emplace_back(get_time(start_time, i * 1s, modify_time),
				  section, get_name(i), encode(i));
	   }
	   co_await r.execute(oid, ioc, WriteOp{}.exec(l::add(std::move(entries))),
			      asio::deferred);
	 }
       } catch (const system_error& e) {
	 co_return {e.code()};
       }
       co_return {error_code{}};
     }, r.get_executor()),
     token, std::ref(r), std::move(oid),
     std::move(ioc), max, start_time, modify_time);
#pragma GCC diagnostic pop
}

void check_entry(const l::entry& entry, real_time start_time,
		 int i, bool modified_time)
{
  auto name = get_name(i);
  auto ts = get_time(start_time, i * 1s, modified_time);

  ASSERT_EQ(section, entry.section);
  ASSERT_EQ(name, entry.name);
  ASSERT_EQ(ts, entry.timestamp);
}

#if 0
template<boost::asio::completion_token_for<void(error_code)> CompletionToken>
auto check_log(RADOS& r, Object oid, IOContext ioc, real_time start_time,
	       int max, CompletionToken&& token)
{
// In this case, the warning is spurious as the 'mismatched' `operator
// new` calls directly into the matching `operator new`, returning its
// result.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
  return asio::async_initiate<CompletionToken, void(error_code)>
    (asio::experimental::co_composed<void(error_code)>
     ([](auto state, RADOS& rados, Object oid, IOContext ioc,
	 real_time start_time, int max) -> void {
       try {
	 std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
	 std::string marker;
	 int i = 0;
	 do {
	   std::span<l::entry> result;
	   std::tie(result, marker) =
	     co_await neorados::cls::log::list(rados, oid, ioc, {}, {},
					       marker, entries,
					       asio::deferred);
	   for (const auto& entry : result) {
	     auto num = decode<int>(entry.data);
	     EXPECT_EQ(i, num);
	     check_entry(entry, start_time, i, true);
	     ++i;
	   }
	 } while (!marker.empty());
	 EXPECT_EQ(i, max);
       } catch (const system_error& e) {
	 co_return {e.code()};
       }
       co_return {error_code{}};
     }, r.get_executor()),
     token, std::ref(r), std::move(oid),
     std::move(ioc), start_time, max);
#pragma GCC diagnostic pop
}
#endif

template <typename E>
asio::awaitable<void, E>
check_log(RADOS& r, Object oid, IOContext ioc, real_time start_time,
	  int max, asio::use_awaitable_t<E> ua = asio::use_awaitable)
{
  try {
    std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
    std::string marker;
    int i = 0;
    do {
      std::span<l::entry> result;
      std::tie(result, marker) =
	co_await neorados::cls::log::list(r, oid, ioc, {}, {},
					  marker, entries, ua);
      for (const auto& entry : result) {
	auto num = decode<int>(entry.data);
	EXPECT_EQ(i, num);
	check_entry(entry, start_time, i, true);
	++i;
      }
    } while (!marker.empty());
    EXPECT_EQ(i, max);
  } catch (const system_error& e) {
    co_return {e.code()};
  }
  co_return {error_code{}};
}

template<typename CompletionToken>
auto trim(RADOS& rados, Object oid, const IOContext ioc,
	  real_time from, real_time to, CompletionToken&& token)
{
  return rados.execute(std::move(oid), std::move(ioc),
		       WriteOp{}.exec(l::trim(from, to)),
		       std::forward<CompletionToken>(token));
}

template<typename CompletionToken>
auto trim(RADOS& rados, Object oid, IOContext ioc,
	  std::string from, std::string to, CompletionToken&& token)
{
  return rados.execute(std::move(oid), std::move(ioc),
		       WriteOp{}.exec(l::trim(std::move(from), std::move(to))),
		       std::forward<CompletionToken>(token));
}

template<typename CompletionToken>
auto list(RADOS& rados, Object oid, IOContext ioc,
	  std::span<l::entry> entries, std::span<l::entry>* result,
	  CompletionToken&& token)
{
  return rados.execute(oid, ioc,
		       ReadOp{}.exec(l::list({}, {}, {}, entries, result, nullptr)),
		       nullptr, asio::use_awaitable);
}

template<typename CompletionToken>
auto list(RADOS& rados, Object oid, IOContext ioc,
	  real_time from, real_time to, std::string in_marker,
	  std::span<l::entry> entries, std::span<l::entry>* result,
	  std::string* marker, CompletionToken&& token)
{
  return rados.execute(
    oid, ioc,
    ReadOp{}.exec(l::list(from, to, std::move(in_marker), entries, result, marker)),
    nullptr, asio::use_awaitable);
}

class TestNeoClsLog : public NeoRadosPoolTypeTest {
};

INSTANTIATE_TEST_SUITE_P(
    ,
    TestNeoClsLog,
    ::testing::Values(PoolType::REPLICATED, PoolType::FAST_EC),
    [](const ::testing::TestParamInfo<PoolType>& info) {
      return info.param == PoolType::REPLICATED ? "Replicated" : "FastEC";
    });

CORO_TEST_P(TestNeoClsLog, test_log_add_same_time)
{
  co_await create_obj(oid);

  auto start_time = real_clock::now();
  auto to_time = start_time + 1s;
  co_await generate_log(rados(), oid, pool(), 10, start_time, false,
			asio::use_awaitable);

  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
  auto [res, marker] =
    co_await neorados::cls::log::list(rados(), oid, pool(), start_time, to_time,
				      {}, entries, asio::use_awaitable);
  EXPECT_EQ(10u, res.size());
  EXPECT_TRUE(marker.empty());

  /* need to sort returned entries, all were using the same time as key */
  std::map<int, l::entry> check_ents;

  for (const auto& entry : res) {
    auto num = decode<int>(entry.data);
    check_ents[num] = entry;
  }

  EXPECT_EQ(10u, check_ents.size());

  decltype(check_ents)::iterator ei;
  int i;

  for (i = 0, ei = check_ents.begin(); i < 10; i++, ++ei) {
    const auto& entry = ei->second;

    EXPECT_EQ(i, ei->first);
    check_entry(entry, start_time, i, false);
  }


  res = std::span{entries}.first(1);
  co_await list(rados(), oid, pool(), start_time, to_time, {},
		res, &res, &marker, asio::use_awaitable);

  EXPECT_EQ(1u, res.size());
  EXPECT_FALSE(marker.empty());
}

CORO_TEST_P(TestNeoClsLog, test_log_add_different_time)
{
  co_await create_obj(oid);

  /* generate log */
  auto start_time = real_clock::now();
  co_await generate_log(rados(), oid, pool(), 10, start_time, true,
			asio::use_awaitable);

  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
  std::string marker;
  std::span<l::entry> result;

  auto to_time = start_time + (10 * 1s);

  {
    /* check list */
    std::tie(result, marker) =
      co_await neorados::cls::log::list(rados(), oid, pool(), start_time,
					to_time, {}, entries,
					asio::use_awaitable);
    EXPECT_EQ(10u, result.size());
    EXPECT_TRUE(marker.empty());
  }

  decltype(result)::iterator iter;
  int i;

  for (i = 0, iter = result.begin(); iter != result.end(); ++iter, ++i) {
    auto& entry = *iter;
    auto num = decode<int>(entry.data);
    EXPECT_EQ(i, num);
    check_entry(entry, start_time, i, true);
  }

  /* check list again with shifted time */
  {
    auto next_time = get_time(start_time, 1s, true);
    std::tie(result, marker) =
      co_await neorados::cls::log::list(rados(), oid, pool(), next_time,
					to_time, {}, entries,
					asio::use_awaitable);

    EXPECT_EQ(9u, result.size());
    EXPECT_TRUE(marker.empty());
  }

  i = 0;
  marker.clear();
  do {
    auto old_marker = std::move(marker);
    std::tie(result, marker) =
      co_await neorados::cls::log::list(rados(), oid, pool(), start_time, to_time,
					old_marker, std::span{entries}.first(1),
					asio::use_awaitable);
    EXPECT_NE(old_marker, marker);
    EXPECT_EQ(1u, result.size());

    ++i;
    EXPECT_GE(10, i);
  } while (!marker.empty());

  EXPECT_EQ(10, i);
}

CORO_TEST_P(TestNeoClsLog, trim_by_time)
{
  co_await create_obj(oid);

  /* generate log */
  auto start_time = real_clock::now();
  co_await generate_log(rados(), oid, pool(), 10, start_time, true,
			asio::use_awaitable);

  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
  std::string marker;

  /* trim */
  auto to_time = get_time(start_time, 10s, true);

  for (int i = 0; i < 10; i++) {
    auto trim_time = get_time(start_time, i * 1s, true);
    co_await trim(rados(), oid, pool(), {}, trim_time, asio::use_awaitable);
    error_code ec;
    co_await trim(rados(), oid, pool(), {}, trim_time,
		  asio::redirect_error(asio::use_awaitable, ec));
    EXPECT_EQ(no_message_available, ec);

    std::span<l::entry> result;
    co_await list(rados(), oid, pool(), start_time, to_time, {},
		  entries, &result, &marker, asio::use_awaitable);
    EXPECT_EQ(9u - i, result.size());
    EXPECT_TRUE(marker.empty());
  }
}

CORO_TEST_P(TestNeoClsLog, trim_by_marker)
{
  co_await create_obj(oid);

  auto start_time = real_clock::now();
  co_await generate_log(rados(), oid, pool(), 10, start_time, true,
			asio::use_awaitable);
  std::vector<l::entry> log1;
  {
    std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
    std::span<l::entry> result;
    co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);
    EXPECT_EQ(10u, result.size());
    log1.assign(std::make_move_iterator(result.begin()),
                std::make_move_iterator(result.end()));
  }
  // trim front of log
  {
    const std::string from{neorados::cls::log::begin_marker};
    const std::string to = log1[0].id;
    co_await trim(rados(), oid, pool(), from, to, asio::use_awaitable);

    std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
    std::span<l::entry> result;
    co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);

    EXPECT_EQ(9u, result.size());
    EXPECT_EQ(log1[1].id, result.begin()->id);

    error_code ec;
    co_await trim(rados(), oid, pool(), from, to,
		  asio::redirect_error(asio::use_awaitable, ec));
    EXPECT_EQ(no_message_available, ec);
  }
  // trim back of log
  {
    const std::string from = log1[8].id;
    const std::string to{neorados::cls::log::end_marker};
    co_await trim(rados(), oid, pool(), from, to, asio::use_awaitable);

    std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
    std::span<l::entry> result;
    co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);
    EXPECT_EQ(8u, result.size());
    EXPECT_EQ(log1[8].id, result.rbegin()->id);

    error_code ec;
    co_await trim(rados(), oid, pool(), from, to,
		  asio::redirect_error(asio::use_awaitable, ec));
    EXPECT_EQ(no_message_available, ec);
  }
  // trim a key from the middle
  {
    const std::string from = log1[3].id;
    const std::string to = log1[4].id;
    co_await trim(rados(), oid, pool(), from, to, asio::use_awaitable);

    std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
    std::span<l::entry> result;
    co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);

    EXPECT_EQ(7u, result.size());

    error_code ec;
    co_await trim(rados(), oid, pool(), from, to,
		  asio::redirect_error(asio::use_awaitable, ec));
    EXPECT_EQ(no_message_available, ec);
  }
  // trim full log
  {
    const std::string from{neorados::cls::log::begin_marker};
    const std::string to{neorados::cls::log::end_marker};
    co_await trim(rados(), oid, pool(), from, to, asio::use_awaitable);

    std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
    std::span<l::entry> result;
    co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);
    EXPECT_EQ(0u, result.size());

    error_code ec;
    co_await trim(rados(), oid, pool(), from, to,
		  asio::redirect_error(asio::use_awaitable, ec));
    EXPECT_EQ(no_message_available, ec);
  }
}

// Test the neorados::trim() loop function (use_awaitable overloads) to verify
// it terminates.
CORO_TEST_F(neocls_log, trim_loop_all_entries_by_marker, NeoRadosTest)
{
  co_await create_obj(oid);
  auto start_time = real_clock::now();

  // write 10 cls_log entries into the object
  co_await generate_log(rados(), oid, pool(), 10, start_time, true,
			asio::use_awaitable);

  // call trim() loop function.
  co_await neorados::cls::log::trim(
    rados(), oid, pool(),
    std::string_view{neorados::cls::log::begin_marker},
    std::string_view{neorados::cls::log::end_marker},
    asio::use_awaitable);

  // Verify all entries are gone
  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
  std::span<l::entry> result;
  co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);
  EXPECT_EQ(0u, result.size());
}

CORO_TEST_F(neocls_log, trim_loop_empty_log_by_marker, NeoRadosTest)
{
  co_await create_obj(oid);

  // Trim an empty log object. With the bug, cls_log_trim returns ENODATA,
  // which is caught and swallowed inside the for(;;), looping forever.
  co_await neorados::cls::log::trim(
    rados(), oid, pool(),
    std::string_view{neorados::cls::log::begin_marker},
    std::string_view{neorados::cls::log::end_marker},
    asio::use_awaitable);
}


CORO_TEST_F(neocls_log, trim_loop_all_entries_by_time, NeoRadosTest)
{
  co_await create_obj(oid);
  auto start_time = real_clock::now();
  co_await generate_log(rados(), oid, pool(), 10, start_time, true,
			asio::use_awaitable);

  auto end_time = start_time + 100s;
  co_await neorados::cls::log::trim(
    rados(), oid, pool(), real_time{}, end_time, asio::use_awaitable);

  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
  std::span<l::entry> result;
  co_await list(rados(), oid, pool(), entries, &result, asio::use_awaitable);
  EXPECT_EQ(0u, result.size());
}

CORO_TEST_F(neocls_log, trim_loop_empty_log_by_time, NeoRadosTest)
{
  co_await create_obj(oid);

  auto end_time = real_clock::now() + 100s;
  co_await neorados::cls::log::trim(
    rados(), oid, pool(), real_time{}, end_time, asio::use_awaitable);
}

// A log object that was never created must report ENOENT, not a decoding
// error. The OSD answers the whole operation with -ENOENT and never calls
// the class method, so the reply buffer is empty with a zero per-op return
// code. Decoding that buffer threw `buffer::errc::end_of_buffer` out of the
// completion handler, and a handler error replaces the return code of the
// operation, so callers saw EIO instead of ENOENT.
CORO_TEST_F(neocls_log, info_on_missing_object, NeoRadosTest)
{
  static constexpr auto missing = "no-such-log-object"sv;

  error_code ec;
  try {
    co_await l::info(rados(), missing, pool(), asio::use_awaitable);
  } catch (const system_error& e) {
    ec = e.code();
  }
  EXPECT_EQ(boost::system::errc::no_such_file_or_directory, ec);
}

CORO_TEST_F(neocls_log, list_on_missing_object, NeoRadosTest)
{
  static constexpr auto missing = "no-such-log-object"sv;

  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};
  std::span<l::entry> result;
  error_code ec;
  try {
    co_await list(rados(), missing, pool(), entries, &result,
		  asio::use_awaitable);
  } catch (const system_error& e) {
    ec = e.code();
  }
  EXPECT_EQ(boost::system::errc::no_such_file_or_directory, ec);
  EXPECT_TRUE(result.empty());
}

#if 0 // Disable until we get rid of GCC11
TEST(neocls_log_bare, lambdata)
{
  asio::io_context c;

  std::string_view oid = "obj";

  const auto now = real_clock::now();
  static constexpr auto max = 10'000;

  std::optional<neorados::RADOS> rados;
  neorados::IOContext pool;
  std::vector<l::entry> entries{neorados::cls::log::max_list_entries};

  bool completed = false;
  neorados::RADOS::Builder{}.build(c, [&](error_code ec, neorados::RADOS r_) {
    ASSERT_FALSE(ec);
    rados = std::move(r_);
    create_pool(
      *rados, get_temp_pool_name(),
      [&](error_code ec, int64_t poolid) {
	ASSERT_FALSE(ec);
	pool.set_pool(poolid);
	generate_log(
	  *rados, oid, pool, max, now, true,
	  [&](error_code ec) {
	    ASSERT_FALSE(ec);
	    check_log(
	      *rados, oid, pool, now, max,
	      [&](error_code ec) {
		ASSERT_FALSE(ec);
		neorados::cls::log::trim(
		  *rados, oid, pool, neorados::cls::log::begin_marker,
		  neorados::cls::log::end_marker,
		  [&](error_code ec) {
		    ASSERT_FALSE(ec);
		    l::list(
		      *rados, oid, pool, {}, {}, {}, entries,
		      [&](error_code ec,
			  std::span<l::entry> result,
			  std::string marker) {
			ASSERT_FALSE(ec);
			ASSERT_TRUE(marker.empty());
			ASSERT_EQ(0u, result.size());
			completed = true;
		      });
		  });
	      });
	  });
      });
  });
  c.run();
  ASSERT_TRUE(completed);
}
#endif
