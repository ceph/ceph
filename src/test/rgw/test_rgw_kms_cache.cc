#include <common/async/yield_context.h>
#include <common/ceph_argparse.h>
#include <common/common_init.h>
#include <common/keyring.h>
#include <common/perf_counters.h>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include <global/global_context.h>
#include <global/global_init.h>
#include <gtest/gtest.h>
#include <rgw_crypt.h>

#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/asio/use_future.hpp>
#include <array>
#include <cerrno>
#include <chrono>
#include <variant>
#include <thread>

#include "common/web_cache.h"
#include "rgw_common.h"
#include "rgw_kms.h"
#include "rgw_kms_cache.h"
#include "rgw_perf_counters.h"

class FakeKeyringSecret : public KeyringSecret {
 public:
  std::string key;
  std::string val;
  std::error_code read_error;

  FakeKeyringSecret(
      std::string _key, std::string _val, std::error_code _read_error)
      : key(std::move(_key)),
        val(std::move(_val)),
        read_error(_read_error) {};

  std::error_code read(std::string& out) const override {
    if (read_error) {
      out.assign(val.size(), '\0');  // like LinuxKeyringSecret
      return read_error;
    }
    out = val;
    return {};
  }
  std::error_code remove() const override { return {}; }
  bool initialized() const override { return true; }
};

class FakeKeyring : public Keyring {
 public:
  std::error_code add_error;
  std::error_code read_error;
  int add_count = 0;

  tl::expected<std::unique_ptr<KeyringSecret>, std::error_code> add(
      const std::string& key, const std::string& val) noexcept override {
    ++add_count;
    if (add_error) {
      return tl::unexpected(add_error);
    }
    return std::make_unique<FakeKeyringSecret>(key, val, read_error);
  }
  bool supported(std::error_code* ec) noexcept override { return true; }
  std::string_view name() const noexcept override { return "fake"; };
};

class TestKMSCacheReaperLifecycle : public ::testing::Test,
                                    public rgw::kms::KMSCache {
 public:
  TestKMSCacheReaperLifecycle()
      : rgw::kms::KMSCache(g_ceph_context, std::make_unique<FakeKeyring>()) {};
};

TEST_F(TestKMSCacheReaperLifecycle, Threaded) {
  initialize_ttl_reaper(std::nullopt);
  EXPECT_TRUE(reaper_initialized());
  EXPECT_TRUE(std::holds_alternative<std::jthread>(reaper_state));

  stop_ttl_reaper();
  EXPECT_FALSE(reaper_initialized());
  EXPECT_FALSE(std::holds_alternative<std::jthread>(reaper_state));
}

TEST_F(TestKMSCacheReaperLifecycle, NoInit) {
  EXPECT_FALSE(reaper_initialized());
  EXPECT_TRUE(std::holds_alternative<std::monostate>(reaper_state));
  this->stop_ttl_reaper();
  EXPECT_FALSE(reaper_initialized());
  EXPECT_TRUE(std::holds_alternative<std::monostate>(reaper_state));
}

TEST_F(TestKMSCacheReaperLifecycle, Async) {
  boost::asio::io_context io;
  auto work = boost::asio::make_work_guard(io);
  std::jthread io_thread([&]() {
    io.run();
  });
  auto drain = [&] {
    boost::asio::post(io, boost::asio::use_future).get();
  };
  this->initialize_ttl_reaper(io.get_executor());
  drain();
  EXPECT_TRUE(reaper_initialized());
  EXPECT_TRUE(
      std::holds_alternative<AsyncState>(reaper_state));
  stop_ttl_reaper();
  drain();
  work.reset();
  io.restart();
  EXPECT_EQ(io.run(), 0);
}

// BUG: https://tracker.ceph.com/issues/81968 Cancellation emitted
// between timer expiry and coroutine resume must still stop the
// reaper
TEST_F(TestKMSCacheReaperLifecycle, AsyncStopRace) {
  boost::asio::io_context io;
  auto work = boost::asio::make_work_guard(io);
  std::vector<std::jthread> threads;
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&] { io.run(); });
  }
  for (int i = 0; i < 200; ++i) {
    auto strand = boost::asio::make_strand(io.get_executor());
    auto* signal = new boost::asio::cancellation_signal;
    auto done = make_ttl_reaper_async(
        g_ceph_context, *cache, std::chrono::seconds(0), strand, *signal);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    boost::asio::dispatch(strand, [signal] {
      signal->emit(boost::asio::cancellation_type::terminal);
    });
    if (done.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
      io.stop();
      FAIL() << "reaper ignored stop in iteration " << i;
    }
    delete signal;
  }
  work.reset();
}

class TestKMSCache : public ::testing::Test {
 protected:
  CephContext* cct = g_ceph_context;
  const NoDoutPrefix no_dpp{cct, ceph_subsys_rgw};

 public:
  FakeKeyring* keyring = new FakeKeyring;  // owned by uut
  std::unique_ptr<rgw::kms::KMSCache> uut =
      std::make_unique<rgw::kms::KMSCache>(
          cct, std::unique_ptr<Keyring>(keyring));

  void TearDown() override {
    perfcounter->reset();
    // keyring errors disable the cache
    cct->_conf->rgw_crypt_s3_kms_cache_enabled = true;
  }
};

TEST_F(TestKMSCache, TransientFetchError) {
  std::string tmp;
  ASSERT_EQ(
      uut->do_cache(
          &no_dpp, "testing", "foo", [](std::string&) { return -EINVAL; }, tmp,
          null_yield),
      -EINVAL);
  ASSERT_EQ(perfcounter->get(l_rgw_kms_error_transient), 1);
  ASSERT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
  ASSERT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 0);
  ASSERT_TRUE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
}

TEST_F(TestKMSCache, PermanentFetchError) {
  std::string tmp;
  ASSERT_EQ(
      uut->do_cache(
          &no_dpp, "testing", "foo", [](std::string&) { return -ENOENT; }, tmp,
          null_yield),
      -ENOENT);
  ASSERT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  ASSERT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 1);
  ASSERT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 0);
  ASSERT_TRUE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
}

TEST_F(TestKMSCache, Cache) {
  const std::string test_key = "37u481923789123u72189ou3jsdf978of";
  std::string_view test_val = "dlksafj3029jfmsjf8322ty7nghb67435";
  std::string cache_return;
  ASSERT_EQ(
      uut->do_cache(
          &no_dpp, "testing", test_key,
          [&](std::string& val) {
            val = test_val;
            return 0;
          },
          cache_return, null_yield),
      0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 0);
  EXPECT_TRUE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
  ASSERT_EQ(cache_return, test_val);

  cache_return.clear();
  ASSERT_EQ(
      uut->do_cache(
          &no_dpp, "testing", test_key,
          [&](std::string&) -> int {
            EXPECT_TRUE(false) << "fetch must not be called";
            return -2342;
          },
          cache_return, null_yield),
      0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 0);
  EXPECT_TRUE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
  ASSERT_EQ(cache_return, test_val);
}

TEST_F(TestKMSCache, KeyringAddError) {
  const std::string secret(32, 'k');
  std::string actual_key;
  keyring->add_error = std::error_code(EDQUOT, std::system_category());
  ASSERT_EQ(
      uut->do_cache(
          &no_dpp, "testing", "foo",
          [&](std::string& out) {
            out = secret;
            return 0;
          },
          actual_key, null_yield),
      0);
  EXPECT_EQ(actual_key, secret);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 1);
  EXPECT_FALSE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
}

TEST_F(TestKMSCache, KeyringAddErrorWithWaiters) {
  constexpr int count = 3;
  const std::string secret(32, 'k');
  std::array<std::string, count> actual_keys;
  std::array<int, count> ret;
  ret.fill(1);
  int started = 0;
  int fetches = 0;
  keyring->add_error = std::error_code(EDQUOT, std::system_category());

  boost::asio::io_context io;
  for (int i = 0; i < count; ++i) {
    boost::asio::spawn(
        io,
        [&, i](boost::asio::yield_context yield) {
          ++started;
          ret[i] = uut->do_cache(
              &no_dpp, "testing", "foo",
              [&](std::string& out) -> int {
                if (++fetches == 1) {
                  // let the other requests start waiting for this one
                  boost::asio::post(yield);
                  EXPECT_EQ(started, count);
                  EXPECT_EQ(fetches, 1);
                } else if (i == count - 1) {
                  return -ENOENT;
                }
                out = secret;
                return 0;
              },
              actual_keys[i], yield);
        },
        [](std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });
  }
  io.run();

  EXPECT_EQ(fetches, count);
  EXPECT_EQ(keyring->add_count, 1);
  EXPECT_EQ(ret[0], 0);
  EXPECT_EQ(actual_keys[0], secret);
  EXPECT_EQ(ret[1], 0);
  EXPECT_EQ(actual_keys[1], secret);
  EXPECT_EQ(ret[2], -ENOENT);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 1);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 1);
}

TEST_F(TestKMSCache, KeyringReadError) {
  const std::string secret(32, 'k');
  std::string actual_key;
  int fetches = 0;
  const auto fetch = [&](std::string& out) {
    ++fetches;
    out = secret;
    return 0;
  };
  keyring->read_error = std::error_code(EACCES, std::system_category());

  // stores the secret
  ASSERT_EQ(
      uut->do_cache(&no_dpp, "testing", "foo", fetch, actual_key, null_yield),
      0);
  EXPECT_EQ(actual_key, secret);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 0);
  EXPECT_TRUE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);

  // can't read it back
  actual_key.clear();
  ASSERT_EQ(
      uut->do_cache(&no_dpp, "testing", "foo", fetch, actual_key, null_yield),
      0);
  EXPECT_EQ(actual_key, secret);
  EXPECT_EQ(fetches, 2);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 1);
  EXPECT_FALSE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
}

TEST_F(TestKMSCache, KeyringReadErrorThenFetchError) {
  std::string actual_key;
  int fetches = 0;
  const auto fetch = [&](std::string& out) -> int {
    if (++fetches > 1) {
      return -EIO;
    }
    out = std::string(32, 'k');
    return 0;
  };
  keyring->read_error = std::error_code(EACCES, std::system_category());

  ASSERT_EQ(
      uut->do_cache(&no_dpp, "testing", "foo", fetch, actual_key, null_yield),
      0);
  actual_key.clear();
  ASSERT_EQ(
      uut->do_cache(&no_dpp, "testing", "foo", fetch, actual_key, null_yield),
      -EIO);
  EXPECT_EQ(fetches, 2);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_transient), 1);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
  EXPECT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 1);
}

class TestSSEKMSWithTestingKMS : public ::testing::Test {
 protected:
  CephContext* cct = g_ceph_context;
  const NoDoutPrefix no_dpp{cct, ceph_subsys_rgw};
  std::map<std::string, bufferlist> attrs = {
      {RGW_ATTR_CRYPT_KEYID,
       []() {
         bufferlist bl;
         bl.append("foo");
         return bl;
       }()},
      {RGW_ATTR_CRYPT_KEYSEL, []() {
         // AES_ECB(32*"#").decrypt(32*"*")
         bufferlist bl;
         bl.append(
             "\xc6\xb1/\x12\xdc\xf7"
             "e"
             "\xe3;\xea\x14\xa4x\x1f"
             "bX"
             "\xc6\xb1/\x12\xdc\xf7"
             "e"
             "\xe3;\xea\x14\xa4x\x1f"
             "bX");
         return bl;
       }()}};
  rgw::kms::KMSCache* uut;
  PerfCounters* cache_perf = nullptr;

  void SetUp() override {
    // Simulate RGW app KMSCache livecyle. A single instance started
    // during app init and may be disabled via config.
    uut = &cct->lookup_or_create_singleton_object<rgw::kms::KMSCache>(
        "TestSSEKMSWithTestingKMS::kms-cache", false, cct,
        std::make_unique<FakeKeyring>());
    cct->get_perfcounters_collection()->with_counters(
        [&](const PerfCountersCollectionImpl::CounterMap& by_path) {
          for (const auto& i : by_path) {
            const auto& perf_counters = i.second.perf_counters;
            if (perf_counters->get_name() == "kms-cache") {
              cache_perf = perf_counters;
              return;
            }
          }
        });

    ASSERT_NE(perfcounter, nullptr);
    ASSERT_NE(cache_perf, nullptr);
  }

  void TearDown() override {
    JSONFormatter f(true);
    cache_perf->dump_formatted(&f, false, select_labeled_t::labeled);
    f.flush(std::cout);
    cct->get_perfcounters_collection()->with_counters(
        [&](const PerfCountersCollectionImpl::CounterMap& by_path) {
          for (const auto& i : by_path) {
            const auto& perf_counters = i.second.perf_counters;
            if (perf_counters->get_name() == "rgw") {
              auto [sum, count] =
                  perf_counters->get_tavg_ns(l_rgw_kms_fetch_lat);
              fmt::println(
                  std::cout,
                  "RGW KMS perf counters: err_trans={} err_perm={} err_sec={} "
                  "avg_fetch_lat={} fetch_cnt={}",
                  perf_counters->get(l_rgw_kms_error_transient),
                  perf_counters->get(l_rgw_kms_error_permanent),
                  perf_counters->get(l_rgw_kms_error_secret_store),
                  std::chrono::nanoseconds(sum / count), count);
              return;
            }
          }
        });
    uut->clear_cache();
  }

  void test_do_reconstitue() {
    std::string actual_key;
    const int ret = reconstitute_actual_key_from_kms(
        &no_dpp, attrs, uut, null_yield, actual_key);
    ASSERT_EQ(ret, 0);
    ASSERT_EQ(actual_key, "********************************");
    ASSERT_EQ(perfcounter->get(l_rgw_kms_error_secret_store), 0);
    ASSERT_EQ(perfcounter->get(l_rgw_kms_error_permanent), 0);
    ASSERT_EQ(perfcounter->get(l_rgw_kms_error_transient), 0);
  }
};

TEST_F(
    TestSSEKMSWithTestingKMS, TestReconstituteActualKeyFromKMSBasicsDefault) {
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 0);
  ASSERT_TRUE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::clear)), 0);
  EXPECT_EQ(
      cache_perf->get(static_cast<int>(webcache::Metric::capacity)),
      cct->_conf->rgw_crypt_s3_kms_cache_max_size);
}

TEST_F(
    TestSSEKMSWithTestingKMS,
    TestReconstituteActualKeyFromKMSBasicsWithoutCache) {
  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "false");
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 1);
  test_do_reconstitue();
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 0);
  ASSERT_FALSE(cct->_conf->rgw_crypt_s3_kms_cache_enabled);
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 2);
}

TEST_F(
    TestSSEKMSWithTestingKMS, TestReconstituteActualKeyFromKMSBasicsWithCache) {
  ASSERT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 2);

  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "true");
  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 3);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);

  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 3);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);

  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 3);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 2);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);
}

TEST_F(TestSSEKMSWithTestingKMS, TestRuntimeEnableDisable) {
  ASSERT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 3);

  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "true");
  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 4);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);

  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "false");
  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 5);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);

  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "true");
  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 5);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 1);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 1);

  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "false");
  uut->clear_cache();
  test_do_reconstitue();
  EXPECT_EQ(perfcounter->get_tavg_ns(l_rgw_kms_fetch_lat).second, 6);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::hit)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::miss)), 0);
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 0);
}

TEST_F(TestSSEKMSWithTestingKMS, KeyselCollisionAfterClearCache) {
  cct->_conf.set_val("rgw_crypt_s3_kms_cache_enabled", "true");
  auto attrs_A = attrs;
  auto attrs_B = attrs;
  set_attr(attrs_B, RGW_ATTR_CRYPT_KEYSEL,
      "\x3a\xa8\x16\xc2\x48\x0e\xb4\x3e\x9b\xff\xab\x7b\xfc\xc2\xc7\xfd"
      "\x3a\xa8\x16\xc2\x48\x0e\xb4\x3e\x9b\xff\xab\x7b\xfc\xc2\xc7\xfd");

  std::string out_A1;
  ASSERT_EQ(reconstitute_actual_key_from_kms(
                &no_dpp, attrs_A, uut, null_yield, out_A1),
      0);
  EXPECT_EQ(out_A1, std::string(32, '*'));

  uut->clear_cache();
  EXPECT_EQ(cache_perf->get(static_cast<int>(webcache::Metric::size)), 0);

  std::string out_B1;
  ASSERT_EQ(reconstitute_actual_key_from_kms(
                &no_dpp, attrs_B, uut, null_yield, out_B1),
      0);
  EXPECT_EQ(out_B1, std::string(32, '+'));

  std::string out_A2;
  ASSERT_EQ(reconstitute_actual_key_from_kms(
                &no_dpp, attrs_A, uut, null_yield, out_A2),
      0);
  EXPECT_EQ(out_A2, out_A1);
  EXPECT_NE(out_A2, out_B1);
}

int main(int argc, char** argv) {
  auto args = argv_to_vec(argc, argv);
  std::map<std::string, std::string> defaults{
      {"rgw_crypt_s3_kms_backend", RGW_SSE_KMS_BACKEND_TESTING},
      {"rgw_crypt_s3_kms_encryption_keys",
       "foo=IyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyM="},
      {"debug_rgw", "20"}};
  auto cct = global_init(
      &defaults, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  rgw_perf_start(g_ceph_context);
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
