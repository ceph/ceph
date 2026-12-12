// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <unistd.h>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "log/Log.h"

#include "driver/rados/rgw_sal_rados.h"
#include "rgw_common.h"
#include "rgw_hex.h"
#include "rgw_process_env.h"
#include "rgw_sal_filter.h"
#include "rgw_swift_auth.h"

namespace {

using Status = rgw::auth::Engine::result_t::Status;

const std::string owner_id{"swift-log-owner"};
const std::string swift_user{"swift-log-owner:swift"};
const std::string swift_key{"swift-log-test-swift-key"};

RGWUserInfo
owner_info()
{
  RGWUserInfo info;
  info.user_id = rgw_user(owner_id);
  info.swift_keys[swift_user] = RGWAccessKey(swift_user, swift_key);
  return info;
}

/* The owner, with no store behind it. */
class TestUser : public rgw::sal::RadosUser {
public:
  TestUser() : RadosUser(nullptr, owner_info()) {}

  int
  load_user(const DoutPrefixProvider*, optional_yield) override
  {
    return 0;
  }
};

/* Serves the owner by its Swift user name, the only lookup the engine
 * makes. */
class TestDriver : public rgw::sal::FilterDriver {
public:
  TestDriver() : FilterDriver(nullptr) {}

  int
  get_user_by_swift(const DoutPrefixProvider*, const std::string& user_str,
                    optional_yield, std::unique_ptr<rgw::sal::User>* user)
      override
  {
    if (user_str != swift_user) {
      return -ENOENT;
    }
    *user = std::make_unique<TestUser>();
    return 0;
  }
};

class TestApplierFactory : public rgw::auth::LocalApplier::Factory {
public:
  rgw::auth::IdentityApplier::aplptr_t
  create_apl_local(CephContext* cct, const req_state*,
                   std::unique_ptr<rgw::sal::User> user,
                   std::optional<RGWAccountInfo> account,
                   std::vector<rgw::IAM::Policy> policies,
                   const std::string& subuser,
                   const std::optional<uint32_t>& perm_mask,
                   const std::string& access_key_id, bool) const override
  {
    return std::make_unique<rgw::auth::LocalApplier>(
        cct, std::move(user), std::move(account), std::move(policies), subuser,
        perm_mask, access_key_id);
  }
};

class TestTokenExtractor : public rgw::auth::TokenExtractor {
public:
  std::string token;

  std::string
  get_token(const req_state*) const override
  {
    return token;
  }
};

/*
 * At debug_rgw 20, the signed-token engine must not write a token it
 * computes with a user's Swift key to the log.
 */
class SwiftTokenLog : public ::testing::Test {
protected:
  /* The engine logs through the global context set up in main(). */
  CephContext* cct = g_ceph_context;
  std::string saved_debug_rgw;
  std::string log_path;
  TestDriver driver;
  TestApplierFactory factory;

  void
  SetUp() override
  {
    saved_debug_rgw = cct->_conf.get_val<std::string>("debug_rgw");
    cct->_conf.set_val("debug_rgw", "20/20");
    cct->_conf.apply_changes(nullptr);

    log_path = (std::filesystem::temp_directory_path() /
                ("unittest_rgw_swift_token_log." +
                 std::to_string(::getpid()) + ".log")).string();
    std::filesystem::remove(log_path);
    cct->_log->flush();
    cct->_log->set_log_file(log_path);
    cct->_log->reopen_log_file();
  }

  void
  TearDown() override
  {
    cct->_log->flush();
    cct->_log->set_log_file(
        cct->_conf->log_to_file ? cct->_conf->log_file : std::string{});
    cct->_log->reopen_log_file();
    std::filesystem::remove(log_path);

    cct->_conf.set_val("debug_rgw", saved_debug_rgw);
    cct->_conf.apply_changes(nullptr);
  }

  std::string
  read_log()
  {
    cct->_log->flush();
    std::ifstream in(log_path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  }

  /* Runs one authentication and returns its status and what it logged,
   * between marker lines at levels 0 and 20 that show the capture works. */
  template <typename F>
  std::pair<Status, std::string>
  logged_by(const std::string& name, F&& authenticate)
  {
    const auto from = read_log().size();
    NoDoutPrefix dpp{cct, ceph_subsys_rgw};
    const auto marker_0 = name + "-log-marker-0";
    const auto marker_20 = name + "-log-marker-20";
    ldpp_dout(&dpp, 0) << marker_0 << dendl;
    const auto status = authenticate(&dpp);
    ldpp_dout(&dpp, 20) << marker_20 << dendl;
    auto log = read_log().substr(from);
    EXPECT_NE(log.find(marker_0), std::string::npos) << "log capture failed";
    EXPECT_NE(log.find(marker_20), std::string::npos) << "log capture failed";
    return {status, std::move(log)};
  }
};

/* A Swift user's token, built the way RGW_SWIFT_Auth_Get issues one: the
 * user name, a nonce and an expiration, followed by their HMAC-SHA1 under
 * the user's Swift key folded into 20 bytes. Returns the hex of the first
 * three fields and the hex of the HMAC. */
std::pair<std::string, std::string>
swift_token(uint64_t nonce, const utime_t& expiration)
{
  using ceph::encode;
  bufferlist bl;
  encode(swift_user, bl);
  encode(nonce, bl);
  encode(expiration, bl);

  char k[CEPH_CRYPTO_HMACSHA1_DIGESTSIZE] = {};
  for (size_t i = 0; i < swift_key.size(); ++i) {
    k[i % sizeof(k)] |= swift_key[i];
  }
  const auto mac = calc_hmac_sha1(std::string_view{k, sizeof(k)},
                                   std::string_view{bl.c_str(), bl.length()});

  std::string payload;
  buf_to_hex(std::span{bl.c_str(), bl.length()}, std::back_inserter(payload));
  return {payload, mac.to_str()};
}

/* A token whose HMAC does not match is refused. The HMAC radosgw computes
 * for the presented user, nonce and expiration uses the user's Swift key,
 * so it must not be logged. */
TEST_F(SwiftTokenLog, TokenMismatchDoesNotLogToken)
{
  TestTokenExtractor extractor;
  const rgw::auth::swift::SignedTokenEngine engine(cct, &driver, &extractor,
                                                   &factory);
  utime_t expiration = ceph_clock_now();
  expiration += 3600;
  const auto [payload, mac] = swift_token(0x0123456789abcdefULL, expiration);

  const auto authenticate = [&](const std::string& token) {
    extractor.token = token;
    return [&](const DoutPrefixProvider* dpp) {
      RGWEnv env;
      env.init(cct);
      RGWProcessEnv penv;
      req_state s(cct, penv, &env, 0);
      const rgw::auth::Engine& e = engine;
      return e.authenticate(dpp, &s, null_yield).get_status();
    };
  };

  /* radosgw computes the same token: it accepts it. */
  const auto valid =
      logged_by("token-valid", authenticate("AUTH_rgwtk" + payload + mac));
  ASSERT_EQ(Status::GRANTED, valid.first);

  const std::string wrong_mac(mac.size(), '0');
  const auto refused = logged_by(
      "token-mismatch", authenticate("AUTH_rgwtk" + payload + wrong_mac));
  EXPECT_EQ(Status::DENIED, refused.first);
  EXPECT_NE(refused.second.find("tokens mismatch"), std::string::npos);
  EXPECT_EQ(refused.second.find(mac), std::string::npos)
      << "the token was logged";
}

} // anonymous namespace

int
main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(
      nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  (void)cct;
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
