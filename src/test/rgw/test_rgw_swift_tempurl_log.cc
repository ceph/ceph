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
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

#include <unistd.h>

#include <fmt/format.h>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "log/Log.h"

#include "driver/rados/rgw_sal_rados.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_sal_filter.h"
#include "rgw_swift_auth.h"

namespace {

using Status = rgw::auth::Engine::result_t::Status;

const std::string owner_id{"swift-log-owner"};
const std::string temp_url_key{"swift-log-test-temp-url-key"};
const std::string container{"swift-log-container"};

RGWUserInfo
owner_info()
{
  RGWUserInfo info;
  info.user_id = rgw_user(owner_id);
  info.temp_url_keys[0] = temp_url_key;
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

/* Serves the owner and its container, the only lookups the engine makes. */
class TestDriver : public rgw::sal::FilterDriver {
public:
  TestDriver() : FilterDriver(nullptr) {}

  std::unique_ptr<rgw::sal::User>
  get_user(const rgw_user&) override
  {
    return std::make_unique<TestUser>();
  }

  int
  load_bucket(const DoutPrefixProvider*, const rgw_bucket& b,
              std::unique_ptr<rgw::sal::Bucket>* bucket, optional_yield)
      override
  {
    if (b.name != container) {
      return -ENOENT;
    }
    RGWBucketInfo info;
    info.bucket = b;
    info.owner = rgw_user(owner_id);
    *bucket = std::make_unique<rgw::sal::RadosBucket>(nullptr, info);
    return 0;
  }
};

class TestApplierFactory : public rgw::auth::swift::TempURLApplier::Factory {
public:
  rgw::auth::IdentityApplier::aplptr_t
  create_apl_turl(CephContext* cct, const req_state*,
                  const RGWUserInfo&) const override
  {
    return std::make_unique<rgw::auth::swift::TempURLApplier>(
        cct, std::make_unique<TestUser>());
  }
};

/*
 * At debug_rgw 20, the TempURL engine must not write a signature it
 * computes with a temp url key to the log.
 */
class SwiftTempURLLog : public ::testing::Test {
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
                ("unittest_rgw_swift_tempurl_log." +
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

/* A TempURL whose signature does not match is refused. radosgw computes a
 * signature over the request path with and without the Swift prefix, and
 * each one is valid for the request, so neither may be logged. */
TEST_F(SwiftTempURLLog, TempURLSignatureNotLogged)
{
  const rgw::auth::swift::TempURLEngine engine(cct, &driver, &factory);
  const std::string path = "/swift/v1/" + container + "/obj";
  const std::string short_path = "/v1/" + container + "/obj";
  const auto expires = std::to_string(ceph_clock_now().sec() + 3600);
  const auto sign = [&](std::string_view p) {
    return calc_hmac_sha1(temp_url_key, fmt::format("GET\n{}\n{}", expires, p))
        .to_str();
  };
  const auto signature = sign(path);
  const auto short_signature = sign(short_path);

  const auto authenticate = [&](const std::string& sig) {
    return [&, sig](const DoutPrefixProvider* dpp) {
      RGWEnv env;
      env.init(cct);
      env.set("REQUEST_METHOD", "GET");
      RGWProcessEnv penv;
      req_state s(cct, penv, &env, 0);
      s.decoded_uri = path;
      s.init_state.url_bucket = container;
      s.object = std::make_unique<rgw::sal::RadosObject>(nullptr,
                                                         rgw_obj_key("obj"));
      s.info.args.append("temp_url_sig", sig);
      s.info.args.append("temp_url_expires", expires);
      const rgw::auth::Engine& e = engine;
      return e.authenticate(dpp, &s, null_yield).get_status();
    };
  };

  /* radosgw computes the same signatures: it accepts each of them. */
  ASSERT_EQ(Status::GRANTED,
            logged_by("tempurl-valid", authenticate(signature)).first);
  ASSERT_EQ(Status::GRANTED,
            logged_by("tempurl-valid-short", authenticate(short_signature))
                .first);

  const auto refused = logged_by(
      "tempurl-mismatch", authenticate(std::string(signature.size(), '0')));
  EXPECT_EQ(Status::REJECTED, refused.first);
  EXPECT_NE(refused.second.find("temp url signature mismatch"),
            std::string::npos);
  EXPECT_EQ(refused.second.find(signature), std::string::npos)
      << "the signature over the full path was logged";
  EXPECT_EQ(refused.second.find(short_signature), std::string::npos)
      << "the signature over the short path was logged";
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
