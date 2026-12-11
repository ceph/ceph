// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

// Keystone v3 token request bodies.
//
// RGW sends these to Keystone (POST /v3/auth/tokens) to get its own service
// token and the Barbican token. If an application credential ID is
// configured, the request must use the "application_credential" method and
// carry no scope (Keystone rejects a scoped application credential request).
// Otherwise the password request with a project scope is sent, as before.

#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <unistd.h>

#include <boost/intrusive_ptr.hpp>

#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "rgw_keystone.h"

static std::string dump_request(const rgw::keystone::TokenRequestBase& req)
{
  JSONFormatter jf;
  req.dump(&jf);
  std::stringstream ss;
  jf.flush(ss);
  std::string out = ss.str();
  while (!out.empty() && out.back() == '\n') {
    out.pop_back();
  }
  return out;
}

static std::string app_cred_request(const std::string& id,
                                    const std::string& secret)
{
  return R"({"auth":{"identity":{"methods":["application_credential"],)"
         R"("application_credential":{"id":")" + id +
         R"(","secret":")" + secret + R"("}}}})";
}

class TestKeystoneConfig : public rgw::keystone::Config {
public:
  std::string app_cred_id;
  std::string app_cred_secret;

  std::string get_endpoint_url() const noexcept override {
    return "http://localhost:5000/";
  }
  std::string_view get_admin_user() const noexcept override {
    return "admin-user";
  }
  std::string get_admin_password() const noexcept override {
    return "admin-password";
  }
  std::string_view get_admin_tenant() const noexcept override {
    return "admin-tenant";
  }
  std::string_view get_admin_project() const noexcept override {
    return "admin-project";
  }
  std::string_view get_admin_domain() const noexcept override {
    return "Default";
  }
  std::string_view get_admin_app_cred_id() const noexcept override {
    return app_cred_id;
  }
  std::string get_admin_app_cred_secret() const noexcept override {
    return app_cred_secret;
  }
};

TEST(KeystoneAdminTokenRequest, Password)
{
  TestKeystoneConfig conf;
  EXPECT_EQ(R"({"auth":{"identity":{"methods":["password"],)"
            R"("password":{"user":{"domain":{"name":"Default"},)"
            R"("name":"admin-user","password":"admin-password"}}},)"
            R"("scope":{"project":{"name":"admin-project",)"
            R"("domain":{"name":"Default"}}}}})",
            dump_request(rgw::keystone::AdminTokenRequest(conf)));
}

TEST(KeystoneAdminTokenRequest, ApplicationCredential)
{
  TestKeystoneConfig conf;
  conf.app_cred_id = "admin-app-cred-id";
  conf.app_cred_secret = "admin-app-cred-secret";
  // no password and no scope, even though they are configured
  EXPECT_EQ(app_cred_request("admin-app-cred-id", "admin-app-cred-secret"),
            dump_request(rgw::keystone::AdminTokenRequest(conf)));
}

class KeystoneBarbicanTokenRequest : public ::testing::Test {
protected:
  boost::intrusive_ptr<CephContext> cct;
  std::string secret_path;

  void SetUp() override {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
    set("rgw_keystone_barbican_user", "barbican-user");
    set("rgw_keystone_barbican_password", "barbican-password");
    set("rgw_keystone_barbican_project", "barbican-project");
    set("rgw_keystone_barbican_domain", "Default");

    char path[] = "/tmp/unittest_rgw_keystone_secret.XXXXXX";
    const int fd = ::mkstemp(path);
    ASSERT_GE(fd, 0);
    ::close(fd);
    secret_path = path;
  }

  void TearDown() override {
    if (!secret_path.empty()) {
      ::unlink(secret_path.c_str());
    }
  }

  void set(const std::string& key, const std::string& val) {
    EXPECT_EQ(0, cct->_conf.set_val(key, val)) << key;
  }

  void write_secret(const std::string& content) {
    std::ofstream ofs(secret_path, std::ios::out | std::ios::trunc);
    ofs << content;
  }

  std::string dump() {
    return dump_request(rgw::keystone::BarbicanTokenRequest(cct.get()));
  }
};

TEST_F(KeystoneBarbicanTokenRequest, Password)
{
  EXPECT_EQ(R"({"auth":{"identity":{"methods":["password"],)"
            R"("password":{"user":{"domain":{"name":"Default"},)"
            R"("name":"barbican-user","password":"barbican-password"}}},)"
            R"("scope":{"project":{"name":"barbican-project",)"
            R"("domain":{"name":"Default"}}}}})",
            dump());
}

TEST_F(KeystoneBarbicanTokenRequest, ApplicationCredential)
{
  set("rgw_keystone_barbican_application_credential_id",
      "barbican-app-cred-id");
  set("rgw_keystone_barbican_application_credential_secret",
      "barbican-app-cred-secret");
  EXPECT_EQ(app_cred_request("barbican-app-cred-id",
                             "barbican-app-cred-secret"),
            dump());
}

TEST_F(KeystoneBarbicanTokenRequest, ApplicationCredentialSecretPath)
{
  set("rgw_keystone_barbican_application_credential_id",
      "barbican-app-cred-id");
  // the secret file takes precedence over the inline secret
  set("rgw_keystone_barbican_application_credential_secret", "inline-secret");
  set("rgw_keystone_barbican_application_credential_secret_path", secret_path);
  write_secret("file-secret-1\n");
  EXPECT_EQ(app_cred_request("barbican-app-cred-id", "file-secret-1"), dump());

  // the file is read again for each request: a rotated secret is picked
  // up without a restart
  write_secret("file-secret-2");
  EXPECT_EQ(app_cred_request("barbican-app-cred-id", "file-secret-2"), dump());
}
