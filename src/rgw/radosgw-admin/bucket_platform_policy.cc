// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "radosgw-admin/bucket_platform_policy.h"

#include <fcntl.h>
#include <iostream>
#include <memory>
#include <unistd.h>

#include "common/ceph_time.h"
#include "common/errno.h"
#include "common/safe_io.h"
#include "rgw_common.h"
#include "rgw_sal.h"

using rgw::sal::Driver;

namespace {

int read_policy_input(const std::string& infile, bufferlist& bl)
{
  int fd = 0;
  if (!infile.empty()) {
    fd = open(infile.c_str(), O_RDONLY);
    if (fd < 0) {
      int err = -errno;
      std::cerr << "error reading input file " << infile << std::endl;
      return err;
    }
  }
  constexpr auto READ_CHUNK = 8196;
  int r;
  int err;
  do {
    char buf[READ_CHUNK];
    r = safe_read(fd, buf, READ_CHUNK);
    if (r < 0) {
      err = -errno;
      std::cerr << "error while reading input" << std::endl;
      goto out;
    }
    bl.append(buf, r);
  } while (r > 0);
  err = 0;
 out:
  if (!infile.empty()) {
    close(fd);
  }
  return err;
}

} // namespace

int rgw_admin_bucket_platform_policy(const DoutPrefixProvider* dpp,
                                     Driver* driver,
                                     const rgw_admin_bucket_platform_policy_options& opts)
{
  if (opts.bucket_name.empty()) {
    std::cerr << "ERROR: bucket not specified" << std::endl;
    return EINVAL;
  }
  const auto command = opts.command;
  if (command != rgw_admin::OPT::BUCKET_PLATFORM_POLICY_GET &&
      command != rgw_admin::OPT::BUCKET_PLATFORM_POLICY_SET &&
      command != rgw_admin::OPT::BUCKET_PLATFORM_POLICY_RM) {
    return EINVAL;
  }

  rgw_bucket b{opts.tenant, opts.bucket_name, opts.bucket_id};
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = driver->load_bucket(dpp, b, &bucket, null_yield);
  if (ret < 0) {
    std::cerr << "ERROR: could not init bucket: " << cpp_strerror(-ret) << std::endl;
    return -ret;
  }

  if (command == rgw_admin::OPT::BUCKET_PLATFORM_POLICY_GET) {
    const auto& attrs = bucket->get_attrs();
    auto iter = attrs.find(RGW_ATTR_PLATFORM_IAM_POLICY);
    if (iter == attrs.end()) {
      std::cerr << "ERROR: bucket '" << opts.bucket_name
                << "' has no platform policy" << std::endl;
      return ENOENT;
    }
    std::cout << iter->second.to_str() << std::endl;
    return 0;
  }

  std::string policy_text;
  if (command == rgw_admin::OPT::BUCKET_PLATFORM_POLICY_SET) {
    if (opts.policy_doc.empty() && opts.infile.empty()) {
      std::cerr << "ERROR: policy document not specified (use --policy-doc or --infile)"
                << std::endl;
      return EINVAL;
    }
    policy_text = opts.policy_doc;
    if (!opts.infile.empty()) {
      bufferlist bl;
      ret = read_policy_input(opts.infile, bl);
      if (ret < 0) {
        std::cerr << "ERROR: failed to read input policy document: "
                  << cpp_strerror(-ret) << std::endl;
        return -ret;
      }
      policy_text = bl.to_str();
    }
    CephContext* const cct = driver->ctx();
    try {
      const rgw::IAM::Policy p(cct, &bucket->get_tenant(), policy_text,
                               cct->_conf.get_val<bool>(
                                 "rgw_policy_reject_invalid_principals"));
      std::string err;
      if (rgw_validate_platform_policy(p, &err) < 0) {
        std::cerr << "ERROR: invalid platform policy: " << err << std::endl;
        return EINVAL;
      }
    } catch (const rgw::IAM::PolicyParseException& e) {
      std::cerr << "ERROR: failed to parse platform policy: " << e.what() << std::endl;
      return EINVAL;
    }
  } else if (!bucket->get_attrs().contains(RGW_ATTR_PLATFORM_IAM_POLICY)) {
    std::cerr << "ERROR: bucket '" << opts.bucket_name
              << "' has no platform policy" << std::endl;
    return ENOENT;
  }

  auto store = [&] {
    auto& attrs = bucket->get_attrs();
    if (command == rgw_admin::OPT::BUCKET_PLATFORM_POLICY_SET) {
      attrs[RGW_ATTR_PLATFORM_IAM_POLICY].clear();
      attrs[RGW_ATTR_PLATFORM_IAM_POLICY].append(policy_text);
    } else {
      attrs.erase(RGW_ATTR_PLATFORM_IAM_POLICY);
    }
    return bucket->put_info(dpp, false, real_time(), null_yield);
  };
  ret = store();
  for (int i = 0; i < 15 && ret == -ECANCELED; ++i) {
    ret = bucket->try_refresh_info(dpp, nullptr, null_yield);
    if (ret >= 0) {
      ret = store();
    }
  }
  if (ret < 0) {
    std::cerr << "ERROR: failed to store bucket info: " << cpp_strerror(-ret) << std::endl;
    return -ret;
  }
  return 0;
}