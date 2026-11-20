// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <string>
#include <iosfwd>
#include <include/types.h>

#include "common/async/yield_context.h"
#include "rgw_xml.h"
#include "rgw_acl.h"
#include "rgw_object_ownership.h"
#include "rgw_sal_fwd.h"

class RGWEnv;

/**
 * Interfaces with the webserver's XML handling code
 * to parse it in a way that makes sense for the rgw.
 */
class RGWACLXMLParser_S3 : public RGWXMLParser
{
  XMLObj *alloc_obj(const char *el) override;
public:
  // an AccessControlPolicy holds an Owner (ID, DisplayName) and an
  // AccessControlList and carries xmlns and xmlns:xsi; a Grant holds a
  // Grantee (ID, DisplayName) and a Permission, and the Grantee carries
  // xmlns:xsi and xsi:type
  explicit RGWACLXMLParser_S3(uint64_t max_grants)
    : RGWXMLParser(
        std::max<uint64_t>(default_max_elements, 5 + 5 * max_grants),
        std::max<uint64_t>(default_max_attributes, 2 + 2 * max_grants)) {}
};

namespace rgw::s3 {

ACLGroupTypeEnum acl_uri_to_group(std::string_view uri);
bool acl_group_to_uri(ACLGroupTypeEnum group, std::string& uri);

/// Construct a policy from an AccessControlPolicy xml document. Email grantees
/// are looked up and converted to a corresponding CanonicalUser grant. All user
/// ids are verified to exist. The parser admits a document of max_grants
/// grants; the caller checks the number of grants.
int parse_policy(const DoutPrefixProvider* dpp, optional_yield y,
                 rgw::sal::Driver* driver, std::string_view document,
                 uint64_t max_grants, RGWAccessControlPolicy& policy,
                 std::string& err_msg);

/// Write an AccessControlPolicy xml document for the given policy.
void write_policy_xml(const RGWAccessControlPolicy& policy,
                      std::ostream& out);

/// Construct a policy from a s3 canned acl string.
int create_canned_acl(const ACLOwner& owner,
                      const ACLOwner& bucket_owner,
                      ObjectOwnership object_ownership,
                      const std::string& canned_acl,
                      RGWAccessControlPolicy& policy,
                      std::string& error_message);

/// Construct a policy from x-amz-grant-* request headers.
int create_policy_from_headers(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               rgw::sal::Driver* driver,
                               const ACLOwner& owner,
                               const RGWEnv& env,
                               RGWAccessControlPolicy& policy);

} // namespace rgw::s3
