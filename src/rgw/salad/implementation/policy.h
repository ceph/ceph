// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_POLICY_H
 #define RGW_SALAD_IMPLEMENTATION_POLICY_H

#include "domain.h"

#include "include/buffer.h"
#include "rgw_iam_policy.h"
#include "rgw_owner_fwd.h"
#include "rgw_public_access.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>

class DoutPrefixProvider;
class RGWAccessControlPolicy;
class RGWObjTags;
class RGWOp;
struct req_state;
struct RGWBucketInfo;
struct ACLOwner;
struct rgw_obj;
namespace rgw::sal { class Driver; class Object; }

namespace ceph::salad::domain::rgw {

// Prepare bucket resource tags only when IAM needs them. Return no value when
// unnecessary, or the decode status for reuse by a tagging response:
std::optional<int> prepare_bucket_iam_tags(const DoutPrefixProvider& dpp, req_state& state);

// Preserve Ceph's authorization semantics after optional bucket-tag preparation:
int authorize_bucket(const DoutPrefixProvider& dpp, req_state& state, std::uint64_t action);

// Native condition headers are optional NUL-terminated strings:
constexpr bool specific_entity_tag(const char *condition) noexcept
{
  return condition && "*" != std::string_view {condition};
}

int authorize_object_delete(const DoutPrefixProvider& dpp, req_state& state,
  const rgw_obj& object, const std::map<std::string, ceph::buffer::list>& attrs);
int authorize_object_read(const DoutPrefixProvider& dpp, req_state& state,
  const rgw_obj& object, const std::map<std::string, ceph::buffer::list>& attrs,
  const RGWAccessControlPolicy& acl);
int authorize_object_read(const DoutPrefixProvider& dpp, req_state& state,
  const rgw_obj& object, const std::map<std::string, ceph::buffer::list>& attrs);

// Headers contribute identical IAM conditions for object writes and ACL updates:
void add_acl_conditions(req_state& state);

int create_s3_acl(req_state& state, native::sal::Driver *driver,
  RGWAccessControlPolicy& policy, const ACLOwner& owner);

int validate_acl_update(const DoutPrefixProvider& dpp, req_state& state,
  const ACLOwner& existing_owner, const RGWAccessControlPolicy& policy);

int decode_acl(const DoutPrefixProvider& dpp, const ceph::buffer::list& encoded,
               RGWAccessControlPolicy& policy);

// Only an absent attribute permits the owner's default; corrupt ACLs fail closed:
int read_acl(const DoutPrefixProvider& dpp,
             const std::map<std::string, ceph::buffer::list>& attrs,
             const rgw_owner& owner, RGWAccessControlPolicy& policy,
             const std::string& display_name = {});

// Missing-name privacy uses the selected bucket, including copy-source buckets.
int missing_object_result(const DoutPrefixProvider& dpp, req_state& state,
  const RGWBucketInfo& bucket, const std::map<std::string, ceph::buffer::list>& attrs,
  const boost::optional<native::IAM::Policy>& policy, const std::string& object_name);

// Bucket and object ACLs share exact GET/HEAD framing and Swift's empty response.
void send_acl_response(RGWOp& operation, std::string_view encoded);

// Preserve RGW's default configuration for an absent or undecodable attribute:
PublicAccessBlockConfiguration read_public_access(
  const std::map<std::string, ceph::buffer::list>& attrs);

int add_iam_tags(const DoutPrefixProvider& dpp, RGWObjTags& tags, native::IAM::Environment& env,
                 const ceph::buffer::list& encoded, bool existing_object, bool resource);

int add_iam_tags(const DoutPrefixProvider& dpp, RGWObjTags& tags, native::IAM::Environment& env,
                 const std::map<std::string, ceph::buffer::list>& attrs,
                 bool existing_object, bool resource);

// Enclosing providers observe attributes through their retained object primitive:
int add_iam_tags(const DoutPrefixProvider& dpp, req_state& state, native::sal::Object& object,
                 bool existing_object, bool resource);

} // namespace ceph::salad::domain::rgw

#endif // RGW_SALAD_IMPLEMENTATION_POLICY_H
