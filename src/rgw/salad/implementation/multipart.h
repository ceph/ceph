// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_MULTIPART_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_MULTIPART_H

#include "domain.h"
#include "common/async/yield_context.h"
#include "rgw_multipart_listing.h"
#include "salad/include/operation/multipart.h"

#include <expected>

class DoutPrefixProvider;
struct req_state;
namespace rgw::sal { class Bucket; class User; }
namespace rgw::auth { class Identity; }

namespace ceph::salad::domain::rgw {

// Native initiation uses identity facts; enclosing providers retain their applied user:
auto multipart_initiator_for(const native::auth::Identity& identity,
  native::sal::User *compatibility_user = nullptr)
  -> std::optional<native::multipart::initiator>;

// Enclosing providers retain their generic inventory/cleanup operations. This
// adapter preserves their old public marker and transparent-filter behavior.
auto prepared_multipart_uploads(const DoutPrefixProvider& dpp, native::sal::Bucket& bucket,
  const native::multipart::upload_listing_request& request, optional_yield y)
  -> std::expected<native::multipart::upload_listing_page, int>;

auto prepared_multipart_parts(const DoutPrefixProvider& dpp, req_state& state,
  const std::string& upload_id, int maximum, int marker, ACLOwner& owner, optional_yield y)
  -> std::expected<native::salad::operation::multipart_part_page, int>;

// Shared by listing, initiation, part upload, completion and abort permissions.
int add_multipart_destination_tags(const DoutPrefixProvider& dpp, req_state& state,
  bool existing_tags, bool resource_tags);

} // namespace ceph::salad::domain::rgw

#endif
