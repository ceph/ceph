// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/buffer.h"

class RGWObjTags;
struct req_state;

namespace ceph::salad::domain::rgw {

// Reuse Ceph's S3 tag decoder and the caller's bucket/object tag limit:
int parse_tagging_request(ceph::buffer::list& body, RGWObjTags& tags);

// Both the new values and the complete key set participate in IAM conditions:
void add_request_tags(req_state& state, const RGWObjTags& tags);

} // namespace ceph::salad::domain::rgw
