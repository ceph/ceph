// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "tagging.h"

#include "rgw_common.h"
#include "rgw_tag_s3.h"

#include <fmt/format.h>

namespace ceph::salad::domain::rgw {

int parse_tagging_request(ceph::buffer::list& body, RGWObjTags& tags)
{
  RGWXMLParser parser;
  if (!parser.init()) { return -EINVAL; }
  if (!parser.parse(body.c_str(), body.length(), 1)) { return -ERR_MALFORMED_XML; }
  RGWObjTagging_S3 input;
  try
   {
    RGWXMLDecoder::decode_xml("Tagging", input, &parser);
   }
  catch (const RGWXMLDecoder::err&)
   {
    return -ERR_MALFORMED_XML;
   }
  return input.rebuild(tags);
}

void add_request_tags(req_state& state, const RGWObjTags& tags)
{
  for (const auto& [name, value] : tags.get_tags()) {
    state.env.emplace(fmt::format("s3:RequestObjectTag/{}", name), value);
    state.env.emplace("s3:RequestObjectTagKeys", name);
  }
}

} // namespace ceph::salad::domain::rgw
