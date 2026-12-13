// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/s3/rgw_list_buckets_response.h"

#include "salad/implementation/xml_output.h"
#include "rgw_common.h"

#include <array>
#include <cstddef>
#include <iterator>
#include <string>

namespace rgw::salad::attachment::s3 {

namespace {

constexpr std::string_view document_start =
  "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
  "<ListAllMyBucketsResult "
  "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
constexpr std::string_view document_end = "</ListAllMyBucketsResult>";

using domain::rgw::xml_output;

void append_creation_time(xml_output& output, const ceph::real_time time)
{
  std::array<char, 32> encoded {};

  rgw_to_iso8601(time, encoded.data(),
                 static_cast<int>(std::size(encoded)));
  output.element("CreationDate", encoded.data());
}

} // namespace

void begin_list_buckets_xml(xml_output& output,
                            const std::string_view owner_id,
                            const std::string_view owner_display_name)
{
  output.append(document_start);
  output.append("<Owner>");
  output.element("ID", owner_id);

  if (!owner_display_name.empty()) {
    output.element("DisplayName", owner_display_name);
  }

  output.append("</Owner><Buckets>");
}

void append_list_buckets_xml(
  xml_output& output,
  const std::span<const RGWBucketEnt> buckets)
{
  for (const auto& bucket : buckets) {
    output.append("<Bucket>");
    output.element("Name", bucket.bucket.name);
    append_creation_time(output, bucket.creation_time);
    output.append("</Bucket>");
  }
}

void finish_list_buckets_xml(xml_output& output,
                             const std::string_view continuation_token)
{
  output.append("</Buckets>");

  if (!continuation_token.empty()) {
    output.element("ContinuationToken", continuation_token);
  }

  output.append(document_end);
  output.flush();
}

} // namespace rgw::salad::attachment::s3
