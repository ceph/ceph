// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "gtest/gtest.h"
#include "rgw_common.h"
#include "rgw_tag.h"
#include "rgw_tag_s3.h"
#include "rgw_xml.h"

using namespace std;

// Helper: binary-encode an RGWObjTags into a bufferlist (the normal path)
static bufferlist encode_tags(const RGWObjTags& tags) {
  bufferlist bl;
  tags.encode(bl);
  return bl;
}

// Helper: store a raw plain-text string into a bufferlist the way
// rgw_get_request_metadata() does: bl.append(str.c_str(), str.size() + 1)
// (includes trailing null byte)
static bufferlist plain_text_bl(const string& s) {
  bufferlist bl;
  bl.append(s.c_str(), s.size() + 1);
  return bl;
}

// ---------- Binary-encoded tags (the normal path) ----------

TEST(RGWObjTagsDecode, BinaryEncodedSingleTag)
{
  RGWObjTags src;
  src.add_tag("ttl_tag", "23");

  bufferlist bl = encode_tags(src);

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 1u);
  auto& m = dst.get_tags();
  auto it = m.find("ttl_tag");
  ASSERT_NE(it, m.end());
  EXPECT_EQ(it->second, "23");
}

TEST(RGWObjTagsDecode, BinaryEncodedMultipleTags)
{
  RGWObjTags src;
  src.add_tag("env", "production");
  src.add_tag("team", "storage");
  src.add_tag("ttl", "86400");

  bufferlist bl = encode_tags(src);

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 3u);
  auto& m = dst.get_tags();
  EXPECT_EQ(m.find("env")->second, "production");
  EXPECT_EQ(m.find("team")->second, "storage");
  EXPECT_EQ(m.find("ttl")->second, "86400");
}

// ---------- Plain-text tags (before the fix for tracker #53016 used) -----

TEST(RGWObjTagsDecode, PlainTextSingleTag)
{
  // This is what rgw_get_request_metadata() stored for multipart uploads:
  // the raw HTTP header value "key=value" plus a trailing null byte.
  bufferlist bl = plain_text_bl("ttl_tag=23");

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 1u);
  auto& m = dst.get_tags();
  auto it = m.find("ttl_tag");
  ASSERT_NE(it, m.end());
  EXPECT_EQ(it->second, "23");
}

TEST(RGWObjTagsDecode, PlainTextMultipleTags)
{
  // Multiple tags are &-separated, URL-encoded
  bufferlist bl = plain_text_bl("env=production&team=storage&ttl=86400");

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 3u);
  auto& m = dst.get_tags();
  EXPECT_EQ(m.find("env")->second, "production");
  EXPECT_EQ(m.find("team")->second, "storage");
  EXPECT_EQ(m.find("ttl")->second, "86400");
}

TEST(RGWObjTagsDecode, PlainTextUrlEncodedTag)
{
  // Keys/values with special characters get URL-encoded
  bufferlist bl = plain_text_bl("my%20key=my%20value");

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 1u);
  auto& m = dst.get_tags();
  auto it = m.find("my key");
  ASSERT_NE(it, m.end());
  EXPECT_EQ(it->second, "my value");
}

TEST(RGWObjTagsDecode, PlainTextNoValue)
{
  // Tag with key only, no '='
  bufferlist bl = plain_text_bl("orphan_key");

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 1u);
  auto& m = dst.get_tags();
  auto it = m.find("orphan_key");
  ASSERT_NE(it, m.end());
  EXPECT_EQ(it->second, "");
}

// ---------- Edge cases ----------

TEST(RGWObjTagsDecode, PlainTextNoTrailingNull)
{
  // Plain text without trailing null (just raw bytes)
  string s = "key1=val1&key2=val2";
  bufferlist bl;
  bl.append(s.data(), s.size()); // no trailing '\0'

  RGWObjTags dst;
  auto iter = bl.cbegin();
  dst.decode(iter);

  ASSERT_EQ(dst.count(), 2u);
  auto& m = dst.get_tags();
  EXPECT_EQ(m.find("key1")->second, "val1");
  EXPECT_EQ(m.find("key2")->second, "val2");
}

TEST(RGWObjTagsDecode, BinaryRoundTrip)
{
  // Encode -> decode -> re-encode should produce identical bufferlist
  RGWObjTags src;
  src.add_tag("alpha", "1");
  src.add_tag("beta", "2");

  bufferlist bl1 = encode_tags(src);

  RGWObjTags dst;
  auto iter = bl1.cbegin();
  dst.decode(iter);

  bufferlist bl2 = encode_tags(dst);

  EXPECT_TRUE(bl1.contents_equal(bl2));
}

// ---------- Exception handling tests ----------

TEST(RGWObjTagsDecode, TagKeyTooLongThrowsOriginalException)
{
  // Create plain-text tag with key longer than max_tag_key_size (128)
  // set_from_string() will return -ERR_INVALID_TAG
  string long_key(200, 'k');  // 200 chars, exceeds 128 limit
  string tag_string = long_key + "=value";
  bufferlist bl = plain_text_bl(tag_string);

  RGWObjTags dst;
  auto iter = bl.cbegin();
  EXPECT_THROW(dst.decode(iter), buffer::error);
}

TEST(RGWObjTagsDecode, EmptyTagKeyThrowsOriginalException)
{
  // Plain-text with empty key: "=value" - empty key is invalid
  // set_from_string() returns -ERR_INVALID_TAG for empty key
  bufferlist bl = plain_text_bl("=value");

  RGWObjTags dst;
  auto iter = bl.cbegin();
  EXPECT_THROW(dst.decode(iter), buffer::error);
}

TEST(RGWObjTagsDecode, EmptyAfterNullStrippingThrowsOriginalException)
{
  // Buffer containing only null bytes: fails binary decode, then after
  // stripping trailing nulls we have empty raw string -> throws original exception
  bufferlist bl;
  bl.append("\0\0\0", 3);  // just null bytes

  RGWObjTags dst;
  auto iter = bl.cbegin();
  EXPECT_THROW(dst.decode(iter), buffer::error);
}

TEST(RGWObjTagsDecode, EmptyBufferlist)
{
  // Empty bufferlist should produce no tags and also raise exception
  bufferlist bl;

  RGWObjTags dst;
  auto iter = bl.cbegin();

  EXPECT_THROW(dst.decode(iter), buffer::error);
  EXPECT_EQ(dst.count(), 0u);
}

// ---------- Repeated keys ----------

// Parse a Tagging document the way PutObjectTagging, PutBucketTagging and
// the POST upload form do.
static int tags_from_xml(const string& xml, RGWObjTags& dest) {
  RGWXMLParser parser;
  if (!parser.init() || !parser.parse(xml.c_str(), xml.size(), 1)) {
    return -EINVAL;
  }
  RGWObjTagging_S3 tagging;
  RGWXMLDecoder::decode_xml("Tagging", tagging, &parser);
  return tagging.rebuild(dest);
}

static string tagging_xml(const string& tags) {
  return "<Tagging><TagSet>" + tags + "</TagSet></Tagging>";
}

TEST(RGWObjTagsRepeatedKey, CheckAndAddTagRefusesKeyAlreadyPresent)
{
  RGWObjTags tags;
  ASSERT_EQ(tags.check_and_add_tag("color", "red"), 0);
  EXPECT_EQ(tags.check_and_add_tag("color", "blue"), -ERR_INVALID_TAG);
  EXPECT_EQ(tags.check_and_add_tag("color", "red"), -ERR_INVALID_TAG);
  ASSERT_EQ(tags.count(), 1u);
  EXPECT_EQ(tags.get_tags().find("color")->second, "red");
}

TEST(RGWObjTagsRepeatedKey, HeaderStringIsRefused)
{
  for (const char* input : {"color=red&color=blue",
                            "color=blue&color=red",
                            "color=red&color=red",
                            "color=red&other=x&color=blue",
                            "color&color",
                            "color=red&c%6Flor=blue"}) {
    RGWObjTags tags;
    EXPECT_EQ(tags.set_from_string(input), -ERR_INVALID_TAG) << input;
  }
}

TEST(RGWObjTagsRepeatedKey, HeaderStringWithDistinctKeysIsAccepted)
{
  // tag keys are case-sensitive, so these are two keys
  RGWObjTags tags;
  ASSERT_EQ(tags.set_from_string("color=red&Color=blue&other="), 0);
  EXPECT_EQ(tags.count(), 3u);
}

TEST(RGWObjTagsRepeatedKey, XmlIsRefused)
{
  RGWObjTags tags;
  EXPECT_EQ(tags_from_xml(tagging_xml(
      "<Tag><Key>color</Key><Value>red</Value></Tag>"
      "<Tag><Key>color</Key><Value>blue</Value></Tag>"), tags),
    -ERR_INVALID_TAG);

  RGWObjTags same;
  EXPECT_EQ(tags_from_xml(tagging_xml(
      "<Tag><Key>color</Key><Value>red</Value></Tag>"
      "<Tag><Key>color</Key><Value>red</Value></Tag>"), same),
    -ERR_INVALID_TAG);
}

TEST(RGWObjTagsRepeatedKey, XmlWithDistinctKeysIsAccepted)
{
  RGWObjTags tags;
  ASSERT_EQ(tags_from_xml(tagging_xml(
      "<Tag><Key>color</Key><Value>red</Value></Tag>"
      "<Tag><Key>Color</Key><Value>blue</Value></Tag>"), tags), 0);
  EXPECT_EQ(tags.count(), 2u);
}

TEST(RGWObjTagsRepeatedKey, BinaryEncodedTagsKeepBothValues)
{
  // tag sets stored before repeated keys were refused still decode
  RGWObjTags src;
  src.add_tag("color", "red");
  src.add_tag("color", "blue");
  bufferlist bl = encode_tags(src);

  RGWObjTags dst;
  auto iter = bl.cbegin();
  ASSERT_NO_THROW(dst.decode(iter));
  ASSERT_EQ(dst.count(), 2u);
  EXPECT_EQ(dst.get_tags().count("color"), 2u);
}

TEST(RGWObjTagsRepeatedKey, PlainTextTagsKeepBothValues)
{
  // a multipart upload stored the x-amz-tagging string as sent
  bufferlist bl = plain_text_bl("color=red&color=blue");

  RGWObjTags dst;
  auto iter = bl.cbegin();
  ASSERT_NO_THROW(dst.decode(iter));
  ASSERT_EQ(dst.count(), 2u);
  auto range = dst.get_tags().equal_range("color");
  ASSERT_NE(range.first, range.second);
  EXPECT_EQ(range.first->second, "red");
  EXPECT_EQ(std::next(range.first)->second, "blue");
}
