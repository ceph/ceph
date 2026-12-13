// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_bucket_encryption.h"
#include "rgw_xml.h"

#include <cerrno>
#include <gtest/gtest.h>
#include <string>

namespace {

template <typename T>
void decode_xml_doc(const char* name, const std::string& xml, T& val)
{
  RGWXMLDecoder::XMLParser parser;
  ASSERT_TRUE(parser.init());
  ASSERT_TRUE(parser.parse(xml.c_str(), xml.size(), 1));
  RGWXMLDecoder::decode_xml(name, val, &parser, true);
}

} // namespace

TEST(BucketEncryption, Aes256WithBucketKeyIsRejected)
{
  const std::string xml =
      "<ServerSideEncryptionConfiguration>"
      "<Rule>"
      "<ApplyServerSideEncryptionByDefault>"
      "<SSEAlgorithm>AES256</SSEAlgorithm>"
      "</ApplyServerSideEncryptionByDefault>"
      "<BucketKeyEnabled>true</BucketKeyEnabled>"
      "</Rule>"
      "</ServerSideEncryptionConfiguration>";
  RGWBucketEncryptionConfig conf;
  decode_xml_doc("ServerSideEncryptionConfiguration", xml, conf);
  EXPECT_EQ("AES256", conf.sse_algorithm());
  EXPECT_TRUE(conf.bucket_key_enabled());

  std::string message;
  EXPECT_EQ(-EINVAL, conf.validate(&message));
  EXPECT_NE(std::string::npos, message.find("BucketKeyEnabled"));
  EXPECT_NE(std::string::npos, message.find("aws:kms"));
}

TEST(BucketEncryption, BucketKeyWithoutAlgorithmIsRejected)
{
  const std::string xml =
      "<ServerSideEncryptionConfiguration>"
      "<Rule><BucketKeyEnabled>true</BucketKeyEnabled></Rule>"
      "</ServerSideEncryptionConfiguration>";
  RGWBucketEncryptionConfig conf;
  decode_xml_doc("ServerSideEncryptionConfiguration", xml, conf);
  EXPECT_TRUE(conf.sse_algorithm().empty());
  EXPECT_TRUE(conf.bucket_key_enabled());
  EXPECT_EQ(-EINVAL, conf.validate(nullptr));
}

TEST(BucketEncryption, Aes256WithoutBucketKeyIsValid)
{
  RGWBucketEncryptionConfig conf("AES256");
  std::string message = "unchanged";
  EXPECT_EQ(0, conf.validate(&message));
  EXPECT_EQ("unchanged", message);
}

TEST(BucketEncryption, AwsKmsWithBucketKeyIsValid)
{
  RGWBucketEncryptionConfig conf("aws:kms", "testkey-1", true);
  EXPECT_EQ(0, conf.validate(nullptr));
  EXPECT_TRUE(conf.bucket_key_enabled());
}
