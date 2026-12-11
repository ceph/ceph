// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string>

#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "include/msgr.h"
#include "rgw_common.h"
#include "rgw_swift_auth.h"

using rgw::auth::swift::is_tempurl_disallowed_param_present;

namespace {

// The check reads the arguments as the operations do, after the query
// string is parsed and decoded.
bool disallowed(const std::string& query)
{
  static CephContext* const cct = new CephContext(CEPH_ENTITY_TYPE_CLIENT);
  NoDoutPrefix dpp(cct, ceph_subsys_rgw);
  const RGWHTTPArgs args(query, &dpp);
  return is_tempurl_disallowed_param_present(args);
}

const std::string sig = "temp_url_sig=0&temp_url_expires=1";

} // anonymous namespace

TEST(TempURLParams, Allowed)
{
  EXPECT_FALSE(disallowed(sig));
  EXPECT_FALSE(disallowed(sig + "&filename=a.txt&inline"));
  EXPECT_FALSE(disallowed(sig + "&temp_url_prefix=pfx/"));
  EXPECT_FALSE(disallowed(sig + "&format=json"));
  EXPECT_FALSE(disallowed(sig + "&multipart-manifest=get"));
}

TEST(TempURLParams, MultipartManifest)
{
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=put"));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=delete"));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=PUT"));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest="));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest"));
  EXPECT_TRUE(disallowed("multipart-manifest=put&" + sig));
  EXPECT_TRUE(disallowed(sig + "&temp_url_prefix=pfx/&multipart-manifest=put"));
}

TEST(TempURLParams, MultipartManifestEncoded)
{
  EXPECT_TRUE(disallowed(sig + "&multipart%2Dmanifest=put"));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=%70ut"));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest%3Dput"));
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=de%6Cete"));
}

TEST(TempURLParams, MultipartManifestMalformedEscape)
{
  // A trailing lone '%' is dropped, so the value is "put".
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=put%"));
  // A '%' not followed by two hex digits empties the whole name=value
  // chunk, for the check and for the operations alike.
  EXPECT_FALSE(disallowed(sig + "&multipart%u002dmanifest=put"));
}

TEST(TempURLParams, MultipartManifestRepeated)
{
  // The last value is the one the operation reads.
  EXPECT_TRUE(disallowed(sig + "&multipart-manifest=get&multipart-manifest=put"));
  EXPECT_FALSE(disallowed(sig + "&multipart-manifest=put&multipart-manifest=get"));
}

TEST(TempURLParams, ExtractArchive)
{
  EXPECT_TRUE(disallowed(sig + "&extract-archive=tar"));
  EXPECT_TRUE(disallowed(sig + "&extract-archive=tar.gz"));
  EXPECT_TRUE(disallowed(sig + "&extract-archive="));
  EXPECT_TRUE(disallowed(sig + "&extract-archive"));
  EXPECT_TRUE(disallowed(sig + "&extract%2Darchive=tar"));
  EXPECT_TRUE(disallowed("extract-archive=tar&" + sig));
}

TEST(TempURLParams, ExtractArchivePrefix)
{
  EXPECT_FALSE(disallowed(sig + "&temp_url_prefix=pfx/&extract-archive=tar"));
  EXPECT_FALSE(disallowed(sig + "&temp_url_prefix=&extract-archive=tar"));
}

TEST(TempURLParams, OtherNames)
{
  // Names are case-sensitive: the operations do not read these.
  EXPECT_FALSE(disallowed(sig + "&Multipart-Manifest=put"));
  EXPECT_FALSE(disallowed(sig + "&Extract-Archive=tar"));
  // Only '&' separates parameters.
  EXPECT_FALSE(disallowed(sig + ";multipart-manifest=put"));
}
