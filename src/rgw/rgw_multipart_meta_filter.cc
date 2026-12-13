// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_multipart_meta_filter.h"

const std::string MP_META_SUFFIX {::rgw::multipart::metadata_suffix};

bool MultipartMetaFilter(const std::string& name, std::string& key) {
  if (name.size() <= MP_META_SUFFIX.size() || !name.ends_with(MP_META_SUFFIX))
    return false;
  const auto parsed = ::rgw::multipart::parse_metadata_name(name);
  if (!parsed)
    return false;
  key = parsed->key;

  return true;
}
