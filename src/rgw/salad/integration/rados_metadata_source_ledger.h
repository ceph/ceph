// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "keyspace/metadata_source_lifecycle.h"
#include "operation/metadata_source_cut.h"

#include "include/rados/librados.hpp"

#include <stdexcept>
#include <string>
#include <string_view>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

inline constexpr std::string_view rados_metadata_source_namespace =
  "rgw.salad.metadata-source";

inline std::string rados_metadata_source_ledger_object(
  const data::metadata_source_scope& scope,
  const data::bucket_identity& bucket)
{
  if (!operation::valid_metadata_source_scope(scope) ||
      !operation::valid_metadata_source_bucket(bucket)) {
    throw std::invalid_argument {
      "SALad metadata source ledger requires a valid source identity"
    };
  }

  const auto object = key::metadata_source_lifecycle_object_key(scope, bucket);

  return std::string {datum::key::key_view(object)};
}

inline librados::IoCtx rados_metadata_source_ledger_io(
  const librados::IoCtx& domain_root)
{
  if (!domain_root.is_valid()) {
    throw std::invalid_argument {
      "SALad metadata source ledger requires a domain-root I/O context"
    };
  }

  librados::IoCtx result;
  result.dup(domain_root);
  result.set_namespace(std::string {rados_metadata_source_namespace});

  return result;
}

} // namespace rgw::salad::integration
