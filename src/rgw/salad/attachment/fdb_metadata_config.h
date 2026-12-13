// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"

#include "common/config_proxy.h"

#include <string>

namespace rgw::salad::attachment {

// Keep the FDB runtime, projection host, and authoritative reader on one
// configuration policy. Native mutation capture deliberately depends only on
// the journal option so request routing can never interrupt source history:
struct fdb_metadata_switches final {
  bool journal = false;
  bool projection = false;
  bool authoritative_head = false;
  bool foundationdb_catalog = false;
  bool runtime = false;
};

inline fdb_metadata_switches fdb_metadata_switches_for(const ConfigProxy& config)
{
  return {
    .journal = config.get_val<bool>("rgw_salad_metadata_journal"),
    .projection = config.get_val<bool>("rgw_salad_fdb_metadata_projection"),
    .authoritative_head = config.get_val<bool>(
      "rgw_salad_fdb_metadata_authoritative_head"),
    .foundationdb_catalog =
      operation::catalog_store_name<
        operation::foundationdb_catalog_store>() ==
        config.get_val<std::string>("rgw_salad_catalog_store"),
    .runtime = config.get_val<bool>("rgw_salad_fdb_runtime")
  };
}

constexpr bool fdb_metadata_requested(const fdb_metadata_switches switches) noexcept
{
  return switches.runtime || switches.projection || switches.authoritative_head ||
    switches.foundationdb_catalog;
}

constexpr bool fdb_metadata_projection_requested(const fdb_metadata_switches switches) noexcept
{
  return switches.projection;
}

constexpr bool fdb_metadata_projection_enabled(const fdb_metadata_switches switches) noexcept
{
  return fdb_metadata_projection_requested(switches) && switches.journal;
}

inline bool fdb_metadata_projection_enabled(const ConfigProxy& config)
{
  return config.get_val<bool>("rgw_salad_fdb_metadata_projection") &&
         config.get_val<bool>("rgw_salad_metadata_journal");
}

constexpr bool fdb_metadata_authoritative_head_enabled(
  const fdb_metadata_switches switches) noexcept
{
  return fdb_metadata_projection_enabled(switches) &&
         switches.authoritative_head;
}

inline bool fdb_metadata_authoritative_head_enabled(const ConfigProxy& config)
{
  return config.get_val<bool>("rgw_salad_fdb_metadata_authoritative_head") &&
         fdb_metadata_projection_enabled(config);
}

} // namespace rgw::salad::attachment
