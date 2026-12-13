// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/fdb_metadata_runtime.h"
#include "salad/attachment/fdb_metadata_config.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/integration/libfdb_database.h"
#include "fdb/interface.h"
#endif

#include "common/ceph_context.h"
#include "common/dout_fmt.h"
#include "common/options.h"

#include <exception>
#include <iterator>
#include <string>

namespace rgw::salad {

void initialize_metadata_runtime(
  const DoutPrefixProvider& dpp,
  const bool owns_fdb_process_runtime) noexcept
try
 {
  if (nullptr == dpp.get_cct()) {
    return;
  }

  const auto& conf = dpp.get_cct()->_conf;
  const auto switches = attachment::fdb_metadata_switches_for(conf);

  if (!attachment::fdb_metadata_requested(switches)) {
    return;
  }

  if (!owns_fdb_process_runtime) {
    ldpp_dout_fmt(&dpp, 0,
                  "SALad FDB metadata is disabled for embedded RGW because "
                  "its host does not own the process-global FDB runtime");
    return;
  }

#ifdef WITH_RADOSGW_FDB
  if (!switches.runtime && !switches.foundationdb_catalog &&
      !attachment::fdb_metadata_projection_enabled(switches)) {
    ldpp_dout_fmt(&dpp, 0,
                  "SALad FDB projections require the native metadata journal "
                  "and FDB projection");
    return;
  }

  const auto cluster_file =
    conf.get_val<std::string>("rgw_salad_fdb_cluster_file");
  integration::initialize_fdb_metadata_runtime(cluster_file);
  ldpp_dout_fmt(&dpp, 1,
                "SALad FDB metadata runtime initialized: cluster_file={}",
                std::empty(cluster_file) ? "<default>" : cluster_file);
#else
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata requested, but RGW was built "
                "without FoundationDB support");
#endif
 }
catch (const std::exception& e)
 {
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata runtime initialization failed: {}",
                e.what());
 }
catch (...)
 {
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata runtime initialization failed");
 }

void shutdown_metadata_runtime(const DoutPrefixProvider& dpp) noexcept
try
 {
#ifdef WITH_RADOSGW_FDB
  integration::shutdown_fdb_metadata_runtime();
#endif
 }
catch (const std::exception& e)
 {
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata runtime shutdown failed: {}", e.what());
 }
catch (...)
 {
  ldpp_dout_fmt(&dpp, 0,
                "SALad FDB metadata runtime shutdown failed");
 }

void shutdown_fdb_process_runtime(const DoutPrefixProvider& dpp) noexcept
try
 {
#ifdef WITH_RADOSGW_FDB
  shutdown_metadata_runtime(dpp);
  ceph::libfdb::shutdown_libfdb();
#endif
 }
catch (const std::exception& e)
 {
  ldpp_dout_fmt(&dpp, 0,
                "FoundationDB process runtime shutdown failed: {}",
                e.what());
 }
catch (...)
 {
  ldpp_dout_fmt(&dpp, 0,
                "FoundationDB process runtime shutdown failed");
 }

} // namespace rgw::salad
