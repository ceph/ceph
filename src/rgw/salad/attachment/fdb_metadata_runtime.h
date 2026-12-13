// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_FDB_METADATA_RUNTIME_H
 #define RGW_SALAD_ATTACHMENT_FDB_METADATA_RUNTIME_H

class DoutPrefixProvider;

namespace rgw::salad {

// Optional FoundationDB metadata component setup and teardown:
void initialize_metadata_runtime(const DoutPrefixProvider& dpp,
                                 bool owns_fdb_process_runtime) noexcept;
void shutdown_metadata_runtime(const DoutPrefixProvider& dpp) noexcept;

// The standalone process owner performs terminal FoundationDB shutdown:
void shutdown_fdb_process_runtime(const DoutPrefixProvider& dpp) noexcept;

} // namespace rgw::salad

#endif
