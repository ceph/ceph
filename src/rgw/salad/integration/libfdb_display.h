// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_INTEGRATION_LIBFDB_DISPLAY_H
 #define RGW_SALAD_INTEGRATION_LIBFDB_DISPLAY_H

#include "salad/integration/libfdb_catalog_mutation.h"
#include "render/catalog_authority.h"
#include "render/metadata_continuous_convergence.h"

namespace ceph::salad::datum::render {

namespace fdb = rgw::salad::integration;

template <>
struct display_schema<fdb::libfdb_metadata_projection_schema> final
 : reflected_display_schema<^^fdb::libfdb_metadata_projection_schema, 4>
{};

template <>
struct display_schema<fdb::libfdb_metadata_projection_proof_header> final
 : reflected_display_schema<^^fdb::libfdb_metadata_projection_proof_header, 17>
{};

template <>
struct display_schema<fdb::libfdb_metadata_projection_partition_proof> final
 : reflected_display_schema<^^fdb::libfdb_metadata_projection_partition_proof, 3>
{};

template <>
struct display_schema<fdb::libfdb_metadata_projection_state> final
 : reflected_display_schema<^^fdb::libfdb_metadata_projection_state, 15>
{};

template <>
struct display_schema<fdb::libfdb_active_metadata_projection> final
 : reflected_display_schema<^^fdb::libfdb_active_metadata_projection, 3>
{};

template <>
struct display_schema<fdb::libfdb_catalog_mutation_receipt> final
 : reflected_display_schema<^^fdb::libfdb_catalog_mutation_receipt, 3>
{};

template <>
struct enum_schema<fdb::libfdb_metadata_projection_phase> final
 : reflected_enum_schema<fdb::libfdb_metadata_projection_phase>
{};

template <>
struct enum_schema<fdb::libfdb_metadata_projection_page_kind> final
 : reflected_enum_schema<fdb::libfdb_metadata_projection_page_kind>
{};

template <>
struct enum_schema<fdb::libfdb_metadata_projection_family> final
 : reflected_enum_schema<fdb::libfdb_metadata_projection_family>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_INTEGRATION_LIBFDB_DISPLAY_H
