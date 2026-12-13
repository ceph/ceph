// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_CATALOG_AUTHORITY_H
 #define RGW_SALAD_RENDER_CATALOG_AUTHORITY_H

#include "operation/catalog_authority.h"
#include "operation/catalog_authority_status.h"
#include "operation/catalog_mutation.h"
#include "render/metadata_source_cut.h"

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::catalog_store_id> final
 : reflected_display_schema<^^op::catalog_store_id, 1>
{};

template <>
struct display_schema<op::catalog_authority_generation> final
 : reflected_display_schema<^^op::catalog_authority_generation, 1>
{};

template <>
struct display_schema<op::catalog_transition_identity> final
 : reflected_display_schema<^^op::catalog_transition_identity, 1>
{};

template <>
struct display_schema<op::catalog_execution_epoch> final
 : reflected_display_schema<^^op::catalog_execution_epoch, 1>
{};

template <>
struct display_schema<op::catalog_revision> final
 : reflected_display_schema<^^op::catalog_revision, 1>
{};

template <>
struct display_schema<op::catalog_authority_transition> final
 : reflected_display_schema<^^op::catalog_authority_transition, 5>
{};

template <>
struct display_schema<op::prepared_catalog_generation> final
 : reflected_display_schema<^^op::prepared_catalog_generation, 5>
{};

template <op::catalog_store StoreT>
struct display_schema<op::catalog_backend_generation<StoreT>> final
 : reflected_display_schema<^^op::catalog_backend_generation<StoreT>, 2>
{};

template <>
struct display_schema<op::stable_catalog_authority> final
 : reflected_display_schema<^^op::stable_catalog_authority, 3>
{};

template <>
struct display_schema<op::copying_catalog_authority> final
 : reflected_display_schema<^^op::copying_catalog_authority, 2>
{};

template <>
struct display_schema<op::fenced_catalog_authority> final
 : reflected_display_schema<^^op::fenced_catalog_authority, 2>
{};

template <>
struct display_schema<op::activating_catalog_authority> final
 : reflected_display_schema<^^op::activating_catalog_authority, 2>
{};

template <>
struct display_schema<op::quarantined_catalog_authority> final
 : reflected_display_schema<^^op::quarantined_catalog_authority, 2>
{};

template <>
struct display_schema<op::catalog_authority_record> final
 : reflected_display_schema<^^op::catalog_authority_record, 2>
{};

template <op::catalog_store StoreT>
struct display_schema<op::catalog_authority_binding<StoreT>> final
 : reflected_display_schema<^^op::catalog_authority_binding<StoreT>, 1>
{};

template <>
struct display_schema<op::catalog_operation_binding> final
 : reflected_display_schema<^^op::catalog_operation_binding, 2>
{};

template <>
struct display_schema<op::catalog_binding_hint> final
 : reflected_display_schema<^^op::catalog_binding_hint, 3>
{};

template <>
struct display_schema<op::catalog_mutation_progress> final
 : reflected_display_schema<^^op::catalog_mutation_progress, 2>
{};

template <>
struct display_schema<op::catalog_authority_status> final
 : reflected_display_schema<^^op::catalog_authority_status, 9>
{};

template <>
struct enum_schema<op::catalog_authority_phase> final
 : reflected_enum_schema<op::catalog_authority_phase>
{};

template <>
struct enum_schema<op::catalog_binding_failure> final
 : reflected_enum_schema<op::catalog_binding_failure>
{};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_CATALOG_AUTHORITY_H
