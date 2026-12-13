// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_RENDER_INDEX_MUTATION_H
 #define RGW_SALAD_RENDER_INDEX_MUTATION_H

#include "operation/index_mutation.h"
#include <datum/render/fmt.h>

namespace ceph::salad::datum::render {

namespace op = rgw::salad::operation;

template <>
struct display_schema<op::index_mutation_view> final
{
  static constexpr std::string_view name = "index_mutation_view";
  static constexpr auto fields = std::tuple {
    field<&op::index_mutation_view::generation>("generation"),
    field<&op::index_mutation_view::expected_revision>("expected_revision"),
    field<&op::index_mutation_view::name>("name"),
    field<&op::index_mutation_view::present>("present"),
    field<&op::index_mutation_view::size>("size"),
    field<&op::index_mutation_view::accounted_size>("accounted_size")};
};

template <>
struct display_schema<op::index_observation_view> final
{
  static constexpr std::string_view name = "index_observation_view";
  static constexpr auto fields = std::tuple {
    field<&op::index_observation_view::revision>("revision"),
    field<&op::index_observation_view::generation>("generation"),
    field<&op::index_observation_view::present>("present"),
    field<&op::index_observation_view::size>("size"),
    field<&op::index_observation_view::accounted_size>("accounted_size")};
};

template <>
struct display_schema<op::index_mutation_plan> final
{
  static constexpr std::string_view name = "index_mutation_plan";
  static constexpr auto fields = std::tuple {
    field<&op::index_mutation_plan::revision>("revision"),
    field<&op::index_mutation_plan::entries_delta>("entries_delta"),
    field<&op::index_mutation_plan::size_delta>("size_delta"),
    field<&op::index_mutation_plan::accounted_size_delta>("accounted_size_delta")};
};

template <>
struct enum_schema<op::index_mutation_error> final
{
  static constexpr std::string_view name(const op::index_mutation_error error)
  {
    switch (error) {
    case op::index_mutation_error::invalid_request:
      return "invalid_request";
    case op::index_mutation_error::stale_generation:
      return "stale_generation";
    case op::index_mutation_error::revision_conflict:
      return "revision_conflict";
    case op::index_mutation_error::revision_exhausted:
      return "revision_exhausted";
    case op::index_mutation_error::inconsistent_state:
      return "inconsistent_state";
    }
    return "unknown_index_mutation_error";
  }

};

} // namespace ceph::salad::datum::render

#endif // RGW_SALAD_RENDER_INDEX_MUTATION_H
