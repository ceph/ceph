#ifndef CEPH_RGW_SALAD_RENDER_PAYLOAD_H
 #define CEPH_RGW_SALAD_RENDER_PAYLOAD_H

#include "model/payload.h"
#include <datum/render/fmt.h>

namespace ceph::salad::datum::render {

namespace p = rgw::salad::payload;

template <>
struct display_schema<p::reference> final
{
  static constexpr std::string_view name = "payload_reference";

  static constexpr auto fields = std::tuple {
    field<&p::reference::pool>("pool"), field<&p::reference::ns>("namespace"),
    field<&p::reference::object>("object"), field<&p::reference::size>("size"),
    field<&p::reference::digest>("digest")};
};

template <>
struct display_schema<p::intent> final
{
  static constexpr std::string_view name = "payload_intent";

  static constexpr auto fields = std::tuple {
    field<&p::intent::generation>("generation"), field<&p::intent::token>("token"),
    field<&p::intent::name>("name"), field<&p::intent::fingerprint>("fingerprint"),
    field<&p::intent::body>("body")};
};

template <>
struct display_schema<p::ownership> final
{
  static constexpr std::string_view name = "payload_ownership";

  static constexpr auto fields = std::tuple {
    field<&p::ownership::phase>("phase"),
    field<&p::ownership::creator_quiescent>("creator_quiescent"),
    field<&p::ownership::revision>("revision")};
};

template <>
struct display_schema<p::creation_receipt> final
{
  static constexpr std::string_view name = "payload_creation";

  static constexpr auto fields = std::tuple {
    field<&p::creation_receipt::body>("body"), field<&p::creation_receipt::version>("version")};
};

template <>
struct display_schema<p::collection_claim> final
{
  static constexpr std::string_view name = "payload_claim";

  static constexpr auto fields = std::tuple {
    field<&p::collection_claim::request>("request"),
    field<&p::collection_claim::observed>("observed")};
};

template <>
struct display_schema<p::prepared_body> final
{
  static constexpr std::string_view name = "prepared_payload";

  static constexpr auto fields = std::tuple {
    field<[](const p::prepared_body& value) -> const p::reference& {
      return value.description();
    }>("reference")};
};

template <>
struct enum_schema<p::state> final
{
  static constexpr std::string_view name(const p::state value)
  {
    switch (value) {
    case p::state::prepared: return "prepared";
    case p::state::live: return "live";
    case p::state::retired: return "retired";
    case p::state::claimed: return "claimed";
    }

    return "unknown_payload_state";
  }

};

template <>
struct enum_schema<p::preparation> final
{
  static constexpr std::string_view name(const p::preparation value)
  {
    switch (value) {
    case p::preparation::fresh: return "fresh";
    case p::preparation::existing: return "existing";
    }

    return "unknown_payload_preparation";
  }

};

} // ceph::salad::datum::render

#endif // CEPH_RGW_SALAD_RENDER_PAYLOAD_H
