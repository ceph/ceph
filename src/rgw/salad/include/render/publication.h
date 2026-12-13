#ifndef CEPH_RGW_SALAD_RENDER_PUBLICATION_H
 #define CEPH_RGW_SALAD_RENDER_PUBLICATION_H

#include "operation/publication.h"
#include "operation/erase_batch.h"
#include "render/payload.h"

namespace ceph::salad::datum::render {

namespace pub = rgw::salad::publication;
namespace payload = rgw::salad::payload;

template <>
struct display_schema<pub::descriptor> final
{
  static constexpr std::string_view name = "direct_catalog";

  static constexpr auto fields = std::tuple {
    field<&pub::descriptor::generation>("generation"), field<&pub::descriptor::pool>("pool"),
    field<&pub::descriptor::ns>("namespace")};
};

template <>
struct display_schema<pub::receipt> final
{
  static constexpr std::string_view name = "publication_receipt";

  static constexpr auto fields = std::tuple {
    field<&pub::receipt::fingerprint>("fingerprint"), field<&pub::receipt::status>("status"),
    field<&pub::receipt::revision>("revision")};
};

template <>
struct display_schema<pub::reply> final
{
  static constexpr std::string_view name = "publication_reply";

  static constexpr auto fields = std::tuple {
    field<&pub::reply::status>("status"), field<&pub::reply::revision>("revision"),
    field<&pub::reply::replayed>("replayed"), field<&pub::reply::fresh>("fresh")};
};

template <>
struct display_schema<pub::claim_reply> final
{
  static constexpr std::string_view name = "collection_reply";

  static constexpr auto fields = std::tuple {
    field<&pub::claim_reply::status>("status"), field<&pub::claim_reply::observed>("ownership")};
};

template <>
struct display_schema<pub::replacement> final
{
  static constexpr std::string_view name = "direct_replacement";

  static constexpr auto fields = std::tuple {
    field<[](const pub::replacement& value) { return value.listing.size; }>("size"),
    field<&pub::replacement::body>("body"),
    field<[](const pub::replacement& value) { return value.metadata.size(); }>("metadata_bytes")};
};

template <>
struct display_schema<pub::wire_request> final
{
  static constexpr std::string_view name = "publication_request";

  static constexpr auto fields = std::tuple {
    field<[](const pub::wire_request& value) { return value.mutation.generation; }>("generation"),
    field<[](const pub::wire_request& value) -> const std::string& {
      return value.mutation.token;
    }>("token"),
    field<[](const pub::wire_request& value) { return value.mutation.commands.size(); }>("commands"),
    field<&pub::wire_request::creation_version>("creation_version")};
};

template <>
struct display_schema<pub::metadata_update> final
{
  static constexpr std::string_view name = "metadata_update";

  static constexpr auto fields = std::tuple {
    field<&pub::metadata_update::generation>("generation"),
    field<&pub::metadata_update::token>("token"), field<&pub::metadata_update::name>("name"),
    field<&pub::metadata_update::expected_revision>("expected_revision"),
    field<[](const pub::metadata_update& value) { return value.metadata.size(); }>("metadata_bytes")};
};

template <>
struct display_schema<pub::prepared_metadata> final
{
  static constexpr std::string_view name = "prepared_metadata";

  static constexpr auto fields = std::tuple {
    field<[](const pub::prepared_metadata& value) -> const pub::metadata_update& {
      return value.request();
    }>("request")};
};

template <>
struct display_schema<pub::prepared> final
{
  static constexpr std::string_view name = "prepared_publication";

  static constexpr auto fields = std::tuple {
    field<[](const pub::prepared& value) { return value.request().generation; }>("generation"),
    field<[](const pub::prepared& value) -> const std::string& {
      return value.request().token;
    }>("token"),
    field<[](const pub::prepared& value) -> const std::optional<payload::intent>& {
      return value.intent();
    }>("intent")};
};


template <>
struct display_schema<pub::erase_command> final
{
  static constexpr std::string_view name = "erase_command";
  static constexpr auto fields = std::tuple {
    field<&pub::erase_command::name>("name"),
    field<&pub::erase_command::expected_revision>("expected_revision")};
};

template <>
struct display_schema<pub::erase_batch> final
{
  static constexpr std::string_view name = "erase_batch";
  static constexpr auto fields = std::tuple {
    field<&pub::erase_batch::generation>("generation"), field<&pub::erase_batch::token>("token"),
    field<[](const pub::erase_batch& value) { return value.commands.size(); }>("commands")};
};

template <>
struct display_schema<pub::erase_reply> final
{
  static constexpr std::string_view name = "erase_reply";
  static constexpr auto fields = std::tuple {
    field<&pub::erase_reply::count>("count"), field<&pub::erase_reply::conflicts>("conflicts"),
    field<&pub::erase_reply::exhausted>("exhausted"), field<&pub::erase_reply::corrupt>("corrupt"),
    field<&pub::erase_reply::erased_bytes>("erased_bytes"),
    field<&pub::erase_reply::replayed>("replayed")};
};

template <>
struct display_schema<pub::erase_receipt> final
{
  static constexpr std::string_view name = "erase_receipt";
  static constexpr auto fields = std::tuple {
    field<&pub::erase_receipt::fingerprint>("fingerprint"),
    field<&pub::erase_receipt::result>("result")};
};

template <>
struct display_schema<pub::prepared_erase> final
{
  static constexpr std::string_view name = "prepared_erase";
  static constexpr auto fields = std::tuple {
    field<[](const pub::prepared_erase& value) -> const pub::erase_batch& {
      return value.request();
    }>("request")};
};

template <>
struct display_schema<pub::erase_transaction> final
{
  static constexpr std::string_view name = "erase_transaction";
  static constexpr auto fields = std::tuple {
    field<&pub::erase_transaction::result>("result"),
    field<[](const pub::erase_transaction& value) { return value.controls.size(); }>("controls"),
    field<[](const pub::erase_transaction& value) { return value.erasures.size(); }>("erasures"),
    field<&pub::erase_transaction::stats_delta>("stats_delta")};
};

} // ceph::salad::datum::render

#endif // CEPH_RGW_SALAD_RENDER_PUBLICATION_H
