#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_PUBLICATION_SCHEMA_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_PUBLICATION_SCHEMA_H

#include "codec/publication.h"
#include "index_mutation_wire.h"
#include "operation/object_listing.h"

namespace ceph::salad::datum {

namespace pub = rgw::salad::publication;
namespace op = rgw::salad::operation;

template <>
struct binary_schema<pub::descriptor> final
 : checked_binary_schema<pub::descriptor, &pub::descriptor::generation,
    &pub::descriptor::pool, &pub::descriptor::ns>
{};

template <>
struct binary_schema<pub::receipt> final
 : checked_binary_schema<pub::receipt, &pub::receipt::fingerprint,
    &pub::receipt::status, &pub::receipt::revision>
{};

template <>
struct binary_schema<pub::reply> final
 : checked_binary_schema<pub::reply, &pub::reply::status, &pub::reply::revision,
    &pub::reply::replayed, &pub::reply::fresh>
{};

template <>
struct binary_schema<pub::wire_request> final
 : checked_binary_schema<pub::wire_request, &pub::wire_request::mutation,
    &pub::wire_request::creation_version>
{};

template <>
struct binary_schema<pub::listing_request> final
 : checked_binary_schema<pub::listing_request, &pub::listing_request::catalog,
    &pub::listing_request::query>
{};

template <>
struct binary_schema<pub::metadata_update> final
 : checked_binary_schema<pub::metadata_update, &pub::metadata_update::generation,
    &pub::metadata_update::token, &pub::metadata_update::name,
    &pub::metadata_update::expected_revision, &pub::metadata_update::metadata>
{};

template <>
struct binary_schema<pub::erase_command> final
 : checked_binary_schema<pub::erase_command, &pub::erase_command::name,
    &pub::erase_command::expected_revision>
{};

template <>
struct binary_schema<pub::erase_batch> final
 : checked_binary_schema<pub::erase_batch, &pub::erase_batch::generation,
    &pub::erase_batch::token, &pub::erase_batch::commands>
{};

template <>
struct binary_schema<pub::erase_reply> final
 : checked_binary_schema<pub::erase_reply, &pub::erase_reply::count,
    &pub::erase_reply::conflicts, &pub::erase_reply::exhausted, &pub::erase_reply::corrupt,
    &pub::erase_reply::erased_bytes, &pub::erase_reply::replayed>
{};

template <>
struct binary_schema<pub::erase_receipt> final
 : checked_binary_schema<pub::erase_receipt, &pub::erase_receipt::fingerprint,
    &pub::erase_receipt::result>
{};

template <>
struct binary_schema<pub::retired_catalog> final
 : checked_binary_schema<pub::retired_catalog, &pub::retired_catalog::catalog>
{};

template <>
struct binary_schema<op::object_listing_row> final
 : checked_binary_schema<op::object_listing_row,
    &op::object_listing_row::name,
    &op::object_listing_row::instance,
    &op::object_listing_row::etag,
    &op::object_listing_row::storage_class,
    &op::object_listing_row::owner,
    &op::object_listing_row::restore_expiry,
    &op::object_listing_row::mtime,
    &op::object_listing_row::size,
    &op::object_listing_row::visibility,
    &op::object_listing_row::kind,
    &op::object_listing_row::restore,
    &op::object_listing_row::appendable>
{};

template <>
struct binary_schema<op::object_listing_page> final
 : checked_binary_schema<op::object_listing_page,
    &op::object_listing_page::bucket,
    &op::object_listing_page::rows,
    &op::object_listing_page::common_prefixes,
    &op::object_listing_page::next_marker,
    &op::object_listing_page::truncated>
{};

} // ceph::salad::datum

namespace rgw::salad::publication {

namespace datum = ceph::salad::datum;

template <typename T>
requires wire_value<T> or std::same_as<T, erase_command>
auto serialize(const T&) -> zpp::bits::members<[] {
  if constexpr (std::same_as<T, claim_reply>) { return 4uz; }
  if constexpr (!std::same_as<T, claim_reply>) { return datum::binary_member_count<T>; }
}()>;

template <typename Archive, typename T>
requires wire_value<std::remove_cvref_t<T>> or std::same_as<std::remove_cvref_t<T>, erase_command>
auto serialize(Archive& archive, T& value)
{
  if constexpr (std::same_as<std::remove_cvref_t<T>, claim_reply>) {
    return archive(value.status, value.observed.phase,
      value.observed.creator_quiescent, value.observed.revision);
  }
  if constexpr (!std::same_as<std::remove_cvref_t<T>, claim_reply>) {
    return datum::serialize_schema(archive, value,
      typename datum::binary_schema<std::remove_cvref_t<T>>::fields {});
  }
}

} // namespace rgw::salad::publication

namespace rgw::salad::operation {

template <typename T>
requires std::same_as<T, object_listing_row> or std::same_as<T, object_listing_page>
auto serialize(const T&) -> zpp::bits::members<ceph::salad::datum::binary_member_count<T>>;

template <typename Archive, typename T>
requires std::same_as<std::remove_cvref_t<T>, object_listing_row> or
         std::same_as<std::remove_cvref_t<T>, object_listing_page>
auto serialize(Archive& archive, T& value)
{
  namespace datum = ceph::salad::datum;

  return datum::serialize_schema(archive, value,
    typename datum::binary_schema<std::remove_cvref_t<T>>::fields {});
}

} // namespace rgw::salad::operation

#endif // CEPH_RGW_SALAD_IMPLEMENTATION_PUBLICATION_SCHEMA_H
