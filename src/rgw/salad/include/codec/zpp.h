// SALAD record enrollment and field representations for Datum's zpp adapter.
// Keep RGW wire compatibility here; generic codec machinery belongs in Datum.

#ifndef RGW_SALAD_CODEC_ZPP_H
 #define RGW_SALAD_CODEC_ZPP_H

#include <datum/codec/zpp.h>

#include "model/data.h"

#include <chrono>
#include <concepts>
#include <optional>
#include <type_traits>

namespace ceph::salad::datum {

namespace data = rgw::salad::data;

template <>
struct binary_schema<data::owner_identity> final
 : checked_binary_schema<data::owner_identity,
    &data::owner_identity::id,
    &data::owner_identity::display_name>
{};

template <>
struct binary_schema<data::bucket_identity> final
 : checked_binary_schema<data::bucket_identity,
    &data::bucket_identity::tenant,
    &data::bucket_identity::name,
    &data::bucket_identity::instance>
{};

template <>
struct binary_schema<data::metadata_source_scope> final
 : checked_binary_schema<data::metadata_source_scope,
    &data::metadata_source_scope::cluster_fsid,
    &data::metadata_source_scope::zone_id>
{};

template <>
struct binary_schema<data::object_name> final
 : checked_binary_schema<data::object_name,
    &data::object_name::bucket,
    &data::object_name::name,
    &data::object_name::ns>
{};

template <>
struct binary_schema<data::object_identity> final
 : checked_binary_schema<data::object_identity,
    &data::object_identity::bucket,
    &data::object_identity::name,
    &data::object_identity::ns,
    &data::object_identity::instance>
{};

template <>
struct binary_schema<data::version_clock> final
 : checked_binary_schema<data::version_clock,
    &data::version_clock::pool,
    &data::version_clock::epoch>
{};

template <>
struct binary_schema<data::version_token> final
 : checked_binary_schema<data::version_token,
    &data::version_token::read_version,
    &data::version_token::write_version>
{};

template <>
struct binary_schema<data::storage_write_tags> final
 : checked_binary_schema<data::storage_write_tags,
    &data::storage_write_tags::object_tag,
    &data::storage_write_tags::tail_tag,
    &data::storage_write_tags::write_tag,
    &data::storage_write_tags::synthetic>
{};

template <>
struct binary_schema<data::object_storage_hints> final
 : checked_binary_schema<data::object_storage_hints,
    &data::object_storage_hints::atomic,
    &data::object_storage_hints::compressed,
    &data::object_storage_hints::has_head_data,
    &data::object_storage_hints::prefetch_head_data,
    &data::object_storage_hints::head_data_bytes>
{};

template <>
struct binary_schema<data::bucket_index_layout> final
 : checked_binary_schema<data::bucket_index_layout,
    &data::bucket_index_layout::kind,
    &data::bucket_index_layout::shards>
{};

template <>
struct binary_schema<data::object_listing_fields> final
 : checked_binary_schema<data::object_listing_fields,
    &data::object_listing_fields::category,
    &data::object_listing_fields::size,
    &data::object_listing_fields::accounted_size,
    &data::object_listing_fields::mtime,
    &data::object_listing_fields::owner,
    &data::object_listing_fields::etag,
    &data::object_listing_fields::content_type,
    &data::object_listing_fields::storage_class,
    &data::object_listing_fields::user_data,
    &data::object_listing_fields::appendable,
    &data::object_listing_fields::restore,
    &data::object_listing_fields::restore_expiry>
{};

template <>
struct binary_schema<data::object_version_record> final
 : checked_binary_schema<data::object_version_record,
    &data::object_version_record::object,
    &data::object_version_record::visibility,
    &data::object_version_record::kind,
    &data::object_version_record::exists,
    &data::object_version_record::listing,
    &data::object_version_record::epoch>
{};

template <>
struct binary_schema<data::object_storage_state> final
 : checked_binary_schema<data::object_storage_state,
    &data::object_storage_state::object,
    &data::object_storage_state::storage_version,
    &data::object_storage_state::version,
    &data::object_storage_state::tags,
    &data::object_storage_state::hints,
    &data::object_storage_state::source_zone,
    &data::object_storage_state::placement_group_version>
{};

template <>
struct binary_schema<data::object_attr> final
 : checked_binary_schema<data::object_attr,
    &data::object_attr::name,
    &data::object_attr::value>
{};

template <>
struct binary_schema<data::object_metadata_record> final
 : checked_binary_schema<data::object_metadata_record,
    &data::object_metadata_record::version,
    &data::object_metadata_record::storage,
    &data::object_metadata_record::attrs,
    &data::object_metadata_record::multipart_parts_count>
{};

template <>
struct binary_schema<data::object_current_pointer> final
 : checked_binary_schema<data::object_current_pointer,
    &data::object_current_pointer::object,
    &data::object_current_pointer::current_instance,
    &data::object_current_pointer::kind,
    &data::object_current_pointer::epoch>
{};

template <>
struct binary_schema<data::bucket_index_entry> final
 : checked_binary_schema<data::bucket_index_entry,
    &data::bucket_index_entry::object,
    &data::bucket_index_entry::epoch,
    &data::bucket_index_entry::exists,
    &data::bucket_index_entry::visibility,
    &data::bucket_index_entry::kind,
    &data::bucket_index_entry::common_prefix,
    &data::bucket_index_entry::listing>
{};

template <>
struct binary_schema<data::object_list_cursor> final
 : checked_binary_schema<data::object_list_cursor,
    &data::object_list_cursor::name,
    &data::object_list_cursor::instance,
    &data::object_list_cursor::exact_instance,
    &data::object_list_cursor::epoch>
{};

template <>
struct binary_schema<data::object_list_request> final
 : checked_binary_schema<data::object_list_request,
    &data::object_list_request::bucket,
    &data::object_list_request::prefix,
    &data::object_list_request::delimiter,
    &data::object_list_request::marker,
    &data::object_list_request::end_marker,
    &data::object_list_request::continuation,
    &data::object_list_request::start_after,
    &data::object_list_request::ns,
    &data::object_list_request::enforce_ns,
    &data::object_list_request::include_versions,
    &data::object_list_request::order,
    &data::object_list_request::limit>
{};

template <>
struct binary_schema<data::object_list_query> final
 : checked_binary_schema<data::object_list_query,
    &data::object_list_query::bucket,
    &data::object_list_query::prefix,
    &data::object_list_query::delimiter,
    &data::object_list_query::marker,
    &data::object_list_query::end_marker,
    &data::object_list_query::ns,
    &data::object_list_query::enforce_ns,
    &data::object_list_query::include_versions,
    &data::object_list_query::order,
    &data::object_list_query::limit>
{};

template <>
struct binary_schema<data::common_prefix> final
 : checked_binary_schema<data::common_prefix, &data::common_prefix::prefix>
{};

template <>
struct binary_schema<data::object_list_page> final
 : checked_binary_schema<data::object_list_page,
    &data::object_list_page::objects,
    &data::object_list_page::common_prefixes,
    &data::object_list_page::truncated,
    &data::object_list_page::next_marker>
{};

} // namespace ceph::salad::datum

namespace rgw::salad::data::detail {

template <typename ArchiveT, typename TimeT>
requires std::same_as<std::remove_cvref_t<TimeT>, object_time>
constexpr auto serialize_time(ArchiveT& archive, TimeT& value)
{
  if constexpr (std::remove_cvref_t<ArchiveT>::kind() == zpp::bits::kind::out) {
    const auto ns = value.time_since_epoch().count();
    return archive(ns);
  } else {
    std::int64_t ns = 0;

    if (auto result = archive(ns); zpp::bits::failure(result)) {
      return result;
    }

    value = object_time { std::chrono::nanoseconds { ns } };
    return zpp::bits::errc {};
  }
}

template <typename ArchiveT, typename OptionalT>
requires std::same_as<std::remove_cvref_t<OptionalT>,
                      std::optional<object_time>>
constexpr auto serialize_optional_time(ArchiveT& archive, OptionalT& value)
{
  if constexpr (std::remove_cvref_t<ArchiveT>::kind() == zpp::bits::kind::out) {
    const auto has_value = value.has_value();

    if (auto result = archive(has_value); zpp::bits::failure(result)) {
      return result;
    }

    if (!has_value) {
      return zpp::bits::errc {};
    }

    return serialize_time(archive, *value);
  } else {
    bool has_value = false;

    if (auto result = archive(has_value); zpp::bits::failure(result)) {
      return result;
    }

    if (!has_value) {
      value.reset();
      return zpp::bits::errc {};
    }

    object_time time;

    if (auto result = serialize_time(archive, time); zpp::bits::failure(result)) {
      return result;
    }

    value = time;
    return zpp::bits::errc {};
  }
}

} // namespace rgw::salad::data::detail

namespace ceph::salad::datum {

namespace data = rgw::salad::data;

template <>
struct binary_field_codec<data::object_time> final {
  static constexpr auto apply(auto& archive, auto& value)
  {
    return data::detail::serialize_time(archive, value);
  }
};

template <>
struct binary_field_codec<std::optional<data::object_time>> final {
  static constexpr auto apply(auto& archive, auto& value)
  {
    return data::detail::serialize_optional_time(archive, value);
  }
};

} // namespace ceph::salad::datum

namespace rgw::salad::data {

namespace datum = ceph::salad::datum;

template <typename ValueT>
requires datum::binary_record<ValueT>
auto serialize(const ValueT&)
  -> zpp::bits::members<datum::binary_member_count<ValueT>>;

template <typename ArchiveT, typename ValueT>
requires datum::binary_record<ValueT>
constexpr auto serialize(ArchiveT& archive, ValueT& value)
{
  using value_type = std::remove_cvref_t<ValueT>;
  using fields = typename datum::binary_schema<value_type>::fields;

  return datum::serialize_schema(archive, value, fields {});
}

} // namespace rgw::salad::data

#endif // RGW_SALAD_CODEC_ZPP_H
