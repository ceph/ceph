// RGW CLS: Borrowed client inputs and independent module write requests.
#ifndef CEPH_CLS_RGW_WRITE_DATUM_H
 #define CEPH_CLS_RGW_WRITE_DATUM_H

#include "cls/rgw/cls_rgw_types.h"

#include <cstdint>
#include <optional>

#include <list>
#include <string>
#include <string_view>
#include <vector>

namespace cls::rgw::write_datum {

struct prepare_request final
{
    ::cls_rgw_obj_key key;
    std::string tag;
    std::string locator;

    ::RGWModifyOp op = ::CLS_RGW_OP_UNKNOWN;
    bool log_op = false;
    std::uint16_t bilog_flags = 0;
    ::rgw_zone_set zones_trace;
    std::optional<::rgw_cls_salad_source_identity> salad_source;
    std::optional<::rgw::multipart::listing_descriptor> multipart;
    std::int64_t source_pool = -1;
    std::string source_namespace;
    // Profiles 16 (data) and 17 (OLH intent) require canonical completion support
    bool require_catalog_reply = false;
};

struct complete_request final
{
    ::cls_rgw_obj_key key;
    ::rgw_bucket_entry_ver ver;
    ::rgw_bucket_dir_entry_meta meta;
    std::vector<::cls_rgw_obj_key> remove_objs;

    std::string op_tag;
    std::string locator;
    ::rgw_zone_set zones_trace;

    ::RGWModifyOp op = ::CLS_RGW_OP_ADD;
    bool log_op = false;
    std::uint16_t bilog_flags = 0;
    std::optional<::rgw_cls_salad_outbox_entry> salad_outbox;
    std::optional<::rgw::multipart::listing_descriptor> multipart;
    std::string creation_tag;
    bool source_fenced = false;
    std::optional<std::string> source_namespace;
    bool catalog_reply = false;
};

// Inputs are borrowed only while encoding; the returned message owns its bytes.
struct complete_view final
{
    ::RGWModifyOp operation;
    std::string_view operation_tag;
    std::string_view locator;

    const ::cls_rgw_obj_key& key;
    const ::rgw_bucket_entry_ver& version;
    const ::rgw_bucket_dir_entry_meta& metadata;
    const std::list<::cls_rgw_obj_key> *removed_keys = nullptr;
    const ::rgw_zone_set *zones_trace = nullptr;

    bool log = false;
    std::uint16_t bilog_flags = 0;
    const ::rgw_cls_salad_outbox_entry *salad_outbox = nullptr;
    const ::rgw::multipart::listing_descriptor *multipart = nullptr;
    std::string_view creation_tag {};
    bool source_fenced = false;
    std::optional<std::string_view> source_namespace;
    bool catalog_reply = false;
};

struct link_view final
{
    const cls_rgw_obj_key& key;
    const ceph::buffer::list& olh_tag;
    std::string_view operation_tag;
    const rgw_bucket_dir_entry_meta *metadata = nullptr;
    const rgw_zone_set& zones_trace;

    std::uint64_t olh_epoch = 0;
    ceph::real_time unmodified_since {};

    bool delete_marker = false;
    bool high_precision_time = false;
    bool log = false;
    const rgw_cls_salad_outbox_entry *salad_outbox = nullptr;

    bool catalog_reply = false;
};

// Publish the complete candidate and input cursor together after validation.
void decode(prepare_request& value, ::ceph::buffer::list::const_iterator& input);
void decode(complete_request& value, ::ceph::buffer::list::const_iterator& input);

::ceph::buffer::list encode_prepare(
    ::RGWModifyOp operation, std::string_view tag, const ::cls_rgw_obj_key& key,
    std::string_view locator, const std::optional<::rgw_cls_salad_source_identity>& salad_source,
    const std::optional<::rgw::multipart::listing_descriptor>& multipart,
    std::int64_t source_pool = -1, std::string_view source_namespace = {},
    bool require_catalog_reply = false);
ceph::buffer::list encode_prepare(
    RGWModifyOp operation, std::string_view tag, const cls_rgw_obj_key& key,
    std::string_view locator, const rgw_cls_salad_source_identity *salad_source,
    const std::optional<::rgw::multipart::listing_descriptor>& multipart,
    std::int64_t source_pool = -1, std::string_view source_namespace = {},
    bool require_catalog_reply = false);
::ceph::buffer::list encode(const complete_view& value);
ceph::buffer::list encode_store_pg_ver(std::string_view attr, bool return_version);
ceph::buffer::list encode(const link_view& value);
ceph::buffer::list encode_unlink(
    const cls_rgw_obj_key& key, std::string_view operation_tag, std::string_view tag,
    std::uint64_t epoch, bool log, std::uint16_t flags, const rgw_zone_set& zones,
    const rgw_cls_salad_outbox_entry *salad_outbox = nullptr, bool catalog_reply = false);

} // cls::rgw::write_datum

#endif // CEPH_CLS_RGW_WRITE_DATUM_H
