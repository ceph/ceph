// RGW CLS: Native write profiles borrowed from the separate CLS Datum bindings.
// SALAD extends the existing profiles with its source and multipart recovery fields.
#include "write.h"
#include "rgw/datum/adapters/rgw/key.h"

namespace cls::rgw::write_datum {

namespace {

namespace schema = ceph::salad::datum;
using ::ceph::datum_wire::decode_record;
using ::ceph::datum_wire::reader;
using ::ceph::datum_wire::encode_frame;
using key = ::cls_rgw_obj_key;

constexpr auto key_fields = schema::binary_fields<&key::name, &key::instance> {};

struct prepare_prefix final
{
    std::uint8_t operation;
    std::string_view tag;
    std::string_view locator;

    std::uint8_t log;
};

struct complete_prefix final
{
    std::uint8_t operation;
    std::uint64_t epoch;
};

} // anonymous namespace

void decode(prepare_request& value, ::ceph::buffer::list::const_iterator& input)
{
    decode_record<17, 3>(value, input, [](auto& fields, auto& candidate, const std::uint8_t version) {
        candidate.op = static_cast<::RGWModifyOp>(fields.template scalar<std::uint8_t>());
        if (version < 5) {
            fields.text(candidate.key.name);
        }
        fields.text(candidate.tag);
        if (version >= 2) {
            fields.text(candidate.locator);
        }
        if (version >= 4) {
            candidate.log_op = 0 != fields.template scalar<std::uint8_t>();
        }
        if (version >= 5) {
            ::rgw::datum_wire::decode_key(key_fields, fields, candidate.key);
        }
        if (version >= 6) {
            candidate.bilog_flags = fields.template scalar<std::uint16_t>();
        }
        if (version >= 7) {
            fields.native(candidate.zones_trace);
        }
        if (version >= 8) {
            fields.native(candidate.salad_source);
        }
        if (version >= 9) {
            fields.native(candidate.multipart);
        }
        if (version >= 13) {
            fields.native(candidate.source_pool);
            fields.text(candidate.source_namespace);
        }
        candidate.require_catalog_reply = version >= 16;
    });
}

void decode(complete_request& value, ::ceph::buffer::list::const_iterator& input)
{
    decode_record<15, 3>(value, input, [](auto& fields, auto& candidate, const std::uint8_t version) {
        candidate.op = static_cast<::RGWModifyOp>(fields.template scalar<std::uint8_t>());
        if (version < 7) {
            fields.text(candidate.key.name);
        }
        candidate.ver.epoch = fields.template scalar<std::uint64_t>();
        fields.native(candidate.meta);
        fields.text(candidate.op_tag);
        if (version >= 2) {
            fields.text(candidate.locator);
        }
        const bool names_only = version >= 4 && version < 7;
        const auto count = names_only ? fields.template sequence_size<sizeof(std::uint32_t)>()
            : fields.template sequence_size<::rgw::datum_wire::minimum_key_size>();
        candidate.remove_objs.reserve(count);
        for (std::uint32_t i = 0; i < count; ++i) {
            auto& removed = candidate.remove_objs.emplace_back();
            if (names_only) {
                fields.text(removed.name);
            }
            if (!names_only) {
                ::rgw::datum_wire::decode_key(key_fields, fields, removed);
            }
        }
        if (version >= 5) {
            fields.native(candidate.ver);
        }
        if (version < 5) {
            candidate.ver.pool = -1;
        }
        if (version >= 6) {
            candidate.log_op = 0 != fields.template scalar<std::uint8_t>();
        }
        if (version >= 7) {
            ::rgw::datum_wire::decode_key(key_fields, fields, candidate.key);
        }
        if (version >= 8) {
            candidate.bilog_flags = fields.template scalar<std::uint16_t>();
        }
        if (version >= 9) {
            fields.native(candidate.zones_trace);
        }
        if (version >= 10) {
            fields.native(candidate.salad_outbox);
        }
        if (version >= 11) {
            fields.native(candidate.multipart);
        }
        if (version >= 12) {
            fields.text(candidate.creation_tag);
        }
        if (version >= 13) {
            candidate.source_fenced = 0 != fields.template scalar<std::uint8_t>();
        }
        if (version >= 14) {
            fields.native(candidate.source_namespace);
        }
        if (version >= 15) {
            candidate.catalog_reply = 0 != fields.template scalar<std::uint8_t>();
        }
    });
}

::ceph::buffer::list encode_prepare(
    const ::RGWModifyOp operation, const std::string_view tag, const ::cls_rgw_obj_key& key,
    const std::string_view locator,
    const std::optional<::rgw_cls_salad_source_identity>& salad_source,
    const std::optional<::rgw::multipart::listing_descriptor>& multipart,
    const std::int64_t source_pool, const std::string_view source_namespace,
    const bool require_catalog_reply)
{
    return encode_prepare(operation, tag, key, locator, salad_source ? &*salad_source : nullptr,
                          multipart, source_pool, source_namespace, require_catalog_reply);
}

ceph::buffer::list encode_prepare(
    const RGWModifyOp operation, const std::string_view tag, const cls_rgw_obj_key& key,
    const std::string_view locator, const rgw_cls_salad_source_identity *salad_source,
    const std::optional<::rgw::multipart::listing_descriptor>& multipart,
    const std::int64_t source_pool, const std::string_view source_namespace,
    const bool require_catalog_reply)
{
    const bool observer = ::CLS_RGW_OP_OBSERVE == operation;
    const bool creation = ::CLS_RGW_OP_CREATE == operation;
    const bool retirement = ::CLS_RGW_OP_RETIRE == operation;
    const bool initialization = ::CLS_RGW_OP_INITIALIZE == operation;
    const bool scoped_retirement = retirement && 0 <= source_pool;
    const bool scoped_observer = observer && 0 <= source_pool;
    const bool olh_intent = require_catalog_reply &&
        (CLS_RGW_OP_LINK_OLH == operation || CLS_RGW_OP_LINK_OLH_DM == operation ||
         CLS_RGW_OP_UNLINK_INSTANCE == operation);
    const auto version = olh_intent ? 17 : require_catalog_reply ? 16 : scoped_observer ? 15 :
        scoped_retirement ? 14 : initialization ? 13 :
      retirement ? 12 : creation ? 11 : observer ? 10 :
        multipart ? 9 : salad_source ? 8 : 7;
    const auto compatible = olh_intent ? 17 : require_catalog_reply ? 16 : scoped_observer ? 15 :
        scoped_retirement ? 14 : initialization ? 13 :
        retirement ? 12 : creation ? 11 : observer ? 10 : multipart ? 9 : 5;
    return encode_frame(version, compatible, [&](auto& archive) {
        using prefix = prepare_prefix;

        archive.fields(schema::binary_fields<&prefix::operation, &prefix::tag,
                       &prefix::locator, &prefix::log> {},
                       prefix {static_cast<std::uint8_t>(operation), tag, locator, 0});
        ::rgw::datum_wire::encode_key(archive, key.name, key.instance);
        archive.scalar(std::uint16_t {0});
        archive.scalar(std::uint32_t {0}); // Empty compatibility zone set.
        if (version >= 8) {
            archive.scalar(static_cast<std::uint8_t>(nullptr != salad_source));
            if (salad_source) {
                archive.native(*salad_source);
            }
        }
        if (version >= 9) {
            archive.native(multipart);
        }
        if (version >= 13) {
            archive.native(source_pool);
            archive.text(source_namespace);
        }
    });
}

::ceph::buffer::list encode(const complete_view& value)
{
    const std::list<::cls_rgw_obj_key> empty_keys;
    const ::rgw_zone_set empty_zones;
    const auto version = value.catalog_reply ? 15 : value.source_namespace ? 14 :
        value.source_fenced ? 13 : !value.creation_tag.empty() ? 12 :
        value.multipart ? 11 : value.salad_outbox ? 10 : 9;
    const auto compatible = value.catalog_reply ? 15 : value.source_namespace ? 14 :
        value.source_fenced ? 13 : !value.creation_tag.empty() ? 12 :
        value.multipart ? 11 : 7;

    return encode_frame(version, compatible, [&](auto& archive) {
        using prefix = complete_prefix;

        archive.fields(schema::binary_fields<&prefix::operation, &prefix::epoch> {},
                       prefix {static_cast<std::uint8_t>(value.operation), value.version.epoch});
        archive.native(value.metadata);
        archive.text(value.operation_tag);
        archive.text(value.locator);
        archive.native(value.removed_keys ? *value.removed_keys : empty_keys);
        archive.native(value.version);
        archive.scalar(static_cast<std::uint8_t>(value.log));
        ::rgw::datum_wire::encode_key(archive, value.key.name, value.key.instance);
        archive.scalar(value.bilog_flags);
        archive.native(value.zones_trace ? *value.zones_trace : empty_zones);
        if (version >= 10) {
            archive.scalar(static_cast<std::uint8_t>(nullptr != value.salad_outbox));
            if (value.salad_outbox) {
                archive.native(*value.salad_outbox);
            }
        }
        if (version >= 11) {
            archive.scalar(static_cast<std::uint8_t>(nullptr != value.multipart));
            if (value.multipart) {
                archive.native(*value.multipart);
            }
        }
        if (version >= 12) {
            archive.text(value.creation_tag);
        }
        if (version >= 13) {
            archive.scalar(static_cast<std::uint8_t>(value.source_fenced));
        }
        if (version >= 14) {
            archive.scalar(static_cast<std::uint8_t>(value.source_namespace.has_value()));
            if (value.source_namespace) {
                archive.text(*value.source_namespace);
            }
        }
        if (version >= 15) {
            archive.scalar(static_cast<std::uint8_t>(value.catalog_reply));
        }
    });
}

ceph::buffer::list encode(const link_view& value)
{
    const rgw_bucket_dir_entry_meta empty_metadata;

    return encode_frame(value.catalog_reply ? 7 : value.salad_outbox ? 6 : 5,
                        value.catalog_reply ? 7 : 1, [&](auto& archive) {
        ::rgw::datum_wire::encode_key(archive, value.key.name, value.key.instance);
        archive.text(value.olh_tag);
        archive.scalar(static_cast<std::uint8_t>(value.delete_marker));
        archive.text(value.operation_tag);
        archive.native(value.metadata ? *value.metadata : empty_metadata);
        archive.scalar(value.olh_epoch);
        archive.scalar(static_cast<std::uint8_t>(value.log));
        archive.scalar(std::uint16_t {0}); // The public link builder has no flags argument
        archive.scalar(static_cast<std::uint64_t>(
            ceph::real_clock::to_time_t(value.unmodified_since)));
        archive.native(value.unmodified_since);
        archive.scalar(static_cast<std::uint8_t>(value.high_precision_time));
        archive.native(value.zones_trace);
        if (value.catalog_reply || value.salad_outbox) {
            archive.scalar(static_cast<std::uint8_t>(nullptr != value.salad_outbox));
            if (value.salad_outbox) {
                archive.native(*value.salad_outbox);
            }
        }
    });
}

ceph::buffer::list encode_store_pg_ver(const std::string_view attr, const bool return_version)
{
    const auto version = return_version ? 2 : 1;
    return encode_frame(version, version, [&](auto& archive) { archive.text(attr); });
}

ceph::buffer::list encode_unlink(
    const cls_rgw_obj_key& key, const std::string_view operation_tag, const std::string_view tag,
    const std::uint64_t epoch, const bool log, const std::uint16_t flags,
    const rgw_zone_set& zones, const rgw_cls_salad_outbox_entry *salad_outbox,
    const bool catalog_reply)
{
    return encode_frame(catalog_reply ? 5 : salad_outbox ? 4 : 3,
                        catalog_reply ? 5 : 1, [&](auto& archive) {
        ::rgw::datum_wire::encode_key(archive, key.name, key.instance);
        archive.text(operation_tag);
        archive.scalar(epoch);
        archive.scalar(static_cast<std::uint8_t>(log));
        archive.scalar(flags);
        archive.text(tag);
        archive.native(zones);
        if (catalog_reply || salad_outbox) {
            archive.scalar(static_cast<std::uint8_t>(nullptr != salad_outbox));
            if (salad_outbox) {
                archive.native(*salad_outbox);
            }
        }
    });
}

} // cls::rgw::write_datum
