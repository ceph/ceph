// RGW CLS: Traverse decoded index rows through a private Datum boundary.
// Native codecs, exact reads and continuation rules remain CLS policy here.
// Please keep Ceph storage types and these policies outside Datum's pure core.
#include "cls/rgw/cls_rgw_datum.h"
#include "cls/rgw/cls_rgw_types.h"

#ifdef WITH_CLS_RGW_DATUM
 #include "cls/rgw/cls_rgw_datum_views.h"
 #include "datum/traversal.h"
#endif

#include <algorithm>
#include <cerrno>
#include <map>
#include <type_traits>
#include <utility>

namespace cls::rgw::datum_adapter {
namespace {

using rows = std::map<std::string, ::ceph::buffer::list>;
#ifdef WITH_CLS_RGW_DATUM
using row_acceptance = datum::acceptance;
#else
// The native fallback shares the consumer; only traversal differs.
enum struct row_acceptance { accept, accept_and_stop, reject_and_stop };
#endif

template <BIIndexType Type, typename KeySelection, typename Consumer>
int consume_rows(rows& candidates, const std::string& name, KeySelection selected,
                const uint32_t maximum, Consumer& accept,
                bool& end_key_reached, bool& more) {
    using record = std::conditional_t<BIIndexType::OLH == Type,
                                      ::rgw_bucket_olh_entry, ::rgw_bucket_dir_entry>;
    int count = 0;
    int failure = 0;
    const auto consume = [&](auto& candidate) {
        if (!selected(candidate.first)) {
            end_key_reached = true;
            more = false;
            return row_acceptance::reject_and_stop;
        }
        record decoded;
        auto cursor = candidate.second.cbegin();
        try {
            decoded.decode(cursor);
        } catch (const ::ceph::buffer::error&) {
            CLS_LOG(0, "ERROR: consume_rows: failed to decode index entry (size=%u)",
                    candidate.second.length());
            failure = -EIO;
            return row_acceptance::reject_and_stop;
        }
#ifdef WITH_CLS_RGW_DATUM
        using view_type = std::conditional_t<BIIndexType::OLH == Type,
                                             olh_entry_view, bucket_entry_view>;
        const view_type view {decoded};
        const auto& decoded_name = view.key.name;
#else
        const auto& decoded_name = decoded.key.name;
#endif
        if (!name.empty() && (BIIndexType::Plain == Type ? decoded_name > name
                                                       : decoded_name != name)) {
            end_key_reached = true;
            more = false;
            return row_acceptance::reject_and_stop;
        }
        accept(candidate.first, candidate.second, decoded);
        ++count;
        return BIIndexType::Plain == Type && count >= int(maximum)
             ? row_acceptance::accept_and_stop : row_acceptance::accept;
    };

#ifdef WITH_CLS_RGW_DATUM
    static_cast<void>(datum::visit_range(candidates, consume));
#else
    for (auto& candidate : candidates) {
        if (row_acceptance::accept != consume(candidate)) {
            break;
        }
    }
#endif
    return failure ? failure : count;
}

template <BIIndexType Type, typename Consumer>
int list_special(::cls_method_context_t context, const std::string& prefix,
                 const std::string& name, const std::string& marker, uint32_t maximum,
                 Consumer& accept, bool& more) {
    const auto after = std::max(prefix, marker);
    ::ceph::buffer::list exact;
    const int status = ::cls_cxx_map_get_val(context, after, &exact);
    if (status < 0 && -ENOENT != status) {
        return status;
    }

    const bool include_exact = 0 == status && after != marker;
    if (include_exact) {
        // Preserve native zero-capacity unsigned arithmetic and read effects.
        --maximum;
    }
    rows candidates;
    if (maximum > 0) {
        const int result = ::cls_cxx_map_get_vals(context, after, {}, maximum, &candidates, &more);
        if (result < 0) {
            return result;
        }
    }
    if (include_exact) {
        candidates.emplace(after, std::move(exact));
    }

    if (candidates.empty()) {
        return 0;
    }
    bool end_key_reached = false;
#ifdef WITH_CLS_RGW_DATUM
    const index_prefix_view coverage {prefix};
    const auto selected = [&coverage](const std::string& key) {
        return datum::interval::contains(coverage, key);
    };
#else
    const auto selected = [&prefix](const std::string& key) { return key.starts_with(prefix); };
#endif
    return consume_rows<Type>(candidates, name, selected, maximum, accept, end_key_reached, more);
}

template <typename Consumer>
int plain_range(::cls_method_context_t context, const std::string& name,
                const std::string& after, const std::string& end_key,
                const uint32_t maximum, Consumer& accept,
                bool& end_key_reached, bool& more) {
    rows candidates;
    const int status = ::cls_cxx_map_get_vals(context, after, name, maximum, &candidates, &more);
    if (status < 0) {
        return status;
    }
    end_key_reached = false;
    return consume_rows<BIIndexType::Plain>(candidates, name,
        [&end_key](const std::string& key) { return end_key.empty() || key < end_key; },
        maximum, accept, end_key_reached, more);
}

template <typename Consumer>
int list_plain(::cls_method_context_t context, const std::string& name,
               const std::string& marker, const std::string& reserved_begin,
               const std::string& reserved_end, const PlainEntriesRegion region,
               uint32_t maximum, Consumer& accept, bool& more) {
    int count = 0;
    bool end_key_reached = false;
    more = false;
    if (region <= PlainEntriesRegion::Both && marker < reserved_begin) {
        const int result = plain_range(context, name, marker, reserved_begin,
                                       maximum, accept, end_key_reached, more);
        if (result < 0) {
            return result;
        }
        count += result;
        if (result >= int(maximum) || !end_key_reached ||
            (!more && PlainEntriesRegion::Low == region)) {
            return count;
        }
        maximum -= result;
    }
    if (region >= PlainEntriesRegion::Both) {
        const int result = plain_range(context, name, std::max(marker, reserved_end), {},
                                       maximum, accept, end_key_reached, more);
        if (result < 0) {
            return result;
        }
        count += result;
    }
    return count;
}

template <BIIndexType Type>
auto collect(std::list<::rgw_cls_bi_entry>& entries) {
    return [&entries](const std::string& key, ::ceph::buffer::list& bytes, const auto&) {
        entries.emplace_back(Type, key, std::move(bytes));
    };
}

// Eligibility and accounting are native RGW policy, not a Datum aggregate.
template <BIIndexType Type>
auto account(::rgw_bucket_dir_header& header, std::string& marker) {
    return [&header, &marker](const std::string& key, const ::ceph::buffer::list&,
                             const ::rgw_bucket_dir_entry& entry) {
#ifdef WITH_CLS_RGW_DATUM
        const bucket_entry_view view {entry};
#else
        const auto& view = entry;
#endif
        if (view.exists && (BIIndexType::Instance == Type || view.flags == 0)) {
            auto& stats = header.stats[view.meta.category];
            ++stats.num_entries;
            stats.total_size += view.meta.accounted_size;
            stats.total_size_rounded += ::cls_rgw_get_rounded_size(view.meta.accounted_size);
            stats.actual_size += view.meta.size;
        }
        marker = key;
    };
}

// Publish continuation only after the page succeeds. Empty pages retain the
// native cursor, including the backend's existing no-progress behavior.
template <typename ReadPage>
int reduce_pages(ReadPage read_page) {
    std::string marker;
    std::string next_marker;
    bool more = false;
    do {
        const int result = read_page(marker, next_marker, more);
        if (result < 0) {
            return result;
        }
        if (result > 0) {
            marker = std::move(next_marker);
        }
    } while (more);
    return 0;
}

} // namespace

int list_plain_entries(::cls_method_context_t context, const std::string& name,
                       const std::string& marker, const std::string& reserved_begin,
                       const std::string& reserved_end, const PlainEntriesRegion region,
                       const uint32_t maximum, std::list<::rgw_cls_bi_entry>& entries,
                       bool& more) {
    auto accept = collect<BIIndexType::Plain>(entries);
    return list_plain(context, name, marker, reserved_begin, reserved_end,
                      region, maximum, accept, more);
}

int list_special_entries(::cls_method_context_t context, const BIIndexType type,
                         const std::string& prefix, const std::string& name,
                         const std::string& marker, const uint32_t maximum,
                         std::list<::rgw_cls_bi_entry>& entries, bool& more) {
    if (BIIndexType::Instance == type) {
        auto accept = collect<BIIndexType::Instance>(entries);
        return list_special<BIIndexType::Instance>(context, prefix, name, marker,
                                                  maximum, accept, more);
    }
    if (BIIndexType::OLH == type) {
        auto accept = collect<BIIndexType::OLH>(entries);
        return list_special<BIIndexType::OLH>(context, prefix, name, marker,
                                             maximum, accept, more);
    }
    return -EINVAL;
}

int calculate_index(::cls_method_context_t context, const std::string& reserved_begin,
                    const std::string& reserved_end, const std::string& instance_prefix,
                    const ::rgw_bucket_dir_header& existing,
                    ::rgw_bucket_dir_header& calculated) {
    ::rgw_bucket_dir_header candidate;
    candidate.tag_timeout = existing.tag_timeout;
    candidate.ver = existing.ver;
    candidate.syncstopped = existing.syncstopped;
    candidate.multipart_ordered = existing.multipart_ordered;
    constexpr uint32_t chunk_size = 1000;
    const int plain_status = reduce_pages([&](const std::string& marker,
                                            std::string& next, bool& more) {
        auto accept = account<BIIndexType::Plain>(candidate, next);
        return list_plain(context, {}, marker, reserved_begin, reserved_end,
                           PlainEntriesRegion::Both, chunk_size, accept, more);
    });
    if (plain_status < 0) {
        return plain_status;
    }
    const int instance_status = reduce_pages([&](const std::string& marker,
                                               std::string& next, bool& more) {
        auto accept = account<BIIndexType::Instance>(candidate, next);
        return list_special<BIIndexType::Instance>(context, instance_prefix,
                                                   {}, marker, chunk_size, accept, more);
    });
    if (instance_status < 0) {
        return instance_status;
    }
    calculated = std::move(candidate);
    return 0;
}

} // namespace cls::rgw::datum_adapter
