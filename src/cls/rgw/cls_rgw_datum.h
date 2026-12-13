// RGW CLS: Native entries for the private Datum data adapter.
// Ordinary CLS callers remain C++23; reflection stays in the adapter object.
// Please keep native keys, buffers and storage policy outside Datum's core.
#pragma once

#include "include/buffer.h"
#include "objclass/objclass.h"
#include <cstdint>
#include <list>
#include <string>

enum struct BIIndexType : uint8_t;
struct rgw_cls_bi_entry;
struct rgw_bucket_dir_header;

namespace cls::rgw::datum_adapter {

// Ordinary keys surround the reserved index namespaces. Native callers provide
// the actual encoded boundaries; the adapter does not invent key bytes.
enum struct PlainEntriesRegion { Low, Both, High };

int list_plain_entries(::cls_method_context_t context, const std::string& name,
                       const std::string& marker, const std::string& reserved_begin,
                       const std::string& reserved_end, PlainEntriesRegion region,
                       uint32_t maximum, std::list<::rgw_cls_bi_entry>& entries,
                       bool& more);

int list_special_entries(::cls_method_context_t context, BIIndexType type,
                         const std::string& prefix, const std::string& name,
                         const std::string& marker, uint32_t maximum,
                         std::list<::rgw_cls_bi_entry>& entries, bool& more);

// Calculate into an owning candidate and publish only after the full scan.
int calculate_index(::cls_method_context_t context, const std::string& reserved_begin,
                    const std::string& reserved_end, const std::string& instance_prefix,
                    const ::rgw_bucket_dir_header& existing,
                    ::rgw_bucket_dir_header& calculated);

} // namespace cls::rgw::datum_adapter
