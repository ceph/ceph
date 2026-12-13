#include "rgw_multipart_pages.h"

#include <algorithm>
#include <cerrno>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <variant>

#include "rgw_multipart_candidates.h"
#include "rgw_multipart_index.h"
#include "rgw_multipart_marker.h"
#include "rgw_multipart_meta_filter.h"
#include "rgw_multipart_observation.h"
#include "rgw_rados.h"
#include "rgw_common.h"

namespace rgw::multipart {

auto make_upload_listing_entry(rgw_bucket_dir_entry row) noexcept
  -> std::expected<upload_listing_entry, int>
try
{
  const auto identity = parse_metadata_index_name(row.key.name);
  if (!identity || identity->key.empty() || identity->upload_id.empty() ||
      !row.key.instance.empty()) {
    return std::unexpected {-EIO};
  }
  return upload_listing_entry {
    .key = std::string {identity->key},
    .upload_id = std::string {identity->upload_id},
    .owner = {
      .id = parse_owner(row.meta.owner),
      .display_name = std::move(row.meta.owner_display_name)
    },
    .descriptor = std::move(row.multipart),
    .fallback_mtime = row.meta.mtime,
    .fallback_storage_class = row.multipart ? std::string {} : std::move(row.meta.storage_class)
  };
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto read_multipart_upload_listing(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const rgw::bucket_index_layout_generation& layout, const upload_listing_request& request,
  const ordered_listing_limits& limits, const optional_yield y) noexcept
  -> std::expected<upload_listing_page, int>
try
{
  if (0 > request.maximum) {
    return std::unexpected {-EINVAL};
  }
  auto marker = parse_upload_marker(request.key_marker, request.upload_id_marker);
  if (!marker) {
    return std::unexpected {marker.error()};
  }
  if (0 == request.maximum) {
    return upload_listing_page {};
  }
  if (!limits.maximum_candidates || !limits.maximum_bytes) {
    return std::unexpected {-EAGAIN};
  }
  if (!rados.svc.bi_rados) {
    return std::unexpected {-EIO};
  }

  std::string cursor;
  std::string seek_key;
  bool inclusive = false;
  bool skip_group = false;
  std::string_view selection_key;
  std::optional<std::string_view> raw_bound;
  if (const auto key = std::get_if<key_marker>(&*marker)) {
    seek_key = key->key;
  }
  if (const auto raw = std::get_if<upload_id_selection>(&*marker)) {
    seek_key = raw->key;
    inclusive = true;
    selection_key = raw->key;
    raw_bound = raw->upload_id;
  }
  if (const auto continuation = std::get_if<upload_continuation>(&*marker)) {
    auto order = encode_upload_order(
      continuation->key, continuation->initiated_ns, continuation->upload_id);
    if (!order) {
      return std::unexpected {order.error()};
    }
    cursor = std::move(*order);
    inclusive = continuation->inclusive;
    selection_key = continuation->key;
    if (continuation->raw_id_bound) {
      raw_bound = *continuation->raw_id_bound;
    }
  }

  upload_listing_page page;
  page.uploads.reserve(std::min<std::uint32_t>(request.maximum, limits.maximum_candidates));
  bool last_group = false;
  auto finish = [&](const bool truncated) -> std::expected<upload_listing_page, int> {
    page.truncated = truncated;
    if (!truncated) {
      page.next_key_marker.clear();
      return std::move(page);
    }
    const auto key_bytes = url_encode(page.next_key_marker).size();
    if (key_bytes > request.maximum_continuation_bytes) { return std::unexpected {-E2BIG}; }
    if (!last_group) {
      const auto& last = page.uploads.back();
      upload_continuation next {
        .key = last.key,
        .initiated_ns = last.descriptor->creation.initiated.time_since_epoch().count(),
        .upload_id = last.upload_id
      };
      if (raw_bound && selection_key == last.key) {
        next.raw_id_bound = *raw_bound;
      }
      auto encoded = encode_upload_continuation(next, request.maximum_continuation_bytes - key_bytes);
      if (!encoded) {
        return std::unexpected {encoded.error()};
      }
      page.next_upload_id_marker = std::move(*encoded);
    }
    return std::move(page);
  };

  auto remaining = limits.maximum_candidates;
  auto remaining_bytes = limits.maximum_bytes;
  while (remaining && remaining_bytes) {
    const auto emitted = page.uploads.size() + page.common_prefixes.size();
    // Dense pages need only their remaining output and a lookahead witness.
    // Keep scans broad when raw selection or skipped rows need more work.
    const auto maximum = !raw_bound && limits.maximum_candidates - remaining == emitted
      ? std::min<std::uint32_t>(128, request.maximum - emitted + 1) : 128;
    const candidate_request query {
      .prefix = request.prefix,
      .key_marker = seek_key,
      .after = cursor,
      .inclusive = inclusive,
      .skip_key_prefix = skip_group,
      .maximum = std::min<std::uint32_t>(maximum, remaining),
      .byte_limit = std::min<std::uint32_t>(1 << 20, remaining_bytes)
    };
    auto candidates = read_candidates(dpp, *rados.svc.bi_rados, bucket, layout, query, y);
    if (!candidates) {
      return std::unexpected {candidates.error()};
    }
    if (query.maximum < candidates->candidates.size() ||
        query.byte_limit < candidates->encoded_bytes ||
        (candidates->candidates.empty() != (0 == candidates->encoded_bytes)) ||
        (candidates->truncated && (candidates->candidates.empty() || candidates->next.empty()))) {
      return std::unexpected {-EIO};
    }
    remaining -= candidates->candidates.size();
    remaining_bytes -= candidates->encoded_bytes;
    for (auto& candidate : candidates->candidates) {
      const auto identity = parse_metadata_index_name(candidate.key.name);
      if (!identity || identity->key.empty() || identity->upload_id.empty() ||
          !candidate.key.instance.empty() || !candidate.multipart ||
          !identity->key.starts_with(request.prefix)) {
        return std::unexpected {-EIO};
      }
      if (skip_group && identity->key.starts_with(seek_key)) {
        continue;
      }
      skip_group = false;
      const auto delimiter = request.delimiter.empty() ? std::string_view::npos :
        identity->key.find(request.delimiter, request.prefix.size());
      const auto group = std::string_view::npos == delimiter ? std::string_view {} :
        identity->key.substr(0, delimiter + request.delimiter.size());
      if (!group.empty() && group <= request.key_marker) {
        seek_key = group;
        skip_group = true;
        continue;
      }
      if (raw_bound && identity->key == selection_key && identity->upload_id <= *raw_bound) {
        continue;
      }
      const bool grouped = !group.empty();
      if (grouped) {
        seek_key = group;
      }
      auto admitted = resolve_multipart_candidate(
        dpp, rados, bucket, std::move(candidate), limits.maximum_attempts, y);
      if (!admitted) {
        return std::unexpected {admitted.error()};
      }
      if (!admitted->exists) {
        continue; // Only an acknowledged, settled absence may omit this candidate.
      }
      if (static_cast<std::size_t>(request.maximum) ==
          page.uploads.size() + page.common_prefixes.size()) {
        return finish(true);
      }
      if (grouped) {
        // The admitted row witnesses this query's group; suppress its remaining subtree.
        skip_group = true;
        page.common_prefixes.emplace(seek_key, true);
        page.next_key_marker = seek_key;
        last_group = true;
        continue;
      }
      auto entry = make_upload_listing_entry(std::move(*admitted));
      if (!entry) {
        return std::unexpected {entry.error()};
      }
      page.next_key_marker = entry->key;
      page.uploads.push_back(std::move(*entry));
      last_group = false;
    }
    if (!candidates->truncated) {
      return finish(false);
    }
    inclusive = false;
    cursor.clear();
    if (!skip_group) {
      seek_key.clear();
      cursor = std::move(candidates->next);
    }
  }
  return std::unexpected {-EAGAIN};
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

} // namespace rgw::multipart
