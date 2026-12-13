#include "rgw_multipart_candidates.h"

#include <algorithm>
#include <cerrno>
#include <map>
#include <utility>

#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "cls/typed_client.h"
#include "common/async/blocked_completion.h"
#include "common/ceph_context.h"
#include "common/errno.h"
#include "rgw_asio_thread.h"
#include "rgw_multipart_index.h"
#include "rgw_multipart_meta_filter.h"
#include "services/svc_bi_rados.h"
#include "shard_io.h"

namespace rgw::multipart {
namespace {

using native_request = cls::rgw::multipart_candidates_request;
using native_reply = cls::rgw::multipart_candidates_reply;

struct frontier final
{
  std::expected<native_reply, int> page = std::unexpected {-EIO};
  std::size_t position = 0;
  std::string order;
};

struct candidate_reader final : rgwrados::shard_io::RadosReader
{
  const candidate_request& request;
  std::vector<frontier>& shards;
  const std::uint32_t maximum;
  const std::uint32_t byte_limit;

  candidate_reader(const DoutPrefixProvider& dpp, executor_type ex,
                   librados::IoCtx& pool, const candidate_request& request,
                   std::vector<frontier>& shards,
                   std::uint32_t maximum, std::uint32_t byte_limit)
    : RadosReader(dpp, std::move(ex), pool), request(request), shards(shards),
      maximum(maximum), byte_limit(byte_limit) {}

  void prepare_read(int shard, librados::ObjectReadOperation& operation) override
  {
    auto& state = shards[shard];
    native_request query;
    query.prefix = request.prefix;
    query.maximum = maximum;
    query.byte_limit = byte_limit;
    if (state.page) {
      query.expected_epoch = state.page->epoch;
      query.after = state.page->next;
    } else {
      query.after = request.after;
      query.key_marker = request.key_marker;
      query.inclusive = request.inclusive;
      query.skip_key_prefix = request.skip_key_prefix;
    }
    cls::append(operation, cls::rgw::multipart_candidates, query,
      [&state](std::expected<native_reply, int> result) noexcept {
        if (result && (!result->epoch ||
                       (state.page && state.page->epoch != result->epoch))) {
          state.page = std::unexpected {result->epoch ? -ESTALE : -EIO};
          return;
        }
        if (result && state.page && result->candidates.empty()) {
          state.page = std::unexpected {-EIO};
          return;
        }
        state.position = 0;
        state.page = std::move(result);
      });
  }
};

// Cache only the current tuple. The native server verifies the Q/primary pair;
// also reject malformed, out-of-range, or nonadvancing frontiers at this boundary.
auto advance(frontier& state, const upload_order_scan& scan,
             std::uint32_t maximum) -> std::expected<bool, int>
{
  if (!state.page) {
    return std::unexpected {state.page.error()};
  }
  const auto& page = *state.page;
  if (maximum < page.candidates.size() ||
      (page.truncated && page.candidates.empty()) ||
      (!page.truncated && !page.next.empty())) {
    return std::unexpected {-EIO};
  }
  if (state.position == page.candidates.size()) {
    return false;
  }
  const auto& row = page.candidates[state.position];
  const auto identity = parse_metadata_index_name(row.key.name);
  if (!identity || identity->key.empty() || identity->upload_id.empty() ||
      !row.key.instance.empty() || !row.multipart) {
    return std::unexpected {-EIO};
  }
  auto order = encode_upload_order(identity->key,
    row.multipart->creation.initiated.time_since_epoch().count(), identity->upload_id);
  if (!order || !order->starts_with(scan.prefix) ||
      (!scan.after.empty() && (*order < scan.after ||
                              (!scan.inclusive && *order == scan.after))) ||
      (!state.order.empty() && *order <= state.order) ||
      (page.truncated && state.position + 1 == page.candidates.size() &&
       *order != page.next)) {
    return std::unexpected {-EIO};
  }
  state.order = std::move(*order);
  return true;
}

} // namespace

auto read_candidates(
  const DoutPrefixProvider& dpp, RGWSI_BucketIndex_RADOS& index,
  const RGWBucketInfo& bucket, const rgw::bucket_index_layout_generation& layout,
  const candidate_request& request, optional_yield y)
  -> std::expected<candidate_page, int>
{
  if (!request.maximum || native_request::maximum_records < request.maximum ||
      !request.byte_limit || native_request::maximum_bytes < request.byte_limit) {
    return std::unexpected {-EINVAL};
  }
  const auto scan = compile_upload_order_scan(request.prefix, request.key_marker,
    std::string {request.after}, request.inclusive, request.skip_key_prefix);
  if (!scan) {
    return std::unexpected {scan.error()};
  }
  librados::IoCtx pool;
  std::map<int, std::string> objects;
  const auto opened = index.open_bucket_index(&dpp, bucket, std::nullopt, layout,
                                              &pool, &objects, nullptr);
  if (opened < 0) {
    return std::unexpected {opened};
  }
  if (objects.empty()) {
    return std::unexpected {-EIO};
  }
  // The native all-shard resolver returns contiguous IDs, including 0 for an
  // unsharded bucket. Check that contract before using a flat state vector.
  for (const auto& [id, object] : objects) {
    if (id < 0 || objects.size() <= static_cast<std::size_t>(id) || object.empty()) {
      return std::unexpected {-EIO};
    }
  }
  const auto concurrency = index.ctx()->_conf->rgw_bucket_index_max_aio;
  if (!concurrency) {
    return std::unexpected {-EINVAL};
  }
  std::vector<frontier> shards(objects.size());
  // Fair-share prefetch avoids a full default CLS page per shard. Bound encoded
  // read buffers to 64 MiB in total, plus at most one output page. Oversized
  // individual rows fail with E2BIG instead of growing with the shard count.
  const std::uint32_t maximum = std::min<std::size_t>(128,
    (request.maximum + objects.size() - 1) / objects.size());
  const std::uint32_t byte_limit = std::min<std::size_t>(
    native_request::maximum_bytes, (64 << 20) / objects.size());
  if (!byte_limit) {
    return std::unexpected {-E2BIG};
  }
  boost::asio::any_io_executor executor = y
    ? boost::asio::any_io_executor {y.get_yield_context().get_executor()}
    : boost::asio::any_io_executor {boost::asio::make_strand(boost::asio::system_executor {})};
  candidate_reader reader {dpp, std::move(executor), pool, request, shards, maximum, byte_limit};
  auto read = [&](const std::map<int, std::string>& selected) {
    boost::system::error_code error;
    if (y) {
      rgwrados::shard_io::async_reads(reader, selected, concurrency,
                                      y.get_yield_context()[error]);
    } else {
      maybe_warn_about_blocking(&dpp);
      rgwrados::shard_io::async_reads(reader, selected, concurrency,
                                      ceph::async::use_blocked[error]);
    }
    return ceph::from_error_code(error);
  };
  if (const auto result = read(objects); result < 0) {
    return std::unexpected {result};
  }

  std::vector<frontier*> heap;
  heap.reserve(shards.size());
  for (auto& state : shards) {
    const auto ready = advance(state, *scan, maximum);
    if (!ready) {
      return std::unexpected {ready.error()};
    }
    if (*ready) {
      heap.push_back(&state);
    }
  }
  if (heap.empty()) {
    return candidate_page {};
  }
  const auto later = [](const frontier* left, const frontier* right) {
    return left->order > right->order;
  };
  std::make_heap(heap.begin(), heap.end(), later);
  candidate_page output;
  output.candidates.reserve(request.maximum);
  std::size_t row_bytes = 0;
  while (!heap.empty()) {
    std::pop_heap(heap.begin(), heap.end(), later);
    auto& state = *heap.back();
    heap.pop_back();
    if ((!output.next.empty() && state.order <= output.next) ||
        (!heap.empty() && state.order == heap.front()->order)) {
      return std::unexpected {-EIO};
    }
    auto& row = state.page->candidates[state.position];
    ceph::buffer::list encoded;
    encode(row, encoded);
    if (request.byte_limit < row_bytes + encoded.length()) {
      if (output.candidates.empty()) {
        return std::unexpected {-E2BIG};
      }
      output.truncated = true;
      break;
    }
    row_bytes += encoded.length();
    output.candidates.push_back(std::move(row));
    output.next = state.order;
    ++state.position;
    if (output.candidates.size() == request.maximum || row_bytes == request.byte_limit) {
      output.truncated = !heap.empty() || state.page->truncated ||
                         state.position < state.page->candidates.size();
      break;
    }
    if (state.position == state.page->candidates.size() && state.page->truncated) {
      const auto id = static_cast<int>(&state - shards.data());
      if (const auto result = read({{id, objects.at(id)}}); result < 0) {
        return std::unexpected {result};
      }
    }
    const auto ready = advance(state, *scan, maximum);
    if (!ready) {
      return std::unexpected {ready.error()};
    }
    if (*ready) {
      heap.push_back(&state);
      std::push_heap(heap.begin(), heap.end(), later);
    }
  }
  if (!output.truncated) {
    output.next.clear();
  }
  output.encoded_bytes = row_bytes;
  return output;
}

} // namespace rgw::multipart
