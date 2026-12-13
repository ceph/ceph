#include "rgw_multipart_inventory.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <iterator>
#include <limits>
#include <list>
#include <map>
#include <new>
#include <ranges>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>

#include "rgw_multipart.h"
#include "rgw_multipart_index.h"
#include "rgw_multipart_observation.h"
#include "rgw_rados.h"
#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "cls/typed_client.h"
#include "common/async/blocked_completion.h"
#include "common/errno.h"
#include "common/dout_fmt.h"
#include "rgw_asio_thread.h"
#include "shard_io.h"

namespace rgw::multipart {

namespace {

bool map_inventory_metadata(
  const std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  RGWRados& rados, const RGWBucketInfo& bucket, const rgw_obj& metadata, rgw_raw_obj& raw)
{
  if (!source) {
    return rados.obj_to_raw(bucket.placement_rule, metadata, &raw);
  }
  raw.pool = source->get().pool;
  get_obj_bucket_and_oid_loc(metadata, raw.oid, raw.loc);
  return true;
}

struct opened_inventory_source final
{
  metadata_inventory_scope scope;
  rgw_rados_ref reference;
  std::size_t bucket_prefix_size = 0;
};

auto open_inventory_source(
  const std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket)
  -> std::expected<opened_inventory_source, int>
{
  if (bucket.bucket.name.empty() ||
      (source && (source->get().cluster.empty() || source->get().pool.empty() ||
                  0 > source->get().pool_id))) {
    return std::unexpected {-EINVAL};
  }
  const RGWMPObj probe {"inventory", std::string {"probe"}};
  const auto metadata = multipart_metadata_object(bucket, probe);
  const auto encoded_key = metadata.key.get_oid();
  rgw_raw_obj raw;
  if (!encoded_key.ends_with(probe.get_meta()) ||
      !map_inventory_metadata(source, rados, bucket, metadata, raw) || raw.pool.empty() ||
      !raw.oid.ends_with(encoded_key)) {
    return std::unexpected {-EIO};
  }
  opened_inventory_source opened {
    .scope = {
      .pool = raw.pool,
      .bucket_key = bucket.bucket.get_key(),
      .prefix = raw.oid.substr(0, raw.oid.size() - probe.get_meta().size())
    },
    .bucket_prefix_size = raw.oid.size() - encoded_key.size()
  };
  auto& scope = opened.scope;
  if (const auto identified = rados.get_rados_handle()->cluster_fsid(&scope.cluster); 0 > identified) {
    return std::unexpected {identified};
  }
  if (scope.cluster.empty()) {
    return std::unexpected {-EIO};
  }
  if (const auto resolved = rados.get_raw_obj_ref(&dpp, std::move(raw), &opened.reference); 0 > resolved) {
    return std::unexpected {resolved};
  }
  scope.pool_id = opened.reference.ioctx.get_id();
  if (0 > scope.pool_id) {
    return std::unexpected {-EIO};
  }
  if (source && source->get() != scope) {
    return std::unexpected {-ESTALE};
  }
  return opened;
}

} // anonymous namespace

auto metadata_inventory_control_object(
  const std::string_view zone, const RGWBucketInfo& bucket, const std::uint64_t run) noexcept
  -> std::expected<std::string, int>
try
{
  if (zone.empty() || bucket.bucket.name.empty() || bucket.bucket.bucket_id.empty() || !run) {
    return std::unexpected {-EINVAL};
  }
  // Length-prefixed components keep delimiters, NULs, and tenant boundaries distinct.
  std::string object {"mpu-inventory.1."};
  for (const auto field : std::array<std::string_view, 4> {
         zone, bucket.bucket.tenant, bucket.bucket.name, bucket.bucket.bucket_id}) {
    if (field.size() > 1024) {
      return std::unexpected {-E2BIG};
    }
    object.append(std::to_string(field.size())).append(":").append(field);
  }
  object.append(":").append(std::to_string(run));
  if (object.size() > 2048) {
    return std::unexpected {-E2BIG};
  }
  return object;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

int open_metadata_inventory_control(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const std::uint64_t run, rgw_rados_ref& control) noexcept
try
{
  const auto& zone = rados.svc.zone->get_zone_params();
  auto object = metadata_inventory_control_object(zone.get_id(), bucket, run);
  if (!object) {
    return object.error();
  }
  if (zone.domain_root.empty()) {
    return -EINVAL;
  }
  return rados.get_raw_obj_ref(&dpp,
    rgw_raw_obj {rgw_pool {zone.domain_root.name, "rgw.salad.multipart.inventory"},
                 std::move(*object)}, &control);
}
catch (const std::bad_alloc&)
{
  return -ENOMEM;
}
catch (...)
{
  return -EIO;
}

auto describe_metadata_inventory_source(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket) noexcept
  -> std::expected<metadata_inventory_scope, int>
try
{
  auto opened = open_inventory_source(std::nullopt, dpp, rados, bucket);
  if (!opened) {
    return std::unexpected {opened.error()};
  }
  return std::move(opened->scope);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto read_metadata_inventory(
  const std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const std::optional<std::reference_wrapper<const metadata_inventory_position>> position,
  const std::uint32_t maximum_visits, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_page, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (0 == maximum_visits) {
    return std::unexpected {-EAGAIN};
  }
  if (std::numeric_limits<int>::max() < maximum_visits) {
    return std::unexpected {-E2BIG};
  }
  if (position && (position->get().cursor.empty() || 0 > position->get().source.pool_id)) {
    return std::unexpected {-EINVAL};
  }

  auto opened = open_inventory_source(source, dpp, rados, bucket);
  if (!opened) {
    return std::unexpected {opened.error()};
  }
  auto& scope = opened->scope;
  auto& reference = opened->reference;
  if (position && position->get().source != scope) {
    return std::unexpected {-ESTALE};
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  auto cursor = reference.ioctx.object_list_begin();
  if (position && !cursor.from_str(position->get().cursor)) {
    return std::unexpected {-EINVAL};
  }
  RGWListRawObjsCtx traversal;
  traversal.iter_ctx.io_ctx = std::move(reference.ioctx);
  traversal.iter_ctx.iter = traversal.iter_ctx.io_ctx.nobjects_begin(cursor);
  traversal.initialized = true;
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }

  std::list<std::string> objects;
  bool more = false;
  const auto enumerated = rados.list_raw_objects_next(
    &dpp, scope.prefix, static_cast<int>(maximum_visits), traversal, objects, &more);
  if (0 > enumerated && -ENOENT != enumerated) {
    return std::unexpected {enumerated};
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (-ENOENT == enumerated && (!std::empty(objects) || more)) {
    return std::unexpected {-EIO};
  }

  metadata_inventory_page page {.source = std::move(scope)};
  page.candidates.reserve(std::size(objects));
  for (const auto& oid : objects) {
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    rgw_obj_key key;
    if (!oid.starts_with(page.source.prefix) ||
        !rgw_obj_key::parse_raw_oid(oid.substr(opened->bucket_prefix_size), &key) ||
        RGW_OBJ_NS_MULTIPART != key.ns || !key.instance.empty()) {
      return std::unexpected {-EIO};
    }
    if (!key.name.ends_with(metadata_suffix)) {
      continue; // Native part heads share the multipart namespace.
    }
    RGWMPObj upload;
    if (!upload.from_meta(key.name) || upload.get_key().empty() || upload.get_upload_id().empty()) {
      ldpp_dout_fmt(&dpp, 5, "invalid multipart inventory identity: {}", oid);
      return std::unexpected {-EIO};
    }
    rgw_raw_obj expected;
    if (!map_inventory_metadata(source, rados, bucket, multipart_metadata_object(bucket, upload), expected) ||
        expected.pool != page.source.pool || expected.oid != oid) {
      return std::unexpected {-ESTALE};
    }
    page.candidates.push_back(std::move(upload));
  }
  if (more) {
    auto cursor = rados.list_raw_objs_get_cursor(traversal);
    if (cursor.empty() || (position && cursor == position->get().cursor)) {
      return std::unexpected {-EIO};
    }
    page.next = std::move(cursor);
  }
  return page;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::system_error& error)
{
  return std::unexpected {-error.code().value()};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto backfill_metadata_inventory(
  const std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const std::optional<std::reference_wrapper<const metadata_inventory_position>> position,
  const std::uint32_t maximum_visits, const std::uint32_t maximum_attempts,
  const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_page, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (0 == maximum_attempts) {
    return std::unexpected {-EAGAIN};
  }
  auto page = read_metadata_inventory(
    source, dpp, rados, bucket, position, maximum_visits, cancellation_token);
  if (!page) {
    return page;
  }
  for (const auto& upload : page->candidates) {
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    const auto metadata = multipart_metadata_object(bucket, upload);
    const auto key = metadata.key.get_index_key_name();
    rgw_cls_bi_entry stored;
    const auto status = rados.bi_get(&dpp, bucket, metadata, BIIndexType::Plain, &stored, y);
    std::optional<rgw_bucket_dir_entry> index;
    if (0 <= status) {
      if (BIIndexType::Plain != stored.type || stored.idx != key) {
        return std::unexpected {-EIO};
      }
      auto input = stored.data.cbegin();
      decode(index.emplace(), input);
      if (!input.end()) {
        return std::unexpected {-EIO};
      }
      if (index->key.name != key || !index->key.instance.empty()) {
        return std::unexpected {-ESTALE};
      }
    }
    if (0 > status && -ENOENT != status) {
      return std::unexpected {status};
    }
    auto published = publish_multipart_observation(
      page->source, dpp, rados, bucket, upload,
      index ? std::optional {std::cref(*index)} : std::nullopt,
      maximum_attempts, y, cancellation_token);
    if (!published) {
      return std::unexpected {-ERR_NO_SUCH_UPLOAD == published.error()
        ? -EAGAIN : published.error()};
    }
    if (!*published) {
      continue; // The scoped observer acknowledged confirmed absence.
    }
    const auto& entry = **published;
    if (entry.key.name != key || !entry.key.instance.empty() || !entry.multipart ||
        entry.ver.pool != page->source.pool_id ||
        entry.multipart_source_namespace != page->source.pool.ns) {
      return std::unexpected {-ESTALE};
    }
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  return page;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

namespace {

bool bounded_inventory_fields(const std::span<const metadata_inventory_scope> sources,
                              const std::optional<std::string>& cursor = {})
{
  auto remaining = maximum_metadata_inventory_control_bytes;
  for (const auto& scope : sources) {
    for (const auto field : std::array<std::string_view, 5> {
           scope.cluster, scope.pool.name, scope.pool.ns, scope.bucket_key, scope.prefix}) {
      if (field.size() > remaining) {
        return false;
      }
      remaining -= field.size();
    }
  }
  return !cursor || cursor->size() <= remaining;
}

auto inventory_source_order(const metadata_inventory_scope& scope)
{
  return std::tie(scope.pool_id, scope.pool.ns, scope.pool.name);
}

bool valid_projection_progress(const metadata_inventory_run& run)
{
  if (!run.projection) {
    return true;
  }
  const auto& progress = *run.projection;
  const bool inventory = progress.pass == metadata_projection_pass::inventory;
  const bool release = progress.pass == metadata_projection_pass::release;
  const bool administrative = inventory || release;
  if ((!administrative && !run.finished()) || progress.pool_id < 0 || progress.shards.empty() ||
      progress.shards.size() != rgw::num_shards(run.layout) ||
      progress.shards.size() > 65536 || progress.shard > progress.shards.size() ||
      progress.pass > metadata_projection_pass::active ||
      ((administrative || progress.pass >= metadata_projection_pass::protect) && !progress.admission_required) || (inventory && progress.shard != 0) ||
      (inventory && (run.source != 0 || run.cursor) && !progress.quiesced()) ||
      (!administrative && progress.finished() != (progress.shard == progress.shards.size())) ||
      (progress.admission_required && !administrative && !progress.quiesced()) ||
      (progress.pass >= metadata_projection_pass::epochs && !progress.after.empty()) ||
      (progress.pass == metadata_projection_pass::primary && !progress.after.empty() &&
       !progress.after.starts_with(metadata_index_prefix)) ||
      (progress.pass == metadata_projection_pass::reverse && !progress.after.empty() &&
       !decode_upload_order(progress.after))) {
    return false;
  }
  auto remaining = maximum_metadata_inventory_control_bytes;
  std::set<std::string_view> objects;
  for (std::size_t ordinal = 0; ordinal < progress.shards.size(); ++ordinal) {
    const auto& shard = progress.shards[ordinal];
    if (shard.object.empty() || shard.object.size() > remaining ||
        !objects.insert(shard.object).second) {
      return false;
    }
    remaining -= shard.object.size();
    const bool observed = !administrative && (progress.pass >= metadata_projection_pass::epochs ||
      ordinal < progress.shard ||
      (ordinal == progress.shard &&
       (progress.pass == metadata_projection_pass::reverse || !progress.after.empty())));
    if (observed != (shard.epoch != 0) ||
        (!progress.admission_required && (shard.admission_confirmed || shard.admission_precondition)) ||
        (shard.admission_confirmed && !shard.admission_precondition) ||
        (shard.admission_precondition &&
         *shard.admission_precondition == std::numeric_limits<std::uint64_t>::max())) {
      return false;
    }
  }
  return progress.pool_namespace.size() <= remaining &&
    progress.after.size() <= remaining - progress.pool_namespace.size();
}

bool valid_inventory_run(const metadata_inventory_run& run)
{
  if (run.sources.empty() || maximum_metadata_inventory_sources < run.sources.size() ||
      rgw::BucketIndexType::Normal != run.layout.layout.type ||
      rgw::BucketHashType::Mod != run.layout.layout.normal.hash_type ||
      run.sources.size() < run.source ||
      (run.cursor && (run.cursor->empty() || run.finished())) ||
      !bounded_inventory_fields(run.sources, run.cursor) || !valid_projection_progress(run)) {
    return false;
  }
  const auto& current = run.sources.front();
  for (auto ordinal = std::size_t {0}; ordinal < run.sources.size(); ++ordinal) {
    const auto& scope = run.sources[ordinal];
    if (scope.cluster.empty() || scope.pool.empty() || 0 > scope.pool_id ||
        scope.bucket_key.empty() || scope.prefix.empty() ||
        scope.cluster != current.cluster || scope.bucket_key != current.bucket_key ||
        scope.prefix != current.prefix ||
        std::ranges::any_of(std::span {run.sources}.first(ordinal), [&scope](const auto& prior) {
          return prior.pool_id == scope.pool_id && prior.pool.ns == scope.pool.ns;
        })) {
      return false;
    }
  }
  return std::ranges::is_sorted(run.sources | std::views::drop(1), {}, inventory_source_order);
}

int stable_inventory_layout(const RGWBucketInfo& bucket)
{
  if (rgw::BucketIndexType::Normal != bucket.layout.current_index.layout.type ||
      rgw::BucketHashType::Mod != bucket.layout.current_index.layout.normal.hash_type) {
    return -ENOTSUP;
  }
  return rgw::BucketReshardState::None != bucket.layout.resharding || bucket.layout.target_index
    ? -EBUSY : 0;
}

struct stored_inventory_run final
{
  metadata_inventory_run run;
  std::uint64_t epoch = 0;
};

auto load_inventory_run(const DoutPrefixProvider& dpp, RGWRados& rados,
                        rgw_rados_ref& control, const optional_yield y)
  -> std::expected<stored_inventory_run, int>
{
  if (control.obj.oid.empty()) {
    return std::unexpected {-EINVAL};
  }
  ::ceph::buffer::list body;
  std::uint64_t size = 0, epoch = 0;
  const auto status = rados.raw_obj_stat(
    &dpp, control, &size, nullptr, &epoch, nullptr, &body, nullptr, y);
  if (0 > status) {
    return std::unexpected {status};
  }
  if (maximum_metadata_inventory_control_bytes < size || body.length() < size) {
    return std::unexpected {-E2BIG};
  }
  if (!size || !epoch || size != body.length()) {
    return std::unexpected {-EIO};
  }
  // Unknown compatible fields must not be stripped by a progress write.
  if (const auto version = static_cast<unsigned char>(body[0]); version < 1 || version > 4) {
    return std::unexpected {-EOPNOTSUPP};
  }
  stored_inventory_run stored {.epoch = epoch};
  auto input = body.cbegin();
  decode(stored.run, input);
  if (!input.end() || !valid_inventory_run(stored.run)) {
    return std::unexpected {-EIO};
  }
  return stored;
}

int validate_inventory_observation(const DoutPrefixProvider& dpp, RGWRados& rados,
                                  const RGWBucketInfo& bucket, const metadata_inventory_run& run)
{
  if (const auto status = stable_inventory_layout(bucket); status < 0) {
    return status;
  }
  if (run.layout != bucket.layout.current_index) {
    return -ESTALE;
  }
  auto current = open_inventory_source(std::nullopt, dpp, rados, bucket);
  if (!current) {
    return current.error();
  }
  return current->scope == run.sources.front() ? 0 : -ESTALE;
}

int store_inventory_run(const DoutPrefixProvider& dpp, RGWRados& rados,
                       rgw_rados_ref& control, const metadata_inventory_run& run,
                       const std::optional<std::uint64_t> expected_epoch, const optional_yield y,
                       const std::stop_token cancellation_token)
{
  if (!valid_inventory_run(run)) {
    return -EIO;
  }
  ::ceph::buffer::list encoded;
  encode(run, encoded);
  if (encoded.length() > maximum_metadata_inventory_control_bytes ||
      encoded.length() > rados.ctx()->_conf->rgw_max_chunk_size) {
    return -E2BIG;
  }
  if (cancellation_token.stop_requested()) {
    return -ECANCELED;
  }
  ::librados::ObjectWriteOperation operation;
  if (expected_epoch) {
    operation.assert_exists();
    operation.assert_version(*expected_epoch);
  } else {
    operation.create(true);
  }
  operation.write_full(encoded);
  const auto status = ::rgw_rados_operate(
    &dpp, control.ioctx, control.obj.oid, std::move(operation), y);
  return -ERANGE == status || -EOVERFLOW == status || (expected_epoch && -ENOENT == status)
    ? -EAGAIN : status;
}

} // anonymous namespace

void metadata_inventory_run::encode(::ceph::buffer::list& output) const
{
  if (maximum_metadata_inventory_sources < sources.size() ||
      !bounded_inventory_fields(sources, cursor)) {
    throw std::length_error {"multipart inventory control exceeds its bounded format"};
  }
  const auto version = projection ?
    (projection->pass >= metadata_projection_pass::protect ? 4 : projection->admission_required ? 3 : 2) : 1;
  ENCODE_START(version, version, output);
  rgw::encode(layout, output);
  ::ceph::encode(static_cast<std::uint32_t>(sources.size()), output);
  for (const auto& scope : sources) {
    ::ceph::encode(scope.cluster, output);
    ::ceph::encode(scope.pool.name, output);
    ::ceph::encode(scope.pool.ns, output);
    ::ceph::encode(scope.pool_id, output);
    ::ceph::encode(scope.bucket_key, output);
    ::ceph::encode(scope.prefix, output);
  }
  ::ceph::encode(source, output);
  ::ceph::encode(cursor, output);
  if (projection) {
    const auto& progress = *projection;
    if (progress.shards.size() > 65536) {
      throw std::length_error {"too many multipart projection shards"};
    }
    ::ceph::encode(progress.pool_id, output);
    ::ceph::encode(progress.pool_namespace, output);
    ::ceph::encode(static_cast<std::uint32_t>(progress.shards.size()), output);
    for (const auto& shard : progress.shards) {
      ::ceph::encode(shard.object, output);
      ::ceph::encode(shard.epoch, output);
    }
    ::ceph::encode(progress.shard, output);
    ::ceph::encode(static_cast<std::uint8_t>(progress.pass), output);
    ::ceph::encode(progress.after, output);
    if (progress.admission_required) {
      for (const auto& shard : progress.shards) {
        ::ceph::encode(shard.admission_confirmed, output);
        ::ceph::encode(shard.admission_precondition.has_value(), output);
        ::ceph::encode(shard.admission_precondition.value_or(0), output);
      }
    }
  }
  ENCODE_FINISH(output);
}

void metadata_inventory_run::decode(::ceph::buffer::list::const_iterator& input)
{
  DECODE_START(4, input);
  if (maximum_metadata_inventory_control_bytes < struct_len) {
    throw ::ceph::buffer::malformed_input {"multipart inventory frame exceeds its bound"};
  }
  const auto following_bytes = input.get_remaining() - struct_len;
  rgw::decode(layout, input);
  std::uint32_t count;
  ::ceph::decode(count, input);
  if (maximum_metadata_inventory_sources < count) {
    throw ::ceph::buffer::malformed_input {"too many multipart inventory sources"};
  }
  const auto text = [&input, following_bytes](std::string& value) {
    std::uint32_t bytes;
    ::ceph::decode(bytes, input);
    if (input.get_remaining() < following_bytes || bytes > input.get_remaining() - following_bytes) {
      throw ::ceph::buffer::malformed_input {"truncated multipart inventory text"};
    }
    input.copy(bytes, value);
  };
  sources.clear();
  sources.resize(count);
  for (auto& scope : sources) {
    text(scope.cluster);
    text(scope.pool.name);
    text(scope.pool.ns);
    ::ceph::decode(scope.pool_id, input);
    text(scope.bucket_key);
    text(scope.prefix);
  }
  ::ceph::decode(source, input);
  std::uint8_t has_cursor;
  ::ceph::decode(has_cursor, input);
  if (1 < has_cursor) {
    throw ::ceph::buffer::malformed_input {"invalid multipart inventory cursor flag"};
  }
  cursor.reset();
  if (has_cursor) {
    text(cursor.emplace());
  }
  projection.reset();
  if (struct_v >= 2) {
    auto& progress = projection.emplace();
    ::ceph::decode(progress.pool_id, input);
    text(progress.pool_namespace);
    ::ceph::decode(count, input);
    if (count > 65536 || count > input.get_remaining() / 12) {
      throw ::ceph::buffer::malformed_input {"too many multipart projection shards"};
    }
    progress.shards.resize(count);
    for (auto& shard : progress.shards) {
      text(shard.object);
      ::ceph::decode(shard.epoch, input);
    }
    ::ceph::decode(progress.shard, input);
    std::uint8_t pass;
    ::ceph::decode(pass, input);
    progress.pass = static_cast<metadata_projection_pass>(pass);
    text(progress.after);
    progress.admission_required = struct_v >= 3;
    if (progress.admission_required) {
      for (auto& shard : progress.shards) {
        std::uint8_t confirmed;
        ::ceph::decode(confirmed, input);
        if (confirmed > 1) {
          throw ceph::buffer::malformed_input {"invalid admission receipt"};
        }
        shard.admission_confirmed = confirmed;
        std::uint8_t present;
        std::uint64_t revision;
        ::ceph::decode(present, input);
        ::ceph::decode(revision, input);
        if (present > 1 || (!present && revision)) {
          throw ceph::buffer::malformed_input {"invalid admission precondition"};
        }
        if (present) {
          shard.admission_precondition = revision;
        }
      }
    }
  }
  if (input.get_remaining() != following_bytes) {
    throw ::ceph::buffer::malformed_input {"trailing multipart inventory fields"};
  }
  DECODE_FINISH(input);
}

auto begin_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const std::span<const metadata_inventory_scope> historical,
  const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (maximum_metadata_inventory_sources <= historical.size() ||
      !bounded_inventory_fields(historical)) {
    return std::unexpected {-E2BIG};
  }
  if (const auto status = stable_inventory_layout(bucket); status < 0) {
    return std::unexpected {status};
  }
  auto current = open_inventory_source(std::nullopt, dpp, rados, bucket);
  if (!current) {
    return std::unexpected {current.error()};
  }
  metadata_inventory_run run {.layout = bucket.layout.current_index};
  run.sources.reserve(1 + historical.size());
  run.sources.push_back(std::move(current->scope));
  run.sources.insert(run.sources.end(), historical.begin(), historical.end());
  std::ranges::sort(run.sources | std::views::drop(1), {}, inventory_source_order);
  if (!valid_inventory_run(run)) {
    return std::unexpected {-EINVAL};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored && -ENOENT != stored.error()) {
    return std::unexpected {stored.error()};
  }
  if (!stored) {
    const auto status = store_inventory_run(
      dpp, rados, control, run, std::nullopt, y, cancellation_token);
    if (0 == status) {
      return run;
    }
    if (-EEXIST != status) {
      return std::unexpected {status};
    }
    stored = load_inventory_run(dpp, rados, control, y);
    if (!stored) {
      return std::unexpected {stored.error()};
    }
  }
  if (stored->run.layout != run.layout || stored->run.sources != run.sources) {
    return std::unexpected {-ESTALE};
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  return std::move(stored->run);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
  return std::unexpected {-E2BIG};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto inspect_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored) {
    return std::unexpected {stored.error()};
  }
  if (const auto status = validate_inventory_observation(dpp, rados, bucket, stored->run); status < 0) {
    return std::unexpected {status};
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  return std::move(stored->run);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto advance_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const std::uint32_t maximum_visits, const std::uint32_t maximum_attempts,
  const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (!maximum_visits || !maximum_attempts) {
    return std::unexpected {-EAGAIN};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored) {
    return std::unexpected {stored.error()};
  }
  auto& run = stored->run;
  if (const auto status = validate_inventory_observation(dpp, rados, bucket, run); status < 0) {
    return std::unexpected {status};
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (run.projection && run.projection->admission_required && !run.projection->quiesced()) {
    return std::unexpected {run.projection->pass == metadata_projection_pass::release ? -ESTALE : -EBUSY};
  }
  if (run.finished()) {
    return std::move(run);
  }
  const auto& scope = run.sources[run.source];
  std::optional<metadata_inventory_position> position;
  if (run.cursor) {
    position.emplace(metadata_inventory_position {scope, *run.cursor});
  }
  auto page = backfill_metadata_inventory(
    std::cref(scope), dpp, rados, bucket,
    position ? std::optional {std::cref(*position)} : std::nullopt,
    maximum_visits, maximum_attempts, y, cancellation_token);
  if (!page) {
    return std::unexpected {page.error()};
  }
  run.cursor = std::move(page->next);
  if (!run.cursor) {
    ++run.source;
  }
  const auto status = store_inventory_run(
    dpp, rados, control, run, stored->epoch, y, cancellation_token);
  if (status < 0) {
    return std::unexpected {status};
  }
  return std::move(run);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
  return std::unexpected {-E2BIG};
}
catch (...)
{
  return std::unexpected {-EIO};
}

namespace {

bool valid_inventory_index_objects(const std::map<int, std::string>& objects,
                                   const rgw::bucket_index_layout_generation& layout)
{
  if (objects.size() != rgw::num_shards(layout) || objects.size() > 65536) {
    return false;
  }
  std::set<std::string_view> unique;
  for (const auto& [id, object] : objects) {
    if (id < 0 || static_cast<std::size_t>(id) >= objects.size() || object.empty() ||
        !unique.insert(object).second) {
      return false;
    }
  }
  return true;
}

struct admission_preflight_state final
{
  std::map<std::string, ceph::buffer::list> values;
  ceph::buffer::list header;
  int header_status = -EIO;
  int status = -EIO;
  bool closed = false;
  metadata_index_mode mode = metadata_index_mode::physical;
};

struct admission_preflight_reader final : rgwrados::shard_io::RadosReader
{
  std::vector<admission_preflight_state>& states;
  const std::string key = std::string {cls::rgw::multipart_admission_prefix} + "state";

  admission_preflight_reader(const DoutPrefixProvider& dpp, executor_type executor,
                            librados::IoCtx& pool, std::vector<admission_preflight_state>& states)
    : RadosReader(dpp, std::move(executor), pool), states(states) {}

  void prepare_read(int shard, librados::ObjectReadOperation& operation) override
  {
    auto& state = states[shard];
    operation.omap_get_header(&state.header, &state.header_status);
    operation.omap_get_vals_by_keys({key}, &state.values, &state.status);
  }

  auto on_complete(int shard, boost::system::error_code error) -> rgwrados::shard_io::Result override
  {
    using rgwrados::shard_io::Result;
    auto& state = states[shard];
    if (error) {
      state.status = error.value() == ENOENT ? 0 : ceph::from_error_code(error);
      state.values.clear();
      state.header.clear();
      return error.value() == ENOENT ? Result::Success : Result::Error;
    }
    try {
      if (state.header_status < 0) { state.status = state.header_status; }
      rgw_bucket_dir_header header;
      if (state.status >= 0 && state.header.length()) {
        if (state.header.length() > maximum_metadata_inventory_control_bytes) {
          state.status = -EIO;
        } else {
          auto input = state.header.cbegin();
          decode(header, input);
          if (!input.end()) { state.status = -EIO; }
        }
      }
      if (state.status >= 0 && !state.values.empty()) {
        const auto found = state.values.find(key);
        if (state.values.size() != 1 || found == state.values.end() ||
            found->second.length() > cls::rgw::maximum_multipart_admission_owner_bytes + 64) {
          state.status = -EIO;
        } else {
          auto input = found->second.cbegin();
          cls::rgw::multipart_admission_record record;
          decode(record, input);
          state.status = !input.end() || !record.revision ||
            (record.owner.empty() && (record.closed || !record.source_protocol_required))
            ? -EIO : 0;
          if (!state.header.length()) { state.status = -EIO; }
          state.closed = record.closed;
          if (record.source_protocol_required) { state.mode = metadata_index_mode::source_protocol; }
        }
      }
      if (header.multipart_ordered) {
        if (state.mode != metadata_index_mode::source_protocol) { state.status = -EIO; }
        state.mode = metadata_index_mode::ordered_v1;
      }
    } catch (const std::bad_alloc&) {
      state.status = -ENOMEM;
    } catch (...) {
      state.status = -EIO;
    }
    state.values.clear(); // Retain only statuses; encoded replies scale with active I/O.
    state.header.clear();
    return Result::Success;
  }
};

struct multipart_layout_writer final : rgwrados::shard_io::RadosWriter
{
  std::optional<cls_rgw_reshard_status> status;
  metadata_index_mode mode;

  multipart_layout_writer(const DoutPrefixProvider& dpp, executor_type executor,
                          librados::IoCtx& pool, std::optional<cls_rgw_reshard_status> status,
                          metadata_index_mode mode)
    : RadosWriter(dpp, std::move(executor), pool), status(status), mode(mode) {}

  void prepare_write(int, librados::ObjectWriteOperation& operation) override
  {
    operation.assert_exists();
    ceph::buffer::list input;
    if (status) {
      cls_rgw_set_bucket_resharding_op request;
      request.entry.reshard_status = *status;
      encode(request, input);
      operation.exec(cls::rgw::method::set_bucket_multipart_resharding, input);
    } else {
      if (mode == metadata_index_mode::ordered_v1) {
        operation.exec(cls::rgw::method::bucket_require_multipart_listing, input);
      } else {
        operation.exec(cls::rgw::method::bucket_require_multipart_protocol, input);
      }
    }
  }
};

int write_multipart_layout(const DoutPrefixProvider& dpp, RGWRados& rados,
                           const RGWBucketInfo& bucket, const rgw::bucket_index_layout_generation& layout,
                           std::optional<cls_rgw_reshard_status> status,
                           metadata_index_mode mode, optional_yield y)
{
  if (layout.layout.type != rgw::BucketIndexType::Normal) {
    return -ENOTSUP;
  }
  librados::IoCtx pool;
  std::map<int, std::string> objects;
  const auto opened = rados.svc.bi_rados->open_bucket_index(
    &dpp, bucket, std::nullopt, layout, &pool, &objects, nullptr);
  if (opened < 0) {
    return opened;
  }
  if (!valid_inventory_index_objects(objects, layout)) {
    return -EIO;
  }
  const auto concurrency = rados.ctx()->_conf->rgw_bucket_index_max_aio;
  if (!concurrency) {
    return -EINVAL;
  }
  boost::asio::any_io_executor executor = y
    ? boost::asio::any_io_executor {y.get_yield_context().get_executor()}
    : boost::asio::any_io_executor {boost::asio::make_strand(boost::asio::system_executor {})};
  multipart_layout_writer writer {dpp, std::move(executor), pool, status, mode};
  boost::system::error_code error;
  if (y) {
    rgwrados::shard_io::async_writes(writer, objects, concurrency, y.get_yield_context()[error]);
  } else {
    maybe_warn_about_blocking(&dpp);
    rgwrados::shard_io::async_writes(writer, objects, concurrency, ceph::async::use_blocked[error]);
  }
  return ceph::from_error_code(error);
}

auto open_inventory_index(const DoutPrefixProvider& dpp, RGWRados& rados,
                          const RGWBucketInfo& bucket, metadata_inventory_run& run,
                          const metadata_projection_pass initial)
  -> std::expected<librados::IoCtx, int>
{
  librados::IoCtx pool;
  std::map<int, std::string> objects;
  const auto status = rados.svc.bi_rados->open_bucket_index(
    &dpp, bucket, std::nullopt, run.layout, &pool, &objects, nullptr);
  if (status < 0) {
    return std::unexpected {status};
  }
  if (!valid_inventory_index_objects(objects, run.layout) || pool.get_id() < 0) {
    return std::unexpected {-EIO};
  }
  if (!run.projection) {
    auto& progress = run.projection.emplace();
    progress.pool_id = pool.get_id();
    progress.pool_namespace = pool.get_namespace();
    progress.pass = initial;
    auto remaining = maximum_metadata_inventory_control_bytes;
    for (const auto& [id, object] : objects) {
      if (object.size() + 22 > remaining) {
        return std::unexpected {-E2BIG};
      }
      remaining -= object.size() + 22;
      progress.shards.push_back({object});
    }
  }
  const auto& progress = *run.projection;
  if (progress.pool_id != pool.get_id() || progress.pool_namespace != pool.get_namespace() ||
      progress.shards.size() != objects.size()) {
    return std::unexpected {-ESTALE};
  }
  for (const auto& [id, object] : objects) {
    if (progress.shards[id].object != object) {
      return std::unexpected {-ESTALE};
    }
  }
  return pool;
}

auto inventory_admission_owner(rgw_rados_ref& control) -> std::expected<std::string, int>
{
  const auto pool = control.ioctx.get_id();
  const auto space = control.ioctx.get_namespace();
  if (pool < 0 || control.obj.oid.empty()) {
    return std::unexpected {-EINVAL};
  }
  if (space.size() + control.obj.oid.size() > cls::rgw::maximum_multipart_admission_owner_bytes - 32) {
    return std::unexpected {-E2BIG};
  }
  ceph::buffer::list bytes;
  ceph::encode(pool, bytes);
  ceph::encode(space, bytes);
  ceph::encode(control.obj.oid, bytes);
  return std::string {"MPU-owner-v1:"} + bytes.to_str();
}

template <typename Protocol>
auto read_inventory_index(const DoutPrefixProvider& dpp, librados::IoCtx& pool,
                          const std::string& object, const Protocol protocol,
                          const typename Protocol::input_type& request, const optional_yield y,
                          const std::optional<cls::rgw::multipart_admission_request>& guard = std::nullopt)
  -> typename Protocol::completion_type
{
  typename Protocol::completion_type reply = std::unexpected {-EIO};
  cls::rgw::multipart_admission_protocol::completion_type admission = std::unexpected {-EIO};
  librados::ObjectReadOperation operation;
  if (guard) {
    cls::append(operation, cls::rgw::multipart_admission, *guard,
      [&admission](auto result) noexcept { admission = std::move(result); });
  }
  cls::append(operation, protocol, request,
    [&reply](typename Protocol::completion_type result) noexcept { reply = std::move(result); });
  const auto status = rgw_rados_operate(&dpp, pool, object, std::move(operation), nullptr, y);
  if (status >= 0 && guard && (!admission || !admission->closed ||
       admission->owner != guard->owner || admission->revision != guard->revision)) {
    return std::unexpected {admission ? -ESTALE : admission.error()};
  }
  return status < 0 ? typename Protocol::completion_type {std::unexpected {status}} : std::move(reply);
}

template <typename Protocol>
auto write_inventory_index(
  const DoutPrefixProvider& dpp, librados::IoCtx& pool, const std::string& object,
  const Protocol protocol, const typename Protocol::input_type& request, const optional_yield y,
  std::uint64_t *epoch = nullptr) -> typename Protocol::completion_type
{
  ceph::buffer::list bytes;
  int method_status = -EIO;
  librados::ObjectWriteOperation operation;
  operation.assert_exists();
  cls::append_raw(operation, protocol, request, &bytes, &method_status);
  const auto status = rgw_rados_operate(
    &dpp, pool, object, std::move(operation), y, librados::OPERATION_RETURNVEC, nullptr, epoch);
  if (status < 0) {
    return std::unexpected {status};
  }
  return cls::decode_reply<Protocol>(method_status, bytes);
}

} // anonymous namespace

static auto read_multipart_index_mode(const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const bool require_open, const optional_yield y) noexcept
  -> std::expected<metadata_index_mode, int>
try
{
  if (bucket.layout.current_index.layout.type != rgw::BucketIndexType::Normal) {
    return metadata_index_mode::physical;
  }
  if (!rados.svc.bi_rados) { return std::unexpected {-EIO}; }
  librados::IoCtx pool;
  std::map<int, std::string> objects;
  const auto opened = rados.svc.bi_rados->open_bucket_index(
    &dpp, bucket, std::nullopt, bucket.layout.current_index, &pool, &objects, nullptr);
  if (opened < 0) {
    return std::unexpected {opened};
  }
  if (!valid_inventory_index_objects(objects, bucket.layout.current_index)) {
    return std::unexpected {-EIO};
  }
  const auto concurrency = rados.ctx()->_conf->rgw_bucket_index_max_aio;
  if (!concurrency) {
    return std::unexpected {-EINVAL};
  }
  std::vector<admission_preflight_state> states(objects.size());
  boost::asio::any_io_executor executor = y
    ? boost::asio::any_io_executor {y.get_yield_context().get_executor()}
    : boost::asio::any_io_executor {boost::asio::make_strand(boost::asio::system_executor {})};
  admission_preflight_reader reader {dpp, std::move(executor), pool, states};
  boost::system::error_code error;
  if (y) {
    rgwrados::shard_io::async_reads(reader, objects, concurrency, y.get_yield_context()[error]);
  } else {
    maybe_warn_about_blocking(&dpp);
    rgwrados::shard_io::async_reads(reader, objects, concurrency, ceph::async::use_blocked[error]);
  }
  if (error) {
    return std::unexpected {ceph::from_error_code(error)};
  }
  for (const auto& state : states) {
    if (state.status < 0) {
      return std::unexpected {state.status};
    }
    if (require_open && state.closed) { return std::unexpected {-EBUSY}; }
  }
  const auto ordered = std::ranges::count(states, metadata_index_mode::ordered_v1,
                                         &admission_preflight_state::mode);
  if (ordered && static_cast<std::size_t>(ordered) != states.size()) {
    return std::unexpected {-EAGAIN};
  }
  return std::ranges::max_element(states, {}, &admission_preflight_state::mode)->mode;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto check_multipart_admission(const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, optional_yield y) noexcept -> std::expected<metadata_index_mode, int>
{
  return read_multipart_index_mode(dpp, rados, bucket, true, y);
}

auto multipart_upload_listing_mode(const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, optional_yield y) noexcept -> std::expected<metadata_index_mode, int>
{
  return read_multipart_index_mode(dpp, rados, bucket, false, y);
}

int require_multipart_protocol(const DoutPrefixProvider& dpp, RGWRados& rados,
                              const RGWBucketInfo& bucket,
                              const rgw::bucket_index_layout_generation& layout,
                              metadata_index_mode mode, optional_yield y) noexcept
try
{
  if (mode == metadata_index_mode::physical) { return -EINVAL; }
  return write_multipart_layout(dpp, rados, bucket, layout, std::nullopt, mode, y);
}
catch (const std::bad_alloc&) { return -ENOMEM; }
catch (...) { return -EIO; }

int set_multipart_resharding(const DoutPrefixProvider& dpp, RGWRados& rados,
                            const RGWBucketInfo& bucket, cls_rgw_reshard_status status, optional_yield y) noexcept
try
{
  return write_multipart_layout(dpp, rados, bucket, bucket.layout.current_index, status,
                                 metadata_index_mode::physical, y);
}
catch (const std::bad_alloc&) { return -ENOMEM; }
catch (...) { return -EIO; }

static auto seal_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const bool ordered,
  const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored) {
    return std::unexpected {stored.error()};
  }
  auto& run = stored->run;
  if (const auto status = validate_inventory_observation(dpp, rados, bucket, run); status < 0) {
    return std::unexpected {status};
  }
  if (!run.finished() || !run.projection || !run.projection->quiesced()) {
    return std::unexpected {-EBUSY};
  }
  auto opened = open_inventory_index(dpp, rados, bucket, run, metadata_projection_pass::primary);
  if (!opened) {
    return std::unexpected {opened.error()};
  }
  auto& progress = *run.projection;
  const auto planning = ordered ? metadata_projection_pass::activate : metadata_projection_pass::protect;
  const auto completed = ordered ? metadata_projection_pass::active : metadata_projection_pass::protected_protocol;
  if (progress.pass == completed || (!ordered && progress.pass == metadata_projection_pass::active)) {
    return std::move(run);
  }
  if (progress.pass == metadata_projection_pass::complete ||
      (ordered && progress.pass == metadata_projection_pass::protected_protocol)) {
    progress.pass = planning;
    progress.shard = 0;
    const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
    return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
  }
  if (progress.pass != planning) {
    return std::unexpected {-EBUSY};
  }
  auto owner = inventory_admission_owner(control);
  if (!owner) {
    return std::unexpected {owner.error()};
  }
  auto& shard = progress.shards[progress.shard];
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  std::uint64_t epoch = 0;
  const auto revision = *shard.admission_precondition + 1;
  auto sealed = write_inventory_index(dpp, *opened, shard.object, cls::rgw::multipart_projection_seal,
    {.expected_epoch = shard.epoch, .admission = {*owner, revision}, .ordered_listing = ordered}, y, &epoch);
  if (!sealed) {
    return std::unexpected {sealed.error()};
  }
  if ((sealed->revision != revision && (revision == UINT64_MAX || sealed->revision != revision + 1)) ||
      !epoch || epoch < shard.epoch) {
    return std::unexpected {-EIO};
  }
  shard.admission_precondition = sealed->revision - 1;
  shard.epoch = epoch;
  if (++progress.shard == progress.shards.size()) {
    progress.pass = completed;
  }
  const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
  return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
}
catch (const std::bad_alloc&) { return std::unexpected {-ENOMEM}; }
catch (const std::length_error&) { return std::unexpected {-E2BIG}; }
catch (...) { return std::unexpected {-EIO}; }

auto protect_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
{
  return seal_metadata_inventory(dpp, rados, bucket, control, false, y, cancellation_token);
}

auto activate_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, optional_yield y, std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
{
  return seal_metadata_inventory(dpp, rados, bucket, control, true, y, cancellation_token);
}

auto quiesce_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored) {
    return std::unexpected {stored.error()};
  }
  auto& run = stored->run;
  if (const auto status = validate_inventory_observation(dpp, rados, bucket, run); status < 0) {
    return std::unexpected {status};
  }
  const bool planning = !run.projection;
  if ((planning && (run.source != 0 || run.cursor)) ||
      (!planning && (!run.projection->admission_required ||
                     run.projection->pass == metadata_projection_pass::release))) {
    return std::unexpected {-ESTALE};
  }
  auto opened = open_inventory_index(dpp, rados, bucket, run, metadata_projection_pass::inventory);
  if (!opened) {
    return std::unexpected {opened.error()};
  }
  auto& progress = *run.projection;
  if (planning) {
    progress.admission_required = true;
    // Persist the exact cleanup destinations before any external barrier effect.
    const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
    return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
  }
  if (progress.quiesced()) {
    return std::move(run);
  }
  auto owner = inventory_admission_owner(control);
  if (!owner) {
    return std::unexpected {owner.error()};
  }
  auto& shard = *std::ranges::find(progress.shards, false, &metadata_projection_shard::admission_confirmed);
  if (!shard.admission_precondition) {
    auto admission = read_inventory_index(
      dpp, *opened, shard.object, cls::rgw::multipart_admission, cls::rgw::multipart_admission_request {}, y);
    if (!admission) {
      return std::unexpected {admission.error()};
    }
    if (admission->owner == *owner || admission->closed) {
      return std::unexpected {admission->owner == *owner ? -ESTALE : -EBUSY};
    }
    if (admission->revision == std::numeric_limits<std::uint64_t>::max()) {
      return std::unexpected {-EOVERFLOW};
    }
    shard.admission_precondition = admission->revision;
    // Persist the native revision before any close can be submitted. Release can
    // then fence even a delayed caller that outlives this control's abandonment.
    const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
    return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  auto admission = write_inventory_index(dpp, *opened, shard.object, cls::rgw::multipart_admission_transition,
    {.revision = *shard.admission_precondition, .owner = *owner, .closed = true}, y);
  if (!admission) {
    return std::unexpected {admission.error()};
  }
  if (admission->revision != *shard.admission_precondition + 1) {
    return std::unexpected {-EIO};
  }
  shard.admission_confirmed = true;
  const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
  return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
  return std::unexpected {-E2BIG};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto release_metadata_inventory(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored) {
    return std::unexpected {stored.error()};
  }
  auto& run = stored->run;
  std::string cluster;
  if (const auto status = rados.get_rados_handle()->cluster_fsid(&cluster); status < 0) {
    return std::unexpected {status};
  }
  if (cluster != run.sources.front().cluster || bucket.bucket.get_key() != run.sources.front().bucket_key) {
    return std::unexpected {-ESTALE};
  }
  if (!run.projection || !run.projection->admission_required) {
    return std::unexpected {-EINVAL};
  }
  auto& progress = *run.projection;
  if (progress.pass != metadata_projection_pass::release) {
    progress.pass = metadata_projection_pass::release;
    progress.shard = 0;
    progress.after.clear();
    for (auto& shard : progress.shards) {
      shard.epoch = 0;
    }
    // Abandon before removing admission: an in-flight walk loses its control CAS.
    const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
    return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
  }
  if (progress.shard == progress.shards.size()) {
    return std::move(run);
  }
  auto owner = inventory_admission_owner(control);
  if (!owner) {
    return std::unexpected {owner.error()};
  }
  librados::IoCtx pool;
  const auto opened = rados.get_rados_handle()->ioctx_create2(progress.pool_id, pool);
  if (opened == -ENOENT) {
    progress.shard = progress.shards.size(); // The recorded physical pool no longer exists.
  } else {
    if (opened < 0) {
      return std::unexpected {opened};
    }
    pool.set_namespace(progress.pool_namespace);
    if (pool.get_id() != progress.pool_id) {
      return std::unexpected {-ESTALE};
    }
    auto& shard = progress.shards[progress.shard];
    auto admission = read_inventory_index(
      dpp, pool, shard.object, cls::rgw::multipart_admission, cls::rgw::multipart_admission_request {}, y);
    if (!admission && admission.error() != -ENOENT) {
      return std::unexpected {admission.error()};
    }
    if (admission && shard.admission_precondition && admission->revision < *shard.admission_precondition) {
      return std::unexpected {-ESTALE};
    }
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    if (admission && ((admission->closed && admission->owner == *owner) ||
        (!admission->closed && shard.admission_precondition &&
         admission->revision == *shard.admission_precondition))) {
      const auto released = write_inventory_index(dpp, pool, shard.object, cls::rgw::multipart_admission_transition,
        {.revision = admission->revision, .owner = *owner, .closed = false}, y);
      if (!released) {
        return std::unexpected {released.error()};
      }
      if (!released->revision || (released->revision != admission->revision &&
          (admission->revision == UINT64_MAX || released->revision != admission->revision + 1))) {
        return std::unexpected {-EIO};
      }
    }
    ++progress.shard; // Never release a foreign owner's barrier, including after a lost reply.
  }
  const auto status = store_inventory_run(dpp, rados, control, run, stored->epoch, y, cancellation_token);
  return status < 0 ? std::expected<metadata_inventory_run, int> {std::unexpected {status}} : std::move(run);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
  return std::unexpected {-E2BIG};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto advance_metadata_projection(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  rgw_rados_ref& control, const std::uint32_t maximum_visits, const std::uint32_t maximum_bytes,
  const optional_yield y, const std::stop_token cancellation_token) noexcept
  -> std::expected<metadata_inventory_run, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (!maximum_visits || maximum_visits > cls::rgw::multipart_projection_request::maximum_records ||
      !maximum_bytes || maximum_bytes > cls::rgw::multipart_projection_request::maximum_bytes) {
    return std::unexpected {-EINVAL};
  }
  auto stored = load_inventory_run(dpp, rados, control, y);
  if (!stored) {
    return std::unexpected {stored.error()};
  }
  auto& run = stored->run;
  if (const auto status = validate_inventory_observation(dpp, rados, bucket, run); status < 0) {
    return std::unexpected {status};
  }
  if (!run.finished()) {
    return std::unexpected {-EAGAIN};
  }
  if (run.projection && run.projection->admission_required && !run.projection->quiesced()) {
    return std::unexpected {run.projection->pass == metadata_projection_pass::release ? -ESTALE : -EBUSY};
  }
  auto opened = open_inventory_index(dpp, rados, bucket, run, metadata_projection_pass::primary);
  if (!opened) {
    return std::unexpected {opened.error()};
  }
  auto& pool = *opened;
  auto& progress = *run.projection;
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (progress.finished()) {
    return std::move(run); // An immutable historical receipt, not a fresh readiness check.
  }
  if (progress.pass == metadata_projection_pass::protect || progress.pass == metadata_projection_pass::activate) {
    return std::unexpected {-EBUSY};
  }
  if (progress.pass == metadata_projection_pass::inventory) {
    progress.pass = metadata_projection_pass::primary;
  }
  auto& shard = progress.shards[progress.shard];
  std::optional<cls::rgw::multipart_admission_request> guard;
  if (progress.admission_required && progress.pass != metadata_projection_pass::epochs) {
    auto owner = inventory_admission_owner(control);
    if (!owner) {
      return std::unexpected {owner.error()};
    }
    guard.emplace(std::move(*owner), *shard.admission_precondition + 1);
  }
  if (progress.pass == metadata_projection_pass::epochs) {
    // The audited native version also binds admission and reshard state. Recheck
    // a bounded group before saving its cursor, with no repeated scans or guards.
    const auto limit = std::min(progress.shards.size(), std::size_t {progress.shard} + maximum_visits);
    for (; progress.shard < limit; ++progress.shard) {
      if (cancellation_token.stop_requested()) {
        return std::unexpected {-ECANCELED};
      }
      const auto& checking = progress.shards[progress.shard];
      librados::ObjectReadOperation operation;
      operation.assert_exists();
      operation.assert_version(checking.epoch);
      const auto status = rgw_rados_operate(&dpp, pool, checking.object, std::move(operation), nullptr, y);
      if (status < 0) {
        return std::unexpected {status == -ERANGE || status == -EOVERFLOW ? -ESTALE : status};
      }
    }
    if (progress.shard == progress.shards.size()) {
      progress.pass = metadata_projection_pass::complete;
    }
  } else if (progress.pass == metadata_projection_pass::primary) {
    cls::rgw::multipart_projection_request request;
    request.after = progress.after;
    request.expected_epoch = shard.epoch;
    request.maximum = maximum_visits;
    request.byte_limit = maximum_bytes;
    auto page = read_inventory_index(dpp, pool, shard.object, cls::rgw::multipart_projection, request, y, guard);
    if (!page) {
      return std::unexpected {page.error()};
    }
    if (!page->epoch || (shard.epoch && shard.epoch != page->epoch)) {
      return std::unexpected {page->epoch ? -ESTALE : -EIO};
    }
    if (page->visited > request.maximum || page->verified > page->visited ||
        (page->truncated && (!page->visited || page->next <= progress.after ||
                             !page->next.starts_with(metadata_index_prefix))) ||
        (!page->truncated && !page->next.empty())) {
      return std::unexpected {-EIO};
    }
    shard.epoch = page->epoch;
    if (page->truncated) {
      progress.after = std::move(page->next);
    } else {
      progress.pass = metadata_projection_pass::reverse;
      progress.after.clear();
    }
  } else {
    cls::rgw::multipart_candidates_request request;
    request.after = progress.after;
    request.expected_epoch = shard.epoch;
    request.maximum = maximum_visits;
    request.byte_limit = maximum_bytes;
    auto page = read_inventory_index(dpp, pool, shard.object, cls::rgw::multipart_candidates, request, y, guard);
    if (!page) {
      return std::unexpected {page.error()};
    }
    if (!page->epoch || page->epoch != shard.epoch) {
      return std::unexpected {page->epoch ? -ESTALE : -EIO};
    }
    if (page->candidates.size() > maximum_visits ||
        (page->truncated && (page->candidates.empty() || page->next <= progress.after ||
                             !decode_upload_order(page->next))) ||
        (!page->truncated && !page->next.empty())) {
      return std::unexpected {-EIO};
    }
    if (page->truncated) {
      progress.after = std::move(page->next);
    } else {
      progress.after.clear();
      progress.pass = metadata_projection_pass::primary;
      if (++progress.shard == progress.shards.size()) {
        progress.shard = 0;
        progress.pass = metadata_projection_pass::epochs;
      }
    }
  }
  const auto status = store_inventory_run(
    dpp, rados, control, run, stored->epoch, y, cancellation_token);
  if (status < 0) {
    return std::unexpected {status};
  }
  return std::move(run);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
  return std::unexpected {-E2BIG};
}
catch (...)
{
  return std::unexpected {-EIO};
}

} // namespace rgw::multipart
