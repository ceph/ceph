// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include <algorithm>
#include <functional>
#include <map>
#include <ranges>
#include <set>
#include <cerrno>
#include <limits>
#include <string>
#include <vector>
#include <utility>
#include <iterator>
#include <string_view>
#include <type_traits>

#include <fmt/format.h>

#include <boost/algorithm/string.hpp>

#include "objclass/objclass.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_const.h"
#include "cls/rgw/cls_rgw_datum.h"
#include "cls/rgw/cls_rgw_protocol.h"
#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "cls/rgw/cls_rgw_salad_source.h"
#include "rgw/datum/adapters/cls/write.h"
#include "driver/rados/rgw_multipart_index.h"
#include "rgw_multipart_meta_filter.h"
#include "common/strtol.h"
#include "common/escape.h"
#include "osd/osd_types.h"

#include <boost/lexical_cast.hpp>

using std::pair;
using std::list;
using std::map;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::make_timespan;
using ceph::real_clock;
using ceph::real_time;
using ceph::timespan;

CLS_VER(1,0)
CLS_NAME(rgw)

// special logging for bucket index transaction instrumentation; if
// instrumenting, log at level 0 and include string "BITX" in log
// message to make entries easier to find
#define CLS_LOG_BITX(is_bitx, level, fmt, ...) \
  if (is_bitx) \
  { CLS_LOG(0, "BITX: " fmt, ##__VA_ARGS__); } \
  else { CLS_LOG(level, fmt, ##__VA_ARGS__); }

// No UTF-8 character can begin with 0x80, so this is a safe indicator
// of a special bucket-index entry for the first byte. Note: although
// it has no impact, the 2nd, 3rd, or 4th byte of a UTF-8 character
// may be 0x80.
constexpr unsigned char BI_PREFIX_CHAR = 0x80;

#define BI_BUCKET_OBJS_INDEX          0
#define BI_BUCKET_LOG_INDEX           1
#define BI_BUCKET_OBJ_INSTANCE_INDEX  2
#define BI_BUCKET_OLH_DATA_INDEX      3
#define BI_BUCKET_RESHARD_LOG_INDEX   4
#define BI_BUCKET_SALAD_OUTBOX_EVENT_INDEX   5
#define BI_BUCKET_SALAD_OUTBOX_RECEIPT_INDEX 6
#define BI_BUCKET_SALAD_OUTBOX_STAGE_INDEX   7
#define BI_BUCKET_SALAD_SOURCE_WORK_INDEX     8
#define BI_BUCKET_SALAD_SOURCE_OPEN_INDEX     9
#define BI_BUCKET_SALAD_SOURCE_STATE_INDEX   10
#define BI_BUCKET_SALAD_RETENTION_INDEX      11
#define BI_BUCKET_SALAD_CATALOG_GENERATION_INDEX 12
#define BI_BUCKET_MULTIPART_ORDER_INDEX 13

#define BI_BUCKET_LAST_INDEX         14

static std::string bucket_index_prefixes[] = { "", /* special handling for the objs list index */
					       "0_",     /* bucket log index */
					       "1000_",  /* obj instance index */
					       "1001_",  /* olh data index */
					       "2001_",   /* reshard log index */
					       "3000_",   /* SALad outbox event */
					       "3001_",   /* SALad outbox receipt */
					       "3002_",   /* SALad staged outbox */
					       "3003_",   /* SALad source work */
					       "3004_",   /* SALad open-work index */
					       "3005_",   /* SALad source state */
					       "3006_",   /* SALad retention */
					       "3007_",   /* SALad catalog generation */
					       string(::rgw::multipart::ordered_upload_prefix.substr(1)),

					       /* this must be the last index */
					       "9999_" };

// this string is greater than all ascii plain entries and less than
// all special entries
static const std::string BI_PREFIX_BEGIN = string(1, static_cast<char>(BI_PREFIX_CHAR));

// this string is greater than all special entries and less than all
// non-ascii plain entries
static const std::string BI_PREFIX_END = string(1, static_cast<char>(BI_PREFIX_CHAR)) +
    bucket_index_prefixes[BI_BUCKET_LAST_INDEX];

/* Returns whether parameter is not a key for a special entry. Empty
 * strings are considered plain also, so, for example, an empty marker
 * is also considered plain. TODO: check to make sure all callers are
 * using appropriately.
 */
static bool bi_is_plain_entry(const std::string& s) {
  return (s.empty() || static_cast<unsigned char>(s[0]) != BI_PREFIX_CHAR);
}

static int bi_entry_type(const string& s)
{
  if (bi_is_plain_entry(s)) {
    return BI_BUCKET_OBJS_INDEX;
  }

  for (size_t i = 1;
       i < sizeof(bucket_index_prefixes) / sizeof(bucket_index_prefixes[0]);
       ++i) {
    const string& t = bucket_index_prefixes[i];

    if (s.compare(1, t.size(), t) == 0) {
      return i;
    }
  }

  return -EINVAL;
}

/**
 * return: Plain, Instance, OLH or Invalid
 */
BIIndexType bi_type(const string& s, const string& prefix ="")
{
  int ret = bi_entry_type(s.substr(prefix.size()));
  if (ret < 0) {
    return BIIndexType::Invalid;
  } else if (ret == 0) {
    return BIIndexType::Plain;
  }
  return (BIIndexType)ret;
}

static void get_time_key(real_time& ut, string *key)
{
  char buf[32];
  ceph_timespec ts = ceph::real_clock::to_ceph_timespec(ut);
  snprintf(buf, 32, "%011llu.%09u", (unsigned long long)ts.tv_sec, (unsigned int)ts.tv_nsec);
  *key = buf;
}

static void get_index_ver_key(cls_method_context_t hctx, uint64_t index_ver, string *key)
{
  char buf[48];
  snprintf(buf, sizeof(buf), "%011llu.%llu.%d", (unsigned long long)index_ver,
           (unsigned long long)cls_current_version(hctx),
           cls_current_subop_num(hctx));
  *key = buf;
}

static const std::string SALAD_OUTBOX_EVENT_PREFIX =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_OUTBOX_EVENT_INDEX];
static const std::string SALAD_OUTBOX_STAGE_PREFIX =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_OUTBOX_STAGE_INDEX];
static const std::string SALAD_SOURCE_WORK_PREFIX =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_SOURCE_WORK_INDEX];
static const std::string SALAD_SOURCE_OPEN_PREFIX =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_SOURCE_OPEN_INDEX];
static const std::string SALAD_SOURCE_STATE_KEY =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_SOURCE_STATE_INDEX];
static const std::string SALAD_RETENTION_PREFIX =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_RETENTION_INDEX];
static const std::string SALAD_CATALOG_GENERATION_KEY =
  std::string(1, static_cast<char>(BI_PREFIX_CHAR)) +
  bucket_index_prefixes[BI_BUCKET_SALAD_CATALOG_GENERATION_INDEX];
// Keep the administrative epoch out of the record read by every operation:
static const std::string SALAD_CATALOG_EXECUTION_KEY =
  SALAD_CATALOG_GENERATION_KEY + "execution";
static const std::string SALAD_CATALOG_PREPARATION_KEY =
  SALAD_CATALOG_GENERATION_KEY + "preparation";
// Named records fence replays; ordered active rows expose the oldest pin in
// one OMAP read:
static const std::string SALAD_RETENTION_RECORD_PREFIX =
  SALAD_RETENTION_PREFIX + "0_";
static const std::string SALAD_RETENTION_ACTIVE_PREFIX =
  SALAD_RETENTION_PREFIX + "1_";

static bool valid_salad_source_text(
  const std::string_view value,
  const std::size_t maximum,
  const bool empty = true)
{
  return (empty || !value.empty()) && value.size() <= maximum &&
         std::string_view::npos == value.find('\0');
}

static int validate_salad_source_identity(
  const rgw_cls_salad_source_identity& identity)
{
  if (rgw_cls_salad_source_identity::schema != identity.schema_version ||
      !valid_salad_source_text(
        identity.token,
        rgw_cls_salad_source_identity::maximum_token_bytes, false) ||
      !valid_salad_source_text(
        identity.tenant,
        rgw_cls_salad_source_identity::maximum_identity_bytes) ||
      !valid_salad_source_text(
        identity.bucket_name,
        rgw_cls_salad_source_identity::maximum_identity_bytes, false) ||
      !valid_salad_source_text(
        identity.bucket_instance,
        rgw_cls_salad_source_identity::maximum_identity_bytes, false) ||
      !valid_salad_source_text(
        identity.object_name,
        rgw_cls_salad_source_identity::maximum_object_bytes, false) ||
      !identity.object_namespace.empty() ||
      !valid_salad_source_text(
        identity.object_instance,
        rgw_cls_salad_source_identity::maximum_identity_bytes) ||
      !valid_salad_source_text(
        identity.locator,
        rgw_cls_salad_source_identity::maximum_locator_bytes)) {
    return -EINVAL;
  }

  switch (identity.kind) {
  default:
    return -EINVAL;
  case rgw_cls_salad_source_work_kind::write:
  case rgw_cls_salad_source_work_kind::remove:
  case rgw_cls_salad_source_work_kind::link:
  case rgw_cls_salad_source_work_kind::unlink:
  case rgw_cls_salad_source_work_kind::repair:
    return 0;
  }
}

static bool salad_source_identity_matches(
  const rgw_cls_salad_source_identity& identity,
  const cls_rgw_obj_key& key,
  const std::string& locator)
{
  const auto object = rgw_obj_key {key};

  return object.name == identity.object_name &&
         object.ns == identity.object_namespace &&
         key.instance == identity.object_instance &&
         locator == identity.locator;
}

static bool same_salad_source_object(
  const rgw_cls_salad_source_identity& left,
  const rgw_cls_salad_source_identity& right)
{
  return left.tenant == right.tenant &&
         left.bucket_name == right.bucket_name &&
         left.bucket_instance == right.bucket_instance &&
         left.object_name == right.object_name &&
         left.object_namespace == right.object_namespace &&
         left.object_instance == right.object_instance &&
         left.locator == right.locator;
}

static bool salad_source_work_terminal(
  const rgw_cls_salad_source_work& work)
{
  return rgw_cls_salad_source_work_state::published == work.state ||
         rgw_cls_salad_source_work_state::no_op == work.state ||
         rgw_cls_salad_source_work_state::invalidated == work.state;
}

static void suppress_salad_outbox(
  std::optional<rgw_cls_salad_outbox_entry>& event);

static void invalidate_salad_outbox(
  std::optional<rgw_cls_salad_outbox_entry>& event,
  std::string reason);

static int validate_salad_source_work(
  const rgw_cls_salad_source_work& work)
{
  if (rgw_cls_salad_source_work::schema != work.schema_version ||
      0 == work.position || validate_salad_source_identity(work.identity) < 0 ||
      rgw_cls_salad_source_work::maximum_repair_attempts < work.attempts ||
      rgw_cls_salad_source_work::maximum_invalidation_bytes <
        work.invalidation_reason.size() ||
      std::string::npos != work.invalidation_reason.find('\0')) {
    return -EINVAL;
  }

  switch (work.state) {
  default:
    return -EINVAL;
  case rgw_cls_salad_source_work_state::open:
  case rgw_cls_salad_source_work_state::awaiting_join:
    return 0 == work.event_position &&
           0 == work.invalidation_generation &&
           work.invalidation_reason.empty()
      ? 0
      : -EINVAL;
  case rgw_cls_salad_source_work_state::no_op:
    return 0 == work.retry_after && 0 == work.event_position &&
           0 == work.invalidation_generation &&
           work.invalidation_reason.empty()
      ? 0
      : -EINVAL;
  case rgw_cls_salad_source_work_state::published:
    return 0 == work.retry_after && 0 != work.event_position &&
           0 == work.invalidation_generation &&
           work.invalidation_reason.empty()
      ? 0
      : -EINVAL;
  case rgw_cls_salad_source_work_state::invalidated:
    return 0 == work.retry_after && 0 == work.event_position &&
           0 != work.invalidation_generation &&
           !work.invalidation_reason.empty()
      ? 0
      : -EINVAL;
  }
}

static bool salad_source_entry_admitted(
  const rgw_bucket_dir_entry& entry)
{
  const auto object = rgw_obj_key {entry.key};
  const auto delete_marker = entry.is_delete_marker();
  const auto visible_category = RGWObjCategory::Main == entry.meta.category ||
    RGWObjCategory::CloudTiered == entry.meta.category ||
    (delete_marker && RGWObjCategory::None == entry.meta.category);
  const auto valid_existence = delete_marker
    ? !entry.exists
    : entry.exists;

  return object.ns.empty() && entry.is_valid() &&
         !entry.is_common_prefix() && visible_category &&
         valid_existence;
}

static bool salad_source_entry_current(
  const rgw_bucket_dir_entry& entry)
{
  return entry.is_current() &&
         (entry.key.instance.empty() ||
          0 != (entry.flags & rgw_bucket_dir_entry::FLAG_VER));
}

static rgw_bucket_dir_entry salad_source_entry_for(
  const rgw_cls_salad_source_exact_change& change)
{
  rgw_bucket_dir_entry entry;
  entry.key = change.key;
  entry.ver = change.head_version;
  entry.locator = change.locator;
  entry.exists = change.exists;
  entry.meta = change.meta;
  entry.flags = change.flags;
  entry.versioned_epoch = change.versioned_epoch;

  return entry;
}

static int append_salad_source_exact_change(
  std::optional<rgw_cls_salad_outbox_entry>& event,
  const rgw_bucket_dir_entry& entry,
  const rgw_cls_salad_source_exact_action action)
{
  if (!event) {
    return 0;
  }

  if (!event->apply_mutations) {
    return 0;
  }

  if (!salad_source_entry_admitted(entry)) {
    invalidate_salad_outbox(
      event, "source mutation crossed the projection boundary");

    return 0;
  }

  const auto object = rgw_obj_key {entry.key};

  if (object.name != event->source.object_name ||
      object.ns != event->source.object_namespace) {
    return -EINVAL;
  }

  return cls::rgw::salad::record_exact_change(event->exact_changes, entry, action);
}

template <typename ValueT>
static int read_salad_value(cls_method_context_t hctx,
                            const std::string& key,
                            std::optional<ValueT>& value)
{
  bufferlist encoded;
  const auto result = cls_cxx_map_get_val(hctx, key, &encoded);
  if (-ENOENT == result) {
    value.reset();

    return 0;
  }

  if (result < 0) {
    return result;
  }

  auto input = std::cbegin(encoded);
  try {
    ValueT decoded;
    decode(decoded, input);
    value = std::move(decoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

template <typename ValueT>
static int write_salad_value(cls_method_context_t hctx,
                             const std::string& key,
                             const ValueT& value)
{
  bufferlist encoded;
  encode(value, encoded);

  return cls_cxx_map_set_val(hctx, key, &encoded);
}

static int read_salad_catalog_generation(
  cls_method_context_t hctx,
  std::optional<uint64_t>& active_generation)
{
  std::optional<rgw_cls_salad_catalog_generation> record;
  const auto result = read_salad_value(
    hctx, SALAD_CATALOG_GENERATION_KEY, record);

  if (result < 0) {
    return result;
  }

  // A legacy shard has no record and belongs to RADOS generation zero:
  if (!record) {
    active_generation = 0;

    return 0;
  }

  if (rgw_cls_salad_catalog_generation::schema !=
      record->schema_version) {
    return -EIO;
  }

  active_generation = record->active_generation;

  return 0;
}

static int write_salad_catalog_generation(
  cls_method_context_t hctx,
  std::optional<uint64_t> active_generation)
{
  return write_salad_value(
    hctx, SALAD_CATALOG_GENERATION_KEY,
    rgw_cls_salad_catalog_generation {
      .active_generation = active_generation
    });
}

static int read_salad_catalog_execution(
  cls_method_context_t hctx,
  uint64_t& execution_epoch)
{
  std::optional<uint64_t> stored;
  const auto result = read_salad_value(
    hctx, SALAD_CATALOG_EXECUTION_KEY, stored);

  if (result < 0) {
    return result;
  }

  execution_epoch = stored.value_or(0);

  return 0;
}

static bool valid_salad_catalog_preparation(
  const rgw_cls_salad_catalog_preparation& preparation)
{
  return rgw_cls_salad_catalog_preparation::schema ==
           preparation.schema_version &&
         0 != preparation.transition && 0 != preparation.generation &&
         !std::empty(preparation.source_revision) &&
         std::size(preparation.source_revision) <=
           rgw_cls_salad_catalog_preparation::maximum_source_revision_bytes;
}

static int read_salad_catalog_preparation(
  cls_method_context_t hctx,
  std::optional<rgw_cls_salad_catalog_preparation>& preparation)
{
  const auto result = read_salad_value(
    hctx, SALAD_CATALOG_PREPARATION_KEY, preparation);

  if (result < 0) {
    return result;
  }

  if (preparation && !valid_salad_catalog_preparation(*preparation)) {
    return -EIO;
  }

  return 0;
}

static int write_salad_catalog_transition(
  cls_method_context_t hctx,
  const std::optional<uint64_t> active_generation,
  const uint64_t execution_epoch,
  const std::optional<rgw_cls_salad_catalog_preparation>& preparation)
{
  bufferlist generation;
  encode(rgw_cls_salad_catalog_generation {
    .active_generation = active_generation
  }, generation);

  bufferlist execution;
  encode(execution_epoch, execution);

  map<string, bufferlist> values;
  values.emplace(SALAD_CATALOG_GENERATION_KEY, std::move(generation));
  values.emplace(SALAD_CATALOG_EXECUTION_KEY, std::move(execution));

  if (preparation) {
    bufferlist encoded;
    encode(*preparation, encoded);
    values.emplace(SALAD_CATALOG_PREPARATION_KEY, std::move(encoded));
  }

  const auto result = cls_cxx_map_set_vals(hctx, &values);

  if (result < 0 || preparation) {
    return result;
  }

  return cls_cxx_map_remove_key(hctx, SALAD_CATALOG_PREPARATION_KEY);
}

static int require_salad_bucket_index(cls_method_context_t hctx)
{
  bufferlist encoded;
  const auto result = cls_cxx_map_read_header(hctx, &encoded);

  if (result < 0) {
    return result;
  }

  if (0 == std::size(encoded)) {
    return -EIO;
  }

  auto input = std::cbegin(encoded);
  try {
    rgw_bucket_dir_header header;
    decode(header, input);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

static std::string salad_source_work_key(const std::string& token)
{
  return SALAD_SOURCE_WORK_PREFIX + token;
}

static std::string salad_source_open_key(const uint64_t position)
{
  return SALAD_SOURCE_OPEN_PREFIX + fmt::format("{:016x}", position);
}

static bool valid_salad_source_partition(
  const rgw_cls_salad_source_partition& partition)
{
  if (!valid_salad_source_text(
        partition.invalidation_reason,
        rgw_cls_salad_source_work::maximum_invalidation_bytes)) {
    return false;
  }

  // Version 1 had no source binding and treated any nonzero generation as invalid:
  if (1 == partition.schema_version) {
    return std::empty(partition.source_epoch) &&
           0 == partition.source_invalidation_generation &&
           (0 == partition.invalidation_generation) ==
             std::empty(partition.invalidation_reason);
  }

  if (rgw_cls_salad_source_partition::schema !=
        partition.schema_version) {
    return false;
  }

  if (std::empty(partition.source_epoch)) {
    return 0 == partition.source_invalidation_generation &&
           (0 == partition.invalidation_generation) ==
             std::empty(partition.invalidation_reason);
  }

  return partition.source_invalidation_generation <=
           partition.invalidation_generation &&
         (partition.source_invalidation_generation ==
            partition.invalidation_generation) ==
           std::empty(partition.invalidation_reason) &&
         valid_salad_source_text(
           partition.source_epoch,
           rgw_cls_salad_source_partition::maximum_epoch_bytes,
           false);
}

static int read_salad_source_partition(
  cls_method_context_t hctx,
  rgw_cls_salad_source_partition& partition)
{
  std::optional<rgw_cls_salad_source_partition> stored;
  const auto result = read_salad_value(
    hctx, SALAD_SOURCE_STATE_KEY, stored);
  if (result < 0) {
    return result;
  }

  partition = stored.value_or(rgw_cls_salad_source_partition {});

  return valid_salad_source_partition(partition) ? 0 : -EIO;
}

static int read_salad_source_work(
  cls_method_context_t hctx,
  const std::string& token,
  std::optional<rgw_cls_salad_source_work>& work)
{
  const auto result = read_salad_value(
    hctx, salad_source_work_key(token), work);
  if (result < 0 || !work) {
    return result;
  }

  return validate_salad_source_work(*work) < 0 ? -EIO : 0;
}

static int write_salad_source_work(
  cls_method_context_t hctx,
  const rgw_cls_salad_source_work& work)
{
  if (validate_salad_source_work(work) < 0) {
    return -EINVAL;
  }

  return write_salad_value(
    hctx, salad_source_work_key(work.identity.token), work);
}

struct salad_source_assignment final {
  rgw_cls_salad_source_work work;
  std::optional<rgw_cls_salad_source_partition> updated_partition;
  bool replayed = false;
};

static int assign_salad_source_work(
  cls_method_context_t hctx,
  const rgw_cls_salad_source_identity& identity,
  salad_source_assignment& assignment)
{
  if (validate_salad_source_identity(identity) < 0) {
    return -EINVAL;
  }

  std::optional<rgw_cls_salad_source_work> stored;
  int result = read_salad_source_work(hctx, identity.token, stored);
  if (result < 0) {
    return result;
  }
  if (stored) {
    if (stored->identity != identity) {
      return -EINVAL;
    }

    assignment.work = std::move(*stored);
    assignment.replayed = true;

    return 0;
  }

  rgw_cls_salad_source_partition partition;
  result = read_salad_source_partition(hctx, partition);
  if (result < 0) {
    return result;
  }

  if (std::numeric_limits<uint64_t>::max() == partition.work_high_water) {
    return -EOVERFLOW;
  }

  assignment.work = {
    .position = ++partition.work_high_water,
    .identity = identity
  };
  result = write_salad_source_work(hctx, assignment.work);
  if (result < 0) {
    return result;
  }

  bufferlist token;
  encode(identity.token, token);
  result = cls_cxx_map_set_val(
    hctx, salad_source_open_key(assignment.work.position), &token);
  if (result < 0) {
    return result;
  }

  result = write_salad_value(hctx, SALAD_SOURCE_STATE_KEY, partition);
  if (result < 0) {
    return result;
  }

  assignment.updated_partition.emplace(std::move(partition));

  return 0;
}

static int finish_salad_source_work(
  cls_method_context_t hctx,
  rgw_cls_salad_source_work work,
  const rgw_cls_salad_source_work_state state,
  const uint64_t event_position = 0,
  const uint64_t invalidation_generation = 0,
  std::string invalidation_reason = {})
{
  if (salad_source_work_terminal(work)) {
    return work.state == state && work.event_position == event_position &&
           work.invalidation_generation == invalidation_generation &&
           work.invalidation_reason == invalidation_reason
      ? 0
      : -EINVAL;
  }

  if (rgw_cls_salad_source_work_state::published != state &&
      rgw_cls_salad_source_work_state::no_op != state &&
      rgw_cls_salad_source_work_state::invalidated != state) {
    return -EINVAL;
  }

  if (rgw_cls_salad_source_work_state::no_op == state &&
      rgw_cls_salad_source_work_state::open != work.state) {
    return -EINVAL;
  }

  if ((rgw_cls_salad_source_work_state::published == state) !=
        (0 != event_position) ||
      (rgw_cls_salad_source_work_state::invalidated == state) !=
        (0 != invalidation_generation) ||
      (rgw_cls_salad_source_work_state::invalidated == state) !=
        !invalidation_reason.empty()) {
    return -EINVAL;
  }

  work.state = state;
  work.retry_after = 0;
  work.event_position = event_position;
  work.invalidation_generation = invalidation_generation;
  work.invalidation_reason = std::move(invalidation_reason);
  int result = write_salad_source_work(hctx, work);
  if (result < 0) {
    return result;
  }

  return cls_cxx_map_remove_key(
    hctx, salad_source_open_key(work.position));
}

static int invalidate_salad_source_partition(
  cls_method_context_t hctx,
  const std::string& reason,
  rgw_cls_salad_source_partition& partition,
  std::optional<rgw_cls_salad_source_partition> current = std::nullopt)
{
  if (!valid_salad_source_text(
        reason, rgw_cls_salad_source_work::maximum_invalidation_bytes,
        false)) {
    return -EINVAL;
  }

  if (current) {
    partition = std::move(*current);
  }

  if (!current) {
    const auto result = read_salad_source_partition(hctx, partition);
    if (result < 0) {
      return result;
    }
  }

  if (std::numeric_limits<uint64_t>::max() ==
      partition.invalidation_generation) {
    return -EOVERFLOW;
  }

  ++partition.invalidation_generation;
  partition.invalidation_reason = reason;

  return write_salad_value(hctx, SALAD_SOURCE_STATE_KEY, partition);
}

static int invalidate_salad_source_work(
  cls_method_context_t hctx,
  rgw_cls_salad_source_work work,
  const std::string& reason,
  rgw_cls_salad_source_partition& partition,
  bool& replayed,
  std::optional<rgw_cls_salad_source_partition> current_partition =
    std::nullopt)
{
  replayed = false;
  if (rgw_cls_salad_source_work_state::invalidated == work.state) {
    if (work.invalidation_reason != reason) {
      return -EINVAL;
    }

    replayed = true;
    const auto result = read_salad_source_partition(hctx, partition);
    if (result < 0) {
      return result;
    }

    return partition.invalidation_generation <
             work.invalidation_generation ||
           (partition.invalidation_generation ==
              work.invalidation_generation &&
            partition.invalidation_reason != work.invalidation_reason)
      ? -EIO
      : 0;
  }

  if (salad_source_work_terminal(work)) {
    return -EINVAL;
  }

  const auto result = invalidate_salad_source_partition(
    hctx, reason, partition, std::move(current_partition));
  if (result < 0) {
    return result;
  }

  return finish_salad_source_work(
    hctx, std::move(work), rgw_cls_salad_source_work_state::invalidated,
    0, partition.invalidation_generation, reason);
}

enum struct salad_outbox_form {
  request,
  staged,
  event
};

static int validate_salad_outbox_entry(
  const rgw_cls_salad_outbox_entry& event,
  const salad_outbox_form form)
{
  const auto request = salad_outbox_form::request == form;
  const auto staged = salad_outbox_form::staged == form;

  if (rgw_cls_salad_outbox_entry::schema != event.schema_version ||
      validate_salad_source_identity(event.source) < 0 ||
      rgw_cls_salad_outbox_entry::maximum_mutation_bytes <
        event.mutations.length() ||
      rgw_cls_salad_outbox_entry::maximum_exact_changes <
        event.exact_changes.size() ||
      (request && !event.exact_changes.empty()) ||
      (!request && event.apply_mutations && event.exact_changes.empty()) ||
      (event.apply_mutations && !event.invalidation_reason.empty()) ||
      (event.apply_mutations && event.resolve_exact_epoch &&
       (request ? 0 != event.exact_epoch : 0 == event.exact_epoch)) ||
      (!event.apply_mutations &&
       (0 != event.mutations.length() || event.resolve_exact_epoch ||
        0 != event.exact_epoch || event.defer_until_link ||
        !event.exact_changes.empty())) ||
      (!event.resolve_exact_epoch && 0 != event.exact_epoch) ||
      (event.defer_until_link && (!staged && !request)) ||
      (event.defer_until_link && event.resolve_exact_epoch) ||
      !valid_salad_source_text(
        event.invalidation_reason,
        rgw_cls_salad_source_work::maximum_invalidation_bytes)) {
    return -EINVAL;
  }

  for (auto i = std::size_t {0}; i < event.exact_changes.size(); ++i) {
    const auto& change = event.exact_changes[i];
    switch (change.action) {
    default:
      return -EINVAL;
    case rgw_cls_salad_source_exact_action::upsert:
    case rgw_cls_salad_source_exact_action::remove:
      break;
    }

    const auto entry = salad_source_entry_for(change);
    const auto object = rgw_obj_key {entry.key};
    if (!salad_source_entry_admitted(entry) ||
        object.name != event.source.object_name ||
        object.ns != event.source.object_namespace) {
      return -EINVAL;
    }

    const auto repeated = std::ranges::find_if(
      event.exact_changes.begin(), event.exact_changes.begin() + i,
      [&change](const auto& previous) {
        return previous.key == change.key &&
               previous.versioned_epoch == change.versioned_epoch;
      });
    if (event.exact_changes.begin() + i != repeated) {
      return -EINVAL;
    }

    if (rgw_cls_salad_source_exact_action::upsert == change.action) {
      const auto retained = std::ranges::find_if(
        event.exact_changes.begin(), event.exact_changes.begin() + i,
        [&change](const auto& previous) {
          return rgw_cls_salad_source_exact_action::upsert ==
                   previous.action &&
                 previous.key == change.key;
        });
      if (event.exact_changes.begin() + i != retained) {
        return -EINVAL;
      }
    }
  }

  const auto changes_current = std::ranges::count_if(
    event.exact_changes, [](const auto& change) {
      return salad_source_entry_current(salad_source_entry_for(change));
    });
  const auto retained_current = std::ranges::count_if(
    event.exact_changes, [](const auto& change) {
      return rgw_cls_salad_source_exact_action::upsert == change.action &&
             salad_source_entry_current(salad_source_entry_for(change));
    });

  switch (event.current_action) {
  default:
    return -EINVAL;
  case rgw_cls_salad_current_action::unchanged:
    if (!event.current_instance.empty() || event.current_delete_marker ||
        0 != event.current_epoch || 0 != changes_current) {
      return -EINVAL;
    }
    break;
  case rgw_cls_salad_current_action::set:
    if (!request && 1 != retained_current) {
      return -EINVAL;
    }
    [[fallthrough]];
  case rgw_cls_salad_current_action::clear:
    if (request ||
        (rgw_cls_salad_current_action::clear == event.current_action &&
         (!event.current_instance.empty() || event.current_delete_marker ||
          0 != event.current_epoch || 0 == changes_current ||
          0 != retained_current))) {
      return -EINVAL;
    }
    break;
  }

  if (!request && event.apply_mutations) {
    const auto matches_current = [&event](const auto& change) {
      const auto entry = salad_source_entry_for(change);

      return rgw_cls_salad_source_exact_action::upsert == change.action &&
             salad_source_entry_current(entry) &&
             event.current_instance == entry.key.instance &&
             event.current_delete_marker == entry.is_delete_marker() &&
             event.current_epoch == entry.versioned_epoch;
    };
    const auto current = std::ranges::count_if(
      event.exact_changes, matches_current);
    if ((rgw_cls_salad_current_action::set == event.current_action &&
         1 != current) ||
        (rgw_cls_salad_current_action::clear == event.current_action &&
         0 != current)) {
      return -EINVAL;
    }
  }

  return 0;
}

static void suppress_salad_outbox(
  std::optional<rgw_cls_salad_outbox_entry>& event)
{
  if (!event) {
    return;
  }

  event->mutations.clear();
  event->exact_changes.clear();
  event->current_action = rgw_cls_salad_current_action::unchanged;
  event->current_instance.clear();
  event->current_delete_marker = false;
  event->current_epoch = 0;
  event->resolve_exact_epoch = false;
  event->exact_epoch = 0;
  event->apply_mutations = false;
  event->defer_until_link = false;
  event->invalidation_reason.clear();
}

static void invalidate_salad_outbox(
  std::optional<rgw_cls_salad_outbox_entry>& event,
  std::string reason)
{
  if (event && !event->invalidation_reason.empty()) {
    return;
  }

  suppress_salad_outbox(event);
  if (event) {
    event->invalidation_reason = std::move(reason);
  }
}

static std::string salad_outbox_marker(const uint64_t event_position)
{
  return fmt::format("{:016x}", event_position);
}

static int read_salad_outbox_event(
  cls_method_context_t hctx,
  const uint64_t event_position,
  std::optional<rgw_cls_salad_outbox_entry>& event)
{
  bufferlist encoded;
  const auto result = cls_cxx_map_get_val(
    hctx,
    SALAD_OUTBOX_EVENT_PREFIX + salad_outbox_marker(event_position),
    &encoded);

  if (result < 0) {
    return result;
  }

  event.emplace();
  auto input = std::cbegin(encoded);

  try {
    decode(*event, input);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  if (validate_salad_outbox_entry(
        *event, salad_outbox_form::event) < 0) {
    return -EIO;
  }

  return 0;
}

static bool valid_salad_retention_capture(
  const std::string_view capture) noexcept
{
  // This is an encoded SALad key and intentionally contains NUL separators:
  return !capture.empty() &&
         capture.size() <= rgw_cls_salad_retention::maximum_capture_bytes;
}

static int validate_salad_retention(
  const rgw_cls_salad_retention& retention)
{
  if (rgw_cls_salad_retention::schema != retention.schema_version ||
      !valid_salad_retention_capture(retention.capture)) {
    return -EINVAL;
  }

  switch (retention.state) {
  default:
    return -EINVAL;
  case rgw_cls_salad_retention_state::active:
  case rgw_cls_salad_retention_state::released:
    return 0;
  }
}

static std::string salad_retention_record_key(
  const std::string& capture)
{
  return SALAD_RETENTION_RECORD_PREFIX + capture;
}

static std::string salad_retention_active_key(
  const rgw_cls_salad_retention& retention)
{
  return SALAD_RETENTION_ACTIVE_PREFIX +
         salad_outbox_marker(retention.event_lower) + retention.capture;
}

static int read_salad_retention(
  cls_method_context_t hctx,
  const std::string& capture,
  std::optional<rgw_cls_salad_retention>& retention)
{
  const auto result = read_salad_value(
    hctx, salad_retention_record_key(capture), retention);
  if (result < 0 || !retention) {
    return result;
  }

  return validate_salad_retention(*retention) < 0 ||
         capture != retention->capture
    ? -EIO
    : 0;
}

static int read_salad_active_retention(
  cls_method_context_t hctx,
  const rgw_cls_salad_retention& expected)
{
  std::optional<rgw_cls_salad_retention> retention;
  const auto result = read_salad_value(
    hctx, salad_retention_active_key(expected), retention);
  if (result < 0 || !retention) {
    return result < 0 ? result : -EIO;
  }

  return rgw_cls_salad_retention_state::active != retention->state ||
         *retention != expected
    ? -EIO
    : 0;
}

static int read_oldest_salad_active_retention(
  cls_method_context_t hctx,
  const uint64_t event_high_water,
  std::optional<rgw_cls_salad_retention>& retention)
{
  std::map<std::string, bufferlist> values;
  bool more = false;
  const auto result = cls_cxx_map_get_vals(
    hctx, SALAD_RETENTION_ACTIVE_PREFIX, SALAD_RETENTION_ACTIVE_PREFIX,
    1, &values, &more);
  if (result < 0) {
    return result;
  }

  if (values.empty()) {
    retention.reset();

    return 0;
  }

  const auto& [storage_key, encoded] = *values.begin();
  auto input = encoded.cbegin();
  try {
    rgw_cls_salad_retention decoded;
    decode(decoded, input);
    retention = std::move(decoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return validate_salad_retention(*retention) < 0 ||
         rgw_cls_salad_retention_state::active != retention->state ||
         salad_retention_active_key(*retention) != storage_key ||
         event_high_water < retention->event_lower
    ? -EIO
    : 0;
}

static int write_salad_retention(
  cls_method_context_t hctx,
  const rgw_cls_salad_retention& retention)
{
  if (validate_salad_retention(retention) < 0) {
    return -EINVAL;
  }

  return write_salad_value(
    hctx, salad_retention_record_key(retention.capture), retention);
}

static int write_salad_active_retention(
  cls_method_context_t hctx,
  const rgw_cls_salad_retention& retention)
{
  if (rgw_cls_salad_retention_state::active != retention.state) {
    return -EINVAL;
  }

  return write_salad_value(
    hctx, salad_retention_active_key(retention), retention);
}

static void encode_salad_retention_update(
  const rgw_cls_salad_retention& retention,
  bufferlist& output)
{
  encode(rgw_cls_salad_retention_update_ret {
    .event_lower = retention.event_lower,
    .state = retention.state
  }, output);
}

static std::string salad_outbox_stage_key(const std::string& token)
{
  return SALAD_OUTBOX_STAGE_PREFIX + token;
}

static int read_salad_source_stage(
  cls_method_context_t hctx,
  const std::string& token,
  std::optional<rgw_cls_salad_outbox_entry>& event)
{
  bufferlist encoded;
  const auto result = cls_cxx_map_get_val(
    hctx, salad_outbox_stage_key(token), &encoded);
  if (-ENOENT == result) {
    event.reset();

    return 0;
  }

  if (result < 0) {
    return result;
  }

  auto input = encoded.cbegin();
  try {
    rgw_cls_salad_outbox_entry decoded;
    decode(decoded, input);
    event = std::move(decoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

static int salad_metadata_prefix_pending(cls_method_context_t hctx,
                                         const std::string& prefix,
                                         bool& pending)
{
  std::map<std::string, bufferlist> values;
  bool more = false;
  const auto result = cls_cxx_map_get_vals(
    hctx, prefix, prefix, 1, &values, &more);
  if (result < 0) {
    return result;
  }

  pending = !values.empty();

  return 0;
}

static int salad_metadata_pending(cls_method_context_t hctx, bool& pending)
{
  int result = salad_metadata_prefix_pending(
    hctx, SALAD_OUTBOX_EVENT_PREFIX, pending);
  if (result < 0 || pending) {
    return result;
  }

  result = salad_metadata_prefix_pending(
    hctx, SALAD_OUTBOX_STAGE_PREFIX, pending);
  if (result < 0 || pending) {
    return result;
  }

  return salad_metadata_prefix_pending(
    hctx, SALAD_SOURCE_OPEN_PREFIX, pending);
}

static bool same_salad_source_request(
  const rgw_cls_salad_outbox_entry& left,
  const rgw_cls_salad_outbox_entry& right)
{
  return left.schema_version == right.schema_version &&
         left.source == right.source &&
         left.mutations.contents_equal(right.mutations) &&
         left.resolve_exact_epoch == right.resolve_exact_epoch &&
         left.apply_mutations == right.apply_mutations &&
         left.defer_until_link == right.defer_until_link &&
         left.invalidation_reason == right.invalidation_reason;
}

static int salad_outbox_replayed(
  cls_method_context_t hctx,
  std::optional<rgw_cls_salad_outbox_entry>& event,
  std::optional<salad_source_assignment>& source_assignment,
  bool& replayed,
  const bool require_preassigned_work = false)
{
  replayed = false;
  if (!event) {
    return 0;
  }

  const auto validation = validate_salad_outbox_entry(
    *event, salad_outbox_form::request);
  if (validation < 0) {
    return validation;
  }

  source_assignment.emplace();
  auto result = assign_salad_source_work(
    hctx, event->source, *source_assignment);
  if (result < 0) {
    return result;
  }

  if (require_preassigned_work && !source_assignment->replayed) {
    invalidate_salad_outbox(
      event, "metadata source work was not assigned during prepare");
  }

  if (!source_assignment->replayed &&
      rgw_cls_salad_source_work_state::open != source_assignment->work.state) {
    return -EIO;
  }

  if (salad_source_work_terminal(source_assignment->work)) {
    replayed = true;

    return 0;
  }

  if (rgw_cls_salad_source_work_state::awaiting_join !=
      source_assignment->work.state) {
    return 0;
  }

  std::optional<rgw_cls_salad_outbox_entry> staged;
  result = read_salad_source_stage(
    hctx, event->source.token, staged);
  if (result < 0 || !staged) {
    return result < 0 ? result : -EIO;
  }

  if (validate_salad_outbox_entry(
        *staged, salad_outbox_form::staged) < 0) {
    return -EIO;
  }

  if (!same_salad_source_request(*event, *staged)) {
    return -EINVAL;
  }

  replayed = true;
  return 0;
}

static int stage_salad_source_event(
  cls_method_context_t hctx,
  const std::optional<rgw_cls_salad_outbox_entry>& event,
  const bool awaiting_link,
  std::optional<salad_source_assignment> assignment = std::nullopt,
  bufferlist *completion = nullptr)
{
  if (!event || event->defer_until_link != awaiting_link ||
      validate_salad_outbox_entry(*event, salad_outbox_form::staged) < 0 ||
      (!awaiting_link && !event->apply_mutations)) {
    return -EINVAL;
  }

  bufferlist encoded;
  encode(*event, encoded);
  int result = cls_cxx_map_set_val(
    hctx, salad_outbox_stage_key(event->source.token), &encoded);
  if (result < 0) {
    return result;
  }

  rgw_cls_salad_source_work work;
  if (assignment) {
    work = std::move(assignment->work);
  }

  if (!assignment) {
    std::optional<rgw_cls_salad_source_work> stored;
    result = read_salad_source_work(hctx, event->source.token, stored);
    if (result < 0 || !stored) {
      return result < 0 ? result : -EIO;
    }

    work = std::move(*stored);
  }

  if (work.identity != event->source ||
      rgw_cls_salad_source_work_state::open != work.state) {
    return -EIO;
  }

  work.state = rgw_cls_salad_source_work_state::awaiting_join;

  result = write_salad_source_work(hctx, work);
  if (0 == result && completion) {
    return cls::rgw::salad::encode_completion_reply(
      rgw_cls_salad_source_work_state::awaiting_join, 0, {},
      cls_get_config(hctx)->osd_max_write_op_reply_len, *completion);
  }

  return result;
}

static int read_staged_salad_outbox(
  cls_method_context_t hctx,
  const std::string& token,
  const rgw_cls_salad_outbox_entry& link,
  std::optional<rgw_cls_salad_outbox_entry>& staged)
{
  if (token.empty()) {
    return 0;
  }

  std::optional<rgw_cls_salad_outbox_entry> event;
  const auto result = read_salad_source_stage(hctx, token, event);
  if (result < 0 || !event) {
    return result;
  }
  if (validate_salad_outbox_entry(
        *event, salad_outbox_form::staged) < 0 ||
      !event->defer_until_link ||
      event->source.token != token ||
      !same_salad_source_object(event->source, link.source) ||
      rgw_cls_salad_source_work_kind::write != event->source.kind ||
      rgw_cls_salad_source_work_kind::link != link.source.kind) {
    return -EIO;
  }

  staged = std::move(*event);

  return 0;
}

static int finish_staged_salad_source_work(
  cls_method_context_t hctx,
  const std::optional<std::string>& staged_token,
  const std::string& primary_token,
  const rgw_cls_salad_source_work_state state,
  const uint64_t event_position = 0,
  const uint64_t invalidation_generation = 0,
  const std::string& invalidation_reason = {})
{
  if (!staged_token) {
    return 0;
  }

  if (*staged_token != primary_token) {
    std::optional<rgw_cls_salad_source_work> staged_work;
    const auto result = read_salad_source_work(
      hctx, *staged_token, staged_work);
    if (result < 0 || !staged_work) {
      return result < 0 ? result : -EIO;
    }

    const auto finished = finish_salad_source_work(
      hctx, std::move(*staged_work), state, event_position,
      invalidation_generation, invalidation_reason);
    if (finished < 0) {
      return finished;
    }
  }

  return cls_cxx_map_remove_key(
    hctx, salad_outbox_stage_key(*staged_token));
}

static int write_salad_outbox(
  cls_method_context_t hctx,
  const std::optional<rgw_cls_salad_outbox_entry>& event,
  std::optional<salad_source_assignment> assignment = std::nullopt,
  const std::optional<std::string>& staged_token = std::nullopt,
  bufferlist *completion = nullptr,
  std::optional<std::reference_wrapper<cls::rgw::salad::publication_reply>> publication = std::nullopt)
{
  if (!event) {
    return 0;
  }

  const auto validation = validate_salad_outbox_entry(
    *event, salad_outbox_form::event);
  if (validation < 0) {
    return validation;
  }

  rgw_cls_salad_source_work work;
  if (assignment) {
    work = std::move(assignment->work);
  }

  if (!assignment) {
    std::optional<rgw_cls_salad_source_work> stored;
    const auto result = read_salad_source_work(
      hctx, event->source.token, stored);
    if (result < 0 || !stored) {
      return result < 0 ? result : -EIO;
    }

    work = std::move(*stored);
  }

  if (work.identity != event->source) {
    return -EIO;
  }

  int result;
  if (!event->invalidation_reason.empty()) {
    const auto receipt_generation =
      rgw_cls_salad_source_work_state::invalidated == work.state
        ? work.invalidation_generation
        : 0;
    rgw_cls_salad_source_partition partition;
    bool replayed;
    result = invalidate_salad_source_work(
      hctx, std::move(work), event->invalidation_reason,
      partition, replayed,
      assignment ? std::move(assignment->updated_partition) : std::nullopt);
    if (result < 0) {
      return result;
    }

    const auto completed_generation = 0 == receipt_generation
      ? partition.invalidation_generation
      : receipt_generation;

    result = finish_staged_salad_source_work(
      hctx, staged_token, event->source.token,
      rgw_cls_salad_source_work_state::invalidated, 0,
      completed_generation,
      event->invalidation_reason);
    if (0 == result && completion) {
      result = cls::rgw::salad::encode_completion_reply(
        rgw_cls_salad_source_work_state::invalidated, 0, {},
        cls_get_config(hctx)->osd_max_write_op_reply_len, *completion);
    }

    return result;
  }

  if (!event->apply_mutations) {
    result = finish_salad_source_work(
      hctx, std::move(work), rgw_cls_salad_source_work_state::no_op);
    if (result < 0) {
      return result;
    }

    result = finish_staged_salad_source_work(
      hctx, staged_token, event->source.token,
      rgw_cls_salad_source_work_state::no_op);
    if (0 == result && completion) {
      result = cls::rgw::salad::encode_completion_reply(
        rgw_cls_salad_source_work_state::no_op, 0, {},
        cls_get_config(hctx)->osd_max_write_op_reply_len, *completion);
    }

    return result;
  }

  rgw_cls_salad_source_partition partition;
  if (assignment && assignment->updated_partition) {
    partition = std::move(*assignment->updated_partition);
  }

  if (!assignment || !assignment->updated_partition) {
    result = read_salad_source_partition(hctx, partition);
    if (result < 0) {
      return result;
    }
  }

  if (std::numeric_limits<uint64_t>::max() == partition.event_high_water) {
    return -EOVERFLOW;
  }

  const auto event_position = ++partition.event_high_water;
  const auto marker = salad_outbox_marker(event_position);
  const auto event_key = SALAD_OUTBOX_EVENT_PREFIX + marker;

  bufferlist encoded_event;
  encode(*event, encoded_event);
  result = cls_cxx_map_set_val(hctx, event_key, &encoded_event);
  if (result < 0) {
    return result;
  }

  result = finish_salad_source_work(
    hctx, std::move(work), rgw_cls_salad_source_work_state::published,
    event_position);
  if (result < 0) {
    return result;
  }

  result = finish_staged_salad_source_work(
    hctx, staged_token, event->source.token,
    rgw_cls_salad_source_work_state::published, event_position);
  if (result < 0) {
    return result;
  }

  result = write_salad_value(hctx, SALAD_SOURCE_STATE_KEY, partition);
  if (0 == result && publication) {
    // CLS reads observe the pre-operation snapshot; return the counters this producer wrote:
    auto& reply = publication->get();
    reply.work_high_water = partition.work_high_water;
    reply.event_high_water = partition.event_high_water;
    reply.invalidation_generation = partition.invalidation_generation;
    reply.event_position = event_position;
  }
  if (0 == result && completion) {
    result = cls::rgw::salad::encode_completion_reply(
      rgw_cls_salad_source_work_state::published,
      event_position, encoded_event, cls_get_config(hctx)->osd_max_write_op_reply_len, *completion);
  }

  return result;
}

static void bi_reshard_log_prefix(string& key)
{
  key = BI_PREFIX_CHAR;
  key.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX]);
}

// 0x802001_idx
static void bi_reshard_log_key(cls_method_context_t hctx, string& key, const string& idx)
{
  bi_reshard_log_prefix(key);
  key.append(idx);
}

static int reshard_log_index_operation(cls_method_context_t hctx, const string& idx,
                                       const cls_rgw_obj_key& key, bufferlist* log_bl)
{
  string reshard_log_idx;
  bi_reshard_log_key(hctx, reshard_log_idx, idx);

  rgw_cls_bi_entry reshard_log_entry;
  if (log_bl && log_bl->length() == 0) {
    reshard_log_entry.type = BIIndexType::ReshardDeleted;
    rgw_bucket_deleted_entry delete_entry;
    delete_entry.key = key;
    encode(delete_entry, reshard_log_entry.data);
  } else {
    reshard_log_entry.data = *log_bl;
  }
  reshard_log_entry.idx = idx;
  bufferlist bl;
  encode(reshard_log_entry, bl);
  return cls_cxx_map_set_val(hctx, reshard_log_idx, &bl);
}

static void bi_log_prefix(string& key)
{
  key = BI_PREFIX_CHAR;
  key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
}

static void bi_log_index_key(cls_method_context_t hctx, string& key, string& id, uint64_t index_ver)
{
  bi_log_prefix(key);
  get_index_ver_key(hctx, index_ver, &id);
  key.append(id);
}

static int log_index_operation(cls_method_context_t hctx, const cls_rgw_obj_key& obj_key,
                               RGWModifyOp op, const string& tag, real_time timestamp,
                               const rgw_bucket_entry_ver& ver, RGWPendingState state, uint64_t index_ver,
                               string& max_marker, uint16_t bilog_flags, string *owner, string *owner_display_name, rgw_zone_set *zones_trace)
{
  bufferlist bl;

  rgw_bi_log_entry entry;

  entry.object = obj_key.name;
  entry.instance = obj_key.instance;
  entry.timestamp = timestamp;
  entry.op = op;
  entry.ver = ver;
  entry.state = state;
  entry.index_ver = index_ver;
  entry.tag = tag;
  entry.bilog_flags = bilog_flags;
  if (owner) {
    entry.owner = *owner;
  }
  if (owner_display_name) {
    entry.owner_display_name = *owner_display_name;
  }
  if (zones_trace) {
    entry.zones_trace = std::move(*zones_trace);
  }

  string key;
  bi_log_index_key(hctx, key, entry.id, index_ver);

  encode(entry, bl);

  if (entry.id > max_marker)
    max_marker = entry.id;

  return cls_cxx_map_set_val(hctx, key, &bl);
}

/*
 * Read list of objects, skipping objects in the "ugly namespace". The
 * "ugly namespace" entries begin with BI_PREFIX_CHAR (0x80). Valid
 * UTF-8 object names can *both* preceed and follow the "ugly
 * namespace".
 */
static int get_obj_vals(cls_method_context_t hctx,
			const std::string& start,
			const std::string& filter_prefix,
                        int num_entries,
			std::map<std::string, bufferlist> *pkeys,
			bool *pmore)
{
  int ret = cls_cxx_map_get_vals(hctx, start, filter_prefix,
				 num_entries, pkeys, pmore);
  if (ret < 0) {
    return ret;
  }

  if (pkeys->empty()) {
    return 0;
  }

  auto last_element = pkeys->crbegin();
  if (static_cast<unsigned char>(last_element->first[0]) < BI_PREFIX_CHAR) {
    /* if the first character of the last entry is less than the
     * prefix then all entries must preceed the "ugly namespace" and
     * we're done
     */
    return 0;
  }

  auto first_element = pkeys->cbegin();
  if (static_cast<unsigned char>(first_element->first[0]) > BI_PREFIX_CHAR) {
    /* if the first character of the first entry is after the "ugly
     * namespace" then all entries must follow the "ugly namespace"
     * then all entries do and we're done
     */
    return 0;
  }

  /* at this point we know we have entries that could precede the
   * "ugly namespace", be in the "ugly namespace", and follow the
   * "ugly namespace", so let's rebuild the list, only keeping entries
   * outside the "ugly namespace"
   */

  auto comp = [](const pair<std::string, bufferlist>& l, const std::string &r) {
		return l.first < r;
	      };
  std::string new_start = {static_cast<char>(BI_PREFIX_CHAR + 1)};

  auto lower = pkeys->lower_bound(string{static_cast<char>(BI_PREFIX_CHAR)});
  auto upper = std::lower_bound(lower, pkeys->end(), new_start, comp);
  pkeys->erase(lower, upper);

  if (num_entries == (int)pkeys->size() || !(*pmore)) {
    return 0;
  }

  if (pkeys->size() && new_start < pkeys->crbegin()->first) {
    new_start = pkeys->rbegin()->first;
  }

  std::map<std::string, bufferlist> new_keys;

  /* now get some more keys */
  ret = cls_cxx_map_get_vals(hctx, new_start, filter_prefix,
			     num_entries - pkeys->size(), &new_keys, pmore);
  if (ret < 0) {
    return ret;
  }

  pkeys->insert(std::make_move_iterator(new_keys.begin()),
                std::make_move_iterator(new_keys.end()));

  return 0;
}

/*
 * get a monotonically decreasing string representation.
 * For num = x, num = y, where x > y, str(x) < str(y)
 * Another property is that string size starts short and grows as num increases
 */
static void decreasing_str(uint64_t num, string *str)
{
  // This buffer must be big enough to hold the string representation of
  // the largest unsigned 64-bit integer value (+ 1 more char).
  char buf[32];
  if (num < 0x10) { /* 16 */
    snprintf(buf, sizeof(buf), "9%02" PRIu64, 0xF - num);
  } else if (num < 0x100) { /* 256 */
    snprintf(buf, sizeof(buf), "8%03" PRIu64, 0xFF - num);
  } else if (num < 0x1000) /* 4096 */ {
    snprintf(buf, sizeof(buf), "7%04" PRIu64, 0xFFF - num);
  } else if (num < 0x10000) /* 65536 */ {
    snprintf(buf, sizeof(buf), "6%05" PRIu64, 0xFFFF - num);
  } else if (num < 0x100000000) /* 4G */ {
    snprintf(buf, sizeof(buf), "5%010" PRIu64, 0xFFFFFFFF - num);
  } else if (num < 0x10000000000) /* 1T */ {
    snprintf(buf, sizeof(buf), "4%015" PRIu64, 0xFFFFFFFFFF - num);
  } else if (num < 0x1000000000000) /* 281T */ {
    snprintf(buf, sizeof(buf), "3%018" PRIu64, 0xFFFFFFFFFFFF - num);
  } else {
    snprintf(buf, sizeof(buf), "2%020" PRIu64,  std::numeric_limits<uint64_t>::max() - num);
  }

  *str = buf;
}

/*
 * We hold two different indexes for objects. The first one holds the
 * list of objects in the order that we want them to be listed. The
 * second one only holds the objects instances (for versioned
 * objects), and they're not arranged in any particular order. When
 * listing objects we'll use the first index, when doing operations on
 * the objects themselves we'll use the second index. Note that
 * regular objects only map to the first index anyway
 */

static void get_list_index_key(const rgw_bucket_dir_entry& entry, string *index_key)
{
  *index_key = entry.key.name;

  string ver_str;
  decreasing_str(entry.versioned_epoch, &ver_str);
  string instance_delim("\0i", 2);
  string ver_delim("\0v", 2);

  index_key->append(ver_delim);
  index_key->append(ver_str);
  index_key->append(instance_delim);
  index_key->append(entry.key.instance);
}

// Format an omap key for an object name that sorts after all versioned keys
// generated by get_list_index_key().
static std::string cls_rgw_after_versions(const std::string& key)
{
  // assert: ! key.empty()
  return key + '\1'; // suffix "\1" sorts after suffixes like "\0v123\0iabc"
}

static void encode_obj_versioned_data_key(const cls_rgw_obj_key& key,
					  std::string* index_key,
					  bool append_delete_marker_suffix = false)
{
  static const std::string delim("\0i", 2);
  static const std::string dm("\0d", 2);

  *index_key = BI_PREFIX_CHAR;
  index_key->append(bucket_index_prefixes[BI_BUCKET_OBJ_INSTANCE_INDEX]);
  index_key->append(key.name);
  index_key->append(delim);
  index_key->append(key.instance);
  if (append_delete_marker_suffix) {
    index_key->append(dm);
  }
}

static void encode_obj_index_key(const cls_rgw_obj_key& key, string *index_key)
{
  // NB -- something doesn't seem right; if there's no instance then
  // we just get the plain name, but if there is an instance we get
  // the BI_PREFIX_CHAR and the instance code and so forth....
  if (key.instance.empty()) {
    *index_key = key.name;
  } else {
    encode_obj_versioned_data_key(key, index_key);
  }
}

static void encode_olh_data_key(const cls_rgw_obj_key& key, string *index_key)
{
  *index_key = BI_PREFIX_CHAR;
  index_key->append(bucket_index_prefixes[BI_BUCKET_OLH_DATA_INDEX]);
  index_key->append(key.name);
}

template <class T>
static int read_index_entry(cls_method_context_t hctx, string& name, T *entry);

static int encode_list_index_key(cls_method_context_t hctx, const cls_rgw_obj_key& key, string *index_key)
{
  if (key.instance.empty()) {
    *index_key = key.name;
    return 0;
  }

  string obj_index_key;
  cls_rgw_obj_key tmp_key(key);
  if (tmp_key.instance == "null") {
    tmp_key.instance.clear();
  }
  encode_obj_versioned_data_key(tmp_key, &obj_index_key);

  rgw_bucket_dir_entry entry;

  int ret = read_index_entry(hctx, obj_index_key, &entry);
  if (ret == -ENOENT && tmp_key.instance.empty()) {
    /* a null delete marker has its own instance key */
    encode_obj_versioned_data_key(tmp_key, &obj_index_key, true);
    ret = read_index_entry(hctx, obj_index_key, &entry);
  }
  if (ret == -ENOENT) {
   /* couldn't find the entry, set key value after the current object */
    char buf[2] = { 0x1, 0 };
    string s(buf);
    *index_key  = key.name + s;
    return 0;
  }
  if (ret < 0) {
    CLS_LOG(1, "ERROR: encode_list_index_key(): cls_cxx_map_get_val returned %d", ret);
    return ret;
  }

  get_list_index_key(entry, index_key);

  return 0;
}

static void split_key(const string& key, list<string>& vals)
{
  size_t pos = 0;
  const char *p = key.c_str();
  while (pos < key.size()) {
    size_t len = strlen(p);
    vals.push_back(p);
    pos += len + 1;
    p += len + 1;
  }
}

static std::string escape_str(const std::string& s)
{
  int len = escape_json_attr_len(s.c_str(), s.size());
  std::string escaped(len, 0);
  escape_json_attr(s.c_str(), s.size(), escaped.data());
  return escaped;
}

/*
 * list index key structure:
 *
 * <obj name>\0[v<ver>\0i<instance id>]
 */
static int decode_list_index_key(const string& index_key, cls_rgw_obj_key *key, uint64_t *ver)
{
  size_t len = strlen(index_key.c_str());

  key->instance.clear();
  *ver = 0;

  if (len == index_key.size()) {
    key->name = index_key;
    return 0;
  }

  list<string> vals;
  split_key(index_key, vals);

  if (vals.empty()) {
    CLS_LOG(0, "ERROR: %s: bad index_key (%s): split_key() returned empty vals", __func__, escape_str(index_key).c_str());
    return -EIO;
  }

  auto iter = vals.begin();
  key->name = *iter;
  ++iter;

  if (iter == vals.end()) {
    CLS_LOG(0, "ERROR: %s: bad index_key (%s): no vals", __func__, escape_str(index_key).c_str());
    return -EIO;
  }

  for (; iter != vals.end(); ++iter) {
    string& val = *iter;
    if (val[0] == 'i') {
      key->instance = val.substr(1);
    } else if (val[0] == 'v') {
      // what we are dealing here with is the string representation of the versioned epoch (as converted to by
      // decreasing_str() func); the first char is always 'v' to indicate that it is the versioned epoch; the
      // second char is a digit in [9-2] range that is used to separate value ranges - in order to make
      // string representation sort in the opposite direction and to decrease string length - to speed up
      // the lexicographical comparison; hence +2 (1 for the value indicator and one for the range prefix);
      string err;
      if (val.size() > 2) {
        const char *s = val.c_str() + 2;
        *ver = strict_strtoull(s, 10, &err);
        if (!err.empty()) {
          CLS_LOG(0, "ERROR: %s: bad index_key (%s): could not parse val (v=%s)", __func__, escape_str(index_key).c_str(), s);
          return -EIO;
        }
      } else {
        CLS_LOG(0, "ERROR: %s: bad index_key (%s): empty val", __func__, escape_str(index_key).c_str());
        return -EIO;
      }
    }
  }

  return 0;
}

static int read_bucket_header(cls_method_context_t hctx,
			      rgw_bucket_dir_header *header)
{
  bufferlist bl;
  int rc = cls_cxx_map_read_header(hctx, &bl);
  if (rc < 0)
    return rc;

  if (bl.length() == 0) {
      *header = rgw_bucket_dir_header();
      return 0;
  }
  auto iter = bl.cbegin();
  try {
    decode(*header, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: read_bucket_header(): failed to decode header\n");
    return -EIO;
  }

  return 0;
}

static int list_bucket(cls_method_context_t hctx, const rgw_cls_list_op& op, bufferlist *out)
{
  // maximum number of calls to get_obj_vals we'll try; compromise
  // between wanting to return the requested # of entries, but not
  // wanting to slow down this op with too many omap reads
  constexpr int max_attempts = 8;

  CLS_LOG(10, "entered %s start=%s count=%u prefix=%s delim=%s versioned=%d",
          __func__, op.start_obj.to_string().c_str(), op.num_entries,
          op.filter_prefix.c_str(), op.delimiter.c_str(), (int)op.list_versions);

  rgw_cls_list_ret ret;
  rgw_bucket_dir& new_dir = ret.dir;
  auto& name_entry_map = new_dir.m; // map of keys to entries

  int rc = read_bucket_header(hctx, &new_dir.header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // some calls just want the header and request 0 entries
  if (op.num_entries <= 0) {
    ret.is_truncated = false;
    encode(ret, *out);
    return 0;
  }

  // key that we can start listing at, one of a) sent in by caller, b)
  // last item visited, or c) when delimiter present, a key that will
  // move past the subdirectory
  std::string start_after_omap_key;
  encode_list_index_key(hctx, op.start_obj, &start_after_omap_key);

  // this is set whenever start_after_omap_key is set to keep them in
  // sync since this will be the returned marker when a marker is
  // returned
  cls_rgw_obj_key start_after_entry_key;

  // last key stored in result, so if we have to call get_obj_vals
  // multiple times, we do not add the overlap to result
  std::string prev_omap_key;

  // last prefix_key stored in result, so we can skip over entries
  // with the same prefix_key
  std::string prev_prefix_omap_key;

  bool done = false;   // whether we need to keep calling get_obj_vals
  bool more = true;    // output parameter of get_obj_vals
  bool has_delimiter = !op.delimiter.empty();

  if (has_delimiter &&
      start_after_omap_key > op.filter_prefix &&
      boost::algorithm::ends_with(start_after_omap_key, op.delimiter)) {
    // advance past all subdirectory entries if we start after a
    // subdirectory
    start_after_omap_key = cls_rgw_after_delim(start_after_omap_key);
  }

  for (int attempt = 0;
       attempt < max_attempts &&
	 more &&
	 !done &&
	 name_entry_map.size() < op.num_entries;
       ++attempt) {
    std::map<std::string, bufferlist> keys;

    // note: get_obj_vals skips past the "ugly namespace" (i.e.,
    // entries that start with the BI_PREFIX_CHAR), so no need to
    // check for such entries
    rc = get_obj_vals(hctx, start_after_omap_key, op.filter_prefix,
		      op.num_entries - name_entry_map.size(),
		      &keys, &more);
    if (rc < 0) {
      return rc;
    }
    CLS_LOG(20, "%s: on attempt %d get_obj_vls returned %ld entries, more=%d",
	    __func__, attempt, keys.size(), more);

    done = keys.empty();

    for (auto kiter = keys.cbegin(); kiter != keys.cend(); ++kiter) {
      rgw_bucket_dir_entry entry;
      try {
	const bufferlist& entrybl = kiter->second;
	auto eiter = entrybl.cbegin();
        decode(entry, eiter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: %s: failed to decode entry, key=%s",
		__func__, kiter->first.c_str());
        return -EINVAL;
      }

      start_after_omap_key = kiter->first;
      start_after_entry_key = entry.key;
      CLS_LOG(20, "%s: working on key=%s len=%zu",
	      __func__, kiter->first.c_str(), kiter->first.size());

      cls_rgw_obj_key key;
      uint64_t ver;
      int ret = decode_list_index_key(kiter->first, &key, &ver);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: %s: failed to decode list index key (%s)",
		__func__, escape_str(kiter->first).c_str());
        continue;
      }

      if (!entry.is_valid()) {
        CLS_LOG(20, "%s: entry %s[%s] is not valid",
		__func__, key.name.c_str(), key.instance.c_str());
        continue;
      }

      // filter out noncurrent versions, delete markers, and initial marker
      if (!op.list_versions &&
	  (!entry.is_visible() || op.start_obj.name == key.name)) {
        CLS_LOG(20, "%s: entry %s[%s] is not visible",
		__func__, key.name.c_str(), key.instance.c_str());

        // advance past any versioned entries for this name
        start_after_omap_key = cls_rgw_after_versions(key.name);
        start_after_entry_key.set(start_after_omap_key);

        kiter = keys.lower_bound(start_after_omap_key);
        --kiter;
        continue;
      }

      if (has_delimiter) {
        int delim_pos = key.name.find(op.delimiter, op.filter_prefix.size());

        if (delim_pos >= 0) {
	  /* extract key with trailing delimiter */
          string prefix_key =
	    key.name.substr(0, delim_pos + op.delimiter.length());

	  if (prefix_key == prev_prefix_omap_key) {
	    continue; // we've already added this;
	  } else {
	    prev_prefix_omap_key = prefix_key;
	  }

	  if (name_entry_map.size() < op.num_entries) {
	    rgw_bucket_dir_entry proxy_entry;
	    cls_rgw_obj_key proxy_key(prefix_key);
	    proxy_entry.key = cls_rgw_obj_key(proxy_key);
	    proxy_entry.flags = rgw_bucket_dir_entry::FLAG_COMMON_PREFIX;
	    name_entry_map.insert_or_assign(prefix_key, std::move(proxy_entry));

	    CLS_LOG(20, "%s: got common prefix entry %s[%s] num entries=%lu",
		    __func__, proxy_key.name.c_str(), proxy_key.instance.c_str(),
		    name_entry_map.size());
	  }

	  // make sure that if this is the last item added to the
	  // result from this call to get_obj_vals, the next call will
	  // skip past rest of "subdirectory"
	  start_after_omap_key = cls_rgw_after_delim(prefix_key);
	  start_after_entry_key.set(start_after_omap_key);

	  // advance past this subdirectory, but then back up one,
	  // so the loop increment will put us in the right place
	  kiter = keys.lower_bound(start_after_omap_key);
	  --kiter;

          continue;
        }

	// no delimiter after prefix found, so this is a "top-level"
	// item and we can just fall through
      }

      if (name_entry_map.size() < op.num_entries &&
	  kiter->first != prev_omap_key) {
        name_entry_map.insert_or_assign(kiter->first, std::move(entry));
	prev_omap_key = kiter->first;
	CLS_LOG(20, "%s: got object entry %s[%s] num entries=%d",
		__func__, key.name.c_str(), key.instance.c_str(),
		int(name_entry_map.size()));
      }
    } // for (auto kiter...
  } // for (int attempt...

  ret.is_truncated = more && !done;
  if (ret.is_truncated) {
    ret.marker = start_after_entry_key;
  }
  CLS_LOG(20, "%s: normal exit returning %ld entries, is_truncated=%d",
	  __func__, ret.dir.m.size(), ret.is_truncated);
  encode(ret, *out);

  if (ret.is_truncated && name_entry_map.size() == 0) {
    CLS_LOG(5, "%s: returning value RGWBIAdvanceAndRetryError", __func__);
    return RGWBIAdvanceAndRetryError;
  } else {
    return 0;
  }
}

int rgw_bucket_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  rgw_cls_list_op op;
  try {
    auto input = in->cbegin();
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  return list_bucket(hctx, op, out);
}

static int rgw_bucket_list_guarded(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cls::rgw::guarded_bucket_list_request op;
  try {
    auto input = in->cbegin();
    decode(op, input);
    if (!input.end()) {
      return -EINVAL;
    }
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  std::optional<uint64_t> active_generation;
  const auto result = read_salad_catalog_generation(hctx, active_generation);
  if (result < 0) {
    return result;
  }
  if (active_generation != op.expected_generation) {
    return -ESTALE;
  }
  return list_bucket(hctx, op.listing, out);
}

static int write_bucket_header(cls_method_context_t hctx, rgw_bucket_dir_header *header)
{
  header->ver++;

  bufferlist header_bl;
  encode(*header, header_bl);
  return cls_cxx_map_write_header(hctx, &header_bl);
}

static auto read_multipart_admission(cls_method_context_t hctx)
  -> std::expected<::cls::rgw::multipart_admission_record, int>;
static bool multipart_metadata_key(std::string_view key);

static auto multipart_order_key(const rgw_bucket_dir_entry& entry, const string& idx)
  -> std::expected<std::optional<string>, int>
{
  if (!entry.multipart) {
    return std::nullopt;
  }
  const auto name = ::rgw::multipart::parse_metadata_index_name(idx);
  if (!name || name->key.empty() || name->upload_id.empty() ||
      !entry.key.instance.empty() || entry.key.name != idx) {
    return std::unexpected {-EIO};
  }
  auto encoded = ::rgw::multipart::encode_upload_order(
    name->key, entry.multipart->creation.initiated.time_since_epoch().count(), name->upload_id);
  if (!encoded) {
    return std::unexpected {encoded.error()};
  }
  return std::optional {std::move(*encoded)};
}

static int read_multipart_primary(cls_method_context_t hctx, const string& idx,
                                  rgw_bucket_dir_entry& entry)
{
  bufferlist encoded;
  const auto result = cls_cxx_map_get_val(hctx, idx, &encoded);
  if (result < 0) {
    return result;
  }
  try {
    auto position = encoded.cbegin();
    decode(entry, position);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  return 0;
}

static int project_multipart_order(cls_method_context_t hctx, const string& idx,
                                    const rgw_bucket_dir_entry& replacement)
{
  const auto identity = ::rgw::multipart::parse_metadata_index_name(idx);
  if (!identity && !multipart_metadata_key(idx)) {
    return 0;
  }
  rgw_bucket_dir_entry previous;
  const auto result = read_multipart_primary(hctx, idx, previous);
  if (result < 0 && -ENOENT != result) {
    return result;
  }
  // Imports retain opaque bytes; reject a rewrite that would erase frozen facts.
  if (0 == result && previous.multipart && previous.multipart != replacement.multipart) {
    return -EINVAL;
  }
  const bool usable = identity && !identity->key.empty() && !identity->upload_id.empty() &&
    replacement.key.name == idx && replacement.key.instance.empty() && replacement.multipart &&
    replacement.is_valid() && replacement.is_visible() && !replacement.is_common_prefix() &&
    !replacement.meta.owner.empty() && replacement.ver.pool >= 0 && replacement.ver.epoch;
  const bool unsupported_intents = std::ranges::any_of(replacement.pending_map, [&](const auto& item) {
    return item.second.op != CLS_RGW_OP_OBSERVE &&
      ((item.second.op != CLS_RGW_OP_INITIALIZE && item.second.op != CLS_RGW_OP_RETIRE) ||
       replacement.ver.pool < 0 || !replacement.multipart_source_namespace);
  });
  if ((replacement.exists && !usable) || unsupported_intents) {
    const auto admission = read_multipart_admission(hctx);
    if (!admission) {
      return admission.error();
    }
    if (admission->source_protocol_required) {
      return -EOPNOTSUPP;
    }
  }
  if (!identity) {
    return 0;
  }
  auto key = multipart_order_key(replacement, idx);
  if (!key) {
    return key.error();
  }
  if (!*key) {
    return 0;
  }
  bufferlist reference;
  reference.append(idx);
  return cls_cxx_map_set_val(hctx, **key, &reference);
}

static int retire_multipart_order(cls_method_context_t hctx, const string& idx,
                                   const bool terminal)
{
  if (!::rgw::multipart::parse_metadata_index_name(idx)) {
    return 0;
  }
  rgw_bucket_dir_entry previous;
  const auto result = read_multipart_primary(hctx, idx, previous);
  if (-ENOENT == result) {
    return 0;
  }
  if (result < 0) {
    return result;
  }
  if (!terminal && !previous.pending_map.empty()) {
    return -EBUSY;
  }
  const auto key = multipart_order_key(previous, idx);
  if (!key) {
    return key.error();
  }
  if (!*key) {
    return 0;
  }
  const auto removed = cls_cxx_map_remove_key(hctx, **key);
  return -ENOENT == removed ? 0 : removed;
}

static bool multipart_control_import(const rgw_cls_bi_entry& imported)
{
  return BIIndexType::MultipartOrder == imported.type ||
    imported.idx.starts_with(::rgw::multipart::ordered_upload_prefix) ||
    imported.idx.starts_with(::cls::rgw::multipart_admission_prefix);
}

static int project_imported_multipart(cls_method_context_t hctx,
                                       const rgw_cls_bi_entry& imported,
                                       const bool terminal_deletion)
{
  if (multipart_control_import(imported)) {
    return -EINVAL; // Q is reconstructed, never imported as authority.
  }
  if (!::rgw::multipart::parse_metadata_index_name(imported.idx) && !multipart_metadata_key(imported.idx)) {
    return 0;
  }
  if (BIIndexType::ReshardDeleted == imported.type) {
    return retire_multipart_order(hctx, imported.idx, terminal_deletion);
  }
  if (BIIndexType::Plain != imported.type) {
    return -EINVAL;
  }
  rgw_bucket_dir_entry entry;
  try {
    auto position = imported.data.cbegin();
    decode(entry, position);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  return project_multipart_order(hctx, imported.idx, entry);
}

template <class T>
static int write_entry(cls_method_context_t hctx, T& entry, const string& key,
                       rgw_bucket_dir_header& header, bool count_entry = true)
{
  if constexpr (std::is_same_v<T, rgw_bucket_dir_entry>) {
    const auto projected = project_multipart_order(hctx, key, entry);
    if (projected < 0) {
      return projected;
    }
  }
  bufferlist bl;
  encode(entry, bl);
  int ret = cls_cxx_map_set_val(hctx, key, &bl);
  if (ret < 0) {
    return ret;
  }
  if (header.resharding_in_logrecord()) {
    ret = reshard_log_index_operation(hctx, key, entry.key, &bl);
    header.reshardlog_entries++;
  }
  return ret;
}

static int remove_entry(cls_method_context_t hctx, const string& idx,
                        const cls_rgw_obj_key& key,
                        rgw_bucket_dir_header& header,
                        const bool pending_outcome_known = false)
{
  const auto retired = retire_multipart_order(hctx, idx, pending_outcome_known);
  if (retired < 0) {
    return retired;
  }
  int ret = cls_cxx_map_remove_key(hctx, idx);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: cls_cxx_map_remove_key() idx=%s ret=%d", idx.c_str(), ret);
    return ret;
  }
  if (header.resharding_in_logrecord()) {
    header.reshardlog_entries++;
    bufferlist empty;
    return reshard_log_index_operation(hctx, idx, key, &empty);
  }
  return 0;
}

int rgw_bucket_update_stats(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bucket_update_stats_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  for (auto& s : op.stats) {
    auto& dest = header.stats[s.first];
    if (op.absolute) {
      dest = s.second;
    } else {
      dest.total_size += s.second.total_size;
      dest.total_size_rounded += s.second.total_size_rounded;
      dest.num_entries += s.second.num_entries;
      dest.actual_size += s.second.actual_size;
    }
  }

  for (auto& s : op.dec_stats) {
    auto& dest = header.stats[s.first];
    if (op.absolute) {
      CLS_LOG(0, "ERROR: %s: there can not be decribed stats when setting absolutly", __func__);
      return -EINVAL;
    } else {
      dest.total_size -= s.second.total_size;
      dest.total_size_rounded -= s.second.total_size_rounded;
      dest.num_entries -= s.second.num_entries;
      dest.actual_size -= s.second.actual_size;
    }
  }

  return write_bucket_header(hctx, &header);
}

int rgw_bucket_init_index(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  bufferlist header_bl;
  int rc = cls_cxx_map_read_header(hctx, &header_bl);
  if (rc < 0) {
    switch (rc) {
    case -ENODATA:
    case -ENOENT:
      break;
    default:
      return rc;
    }
  }

  if (header_bl.length() != 0) {
    CLS_LOG(1, "ERROR: index already initialized\n");
    return -EINVAL;
  }

  rgw_bucket_dir dir;

  return write_bucket_header(hctx, &dir.header);
}

static int rgw_bucket_init_index_with_generation(
  cls_method_context_t hctx,
  bufferlist *in,
  bufferlist *)
{
  uint64_t active_generation = 0;

  try {
    auto input = in->cbegin();
    decode(active_generation, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  const auto exists = cls_cxx_stat(hctx, nullptr, nullptr);

  if (-ENOENT == exists) {
    const auto created = cls_cxx_create(hctx, true);

    if (created < 0) {
      return created;
    }

    rgw_bucket_dir dir;
    const auto initialized = write_bucket_header(hctx, &dir.header);

    if (initialized < 0) {
      return initialized;
    }

    return write_salad_catalog_generation(hctx, active_generation);
  }

  if (exists < 0) {
    return exists;
  }

  const auto initialized = require_salad_bucket_index(hctx);

  if (initialized < 0) {
    return initialized;
  }

  std::optional<uint64_t> current_generation;
  const auto read_generation = read_salad_catalog_generation(
    hctx, current_generation);

  if (read_generation < 0) {
    return read_generation;
  }

  return current_generation == active_generation ? 0 : -ESTALE;
}

int rgw_bucket_set_tag_timeout(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_tag_timeout_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_bucket_set_tag_timeout(): failed to decode request\n");
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_set_tag_timeout(): failed to read header\n");
    return rc;
  }

  header.tag_timeout = op.tag_timeout;

  return write_bucket_header(hctx, &header);
}

static int read_key_entry(cls_method_context_t hctx, const cls_rgw_obj_key& key,
			  string *idx, rgw_bucket_dir_entry *entry,
                          bool special_delete_marker_name = false);

static std::string modify_op_str(RGWModifyOp op) {
  return std::string(to_string(op));
}

static std::string modify_op_str(uint8_t op) {
  return modify_op_str((RGWModifyOp) op);
}

static int write_header_while_logrecord(cls_method_context_t hctx,
                                        rgw_bucket_dir_header& header) {
  if (header.resharding_in_logrecord())
    return write_bucket_header(hctx, &header);
  return 0;
}

static int guard_bucket_resharding(cls_method_context_t hctx,
                                   const rgw_bucket_dir_header& header,
                                   int error_code = -CLS_RGW_ERR_BUSY_RESHARDING)
{
  const ConfigProxy& conf = cls_get_config(hctx);
  const uint32_t reshardlog_threshold = conf->rgw_reshardlog_threshold;

  if (header.resharding_in_progress() ||
      (header.resharding_in_logrecord() && header.reshardlog_entries >= reshardlog_threshold)) {
    CLS_LOG(4, "ERROR: writes are blocked while bucket is "
            "resharding, returning %d", error_code);
    return error_code;
  }

  return 0;
}

static bool multipart_metadata_key(const std::string_view key)
{
  return key.starts_with(::rgw::multipart::metadata_index_prefix) &&
    key.ends_with(::rgw::multipart::metadata_suffix);
}

static auto read_multipart_admission(cls_method_context_t hctx)
  -> std::expected<::cls::rgw::multipart_admission_record, int>
{
  bufferlist bytes;
  const auto result = cls_cxx_map_get_val(
    hctx, string {::cls::rgw::multipart_admission_prefix} + "state", &bytes);
  if (result == -ENOENT) {
    return ::cls::rgw::multipart_admission_record {};
  }
  if (result < 0) {
    return std::unexpected {result};
  }
  if (bytes.length() > ::cls::rgw::maximum_multipart_admission_owner_bytes + 64) {
    return std::unexpected {-EIO};
  }
  ::cls::rgw::multipart_admission_record record;
  try {
    auto input = bytes.cbegin();
    decode(record, input);
    if (!input.end() || !record.revision ||
        (record.owner.empty() && (record.closed || !record.source_protocol_required))) {
      return std::unexpected {-EIO};
    }
  } catch (const ceph::buffer::error&) {
    return std::unexpected {-EIO};
  }
  return record;
}

static auto open_multipart_admission(cls_method_context_t hctx)
  -> std::expected<::cls::rgw::multipart_admission_record, int>
{
  auto record = read_multipart_admission(hctx);
  if (record && record->closed) {
    return std::unexpected {-EBUSY};
  }
  return record;
}

static int write_multipart_admission(
  cls_method_context_t hctx, const ::cls::rgw::multipart_admission_record& record)
{
  bufferlist bytes;
  encode(record, bytes);
  return cls_cxx_map_set_val(hctx, string {::cls::rgw::multipart_admission_prefix} + "state", &bytes);
}

static int rgw_bucket_get_multipart_admission(
  cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  ::cls::rgw::multipart_admission_request request;
  try {
    auto input = in->cbegin();
    decode(request, input);
    if (!input.end() || request.owner.empty() != (request.revision == 0)) {
      return -EINVAL;
    }
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  rgw_bucket_dir_header header;
  if (const auto status = read_bucket_header(hctx, &header); status < 0) {
    return status;
  }
  const auto record = read_multipart_admission(hctx);
  if (!record) {
    return record.error();
  }
  if (!request.owner.empty() && (!record->closed || record->owner != request.owner ||
                                  record->revision != request.revision)) {
    return -ESTALE;
  }
  encode(*record, *out);
  return 0;
}

static int rgw_bucket_set_multipart_admission(
  cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  ::cls::rgw::multipart_admission_record request;
  try {
    auto input = in->cbegin();
    decode(request, input);
    if (!input.end() || request.owner.empty()) {
      return -EINVAL;
    }
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  rgw_bucket_dir_header header;
  if (const auto status = read_bucket_header(hctx, &header); status < 0) {
    return status;
  }
  auto record = read_multipart_admission(hctx);
  if (!record) {
    return record.error();
  }
  if (record->owner == request.owner && record->closed == request.closed) {
    encode(record->revision, *out); // Recover a committed transition with a lost reply.
    return 0;
  }
  if (request.closed) {
    if (record->closed) {
      return -EBUSY;
    }
    if (record->owner == request.owner) {
      return -ESTALE; // A released run cannot silently reacquire its barrier.
    }
    if (header.resharding()) {
      return -CLS_RGW_ERR_BUSY_RESHARDING;
    }
  } else if (record->closed && record->owner != request.owner) {
    return -ESTALE;
  }
  if (request.revision != record->revision) {
    return -ESTALE;
  }
  if (record->revision == UINT64_MAX || (request.closed && record->revision == UINT64_MAX - 1)) {
    // Every newly held barrier must retain a logical revision for its release.
    return -EOVERFLOW;
  }
  request.source_protocol_required = record->source_protocol_required;
  request.revision = record->revision + 1;
  const auto status = write_multipart_admission(hctx, request);
  if (status < 0) {
    return status;
  }
  encode(request.revision, *out);
  return 0;
}

static int rgw_bucket_seal_multipart_projection(
  cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  ::cls::rgw::multipart_projection_seal_request request;
  try {
    auto input = in->cbegin();
    decode(request, input);
    if (!input.end() || !request.expected_epoch || request.admission.owner.empty() ||
        !request.admission.revision) {
      return -EINVAL;
    }
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  rgw_bucket_dir_header header;
  if (const auto status = read_bucket_header(hctx, &header); status < 0) {
    return status;
  }
  if (header.resharding()) {
    return -CLS_RGW_ERR_BUSY_RESHARDING;
  }
  auto record = read_multipart_admission(hctx);
  if (!record) {
    return record.error();
  }
  if (!record->closed || record->owner != request.admission.owner) {
    return -ESTALE;
  }
  if (record->revision != request.admission.revision) {
    if (record->source_protocol_required && header.multipart_ordered == request.ordered_listing &&
        request.admission.revision != UINT64_MAX &&
        record->revision == request.admission.revision + 1) {
      encode(record->revision, *out); // Recover this owner's first installation after a lost reply.
      return 0;
    }
    return -ESTALE;
  }
  if (cls_get_object_info(hctx).user_version != request.expected_epoch) {
    return -ESTALE;
  }
  if (!record->source_protocol_required || (request.ordered_listing && !header.multipart_ordered)) {
    if (record->revision >= UINT64_MAX - 1) {
      // Installing the floor must not consume the revision needed to reopen.
      return -EOVERFLOW;
    }
    ++record->revision;
    record->source_protocol_required = true;
    if (request.ordered_listing) {
      header.multipart_ordered = true;
      if (const auto status = write_bucket_header(hctx, &header); status < 0) {
        return status;
      }
    }
    if (const auto status = write_multipart_admission(hctx, *record); status < 0) {
      return status;
    }
  }
  encode(record->revision, *out);
  return 0;
}

static int require_multipart_protocol_impl(
  cls_method_context_t hctx, bufferlist *in, const bool ordered)
{
  if (in->length()) {
    return -EINVAL;
  }
  rgw_bucket_dir_header header;
  if (const auto status = read_bucket_header(hctx, &header); status < 0) {
    return status;
  }
  auto record = read_multipart_admission(hctx);
  if (!record) {
    return record.error();
  }
  if (record->closed || header.resharding()) {
    return -EBUSY;
  }
  if (record->source_protocol_required && (!ordered || header.multipart_ordered)) {
    return 0;
  }
  std::map<string, bufferlist> rows;
  bool more = false;
  const string prefix {::rgw::multipart::metadata_index_prefix};
  if (const auto status = cls_cxx_map_get_vals(hctx, {}, prefix, 1, &rows, &more); status < 0) {
    return status;
  }
  if (!rows.empty() || more) {
    return -EBUSY;
  }
  if (record->revision == UINT64_MAX) {
    return -EOVERFLOW;
  }
  ++record->revision;
  record->source_protocol_required = true;
  if (ordered) {
    header.multipart_ordered = true;
    if (const auto status = write_bucket_header(hctx, &header); status < 0) {
      return status;
    }
  }
  return write_multipart_admission(hctx, *record);
}

static int rgw_bucket_require_multipart_protocol(cls_method_context_t hctx, bufferlist *in, bufferlist *)
{
  return require_multipart_protocol_impl(hctx, in, false);
}

static int rgw_bucket_require_multipart_listing(cls_method_context_t hctx, bufferlist *in, bufferlist *)
{
  return require_multipart_protocol_impl(hctx, in, true);
}

static int rgw_bucket_list_multipart_candidates(
  cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  ::cls::rgw::multipart_candidates_request request;
  auto input = in->cbegin();
  try {
    decode(request, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  if (!input.end() || 0 == request.maximum ||
      request.maximum_records < request.maximum ||
      0 == request.byte_limit || request.maximum_bytes < request.byte_limit) {
    return -EINVAL;
  }
  const auto scan = ::rgw::multipart::compile_upload_order_scan(
    request.prefix, request.key_marker, std::move(request.after), request.inclusive,
    request.skip_key_prefix);
  if (!scan) {
    return scan.error();
  }
  rgw_bucket_dir_header header;
  int result = read_bucket_header(hctx, &header);
  if (result < 0) {
    return result;
  }
  result = guard_bucket_resharding(hctx, header);
  if (result < 0) {
    return result;
  }
  ::cls::rgw::multipart_candidates_reply reply;
  reply.epoch = cls_get_object_info(hctx).user_version;
  if (0 == reply.epoch) {
    return -EIO;
  }
  if (request.expected_epoch && request.expected_epoch != reply.epoch) {
    return -ESTALE;
  }
  std::map<string, bufferlist> candidates;
  bool more = false;
  result = cls_cxx_map_get_vals(
    hctx, scan->after.empty() ? scan->prefix : scan->after, scan->prefix,
    1 + request.maximum, &candidates, &more);
  if (result < 0) {
    return result;
  }
  if (candidates.empty() && more) {
    return -EIO;
  }
  if (scan->inclusive && scan->after.starts_with(scan->prefix)) {
    // OMAP range reads are exclusive. Read the included tuple in this same
    // native operation; its absence is a valid continuation after deletion.
    bufferlist value;
    result = cls_cxx_map_get_val(hctx, scan->after, &value);
    if (0 <= result) {
      candidates.emplace(scan->after, std::move(value));
    } else if (-ENOENT != result) {
      return result;
    }
  }
  std::set<string> primary_keys;
  std::vector<std::pair<const string&, const string&>> selected;
  selected.reserve(std::min<std::size_t>(request.maximum, candidates.size()));
  for (const auto& [key, value] : candidates) {
    if (request.maximum == selected.size()) {
      more = true;
      break;
    }
    if (!key.starts_with(scan->prefix) ||
        (!scan->after.empty() &&
         (key < scan->after || (!scan->inclusive && key == scan->after)))) {
      return -EIO;
    }
    auto primary = value.to_str();
    const auto identity = ::rgw::multipart::parse_metadata_index_name(primary);
    if (!identity || identity->key.empty() || identity->upload_id.empty()) {
      return -EIO;
    }
    const auto [stored, unique] = primary_keys.insert(std::move(primary));
    if (!unique) {
      return -EIO;
    }
    selected.emplace_back(key, *stored);
  }
  std::map<string, bufferlist> primary_rows;
  if (!primary_keys.empty()) {
    result = cls_cxx_map_get_vals_by_keys(hctx, primary_keys, &primary_rows);
    if (result < 0) {
      return result;
    }
  }
  bufferlist envelope;
  encode(reply, envelope);
  std::size_t row_bytes = 0;
  reply.candidates.reserve(selected.size());
  for (const auto& [key, primary] : selected) {
    const auto found = primary_rows.find(primary);
    if (primary_rows.end() == found) {
      return -EIO;
    }
    rgw_bucket_dir_entry entry;
    auto position = found->second.cbegin();
    try {
      decode(entry, position);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    const auto projected = multipart_order_key(entry, primary);
    if (!projected || !*projected || **projected != key) {
      return projected ? -EIO : projected.error();
    }
    // Older nested records can grow on re-encoding; stored byte counts are insufficient.
    bufferlist encoded;
    encode(entry, encoded);
    // Account for the final cursor as well as the versioned empty envelope.
    if (request.byte_limit < envelope.length() + row_bytes + encoded.length() + key.size()) {
      if (reply.candidates.empty()) {
        return -E2BIG;
      }
      more = true;
      break;
    }
    row_bytes += encoded.length();
    reply.candidates.push_back(std::move(entry));
  }
  reply.truncated = more;
  if (more) {
    reply.next = selected[reply.candidates.size() - 1].first;
  }
  encode(reply, *out);
  return 0;
}

static int rgw_bucket_check_multipart_projection(
  cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  ::cls::rgw::multipart_projection_request request;
  auto input = in->cbegin();
  try {
    decode(request, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  const string prefix {::rgw::multipart::metadata_index_prefix};
  if (!input.end() || !request.maximum || request.maximum_records < request.maximum ||
      !request.byte_limit || request.maximum_bytes < request.byte_limit ||
      (!request.after.empty() &&
       (!request.after.starts_with(prefix) || !request.expected_epoch))) {
    return -EINVAL;
  }
  rgw_bucket_dir_header header;
  const auto read_header = read_bucket_header(hctx, &header);
  if (0 > read_header) {
    return read_header;
  }
  if (const auto guarded = guard_bucket_resharding(hctx, header); 0 > guarded) {
    return guarded;
  }
  ::cls::rgw::multipart_projection_reply reply;
  reply.epoch = cls_get_object_info(hctx).user_version;
  if (!reply.epoch) {
    return -EIO;
  }
  if (request.expected_epoch && request.expected_epoch != reply.epoch) {
    return -ESTALE;
  }
  std::map<string, bufferlist> rows;
  auto result = cls_cxx_map_get_vals(hctx, request.after.empty() ? prefix : request.after,
                                    prefix, 1 + request.maximum, &rows, &reply.truncated);
  if (0 > result) {
    return result;
  }
  if (rows.empty() && reply.truncated) {
    return -EIO;
  }
  std::size_t scanned_bytes = 0;
  for (const auto& [key, bytes] : rows) {
    if (!key.starts_with(prefix) || (!request.after.empty() && key <= request.after)) {
      return -EIO;
    }
    if (reply.visited == request.maximum ||
        request.byte_limit < scanned_bytes + key.size() + bytes.length()) {
      if (!reply.visited) {
        return -E2BIG;
      }
      reply.truncated = true;
      break;
    }
    ++reply.visited;
    scanned_bytes += key.size() + bytes.length();
    reply.next = key;
    if (!key.ends_with(::rgw::multipart::metadata_suffix)) {
      continue;
    }
    const auto identity = ::rgw::multipart::parse_metadata_index_name(key);
    if (!identity || identity->key.empty() || identity->upload_id.empty()) {
      return -EIO;
    }
    rgw_bucket_dir_entry entry;
    auto position = bytes.cbegin();
    try {
      decode(entry, position);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }
    if (entry.key.name != key || !entry.key.instance.empty()) {
      return -EIO;
    }
    if (!entry.pending_map.empty()) {
      return -EBUSY;
    }
    if (!entry.exists && !entry.multipart) {
      continue;
    }
    if (!entry.exists || !entry.multipart) {
      return -EAGAIN;
    }
    if (!entry.is_valid() || !entry.is_visible() || entry.is_common_prefix() ||
        entry.meta.owner.empty() || 0 > entry.ver.pool || !entry.ver.epoch) {
      return -EIO;
    }
    const auto projected = multipart_order_key(entry, key);
    if (!projected || !*projected) {
      return projected ? -EIO : projected.error();
    }
    bufferlist reference;
    result = cls_cxx_map_get_val(hctx, **projected, &reference);
    if (0 > result) {
      return -ENOENT == result ? -EIO : result;
    }
    if (reference.to_str() != key) {
      return -EIO;
    }
    ++reply.verified;
  }
  if (!reply.truncated) {
    reply.next.clear();
  }
  encode(reply, *out);
  return 0;
}

int rgw_bucket_prepare_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  const ConfigProxy& conf = cls_get_config(hctx);
  const object_info_t& oi = cls_get_object_info(hctx);

  // bucket index transaction instrumentation
  const bool bitx_inst =
    conf->rgw_bucket_index_transaction_instrumentation;

  CLS_LOG_BITX(bitx_inst, 10, "ENTERING %s for object oid=%s key=%s",
	       __func__, oi.soid.oid.name.c_str(), oi.soid.get_key().c_str());

  // decode request
  ::cls::rgw::write_datum::prepare_request op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  if (op.require_catalog_reply && !op.salad_source) {
    return -EINVAL;
  }

  const bool olh_intent = op.require_catalog_reply &&
    (CLS_RGW_OP_LINK_OLH == op.op || CLS_RGW_OP_LINK_OLH_DM == op.op ||
     CLS_RGW_OP_UNLINK_INSTANCE == op.op);
  const auto minimum_reply = olh_intent
    ? cls::rgw::salad::minimum_olh_completion_reply_bytes
    : cls::rgw::salad::minimum_completion_reply_bytes;
  if (op.require_catalog_reply &&
      conf->osd_max_write_op_reply_len < minimum_reply) {
    return -EOPNOTSUPP;
  }

  if (op.tag.empty()) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: tag is empty", __func__);
    return -EINVAL;
  }

  if (CLS_RGW_OP_CANCEL_INITIALIZE == op.op || CLS_RGW_OP_CANCEL_CREATE == op.op || CLS_RGW_OP_CANCEL_RETIRE == op.op ||
      CLS_RGW_OP_PUBLISH_FENCED == op.op) {
    return -EINVAL;
  }
  const bool scoped_observer = CLS_RGW_OP_OBSERVE == op.op && 0 <= op.source_pool;
  const bool source_role = CLS_RGW_OP_INITIALIZE == op.op || CLS_RGW_OP_RETIRE == op.op || scoped_observer;
  if (op.source_pool < -1 || (0 <= op.source_pool && !source_role) ||
      (CLS_RGW_OP_INITIALIZE == op.op && 0 > op.source_pool) ||
      (0 > op.source_pool && !op.source_namespace.empty())) {
    return -EINVAL;
  }
  if (is_multipart_creation(op.op)) {
    const auto identity = ::rgw::multipart::parse_metadata_index_name(op.key.name);
    if (!op.multipart || op.salad_source || !op.key.instance.empty() ||
        !identity || identity->key.empty() || identity->upload_id.empty() ||
        ::rgw::multipart::creation_origin::initiation != op.multipart->creation.origin) {
      return -EINVAL;
    }
  }
  if (CLS_RGW_OP_OBSERVE == op.op || CLS_RGW_OP_RETIRE == op.op) {
    const auto identity = ::rgw::multipart::parse_metadata_index_name(op.key.name);
    if (!identity || identity->key.empty() || identity->upload_id.empty() ||
        !op.key.instance.empty() || op.multipart || op.salad_source) {
      return -EINVAL;
    }
  }

  if (op.multipart &&
      ((CLS_RGW_OP_ADD != op.op && !is_multipart_creation(op.op)) || op.salad_source ||
       !op.key.instance.empty() || !op.key.name.starts_with("_multipart_") ||
       !op.key.name.ends_with(".meta"))) {
    return -EINVAL;
  }

  CLS_LOG_BITX(bitx_inst, 1,
	       "INFO: %s: request: op=%s name=%s tag=%s", __func__,
	       modify_op_str(op.op).c_str(), op.key.to_string().c_str(), op.tag.c_str());

  struct rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  if (CLS_RGW_OP_OBSERVE != op.op && multipart_metadata_key(op.key.name)) {
    const auto admission = open_multipart_admission(hctx);
    if (!admission) {
      return admission.error();
    }
    if (admission->source_protocol_required &&
        !(CLS_RGW_OP_INITIALIZE == op.op || (CLS_RGW_OP_RETIRE == op.op && op.source_pool >= 0))) {
      return -EOPNOTSUPP;
    }
  }

  if (op.salad_source) {
    auto expected_kind = CLS_RGW_OP_ADD == op.op
      ? rgw_cls_salad_source_work_kind::write
      : rgw_cls_salad_source_work_kind::remove;
    if (olh_intent) {
      expected_kind = CLS_RGW_OP_UNLINK_INSTANCE == op.op
        ? rgw_cls_salad_source_work_kind::unlink
        : rgw_cls_salad_source_work_kind::link;
    }
    if ((!olh_intent && CLS_RGW_OP_ADD != op.op && CLS_RGW_OP_DEL != op.op) ||
        op.tag != op.salad_source->token ||
        !salad_source_identity_matches(
          *op.salad_source, op.key, op.locator) ||
        expected_kind != op.salad_source->kind) {
      return -EINVAL;
    }

    salad_source_assignment assignment;
    rc = assign_salad_source_work(hctx, *op.salad_source, assignment);
    if (rc < 0) {
      return rc;
    }
    if (olh_intent) {
      return rgw_cls_salad_source_work_state::open == assignment.work.state ? 0 : -EALREADY;
    }
    if (assignment.replayed) {
      return 0;
    }
  }

  // get on-disk state
  std::string idx;

  rgw_bucket_dir_entry entry;
  rc = read_key_entry(hctx, op.key, &idx, &entry);
  if (rc < 0 && rc != -ENOENT) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s could not read key entry, key=%s, rc=%d",
		 __func__, op.key.to_string().c_str(), rc);
    return rc;
  }

  bool noent = (rc == -ENOENT);

  rc = 0;

  if (noent) { // no entry, initialize fields
    entry.key = op.key;
    entry.ver = rgw_bucket_entry_ver();
    entry.exists = false;
    entry.locator = op.locator;
  }

  // An inventory observation can bind a fresh row, but cannot adopt an unknown source.
  if (scoped_observer && !noent &&
      (entry.ver.pool != op.source_pool || entry.multipart_source_namespace != op.source_namespace)) {
    return -ESTALE;
  }

  if (const auto pending = entry.pending_map.find(op.tag);
      pending != entry.pending_map.end()) {
    if (pending->second.op != op.op &&
        (CLS_RGW_OP_OBSERVE == op.op || CLS_RGW_OP_OBSERVE == pending->second.op ||
         is_multipart_creation(op.op) || is_multipart_creation(pending->second.op) ||
         CLS_RGW_OP_RETIRE == op.op || CLS_RGW_OP_RETIRE == pending->second.op)) {
      return -EINVAL;
    }
    if (is_multipart_creation(op.op) || CLS_RGW_OP_OBSERVE == op.op ||
        CLS_RGW_OP_RETIRE == op.op) {
      const auto same_tag = entry.pending_map.equal_range(op.tag);
      if (std::any_of(same_tag.first, same_tag.second, [&](const auto& item) {
            return item.second.op != op.op;
          })) {
        return -EINVAL;
      }
    }
    if (is_multipart_creation(op.op)) {
      return entry.multipart == op.multipart &&
        (CLS_RGW_OP_INITIALIZE != op.op ||
         (entry.ver.pool == op.source_pool &&
          entry.multipart_source_namespace == op.source_namespace)) ? 0 : -EEXIST;
    }
    if (CLS_RGW_OP_RETIRE == op.op) {
      return (0 > op.source_pool ? !entry.multipart_source_namespace :
        entry.ver.pool == op.source_pool &&
        entry.multipart_source_namespace == op.source_namespace) ? 0 : -ESTALE;
    }
    if (CLS_RGW_OP_OBSERVE == op.op) {
      return 0;
    }
  }

  if (is_multipart_creation(op.op) && !noent) {
    return -EEXIST; // A new creation must not adopt an older identity or intent.
  }
  if (source_role) {
    if (0 <= op.source_pool) {
      if ((0 <= entry.ver.pool && entry.ver.pool != op.source_pool) ||
          (entry.multipart_source_namespace &&
           entry.multipart_source_namespace != op.source_namespace)) {
        return -ESTALE;
      }
      entry.ver.pool = op.source_pool;
      entry.multipart_source_namespace = op.source_namespace;
    } else {
      entry.multipart_source_namespace.reset(); // Older RETIRE did not bind its physical source.
    }
  }
  if (CLS_RGW_OP_RETIRE == op.op && !entry.pending_map.empty()) {
    return -EBUSY; // Observe first, and never adopt an older source mutation.
  }
  if (CLS_RGW_OP_OBSERVE != op.op && std::any_of(
        entry.pending_map.begin(), entry.pending_map.end(), [](const auto& pending) {
          return is_multipart_creation(pending.second.op) || CLS_RGW_OP_RETIRE == pending.second.op;
        })) {
    return -EBUSY; // Keep source predicates stable until a terminal outcome or version fence.
  }

  if (op.multipart) {
    // A collision belongs to the existing attempt; never change its position.
    if (!noent && entry.multipart != op.multipart) {
      return -EEXIST;
    }
    entry.multipart = op.multipart;
  }

  // fill in proper state
  rgw_bucket_pending_info info;
  info.timestamp = real_clock::now();
  info.state = CLS_RGW_STATE_PENDING_MODIFY;
  info.op = op.op;
  CLS_LOG_BITX(bitx_inst, 20,
	       "INFO: %s: inserting tag %s op %s into pending map for entry %s",
	       __func__, op.tag.c_str(), modify_op_str(info.op).c_str(),
	       entry.key.to_string().c_str());
  entry.pending_map.insert(pair<string, rgw_bucket_pending_info>(op.tag, info));

  // write out new key to disk
  CLS_LOG_BITX(bitx_inst, 20,
	       "INFO: %s: setting map entry at key=%s",
	       __func__, escape_str(idx).c_str());
  rc = write_entry(hctx, entry, idx, header, false);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s could not set value for key, key=%s, rc=%d",
		 __func__, escape_str(idx).c_str(), rc);
    return rc;
  }

  CLS_LOG_BITX(bitx_inst, 10, "EXITING %s, returning 0", __func__);
  return 0;
} // rgw_bucket_prepare_op

static void unaccount_entry(rgw_bucket_dir_header& header,
			    rgw_bucket_dir_entry& entry)
{
  if (entry.exists) {
    rgw_bucket_category_stats& stats = header.stats[entry.meta.category];
    stats.num_entries--;
    stats.total_size -= entry.meta.accounted_size;
    stats.total_size_rounded -=
      cls_rgw_get_rounded_size(entry.meta.accounted_size);
    stats.actual_size -= entry.meta.size;
  }
}

static void settle_multipart_intents(rgw_bucket_dir_entry& entry, const bool source_fenced)
{
  std::erase_if(entry.pending_map, [source_fenced](const auto& pending) {
    return CLS_RGW_OP_OBSERVE == pending.second.op ||
      (source_fenced && is_multipart_versioned_source(pending.second.op));
  });
}

static void log_entry(const char *func, const char *str, rgw_bucket_dir_entry *entry)
{
  CLS_LOG(1, "%s: %s: ver=%ld:%llu name=%s instance=%s locator=%s", func, str,
          (long)entry->ver.pool, (unsigned long long)entry->ver.epoch,
          entry->key.name.c_str(), entry->key.instance.c_str(), entry->locator.c_str());
}

static void log_entry(const char *func, const char *str, rgw_bucket_olh_entry *entry)
{
  CLS_LOG(1, "%s: %s: epoch=%llu name=%s instance=%s tag=%s", func, str,
          (unsigned long long)entry->epoch, entry->key.name.c_str(), entry->key.instance.c_str(),
          entry->tag.c_str());
}

template <class T>
static int read_omap_entry(cls_method_context_t hctx, const std::string& name,
                           T* entry)
{
  bufferlist current_entry;
  int rc = cls_cxx_map_get_val(hctx, name, &current_entry);
  if (rc < 0) {
    return rc;
  }

  auto cur_iter = current_entry.cbegin();
  try {
    decode(*entry, cur_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode entry", __func__);
    return -EIO;
  }
  return 0;
}

template <class T>
static int read_index_entry(cls_method_context_t hctx, string& name, T* entry)
{
  int ret = read_omap_entry(hctx, name, entry);
  if (ret < 0) {
    return ret;
  }

  log_entry(__func__, "existing entry", entry);
  return 0;
}

static int read_key_entry(cls_method_context_t hctx, const cls_rgw_obj_key& key,
			  string *idx, rgw_bucket_dir_entry *entry,
                          bool special_delete_marker_name)
{
  encode_obj_index_key(key, idx);
  int rc = read_index_entry(hctx, *idx, entry);
  if (rc < 0) {
    return rc;
  }

  if (key.instance.empty() &&
      entry->flags & rgw_bucket_dir_entry::FLAG_VER_MARKER) {
    /* we only do it where key.instance is empty. In this case the
     * delete marker will have a separate entry in the index to avoid
     * collisions with the actual object, as it's mutable
     */
    if (special_delete_marker_name) {
      encode_obj_versioned_data_key(key, idx, true);
      rc = read_index_entry(hctx, *idx, entry);
      if (rc == 0) {
        return 0;
      }
    }
    encode_obj_versioned_data_key(key, idx);
    rc = read_index_entry(hctx, *idx, entry);
    if (rc < 0) {
      *entry = rgw_bucket_dir_entry(); /* need to reset entry because we initialized it earlier */
      return rc;
    }
  }

  return 0;
}

// called by rgw_bucket_complete_op() for each item in op.remove_objs
static int complete_remove_obj(cls_method_context_t hctx,
                               rgw_bucket_dir_header& header,
                               const cls_rgw_obj_key& key,
                               bool& admitted)
{
  rgw_bucket_dir_entry entry;
  string idx;
  int ret = read_key_entry(hctx, key, &idx, &entry);
  if (ret < 0) {
    CLS_LOG(1, "%s: read_key_entry name=%s instance=%s failed with %d",
          __func__, key.name.c_str(), key.instance.c_str(), ret);
    return ret;
  }
  CLS_LOG(10, "%s: read entry name=%s instance=%s category=%d", __func__,
          entry.key.name.c_str(), entry.key.instance.c_str(),
          int(entry.meta.category));
  admitted = salad_source_entry_admitted(entry);
  if (::rgw::multipart::parse_metadata_index_name(key.name) &&
      !entry.pending_map.empty()) {
    return -EBUSY;
  }
  unaccount_entry(header, entry);

  ret = remove_entry(hctx, idx, key, header);
  if (ret < 0) {
    CLS_LOG(1, "%s: cls_cxx_map_remove_key failed with %d", __func__, ret);
    return ret;
  }
  return ret;
}

static int complete_bucket_op(
  cls_method_context_t hctx, ceph::buffer::list *in, ceph::buffer::list *out,
  const std::optional<RGWModifyOp> required_role)
{
  const ConfigProxy& conf = cls_get_config(hctx);
  const object_info_t& oi = cls_get_object_info(hctx);

  // bucket index transaction instrumentation
  const bool bitx_inst =
    conf->rgw_bucket_index_transaction_instrumentation;

  CLS_LOG_BITX(bitx_inst, 10, "ENTERING %s for object oid=%s key=%s",
	       __func__, oi.soid.oid.name.c_str(), oi.soid.get_key().c_str());

  // decode request
  ::cls::rgw::write_datum::complete_request op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  if (CLS_RGW_OP_OBSERVE == op.op || CLS_RGW_OP_CREATE == op.op ||
      CLS_RGW_OP_INITIALIZE == op.op || CLS_RGW_OP_CANCEL_INITIALIZE == op.op ||
      CLS_RGW_OP_CANCEL_CREATE == op.op || CLS_RGW_OP_RETIRE == op.op ||
      CLS_RGW_OP_CANCEL_RETIRE == op.op || CLS_RGW_OP_PUBLISH_FENCED == op.op) {
    return -EINVAL; // Role-bound requests carry ordinary business opcodes.
  }

  const bool creation = required_role && is_multipart_creation(*required_role);
  if (required_role) {
    const auto identity = ::rgw::multipart::parse_metadata_index_name(op.key.name);
    const bool retirement = CLS_RGW_OP_RETIRE == *required_role;
    if ((CLS_RGW_OP_CANCEL != op.op && !(creation && CLS_RGW_OP_ADD == op.op) &&
         !(retirement && CLS_RGW_OP_DEL == op.op)) ||
        (creation && CLS_RGW_OP_ADD == op.op &&
         (0 > op.ver.pool || !op.ver.epoch || RGWObjCategory::MultiMeta != op.meta.category)) ||
        (retirement && CLS_RGW_OP_DEL == op.op && (0 > op.ver.pool || !op.ver.epoch)) ||
        op.op_tag.empty() ||
        !op.key.instance.empty() || !identity || identity->key.empty() ||
        identity->upload_id.empty() || op.multipart || op.salad_outbox ||
        (!retirement && !op.remove_objs.empty()) || op.source_fenced) {
      return -EINVAL;
    }
    if (retirement && std::any_of(op.remove_objs.begin(), op.remove_objs.end(), [](const auto& key) {
          return !key.name.starts_with(::rgw::multipart::metadata_index_prefix) ||
            key.name.ends_with(::rgw::multipart::metadata_suffix);
        })) {
      return -EINVAL; // Retirement retains native part cleanup, without other namespace authority.
    }
  }

  if (!op.creation_tag.empty() && (!op.multipart ||
      std::string::npos != op.creation_tag.find('\0'))) {
    return -EINVAL;
  }
  if (op.source_namespace && !op.source_fenced) {
    return -EINVAL;
  }
  if (op.source_fenced && (!op.multipart ||
      RGWObjCategory::MultiMeta != op.meta.category)) {
    return -EINVAL;
  }
  if (op.multipart) {
    const auto identity = ::rgw::multipart::parse_metadata_index_name(op.key.name);
    if (CLS_RGW_OP_ADD != op.op || op.op_tag.empty() ||
        !op.key.instance.empty() || 0 > op.ver.pool || 0 == op.ver.epoch ||
        !identity || identity->key.empty() || identity->upload_id.empty() ||
        op.salad_outbox || !op.remove_objs.empty()) {
      return -EINVAL;
    }
  }

  if (op.salad_outbox) {
    const auto expected_kind = CLS_RGW_OP_ADD == op.op
      ? rgw_cls_salad_source_work_kind::write
      : rgw_cls_salad_source_work_kind::remove;
    if ((CLS_RGW_OP_ADD != op.op && CLS_RGW_OP_DEL != op.op) ||
        expected_kind != op.salad_outbox->source.kind ||
        !salad_source_identity_matches(
          op.salad_outbox->source, op.key, op.locator)) {
      return -EINVAL;
    }
  }

  if (op.catalog_reply && !op.salad_outbox) {
    return -EINVAL;
  }

  if (op.catalog_reply &&
      conf->osd_max_write_op_reply_len < cls::rgw::salad::minimum_completion_reply_bytes) {
    return -EOPNOTSUPP;
  }

  std::optional<salad_source_assignment> source_assignment;
  bool outbox_replayed;
  int rc = salad_outbox_replayed(
    hctx, op.salad_outbox, source_assignment, outbox_replayed, true);
  if (rc < 0) {
    return rc;
  }
  if (outbox_replayed) {
    if (op.catalog_reply) {
      return cls::rgw::salad::encode_completion_reply(
        source_assignment->work.state,
        source_assignment->work.event_position, {}, conf->osd_max_write_op_reply_len, *out);
    }

    return 0;
  }

  CLS_LOG_BITX(bitx_inst, 1,
	       "INFO: %s: request: op=%s name=%s ver=%lu:%llu tag=%s",
	       __func__,
	       modify_op_str(op.op).c_str(), op.key.to_string().c_str(),
	       (unsigned long)op.ver.pool, (unsigned long long)op.ver.epoch,
	       op.op_tag.c_str());

  rgw_bucket_dir_header header;
  rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to read header, rc=%d",
		 __func__, rc);
    return -EINVAL;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  if (op.op_tag.empty() && (CLS_RGW_OP_ADD == op.op || CLS_RGW_OP_DEL == op.op) &&
      multipart_metadata_key(op.key.name)) {
    const auto admission = open_multipart_admission(hctx);
    if (!admission) {
      return admission.error();
    }
    if (admission->source_protocol_required) {
      return -EOPNOTSUPP;
    }
  }

  if (CLS_RGW_OP_CANCEL == op.op && !op.salad_outbox &&
      !op.op_tag.empty() &&
      !::rgw::multipart::parse_metadata_index_name(op.key.name)) {
    std::optional<rgw_cls_salad_source_work> work;
    rc = read_salad_source_work(hctx, op.op_tag, work);
    if (rc < 0) {
      return rc;
    }

    if (work && rgw_cls_salad_source_work_state::no_op == work->state) {
      return salad_source_identity_matches(
        work->identity, op.key, op.locator)
        ? 0
        : -EINVAL;
    }

    if (work && (rgw_cls_salad_source_work_kind::link == work->identity.kind ||
                 rgw_cls_salad_source_work_kind::unlink == work->identity.kind)) {
      if (rgw_cls_salad_source_work_state::open != work->state ||
          !salad_source_identity_matches(work->identity, op.key, op.locator)) {
        return -EINVAL;
      }

      // The caller has proved that no native OLH mutation was submitted or committed:
      work->olh_epoch = 0;
      return finish_salad_source_work(
        hctx, std::move(*work), rgw_cls_salad_source_work_state::no_op);
    }
  }

  rgw_bucket_dir_entry entry;
  bool ondisk = true;

  std::string idx;
  rc = read_key_entry(hctx, op.key, &idx, &entry);
  if (rc == -ENOENT) {
    if (required_role) {
      return CLS_RGW_OP_CANCEL == op.op || CLS_RGW_OP_RETIRE == required_role ? 0 : -EINVAL;
    }
    entry.key = op.key;
    entry.ver = op.ver;
    entry.meta = op.meta;
    entry.locator = op.locator;
    ondisk = false;
  } else if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s: read key entry failed, key=%s, rc=%d",
		 __func__, op.key.to_string().c_str(), rc);
    return rc;
  }

  const auto source_entry_before = op.salad_outbox && ondisk
    ? std::optional {entry}
    : std::nullopt;

  if ((op.multipart || (CLS_RGW_OP_INITIALIZE == required_role && CLS_RGW_OP_ADD == op.op) ||
       (CLS_RGW_OP_RETIRE == required_role && CLS_RGW_OP_DEL == op.op)) &&
      0 <= entry.ver.pool && entry.ver.pool != op.ver.pool) {
    return -ESTALE;
  }

  if (op.source_fenced && entry.multipart_source_namespace &&
      op.source_namespace != entry.multipart_source_namespace) {
    return -ESTALE;
  }

  if (CLS_RGW_OP_DEL == op.op && std::any_of(
        entry.pending_map.begin(), entry.pending_map.end(), [required_role](const auto& pending) {
          return is_multipart_creation(pending.second.op) ||
            (CLS_RGW_OP_RETIRE != required_role && CLS_RGW_OP_RETIRE == pending.second.op);
        })) {
    return -EBUSY;
  }
  if (CLS_RGW_OP_DEL == op.op &&
      (0 > op.ver.pool || 0 == op.ver.epoch) &&
      !entry.pending_map.empty() &&
      ::rgw::multipart::parse_metadata_index_name(op.key.name)) {
    return -EBUSY; // Absence alone cannot fence a delayed metadata mutation.
  }

  bool observer_completion = false;
  entry.index_ver = header.ver;
  /* resetting entry flags, entry might have been previously a delete
   * marker */
  entry.flags &= rgw_bucket_dir_entry::FLAG_VER;

  if (op.op_tag.size()) {
    auto pinter = entry.pending_map.find(op.op_tag);
    if (pinter == entry.pending_map.end()) {
      if (required_role && (CLS_RGW_OP_CANCEL == op.op || CLS_RGW_OP_RETIRE == required_role)) {
        return 0;
      }
      if (creation && entry.exists && entry.multipart &&
          entry.tag == op.op_tag && entry.ver.pool == op.ver.pool &&
          entry.ver.epoch >= op.ver.epoch) {
        return 0; // This creation was already acknowledged at this or a newer version.
      }
      CLS_LOG_BITX(bitx_inst, 1,
		   "ERROR: %s: couldn't find tag for pending operation with tag %s",
		   __func__, op.op_tag.c_str());
      return -EINVAL;
    }
    observer_completion = CLS_RGW_OP_OBSERVE == pinter->second.op;
    if ((!op.creation_tag.empty() || op.source_fenced) && !observer_completion) {
      return -EINVAL;
    }
    if (is_multipart_creation(pinter->second.op) && pinter->second.op != required_role) {
      return -EINVAL;
    }
    if (CLS_RGW_OP_RETIRE == pinter->second.op && CLS_RGW_OP_RETIRE != required_role) {
      return -EINVAL;
    }
    if (creation && CLS_RGW_OP_ADD == op.op && !entry.multipart) {
      return -EIO;
    }
    if ((op.multipart && CLS_RGW_OP_ADD != pinter->second.op && !observer_completion) ||
        (observer_completion && ((!op.multipart && CLS_RGW_OP_CANCEL != op.op) ||
                      op.salad_outbox || !op.remove_objs.empty()))) {
      return -EINVAL;
    }
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: removing tag %s from pending map",
		   __func__, op.op_tag.c_str());
    if (required_role) {
      const auto pending = entry.pending_map.equal_range(op.op_tag);
      if (std::any_of(pending.first, pending.second,
          [&](const auto& item) { return item.second.op != *required_role; })) {
        return -EINVAL;
      }
      entry.pending_map.erase(pending.first, pending.second);
    } else {
      entry.pending_map.erase(pinter);
    }
  }

  if (CLS_RGW_OP_ADD == op.op && !observer_completion &&
      std::any_of(entry.pending_map.begin(), entry.pending_map.end(), [creation](const auto& pending) {
        return (!creation && is_multipart_creation(pending.second.op)) ||
          CLS_RGW_OP_RETIRE == pending.second.op;
      })) {
    return -EBUSY;
  }
  if (op.op_tag.size() && op.op == CLS_RGW_OP_CANCEL) {
    suppress_salad_outbox(op.salad_outbox);
    CLS_LOG_BITX(bitx_inst, 20, "INFO: %s: op is cancel", __func__);
  } else if (op.ver.pool == entry.ver.pool &&
             op.ver.epoch && op.ver.epoch <= entry.ver.epoch &&
             !(op.multipart && entry.exists && op.ver.epoch == entry.ver.epoch)) {
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: skipping request, old epoch", __func__);
    op.op = CLS_RGW_OP_CANCEL;
  }

  // controls whether remove_objs deletions are logged
  const bool default_log_op = op.log_op && !header.syncstopped;
  // controls whether this operation is logged (depends on op.op and ondisk)
  bool log_op = default_log_op;

  // only an applied op moves the entry's version. a cancel, or an op
  // skipped above as stale, must not lower it: an older completion would
  // then pass the epoch check and overwrite the newer entry
  if (op.op != CLS_RGW_OP_CANCEL) {
    entry.ver = op.ver;
  }
  bool source_version_unlinked = false;
  if (op.op == CLS_RGW_OP_CANCEL) {
    suppress_salad_outbox(op.salad_outbox);
    log_op = false; // don't log cancelation
    if (op.op_tag.size()) {
      if (!entry.exists && entry.pending_map.empty()) {
        // a racing delete succeeded, and we canceled the last pending op
        CLS_LOG_BITX(bitx_inst, 20,
                     "INFO: %s: removing map entry with key=%s",
                     __func__, escape_str(idx).c_str());
        rc = remove_entry(hctx, idx, entry.key, header, true);
        if (rc < 0) {
          CLS_LOG_BITX(bitx_inst, 1,
                       "ERROR: %s: unable to remove map key, key=%s, rc=%d",
                       __func__, escape_str(idx).c_str(), rc);
          return rc;
        }

      } else {
        // we removed this tag from pending_map so need to write the changes
        CLS_LOG_BITX(bitx_inst, 20,
                     "INFO: %s: setting map entry at key=%s",
                     __func__, escape_str(idx).c_str());
        rc = write_entry(hctx, entry, idx, header);
        if (rc < 0) {
          CLS_LOG_BITX(bitx_inst, 1,
                       "ERROR: %s: unable to set map val, key=%s, rc=%d",
                       __func__, escape_str(idx).c_str(), rc);
          return rc;
        }
      }
    }
  } // CLS_RGW_OP_CANCEL
  else if (op.op == CLS_RGW_OP_DEL) {
    // unaccount deleted entry
    unaccount_entry(header, entry);

    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: delete op, key=%s",
		 __func__, escape_str(idx).c_str());
    entry.meta = op.meta;
    if (!ondisk) {
      suppress_salad_outbox(op.salad_outbox);
      // no entry to erase
      CLS_LOG_BITX(bitx_inst, 20,
		   "INFO: %s: key=%s not on disk, no action",
		   __func__, escape_str(idx).c_str());
      log_op = false;
    } else if (!entry.pending_map.size()) {
	CLS_LOG_BITX(bitx_inst, 20,
		     "INFO: %s: removing map entry with key=%s",
		     __func__, escape_str(idx).c_str());
      rc = remove_entry(hctx, idx, entry.key, header, true);
      if (rc < 0) {
	  CLS_LOG_BITX(bitx_inst, 1,
		       "ERROR: %s: unable to remove map key, key=%s, rc=%d",
		       __func__, escape_str(idx).c_str(), rc);
        return rc;
      }
    } else {
      entry.exists = false;
      CLS_LOG_BITX(bitx_inst, 20,
		   "INFO: %s: setting map entry at key=%s",
		   __func__, escape_str(idx).c_str());

      rc = write_entry(hctx, entry, idx, header);
      if (rc < 0) {
	CLS_LOG_BITX(bitx_inst, 1,
		     "ERROR: %s: unable to set map val, key=%s, rc=%d",
		     __func__, escape_str(idx).c_str(), rc);
        return rc;
      }
    }
  } // CLS_RGW_OP_DEL
  else if (op.op == CLS_RGW_OP_ADD) {
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: add op, key=%s",
		 __func__, escape_str(idx).c_str());
    // unaccount overwritten entry
    unaccount_entry(header, entry);

    rgw_bucket_dir_entry_meta& meta = op.meta;
    rgw_bucket_category_stats& stats = header.stats[meta.category];
    entry.meta = meta;
    entry.key = op.key;
    entry.exists = true;
    entry.tag = op.creation_tag.empty() ? op.op_tag : op.creation_tag;
    std::optional<std::string> source_list_index;
    if (op.salad_outbox && op.salad_outbox->apply_mutations &&
        op.salad_outbox->resolve_exact_epoch && source_entry_before &&
        (source_entry_before->flags & rgw_bucket_dir_entry::FLAG_VER)) {
      // The logical listing owns visibility; an unlinked instance can retain stale flags:
      std::string list_index;
      get_list_index_key(*source_entry_before, &list_index);
      rgw_bucket_dir_entry listed;
      rc = read_index_entry(hctx, list_index, &listed);
      if (-ENOENT == rc) {
        source_version_unlinked = true;
        suppress_salad_outbox(op.salad_outbox);
      }
      if (rc < 0 && -ENOENT != rc) {
        return rc;
      }
      if (0 == rc) {
        entry.flags = listed.flags;
        source_list_index = std::move(list_index);
      }
    }
    if (op.multipart) {
      entry.multipart = op.multipart;
      if (observer_completion) {
        // Verified frozen facts subsume derivative work, which cannot recreate metadata.
        settle_multipart_intents(entry, op.source_fenced && entry.multipart_source_namespace &&
          op.source_namespace == entry.multipart_source_namespace);
        // Even an exact source tag cannot fence a resend after PG duplicate history trims.
        // Only the source caller's terminal acknowledgement or actual drain resolves CREATE.
      }
    }
    // account for new entry
    stats.num_entries++;
    stats.total_size += meta.accounted_size;
    stats.total_size_rounded += cls_rgw_get_rounded_size(meta.accounted_size);
    stats.actual_size += meta.size;
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: setting map entry at key=%s",
		 __func__, escape_str(idx).c_str());
    rc = write_entry(hctx, entry, idx, header);
    if (rc < 0) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "ERROR: %s: unable to set map value at key=%s, rc=%d",
		   __func__, escape_str(idx).c_str(), rc);
      return rc;
    }
    if (source_list_index && *source_list_index != idx) {
      rc = write_entry(hctx, entry, *source_list_index, header);
      if (rc < 0) {
        return rc;
      }
    }
  } // CLS_RGW_OP_ADD

  // The OLH owner already removed the logical version before retiring its data instance:
  const bool versioned_cleanup = CLS_RGW_OP_DEL == op.op &&
    (op.bilog_flags & RGW_BILOG_FLAG_VERSIONED_OP) && source_entry_before &&
    (source_entry_before->flags & rgw_bucket_dir_entry::FLAG_VER);
  if (op.salad_outbox && CLS_RGW_OP_CANCEL != op.op &&
      !versioned_cleanup && !source_version_unlinked &&
      !op.salad_outbox->apply_mutations &&
      ((CLS_RGW_OP_ADD == op.op && salad_source_entry_admitted(entry)) ||
       (source_entry_before &&
        salad_source_entry_admitted(*source_entry_before)))) {
    invalidate_salad_outbox(
      op.salad_outbox, "no-op completion changed an admitted row");
  }

  if (op.salad_outbox && CLS_RGW_OP_ADD == op.op) {
    rc = append_salad_source_exact_change(
      op.salad_outbox, entry,
      rgw_cls_salad_source_exact_action::upsert);
    if (0 == rc && op.salad_outbox->apply_mutations &&
        salad_source_entry_current(entry)) {
      op.salad_outbox->current_action =
        rgw_cls_salad_current_action::set;
      op.salad_outbox->current_instance = entry.key.instance;
      op.salad_outbox->current_delete_marker = entry.is_delete_marker();
      op.salad_outbox->current_epoch = entry.versioned_epoch;
    }
  }

  if (op.salad_outbox && CLS_RGW_OP_DEL == op.op &&
      source_entry_before) {
    rc = append_salad_source_exact_change(
      op.salad_outbox, *source_entry_before,
      rgw_cls_salad_source_exact_action::remove);
    if (0 == rc && op.salad_outbox->apply_mutations &&
        salad_source_entry_current(*source_entry_before)) {
      op.salad_outbox->current_action =
        rgw_cls_salad_current_action::clear;
    }
  }
  if (rc < 0) {
    return rc;
  }

  if (log_op) {
    rc = log_index_operation(hctx, op.key, op.op, op.op_tag, entry.meta.mtime,
			     entry.ver, CLS_RGW_STATE_COMPLETE, header.ver,
			     header.max_marker, op.bilog_flags, NULL, NULL,
			     &op.zones_trace);
    if (rc < 0) {
      CLS_LOG_BITX(bitx_inst, 0,
		   "ERROR: %s: log_index_operation failed with rc=%d",
		   __func__, rc);
      return rc;
    }
  }

  CLS_LOG_BITX(bitx_inst, 20, "INFO: %s: remove_objs.size()=%d",
	       __func__, (int)op.remove_objs.size());
  bool removed_admitted_entry = false;
  for (const auto& remove_key : op.remove_objs) {
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: completing object remove key=%s",
		 __func__, escape_str(remove_key.to_string()).c_str());
    bool admitted = false;
    rc = complete_remove_obj(hctx, header, remove_key, admitted);
    if (rc < 0) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "WARNING: %s: complete_remove_obj, failed to remove entry, "
		   "name=%s read_index_entry ret=%d, continuing",
		   __func__, escape_str(remove_key.to_string()).c_str(), rc);
      if (::rgw::multipart::parse_metadata_index_name(remove_key.name)) {
        return rc;
      }
      continue; // part cleanup errors are not fatal
    }
    removed_admitted_entry = removed_admitted_entry || admitted;
  } // remove loop

  if (removed_admitted_entry) {
    const std::string reason = "completion removed another admitted row";

    if (op.salad_outbox) {
      invalidate_salad_outbox(op.salad_outbox, reason);
    }

    if (!op.salad_outbox) {
      rgw_cls_salad_source_partition partition;
      rc = invalidate_salad_source_partition(hctx, reason, partition);
      if (rc < 0) {
        return rc;
      }
    }
  }

  if (CLS_RGW_OP_CANCEL == op.op && !op.salad_outbox &&
      !op.op_tag.empty() &&
      !::rgw::multipart::parse_metadata_index_name(op.key.name)) {
    std::optional<rgw_cls_salad_source_work> work;
    rc = read_salad_source_work(hctx, op.op_tag, work);
    if (rc < 0) {
      return rc;
    }
    if (work) {
      rc = finish_salad_source_work(
        hctx, std::move(*work), rgw_cls_salad_source_work_state::no_op);
      if (rc < 0) {
        return rc;
      }
    }
  }

  rc = op.salad_outbox && op.salad_outbox->defer_until_link
    ? stage_salad_source_event(
        hctx, op.salad_outbox, true, std::move(source_assignment))
    : 0;
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 0,
                 "ERROR: %s: stage_salad_outbox failed with rc=%d",
                 __func__, rc);
    return rc;
  }

  if (op.salad_outbox && !op.salad_outbox->defer_until_link &&
      op.salad_outbox->apply_mutations &&
      op.salad_outbox->resolve_exact_epoch) {
    if (0 == entry.versioned_epoch) {
      return -EINVAL;
    }
    op.salad_outbox->exact_epoch = entry.versioned_epoch;
  }
  if (!op.salad_outbox || !op.salad_outbox->defer_until_link) {
    rc = write_salad_outbox(
      hctx, op.salad_outbox, std::move(source_assignment), std::nullopt,
      op.catalog_reply ? out : nullptr);
  }
  if (0 == rc && op.catalog_reply && op.salad_outbox->defer_until_link) {
    rc = cls::rgw::salad::encode_completion_reply(
      rgw_cls_salad_source_work_state::awaiting_join, 0, {},
      conf->osd_max_write_op_reply_len, *out);
  }
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 0,
                 "ERROR: %s: write_salad_outbox failed with rc=%d",
                 __func__, rc);
    return rc;
  }

  CLS_LOG_BITX(bitx_inst, 20,
	       "INFO: %s: writing bucket header", __func__);
  rc = write_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 0,
		 "ERROR: %s: failed to write bucket header ret=%d",
		 __func__, rc);
  }

  if (0 == rc && op.multipart) {
    encode(rgw_cls_multipart_complete_ret {
      .ver = entry.ver,
      .published = CLS_RGW_OP_ADD == op.op,
      .exists = entry.exists,
      .pending = !entry.pending_map.empty()
    }, *out);
  }

  CLS_LOG_BITX(bitx_inst, 10,
	       "EXITING %s: returning %d", __func__, rc);
  return rc;
} // complete_bucket_op

// The caller confirmed source absence, or fenced and rechecked an unusable reservation.
int rgw_bucket_complete_multipart_absence(
  cls_method_context_t hctx, ceph::buffer::list *in, ceph::buffer::list *out)
{
  ::cls::rgw::multipart_absence_request request;
  try {
    auto cursor = in->cbegin();
    decode(request, cursor);
    if (!cursor.end()) {
      return -EINVAL;
    }
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }
  const auto identity = ::rgw::multipart::parse_metadata_index_name(request.key.name);
  if (!identity || identity->key.empty() || identity->upload_id.empty() ||
      !request.key.instance.empty() || request.observer.empty() || 0 > request.pool) {
    return -EINVAL;
  }
  rgw_bucket_dir_header header;
  if (const auto status = read_bucket_header(hctx, &header); status < 0) {
    return status;
  }
  if (const auto status = guard_bucket_resharding(hctx, header); status < 0) {
    return status;
  }
  std::string key;
  rgw_bucket_dir_entry entry;
  if (const auto status = read_key_entry(hctx, request.key, &key, &entry); status < 0) {
    return -ENOENT == status ? -ESTALE : status;
  }
  if (entry.key != request.key || !entry.is_visible() || !entry.is_valid() ||
      entry.is_common_prefix()) {
    return -EIO;
  }
  if (entry.ver.pool != request.pool || !entry.multipart_source_namespace ||
      *entry.multipart_source_namespace != request.source_namespace) {
    return -ESTALE;
  }
  const auto own = entry.pending_map.equal_range(request.observer);
  if (own.first == own.second) {
    return -ESTALE;
  }
  if (std::any_of(own.first, own.second, [](const auto& pending) {
        return CLS_RGW_OP_OBSERVE != pending.second.op;
      })) {
    return -EINVAL;
  }
  unaccount_entry(header, entry);
  entry.exists = false;
  settle_multipart_intents(entry, true);
  const bool pending = !entry.pending_map.empty();
  const auto status = pending ? write_entry(hctx, entry, key, header) :
    remove_entry(hctx, key, entry.key, header, true);
  if (status < 0) {
    return status;
  }
  if (const auto status = write_bucket_header(hctx, &header); status < 0) {
    return status;
  }
  encode(::cls::rgw::multipart_absence_reply {.pending = pending}, *out);
  return 0;
}

int rgw_bucket_complete_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  return complete_bucket_op(hctx, in, out, std::nullopt);
}

int rgw_bucket_cancel_multipart_observer(
  cls_method_context_t hctx, ceph::buffer::list *in, ceph::buffer::list *out)
{
  return complete_bucket_op(hctx, in, out, CLS_RGW_OP_OBSERVE);
}

int rgw_bucket_complete_multipart_initialize(
  cls_method_context_t hctx, ceph::buffer::list *in, ceph::buffer::list *out)
{
  return complete_bucket_op(hctx, in, out, CLS_RGW_OP_INITIALIZE);
}

int rgw_bucket_complete_multipart_create(
  cls_method_context_t hctx, ceph::buffer::list *in, ceph::buffer::list *out)
{
  return complete_bucket_op(hctx, in, out, CLS_RGW_OP_CREATE);
}

int rgw_bucket_complete_multipart_retire(
  cls_method_context_t hctx, ceph::buffer::list *in, ceph::buffer::list *out)
{
  return complete_bucket_op(hctx, in, out, CLS_RGW_OP_RETIRE);
}

static int read_olh(cls_method_context_t hctx,cls_rgw_obj_key& obj_key, rgw_bucket_olh_entry *olh_data_entry, string *index_key, bool *found)
{
  cls_rgw_obj_key olh_key;
  olh_key.name = obj_key.name;

  encode_olh_data_key(olh_key, index_key);
  int ret = read_index_entry(hctx, *index_key, olh_data_entry);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_key.name.c_str(), ret);
    return ret;
  }
  if (found) {
    *found = (ret != -ENOENT);
  }
  return 0;
}

static void update_olh_log(rgw_bucket_olh_entry& olh_data_entry, OLHLogOp op, const string& op_tag,
                           cls_rgw_obj_key& key, bool delete_marker, uint64_t epoch)
{
  CLS_LOG(20, "%s: op=%d op_tag=%s key=%s epoch=%lu", __func__,
          op, op_tag.c_str(), key.to_string().c_str(), epoch);
  vector<rgw_bucket_olh_log_entry>& log = olh_data_entry.pending_log[epoch];
  rgw_bucket_olh_log_entry log_entry;
  log_entry.epoch = epoch;
  log_entry.op = op;
  log_entry.op_tag = op_tag;
  log_entry.key = key;
  log_entry.delete_marker = delete_marker;
  log.push_back(log_entry);
}

static int write_obj_instance_entry(cls_method_context_t hctx, rgw_bucket_dir_entry& instance_entry,
                                    const string& instance_idx, rgw_bucket_dir_header& header)
{
  CLS_LOG(20, "write_entry() instance=%s idx=%s flags=%d", escape_str(instance_entry.key.instance).c_str(),
          instance_idx.c_str(), instance_entry.flags);
  /* write the instance entry */
  int ret = write_entry(hctx, instance_entry, instance_idx, header);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: write_entry() instance_key=%s ret=%d", escape_str(instance_idx).c_str(), ret);
    return ret;
  }
  return 0;
}

/*
 * write object instance entry, and if needed also the list entry
 */
static int write_obj_entries(cls_method_context_t hctx, rgw_bucket_dir_entry& instance_entry,
                             const string& instance_idx, rgw_bucket_dir_header& header)
{
  int ret = write_obj_instance_entry(hctx, instance_entry, instance_idx, header);
  if (ret < 0) {
    return ret;
  }
  string instance_list_idx;
  get_list_index_key(instance_entry, &instance_list_idx);

  if (instance_idx != instance_list_idx) {
    CLS_LOG(20, "write_entry() idx=%s flags=%d", escape_str(instance_list_idx).c_str(), instance_entry.flags);
    /* write a new list entry for the object instance */
    ret = write_entry(hctx, instance_entry, instance_list_idx, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_entry() instance=%s instance_list_idx=%s ret=%d", instance_entry.key.instance.c_str(), instance_list_idx.c_str(), ret);
      return ret;
    }
  }
  return 0;
}


class BIVerObjEntry {
  cls_method_context_t hctx;
  cls_rgw_obj_key key;
  string instance_idx;

  rgw_bucket_dir_entry instance_entry;

  bool initialized;

public:
  BIVerObjEntry(cls_method_context_t& _hctx, const cls_rgw_obj_key& _key) : hctx(_hctx), key(_key), initialized(false) {
    // empty
  }

  int init(bool check_delete_marker = true) {
    int ret = read_key_entry(hctx, key, &instance_idx, &instance_entry,
                             check_delete_marker && key.instance.empty()); /* this is potentially a delete marker, for null objects we
                                                                              keep separate instance entry for the delete markers */

    if (ret < 0) {
      CLS_LOG(0, "ERROR: read_key_entry() idx=%s ret=%d", instance_idx.c_str(), ret);
      return ret;
    }
    initialized = true;
    CLS_LOG(20, "read instance_entry key.name=%s key.instance=%s flags=%d", instance_entry.key.name.c_str(), instance_entry.key.instance.c_str(), instance_entry.flags);
    return 0;
  }

  rgw_bucket_dir_entry& get_dir_entry() {
    return instance_entry;
  }

  void init_as_delete_marker(rgw_bucket_dir_entry_meta& meta) {
    /* a deletion marker, need to initialize it, there's no instance entry for it yet */
    instance_entry.key = key;
    instance_entry.flags = rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
    instance_entry.meta = meta;
    instance_entry.tag = "delete-marker";

    initialized = true;
  }

  void set_epoch(uint64_t epoch) {
    instance_entry.versioned_epoch = epoch;
  }

  int unlink_list_entry(rgw_bucket_dir_header& header) {
    string list_idx, list_sub_ver;
    /* this instance has a previous list entry, remove that entry */
    get_list_index_key(instance_entry, &list_idx);
    CLS_LOG(20, "unlink_list_entry() list_idx=%s", escape_str(list_idx).c_str());
    int ret = remove_entry(hctx, list_idx, instance_entry.key, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: remove_entry() list_idx=%s ret=%d", list_idx.c_str(), ret);
      return ret;
    }
    return 0;
  }

  int unlink(rgw_bucket_dir_header& header, const cls_rgw_obj_key& key) {
    /* remove the instance entry */
    CLS_LOG(20, "unlink() idx=%s", escape_str(instance_idx).c_str());
    int ret = remove_entry(hctx, instance_idx, key, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: remove_entry() instance_idx=%s ret=%d", instance_idx.c_str(), ret);
      return ret;
    }
    return 0;
  }

  int write_entries(uint64_t flags_set, uint64_t flags_reset,
                    rgw_bucket_dir_header& header) {
    if (!initialized) {
      int ret = init();
      if (ret < 0) {
        return ret;
      }
    }
    instance_entry.flags &= ~flags_reset;
    instance_entry.flags |= flags_set;

    /* write the instance and list entries */
    bool special_delete_marker_key = (instance_entry.is_delete_marker() && instance_entry.key.instance.empty());
    encode_obj_versioned_data_key(key, &instance_idx, special_delete_marker_key);
    int ret = write_obj_entries(hctx, instance_entry, instance_idx, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_obj_entries() instance_idx=%s ret=%d", instance_idx.c_str(), ret);
      return ret;
    }

    return 0;
  }

  int write(uint64_t epoch, bool current, rgw_bucket_dir_header& header) {
    if (instance_entry.versioned_epoch > 0) {
      CLS_LOG(20, "%s: instance_entry.versioned_epoch=%lu epoch=%lu", __func__, instance_entry.versioned_epoch, epoch);
      /* this instance has a previous list entry, remove that entry */
      int ret = unlink_list_entry(header);
      if (ret < 0) {
        return ret;
      }
    }

    uint64_t flags = rgw_bucket_dir_entry::FLAG_VER;
    if (current) {
      flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
    }

    instance_entry.versioned_epoch = epoch;
    return write_entries(flags, 0, header);
  }

  int demote_current(rgw_bucket_dir_header& header) {
    return write_entries(0, rgw_bucket_dir_entry::FLAG_CURRENT, header);
  }

  bool is_delete_marker() {
    return instance_entry.is_delete_marker();
  }

  int find_next_key(cls_rgw_obj_key *next_key, bool *found) {
    string list_idx;
    /* this instance has a previous list entry, remove that entry */
    get_list_index_key(instance_entry, &list_idx);
    /* this is the current head, need to update! */
    map<string, bufferlist> keys;
    bool more;
    string filter = key.name; /* list key starts with key name, filter it to avoid a case where we cross to
                                 different namespace */
    int ret = cls_cxx_map_get_vals(hctx, list_idx, filter, 1, &keys, &more);
    if (ret < 0) {
      return ret;
    }

    if (keys.size() < 1) {
      *found = false;
      return 0;
    }

    rgw_bucket_dir_entry next_entry;

    auto last = keys.rbegin();
    try {
      auto iter = last->second.cbegin();
      decode(next_entry, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR; failed to decode entry: %s", last->first.c_str());
      return -EIO;
    }

    *found = (key.name == next_entry.key.name);
    if (*found) {
      *next_key = next_entry.key;
    }

    return 0;
  }

  real_time mtime() {
    return instance_entry.meta.mtime;
  }
}; // class BIVerObjEntry


class BIOLHEntry {
  cls_method_context_t hctx;
  cls_rgw_obj_key key;

  string olh_data_idx;
  rgw_bucket_olh_entry olh_data_entry;

  bool initialized;
public:
  BIOLHEntry(cls_method_context_t& _hctx, const cls_rgw_obj_key& _key) : hctx(_hctx), key(_key), initialized(false) { }

  int init(bool *exists) {
    /* read olh */
    int ret = read_olh(hctx, key, &olh_data_entry, &olh_data_idx, exists);
    if (ret < 0) {
      return ret;
    }

    initialized = true;
    return 0;
  }

  /**
   * This is called when a new instance of an object (in a versioned bucket) is added (via PUT) or an existing instance is removed.
   * A part of that process is to update the OLH entry (in the bucket index) with the correct modification timestamp (epoch).
   * This timestamp is then used later on to guard against OLH updates for add/remove instance ops that happened *before*
   * the latest op that updated the OLH entry.
   * @param candidate_epoch - this is provided (> 0) in the case when a remote epoch is coming in as the result of multisite sync;
   * @param replace - true to replace the epoch if larger than the old one;
   */
  bool start_modify (uint64_t candidate_epoch, bool replace = true) {
    // only update the olh.epoch if it is newer than the current one.
    if (candidate_epoch < olh_data_entry.epoch) {
      return false; /* olh cannot be modified, old epoch */
    }

    if (replace) {
      olh_data_entry.epoch = candidate_epoch;
    }
    return true;
  }

  uint64_t get_epoch() {
    return olh_data_entry.epoch;
  }

  void set_epoch(uint64_t epoch) {
    olh_data_entry.epoch = epoch;
  }

  rgw_bucket_olh_entry& get_entry() {
    return olh_data_entry;
  }

  void update(cls_rgw_obj_key& key, bool delete_marker) {
    olh_data_entry.delete_marker = delete_marker;
    olh_data_entry.key = key;
  }

  int write(rgw_bucket_dir_header& header) {
    /* write the olh data entry */
    int ret = write_entry(hctx, olh_data_entry, olh_data_idx, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_entry() olh_key=%s ret=%d", olh_data_idx.c_str(), ret);
      return ret;
    }

    return 0;
  }

  void update_log(OLHLogOp op, const string& op_tag, cls_rgw_obj_key& key, bool delete_marker, uint64_t epoch = 0) {
    if (epoch == 0) {
      epoch = olh_data_entry.epoch;
    }
    update_olh_log(olh_data_entry, op, op_tag, key, delete_marker, epoch);
  }

  bool exists() { return olh_data_entry.exists; }

  void set_exists(bool exists) {
    olh_data_entry.exists = exists;
  }

  bool pending_removal() { return olh_data_entry.pending_removal; }

  void set_pending_removal(bool pending_removal) {
    olh_data_entry.pending_removal = pending_removal;
  }

  const string& get_tag() { return olh_data_entry.tag; }
  void set_tag(const string& tag) {
    olh_data_entry.tag = tag;
  }
};

static int write_version_marker(cls_method_context_t hctx, cls_rgw_obj_key& key,
                                rgw_bucket_dir_header& header)
{
  rgw_bucket_dir_entry entry;
  entry.key = key;
  entry.flags = rgw_bucket_dir_entry::FLAG_VER_MARKER;
  int ret = write_entry(hctx, entry, key.name, header);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: write_entry returned ret=%d", ret);
    return ret;
  }
  return 0;
}

/*
 * plain entries are the ones who were created when bucket was not
 * versioned, if we override these objects, we need to convert these
 * to versioned entries -- ones that have both data entry, and listing
 * key. Their version is going to be empty though
 */
static int convert_plain_entry_to_versioned(cls_method_context_t hctx,
                                            cls_rgw_obj_key& key,
                                            bool demote_current,
                                            bool instance_only,
                                            rgw_bucket_dir_header& header,
                                            uint64_t& versioned_epoch,
                                            bool& converted)
{
  converted = false;
  if (!key.instance.empty()) {
    return -EINVAL;
  }

  rgw_bucket_dir_entry entry;

  string orig_idx;
  int ret = read_key_entry(hctx, key, &orig_idx, &entry);
  if (ret != -ENOENT) {
    if (ret < 0) {
      CLS_LOG(0, "ERROR: read_key_entry() returned ret=%d", ret);
      return ret;
    }

    converted = true;
    entry.versioned_epoch = versioned_epoch =
          duration_cast<std::chrono::nanoseconds>(entry.meta.mtime.time_since_epoch()).count();
    entry.flags |= rgw_bucket_dir_entry::FLAG_VER;

    if (demote_current) {
      entry.flags &= ~rgw_bucket_dir_entry::FLAG_CURRENT;
    }

    string new_idx;
    encode_obj_versioned_data_key(key, &new_idx);

    if (instance_only) {
      ret = write_obj_instance_entry(hctx, entry, new_idx, header);
    } else {
      ret = write_obj_entries(hctx, entry, new_idx, header);
    }
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_obj_entries new_idx=%s returned %d",
	      new_idx.c_str(), ret);
      return ret;
    }
  }

  ret = write_version_marker(hctx, key, header);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

/*
 * Link an object version to an olh, update the relevant index
 * entries. It will also handle the deletion marker case. We have a
 * few entries that we need to take care of. For object 'foo',
 * instance BAR, we'd update the following (not actual encoding):
 *
 *  - olh data: [BI_BUCKET_OLH_DATA_INDEX]foo
 *  - object instance data: [BI_BUCKET_OBJ_INSTANCE_INDEX]foo,BAR
 *  - object instance list entry: foo,123,BAR
 *
 *  The instance list entry needs to be ordered by newer to older, so
 *  we generate an appropriate number string that follows the name.
 *  The top instance for each object is marked appropriately. We
 *  generate instance entry for deletion markers here, as they are not
 *  created prior.
 */
static int rgw_bucket_link_olh(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  string olh_data_idx;
  string instance_idx;

  // decode request
  rgw_cls_link_olh_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_link_olh_op(): failed to decode request\n");
    return -EINVAL;
  }

  if (op.catalog_reply) {
    if (!op.salad_outbox) {
      return -EINVAL;
    }
    if (cls_get_config(hctx)->osd_max_write_op_reply_len <
        cls::rgw::salad::minimum_olh_completion_reply_bytes) {
      return -EOPNOTSUPP;
    }
  }

  if (op.salad_outbox) {
    const auto object = rgw_obj_key {op.key};
    if (rgw_cls_salad_source_work_kind::link !=
          op.salad_outbox->source.kind ||
        !salad_source_identity_matches(
          op.salad_outbox->source, op.key, object.get_loc())) {
      return -EINVAL;
    }
  }

  std::optional<salad_source_assignment> source_assignment;
  bool outbox_replayed;
  int rc = salad_outbox_replayed(
    hctx, op.salad_outbox, source_assignment, outbox_replayed);
  if (rc < 0) {
    return rc;
  }

  if (outbox_replayed) {
    cls::rgw::salad::encode_olh_epoch(
      source_assignment->work.olh_epoch, op.catalog_reply, *out);
    if (op.catalog_reply) {
      return cls::rgw::salad::encode_completion_reply(
        source_assignment->work.state, source_assignment->work.event_position, {},
        cls_get_config(hctx)->osd_max_write_op_reply_len, *out);
    }

    return 0;
  }

  CLS_LOG(20, "%s: op_tag=%s key=%s olh_epoch=%lu", __func__,
          op.op_tag.c_str(), op.key.to_string().c_str(), op.olh_epoch);

  struct rgw_bucket_dir_header header;
  rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s(): failed to read header\n", __func__);
    return rc;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  /* read instance entry */
  BIVerObjEntry obj(hctx, op.key);
  int ret = obj.init(op.delete_marker);

  /* NOTE: When a delete is issued, a key instance is always provided,
   * either the one for which the delete is requested or a new random
   * one when no instance is specified. So we need to see which of
   * these two cases we're dealing with. The variable `existed` will
   * be true if the instance was specified and false if it was
   * randomly generated. It might have been cleaner if the instance
   * were empty and randomly generated here and returned in the reply,
   * as that would better allow a typo in the instance id. This code
   * should be audited and possibly cleaned up. */

  bool existed = (ret == 0);
  const auto source_obj_before = op.salad_outbox && existed
    ? std::optional {obj.get_dir_entry()}
    : std::nullopt;
  if (ret == -ENOENT && op.delete_marker) {
    ret = 0;
  }
  if (ret < 0) {
    return ret;
  }

  std::optional<std::string> staged_outbox_token;
  if (op.salad_outbox) {
    std::optional<rgw_cls_salad_outbox_entry> staged;
    ret = read_staged_salad_outbox(
      hctx, obj.get_dir_entry().tag, *op.salad_outbox, staged);
    if (ret < 0) {
      return ret;
    }
    if (staged) {
      staged_outbox_token = staged->source.token;
      staged->source = std::move(op.salad_outbox->source);
      staged->resolve_exact_epoch = true;
      staged->defer_until_link = false;
      op.salad_outbox = std::move(*staged);
    }
  }

  /* read olh */
  BIOLHEntry olh(hctx, op.key);
  bool olh_found = false;
  ret = olh.init(&olh_found);
  if (ret < 0) {
    return ret;
  }

  uint64_t now_epoch = duration_cast<std::chrono::nanoseconds>(real_clock::now().time_since_epoch()).count();

  if (existed && !real_clock::is_zero(op.unmod_since)) {
    timespec mtime = ceph::real_clock::to_timespec(obj.mtime());
    timespec unmod = ceph::real_clock::to_timespec(op.unmod_since);
    if (!op.high_precision_time) {
      mtime.tv_nsec = 0;
      unmod.tv_nsec = 0;
    }
    if (mtime >= unmod) {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, false, now_epoch);
      ret = olh.write(header);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: failed to update olh ret=%d", ret);
        return ret;
      }
      if (!staged_outbox_token) {
        suppress_salad_outbox(op.salad_outbox);
      }

      if (staged_outbox_token) {
        if (0 == obj.get_dir_entry().versioned_epoch) {
          return -EINVAL;
        }

        ret = append_salad_source_exact_change(
          op.salad_outbox, obj.get_dir_entry(),
          rgw_cls_salad_source_exact_action::upsert);
        if (ret < 0) {
          return ret;
        }

        op.salad_outbox->exact_epoch =
          obj.get_dir_entry().versioned_epoch;
      }

      // An explicit zero suppresses FIFO logging, including on source replay:
      if (source_assignment) {
        source_assignment->work.olh_epoch = 0;
      }

      if (op.catalog_reply) {
        cls::rgw::salad::encode_olh_epoch(uint64_t {0}, true, *out);
      }

      ret = write_salad_outbox(
        hctx, op.salad_outbox, std::move(source_assignment),
        staged_outbox_token, op.catalog_reply ? out : nullptr);
      if (ret < 0) {
        return ret;
      }

      if (!op.catalog_reply) {
        cls::rgw::salad::encode_olh_epoch(uint64_t {0}, false, *out);
      }
      return 0; /* no need to set error, we just return 0 and avoid
		 * writing to the bi log */
    }
  }

  bool removing;

  /*
   * Special handling for null instance object / delete-marker. For
   * these objects we're going to have separate instances for a data
   * object vs. delete-marker to avoid collisions. We now check if we
   * got to overwrite a previous entry, and in that case we'll remove
   * its list entry.
   */
  if (op.key.instance.empty()) {
    BIVerObjEntry other_obj(hctx, op.key);
    ret = other_obj.init(!op.delete_marker); /* try reading the other
					      * null versioned
					      * entry */
    existed = (ret >= 0 && !other_obj.is_delete_marker());
    if (ret >= 0 && other_obj.is_delete_marker() != op.delete_marker) {
      ret = other_obj.unlink_list_entry(header);
      if (ret < 0) {
        return ret;
      }

      ret = append_salad_source_exact_change(
        op.salad_outbox, other_obj.get_dir_entry(),
        rgw_cls_salad_source_exact_action::remove);
      if (ret < 0) {
        return ret;
      }
    }

    removing = existed && op.delete_marker;
    if (!removing) {
      ret = other_obj.unlink(header, op.key);
      if (ret < 0) {
        return ret;
      }
    }
  } else {
    removing = (existed && !obj.is_delete_marker() && op.delete_marker);
  }

  if (op.delete_marker) {
    /* a deletion marker, need to initialize entry as such */
    obj.init_as_delete_marker(op.meta);
  }

  const uint64_t prev_epoch = olh.get_epoch();
  bool promoted = false;

  // op.olh_epoch is provided (> 0) in the case when a remote epoch is coming in as the result of multisite sync;
  uint64_t candidate_epoch = op.olh_epoch ? op.olh_epoch : now_epoch;

  if (source_assignment) {
    source_assignment->work.olh_epoch = candidate_epoch;
  }

  cls::rgw::salad::encode_olh_epoch(candidate_epoch, op.catalog_reply, *out);
  CLS_LOG(20, "%s: key=%s olh_epoch=%lu candidate_epoch=%lu",
          __func__, op.key.to_string().c_str(), op.olh_epoch, candidate_epoch);
  if (olh.start_modify(candidate_epoch)) {
    // promote this version to current if it's a newer epoch, or if it matches the
    // current epoch and sorts after the current instance
    const bool promote = (olh.get_epoch() > prev_epoch) ||
        (olh.get_epoch() == prev_epoch &&
            olh.get_entry().key.instance >= op.key.instance);
    promoted = promote;
    const bool epoch_collision = olh.get_epoch() == prev_epoch;

    if (olh_found) {
      const string &olh_tag = olh.get_tag();
      if (op.olh_tag != olh_tag) {
        if (!olh.pending_removal()) {
          CLS_LOG(5, "NOTICE: op.olh_tag (%s) != olh.tag (%s)", op.olh_tag.c_str(), olh_tag.c_str());
          return -ECANCELED;
        }
        /* if pending removal, this is a new olh instance */
        olh.set_tag(op.olh_tag);
      }
      if (epoch_collision) {
        auto const &s_key = op.key.to_string();
        CLS_LOG(1, "NOTICE: versioned epoch collision (%lu) for object %s", prev_epoch, s_key.c_str());
      }
      if (promote && olh.exists()) {
        rgw_bucket_olh_entry &olh_entry = olh.get_entry();
        /* found olh, previous instance is no longer the latest, need to update */
        if (!(olh_entry.key == op.key)) {
          BIVerObjEntry old_obj(hctx, olh_entry.key);

          ret = old_obj.demote_current(header);
          if (ret < 0) {
            CLS_LOG(0, "ERROR: could not demote current on previous key ret=%d", ret);
            return ret;
          }

          ret = append_salad_source_exact_change(
            op.salad_outbox, old_obj.get_dir_entry(),
            rgw_cls_salad_source_exact_action::upsert);
          if (ret < 0) {
            return ret;
          }
        }
      }
      olh.set_pending_removal(false);
    } else {
      bool instance_only = (op.key.instance.empty() && op.delete_marker);
      cls_rgw_obj_key key(op.key.name);
      uint64_t versioned_epoch = candidate_epoch;
      bool converted;
      ret = convert_plain_entry_to_versioned(
        hctx, key, promote, instance_only, header, versioned_epoch,
        converted);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: convert_plain_entry_to_versioned ret=%d", ret);
        return ret;
      }
      if (converted) {
        invalidate_salad_outbox(
          op.salad_outbox,
          "version transition converted a plain index entry");
      }
      olh.set_tag(op.olh_tag);
      if (op.key.instance.empty()) {
        obj.set_epoch(versioned_epoch);
      }
    }

    /* update the olh log */
    olh.update_log(CLS_RGW_OLH_OP_LINK_OLH, op.op_tag, op.key, op.delete_marker, now_epoch);
    if (removing) {
      olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
    }

    if (promote) {
      olh.update(op.key, op.delete_marker);
    }
    olh.set_exists(true);

    /* write the instance and list entries */
    ret = obj.write(olh.get_epoch(), promote, header);
    if (ret < 0) {
      return ret;
    }

    ret = olh.write(header);
  } else {
    ret = obj.write(candidate_epoch, false, header);
    if (ret < 0) {
      return ret;
    }

    // no point here in adding CLS_RGW_OLH_OP_LINK_OLH to the pending log as we know that
    // the epoch is already stale compared to the current - so no point in applying it;

    if (removing) {
      olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
    } else {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, false, now_epoch);
    }
    ret = olh.write(header);
  }

  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to update olh ret=%d", ret);
    return ret;
  }

  if (source_obj_before &&
      salad_source_entry_admitted(*source_obj_before) &&
      source_obj_before->versioned_epoch !=
        obj.get_dir_entry().versioned_epoch) {
    ret = append_salad_source_exact_change(
      op.salad_outbox, *source_obj_before,
      rgw_cls_salad_source_exact_action::remove);
    if (ret < 0) {
      return ret;
    }
  }

  ret = append_salad_source_exact_change(
    op.salad_outbox, obj.get_dir_entry(),
    rgw_cls_salad_source_exact_action::upsert);
  if (ret < 0) {
    return ret;
  }

  if (promoted && op.salad_outbox &&
      op.salad_outbox->apply_mutations) {
    op.salad_outbox->current_action =
      rgw_cls_salad_current_action::set;
    op.salad_outbox->current_instance = op.key.instance;
    op.salad_outbox->current_delete_marker = op.delete_marker;
    op.salad_outbox->current_epoch =
      obj.get_dir_entry().versioned_epoch;
  }
  if (op.salad_outbox && op.salad_outbox->apply_mutations &&
      op.salad_outbox->resolve_exact_epoch) {
    op.salad_outbox->exact_epoch = obj.get_dir_entry().versioned_epoch;
  }
  ret = promoted && op.salad_outbox &&
        op.salad_outbox->apply_mutations &&
        !op.delete_marker && !staged_outbox_token
    ? stage_salad_source_event(
        hctx, op.salad_outbox, false, std::move(source_assignment),
        op.catalog_reply ? out : nullptr)
    : write_salad_outbox(
        hctx, op.salad_outbox, std::move(source_assignment),
        staged_outbox_token, op.catalog_reply ? out : nullptr);
  if (ret < 0) {
    return ret;
  }

  if (!op.log_op) {
    return write_header_while_logrecord(hctx, header);
  }

  if (header.syncstopped) {
    return write_header_while_logrecord(hctx, header);
  }

  rgw_bucket_dir_entry& entry = obj.get_dir_entry();

  rgw_bucket_entry_ver ver;
  ver.epoch = candidate_epoch;

  string *powner = NULL;
  string *powner_display_name = NULL;

  if (op.delete_marker) {
    powner = &entry.meta.owner;
    powner_display_name = &entry.meta.owner_display_name;
  }

  RGWModifyOp operation = (op.delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH);
  ret = log_index_operation(hctx, op.key, operation, op.op_tag,
                            entry.meta.mtime, ver,
                            CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker, op.bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP,
                            powner, powner_display_name, &op.zones_trace);
  if (ret < 0)
    return ret;

  return write_bucket_header(hctx, &header); /* updates header version */
}

static int rgw_bucket_refresh_instance(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  rgw_cls_refresh_instance_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  rgw_bucket_dir_entry entry;
  string idx;
  rc = read_key_entry(hctx, op.key, &idx, &entry);
  if (rc == -ENOENT) {
    CLS_LOG(10, "%s: no instance entry for key=%s, nothing to refresh",
            __func__, op.key.to_string().c_str());
    return 0;
  }
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: read_key_entry key=%s rc=%d",
            __func__, op.key.to_string().c_str(), rc);
    return rc;
  }

  /*
   * Only versioned instances have a separate list entry. complete_op
   * refreshes this instance's data entry (size/etag/mtime), but the
   * bucket version listing reads the list entry, so copy the refreshed
   * data entry into it and leave the data entry untouched. No OLH
   * change and no stats change; complete_op already accounted the size
   * delta.
   */
  if (!(entry.flags & rgw_bucket_dir_entry::FLAG_VER)) {
    CLS_LOG(10, "%s: key=%s is not a versioned instance, skipping",
            __func__, op.key.to_string().c_str());
    return 0;
  }

  string list_idx;
  get_list_index_key(entry, &list_idx);
  if (idx != list_idx) {
    rc = write_entry(hctx, entry, list_idx, header);
    if (rc < 0) {
      CLS_LOG(0, "ERROR: %s: write_entry key=%s rc=%d",
              __func__, op.key.to_string().c_str(), rc);
      return rc;
    }
  }

  return write_bucket_header(hctx, &header); /* updates header version */
}

static int rgw_bucket_unlink_instance(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  string olh_data_idx;
  string instance_idx;

  // decode request
  rgw_cls_unlink_instance_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_rm_obj_instance_op(): failed to decode request\n");
    return -EINVAL;
  }

  if (op.catalog_reply) {
    if (!op.salad_outbox) {
      return -EINVAL;
    }
    if (cls_get_config(hctx)->osd_max_write_op_reply_len <
        cls::rgw::salad::minimum_olh_completion_reply_bytes) {
      return -EOPNOTSUPP;
    }
  }

  if (op.salad_outbox) {
    const auto object = rgw_obj_key {op.key};
    if (rgw_cls_salad_source_work_kind::unlink !=
          op.salad_outbox->source.kind ||
        !salad_source_identity_matches(
          op.salad_outbox->source, op.key, object.get_loc())) {
      return -EINVAL;
    }
  }

  std::optional<salad_source_assignment> source_assignment;
  bool outbox_replayed;
  int ret = salad_outbox_replayed(
    hctx, op.salad_outbox, source_assignment, outbox_replayed);
  if (ret < 0) {
    return ret;
  }

  if (outbox_replayed) {
    cls::rgw::salad::encode_olh_epoch(
      source_assignment->work.olh_epoch, op.catalog_reply, *out);
    if (op.catalog_reply) {
      return cls::rgw::salad::encode_completion_reply(
        source_assignment->work.state, source_assignment->work.event_position, {},
        cls_get_config(hctx)->osd_max_write_op_reply_len, *out);
    }

    return 0;
  }

  CLS_LOG(20, "%s: op_tag=%s key=%s olh_epoch=%lu", __func__,
          op.op_tag.c_str(), op.key.to_string().c_str(), op.olh_epoch);

  cls_rgw_obj_key dest_key = op.key;

  struct rgw_bucket_dir_header header;
  ret = read_bucket_header(hctx, &header);
  if (ret < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_unlink_instance(): failed to read header\n");
    return ret;
  }

  ret = guard_bucket_resharding(hctx, header);
  if (ret < 0) {
    return ret;
  }

  BIVerObjEntry obj(hctx, dest_key);
  BIOLHEntry olh(hctx, dest_key);

  ret = obj.init();
  if (ret < 0) {
    if (ret != -ENOENT) {
      CLS_LOG(0, "ERROR: obj.init() returned ret=%d", ret);
    }
    return ret;
  }

  ret = append_salad_source_exact_change(
    op.salad_outbox, obj.get_dir_entry(),
    rgw_cls_salad_source_exact_action::remove);
  if (ret < 0) {
    return ret;
  }

  bool olh_found;
  ret = olh.init(&olh_found);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: olh.init() returned ret=%d", ret);
    return ret;
  }

  uint64_t now_epoch = duration_cast<std::chrono::nanoseconds>(real_clock::now().time_since_epoch()).count();
  uint64_t candidate_epoch = op.olh_epoch ? op.olh_epoch : now_epoch;
  bool join_successor = false;

  if (source_assignment) {
    source_assignment->work.olh_epoch = candidate_epoch;
  }

  cls::rgw::salad::encode_olh_epoch(candidate_epoch, op.catalog_reply, *out);
  CLS_LOG(20, "%s: key=%s olh_epoch=%lu candidate_epoch=%lu",
          __func__, op.key.to_string().c_str(), op.olh_epoch, candidate_epoch);

  if (!olh_found) {
    bool instance_only = false;
    cls_rgw_obj_key key(dest_key.name);
    uint64_t versioned_epoch = candidate_epoch - 1;
    bool converted;
    ret = convert_plain_entry_to_versioned(
      hctx, key, true, instance_only, header, versioned_epoch, converted);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: convert_plain_entry_to_versioned ret=%d", ret);
      return ret;
    }
    if (converted) {
      invalidate_salad_outbox(
        op.salad_outbox,
        "version transition converted a plain index entry");
    }
    olh.update(dest_key, false);
    olh.set_tag(op.olh_tag);

    obj.set_epoch(versioned_epoch);
  }

  // op.olh_epoch is provided (> 0) in the case when a remote epoch is coming in as the result of multisite sync;
  if (olh.start_modify(candidate_epoch, false)) {
    rgw_bucket_olh_entry &olh_entry = olh.get_entry();
    cls_rgw_obj_key &olh_key = olh_entry.key;
    CLS_LOG(20, "%s: updating olh log: existing olh entry: %s[%s] (delete_marker=%d)", __func__,
            olh_key.name.c_str(), olh_key.instance.c_str(), olh_entry.delete_marker);

    if (olh_key == dest_key) {
      /* this is the current head, need to update the OLH! */
      cls_rgw_obj_key next_key;
      bool found = false;
      ret = obj.find_next_key(&next_key, &found);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: obj.find_next_key() returned ret=%d", ret);
        return ret;
      }

      if (found) {
        BIVerObjEntry next(hctx, next_key);
        ret = next.init();
        if (ret < 0) {
          CLS_LOG(0, "ERROR: next.init() returned ret=%d", ret);
          return ret;
        }

        uint64_t next_epoch = next.get_dir_entry().versioned_epoch;
        ret = next.write(next_epoch, true, header);
        if (ret < 0) {
          CLS_LOG(0, "ERROR: next.write() returned ret=%d", ret);
          return ret;
        }

        ret = append_salad_source_exact_change(
          op.salad_outbox, next.get_dir_entry(),
          rgw_cls_salad_source_exact_action::upsert);
        if (ret < 0) {
          return ret;
        }

        CLS_LOG(20, "%s: updating olh log: link olh -> %s[%s] (is_delete=%d)", __func__,
                next_key.name.c_str(), next_key.instance.c_str(), (int) next.is_delete_marker());

        olh.update(next_key, next.is_delete_marker());
        olh.update_log(CLS_RGW_OLH_OP_LINK_OLH, op.op_tag, next_key, next.is_delete_marker(), now_epoch);
        // use the next entry's versioned_epoch in the olh entry since it's the new head now
        olh.set_epoch(next_epoch);
        join_successor = !next.is_delete_marker();
        if (op.salad_outbox && op.salad_outbox->apply_mutations) {
          op.salad_outbox->current_action =
            rgw_cls_salad_current_action::set;
          op.salad_outbox->current_instance = next_key.instance;
          op.salad_outbox->current_delete_marker =
            next.is_delete_marker();
          op.salad_outbox->current_epoch = next_epoch;
        }
      } else {
        // next_key is empty, but we need to preserve its name in case this entry
        // gets resharded, because this key is used for hash placement
        next_key.name = dest_key.name;
        olh.update(next_key, false);
        if (olh.get_epoch() == 0) {
          olh.set_epoch(candidate_epoch);
        }
        olh.update_log(CLS_RGW_OLH_OP_UNLINK_OLH, op.op_tag, next_key, false, now_epoch);
        olh.set_exists(false);
        olh.set_pending_removal(true);
        if (op.salad_outbox && op.salad_outbox->apply_mutations) {
          op.salad_outbox->current_action =
            rgw_cls_salad_current_action::clear;
        }
      }
    }

    if (!obj.is_delete_marker()) {
      olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
    } else {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, true, now_epoch);

      /* this is a delete marker, it's our responsibility to remove its
       * instance entry */
      ret = obj.unlink(header, op.key);
      if (ret < 0) {
        return ret;
      }
    }

    ret = obj.unlink_list_entry(header);
    if (ret < 0) {
      return ret;
    }
  }
  else {
    ret = obj.unlink_list_entry(header);
    if (ret < 0) {
      return ret;
    }

    if (obj.is_delete_marker()) {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, true, now_epoch);

      ret = olh.write(header);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: failed to update olh ret=%d", ret);
        return ret;
      }

      // This stale marker omits the native bilog, so omit the FIFO entry too:
      if (source_assignment) {
        source_assignment->work.olh_epoch = 0;
      }

      out->clear();
      cls::rgw::salad::encode_olh_epoch(uint64_t {0}, op.catalog_reply, *out);
      return write_salad_outbox(
        hctx, op.salad_outbox, std::move(source_assignment), std::nullopt,
        op.catalog_reply ? out : nullptr);
    }

    olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
  }

  ret = olh.write(header);
  if (ret < 0) {
    return ret;
  }

  ret = join_successor && op.salad_outbox &&
        op.salad_outbox->apply_mutations
    ? stage_salad_source_event(
        hctx, op.salad_outbox, false, std::move(source_assignment),
        op.catalog_reply ? out : nullptr)
    : write_salad_outbox(
        hctx, op.salad_outbox, std::move(source_assignment), std::nullopt,
        op.catalog_reply ? out : nullptr);
  if (ret < 0) {
    return ret;
  }

  if (!op.log_op) {
    return write_header_while_logrecord(hctx, header);
  }

  if (header.syncstopped) {
    return write_header_while_logrecord(hctx, header);
  }

  rgw_bucket_entry_ver ver;
  ver.epoch = candidate_epoch;

  real_time mtime = obj.mtime(); /* mtime has no real meaning in
                                  * instance removal context */
  ret = log_index_operation(hctx, op.key, CLS_RGW_OP_UNLINK_INSTANCE, op.op_tag,
                            mtime, ver,
                            CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker,
                            op.bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP, NULL, NULL, &op.zones_trace);
  if (ret < 0)
    return ret;

  return write_bucket_header(hctx, &header); /* updates header version */
}

static int rgw_bucket_read_olh_log(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_read_olh_log_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_read_olh_log(): failed to decode request\n");
    return -EINVAL;
  }

  if (!op.olh.instance.empty()) {
    CLS_LOG(1, "bad key passed in (non empty instance)");
    return -EINVAL;
  }

  rgw_bucket_olh_entry olh_data_entry;
  string olh_data_key;
  encode_olh_data_key(op.olh, &olh_data_key);
  int ret = read_index_entry(hctx, olh_data_key, &olh_data_entry);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  if (olh_data_entry.tag != op.olh_tag) {
    CLS_LOG(1, "NOTICE: %s: olh_tag_mismatch olh_data_entry.tag=%s op.olh_tag=%s", __func__, olh_data_entry.tag.c_str(), op.olh_tag.c_str());
    return -ECANCELED;
  }

  rgw_cls_read_olh_log_ret op_ret;

#define MAX_OLH_LOG_ENTRIES 1000
  map<uint64_t, vector<rgw_bucket_olh_log_entry> >& log = olh_data_entry.pending_log;

  if (log.begin()->first > op.ver_marker && log.size() <= MAX_OLH_LOG_ENTRIES) {
    op_ret.log = log;
    op_ret.is_truncated = false;
  } else {
    auto iter = log.upper_bound(op.ver_marker);

    for (int i = 0; i < MAX_OLH_LOG_ENTRIES && iter != log.end(); ++i, ++iter) {
      op_ret.log[iter->first] = iter->second;
    }
    op_ret.is_truncated = (iter != log.end());
  }

  // this is for backward compatibility
  if (!op.get_stales) {
    auto iter = op_ret.log.begin();
    while (iter != op_ret.log.end()) {
      std::erase_if(iter->second, [](const auto& e) { return e.op == CLS_RGW_OLH_OP_STALE; });
      if (iter->second.empty()) {
        iter = op_ret.log.erase(iter);
      } else {
        ++iter;
      }
    }
  }

  encode(op_ret, *out);

  return 0;
}

static int rgw_bucket_trim_olh_log(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_trim_olh_log_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_trim_olh_log(): failed to decode request\n");
    return -EINVAL;
  }

  if (!op.olh.instance.empty()) {
    CLS_LOG(1, "bad key passed in (non empty instance)");
    return -EINVAL;
  }

  /* read olh entry */
  rgw_bucket_olh_entry olh_data_entry;
  string olh_data_key;
  encode_olh_data_key(op.olh, &olh_data_key);
  int ret = read_index_entry(hctx, olh_data_key, &olh_data_entry);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  if (olh_data_entry.tag != op.olh_tag) {
    CLS_LOG(1, "NOTICE: %s: olh_tag_mismatch olh_data_entry.tag=%s op.olh_tag=%s", __func__, olh_data_entry.tag.c_str(), op.olh_tag.c_str());
    return -ECANCELED;
  }

  /* remove all versions up to and including ver from the pending map */
  auto& log = olh_data_entry.pending_log;
  auto liter = log.begin();
  while (liter != log.end() && liter->first <= op.ver) {
    auto rm_iter = liter;
    ++liter;
    log.erase(rm_iter);
  }

  struct rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s(): failed to read header\n", __func__);
    return rc;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  /* write the olh data entry */
  ret = write_entry(hctx, olh_data_entry, olh_data_key, header);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: write_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  return 0;
}

static int rgw_bucket_clear_olh(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bucket_clear_olh_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_clear_olh(): failed to decode request\n");
    return -EINVAL;
  }

  if (!op.key.instance.empty()) {
    CLS_LOG(1, "bad key passed in (non empty instance)");
    return -EINVAL;
  }

  struct rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s(): failed to read header\n", __func__);
    return rc;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  /* read olh entry */
  rgw_bucket_olh_entry olh_data_entry;
  string olh_data_key, olh_sub_ver;
  encode_olh_data_key(op.key, &olh_data_key);
  int ret = read_index_entry(hctx, olh_data_key, &olh_data_entry);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  if (olh_data_entry.tag != op.olh_tag) {
    CLS_LOG(1, "NOTICE: %s: olh_tag_mismatch olh_data_entry.tag=%s op.olh_tag=%s", __func__, olh_data_entry.tag.c_str(), op.olh_tag.c_str());
    return -ECANCELED;
  }

  ret = remove_entry(hctx, olh_data_key, olh_data_entry.key, header);
  if (ret < 0) {
    CLS_LOG(1, "NOTICE: %s: can't remove key %s ret=%d", __func__, olh_data_key.c_str(), ret);
    return ret;
  }

  rgw_bucket_dir_entry plain_entry;

  /* read plain entry, make sure it's a versioned place holder */
  ret = read_index_entry(hctx, op.key.name, &plain_entry);
  if (ret == -ENOENT) {
    /* we're done, no entry existing */
    return 0;
  }
  if (ret < 0) {
    CLS_LOG(0, "ERROR: read_index_entry key=%s ret=%d", op.key.name.c_str(), ret);
    return ret;
  }

  if ((plain_entry.flags & rgw_bucket_dir_entry::FLAG_VER_MARKER) == 0) {
    /* it's not a version marker, don't remove it */
    return 0;
  }

  ret = remove_entry(hctx, op.key.name, plain_entry.key, header);
  if (ret < 0) {
    CLS_LOG(1, "NOTICE: %s: can't remove key %s ret=%d", __func__, op.key.name.c_str(), ret);
    return ret;
  }

  return 0;
}

int rgw_dir_suggest_changes(cls_method_context_t hctx,
			    bufferlist *in, bufferlist *out)
{
  const ConfigProxy& conf = cls_get_config(hctx);
  const object_info_t& oi = cls_get_object_info(hctx);

  // bucket index transaction instrumentation
  const bool bitx_inst =
    conf->rgw_bucket_index_transaction_instrumentation;

  CLS_LOG_BITX(bitx_inst, 10, "ENTERING %s for object oid=%s key=%s",
	       __func__, oi.soid.oid.name.c_str(), oi.soid.get_key().c_str());

  bufferlist header_bl;
  rgw_bucket_dir_header header;
  bool header_changed = false;

  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  const uint64_t config_op_expiration =
    conf->rgw_pending_bucket_index_op_expiration;

  // priority order -- 1) bucket header, 2) global config, 3) DEFAULT;
  // a value of zero indicates go down the list
  timespan tag_timeout(
    std::chrono::seconds(
      header.tag_timeout ?
      header.tag_timeout :
      (config_op_expiration ?
       config_op_expiration :
       CEPH_RGW_DEFAULT_TAG_TIMEOUT)));
  CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: tag_timeout=%ld", __func__, tag_timeout.count());

  auto in_iter = in->cbegin();

  while (!in_iter.end()) {
    __u8 op;
    rgw_bucket_dir_entry cur_change;
    rgw_bucket_dir_entry cur_disk;
    std::vector<std::string> expired_source_work;
    try {
      decode(op, in_iter);
      decode(cur_change, in_iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "ERROR: %s: failed to decode request", __func__);
      return -EINVAL;
    }

    bufferlist cur_disk_bl;
    // check if the log op flag is set and strip it from the op
    bool log_op = (op & CEPH_RGW_DIR_SUGGEST_LOG_OP) != 0;
    op &= CEPH_RGW_DIR_SUGGEST_OP_MASK;

    string cur_change_key;
    encode_obj_index_key(cur_change.key, &cur_change_key);

    CLS_LOG_BITX(bitx_inst, 10,
		 "INFO: %s: op=%c, cur_change_key=%s, cur_change.exists=%d",
		 __func__, op, escape_str(cur_change_key).c_str(), cur_change.exists);
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: setting map entry at key=%s",
		 __func__, escape_str(cur_change_key).c_str());
    int ret = cls_cxx_map_get_val(hctx, cur_change_key, &cur_disk_bl);
    if (ret < 0 && ret != -ENOENT) {
      CLS_LOG_BITX(bitx_inst, 20,
		   "ERROR: %s: accessing map, key=%s error=%d", __func__,
		   escape_str(cur_change_key).c_str(), ret);
      return -EINVAL;
    }

    if (ret == -ENOENT) {
      CLS_LOG_BITX(bitx_inst, 20,
		   "WARNING: %s: accessing map, key not found key=%s, continuing",
		   __func__, escape_str(cur_change_key).c_str());
      continue;
    }

    if (cur_disk_bl.length()) {
      auto cur_disk_iter = cur_disk_bl.cbegin();
      try {
        decode(cur_disk, cur_disk_iter);
      } catch (ceph::buffer::error& error) {
        CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to decode cur_disk",
		     __func__);
        return -EINVAL;
      }

      if (cur_disk.multipart) {
        if (cur_change.multipart && cur_change.multipart != cur_disk.multipart) {
          return -EINVAL;
        }
        cur_change.multipart = cur_disk.multipart;
      }

      // Expiry does not fence a delayed metadata write or its completion.
      if (!cur_disk.multipart &&
          !::rgw::multipart::parse_metadata_index_name(cur_change_key)) {
        const auto cur_time = real_clock::now();
        auto iter = cur_disk.pending_map.begin();
        while (iter != cur_disk.pending_map.end()) {
          auto cur_iter = iter++; // IMPORTANT, cur_iter might be invalidated
          if (cur_time > (cur_iter->second.timestamp + timespan(tag_timeout))) {
            CLS_LOG_BITX(bitx_inst, 0,
                         "WARNING: %s: expired pending map entry for \"%s\" "
                         "(pending_state=%d, op=%s) expired and was removed",
                         __func__, cur_iter->first.c_str(), cur_iter->second.state,
                         modify_op_str(cur_iter->second.op).c_str());
            expired_source_work.push_back(cur_iter->first);
            cur_disk.pending_map.erase(cur_iter);
          }
        }
      }
    } // if

    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: op=%c cur_disk.pending_map.empty()=%d cur_disk.exists=%d "
		 "cur_disk.index_ver=%d cur_change.exists=%d cur_change.index_ver=%d",
		 __func__, op, cur_disk.pending_map.empty(), cur_disk.exists,
		 (int)cur_disk.index_ver, cur_change.exists,
		 (int)cur_change.index_ver);

    if (cur_change.index_ver < cur_disk.index_ver) {
      // a pending on-disk entry was completed since this suggestion was made,
      // don't apply it yet. if the index really is inconsistent, the next
      // listing will get the latest version and resend the suggestion
      continue;
    }

    if (cur_disk.pending_map.empty()) {
      CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: cur_disk.pending_map is empty", __func__);
      if (cur_disk.exists) {
        rgw_bucket_category_stats& old_stats = header.stats[cur_disk.meta.category];
	CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: stats.num_entries: %ld -> %ld",
		     __func__, old_stats.num_entries, old_stats.num_entries - 1);
        old_stats.num_entries--;
        old_stats.total_size -= cur_disk.meta.accounted_size;
        old_stats.total_size_rounded -= cls_rgw_get_rounded_size(cur_disk.meta.accounted_size);
        old_stats.actual_size -= cur_disk.meta.size;
        header_changed = true;
      }
      rgw_bucket_category_stats& stats = header.stats[cur_change.meta.category];

      switch(op) {
      case CEPH_RGW_REMOVE:
	CLS_LOG_BITX(bitx_inst, 10,
		     "INFO: %s: CEPH_RGW_REMOVE name=%s encoded=%s",
		     __func__, escape_str(cur_change.key.to_string()).c_str(),
		     escape_str(cur_change_key).c_str());

	CLS_LOG_BITX(bitx_inst, 20,
		     "INFO: %s: removing map entry with key=%s",
		     __func__, escape_str(cur_change_key).c_str());
	ret = remove_entry(hctx, cur_change_key, cur_change.key, header);
	if (ret < 0) {
	  CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: unable to remove key, key=%s, error=%d",
		       __func__, escape_str(cur_change_key).c_str(), ret);
	  return ret;
	}
        if (log_op && cur_disk.exists && !header.syncstopped) {
          ret = log_index_operation(hctx, cur_disk.key, CLS_RGW_OP_DEL, cur_disk.tag, cur_disk.meta.mtime,
                                    cur_disk.ver, CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker, 0, NULL, NULL, NULL);
          if (ret < 0) {
            CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: failed to log operation ret=%d",
			 __func__, ret);
            return ret;
          }
        }
        break;
      case CEPH_RGW_UPDATE:
	CLS_LOG_BITX(bitx_inst, 10,
		     "INFO: %s: CEPH_RGW_UPDATE name=%s stats.num_entries: %ld -> %ld",
		     __func__, escape_str(cur_change.key.to_string()).c_str(),
		     stats.num_entries, stats.num_entries + 1);

        stats.num_entries++;
        stats.total_size += cur_change.meta.accounted_size;
        stats.total_size_rounded += cls_rgw_get_rounded_size(cur_change.meta.accounted_size);
        stats.actual_size += cur_change.meta.size;
        header_changed = true;
        cur_change.index_ver = header.ver;

	CLS_LOG_BITX(bitx_inst, 20,
		     "INFO: %s: setting map entry at key=%s",
		     __func__, escape_str(cur_change.key.to_string()).c_str());
        ret = write_entry(hctx, cur_change, cur_change_key, header);
        if (ret < 0) {
	  CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: unable to set value for key, key=%s, error=%d",
		       __func__, escape_str(cur_change_key).c_str(), ret);
	  return ret;
	}
        if (log_op && !header.syncstopped) {
          ret = log_index_operation(hctx, cur_change.key, CLS_RGW_OP_ADD, cur_change.tag, cur_change.meta.mtime,
                                    cur_change.ver, CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker, 0, NULL, NULL, NULL);
          if (ret < 0) {
	    CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: failed to log operation ret=%d", __func__, ret);
            return ret;
          }
        }
        break;
      } // switch(op)

      for (const auto& token : expired_source_work) {
        std::optional<rgw_cls_salad_source_work> work;
        ret = read_salad_source_work(hctx, token, work);
        if (ret < 0) {
          return ret;
        }
        if (!work || salad_source_work_terminal(*work)) {
          continue;
        }

        rgw_cls_salad_source_partition partition;
        bool replayed;
        ret = invalidate_salad_source_work(
          hctx, std::move(*work), "pending bucket-index repair",
          partition, replayed);
        if (ret < 0) {
          return ret;
        }
      }
    } // if (cur_disk.pending_map.empty())
  } // while (!in_iter.end())

  if (header_changed) {
    CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: bucket header changed, writing", __func__);
    int ret = write_bucket_header(hctx, &header);
    if (ret < 0) {
      CLS_LOG_BITX(bitx_inst, 0,
		   "ERROR: %s: failed to write bucket header ret=%d",
		   __func__, ret);
    } else {
      CLS_LOG_BITX(bitx_inst, 10, "EXITING %s, returning %d", __func__, ret);
    }
    return ret;
  }

  CLS_LOG_BITX(bitx_inst, 10, "EXITING %s, returning 0", __func__);
  return 0;
} // rgw_dir_suggest_changes

static int rgw_obj_remove(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_remove_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  if (op.keep_attr_prefixes.empty()) {
    return cls_cxx_remove(hctx);
  }

  map<string, bufferlist> attrset;
  int ret = cls_cxx_getxattrs(hctx, &attrset);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_getxattrs() returned %d", __func__, ret);
    return ret;
  }

  map<string, bufferlist> new_attrs;
  for (auto iter = op.keep_attr_prefixes.begin();
       iter != op.keep_attr_prefixes.end(); ++iter) {
    auto& check_prefix = *iter;

    for (auto aiter = attrset.lower_bound(check_prefix);
         aiter != attrset.end(); ++aiter) {
      const string& attr = aiter->first;

      if (attr.substr(0, check_prefix.size()) > check_prefix) {
        break;
      }

      new_attrs[attr] = aiter->second;
    }
  }

  CLS_LOG(20, "%s: removing object", __func__);
  ret = cls_cxx_remove(hctx);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_remove returned %d", __func__, ret);
    return ret;
  }

  if (new_attrs.empty()) {
    /* no data to keep */
    return 0;
  }

  ret = cls_cxx_create(hctx, false);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_create returned %d", __func__, ret);
    return ret;
  }

  for (auto aiter = new_attrs.begin();
       aiter != new_attrs.end(); ++aiter) {
    const auto& attr = aiter->first;

    ret = cls_cxx_setxattr(hctx, attr.c_str(), &aiter->second);
    CLS_LOG(20, "%s: setting attr: %s", __func__, attr.c_str());
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_setxattr (attr=%s) returned %d", __func__, attr.c_str(), ret);
      return ret;
    }
  }

  return 0;
}

static int rgw_obj_store_pg_ver(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_store_pg_ver_op op;
  bool return_version = false;
  auto iter = in->cbegin();
  try {
    op.decode(iter, return_version);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  if (return_version &&
      cls_get_config(hctx)->osd_max_write_op_reply_len < sizeof(uint64_t)) {
    return -EOPNOTSUPP;
  }

  bufferlist bl;
  uint64_t ver = cls_current_version(hctx);
  encode(ver, bl);
  int ret = cls_cxx_setxattr(hctx, op.attr.c_str(), &bl);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_setxattr (attr=%s) returned %d", __func__, op.attr.c_str(), ret);
    return ret;
  }

  if (return_version) {
    out->claim_append(bl);
  }

  return 0;
}

static int rgw_obj_check_attrs_prefix(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_check_attrs_prefix op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  if (op.check_prefix.empty()) {
    return -EINVAL;
  }

  map<string, bufferlist> attrset;
  int ret = cls_cxx_getxattrs(hctx, &attrset);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_getxattrs() returned %d", __func__, ret);
    return ret;
  }

  bool exist = false;

  for (auto aiter = attrset.lower_bound(op.check_prefix);
       aiter != attrset.end(); ++aiter) {
    const auto& attr = aiter->first;

    if (attr.substr(0, op.check_prefix.size()) > op.check_prefix) {
      break;
    }

    exist = true;
  }

  if (exist == op.fail_if_exist) {
    return -ECANCELED;
  }

  return 0;
}

static int rgw_obj_check_mtime(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_check_mtime op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  real_time obj_ut;
  int ret = cls_cxx_stat2(hctx, NULL, &obj_ut);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_stat() returned %d", __func__, ret);
    return ret;
  }
  if (ret == -ENOENT) {
    CLS_LOG(10, "object does not exist, skipping check");
  }

  ceph_timespec obj_ts = ceph::real_clock::to_ceph_timespec(obj_ut);
  ceph_timespec op_ts = ceph::real_clock::to_ceph_timespec(op.mtime);

  if (!op.high_precision_time) {
    obj_ts.tv_nsec = 0;
    op_ts.tv_nsec = 0;
  }

  CLS_LOG(10, "%s: obj_ut=%lld.%06lld op.mtime=%lld.%06lld", __func__,
          (long long)obj_ts.tv_sec, (long long)obj_ts.tv_nsec,
          (long long)op_ts.tv_sec, (long long)op_ts.tv_nsec);

  bool check;

  switch (op.type) {
  case CLS_RGW_CHECK_TIME_MTIME_EQ:
    check = (obj_ts == op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_LT:
    check = (obj_ts < op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_LE:
    check = (obj_ts <= op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_GT:
    check = (obj_ts > op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_GE:
    check = (obj_ts >= op_ts);
    break;
  default:
    return -EINVAL;
  };

  if (!check) {
    return -ECANCELED;
  }

  return 0;
}

static int rgw_bi_get_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bi_get_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  string idx;

  switch (op.type) {
    case BIIndexType::Plain:
      idx = op.key.name;
      break;
    case BIIndexType::Instance:
      encode_obj_index_key(op.key, &idx);
      break;
    case BIIndexType::OLH:
      encode_olh_data_key(op.key, &idx);
      break;
    default:
      CLS_LOG(10, "%s: invalid key type encoding: %d",
	      __func__, int(op.type));
      return -EINVAL;
  }

  rgw_cls_bi_get_ret op_ret;

  rgw_cls_bi_entry& entry = op_ret.entry;

  entry.type = op.type;
  entry.idx = idx;

  int r = cls_cxx_map_get_val(hctx, idx, &entry.data);
  if (r < 0) {
      CLS_LOG(10, "%s: cls_cxx_map_get_val() returned %d", __func__, r);
      return r;
  }

  encode(op_ret, *out);

  return 0;
}

static int rgw_bi_put_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bi_put_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  rgw_cls_bi_entry& entry = op.entry;
  if (multipart_metadata_key(entry.idx)) {
    rgw_bucket_dir_header header;
    const auto result = read_bucket_header(hctx, &header);
    if (result < 0) {
      return result;
    }
    // Raw imports do not enter the source reshard log.
    if (header.resharding()) {
      return -CLS_RGW_ERR_BUSY_RESHARDING;
    }
    if (const auto admission = open_multipart_admission(hctx); !admission) {
      return admission.error();
    }
  }
  const auto projected = project_imported_multipart(hctx, entry, false);
  if (projected < 0) {
    return projected;
  }
  if (entry.type == BIIndexType::ReshardDeleted) {
    int r = cls_cxx_map_remove_key(hctx, entry.idx);
    if (r < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_map_remove_key() returned r=%d", __func__, r);
    }
    return -ENOENT == r ? 0 : r;
  } else {
    int r = cls_cxx_map_set_val(hctx, entry.idx, &entry.data);
    if (r < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_map_set_val() returned r=%d", __func__, r);
    }
    return r;
  }
}

static int rgw_bi_put_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  rgw_cls_bi_put_entries_op op;
  try {
    auto iter = in->cbegin();
    decode(op, iter);
  } catch (const ceph::buffer::error&) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  const size_t limit = cls_get_config(hctx)->osd_max_omap_entries_per_request;
  if (op.entries.size() > limit) {
    int r = -E2BIG;
    CLS_LOG(0, "ERROR: %s: got too many entries (%zu > %zu), returning %d",
            __func__, op.entries.size(), limit, r);
    return r;
  }
  if (op.multipart_replay && !op.check_existing) {
    return -EINVAL;
  }
  if (std::ranges::any_of(op.entries, multipart_control_import)) {
    return -EINVAL; // Reject controls before interpreting existing accounting bytes.
  }

  // Stable ordering plus reverse uniqueness retains the last mutation per identity.
  std::ranges::stable_sort(op.entries, {}, &rgw_cls_bi_entry::idx);
  const auto duplicates = std::ranges::unique(
    std::views::reverse(op.entries), {}, &rgw_cls_bi_entry::idx);
  op.entries.erase(op.entries.begin(), duplicates.begin().base());

  rgw_bucket_dir_header header;
  int r = read_bucket_header(hctx, &header);
  if (r < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return r;
  }

  r = guard_bucket_resharding(hctx, header);
  if (r < 0) {
    return r;
  }

  if (std::ranges::any_of(op.entries, [](const auto& entry) {
        return multipart_metadata_key(entry.idx);
      })) {
    if (header.resharding()) {
      return -CLS_RGW_ERR_BUSY_RESHARDING;
    }
    if (const auto admission = open_multipart_admission(hctx); !admission) {
      return admission.error();
    }
  }

  if (op.check_existing) {
    // fetch any existing keys and decrement their stats before overwriting
    std::set<std::string> keys;
    for (const auto& entry : op.entries) {
      keys.insert(entry.idx);
    }

    std::map<std::string, ceph::buffer::list> vals;
    r = cls_cxx_map_get_vals_by_keys(hctx, keys, &vals);
    if (r < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_map_get_vals_by_keys() returned r=%d",
              __func__, r);
      return r;
    }

    for (auto& [idx, data] : vals) {
      rgw_cls_bi_entry entry;
      entry.type = bi_type(idx);
      entry.data = std::move(data);

      cls_rgw_obj_key key;
      RGWObjCategory category;
      rgw_bucket_category_stats stats;
      const bool account = entry.get_info(&key, &category, &stats);
      if (account) {
        auto& dest = header.stats[category];
        dest.total_size -= stats.total_size;
        dest.total_size_rounded -= stats.total_size_rounded;
        dest.num_entries -= stats.num_entries;
        dest.actual_size -= stats.actual_size;
      }
    } // foreach vals
  } // if op.check_existing

  std::map<std::string, ceph::buffer::list> new_vals;

  for (auto& entry : op.entries) {
    r = project_imported_multipart(hctx, entry, op.multipart_replay);
    if (r < 0) {
      return r;
    }
    if (entry.type == BIIndexType::ReshardDeleted) {
      r = cls_cxx_map_remove_key(hctx, entry.idx);
      if (r < 0 && -ENOENT != r) {
        CLS_LOG(0, "ERROR: %s: cls_cxx_map_remove_key(%s) returned r=%d",
                __func__, entry.idx.c_str(), r);
        return r;
      }
      continue;
    }

    cls_rgw_obj_key key;
    RGWObjCategory category;
    rgw_bucket_category_stats stats;
    const bool account = entry.get_info(&key, &category, &stats);
    if (account) {
      auto& dest = header.stats[category];
      dest.total_size += stats.total_size;
      dest.total_size_rounded += stats.total_size_rounded;
      dest.num_entries += stats.num_entries;
      dest.actual_size += stats.actual_size;
    }

    new_vals.emplace(std::move(entry.idx), std::move(entry.data));
  }

  r = cls_cxx_map_set_vals(hctx, &new_vals);
  if (r < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_map_set_vals() returned r=%d", __func__, r);
    return r;
  }

  return write_bucket_header(hctx, &header);
}

/* The plain entries in the bucket index are divided into two regions
 * divided by the special entries that begin with 0x80. Those below
 * ("Low") are ascii entries. Those above ("High") bring in unicode
 * entries. This enum allows either or both regions to be listed in
 * list_plain_entries(). It's convenient that "Both" be in between the
 * others so we can use "<= Both" or ">= Both" logic.
 */
using ::cls::rgw::datum_adapter::PlainEntriesRegion;


/*
 * Lists plain entries in either or both regions, the region of those
 * beginning with an ASCII character or a non-ASCII character, which
 * surround the "ugly" namespace used by special entries for versioned
 * buckets.
 *
 * The entries parameter is not cleared and additional entries are
 * appended to it.
 */
static int list_plain_entries(cls_method_context_t hctx,
                              const std::string& name_filter,
                              const std::string& marker,
                              uint32_t max,
                              std::list<rgw_cls_bi_entry>* entries,
                              bool* pmore,
			      const PlainEntriesRegion region = PlainEntriesRegion::Both)
{
  CLS_LOG(10, "entered %s: name_filter=\"%s\", marker=\"%s\", max=%d, "
	  "region=%d",
	  __func__, escape_str(name_filter).c_str(),
	  escape_str(marker).c_str(), max, static_cast<int>(region));
  bool more = false;
  const int result = ::cls::rgw::datum_adapter::list_plain_entries(
      hctx, name_filter, marker, BI_PREFIX_BEGIN, BI_PREFIX_END, region, max, *entries, more);
  if (result >= 0 && pmore) {
    *pmore = more;
  }
  return result;
}

// Native key construction stays here; listing and statistics share the prefix.
template <BIIndexType Type>
static std::string special_entries_prefix(const std::string& name)
{
    std::string prefix;
    if constexpr (BIIndexType::Instance == Type) {
        encode_obj_versioned_data_key(cls_rgw_obj_key {name}, &prefix);
        if (name.empty()) {
            prefix.resize(1 + bucket_index_prefixes[BI_BUCKET_OBJ_INSTANCE_INDEX].size());
        }
    } else {
        encode_olh_data_key(cls_rgw_obj_key {name}, &prefix);
    }
    return prefix;
}

template <BIIndexType Type>
static int list_special_entries(cls_method_context_t context,
                                const std::string& name, const std::string& marker,
                                const uint32_t maximum,
                                std::list<rgw_cls_bi_entry>& entries, bool& more)
{
    const auto prefix = special_entries_prefix<Type>(name);
    return ::cls::rgw::datum_adapter::list_special_entries(context, Type, prefix,
                                                          name, marker, maximum, entries, more);
}

static int reshard_log_list_entries(cls_method_context_t hctx, const string& marker,
                                    uint32_t max, list<rgw_cls_bi_entry>& entries, bool *truncated)
{
  string start_key, end_key;
  start_key = BI_PREFIX_CHAR;
  start_key.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX]);

  string bi_type_marker = start_key;

  end_key = BI_PREFIX_CHAR;
  end_key.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX + 1]);

  if (!marker.empty()) {
    start_key.append(marker);
  }

  map<string, bufferlist> keys;
  int ret = cls_cxx_map_get_vals(hctx, start_key, string(), max, &keys, truncated);
  CLS_LOG(20, "%s(): start_key=%s keys.size()=%d", __func__, escape_str(start_key).c_str(), (int)keys.size());
  if (ret < 0) {
    return ret;
  }

  map<string, bufferlist>::iterator iter;
  for (iter = keys.begin(); iter != keys.end(); ++iter) {
    if (iter->first.compare(end_key) >= 0) {
      if (truncated) {
        *truncated = false;
      }
      return 0;
    }

    rgw_cls_bi_entry entry;
    auto biter = iter->second.cbegin();
    try {
      decode(entry, biter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: %s: failed to decode buffer for rgw_cls_bi_entry \"%s\"",
	      __func__, escape_str(iter->first).c_str());
      return -EIO;
    }
    if (entry.type != BIIndexType::ReshardDeleted)
      entry.type = bi_type(iter->first, bi_type_marker);

    CLS_LOG(20, "reshard_log_list_entries key=%s bl.length=%d\n", entry.idx.c_str(), (int)iter->second.length());

    entries.push_back(entry);
  }
  return 0;
}

static int check_index(cls_method_context_t hctx,
		       const rgw_bucket_dir_header& existing_header,
		       rgw_bucket_dir_header *calc_header)
{
  const auto prefix = special_entries_prefix<BIIndexType::Instance>({});
  return ::cls::rgw::datum_adapter::calculate_index(
      hctx, BI_PREFIX_BEGIN, BI_PREFIX_END, prefix, existing_header, *calc_header);
}

int rgw_bucket_rebuild_index(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  rgw_bucket_dir_header existing_header;
  int rc = read_bucket_header(hctx, &existing_header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: check_index(): failed to read header\n");
    return rc;
  }

  rc = guard_bucket_resharding(hctx, existing_header);
  if (rc < 0) {
    return rc;
  }

  rgw_bucket_dir_header calc_header;
  rc = check_index(hctx, existing_header, &calc_header);
  if (rc < 0)
    return rc;

  return write_bucket_header(hctx, &calc_header);
}


int rgw_bucket_check_index(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  rgw_cls_check_index_ret ret;
  int rc = read_bucket_header(hctx, &ret.existing_header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: check_index(): failed to read header\n");
    return rc;
  }

  rc = check_index(hctx, ret.existing_header, &ret.calculated_header);
  if (rc < 0)
    return rc;

  encode(ret, *out);

  return 0;
}


/* Lists all the entries that appear in a bucket index listing,
 * or list all the entries in reshardlog namespace.
 *
 * It may not be obvious why this function calls four segment scans
 * (plain-low, instance, OLH and plain-high) that list parts of the index rather
 * than just move a marker through the space from start to end. The
 * reason is that a name filter may be provided in the op, and in that
 * case most entries will be skipped over, and small segments within
 * each larger segment will be listed.
 *
 * Ideally, each segment scan should be able to
 * handle a marker and filter, if either/both is provided,
 * efficiently. So, for example, if the marker is after the segment,
 * ideally return quickly rather than iterating through entries in the
 * segment.
 *
 * Additionally, each segment scan, if successful,
 * is expected to return the number of entries added to the output
 * list as a non-negative value. As per usual, negative return values
 * indicate error conditions.
 */
static int rgw_bi_list_op(cls_method_context_t hctx,
			  bufferlist* in,
			  bufferlist* out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bi_list_op op;
  auto iter = in->cbegin();
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  constexpr uint32_t MAX_BI_LIST_ENTRIES = 1000;
  const uint32_t max = std::min(op.max, MAX_BI_LIST_ENTRIES);

  CLS_LOG(20, "%s: op.marker=\"%s\", op.name_filter=\"%s\", op.max=%u "
	  "max=%u, op.reshardlog=%d",
	  __func__, escape_str(op.marker).c_str(),
	  escape_str(op.name_filter).c_str(),
	  op.max, max, op.reshardlog);

  int ret;
  rgw_cls_bi_list_ret op_ret;

  if (op.reshardlog) {
    ret = reshard_log_list_entries(hctx, op.marker, max,
				   op_ret.entries,
				   &op_ret.is_truncated);
    if (ret < 0) {
      return ret;
    }
    CLS_LOG(20, "%s: returning %lu entries, is_truncated=%d",
	    __func__, op_ret.entries.size(), op_ret.is_truncated);
    encode(op_ret, *out);
    return 0;
  }

  uint32_t count = 0;
  bool more = false;

  ret = list_plain_entries(hctx, op.name_filter, op.marker, max,
			   &op_ret.entries, &more, PlainEntriesRegion::Low);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: list_plain_entries (low) returned ret=%d, "
	    "marker=\"%s\", filter=\"%s\", max=%d",
	    __func__, ret, escape_str(op.marker).c_str(),
	    escape_str(op.name_filter).c_str(), max);
    return ret;
  }

  count = ret;
  CLS_LOG(20, "%s: found %d plain ascii (low) entries, count=%u",
	  __func__, ret, count);

  if (!more) {
    ret = list_special_entries<BIIndexType::Instance>(hctx, op.name_filter, op.marker,
                                                     max - count, op_ret.entries, more);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: instance scan returned ret=%d",
	      __func__, ret);
      return ret;
    }

    count += ret;
    CLS_LOG(20, "%s: found %d instance entries, count=%u",
	    __func__, ret, count);
  }

  if (!more) {
    ret = list_special_entries<BIIndexType::OLH>(hctx, op.name_filter, op.marker,
                                                max - count, op_ret.entries, more);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: OLH scan returned ret=%d",
	      __func__, ret);
      return ret;
    }

    count += ret;
    CLS_LOG(20, "%s: found %d olh entries, count=%u", __func__, ret, count);
  }

  if (!more) {
    ret = list_plain_entries(hctx, op.name_filter, op.marker, max - count,
			     &op_ret.entries, &more,
			     PlainEntriesRegion::High);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: list_plain_entries (high) returned ret=%d, "
	      "marker=\"%s\", filter=\"%s\", max=%d",
	      __func__, ret, escape_str(op.marker).c_str(),
	      escape_str(op.name_filter).c_str(), max);
      return ret;
    }

    count += ret;
    CLS_LOG(20, "%s: found %d non-ascii (high) plain entries, count=%u",
	    __func__, ret, count);
  }

  op_ret.is_truncated = (count > max) || more;
  while (count > max) {
    op_ret.entries.pop_back();
    count--;
  }

  CLS_LOG(20, "%s: returning %lu entries, is_truncated=%d",
	  __func__, op_ret.entries.size(), op_ret.is_truncated);
  encode(op_ret, *out);

  return 0;
} // rgw_bi_list_op

static int rgw_bucket_salad_outbox_list(cls_method_context_t hctx,
                                        bufferlist *in,
                                        bufferlist *out)
{
  rgw_cls_salad_outbox_range_op op;
  auto input = in->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (0 == op.maximum ||
      rgw_cls_salad_outbox_entry::maximum_page_records < op.maximum ||
      rgw_cls_salad_outbox_entry::maximum_cursor_bytes < op.marker.size()) {
    return -EINVAL;
  }

  std::map<std::string, bufferlist> values;
  bool more = false;
  const auto result = cls_cxx_map_get_vals(
    hctx, SALAD_OUTBOX_EVENT_PREFIX + op.marker,
    SALAD_OUTBOX_EVENT_PREFIX, 1 + op.maximum, &values, &more);
  if (result < 0) {
    return result;
  }

  rgw_cls_salad_outbox_list_ret response;
  response.records.reserve(std::min<std::size_t>(op.maximum, values.size()));
  auto response_bytes = std::size_t {0};
  for (const auto& [storage_key, value] : values) {
    if (!storage_key.starts_with(SALAD_OUTBOX_EVENT_PREFIX)) {
      more = false;
      break;
    }

    if (op.maximum == response.records.size()) {
      response.truncated = true;
      break;
    }

    if (!response.records.empty() &&
        (rgw_cls_salad_outbox_entry::maximum_page_bytes < response_bytes ||
         rgw_cls_salad_outbox_entry::maximum_page_bytes - response_bytes <
           value.length())) {
      response.truncated = true;
      break;
    }

    rgw_cls_salad_outbox_entry event;
    auto encoded = value.cbegin();
    try {
      decode(event, encoded);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }

    if (validate_salad_outbox_entry(
          event, salad_outbox_form::event) < 0) {
      return -EIO;
    }

    response_bytes += value.length();
    response.records.push_back({
      .marker = storage_key.substr(SALAD_OUTBOX_EVENT_PREFIX.size()),
      .event = std::move(event)
    });
  }

  response.truncated = response.truncated ||
                       (more && op.maximum == response.records.size());
  encode(response, *out);

  return 0;
}

static bool valid_salad_outbox_ack(
  const rgw_cls_salad_outbox_range_op& op)
{
  return !op.marker.empty() &&
         op.marker.size() <=
           rgw_cls_salad_outbox_entry::maximum_cursor_bytes &&
         0 != op.maximum &&
         op.maximum <= rgw_cls_salad_outbox_entry::maximum_page_records;
}

static int salad_outbox_eligible_marker(
  cls_method_context_t hctx,
  const std::string& requested_marker,
  std::string& eligible_marker)
{
  rgw_cls_salad_source_partition partition;
  auto result = read_salad_source_partition(hctx, partition);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_retention> first_retention;
  result = read_oldest_salad_active_retention(
    hctx, partition.event_high_water, first_retention);
  if (result < 0) {
    return result;
  }

  eligible_marker = requested_marker;
  if (first_retention) {
    eligible_marker = std::min(
      eligible_marker,
      salad_outbox_marker(first_retention->event_lower));
  }

  return 0;
}

static int rgw_bucket_salad_outbox_ack(cls_method_context_t hctx,
                                       bufferlist *in,
                                       bufferlist *out)
{
  rgw_cls_salad_outbox_range_op op;
  auto input = in->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (!valid_salad_outbox_ack(op)) {
    return -EINVAL;
  }

  std::string eligible_marker;
  auto result = salad_outbox_eligible_marker(
    hctx, op.marker, eligible_marker);
  if (result < 0) {
    return result;
  }

  std::set<std::string> keys;
  bool more;
  result = cls_cxx_map_get_keys(
    hctx, SALAD_OUTBOX_EVENT_PREFIX, 1 + op.maximum, &keys, &more);
  if (result < 0) {
    return result;
  }

  auto removal_end = std::cbegin(keys);
  auto removed = std::size_t {0};
  bool boundary_known = false;
  bool eligible_remain = false;

  for (; removal_end != std::cend(keys); ++removal_end) {
    const auto& storage_key = *removal_end;
    if (!storage_key.starts_with(SALAD_OUTBOX_EVENT_PREFIX)) {
      boundary_known = true;

      break;
    }

    const auto marker = std::string_view { storage_key }.substr(
      std::size(SALAD_OUTBOX_EVENT_PREFIX));
    if (eligible_marker < marker) {
      boundary_known = true;

      break;
    }

    if (op.maximum == removed) {
      boundary_known = true;
      eligible_remain = true;

      break;
    }

    ++removed;
  }

  // OMAP may stop at its byte limit before returning the lookahead record
  // Probe beyond the last sampled key before staging any removals in that case:
  if (!boundary_known && more) {
    const auto& start_after = std::empty(keys)
      ? SALAD_OUTBOX_EVENT_PREFIX
      : *std::crbegin(keys);
    std::set<std::string> next;
    result = cls_cxx_map_get_keys(hctx, start_after, 1, &next, &more);
    if (result < 0) {
      return result;
    }

    // An empty capped probe cannot establish whether eligible keys remain:
    if (std::empty(next) && more) {
      return -EAGAIN;
    }

    eligible_remain = !std::empty(next) &&
      std::cbegin(next)->starts_with(SALAD_OUTBOX_EVENT_PREFIX) &&
      std::string_view { *std::cbegin(next) }.substr(
        std::size(SALAD_OUTBOX_EVENT_PREFIX)) <= eligible_marker;
  }

  for (auto key = std::cbegin(keys); key != removal_end; ++key) {
    result = cls_cxx_map_remove_key(hctx, *key);
    if (result < 0) {
      return result;
    }
  }

  encode(rgw_cls_salad_outbox_ack_ret {
    .truncated = eligible_remain
  }, *out);

  return 0;
}

static int decode_salad_retention_op(
  bufferlist *encoded,
  rgw_cls_salad_retention_op& op)
{
  auto input = encoded->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  return valid_salad_retention_capture(op.capture)
    ? 0
    : -EINVAL;
}

static int rgw_bucket_salad_retention_pin(cls_method_context_t hctx,
                                          bufferlist *in,
                                          bufferlist *out)
{
  rgw_cls_salad_retention_op op;
  auto result = decode_salad_retention_op(in, op);
  if (result < 0) {
    return result;
  }

  result = require_salad_bucket_index(hctx);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_retention> stored;
  result = read_salad_retention(hctx, op.capture, stored);
  if (result < 0) {
    return result;
  }

  if (stored) {
    if (rgw_cls_salad_retention_state::active == stored->state) {
      result = read_salad_active_retention(hctx, *stored);
      if (result < 0) {
        return result;
      }
    }

    encode_salad_retention_update(*stored, *out);

    return 0;
  }

  rgw_cls_salad_source_partition partition;
  result = read_salad_source_partition(hctx, partition);
  if (result < 0) {
    return result;
  }

  rgw_cls_salad_retention retention {
    .capture = std::move(op.capture),
    .event_lower = partition.event_high_water
  };
  result = write_salad_retention(hctx, retention);
  if (result < 0) {
    return result;
  }

  result = write_salad_active_retention(hctx, retention);
  if (result < 0) {
    return result;
  }

  encode_salad_retention_update(retention, *out);

  return 0;
}

static int rgw_bucket_salad_retention_release(cls_method_context_t hctx,
                                              bufferlist *in,
                                              bufferlist *)
{
  rgw_cls_salad_retention_op op;
  auto result = decode_salad_retention_op(in, op);
  if (result < 0) {
    return result;
  }

  result = require_salad_bucket_index(hctx);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_retention> stored;
  result = read_salad_retention(hctx, op.capture, stored);
  if (result < 0) {
    return result;
  }

  if (stored &&
      rgw_cls_salad_retention_state::released == stored->state) {
    return 0;
  }

  rgw_cls_salad_retention retention {
    .capture = std::move(op.capture),
    .state = rgw_cls_salad_retention_state::released
  };
  if (stored) {
    retention = std::move(*stored);
    result = read_salad_active_retention(hctx, retention);
    if (result < 0) {
      return result;
    }

    result = cls_cxx_map_remove_key(
      hctx, salad_retention_active_key(retention));
    if (result < 0) {
      return result;
    }

    retention.state = rgw_cls_salad_retention_state::released;
  }

  result = write_salad_retention(hctx, retention);
  if (result < 0) {
    return result;
  }

  return 0;
}

static int rgw_bucket_salad_retention_advance(cls_method_context_t hctx,
                                              bufferlist *in,
                                              bufferlist *out)
{
  rgw_cls_salad_retention_advance_op op;
  auto input = in->cbegin();

  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (rgw_cls_salad_retention_advance_op::schema != op.schema_version ||
      !valid_salad_retention_capture(op.capture)) {
    return -EINVAL;
  }

  auto result = require_salad_bucket_index(hctx);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_retention> retention;
  result = read_salad_retention(hctx, op.capture, retention);
  if (result < 0 || !retention) {
    return result < 0 ? result : -ENOENT;
  }

  if (rgw_cls_salad_retention_state::active != retention->state) {
    return -ENOENT;
  }

  result = read_salad_active_retention(hctx, *retention);
  if (result < 0) {
    return result;
  }

  rgw_cls_salad_source_partition partition;
  result = read_salad_source_partition(hctx, partition);
  if (result < 0) {
    return result;
  }

  if (!std::empty(partition.invalidation_reason)) {
    return -ESTALE;
  }

  if (partition.event_high_water < op.event_lower) {
    return -ERANGE;
  }

  if (op.event_lower <= retention->event_lower) {
    encode_salad_retention_update(*retention, *out);

    return 0;
  }

  result = cls_cxx_map_remove_key(
    hctx, salad_retention_active_key(*retention));
  if (result < 0) {
    return result;
  }

  retention->event_lower = op.event_lower;
  result = write_salad_retention(hctx, *retention);
  if (result < 0) {
    return result;
  }

  result = write_salad_active_retention(hctx, *retention);
  if (result < 0) {
    return result;
  }

  encode_salad_retention_update(*retention, *out);

  return 0;
}

static int rgw_bucket_salad_retention_get(cls_method_context_t hctx,
                                          bufferlist *in,
                                          bufferlist *out)
{
  rgw_cls_salad_retention_op op;
  auto result = decode_salad_retention_op(in, op);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_retention> retention;
  result = read_salad_retention(hctx, op.capture, retention);
  if (result < 0 || !retention) {
    return result < 0 ? result : -ENOENT;
  }

  if (rgw_cls_salad_retention_state::active == retention->state) {
    result = read_salad_active_retention(hctx, *retention);
    if (result < 0) {
      return result;
    }
  }

  encode(*retention, *out);

  return 0;
}

static int rgw_bucket_salad_source_get(cls_method_context_t hctx,
                                       bufferlist *in,
                                       bufferlist *out)
{
  if (0 != in->length()) {
    return -EINVAL;
  }

  auto result = require_salad_bucket_index(hctx);

  if (result < 0) {
    return result;
  }

  rgw_cls_salad_source_partition partition;
  result = read_salad_source_partition(hctx, partition);

  if (result < 0) {
    return result;
  }

  encode(partition, *out);

  return 0;
}

static int rgw_bucket_salad_source_retire(cls_method_context_t hctx,
                                          bufferlist *in,
                                          bufferlist *)
{
  if (0 != in->length()) {
    return -EINVAL;
  }

  auto result = require_salad_bucket_index(hctx);
  if (result < 0) {
    return result;
  }

  bool metadata_pending;
  result = salad_metadata_pending(hctx, metadata_pending);
  if (result < 0) {
    return result;
  }

  if (metadata_pending) {
    return -EBUSY;
  }

  rgw_cls_salad_source_partition partition;
  result = read_salad_source_partition(hctx, partition);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_retention> first_retention;
  result = read_oldest_salad_active_retention(
    hctx, partition.event_high_water, first_retention);
  if (result < 0) {
    return result;
  }

  if (first_retention) {
    return -EBUSY;
  }

  return cls_cxx_remove(hctx);
}

static int rgw_bucket_salad_source_work_list(cls_method_context_t hctx,
                                             bufferlist *in,
                                             bufferlist *out)
{
  rgw_cls_salad_source_work_range_op op;
  auto input = in->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (0 == op.maximum ||
      rgw_cls_salad_source_work::maximum_page_records < op.maximum) {
    return -EINVAL;
  }

  rgw_cls_salad_source_work_list_ret response;
  int result = read_salad_source_partition(hctx, response.partition);
  if (result < 0) {
    return result;
  }

  const auto marker = 0 == op.after
    ? SALAD_SOURCE_OPEN_PREFIX
    : salad_source_open_key(op.after);
  std::map<std::string, bufferlist> values;
  bool more = false;
  result = cls_cxx_map_get_vals(
    hctx, marker, SALAD_SOURCE_OPEN_PREFIX, 1 + op.maximum, &values, &more);
  if (result < 0) {
    return result;
  }

  response.work.reserve(std::min<std::size_t>(op.maximum, values.size()));
  auto response_bytes = std::size_t {0};
  for (const auto& [storage_key, value] : values) {
    if (!storage_key.starts_with(SALAD_SOURCE_OPEN_PREFIX)) {
      more = false;
      break;
    }

    if (op.maximum == response.work.size()) {
      response.truncated = true;
      break;
    }

    std::string token;
    auto encoded_token = value.cbegin();
    try {
      decode(token, encoded_token);
    } catch (const ceph::buffer::error&) {
      return -EIO;
    }

    std::optional<rgw_cls_salad_source_work> work;
    result = read_salad_source_work(hctx, token, work);
    if (result < 0 || !work || salad_source_work_terminal(*work) ||
        salad_source_open_key(work->position) != storage_key) {
      return result < 0 ? result : -EIO;
    }

    bufferlist encoded_work;
    encode(*work, encoded_work);
    if (!response.work.empty() &&
        (rgw_cls_salad_source_work::maximum_page_bytes < response_bytes ||
         rgw_cls_salad_source_work::maximum_page_bytes - response_bytes <
           encoded_work.length())) {
      response.truncated = true;
      break;
    }

    response_bytes += encoded_work.length();
    response.work.push_back(std::move(*work));
  }
  response.truncated = response.truncated ||
                       (more && op.maximum == response.work.size());
  encode(response, *out);

  return 0;
}

static int rgw_bucket_salad_source_work_get(cls_method_context_t hctx,
                                            bufferlist *in,
                                            bufferlist *out)
{
  rgw_cls_salad_source_work_get_op op;
  auto input = in->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (!valid_salad_source_text(
        op.token, rgw_cls_salad_source_identity::maximum_token_bytes,
        false)) {
    return -EINVAL;
  }

  rgw_cls_salad_source_work_get_ret response;
  int result = read_salad_source_partition(hctx, response.partition);
  if (result < 0) {
    return result;
  }

  result = read_salad_source_work(hctx, op.token, response.work);
  if (result < 0) {
    return result;
  }

  if (op.include_staged) {
    result = read_salad_source_stage(hctx, op.token, response.staged);
    if (result < 0) {
      return result;
    }

    const auto awaiting = response.work &&
      rgw_cls_salad_source_work_state::awaiting_join == response.work->state;
    if (awaiting != response.staged.has_value() ||
        (response.staged &&
         (response.staged->source != response.work->identity ||
          validate_salad_outbox_entry(
            *response.staged, salad_outbox_form::staged) < 0))) {
      return -EIO;
    }
  }

  const auto published = response.work &&
    rgw_cls_salad_source_work_state::published == response.work->state;

  if (op.include_event && published) {
    if (0 == response.work->event_position) {
      return -EIO;
    }

    result = read_salad_outbox_event(
      hctx, response.work->event_position, response.event);

    if (-ENOENT == result) {
      response.event.reset();
      result = 0;
    }

    // Deferred version work is published by its later link event:
    const auto joined = response.event &&
      rgw_cls_salad_source_work_kind::write == response.work->identity.kind &&
      rgw_cls_salad_source_work_kind::link == response.event->source.kind &&
      same_salad_source_object(
        response.work->identity, response.event->source);

    if (result < 0 ||
        (response.event &&
         response.event->source != response.work->identity && !joined)) {
      return result < 0 ? result : -EIO;
    }
  }

  encode(response, *out);

  return 0;
}

template <typename ValueT>
static bool same_salad_source_encoding(const ValueT& left,
                                       const ValueT& right)
{
  bufferlist encoded_left;
  bufferlist encoded_right;
  encode(left, encoded_left);
  encode(right, encoded_right);

  return encoded_left.contents_equal(encoded_right);
}

static std::string salad_source_storage_key(rgw_bucket_dir_entry entry)
{
  std::string key;

  if (entry.flags & rgw_bucket_dir_entry::FLAG_VER) {
    get_list_index_key(entry, &key);

    return key;
  }

  encode_obj_index_key(entry.key, &key);

  return key;
}

static int assert_salad_source_exact_changes(
  cls_method_context_t hctx,
  const rgw_cls_salad_outbox_entry& event)
{
  for (const auto& change : event.exact_changes) {
    const auto storage_key = salad_source_storage_key(
      salad_source_entry_for(change));

    rgw_bucket_dir_entry actual;
    const auto result = read_omap_entry(hctx, storage_key, &actual);
    if (rgw_cls_salad_source_exact_action::remove == change.action) {
      if (-ENOENT == result) {
        continue;
      }

      return result < 0 ? result : -ECANCELED;
    }

    if (result < 0) {
      return -ENOENT == result ? -ECANCELED : result;
    }

    const auto actual_change = cls::rgw::salad::exact_change_for(
      actual, rgw_cls_salad_source_exact_action::upsert);
    if (!same_salad_source_encoding(change, actual_change)) {
      return -ECANCELED;
    }
  }

  return 0;
}

static int validate_salad_source_resolution(
  const rgw_cls_salad_source_resolve_op& op)
{
  if (!valid_salad_source_text(
        op.token, rgw_cls_salad_source_identity::maximum_token_bytes,
        false) ||
      rgw_cls_salad_source_work::maximum_repair_attempts <
        op.expected_attempts) {
    return -EINVAL;
  }

  switch (op.resolution) {
  default:
    return -EINVAL;
  case rgw_cls_salad_source_resolution::publish:
    return 0 == op.retry_after && op.invalidation_reason.empty() &&
           op.event && op.assertion
      ? 0
      : -EINVAL;
  case rgw_cls_salad_source_resolution::defer:
    return 0 != op.retry_after && op.invalidation_reason.empty() &&
           !op.event && !op.assertion
      ? 0
      : -EINVAL;
  case rgw_cls_salad_source_resolution::invalidate:
    return 0 == op.retry_after && !op.invalidation_reason.empty() &&
           !op.event && !op.assertion
      ? 0
      : -EINVAL;
  }
}

static int assert_salad_source_event(
  cls_method_context_t hctx,
  const rgw_cls_salad_source_work& work,
  const rgw_cls_salad_outbox_entry& staged,
  const rgw_cls_salad_outbox_entry& event,
  const rgw_cls_salad_source_assertion& assertion)
{
  if (staged.defer_until_link || event.defer_until_link ||
      event.resolve_exact_epoch ||
      staged.source != work.identity || event.source != work.identity ||
      staged.current_action != event.current_action ||
      staged.current_instance != event.current_instance ||
      staged.current_delete_marker != event.current_delete_marker ||
      staged.current_epoch != event.current_epoch ||
      !event.apply_mutations ||
      validate_salad_outbox_entry(
        event, salad_outbox_form::event) < 0) {
    return -EINVAL;
  }

  const auto exact_result = assert_salad_source_exact_changes(hctx, event);
  if (exact_result < 0) {
    return exact_result;
  }

  std::string selected_instance;
  switch (event.current_action) {
  default:
    return -EINVAL;
  case rgw_cls_salad_current_action::clear:
    return -EINVAL;
  case rgw_cls_salad_current_action::unchanged:
    selected_instance = work.identity.object_instance;
    break;
  case rgw_cls_salad_current_action::set:
    if (event.current_delete_marker) {
      return -EINVAL;
    }

    selected_instance = event.current_instance;
    break;
  }

  const rgw_obj_key selected {
    work.identity.object_name,
    selected_instance,
    work.identity.object_namespace
  };
  const cls_rgw_obj_key selected_index {
    selected.get_index_key_name(), selected_instance
  };
  if (assertion.entry.key != selected_index) {
    return -EINVAL;
  }

  BIVerObjEntry actual(hctx, selected_index);
  const auto result = actual.init(false);
  if (result < 0) {
    return result;
  }

  const auto& entry = actual.get_dir_entry();
  const auto expected_entry = cls::rgw::salad::exact_change_for(
    assertion.entry, rgw_cls_salad_source_exact_action::upsert);
  const auto actual_entry = cls::rgw::salad::exact_change_for(
    entry, rgw_cls_salad_source_exact_action::upsert);
  if (!entry.exists || !entry.is_valid() || entry.is_delete_marker() ||
      !same_salad_source_encoding(expected_entry, actual_entry)) {
    return -ECANCELED;
  }

  if (rgw_cls_salad_current_action::set == event.current_action) {
    return salad_source_entry_current(entry) &&
           event.current_epoch == entry.versioned_epoch
      ? 0
      : -ECANCELED;
  }

  return salad_source_entry_current(entry) ? -ECANCELED : 0;
}

static int rgw_bucket_salad_source_resolve(cls_method_context_t hctx,
                                           bufferlist *in,
                                           bufferlist *out)
{
  rgw_cls_salad_source_resolve_op op;
  auto input = in->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  int result = validate_salad_source_resolution(op);
  if (result < 0) {
    return result;
  }

  std::optional<rgw_cls_salad_source_partition> admitted_partition;
  if (op.catalog_reply) {
    if (rgw_cls_salad_source_resolution::publish != op.resolution) {
      return -EINVAL;
    }
    if (cls_get_config(hctx)->osd_max_write_op_reply_len <
        cls::rgw::salad::publication_reply_bytes) {
      return -EOPNOTSUPP;
    }
    admitted_partition.emplace();
    result = read_salad_source_partition(hctx, *admitted_partition);
    if (result < 0) {
      return result;
    }
    // An invalidated source cannot supply the healthy compact publication result:
    if (!admitted_partition->invalidation_reason.empty()) {
      return -ESTALE;
    }
  }

  std::optional<rgw_cls_salad_source_work> work;
  result = read_salad_source_work(hctx, op.token, work);
  if (result < 0 || !work) {
    return result < 0 ? result : -ENOENT;
  }
  std::optional<cls::rgw::salad::publication_reply> publication;
  if (admitted_partition) {
    publication.emplace(cls::rgw::salad::publication_reply {
      .work_high_water = admitted_partition->work_high_water,
      .event_high_water = admitted_partition->event_high_water,
      .invalidation_generation = admitted_partition->invalidation_generation,
      .work_position = work->position,
      .event_position = work->event_position,
      .attempts = work->attempts,
      .replayed = rgw_cls_salad_source_work_state::published == work->state
    });
  }
  const auto publication_output = publication ? std::optional {std::ref(*publication)} : std::nullopt;

  switch (op.resolution) {
  default:
    return -EINVAL;
  case rgw_cls_salad_source_resolution::defer:
    if (salad_source_work_terminal(*work)) {
      return -EINVAL;
    }

    if (1 + op.expected_attempts == work->attempts &&
        op.retry_after == work->retry_after) {
      break;
    }

    if (op.expected_attempts != work->attempts ||
        rgw_cls_salad_source_work::maximum_repair_attempts <=
          work->attempts) {
      return -ECANCELED;
    }

    ++work->attempts;
    work->retry_after = op.retry_after;
    result = write_salad_source_work(hctx, *work);
    if (result < 0) {
      return result;
    }
    break;
  case rgw_cls_salad_source_resolution::invalidate: {
    if (op.expected_attempts != work->attempts) {
      return -ECANCELED;
    }

    const auto staged =
      rgw_cls_salad_source_work_state::awaiting_join == work->state;
    rgw_cls_salad_source_partition partition;
    bool replayed;
    result = invalidate_salad_source_work(
      hctx, *work, op.invalidation_reason,
      partition, replayed);
    if (result < 0) {
      return result;
    }

    if (staged && !replayed) {
      result = cls_cxx_map_remove_key(
        hctx, salad_outbox_stage_key(op.token));
      if (result < 0) {
        return result;
      }
    }

    break;
  }
  case rgw_cls_salad_source_resolution::publish: {
    if (op.expected_attempts != work->attempts ||
        op.event->source != work->identity) {
      return -ECANCELED;
    }

    if (rgw_cls_salad_source_work_state::published == work->state) {
      break;
    }

    if (rgw_cls_salad_source_work_state::awaiting_join != work->state) {
      return -EINVAL;
    }

    std::optional<rgw_cls_salad_outbox_entry> staged;
    result = read_salad_source_stage(hctx, op.token, staged);
    if (result < 0 || !staged) {
      return result < 0 ? result : -EIO;
    }

    auto& event = op.event;
    auto expected_exact = std::move(event->exact_changes);
    event->exact_changes = staged->exact_changes;
    result = append_salad_source_exact_change(
      event, op.assertion->entry,
      rgw_cls_salad_source_exact_action::upsert);
    if (result < 0) {
      return result;
    }

    if (!same_salad_source_encoding(
          expected_exact, event->exact_changes)) {
      return -ECANCELED;
    }

    result = assert_salad_source_event(
      hctx, *work, *staged, *event, *op.assertion);
    if (result < 0) {
      return result;
    }

    std::optional<salad_source_assignment> assignment;
    if (admitted_partition) {
      assignment.emplace(salad_source_assignment {
        .work = std::move(*work),
        .updated_partition = std::move(admitted_partition)
      });
    }
    result = write_salad_outbox(
      hctx, event, std::move(assignment), op.token, nullptr, publication_output);
    if (result < 0) {
      return result;
    }

    break;
  }
  }

  if (publication) {
    encode(*publication, *out);
  }

  return 0;
}

static int rgw_bucket_salad_source_invalidate(cls_method_context_t hctx,
                                              bufferlist *in,
                                              bufferlist *)
{
  rgw_cls_salad_source_invalidate_op op;
  auto input = in->cbegin();
  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  rgw_cls_salad_source_partition partition;

  return invalidate_salad_source_partition(hctx, op.reason, partition);
}

static int rgw_bucket_salad_source_bind(cls_method_context_t hctx,
                                        bufferlist *in,
                                        bufferlist *)
{
  rgw_cls_salad_source_bind_op op;
  auto input = in->cbegin();

  try {
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (!valid_salad_source_text(
        op.source_epoch,
        rgw_cls_salad_source_partition::maximum_epoch_bytes,
        false) ||
      (!std::empty(op.previous_epoch) &&
       !valid_salad_source_text(
         op.previous_epoch,
         rgw_cls_salad_source_partition::maximum_epoch_bytes,
         false))) {
    return -EINVAL;
  }

  rgw_cls_salad_source_partition partition;
  auto result = read_salad_source_partition(hctx, partition);
  if (result < 0) {
    return result;
  }

  if (partition.source_epoch == op.source_epoch) {
    if (partition.source_invalidation_generation !=
          partition.invalidation_generation ||
        !std::empty(partition.invalidation_reason)) {
      return -ECANCELED;
    }

    return 0;
  }

  const auto unbound = std::empty(partition.source_epoch);
  const auto stable_migration =
    unbound && op.previous_epoch == op.source_epoch;

  // A new transition names the current binding. A stable version-1 migration
  // repeats its target as the previous epoch and may not erase invalidation:
  if ((!unbound && partition.source_epoch != op.previous_epoch) ||
      (stable_migration &&
       (0 != partition.invalidation_generation ||
        !std::empty(partition.invalidation_reason)))) {
    return -ECANCELED;
  }

  partition.schema_version = rgw_cls_salad_source_partition::schema;
  partition.source_epoch = std::move(op.source_epoch);
  partition.source_invalidation_generation =
    partition.invalidation_generation;
  partition.invalidation_reason.clear();

  result = write_salad_value(
    hctx, SALAD_SOURCE_STATE_KEY, partition);

  if (result < 0) {
    return result;
  }

  return 0;
}

static int rgw_bucket_salad_catalog_guard(cls_method_context_t hctx,
                                          bufferlist *in,
                                          bufferlist *)
{
  rgw_cls_salad_catalog_guard_op op;

  try {
    auto input = in->cbegin();
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  std::optional<uint64_t> active_generation;
  const auto result = read_salad_catalog_generation(
    hctx, active_generation);

  if (result < 0) {
    return result;
  }

  return active_generation == op.expected_generation ? 0 : -ESTALE;
}

static int rgw_bucket_salad_catalog_transition(
  cls_method_context_t hctx,
  bufferlist *in,
  bufferlist *)
{
  rgw_cls_salad_catalog_transition_op op;

  try {
    auto input = in->cbegin();
    decode(op, input);
  } catch (const ceph::buffer::error&) {
    return -EINVAL;
  }

  if (0 == op.execution_epoch) {
    return -EINVAL;
  }

  if (op.preparation &&
      !valid_salad_catalog_preparation(*op.preparation)) {
    return -EINVAL;
  }

  if (op.unconditional_disable &&
      (op.expected_generation || op.desired_generation || op.preparation)) {
    return -EINVAL;
  }

  const auto exists = cls_cxx_stat(hctx, nullptr, nullptr);

  if (exists < 0) {
    return exists;
  }

  const auto initialized = require_salad_bucket_index(hctx);

  if (initialized < 0) {
    return initialized;
  }

  std::optional<uint64_t> active_generation;
  const auto result = read_salad_catalog_generation(
    hctx, active_generation);

  if (result < 0) {
    return result;
  }

  uint64_t execution_epoch = 0;
  const auto execution_result = read_salad_catalog_execution(
    hctx, execution_epoch);

  if (execution_result < 0) {
    return execution_result;
  }

  if (op.execution_epoch < execution_epoch) {
    return -ESTALE;
  }

  std::optional<rgw_cls_salad_catalog_preparation> prepared;

  if (op.preparation) {
    const auto preparation_result = read_salad_catalog_preparation(
      hctx, prepared);

    if (preparation_result < 0) {
      return preparation_result;
    }
  }

  if (op.preparation && op.desired_generation &&
      active_generation != op.desired_generation &&
      (op.preparation->generation != *op.desired_generation ||
       prepared != op.preparation)) {
    return -ESTALE;
  }

  if (op.preparation && !op.desired_generation && prepared &&
      *prepared != *op.preparation &&
      (op.execution_epoch == execution_epoch ||
       op.preparation->transition <= prepared->transition)) {
    return -ESTALE;
  }

  if (!op.unconditional_disable &&
      active_generation != op.expected_generation &&
      active_generation != op.desired_generation) {
    return -ESTALE;
  }

  // The epoch update is also the takeover receipt when the generation already
  // has its desired value:
  if (!op.unconditional_disable &&
      op.execution_epoch == execution_epoch &&
      active_generation == op.desired_generation &&
      (!op.preparation || op.desired_generation ||
       prepared == op.preparation)) {
    return 0;
  }

  return write_salad_catalog_transition(
    hctx, op.desired_generation, op.execution_epoch,
    op.desired_generation ? std::nullopt : op.preparation);
}

int bi_log_record_decode(bufferlist& bl, rgw_bi_log_entry& e)
{
  auto iter = bl.cbegin();
  try {
    decode(e, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode rgw_bi_log_entry");
    return -EIO;
  }
  return 0;
}


static int bi_log_iterate_entries(cls_method_context_t hctx,
				  const string& marker,
				  const string& end_marker,
				  string& key_iter,
				  uint32_t max_entries,
				  bool *truncated,
				  int (*cb)(cls_method_context_t, const string&, rgw_bi_log_entry&, void *),
				  void *param)
{
  CLS_LOG(10, "bi_log_iterate_range");

  map<string, bufferlist> keys;
  string filter_prefix, end_key;
  uint32_t i = 0;
  string key;

  if (truncated)
    *truncated = false;

  string start_after_key;
  if (key_iter.empty()) {
    key = BI_PREFIX_CHAR;
    key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
    key.append(marker);

    start_after_key = key;
  } else {
    start_after_key = key_iter;
  }

  if (end_marker.empty()) {
    end_key = BI_PREFIX_CHAR;
    end_key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX + 1]);
  } else {
    end_key = BI_PREFIX_CHAR;
    end_key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
    end_key.append(end_marker);
  }

  CLS_LOG(10, "bi_log_iterate_entries start_after_key=%s end_key=%s",
	  start_after_key.c_str(), end_key.c_str());

  string filter;

  int ret = cls_cxx_map_get_vals(hctx, start_after_key, filter, max_entries,
				 &keys, truncated);
  if (ret < 0)
    return ret;

  auto iter = keys.begin();
  if (iter == keys.end())
    return 0;

  uint32_t num_keys = keys.size();

  for (; iter != keys.end(); ++iter,++i) {
    const string& key = iter->first;
    rgw_bi_log_entry e;

    CLS_LOG(10, "bi_log_iterate_entries key=%s bl.length=%d", key.c_str(), (int)iter->second.length());

    if (key.compare(end_key) > 0) {
      key_iter = key;
      if (truncated) {
        *truncated = false;
      }
      return 0;
    }

    ret = bi_log_record_decode(iter->second, e);
    if (ret < 0)
      return ret;

    ret = cb(hctx, key, e, param);
    if (ret < 0)
      return ret;

    if (i == num_keys - 1) {
      key_iter = key;
    }
  }

  return 0;
}

static int bi_log_list_cb(cls_method_context_t hctx, const string& key, rgw_bi_log_entry& info, void *param)
{
  list<rgw_bi_log_entry> *l = (list<rgw_bi_log_entry> *)param;
  l->push_back(std::move(info));
  return 0;
}

static int bi_log_list_entries(cls_method_context_t hctx, const string& marker,
			   uint32_t max, list<rgw_bi_log_entry>& entries, bool *truncated)
{
  string key_iter;
  string end_marker;
  int ret = bi_log_iterate_entries(hctx, marker, end_marker,
                              key_iter, max, truncated,
                              bi_log_list_cb, &entries);
  return ret;
}

static int rgw_bi_log_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_bi_log_list_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_bi_log_list(): failed to decode entry\n");
    return -EINVAL;
  }

  cls_rgw_bi_log_list_ret op_ret;
  int ret = bi_log_list_entries(hctx, op.marker, op.max, op_ret.entries, &op_ret.truncated);
  if (ret < 0)
    return ret;

  encode(op_ret, *out);

  return 0;
}

static int rgw_bi_log_trim(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_bi_log_trim_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_bi_log_list(): failed to decode entry\n");
    return -EINVAL;
  }

  string key_begin(1, BI_PREFIX_CHAR);
  key_begin.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
  key_begin.append(op.start_marker);

  string key_end;
  if (op.end_marker.empty()) {
    key_end = BI_PREFIX_CHAR;
    key_end.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX + 1]);
  } else {
    key_end = BI_PREFIX_CHAR;
    key_end.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
    key_end.append(op.end_marker);
    // cls_cxx_map_remove_range() expects one-past-end
    key_end.append(1, '\0');
  }

  // list a single key to detect whether the range is empty
  const size_t max_entries = 1;
  std::set<std::string> keys;
  bool more = false;

  int rc = cls_cxx_map_get_keys(hctx, key_begin, max_entries, &keys, &more);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_get_keys failed rc=%d", rc);
    return rc;
  }

  if (keys.empty()) {
    CLS_LOG(20, "range is empty key_begin=%s", key_begin.c_str());
    return -ENODATA;
  }

  const std::string& first_key = *keys.begin();
  if (key_end < first_key) {
    CLS_LOG(20, "listed key %s past key_end=%s", first_key.c_str(), key_end.c_str());
    return -ENODATA;
  }

  CLS_LOG(20, "listed key %s, removing through %s",
          first_key.c_str(), key_end.c_str());

  rc = cls_cxx_map_remove_range(hctx, first_key, key_end);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_remove_range failed rc=%d", rc);
    return rc;
  }
  return 0;
}

static int rgw_bi_log_resync(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_complete_op(): failed to read header\n");
    return rc;
  }

  bufferlist bl;

  rgw_bi_log_entry entry;

  entry.timestamp = real_clock::now();
  entry.op = RGWModifyOp::CLS_RGW_OP_RESYNC;
  entry.state = RGWPendingState::CLS_RGW_STATE_COMPLETE;

  string key;
  bi_log_index_key(hctx, key, entry.id, header.ver);

  encode(entry, bl);

  if (entry.id > header.max_marker)
    header.max_marker = entry.id;

  header.syncstopped = false;

  rc = cls_cxx_map_set_val(hctx, key, &bl);
  if (rc < 0)
    return rc;

  return write_bucket_header(hctx, &header);
}

static int rgw_bi_log_stop(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_complete_op(): failed to read header\n");
    return rc;
  }

  bufferlist bl;

  rgw_bi_log_entry entry;

  entry.timestamp = real_clock::now();
  entry.op = RGWModifyOp::CLS_RGW_OP_SYNCSTOP;
  entry.state = RGWPendingState::CLS_RGW_STATE_COMPLETE;

  string key;
  bi_log_index_key(hctx, key, entry.id, header.ver);

  encode(entry, bl);

  if (entry.id > header.max_marker)
    header.max_marker = entry.id;
  header.syncstopped = true;

  rc = cls_cxx_map_set_val(hctx, key, &bl);
  if (rc < 0)
    return rc;

  return write_bucket_header(hctx, &header);
}

static int rgw_reshard_log_trim_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  string key_begin(1, BI_PREFIX_CHAR);
  key_begin.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX]);

  string key_end;
  key_end = BI_PREFIX_CHAR;
  key_end.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX + 1]);

  // list a single key to detect whether the range is empty
  const size_t max_entries = 1;
  std::set<std::string> keys;
  bool more = false;

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(0, "ERROR: rgw_reshard_log_trim_op(): failed to read header\n");
    return rc;
  }

  rc = cls_cxx_map_get_keys(hctx, key_begin, max_entries, &keys, &more);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_get_keys failed rc=%d", rc);
    return rc;
  }

  if (keys.empty()) {
    CLS_LOG(20, "range is empty key_begin=%s", key_begin.c_str());
    return -ENODATA;
  }

  const std::string& first_key = *keys.begin();
  if (key_end < first_key) {
    CLS_LOG(20, "listed key %s past key_end=%s", first_key.c_str(), key_end.c_str());
    return -ENODATA;
  }

  CLS_LOG(20, "listed key %s, removing through %s",
          first_key.c_str(), key_end.c_str());

  rc = cls_cxx_map_remove_range(hctx, first_key, key_end);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_remove_range failed rc=%d", rc);
    return rc;
  }

  header.reshardlog_entries = 0;
  rc = write_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(0, "ERROR: rgw_reshard_log_trim_op(): failed to write header\n");
    return rc;
  }
  return 0;
}

static void usage_record_prefix_by_time(uint64_t epoch, string& key)
{
  char buf[32];
  snprintf(buf, sizeof(buf), "%011llu", (long long unsigned)epoch);
  key = buf;
}

static void usage_record_prefix_by_user_old(const string& user, uint64_t epoch, string& key)
{
  key = fmt::format("{}_{:011}_", user, epoch);
}

static void usage_record_prefix_by_user(const string& user, uint64_t epoch, string& key)
{
  usage_record_prefix_by_user_old(user, epoch, key);
  if (user.starts_with('0')) {
    // Use ~ prefix for name_by_user records that have keys that could potentially
    // put them among name_by_time records.
    key.insert(0, 1, '~');
  }
}

static void usage_record_name_by_time(uint64_t epoch, const string& user, const string& bucket, string& key)
{
  key = fmt::format("{:011}_{}_{}", epoch, user, bucket);
}

static void usage_record_name_by_user_old(const string& user, uint64_t epoch, const string& bucket, string& key)
{
  key = fmt::format("{}_{:011}_{}", user, epoch, bucket);
}

static void usage_record_name_by_user(const string& user, uint64_t epoch, const string& bucket, string& key)
{
  usage_record_name_by_user_old(user, epoch, bucket, key);
  if (user.starts_with('0')) {
    // Use ~ prefix for name_by_user records that have keys that could potentially
    // put them among name_by_time records.
    key.insert(0, 1, '~');
  }
}

static int usage_record_decode(bufferlist& record_bl, rgw_usage_log_entry& e)
{
  auto kiter = record_bl.cbegin();
  try {
    decode(e, kiter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: usage_record_decode(): failed to decode record_bl\n");
    return -EINVAL;
  }

  return 0;
}

static int rgw_user_usage_log_add(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  auto in_iter = in->cbegin();
  rgw_cls_usage_log_add_op op;

  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_user_usage_log_add(): failed to decode request\n");
    return -EINVAL;
  }

  const ConfigProxy& conf = cls_get_config(hctx);
  const bool key_transition = conf->rgw_usage_log_key_transition;

  rgw_usage_log_info& info = op.info;

  for (auto iter = info.entries.begin(); iter != info.entries.end(); ++iter) {
    rgw_usage_log_entry& entry = *iter;
    string key_by_time;

    rgw_user *puser = (entry.payer.empty() ? &entry.owner : &entry.payer);

    usage_record_name_by_time(entry.epoch, puser->to_str(), entry.bucket, key_by_time);

    CLS_LOG(10, "rgw_user_usage_log_add user=%s bucket=%s", puser->to_str().c_str(), entry.bucket.c_str());

    bufferlist record_bl;
    int ret = cls_cxx_map_get_val(hctx, key_by_time, &record_bl);
    if (ret < 0 && ret != -ENOENT) {
      CLS_LOG(1, "ERROR: rgw_user_usage_log_add(): cls_cxx_map_read_key returned %d", ret);
      return -EINVAL;
    }
    if (ret >= 0) {
      rgw_usage_log_entry e;
      ret = usage_record_decode(record_bl, e);
      if (ret < 0)
        return ret;
      CLS_LOG(10, "rgw_user_usage_log_add aggregating existing bucket\n");
      entry.aggregate(e);
    }

    bufferlist new_record_bl;
    encode(entry, new_record_bl);
    ret = cls_cxx_map_set_val(hctx, key_by_time, &new_record_bl);
    if (ret < 0)
      return ret;

    string key_by_user;
    usage_record_name_by_user(puser->to_str(), entry.epoch, entry.bucket, key_by_user);
    ret = cls_cxx_map_set_val(hctx, key_by_user, &new_record_bl);
    if (ret < 0)
      return ret;

    if (key_transition && puser->to_str().starts_with('0')) {
      string key_by_user_old;
      usage_record_name_by_user_old(puser->to_str(), entry.epoch, entry.bucket, key_by_user_old);
      (void)cls_cxx_map_remove_key(hctx, key_by_user_old);
    }
  }

  return 0;
}

static int usage_handle_range(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch,
                              const string& start_key, const string& end_key, const string& user_key,
                              const string& bucket, string& key_iter, uint32_t max_entries, bool& truncated,
                              int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                              void *param)
{
  string filter_prefix;
  bool truncated_status = false;
  map<string, bufferlist> usage_logs;
  bool by_user = !user_key.empty();
  int cnt = 0;

  CLS_LOG(20, "usage_handle_range start_key=%s", start_key.c_str());
  int ret = cls_cxx_map_get_vals(hctx, start_key, filter_prefix, max_entries, &usage_logs, &truncated_status);
  if (ret < 0)
    return ret;

  truncated = truncated_status;

  for (auto log : usage_logs) {
    const string& key = log.first;
    rgw_usage_log_entry e;

    key_iter = key;
    if (!by_user && key.compare(end_key) >= 0) {
      CLS_LOG(20, "usage_handle_range reached key=%s, done", key.c_str());
      truncated = false;
      break;
    }

    if (by_user && key.compare(0, user_key.size(), user_key) != 0) {
      CLS_LOG(20, "usage_handle_range reached key=%s, done", key.c_str());
      truncated = false;
      break;
    }

    ret = usage_record_decode(log.second, e);
    if (ret < 0)
      return ret;

    if (!bucket.empty() && bucket.compare(e.bucket))
      continue;

    if (e.epoch < start_epoch)
      continue;

    /* keys are sorted by epoch, so once we're past end we're done */
    if (e.epoch >= end_epoch) {
      truncated = false;
      break;
    }

    ret = cb(hctx, key, e, param);
    if (ret < 0)
      return ret;

    ++cnt;
  }

  return cnt;
}

static int usage_iterate_range_by_user(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch,
                            const string& user, const string& bucket, string& key_iter, uint32_t max_entries,
                            bool& truncated, int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                            void *param)
{
  ceph_assert(!user.empty());

  const ConfigProxy& conf = cls_get_config(hctx);
  const bool key_transition = conf->rgw_usage_log_key_transition;

  if (key_transition &&
      user.starts_with('0') &&
      (key_iter.empty() || key_iter.starts_with('0'))) {
    // During key transition for records that could have keys that fall within name_by_time records,
    // we need to go 2 passes to cover both the old keys and the new keys.
    // Remove this block when key_transition is deprecated.
    string user_key = user + "_";
    string start_key;
    string old_key_iter = key_iter;
    if (key_iter.empty()) {
      usage_record_prefix_by_user_old(user, start_epoch, start_key);
    } else {
      start_key = key_iter;
    }
    int ret = usage_handle_range(hctx, start_epoch, end_epoch, start_key, "", user_key,
                                 bucket, old_key_iter, max_entries, truncated, cb, param);
    if (ret < 0) {
      return ret;
    }

    if (truncated) {
      key_iter = old_key_iter;
      return 0;
    } else {
      // All old keys have been handled, start fresh on the new keys
      key_iter.clear();
    }
    max_entries -= ret;
  }

  if (max_entries > 0) {
    string start_key;
    string user_key = user.starts_with('0') ? (std::string("~") + user + "_") : (user + "_");
    // Handle new keys
    if (key_iter.empty()) {
      usage_record_prefix_by_user(user, start_epoch, start_key);
    } else {
      start_key = key_iter;
    }

    return usage_handle_range(hctx, start_epoch, end_epoch, start_key, "", user_key,
                              bucket, key_iter, max_entries, truncated, cb, param);
  }

  return 0;
}

static int usage_iterate_range_by_time(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch,
                            const string& bucket, string& key_iter, uint32_t max_entries, bool& truncated,
                            int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                            void *param)
{
  CLS_LOG(10, "entered %s", __func__);

  string start_key, end_key;

  usage_record_prefix_by_time(end_epoch, end_key);

  if (key_iter.empty()) {
    usage_record_prefix_by_time(start_epoch, start_key);
  } else {
    start_key = key_iter;
  }

  return usage_handle_range(hctx, start_epoch, end_epoch, start_key, end_key, "",
                            bucket, key_iter, max_entries, truncated, cb, param);
}

static int usage_iterate_range(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch, const string& user,
                            const string& bucket, string& key_iter, uint32_t max_entries, bool& truncated,
                            int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                            void *param)
{
  CLS_LOG(10, "entered %s", __func__);

  if (user.empty()) {
    return usage_iterate_range_by_time(hctx, start_epoch, end_epoch, bucket, key_iter, max_entries, truncated, cb, param);
  } else {
    return usage_iterate_range_by_user(hctx, start_epoch, end_epoch, user, bucket, key_iter, max_entries, truncated, cb, param);
  }
}

static int usage_log_read_cb(cls_method_context_t hctx, const string& key, rgw_usage_log_entry& entry, void *param)
{
  map<rgw_user_bucket, rgw_usage_log_entry> *usage = (map<rgw_user_bucket, rgw_usage_log_entry> *)param;
  rgw_user *puser;
  if (!entry.payer.empty()) {
    puser = &entry.payer;
  } else {
    puser = &entry.owner;
  }
  rgw_user_bucket ub(puser->to_str(), entry.bucket);
  rgw_usage_log_entry& le = (*usage)[ub];
  le.aggregate(entry);

  return 0;
}

int rgw_user_usage_log_read(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  auto in_iter = in->cbegin();
  rgw_cls_usage_log_read_op op;

  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_user_usage_log_read(): failed to decode request\n");
    return -EINVAL;
  }

  rgw_cls_usage_log_read_ret ret_info;
  map<rgw_user_bucket, rgw_usage_log_entry> *usage = &ret_info.usage;
  string iter = op.iter;
#define MAX_ENTRIES 1000
  uint32_t max_entries = (op.max_entries ? op.max_entries : MAX_ENTRIES);

  int ret = usage_iterate_range(hctx, op.start_epoch, op.end_epoch, op.owner, op.bucket, iter, max_entries, ret_info.truncated, usage_log_read_cb, (void *)usage);
  if (ret < 0)
    return ret;

  if (ret_info.truncated)
    ret_info.next_iter = iter;

  encode(ret_info, *out);
  return 0;
}

struct usage_trim_param
{
  bool found = false;
  const bool key_transition = false;
};

static int usage_log_trim_cb(cls_method_context_t hctx, const string& key, rgw_usage_log_entry& entry, void *param)
{
  usage_trim_param *trim_param = (usage_trim_param *)param;

  ceph_assert(trim_param != nullptr);

  trim_param->found = true;

  string key_by_time;
  string key_by_user;

  string o = entry.payer.empty() ? entry.owner.to_str() : entry.payer.to_str();
  usage_record_name_by_time(entry.epoch, o, entry.bucket, key_by_time);
  usage_record_name_by_user(o, entry.epoch, entry.bucket, key_by_user);

  int ret = cls_cxx_map_remove_key(hctx, key_by_time);
  if (ret < 0)
    return ret;

  if (trim_param->key_transition && o.starts_with('0')) {
    string key_by_user_old;
    usage_record_name_by_user_old(o, entry.epoch, entry.bucket, key_by_user_old);
    (void)cls_cxx_map_remove_key(hctx, key_by_user_old);
  }

  return cls_cxx_map_remove_key(hctx, key_by_user);
}

int rgw_user_usage_log_trim(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  /* only continue if object exists! */
  int ret = cls_cxx_stat(hctx, NULL, NULL);
  if (ret < 0)
    return ret;

  auto in_iter = in->cbegin();
  rgw_cls_usage_log_trim_op op;

  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_user_log_usage_log_trim(): failed to decode request\n");
    return -EINVAL;
  }

  string iter;
  bool more;
  const ConfigProxy& conf = cls_get_config(hctx);
  usage_trim_param trim_param{false, conf->rgw_usage_log_key_transition};

#define MAX_USAGE_TRIM_ENTRIES 1000
  ret = usage_iterate_range(hctx, op.start_epoch, op.end_epoch, op.user, op.bucket, iter, MAX_USAGE_TRIM_ENTRIES, more, usage_log_trim_cb, (void *)&trim_param);

  if (ret < 0)
    return ret;

  if (!more && !trim_param.found)
    return -ENODATA;

  return 0;
}

int rgw_usage_log_clear(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  int ret = cls_cxx_map_clear(hctx);
  /* if object doesn't exist all the logs are cleared anyway */
  if (ret == -ENOENT)
    ret = 0;

  return ret;
}

/*
 * We hold the garbage collection chain data under two different
 * indexes: the first 'name' index keeps them under a unique tag that
 * represents the chains, and a second 'time' index keeps them by
 * their expiration timestamp. Each is prefixed differently (see
 * gc_index_prefixes below).
 *
 * Since key-value data is listed in lexical order by keys, generally
 * the name entries are retrieved first and then the time entries.
 * When listing the entries via `gc_iterate_entries` one parameter is
 * a marker, and if we were to pass "1_" (i.e.,
 * gc_index_prefixes[GC_OBJ_TIME_INDEX]), the listing would skip over
 * the 'name' entries and begin with the 'time' entries.
 *
 * Furthermore, the times are converted to strings such that lexical
 * order correlates with chronological order, so the entries are
 * returned chronologically from the earliest expiring to the latest
 * expiring. This allows for starting at "1_" and to keep retrieving
 * chunks of entries, and as long as they are prior to the current
 * time, they're expired and processing can continue.
 */
#define GC_OBJ_NAME_INDEX 0
#define GC_OBJ_TIME_INDEX 1

static string gc_index_prefixes[] = { "0_",
                                      "1_" };

static void prepend_index_prefix(const string& src, int index, string *dest)
{
  *dest = gc_index_prefixes[index];
  dest->append(src);
}

static int gc_omap_get(cls_method_context_t hctx, int type, const string& key, cls_rgw_gc_obj_info *info)
{
  string index;
  prepend_index_prefix(key, type, &index);

  int ret = read_omap_entry(hctx, index, info);
  if (ret < 0)
    return ret;

  return 0;
}

static int gc_omap_set(cls_method_context_t hctx, int type, const string& key, const cls_rgw_gc_obj_info *info)
{
  bufferlist bl;
  encode(*info, bl);

  string index = gc_index_prefixes[type];
  index.append(key);

  int ret = cls_cxx_map_set_val(hctx, index, &bl);
  if (ret < 0)
    return ret;

  return 0;
}

static int gc_omap_remove(cls_method_context_t hctx, int type, const string& key)
{
  string index = gc_index_prefixes[type];
  index.append(key);

  int ret = cls_cxx_map_remove_key(hctx, index);
  if (ret < 0)
    return ret;

  return 0;
}

static bool key_in_index(const string& key, int index_type)
{
  const string& prefix = gc_index_prefixes[index_type];
  return (key.compare(0, prefix.size(), prefix) == 0);
}


static int gc_update_entry(cls_method_context_t hctx, uint32_t expiration_secs,
                           cls_rgw_gc_obj_info& info)
{
  cls_rgw_gc_obj_info old_info;
  int ret = gc_omap_get(hctx, GC_OBJ_NAME_INDEX, info.tag, &old_info);
  if (ret == 0) {
    string key;
    get_time_key(old_info.time, &key);
    ret = gc_omap_remove(hctx, GC_OBJ_TIME_INDEX, key);
    if (ret < 0 && ret != -ENOENT) {
      CLS_LOG(0, "ERROR: failed to remove key=%s", key.c_str());
      return ret;
    }
  }

  // calculate time and time key
  info.time = ceph::real_clock::now();
  info.time += make_timespan(expiration_secs);
  string time_key;
  get_time_key(info.time, &time_key);

  if (info.chain.objs.empty()) {
    CLS_LOG(0,
	    "WARNING: %s setting GC log entry with zero-length chain, "
	    "tag='%s', timekey='%s'",
	    __func__, info.tag.c_str(), time_key.c_str());
  }

  ret = gc_omap_set(hctx, GC_OBJ_NAME_INDEX, info.tag, &info);
  if (ret < 0)
    return ret;

  ret = gc_omap_set(hctx, GC_OBJ_TIME_INDEX, time_key, &info);
  if (ret < 0)
    goto done_err;

  return 0;

done_err:

  CLS_LOG(0, "ERROR: gc_set_entry error info.tag=%s, ret=%d",
	  info.tag.c_str(), ret);
  gc_omap_remove(hctx, GC_OBJ_NAME_INDEX, info.tag);

  return ret;
}

static int gc_defer_entry(cls_method_context_t hctx, const string& tag, uint32_t expiration_secs)
{
  cls_rgw_gc_obj_info info;
  int ret = gc_omap_get(hctx, GC_OBJ_NAME_INDEX, tag, &info);
  if (ret < 0)
    return ret;
  return gc_update_entry(hctx, expiration_secs, info);
}

int gc_record_decode(bufferlist& bl, cls_rgw_gc_obj_info& e)
{
  auto iter = bl.cbegin();
  try {
    decode(e, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode cls_rgw_gc_obj_info");
    return -EIO;
  }
  return 0;
}

static int rgw_cls_gc_set_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_set_entry_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_set_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  return gc_update_entry(hctx, op.expiration_secs, op.info);
}

static int rgw_cls_gc_defer_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_defer_entry_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_defer_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  return gc_defer_entry(hctx, op.tag, op.expiration_secs);
}

static int gc_iterate_entries(cls_method_context_t hctx,
			      const string& marker,
			      bool expired_only,
                              string& out_marker,
			      uint32_t max_entries,
			      bool *truncated,
                              int (*cb)(cls_method_context_t,
					const string&,
					cls_rgw_gc_obj_info&,
					void *),
                              void *param)
{
  CLS_LOG(10, "gc_iterate_entries");

  map<string, bufferlist> keys;
  string filter_prefix, end_key;
  string key;

  if (truncated)
    *truncated = false;

  string start_key;
  if (marker.empty()) {
    prepend_index_prefix(marker, GC_OBJ_TIME_INDEX, &start_key);
  } else {
    start_key = marker;
  }

  if (expired_only) {
    real_time now = ceph::real_clock::now();
    string now_str;
    get_time_key(now, &now_str);
    prepend_index_prefix(now_str, GC_OBJ_TIME_INDEX, &end_key);

    CLS_LOG(10, "gc_iterate_entries end_key=%s", end_key.c_str());
  }

  string filter;

  int ret = cls_cxx_map_get_vals(hctx, start_key, filter, max_entries,
				 &keys, truncated);
  if (ret < 0)
    return ret;

  auto iter = keys.begin();
  if (iter == keys.end()) {
    // if keys empty must not come back as truncated
    ceph_assert(!truncated || !(*truncated));
    return 0;
  }

  const string* last_key = nullptr; // last key processed, for end-marker
  for (; iter != keys.end(); ++iter) {
    const string& key = iter->first;
    cls_rgw_gc_obj_info e;

    CLS_LOG(10, "gc_iterate_entries key=%s", key.c_str());

    if (!end_key.empty() && key.compare(end_key) >= 0) {
      if (truncated)
        *truncated = false;
      return 0;
    }

    if (!key_in_index(key, GC_OBJ_TIME_INDEX)) {
      if (truncated)
	*truncated = false;
      return 0;
    }

    ret = gc_record_decode(iter->second, e);
    if (ret < 0)
      return ret;

    ret = cb(hctx, key, e, param);
    if (ret < 0)
      return ret;
    last_key = &(iter->first); // update when callback successful
  }

  // set the out marker if either caller does not capture truncated or
  // if they do capture and we are truncated
  if (!truncated || *truncated) {
    assert(last_key);
    out_marker = *last_key;
  }

  return 0;
}

static int gc_list_cb(cls_method_context_t hctx, const string& key, cls_rgw_gc_obj_info& info, void *param)
{
  list<cls_rgw_gc_obj_info> *l = (list<cls_rgw_gc_obj_info> *)param;
  l->push_back(std::move(info));
  return 0;
}

static int gc_list_entries(cls_method_context_t hctx, const string& marker,
			   uint32_t max, bool expired_only,
                           list<cls_rgw_gc_obj_info>& entries, bool *truncated, string& next_marker)
{
  int ret = gc_iterate_entries(hctx, marker, expired_only,
                              next_marker, max, truncated,
                              gc_list_cb, &entries);
  return ret;
}

static int rgw_cls_gc_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_list_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_list(): failed to decode entry\n");
    return -EINVAL;
  }

  cls_rgw_gc_list_ret op_ret;
#define GC_LIST_ENTRIES_DEFAULT 128
  int ret = gc_list_entries(hctx, op.marker, (op.max ? op.max : GC_LIST_ENTRIES_DEFAULT), op.expired_only,
   op_ret.entries, &op_ret.truncated, op_ret.next_marker);
  if (ret < 0)
    return ret;

  encode(op_ret, *out);

  return 0;
}

static int gc_remove(cls_method_context_t hctx, vector<string>& tags)
{
  for (auto iter = tags.begin(); iter != tags.end(); ++iter) {
    string& tag = *iter;
    cls_rgw_gc_obj_info info;
    int ret = gc_omap_get(hctx, GC_OBJ_NAME_INDEX, tag, &info);
    if (ret == -ENOENT) {
      CLS_LOG(0, "couldn't find tag in name index tag=%s", tag.c_str());
      continue;
    }

    if (ret < 0)
      return ret;

    string time_key;
    get_time_key(info.time, &time_key);
    ret = gc_omap_remove(hctx, GC_OBJ_TIME_INDEX, time_key);
    if (ret < 0 && ret != -ENOENT)
      return ret;
    if (ret == -ENOENT) {
      CLS_LOG(0, "couldn't find key in time index key=%s", time_key.c_str());
    }

    ret = gc_omap_remove(hctx, GC_OBJ_NAME_INDEX, tag);
    if (ret < 0 && ret != -ENOENT)
      return ret;
  }

  return 0;
}

static int rgw_cls_gc_remove(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_remove_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_remove(): failed to decode entry\n");
    return -EINVAL;
  }

  return gc_remove(hctx, op.tags);
}

static int rgw_cls_lc_get_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_get_entry_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_set_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  cls_rgw_lc_entry lc_entry;
  int ret = read_omap_entry(hctx, op.marker, &lc_entry);
  if (ret < 0)
    return ret;

  cls_rgw_lc_get_entry_ret op_ret(std::move(lc_entry));
  encode(op_ret, *out);
  return 0;
}


static int rgw_cls_lc_set_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_set_entry_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_set_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  bufferlist bl;
  encode(op.entry, bl);

  int ret = cls_cxx_map_set_val(hctx, op.entry.bucket, &bl);
  return ret;
}

static int rgw_cls_lc_rm_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_rm_entry_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_rm_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  int ret = cls_cxx_map_remove_key(hctx, op.entry.bucket);
  return ret;
}

static int rgw_cls_lc_get_next_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();
  cls_rgw_lc_get_next_entry_ret op_ret;
  cls_rgw_lc_get_next_entry_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_get_next_entry: failed to decode op\n");
    return -EINVAL;
  }

  map<string, bufferlist> vals;
  string filter_prefix;
  bool more;
  int ret = cls_cxx_map_get_vals(hctx, op.marker, filter_prefix, 1, &vals, &more);
  if (ret < 0)
    return ret;
  cls_rgw_lc_entry entry;
  if (!vals.empty()) {
    auto it = vals.begin();
    in_iter = it->second.begin();
    try {
      decode(entry, in_iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(1, "ERROR: rgw_cls_lc_get_next_entry(): failed to decode entry\n");
      return -EIO;
    }
  }
  op_ret.entry = entry;
  encode(op_ret, *out);
  return 0;
}

static int rgw_cls_lc_list_entries(cls_method_context_t hctx, bufferlist *in,
				   bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_lc_list_entries_op op;
  auto in_iter = in->cbegin();
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_list_entries(): failed to decode op\n");
    return -EINVAL;
  }

  cls_rgw_lc_list_entries_ret op_ret(op.compat_v);
  map<string, bufferlist> vals;
  string filter_prefix;
  int ret = cls_cxx_map_get_vals(hctx, op.marker, filter_prefix, op.max_entries,
				 &vals, &op_ret.is_truncated);
  if (ret < 0)
    return ret;
  for (auto it = vals.begin(); it != vals.end(); ++it) {
    cls_rgw_lc_entry entry;
    auto iter = it->second.cbegin();
    try {
      decode(entry, iter);
    } catch (buffer::error& err) {
      /* try backward compat */
      pair<string, int> oe;
      try {
	iter = it->second.begin();
	decode(oe, iter);
	entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
      } catch(buffer::error& err) {
	CLS_LOG(
	  1, "ERROR: rgw_cls_lc_list_entries(): failed to decode entry\n");
	return -EIO;
      }
    }
   op_ret.entries.push_back(entry);
  }
  encode(op_ret, *out);
  return 0;
}

static int rgw_cls_lc_put_head(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_put_head_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_put_head(): failed to decode entry\n");
    return -EINVAL;
  }

  bufferlist bl;
  encode(op.head, bl);
  int ret = cls_cxx_map_write_header(hctx,&bl);
  return ret;
}

static int rgw_cls_lc_get_head(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  bufferlist bl;
  int ret = cls_cxx_map_read_header(hctx, &bl);
  if (ret < 0)
    return ret;
  cls_rgw_lc_obj_head head;
  if (bl.length() != 0) {
    auto iter = bl.cbegin();
    try {
      decode(head, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: rgw_cls_lc_get_head(): failed to decode entry %s",err.what());
      return -EINVAL;
    }
  } else {
    head.start_date = 0;
    head.marker.clear();
  }
  cls_rgw_lc_get_head_ret op_ret;
  op_ret.head = head;
  encode(op_ret, *out);
  return 0;
}

static int rgw_mp_upload_part_info_update(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_mp_upload_part_info_update_op op;
  auto in_iter = in->cbegin();
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_mp_upload_part_info_update(): failed to decode op\n");
    return -EINVAL;
  }

  RGWUploadPartInfo stored_info;

  int ret = read_omap_entry(hctx, op.part_key, &stored_info);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }

  /* merge all the prior (stored) manifest prefixes to carry forward */
  if (!stored_info.manifest.empty()) {
    op.info.past_prefixes.insert(stored_info.manifest.get_prefix());
  }
  op.info.past_prefixes.merge(stored_info.past_prefixes);

  if (op.info.past_prefixes.contains(op.info.manifest.get_prefix())) {
    // Somehow the current chosen prefix collides with one of previous ones.
    // Better fail this part upload so it can pick a different one in the next.
    const object_info_t& oi = cls_get_object_info(hctx);
    CLS_LOG(1, "ERROR: oid [%s]: Current prefix %s is also a past prefix for part %s", 
            oi.soid.oid.name.c_str(),
            op.info.manifest.get_prefix().c_str(),
            op.part_key.c_str());
    return -EEXIST;
  }

  bufferlist bl;
  encode(op.info, bl);
  ret = cls_cxx_map_set_val(hctx, op.part_key, &bl);
  CLS_LOG(10, "part info update on key [%s]: %zu past prefixes, ret %d", op.part_key.c_str(), op.info.past_prefixes.size(), ret);
  return ret;
}

static int rgw_reshard_add(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_reshard_add_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_reshard_add: failed to decode entry\n");
    return -EINVAL;
  }

  std::string key;
  op.entry.get_key(&key);

  int ret;
  bufferlist bl;

  if (op.create_only) {
    ret = cls_cxx_map_get_val(hctx, key, &bl);
    if (ret == 0) {
      // entry already exists; make no changes
      return -EEXIST;
    } else if (ret != -ENOENT) {
      CLS_ERR("error accessing reshard queue for %s with key %s",
	      op.entry.bucket_name.c_str(), key.c_str());
      return ret;
    }

    // we got a -ENOENT and can just fall through...
  }

  encode(op.entry, bl);
  ret = cls_cxx_map_set_val(hctx, key, &bl);
  if (ret < 0) {
    CLS_ERR("error adding reshard job for bucket %s with key %s",
	    op.entry.bucket_name.c_str(), key.c_str());
    return ret;
  }

  return ret;
}

static int rgw_reshard_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_reshard_list_op op;
  auto in_iter = in->cbegin();
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_reshard_list(): failed to decode entry\n");
    return -EINVAL;
  }
  cls_rgw_reshard_list_ret op_ret;
  map<string, bufferlist> vals;
  string filter_prefix;
#define MAX_RESHARD_LIST_ENTRIES 1000
  /* one extra entry for identifying truncation */
  int32_t max = (op.max && (op.max < MAX_RESHARD_LIST_ENTRIES) ? op.max : MAX_RESHARD_LIST_ENTRIES);
  int ret = cls_cxx_map_get_vals(hctx, op.marker, filter_prefix, max, &vals, &op_ret.is_truncated);
  if (ret < 0)
    return ret;
  cls_rgw_reshard_entry entry;
  int i = 0;
  for (auto it = vals.begin(); i < (int)op.max && it != vals.end(); ++it, ++i) {
    auto iter = it->second.cbegin();
    try {
      decode(entry, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(1, "ERROR: rgw_cls_reshard_list(): failed to decode entry\n");
      return -EIO;
   }
    op_ret.entries.push_back(entry);
  }
  encode(op_ret, *out);
  return 0;
}

static int rgw_reshard_get(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_reshard_get_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_reshard_get: failed to decode entry\n");
    return -EINVAL;
  }

  string key;
  cls_rgw_reshard_entry  entry;
  op.entry.get_key(&key);
  int ret = read_omap_entry(hctx, key, &entry);
  if (ret < 0) {
    return ret;
  }

  cls_rgw_reshard_get_ret op_ret;
  op_ret.entry = entry;
  encode(op_ret, *out);
  return 0;
}

static int rgw_reshard_remove(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_reshard_remove_op op;
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_reshard_remove: failed to decode entry\n");
    return -EINVAL;
  }

  string key;
  cls_rgw_reshard_entry  entry;
  cls_rgw_reshard_entry::generate_key(op.tenant, op.bucket_name, &key);
  int ret = read_omap_entry(hctx, key, &entry);
  if (ret < 0) {
    return ret;
  }

  if (!op.bucket_id.empty() &&
      entry.bucket_id != op.bucket_id) {
    return 0;
  }

  ret = cls_cxx_map_remove_key(hctx, key);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to remove key: key=%s ret=%d", key.c_str(), ret);
    return 0;
  }
  return ret;
}

static int set_bucket_resharding_impl(cls_method_context_t hctx, bufferlist *in,
                                const bool multipart_protocol_aware)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_set_bucket_resharding_op op;

  auto in_iter = in->cbegin();
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rgw_set_bucket_resharding: failed to decode entry\n");
    return -EINVAL;
  }

  bool metadata_pending;
  int rc = salad_metadata_pending(hctx, metadata_pending);
  if (rc < 0) {
    return rc;
  }

  if (metadata_pending) {
    CLS_LOG(5, "SALad metadata work must drain before resharding");
    return -EBUSY;
  }

  rgw_bucket_dir_header header;
  rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  if (op.entry.reshard_status != cls_rgw_reshard_status::NOT_RESHARDING) {
    const auto admission = open_multipart_admission(hctx);
    if (!admission) {
      return admission.error();
    }
    if (admission->source_protocol_required && !multipart_protocol_aware) {
      return -EOPNOTSUPP;
    }
  }
  header.new_instance.set_status(op.entry.reshard_status);

  return write_bucket_header(hctx, &header);
}

static int rgw_set_bucket_resharding(cls_method_context_t hctx, bufferlist *in, bufferlist *)
{
  return set_bucket_resharding_impl(hctx, in, false);
}

static int rgw_set_bucket_multipart_resharding(cls_method_context_t hctx, bufferlist *in, bufferlist *)
{
  return set_bucket_resharding_impl(hctx, in, true);
}

static int rgw_clear_bucket_resharding(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_clear_bucket_resharding_op op;

  auto in_iter = in->cbegin();
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rgw_clear_bucket_resharding: failed to decode entry\n");
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }
  header.new_instance.clear();

  return write_bucket_header(hctx, &header);
}

static int rgw_guard_bucket_resharding(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  cls_rgw_guard_bucket_resharding_op op;
  try {
    auto in_iter = in->cbegin();
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode entry", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  return guard_bucket_resharding(hctx, header, op.ret_err);
}

static int rgw_get_bucket_resharding(cls_method_context_t hctx,
				     bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_get_bucket_resharding_op op;

  auto in_iter = in->cbegin();
  try {
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode entry", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  cls_rgw_get_bucket_resharding_ret op_ret;
  op_ret.new_instance = header.new_instance;

  encode(op_ret, *out);

  return 0;
}

namespace rgw::salad::index {
void register_methods(cls_handle_t handle);
}
namespace rgw::salad::publication {
void register_methods(cls_handle_t handle);
}

CLS_INIT(rgw)
{
  CLS_LOG(1, "Loaded rgw class!");

  cls_handle_t h_class;
  cls_method_handle_t h_rgw_bucket_init_index;
  cls_method_handle_t h_rgw_bucket_init_index_with_generation;
  cls_method_handle_t h_rgw_bucket_set_tag_timeout;
  cls_method_handle_t h_rgw_bucket_list;
  cls_method_handle_t h_rgw_bucket_list_guarded;
  cls_method_handle_t h_rgw_bucket_list_multipart_candidates;
  cls_method_handle_t h_rgw_bucket_check_multipart_projection;
  cls_method_handle_t h_rgw_bucket_check_index;
  cls_method_handle_t h_rgw_bucket_rebuild_index;
  cls_method_handle_t h_rgw_bucket_update_stats;
  cls_method_handle_t h_rgw_bucket_prepare_op;
  cls_method_handle_t h_rgw_bucket_complete_op;
  cls_method_handle_t h_rgw_bucket_cancel_multipart_observer;
  cls_method_handle_t h_rgw_bucket_complete_multipart_initialize;
  cls_method_handle_t h_rgw_bucket_complete_multipart_absence;
  cls_method_handle_t h_rgw_bucket_complete_multipart_create;
  cls_method_handle_t h_rgw_bucket_complete_multipart_retire;
  cls_method_handle_t h_rgw_bucket_link_olh;
  cls_method_handle_t h_rgw_bucket_unlink_instance_op;
  cls_method_handle_t h_rgw_bucket_read_olh_log;
  cls_method_handle_t h_rgw_bucket_trim_olh_log;
  cls_method_handle_t h_rgw_bucket_clear_olh;
  cls_method_handle_t h_rgw_bucket_refresh_instance;
  cls_method_handle_t h_rgw_bucket_salad_outbox_list;
  cls_method_handle_t h_rgw_bucket_salad_outbox_ack;
  cls_method_handle_t h_rgw_bucket_salad_retention_get;
  cls_method_handle_t h_rgw_bucket_salad_retention_pin;
  cls_method_handle_t h_rgw_bucket_salad_retention_advance;
  cls_method_handle_t h_rgw_bucket_salad_retention_release;
  cls_method_handle_t h_rgw_bucket_salad_source_get;
  cls_method_handle_t h_rgw_bucket_salad_source_retire;
  cls_method_handle_t h_rgw_bucket_salad_source_work_list;
  cls_method_handle_t h_rgw_bucket_salad_source_work_get;
  cls_method_handle_t h_rgw_bucket_salad_source_resolve;
  cls_method_handle_t h_rgw_bucket_salad_source_invalidate;
  cls_method_handle_t h_rgw_bucket_salad_source_bind;
  cls_method_handle_t h_rgw_bucket_salad_catalog_guard;
  cls_method_handle_t h_rgw_bucket_salad_catalog_transition;
  cls_method_handle_t h_rgw_obj_remove;
  cls_method_handle_t h_rgw_obj_store_pg_ver;
  cls_method_handle_t h_rgw_obj_check_attrs_prefix;
  cls_method_handle_t h_rgw_obj_check_mtime;
  cls_method_handle_t h_rgw_bi_get_op;
  cls_method_handle_t h_rgw_bi_put_op;
  cls_method_handle_t h_rgw_get_multipart_admission;
  cls_method_handle_t h_rgw_set_multipart_admission;
  cls_method_handle_t h_rgw_seal_multipart_projection;
  cls_method_handle_t h_rgw_require_multipart_protocol;
  cls_method_handle_t h_rgw_require_multipart_listing;
  cls_method_handle_t h_rgw_set_multipart_resharding;
  cls_method_handle_t h_rgw_bi_put_entries_op;
  cls_method_handle_t h_rgw_bi_list_op;
  cls_method_handle_t h_rgw_reshard_log_trim_op;
  cls_method_handle_t h_rgw_bi_log_list_op;
  cls_method_handle_t h_rgw_bi_log_trim_op;
  cls_method_handle_t h_rgw_bi_log_resync_op;
  cls_method_handle_t h_rgw_bi_log_stop_op;
  cls_method_handle_t h_rgw_dir_suggest_changes;
  cls_method_handle_t h_rgw_user_usage_log_add;
  cls_method_handle_t h_rgw_user_usage_log_read;
  cls_method_handle_t h_rgw_user_usage_log_trim;
  cls_method_handle_t h_rgw_usage_log_clear;
  cls_method_handle_t h_rgw_gc_set_entry;
  cls_method_handle_t h_rgw_gc_defer_entry;
  cls_method_handle_t h_rgw_gc_list;
  cls_method_handle_t h_rgw_gc_remove;
  cls_method_handle_t h_rgw_lc_get_entry;
  cls_method_handle_t h_rgw_lc_set_entry;
  cls_method_handle_t h_rgw_lc_rm_entry;
  cls_method_handle_t h_rgw_lc_get_next_entry;
  cls_method_handle_t h_rgw_lc_put_head;
  cls_method_handle_t h_rgw_lc_get_head;
  cls_method_handle_t h_rgw_lc_list_entries;
  cls_method_handle_t h_rgw_mp_upload_part_info_update;
  cls_method_handle_t h_rgw_reshard_add;
  cls_method_handle_t h_rgw_reshard_list;
  cls_method_handle_t h_rgw_reshard_get;
  cls_method_handle_t h_rgw_reshard_remove;
  cls_method_handle_t h_rgw_set_bucket_resharding;
  cls_method_handle_t h_rgw_clear_bucket_resharding;
  cls_method_handle_t h_rgw_guard_bucket_resharding;
  cls_method_handle_t h_rgw_get_bucket_resharding;


  using namespace cls::rgw;

  cls_register(ClassId::name, &h_class);
  rgw::salad::index::register_methods(h_class);
  rgw::salad::publication::register_methods(h_class);

  ClassRegistrar<ClassId> cls(h_class);

  using namespace method;

  // Bucket Index
  cls.register_cxx_method(bucket_init_index, rgw_bucket_init_index, &h_rgw_bucket_init_index);
  cls.register_cxx_method(bucket_init_index2, rgw_bucket_init_index, &h_rgw_bucket_init_index);
  cls.register_cxx_method(bucket_init_index_with_generation,
                          rgw_bucket_init_index_with_generation,
                          &h_rgw_bucket_init_index_with_generation);
  cls.register_cxx_method(bucket_set_tag_timeout, rgw_bucket_set_tag_timeout, &h_rgw_bucket_set_tag_timeout);
  cls.register_cxx_method(cls::rgw::method::bucket_list, rgw_bucket_list, &h_rgw_bucket_list);
  cls.register_cxx_method(bucket_list_guarded, rgw_bucket_list_guarded, &h_rgw_bucket_list_guarded);
  cls.register_cxx_method(bucket_list_multipart_candidates,
                          rgw_bucket_list_multipart_candidates,
                          &h_rgw_bucket_list_multipart_candidates);
  cls.register_cxx_method(bucket_check_multipart_projection,
                          rgw_bucket_check_multipart_projection,
                          &h_rgw_bucket_check_multipart_projection);
  cls.register_cxx_method(bucket_check_index, rgw_bucket_check_index, &h_rgw_bucket_check_index);
  cls.register_cxx_method(bucket_rebuild_index, rgw_bucket_rebuild_index, &h_rgw_bucket_rebuild_index);
  cls.register_cxx_method(bucket_update_stats, rgw_bucket_update_stats, &h_rgw_bucket_update_stats);
  cls.register_cxx_method(bucket_prepare_op, rgw_bucket_prepare_op, &h_rgw_bucket_prepare_op);
  cls.register_cxx_method(bucket_complete_op, rgw_bucket_complete_op, &h_rgw_bucket_complete_op);
  cls.register_cxx_method(bucket_cancel_multipart_observer,
                          rgw_bucket_cancel_multipart_observer,
                          &h_rgw_bucket_cancel_multipart_observer);
  cls.register_cxx_method(bucket_complete_multipart_absence,
                          rgw_bucket_complete_multipart_absence,
                          &h_rgw_bucket_complete_multipart_absence);
  cls.register_cxx_method(bucket_complete_multipart_initialize,
                          rgw_bucket_complete_multipart_initialize,
                          &h_rgw_bucket_complete_multipart_initialize);
  cls.register_cxx_method(bucket_complete_multipart_create,
                          rgw_bucket_complete_multipart_create,
                          &h_rgw_bucket_complete_multipart_create);
  cls.register_cxx_method(bucket_complete_multipart_retire,
                          rgw_bucket_complete_multipart_retire,
                          &h_rgw_bucket_complete_multipart_retire);
  cls.register_cxx_method(bucket_link_olh, rgw_bucket_link_olh, &h_rgw_bucket_link_olh);
  cls.register_cxx_method(bucket_unlink_instance, rgw_bucket_unlink_instance, &h_rgw_bucket_unlink_instance_op);
  cls.register_cxx_method(bucket_read_olh_log, rgw_bucket_read_olh_log, &h_rgw_bucket_read_olh_log);
  cls.register_cxx_method(bucket_trim_olh_log, rgw_bucket_trim_olh_log, &h_rgw_bucket_trim_olh_log);
  cls.register_cxx_method(bucket_clear_olh, rgw_bucket_clear_olh, &h_rgw_bucket_clear_olh);
  cls.register_cxx_method(bucket_refresh_instance, rgw_bucket_refresh_instance, &h_rgw_bucket_refresh_instance);
  cls.register_cxx_method(bucket_salad_outbox_list,
                          rgw_bucket_salad_outbox_list,
                          &h_rgw_bucket_salad_outbox_list);
  cls.register_cxx_method(bucket_salad_outbox_ack,
                          rgw_bucket_salad_outbox_ack,
                          &h_rgw_bucket_salad_outbox_ack);
  cls.register_cxx_method(bucket_salad_retention_get,
                          rgw_bucket_salad_retention_get,
                          &h_rgw_bucket_salad_retention_get);
  cls.register_cxx_method(bucket_salad_retention_pin,
                          rgw_bucket_salad_retention_pin,
                          &h_rgw_bucket_salad_retention_pin);
  cls.register_cxx_method(bucket_salad_retention_advance,
                          rgw_bucket_salad_retention_advance,
                          &h_rgw_bucket_salad_retention_advance);
  cls.register_cxx_method(bucket_salad_retention_release,
                          rgw_bucket_salad_retention_release,
                          &h_rgw_bucket_salad_retention_release);
  cls.register_cxx_method(bucket_salad_source_get,
                          rgw_bucket_salad_source_get,
                          &h_rgw_bucket_salad_source_get);
  cls.register_cxx_method(bucket_salad_source_retire,
                          rgw_bucket_salad_source_retire,
                          &h_rgw_bucket_salad_source_retire);
  cls.register_cxx_method(bucket_salad_source_work_list,
                          rgw_bucket_salad_source_work_list,
                          &h_rgw_bucket_salad_source_work_list);
  cls.register_cxx_method(bucket_salad_source_work_get,
                          rgw_bucket_salad_source_work_get,
                          &h_rgw_bucket_salad_source_work_get);
  cls.register_cxx_method(bucket_salad_source_resolve,
                          rgw_bucket_salad_source_resolve,
                          &h_rgw_bucket_salad_source_resolve);
  cls.register_cxx_method(bucket_salad_source_invalidate,
                          rgw_bucket_salad_source_invalidate,
                          &h_rgw_bucket_salad_source_invalidate);
  cls.register_cxx_method(bucket_salad_source_bind,
                          rgw_bucket_salad_source_bind,
                          &h_rgw_bucket_salad_source_bind);
  cls.register_cxx_method(bucket_salad_catalog_guard,
                          rgw_bucket_salad_catalog_guard,
                          &h_rgw_bucket_salad_catalog_guard);
  cls.register_cxx_method(bucket_salad_catalog_transition,
                          rgw_bucket_salad_catalog_transition,
                          &h_rgw_bucket_salad_catalog_transition);

  // Object
  cls.register_cxx_method(obj_remove, rgw_obj_remove, &h_rgw_obj_remove);
  cls.register_cxx_method(obj_store_pg_ver, rgw_obj_store_pg_ver, &h_rgw_obj_store_pg_ver);
  cls.register_cxx_method(obj_check_attrs_prefix, rgw_obj_check_attrs_prefix, &h_rgw_obj_check_attrs_prefix);
  cls.register_cxx_method(obj_check_mtime, rgw_obj_check_mtime, &h_rgw_obj_check_mtime);

  // Bucket Index (BI) / Resharding
  cls.register_cxx_method(bi_get, rgw_bi_get_op, &h_rgw_bi_get_op);
  cls.register_cxx_method(bucket_get_multipart_admission, rgw_bucket_get_multipart_admission,
                          &h_rgw_get_multipart_admission);
  cls.register_cxx_method(bucket_set_multipart_admission, rgw_bucket_set_multipart_admission,
                          &h_rgw_set_multipart_admission);
  cls.register_cxx_method(bucket_seal_multipart_projection, rgw_bucket_seal_multipart_projection,
                          &h_rgw_seal_multipart_projection);
  cls.register_cxx_method(bucket_require_multipart_protocol, rgw_bucket_require_multipart_protocol,
                          &h_rgw_require_multipart_protocol);
  cls.register_cxx_method(bucket_require_multipart_listing, rgw_bucket_require_multipart_listing,
                          &h_rgw_require_multipart_listing);
  cls.register_cxx_method(method::set_bucket_multipart_resharding, rgw_set_bucket_multipart_resharding,
                          &h_rgw_set_multipart_resharding);
  cls.register_cxx_method(bi_put, rgw_bi_put_op, &h_rgw_bi_put_op);
  cls.register_cxx_method(bi_put_entries, rgw_bi_put_entries, &h_rgw_bi_put_entries_op);
  cls.register_cxx_method(bi_list, rgw_bi_list_op, &h_rgw_bi_list_op);
  cls.register_cxx_method(reshard_log_trim, rgw_reshard_log_trim_op, &h_rgw_reshard_log_trim_op);

  cls.register_cxx_method(bi_log_list, rgw_bi_log_list, &h_rgw_bi_log_list_op);
  cls.register_cxx_method(bi_log_trim, rgw_bi_log_trim, &h_rgw_bi_log_trim_op);
  cls.register_cxx_method(dir_suggest_changes, rgw_dir_suggest_changes, &h_rgw_dir_suggest_changes);

  cls.register_cxx_method(bi_log_resync, rgw_bi_log_resync, &h_rgw_bi_log_resync_op);
  cls.register_cxx_method(bi_log_stop, rgw_bi_log_stop, &h_rgw_bi_log_stop_op);

  // Usage Logging
  cls.register_cxx_method(user_usage_log_add, rgw_user_usage_log_add, &h_rgw_user_usage_log_add);
  cls.register_cxx_method(user_usage_log_read, rgw_user_usage_log_read, &h_rgw_user_usage_log_read);
  cls.register_cxx_method(user_usage_log_trim, rgw_user_usage_log_trim, &h_rgw_user_usage_log_trim);
  cls.register_cxx_method(usage_log_clear, rgw_usage_log_clear, &h_rgw_usage_log_clear);

  // Garbage Collection
  cls.register_cxx_method(gc_set_entry, rgw_cls_gc_set_entry, &h_rgw_gc_set_entry);
  cls.register_cxx_method(method::gc_defer_entry, rgw_cls_gc_defer_entry, &h_rgw_gc_defer_entry);
  cls.register_cxx_method(gc_list, rgw_cls_gc_list, &h_rgw_gc_list);
  cls.register_cxx_method(method::gc_remove, rgw_cls_gc_remove, &h_rgw_gc_remove);

  // Lifecycle Bucket List
  cls.register_cxx_method(lc_get_entry, rgw_cls_lc_get_entry, &h_rgw_lc_get_entry);
  cls.register_cxx_method(lc_set_entry, rgw_cls_lc_set_entry, &h_rgw_lc_set_entry);
  cls.register_cxx_method(lc_rm_entry, rgw_cls_lc_rm_entry, &h_rgw_lc_rm_entry);
  cls.register_cxx_method(lc_get_next_entry, rgw_cls_lc_get_next_entry, &h_rgw_lc_get_next_entry);
  cls.register_cxx_method(lc_put_head, rgw_cls_lc_put_head, &h_rgw_lc_put_head);
  cls.register_cxx_method(lc_get_head, rgw_cls_lc_get_head, &h_rgw_lc_get_head);
  cls.register_cxx_method(lc_list_entries, rgw_cls_lc_list_entries, &h_rgw_lc_list_entries);

  // Multipart
  cls.register_cxx_method(mp_upload_part_info_update, rgw_mp_upload_part_info_update, &h_rgw_mp_upload_part_info_update);

  // Resharding
  cls.register_cxx_method(reshard_add, rgw_reshard_add, &h_rgw_reshard_add);
  cls.register_cxx_method(reshard_list, rgw_reshard_list, &h_rgw_reshard_list);
  cls.register_cxx_method(reshard_get, rgw_reshard_get, &h_rgw_reshard_get);
  cls.register_cxx_method(reshard_remove, rgw_reshard_remove, &h_rgw_reshard_remove);

  // Resharding Attribute
  cls.register_cxx_method(set_bucket_resharding, rgw_set_bucket_resharding, &h_rgw_set_bucket_resharding);
  cls.register_cxx_method(clear_bucket_resharding, rgw_clear_bucket_resharding, &h_rgw_clear_bucket_resharding);
  cls.register_cxx_method(method::guard_bucket_resharding, rgw_guard_bucket_resharding, &h_rgw_guard_bucket_resharding);
  cls.register_cxx_method(get_bucket_resharding, rgw_get_bucket_resharding, &h_rgw_get_bucket_resharding);

  return;
}
