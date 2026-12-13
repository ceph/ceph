#ifndef CEPH_CLS_RGW_SALAD_COMPLETION_H
 #define CEPH_CLS_RGW_SALAD_COMPLETION_H

#include "cls_rgw_types.h"

#include <cerrno>

namespace cls::rgw::salad {

// Wire v1: frame, state, event position, and optional-event discriminator
inline constexpr uint64_t minimum_completion_reply_bytes = 16;
inline constexpr uint64_t minimum_olh_completion_reply_bytes =
  1 + sizeof(uint64_t) + minimum_completion_reply_bytes;

// Publication changes only state and retry time; retain all native counters needed by repair:
inline constexpr uint64_t publication_reply_bytes = 6 + 5 * sizeof(uint64_t) + sizeof(uint32_t) + 1;

struct publication_reply final {
  uint64_t work_high_water = 0;
  uint64_t event_high_water = 0;
  uint64_t invalidation_generation = 0;
  uint64_t work_position = 0;
  uint64_t event_position = 0;
  uint32_t attempts = 0;
  bool replayed = false;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(1, 1, output);
    ceph::encode(work_high_water, output);
    ceph::encode(event_high_water, output);
    ceph::encode(invalidation_generation, output);
    ceph::encode(work_position, output);
    ceph::encode(event_position, output);
    ceph::encode(attempts, output);
    ceph::encode(replayed, output);
    ENCODE_FINISH(output);
  }

  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    ceph::decode(work_high_water, input);
    ceph::decode(event_high_water, input);
    ceph::decode(invalidation_generation, input);
    ceph::decode(work_position, input);
    ceph::decode(event_position, input);
    ceph::decode(attempts, input);
    ceph::decode(replayed, input);
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(publication_reply)

// Replay or a limited reply budget may omit the event; its position still names the frontier
struct completion_reply final
{
  rgw_cls_salad_source_work_state state = rgw_cls_salad_source_work_state::open;
  uint64_t event_position = 0;
  std::optional<rgw_cls_salad_outbox_entry> event;

  void decode(ceph::buffer::list::const_iterator& input)
  {
    DECODE_START(1, input);
    uint8_t value;
    ceph::decode(value, input);
    state = static_cast<rgw_cls_salad_source_work_state>(value);
    ceph::decode(event_position, input);
    ceph::decode(event, input);
    DECODE_FINISH(input);
  }
};

struct olh_completion_reply final
{
  std::optional<uint64_t> epoch;

  completion_reply completion;

public:
  void decode(ceph::buffer::list::const_iterator& input)
  {
    ceph::decode(epoch, input);
    completion.decode(input);
  }

};

// Older receipts can lack an epoch; preserve that absence in the canonical profile:
inline void encode_olh_epoch(const std::optional<uint64_t> epoch, const bool catalog_reply,
                             ceph::buffer::list& output)
{
  if (catalog_reply) {
    ceph::encode(epoch, output);
    return;
  }

  if (epoch) {
    ceph::encode(*epoch, output);
  }
}

// Share the bytes already encoded for OMAP instead of copying or re-encoding the event:
[[nodiscard]] inline int encode_completion_reply(
  const rgw_cls_salad_source_work_state state, const uint64_t event_position,
  const ceph::buffer::list& event, const uint64_t maximum_reply_bytes,
  ceph::buffer::list& output)
{
  const auto prefix_bytes = output.length();
  if (maximum_reply_bytes < prefix_bytes ||
      maximum_reply_bytes - prefix_bytes < minimum_completion_reply_bytes) {
    return -EOPNOTSUPP;
  }

  const auto available = maximum_reply_bytes - prefix_bytes;
  const bool include_event = 0 != event.length() &&
    event.length() <= available - minimum_completion_reply_bytes;

  ENCODE_START(1, 1, output);
  ceph::encode(static_cast<uint8_t>(state), output);
  ceph::encode(event_position, output);
  ceph::encode(include_event, output);
  if (include_event) {
    output.append(event);
  }
  ENCODE_FINISH(output);

  return 0;
}

} // cls::rgw::salad

#endif // CEPH_CLS_RGW_SALAD_COMPLETION_H
