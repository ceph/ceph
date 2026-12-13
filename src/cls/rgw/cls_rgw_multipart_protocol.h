#ifndef CEPH_CLS_RGW_MULTIPART_PROTOCOL_H
 #define CEPH_CLS_RGW_MULTIPART_PROTOCOL_H

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "cls/rgw/cls_rgw_ops.h"
#include "cls/typed.h"

namespace cls::rgw {

// These pages neither establish coverage nor authorize public visibility;
// callers must resolve pending state and bind their topology.
struct multipart_candidates_request final
{
  static constexpr std::uint32_t maximum_records = 1024;
  static constexpr std::uint32_t maximum_bytes = 1 << 20;

  std::string after;
  std::uint64_t expected_epoch = 0;
  std::uint32_t maximum = maximum_records;
  std::uint32_t byte_limit = maximum_bytes;

  std::string prefix;
  // Logical key or native Q tuple (after), with the same inclusion rule.
  // Empty bounds start at the prefix; the two bounds are mutually exclusive.
  std::string key_marker;
  bool inclusive = false;
  // Skip a witnessed delimiter group without scanning its remaining members.
  bool skip_key_prefix = false;

  void encode(ceph::buffer::list& output) const {
    const bool bounded = !prefix.empty() || !key_marker.empty() || inclusive;
    const auto version = skip_key_prefix ? 3 : bounded ? 2 : 1;
    // An older decoder must not silently ignore any bound.
    ENCODE_START(version, version, output);
    encode(after, output);
    encode(expected_epoch, output);
    encode(maximum, output);
    encode(byte_limit, output);
    if (2 <= version) {
      encode(prefix, output);
      encode(key_marker, output);
      encode(inclusive, output);
    }
    if (3 <= version) {
      encode(skip_key_prefix, output);
    }
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(3, input);
    decode(after, input);
    decode(expected_epoch, input);
    decode(maximum, input);
    decode(byte_limit, input);
    if (2 <= struct_v) {
      decode(prefix, input);
      decode(key_marker, input);
      decode(inclusive, input);
    } else {
      prefix.clear();
      key_marker.clear();
      inclusive = false;
    }
    if (3 <= struct_v) {
      decode(skip_key_prefix, input);
    } else {
      skip_key_prefix = false;
    }
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_candidates_request)

struct multipart_candidates_reply final
{
  std::uint64_t epoch = 0;
  std::vector<rgw_bucket_dir_entry> candidates;
  std::string next;
  bool truncated = false;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(1, 1, output);
    encode(epoch, output);
    encode(candidates, output);
    encode(next, output);
    encode(truncated, output);
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    decode(epoch, input);
    decode(candidates, input);
    decode(next, input);
    decode(truncated, input);
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_candidates_reply)

// Read-only primary-to-Q verification. Scan visits include non-metadata part
// rows; byte_limit bounds stored key/value bytes, not a public response size.
// Continuations require the actual epoch from the initial page. This establishes
// neither raw metadata coverage nor old-writer/request drain or readiness.
struct multipart_projection_request final
{
  static constexpr std::uint32_t maximum_records = 1024;
  static constexpr std::uint32_t maximum_bytes = 1 << 20;

  std::string after;
  std::uint64_t expected_epoch = 0;
  std::uint32_t maximum = maximum_records;
  std::uint32_t byte_limit = maximum_bytes;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(1, 1, output);
    encode(after, output);
    encode(expected_epoch, output);
    encode(maximum, output);
    encode(byte_limit, output);
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    decode(after, input);
    decode(expected_epoch, input);
    decode(maximum, input);
    decode(byte_limit, input);
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_projection_request)

struct multipart_projection_reply final
{
  std::uint64_t epoch = 0;
  std::uint32_t visited = 0;
  std::uint32_t verified = 0;
  std::string next;
  bool truncated = false;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(1, 1, output);
    encode(epoch, output);
    encode(visited, output);
    encode(verified, output);
    encode(next, output);
    encode(truncated, output);
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    decode(epoch, input);
    decode(visited, input);
    decode(verified, input);
    decode(next, input);
    decode(truncated, input);
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_projection_reply)

inline constexpr std::string_view multipart_admission_prefix = "\x80" "3009_";
inline constexpr std::size_t maximum_multipart_admission_owner_bytes = 4096;

inline void decode_multipart_admission_owner(
  std::string& owner, ceph::buffer::list::const_iterator& input, std::size_t following)
{
  std::uint32_t bytes;
  ceph::decode(bytes, input);
  if (bytes > maximum_multipart_admission_owner_bytes || input.get_remaining() < following ||
      bytes > input.get_remaining() - following) {
    throw ceph::buffer::malformed_input {"invalid multipart admission owner"};
  }
  owner.clear();
  input.copy(bytes, owner);
}

// A durable admission barrier, not writer drain or listing readiness. A transition
// request supplies the expected revision and desired closed state. Released owners
// remain recorded so delayed close/release requests cannot replay across revisions.
// Opening an unheld record also cancels a planned close; a foreign closed owner
// can never be released by that transition.
struct multipart_admission_record final
{
  std::uint64_t revision = 0;
  std::string owner;
  bool closed = false;
  bool source_protocol_required = false;

  void encode(ceph::buffer::list& output) const {
    if (owner.size() > maximum_multipart_admission_owner_bytes) {
      throw std::length_error {"multipart admission owner exceeds its bound"};
    }
    const auto version = source_protocol_required ? 2 : 1;
    ENCODE_START(version, version, output);
    ceph::encode(revision, output);
    ceph::encode(owner, output);
    ceph::encode(closed, output);
    if (source_protocol_required) {
      ceph::encode(source_protocol_required, output);
    }
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(2, input);
    const auto following = input.get_remaining() - struct_len;
    ceph::decode(revision, input);
    decode_multipart_admission_owner(owner, input, following);
    std::uint8_t flag;
    ceph::decode(flag, input);
    if (struct_v > 2 || flag > 1) {
      throw ceph::buffer::malformed_input {"invalid multipart admission record"};
    }
    closed = flag;
    source_protocol_required = false;
    if (struct_v >= 2) {
      ceph::decode(flag, input);
      if (flag != 1) {
        throw ceph::buffer::malformed_input {"invalid multipart source protocol floor"};
      }
      source_protocol_required = true;
    }
    if (input.get_remaining() != following) {
      throw ceph::buffer::malformed_input {"trailing multipart admission fields"};
    }
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_admission_record)

// Empty owner reads state. A nonempty owner and revision guard another read in
// the same native operation against release or replacement of its admission barrier.
struct multipart_admission_request final
{
  std::string owner;
  std::uint64_t revision = 0;

  void encode(ceph::buffer::list& output) const {
    if (owner.size() > maximum_multipart_admission_owner_bytes) {
      throw std::length_error {"multipart admission owner exceeds its bound"};
    }
    ENCODE_START(1, 1, output);
    ceph::encode(owner, output);
    ceph::encode(revision, output);
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    const auto following = input.get_remaining() - struct_len;
    decode_multipart_admission_owner(owner, input, following);
    ceph::decode(revision, input);
    if (struct_v != 1 || input.get_remaining() != following) {
      throw ceph::buffer::malformed_input {"invalid multipart admission request"};
    }
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_admission_request)

// Only local projection closure: no raw source completeness or old-RPC drain.
struct multipart_projection_seal_request final
{
  std::uint64_t expected_epoch = 0;
  multipart_admission_request admission;
  bool ordered_listing = false;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(ordered_listing ? 2 : 1, ordered_listing ? 2 : 1, output);
    ceph::encode(expected_epoch, output);
    admission.encode(output);
    if (ordered_listing) {
      ceph::encode(ordered_listing, output);
    }
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(2, input);
    const auto following = input.get_remaining() - struct_len;
    ceph::decode(expected_epoch, input);
    admission.decode(input);
    ordered_listing = false;
    if (struct_v >= 2) {
      std::uint8_t flag;
      ceph::decode(flag, input);
      if (flag != 1) {
        throw ceph::buffer::malformed_input {"invalid ordered multipart seal"};
      }
      ordered_listing = true;
    }
    if (struct_v > 2 || input.get_remaining() != following) {
      throw ceph::buffer::malformed_input {"invalid multipart projection seal"};
    }
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_projection_seal_request)

// A distinct receipt for confirmed absence; no synthetic positive object version.
struct multipart_absence_request final
{
  cls_rgw_obj_key key;
  std::string observer;
  std::int64_t pool = -1;
  std::string source_namespace;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(1, 1, output);
    encode(key, output);
    encode(observer, output);
    encode(pool, output);
    encode(source_namespace, output);
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    decode(key, input);
    decode(observer, input);
    decode(pool, input);
    decode(source_namespace, input);
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_absence_request)

struct multipart_absence_reply final
{
  bool pending = false;

  void encode(ceph::buffer::list& output) const {
    ENCODE_START(1, 1, output);
    encode(pending, output);
    ENCODE_FINISH(output);
  }
  void decode(ceph::buffer::list::const_iterator& input) {
    DECODE_START(1, input);
    decode(pending, input);
    DECODE_FINISH(input);
  }
};
WRITE_CLASS_ENCODER(multipart_absence_reply)

namespace method {

inline constexpr auto bucket_complete_multipart_absence =
  ClsMethod<RdWrTag, ClassId>("bucket_complete_multipart_absence");

inline constexpr auto bucket_list_multipart_candidates =
  ClsMethod<RdTag, ClassId>("bucket_list_multipart_candidates");
inline constexpr auto bucket_check_multipart_projection =
  ClsMethod<RdTag, ClassId>("bucket_check_multipart_projection");
inline constexpr auto bucket_get_multipart_admission =
  ClsMethod<RdTag, ClassId>("bucket_get_multipart_admission");
inline constexpr auto bucket_set_multipart_admission =
  ClsMethod<RdWrTag, ClassId>("bucket_set_multipart_admission");
inline constexpr auto bucket_seal_multipart_projection =
  ClsMethod<RdWrTag, ClassId>("bucket_seal_multipart_projection");
inline constexpr auto bucket_require_multipart_protocol =
  ClsMethod<RdWrTag, ClassId>("bucket_require_multipart_protocol");
inline constexpr auto bucket_require_multipart_listing =
  ClsMethod<RdWrTag, ClassId>("bucket_require_multipart_listing");
inline constexpr auto set_bucket_multipart_resharding =
  ClsMethod<RdWrTag, ClassId>("set_bucket_multipart_resharding");

} // namespace method

struct multipart_candidates_protocol final
  : ::cls::native_read_protocol<multipart_candidates_request, multipart_candidates_reply>
{
  static constexpr auto method = ::cls::rgw::method::bucket_list_multipart_candidates;
};
inline constexpr multipart_candidates_protocol multipart_candidates {};

struct multipart_projection_protocol final
  : ::cls::native_read_protocol<multipart_projection_request, multipart_projection_reply>
{
  static constexpr auto method = ::cls::rgw::method::bucket_check_multipart_projection;
};
inline constexpr multipart_projection_protocol multipart_projection {};

struct multipart_admission_protocol final
  : ::cls::native_read_protocol<multipart_admission_request, multipart_admission_record>
{
  static constexpr auto method = ::cls::rgw::method::bucket_get_multipart_admission;
};
inline constexpr multipart_admission_protocol multipart_admission {};

// Native writes validate ownership and install the requested state atomically.
// Return only the resulting revision: RETURNVEC payloads default to 64 bytes,
// while the durable owner can contain a full physical control-object identity.
struct multipart_admission_reply final
{
  std::uint64_t revision = 0;

  void encode(ceph::buffer::list& output) const { ceph::encode(revision, output); }
  void decode(ceph::buffer::list::const_iterator& input) {
    ceph::decode(revision, input);
    if (!input.end()) {
      throw ceph::buffer::malformed_input {"trailing multipart admission receipt"};
    }
  }
};

struct multipart_admission_transition_protocol final
  : ::cls::native_reply_protocol<multipart_admission_record, multipart_admission_reply>
{
  static constexpr auto method = ::cls::rgw::method::bucket_set_multipart_admission;
};
inline constexpr multipart_admission_transition_protocol multipart_admission_transition {};

struct multipart_projection_seal_protocol final
  : ::cls::native_reply_protocol<multipart_projection_seal_request, multipart_admission_reply>
{
  static constexpr auto method = ::cls::rgw::method::bucket_seal_multipart_projection;
};
inline constexpr multipart_projection_seal_protocol multipart_projection_seal {};

struct multipart_absence_protocol final
  : ::cls::native_reply_protocol<multipart_absence_request, multipart_absence_reply>
{
  static constexpr auto method = ::cls::rgw::method::bucket_complete_multipart_absence;
};
inline constexpr multipart_absence_protocol multipart_absence {};

} // namespace cls::rgw

#endif
