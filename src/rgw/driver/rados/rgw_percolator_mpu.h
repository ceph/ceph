// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_RGW_PERCOLATOR_MPU_H
#define CEPH_RGW_PERCOLATOR_MPU_H

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "include/buffer.h"
#include "include/encoding.h"
#include "rados/librados_percolator.hpp"
#include "rgw_cksum.h"
#include "rgw_sal.h"

class CephContext;

namespace rgw::percolator {

// Atomic Multipart Upload (MPU) state machine:
//   ABSENT / OPEN -> COMPLETING -> COMPLETED
//   COMPLETING    -> OPEN       (ONLY on definite pre-write / precondition rejection)
//   ABSENT / OPEN -> ABORTED
//
// Terminal states COMPLETED and ABORTED are mutually exclusive and irreversible.
// COMPLETING durably fences AbortMultipartUpload and Lifecycle
// AbortIncompleteMultipartUpload before the target head object is written, and
// records the unique completion intent (tag, version_id, etag, selected part
// prefixes) so crash retries can verify the exact target head and recover
// forward to COMPLETED without ever creating duplicate versions or GCing live parts.
enum class MpuState : uint8_t {
  UNKNOWN = 0,
  OPEN = 1,
  COMPLETING = 2,
  COMPLETED = 3,
  ABORTED = 4,
};

std::string mpu_state_to_str(MpuState s);
MpuState mpu_state_from_str(std::string_view s);

// Percolator RADOS object ID helpers for S3 MPU state and object markers.
// Keys exceeding 512 bytes (or containing NUL) are deterministically hashed with
// SHA-256 to stay safely within OSD object name limits.
std::string s3_mpu_oid(const std::string& bucket_id,
                       const std::string& upload_id);
std::string s3_obj_oid(const std::string& bucket_id,
                       const std::string& oid);

struct MpuStateRecord {
  uint8_t state = static_cast<uint8_t>(MpuState::UNKNOWN);
  std::string bucket_id;
  std::string upload_id;
  std::string oid;
  std::string tag;           // RGW_ATTR_ID_TAG / RGW_ATTR_TAIL_TAG written on head
  std::string version_id;    // "" for unversioned, "null" or instance ID for versioned
  std::string etag;          // final multipart ETag ("<md5>-<nparts>")
  uint64_t size = 0;         // final object size (ofs)
  uint64_t accounted_size = 0;
  uint64_t created_ts = 0;
  uint64_t completing_ts = 0;
  uint64_t completed_ts = 0;
  bool head_canceled = false; // true when write_meta() returned 0 with meta.canceled == true
  std::optional<rgw::cksum::Cksum> cksum;

  // Compact representation of the exact part manifest prefixes selected by this
  // completion, used to reconstruct processed_prefixes safely on recovery so
  // cleanup_orphaned_parts() never touches committed parts.
  std::string default_part_prefix;
  std::vector<uint32_t> part_nums;
  std::map<uint32_t, std::string> override_part_prefixes;

  MpuState get_state() const { return static_cast<MpuState>(state); }
  void set_state(MpuState s) { state = static_cast<uint8_t>(s); }

  void populate_selected_prefixes(
      const rgw::sal::MultipartUpload::prefix_map_t& prefixes,
      const std::string& default_prefix);

  void extract_selected_prefixes(
      rgw::sal::MultipartUpload::prefix_map_t& out_prefixes) const;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(state, bl);
    encode(bucket_id, bl);
    encode(upload_id, bl);
    encode(oid, bl);
    encode(tag, bl);
    encode(version_id, bl);
    encode(etag, bl);
    encode(size, bl);
    encode(accounted_size, bl);
    encode(created_ts, bl);
    encode(completing_ts, bl);
    encode(completed_ts, bl);
    encode(head_canceled, bl);
    const bool has_cksum = cksum.has_value();
    encode(has_cksum, bl);
    if (has_cksum) {
      cksum->encode(bl);
    }
    encode(default_part_prefix, bl);
    encode(part_nums, bl);
    encode(override_part_prefixes, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(state, bl);
    decode(bucket_id, bl);
    decode(upload_id, bl);
    decode(oid, bl);
    decode(tag, bl);
    decode(version_id, bl);
    decode(etag, bl);
    decode(size, bl);
    decode(accounted_size, bl);
    decode(created_ts, bl);
    decode(completing_ts, bl);
    decode(completed_ts, bl);
    decode(head_canceled, bl);
    bool has_cksum = false;
    decode(has_cksum, bl);
    if (has_cksum) {
      rgw::cksum::Cksum c;
      c.decode(bl);
      cksum = std::move(c);
    } else {
      cksum.reset();
    }
    decode(default_part_prefix, bl);
    decode(part_nums, bl);
    decode(override_part_prefixes, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(MpuStateRecord)

// Completed head object marker stored atomically under perc.s3.obj.<bucket_id>.<oid>
// in the same multi-RADOS Percolator transaction as perc.s3.mpu.<bucket_id>.<upload_id>
// -> COMPLETED.
struct S3ObjMarkerRecord {
  bool exists = false;
  std::string upload_id;
  std::string tag;
  std::string version_id;
  std::string etag;
  uint64_t size = 0;
  uint64_t completed_ts = 0;

  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(exists, bl);
    encode(upload_id, bl);
    encode(tag, bl);
    encode(version_id, bl);
    encode(etag, bl);
    encode(size, bl);
    encode(completed_ts, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(exists, bl);
    decode(upload_id, bl);
    decode(tag, bl);
    decode(version_id, bl);
    decode(etag, bl);
    decode(size, bl);
    decode(completed_ts, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(S3ObjMarkerRecord)

// Per-RGWRados coordinator wrapping librados-percolator for RGW Multipart Upload
// state transitions. Thread-safe across concurrent Beast worker coroutines/threads.
class MpuCoordinator {
 public:
  MpuCoordinator(librados::Rados* rados,
                 std::string pool,
                 rados::percolator::ClientConfig cfg);
  ~MpuCoordinator() = default;

  MpuCoordinator(const MpuCoordinator&) = delete;
  MpuCoordinator& operator=(const MpuCoordinator&) = delete;

  const std::string& pool() const { return pool_; }
  const rados::percolator::ClientConfig& config() const { return cfg_; }
  rados::percolator::Client* client() const { return client_.get(); }

  // Read-only linearizable snapshot (uses librados-tso alloc_read_ts()).
  int get_state(const std::string& bucket_id,
                const std::string& upload_id,
                MpuStateRecord& out_rec,
                bool& out_found);

  // Read-only linearizable snapshot of perc.s3.obj.<bucket_id>.<oid>.
  int get_obj_marker(const std::string& bucket_id,
                     const std::string& oid,
                     const std::string& version_id,
                     S3ObjMarkerRecord& out_rec,
                     bool& out_found);

  // Atomically initialize perc.s3.mpu.<bucket_id>.<upload_id> ABSENT -> OPEN.
  // Returns -EEXIST if upload_id already exists in COMPLETING/COMPLETED/ABORTED.
  int init(const std::string& bucket_id,
           const std::string& upload_id,
           const std::string& oid);

  // Best-effort cleanup of an OPEN record if .meta creation failed in init().
  int abort_unused(const std::string& bucket_id,
                   const std::string& upload_id);

  // Atomically guard BEFORE exposing the completed head object:
  //   ABSENT / OPEN -> COMPLETING(intent)
  // Returns:
  //   0                   : transitioned to COMPLETING (Abort/LC are now blocked)
  //   -ERR_NO_SUCH_UPLOAD : already ABORTED (caller MUST NOT write head)
  //   -EALREADY           : already COMPLETED (out_existing populated for idempotency)
  //   -EBUSY              : already COMPLETING from an earlier attempt (out_existing
  //                         populated so caller can probe target head for forward recovery)
  //   < 0                 : transport/TSO/Percolator error (mapped to
  //                         -ERR_SERVICE_UNAVAILABLE when unavailable; caller MUST NOT proceed)
  int begin_complete(const MpuStateRecord& intent,
                     MpuStateRecord& out_existing);

  // Revert COMPLETING -> OPEN ONLY when a definite pre-write or precondition
  // rejection proved RADOS head was never mutated, and ONLY if cur.tag == tag.
  int revert_completing(const std::string& bucket_id,
                        const std::string& upload_id,
                        const std::string& tag);

  // Atomically finalize COMPLETING(tag) -> COMPLETED.
  // When write_obj_marker is true, atomically writes perc.s3.obj.<bucket_id>.<oid>
  // in the SAME multi-object Percolator transaction (TiKV Async Commit / 2PC).
  // Returns:
  //   0                   : atomically committed COMPLETED (+ object marker if requested)
  //   -ERR_NO_SUCH_UPLOAD : already ABORTED
  //   -EALREADY           : already COMPLETED (out_existing populated)
  //   -EBUSY              : state is COMPLETING with a different tag (out_existing populated)
  //   < 0                 : transport/TSO/Percolator error
  int transition_complete(const MpuStateRecord& completed_rec,
                          bool write_obj_marker,
                          MpuStateRecord& out_existing);

  // Atomically transition ABSENT / OPEN -> ABORTED.
  // Returns:
  //   0                   : atomically committed ABORTED (caller may safely GC parts & .meta)
  //   -EALREADY           : already COMPLETED (out_existing populated; MUST NOT GC parts!)
  //   -ERR_NO_SUCH_UPLOAD : already ABORTED (out_existing populated)
  //   -EBUSY              : currently COMPLETING (out_existing populated; MUST NOT GC parts!)
  //   < 0                 : transport/TSO/Percolator error (MUST NOT GC parts!)
  int transition_abort(const std::string& bucket_id,
                       const std::string& upload_id,
                       const std::string& oid,
                       MpuStateRecord& out_existing);

 private:
  std::string pool_;
  rados::percolator::ClientConfig cfg_;
  std::unique_ptr<rados::percolator::Client> client_;
};

} // namespace rgw::percolator

#endif // CEPH_RGW_PERCOLATOR_MPU_H
