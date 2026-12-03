#pragma once

#include "IoOp.h"
#include "ObjectModel.h"
#include "common/io_exerciser/IoSequence.h"
#include "erasure-code/consistency/ConsistencyChecker.h"
#include "librados/AioCompletionImpl.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"

#include <map>
#include <optional>
#include <random>
#include <string_view>

namespace boost::asio { class io_context; }

/* Overview
 *
 * class RadosIo
 *   An IoExerciser. A simple RADOS client that generates I/Os
 *   from IoOps. Uses an ObjectModel to track the data stored
 *   in the object. Uses DataBuffer to create and validate
 *   data buffers. When there are not barrier I/Os this may
 *   issue multiple async I/Os in parallel.
 *
 */

namespace ceph {
namespace io_exerciser {
namespace data_generation {
class DataGenerator;
enum class GenerationType;
}

class RadosIo : public Model {
 protected:
  librados::Rados& rados;
  boost::asio::io_context& asio;
  std::unique_ptr<ObjectModel> om;
  std::unique_ptr<ceph::io_exerciser::data_generation::DataGenerator> db;
  ceph::io_exerciser::data_generation::GenerationType data_generation_type;
  std::unique_ptr<ceph::consistency::ConsistencyChecker> cc;
  std::string pool;
  int threads;
  ceph::mutex& lock;
  ceph::condition_variable& cond;
  librados::IoCtx io;
  int outstanding_io;
  std::mt19937_64 rng;
  int balanced_read_percentage;
  // True if CEPH_OSD_OP_SPARSE_READ returns real holes (replicated pools and
  // EC pools with optimizations, which get FLAG_SUPPORTS_SPARSE_READS). Legacy
  // EC pools turn a sparse read into a normal read and return one dense extent
  // that covers the whole range, clamped to the object size.
  bool sparse_read_returns_holes;

  void start_io();
  void finish_io();
  void wait_for_io(int count);

 public:
  RadosIo(librados::Rados& rados, boost::asio::io_context& asio,
          const std::string& pool, const std::string& primary_oid, const std::string& secondary_oid,
          uint64_t block_size, int seed, int threads, ceph::mutex& lock,
          ceph::condition_variable& cond, bool is_replicated_pool,
          bool ec_optimizations, int balanced_read_percentage,
          ceph::io_exerciser::data_generation::GenerationType data_generation_type,
          bool delete_objects = true);

  ~RadosIo();

  void allow_ec_overwrites(bool allow);
  void allow_ec_optimizations();

  // Keeps the per-sub-op buffers/output maps alive until the single async
  // callback for a COMPOSE op fires. Written-data bufferlists (for write/append/
  // create sub-ops) and read outputs (data + extent map for read/sparse_read/
  // mapext sub-ops) share one owner.
  struct ComposeSubState {
    SubOpKind kind;
    uint64_t offset = 0;
    uint64_t length = 0;
    ceph::bufferlist bufferlist;             // write data, or read/sparse data
    std::map<uint64_t, uint64_t> extent_map; // sparse_read / mapext output
    int prval = 0;                           // mapext output
    // sparse_read / mapext only: what the model expects, taken when the op is
    // issued (see snapshot_expected_extents). It must not be computed in the
    // completion callback. By then the main thread may have applied later ops
    // to the model, and on EC pools a write to a neighbouring block in the
    // same allocation unit changes the expected allocation of blocks in this
    // range. nullopt means the model knows nothing about the object, so
    // validation is skipped.
    std::optional<std::map<uint64_t, uint64_t>> expected_extent_map;
    // sparse_read / mapext only: end of the range (block units) after
    // clamping offset+length to the model's object size, as the OSD does.
    uint64_t expected_end = 0;
  };
  struct AsyncComposeInfo {
    std::vector<ComposeSubState> subops;
  };

  // Must be called with lock held
  bool readyForIoOp(IoOp& op);
  void applyIoOp(IoOp& op);

  // Block until all outstanding asynchronous I/O has drained.
  void wait_for_idle() override;

  bool issues_real_io() const override { return true; }

 private:
  // Identifies the op an asynchronous result belongs to: its description and
  // its position in the sequence. Captured when the op is issued, because by
  // the time the result arrives the main thread may have moved on to later
  // steps (or a later sequence).
  struct OpContext {
    std::string desc;
    int seq_id = -1;  // -1 if not running a sequence (interactive mode)
    int step = -1;
    Sequence sequence() const {
      return seq_id >= 0 ? static_cast<Sequence>(seq_id) : sequence_end();
    }
  };
  // Build the OpContext for an op being issued now, using the location set
  // by Model::set_op_location().
  OpContext make_op_context(const IoOp& op) const;
  // Text to append to a data-mismatch error pointing at the per-block
  // details in the log, if the data generator writes any.
  std::string_view miscompare_log_hint() const;

  // Record a runtime failure observed in an async completion callback (runs on
  // the asio io_thread) against the op described by op_ctx, and forward it to
  // Model::record_error. Must never throw.
  void record_io_error(const OpContext& op_ctx, const std::string& detail);

  // Pick the librados flags for a read: an explicit balanced_read wins,
  // otherwise balanced_read_percentage decides (consuming one rng() value).
  int choose_read_flags(std::optional<bool> balanced_read);

  // Append one compose sub-op to a librados operation. st must stay at a
  // stable address until the operation completes (it may be an output target).
  void add_subop(librados::ObjectWriteOperation& wop, const ComposeSubOp& s,
                 ComposeSubState& st);
  void add_subop(librados::ObjectReadOperation& rop, const ComposeSubOp& s,
                 ComposeSubState& st);
  // Validate the result of one completed read-family sub-op, recording any
  // mismatch against op_ctx. Runs on the asio thread; must never throw.
  // (st is non-const because DataGenerator::validate takes a non-const
  // bufferlist&.)
  void validate_subop(ComposeSubState& st, const OpContext& op_ctx);
  // Fill in st.expected_extent_map / st.expected_end from the current model
  // state for sparse_read and mapext sub-ops. Called on the main thread when
  // the op is issued (after ObjectModel::applyIoOp). Does nothing for other
  // sub-op kinds.
  void snapshot_expected_extents(ComposeSubState& st);
  // The model's allocated extents (in bytes) that overlap the block range
  // [start, end), clamped to that range.
  std::map<uint64_t, uint64_t> expected_extents_in_range(uint64_t start,
                                                         uint64_t end) const;
  // Compare an extent map returned by the OSD with the expected one. On a
  // mismatch, log a diff and record an error naming `what`. Returns true if
  // they match. Must never throw.
  bool check_extent_map(std::string_view what, uint64_t off_bytes,
                        uint64_t len_bytes,
                        const std::map<uint64_t, uint64_t>& actual,
                        const std::map<uint64_t, uint64_t>& expected,
                        const OpContext& op_ctx);
  // Check a mapext result against the snapshot of the model's extent map.
  // Runs on the asio thread; must never throw.
  void validate_mapext(const ComposeSubState& st, const OpContext& op_ctx);
  // Check a sparse_read result: its extent map against the model snapshot,
  // the extents are in order, do not overlap, are block aligned, stay inside
  // the clamped range and add up to the length of the returned data, each
  // extent's data matches the model, and every gap (hole) is zero in the
  // model. Runs on the asio thread; must never throw.
  void validate_sparse_read(ComposeSubState& st, const OpContext& op_ctx);

  void applyComposeReadOp(ComposeReadOp& op, const OpContext& op_ctx);
  void applyComposeWriteOp(ComposeWriteOp& op, const OpContext& op_ctx);
  void applyInjectOp(IoOp& op);
};
}  // namespace io_exerciser
}  // namespace ceph
