#pragma once

#include "IoOp.h"
#include "ObjectModel.h"
#include "common/io_exerciser/IoSequence.h"
#include "erasure-code/consistency/ConsistencyChecker.h"
#include "librados/AioCompletionImpl.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"

#include <optional>
#include <random>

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
  std::unique_ptr<ceph::consistency::ConsistencyChecker> cc;
  std::string pool;
  int threads;
  ceph::mutex& lock;
  ceph::condition_variable& cond;
  librados::IoCtx io;
  int outstanding_io;
  std::shared_ptr<ceph::io_exerciser::IoSequence> seq;
  std::mt19937_64 rng;
  int balanced_read_percentage;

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
          std::shared_ptr<ceph::io_exerciser::IoSequence> seq = nullptr, bool delete_objects = true);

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
  // Record a runtime failure observed in an async completion callback (runs on
  // the asio io_thread). Fills in the current object / sequence location and
  // forwards to Model::record_error. Must never throw.
  void record_io_error(const std::string& op_desc, const std::string& detail);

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
  // mismatch against op_desc. Runs on the asio thread; must never throw.
  // (st is non-const because DataGenerator::validate takes a non-const
  // bufferlist&.)
  void validate_subop(ComposeSubState& st, const std::string& op_desc);
  // Check a mapext result (offset/length in block units) against the model's
  // expected extent map, clamped to the queried range. Runs on the asio
  // thread; must never throw.
  void validate_mapext(uint64_t offset, uint64_t length,
                       const std::map<uint64_t, uint64_t>& actual_map,
                       int prval, const std::string& op_desc);

  void applyComposeReadOp(ComposeReadOp& op, const std::string& op_desc);
  void applyComposeWriteOp(ComposeWriteOp& op, const std::string& op_desc);
  void applyInjectOp(IoOp& op);
};
}  // namespace io_exerciser
}  // namespace ceph
