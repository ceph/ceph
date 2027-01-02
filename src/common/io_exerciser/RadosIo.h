#pragma once

#include "ObjectModel.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/json/OSDStructures.h"
#include "erasure-code/consistency/ConsistencyChecker.h"
#include "librados/AioCompletionImpl.h"
#include "common/ceph_mutex.h"

#include <map>
#include <optional>
#include <random>
#include <tuple>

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

  template <int N>
  class AsyncOpInfo {
   public:
    std::array<ceph::bufferlist, N> bufferlist;
    std::array<uint64_t, N> offset;
    std::array<uint64_t, N> length;

    AsyncOpInfo(const std::array<uint64_t, N>& offset = {},
                const std::array<uint64_t, N>& length = {});
    ~AsyncOpInfo() = default;
  };

  // Must be called with lock held
  bool readyForIoOp(IoOp& op);
  void applyIoOp(IoOp& op);

 private:
  // An error inject lives only in the memory of the OSD it was sent to
  struct InjectedError {
    int osd;
    epoch_t epoch;
    std::string pgid;
    // The primary drops a sub-write only to a shard another OSD holds
    bool shard_on_other_osd;
  };
  using InjectKey = std::tuple<bool, int, int>;  // write, type, shard
  std::map<InjectKey, InjectedError> injected_errors;
  std::optional<InjectKey> last_write_inject;

  void applyReadWriteOp(IoOp& op);
  void applyTruncateWriteOp(IoOp& op);
  void applyWriteTruncateOp(IoOp& op);
  void applyInjectOp(IoOp& op);
  ceph::messaging::osd::OSDMapReply get_osd_map();
  template <typename S>
  void inject_error(const InjectKey& key, S& request);
  template <typename S>
  void clear_error(const InjectKey& key, S& request);
  void check_unfailed_write(const IoOp& op);
  void check_failed_read(const IoOp& op, int r);
  bool pg_clean_for_read_inject(int shard);
  std::optional<ceph::messaging::osd::PGQueryReply> query_pg(
      const std::string& pgid);
};
}  // namespace io_exerciser
}  // namespace ceph
