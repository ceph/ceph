#include "RadosIo.h"

#include <fmt/format.h>
#include <json_spirit/json_spirit.h>

#include <ranges>

#include "DataGenerator.h"
#include "IoOp.h"
#include "common/ceph_json.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/json/OSDStructures.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "crush/crush.h"
#include "librados/librados_asio.h"

#include <boost/asio/io_context.hpp>

#include <algorithm>
#include <chrono>
#include <thread>
#include <utility>

#define dout_subsys ceph_subsys_rados
#define dout_context g_ceph_context

using RadosIo = ceph::io_exerciser::RadosIo;
using ConsistencyChecker = ceph::consistency::ConsistencyChecker;

using GenerationType = ceph::io_exerciser::data_generation::GenerationType;

namespace {
template <typename S>
int send_osd_command(int osd, S& s, librados::Rados& rados, const char* name,
                     ceph::buffer::list&& inbl, ceph::buffer::list* outbl,
                     Formatter* f) {
  encode_json(name, s, f);

  std::ostringstream oss;
  f->flush(oss);
  int rc = rados.osd_command(osd, oss.str(), std::move(inbl), outbl, nullptr);
  return rc;
}

template <typename S>
int send_mon_command(S& s, librados::Rados& rados, const char* name,
                     ceph::buffer::list&& inbl, ceph::buffer::list* outbl,
                     Formatter* f) {
  encode_json(name, s, f);

  std::ostringstream oss;
  f->flush(oss);
  int rc = rados.mon_command(oss.str(), std::move(inbl), outbl, nullptr);
  return rc;
}
}  // namespace

RadosIo::RadosIo(librados::Rados& rados, boost::asio::io_context& asio,
                 const std::string& pool, const std::string& primary_oid, const std::string& secondary_oid,
                 uint64_t block_size, int seed, int threads, ceph::mutex& lock,
                 ceph::condition_variable& cond, bool is_replicated_pool,
                 bool ec_optimizations, int balanced_read_percentage,
                 GenerationType data_generation_type,
                 std::shared_ptr<ceph::io_exerciser::IoSequence> seq, bool delete_objects)
    : Model(primary_oid, secondary_oid, block_size, delete_objects),
      rados(rados),
      asio(asio),
      om(std::make_unique<ObjectModel>(primary_oid, secondary_oid, block_size, seed, delete_objects)),
      db(data_generation::DataGenerator::create_generator(
          data_generation_type, *om)),
      pool(pool),
      threads(threads),
      lock(lock),
      cond(cond),
      outstanding_io(0),
      seq(seq),
      rng(seed),
      balanced_read_percentage(balanced_read_percentage) {
  int rc;
  rc = rados.ioctx_create(pool.c_str(), io);
  ceph_assert(rc == 0);
  io.set_no_version_on_read(true);
  if (!is_replicated_pool) {
    cc = std::make_unique<ConsistencyChecker>(rados, asio, pool);
  }
}

RadosIo::~RadosIo() {}

void RadosIo::start_io() {
  std::lock_guard l(lock);
  outstanding_io++;
}

void RadosIo::finish_io() {
  std::lock_guard l(lock);
  ceph_assert(outstanding_io > 0);
  outstanding_io--;
  cond.notify_all();
}

void RadosIo::wait_for_io(int count) {
  std::unique_lock l(lock);
  while (outstanding_io > count) {
    cond.wait(l);
  }
}

template <int N>
RadosIo::AsyncOpInfo<N>::AsyncOpInfo(const std::array<uint64_t, N>& offset,
                                     const std::array<uint64_t, N>& length)
    : offset(offset), length(length) {}

bool RadosIo::readyForIoOp(IoOp& op) {
  ceph_assert(
      ceph_mutex_is_locked_by_me(lock));  // Must be called with lock held
  if (!om->readyForIoOp(op)) {
    return false;
  }

  switch (op.getOpType()) {
    case OpType::Done:
    case OpType::Barrier:
      return outstanding_io == 0;
    default:
      return outstanding_io < threads;
  }
}

void RadosIo::applyIoOp(IoOp& op) {
  om->applyIoOp(op);

  // If there are thread concurrent I/Os in flight then wait for
  // at least one I/O to complete
  wait_for_io(threads - 1);

  switch (op.getOpType()) {
    case OpType::Done:
      [[fallthrough]];
    case OpType::Barrier:
      // Wait for all outstanding I/O to complete
      wait_for_io(0);
      break;

    case OpType::Swap:
      swap_primary_secondary_oid();
      break;

    case OpType::Create: {
      start_io();
      uint64_t opSize = static_cast<CreateOp&>(op).size;
      std::shared_ptr<AsyncOpInfo<1>> op_info =
          std::make_shared<AsyncOpInfo<1>>(std::array<uint64_t, 1>{0},
                                           std::array<uint64_t, 1>{opSize});
      op_info->bufferlist[0] = db->generate_data(0, opSize);
      librados::ObjectWriteOperation wop;
      wop.write_full(op_info->bufferlist[0]);
      auto create_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid,
                              std::move(wop), 0, nullptr, create_cb);
      break;
    }

    case OpType::Truncate: {
      start_io();
      uint64_t opSize = static_cast<TruncateOp&>(op).size;
      auto op_info = std::make_shared<AsyncOpInfo<0>>();
      librados::ObjectWriteOperation wop;
      wop.truncate(opSize * block_size);
      auto truncate_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid, std::move(wop), 0,
                              nullptr, truncate_cb);
      break;
    }

    case OpType::Remove: {
      if (!delete_objects) {
        const std::string new_primary_oid = primary_oid_base + "_" + std::to_string(++num_objects);
        set_primary_oid(new_primary_oid);
        break;
      }
      start_io();
      auto op_info = std::make_shared<AsyncOpInfo<0>>();
      librados::ObjectWriteOperation wop;
      wop.remove();
      auto remove_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid,
                              std::move(wop), 0, nullptr, remove_cb);
      break;
    }

    case OpType::Consistency: {
      start_io();
      ceph_assert(cc);
      bool is_consistent =
        cc->single_read_and_check_consistency(primary_oid, block_size, 0, 0);
      if (!is_consistent) {
        std::stringstream strstream;
        cc->print_results(strstream);
        std::cerr << strstream.str() << std::endl;
      }
      ceph_assert(is_consistent);
      finish_io();
      break;
    }

    case OpType::Copy: {
      start_io();
      auto op_info = std::make_shared<AsyncOpInfo<0>>();
      librados::ObjectWriteOperation wop;
      wop.copy_from(primary_oid.c_str(), io, io.get_last_version(), 0);
      auto write_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, secondary_oid,
                              std::move(wop), 0, nullptr, write_cb);
      break;
    }

    case OpType::Read:
      [[fallthrough]];
    case OpType::Read2:
      [[fallthrough]];
    case OpType::Read3:
      [[fallthrough]];
    case OpType::SparseRead:
      [[fallthrough]];
    case OpType::Write:
      [[fallthrough]];
    case OpType::Write2:
      [[fallthrough]];
    case OpType::Write3:
      [[fallthrough]];
    case OpType::Append:
      [[fallthrough]];
    case OpType::FailedWrite:
      [[fallthrough]];
    case OpType::FailedWrite2:
      [[fallthrough]];
    case OpType::FailedWrite3:
      applyReadWriteOp(op);
      break;
    case OpType::TruncateWrite:
      [[fallthrough]];
    case OpType::TruncateWrite2:
      [[fallthrough]];
    case OpType::TruncateWrite3:
      applyTruncateWriteOp(op);
      break;
    case OpType::WriteTruncate:
      [[fallthrough]];
    case OpType::WriteTruncate2:
      [[fallthrough]];
    case OpType::FailedWriteTruncate:
      [[fallthrough]];
    case OpType::FailedWriteTruncate2:
      applyWriteTruncateOp(op);
      break;
    case OpType::InjectReadError:
      [[fallthrough]];
    case OpType::InjectWriteError:
      [[fallthrough]];
    case OpType::ClearReadErrorInject:
      [[fallthrough]];
    case OpType::ClearWriteErrorInject:
      applyInjectOp(op);
      break;
    default:
      ceph_abort_msg("Unrecognised Op");
      break;
  }
}

void RadosIo::applyReadWriteOp(IoOp& op) {
  auto applyReadOp = [this]<OpType opType, int N>(
                         ReadWriteOp<opType, N> readOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(readOp.offset, readOp.length);

    librados::ObjectReadOperation rop;
    for (int i = 0; i < N; i++) {
      rop.read(readOp.offset[i] * block_size,
               readOp.length[i] * block_size, &op_info->bufferlist[i],
               nullptr);
    }
    auto read_cb = [this, op_info, readOp](boost::system::error_code ec,
                                           version_t ver, bufferlist bl) {
      int r = -ec.value();
      while (r != 0) {
        check_failed_read(readOp, r);
        librados::ObjectReadOperation retry;
        for (int i = 0; i < N; i++) {
          op_info->bufferlist[i].clear();
          retry.read(op_info->offset[i] * block_size,
                     op_info->length[i] * block_size, &op_info->bufferlist[i],
                     nullptr);
        }
        r = io.operate(primary_oid, &retry, nullptr);
      }
      for (int i = 0; i < N; i++) {
        ceph_assert(db->validate(op_info->bufferlist[i], op_info->offset[i],
                                 op_info->length[i], pool,
                                 seq ? seq->get_id() : Sequence::SEQUENCE_END,
                                 seq ? seq->get_step() : -1));
      }
      finish_io();
    };

    int flags = 0;
    if (readOp.balanced_read.has_value()) {
      if (*readOp.balanced_read) {
        flags = librados::OPERATION_BALANCE_READS;
      }
      // Else: keep flags == 0
    } else {
      ceph_assert(balanced_read_percentage >= 0);
      ceph_assert(balanced_read_percentage <= 100);
      uint64_t range = 100;
      uint64_t rand_value = rng();
      int index = rand_value % range;
      if (index < balanced_read_percentage) {
        flags = librados::OPERATION_BALANCE_READS;
      }
    }
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(rop), flags, nullptr, read_cb);
    num_io++;
  };

  auto applyWriteOp = [this]<OpType opType, int N>(
                          ReadWriteOp<opType, N> writeOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(writeOp.offset, writeOp.length);
    librados::ObjectWriteOperation wop;
    for (int i = 0; i < N; i++) {
      op_info->bufferlist[i] =
          db->generate_data(writeOp.offset[i], writeOp.length[i]);
      wop.write(writeOp.offset[i] * block_size,
                op_info->bufferlist[i]);
    }
    auto write_cb = [this](boost::system::error_code ec, version_t ver) {
      ceph_assert(ec == boost::system::errc::success);
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  auto applyFailedWriteOp = [this]<OpType opType, int N>(
                                ReadWriteOp<opType, N> writeOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(writeOp.offset, writeOp.length);
    librados::ObjectWriteOperation wop;
    for (int i = 0; i < N; i++) {
      op_info->bufferlist[i] =
          db->generate_data(writeOp.offset[i], writeOp.length[i]);
      wop.write(writeOp.offset[i] * block_size,
                op_info->bufferlist[i]);
    }
    auto write_cb = [this, writeOp](boost::system::error_code ec,
                                    version_t ver) {
      if (ec == boost::system::errc::success) {
        check_unfailed_write(writeOp);
      }
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::Read: {
      start_io();
      SingleReadOp& readOp = static_cast<SingleReadOp&>(op);
      applyReadOp(readOp);
      break;
    }
    case OpType::Read2: {
      start_io();
      DoubleReadOp& readOp = static_cast<DoubleReadOp&>(op);
      applyReadOp(readOp);
      break;
    }
    case OpType::Read3: {
      start_io();
      TripleReadOp& readOp = static_cast<TripleReadOp&>(op);
      applyReadOp(readOp);
      break;
    }
    case OpType::SparseRead: {
      // Issues CEPH_OSD_OP_SPARSE_READ — the only client op that routes to
      // PrimaryLogPG::do_sparse_read(). Used to exercise the rep_repair path.
      start_io();
      SingleSparseReadOp& sparseOp = static_cast<SingleSparseReadOp&>(op);
      auto op_info = std::make_shared<AsyncOpInfo<1>>(sparseOp.offset,
                                                      sparseOp.length);
      librados::ObjectReadOperation rop;
      auto extents = std::make_shared<std::map<uint64_t, uint64_t>>();
      rop.sparse_read(sparseOp.offset[0] * block_size,
                      sparseOp.length[0] * block_size,
                      extents.get(),
                      &op_info->bufferlist[0],
                      nullptr);
      int flags = 0;
      if (sparseOp.balanced_read.has_value() && *sparseOp.balanced_read) {
        flags = librados::OPERATION_BALANCE_READS;
      } else if (!sparseOp.balanced_read.has_value()) {
        // Honour balanced_read_percentage just like normal reads
        uint64_t rand_value = rng();
        if ((int)(rand_value % 100) < balanced_read_percentage) {
          flags = librados::OPERATION_BALANCE_READS;
        }
      }
      auto sparse_read_cb = [this, extents, op_info](boost::system::error_code ec,
                                                     version_t ver, bufferlist bl) {
        // The call must succeed (or return EIO/EAGAIN after fix).
        // A crash on the OSD side would be visible as a connection error.
        ceph_assert(ec == boost::system::errc::success ||
                    ec == boost::system::errc::io_error ||
                    ec.value() == EAGAIN);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid,
                              std::move(rop), flags, nullptr, sparse_read_cb);
      num_io++;
      break;
    }
    case OpType::Write: {
      start_io();
      SingleWriteOp& writeOp = static_cast<SingleWriteOp&>(op);
      applyWriteOp(writeOp);
      break;
    }
    case OpType::Write2: {
      start_io();
      DoubleWriteOp& writeOp = static_cast<DoubleWriteOp&>(op);
      applyWriteOp(writeOp);
      break;
    }
    case OpType::Write3: {
      start_io();
      TripleWriteOp& writeOp = static_cast<TripleWriteOp&>(op);
      applyWriteOp(writeOp);
      break;
    }

    case OpType::Append: {
      start_io();
      SingleAppendOp& appendOp = static_cast<SingleAppendOp&>(op);
      applyWriteOp(appendOp);
      break;
    }

    case OpType::FailedWrite: {
      start_io();
      SingleFailedWriteOp& writeOp = static_cast<SingleFailedWriteOp&>(op);
      applyFailedWriteOp(writeOp);
      break;
    }
    case OpType::FailedWrite2: {
      start_io();
      DoubleFailedWriteOp& writeOp = static_cast<DoubleFailedWriteOp&>(op);
      applyFailedWriteOp(writeOp);
      break;
    }
    case OpType::FailedWrite3: {
      start_io();
      TripleFailedWriteOp& writeOp = static_cast<TripleFailedWriteOp&>(op);
      applyFailedWriteOp(writeOp);
      break;
    }

    default:
      ceph_abort_msg(
          fmt::format("Unsupported Read/Write operation ({})", op.getOpType()));
      break;
  }
}

void RadosIo::applyTruncateWriteOp(IoOp& op) {
  auto applyTruncateWriteOp = [this]<OpType opType, int N>(
                                  TruncateWriteOp<opType, N> truncWriteOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(truncWriteOp.offset, truncWriteOp.length);
    librados::ObjectWriteOperation wop;
    
    // First, add the truncate operation
    wop.truncate(truncWriteOp.size * block_size);
    
    // Then, add the write operations
    for (int i = 0; i < N; i++) {
      op_info->bufferlist[i] =
          db->generate_data(truncWriteOp.offset[i], truncWriteOp.length[i]);
      wop.write(truncWriteOp.offset[i] * block_size,
                op_info->bufferlist[i]);
    }
    
    auto write_cb = [this](boost::system::error_code ec, version_t ver) {
      ceph_assert(ec == boost::system::errc::success);
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::TruncateWrite: {
      start_io();
      SingleTruncateWriteOp& truncWriteOp = static_cast<SingleTruncateWriteOp&>(op);
      applyTruncateWriteOp(truncWriteOp);
      break;
    }
    case OpType::TruncateWrite2: {
      start_io();
      DoubleTruncateWriteOp& truncWriteOp = static_cast<DoubleTruncateWriteOp&>(op);
      applyTruncateWriteOp(truncWriteOp);
      break;
    }
    case OpType::TruncateWrite3: {
      start_io();
      TripleTruncateWriteOp& truncWriteOp = static_cast<TripleTruncateWriteOp&>(op);
      applyTruncateWriteOp(truncWriteOp);
      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported TruncateWrite operation ({})", op.getOpType()));
      break;
  }
}

void RadosIo::applyWriteTruncateOp(IoOp& op) {
  auto applyWriteTruncateOp = [this]<OpType opType, int N>(
                                  WriteTruncateOp<opType, N> writeTruncOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<1>>(std::array<uint64_t, 1>{writeTruncOp.offset},
                                         std::array<uint64_t, 1>{writeTruncOp.length});
    librados::ObjectWriteOperation wop;

    // First, add the write operation
    op_info->bufferlist[0] =
        db->generate_data(writeTruncOp.offset, writeTruncOp.length);
    wop.write(writeTruncOp.offset * block_size,
              op_info->bufferlist[0]);

    // Then, add the truncate operations
    for (int i = 0; i < N; i++) {
      wop.truncate(writeTruncOp.size[i] * block_size);
    }

    auto write_cb = [this, writeTruncOp](boost::system::error_code ec,
                                         version_t ver) {
      if constexpr (opType == OpType::FailedWriteTruncate ||
                    opType == OpType::FailedWriteTruncate2) {
        if (ec == boost::system::errc::success) {
          check_unfailed_write(writeTruncOp);
        }
      } else {
        ceph_assert(ec == boost::system::errc::success);
      }
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::WriteTruncate: {
      start_io();
      SingleWriteTruncateOp& writeTruncOp = static_cast<SingleWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    case OpType::WriteTruncate2: {
      start_io();
      DoubleWriteTruncateOp& writeTruncOp = static_cast<DoubleWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    case OpType::FailedWriteTruncate: {
      start_io();
      SingleFailedWriteTruncateOp& writeTruncOp = static_cast<SingleFailedWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    case OpType::FailedWriteTruncate2: {
      start_io();
      DoubleFailedWriteTruncateOp& writeTruncOp = static_cast<DoubleFailedWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported WriteTruncate operation ({})", op.getOpType()));
      break;
  }
}

ceph::messaging::osd::OSDMapReply RadosIo::get_osd_map() {
  bufferlist osdmap_outbl;
  auto formatter = std::make_unique<JSONFormatter>(false);
  ceph::messaging::osd::OSDMapRequest osdMapRequest{pool, get_primary_oid(), ""};
  int rc = send_mon_command(osdMapRequest, rados, "OSDMapRequest", {},
                            &osdmap_outbl, formatter.get());
  ceph_assert(rc == 0);

  JSONParser p;
  bool success = p.parse(osdmap_outbl.c_str(), osdmap_outbl.length());
  ceph_assert(success);

  ceph::messaging::osd::OSDMapReply reply;
  reply.decode_json(&p);
  return reply;
}

// nullopt when a split or merge has moved the object out of pgid
std::optional<ceph::messaging::osd::PGQueryReply> RadosIo::query_pg(
    const std::string& pgid) {
  for (int attempt = 1; attempt <= 60; attempt++) {
    if (get_osd_map().pgid != pgid) {
      return std::nullopt;
    }
    bufferlist outbl;
    auto formatter = std::make_unique<JSONFormatter>(false);
    ceph::messaging::osd::PGQueryRequest request{pgid};
    encode_json("PGQueryRequest", request, formatter.get());
    std::ostringstream oss;
    formatter->flush(oss);
    int rc = rados.pg_command(pgid.c_str(), oss.str(), {}, &outbl, nullptr);
    if (rc == 0) {
      JSONParser p;
      bool success = p.parse(outbl.c_str(), outbl.length());
      ceph_assert(success);
      ceph::messaging::osd::PGQueryReply reply;
      reply.decode_json(&p);
      return reply;
    }
    dout(0) << "pg " << pgid << " query failed: " << cpp_strerror(rc)
            << dendl;
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }
  return ceph::messaging::osd::PGQueryReply{"unknown", 0};
}

template <typename S>
void RadosIo::inject_error(const InjectKey& key, S& request) {
  auto [write, type, shard] = key;
  for (int attempt = 1;; attempt++) {
    auto map = get_osd_map();
    bufferlist outbl;
    auto formatter = std::make_unique<JSONFormatter>(false);
    int rc = send_osd_command(map.acting_primary, request, rados,
                              "InjectECErrorRequest", {}, &outbl,
                              formatter.get());
    if (rc == 0) {
      int shard_osd = std::cmp_less(shard, map.acting.size())
                          ? map.acting[shard]
                          : CRUSH_ITEM_NONE;
      injected_errors[key] = {
          map.acting_primary, map.epoch, map.pgid,
          shard_osd != map.acting_primary && shard_osd != CRUSH_ITEM_NONE};
      if (write) {
        last_write_inject = key;
      }
      // The inject went to the primary of the monitor's map, which can be
      // newer than the map the objecter sends the next ops with
      rc = rados.wait_for_latest_osdmap();
      ceph_assert(rc == 0);
      return;
    }
    if (attempt == 60) {
      ceph_abort_msg(fmt::format("error inject to osd.{} failed: {}",
                                 map.acting_primary, cpp_strerror(rc)));
    }
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }
}

template <typename S>
void RadosIo::clear_error(const InjectKey& key, S& request) {
  auto it = injected_errors.find(key);
  for (int attempt = 1;; attempt++) {
    int osd = it != injected_errors.end() ? it->second.osd
                                          : get_osd_map().acting_primary;
    bufferlist outbl;
    auto formatter = std::make_unique<JSONFormatter>(false);
    int rc = send_osd_command(osd, request, rados, "InjectECClearErrorRequest",
                              {}, &outbl, formatter.get());
    if (rc == 0) {
      break;
    }
    if (attempt == 60) {
      // An inject does not survive a restart
      dout(0) << "clearing the error inject on osd." << osd
              << " failed: " << cpp_strerror(rc) << dendl;
      break;
    }
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }
  if (it != injected_errors.end()) {
    injected_errors.erase(it);
  }
  if (last_write_inject == key) {
    last_write_inject.reset();
  }
}

void RadosIo::check_unfailed_write(const IoOp& op) {
  auto it = last_write_inject ? injected_errors.find(*last_write_inject)
                              : injected_errors.end();
  if (it == injected_errors.end()) {
    ceph_abort_msg(fmt::format("{} succeeded with no write error injected",
                               op.to_string(block_size)));
  }
  const InjectedError& e = it->second;
  // In the interval it was injected in, the primary holding the inject
  // fails every write that sends the shard a sub-write
  if (e.shard_on_other_osd) {
    auto pg = query_pg(e.pgid);
    if (pg && pg->same_interval_since <= e.epoch) {
      ceph_abort_msg(fmt::format(
          "{} succeeded with a write error injected on osd.{} at epoch {}, "
          "pg {} same_interval_since {}",
          op.to_string(block_size), e.osd, e.epoch, e.pgid,
          pg->same_interval_since));
    }
  }
  dout(0) << op.to_string(block_size)
          << " succeeded: the write error injected on osd." << e.osd
          << " at epoch " << e.epoch
          << (e.shard_on_other_osd ? " was lost to an interval change"
                                   : " is for a shard no other OSD holds")
          << dendl;
  if (op.getOpType() == OpType::FailedWriteTruncate ||
      op.getOpType() == OpType::FailedWriteTruncate2) {
    // The data written is the data the object held, but the truncates are
    // not: clear the inject so that it cannot fail the restoring write, and
    // put the object back
    auto key = *last_write_inject;
    ceph::messaging::osd::InjectECClearErrorRequest<
        InjectOpType::WriteFailAndRollback>
        request{pool, primary_oid, std::get<2>(key),
                static_cast<uint64_t>(std::get<1>(key))};
    clear_error(key, request);
    bufferlist bl = db->generate_data(0, om->get_primary_size());
    int rc = io.write_full(primary_oid, bl);
    ceph_assert(rc == 0);
  }
}

// An injected read error is decoded around only while at least k other
// shards hold the object. Under thrashing the PG can be active with fewer:
// after an interval change a new shard can still be waiting for recovery
void RadosIo::check_failed_read(const IoOp& op, int r) {
  auto it = std::ranges::find_if(injected_errors, [](const auto& e) {
    return !std::get<0>(e.first);
  });
  if (r != -EIO || it == injected_errors.end()) {
    ceph_abort_msg(fmt::format("{} failed: {}", op.to_string(block_size),
                               cpp_strerror(r)));
  }
  auto key = it->first;
  const InjectedError e = it->second;
  auto pg = query_pg(e.pgid);
  if (pg && pg->same_interval_since <= e.epoch &&
      pg->state.find("clean") != std::string::npos) {
    ceph_abort_msg(fmt::format(
        "{} failed with a read error injected on shard {} (osd.{} at epoch "
        "{}), pg {} {} same_interval_since {}",
        op.to_string(block_size), std::get<2>(key), e.osd, e.epoch, e.pgid,
        pg->state, pg->same_interval_since));
  }
  dout(0) << op.to_string(block_size)
          << " failed with a read error injected on shard " << std::get<2>(key)
          << " (osd." << e.osd << " at epoch " << e.epoch << "): pg "
          << e.pgid << " is "
          << (pg ? fmt::format("{} since epoch {}", pg->state,
                               pg->same_interval_since)
                 : std::string("split or merged"))
          << ", so fewer than k other shards may hold the object;"
          << " clearing the inject and reading again" << dendl;
  if (std::get<1>(key) == 0) {
    ceph::messaging::osd::InjectECClearErrorRequest<InjectOpType::ReadEIO>
        request{pool, primary_oid, std::get<2>(key),
                static_cast<uint64_t>(std::get<1>(key))};
    clear_error(key, request);
  } else {
    ceph::messaging::osd::InjectECClearErrorRequest<
        InjectOpType::ReadMissingShard>
        request{pool, primary_oid, std::get<2>(key),
                static_cast<uint64_t>(std::get<1>(key))};
    clear_error(key, request);
  }
}

// The OSD's own recovery and backfill reads also see an injected read
// error, and it marks the shard's copy missing. If no k other shards hold
// the object then, it is unfound for good, so inject only into a clean PG
bool RadosIo::pg_clean_for_read_inject(int shard) {
  std::string pgid = get_osd_map().pgid;
  auto pg = query_pg(pgid);
  if (pg && pg->state.find("clean") != std::string::npos) {
    return true;
  }
  dout(0) << "not injecting a read error on shard " << shard << ": pg "
          << pgid << " is "
          << (pg ? pg->state : std::string("split or merged")) << dendl;
  return false;
}

void RadosIo::applyInjectOp(IoOp& op) {
  switch (op.getOpType()) {
    case OpType::InjectReadError: {
      InjectReadErrorOp& errorOp = static_cast<InjectReadErrorOp&>(op);
      InjectKey key{false, static_cast<int>(errorOp.type.value_or(0)),
                    errorOp.shard};

      if (!pg_clean_for_read_inject(errorOp.shard)) {
        break;
      }
      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::ReadEIO>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        inject_error(key, injectErrorRequest);
      } else if (errorOp.type == 1) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::ReadMissingShard>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        inject_error(key, injectErrorRequest);
      } else {
        ceph_abort_msg("Unsupported inject type");
      }
      break;
    }
    case OpType::InjectWriteError: {
      InjectWriteErrorOp& errorOp = static_cast<InjectWriteErrorOp&>(op);
      InjectKey key{true, static_cast<int>(errorOp.type.value_or(0)),
                    errorOp.shard};

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::WriteFailAndRollback>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        inject_error(key, injectErrorRequest);
      } else if (errorOp.type == 3) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::WriteOSDAbort>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        inject_error(key, injectErrorRequest);
      } else {
        ceph_abort("Unsupported inject type");
      }

      break;
    }
    case OpType::ClearReadErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);
      InjectKey key{false, static_cast<int>(errorOp.type.value_or(0)),
                    errorOp.shard};

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<InjectOpType::ReadEIO>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        clear_error(key, clearErrorInject);
      } else if (errorOp.type == 1) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::ReadMissingShard>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        clear_error(key, clearErrorInject);
      } else {
        ceph_abort("Unsupported inject type");
      }

      break;
    }
    case OpType::ClearWriteErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);
      InjectKey key{true, static_cast<int>(errorOp.type.value_or(0)),
                    errorOp.shard};

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteFailAndRollback>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        clear_error(key, clearErrorInject);
      } else if (errorOp.type == 3) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteOSDAbort>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        clear_error(key, clearErrorInject);
      } else {
        ceph_abort("Unsupported inject type");
      }

      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported inject operation ({})", op.getOpType()));
      break;
  }
}
