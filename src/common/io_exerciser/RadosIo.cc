#include "RadosIo.h"

#include <fmt/format.h>
#include <algorithm>
#include <map>
#include <json_spirit/json_spirit.h>

#include <ranges>

#include "DataGenerator.h"
#include "IoOp.h"
#include "common/ceph_json.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/json/OSDStructures.h"
#include "librados/librados_asio.h"

#include <boost/asio/io_context.hpp>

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
      om(std::make_unique<ObjectModel>(primary_oid, secondary_oid, block_size, seed,
                                       is_replicated_pool, delete_objects)),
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
  if (rc != 0) {
    throw ceph::io_exerciser::IoException(
        fmt::format("failed to create ioctx for pool {}, rc={}", pool, rc));
  }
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

void RadosIo::wait_for_idle() { wait_for_io(0); }

void RadosIo::record_io_error(const std::string& op_desc,
                              const std::string& detail) {
  IoError err;
  err.oid = get_primary_oid();
  err.seq_id = seq ? static_cast<int>(seq->get_id()) : -1;
  err.step = seq ? seq->get_step() : -1;
  err.op_desc = op_desc;
  err.detail = detail;
  // record_error is thread-safe; the main loop polls should_stop().
  record_error(std::move(err));
}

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

void RadosIo::applyIoOp(IoOp& requested_op) {
  // Convert standalone ops to compose ops so each primitive is implemented
  // once. The SAME converted object must go to the ObjectModel and to the code
  // below: the model resolves Append offsets into it. requested_op is kept for
  // op descriptions so logs and errors show the op that was asked for.
  std::unique_ptr<IoOp> converted = to_compose_op(requested_op);
  IoOp& op = converted ? *converted : requested_op;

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

    case OpType::Remove: {
      if (!delete_objects) {
        const std::string new_primary_oid = primary_oid_base + "_" + std::to_string(++num_objects);
        set_primary_oid(new_primary_oid);
        break;
      }
      start_io();
      librados::ObjectWriteOperation wop;
      wop.remove();
      const std::string op_desc = op.to_string(block_size);
      auto remove_cb = [this, op_desc](boost::system::error_code ec, version_t ver) {
        if (ec != boost::system::errc::success) {
          record_io_error(op_desc, fmt::format("operation failed: {} ({})",
                                               ec.message(), ec.value()));
        }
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
        const std::string results = strstream.str();
        std::cerr << results << std::endl;
        record_io_error(op.to_string(block_size),
                        "consistency check failed: " + results);
      }
      finish_io();
      break;
    }

    case OpType::Copy: {
      start_io();
      librados::ObjectWriteOperation wop;
      wop.copy_from(primary_oid.c_str(), io, io.get_last_version(), 0);
      const std::string op_desc = op.to_string(block_size);
      auto write_cb = [this, op_desc](boost::system::error_code ec, version_t ver) {
        if (ec != boost::system::errc::success) {
          record_io_error(op_desc, fmt::format("operation failed: {} ({})",
                                               ec.message(), ec.value()));
        }
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, secondary_oid,
                              std::move(wop), 0, nullptr, write_cb);
      break;
    }

    case OpType::ComposeRead:
      applyComposeReadOp(static_cast<ComposeReadOp&>(op),
                         requested_op.to_string(block_size));
      break;
    case OpType::ComposeWrite:
      applyComposeWriteOp(static_cast<ComposeWriteOp&>(op),
                          requested_op.to_string(block_size));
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
      throw ceph::io_exerciser::IoException("Unrecognised Op");
      break;
  }
}

int RadosIo::choose_read_flags(std::optional<bool> balanced_read) {
  if (balanced_read.has_value()) {
    return *balanced_read ? librados::OPERATION_BALANCE_READS : 0;
  }
  ceph_assert(balanced_read_percentage >= 0);
  ceph_assert(balanced_read_percentage <= 100);
  uint64_t rand_value = rng();
  if (static_cast<int>(rand_value % 100) < balanced_read_percentage) {
    return librados::OPERATION_BALANCE_READS;
  }
  return 0;
}

void RadosIo::add_subop(librados::ObjectWriteOperation& wop,
                        const ComposeSubOp& s, ComposeSubState& st) {
  switch (s.kind) {
    case SubOpKind::Write:
      [[fallthrough]];
    case SubOpKind::Append:
      st.bufferlist = db->generate_data(s.offset, s.length);
      wop.write(s.offset * block_size, st.bufferlist);
      break;
    case SubOpKind::Zero:
      wop.zero(s.offset * block_size, s.length * block_size);
      break;
    case SubOpKind::WriteZeroData:
      st.bufferlist.append_zero(s.length * block_size);
      wop.write(s.offset * block_size, st.bufferlist);
      break;
    case SubOpKind::Truncate:
      wop.truncate(s.size * block_size);
      break;
    case SubOpKind::Create:
      st.bufferlist = db->generate_data(0, s.size);
      wop.write_full(st.bufferlist);
      break;
    case SubOpKind::Remove:
      wop.remove();
      break;
    default:
      throw ceph::io_exerciser::IoException(
          fmt::format("Unsupported sub-op in ComposeWrite ({})",
                      static_cast<int>(s.kind)));
  }
}

void RadosIo::add_subop(librados::ObjectReadOperation& rop,
                        const ComposeSubOp& s, ComposeSubState& st) {
  switch (s.kind) {
    case SubOpKind::Read:
      rop.read(s.offset * block_size, s.length * block_size, &st.bufferlist,
               nullptr);
      break;
    case SubOpKind::SparseRead:
      rop.sparse_read(s.offset * block_size, s.length * block_size,
                      &st.extent_map, &st.bufferlist, nullptr);
      break;
    case SubOpKind::Mapext:
      rop.mapext(s.offset * block_size, s.length * block_size,
                 &st.extent_map, &st.prval);
      break;
    default:
      throw ceph::io_exerciser::IoException(
          fmt::format("Unsupported sub-op in ComposeRead ({})",
                      static_cast<int>(s.kind)));
  }
}

void RadosIo::validate_mapext(uint64_t offset, uint64_t length,
                              const std::map<uint64_t, uint64_t>& actual_map,
                              int prval, const std::string& op_desc) {
  if (prval < 0) {
    record_io_error(op_desc,
                    fmt::format("mapext returned error prval {}", prval));
    return;
  }

  // Compute expected extent map from the model and filter to the
  // queried [offset_bytes, offset_bytes+length_bytes) range.
  const uint64_t off_bytes = offset * block_size;
  const uint64_t end_bytes = off_bytes + length * block_size;
  std::map<uint64_t, uint64_t> expected;
  for (auto& [ext_off, ext_len] : om->get_expected_extent_map()) {
    const uint64_t ext_end = ext_off + ext_len;
    if (ext_off >= end_bytes || ext_end <= off_bytes) {
      continue;  // outside query range
    }
    const uint64_t clamp_off = std::max(ext_off, off_bytes);
    const uint64_t clamp_end = std::min(ext_end, end_bytes);
    expected.emplace(clamp_off, clamp_end - clamp_off);
  }

  if (actual_map == expected) {
    return;
  }

  auto fmt_extents = [](const std::map<uint64_t, uint64_t>& m) {
    if (m.empty()) return std::string("(none)");
    std::string s;
    for (auto& [o, l] : m) {
      if (!s.empty()) s += ", ";
      s += fmt::format("[{}+{})", o, l);
    }
    return s;
  };

  std::string msg;
  msg += "Mapext mismatch!\n";
  msg += fmt::format("  Query range : [{}+{})\n", off_bytes,
                     length * block_size);
  msg += fmt::format("  Actual   ({}): {}\n", actual_map.size(),
                     fmt_extents(actual_map));
  msg += fmt::format("  Expected ({}): {}\n", expected.size(),
                     fmt_extents(expected));

  // Show extents present in actual but not in expected (unexpected)
  std::map<uint64_t, uint64_t> unexpected;
  for (auto& [o, l] : actual_map) {
    if (expected.find(o) == expected.end() || expected.at(o) != l) {
      unexpected.emplace(o, l);
    }
  }
  if (!unexpected.empty()) {
    msg += fmt::format("  Unexpected extents (in actual, not in expected): {}\n",
                       fmt_extents(unexpected));
  }

  // Show extents present in expected but not in actual (missing)
  std::map<uint64_t, uint64_t> missing;
  for (auto& [o, l] : expected) {
    if (actual_map.find(o) == actual_map.end() || actual_map.at(o) != l) {
      missing.emplace(o, l);
    }
  }
  if (!missing.empty()) {
    msg += fmt::format("  Missing extents (in expected, not in actual): {}\n",
                       fmt_extents(missing));
  }

  lderr(g_ceph_context) << msg << dendl;
  record_io_error(op_desc, "Mapext result does not match expected extent map");
}

void RadosIo::validate_subop(ComposeSubState& st,
                             const std::string& op_desc) {
  switch (st.kind) {
    case SubOpKind::Read:
      if (!db->validate(st.bufferlist, st.offset, st.length, pool,
                        seq ? seq->get_id() : sequence_end(),
                        seq ? seq->get_step() : -1)) {
        record_io_error(
            op_desc,
            fmt::format("data mismatch at offset {} length {} (block units)",
                        st.offset, st.length));
      }
      break;
    case SubOpKind::SparseRead:
      // TODO(compose-validation follow-up): validate returned data and the
      // extent map against the model (separate work item).
      break;
    case SubOpKind::Mapext:
      validate_mapext(st.offset, st.length, st.extent_map, st.prval, op_desc);
      break;
    default:
      break;
  }
}

void RadosIo::applyComposeWriteOp(ComposeWriteOp& composeOp,
                                  const std::string& op_desc) {
  // The ObjectModel pass (run before this in applyIoOp) has already resolved
  // any Append sub-op's offset to the object size at that point in the
  // transaction, and seeded write_seeds so db->generate_data() produces data
  // matching the model.
  start_io();
  auto state = std::make_shared<AsyncComposeInfo>();
  // Reserve so element addresses stay stable (see applyComposeReadOp).
  state->subops.reserve(composeOp.subops.size());
  librados::ObjectWriteOperation wop;

  for (const auto& s : composeOp.subops) {
    state->subops.push_back(ComposeSubState{s.kind, s.offset, s.length});
    add_subop(wop, s, state->subops.back());
  }

  const bool expect_failure = composeOp.expect_failure;
  auto write_cb = [this, expect_failure, state, op_desc](
                      boost::system::error_code ec, version_t ver) {
    if (expect_failure) {
      if (ec == boost::system::errc::success) {
        record_io_error(op_desc,
                        "operation succeeded but was expected to fail");
      }
    } else {
      if (ec != boost::system::errc::success) {
        record_io_error(op_desc, fmt::format("operation failed: {} ({})",
                                             ec.message(), ec.value()));
      }
    }
    finish_io();
  };
  librados::async_operate(asio.get_executor(), io, primary_oid, std::move(wop),
                          0, nullptr, write_cb);
  num_io++;
}

void RadosIo::applyComposeReadOp(ComposeReadOp& composeOp,
                                 const std::string& op_desc) {
  start_io();
  auto state = std::make_shared<AsyncComposeInfo>();
  // IMPORTANT: reserve up front. We pass &st.bufferlist / &st.extent_map /
  // &st.prval to rop as async output targets; a vector reallocation from a
  // later push_back would dangle those pointers before the read completes.
  state->subops.reserve(composeOp.subops.size());
  librados::ObjectReadOperation rop;

  // Sub-ops are appended in order, so the on-wire op preserves the user's
  // ordering (e.g. read-before-sparseread vs. the reverse) - this is the knob
  // that exercises the mixed-read dispatch paths in the OSD.
  for (const auto& s : composeOp.subops) {
    state->subops.push_back(ComposeSubState{s.kind, s.offset, s.length});
    add_subop(rop, s, state->subops.back());
  }

  // balanced_read is a whole-op flag in librados.
  const int flags = choose_read_flags(composeOp.balanced_read);

  // Standalone SparseRead tolerates EIO/EAGAIN (it exercises the rep_repair
  // path in PrimaryLogPG::do_sparse_read()). Apply the same rule only when
  // every sub-op is a SparseRead; mixed-read transactions stay strict since
  // they exist to catch dispatch bugs.
  const bool sparse_only = std::all_of(
      composeOp.subops.begin(), composeOp.subops.end(),
      [](const ComposeSubOp& s) { return s.kind == SubOpKind::SparseRead; });

  auto read_cb = [this, state, op_desc, sparse_only](
                     boost::system::error_code ec, version_t ver,
                     bufferlist bl) {
    if (sparse_only && (ec == boost::system::errc::io_error ||
                        ec.value() == EAGAIN)) {
      // Tolerated; outputs are not meaningful so skip validation.
      finish_io();
      return;
    }
    if (ec != boost::system::errc::success) {
      record_io_error(op_desc, fmt::format("read failed: {} ({})",
                                           ec.message(), ec.value()));
      finish_io();
      return;
    }
    for (auto& st : state->subops) {
      validate_subop(st, op_desc);
    }
    finish_io();
  };
  librados::async_operate(asio.get_executor(), io, primary_oid, std::move(rop),
                          flags, nullptr, read_cb);
  num_io++;
}

void RadosIo::applyInjectOp(IoOp& op) {
  bufferlist osdmap_outbl, inject_outbl;
  auto formatter = std::make_unique<JSONFormatter>(false);

  int osd = -1;
  std::vector<int> shard_order;

  ceph::messaging::osd::OSDMapRequest osdMapRequest{pool, get_primary_oid(), ""};
  int rc = send_mon_command(osdMapRequest, rados, "OSDMapRequest", {},
                            &osdmap_outbl, formatter.get());
  if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }

  JSONParser p;
  bool success = p.parse(osdmap_outbl.c_str(), osdmap_outbl.length());
  if (!success) { throw ceph::io_exerciser::IoException("failed to parse OSDMap reply"); }

  ceph::messaging::osd::OSDMapReply reply;
  reply.decode_json(&p);

  osd = reply.acting_primary;
  shard_order = reply.acting;

  switch (op.getOpType()) {
    case OpType::InjectReadError: {
      InjectReadErrorOp& errorOp = static_cast<InjectReadErrorOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::ReadEIO>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else if (errorOp.type == 1) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::ReadMissingShard>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else {
        throw ceph::io_exerciser::IoException("Unsupported inject type");
      }
      break;
    }
    case OpType::InjectWriteError: {
      InjectWriteErrorOp& errorOp = static_cast<InjectWriteErrorOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::WriteFailAndRollback>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else if (errorOp.type == 3) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::WriteOSDAbort>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }

        // This inject is sent directly to the shard we want to inject the error
        // on
        osd = shard_order[errorOp.shard];
      } else {
        throw ceph::io_exerciser::IoException("Unsupported inject type");
      }

      break;
    }
    case OpType::ClearReadErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<InjectOpType::ReadEIO>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else if (errorOp.type == 1) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::ReadMissingShard>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else {
        throw ceph::io_exerciser::IoException("Unsupported inject type");
      }

      break;
    }
    case OpType::ClearWriteErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteFailAndRollback>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else if (errorOp.type == 3) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteOSDAbort>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) { throw ceph::io_exerciser::IoException(fmt::format("inject command failed, rc={}", rc)); }
      } else {
        throw ceph::io_exerciser::IoException("Unsupported inject type");
      }

      break;
    }
    default:
      throw ceph::io_exerciser::IoException(
          fmt::format("Unsupported inject operation ({})", op.getOpType()));
      break;
  }
}
