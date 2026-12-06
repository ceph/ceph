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
#include "common/errno.h"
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

// User-facing name of a compose sub-op, matching the interactive verbs.
std::string_view subop_kind_name(ceph::io_exerciser::SubOpKind kind) {
  using SubOpKind = ceph::io_exerciser::SubOpKind;
  switch (kind) {
    case SubOpKind::Write:
      return "write";
    case SubOpKind::Zero:
      return "zero";
    case SubOpKind::WriteZeroData:
      return "writezerodata";
    case SubOpKind::Truncate:
      return "truncate";
    case SubOpKind::Append:
      return "append";
    case SubOpKind::Create:
      return "create";
    case SubOpKind::Remove:
      return "remove";
    case SubOpKind::Read:
      return "read";
    case SubOpKind::SparseRead:
      return "sparseread";
    case SubOpKind::Mapext:
      return "mapext";
  }
  return "unknown";
}

std::string inject_command_error(std::string_view what, int rc) {
  return fmt::format("Failed to {}: {} ({})", what, cpp_strerror(rc), rc);
}
}  // namespace

RadosIo::RadosIo(librados::Rados& rados, boost::asio::io_context& asio,
                 const std::string& pool, const std::string& primary_oid, const std::string& secondary_oid,
                 uint64_t block_size, int seed, int threads, ceph::mutex& lock,
                 ceph::condition_variable& cond, bool is_replicated_pool,
                 bool ec_optimizations, int balanced_read_percentage,
                 GenerationType data_generation_type, bool delete_objects)
    : Model(primary_oid, secondary_oid, block_size, delete_objects),
      rados(rados),
      asio(asio),
      om(std::make_unique<ObjectModel>(primary_oid, secondary_oid, block_size, seed,
                                       is_replicated_pool, delete_objects)),
      db(data_generation::DataGenerator::create_generator(
          data_generation_type, *om)),
      data_generation_type(data_generation_type),
      pool(pool),
      threads(threads),
      lock(lock),
      cond(cond),
      outstanding_io(0),
      rng(seed),
      balanced_read_percentage(balanced_read_percentage),
      sparse_read_returns_holes(is_replicated_pool || ec_optimizations) {
  int rc;
  rc = rados.ioctx_create(pool.c_str(), io);
  if (rc != 0) {
    throw ceph::io_exerciser::IoException(
        fmt::format("Failed to open pool {}: {} ({})", pool, cpp_strerror(rc),
                    rc));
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

std::string_view RadosIo::miscompare_log_hint() const {
  // Only the HeaderedSeededRandom generator logs per-block details of a
  // miscompare (which block, and whether the run id, seed or body differs).
  return data_generation_type == GenerationType::HeaderedSeededRandom
             ? " - see the log for per-block details"
             : "";
}

RadosIo::OpContext RadosIo::make_op_context(const IoOp& op) const {
  return OpContext{.desc = op.to_string(block_size),
                   .seq_id = op_location.seq_id,
                   .step = op_location.step};
}

void RadosIo::record_io_error(const OpContext& op_ctx,
                              const std::string& detail) {
  IoError err;
  err.oid = get_primary_oid();
  err.seq_id = op_ctx.seq_id;
  err.step = op_ctx.step;
  err.op_desc = op_ctx.desc;
  err.detail = detail;
  // log_errors is set before this model issues any I/O and never changes
  // afterwards, so it is safe to read here without error_lock.
  if (log_errors) {
    // The step is included because errors are detected asynchronously, so
    // this line may appear after the step lines of later ops.
    lderr(g_ceph_context) << fmt::format("{} Step {} ERROR: {}: {}", err.oid,
                                         err.step, op_ctx.desc, detail)
                          << dendl;
  }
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
      const OpContext op_ctx = make_op_context(op);
      auto remove_cb = [this, op_ctx](boost::system::error_code ec, version_t ver) {
        if (ec != boost::system::errc::success) {
          record_io_error(op_ctx, fmt::format("operation failed: {} ({})",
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
        record_io_error(make_op_context(op),
                        "consistency check failed: " + results);
      }
      finish_io();
      break;
    }

    case OpType::Copy: {
      start_io();
      librados::ObjectWriteOperation wop;
      wop.copy_from(primary_oid.c_str(), io, io.get_last_version(), 0);
      const OpContext op_ctx = make_op_context(op);
      auto write_cb = [this, op_ctx](boost::system::error_code ec, version_t ver) {
        if (ec != boost::system::errc::success) {
          record_io_error(op_ctx, fmt::format("operation failed: {} ({})",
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
                         make_op_context(requested_op));
      break;
    case OpType::ComposeWrite:
      applyComposeWriteOp(static_cast<ComposeWriteOp&>(op),
                          make_op_context(requested_op));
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
      throw ceph::io_exerciser::IoException(
          fmt::format("Internal test error: {} op is not supported by the "
                      "RADOS I/O model",
                      op.getOpType()));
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
          fmt::format("ComposeWrite op cannot contain a {} sub-op",
                      subop_kind_name(s.kind)));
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
          fmt::format("ComposeRead op cannot contain a {} sub-op",
                      subop_kind_name(s.kind)));
  }
}

std::map<uint64_t, uint64_t> RadosIo::expected_extents_in_range(
    uint64_t start, uint64_t end) const {
  const uint64_t start_bytes = start * block_size;
  const uint64_t end_bytes = end * block_size;
  std::map<uint64_t, uint64_t> expected;
  if (end <= start) {
    return expected;
  }
  for (auto& [ext_off, ext_len] : om->get_expected_extent_map()) {
    const uint64_t ext_end = ext_off + ext_len;
    if (ext_off >= end_bytes || ext_end <= start_bytes) {
      continue;  // outside the range
    }
    const uint64_t clamp_off = std::max(ext_off, start_bytes);
    const uint64_t clamp_end = std::min(ext_end, end_bytes);
    expected.emplace(clamp_off, clamp_end - clamp_off);
  }
  return expected;
}

void RadosIo::snapshot_expected_extents(ComposeSubState& st) {
  if (st.kind != SubOpKind::SparseRead && st.kind != SubOpKind::Mapext) {
    return;
  }
  if (!om->is_primary_created()) {
    // Only a sparse read can get here (ObjectModel asserts the object exists
    // for mapext). This is a sparse read of an object the model does not
    // know, e.g. a pre-existing object in interactive mode, so there is
    // nothing to compare against.
    return;
  }
  // The OSD clamps both sparse_read and mapext to the object size.
  const uint64_t end =
      std::max(st.offset, std::min(st.offset + st.length,
                                   om->get_primary_size()));
  st.expected_end = end;
  if (st.kind == SubOpKind::SparseRead && !sparse_read_returns_holes) {
    // Legacy EC: the OSD sends a normal read and returns a single extent that
    // covers the clamped range (or no extent if the range is empty).
    std::map<uint64_t, uint64_t> dense;
    if (end > st.offset) {
      dense.emplace(st.offset * block_size, (end - st.offset) * block_size);
    }
    st.expected_extent_map = std::move(dense);
    return;
  }
  st.expected_extent_map = expected_extents_in_range(st.offset, end);
}

bool RadosIo::check_extent_map(std::string_view what, uint64_t off_bytes,
                               uint64_t len_bytes,
                               const std::map<uint64_t, uint64_t>& actual,
                               const std::map<uint64_t, uint64_t>& expected,
                               const OpContext& op_ctx) {
  if (actual == expected) {
    return true;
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
  msg += fmt::format("{} extent map mismatch!\n", what);
  msg += fmt::format("  Query range : [{}+{})\n", off_bytes, len_bytes);
  msg += fmt::format("  Actual   ({}): {}\n", actual.size(),
                     fmt_extents(actual));
  msg += fmt::format("  Expected ({}): {}\n", expected.size(),
                     fmt_extents(expected));

  // Show extents present in actual but not in expected (unexpected)
  std::map<uint64_t, uint64_t> unexpected;
  for (auto& [o, l] : actual) {
    auto it = expected.find(o);
    if (it == expected.end() || it->second != l) {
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
    auto it = actual.find(o);
    if (it == actual.end() || it->second != l) {
      missing.emplace(o, l);
    }
  }
  if (!missing.empty()) {
    msg += fmt::format("  Missing extents (in expected, not in actual): {}\n",
                       fmt_extents(missing));
  }

  lderr(g_ceph_context) << msg << dendl;
  record_io_error(op_ctx,
                  fmt::format("{} result does not match expected extent map: "
                              "actual {} expected {}",
                              what, fmt_extents(actual),
                              fmt_extents(expected)));
  return false;
}

void RadosIo::validate_mapext(const ComposeSubState& st,
                              const OpContext& op_ctx) {
  if (st.prval < 0) {
    record_io_error(op_ctx,
                    fmt::format("mapext failed: {} ({})",
                                cpp_strerror(st.prval), st.prval));
    return;
  }
  if (!st.expected_extent_map) {
    return;
  }
  check_extent_map("Mapext", st.offset * block_size, st.length * block_size,
                   st.extent_map, *st.expected_extent_map, op_ctx);
}

void RadosIo::validate_sparse_read(ComposeSubState& st,
                                   const OpContext& op_ctx) {
  if (!st.expected_extent_map) {
    return;  // the model knows nothing about this object
  }
  const uint64_t off_bytes = st.offset * block_size;
  const uint64_t end_bytes = st.expected_end * block_size;

  // 1. Which extents the OSD reported as allocated.
  check_extent_map("Sparse read", off_bytes, st.length * block_size,
                   st.extent_map, *st.expected_extent_map, op_ctx);

  // 2. Check the shape of the returned map before using it to find each
  // extent's data in the returned buffer (substr_of throws if out of range).
  uint64_t prev_end = off_bytes;
  uint64_t total = 0;
  for (auto& [ext_off, ext_len] : st.extent_map) {
    const uint64_t ext_end = ext_off + ext_len;
    std::string problem;
    if (ext_off < prev_end) {
      problem = ext_off < off_bytes ? "starts before the read offset"
                                    : "overlaps the previous extent";
    } else if (ext_end > end_bytes) {
      problem = "extends past the end of the read (clamped to object size)";
    } else if (ext_off % block_size != 0 || ext_len % block_size != 0) {
      problem = "is not block aligned";
    }
    if (!problem.empty()) {
      record_io_error(
          op_ctx,
          fmt::format("sparse read extent [{}+{}) {} (read range [{}+{}), "
                      "data not validated)",
                      ext_off, ext_len, problem, off_bytes,
                      end_bytes - off_bytes));
      return;
    }
    prev_end = ext_end;
    total += ext_len;
  }
  if (total != st.bufferlist.length()) {
    record_io_error(
        op_ctx,
        fmt::format("sparse read returned {} data bytes but its extent map "
                    "covers {} bytes (data not validated)",
                    st.bufferlist.length(), total));
    return;
  }

  // 3. Data. Each extent must match the model. Each gap must be a block the
  // model expects to read back as zeros (seed 0), because a client fills
  // sparse-read holes with zeros.
  std::vector<uint64_t> nonzero_holes;
  auto check_hole = [&](uint64_t start_block, uint64_t end_block) {
    for (uint64_t b = start_block; b < end_block; b++) {
      if (om->get_seed(b) != 0) {
        nonzero_holes.push_back(b);
      }
    }
  };

  uint64_t data_pos = 0;
  uint64_t next_block = st.offset;
  for (auto& [ext_off, ext_len] : st.extent_map) {
    const uint64_t ext_block = ext_off / block_size;
    const uint64_t ext_blocks = ext_len / block_size;
    check_hole(next_block, ext_block);
    if (ext_blocks > 0) {
      ceph::bufferlist extent_bl;
      extent_bl.substr_of(st.bufferlist, data_pos, ext_len);
      if (!db->validate(extent_bl, ext_block, ext_blocks, pool,
                        op_ctx.sequence(), op_ctx.step)) {
        record_io_error(
            op_ctx,
            fmt::format("sparse read data does not match the data written in "
                        "the extent at offset {}, length {} bytes (blocks {} "
                        "to {}){}",
                        ext_off, ext_len, ext_block,
                        ext_block + ext_blocks - 1, miscompare_log_hint()));
      }
    }
    data_pos += ext_len;
    next_block = ext_block + ext_blocks;
  }
  check_hole(next_block, st.expected_end);

  if (!nonzero_holes.empty()) {
    std::string blocks;
    for (size_t i = 0; i < nonzero_holes.size() && i < 16; i++) {
      if (!blocks.empty()) blocks += ",";
      blocks += std::to_string(nonzero_holes[i]);
    }
    if (nonzero_holes.size() > 16) {
      blocks += ",...";
    }
    record_io_error(
        op_ctx,
        fmt::format("sparse read reported a hole at {} block(s) the model "
                    "expects to hold data: {}",
                    nonzero_holes.size(), blocks));
  }
}

void RadosIo::validate_subop(ComposeSubState& st,
                             const OpContext& op_ctx) {
  switch (st.kind) {
    case SubOpKind::Read: {
      // validate() copes with a short read (it marks the missing blocks as
      // invalid and logs them), so run it first for its diagnostics, then
      // report a wrong length in preference to a generic data mismatch.
      const bool data_ok = db->validate(st.bufferlist, st.offset, st.length,
                                        pool, op_ctx.sequence(), op_ctx.step);
      const uint64_t expected_bytes = st.length * block_size;
      if (st.bufferlist.length() != expected_bytes) {
        record_io_error(
            op_ctx,
            fmt::format("read returned {} bytes but {} were requested "
                        "(offset {}){}",
                        st.bufferlist.length(), expected_bytes,
                        st.offset * block_size, miscompare_log_hint()));
      } else if (!data_ok) {
        record_io_error(
            op_ctx,
            fmt::format("data read back does not match the data written "
                        "(offset {}, length {} bytes; blocks {} to {}){}",
                        st.offset * block_size, expected_bytes, st.offset,
                        st.offset + st.length - 1, miscompare_log_hint()));
      }
      break;
    }
    case SubOpKind::SparseRead:
      validate_sparse_read(st, op_ctx);
      break;
    case SubOpKind::Mapext:
      validate_mapext(st, op_ctx);
      break;
    default:
      break;
  }
}

void RadosIo::applyComposeWriteOp(ComposeWriteOp& composeOp,
                                  const OpContext& op_ctx) {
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
  auto write_cb = [this, expect_failure, state, op_ctx](
                      boost::system::error_code ec, version_t ver) {
    if (expect_failure) {
      if (ec == boost::system::errc::success) {
        record_io_error(op_ctx,
                        "operation succeeded but was expected to fail");
      }
    } else {
      if (ec != boost::system::errc::success) {
        record_io_error(op_ctx, fmt::format("operation failed: {} ({})",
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
                                 const OpContext& op_ctx) {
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
    // ObjectModel::applyIoOp has already run for this op, and librados keeps
    // ops to one object in order, so the model's state now is the state this
    // read will see.
    snapshot_expected_extents(state->subops.back());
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

  auto read_cb = [this, state, op_ctx, sparse_only](
                     boost::system::error_code ec, version_t ver,
                     bufferlist bl) {
    if (sparse_only && (ec == boost::system::errc::io_error ||
                        ec.value() == EAGAIN)) {
      // Tolerated; outputs are not meaningful so skip validation.
      finish_io();
      return;
    }
    if (ec != boost::system::errc::success) {
      record_io_error(op_ctx, fmt::format("read failed: {} ({})",
                                           ec.message(), ec.value()));
      finish_io();
      return;
    }
    for (auto& st : state->subops) {
      validate_subop(st, op_ctx);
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
  if (rc != 0) {
    throw ceph::io_exerciser::IoCommandException(inject_command_error(
        fmt::format("look up the OSDs for object {} in pool {} before error "
                    "injection",
                    get_primary_oid(), pool),
        rc));
  }

  JSONParser p;
  bool success = p.parse(osdmap_outbl.c_str(), osdmap_outbl.length());
  if (!success) {
    throw ceph::io_exerciser::IoCommandException(fmt::format(
        "Could not parse the monitor's reply when looking up the OSDs for "
        "object {} in pool {}",
        get_primary_oid(), pool));
  }

  ceph::messaging::osd::OSDMapReply reply;
  reply.decode_json(&p);

  osd = reply.acting_primary;
  shard_order = reply.acting;

  switch (op.getOpType()) {
    case OpType::InjectReadError: {
      InjectReadErrorOp& errorOp = static_cast<InjectReadErrorOp&>(op);

      // No type means type 0, as on the OSD (and in the op's description).
      if (errorOp.type.value_or(0) == 0) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::ReadEIO>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else if (errorOp.type.value_or(0) == 1) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::ReadMissingShard>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else {
        throw ceph::io_exerciser::IoException(fmt::format(
            "Unsupported error type in '{}'. Read errors support types 0 "
            "(EIO) and 1 (missing shard); write errors support types 0 "
            "(fail and roll back) and 3 (OSD abort)",
            op.to_string(block_size)));
      }
      break;
    }
    case OpType::InjectWriteError: {
      InjectWriteErrorOp& errorOp = static_cast<InjectWriteErrorOp&>(op);

      // No type means type 0, as on the OSD (and in the op's description).
      if (errorOp.type.value_or(0) == 0) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::WriteFailAndRollback>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else if (errorOp.type.value_or(0) == 3) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::WriteOSDAbort>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }

        // This inject is sent directly to the shard we want to inject the error
        // on
        osd = shard_order[errorOp.shard];
      } else {
        throw ceph::io_exerciser::IoException(fmt::format(
            "Unsupported error type in '{}'. Read errors support types 0 "
            "(EIO) and 1 (missing shard); write errors support types 0 "
            "(fail and roll back) and 3 (OSD abort)",
            op.to_string(block_size)));
      }

      break;
    }
    case OpType::ClearReadErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);

      // No type means type 0, as on the OSD (and in the op's description).
      if (errorOp.type.value_or(0) == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<InjectOpType::ReadEIO>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else if (errorOp.type.value_or(0) == 1) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::ReadMissingShard>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else {
        throw ceph::io_exerciser::IoException(fmt::format(
            "Unsupported error type in '{}'. Read errors support types 0 "
            "(EIO) and 1 (missing shard); write errors support types 0 "
            "(fail and roll back) and 3 (OSD abort)",
            op.to_string(block_size)));
      }

      break;
    }
    case OpType::ClearWriteErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);

      // No type means type 0, as on the OSD (and in the op's description).
      if (errorOp.type.value_or(0) == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteFailAndRollback>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else if (errorOp.type.value_or(0) == 3) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteOSDAbort>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        if (rc != 0) {
          throw ceph::io_exerciser::IoCommandException(inject_command_error(
              fmt::format("send '{}' to osd.{}", op.to_string(block_size),
                          osd),
              rc));
        }
      } else {
        throw ceph::io_exerciser::IoException(fmt::format(
            "Unsupported error type in '{}'. Read errors support types 0 "
            "(EIO) and 1 (missing shard); write errors support types 0 "
            "(fail and roll back) and 3 (OSD abort)",
            op.to_string(block_size)));
      }

      break;
    }
    default:
      throw ceph::io_exerciser::IoException(
          fmt::format("Internal test error: {} op is not an error injection "
                      "op",
                      op.getOpType()));
      break;
  }
}
