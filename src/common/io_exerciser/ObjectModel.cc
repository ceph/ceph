#include "ObjectModel.h"
#include "IoOp.h"

#include "include/intarith.h"

#include <fmt/format.h>

#include <algorithm>
#include <map>
#include <iterator>
#include <random>

using ObjectModel = ceph::io_exerciser::ObjectModel;

ObjectModel::ObjectModel(const std::string& primary_oid, const std::string& secondary_oid,
                         uint64_t block_size, int seed, bool is_replicated_pool,
                         bool delete_objects)
    : Model(primary_oid, secondary_oid, block_size, delete_objects),
      primary_created(false),
      secondary_created(false),
      allocation_mode(is_replicated_pool ? AllocationMode::Replicated
                                         : AllocationMode::ErasureCoded),
      rng(seed) {}

int ObjectModel::get_seed(uint64_t offset) const {
  auto it = write_seeds.find(offset);
  if (it != write_seeds.end()) {
    return it->second;
  }
  ceph_assert(offset < primary_contents.size());
  return primary_contents[offset];
}

uint64_t ObjectModel::get_primary_size() const {
  return primary_contents.size();
}

bool ObjectModel::is_primary_created() const {
  return primary_created;
}

std::vector<int> ObjectModel::get_seed_offsets(int seed) const {
  std::vector<int> offsets;
  for (size_t i = 0; i < primary_contents.size(); i++) {
    if (primary_contents[i] == seed) {
      offsets.push_back(i);
    }
  }

  return offsets;
}

std::map<uint64_t, uint64_t> ObjectModel::get_expected_extent_map() const {
  ceph_assert(primary_created);
  std::map<uint64_t, uint64_t> extent_map;
  uint64_t size = primary_allocated.size();
  uint64_t i = 0;
  while (i < size) {
    if (primary_allocated[i]) {
      uint64_t start = i;
      while (i < size && primary_allocated[i]) {
        ++i;
      }
      extent_map.emplace(start * block_size, (i - start) * block_size);
    } else {
      ++i;
    }
  }
  return extent_map;
}

std::string ObjectModel::to_string(int mask) const {
  if (!primary_created) {
    return "Object does not exist";
  }
  std::string result = "{";
  for (uint64_t i = 0; i < primary_contents.size(); i++) {
    if (i != 0) {
      result += ",";
    }
    result += std::to_string(primary_contents[i] & mask);
  }
  result += "}";
  return result;
}

bool ObjectModel::readyForIoOp(IoOp& op) { return true; }

void ObjectModel::applyIoOp(IoOp& op) {
  // Standalone ops are modelled via their compose equivalent (see
  // to_compose_op). When called from RadosIo the op is already converted,
  // so this is a no-op there; it matters for --dryrun, where ObjectModel is
  // used on its own.
  if (auto converted = to_compose_op(op)) {
    applyIoOp(*converted);
    return;
  }

  auto generate_random = [&rng = rng]() {
    constexpr int64_t min = 1;
    constexpr int64_t max = static_cast<int64_t>(std::numeric_limits<int>::max());
    constexpr uint64_t range = static_cast<uint64_t>(max - min + 1);
    uint64_t rand_value = rng();
    return static_cast<int64_t>(rand_value % range + min);
  };

  auto ensure_size = [&primary_contents = primary_contents,
                      &primary_allocated = primary_allocated](uint64_t size) {
    if (size > primary_contents.size()) {
      primary_contents.resize(size);
      primary_allocated.resize(size, false);
    }
  };

  const uint64_t ec_alloc_unit = std::max<uint64_t>(1, 4096 / block_size);

  auto mark_allocated = [&primary_allocated = primary_allocated,
                         allocation_mode = allocation_mode,
                         ec_alloc_unit](uint64_t offset, uint64_t length) {
    uint64_t alloc_start = offset;
    uint64_t alloc_end = offset + length;
    if (allocation_mode == AllocationMode::ErasureCoded) {
      alloc_start = p2align(offset, ec_alloc_unit);
      alloc_end = p2roundup(offset + length, ec_alloc_unit);
    }
    alloc_end = std::min(alloc_end, primary_allocated.size());
    std::fill(std::next(primary_allocated.begin(), alloc_start),
              std::next(primary_allocated.begin(), alloc_end),
              true);
  };

  auto zero_with_allocation =
      [&primary_contents = primary_contents,
       &primary_allocated = primary_allocated,
       allocation_mode = allocation_mode,
       ec_alloc_unit](uint64_t zero_start, uint64_t zero_end) {
        if (zero_start >= primary_contents.size()) {
          return;
        }

        zero_end = std::min<uint64_t>(zero_end, primary_contents.size());
        if (allocation_mode == AllocationMode::Replicated) {
          std::fill(std::next(primary_contents.begin(), zero_start),
                    std::next(primary_contents.begin(), zero_end),
                    0);
          std::fill(std::next(primary_allocated.begin(), zero_start),
                    std::next(primary_allocated.begin(), zero_end),
                    false);
          return;
        }

        const uint64_t hole_start = p2roundup(zero_start, ec_alloc_unit);
        const uint64_t hole_end = p2align(zero_end, ec_alloc_unit);

        std::fill(std::next(primary_contents.begin(), zero_start),
                  std::next(primary_contents.begin(), hole_start),
                  0);
        std::fill(std::next(primary_allocated.begin(), zero_start),
                  std::next(primary_allocated.begin(), hole_start),
                  true);
        std::fill(std::next(primary_contents.begin(), hole_end),
                  std::next(primary_contents.begin(), zero_end),
                  0);
        std::fill(std::next(primary_allocated.begin(), hole_end),
                  std::next(primary_allocated.begin(), zero_end),
                  true);
        std::fill(std::next(primary_contents.begin(), hole_start),
                  std::next(primary_contents.begin(), hole_end),
                  0);
        std::fill(std::next(primary_allocated.begin(), hole_start),
                  std::next(primary_allocated.begin(), hole_end),
                  false);
      };

  // Resize semantics of a truncate, including the EC tail-allocation handling.
  // Used by the Truncate sub-op of a compose write (standalone Truncate and the
  // truncate combos are converted to that). Does not touch
  // reads/writes/write_seeds - callers handle those preconditions.
  auto apply_truncate = [&primary_contents = primary_contents,
                         &primary_allocated = primary_allocated,
                         allocation_mode = allocation_mode,
                         ec_alloc_unit](uint64_t new_size) {
    if (allocation_mode == AllocationMode::ErasureCoded &&
        new_size < primary_allocated.size()) {
      const uint64_t alloc_end =
          std::min(p2roundup(new_size, ec_alloc_unit), primary_allocated.size());
      std::vector<bool> tail_alloc;
      if (new_size < alloc_end) {
        tail_alloc.assign(primary_allocated.begin() + new_size,
                          primary_allocated.begin() + alloc_end);
      }
      primary_contents.resize(new_size);
      primary_allocated.resize(new_size, false);
      if (!tail_alloc.empty()) {
        primary_contents.resize(alloc_end, 0);
        primary_allocated.resize(alloc_end, false);
        for (size_t i = 0; i < tail_alloc.size(); ++i) {
          primary_allocated[new_size + i] = tail_alloc[i];
        }
      }
    } else {
      primary_contents.resize(new_size);
      primary_allocated.resize(new_size, false);
    }
  };

  // --- COMPOSE op model helpers --------------------------------------------
  // Record a read sub-op's range for concurrent-io conflict detection.
  auto record_read = [&](uint64_t offset, uint64_t length,
                         bool assert_in_range) {
    if (assert_in_range) {
      IOEX_ASSERT(offset + length <= primary_contents.size(),
                  fmt::format("Read op extends beyond the end of the object "
                              "(read ends at block {}, object is {} blocks)",
                              offset + length, primary_contents.size()));
    }
    IOEX_ASSERT(!writes.intersects(offset, length),
                fmt::format("Read op (offset {}, length {} blocks) overlaps a "
                            "write that is still in progress; a barrier is "
                            "needed between them",
                            offset, length));
    reads.union_insert(offset, length);
  };

  // Record a write/zero sub-op's range. It must not overlap a parallel
  // read/write from another op, but sub-ops of the same transaction may
  // overlap each other (e.g. write 0+1 then zero 0+1), so ranges are gathered
  // in txn_writes and only merged into writes once the transaction is done.
  interval_set<uint64_t> txn_writes;
  auto record_write = [&](uint64_t offset, uint64_t length) {
    IOEX_ASSERT(!reads.intersects(offset, length),
                fmt::format("Write op (offset {}, length {} blocks) overlaps a "
                            "read that is still in progress; a barrier is "
                            "needed between them",
                            offset, length));
    IOEX_ASSERT(!writes.intersects(offset, length),
                fmt::format("Write op (offset {}, length {} blocks) overlaps "
                            "another write that is still in progress; a "
                            "barrier is needed between them",
                            offset, length));
    txn_writes.union_insert(offset, length);
  };

  // Read-family sub-ops only record ranges and assert validity; they do not
  // mutate object state. The returned data and extent maps are validated
  // against the model by RadosIo (see RadosIo::validate_subop).
  auto apply_compose_read = [&](ComposeReadOp& composeOp) {
    write_seeds.clear();
    for (auto& s : composeOp.subops) {
      switch (s.kind) {
        case SubOpKind::Read:
          IOEX_ASSERT(primary_created,
                      "Read op issued to an object that does not exist");
          record_read(s.offset, s.length, /*assert_in_range=*/true);
          break;
        case SubOpKind::SparseRead:
          // Mirrors standalone SparseRead: skip created/size asserts so it can
          // target a pre-existing object of unknown size (interactive mode).
          record_read(s.offset, s.length, /*assert_in_range=*/false);
          break;
        case SubOpKind::Mapext:
          IOEX_ASSERT(primary_created,
                      "Mapext op issued to an object that does not exist");
          if (s.length > 0) {
            record_read(s.offset, s.length, /*assert_in_range=*/false);
          }
          break;
        default:
          throw ceph::io_exerciser::IoException(
              "ComposeRead op contains a write sub-op; only read, sparseread "
              "and mapext sub-ops are allowed");
          break;
      }
    }
    num_io++;
  };

  // Per-primitive write-family model updates for compose sub-ops. Each assumes
  // the transaction-level checks (exclusivity, auto-create) in
  // apply_compose_write have already been done. With expect_failure the
  // transaction rolls back, so object state is left unchanged.
  auto apply_write_subop = [&](ComposeSubOp& s, bool expect_failure) {
    if (s.kind == SubOpKind::Append) {
      // Resolve the append offset to the current object size now, so the
      // RadosIo pass (which runs after this) writes at the same offset.
      s.offset = primary_contents.size();
    }
    record_write(s.offset, s.length);
    if (expect_failure) {
      // Still seed write_seeds so the RadosIo pass can generate the
      // (ultimately discarded) write data without get_seed() running off the
      // end of a not-yet-resized object. Do NOT touch primary_contents /
      // allocation: the transaction rolls back, and write_seeds is cleared at
      // the start of the next op.
      for (uint64_t b = s.offset; b < s.offset + s.length; b++) {
        write_seeds[b] = generate_random();
      }
      return;
    }
    uint64_t alloc_end = (allocation_mode == AllocationMode::ErasureCoded)
                             ? p2roundup(s.offset + s.length, ec_alloc_unit)
                             : s.offset + s.length;
    ensure_size(alloc_end);
    for (uint64_t b = s.offset; b < s.offset + s.length; b++) {
      int seed = generate_random();
      primary_contents[b] = seed;
      write_seeds[b] = seed;
    }
    mark_allocated(s.offset, s.length);
  };

  auto apply_zero_subop = [&](const ComposeSubOp& s, bool expect_failure) {
    record_write(s.offset, s.length);
    if (expect_failure) {
      return;
    }
    zero_with_allocation(s.offset, s.offset + s.length);
    if (s.offset + s.length >= primary_contents.size()) {
      primary_contents.resize(s.offset);
      primary_allocated.resize(s.offset);
    }
  };

  // Writes literal zeros: unlike Zero the range stays allocated, and the data
  // reads back as seed 0, so no write_seeds are needed (RadosIo does not call
  // generate_data for it).
  auto apply_write_zero_data_subop = [&](const ComposeSubOp& s,
                                         bool expect_failure) {
    record_write(s.offset, s.length);
    if (expect_failure) {
      return;
    }
    uint64_t alloc_end = (allocation_mode == AllocationMode::ErasureCoded)
                             ? p2roundup(s.offset + s.length, ec_alloc_unit)
                             : s.offset + s.length;
    ensure_size(alloc_end);
    std::fill(std::next(primary_contents.begin(), s.offset),
              std::next(primary_contents.begin(), s.offset + s.length), 0);
    mark_allocated(s.offset, s.length);
  };

  auto apply_truncate_subop = [&](const ComposeSubOp& s, bool expect_failure) {
    if (expect_failure) {
      return;
    }
    apply_truncate(s.size);
  };

  auto apply_create_subop = [&](const ComposeSubOp& s, bool expect_failure) {
    IOEX_ASSERT(!primary_created,
                "Create op issued for an object that already exists");
    primary_created = true;
    if (expect_failure) {
      // Seed write_seeds so the RadosIo pass can generate the (discarded)
      // create data without get_seed() running off the end of the
      // rolled-back object. See apply_write_subop.
      for (uint64_t b = 0; b < s.size; b++) {
        write_seeds[b] = generate_random();
      }
      return;
    }
    primary_contents.resize(s.size);
    primary_allocated.resize(s.size, true);
    for (uint64_t b = 0; b < s.size; b++) {
      primary_contents[b] = generate_random();
    }
  };

  auto apply_remove_subop = [&](bool expect_failure) {
    if (expect_failure) {
      return;
    }
    primary_created = false;
    primary_contents.resize(0);
    primary_allocated.resize(0);
  };

  auto apply_compose_write = [&](ComposeWriteOp& composeOp) {
    write_seeds.clear();

    // Truncate/Create/Remove require exclusive access to the object, matching
    // the standalone ops and the hand-written combos (TruncateWrite etc.).
    bool needs_exclusive = false;
    bool has_create = false;
    bool has_mutating_write = false;
    for (auto& s : composeOp.subops) {
      switch (s.kind) {
        case SubOpKind::Remove:
          // Standalone Remove with --dont_delete_objects renames the object
          // instead of removing it; that cannot be expressed inside a single
          // transaction, so reject it rather than silently deleting.
          if (!delete_objects) {
            throw ceph::io_exerciser::IoException(
                "Remove sub-op in ComposeWrite is not supported with "
                "dont_delete_objects");
          }
          [[fallthrough]];
        case SubOpKind::Truncate:
          needs_exclusive = true;
          has_mutating_write = true;
          break;
        case SubOpKind::Create:
          needs_exclusive = true;
          has_create = true;
          break;
        case SubOpKind::Write:
        case SubOpKind::Append:
        case SubOpKind::Zero:
        case SubOpKind::WriteZeroData:
          has_mutating_write = true;
          break;
        default:
          throw ceph::io_exerciser::IoException(
              "ComposeWrite op contains a read sub-op; read, sparseread and "
              "mapext sub-ops must be issued in a ComposeRead op");
          break;
      }
    }
    if (needs_exclusive) {
      IOEX_ASSERT(reads.empty(),
                  "Truncate, create and remove ops cannot run while a read "
                  "is still in progress; a barrier is needed before them");
      IOEX_ASSERT(writes.empty(),
                  "Truncate, create and remove ops cannot run while a write "
                  "is still in progress; a barrier is needed before them");
    }

    const bool expect_failure = composeOp.expect_failure;

    // A transaction expected to fail must still be a valid one, so (like the
    // standalone FailedWrite ops) the object must already exist unless the
    // transaction itself creates it.
    if (expect_failure && !has_create) {
      IOEX_ASSERT(primary_created,
                  "Write op that is expected to fail was issued to an object "
                  "that does not exist; the object must already exist unless "
                  "the same op creates it");
    }

    // Auto-create on first mutating write, mirroring librados, unless the
    // compose explicitly creates the object. A failed transaction rolls back,
    // so it must not create the object (matches FailedWrite requiring the
    // object to already exist).
    if (!expect_failure && !has_create && !primary_created &&
        has_mutating_write) {
      primary_created = true;
    }

    for (auto& s : composeOp.subops) {
      switch (s.kind) {
        case SubOpKind::Append:
          [[fallthrough]];
        case SubOpKind::Write:
          apply_write_subop(s, expect_failure);
          break;
        case SubOpKind::Zero:
          apply_zero_subop(s, expect_failure);
          break;
        case SubOpKind::WriteZeroData:
          apply_write_zero_data_subop(s, expect_failure);
          break;
        case SubOpKind::Truncate:
          apply_truncate_subop(s, expect_failure);
          break;
        case SubOpKind::Create:
          apply_create_subop(s, expect_failure);
          break;
        case SubOpKind::Remove:
          apply_remove_subop(expect_failure);
          break;
        default:
          throw ceph::io_exerciser::IoException(
              "ComposeWrite op contains a read sub-op; read, sparseread and "
              "mapext sub-ops must be issued in a ComposeRead op");
          break;
      }
    }
    // Make this transaction's ranges visible to conflict checks of later ops.
    writes.union_of(txn_writes);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::Barrier:
      reads.clear();
      writes.clear();
      write_seeds.clear();
      break;

    case OpType::Swap: {
      bool temp = primary_created;
      primary_created = secondary_created;
      secondary_created = temp;
      primary_contents.swap(secondary_contents);
      primary_allocated.swap(secondary_allocated);
      reads.clear();
      writes.clear();
      write_seeds.clear();
    } break;

    case OpType::Copy:
      IOEX_ASSERT(primary_created,
                  "Copy op source object does not exist");
      IOEX_ASSERT(secondary_created,
                  "Copy op destination object does not exist");
      IOEX_ASSERT(reads.empty(),
                  "Copy op cannot run while a read is still in progress; a "
                  "barrier is needed before it");
      IOEX_ASSERT(writes.empty(),
                  "Copy op cannot run while a write is still in progress; a "
                  "barrier is needed before it");
      write_seeds.clear();
      // The target object may be larger than the source - however, it will be replaced by a new object rather than overwriting
      // and padding the old object. Therefore, the target object should now be the same size as the source object.
      secondary_contents.resize(primary_contents.size());
      secondary_allocated.resize(primary_allocated.size());
      std::copy(primary_contents.begin(), primary_contents.end(), secondary_contents.begin());
      std::copy(primary_allocated.begin(), primary_allocated.end(), secondary_allocated.begin());
      break;

    case OpType::Remove: {
      IOEX_ASSERT(primary_created,
                  "Remove op issued for an object that does not exist");
      IOEX_ASSERT(reads.empty(),
                  "Remove op cannot run while a read is still in progress; a "
                  "barrier is needed before it");
      IOEX_ASSERT(writes.empty(),
                  "Remove op cannot run while a write is still in progress; a "
                  "barrier is needed before it");
      write_seeds.clear();
      if (!delete_objects) {
        const std::string new_primary_oid = primary_oid_base + "_" + std::to_string(++num_objects);
        set_primary_oid(new_primary_oid);
      }
      primary_created = false;
      primary_contents.resize(0);
      primary_allocated.resize(0);
    } break;

    case OpType::ComposeRead:
      apply_compose_read(static_cast<ComposeReadOp&>(op));
      break;

    case OpType::ComposeWrite:
      apply_compose_write(static_cast<ComposeWriteOp&>(op));
      break;

    default:
      break;
  }
}
