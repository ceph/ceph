#include "ObjectModel.h"
#include "IoOp.h"

#include "include/intarith.h"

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
  auto generate_random = [&rng = rng]() {
    constexpr int64_t min = 1;
    constexpr int64_t max = static_cast<int64_t>(std::numeric_limits<int>::max());
    constexpr uint64_t range = static_cast<uint64_t>(max - min + 1);
    uint64_t rand_value = rng();
    return static_cast<int64_t>(rand_value % range + min);
  };

  auto verify_and_record_read_op =
      [&primary_contents = primary_contents,
       &primary_created = primary_created,
       &num_io = num_io,
       &reads = reads,
       &writes = writes]<OpType opType, int N>(ReadWriteOp<opType, N>& readOp) {
        IOEX_ASSERT(primary_created);
        for (int i = 0; i < N; i++) {
          IOEX_ASSERT(readOp.offset[i] + readOp.length[i] <= primary_contents.size());
          // Not allowed: read overlapping with parallel write
          IOEX_ASSERT(!writes.intersects(readOp.offset[i], readOp.length[i]));
          reads.union_insert(readOp.offset[i], readOp.length[i]);
        }
        num_io++;
      };

  auto ensure_size = [&primary_contents = primary_contents,
                      &primary_allocated = primary_allocated](uint64_t size) {
    if (size > primary_contents.size()) {
      primary_contents.resize(size);
      primary_allocated.resize(size, false);
    }
  };

  const uint64_t ec_alloc_unit = std::max<uint64_t>(1, 4096 / block_size);
  const AllocationMode allocation_mode_local = allocation_mode;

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
  // Shared by the standalone Truncate op and the Truncate sub-op of a compose
  // write so the two stay in parity. Does not touch reads/writes/write_seeds -
  // callers handle those preconditions.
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
      IOEX_ASSERT(offset + length <= primary_contents.size());
    }
    IOEX_ASSERT(!writes.intersects(offset, length));
    reads.union_insert(offset, length);
  };

  // Record a write/zero sub-op's range (no overlap with a parallel read/write).
  auto record_write = [&](uint64_t offset, uint64_t length) {
    IOEX_ASSERT(!reads.intersects(offset, length));
    IOEX_ASSERT(!writes.intersects(offset, length));
    writes.union_insert(offset, length);
  };

  // Read-family sub-ops only record ranges and assert validity; they do not
  // mutate object state. Data/extent-map validation against the model is a
  // separate follow-up.
  auto apply_compose_read = [&](ComposeReadOp& composeOp) {
    write_seeds.clear();
    for (auto& s : composeOp.subops) {
      switch (s.kind) {
        case SubOpKind::Read:
          IOEX_ASSERT(primary_created);
          record_read(s.offset, s.length, /*assert_in_range=*/true);
          break;
        case SubOpKind::SparseRead:
          // Mirrors standalone SparseRead: skip created/size asserts so it can
          // target a pre-existing object of unknown size (interactive mode).
          record_read(s.offset, s.length, /*assert_in_range=*/false);
          break;
        case SubOpKind::Mapext:
          IOEX_ASSERT(primary_created);
          if (s.length > 0) {
            record_read(s.offset, s.length, /*assert_in_range=*/true);
          }
          break;
        default:
          throw ceph::io_exerciser::IoException("Read sub-op in ComposeRead");
          break;
      }
    }
    num_io++;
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
        case SubOpKind::Truncate:
        case SubOpKind::Remove:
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
          has_mutating_write = true;
          break;
        default:
          throw ceph::io_exerciser::IoException("Read sub-op in ComposeWrite");
          break;
      }
    }
    if (needs_exclusive) {
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
    }

    const bool expect_failure = composeOp.expect_failure;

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
          // Resolve the append offset to the current object size now, so the
          // RadosIo pass (which runs after this) writes at the same offset.
          s.offset = primary_contents.size();
          [[fallthrough]];
        case SubOpKind::Write:
          record_write(s.offset, s.length);
          // A failed transaction rolls back - leave object state unchanged.
          // The write itself is a valid librados write (it may legitimately
          // extend the object), so do not assert it lies within the object.
          if (expect_failure) {
            // Still seed write_seeds so the RadosIo pass can generate the
            // (ultimately discarded) write data without get_seed() running off
            // the end of a not-yet-resized object. Do NOT touch
            // primary_contents / allocation: the transaction rolls back, and
            // write_seeds is cleared at the start of the next op.
            for (uint64_t b = s.offset; b < s.offset + s.length; b++) {
              write_seeds[b] = generate_random();
            }
            break;
          }
          {
            uint64_t alloc_end =
                (allocation_mode == AllocationMode::ErasureCoded)
                    ? p2roundup(s.offset + s.length, ec_alloc_unit)
                    : s.offset + s.length;
            ensure_size(alloc_end);
            for (uint64_t b = s.offset; b < s.offset + s.length; b++) {
              int seed = generate_random();
              primary_contents[b] = seed;
              write_seeds[b] = seed;
            }
            mark_allocated(s.offset, s.length);
          }
          break;
        case SubOpKind::Zero:
          record_write(s.offset, s.length);
          if (expect_failure) {
            break;
          }
          zero_with_allocation(s.offset, s.offset + s.length);
          if (s.offset + s.length >= primary_contents.size()) {
            primary_contents.resize(s.offset);
            primary_allocated.resize(s.offset);
          }
          break;
        case SubOpKind::Truncate:
          if (expect_failure) {
            break;
          }
          apply_truncate(s.size);
          break;
        case SubOpKind::Create:
          IOEX_ASSERT(!primary_created);
          primary_created = true;
          if (expect_failure) {
            // Seed write_seeds so the RadosIo pass can generate the (discarded)
            // create data without get_seed() running off the end of the
            // rolled-back object. See the Write sub-op above.
            for (uint64_t b = 0; b < s.size; b++) {
              write_seeds[b] = generate_random();
            }
            break;
          }
          primary_contents.resize(s.size);
          primary_allocated.resize(s.size, true);
          for (uint64_t b = 0; b < s.size; b++) {
            primary_contents[b] = generate_random();
          }
          break;
        case SubOpKind::Remove:
          if (expect_failure) {
            break;
          }
          primary_created = false;
          primary_contents.resize(0);
          primary_allocated.resize(0);
          break;
        default:
          throw ceph::io_exerciser::IoException("Read sub-op in ComposeWrite");
          break;
      }
    }
    num_io++;
  };

  auto verify_write_and_record_and_generate_seed =
      [&generate_random, &primary_contents = primary_contents,
       &write_seeds = write_seeds,
       &primary_created = primary_created,
       &num_io = num_io,
       &reads = reads,
       &writes = writes,
       &ensure_size,
       &mark_allocated,
       allocation_mode_local,
       ec_alloc_unit]<OpType opType, int N>(ReadWriteOp<opType, N> writeOp) {
        // Auto-create the object on first write, mirroring librados semantics.
        if (!primary_created) {
          primary_created = true;
        }
        for (int i = 0; i < N; i++) {
          // Not allowed: write overlapping with parallel read or write
          IOEX_ASSERT(!reads.intersects(writeOp.offset[i], writeOp.length[i]));
          IOEX_ASSERT(!writes.intersects(writeOp.offset[i], writeOp.length[i]));
          writes.union_insert(writeOp.offset[i], writeOp.length[i]);
          uint64_t alloc_end =
               (allocation_mode_local == AllocationMode::ErasureCoded)
                   ? p2roundup(writeOp.offset[i] + writeOp.length[i],
                               ec_alloc_unit)
                   : writeOp.offset[i] + writeOp.length[i];
          ensure_size(alloc_end);
          for (uint64_t b = writeOp.offset[i];
               b < writeOp.offset[i] + writeOp.length[i]; b++) {
            int s = generate_random();
            primary_contents[b] = s;
            write_seeds[b] = s;
          }
          mark_allocated(writeOp.offset[i], writeOp.length[i]);
        }
        num_io++;
      };

  auto verify_zero_and_record =
      [&primary_created = primary_created,
       &primary_contents = primary_contents,
       &primary_allocated = primary_allocated,
       &num_io = num_io,
       &reads = reads,
       &writes = writes,
       &zero_with_allocation]<OpType opType, int N>(ReadWriteOp<opType, N> writeOp) {
         if (!primary_created) {
           primary_created = true;
         }
         for (int i = 0; i < N; i++) {
           IOEX_ASSERT(!reads.intersects(writeOp.offset[i], writeOp.length[i]));
           IOEX_ASSERT(!writes.intersects(writeOp.offset[i], writeOp.length[i]));
           writes.union_insert(writeOp.offset[i], writeOp.length[i]);
           zero_with_allocation(writeOp.offset[i], writeOp.offset[i] + writeOp.length[i]);
           if (writeOp.offset[i] + writeOp.length[i] >= primary_contents.size()) {
             primary_contents.resize(writeOp.offset[i]);
             primary_allocated.resize(writeOp.offset[i]);
           }
         }
         num_io++;
       };

  auto verify_failed_write_and_record =
      [&primary_contents = primary_contents,
       &primary_created = primary_created,
       &num_io = num_io,
       &reads = reads,
       &writes = writes]<OpType opType, int N>(ReadWriteOp<opType, N> writeOp) {
        // Ensure write should still be valid, even though we are expecting OSD
        // failure
        IOEX_ASSERT(primary_created);
        for (int i = 0; i < N; i++) {
          // Not allowed: write overlapping with parallel read or write
          IOEX_ASSERT(!reads.intersects(writeOp.offset[i], writeOp.length[i]));
          IOEX_ASSERT(!writes.intersects(writeOp.offset[i], writeOp.length[i]));
          writes.union_insert(writeOp.offset[i], writeOp.length[i]);
          IOEX_ASSERT(writeOp.offset[i] + writeOp.length[i] <= primary_contents.size());
        }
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
      IOEX_ASSERT(primary_created && secondary_created);
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      write_seeds.clear();
      // The target object may be larger than the source - however, it will be replaced by a new object rather than overwriting
      // and padding the old object. Therefore, the target object should now be the same size as the source object.
      secondary_contents.resize(primary_contents.size());
      secondary_allocated.resize(primary_allocated.size());
      std::copy(primary_contents.begin(), primary_contents.end(), secondary_contents.begin());
      std::copy(primary_allocated.begin(), primary_allocated.end(), secondary_allocated.begin());
      break;

    case OpType::Create:
      IOEX_ASSERT(!primary_created);
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      write_seeds.clear();
      primary_created = true;
      primary_contents.resize(static_cast<CreateOp&>(op).size);
      primary_allocated.resize(static_cast<CreateOp&>(op).size, true);
      std::generate(primary_contents.begin(), primary_contents.end(),
                    generate_random);
      break;

    case OpType::Truncate: {
      IOEX_ASSERT(primary_created);
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      write_seeds.clear();
      auto new_size = static_cast<TruncateOp&>(op).size;
      apply_truncate(new_size);
    } break;

    case OpType::Remove: {
      IOEX_ASSERT(primary_created);
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      write_seeds.clear();
      if (!delete_objects) {
        const std::string new_primary_oid = primary_oid_base + "_" + std::to_string(++num_objects);
        set_primary_oid(new_primary_oid);
      }
      primary_created = false;
      primary_contents.resize(0);
      primary_allocated.resize(0);
    } break;
      
    case OpType::Read: {
      write_seeds.clear();
      SingleReadOp& readOp = static_cast<SingleReadOp&>(op);
      verify_and_record_read_op(readOp);
    } break;
    case OpType::SparseRead: {
      // SparseRead skips primary_created/size assertions because it may target
      // a pre-existing object of unknown size (e.g. interactive mode).
      // Still track ranges for concurrent-io conflict detection.
      write_seeds.clear();
      SingleSparseReadOp& readOp = static_cast<SingleSparseReadOp&>(op);
      IOEX_ASSERT(!writes.intersects(readOp.offset[0], readOp.length[0]));
      reads.union_insert(readOp.offset[0], readOp.length[0]);
      num_io++;
    } break;
    case OpType::Read2: {
      write_seeds.clear();
      DoubleReadOp& readOp = static_cast<DoubleReadOp&>(op);
      verify_and_record_read_op(readOp);
    } break;
    case OpType::Read3: {
      write_seeds.clear();
      TripleReadOp& readOp = static_cast<TripleReadOp&>(op);
      verify_and_record_read_op(readOp);
    } break;

    case OpType::Write: {
      SingleWriteOp& writeOp = static_cast<SingleWriteOp&>(op);
      verify_write_and_record_and_generate_seed(writeOp);
    } break;
    case OpType::Write2: {
      DoubleWriteOp& writeOp = static_cast<DoubleWriteOp&>(op);
      verify_write_and_record_and_generate_seed(writeOp);
    } break;
    case OpType::Write3: {
      TripleWriteOp& writeOp = static_cast<TripleWriteOp&>(op);
      verify_write_and_record_and_generate_seed(writeOp);
    } break;

    case OpType::Append: {
      SingleAppendOp& appendOp = static_cast<SingleAppendOp&>(op);
      appendOp.offset[0] = primary_contents.size();
      verify_write_and_record_and_generate_seed(appendOp);
    } break;

    case OpType::TruncateWrite: {
      if (!primary_created) {
        primary_created = true;
      }
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      SingleTruncateWriteOp& truncWriteOp = static_cast<SingleTruncateWriteOp&>(op);
      // Blocks that the truncate adds have seed 0, so they read as zeros.
      primary_contents.resize(truncWriteOp.size);
      primary_allocated.resize(truncWriteOp.size, false);
      // Now apply the write operations
      for (int i = 0; i < 1; i++) {
        IOEX_ASSERT(!reads.intersects(truncWriteOp.offset[i], truncWriteOp.length[i]));
        IOEX_ASSERT(!writes.intersects(truncWriteOp.offset[i], truncWriteOp.length[i]));
        writes.union_insert(truncWriteOp.offset[i], truncWriteOp.length[i]);
        if (truncWriteOp.offset[i] + truncWriteOp.length[i] > primary_contents.size()) {
          primary_contents.resize(truncWriteOp.offset[i] + truncWriteOp.length[i]);
          primary_allocated.resize(truncWriteOp.offset[i] + truncWriteOp.length[i], false);
        }
        for (uint64_t b = truncWriteOp.offset[i];
             b < truncWriteOp.offset[i] + truncWriteOp.length[i]; b++) {
          int s = generate_random();
          primary_contents[b] = s;
          write_seeds[b] = s;
        }
        mark_allocated(truncWriteOp.offset[i], truncWriteOp.length[i]);
      }
      num_io++;
    } break;
    case OpType::TruncateWrite2: {
      if (!primary_created) {
        primary_created = true;
      }
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      DoubleTruncateWriteOp& truncWriteOp = static_cast<DoubleTruncateWriteOp&>(op);
      // Blocks that the truncate adds have seed 0, so they read as zeros.
      primary_contents.resize(truncWriteOp.size);
      primary_allocated.resize(truncWriteOp.size, false);
      // Now apply the write operations
      for (int i = 0; i < 2; i++) {
        IOEX_ASSERT(!reads.intersects(truncWriteOp.offset[i], truncWriteOp.length[i]));
        IOEX_ASSERT(!writes.intersects(truncWriteOp.offset[i], truncWriteOp.length[i]));
        writes.union_insert(truncWriteOp.offset[i], truncWriteOp.length[i]);
        if (truncWriteOp.offset[i] + truncWriteOp.length[i] > primary_contents.size()) {
          primary_contents.resize(truncWriteOp.offset[i] + truncWriteOp.length[i]);
          primary_allocated.resize(truncWriteOp.offset[i] + truncWriteOp.length[i], false);
        }
        for (uint64_t b = truncWriteOp.offset[i];
             b < truncWriteOp.offset[i] + truncWriteOp.length[i]; b++) {
          int s = generate_random();
          primary_contents[b] = s;
          write_seeds[b] = s;
        }
        mark_allocated(truncWriteOp.offset[i], truncWriteOp.length[i]);
      }
      num_io++;
    } break;
    case OpType::TruncateWrite3: {
      if (!primary_created) {
        primary_created = true;
      }
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      TripleTruncateWriteOp& truncWriteOp = static_cast<TripleTruncateWriteOp&>(op);
      // Blocks that the truncate adds have seed 0, so they read as zeros.
      primary_contents.resize(truncWriteOp.size);
      primary_allocated.resize(truncWriteOp.size, false);
      // Now apply the write operations
      for (int i = 0; i < 3; i++) {
        IOEX_ASSERT(!reads.intersects(truncWriteOp.offset[i], truncWriteOp.length[i]));
        IOEX_ASSERT(!writes.intersects(truncWriteOp.offset[i], truncWriteOp.length[i]));
        writes.union_insert(truncWriteOp.offset[i], truncWriteOp.length[i]);
        if (truncWriteOp.offset[i] + truncWriteOp.length[i] > primary_contents.size()) {
          primary_contents.resize(truncWriteOp.offset[i] + truncWriteOp.length[i]);
          primary_allocated.resize(truncWriteOp.offset[i] + truncWriteOp.length[i], false);
        }
        for (uint64_t b = truncWriteOp.offset[i];
             b < truncWriteOp.offset[i] + truncWriteOp.length[i]; b++) {
          int s = generate_random();
          primary_contents[b] = s;
          write_seeds[b] = s;
        }
        mark_allocated(truncWriteOp.offset[i], truncWriteOp.length[i]);
      }
      num_io++;
    } break;

    case OpType::FailedWrite: {
      IOEX_ASSERT(primary_created);
      write_seeds.clear();
      SingleWriteOp& writeOp = static_cast<SingleWriteOp&>(op);
      verify_failed_write_and_record(writeOp);
    } break;
    case OpType::FailedWrite2: {
      IOEX_ASSERT(primary_created);
      write_seeds.clear();
      DoubleWriteOp& writeOp = static_cast<DoubleWriteOp&>(op);
      verify_failed_write_and_record(writeOp);
    } break;
    case OpType::FailedWrite3: {
      IOEX_ASSERT(primary_created);
      write_seeds.clear();
      TripleWriteOp& writeOp = static_cast<TripleWriteOp&>(op);
      verify_failed_write_and_record(writeOp);
    } break;
    case OpType::WriteTruncate: {
      // A successful write auto-creates the object, mirroring librados (and
      // plain Write / TruncateWrite above). The FailedWriteTruncate variants
      // below still require an existing object, since they roll back.
      if (!primary_created) {
        primary_created = true;
      }
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      SingleWriteTruncateOp& writeTruncOp = static_cast<SingleWriteTruncateOp&>(op);
      IOEX_ASSERT(!reads.intersects(writeTruncOp.offset, writeTruncOp.length));
      IOEX_ASSERT(!writes.intersects(writeTruncOp.offset, writeTruncOp.length));
      writes.union_insert(writeTruncOp.offset, writeTruncOp.length);
      if (writeTruncOp.offset + writeTruncOp.length > primary_contents.size()) {
        primary_contents.resize(writeTruncOp.offset + writeTruncOp.length);
      }
      for (uint64_t b = writeTruncOp.offset;
           b < writeTruncOp.offset + writeTruncOp.length; b++) {
        int s = generate_random();
        primary_contents[b] = s;
        write_seeds[b] = s;
      }
      primary_contents.resize(writeTruncOp.size[0]);
      num_io++;
    } break;
    case OpType::WriteTruncate2: {
      // A successful write auto-creates the object (see WriteTruncate above).
      if (!primary_created) {
        primary_created = true;
      }
      IOEX_ASSERT(reads.empty());
      IOEX_ASSERT(writes.empty());
      DoubleWriteTruncateOp& writeTruncOp = static_cast<DoubleWriteTruncateOp&>(op);
      IOEX_ASSERT(!reads.intersects(writeTruncOp.offset, writeTruncOp.length));
      IOEX_ASSERT(!writes.intersects(writeTruncOp.offset, writeTruncOp.length));
      writes.union_insert(writeTruncOp.offset, writeTruncOp.length);
      if (writeTruncOp.offset + writeTruncOp.length > primary_contents.size()) {
        primary_contents.resize(writeTruncOp.offset + writeTruncOp.length);
      }
      for (uint64_t b = writeTruncOp.offset;
           b < writeTruncOp.offset + writeTruncOp.length; b++) {
        int s = generate_random();
        primary_contents[b] = s;
        write_seeds[b] = s;
      }
      for (int i = 0; i < 2; i++) {
        primary_contents.resize(writeTruncOp.size[i]);
      }
      num_io++;
    } break;
    case OpType::FailedWriteTruncate: {
      IOEX_ASSERT(primary_created);
      write_seeds.clear();
      SingleFailedWriteTruncateOp& writeTruncOp = static_cast<SingleFailedWriteTruncateOp&>(op);
      IOEX_ASSERT(!reads.intersects(writeTruncOp.offset, writeTruncOp.length));
      IOEX_ASSERT(!writes.intersects(writeTruncOp.offset, writeTruncOp.length));
      writes.union_insert(writeTruncOp.offset, writeTruncOp.length);
      IOEX_ASSERT(writeTruncOp.offset + writeTruncOp.length <= primary_contents.size());
      num_io++;
    } break;
    case OpType::FailedWriteTruncate2: {
      IOEX_ASSERT(primary_created);
      write_seeds.clear();
      DoubleFailedWriteTruncateOp& writeTruncOp = static_cast<DoubleFailedWriteTruncateOp&>(op);
      IOEX_ASSERT(!reads.intersects(writeTruncOp.offset, writeTruncOp.length));
      IOEX_ASSERT(!writes.intersects(writeTruncOp.offset, writeTruncOp.length));
      writes.union_insert(writeTruncOp.offset, writeTruncOp.length);
      IOEX_ASSERT(writeTruncOp.offset + writeTruncOp.length <= primary_contents.size());
      num_io++;
    } break;
    case OpType::WriteZeroData: {
      WriteZeroDataOp& wzdOp = static_cast<WriteZeroDataOp&>(op);
      if (!primary_created) {
        primary_created = true;
      }
      IOEX_ASSERT(!reads.intersects(wzdOp.offset[0], wzdOp.length[0]));
      IOEX_ASSERT(!writes.intersects(wzdOp.offset[0], wzdOp.length[0]));
      writes.union_insert(wzdOp.offset[0], wzdOp.length[0]);
      {
        uint64_t alloc_end =
            (allocation_mode == AllocationMode::ErasureCoded)
                ? p2roundup(wzdOp.offset[0] + wzdOp.length[0], ec_alloc_unit)
                : wzdOp.offset[0] + wzdOp.length[0];
        ensure_size(alloc_end);
      }
      std::fill(std::next(primary_contents.begin(), wzdOp.offset[0]),
                std::next(primary_contents.begin(),
                          wzdOp.offset[0] + wzdOp.length[0]),
                0);
      mark_allocated(wzdOp.offset[0], wzdOp.length[0]);
      num_io++;
    } break;
    case OpType::Zero: {
      ZeroOp& zeroOp = static_cast<ZeroOp&>(op);
      verify_zero_and_record(zeroOp);
    } break;
    case OpType::Zero2: {
      DoubleZeroOp& zeroOp = static_cast<DoubleZeroOp&>(op);
      verify_zero_and_record(zeroOp);
    } break;
    case OpType::WriteAndZero: {
      if (!primary_created) {
        primary_created = true;
      }
      WriteAndZeroOp& wzOp = static_cast<WriteAndZeroOp&>(op);
      IOEX_ASSERT(!reads.intersects(wzOp.write_offset, wzOp.write_length));
      IOEX_ASSERT(!writes.intersects(wzOp.write_offset, wzOp.write_length));
      IOEX_ASSERT(!reads.intersects(wzOp.zero_offset, wzOp.zero_length));
      IOEX_ASSERT(!writes.intersects(wzOp.zero_offset, wzOp.zero_length));
      writes.union_insert(wzOp.write_offset, wzOp.write_length);
      writes.union_insert(wzOp.zero_offset, wzOp.zero_length);
      uint64_t write_end = wzOp.write_offset + wzOp.write_length;
      {
        uint64_t alloc_end =
            (allocation_mode == AllocationMode::ErasureCoded)
                ? p2roundup(write_end, ec_alloc_unit)
                : write_end;
        ensure_size(alloc_end);
      }
      std::generate(std::next(primary_contents.begin(), wzOp.write_offset),
                    std::next(primary_contents.begin(), write_end),
                    generate_random);
      mark_allocated(wzOp.write_offset, wzOp.write_length);
      zero_with_allocation(wzOp.zero_offset, wzOp.zero_offset + wzOp.zero_length);
      if (wzOp.zero_offset + wzOp.zero_length >= primary_contents.size()) {
        primary_contents.resize(wzOp.zero_offset);
        primary_allocated.resize(wzOp.zero_offset);
      }
      num_io++;
    } break;
    case OpType::ZeroAndTruncate: {
      if (!primary_created) {
        primary_created = true;
      }
      ZeroAndTruncateOp& ztOp = static_cast<ZeroAndTruncateOp&>(op);
      IOEX_ASSERT(!reads.intersects(ztOp.zero_offset, ztOp.zero_length));
      IOEX_ASSERT(!writes.intersects(ztOp.zero_offset, ztOp.zero_length));
      writes.union_insert(ztOp.zero_offset, ztOp.zero_length);
      ensure_size(ztOp.zero_offset + ztOp.zero_length);
      if (ztOp.zero_offset + ztOp.zero_length >= primary_contents.size()) {
        primary_contents.resize(ztOp.zero_offset);
        primary_allocated.resize(ztOp.zero_offset);
      } else {
        zero_with_allocation(ztOp.zero_offset, ztOp.zero_offset + ztOp.zero_length);
      }
      primary_contents.resize(ztOp.truncate_size);
      primary_allocated.resize(ztOp.truncate_size, false);
      num_io++;
    } break;
    case OpType::Mapext: {
      MapextOp& mop = static_cast<MapextOp&>(op);
      IOEX_ASSERT(primary_created);
      if (mop.length[0] > 0) {
        IOEX_ASSERT(!writes.intersects(mop.offset[0], mop.length[0]));
        reads.union_insert(mop.offset[0], mop.length[0]);
      }
      num_io++;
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
