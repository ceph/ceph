#include "IoSequence.h"

#include "IoException.h"
#include <algorithm>
#include <functional>
#include <set>
#include <array>

#include <iostream>

using IoOp = ceph::io_exerciser::IoOp;
using OpType = ceph::io_exerciser::OpType;
using Sequence = ceph::io_exerciser::Sequence;
using IoSequence = ceph::io_exerciser::IoSequence;

std::ostream& ceph::io_exerciser::operator<<(std::ostream& os,
                                             const Sequence& seq) {
  const int i = static_cast<int>(seq);
  if (i < 0 || i >= sequence_count()) {
    os << "SEQUENCE_END";
  } else {
    os << io_sequence_registry()[i].name;
  }
  return os;
}

bool IoSequence::is_supported(Sequence sequence) const {
  // A sequence is supported on a replicated pool iff it has a replicated
  // factory. EC-only sequences (EcFailedWriteRollbackSeq,
  // EcWriteTruncateRollbackSeq) have none.
  const int i = static_cast<int>(sequence);
  if (i < 0 || i >= sequence_count()) {
    return false;
  }
  return static_cast<bool>(io_sequence_registry()[i].make_replicated);
}

namespace ceph {
namespace io_exerciser {

// ---------------------------------------------------------------------------
// The single ordered sequence registry.
//
// This list is the source of truth for which sequences exist, their order, and
// their ids: a sequence's id is simply its index here. To add a sequence,
// append one entry at the end and define its class - nothing else refers to the
// id by number. The list is APPEND-ONLY so existing ids (and "-s" selections)
// stay stable; prefer a short descriptive name over a number for new entries.
// ---------------------------------------------------------------------------
const std::vector<SequenceEntry>& io_sequence_registry() {
  // Helper that builds a replicated-pool factory for a concrete sequence type.
  auto make = []<typename T>() -> ReplicatedSequenceFactory {
    return [](std::pair<int, int> obj_size_range, int seed,
              bool check_consistency) -> std::unique_ptr<IoSequence> {
      return std::make_unique<T>(obj_size_range, seed, check_consistency);
    };
  };

  // EC-only sentinel: no replicated factory (EcIoSequence builds these).
  static const ReplicatedSequenceFactory ec_only = nullptr;

  static const std::vector<SequenceEntry> registry = {
      {"SequentialRead", make.operator()<SequentialReadSeq>(), EcSupport::ReadInject},
      {"RandomReadWrite", make.operator()<RandomReadWriteSeq>(), EcSupport::ReadInject},
      {"ReadOffsetLength", make.operator()<ReadOffsetLengthSeq>(), EcSupport::ReadInject},
      {"Read2Region", make.operator()<Read2RegionSeq>(), EcSupport::ReadInject},
      {"Read3Region", make.operator()<Read3RegionSeq>(), EcSupport::ReadInject},
      {"SequentialWrite", make.operator()<SequentialWriteSeq>(), EcSupport::ReadInject},
      {"SequentialWriteAligned", make.operator()<SequentialWriteAlignedSeq>(), EcSupport::ReadInject},
      {"Write2Region", make.operator()<Write2RegionSeq>(), EcSupport::ReadInject},
      {"Write3Region", make.operator()<Write3RegionSeq>(), EcSupport::ReadInject},
      {"WriteOffsetLength", make.operator()<WriteOffsetLengthSeq>(), EcSupport::ReadInject},
      {"EcFailedWriteRollback", ec_only, EcSupport::EcFailedWriteRollbackOnly},
      {"Append", make.operator()<AppendSeq>(), EcSupport::ReadInject},
      {"OverwriteAppend", make.operator()<OverwriteAppendSeq>(), EcSupport::ReadInject},
      {"GapAppend", make.operator()<GapAppendSeq>(), EcSupport::ReadInject},
      {"GapSteppedWrite", make.operator()<GapSteppedWriteSeq>(), EcSupport::ReadInject},
      {"WriteCopyResizeRead", make.operator()<WriteCopyResizeReadSeq>(), EcSupport::ReadInject},
      {"TruncateWriteConsistency", make.operator()<TruncateWriteConsistencySeq>(), EcSupport::ReadInject},
      {"TruncateWritePermutation", make.operator()<TruncateWritePermutationSeq>(), EcSupport::ReadInject},
      {"WriteTruncate", make.operator()<WriteTruncateSeq>(), EcSupport::ReadInject},
      {"EcWriteTruncateRollback", ec_only, EcSupport::EcWriteTruncateRollbackOnly},
      {"WriteAndZero", make.operator()<WriteAndZeroSeq>(), EcSupport::ReadInject},
      {"ZeroMisaligned", make.operator()<ZeroMisalignedSeq>(), EcSupport::ReadInject},
      {"DoubleZero", make.operator()<DoubleZeroSeq>(), EcSupport::ReadInject},
      {"ZeroAndTruncate", make.operator()<ZeroAndTruncateSeq>(), EcSupport::ReadInject},
      {"MapextLayouts", make.operator()<MapextLayoutsSeq>(), EcSupport::Direct},
      {"WriteComposeSmoke", make.operator()<WriteComposeSmokeSeq>(), EcSupport::Direct},
      {"ReadComposeSmoke", make.operator()<ReadComposeSmokeSeq>(), EcSupport::Direct},
  };
  return registry;
}

int sequence_count() {
  return static_cast<int>(io_sequence_registry().size());
}

Sequence sequence_end() { return static_cast<Sequence>(sequence_count()); }

std::optional<Sequence> find_sequence_by_name(std::string_view name) {
  const auto& registry = io_sequence_registry();
  for (size_t i = 0; i < registry.size(); i++) {
    if (registry[i].name == name) {
      return static_cast<Sequence>(i);
    }
  }
  return std::nullopt;
}

}  // namespace io_exerciser
}  // namespace ceph

std::unique_ptr<IoSequence> IoSequence::generate_sequence(
    Sequence s, std::pair<int, int> obj_size_range, int seed, bool check_consistency) {
  const int i = static_cast<int>(s);
  if (i < 0 || i >= sequence_count()) {
    return nullptr;
  }
  const SequenceEntry& entry = io_sequence_registry()[i];
  if (!entry.make_replicated) {
    throw ceph::io_exerciser::IoException(
        std::string("Sequence ") + std::string(entry.name) +
        " is only supported for erasure coded pools through the EcIoSequence "
        "interface");
  }
  std::unique_ptr<IoSequence> seq =
      entry.make_replicated(obj_size_range, seed, check_consistency);
  seq->set_id(s);
  return seq;
}

IoSequence::IoSequence(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : min_obj_size(obj_size_range.first),
      max_obj_size(obj_size_range.second),
      create(false),
      barrier(false),
      done(false),
      remove(false),
      consistency(false),
      consistency_in_progress(false),
      consistency_request_sent(false),
      check_consistency(check_consistency),
      swap(false),
      obj_size(min_obj_size),
      step(-1),
      seed(seed) {
  rng.seed(seed);
}

std::string ceph::io_exerciser::IoSequence::get_name_with_seqseed() const {
  return get_name() + " (seqseed " + std::to_string(get_seed()) + ")";
}

Sequence IoSequence::get_id() const { return id; }

void IoSequence::set_id(Sequence s) { id = s; }

int IoSequence::get_step() const { return step; }

int IoSequence::get_seed() const { return seed; }

void IoSequence::set_min_object_size(uint64_t size) {
  min_obj_size = size;
  if (obj_size < size) {
    obj_size = size;
    if (obj_size > max_obj_size) {
      done = true;
    }
  }
}

void IoSequence::set_max_object_size(uint64_t size) {
  max_obj_size = size;
  if (obj_size > size) {
    done = true;
  }
}

void IoSequence::select_random_object_size() {
  if (max_obj_size != min_obj_size) {
    obj_size = min_obj_size + rng(max_obj_size - min_obj_size);
  }
}

std::unique_ptr<IoOp> IoSequence::increment_object_size() {
  obj_size++;
  if (obj_size > max_obj_size) {
    done = true;
  }
  create = true;
  barrier = true;
  remove = true;
  return BarrierOp::generate();
}

std::unique_ptr<IoOp> IoSequence::process_remove() {
  if (check_consistency) {
    if (!consistency_in_progress) {
      consistency_in_progress = true;
      consistency_request_sent = true;
      return ConsistencyOp::generate();
    }

    if (consistency_request_sent) {
      consistency_request_sent = false;
      return BarrierOp::generate();
    }
  }

  // Getting here means consistency and barriers have been applied if required
  remove = false;
  consistency_in_progress = false;
  return RemoveOp::generate();
}

Sequence IoSequence::getNextSupportedSequenceId() const {
  Sequence sequence = get_id();
  ++sequence;
  for (; sequence < sequence_end(); ++sequence) {
    if (is_supported(sequence)) {
      return sequence;
    }
  }

  return sequence_end();
}
std::unique_ptr<IoOp> IoSequence::next() {
  step++;
  if (remove) {
    return process_remove();
  }
  if (barrier) {
    barrier = false;
    return BarrierOp::generate();
  }
  if (consistency) {
    consistency = false;
    barrier = true;
    return ConsistencyOp::generate();
  }
  if (done) {
    return DoneOp::generate();
  }
  if (swap) {
    swap = false;
    return SwapOp::generate();
  }
  if (create) {
    create = false;
    barrier = true;
    return CreateOp::generate(obj_size);
  }
  return _next();
}

ceph::io_exerciser::SequentialReadSeq::SequentialReadSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset(0) {
  // SequentialReadSeq is read-only: the object must be explicitly created before any read.
  create = true;
  select_random_object_size();
  length = 1 + rng(obj_size - 1);
}

std::string ceph::io_exerciser::SequentialReadSeq::get_name() const {
  return "Sequential reads of length " + std::to_string(length) +
         " with queue depth 1";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::SequentialReadSeq::_next() {
  std::unique_ptr<IoOp> r;
  if (offset >= obj_size) {
    done = true;
    barrier = true;
    remove = true;
    return BarrierOp::generate();
  }
  if (offset + length > obj_size) {
    r = SingleReadOp::generate(offset, obj_size - offset);
  } else {
    r = SingleReadOp::generate(offset, length);
  }
  offset += length;
  return r;
}

ceph::io_exerciser::RandomReadWriteSeq::RandomReadWriteSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  // RandomReadWriteSeq may issue a read as its first op (random read/write mix), so the
  // object must be explicitly created up front.
  create = true;
  select_random_object_size();
  count = 3 * obj_size;
}

std::string ceph::io_exerciser::RandomReadWriteSeq::get_name() const {
  return "Random offset, random length read/write I/O with queue depth 1";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::RandomReadWriteSeq::_next() {
  barrier = true;
  if (count-- == 0) {
    done = true;
    remove = true;
    return BarrierOp::generate();
  }

  uint64_t offset = rng(obj_size - 1);
  uint64_t length = 1 + rng(obj_size - 1 - offset);

  if (rng(2) != 0) {
    return SingleWriteOp::generate(offset, length);
  } else {
    return SingleReadOp::generate(offset, length);
  }
}

ceph::io_exerciser::ReadOffsetLengthSeq::ReadOffsetLengthSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset(0), length(0) {
  // ReadOffsetLengthSeq is read-only: the object must be explicitly created before any read.
  create = true;
}

std::string ceph::io_exerciser::ReadOffsetLengthSeq::get_name() const {
  return "Permutations of offset and length read I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::ReadOffsetLengthSeq::_next() {
  length++;
  if (length > obj_size - offset) {
    length = 1;
    offset++;
    if (offset >= obj_size) {
      offset = 0;
      length = 0;
      return increment_object_size();
    }
  }
  return SingleReadOp::generate(offset, length);
}

ceph::io_exerciser::Read2RegionSeq::Read2RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset1(0), offset2(0) {
  // Read2RegionSeq is read-only: the object must be explicitly created before any read.
  create = true;
  set_min_object_size(2);
}

std::string ceph::io_exerciser::Read2RegionSeq::get_name() const {
  return "Permutations of offset 2-region 1-block read I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Read2RegionSeq::_next() {
  offset2++;
  if (offset2 >= obj_size - offset1) {
    offset2 = 1;
    offset1++;
    if (offset1 + 1 >= obj_size) {
      offset1 = 0;
      offset2 = 0;
      return increment_object_size();
    }
  }
  return DoubleReadOp::generate(offset1, 1, offset1 + offset2, 1);
}

ceph::io_exerciser::Read3RegionSeq::Read3RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset1(0), offset2(1) {
  // Read3RegionSeq is read-only: the object must be explicitly created before any read.
  create = true;
  set_min_object_size(3);
}

std::string ceph::io_exerciser::Read3RegionSeq::get_name() const {
  return "Permutations of offset 3-region 1-block read I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Read3RegionSeq::_next() {
  offset2++;
  if (offset2 >= obj_size - offset1) {
    offset2 = 2;
    offset1++;
    if (offset1 + 2 >= obj_size) {
      offset1 = 0;
      offset2 = 1;
      return increment_object_size();
    }
  }
  return TripleReadOp::generate(offset1, 1, (offset1 + offset2), 1,
                                (offset1 * 2 + offset2) / 2, 1);
}

ceph::io_exerciser::SequentialWriteSeq::SequentialWriteSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset(0),
      length(1),
      doneread(false),
      donebarrier(false) {}

std::string ceph::io_exerciser::SequentialWriteSeq::get_name() const {
  return "Permutation of length sequential writes";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::SequentialWriteSeq::_next() {
  if (offset >= obj_size) {
    if (!doneread) {
      if (!donebarrier) {
        donebarrier = true;
        consistency = check_consistency;
        return BarrierOp::generate();
      }
      doneread = true;
      barrier = true;
      return SingleReadOp::generate(0, obj_size);
    }
    doneread = false;
    donebarrier = false;
    offset = 0;
    length++;
    if (length > obj_size) {
      length = 1;
      return increment_object_size();
    }
  }
  uint64_t io_len = (offset + length > obj_size) ? (obj_size - offset) : length;
  std::unique_ptr<IoOp> r = SingleWriteOp::generate(offset, io_len);
  offset += io_len;
  return r;
}

ceph::io_exerciser::SequentialWriteAlignedSeq::SequentialWriteAlignedSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset(0),
      length(1),
      doneread(false),
      donebarrier(false) {}

std::string ceph::io_exerciser::SequentialWriteAlignedSeq::get_name() const {
  return "Permutation of length sequential writes, different alignment";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::SequentialWriteAlignedSeq::_next() {
  if (offset >= obj_size) {
    if (!doneread) {
      if (!donebarrier) {
        donebarrier = true;
        consistency = check_consistency;
        return BarrierOp::generate();
      }
      doneread = true;
      barrier = true;
      return SingleReadOp::generate(0, obj_size);
    }
    doneread = false;
    donebarrier = false;
    offset = 0;
    length++;
    if (length > obj_size) {
      length = 1;
      return increment_object_size();
    }
  }
  uint64_t io_len = (offset == 0) ? (obj_size % length) : length;
  if (io_len == 0) {
    io_len = length;
  }
  std::unique_ptr<IoOp> r = SingleWriteOp::generate(offset, io_len);
  offset += io_len;
  return r;
}

ceph::io_exerciser::Write2RegionSeq::Write2RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  // Write2RegionSeq opens every write iteration with a read-back; the !doneread guard fires
  // unconditionally on the first _next() call, before any write.
  create = true;
  set_min_object_size(2);
  offset = obj_size;
}

std::string ceph::io_exerciser::Write2RegionSeq::get_name() const {
  return "Permutations of offset 2-region 1-block writes";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Write2RegionSeq::_next() {
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    barrier = true;
    return SingleReadOp::generate(0, obj_size);
  }
  if (offset == 0) {
    doneread = false;
    donebarrier = false;
    offset = obj_size + 1;
    return increment_object_size();
  }
  offset--;
  if (offset == obj_size / 2) {
    return _next();
  }
  doneread = false;
  donebarrier = false;
  return DoubleWriteOp::generate(offset, 1, obj_size / 2, 1);
}

ceph::io_exerciser::Write3RegionSeq::Write3RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset1(0), offset2(1) {
  // Write3RegionSeq opens every write iteration with a read-back; the !doneread guard fires
  // unconditionally on the first _next() call, before any write.
  create = true;
  set_min_object_size(3);
}

std::string ceph::io_exerciser::Write3RegionSeq::get_name() const {
  return "Permutations of offset 3-region 1-block write I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Write3RegionSeq::_next() {
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    barrier = true;
    return SingleReadOp::generate(0, obj_size);
  }
  offset2++;
  if (offset2 >= obj_size - offset1) {
    offset2 = 2;
    offset1++;
    if (offset1 + 2 >= obj_size) {
      offset1 = 0;
      offset2 = 1;
      return increment_object_size();
    }
  }
  doneread = false;
  donebarrier = false;
  return TripleWriteOp::generate(offset1, 1, offset1 + offset2, 1,
                                 (offset1 * 2 + offset2) / 2, 1);
}

ceph::io_exerciser::WriteOffsetLengthSeq::WriteOffsetLengthSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset(0), length(0) {
  // WriteOffsetLengthSeq opens every write iteration with a read-back; the !doneread guard fires
  // unconditionally on the first _next() call, before any write.
  create = true;
}

std::string ceph::io_exerciser::WriteOffsetLengthSeq::get_name() const {
  return "Permutations of offset and length write I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::WriteOffsetLengthSeq::_next() {
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    barrier = true;
    return SingleReadOp::generate(0, obj_size);
  }
  length++;
  if (length > obj_size - offset) {
    length = 1;
    offset++;
    if (offset >= obj_size) {
      offset = 0;
      length = 0;
      return increment_object_size();
    }
  }
  doneread = false;
  donebarrier = false;
  return SingleWriteOp::generate(offset, length);
}

ceph::io_exerciser::AppendSeq::AppendSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      count(0),
      doneread(false),
      donebarrier(false) {
  // AppendSeq reads back obj_size * (count + 1) blocks after 16 appends; the +1
  // accounts for the initial object content written by CreateOp.
  create = true;
}

std::string ceph::io_exerciser::AppendSeq::get_name() const {
  return "Permutations of length sequential append I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::AppendSeq::_next() {
  if (count >= 16) {
    if (!doneread) {
      if (!donebarrier) {
        donebarrier = true;
        return BarrierOp::generate();
      }
      doneread = true;
      return SingleReadOp::generate(0, obj_size * (count + 1));
    }
    doneread = false;
    donebarrier = false;
    count = 0;
    return increment_object_size();
  }
  count++;
  return SingleAppendOp::generate(obj_size);
}

ceph::io_exerciser::OverwriteAppendSeq::OverwriteAppendSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), count(0), overlap(1), doneread(false) {
  // OverwriteAppendSeq reads back obj_size * (count + 1) blocks; the +1 accounts for the
  // initial object content written by CreateOp.
  create = true;
}

std::string ceph::io_exerciser::OverwriteAppendSeq::get_name() const {
  return "Permutations of length sequential overwrite+append I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::OverwriteAppendSeq::_next() {
  if (count >= 16) {
    if (!doneread) {
      doneread = true;
      return SingleReadOp::generate(0, obj_size * (count + 1));
    }
    doneread = false;
    count = 0;
    overlap++;
    if (overlap > obj_size) {
      overlap = 1;
      return increment_object_size();
    } else {
      create = true;
      barrier = true;
      remove = true;
      return BarrierOp::generate();
    }
  }
  count++;
  barrier = true;
  return SingleWriteOp::generate((count * obj_size) - overlap,
                                 obj_size + overlap);
}

ceph::io_exerciser::GapAppendSeq::GapAppendSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), count(0), gap(1), doneread(false) {
  // GapAppendSeq reads back obj_size * (count + 1) blocks; the +1 accounts for the
  // initial object content written by CreateOp.
  create = true;
  set_min_object_size(2);
}

std::string ceph::io_exerciser::GapAppendSeq::get_name() const {
  return "Permutations of length sequential gap+append I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::GapAppendSeq::_next() {
  if (count >= 16) {
    if (!doneread) {
      doneread = true;
      return SingleReadOp::generate(0, obj_size * (count + 1));
    }
    doneread = false;
    count = 0;
    gap++;
    if (gap >= obj_size) {
      gap = 1;
      return increment_object_size();
    } else {
      create = true;
      barrier = true;
      remove = true;
      return BarrierOp::generate();
    }
  }
  count++;
  barrier = true;
  return SingleWriteOp::generate((count * obj_size) + gap, obj_size - gap);
}

ceph::io_exerciser::GapSteppedWriteSeq::GapSteppedWriteSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(std::make_pair(0, obj_size_range.second), seed, check_consistency),
      offset(0),
      step(1) {
  startrng = std::default_random_engine(seed);
  target_obj_size = std::max(obj_size_range.first, 3);
  if (target_obj_size > max_obj_size) {
    done = true;
  }
  setup_starts();
}

void ceph::io_exerciser::GapSteppedWriteSeq::setup_starts() {
  starts.resize(step);
  for (size_t i = 0; i < step; i++) {
    starts[i] = i;
  }
  std::shuffle(std::begin(starts), std::end(starts), startrng);
  startidx = 0;
  offset = starts[0];
}

std::string ceph::io_exerciser::GapSteppedWriteSeq::get_name() const {
  return "Permutations of gap stepped write I/Os";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::GapSteppedWriteSeq::_next() {
  if (offset >= target_obj_size) {
    if (!doneread) {
      consistency = check_consistency;
      barrier = check_consistency;
      doneread = true;
      return SingleReadOp::generate(0, current_size);
    }
    doneread = false;
    startidx++;
    if (startidx >= starts.size()) {
      step++;
      current_size = 0;
      create = true;
      barrier = true;
      remove = true;
      if (step >= target_obj_size) {
        step = 1;
        target_obj_size++;
        if (target_obj_size > max_obj_size) {
          done = true;
        }
      }
      setup_starts();
    } else {
      offset = starts[startidx];
    }
    return BarrierOp::generate();
  }
  std::unique_ptr<IoOp> r = SingleWriteOp::generate(offset, 1);
  current_size = std::max(current_size, offset + 1);
  offset += step;
  if (offset >= target_obj_size) {
    barrier = true;
  }
  return r;
}

ceph::io_exerciser::WriteCopyResizeReadSeq::WriteCopyResizeReadSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  select_random_object_size();
  if (obj_size < 4) {
    obj_size = 4;
  }
  primary_size = obj_size;
  secondary_size = primary_size - 3;
}

std::string ceph::io_exerciser::WriteCopyResizeReadSeq::get_name() const {
  return "Different permutations of writes to objects of different sizes, then copy, resize and read";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::WriteCopyResizeReadSeq::_next() {
  std::unique_ptr<IoOp> r = BarrierOp::generate();

  using Stage = ceph::io_exerciser::WriteCopyResizeReadSeq::Stage;
  auto next_stage = [this]() {
    stage = static_cast<Stage>(static_cast<int>(stage)+1);
  };
  switch (stage) {
    case Stage::WRITE_PRIMARY:
      // SequentialReadSeq with writes instead of reads
      length = 1 + rng(obj_size - 1);
      if (offset >= obj_size) {
        offset = 0;
        next_stage();
        break;
      }
      if (offset + length > obj_size) {
        r = SingleWriteOp::generate(offset, obj_size - offset);
      } else {
        r = SingleWriteOp::generate(offset, length);
      }
      offset += length;
      break;
    case Stage::CREATE_SECONDARY:
      obj_size = secondary_size;
      create = true;
      r = SwapOp::generate();
      next_stage();
      break;
    case Stage::WRITE_SECONDARY:
      // WriteOffsetLengthSeq
      if (!doneread) {
        if (!donebarrier) {
          donebarrier = true;
          r = BarrierOp::generate();
          break;
        }
        doneread = true;
        barrier = true;
        r = SingleReadOp::generate(0, obj_size);
        break;
      }
      length++;
      if (length > obj_size - offset) {
        length = 1;
        offset++;
        if (offset >= obj_size) {
          offset = 0;
          next_stage();
          break;
        }
      }
      doneread = false;
      donebarrier = false;
      r = SingleWriteOp::generate(offset, length);
      break;
    case Stage::COPY_FROM_SECONDARY:
      r = CopyOp::generate();
      barrier = true;
      next_stage();
      break;
    case Stage::READ_SECONDARY:
      r = SingleReadOp::generate(0, obj_size);
      next_stage();
      break;
    case Stage::SWAP_TO_PRIMARY:
      r = SwapOp::generate();
      next_stage();
      break;
    case Stage::TRUNCATE_PRIMARY:
      obj_size = obj_size + 2;
      r = TruncateOp::generate(obj_size);
      barrier = true;
      next_stage();
      break;
    case Stage::READ_PRIMARY:
      r = SingleReadOp::generate(0, obj_size);
      next_stage();
      break;
    case Stage::DONE:
      [[fallthrough]];
    default:
      done = true;
      remove = true;
      break;
  }

  return r;
}


// TruncateWriteConsistencySeq: Multiple TruncateWrite operations with Consistency checks
// Each operation performs:
//   1. Truncate to a random size between 0 and current object size
//   2. Write a single block (size 1) at a random offset within the object
//   3. Consistency check
ceph::io_exerciser::TruncateWriteConsistencySeq::TruncateWriteConsistencySeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      truncate_size(0),
      write_offset(0),
      operation_count(0),
      total_operations(20),
      truncate_write_done(false),
      consistency_done(false) {
  set_min_object_size(10);
  set_max_object_size(10);
  setup_next_operation();
}

std::string ceph::io_exerciser::TruncateWriteConsistencySeq::get_name() const {
  return "Multiple TruncateWrite operations with varying sizes and Consistency checks";
}

void ceph::io_exerciser::TruncateWriteConsistencySeq::setup_next_operation() {
  // Generate random truncate size between 0 and current object size
  truncate_size = rng(obj_size + 1);
  
  // Generate random write offset within object size
  // Ensure write stays within bounds (write_offset < obj_size for size 1 write)
  write_offset = obj_size > 0 ? rng(obj_size) : 0;
  
  truncate_write_done = false;
  consistency_done = false;
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::TruncateWriteConsistencySeq::_next() {
  // Check if we're done with all operations
  if (operation_count >= total_operations) {
    done = true;
    remove = true;
    barrier = true;
    return BarrierOp::generate();
  }
  
  // Perform TruncateWrite operation with a single write of size 1
  if (!truncate_write_done) {
    truncate_write_done = true;
    barrier = true;
    return SingleTruncateWriteOp::generate(truncate_size, write_offset, 1);
  }
  
  // Perform Consistency check
  if (!consistency_done) {
    consistency_done = true;
    
    // Move to next operation
    operation_count++;
    if (operation_count < total_operations) {
      setup_next_operation();
    }
    
    consistency = check_consistency;
    return BarrierOp::generate();
  }
  
  // Should not reach here
  barrier = true;
  return BarrierOp::generate();
}

// TruncateWritePermutationSeq: TruncateWrite ops that truncate an object of size X to T and then
// write blocks O to E - 1. T takes every value up to X + 3. O and E take the
// values at and either side of T and X, O also takes 0 and 1, and E also
// takes O + 1 and max(X, T) + 2. Each op is applied to a new object of size
// X and followed by a read of the whole object.
ceph::io_exerciser::TruncateWritePermutationSeq::TruncateWritePermutationSeq(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  select_random_object_size();
  setup_writes();
}

std::string ceph::io_exerciser::TruncateWritePermutationSeq::get_name() const {
  return "Permutations of truncate size, write offset and write length in "
         "a TruncateWrite op on an object of size " +
         std::to_string(obj_size);
}

void ceph::io_exerciser::TruncateWritePermutationSeq::setup_writes() {
  std::set<uint64_t> boundaries{truncate_size, truncate_size + 1, obj_size,
                                obj_size + 1};
  if (truncate_size > 0) {
    boundaries.insert(truncate_size - 1);
  }
  if (obj_size > 0) {
    boundaries.insert(obj_size - 1);
  }
  std::set<uint64_t> offsets = boundaries;
  offsets.insert({0, 1});
  std::set<uint64_t> ends = boundaries;
  ends.insert(std::max(obj_size, truncate_size) + 2);

  writes.clear();
  for (uint64_t offset : offsets) {
    writes.emplace_back(offset, offset + 1);
    for (uint64_t end : ends) {
      if (end > offset + 1) {
        writes.emplace_back(offset, end);
      }
    }
  }
  write_index = 0;
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::TruncateWritePermutationSeq::_next() {
  const auto [offset, end] = writes[write_index];
  if (!donewrite) {
    donewrite = true;
    barrier = true;
    return SingleTruncateWriteOp::generate(truncate_size, offset, end - offset);
  }
  if (!doneread) {
    doneread = true;
    return SingleReadOp::generate(0, std::max(truncate_size, end));
  }
  donewrite = false;
  doneread = false;
  if (++write_index == writes.size()) {
    if (++truncate_size > obj_size + 3) {
      done = true;
    } else {
      setup_writes();
    }
  }
  create = true;
  barrier = true;
  remove = true;
  return BarrierOp::generate();
}

// Generates the combinations of write and truncate parameters used by TruncateWritePermutationSeq
// and WriteTruncateSeq. The points are chosen around the interesting boundaries: the
// start of the object, the smallest truncate size (10), the object size (24)
// and the largest truncate size (30).
std::vector<ceph::io_exerciser::WriteTruncateCase>
ceph::io_exerciser::generate_write_truncate_cases(uint64_t max_write_end) {
  static constexpr std::array<uint64_t, 10> write_points = {0,  1,  9,  10, 11,
                                                            23, 24, 25, 29, 30};
  // Single truncate: shrink, no-op and grow, either side of each boundary
  static constexpr std::array<uint64_t, 8> single_sizes = {10, 11, 17, 23,
                                                           24, 25, 29, 30};
  // Pairs of truncates: every ordering of shrink, no-op and grow
  static constexpr std::array<uint64_t, 4> double_sizes = {10, 17, 24, 30};

  std::vector<WriteTruncateCase> cases;
  for (uint64_t offset : write_points) {
    for (uint64_t end : write_points) {
      if (end <= offset || end > max_write_end) {
        continue;
      }
      const uint64_t length = end - offset;
      for (uint64_t size : single_sizes) {
        cases.push_back({offset, length, size, std::nullopt});
      }
      for (uint64_t size1 : double_sizes) {
        for (uint64_t size2 : double_sizes) {
          cases.push_back({offset, length, size1, size2});
        }
      }
    }
  }
  return cases;
}

// WriteTruncateSeq: WriteTruncate and WriteTruncate2 operations on objects created with
// a fixed size of WRITE_TRUNCATE_OBJECT_SIZE blocks. Each case:
//   1. Creates the object
//   2. Writes then truncates (once or twice) in a single operation
//   3. Reads the whole object and, if requested, checks consistency
//   4. Removes the object
// The object size range requested by the user is ignored.
ceph::io_exerciser::WriteTruncateSeq::WriteTruncateSeq(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(std::make_pair(static_cast<int>(WRITE_TRUNCATE_OBJECT_SIZE),
                                static_cast<int>(WRITE_TRUNCATE_OBJECT_SIZE)),
                 seed, check_consistency),
      cases(generate_write_truncate_cases(WRITE_TRUNCATE_MAX_SIZE)),
      case_idx(0),
      stage(Stage::WRITE_TRUNCATE) {}

std::string ceph::io_exerciser::WriteTruncateSeq::get_name() const {
  return "WriteTruncate and WriteTruncate2 operations with edge case write "
         "locations and truncate sizes on objects of fixed size";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::WriteTruncateSeq::_next() {
  const WriteTruncateCase& c = cases[case_idx];
  switch (stage) {
    case Stage::WRITE_TRUNCATE:
      stage = Stage::READ;
      barrier = true;
      if (c.size2) {
        return DoubleWriteTruncateOp::generate(c.offset, c.length, c.size1,
                                               *c.size2);
      }
      return SingleWriteTruncateOp::generate(c.offset, c.length, c.size1);
    case Stage::READ:
      stage = Stage::RESET;
      barrier = true;
      consistency = check_consistency;
      return SingleReadOp::generate(0, c.final_size());
    case Stage::RESET:
    default:
      stage = Stage::WRITE_TRUNCATE;
      case_idx++;
      remove = true;
      if (case_idx >= cases.size()) {
        done = true;
      } else {
        create = true;
      }
      return BarrierOp::generate();
  }
}

ceph::io_exerciser::WriteAndZeroSeq::WriteAndZeroSeq(std::pair<int, int> obj_size_range, int seed,
                                  bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset1(0),
      offset2(0) {
  create = true;
  set_min_object_size(5);
  set_max_object_size(13);
  select_random_object_size();
}

std::string ceph::io_exerciser::WriteAndZeroSeq::get_name() const {
  return "Permutations of write+zero compound op (WriteAndZero)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::WriteAndZeroSeq::_next() {
  // Phase: post-op barrier + read
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    if (current_size > 0) {
      barrier = true;
      return SingleReadOp::generate(0, current_size);
    }
  }

  // Phase: post-read remove/re-create for next op
  if (!donerecreate) {
    donerecreate = true;
    create = true;
    remove = true;
    barrier = true;
    return BarrierOp::generate();
  }

  // Phase: advance to the next (offset1, offset2) pair and emit the op
  offset2++;
  if (offset2 >= obj_size - offset1) {
    offset2 = 1;
    offset1++;
    if (offset1 + 1 >= obj_size) {
      done = true;
      barrier = true;
      remove = true;
      return BarrierOp::generate();
    }
  }

  uint64_t zero_offset = offset1 + offset2;
  current_size = (zero_offset + 1 >= obj_size) ? zero_offset : obj_size;

  doneread = false;
  donebarrier = false;
  donerecreate = false;
  return WriteAndZeroOp::generate(offset1, 1, zero_offset, 1);
}

ceph::io_exerciser::ZeroMisalignedSeq::ZeroMisalignedSeq(std::pair<int, int> obj_size_range, int seed,
                                  bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset(0),
      length(1) {
  create = true;
  set_min_object_size(4);
  set_max_object_size(13);
  select_random_object_size();
}

std::string ceph::io_exerciser::ZeroMisalignedSeq::get_name() const {
  return "Permutations of offset and length zero I/O (misaligned ZERO)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::ZeroMisalignedSeq::_next() {
  // Phase: post-op barrier + read
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    if (current_size > 0) {
      return SingleReadOp::generate(0, current_size);
    }
  }

  // Phase: post-read barrier + remove/re-create for next op.
  if (!donerecreate) {
    donerecreate = true;
    create = true;
    remove = true;
    barrier = true;
    return BarrierOp::generate();
  }

  // Phase: advance to the next (offset, length) pair.
  length++;
  if (length > obj_size - offset) {
    length = 1;
    offset++;
    if (offset >= obj_size) {
      done = true;
      barrier = true;
      remove = true;
      return BarrierOp::generate();
    }
  }

  current_size = (offset + length >= obj_size) ? offset : obj_size;
  doneread = false;
  donebarrier = false;
  donerecreate = false;
  return ZeroOp::generate(offset, length);
}

ceph::io_exerciser::DoubleZeroSeq::DoubleZeroSeq(std::pair<int, int> obj_size_range, int seed,
                                  bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset1(0),
      length1(1),
      offset2(1),
      length2(1) {
  create = true;
  set_min_object_size(4);
  set_max_object_size(13);
  select_random_object_size();
}

std::string ceph::io_exerciser::DoubleZeroSeq::get_name() const {
  return "Permutations of offset and length 2-region double-zero compound op (DoubleZero)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::DoubleZeroSeq::_next() {
  // Phase: post-op barrier + read
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    if (current_size > 0) {
      return SingleReadOp::generate(0, current_size);
    }
  }

  // Phase: post-read remove/re-create for next op.
  if (!donerecreate) {
    donerecreate = true;
    create = true;
    remove = true;
    barrier = true;
    return BarrierOp::generate();
  }

  // Phase: advance to the next combination.
  length2++;
  if (length2 > obj_size - (offset1 + offset2)) {
    length2 = 1;
    length1++;
    if (length1 > offset2) {
      length1 = 1;
      offset2++;
      if (offset1 + offset2 + 1 > obj_size) {
        offset2 = 1;
        length1 = 1;
        offset1++;
        if (offset1 + 2 > obj_size) {
          done = true;
          barrier = true;
          remove = true;
          return BarrierOp::generate();
        }
      }
    }
  }

  uint64_t abs_off2 = offset1 + offset2;
  uint64_t size_after_zero1 =
      (offset1 + length1 >= obj_size) ? offset1 : obj_size;
  if (abs_off2 >= size_after_zero1) {
    current_size = size_after_zero1;
  } else if (abs_off2 + length2 >= size_after_zero1) {
    current_size = abs_off2;
  } else {
    current_size = size_after_zero1;
  }

  doneread = false;
  donebarrier = false;
  donerecreate = false;
  return DoubleZeroOp::generate(offset1, length1, abs_off2, length2);
}

ceph::io_exerciser::ZeroAndTruncateSeq::ZeroAndTruncateSeq(std::pair<int, int> obj_size_range, int seed,
                                  bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      zero_offset(0),
      zero_length(1),
      truncate_size(0) {
  create = true;
  set_min_object_size(4);
  set_max_object_size(13);
  select_random_object_size();
}

std::string ceph::io_exerciser::ZeroAndTruncateSeq::get_name() const {
  return "Permutations of zero+truncate compound op (ZeroAndTruncate)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::ZeroAndTruncateSeq::_next() {
  // Phase: post-op barrier + read
  if (!doneread) {
    if (!donebarrier) {
      donebarrier = true;
      consistency = check_consistency;
      return BarrierOp::generate();
    }
    doneread = true;
    if (truncate_size > 0) {
      barrier = true;
      return SingleReadOp::generate(0, truncate_size);
    }
  }

  // Phase: post-read remove/re-create for next op
  if (!donerecreate) {
    donerecreate = true;
    create = true;
    remove = true;
    barrier = true;
    return BarrierOp::generate();
  }

  // Phase: advance to the next (zero_offset, zero_length, truncate_size) triple
  truncate_size++;
  if (truncate_size > obj_size) {
    truncate_size = 0;
    zero_length++;
    if (zero_length > obj_size - zero_offset) {
      zero_length = 1;
      zero_offset++;
      if (zero_offset >= obj_size) {
        done = true;
        barrier = true;
        remove = true;
        return BarrierOp::generate();
      }
    }
  }

  doneread = false;
  donebarrier = false;
  donerecreate = false;
  return ZeroAndTruncateOp::generate(zero_offset, zero_length, truncate_size);
}

ceph::io_exerciser::MapextLayoutsSeq::MapextLayoutsSeq(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      layout(Layout::Zero),
      zero_offset(0),
      zero_length(1),
      write_offset(0),
      write_length(1),
      truncate_size(0),
      mapext_length(0),
      phase(Phase::BaselineWrite) {
  // Do not set create=true: the baseline write auto-creates the object,
  // making an explicit CreateOp redundant.
  // Fix the object size to 10 blocks (20K at the default 2K block size).
  // A fixed size avoids the sequence growing with obj_size_range while still
  // providing enough range for all zero/write/truncate offset combinations.
  set_min_object_size(10);
  set_max_object_size(10);
}

std::string ceph::io_exerciser::MapextLayoutsSeq::get_name() const {
  return "Permutations of mapext verification across zero, write+zero, and "
         "zero+truncate layouts";
}

std::unique_ptr<ceph::io_exerciser::IoOp>
ceph::io_exerciser::MapextLayoutsSeq::_next() {
  switch (phase) {
    case Phase::BaselineWrite:
      phase = Phase::BarrierBeforeLayout;
      return SingleWriteOp::generate(0, obj_size);

    case Phase::BarrierBeforeLayout:
      phase = Phase::EmitLayout;
      return BarrierOp::generate();

    case Phase::EmitLayout:
      phase = Phase::BarrierBeforeMapext;
      switch (layout) {
        case Layout::Zero:
          mapext_length = obj_size;
          return ZeroOp::generate(zero_offset, zero_length);
        case Layout::WriteAndZero:
          mapext_length = obj_size;
          return WriteAndZeroOp::generate(
              write_offset, write_length, zero_offset, zero_length);
        case Layout::ZeroAndTruncate:
          // After truncate the object is truncate_size blocks; clamp mapext.
          mapext_length = truncate_size;
          return ZeroAndTruncateOp::generate(
              zero_offset, zero_length, truncate_size);
      }
      throw ceph::io_exerciser::IoException(
          "Internal test error: the MapextLayouts sequence selected an "
          "unknown object layout");

    case Phase::BarrierBeforeMapext:
      phase = Phase::EmitMapext;
      consistency = check_consistency;
      return BarrierOp::generate();

    case Phase::EmitMapext:
      phase = Phase::Recreate;
      return MapextOp::generate(0, mapext_length);

    case Phase::Recreate:
      remove = true;
      barrier = true;

      zero_length++;
      if (zero_length > obj_size - zero_offset) {
        zero_length = 1;
        zero_offset++;
        if (zero_offset >= obj_size) {
          zero_offset = 0;
          if (layout == Layout::Zero) {
            layout = Layout::WriteAndZero;
            write_offset = 0;
            write_length = 1;
          } else if (layout == Layout::WriteAndZero) {
            write_length++;
            if (write_length > obj_size - write_offset) {
              write_length = 1;
              write_offset++;
              if (write_offset >= obj_size) {
                layout = Layout::ZeroAndTruncate;
                zero_offset = 0;
                zero_length = 1;
                truncate_size = 0;
              }
            }
            if (layout == Layout::WriteAndZero) {
              zero_offset = 0;
              zero_length = 1;
            }
          } else {
            truncate_size++;
            if (truncate_size > obj_size) {
              done = true;
              remove = true;
              return BarrierOp::generate();
            }
            zero_offset = 0;
            zero_length = 1;
          }
        }
      }

      phase = Phase::BaselineWrite;
      return BarrierOp::generate();
  }

  throw ceph::io_exerciser::IoException(
      "Internal test error: the MapextLayouts sequence reached an unexpected "
      "state");
}

namespace {
// Fixed parameters for the compose smoke sequences (WriteComposeSmokeSeq/ReadComposeSmokeSeq). The object is
// a small fixed size and each verb gets one canonical, mutually non-overlapping
// parameter set - the goal is op-compatibility coverage, not an offset/length
// edge-case sweep.
constexpr uint64_t COMPOSE_OBJ_SIZE = 10;
constexpr uint64_t COMPOSE_WRITE_OFFSET = 0;
constexpr uint64_t COMPOSE_WRITE_LENGTH = 2;
constexpr uint64_t COMPOSE_ZERO_OFFSET = 4;
constexpr uint64_t COMPOSE_ZERO_LENGTH = 2;
// WriteZeroData sits in the gap between the write and zero ranges, so it
// overlaps no other verb and survives the truncate.
constexpr uint64_t COMPOSE_WRITE_ZERO_DATA_OFFSET = 2;
constexpr uint64_t COMPOSE_WRITE_ZERO_DATA_LENGTH = 2;
constexpr uint64_t COMPOSE_TRUNCATE_SIZE = 6;
constexpr uint64_t COMPOSE_APPEND_LENGTH = 2;
constexpr uint64_t COMPOSE_READ_OFFSET = 0;
constexpr uint64_t COMPOSE_READ_LENGTH = 2;
// Region read back after each write-compose; always present (min object size
// across all combos stays above it) and model-tracked, so it validates the
// surviving prefix regardless of the combo. It covers both the write and the
// write-zero-data ranges.
constexpr uint64_t COMPOSE_READBACK_LENGTH =
    COMPOSE_WRITE_ZERO_DATA_OFFSET + COMPOSE_WRITE_ZERO_DATA_LENGTH;
// Smallest surviving object: truncate then zero-to-end shrinks it to the zero
// offset.
static_assert(COMPOSE_READBACK_LENGTH <= COMPOSE_ZERO_OFFSET);
// Pairs are the default smoke matrix. Triples are available but off by default
// to keep the step count in line with the existing sequences.
constexpr bool COMPOSE_INCLUDE_TRIPLES = false;

// Append every ordered combination of `size` distinct verbs to `combos`.
void append_ordered_combos(const std::vector<ceph::io_exerciser::SubOpKind>& verbs,
                           size_t size,
                           std::vector<std::vector<ceph::io_exerciser::SubOpKind>>& combos) {
  std::vector<size_t> pick;
  std::function<void()> recurse = [&]() {
    if (pick.size() == size) {
      std::vector<ceph::io_exerciser::SubOpKind> combo;
      for (size_t i : pick) {
        combo.push_back(verbs[i]);
      }
      combos.push_back(std::move(combo));
      return;
    }
    for (size_t i = 0; i < verbs.size(); i++) {
      if (std::find(pick.begin(), pick.end(), i) != pick.end()) {
        continue;  // distinct verbs only
      }
      pick.push_back(i);
      recurse();
      pick.pop_back();
    }
  };
  recurse();
}
}  // namespace

ceph::io_exerciser::WriteComposeSmokeSeq::WriteComposeSmokeSeq(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  // Fix the object size; the baseline write auto-creates, so no CreateOp.
  set_min_object_size(COMPOSE_OBJ_SIZE);
  set_max_object_size(COMPOSE_OBJ_SIZE);
  setup_combos();
}

void ceph::io_exerciser::WriteComposeSmokeSeq::setup_combos() {
  const std::vector<SubOpKind> verbs = {SubOpKind::Write, SubOpKind::Zero,
                                        SubOpKind::WriteZeroData,
                                        SubOpKind::Truncate, SubOpKind::Append};
  append_ordered_combos(verbs, 2, combos);
  if (COMPOSE_INCLUDE_TRIPLES) {
    append_ordered_combos(verbs, 3, combos);
  }
}

ceph::io_exerciser::ComposeSubOp ceph::io_exerciser::WriteComposeSmokeSeq::make_subop(
    SubOpKind kind) const {
  ComposeSubOp sub{};
  sub.kind = kind;
  switch (kind) {
    case SubOpKind::Write:
      sub.offset = COMPOSE_WRITE_OFFSET;
      sub.length = COMPOSE_WRITE_LENGTH;
      break;
    case SubOpKind::Zero:
      sub.offset = COMPOSE_ZERO_OFFSET;
      sub.length = COMPOSE_ZERO_LENGTH;
      break;
    case SubOpKind::WriteZeroData:
      sub.offset = COMPOSE_WRITE_ZERO_DATA_OFFSET;
      sub.length = COMPOSE_WRITE_ZERO_DATA_LENGTH;
      break;
    case SubOpKind::Truncate:
      sub.size = COMPOSE_TRUNCATE_SIZE;
      break;
    case SubOpKind::Append:
      sub.length = COMPOSE_APPEND_LENGTH;
      break;
    default:
      throw ceph::io_exerciser::IoException(
          "Internal test error: the WriteComposeSmoke sequence tried to add "
          "a non-write sub-op to a ComposeWrite op");
      break;
  }
  return sub;
}

std::string ceph::io_exerciser::WriteComposeSmokeSeq::get_name() const {
  return "Smoke test of write-compose ops: every ordered combination of two "
         "distinct write/zero/writezerodata/truncate/append sub-ops in a "
         "single transaction";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::WriteComposeSmokeSeq::_next() {
  switch (stage) {
    case Stage::BaselineWrite:
      stage = Stage::BarrierBeforeCompose;
      return SingleWriteOp::generate(0, obj_size);

    case Stage::BarrierBeforeCompose:
      stage = Stage::EmitCompose;
      return BarrierOp::generate();

    case Stage::EmitCompose: {
      stage = Stage::BarrierBeforeRead;
      std::vector<ComposeSubOp> subops;
      for (SubOpKind kind : combos[combo_idx]) {
        subops.push_back(make_subop(kind));
      }
      return ComposeWriteOp::generate(std::move(subops),
                                      /*expect_failure=*/false);
    }

    case Stage::BarrierBeforeRead:
      stage = Stage::ReadBack;
      return BarrierOp::generate();

    case Stage::ReadBack:
      stage = Stage::Recreate;
      return SingleReadOp::generate(0, COMPOSE_READBACK_LENGTH);

    case Stage::Recreate:
      remove = true;
      barrier = true;
      combo_idx++;
      if (combo_idx >= combos.size()) {
        done = true;
      }
      stage = Stage::BaselineWrite;
      return BarrierOp::generate();
  }

  throw ceph::io_exerciser::IoException(
      "Internal test error: the WriteComposeSmoke sequence reached an "
      "unexpected state");
}

ceph::io_exerciser::ReadComposeSmokeSeq::ReadComposeSmokeSeq(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  set_min_object_size(COMPOSE_OBJ_SIZE);
  set_max_object_size(COMPOSE_OBJ_SIZE);
  setup_combos();
}

void ceph::io_exerciser::ReadComposeSmokeSeq::setup_combos() {
  const std::vector<SubOpKind> verbs = {SubOpKind::Read, SubOpKind::SparseRead,
                                        SubOpKind::Mapext};
  append_ordered_combos(verbs, 2, combos);
  if (COMPOSE_INCLUDE_TRIPLES) {
    append_ordered_combos(verbs, 3, combos);
  }
}

ceph::io_exerciser::ComposeSubOp ceph::io_exerciser::ReadComposeSmokeSeq::make_subop(
    SubOpKind kind) const {
  ComposeSubOp sub{};
  sub.kind = kind;
  switch (kind) {
    case SubOpKind::Read:
      sub.offset = COMPOSE_READ_OFFSET;
      sub.length = COMPOSE_READ_LENGTH;
      break;
    case SubOpKind::SparseRead:
      sub.offset = 0;
      sub.length = obj_size;
      break;
    case SubOpKind::Mapext:
      sub.offset = 0;
      sub.length = obj_size;
      break;
    default:
      throw ceph::io_exerciser::IoException(
          "Internal test error: the ReadComposeSmoke sequence tried to add a "
          "non-read sub-op to a ComposeRead op");
      break;
  }
  return sub;
}

std::string ceph::io_exerciser::ReadComposeSmokeSeq::get_name() const {
  return "Smoke test of read-compose ops: every ordered combination of two "
         "distinct read/sparseread/mapext sub-ops in a single transaction";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::ReadComposeSmokeSeq::_next() {
  switch (stage) {
    case Stage::BaselineWrite:
      stage = Stage::BarrierBeforeCompose;
      return SingleWriteOp::generate(0, obj_size);

    case Stage::BarrierBeforeCompose:
      stage = Stage::EmitCompose;
      return BarrierOp::generate();

    case Stage::EmitCompose: {
      stage = Stage::Recreate;
      std::vector<ComposeSubOp> subops;
      for (SubOpKind kind : combos[combo_idx]) {
        subops.push_back(make_subop(kind));
      }
      return ComposeReadOp::generate(std::move(subops),
                                     /*balanced_read=*/std::nullopt);
    }

    case Stage::Recreate:
      remove = true;
      barrier = true;
      combo_idx++;
      if (combo_idx >= combos.size()) {
        done = true;
      }
      stage = Stage::BaselineWrite;
      return BarrierOp::generate();
  }

  throw ceph::io_exerciser::IoException(
      "Internal test error: the ReadComposeSmoke sequence reached an "
      "unexpected state");
}
