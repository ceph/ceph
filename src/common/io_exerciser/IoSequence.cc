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
  switch (seq) {
    case Sequence::SEQUENCE_SEQ0:
      os << "SEQUENCE_SEQ0";
      break;
    case Sequence::SEQUENCE_SEQ1:
      os << "SEQUENCE_SEQ1";
      break;
    case Sequence::SEQUENCE_SEQ2:
      os << "SEQUENCE_SEQ2";
      break;
    case Sequence::SEQUENCE_SEQ3:
      os << "SEQUENCE_SEQ3";
      break;
    case Sequence::SEQUENCE_SEQ4:
      os << "SEQUENCE_SEQ4";
      break;
    case Sequence::SEQUENCE_SEQ5:
      os << "SEQUENCE_SEQ5";
      break;
    case Sequence::SEQUENCE_SEQ6:
      os << "SEQUENCE_SEQ6";
      break;
    case Sequence::SEQUENCE_SEQ7:
      os << "SEQUENCE_SEQ7";
      break;
    case Sequence::SEQUENCE_SEQ8:
      os << "SEQUENCE_SEQ8";
      break;
    case Sequence::SEQUENCE_SEQ9:
      os << "SEQUENCE_SEQ9";
      break;
    case Sequence::SEQUENCE_SEQ10:
      os << "SEQUENCE_SEQ10";
      break;
    case Sequence::SEQUENCE_SEQ11:
      os << "SEQUENCE_SEQ11";
      break;
    case Sequence::SEQUENCE_SEQ12:
      os << "SEQUENCE_SEQ12";
      break;
    case Sequence::SEQUENCE_SEQ13:
      os << "SEQUENCE_SEQ13";
      break;
    case Sequence::SEQUENCE_SEQ14:
      os << "SEQUENCE_SEQ14";
      break;
    case Sequence::SEQUENCE_SEQ15:
      os << "SEQUENCE_SEQ15";
      break;
    case Sequence::SEQUENCE_SEQ16:
      os << "SEQUENCE_SEQ16";
      break;
    case Sequence::SEQUENCE_SEQ17:
      os << "SEQUENCE_SEQ17";
      break;
    case Sequence::SEQUENCE_SEQ18:
      os << "SEQUENCE_SEQ18";
      break;
    case Sequence::SEQUENCE_SEQ19:
      os << "SEQUENCE_SEQ19";
      break;
    case Sequence::SEQUENCE_SEQ20:
      os << "SEQUENCE_SEQ20";
      break;
    case Sequence::SEQUENCE_SEQ21:
      os << "SEQUENCE_SEQ21";
      break;
    case Sequence::SEQUENCE_SEQ22:
      os << "SEQUENCE_SEQ22";
      break;
    case Sequence::SEQUENCE_SEQ23:
      os << "SEQUENCE_SEQ23";
      break;
    case Sequence::SEQUENCE_SEQ24:
      os << "SEQUENCE_SEQ24";
      break;
    case Sequence::SEQUENCE_SEQ25:
      os << "SEQUENCE_SEQ25";
      break;
    case Sequence::SEQUENCE_SEQ26:
      os << "SEQUENCE_SEQ26";
      break;
    case Sequence::SEQUENCE_END:
      os << "SEQUENCE_END";
      break;
  }
  return os;
}

bool IoSequence::is_supported(Sequence sequence) const {
  return sequence != Sequence::SEQUENCE_SEQ10 &&
         sequence != Sequence::SEQUENCE_SEQ19;
}

std::unique_ptr<IoSequence> IoSequence::generate_sequence(
    Sequence s, std::pair<int, int> obj_size_range, int seed, bool check_consistency) {
  switch (s) {
    case Sequence::SEQUENCE_SEQ0:
      return std::make_unique<Seq0>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ1:
      return std::make_unique<Seq1>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ2:
      return std::make_unique<Seq2>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ3:
      return std::make_unique<Seq3>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ4:
      return std::make_unique<Seq4>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ5:
      return std::make_unique<Seq5>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ6:
      return std::make_unique<Seq6>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ7:
      return std::make_unique<Seq7>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ8:
      return std::make_unique<Seq8>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ9:
      return std::make_unique<Seq9>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ10:
      throw ceph::io_exerciser::IoException(
          "Sequence 10 only supported for erasure coded pools "
          "through the EcIoSequence interface");
      return nullptr;
    case Sequence::SEQUENCE_SEQ11:
      return std::make_unique<Seq11>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ12:
      return std::make_unique<Seq12>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ13:
      return std::make_unique<Seq13>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ14:
      return std::make_unique<Seq14>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ15:
      return std::make_unique<Seq15>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ16:
      return std::make_unique<Seq16>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ17:
      return std::make_unique<Seq17>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ18:
      return std::make_unique<Seq18>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ19:
      throw ceph::io_exerciser::IoException(
          "Sequence 19 only supported for erasure coded pools "
          "through the EcIoSequence interface");
      return nullptr;
    case Sequence::SEQUENCE_SEQ20:
      return std::make_unique<Seq20>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ21:
      return std::make_unique<Seq21>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ22:
      return std::make_unique<Seq22>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ23:
      return std::make_unique<Seq23>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ24:
      return std::make_unique<Seq24>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ25:
      return std::make_unique<Seq25>(obj_size_range, seed, check_consistency);
    case Sequence::SEQUENCE_SEQ26:
      return std::make_unique<Seq26>(obj_size_range, seed, check_consistency);
    default:
      break;
  }
  return nullptr;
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
  for (; sequence < Sequence::SEQUENCE_END; ++sequence) {
    if (is_supported(sequence)) {
      return sequence;
    }
  }

  return Sequence::SEQUENCE_END;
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

ceph::io_exerciser::Seq0::Seq0(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset(0) {
  // Seq0 is read-only: the object must be explicitly created before any read.
  create = true;
  select_random_object_size();
  length = 1 + rng(obj_size - 1);
}

Sequence ceph::io_exerciser::Seq0::get_id() const {
  return Sequence::SEQUENCE_SEQ0;
}

std::string ceph::io_exerciser::Seq0::get_name() const {
  return "Sequential reads of length " + std::to_string(length) +
         " with queue depth 1";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq0::_next() {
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

ceph::io_exerciser::Seq1::Seq1(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  // Seq1 may issue a read as its first op (random read/write mix), so the
  // object must be explicitly created up front.
  create = true;
  select_random_object_size();
  count = 3 * obj_size;
}

Sequence ceph::io_exerciser::Seq1::get_id() const {
  return Sequence::SEQUENCE_SEQ1;
}

std::string ceph::io_exerciser::Seq1::get_name() const {
  return "Random offset, random length read/write I/O with queue depth 1";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq1::_next() {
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

ceph::io_exerciser::Seq2::Seq2(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset(0), length(0) {
  // Seq2 is read-only: the object must be explicitly created before any read.
  create = true;
}

Sequence ceph::io_exerciser::Seq2::get_id() const {
  return Sequence::SEQUENCE_SEQ2;
}

std::string ceph::io_exerciser::Seq2::get_name() const {
  return "Permutations of offset and length read I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq2::_next() {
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

ceph::io_exerciser::Seq3::Seq3(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset1(0), offset2(0) {
  // Seq3 is read-only: the object must be explicitly created before any read.
  create = true;
  set_min_object_size(2);
}

Sequence ceph::io_exerciser::Seq3::get_id() const {
  return Sequence::SEQUENCE_SEQ3;
}

std::string ceph::io_exerciser::Seq3::get_name() const {
  return "Permutations of offset 2-region 1-block read I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq3::_next() {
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

ceph::io_exerciser::Seq4::Seq4(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset1(0), offset2(1) {
  // Seq4 is read-only: the object must be explicitly created before any read.
  create = true;
  set_min_object_size(3);
}

Sequence ceph::io_exerciser::Seq4::get_id() const {
  return Sequence::SEQUENCE_SEQ4;
}

std::string ceph::io_exerciser::Seq4::get_name() const {
  return "Permutations of offset 3-region 1-block read I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq4::_next() {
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

ceph::io_exerciser::Seq5::Seq5(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset(0),
      length(1),
      doneread(false),
      donebarrier(false) {}

Sequence ceph::io_exerciser::Seq5::get_id() const {
  return Sequence::SEQUENCE_SEQ5;
}

std::string ceph::io_exerciser::Seq5::get_name() const {
  return "Permutation of length sequential writes";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq5::_next() {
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

ceph::io_exerciser::Seq6::Seq6(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset(0),
      length(1),
      doneread(false),
      donebarrier(false) {}

Sequence ceph::io_exerciser::Seq6::get_id() const {
  return Sequence::SEQUENCE_SEQ6;
}

std::string ceph::io_exerciser::Seq6::get_name() const {
  return "Permutation of length sequential writes, different alignment";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq6::_next() {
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

ceph::io_exerciser::Seq7::Seq7(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  // Seq7 opens every write iteration with a read-back; the !doneread guard fires
  // unconditionally on the first _next() call, before any write.
  create = true;
  set_min_object_size(2);
  offset = obj_size;
}

Sequence ceph::io_exerciser::Seq7::get_id() const {
  return Sequence::SEQUENCE_SEQ7;
}

std::string ceph::io_exerciser::Seq7::get_name() const {
  return "Permutations of offset 2-region 1-block writes";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq7::_next() {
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

ceph::io_exerciser::Seq8::Seq8(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset1(0), offset2(1) {
  // Seq8 opens every write iteration with a read-back; the !doneread guard fires
  // unconditionally on the first _next() call, before any write.
  create = true;
  set_min_object_size(3);
}

Sequence ceph::io_exerciser::Seq8::get_id() const {
  return Sequence::SEQUENCE_SEQ8;
}

std::string ceph::io_exerciser::Seq8::get_name() const {
  return "Permutations of offset 3-region 1-block write I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq8::_next() {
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

ceph::io_exerciser::Seq9::Seq9(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), offset(0), length(0) {
  // Seq9 opens every write iteration with a read-back; the !doneread guard fires
  // unconditionally on the first _next() call, before any write.
  create = true;
}

Sequence ceph::io_exerciser::Seq9::get_id() const {
  return Sequence::SEQUENCE_SEQ9;
}

std::string ceph::io_exerciser::Seq9::get_name() const {
  return "Permutations of offset and length write I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq9::_next() {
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

ceph::io_exerciser::Seq11::Seq11(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      count(0),
      doneread(false),
      donebarrier(false) {
  // Seq11 reads back obj_size * (count + 1) blocks after 16 appends; the +1
  // accounts for the initial object content written by CreateOp.
  create = true;
}

Sequence ceph::io_exerciser::Seq11::get_id() const {
  return Sequence::SEQUENCE_SEQ11;
}

std::string ceph::io_exerciser::Seq11::get_name() const {
  return "Permutations of length sequential append I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq11::_next() {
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

ceph::io_exerciser::Seq12::Seq12(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), count(0), overlap(1), doneread(false) {
  // Seq12 reads back obj_size * (count + 1) blocks; the +1 accounts for the
  // initial object content written by CreateOp.
  create = true;
}

Sequence ceph::io_exerciser::Seq12::get_id() const {
  return Sequence::SEQUENCE_SEQ12;
}

std::string ceph::io_exerciser::Seq12::get_name() const {
  return "Permutations of length sequential overwrite+append I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq12::_next() {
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

ceph::io_exerciser::Seq13::Seq13(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency), count(0), gap(1), doneread(false) {
  // Seq13 reads back obj_size * (count + 1) blocks; the +1 accounts for the
  // initial object content written by CreateOp.
  create = true;
  set_min_object_size(2);
}

Sequence ceph::io_exerciser::Seq13::get_id() const {
  return Sequence::SEQUENCE_SEQ13;
}

std::string ceph::io_exerciser::Seq13::get_name() const {
  return "Permutations of length sequential gap+append I/O";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq13::_next() {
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

ceph::io_exerciser::Seq14::Seq14(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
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

void ceph::io_exerciser::Seq14::setup_starts() {
  starts.resize(step);
  for (size_t i = 0; i < step; i++) {
    starts[i] = i;
  }
  std::shuffle(std::begin(starts), std::end(starts), startrng);
  startidx = 0;
  offset = starts[0];
}

Sequence ceph::io_exerciser::Seq14::get_id() const {
  return Sequence::SEQUENCE_SEQ14;
}

std::string ceph::io_exerciser::Seq14::get_name() const {
  return "Permutations of gap stepped write I/Os";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq14::_next() {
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

ceph::io_exerciser::Seq15::Seq15(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
      select_random_object_size();
      if (obj_size < 4) {
        obj_size = 4;
      }
      primary_size = obj_size;
      secondary_size = primary_size - 3;
    }

Sequence ceph::io_exerciser::Seq15::get_id() const {
  return Sequence::SEQUENCE_SEQ15;
}

std::string ceph::io_exerciser::Seq15::get_name() const {
  return "Different permutations of writes to objects of different sizes, then copy, resize and read";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq15::_next() {
  std::unique_ptr<IoOp> r = BarrierOp::generate();

  using Stage = ceph::io_exerciser::Seq15::Stage;
  auto next_stage = [this]() {
    stage = static_cast<Stage>(static_cast<int>(stage)+1);
  };
  switch (stage) {
    case Stage::WRITE_PRIMARY:
      // Seq0 with writes instead of reads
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
      // Seq9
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


// Seq16: Multiple TruncateWrite operations with Consistency checks
// Each operation performs:
//   1. Truncate to a random size between 0 and current object size
//   2. Write a single block (size 1) at a random offset within the object
//   3. Consistency check
ceph::io_exerciser::Seq16::Seq16(std::pair<int, int> obj_size_range, int seed, bool check_consistency)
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

Sequence ceph::io_exerciser::Seq16::get_id() const {
  return Sequence::SEQUENCE_SEQ16;
}

std::string ceph::io_exerciser::Seq16::get_name() const {
  return "Multiple TruncateWrite operations with varying sizes and Consistency checks";
}

void ceph::io_exerciser::Seq16::setup_next_operation() {
  // Generate random truncate size between 0 and current object size
  truncate_size = rng(obj_size + 1);
  
  // Generate random write offset within object size
  // Ensure write stays within bounds (write_offset < obj_size for size 1 write)
  write_offset = obj_size > 0 ? rng(obj_size) : 0;
  
  truncate_write_done = false;
  consistency_done = false;
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq16::_next() {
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

// Seq17: TruncateWrite ops that truncate an object of size X to T and then
// write blocks O to E - 1. T takes every value up to X + 3. O and E take the
// values at and either side of T and X, O also takes 0 and 1, and E also
// takes O + 1 and max(X, T) + 2. Each op is applied to a new object of size
// X and followed by a read of the whole object.
ceph::io_exerciser::Seq17::Seq17(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  select_random_object_size();
  setup_writes();
}

Sequence ceph::io_exerciser::Seq17::get_id() const {
  return Sequence::SEQUENCE_SEQ17;
}

std::string ceph::io_exerciser::Seq17::get_name() const {
  return "Permutations of truncate size, write offset and write length in "
         "a TruncateWrite op on an object of size " +
         std::to_string(obj_size);
}

void ceph::io_exerciser::Seq17::setup_writes() {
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

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq17::_next() {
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

// Generates the combinations of write and truncate parameters used by Seq17
// and Seq18. The points are chosen around the interesting boundaries: the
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

// Seq18: WriteTruncate and WriteTruncate2 operations on objects created with
// a fixed size of WRITE_TRUNCATE_OBJECT_SIZE blocks. Each case:
//   1. Creates the object
//   2. Writes then truncates (once or twice) in a single operation
//   3. Reads the whole object and, if requested, checks consistency
//   4. Removes the object
// The object size range requested by the user is ignored.
ceph::io_exerciser::Seq18::Seq18(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(std::make_pair(static_cast<int>(WRITE_TRUNCATE_OBJECT_SIZE),
                                static_cast<int>(WRITE_TRUNCATE_OBJECT_SIZE)),
                 seed, check_consistency),
      cases(generate_write_truncate_cases(WRITE_TRUNCATE_MAX_SIZE)),
      case_idx(0),
      stage(Stage::WRITE_TRUNCATE) {}

Sequence ceph::io_exerciser::Seq18::get_id() const {
  return Sequence::SEQUENCE_SEQ18;
}

std::string ceph::io_exerciser::Seq18::get_name() const {
  return "WriteTruncate and WriteTruncate2 operations with edge case write "
         "locations and truncate sizes on objects of fixed size";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq18::_next() {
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

ceph::io_exerciser::Seq20::Seq20(std::pair<int, int> obj_size_range, int seed,
                                  bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset1(0),
      offset2(0) {
  create = true;
  set_min_object_size(5);
  set_max_object_size(13);
  select_random_object_size();
}

Sequence ceph::io_exerciser::Seq20::get_id() const {
  return Sequence::SEQUENCE_SEQ20;
}

std::string ceph::io_exerciser::Seq20::get_name() const {
  return "Permutations of write+zero compound op (WriteAndZero)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq20::_next() {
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

ceph::io_exerciser::Seq21::Seq21(std::pair<int, int> obj_size_range, int seed,
                                  bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency),
      offset(0),
      length(1) {
  create = true;
  set_min_object_size(4);
  set_max_object_size(13);
  select_random_object_size();
}

Sequence ceph::io_exerciser::Seq21::get_id() const {
  return Sequence::SEQUENCE_SEQ21;
}

std::string ceph::io_exerciser::Seq21::get_name() const {
  return "Permutations of offset and length zero I/O (misaligned ZERO)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq21::_next() {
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

ceph::io_exerciser::Seq22::Seq22(std::pair<int, int> obj_size_range, int seed,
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

Sequence ceph::io_exerciser::Seq22::get_id() const {
  return Sequence::SEQUENCE_SEQ22;
}

std::string ceph::io_exerciser::Seq22::get_name() const {
  return "Permutations of offset and length 2-region double-zero compound op (DoubleZero)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq22::_next() {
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

ceph::io_exerciser::Seq23::Seq23(std::pair<int, int> obj_size_range, int seed,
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

Sequence ceph::io_exerciser::Seq23::get_id() const {
  return Sequence::SEQUENCE_SEQ23;
}

std::string ceph::io_exerciser::Seq23::get_name() const {
  return "Permutations of zero+truncate compound op (ZeroAndTruncate)";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq23::_next() {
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

ceph::io_exerciser::Seq24::Seq24(std::pair<int, int> obj_size_range, int seed,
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

Sequence ceph::io_exerciser::Seq24::get_id() const {
  return Sequence::SEQUENCE_SEQ24;
}

std::string ceph::io_exerciser::Seq24::get_name() const {
  return "Permutations of mapext verification across zero, write+zero, and "
         "zero+truncate layouts";
}

std::unique_ptr<ceph::io_exerciser::IoOp>
ceph::io_exerciser::Seq24::_next() {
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
      throw ceph::io_exerciser::IoException("Unreachable layout in Seq24");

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

  throw ceph::io_exerciser::IoException("Unreachable phase in Seq24");
}

namespace {
// Fixed parameters for the compose smoke sequences (Seq25/Seq26). The object is
// a small fixed size and each verb gets one canonical, mutually non-overlapping
// parameter set - the goal is op-compatibility coverage, not an offset/length
// edge-case sweep.
constexpr uint64_t COMPOSE_OBJ_SIZE = 10;
constexpr uint64_t COMPOSE_WRITE_OFFSET = 0;
constexpr uint64_t COMPOSE_WRITE_LENGTH = 2;
constexpr uint64_t COMPOSE_ZERO_OFFSET = 4;
constexpr uint64_t COMPOSE_ZERO_LENGTH = 2;
constexpr uint64_t COMPOSE_TRUNCATE_SIZE = 6;
constexpr uint64_t COMPOSE_APPEND_LENGTH = 2;
constexpr uint64_t COMPOSE_READ_OFFSET = 0;
constexpr uint64_t COMPOSE_READ_LENGTH = 2;
// Region read back after each write-compose; always present (min object size
// across all combos stays above it) and model-tracked, so it validates the
// surviving prefix regardless of the combo.
constexpr uint64_t COMPOSE_READBACK_LENGTH = 2;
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

ceph::io_exerciser::Seq25::Seq25(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  // Fix the object size; the baseline write auto-creates, so no CreateOp.
  set_min_object_size(COMPOSE_OBJ_SIZE);
  set_max_object_size(COMPOSE_OBJ_SIZE);
  setup_combos();
}

void ceph::io_exerciser::Seq25::setup_combos() {
  const std::vector<SubOpKind> verbs = {SubOpKind::Write, SubOpKind::Zero,
                                        SubOpKind::Truncate, SubOpKind::Append};
  append_ordered_combos(verbs, 2, combos);
  if (COMPOSE_INCLUDE_TRIPLES) {
    append_ordered_combos(verbs, 3, combos);
  }
}

ceph::io_exerciser::ComposeSubOp ceph::io_exerciser::Seq25::make_subop(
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
    case SubOpKind::Truncate:
      sub.size = COMPOSE_TRUNCATE_SIZE;
      break;
    case SubOpKind::Append:
      sub.length = COMPOSE_APPEND_LENGTH;
      break;
    default:
      throw ceph::io_exerciser::IoException("Unexpected write-family verb in Seq25");
      break;
  }
  return sub;
}

ceph::io_exerciser::Sequence ceph::io_exerciser::Seq25::get_id() const {
  return Sequence::SEQUENCE_SEQ25;
}

std::string ceph::io_exerciser::Seq25::get_name() const {
  return "Smoke test of write-compose ops: every ordered combination of two "
         "distinct write/zero/truncate/append sub-ops in a single transaction";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq25::_next() {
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

  throw ceph::io_exerciser::IoException("Unreachable stage in Seq25");
}

ceph::io_exerciser::Seq26::Seq26(std::pair<int, int> obj_size_range, int seed,
                                 bool check_consistency)
    : IoSequence(obj_size_range, seed, check_consistency) {
  set_min_object_size(COMPOSE_OBJ_SIZE);
  set_max_object_size(COMPOSE_OBJ_SIZE);
  setup_combos();
}

void ceph::io_exerciser::Seq26::setup_combos() {
  const std::vector<SubOpKind> verbs = {SubOpKind::Read, SubOpKind::SparseRead,
                                        SubOpKind::Mapext};
  append_ordered_combos(verbs, 2, combos);
  if (COMPOSE_INCLUDE_TRIPLES) {
    append_ordered_combos(verbs, 3, combos);
  }
}

ceph::io_exerciser::ComposeSubOp ceph::io_exerciser::Seq26::make_subop(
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
      throw ceph::io_exerciser::IoException("Unexpected read-family verb in Seq26");
      break;
  }
  return sub;
}

ceph::io_exerciser::Sequence ceph::io_exerciser::Seq26::get_id() const {
  return Sequence::SEQUENCE_SEQ26;
}

std::string ceph::io_exerciser::Seq26::get_name() const {
  return "Smoke test of read-compose ops: every ordered combination of two "
         "distinct read/sparseread/mapext sub-ops in a single transaction";
}

std::unique_ptr<ceph::io_exerciser::IoOp> ceph::io_exerciser::Seq26::_next() {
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

  throw ceph::io_exerciser::IoException("Unreachable stage in Seq26");
}
