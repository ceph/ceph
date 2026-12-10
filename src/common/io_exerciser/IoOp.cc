#include "IoOp.h"

#include "fmt/format.h"
#include "include/ceph_assert.h"
#include "IoException.h"

using IoOp = ceph::io_exerciser::IoOp;
using OpType = ceph::io_exerciser::OpType;

using DoneOp = ceph::io_exerciser::DoneOp;
using BarrierOp = ceph::io_exerciser::BarrierOp;
using CreateOp = ceph::io_exerciser::CreateOp;
using RemoveOp = ceph::io_exerciser::RemoveOp;
using ConsistencyOp = ceph::io_exerciser::ConsistencyOp;
using SwapOp = ceph::io_exerciser::SwapOp;
using CopyOp = ceph::io_exerciser::CopyOp;
using SingleReadOp = ceph::io_exerciser::SingleReadOp;
using SingleSparseReadOp = ceph::io_exerciser::SingleSparseReadOp;
using DoubleReadOp = ceph::io_exerciser::DoubleReadOp;
using TripleReadOp = ceph::io_exerciser::TripleReadOp;
using SingleWriteOp = ceph::io_exerciser::SingleWriteOp;
using DoubleWriteOp = ceph::io_exerciser::DoubleWriteOp;
using TripleWriteOp = ceph::io_exerciser::TripleWriteOp;
using SingleFailedWriteOp = ceph::io_exerciser::SingleFailedWriteOp;
using DoubleFailedWriteOp = ceph::io_exerciser::DoubleFailedWriteOp;
using TripleFailedWriteOp = ceph::io_exerciser::TripleFailedWriteOp;
using SingleAppendOp = ceph::io_exerciser::SingleAppendOp;
using TruncateOp = ceph::io_exerciser::TruncateOp;
using SingleTruncateWriteOp = ceph::io_exerciser::SingleTruncateWriteOp;
using DoubleTruncateWriteOp = ceph::io_exerciser::DoubleTruncateWriteOp;
using TripleTruncateWriteOp = ceph::io_exerciser::TripleTruncateWriteOp;
using SingleWriteTruncateOp = ceph::io_exerciser::SingleWriteTruncateOp;
using DoubleWriteTruncateOp = ceph::io_exerciser::DoubleWriteTruncateOp;
using SingleFailedWriteTruncateOp = ceph::io_exerciser::SingleFailedWriteTruncateOp;
using DoubleFailedWriteTruncateOp = ceph::io_exerciser::DoubleFailedWriteTruncateOp;
using ZeroOp = ceph::io_exerciser::ZeroOp;
using WriteZeroDataOp = ceph::io_exerciser::WriteZeroDataOp;
using DoubleZeroOp = ceph::io_exerciser::DoubleZeroOp;
using MapextOp = ceph::io_exerciser::MapextOp;
using WriteAndZeroOp = ceph::io_exerciser::WriteAndZeroOp;
using ZeroAndTruncateOp = ceph::io_exerciser::ZeroAndTruncateOp;
using ComposeReadOp = ceph::io_exerciser::ComposeReadOp;
using ComposeWriteOp = ceph::io_exerciser::ComposeWriteOp;
using ComposeSubOp = ceph::io_exerciser::ComposeSubOp;
using SubOpKind = ceph::io_exerciser::SubOpKind;

namespace {
std::string value_to_string(uint64_t v) {
  if (v < 1024 || (v % 1024) != 0) {
    return std::to_string(v);
  } else if (v < 1024 * 1024 || (v % (1024 * 1024)) != 0) {
    return std::to_string(v / 1024) + "K";
  } else {
    return std::to_string(v / 1024 / 1024) + "M";
  }
}
}  // namespace

IoOp::IoOp() {}

template <OpType opType>
ceph::io_exerciser::TestOp<opType>::TestOp() : IoOp() {}

DoneOp::DoneOp() : TestOp<OpType::Done>() {}

std::string DoneOp::to_string(uint64_t block_size) const { return "Done"; }

std::unique_ptr<DoneOp> DoneOp::generate() {
  return std::make_unique<DoneOp>();
}

BarrierOp::BarrierOp() : TestOp<OpType::Barrier>() {}

std::unique_ptr<BarrierOp> BarrierOp::generate() {
  return std::make_unique<BarrierOp>();
}

std::string BarrierOp::to_string(uint64_t block_size) const {
  return "Barrier";
}

CreateOp::CreateOp(uint64_t size) : TestOp<OpType::Create>(), size(size) {}

std::unique_ptr<CreateOp> CreateOp::generate(uint64_t size) {
  return std::make_unique<CreateOp>(size);
}

std::string CreateOp::to_string(uint64_t block_size) const {
  return "Create (size=" + value_to_string(size * block_size) + ")";
}

RemoveOp::RemoveOp() : TestOp<OpType::Remove>() {}

std::unique_ptr<RemoveOp> RemoveOp::generate() {
  return std::make_unique<RemoveOp>();
}

std::string RemoveOp::to_string(uint64_t block_size) const { return "Remove"; }

SwapOp::SwapOp() : TestOp<OpType::Swap>() {}

std::unique_ptr<SwapOp> SwapOp::generate() {
  return std::make_unique<SwapOp>();
}

std::string SwapOp::to_string(uint64_t block_size) const { return "Swap"; }

CopyOp::CopyOp() : TestOp<OpType::Copy>() {}

std::unique_ptr<CopyOp> CopyOp::generate() {
  return std::make_unique<CopyOp>();
}

std::string CopyOp::to_string(uint64_t block_size) const { return "Copy"; }

template <OpType opType, int numIOs>
ceph::io_exerciser::ReadWriteOp<opType, numIOs>::ReadWriteOp(
    std::array<uint64_t, numIOs>&& offset,
    std::array<uint64_t, numIOs>&& length)
    : TestOp<opType>(), offset(offset), length(length) {
  auto compare = [](int i, uint64_t offset1, uint64_t length1, int j,
                    uint64_t offset2, uint64_t length2) {
    const bool disjoint = (offset1 < offset2) ? (offset1 + length1 <= offset2)
                                              : (offset2 + length2 <= offset1);
    IOEX_ASSERT(disjoint,
                fmt::format("{} op has overlapping regions: region {} (offset "
                            "{}, length {} blocks) overlaps region {} (offset "
                            "{}, length {} blocks)",
                            opType, i + 1, offset1, length1, j + 1, offset2,
                            length2));
  };

  if (numIOs > 1) {
    for (int i = 0; i < numIOs - 1; i++) {
      for (int j = i + 1; j < numIOs; j++) {
        compare(i, offset[i], length[i], j, offset[j], length[j]);
      }
    }
  }
}

template <OpType opType, int numIOs>
ceph::io_exerciser::ReadWriteOp<opType, numIOs>::ReadWriteOp(
    std::array<uint64_t, numIOs>&& offset,
    std::array<uint64_t, numIOs>&& length,
    std::optional<bool> balanced_read)
    : ReadWriteOp<opType, numIOs>(std::move(offset), std::move(length)) {
      this->balanced_read = balanced_read;
    }

ConsistencyOp::ConsistencyOp() : TestOp<OpType::Consistency>() {}

std::unique_ptr<ConsistencyOp> ConsistencyOp::generate() {
  return std::make_unique<ConsistencyOp>();
}

std::string ConsistencyOp::to_string(uint64_t block_size) const {
  return "Consistency";
}

template <OpType opType, int numIOs>
std::string ceph::io_exerciser::ReadWriteOp<opType, numIOs>::to_string(
    uint64_t block_size) const {
  std::string offset_length_desc;
  std::string length_desc;
  if (numIOs > 0) {
    offset_length_desc += fmt::format(
        "offset1={}", value_to_string(this->offset[0] * block_size));
    length_desc += fmt::format("length1={}",
                               value_to_string(this->length[0] * block_size));
    offset_length_desc += "," + length_desc;
    for (int i = 1; i < numIOs; i++) {
      std::string length;
      offset_length_desc += fmt::format(
          ",offset{}={}", i + 1, value_to_string(this->offset[i] * block_size));
      length += fmt::format(",length{}={}", i + 1,
                            value_to_string(this->length[i] * block_size));
      length_desc += length;
      offset_length_desc += length;
    }
  }
  switch (opType) {
    case OpType::Read:
      [[fallthrough]];
    case OpType::Read2:
      [[fallthrough]];
    case OpType::Read3:
      return fmt::format("Read{} ({})", numIOs, offset_length_desc);
    case OpType::SparseRead:
      return fmt::format("SparseRead ({})", offset_length_desc);
    case OpType::Write:
      [[fallthrough]];
    case OpType::Write2:
      [[fallthrough]];
    case OpType::Write3:
      return fmt::format("Write{} ({})", numIOs, offset_length_desc);
    case OpType::Append:
      return fmt::format("Append{} ({})", numIOs, length_desc);
    case OpType::FailedWrite:
      [[fallthrough]];
    case OpType::FailedWrite2:
      [[fallthrough]];
    case OpType::FailedWrite3:
      return fmt::format("FailedWrite{} ({})", numIOs, offset_length_desc);
    case OpType::Zero:
      [[fallthrough]];
    case OpType::Zero2:
      return fmt::format("Zero{} ({})", numIOs, offset_length_desc);
    case OpType::WriteZeroData:
      return fmt::format("WriteZeroData ({})", offset_length_desc);
    case OpType::Mapext:
      return fmt::format("Mapext ({})", offset_length_desc);
    default:
      throw ceph::io_exerciser::IoException(
          fmt::format("Internal test error: cannot describe {} op as a "
                      "read/write op",
                      opType));
  }
}

SingleReadOp::SingleReadOp(uint64_t offset, uint64_t length, std::optional<bool> balanced_read)
    : ReadWriteOp<OpType::Read, 1>({offset}, {length}, balanced_read) {}

std::unique_ptr<SingleReadOp> SingleReadOp::generate(uint64_t offset,
                                                     uint64_t length) {
  return std::make_unique<SingleReadOp>(offset, length, std::nullopt);
}

std::unique_ptr<SingleReadOp> SingleReadOp::generate(uint64_t offset,
                                  uint64_t length, bool balanced_read) {
  return std::make_unique<SingleReadOp>(offset, length, balanced_read);
}

SingleSparseReadOp::SingleSparseReadOp(uint64_t offset, uint64_t length,
                                        std::optional<bool> balanced_read)
    : ReadWriteOp<OpType::SparseRead, 1>({offset}, {length}, balanced_read) {}

std::unique_ptr<SingleSparseReadOp> SingleSparseReadOp::generate(
    uint64_t offset, uint64_t length) {
  return std::make_unique<SingleSparseReadOp>(offset, length, std::nullopt);
}

std::unique_ptr<SingleSparseReadOp> SingleSparseReadOp::generate(
    uint64_t offset, uint64_t length, bool balanced_read) {
  return std::make_unique<SingleSparseReadOp>(offset, length, balanced_read);
}

DoubleReadOp::DoubleReadOp(uint64_t offset1, uint64_t length1, uint64_t offset2,
                           uint64_t length2, std::optional<bool> balanced_read)
    : ReadWriteOp<OpType::Read2, 2>({offset1, offset2}, {length1, length2}, balanced_read) {}

std::unique_ptr<DoubleReadOp> DoubleReadOp::generate(uint64_t offset1,
                                                     uint64_t length1,
                                                     uint64_t offset2,
                                                     uint64_t length2) {
  return std::make_unique<DoubleReadOp>(offset1, length1, offset2, length2, std::nullopt);
}

std::unique_ptr<DoubleReadOp> DoubleReadOp::generate(uint64_t offset1,
                                                     uint64_t length1,
                                                     uint64_t offset2,
                                                     uint64_t length2,
                                                     bool balanced_read) {
  return std::make_unique<DoubleReadOp>(offset1, length1, offset2, length2, balanced_read);
}

TripleReadOp::TripleReadOp(uint64_t offset1, uint64_t length1, uint64_t offset2,
                           uint64_t length2, uint64_t offset3, uint64_t length3,
                           std::optional<bool> balanced_read)
    : ReadWriteOp<OpType::Read3, 3>({offset1, offset2, offset3},
                                    {length1, length2, length3},
                                    balanced_read) {}

std::unique_ptr<TripleReadOp> TripleReadOp::generate(
    uint64_t offset1, uint64_t length1, uint64_t offset2, uint64_t length2,
    uint64_t offset3, uint64_t length3) {
  return std::make_unique<TripleReadOp>(offset1, length1, offset2, length2,
                                        offset3, length3, std::nullopt);
}

std::unique_ptr<TripleReadOp> TripleReadOp::generate(
    uint64_t offset1, uint64_t length1, uint64_t offset2, uint64_t length2,
    uint64_t offset3, uint64_t length3, bool balanced_read) {
  return std::make_unique<TripleReadOp>(offset1, length1, offset2, length2,
                                        offset3, length3, balanced_read);
}

SingleWriteOp::SingleWriteOp(uint64_t offset, uint64_t length)
    : ReadWriteOp<OpType::Write, 1>({offset}, {length}) {}

std::unique_ptr<SingleWriteOp> SingleWriteOp::generate(uint64_t offset,
                                                       uint64_t length) {
  return std::make_unique<SingleWriteOp>(offset, length);
}

DoubleWriteOp::DoubleWriteOp(uint64_t offset1, uint64_t length1,
                             uint64_t offset2, uint64_t length2)
    : ReadWriteOp<OpType::Write2, 2>({offset1, offset2}, {length1, length2}) {}

std::unique_ptr<DoubleWriteOp> DoubleWriteOp::generate(uint64_t offset1,
                                                       uint64_t length1,
                                                       uint64_t offset2,
                                                       uint64_t length2) {
  return std::make_unique<DoubleWriteOp>(offset1, length1, offset2, length2);
}

TripleWriteOp::TripleWriteOp(uint64_t offset1, uint64_t length1,
                             uint64_t offset2, uint64_t length2,
                             uint64_t offset3, uint64_t length3)
    : ReadWriteOp<OpType::Write3, 3>({offset1, offset2, offset3},
                                     {length1, length2, length3}) {}

std::unique_ptr<TripleWriteOp> TripleWriteOp::generate(
    uint64_t offset1, uint64_t length1, uint64_t offset2, uint64_t length2,
    uint64_t offset3, uint64_t length3) {
  return std::make_unique<TripleWriteOp>(offset1, length1, offset2, length2,
                                         offset3, length3);
}

SingleAppendOp::SingleAppendOp(uint64_t length)
    : ReadWriteOp<OpType::Append, 1>({0}, {length}) {}

std::unique_ptr<SingleAppendOp> SingleAppendOp::generate(uint64_t length) {
  return std::make_unique<SingleAppendOp>(length);
}

TruncateOp::TruncateOp(uint64_t size)
    : TestOp<OpType::Truncate>(), size(size) {}

std::unique_ptr<TruncateOp> TruncateOp::generate(uint64_t size) {
  return std::make_unique<TruncateOp>(size);
}

std::string TruncateOp::to_string(uint64_t block_size) const {
  return "Truncate (size=" + value_to_string(size * block_size) + ")";
}

template <OpType opType, int N>
ceph::io_exerciser::TruncateWriteOp<opType, N>::TruncateWriteOp(
    uint64_t size, std::array<uint64_t, N>&& offset,
    std::array<uint64_t, N>&& length)
    : TestOp<opType>(), size(size), offset(offset), length(length) {}

template <OpType opType, int N>
std::string ceph::io_exerciser::TruncateWriteOp<opType, N>::to_string(
    uint64_t block_size) const {
  std::string result = "TruncateWrite (size=" + value_to_string(size * block_size);
  for (int i = 0; i < N; i++) {
    result += ", offset" + (N > 1 ? std::to_string(i + 1) : "") + "=" +
              value_to_string(offset[i] * block_size) + ", length" +
              (N > 1 ? std::to_string(i + 1) : "") + "=" +
              value_to_string(length[i] * block_size);
  }
  result += ")";
  return result;
}

SingleTruncateWriteOp::SingleTruncateWriteOp(uint64_t size, uint64_t offset,
                                             uint64_t length)
    : TruncateWriteOp<OpType::TruncateWrite, 1>(size, {offset}, {length}) {}

std::unique_ptr<SingleTruncateWriteOp> SingleTruncateWriteOp::generate(
    uint64_t size, uint64_t offset, uint64_t length) {
  return std::make_unique<SingleTruncateWriteOp>(size, offset, length);
}

DoubleTruncateWriteOp::DoubleTruncateWriteOp(uint64_t size, uint64_t offset1,
                                             uint64_t length1, uint64_t offset2,
                                             uint64_t length2)
    : TruncateWriteOp<OpType::TruncateWrite2, 2>(size, {offset1, offset2},
                                                  {length1, length2}) {}

std::unique_ptr<DoubleTruncateWriteOp> DoubleTruncateWriteOp::generate(
    uint64_t size, uint64_t offset1, uint64_t length1, uint64_t offset2,
    uint64_t length2) {
  return std::make_unique<DoubleTruncateWriteOp>(size, offset1, length1,
                                                 offset2, length2);
}

TripleTruncateWriteOp::TripleTruncateWriteOp(uint64_t size, uint64_t offset1,
                                             uint64_t length1, uint64_t offset2,
                                             uint64_t length2, uint64_t offset3,
                                             uint64_t length3)
    : TruncateWriteOp<OpType::TruncateWrite3, 3>(
          size, {offset1, offset2, offset3}, {length1, length2, length3}) {}

std::unique_ptr<TripleTruncateWriteOp> TripleTruncateWriteOp::generate(
    uint64_t size, uint64_t offset1, uint64_t length1, uint64_t offset2,
    uint64_t length2, uint64_t offset3, uint64_t length3) {
  return std::make_unique<TripleTruncateWriteOp>(size, offset1, length1,
                                                 offset2, length2, offset3,
                                                 length3);
}

// Explicit template instantiations
template class ceph::io_exerciser::TruncateWriteOp<OpType::TruncateWrite, 1>;
template class ceph::io_exerciser::TruncateWriteOp<OpType::TruncateWrite2, 2>;
template class ceph::io_exerciser::TruncateWriteOp<OpType::TruncateWrite3, 3>;

ZeroOp::ZeroOp(uint64_t offset, uint64_t length)
    : ReadWriteOp<OpType::Zero, 1>({offset}, {length}) {}

std::unique_ptr<ZeroOp> ZeroOp::generate(uint64_t offset, uint64_t length) {
  return std::make_unique<ZeroOp>(offset, length);
}

WriteZeroDataOp::WriteZeroDataOp(uint64_t offset, uint64_t length)
    : ReadWriteOp<OpType::WriteZeroData, 1>({offset}, {length}) {}

std::unique_ptr<WriteZeroDataOp> WriteZeroDataOp::generate(uint64_t offset,
                                                            uint64_t length) {
  return std::make_unique<WriteZeroDataOp>(offset, length);
}

MapextOp::MapextOp(uint64_t offset, uint64_t length)
    : ReadWriteOp<OpType::Mapext, 1>({offset}, {length}) {}

std::unique_ptr<MapextOp> MapextOp::generate(uint64_t offset, uint64_t length) {
  return std::make_unique<MapextOp>(offset, length);
}

DoubleZeroOp::DoubleZeroOp(uint64_t offset1, uint64_t length1,
                            uint64_t offset2, uint64_t length2)
    : ReadWriteOp<OpType::Zero2, 2>({offset1, offset2}, {length1, length2}) {}

std::unique_ptr<DoubleZeroOp> DoubleZeroOp::generate(uint64_t offset1,
                                                      uint64_t length1,
                                                      uint64_t offset2,
                                                      uint64_t length2) {
  return std::make_unique<DoubleZeroOp>(offset1, length1, offset2, length2);
}

WriteAndZeroOp::WriteAndZeroOp(uint64_t write_offset, uint64_t write_length,
                                uint64_t zero_offset, uint64_t zero_length)
    : TestOp<OpType::WriteAndZero>(),
      write_offset(write_offset),
      write_length(write_length),
      zero_offset(zero_offset),
      zero_length(zero_length) {}

std::unique_ptr<WriteAndZeroOp> WriteAndZeroOp::generate(uint64_t write_offset,
                                                          uint64_t write_length,
                                                          uint64_t zero_offset,
                                                          uint64_t zero_length) {
  return std::make_unique<WriteAndZeroOp>(write_offset, write_length,
                                          zero_offset, zero_length);
}

std::string WriteAndZeroOp::to_string(uint64_t block_size) const {
  return fmt::format(
      "WriteAndZero (write_offset={},write_length={},zero_offset={},zero_length={})",
      value_to_string(write_offset * block_size),
      value_to_string(write_length * block_size),
      value_to_string(zero_offset * block_size),
      value_to_string(zero_length * block_size));
}

ZeroAndTruncateOp::ZeroAndTruncateOp(uint64_t zero_offset, uint64_t zero_length,
                                      uint64_t truncate_size)
    : TestOp<OpType::ZeroAndTruncate>(),
      zero_offset(zero_offset),
      zero_length(zero_length),
      truncate_size(truncate_size) {}

std::unique_ptr<ZeroAndTruncateOp> ZeroAndTruncateOp::generate(
    uint64_t zero_offset, uint64_t zero_length, uint64_t truncate_size) {
  return std::make_unique<ZeroAndTruncateOp>(zero_offset, zero_length, truncate_size);
}

std::string ZeroAndTruncateOp::to_string(uint64_t block_size) const {
  return fmt::format(
      "ZeroAndTruncate (zero_offset={},zero_length={},truncate_size={})",
      value_to_string(zero_offset * block_size),
      value_to_string(zero_length * block_size),
      value_to_string(truncate_size * block_size));
}

namespace {
std::string subop_to_string(const ComposeSubOp& s, uint64_t block_size) {
  switch (s.kind) {
    case SubOpKind::Write:
      return fmt::format("write(offset={},length={})",
                         value_to_string(s.offset * block_size),
                         value_to_string(s.length * block_size));
    case SubOpKind::Zero:
      return fmt::format("zero(offset={},length={})",
                         value_to_string(s.offset * block_size),
                         value_to_string(s.length * block_size));
    case SubOpKind::WriteZeroData:
      return fmt::format("writezerodata(offset={},length={})",
                         value_to_string(s.offset * block_size),
                         value_to_string(s.length * block_size));
    case SubOpKind::Truncate:
      return fmt::format("truncate(size={})",
                         value_to_string(s.size * block_size));
    case SubOpKind::Append:
      return fmt::format("append(length={})",
                         value_to_string(s.length * block_size));
    case SubOpKind::Create:
      return fmt::format("create(size={})",
                         value_to_string(s.size * block_size));
    case SubOpKind::Remove:
      return "remove()";
    case SubOpKind::Read:
      return fmt::format("read(offset={},length={})",
                         value_to_string(s.offset * block_size),
                         value_to_string(s.length * block_size));
    case SubOpKind::SparseRead:
      return fmt::format("sparseread(offset={},length={})",
                         value_to_string(s.offset * block_size),
                         value_to_string(s.length * block_size));
    case SubOpKind::Mapext:
      return fmt::format("mapext(offset={},length={})",
                         value_to_string(s.offset * block_size),
                         value_to_string(s.length * block_size));
    default:
      throw ceph::io_exerciser::IoException(fmt::format(
          "Internal test error: compose op contains an unknown sub-op type "
          "({})",
          static_cast<int>(s.kind)));
      return "";
  }
}

std::string subops_to_string(const std::vector<ComposeSubOp>& subops,
                             uint64_t block_size) {
  std::string s;
  for (const auto& subop : subops) {
    if (!s.empty()) {
      s += ",";
    }
    s += subop_to_string(subop, block_size);
  }
  return s;
}
}  // namespace

ComposeWriteOp::ComposeWriteOp(std::vector<ComposeSubOp>&& subops,
                               bool expect_failure)
    : TestOp<OpType::ComposeWrite>(),
      subops(std::move(subops)),
      expect_failure(expect_failure) {}

std::unique_ptr<ComposeWriteOp> ComposeWriteOp::generate(
    std::vector<ComposeSubOp>&& subops, bool expect_failure) {
  return std::make_unique<ComposeWriteOp>(std::move(subops), expect_failure);
}

std::string ComposeWriteOp::to_string(uint64_t block_size) const {
  return fmt::format("ComposeWrite{} [{}]", expect_failure ? " (fail)" : "",
                     subops_to_string(subops, block_size));
}

ComposeReadOp::ComposeReadOp(std::vector<ComposeSubOp>&& subops,
                             std::optional<bool> balanced_read)
    : TestOp<OpType::ComposeRead>(),
      subops(std::move(subops)),
      balanced_read(balanced_read) {}

std::unique_ptr<ComposeReadOp> ComposeReadOp::generate(
    std::vector<ComposeSubOp>&& subops, std::optional<bool> balanced_read) {
  return std::make_unique<ComposeReadOp>(std::move(subops), balanced_read);
}

std::string ComposeReadOp::to_string(uint64_t block_size) const {
  std::string balanced;
  if (balanced_read.has_value()) {
    balanced = *balanced_read ? " (balanced)" : " (unbalanced)";
  }
  return fmt::format("ComposeRead{} [{}]", balanced,
                     subops_to_string(subops, block_size));
}

SingleFailedWriteOp::SingleFailedWriteOp(uint64_t offset, uint64_t length)
    : ReadWriteOp<OpType::FailedWrite, 1>({offset}, {length}) {}

std::unique_ptr<SingleFailedWriteOp> SingleFailedWriteOp::generate(
    uint64_t offset, uint64_t length) {
  return std::make_unique<SingleFailedWriteOp>(offset, length);
}

DoubleFailedWriteOp::DoubleFailedWriteOp(uint64_t offset1, uint64_t length1,
                                         uint64_t offset2, uint64_t length2)
    : ReadWriteOp<OpType::FailedWrite2, 2>({offset1, offset2},
                                           {length1, length2}) {}

std::unique_ptr<DoubleFailedWriteOp> DoubleFailedWriteOp::generate(
    uint64_t offset1, uint64_t length1, uint64_t offset2, uint64_t length2) {
  return std::make_unique<DoubleFailedWriteOp>(offset1, length1, offset2,
                                               length2);
}

TripleFailedWriteOp::TripleFailedWriteOp(uint64_t offset1, uint64_t length1,
                                         uint64_t offset2, uint64_t length2,
                                         uint64_t offset3, uint64_t length3)
    : ReadWriteOp<OpType::FailedWrite3, 3>({offset1, offset2, offset3},
                                           {length1, length2, length3}) {}

std::unique_ptr<TripleFailedWriteOp> TripleFailedWriteOp::generate(
    uint64_t offset1, uint64_t length1, uint64_t offset2, uint64_t length2,
    uint64_t offset3, uint64_t length3) {
  return std::make_unique<TripleFailedWriteOp>(offset1, length1, offset2,
                                               length2, offset3, length3);
}

template <OpType opType, int N>
ceph::io_exerciser::WriteTruncateOp<opType, N>::WriteTruncateOp(
    uint64_t offset, uint64_t length,
    std::array<uint64_t, N>&& size)
    : TestOp<opType>(), offset(offset), length(length), size(size) {}

template <OpType opType, int N>
std::string ceph::io_exerciser::WriteTruncateOp<opType, N>::to_string(
    uint64_t block_size) const {
  std::string name;
  if constexpr (opType == OpType::FailedWriteTruncate ||
                opType == OpType::FailedWriteTruncate2) {
    name = "FailedWriteTruncate";
  } else {
    name = "WriteTruncate";
  }
  if constexpr (N > 1) {
    name += std::to_string(N);
  }
  std::string result = name + " (offset=" + value_to_string(offset * block_size) +
                       ", length=" + value_to_string(length * block_size);
  for (int i = 0; i < N; i++) {
    result += ", size" + (N > 1 ? std::to_string(i + 1) : "") + "=" +
              value_to_string(size[i] * block_size);
  }
  result += ")";
  return result;
}

SingleWriteTruncateOp::SingleWriteTruncateOp(uint64_t offset, uint64_t length,
                                             uint64_t size)
    : WriteTruncateOp<OpType::WriteTruncate, 1>(offset, length, {size}) {}

std::unique_ptr<SingleWriteTruncateOp> SingleWriteTruncateOp::generate(
    uint64_t offset, uint64_t length, uint64_t size) {
  return std::make_unique<SingleWriteTruncateOp>(offset, length, size);
}

DoubleWriteTruncateOp::DoubleWriteTruncateOp(uint64_t offset, uint64_t length,
                                             uint64_t size1, uint64_t size2)
    : WriteTruncateOp<OpType::WriteTruncate2, 2>(offset, length,
                                                 {size1, size2}) {}

std::unique_ptr<DoubleWriteTruncateOp> DoubleWriteTruncateOp::generate(
    uint64_t offset, uint64_t length, uint64_t size1, uint64_t size2) {
  return std::make_unique<DoubleWriteTruncateOp>(offset, length, size1, size2);
}

SingleFailedWriteTruncateOp::SingleFailedWriteTruncateOp(
    uint64_t offset, uint64_t length, uint64_t size)
    : WriteTruncateOp<OpType::FailedWriteTruncate, 1>(offset, length, {size}) {}

std::unique_ptr<SingleFailedWriteTruncateOp>
SingleFailedWriteTruncateOp::generate(uint64_t offset, uint64_t length,
                                      uint64_t size) {
  return std::make_unique<SingleFailedWriteTruncateOp>(offset, length, size);
}

DoubleFailedWriteTruncateOp::DoubleFailedWriteTruncateOp(
    uint64_t offset, uint64_t length, uint64_t size1, uint64_t size2)
    : WriteTruncateOp<OpType::FailedWriteTruncate2, 2>(offset, length,
                                                       {size1, size2}) {}

std::unique_ptr<DoubleFailedWriteTruncateOp>
DoubleFailedWriteTruncateOp::generate(uint64_t offset, uint64_t length,
                                      uint64_t size1, uint64_t size2) {
  return std::make_unique<DoubleFailedWriteTruncateOp>(offset, length, size1,
                                                       size2);
}

// Explicit template instantiations
template class ceph::io_exerciser::WriteTruncateOp<OpType::WriteTruncate, 1>;
template class ceph::io_exerciser::WriteTruncateOp<OpType::WriteTruncate2, 2>;
template class ceph::io_exerciser::WriteTruncateOp<OpType::FailedWriteTruncate, 1>;
template class ceph::io_exerciser::WriteTruncateOp<OpType::FailedWriteTruncate2, 2>;

template <ceph::io_exerciser::OpType opType>
ceph::io_exerciser::InjectErrorOp<opType>::InjectErrorOp(
    int shard, const std::optional<uint64_t>& type,
    const std::optional<uint64_t>& when,
    const std::optional<uint64_t>& duration)
    : TestOp<opType>(),
      shard(shard),
      type(type),
      when(when),
      duration(duration) {}

template <ceph::io_exerciser::OpType opType>
std::string ceph::io_exerciser::InjectErrorOp<opType>::to_string(
    uint64_t blocksize) const {
  std::string_view inject_type = get_inject_type_string();
  return fmt::format(
      "Inject {} error on shard {} of type {}"
      " after {} successful inject(s) lasting {} inject(s)",
      inject_type, shard, type.value_or(0), when.value_or(0),
      duration.value_or(1));
}

ceph::io_exerciser::InjectReadErrorOp::InjectReadErrorOp(
    int shard, const std::optional<uint64_t>& type,
    const std::optional<uint64_t>& when,
    const std::optional<uint64_t>& duration)
    : InjectErrorOp<OpType::InjectReadError>(shard, type, when, duration) {}

std::unique_ptr<ceph::io_exerciser::InjectReadErrorOp>
ceph::io_exerciser ::InjectReadErrorOp::generate(
    int shard, const std::optional<uint64_t>& type,
    const std::optional<uint64_t>& when,
    const std::optional<uint64_t>& duration) {
  return std::make_unique<InjectReadErrorOp>(shard, type, when, duration);
}

ceph::io_exerciser::InjectWriteErrorOp::InjectWriteErrorOp(
    int shard, const std::optional<uint64_t>& type,
    const std::optional<uint64_t>& when,
    const std::optional<uint64_t>& duration)
    : InjectErrorOp<OpType::InjectWriteError>(shard, type, when, duration) {}

std::unique_ptr<ceph::io_exerciser::InjectWriteErrorOp>
ceph::io_exerciser ::InjectWriteErrorOp::generate(
    int shard, const std::optional<uint64_t>& type,
    const std::optional<uint64_t>& when,
    const std::optional<uint64_t>& duration) {
  return std::make_unique<InjectWriteErrorOp>(shard, type, when, duration);
}

template <ceph::io_exerciser::OpType opType>
ceph::io_exerciser::ClearErrorInjectOp<opType>::ClearErrorInjectOp(
    int shard, const std::optional<uint64_t>& type)
    : TestOp<opType>(), shard(shard), type(type) {}

template <ceph::io_exerciser::OpType opType>
std::string ceph::io_exerciser::ClearErrorInjectOp<opType>::to_string(
    uint64_t blocksize) const {
  std::string_view inject_type = get_inject_type_string();
  return fmt::format("Clear {} injects on shard {} of type {}", inject_type,
                     shard, type.value_or(0));
}

ceph::io_exerciser::ClearReadErrorInjectOp::ClearReadErrorInjectOp(
    int shard, const std::optional<uint64_t>& type)
    : ClearErrorInjectOp<OpType::ClearReadErrorInject>(shard, type) {}

std::unique_ptr<ceph::io_exerciser::ClearReadErrorInjectOp>
ceph::io_exerciser ::ClearReadErrorInjectOp::generate(
    int shard, const std::optional<uint64_t>& type) {
  return std::make_unique<ClearReadErrorInjectOp>(shard, type);
}

ceph::io_exerciser::ClearWriteErrorInjectOp::ClearWriteErrorInjectOp(
    int shard, const std::optional<uint64_t>& type)
    : ClearErrorInjectOp<OpType::ClearWriteErrorInject>(shard, type) {}

std::unique_ptr<ceph::io_exerciser::ClearWriteErrorInjectOp>
ceph::io_exerciser ::ClearWriteErrorInjectOp::generate(
    int shard, const std::optional<uint64_t>& type) {
  return std::make_unique<ClearWriteErrorInjectOp>(shard, type);
}

namespace {
// One sub-op of the given kind per (offset, length) pair of a ReadWriteOp.
template <OpType opType, int N>
void append_ranges(std::vector<ComposeSubOp>& subops,
                   const ceph::io_exerciser::ReadWriteOp<opType, N>& op,
                   SubOpKind kind) {
  for (int i = 0; i < N; i++) {
    subops.push_back(ComposeSubOp{.kind = kind,
                                  .offset = op.offset[i],
                                  .length = op.length[i]});
  }
}

template <typename Op>
std::unique_ptr<IoOp> compose_write_from_ranges(const IoOp& op, SubOpKind kind,
                                   bool expect_failure = false) {
  std::vector<ComposeSubOp> subops;
  append_ranges(subops, static_cast<const Op&>(op), kind);
  return ComposeWriteOp::generate(std::move(subops), expect_failure);
}

// TruncateWrite*: truncate to size, then N writes.
template <typename Op>
std::unique_ptr<IoOp> compose_truncate_write(const IoOp& op) {
  const auto& twOp = static_cast<const Op&>(op);
  std::vector<ComposeSubOp> subops;
  subops.push_back(
      ComposeSubOp{.kind = SubOpKind::Truncate, .size = twOp.size});
  for (size_t i = 0; i < twOp.offset.size(); i++) {
    subops.push_back(ComposeSubOp{.kind = SubOpKind::Write,
                                  .offset = twOp.offset[i],
                                  .length = twOp.length[i]});
  }
  return ComposeWriteOp::generate(std::move(subops), false);
}

// (Failed)WriteTruncate*: one write, then N truncates.
template <typename Op>
std::unique_ptr<IoOp> compose_write_truncate(const IoOp& op,
                                           bool expect_failure) {
  const auto& wtOp = static_cast<const Op&>(op);
  std::vector<ComposeSubOp> subops;
  subops.push_back(ComposeSubOp{.kind = SubOpKind::Write,
                                .offset = wtOp.offset,
                                .length = wtOp.length});
  for (uint64_t size : wtOp.size) {
    subops.push_back(ComposeSubOp{.kind = SubOpKind::Truncate, .size = size});
  }
  return ComposeWriteOp::generate(std::move(subops), expect_failure);
}

template <typename Op>
std::unique_ptr<IoOp> compose_read_from_ranges(const IoOp& op, SubOpKind kind) {
  const auto& readOp = static_cast<const Op&>(op);
  std::vector<ComposeSubOp> subops;
  append_ranges(subops, readOp, kind);
  return ComposeReadOp::generate(std::move(subops), readOp.balanced_read);
}
}  // namespace

std::unique_ptr<IoOp> ceph::io_exerciser::to_compose_op(const IoOp& op) {
  switch (op.getOpType()) {
    // --- write family ---
    case OpType::Write:
      return compose_write_from_ranges<SingleWriteOp>(op, SubOpKind::Write);
    case OpType::Write2:
      return compose_write_from_ranges<DoubleWriteOp>(op, SubOpKind::Write);
    case OpType::Write3:
      return compose_write_from_ranges<TripleWriteOp>(op, SubOpKind::Write);
    case OpType::FailedWrite:
      return compose_write_from_ranges<SingleFailedWriteOp>(op, SubOpKind::Write, true);
    case OpType::FailedWrite2:
      return compose_write_from_ranges<DoubleFailedWriteOp>(op, SubOpKind::Write, true);
    case OpType::FailedWrite3:
      return compose_write_from_ranges<TripleFailedWriteOp>(op, SubOpKind::Write, true);
    case OpType::Zero:
      return compose_write_from_ranges<ZeroOp>(op, SubOpKind::Zero);
    case OpType::Zero2:
      return compose_write_from_ranges<DoubleZeroOp>(op, SubOpKind::Zero);
    case OpType::WriteZeroData:
      return compose_write_from_ranges<WriteZeroDataOp>(op, SubOpKind::WriteZeroData);
    case OpType::Append: {
      // The offset is resolved by ObjectModel when the converted op is
      // applied.
      const auto& appendOp = static_cast<const SingleAppendOp&>(op);
      return ComposeWriteOp::generate(
          {ComposeSubOp{.kind = SubOpKind::Append,
                        .length = appendOp.length[0]}},
          false);
    }
    case OpType::Create:
      return ComposeWriteOp::generate(
          {ComposeSubOp{.kind = SubOpKind::Create,
                        .size = static_cast<const CreateOp&>(op).size}},
          false);
    case OpType::Truncate:
      return ComposeWriteOp::generate(
          {ComposeSubOp{.kind = SubOpKind::Truncate,
                        .size = static_cast<const TruncateOp&>(op).size}},
          false);

    // --- read family ---
    case OpType::Read:
      return compose_read_from_ranges<SingleReadOp>(op, SubOpKind::Read);
    case OpType::Read2:
      return compose_read_from_ranges<DoubleReadOp>(op, SubOpKind::Read);
    case OpType::Read3:
      return compose_read_from_ranges<TripleReadOp>(op, SubOpKind::Read);
    case OpType::SparseRead:
      return compose_read_from_ranges<SingleSparseReadOp>(op, SubOpKind::SparseRead);
    case OpType::Mapext: {
      // Standalone Mapext has always been issued unbalanced (flags = 0, no
      // rng() draw); keep that rather than inheriting balanced_read_percentage.
      const auto& mapextOp = static_cast<const MapextOp&>(op);
      std::vector<ComposeSubOp> subops;
      append_ranges(subops, mapextOp, SubOpKind::Mapext);
      return ComposeReadOp::generate(std::move(subops), false);
    }

    // --- combo family ---
    case OpType::TruncateWrite:
      return compose_truncate_write<SingleTruncateWriteOp>(op);
    case OpType::TruncateWrite2:
      return compose_truncate_write<DoubleTruncateWriteOp>(op);
    case OpType::TruncateWrite3:
      return compose_truncate_write<TripleTruncateWriteOp>(op);
    case OpType::WriteTruncate:
      return compose_write_truncate<SingleWriteTruncateOp>(op, false);
    case OpType::WriteTruncate2:
      return compose_write_truncate<DoubleWriteTruncateOp>(op, false);
    case OpType::FailedWriteTruncate:
      return compose_write_truncate<SingleFailedWriteTruncateOp>(op, true);
    case OpType::FailedWriteTruncate2:
      return compose_write_truncate<DoubleFailedWriteTruncateOp>(op, true);
    case OpType::WriteAndZero: {
      const auto& wzOp = static_cast<const WriteAndZeroOp&>(op);
      return ComposeWriteOp::generate(
          {ComposeSubOp{.kind = SubOpKind::Write,
                        .offset = wzOp.write_offset,
                        .length = wzOp.write_length},
           ComposeSubOp{.kind = SubOpKind::Zero,
                        .offset = wzOp.zero_offset,
                        .length = wzOp.zero_length}},
          false);
    }
    case OpType::ZeroAndTruncate: {
      const auto& ztOp = static_cast<const ZeroAndTruncateOp&>(op);
      return ComposeWriteOp::generate(
          {ComposeSubOp{.kind = SubOpKind::Zero,
                        .offset = ztOp.zero_offset,
                        .length = ztOp.zero_length},
           ComposeSubOp{.kind = SubOpKind::Truncate,
                        .size = ztOp.truncate_size}},
          false);
    }

    default:
      // Not converted: compose ops themselves, Remove (dont_delete_objects
      // renames the object), Copy, Swap, Consistency, Barrier, Done and
      // error-inject ops.
      return nullptr;
  }
}
