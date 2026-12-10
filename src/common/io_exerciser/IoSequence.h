// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <optional>
#include <string_view>
#include <vector>

#include "IoOp.h"
#include "include/random.h"

/* Overview
 *
 * enum Sequence
 *   Enumeration of the different sequences
 *
 * class IoSequence
 *   Virtual class. IoSequences generate a stream of IoOPs.
 *   Sequences typically exhastively test permutations of
 *   offset and length to allow validation of code such as
 *   Erasure Coding. An IoSequence does not determine
 *   whether I/Os are issued sequentially or in parallel,
 *   it must generate barrier I/Os where operations must
 *   be serialized.
 *
 * class Seq*
 *   Implementations of IoSequence. Each class generates
 *   a different sequence of I/O.
 *
 * generate_sequence
 *   Create an IoSequence
 */

namespace ceph {
namespace io_exerciser {

class IoSequence;

// Sequence is an opaque, positional identifier for an I/O sequence: its integer
// value is the sequence's index in the ordered registry returned by
// io_sequence_registry() (defined in IoSequence.cc). The CLI "-s a,b" option
// selects sequences by these indices.
//
// The registry is APPEND-ONLY: add new sequences at the end so that existing
// indices - and therefore existing "-s" selections and log output - stay
// stable. There is deliberately no per-sequence enumerator any more: identify a
// sequence by its unique registry name, never by a hard-coded number.
enum class Sequence : int { SEQUENCE_BEGIN = 0 };

inline Sequence operator++(Sequence& s) {
  return s = (Sequence)(((int)(s) + 1));
}

std::ostream& operator<<(std::ostream& os, const Sequence& seq);

// Number of registered sequences. Valid ids are [SEQUENCE_BEGIN,
// sequence_count()).
int sequence_count();

// One-past-the-last sentinel, equal to (Sequence)sequence_count(). Used both to
// mark "no sequence" and to terminate iteration over all sequences (replacing
// the old SEQUENCE_END enumerator).
Sequence sequence_end();

// Look up a sequence by its unique registry name, if present.
std::optional<Sequence> find_sequence_by_name(std::string_view name);

// How EcIoSequence builds a sequence for an erasure-coded / recovery pool.
enum class EcSupport {
  // Default: wrap the replicated sequence in a ReadInjectSequence so that read
  // errors are injected while the underlying I/O pattern runs.
  ReadInject,
  // Build exactly the same class as a replicated pool (no injection wrapper).
  Direct,
  // EC-only sequences, built directly by EcIoSequence. These have no replicated
  // factory. Each EC-only sequence needs its own enumerator because its
  // constructor takes the EC profile (km / mapping layers).
  EcFailedWriteRollbackOnly,
  EcWriteTruncateRollbackOnly,
};

// Builds a sequence for a replicated pool. Null for EC-only sequences.
using ReplicatedSequenceFactory = std::function<std::unique_ptr<IoSequence>(
    std::pair<int, int> obj_size_range, int seed, bool check_consistency)>;

// One row of the ordered sequence registry. The row's position in the registry
// is the sequence's id (and its "-s" index).
struct SequenceEntry {
  // Unique, stable identifier. Printed by operator<< and --listsequence and
  // accepted by find_sequence_by_name. New sequences should use a short
  // descriptive name rather than a number.
  std::string_view name;
  // Factory for replicated pools; null means the sequence is EC-only.
  ReplicatedSequenceFactory make_replicated;
  // How the sequence is built for EC / recovery pools.
  EcSupport ec_support;
};

// The single ordered list of all I/O sequences - the source of truth for which
// sequences exist, their order, and their ids. Append-only (see Sequence).
const std::vector<SequenceEntry>& io_sequence_registry();

/* Parameters shared by the WriteTruncate sequences (WriteTruncateSeq and EcWriteTruncateRollbackSeq) */
// WriteTruncateSeq tests many combinations. EcWriteTruncateRollbackSeq injects errors, so only tests a few.

// Objects are always created with this size (in blocks)
constexpr uint64_t WRITE_TRUNCATE_OBJECT_SIZE = 24;
// Truncates may shrink the object to this size (in blocks) ...
constexpr uint64_t WRITE_TRUNCATE_MIN_SIZE = 10;
// ... or grow it to this size (in blocks)
constexpr uint64_t WRITE_TRUNCATE_MAX_SIZE = 30;

// One WriteTruncate test case: a write followed by one (size2 unset) or
// two (size2 set) truncates.
struct WriteTruncateCase {
  uint64_t offset;
  uint64_t length;
  uint64_t size1;
  std::optional<uint64_t> size2;

  // Size of the object after the write and the truncates have been applied.
  uint64_t final_size() const { return size2 ? *size2 : size1; }
};

// Generates the write/truncate combinations. Writes start and finish at edge
// positions relative to the object size and the truncate limits, and none of
// them ends beyond max_write_end (blocks). Each write is combined with a set
// of single truncate sizes and a set of truncate size pairs, all within
// [WRITE_TRUNCATE_MIN_SIZE, WRITE_TRUNCATE_MAX_SIZE].
std::vector<WriteTruncateCase> generate_write_truncate_cases(
    uint64_t max_write_end);

/* I/O Sequences */

class IoSequence {
 public:
  virtual ~IoSequence() = default;

  // The sequence's registry id. Set by generate_sequence() once the concrete
  // sequence has been constructed; no longer a per-class override.
  Sequence get_id() const;
  void set_id(Sequence s);
  virtual std::string get_name_with_seqseed() const;
  virtual std::string get_name() const = 0;
  int get_step() const;
  int get_seed() const;

  virtual Sequence getNextSupportedSequenceId() const;
  virtual std::unique_ptr<IoOp> next();

  virtual bool is_supported(Sequence sequence) const;
  static std::unique_ptr<IoSequence> generate_sequence(
      Sequence s, std::pair<int, int> obj_size_range, int seed, bool check_consistency);

 protected:
  uint64_t min_obj_size;
  uint64_t max_obj_size;
  bool create;
  bool barrier;
  bool done;
  bool remove;
  bool consistency;
  bool consistency_in_progress;
  bool consistency_request_sent;
  bool check_consistency;
  bool swap;
  uint64_t obj_size;
  int step;
  int seed;
  Sequence id = Sequence::SEQUENCE_BEGIN;
  ceph::util::random_number_generator<int> rng =
      ceph::util::random_number_generator<int>();

  IoSequence(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  virtual std::unique_ptr<IoOp> _next() = 0;

  void set_min_object_size(uint64_t size);
  void set_max_object_size(uint64_t size);
  void select_random_object_size();
  std::unique_ptr<IoOp> increment_object_size();
  std::unique_ptr<IoOp> process_remove();
};

class SequentialReadSeq : public IoSequence {
 public:
  SequentialReadSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
};

class RandomReadWriteSeq : public IoSequence {
 public:
  RandomReadWriteSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  int count;
};

class ReadOffsetLengthSeq : public IoSequence {
 public:
  ReadOffsetLengthSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
};

class Read2RegionSeq : public IoSequence {
 public:
  Read2RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset1;
  uint64_t offset2;
};

class Read3RegionSeq : public IoSequence {
 public:
  Read3RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset1;
  uint64_t offset2;
};

class SequentialWriteSeq : public IoSequence {
 public:
  SequentialWriteSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
  bool doneread;
  bool donebarrier;
};

class SequentialWriteAlignedSeq : public IoSequence {
 public:
  SequentialWriteAlignedSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
  bool doneread;
  bool donebarrier;
};

class Write2RegionSeq : public IoSequence {
 public:
  Write2RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  bool doneread = true;
  bool donebarrier = false;
};

class Write3RegionSeq : public IoSequence {
 public:
  Write3RegionSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset1;
  uint64_t offset2;
  bool doneread = true;
  bool donebarrier = false;
};

class WriteOffsetLengthSeq : public IoSequence {
 private:
  uint64_t offset;
  uint64_t length;
  bool doneread = true;
  bool donebarrier = false;

 public:
  WriteOffsetLengthSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

      std::string get_name() const override;
      std::unique_ptr<IoOp> _next() override;
    };

class AppendSeq : public IoSequence {
 private:
  uint64_t count;
  bool doneread = true;
  bool donebarrier = false;

 public:
  AppendSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class OverwriteAppendSeq : public IoSequence {
 private:
  uint64_t count;
  uint64_t overlap;
  bool doneread = true;
  bool donebarrier = false;

 public:
  OverwriteAppendSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class GapAppendSeq : public IoSequence {
 private:
  uint64_t count;
  uint64_t gap;
  bool doneread = true;
  bool donebarrier = false;

 public:
  GapAppendSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class GapSteppedWriteSeq : public IoSequence {
 private:
  uint64_t offset;
  uint64_t step;
  uint64_t target_obj_size;
  uint64_t current_size = 0;
  std::default_random_engine startrng;
  std::vector<uint64_t> starts;
  size_t startidx;
  bool doneread = false;

 public:
  GapSteppedWriteSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  void setup_starts();
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class WriteCopyResizeReadSeq : public IoSequence {
 private:
  uint64_t offset = 0;
  uint64_t length = 0;
  uint64_t primary_size = 0;
  uint64_t secondary_size = 0;
  bool doneread = true;
  bool donebarrier = false;
  enum class Stage {
    WRITE_PRIMARY,
    CREATE_SECONDARY,
    WRITE_SECONDARY,
    COPY_FROM_SECONDARY,
    READ_SECONDARY,
    SWAP_TO_PRIMARY,
    TRUNCATE_PRIMARY,
    READ_PRIMARY,
    DONE
  };
  Stage stage = Stage::WRITE_PRIMARY;

 public:
  WriteCopyResizeReadSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class TruncateWriteConsistencySeq : public IoSequence {
 private:
  uint64_t truncate_size;
  uint64_t write_offset;
  int operation_count;
  int total_operations;
  bool truncate_write_done;
  bool consistency_done;
  
  void setup_next_operation();

 public:
  TruncateWriteConsistencySeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);
  
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class TruncateWritePermutationSeq : public IoSequence {
 private:
  uint64_t truncate_size = 0;
  std::vector<std::pair<uint64_t, uint64_t>> writes;
  size_t write_index = 0;
  bool donewrite = false;
  bool doneread = false;

  void setup_writes();

 public:
  TruncateWritePermutationSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

// WriteTruncateSeq: WriteTruncate and WriteTruncate2 operations on objects of a fixed
// size, covering edge cases for the write location and the truncate sizes.
class WriteTruncateSeq : public IoSequence {
 private:
  enum class Stage { WRITE_TRUNCATE, READ, RESET };

  std::vector<WriteTruncateCase> cases;
  size_t case_idx;
  Stage stage;

 public:
  WriteTruncateSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class WriteAndZeroSeq : public IoSequence {
private:
  uint64_t offset1;
  uint64_t offset2;
  uint64_t current_size = 0;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  WriteAndZeroSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class ZeroMisalignedSeq : public IoSequence {
private:
  uint64_t offset;
  uint64_t length;
  uint64_t current_size = 0;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  ZeroMisalignedSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class DoubleZeroSeq : public IoSequence {
private:
  uint64_t offset1;
  uint64_t length1;
  uint64_t offset2;  // gap: start of region 2 = offset1 + offset2
  uint64_t length2;
  uint64_t current_size = 0;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  DoubleZeroSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class ZeroAndTruncateSeq : public IoSequence {
private:
  uint64_t zero_offset;
  uint64_t zero_length;
  uint64_t truncate_size;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  ZeroAndTruncateSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class MapextLayoutsSeq : public IoSequence {
 private:
  enum class Phase {
    BaselineWrite,
    BarrierBeforeLayout,
    EmitLayout,
    BarrierBeforeMapext,
    EmitMapext,
    Recreate,
  };

  enum class Layout {
    Zero,
    WriteAndZero,
    ZeroAndTruncate,
  };

  Layout layout;
  uint64_t zero_offset;
  uint64_t zero_length;
  uint64_t write_offset;
  uint64_t write_length;
  uint64_t truncate_size;
  uint64_t mapext_length;
  Phase phase;
 public:
  MapextLayoutsSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

// WriteComposeSmokeSeq: smoke test for the write-compose op. Emits every ordered combination
// of a small set of distinct write-family sub-ops (write, zero, writezerodata,
// truncate, append) in a single transaction, each with one fixed, safe parameter set, to
// surface blatant incompatibilities between sub-ops sharing one op. Not an
// edge-case sweep.
class WriteComposeSmokeSeq : public IoSequence {
 private:
  enum class Stage {
    BaselineWrite,
    BarrierBeforeCompose,
    EmitCompose,
    BarrierBeforeRead,
    ReadBack,
    Recreate,
  };

  std::vector<std::vector<SubOpKind>> combos;
  size_t combo_idx = 0;
  Stage stage = Stage::BaselineWrite;

  void setup_combos();
  ComposeSubOp make_subop(SubOpKind kind) const;

 public:
  WriteComposeSmokeSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

// ReadComposeSmokeSeq: smoke test for the read-compose op. Emits every ordered combination of
// distinct read-family sub-ops (read, sparseread, mapext) in a single
// transaction. This is the sequence that exercises the mixed-read dispatch
// paths (e.g. read-before-sparseread) that single-verb read ops cannot express.
class ReadComposeSmokeSeq : public IoSequence {
 private:
  enum class Stage {
    BaselineWrite,
    BarrierBeforeCompose,
    EmitCompose,
    Recreate,
  };

  std::vector<std::vector<SubOpKind>> combos;
  size_t combo_idx = 0;
  Stage stage = Stage::BaselineWrite;

  void setup_combos();
  ComposeSubOp make_subop(SubOpKind kind) const;

 public:
  ReadComposeSmokeSeq(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};
}  // namespace io_exerciser
}  // namespace ceph
