// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>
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

enum class Sequence {
  SEQUENCE_SEQ0,
  SEQUENCE_SEQ1,
  SEQUENCE_SEQ2,
  SEQUENCE_SEQ3,
  SEQUENCE_SEQ4,
  SEQUENCE_SEQ5,
  SEQUENCE_SEQ6,
  SEQUENCE_SEQ7,
  SEQUENCE_SEQ8,
  SEQUENCE_SEQ9,
  SEQUENCE_SEQ10,
  SEQUENCE_SEQ11,
  SEQUENCE_SEQ12,
  SEQUENCE_SEQ13,
  SEQUENCE_SEQ14,
  SEQUENCE_SEQ15,
  SEQUENCE_SEQ16,
  SEQUENCE_SEQ17,
  SEQUENCE_SEQ18,
  SEQUENCE_SEQ19,
  SEQUENCE_SEQ20,
  SEQUENCE_SEQ21,
  SEQUENCE_SEQ22,
  SEQUENCE_SEQ23,
  SEQUENCE_SEQ24,
  SEQUENCE_SEQ25,
  SEQUENCE_SEQ26,

  SEQUENCE_END,
  SEQUENCE_BEGIN = SEQUENCE_SEQ0
};

inline Sequence operator++(Sequence& s) {
  return s = (Sequence)(((int)(s) + 1));
}

std::ostream& operator<<(std::ostream& os, const Sequence& seq);

/* Parameters shared by the WriteTruncate sequences (Seq18 and Seq19) */
// Seq18 tests many combinations. Seq19 injects errors, so only tests a few.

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

  virtual Sequence get_id() const = 0;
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

class Seq0 : public IoSequence {
 public:
  Seq0(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
};

class Seq1 : public IoSequence {
 public:
  Seq1(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  int count;
};

class Seq2 : public IoSequence {
 public:
  Seq2(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
};

class Seq3 : public IoSequence {
 public:
  Seq3(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset1;
  uint64_t offset2;
};

class Seq4 : public IoSequence {
 public:
  Seq4(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset1;
  uint64_t offset2;
};

class Seq5 : public IoSequence {
 public:
  Seq5(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
  bool doneread;
  bool donebarrier;
};

class Seq6 : public IoSequence {
 public:
  Seq6(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;
  bool doneread;
  bool donebarrier;
};

class Seq7 : public IoSequence {
 public:
  Seq7(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  bool doneread = true;
  bool donebarrier = false;
};

class Seq8 : public IoSequence {
 public:
  Seq8(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset1;
  uint64_t offset2;
  bool doneread = true;
  bool donebarrier = false;
};

class Seq9 : public IoSequence {
 private:
  uint64_t offset;
  uint64_t length;
  bool doneread = true;
  bool donebarrier = false;

 public:
  Seq9(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

      Sequence get_id() const override;
      std::string get_name() const override;
      std::unique_ptr<IoOp> _next() override;
    };

class Seq11 : public IoSequence {
 private:
  uint64_t count;
  bool doneread = true;
  bool donebarrier = false;

 public:
  Seq11(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq12 : public IoSequence {
 private:
  uint64_t count;
  uint64_t overlap;
  bool doneread = true;
  bool donebarrier = false;

 public:
  Seq12(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq13 : public IoSequence {
 private:
  uint64_t count;
  uint64_t gap;
  bool doneread = true;
  bool donebarrier = false;

 public:
  Seq13(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq14 : public IoSequence {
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
  Seq14(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  void setup_starts();
  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq15 : public IoSequence {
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
  Seq15(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq16 : public IoSequence {
 private:
  uint64_t truncate_size;
  uint64_t write_offset;
  int operation_count;
  int total_operations;
  bool truncate_write_done;
  bool consistency_done;
  
  void setup_next_operation();

 public:
  Seq16(std::pair<int, int> obj_size_range, int seed, bool check_consistency);
  
  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq17 : public IoSequence {
 private:
  uint64_t truncate_size = 0;
  std::vector<std::pair<uint64_t, uint64_t>> writes;
  size_t write_index = 0;
  bool donewrite = false;
  bool doneread = false;

  void setup_writes();

 public:
  Seq17(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

// Seq18: WriteTruncate and WriteTruncate2 operations on objects of a fixed
// size, covering edge cases for the write location and the truncate sizes.
class Seq18 : public IoSequence {
 private:
  enum class Stage { WRITE_TRUNCATE, READ, RESET };

  std::vector<WriteTruncateCase> cases;
  size_t case_idx;
  Stage stage;

 public:
  Seq18(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq20 : public IoSequence {
private:
  uint64_t offset1;
  uint64_t offset2;
  uint64_t current_size = 0;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  Seq20(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq21 : public IoSequence {
private:
  uint64_t offset;
  uint64_t length;
  uint64_t current_size = 0;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  Seq21(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq22 : public IoSequence {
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
  Seq22(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq23 : public IoSequence {
private:
  uint64_t zero_offset;
  uint64_t zero_length;
  uint64_t truncate_size;
  bool doneread = true;
  bool donebarrier = false;
  bool donerecreate = true;

public:
  Seq23(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

class Seq24 : public IoSequence {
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
  Seq24(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

// Seq25: smoke test for the write-compose op. Emits every ordered combination
// of a small set of distinct write-family sub-ops (write, zero, truncate,
// append) in a single transaction, each with one fixed, safe parameter set, to
// surface blatant incompatibilities between sub-ops sharing one op. Not an
// edge-case sweep.
class Seq25 : public IoSequence {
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
  Seq25(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};

// Seq26: smoke test for the read-compose op. Emits every ordered combination of
// distinct read-family sub-ops (read, sparseread, mapext) in a single
// transaction. This is the sequence that exercises the mixed-read dispatch
// paths (e.g. read-before-sparseread) that single-verb read ops cannot express.
class Seq26 : public IoSequence {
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
  Seq26(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;
};
}  // namespace io_exerciser
}  // namespace ceph
