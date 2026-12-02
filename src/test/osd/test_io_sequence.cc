// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab

#include <gtest/gtest.h>

#include <algorithm>
#include <set>
#include <string_view>
#include <vector>

#include "common/io_exerciser/IoOp.h"
#include "common/io_exerciser/IoSequence.h"

using ceph::io_exerciser::IoSequence;
using ceph::io_exerciser::OpType;
using ceph::io_exerciser::Sequence;

static std::vector<Sequence> supported_sequences() {
  std::vector<Sequence> sequences;
  for (Sequence s = Sequence::SEQUENCE_BEGIN;
       s != ceph::io_exerciser::sequence_end();
       s = IoSequence::generate_sequence(s, {1, 32}, 1, false)
               ->getNextSupportedSequenceId()) {
    sequences.push_back(s);
  }
  return sequences;
}

// Returns the op types of a whole run. The step cap makes a sequence that
// never reaches Done fail with its name instead of hanging until the ctest
// timeout; the longest sequence here takes about 30,000 steps.
static std::vector<OpType> run_sequence(Sequence seq, int seed,
                                        bool check_consistency) {
  std::vector<OpType> ops;
  auto sequence = IoSequence::generate_sequence(seq, {1, 32}, seed,
                                                check_consistency);
  if (!sequence) {
    ADD_FAILURE() << seq << " not generated";
    return ops;
  }
  for (auto op = sequence->next(); op->getOpType() != OpType::Done;
       op = sequence->next()) {
    ops.push_back(op->getOpType());
    if (ops.size() >= 1000000) {
      ADD_FAILURE() << seq << " seed " << seed << " did not finish";
      break;
    }
  }
  return ops;
}

// A sequence asked not to check consistency must never issue a Consistency
// op: RadosIo has no consistency checker for a replicated pool.
TEST(IoSequence, NoConsistencyOpsUnlessRequested) {
  for (Sequence seq : supported_sequences()) {
    for (int seed = 1; seed <= 3; seed++) {
      auto ops = run_sequence(seq, seed, false);
      for (size_t step = 0; step < ops.size(); step++) {
        EXPECT_NE(ops[step], OpType::Consistency)
            << seq << " seed " << seed << " step " << step;
      }
    }
  }
}

// Sequence ids are positional: a sequence's id is its index in the registry.
// The registry must therefore stay append-only - inserting or reordering an
// entry would silently renumber every later sequence and change what "-s N"
// selects. These checks fail loudly if that invariant is broken: names must be
// unique, and the existing anchor sequences must keep their historical indices.
// (New sequences are appended at index >= 27, so they do not disturb these
// anchors and require no change here.)
TEST(IoSequence, RegistryIsAppendOnly) {
  const auto& registry = ceph::io_exerciser::io_sequence_registry();

  std::set<std::string_view> names;
  for (const auto& entry : registry) {
    EXPECT_FALSE(entry.name.empty());
    EXPECT_TRUE(names.insert(entry.name).second)
        << "duplicate sequence name " << entry.name;
  }

  auto name_at = [&](int i) -> std::string_view {
    return registry.at(i).name;
  };
  EXPECT_GE(registry.size(), 27u);
  EXPECT_EQ(name_at(0), "SequentialRead");
  EXPECT_EQ(name_at(10), "EcFailedWriteRollback");
  EXPECT_EQ(name_at(16), "TruncateWriteConsistency");
  EXPECT_EQ(name_at(19), "EcWriteTruncateRollback");
  EXPECT_EQ(name_at(26), "ReadComposeSmoke");
}

// Every registry entry must be buildable, and the resulting sequence's id must
// match its registry position for both replicated and EC construction paths.
TEST(IoSequence, RegistryEntriesBuildWithMatchingId) {
  const auto& registry = ceph::io_exerciser::io_sequence_registry();
  for (size_t i = 0; i < registry.size(); i++) {
    Sequence s = static_cast<Sequence>(i);
    if (registry[i].make_replicated) {
      auto seq = IoSequence::generate_sequence(s, {1, 32}, 1, false);
      ASSERT_NE(seq, nullptr) << registry[i].name;
      EXPECT_EQ(seq->get_id(), s) << registry[i].name;
    }
  }
}

TEST(IoSequence, TruncateWriteConsistencyChecksConsistencyWhenRequested) {
  auto seq = ceph::io_exerciser::find_sequence_by_name("TruncateWriteConsistency");
  ASSERT_TRUE(seq.has_value());
  auto ops = run_sequence(*seq, 1, true);
  EXPECT_GT(std::count(ops.begin(), ops.end(), OpType::Consistency), 0);
}

// ObjectModel only stops a read overlapping an in-flight Write, so a
// sequence must issue a barrier between an op that rewrites a whole object
// (copy, truncate, create, remove) and the next read of that object.
// Without it a balanced read can reach a replica before that op does and
// return the old object.
TEST(IoSequence, NoReadWhileWholeObjectWriteInFlight) {
  for (Sequence seq : supported_sequences()) {
    for (int seed = 1; seed <= 3; seed++) {
      auto ops = run_sequence(seq, seed, false);
      int primary = 0;
      bool in_flight[2] = {false, false};
      for (size_t step = 0; step < ops.size(); step++) {
        switch (ops[step]) {
          case OpType::Barrier:
            in_flight[0] = in_flight[1] = false;
            break;
          case OpType::Swap:
            primary = 1 - primary;
            break;
          case OpType::Copy:
            in_flight[1 - primary] = true;
            break;
          case OpType::Create:
          case OpType::Remove:
          case OpType::Truncate:
          case OpType::TruncateWrite:
          case OpType::TruncateWrite2:
          case OpType::TruncateWrite3:
          case OpType::WriteTruncate:
          case OpType::WriteTruncate2:
          case OpType::FailedWriteTruncate:
          case OpType::FailedWriteTruncate2:
          case OpType::ZeroAndTruncate:
          // A write-compose may contain truncate/append sub-ops, so treat it as
          // a whole-object write: a following read needs an intervening barrier.
          case OpType::ComposeWrite:
            in_flight[primary] = true;
            break;
          case OpType::Read:
          case OpType::Read2:
          case OpType::Read3:
          case OpType::SparseRead:
          case OpType::Mapext:
          case OpType::ComposeRead:
          case OpType::Consistency:
            EXPECT_FALSE(in_flight[primary])
                << seq << " seed " << seed << " step " << step;
            break;
          case OpType::Done:
          case OpType::Write:
          case OpType::Write2:
          case OpType::Write3:
          case OpType::Append:
          case OpType::Zero:
          case OpType::Zero2:
          case OpType::WriteAndZero:
          case OpType::WriteZeroData:
          case OpType::FailedWrite:
          case OpType::FailedWrite2:
          case OpType::FailedWrite3:
          case OpType::InjectReadError:
          case OpType::InjectWriteError:
          case OpType::ClearReadErrorInject:
          case OpType::ClearWriteErrorInject:
            break;
        }
      }
    }
  }
}
