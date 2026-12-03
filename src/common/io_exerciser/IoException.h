// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
#pragma once

#include <stdexcept>
#include <string>
#include <utility>

/* Overview
 *
 * IoException
 *   Thrown for test-harness invariant violations detected on the main
 *   thread (e.g. a sequence generator producing an illegal op, an op whose
 *   ranges are out of bounds or overlap a concurrent op). These indicate a
 *   bug in the test itself, so they are fatal-but-graceful: the op loop
 *   catches them, reports, and exits non-zero instead of core dumping.
 *
 * IoError
 *   A record of a runtime failure observed against librados/the OSD (bad
 *   return code, data-integrity mismatch, unexpected extent map, an op that
 *   should have failed but succeeded, etc.). These are the findings the test
 *   exists to surface. They are recorded (not thrown) because many are
 *   detected on the asio io_thread inside completion callbacks, where an
 *   exception would terminate the process. Depending on configuration the
 *   test either stops at the first one or accumulates them and keeps running.
 */

namespace ceph {
namespace io_exerciser {

class IoException : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

struct IoError {
  std::string oid;        // object the op targeted
  int seq_id{-1};         // Sequence id (cast to int), -1 if unknown
  int step{-1};           // step within the sequence, -1 if unknown
  std::string op_desc;    // op->to_string(block_size) captured at issue time
  std::string detail;     // expected-vs-actual / errno / message
  // True for the first error recorded against a given object. Errors after
  // the first are suspect because the model may have diverged from the OSD.
  bool primary{true};
};

// Thrown on the main thread when a command the test needs to send to the
// cluster fails (e.g. an error injection request is rejected by the OSD).
// Like IoException it stops the test, but it is a problem with the cluster or
// its configuration, not a bug in the test.
class IoCommandException : public IoException {
 public:
  using IoException::IoException;
};

// An IoException annotated with the object, sequence position and op that
// raised it, so the top-level handler can report which op failed.
class IoOpException : public IoException {
 public:
  IoOpException(IoError err, bool command_failure)
      : IoException(err.detail),
        error(std::move(err)),
        command_failure(command_failure) {}
  IoError error;
  // True if the original exception was an IoCommandException.
  bool command_failure;
};

}  // namespace io_exerciser
}  // namespace ceph

// Main-thread invariant check: on failure, throw IoException carrying msg
// instead of aborting. msg must describe the problem in terms a user of the
// test understands (it is only evaluated if the check fails, so it may be a
// fmt::format() call). ONLY use this on the main (op-issuing) thread - an
// exception thrown from an asio completion callback would terminate the
// process. Those paths must record_error() instead.
#define IOEX_ASSERT(cond, msg)                                           \
  do {                                                                   \
    if (!(cond)) {                                                       \
      throw ::ceph::io_exerciser::IoException(std::string(msg));         \
    }                                                                    \
  } while (0)
