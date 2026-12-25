// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/algorithm/string.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <regex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/BackTrace.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"
#include "common/version.h"

#ifndef __has_feature
#define __has_feature(x) 0
#endif

// a dummy function, so we can check "foo" in the backtrace.
// do not mark this function as static or put it into an anonymous namespace,
// otherwise it's function name will be removed in the backtrace.
std::string foo()
{
  std::ostringstream oss;
  // but if ASan is enabled, backtrace() returns one more frame, and the
  // backtrace would look like:
  //
  // ceph version Development (no_version)
  // 1: (ceph::ClibBackTrace::ClibBackTrace(int)+0xf5) [0x555555722bf5]
  // 2: (foo[abi:cxx11]()+0x1fc) [0x555555721b5c]
  // 3: (BackTrace_Basic_Test::TestBody()+0x2db) [0x55555572208b]
  //
  // so we need to skip one more frame
#if __has_feature(address_sanitizer) || defined(__SANITIZE_ADDRESS__)
  oss << ceph::ClibBackTrace(2);
#else
  oss << ceph::ClibBackTrace(1);
#endif
  return oss.str();
}

// a typical backtrace looks like:
//
// ceph version Development (no_version)
// 1: (foo[abi:cxx11]()+0x4a) [0x5562231cf22a]
// 2: (BackTrace_Basic_Test::TestBody()+0x28) [0x5562231cf2fc]
TEST(BackTrace, Basic) {
  std::string bt = foo();
  std::vector<std::string> lines;
  boost::split(lines, bt, boost::is_any_of("\n"));
  const unsigned lineno = 1;
  ASSERT_GT(lines.size(), lineno);
  ASSERT_EQ(lines[0].find(pretty_version_to_str()), 1U);
  std::regex e{"^ 1: "
#ifdef __FreeBSD__
		 "<foo.*>\\s"
		 "at\\s.*$"};
#else
		 "\\(foo.*\\)\\s"
		 "\\[0x[[:xdigit:]]+\\]$"};
#endif
  EXPECT_TRUE(std::regex_match(lines[lineno], e));
}

// ClibBackTrace::capture() is always inline, so frame 0 is the function
// that calls capture(). But if ASan is enabled, the backtrace() interceptor
// of ASan adds one frame before it. Skip this frame.
#if __has_feature(address_sanitizer) || defined(__SANITIZE_ADDRESS__)
static constexpr int CAPTURE_SKIP = 1;
static constexpr int CTOR_SKIP = 2;
#else
static constexpr int CAPTURE_SKIP = 0;
static constexpr int CTOR_SKIP = 1;
#endif

static constexpr size_t MAX_FRAMES = ceph::ClibBackTrace::max;

static std::vector<std::string> to_lines(const ceph::BackTrace& bt)
{
  std::ostringstream oss;
  oss << bt;
  std::string s = oss.str();
  // print() ends each line with a newline. Remove the last one, so that
  // the split does not add an empty line.
  EXPECT_FALSE(s.empty());
  EXPECT_EQ('\n', s.back());
  if (!s.empty() && s.back() == '\n') {
    s.pop_back();
  }
  std::vector<std::string> lines;
  boost::split(lines, s, boost::is_any_of("\n"));
  return lines;
}

// The regular expression for a frame of the function "name", without the
// " <number>: " prefix of print().
static std::string frame_pattern(const std::string& name)
{
#ifdef __FreeBSD__
  return "<" + name + ".*>\\s" "at\\s.*";
#else
  return "\\(" + name + ".*\\)\\s" "\\[0x[[:xdigit:]]+\\]";
#endif
}

// The regular expression for frame line "lineno" (starts at 1) of print()
static std::regex frame_line_regex(unsigned lineno, const std::string& name)
{
  return std::regex{"^ " + std::to_string(lineno) + ": " +
                    frame_pattern(name) + "$"};
}

// Remove the " <number>: " prefix of a frame line of print()
static std::string strip_frame_number(const std::string& line)
{
  auto pos = line.find(": ");
  EXPECT_NE(std::string::npos, pos) << line;
  return pos == std::string::npos ? line : line.substr(pos + 2);
}

// Write the frames of bt.dump() to dumped. Fail if the dump has no
// "backtrace" array.
static void dump_frames(const ceph::ClibBackTrace& bt,
                        std::vector<std::string>& dumped)
{
  JSONFormatter f;
  f.open_object_section("root");
  bt.dump(&f);
  f.close_section();
  std::ostringstream oss;
  f.flush(oss);
  JSONParser parser;
  ASSERT_TRUE(parser.parse(oss.str())) << oss.str();
  dumped = {"not decoded"};
  ASSERT_TRUE(JSONDecoder::decode_json("backtrace", dumped, &parser))
    << oss.str();
}

static void expect_version_line(const std::vector<std::string>& lines)
{
  ASSERT_FALSE(lines.empty());
  EXPECT_EQ(1U, lines[0].find(pretty_version_to_str()));
}

// The functions below are not static and are not in an anonymous
// namespace, so that their names show in the backtrace.
//
// An optimized build must keep a frame with the correct name for each of
// these functions:
// - TEST_NOIPA prevents inlining, and with GCC also cloning and other
//   interprocedural changes. A clone has a local symbol, which
//   backtrace_symbols() cannot find.
// - Each function writes a different value to capture_marker, so that each
//   function has a different body. Thus identical code folding (for
//   example GCC -fipa-icf) does not merge the functions.
// - The empty asm statement after the call prevents a tail call.
#if defined(__has_attribute)
#if __has_attribute(noipa)
#define TEST_NOIPA __attribute__((noipa))
#endif
#endif
#ifndef TEST_NOIPA
#define TEST_NOIPA __attribute__((noinline))
#endif

volatile int capture_marker = 0;

TEST_NOIPA size_t capture_in_thread(void** frames, size_t count)
{
  capture_marker = 1;
  size_t n = ceph::ClibBackTrace::capture(frames, count);
  asm volatile("" ::: "memory");
  return n;
}

TEST_NOIPA size_t capture_inner(void** frames, size_t count)
{
  capture_marker = 2;
  size_t n = ceph::ClibBackTrace::capture(frames, count);
  asm volatile("" ::: "memory");
  return n;
}

TEST_NOIPA size_t capture_outer(void** frames, size_t count)
{
  capture_marker = 3;
  size_t n = capture_inner(frames, count);
  asm volatile("" ::: "memory");
  return n;
}

TEST_NOIPA
void capture_and_trace(std::vector<std::string>& captured,
                       std::vector<std::string>& traced)
{
  capture_marker = 4;
  void* frames[MAX_FRAMES];
  size_t n = ceph::ClibBackTrace::capture(frames, MAX_FRAMES);
  ceph::ClibBackTrace bt(CTOR_SKIP);
  captured = to_lines(ceph::ClibBackTrace(frames, n, CAPTURE_SKIP));
  traced = to_lines(bt);
}

TEST(BackTrace, CaptureOtherThread) {
  void* frames[MAX_FRAMES] = {};
  size_t n = 0;
  std::thread t([&] {
    n = capture_in_thread(frames, MAX_FRAMES);
  });
  t.join();
  ASSERT_GT(n, static_cast<size_t>(CAPTURE_SKIP));
  ASSERT_LE(n, MAX_FRAMES);

  auto lines = to_lines(ceph::ClibBackTrace(frames, n, CAPTURE_SKIP));
  expect_version_line(lines);
  ASSERT_EQ(n - CAPTURE_SKIP + 1, lines.size());
  EXPECT_TRUE(std::regex_match(lines[1],
                               frame_line_regex(1, "capture_in_thread")))
    << lines[1];
  for (size_t i = 1; i < lines.size(); i++) {
    EXPECT_EQ(" " + std::to_string(i) + ": ",
              lines[i].substr(0, std::to_string(i).size() + 3));
  }
}

TEST(BackTrace, CaptureSameAsConstructor) {
  std::vector<std::string> captured;
  std::vector<std::string> traced;
  capture_and_trace(captured, traced);
  expect_version_line(captured);
  expect_version_line(traced);
  EXPECT_EQ(captured[0], traced[0]);
  ASSERT_GT(captured.size(), 2U);
  ASSERT_GT(traced.size(), 2U);

  // Frame 1 is capture_and_trace() in both backtraces. The return
  // addresses are different, because the calls are at different places.
  EXPECT_TRUE(std::regex_match(captured[1],
                               frame_line_regex(1, "capture_and_trace")))
    << captured[1];
  EXPECT_TRUE(std::regex_match(traced[1],
                               frame_line_regex(1, "capture_and_trace")))
    << traced[1];

  // The callers of capture_and_trace() are the same frames. The
  // constructor has one more frame than capture(). If the stack has more
  // than max frames, the constructor loses one frame at the end.
  size_t common = std::min(captured.size(), traced.size());
  for (size_t i = 2; i < common; i++) {
    EXPECT_EQ(captured[i], traced[i]);
  }
  if (captured.size() < MAX_FRAMES + 1 - CAPTURE_SKIP) {
    EXPECT_EQ(captured.size(), traced.size());
  }
}

TEST(BackTrace, CaptureSkip) {
  void* frames[MAX_FRAMES];
  size_t n = capture_outer(frames, MAX_FRAMES);
  ASSERT_GT(n, static_cast<size_t>(CAPTURE_SKIP + 1));

  auto all = to_lines(ceph::ClibBackTrace(frames, n, CAPTURE_SKIP));
  ASSERT_EQ(n - CAPTURE_SKIP + 1, all.size());
  EXPECT_TRUE(std::regex_match(all[1], frame_line_regex(1, "capture_inner")))
    << all[1];
  EXPECT_TRUE(std::regex_match(all[2], frame_line_regex(2, "capture_outer")))
    << all[2];

  auto skipped = to_lines(ceph::ClibBackTrace(frames, n, CAPTURE_SKIP + 1));
  ASSERT_EQ(all.size() - 1, skipped.size());
  EXPECT_TRUE(std::regex_match(skipped[1],
                               frame_line_regex(1, "capture_outer")))
    << skipped[1];
  // The frames are the same, but the numbers start again at 1.
  for (size_t i = 1; i < skipped.size(); i++) {
    EXPECT_EQ(strip_frame_number(all[i + 1]), strip_frame_number(skipped[i]));
  }
}

TEST(BackTrace, CaptureZeroFrames) {
  auto lines = to_lines(ceph::ClibBackTrace(nullptr, 0, 0));
  expect_version_line(lines);
  EXPECT_EQ(1U, lines.size());

  void* frames[MAX_FRAMES];
  size_t n = capture_in_thread(frames, MAX_FRAMES);
  ASSERT_GT(n, 0U);
  lines = to_lines(ceph::ClibBackTrace(frames, 0, 0));
  expect_version_line(lines);
  EXPECT_EQ(1U, lines.size());
}

TEST(BackTrace, CaptureTooManyFrames) {
  void* frame[1];
  ASSERT_EQ(1U, capture_in_thread(frame, 1));

  // Give more frames than max. Use one real address, so that each frame
  // has a symbol.
  std::vector<void*> frames(MAX_FRAMES + 8, frame[0]);
  ceph::ClibBackTrace bt(frames.data(), frames.size(), 0);
  EXPECT_EQ(MAX_FRAMES, bt.size);
  auto lines = to_lines(bt);
  expect_version_line(lines);
  ASSERT_EQ(MAX_FRAMES + 1, lines.size());
  for (size_t i = 1; i < lines.size(); i++) {
    EXPECT_TRUE(std::regex_match(lines[i],
                                 frame_line_regex(i, "capture_in_thread")))
      << lines[i];
  }
}

TEST(BackTrace, CaptureSkipMoreThanCount) {
  void* frames[MAX_FRAMES];
  size_t n = capture_in_thread(frames, MAX_FRAMES);
  ASSERT_GT(n, 0U);
  ceph::ClibBackTrace bt(frames, n, static_cast<int>(n) + 5);
  auto lines = to_lines(bt);
  expect_version_line(lines);
  EXPECT_EQ(1U, lines.size());

  std::vector<std::string> dumped;
  ASSERT_NO_FATAL_FAILURE(dump_frames(bt, dumped));
  EXPECT_TRUE(dumped.empty());
}

TEST(BackTrace, CaptureNegativeSkip) {
  void* frames[MAX_FRAMES];
  size_t n = capture_in_thread(frames, MAX_FRAMES);
  ASSERT_GT(n, 0U);
  // The loops of print() and dump() convert skip to size_t. A negative
  // skip becomes a very large index, so no frame is written.
  ceph::ClibBackTrace bt(frames, n, -1);
  auto lines = to_lines(bt);
  expect_version_line(lines);
  EXPECT_EQ(1U, lines.size());

  std::vector<std::string> dumped;
  ASSERT_NO_FATAL_FAILURE(dump_frames(bt, dumped));
  EXPECT_TRUE(dumped.empty());
}

TEST(BackTrace, CaptureDump) {
  void* frames[MAX_FRAMES] = {};
  size_t n = 0;
  std::thread t([&] {
    n = capture_in_thread(frames, MAX_FRAMES);
  });
  t.join();
  ASSERT_GT(n, static_cast<size_t>(CAPTURE_SKIP));

  ceph::ClibBackTrace bt(frames, n, CAPTURE_SKIP);
  std::vector<std::string> dumped;
  ASSERT_NO_FATAL_FAILURE(dump_frames(bt, dumped));
  ASSERT_EQ(n - CAPTURE_SKIP, dumped.size());
  EXPECT_TRUE(std::regex_match(dumped[0],
                               std::regex{"^" +
                                          frame_pattern("capture_in_thread") +
                                          "$"}))
    << dumped[0];

  // dump() and print() give the same frames.
  auto lines = to_lines(bt);
  ASSERT_EQ(dumped.size() + 1, lines.size());
  for (size_t i = 0; i < dumped.size(); i++) {
    EXPECT_EQ(strip_frame_number(lines[i + 1]), dumped[i]);
  }
}

TEST(BackTrace, Prime) {
  ceph::ClibBackTrace::prime();
  ceph::ClibBackTrace::prime();
  std::vector<std::thread> threads;
  for (int i = 0; i < 4; i++) {
    threads.emplace_back([] { ceph::ClibBackTrace::prime(); });
  }
  for (auto& t : threads) {
    t.join();
  }

  void* frames[MAX_FRAMES];
  size_t n = capture_in_thread(frames, MAX_FRAMES);
  ASSERT_GT(n, static_cast<size_t>(CAPTURE_SKIP));
  auto lines = to_lines(ceph::ClibBackTrace(frames, n, CAPTURE_SKIP));
  expect_version_line(lines);
  ASSERT_GT(lines.size(), 1U);
  EXPECT_TRUE(std::regex_match(lines[1],
                               frame_line_regex(1, "capture_in_thread")))
    << lines[1];
}
