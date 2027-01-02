// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "gtest/gtest.h"
#include "include/compat.h"
#include "include/cephfs/libcephfs.h"
#include "include/ceph_fs.h"
#include "include/stat.h"
#include "include/rados/librados.hpp"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>

#ifdef __linux__
#include <limits.h>
#endif

#include <fmt/format.h>
#include <string>
#include <thread>
#include <vector>
#include <cstring>
#include <algorithm>
#include <atomic>
#include <chrono>

using namespace std;
using namespace std::chrono;

static const size_t OBJECT_SIZE = 4 * 1024 * 1024;  // 4MB default

/*
 * Helper: create a file with known repeating content for verification.
 */
static int create_pattern_file(struct ceph_mount_info *cmount, const char *path,
                               size_t size, int flags = O_WRONLY | O_CREAT)
{
  int fd = ceph_open(cmount, path, flags, 0666);
  if (fd < 0)
    return fd;

  char buf[4096];
  for (size_t off = 0; off < size; off += sizeof(buf)) {
    size_t chunk = std::min(size - off, sizeof(buf));
    for (size_t i = 0; i < chunk; i++)
      buf[i] = (char)((off + i) & 0xff);
    int r = ceph_write(cmount, fd, buf, chunk, off);
    if (r != (int)chunk) {
      ceph_close(cmount, fd);
      return r < 0 ? r : -EIO;
    }
  }

  ceph_close(cmount, fd);
  return 0;
}

/*
 * Helper: verify file content against the pattern created by create_pattern_file.
 */
static int verify_pattern_file(struct ceph_mount_info *cmount, const char *path,
                               size_t offset, size_t size)
{
  int fd = ceph_open(cmount, path, O_RDONLY, 0);
  if (fd < 0)
    return fd;

  char buf[4096];
  for (size_t off = offset; off < offset + size; off += sizeof(buf)) {
    size_t chunk = std::min((offset + size) - off, sizeof(buf));
    int r = ceph_read(cmount, fd, buf, chunk, off);
    if (r != (int)chunk) {
      ceph_close(cmount, fd);
      return r < 0 ? r : -EIO;
    }
    for (size_t i = 0; i < chunk; i++) {
      char expected = (char)(((off - offset) + i) & 0xff);
      if (buf[i] != expected) {
        fmt::print(stderr, "mismatch at off {}: got 0x{:02x}, expected 0x{:02x}\n",
                   off + i, (unsigned char)buf[i], (unsigned char)expected);
        ceph_close(cmount, fd);
        return -EIO;
      }
    }
  }

  ceph_close(cmount, fd);
  return 0;
}

/*
 * Test basic copy_file_range with a small file (manual fallback path).
 * Small files below object_size exercise the manual read/write fallback.
 */
TEST(LibCephFS, CopyFileRange_SmallFile) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  auto dir = fmt::format("test_cfr_small_{}", getpid());
  ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));

  auto src_path = fmt::format("{}/src", dir);
  auto dst_path = fmt::format("{}/dst", dir);

  size_t file_size = 1024;
  ASSERT_EQ(0, create_pattern_file(cmount, src_path.c_str(), file_size));

  int src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
  ASSERT_GT(src_fd, 0);
  int dst_fd = ceph_open(cmount, dst_path.c_str(), O_WRONLY | O_CREAT, 0666);
  ASSERT_GT(dst_fd, 0);

  int64_t src_off = 0, dst_off = 0;
  ssize_t ret = ceph_copy_file_range(cmount, src_fd, &src_off, dst_fd, &dst_off,
                                     file_size, 0);
  ASSERT_EQ(ret, (ssize_t)file_size);
  ASSERT_EQ(src_off, (int64_t)file_size);
  ASSERT_EQ(dst_off, (int64_t)file_size);

  ceph_close(cmount, src_fd);
  ceph_close(cmount, dst_fd);

  ASSERT_EQ(0, verify_pattern_file(cmount, dst_path.c_str(), 0, file_size));
  ASSERT_EQ(0, verify_pattern_file(cmount, src_path.c_str(), 0, file_size));

  ceph_unlink(cmount, src_path.c_str());
  ceph_unlink(cmount, dst_path.c_str());
  ceph_rmdir(cmount, dir.c_str());
  ceph_shutdown(cmount);
}

/*
 * Test copy_file_range with a file larger than object_size.
 * This exercises the CEPH_OSD_OP_COPY_FROM2 server-side copy path.
 */
TEST(LibCephFS, CopyFileRange_LargeFile) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  auto dir = fmt::format("test_cfr_large_{}", getpid());
  ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));

  auto src_path = fmt::format("{}/src", dir);
  auto dst_path = fmt::format("{}/dst", dir);

  size_t file_size = 100 * OBJECT_SIZE;
  ASSERT_EQ(0, create_pattern_file(cmount, src_path.c_str(), file_size));

  int src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
  ASSERT_GT(src_fd, 0);
  int dst_fd = ceph_open(cmount, dst_path.c_str(), O_WRONLY | O_CREAT, 0666);
  ASSERT_GT(dst_fd, 0);

  int64_t src_off = 0, dst_off = 0;
  ssize_t ret = ceph_copy_file_range(cmount, src_fd, &src_off, dst_fd, &dst_off,
                                     file_size, 0);
  ASSERT_EQ(ret, (ssize_t)file_size);
  ASSERT_EQ(src_off, (int64_t)file_size);
  ASSERT_EQ(dst_off, (int64_t)file_size);

  ceph_close(cmount, src_fd);
  ceph_close(cmount, dst_fd);

  ASSERT_EQ(0, verify_pattern_file(cmount, dst_path.c_str(), 0, file_size));
  ASSERT_EQ(0, verify_pattern_file(cmount, src_path.c_str(), 0, file_size));

  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_statx(cmount, dst_path.c_str(), &stx, CEPH_STATX_SIZE, 0));
  ASSERT_EQ(stx.stx_size, (uint64_t)file_size);

  ceph_unlink(cmount, src_path.c_str());
  ceph_unlink(cmount, dst_path.c_str());
  ceph_rmdir(cmount, dir.c_str());
  ceph_shutdown(cmount);
}

/*
 * Test copying a sub-range of a file (not starting at offset 0).
 * Both object-aligned and non-aligned sub-ranges are tested.
 */
TEST(LibCephFS, CopyFileRange_SubRange) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  auto dir = fmt::format("test_cfr_subrange_{}", getpid());
  ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));

  auto src_path = fmt::format("{}/src", dir);
  auto dst_path = fmt::format("{}/dst", dir);

  size_t file_size = 3 * OBJECT_SIZE;
  ASSERT_EQ(0, create_pattern_file(cmount, src_path.c_str(), file_size));

  /*
   * Test 1: Object-aligned sub-range copy (uses server-side offload)
   */
  {
    int src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
    ASSERT_GT(src_fd, 0);
    int dst_fd = ceph_open(cmount, dst_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666);
    ASSERT_GT(dst_fd, 0);

    int64_t src_off = OBJECT_SIZE, dst_off = 0;
    size_t copy_len = OBJECT_SIZE;
    ssize_t ret = ceph_copy_file_range(cmount, src_fd, &src_off, dst_fd, &dst_off,
                                       copy_len, 0);
    ASSERT_EQ(ret, (ssize_t)copy_len);
    ASSERT_EQ(src_off, (int64_t)(OBJECT_SIZE + copy_len));
    ASSERT_EQ(dst_off, (int64_t)copy_len);

    ceph_close(cmount, src_fd);
    ceph_close(cmount, dst_fd);

    ASSERT_EQ(0, verify_pattern_file(cmount, dst_path.c_str(), 0, copy_len));
  }

  /*
   * Test 2: Non-object-aligned sub-range (uses manual fallback)
   */
  auto dst2_path = fmt::format("{}/dst2", dir);
  {
    int src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
    ASSERT_GT(src_fd, 0);
    int dst_fd = ceph_open(cmount, dst2_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666);
    ASSERT_GT(dst_fd, 0);

    int64_t src_off = 512, dst_off = 100;
    size_t copy_len = 5000;
    ssize_t ret = ceph_copy_file_range(cmount, src_fd, &src_off, dst_fd, &dst_off,
                                       copy_len, 0);
    ASSERT_EQ(ret, (ssize_t)copy_len);
    ASSERT_EQ(src_off, (int64_t)(512 + copy_len));
    ASSERT_EQ(dst_off, (int64_t)(100 + copy_len));

    ceph_close(cmount, src_fd);
    ceph_close(cmount, dst_fd);

    // Verify: read dst from offset 100, compare with src from offset 512
    int vfd = ceph_open(cmount, dst2_path.c_str(), O_RDONLY, 0);
    ASSERT_GT(vfd, 0);
    int sfd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
    ASSERT_GT(sfd, 0);

    char dbuf[1024], sbuf[1024];
    for (size_t i = 0; i < copy_len; i += sizeof(dbuf)) {
      size_t chunk = std::min(copy_len - i, sizeof(dbuf));
      ASSERT_EQ((int)chunk, ceph_read(cmount, sfd, sbuf, chunk, 512 + i));
      ASSERT_EQ((int)chunk, ceph_read(cmount, vfd, dbuf, chunk, 100 + i));
      ASSERT_EQ(0, memcmp(sbuf, dbuf, chunk));
    }
    ceph_close(cmount, sfd);
    ceph_close(cmount, vfd);
  }

  ceph_unlink(cmount, src_path.c_str());
  ceph_unlink(cmount, dst_path.c_str());
  ceph_unlink(cmount, dst2_path.c_str());
  ceph_rmdir(cmount, dir.c_str());
  ceph_shutdown(cmount);
}

/*
 * Test that copy_file_range correctly handles zero-length copy.
 */
TEST(LibCephFS, CopyFileRange_ZeroLength) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  auto dir = fmt::format("test_cfr_zero_{}", getpid());
  ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));

  auto src_path = fmt::format("{}/src", dir);
  auto dst_path = fmt::format("{}/dst", dir);

  ASSERT_EQ(0, create_pattern_file(cmount, src_path.c_str(), 1024));

  int src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
  ASSERT_GT(src_fd, 0);
  int dst_fd = ceph_open(cmount, dst_path.c_str(), O_WRONLY | O_CREAT, 0666);
  ASSERT_GT(dst_fd, 0);

  int64_t src_off = 0, dst_off = 0;
  ssize_t ret = ceph_copy_file_range(cmount, src_fd, &src_off, dst_fd, &dst_off, 0, 0);
  ASSERT_EQ(ret, 0);
  ASSERT_EQ(src_off, 0);
  ASSERT_EQ(dst_off, 0);

  ceph_close(cmount, src_fd);
  ceph_close(cmount, dst_fd);

  ceph_unlink(cmount, src_path.c_str());
  ceph_unlink(cmount, dst_path.c_str());
  ceph_rmdir(cmount, dir.c_str());
  ceph_shutdown(cmount);
}

/*
 * Test copy_file_range to an existing file (overwrite a sub-range).
 */
TEST(LibCephFS, CopyFileRange_Overwrite) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  auto dir = fmt::format("test_cfr_overwrite_{}", getpid());
  ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));

  auto src_path = fmt::format("{}/src", dir);
  auto dst_path = fmt::format("{}/dst", dir);

  size_t file_size = 1024 * 1024;  // 1MB
  ASSERT_EQ(0, create_pattern_file(cmount, src_path.c_str(), file_size));

  // Create a dst file with different content
  int dst_fd = ceph_open(cmount, dst_path.c_str(), O_WRONLY | O_CREAT, 0666);
  ASSERT_GT(dst_fd, 0);
  char fill[4096];
  memset(fill, 0x42, sizeof(fill));
  for (size_t off = 0; off < file_size; off += sizeof(fill))
    ASSERT_EQ((int)sizeof(fill), ceph_write(cmount, dst_fd, fill, sizeof(fill), off));
  ceph_close(cmount, dst_fd);

  // Copy over a middle section of dst
  int src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
  ASSERT_GT(src_fd, 0);
  dst_fd = ceph_open(cmount, dst_path.c_str(), O_RDWR, 0);
  ASSERT_GT(dst_fd, 0);

  int64_t src_off = 4096, dst_off = 8192;
  size_t copy_len = 16384;
  ssize_t ret = ceph_copy_file_range(cmount, src_fd, &src_off, dst_fd, &dst_off,
                                     copy_len, 0);
  ASSERT_EQ(ret, (ssize_t)copy_len);

  ceph_close(cmount, src_fd);
  ceph_close(cmount, dst_fd);

  // Verify: dst[8192..24576) should match src[4096..20480)
  src_fd = ceph_open(cmount, src_path.c_str(), O_RDONLY, 0);
  dst_fd = ceph_open(cmount, dst_path.c_str(), O_RDONLY, 0);
  char sbuf[4096], dbuf[4096];
  for (size_t i = 0; i < copy_len; i += sizeof(sbuf)) {
    size_t chunk = std::min(copy_len - i, sizeof(sbuf));
    ASSERT_EQ((int)chunk, ceph_read(cmount, src_fd, sbuf, chunk, 4096 + i));
    ASSERT_EQ((int)chunk, ceph_read(cmount, dst_fd, dbuf, chunk, 8192 + i));
    ASSERT_EQ(0, memcmp(sbuf, dbuf, chunk));
  }
  ceph_close(cmount, src_fd);
  ceph_close(cmount, dst_fd);

  ceph_unlink(cmount, src_path.c_str());
  ceph_unlink(cmount, dst_path.c_str());
  ceph_rmdir(cmount, dir.c_str());
  ceph_shutdown(cmount);
}

/*
 * The tests below use small objects, to copy many of them quickly.
 */
class CopyFileRange : public ::testing::Test {
protected:
  static constexpr int OBJ = 65536;

  struct ceph_mount_info *cmount = nullptr;
  std::string dir;
  std::vector<std::string> files;

  static struct ceph_mount_info *new_mount() {
    struct ceph_mount_info *cm;
    if (ceph_create(&cm, nullptr) || ceph_conf_read_file(cm, nullptr) ||
        ceph_conf_parse_env(cm, nullptr) || ceph_mount(cm, "/"))
      return nullptr;
    return cm;
  }

  void SetUp() override {
    cmount = new_mount();
    ASSERT_NE(nullptr, cmount);
    dir = fmt::format("/test_cfr_{}_{}", getpid(),
                      ::testing::UnitTest::GetInstance()->current_test_info()->name());
    ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));
  }

  void TearDown() override {
    if (!cmount)
      return;
    for (auto &f : files)
      ceph_unlink(cmount, f.c_str());
    ceph_rmdir(cmount, dir.c_str());
    ceph_shutdown(cmount);
  }

  int open_small(const std::string &name, int flags, struct ceph_mount_info *cm = nullptr) {
    auto path = dir + "/" + name;
    if (std::find(files.begin(), files.end(), path) == files.end())
      files.push_back(path);
    return ceph_open_layout(cm ? cm : cmount, path.c_str(), flags, 0666, OBJ, 1, OBJ, nullptr);
  }

  static std::string pattern(size_t len, unsigned seed) {
    std::string s(len, 0);
    for (size_t i = 0; i < len; i++)
      s[i] = (char)(1 + (i * 7 + (i >> 9) + seed * 31) % 255);
    return s;
  }

  int write_all(int fd, const std::string &s, int64_t off = 0) {
    int r = ceph_write(cmount, fd, s.data(), s.size(), off);
    return r == (int)s.size() ? 0 : (r < 0 ? r : -EIO);
  }

  static std::string read_all(struct ceph_mount_info *cm, const std::string &path) {
    std::string out;
    int fd = ceph_open(cm, path.c_str(), O_RDONLY, 0);
    if (fd < 0)
      return "open failed";
    std::string buf(1 << 20, 0);
    int r;
    while ((r = ceph_read(cm, fd, buf.data(), buf.size(), out.size())) > 0)
      out.append(buf, 0, r);
    ceph_close(cm, fd);
    return out;
  }

  // read through another mount, for the data that is really in the OSDs
  std::string read_other(const std::string &name) {
    auto cm = new_mount();
    if (!cm)
      return "mount failed";
    auto s = read_all(cm, dir + "/" + name);
    ceph_shutdown(cm);
    return s;
  }

  // Crimson has no copy-from: the client reads and writes everything there.
  static bool osds_can_copy() {
    librados::Rados rados;
    bufferlist outbl;
    if (rados.init(nullptr) || rados.conf_read_file(nullptr) ||
        rados.conf_parse_env(nullptr) || rados.connect() ||
        rados.mon_command(R"({"prefix": "osd metadata", "format": "json"})",
                          {}, &outbl, nullptr)) {
      ADD_FAILURE() << "no osd metadata";
      return true;
    }
    return outbl.to_str().find("\"osd_type\":\"crimson\"") == std::string::npos;
  }

  // the bytes the OSDs copied for this mount
  int64_t offloaded() {
    char *dump = nullptr;
    int len = ceph_get_perf_counters(cmount, &dump);
    if (len < 0)
      return len;
    std::string s(dump, len);
    free(dump);
    auto p = s.find("\"copy_from_bytes\":");
    return p == s.npos ? -ENOENT : atoll(s.c_str() + p + strlen("\"copy_from_bytes\":"));
  }

  int64_t copy(int sfd, int64_t soff, int dfd, int64_t doff, size_t len,
               struct ceph_mount_info *cm = nullptr) {
    int64_t total = 0;
    while (len > 0) {
      int64_t s0 = soff, d0 = doff;
      int r = ceph_copy_file_range(cm ? cm : cmount, sfd, &soff, dfd, &doff, len, 0);
      if (r < 0)
        return total ? total : r;
      EXPECT_EQ(s0 + r, soff);
      EXPECT_EQ(d0 + r, doff);
      if (r == 0)
        break;
      total += r;
      len -= std::min<size_t>(len, r);
    }
    return total;
  }

  int64_t size_of(const std::string &name) {
    struct ceph_statx stx;
    int r = ceph_statx(cmount, (dir + "/" + name).c_str(), &stx, CEPH_STATX_SIZE, 0);
    return r < 0 ? r : (int64_t)stx.stx_size;
  }
};

// whole objects are copied by the OSDs, the rest is read and written
TEST_F(CopyFileRange, Offload) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  auto data = pattern(200 * OBJ + 123, 1);
  // not flushed: the copy has to do that
  ASSERT_EQ(0, write_all(s, data));
  ASSERT_EQ((int64_t)data.size(), copy(s, 0, d, 0, data.size()));
  if (osds_can_copy())
    ASSERT_EQ(199 * OBJ, offloaded());
  ASSERT_EQ((int64_t)data.size(), size_of("dst"));
  ASSERT_TRUE(data == read_other("dst"));

  // offsets that are not aligned, but in the same way
  int64_t before = offloaded();
  ASSERT_EQ(10 * OBJ, copy(s, 2 * OBJ + 100, d, 7 * OBJ + 100, 10 * OBJ));
  if (osds_can_copy())
    ASSERT_EQ(before + 9 * OBJ, offloaded());
  data.replace(7 * OBJ + 100, 10 * OBJ, data.substr(2 * OBJ + 100, 10 * OBJ));
  ASSERT_TRUE(data == read_other("dst"));

  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

// a copy ends at the EOF of the source
TEST_F(CopyFileRange, PastEOF) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  auto data = pattern(5 * OBJ / 2, 2);
  ASSERT_EQ(0, write_all(s, data));
  ASSERT_EQ((int64_t)data.size(), copy(s, 0, d, 0, 10 * OBJ));
  ASSERT_EQ((int64_t)data.size(), size_of("dst"));
  ASSERT_TRUE(data == read_other("dst"));
  ASSERT_EQ(0, copy(s, data.size(), d, data.size(), OBJ));
  ASSERT_EQ(0, copy(s, 4 * OBJ, d, 4 * OBJ, 4 * OBJ));
  ASSERT_EQ((int64_t)data.size(), size_of("dst"));

  // a range that doesn't fit in the file even by its first object
  int d2 = open_small("dst2", O_RDWR | O_CREAT);
  ASSERT_LE(0, d2);
  ASSERT_EQ(OBJ / 2, copy(s, 2 * OBJ, d2, 3 * OBJ, 2 * OBJ));
  ASSERT_EQ(7 * OBJ / 2, size_of("dst2"));

  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
  ASSERT_EQ(0, ceph_close(cmount, d2));
}

TEST_F(CopyFileRange, Invalid) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  auto data = pattern(4 * OBJ, 3), old = pattern(4 * OBJ, 4);
  ASSERT_EQ(0, write_all(s, data));
  ASSERT_EQ(0, write_all(d, old));
  ASSERT_EQ(0, ceph_fsync(cmount, d, 0));

  int s_wr = open_small("src", O_WRONLY), d_rd = open_small("dst", O_RDONLY);
  int d_app = open_small("dst", O_WRONLY | O_APPEND);
  int dfd = ceph_open(cmount, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, s_wr);
  ASSERT_LE(0, d_rd);
  ASSERT_LE(0, d_app);
  ASSERT_LE(0, dfd);
  for (size_t len : {(size_t)100, (size_t)3 * OBJ}) {
    for (int64_t off : {0, OBJ}) {
      ASSERT_EQ(-EBADF, copy(s_wr, off, d, off, len));
      ASSERT_EQ(-EBADF, copy(s, off, d_rd, off, len));
      ASSERT_EQ(-EBADF, copy(s, off, d_app, off, len));
      ASSERT_EQ(-EBADF, copy(s, off, 12345, off, len));
      ASSERT_EQ(-EBADF, copy(12345, off, d, off, len));
      ASSERT_EQ(-EISDIR, copy(dfd, off, d, off, len));
      int64_t so = off, dof = off;
      ASSERT_EQ(-EINVAL, ceph_copy_file_range(cmount, s, &so, d, &dof, len, 1));
      ASSERT_EQ(off, so);
      ASSERT_EQ(off, dof);
    }
  }
  ASSERT_EQ(-EINVAL, copy(s, -1, d, 0, OBJ));
  ASSERT_EQ(-EINVAL, copy(s, 0, d, -1, OBJ));
  // the same file: overlapping or not
  ASSERT_EQ(-EINVAL, copy(s, 0, s, OBJ, 2 * OBJ));
  ASSERT_EQ(-EINVAL, copy(s, OBJ, s, OBJ, OBJ));
  ASSERT_TRUE(data == read_other("src"));
  ASSERT_TRUE(old == read_other("dst"));
  ASSERT_EQ(2 * OBJ, copy(s, 0, s, 2 * OBJ, 2 * OBJ));
  data.replace(2 * OBJ, 2 * OBJ, data.substr(0, 2 * OBJ));
  ASSERT_TRUE(data == read_other("src"));

  for (int fd : {s, d, s_wr, d_rd, d_app, dfd})
    ASSERT_EQ(0, ceph_close(cmount, fd));
}

// holes stay holes, and replace what was in the destination
TEST_F(CopyFileRange, Holes) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  std::string data(20 * OBJ, 0);
  for (int i : {2, 3, 7, 12}) {
    auto p = pattern(OBJ, i);
    data.replace(i * OBJ, OBJ, p);
    ASSERT_EQ(0, write_all(s, p, i * OBJ));
  }
  ASSERT_EQ(0, ceph_ftruncate(cmount, s, data.size()));
  ASSERT_EQ(0, write_all(d, pattern(15 * OBJ, 99)));
  ASSERT_EQ((int64_t)data.size(), copy(s, 0, d, 0, data.size()));
  if (osds_can_copy())
    ASSERT_EQ(19 * OBJ, offloaded());
  ASSERT_EQ((int64_t)data.size(), size_of("dst"));
  ASSERT_TRUE(data == read_all(cmount, dir + "/dst"));
  ASSERT_TRUE(data == read_other("dst"));
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

// what the client has cached of the destination
TEST_F(CopyFileRange, CachedDestination) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  auto data = pattern(8 * OBJ, 5), old = pattern(8 * OBJ, 6);
  ASSERT_EQ(0, write_all(s, data));
  // clean
  ASSERT_EQ(0, write_all(d, old));
  ASSERT_EQ(0, ceph_fsync(cmount, d, 0));
  std::string buf(8 * OBJ, 0);
  ASSERT_EQ(8 * OBJ, ceph_read(cmount, d, buf.data(), buf.size(), 0));
  ASSERT_TRUE(buf == old);
  struct ceph_statx before, after;
  ASSERT_EQ(0, ceph_fstatx(cmount, d, &before, CEPH_STATX_MTIME | CEPH_STATX_VERSION, 0));
  usleep(20000);
  ASSERT_EQ(4 * OBJ, copy(s, 2 * OBJ, d, 2 * OBJ, 4 * OBJ));
  ASSERT_EQ(0, ceph_fstatx(cmount, d, &after, CEPH_STATX_MTIME | CEPH_STATX_VERSION, 0));
  ASSERT_LT(before.stx_version, after.stx_version);
  ASSERT_TRUE(before.stx_mtime.tv_sec < after.stx_mtime.tv_sec ||
              (before.stx_mtime.tv_sec == after.stx_mtime.tv_sec &&
               before.stx_mtime.tv_nsec < after.stx_mtime.tv_nsec));
  old.replace(2 * OBJ, 4 * OBJ, data.substr(2 * OBJ, 4 * OBJ));
  ASSERT_EQ(8 * OBJ, ceph_read(cmount, d, buf.data(), buf.size(), 0));
  ASSERT_TRUE(buf == old);
  // dirty
  auto dirty = pattern(8 * OBJ, 7);
  ASSERT_EQ(0, write_all(d, dirty));
  ASSERT_EQ(4 * OBJ, copy(s, 2 * OBJ, d, 2 * OBJ, 4 * OBJ));
  dirty.replace(2 * OBJ, 4 * OBJ, data.substr(2 * OBJ, 4 * OBJ));
  ASSERT_EQ(8 * OBJ, ceph_read(cmount, d, buf.data(), buf.size(), 0));
  ASSERT_TRUE(buf == dirty);
  ASSERT_EQ(0, ceph_fsync(cmount, d, 0));
  ASSERT_TRUE(dirty == read_other("dst"));
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

// a copy must leave the backtrace of the destination alone
/*
 * A read of the destination that is in flight when the copy is done must not
 * leave anything but the copied data in the cache.
 */
TEST_F(CopyFileRange, ReadInFlight) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  const int64_t n = 16;
  auto data = pattern(n * OBJ, 9);
  ASSERT_EQ(0, write_all(s, data));
  ASSERT_EQ(0, ceph_fsync(cmount, s, 0));

  for (int i = 0; i < 60; i++) {
    // both over existing objects and over none
    ASSERT_EQ(0, ceph_ftruncate(cmount, d, 0));
    if (i % 2)
      ASSERT_EQ(0, write_all(d, pattern(n * OBJ, 10 + i)));
    else
      ASSERT_EQ(0, ceph_ftruncate(cmount, d, n * OBJ));
    ASSERT_EQ(0, ceph_fsync(cmount, d, 0));

    std::atomic<bool> stop = false;
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; t++) {
      readers.emplace_back([&, t] {
        std::string buf(65536, 0);
        for (int64_t j = t; !stop; j += 7)
          ceph_read(cmount, d, buf.data(), buf.size(),
                    j * buf.size() % (n * OBJ));
      });
    }
    int64_t r = copy(s, 0, d, 0, n * OBJ);
    stop = true;
    for (auto& t : readers)
      t.join();
    ASSERT_EQ(n * OBJ, r);
    std::string buf(n * OBJ, 0);
    ASSERT_EQ(n * OBJ, ceph_read(cmount, d, buf.data(), buf.size(), 0));
    ASSERT_TRUE(buf == data) << "round " << i;
  }
  if (osds_can_copy())
    ASSERT_LT(0, offloaded());
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

/*
 * The MDS truncates the objects of a file after it has replied, so the old
 * data may still be there when the file has grown again.  Put it back into
 * an object to get that for sure.
 */
TEST_F(CopyFileRange, TruncatedSource) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  auto data = pattern(6 * OBJ, 11);
  ASSERT_EQ(0, write_all(s, data));
  ASSERT_EQ(0, ceph_fsync(cmount, s, 0));
  ASSERT_EQ(0, ceph_ftruncate(cmount, s, 3 * OBJ));
  ASSERT_EQ(0, ceph_ftruncate(cmount, s, 6 * OBJ));

  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_fstatx(cmount, s, &stx, CEPH_STATX_INO, 0));
  librados::Rados rados;
  ASSERT_EQ(0, rados.init(nullptr));
  ASSERT_EQ(0, rados.conf_read_file(nullptr));
  ASSERT_EQ(0, rados.conf_parse_env(nullptr));
  ASSERT_EQ(0, rados.connect());
  librados::IoCtx io;
  ASSERT_EQ(0, rados.ioctx_create2(ceph_get_file_pool(cmount, s), io));
  auto oid = fmt::format("{:x}.00000004", stx.stx_ino);
  // the MDS leaves an empty object with the new truncate_seq behind
  uint64_t size = 1;
  for (int i = 0; i < 60; i++) {
    int r = io.stat(oid, &size, nullptr);
    if (r == -ENOENT || (r == 0 && size == 0)) {
      size = 0;
      break;
    }
    sleep(1);
  }
  ASSERT_EQ(0u, size);
  int r = io.remove(oid);
  ASSERT_TRUE(r == 0 || r == -ENOENT);
  librados::bufferlist bl;
  bl.append(data.substr(4 * OBJ, OBJ));
  ASSERT_EQ(0, io.write_full(oid, bl));

  data.replace(3 * OBJ, 3 * OBJ, std::string(3 * OBJ, 0));
  std::string buf(6 * OBJ, 1);
  ASSERT_EQ(6 * OBJ, ceph_read(cmount, s, buf.data(), buf.size(), 0));
  ASSERT_TRUE(buf == data);
  ASSERT_EQ(6 * OBJ, copy(s, 0, d, 0, 6 * OBJ));
  ASSERT_TRUE(data == read_other("dst"));
  // what is left of the truncated file is still copied by the OSDs
  if (osds_can_copy())
    ASSERT_LT(0, offloaded());
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

TEST_F(CopyFileRange, Backtrace) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  int d = open_small("dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  auto data = pattern(4 * OBJ, 8);
  ASSERT_EQ(0, write_all(s, data));
  ASSERT_EQ(0, write_all(d, "x"));
  ASSERT_EQ(0, ceph_fsync(cmount, s, 0));
  ASSERT_EQ(0, ceph_fsync(cmount, d, 0));

  // the MDS writes the backtraces when the log segment expires
  const char *cmd = "{\"prefix\": \"flush journal\"}";
  char *out = nullptr, *outs = nullptr;
  size_t outl = 0, outsl = 0;
  ASSERT_EQ(0, ceph_mds_command(cmount, "0", &cmd, 1, nullptr, 0,
                                &out, &outl, &outs, &outsl));
  ceph_buffer_free(out);
  ceph_buffer_free(outs);

  struct ceph_statx stx;
  int pool = ceph_get_file_pool(cmount, d);
  ASSERT_LE(0, pool);
  ASSERT_EQ(0, ceph_fstatx(cmount, d, &stx, CEPH_STATX_INO, 0));
  auto oid = fmt::format("{:x}.00000000", stx.stx_ino);

  librados::Rados rados;
  ASSERT_EQ(0, rados.init(nullptr));
  ASSERT_EQ(0, rados.conf_read_file(nullptr));
  ASSERT_EQ(0, rados.conf_parse_env(nullptr));
  ASSERT_EQ(0, rados.connect());
  librados::IoCtx io;
  ASSERT_EQ(0, rados.ioctx_create2(pool, io));
  librados::bufferlist before, after;
  for (int i = 0; i < 60; i++) {
    if (io.getxattr(oid, "parent", before) > 0)
      break;
    sleep(1);
  }
  ASSERT_LT(0u, before.length());
  for (int64_t soff : {0, OBJ}) {
    ASSERT_EQ(3 * OBJ, copy(s, soff, d, 0, 3 * OBJ));
    after.clear();
    ASSERT_LT(0, io.getxattr(oid, "parent", after));
    ASSERT_TRUE(before.contents_equal(after));
    ASSERT_TRUE(data.substr(soff, 3 * OBJ) == read_other("dst"));
  }
  if (osds_can_copy())
    ASSERT_LT(0, offloaded());
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

// the return value is an int
TEST_F(CopyFileRange, Over2GiB) {
  auto sp = dir + "/src", dp = dir + "/dst";
  files = {sp, dp};
  int s = ceph_open(cmount, sp.c_str(), O_RDWR | O_CREAT, 0666);
  ASSERT_LE(0, s);
  int d = ceph_open(cmount, dp.c_str(), O_RDWR | O_CREAT, 0666);
  ASSERT_LE(0, d);
  const int64_t size = (5LL << 30) + 12345;
  auto p = pattern(100000, 9);
  // sparse
  ASSERT_EQ(0, write_all(s, p, (3LL << 30) - 50000));
  ASSERT_EQ(0, write_all(s, p, size - p.size()));
  int64_t so = 0, dof = 0;
  int r = ceph_copy_file_range(cmount, s, &so, d, &dof, size, 0);
  ASSERT_LT(0, r);
  ASSERT_EQ(r, so);
  ASSERT_EQ(size - r, copy(s, so, d, dof, SIZE_MAX / 2));
  ASSERT_EQ(size, size_of("dst"));
  std::string buf(p.size(), 0);
  ASSERT_EQ((int)p.size(), ceph_read(cmount, d, buf.data(), buf.size(), (3LL << 30) - 50000));
  ASSERT_TRUE(p == buf);
  ASSERT_EQ((int)p.size(), ceph_read(cmount, d, buf.data(), buf.size(), size - p.size()));
  ASSERT_TRUE(p == buf);
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
}

TEST_F(CopyFileRange, Quota) {
  auto q = dir + "/q";
  ASSERT_EQ(0, ceph_mkdir(cmount, q.c_str(), 0777));
  auto max = std::to_string(6 * OBJ);
  ASSERT_EQ(0, ceph_setxattr(cmount, q.c_str(), "ceph.quota.max_bytes",
                             max.data(), max.size(), 0));
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  ASSERT_EQ(0, write_all(s, pattern(40 * OBJ, 10)));
  int d = open_small("q/dst", O_RDWR | O_CREAT);
  ASSERT_LE(0, d);
  ASSERT_EQ(6 * OBJ, copy(s, 0, d, 0, 6 * OBJ));
  ASSERT_EQ(0, ceph_fsync(cmount, d, 0));
  // the client goes by the rstats that the MDS sent last
  char rbytes[32];
  for (int i = 0; i < 60; i++) {
    int r = ceph_getxattr(cmount, q.c_str(), "ceph.dir.rbytes", rbytes, sizeof(rbytes) - 1);
    ASSERT_LT(0, r);
    rbytes[r] = 0;
    if (atoll(rbytes) == 6 * OBJ)
      break;
    ASSERT_EQ(0, ceph_sync_fs(cmount));
    usleep(500000);
  }
  ASSERT_EQ(6 * OBJ, atoll(rbytes));
  ASSERT_EQ(-EDQUOT, copy(s, 6 * OBJ, d, 6 * OBJ, 30 * OBJ));
  ASSERT_EQ(6 * OBJ, size_of("q/dst"));
  ASSERT_EQ(0, ceph_close(cmount, s));
  ASSERT_EQ(0, ceph_close(cmount, d));
  ASSERT_EQ(0, ceph_unlink(cmount, (q + "/dst").c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, q.c_str()));
}

// close the files while they are copied
TEST_F(CopyFileRange, ConcurrentClose) {
  int s = open_small("src", O_RDWR | O_CREAT);
  ASSERT_LE(0, s);
  ASSERT_EQ(0, write_all(s, pattern(64 * OBJ, 11)));
  ASSERT_EQ(0, ceph_close(cmount, s));
  for (int i = 0; i < 100; i++) {
    int s = open_small("src", O_RDONLY);
    ASSERT_LE(0, s);
    int d = open_small("dst", O_WRONLY | O_CREAT);
    ASSERT_LE(0, d);
    std::thread t([&] {
      int64_t so = 0, dof = 0;
      int r = ceph_copy_file_range(cmount, s, &so, d, &dof, 64 * OBJ, 0);
      // not another file that got the same fd: nothing opens one
      EXPECT_TRUE(r > 0 || r == -EBADF) << r;
    });
    usleep((i % 20) * 1000);
    ASSERT_EQ(0, ceph_close(cmount, s));
    ASSERT_EQ(0, ceph_close(cmount, d));
    t.join();
  }
}

// two clients, or two threads of one, that copy between the same two files,
// the other way round
TEST_F(CopyFileRange, CrossCopy) {
  auto cm2 = new_mount();
  ASSERT_NE(nullptr, cm2);
  auto data = pattern(16 * OBJ, 12);
  for (auto cm : {cm2, cmount}) {
    int x = open_small("x", O_RDWR | O_CREAT);
    ASSERT_LE(0, x);
    int y = open_small("y", O_RDWR | O_CREAT);
    ASSERT_LE(0, y);
    ASSERT_EQ(0, write_all(x, data));
    ASSERT_EQ(0, write_all(y, data));
    ASSERT_EQ(0, ceph_fsync(cmount, x, 0));
    ASSERT_EQ(0, ceph_fsync(cmount, y, 0));
    int x2 = open_small("x", O_RDWR, cm), y2 = open_small("y", O_RDWR, cm);
    ASSERT_LE(0, x2);
    ASSERT_LE(0, y2);
    // The OSDs block two objects that are copied to each other for good, but
    // a change of the osdmap may free them: take a pause for a deadlock too.
    auto t0 = std::chrono::steady_clock::now();
    alarm(300);
    std::thread t([&] {
      for (int i = 0; i < 50; i++)
        EXPECT_EQ(16 * OBJ, copy(y2, 0, x2, 0, 16 * OBJ, cm));
    });
    for (int i = 0; i < 50; i++)
      EXPECT_EQ(16 * OBJ, copy(x, 0, y, 0, 16 * OBJ));
    t.join();
    alarm(0);
    EXPECT_GT(std::chrono::seconds(30), std::chrono::steady_clock::now() - t0);
    for (int fd : {x, y})
      ASSERT_EQ(0, ceph_close(cmount, fd));
    for (int fd : {x2, y2})
      ASSERT_EQ(0, ceph_close(cm, fd));
    ASSERT_TRUE(data == read_other("x"));
    ASSERT_TRUE(data == read_other("y"));
  }
  ceph_shutdown(cm2);
}

/*
 * Helper: drop OSD and system page caches for fair perf comparison.
 */
static void sync_drop_caches() {
  // sync filesystem first
  sync();
  // drop OSD caches via admin sockets
  for (int i = 0; i < 10; i++) {
    char cmd[128];
    snprintf(cmd, sizeof(cmd),
             "ceph daemon osd.%d cache drop 2>/dev/null", i);
    if (system(cmd) != 0) break;  // no more OSDs
  }
  // drop system page cache
  system("echo 3 > /proc/sys/vm/drop_caches 2>/dev/null");
}

/*
 * Performance comparison: COPY2 vs manual fallback for large files.
 * Each path uses its own source file and drops caches for fairness.
 */
TEST(LibCephFS, CopyFileRange_PerfCompare) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, nullptr));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  auto dir = fmt::format("test_cfr_perf_{}", getpid());
  ASSERT_EQ(0, ceph_mkdirs(cmount, dir.c_str(), 0777));

  size_t file_size = 100 * OBJECT_SIZE;

  double t_copy2 = 0, t_fallback = 0;

  /* COPY2 path: object-aligned, separate source file */
  {
    auto sp = fmt::format("{}/src_c2", dir);
    auto dst = fmt::format("{}/dst_c2", dir);
    ASSERT_EQ(0, create_pattern_file(cmount, sp.c_str(), file_size));
    sync_drop_caches();
    int sf = ceph_open(cmount, sp.c_str(), O_RDONLY, 0);
    ASSERT_GT(sf, 0);
    int df = ceph_open(cmount, dst.c_str(), O_WRONLY | O_CREAT, 0666);
    ASSERT_GT(df, 0);
    int64_t so = 0, dout = 0;
    auto t0 = steady_clock::now();
    ssize_t r = ceph_copy_file_range(cmount, sf, &so, df, &dout, file_size, 0);
    t_copy2 = duration<double>(steady_clock::now() - t0).count();
    ASSERT_EQ(r, (ssize_t)file_size);
    ceph_close(cmount, sf);
    ceph_close(cmount, df);
    ceph_unlink(cmount, sp.c_str());
    ceph_unlink(cmount, dst.c_str());
  }

  /* Manual fallback: unaligned src_off forces -EOPNOTSUPP, own src */
  {
    auto sp = fmt::format("{}/src_fb", dir);
    auto dst = fmt::format("{}/dst_fb", dir);
    ASSERT_EQ(0, create_pattern_file(cmount, sp.c_str(), file_size));
    sync_drop_caches();
    int sf = ceph_open(cmount, sp.c_str(), O_RDONLY, 0);
    ASSERT_GT(sf, 0);
    int df = ceph_open(cmount, dst.c_str(), O_WRONLY | O_CREAT, 0666);
    ASSERT_GT(df, 0);
    int64_t so = 1, dout = 0;
    size_t cl = file_size - 1;
    auto t0 = steady_clock::now();
    ssize_t r = ceph_copy_file_range(cmount, sf, &so, df, &dout, cl, 0);
    t_fallback = duration<double>(steady_clock::now() - t0).count();
    ASSERT_EQ(r, (ssize_t)cl);
    ceph_close(cmount, sf);
    ceph_close(cmount, df);
    ceph_unlink(cmount, sp.c_str());
    ceph_unlink(cmount, dst.c_str());
  }

  ceph_rmdir(cmount, dir.c_str());
  ceph_shutdown(cmount);

  printf("\n=== PerfCompare (100x4MB) ===\n");
  printf("  COPY2:       %.2fs\n", t_copy2);
  printf("  fallback:    %.2fs\n", t_fallback);
  printf("  ratio:       %.1fx\n", t_fallback / t_copy2);
  printf("  NOTE: in single-node vstart, COPY2 overhead may exceed local IPC.\n");
  printf("        COPY2 is faster in real clusters with client<->OSD latency.\n");
  printf("==============================\n");
}
