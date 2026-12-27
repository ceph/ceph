// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/interval_set.h"
#include "gtest/gtest.h"
#include "include/cephfs/libcephfs.h"
#include "include/stat.h"
#include "include/ceph_assert.h"
#include "include/object.h"
#include "include/stringify.h"
#include "include/utime.h"
#include "common/Clock.h"
#include "common/ceph_context.h"
#include "common/config_proxy.h"
#include "common/JSONFormatter.h"
#include "json_spirit/json_spirit.h"
#include "boost/format/alt_sstream.hpp"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <string>
#include <vector>
#include <algorithm>
#include <limits.h>
#include <dirent.h>
#include <optional>
#include <random>
#include <string.h>

using namespace std;

class TestMount {
  ceph_mount_info* cmount = nullptr;
  char dir_path[64];

  const uint64_t BLOCK_SIZE_FACTOR = 1*1024*1024;
  const uint64_t BLOCK_SIZE=4*BLOCK_SIZE_FACTOR;

  unsigned diff_mask = 0;
public:
  TestMount( const char* root_dir_name = "dir0", unsigned mask = 0) : diff_mask(mask) {
    ceph_create(&cmount, NULL);
    ceph_conf_read_file(cmount, NULL);
    ceph_conf_parse_env(cmount, NULL);
    ceph_assert(0 == ceph_mount(cmount, NULL));

    sprintf(dir_path, "/%s_%d", root_dir_name, getpid());
    ceph_assert(0 == ceph_mkdir(cmount, dir_path, 0777));
  }
  ~TestMount()
  {
    if (cmount) {
      ceph_assert(0 == purge_dir(""));
    }
    ceph_rmdir(cmount, dir_path);
    ceph_shutdown(cmount);
  }
  void set_diff_mask(unsigned mask) {
    diff_mask = mask;
  }
  ceph_mount_info *get_mount() {
    return cmount;
  }
  void remount() {
    ceph_shutdown(cmount);
    ceph_create(&cmount, NULL);
    ceph_conf_read_file(cmount, NULL);
    ceph_conf_parse_env(cmount, NULL);
    ceph_assert(0 == ceph_mount(cmount, NULL));
  }
  int conf_get(const char *option, char *buf, size_t len) {
    return ceph_conf_get(cmount, option, buf, len);
  }

  json_spirit::mValue tell_rank(const std::string& rank,
                               const std::string& prefix,
                               cmdmap_t&& cmdmap = {}) {
    cmdmap["prefix"] = prefix;
    cmdmap["format"] = std::string("json");

    JSONFormatter jf;
    jf.open_object_section("");
    ceph::common::cmdmap_dump(cmdmap, &jf);
    jf.close_section();

    boost::io::basic_oaltstringstream<char> oss;
    jf.flush(oss);

    const char *cmdv[] = {oss.begin()};

    char *outb = nullptr, *outs = nullptr;
    size_t outb_len = 0, outs_len = 0;
    int status = ceph_mds_command(cmount, rank.c_str(), cmdv,
                                  sizeof(cmdv)/sizeof(cmdv[0]), nullptr, 0,
                                  &outb, &outb_len, &outs, &outs_len);
    std::string output(outb ? outb : "", outb ? outb_len : 0);
    std::string error(outs ? outs : "", outs ? outs_len : 0);
    if (outb) {
      ceph_buffer_free(outb);
    }
    if (outs) {
      ceph_buffer_free(outs);
    }
    if (status < 0)
    {
      std::cout << "couldn't tell rank " << rank << " '" << oss.begin()
                << "'\n" << strerror(-status) << ": " << error << std::endl;
      return json_spirit::mValue::null;
    }

    json_spirit::mValue dump;
    if (!json_spirit::read(output, dump))
    {
      std::cout << "couldn't parse '" << prefix << "'response json" << std::endl;
      return json_spirit::mValue::null;
    }
    return dump;
  }

  json_spirit::mValue tell_rank0(const std::string& prefix,
                                cmdmap_t&& cmdmap = {}) {
    return tell_rank("0", prefix, std::move(cmdmap));
  }

  bool wait_for_subtree_on_rank(const char* relpath, const char* rank) {
    const auto path = make_file_path(relpath);
    const auto rank_id = std::stoi(rank);
    for (unsigned attempt = 0; attempt < 30; ++attempt) {
      auto subtrees = tell_rank(rank, "get subtrees");
      if (!subtrees.is_null()) {
        for (const auto& subtree : subtrees.get_array()) {
          const auto& entry = subtree.get_obj();
          if (entry.at("dir").get_obj().at("path").get_str() == path &&
              entry.at("is_auth").get_bool() &&
              entry.at("auth_first").get_int() == rank_id &&
              entry.at("auth_second").get_int() == -2) {
            return true;
          }
        }
      }
      sleep(1);
    }
    return false;
  }

  bool tell_rank0_config(const std::string &var, const std::optional<const std::string> val = {}) {
    cmdmap_t cmdmap;
    std::string prefix;
    cmdmap["var"] = var;

    if (val.has_value()) {
      cmdmap["val"] = std::vector{val.value()};
      prefix = "config set";
    }
    else {
      prefix = "config unset";
    }

    return !tell_rank0(prefix, std::move(cmdmap)).is_null();
  }

  string make_file_path(const char *relpath) {
    char path[PATH_MAX];
    sprintf(path, "%s/%s", dir_path, relpath);
    return path;
  }

  string make_snap_name(const char* name) {
    char snap_name[64];
    if (name && *name) {
      sprintf(snap_name, "%s_%d", name, getpid());
    } else {
      // just simulate empty snapname
      snap_name[0] = 0;
    }
    return snap_name;
  }
  string make_snap_path(const char* sname, const char* subdir = nullptr) {
    char snap_path[PATH_MAX];
    string snap_name = subdir ?
      concat_path(make_snap_name(sname), subdir) :
      make_snap_name(sname);
    sprintf(snap_path, ".snap/%s", snap_name.c_str());
    return snap_path;
  }

  int mksnap(const char* name) {
    string snap_name = make_snap_name(name);
    return ceph_mksnap(cmount, dir_path, snap_name.c_str(),
      0755, nullptr, 0);
  }
  int rmsnap(const char* name) {
    string snap_name = make_snap_name(name);
    return ceph_rmsnap(cmount, dir_path, snap_name.c_str());
  }
  int get_snapid(const char* name, uint64_t* res)
  {
    ceph_assert(res);
    snap_info snap_info;

    char snap_path[PATH_MAX];
    string snap_name = make_snap_name(name);
    sprintf(snap_path, "%s/.snap/%s", dir_path, snap_name.c_str());
    int r = ceph_get_snap_info(cmount, snap_path, &snap_info);
    if (r >= 0) {
      *res = snap_info.id;
      r = 0;
    }
    return r;
  }

  int write_full(const char* relpath, const string& data, int64_t offset=0, bool trunc=true)
  {
    auto file_path = make_file_path(relpath);
    int fd = ceph_open(cmount, file_path.c_str(), O_WRONLY | O_CREAT, 0666);
    if (fd < 0) {
      return -EACCES;
    }
    int r = ceph_write(cmount, fd, data.c_str(), data.size(), offset);
    if (r >= 0) {
      if (trunc) {
	ceph_truncate(cmount, file_path.c_str(), data.size());
      }
      ceph_fsync(cmount, fd, 0);
    }
    return r;

    ceph_close(cmount, fd);
    return r;
  }
  void generate_random_string_n(uint64_t count, uint64_t block_size,
				const std::function<void(const std::string&)> &f)
  {
    static const char alphabet[] =
      "abcdefghijklmnopqrstuvwxyz"
      "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
      "0123456789";

    std::random_device rd;
    std::default_random_engine rng(rd());
    std::uniform_int_distribution<> dist(0,sizeof(alphabet)/sizeof(*alphabet)-2);

    std::vector<std::string> strs;
    strs.reserve(count);
    std::generate_n(std::back_inserter(strs), strs.capacity(),
		    [&] { std::string str;
		      str.reserve(block_size);
		      std::generate_n(std::back_inserter(str), block_size,
				      [&]() { return alphabet[dist(rng)];});
		      return str; });
    for (auto &str : strs) {
      f(str);
    }
  }
  int write_random(const char* relpath, uint64_t count, uint64_t block_size, int64_t offset=-1, bool trunc=false)
  {
    std::string s;
    generate_random_string_n(count, block_size, [&s](const std::string& str) {
      s.append(str);
    });

    std::cout << "write: [" << offset << "~" << count*block_size << " (trunc:" << trunc << ")]" << std::endl;
    return write_full(relpath, s.c_str(), offset, trunc);
  }
  string concat_path(string_view path, string_view name) {
    string s(path);
    if (s.empty() || s.back() != '/') {
      s += '/';
    }
    s += name;
    return s;
  }
  int unlink(const char* relpath)
  {
    auto file_path = make_file_path(relpath);
    return ceph_unlink(cmount, file_path.c_str());
  }
  int symlink(const char* relpath, const char* target)
  {
    auto src_path = make_file_path(relpath);
    auto target_path = make_file_path(target);
    return ceph_symlink(cmount, target_path.c_str(), src_path.c_str());
  }
  int link(const char* existing, const char* newname)
  {
    auto existing_path = make_file_path(existing);
    auto new_path = make_file_path(newname);
    return ceph_link(cmount, existing_path.c_str(), new_path.c_str());
  }
  int rename(const char* existing, const char* newname)
  {
    auto existing_path = make_file_path(existing);
    auto new_path = make_file_path(newname);
    return ceph_rename(cmount, existing_path.c_str(), new_path.c_str());
  }
  int create_file_with_layout(const char* relpath, uint64_t object_size)
  {
    auto path = make_file_path(relpath);
    int fd = ceph_open_layout(cmount, path.c_str(), O_CREAT | O_EXCL | O_WRONLY,
                              0666, object_size, 1, object_size, nullptr);
    return fd < 0 ? fd : ceph_close(cmount, fd);
  }
  int setxattr(const char* relpath, const char* name, const char* value)
  {
    auto path = make_file_path(relpath);
    return ceph_setxattr(cmount, path.c_str(), name, value, strlen(value), 0);
  }
  int chmod(const char* relpath, int mode)
  {
    auto file_path = make_file_path(relpath);
    return ceph_chmod(cmount, file_path.c_str(), mode);
  }
  int chmod_path(const string& path, int mode)
  {
    return ceph_chmod(cmount, path.c_str(), mode);
  }
  int punch_hole(const char* relpath, int64_t offset, int64_t len)
  {
    auto file_path = make_file_path(relpath);
    int fd = ceph_open(cmount, file_path.c_str(), O_WRONLY, 0);
    if (fd < 0) {
      return fd;
    }
    int r = ceph_fallocate(cmount, fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                           offset, len);
    ceph_close(cmount, fd);
    return r;
  }
  int truncate(const char* relpath, int64_t size)
  {
    auto file_path = make_file_path(relpath);
    return ceph_truncate(cmount, file_path.c_str(), size);
  }
  // wait for the MDS to finish trimming objects after a truncate
  bool wait_for_truncate(const char* relpath, uint64_t size)
  {
    struct ceph_statx stx;
    if (statx(relpath, &stx, CEPH_STATX_INO, 0) < 0) {
      return false;
    }
    for (unsigned attempt = 0; attempt < 30; ++attempt) {
      cmdmap_t cmdmap;
      cmdmap["number"] = (int64_t)stx.stx_ino;
      auto dump = tell_rank0("dump inode", std::move(cmdmap));
      if (dump.type() == json_spirit::obj_type) {
        auto& inode = dump.get_obj();
        auto s = inode.find("size");
        auto p = inode.find("truncate_pending");
        if (s != inode.end() && s->second.get_uint64() == size &&
            p != inode.end() && p->second.get_uint64() == 0) {
          return true;
        }
      }
      sleep(1);
    }
    return false;
  }
  int utimes(const char* relpath, struct timeval times[2])
  {
    auto file_path = make_file_path(relpath);
    return ceph_utimes(cmount, file_path.c_str(), times);
  }

  int statx(const char* relpath, struct ceph_statx *stx, unsigned int want, unsigned int flags)
  {
    auto file_path = make_file_path(relpath);
    return ceph_statx(cmount, file_path.c_str(), stx, want, flags);
  }
  int sync()
  {
    return ceph_sync_fs(cmount);
  }

  int test_open(const char* relpath)
  {
    auto subdir_path = make_file_path(relpath);
    struct ceph_dir_result* ls_dir;
    int r = ceph_opendir(cmount, subdir_path.c_str(), &ls_dir);
    if (r != 0) {
      return r;
    }
    ceph_assert(0 == ceph_closedir(cmount, ls_dir));
    return r;
  }

  int for_each_readdir(const char* relpath,
    std::function<bool(const dirent*, const struct ceph_statx*)> fn)
  {
    auto subdir_path = make_file_path(relpath);
    struct ceph_dir_result* ls_dir;
    int r = ceph_opendir(cmount, subdir_path.c_str(), &ls_dir);
    if (r != 0) {
      return r;
    }

    while (1) {
      struct dirent result;
      struct ceph_statx stx;

      r = ceph_readdirplus_r(
        cmount, ls_dir, &result, &stx, CEPH_STATX_BASIC_STATS,
        0,
        NULL);
      if (!r)
        break;
      if (r < 0) {
        std::cerr << "ceph_readdirplus_r failed, error: "
                  << r << std::endl;
        return r;
      }

      if (strcmp(result.d_name, ".") == 0 ||
          strcmp(result.d_name, "..") == 0) {
        continue;
      }
      if (!fn(&result, &stx)) {
        r = -EINTR;
        break;
      }
    }
    ceph_assert(0 == ceph_closedir(cmount, ls_dir));
    return r;
  }
  int readdir_and_compare(const char* relpath,
    const vector<string>& expected0)
  {
    vector<string> expected(expected0);
    auto end = expected.end();
    int r = for_each_readdir(relpath,
      [&](const dirent* dire, const struct ceph_statx* stx) {

        std::string name(dire->d_name);
        auto it = std::find(expected.begin(), end, name);
        if (it == end) {
          std::cerr << "readdir_and_compare error: unexpected name:"
                    << name << std::endl;
          return false;
        }
        expected.erase(it);
        return true;
      });
    if (r == 0 && !expected.empty()) {
      std::cerr << __func__ << " error: left entries:" << std::endl;
      for (auto& e : expected) {
        std::cerr << e << std::endl;
      }
      std::cerr << __func__ << " ************" << std::endl;
      r = -ENOTEMPTY;
    }
    return r;
  }
  int for_each_readdir_snapdiff(const char* relpath,
    const char* snap1,
    const char* snap2,
    std::function<bool(const dirent*, uint64_t)> fn)
  {
    auto s1 = make_snap_name(snap1);
    auto s2 = make_snap_name(snap2);
    ceph_snapdiff_info info;
    ceph_snapdiff_entry_t res_entry;
    int r = ceph_open_snapdiff(cmount,
                               dir_path,
                               relpath,
                               s1.c_str(),
                               s2.c_str(),
                               &info);
    if (r != 0) {
      std::cerr << " Failed to open snapdiff, ret:" << r << std::endl;
      return r;
    }
    while (0 < (r = ceph_readdir_snapdiff(&info,
                                          &res_entry))) {
      if (strcmp(res_entry.dir_entry.d_name, ".") == 0 ||
        strcmp(res_entry.dir_entry.d_name, "..") == 0) {
        continue;
      }
      if (!fn(&res_entry.dir_entry, res_entry.snapid)) {
        r = -EINTR;
        break;
      }
    }
    ceph_assert(0 == ceph_close_snapdiff(&info));
    if (r != 0) {
      std::cerr << " Failed to readdir snapdiff, ret:" << r
                << " " << relpath << ", " << snap1 << " vs. " << snap2
                << std::endl;
    }
    return r;
  }
  int for_each_readdir_snapdiff2(const char* relpath,
    const char* snap1,
    const char* snap2,
    std::function<bool(const dirent*, uint64_t)> fn)
  {
    auto s1 = make_snap_name(snap1);
    auto s2 = make_snap_name(snap2);
    ceph_snapdiff_info2 *info;
    ceph_snapdiff_entry_t res_entry;
    int r = ceph_open_snapdiff2(cmount,
                                dir_path,
                                relpath,
                                s1.c_str(),
                                s2.c_str(),
                                diff_mask,
                                &info);
    if (r != 0) {
      std::cerr << " Failed to open snapdiff, ret:" << r << std::endl;
      return r;
    }
    while (0 < (r = ceph_readdir_snapdiff2(info,
                                           &res_entry))) {
      if (strcmp(res_entry.dir_entry.d_name, ".") == 0 ||
        strcmp(res_entry.dir_entry.d_name, "..") == 0) {
        continue;
      }
      if (!fn(&res_entry.dir_entry, res_entry.snapid)) {
        r = -EINTR;
        break;
      }
    }
    ceph_assert(0 == ceph_close_snapdiff2(info));
    if (r != 0) {
      std::cerr << " Failed to readdir snapdiff, ret:" << r
                << " " << relpath << ", " << snap1 << " vs. " << snap2
                << std::endl;
    }
    return r;
  }
  int readdir_snapdiff_and_compare(const char* relpath,
    const char* snap1,
    const char* snap2,
    const vector<pair<string, uint64_t>>& expected0)
  {
    vector<pair<string, uint64_t>> expected(expected0);
    auto check_fn = [&](const dirent* dire, uint64_t snapid) {
      auto end = expected.end();
      pair<string, uint64_t> p = std::make_pair(dire->d_name, snapid);
      auto it = std::find(expected.begin(), end, p);
      if (it == end) {
        std::cerr << "readdir_snapdiff_and_compare error: unexpected name:"
                  << dire->d_name << "/" << snapid << std::endl;
        return false;
      }
      expected.erase(it);
      return true;
    };
    int r;
    if (diff_mask == 0) {
      r = for_each_readdir_snapdiff(relpath, snap1, snap2, check_fn);
    } else {
      r = for_each_readdir_snapdiff2(relpath, snap1, snap2, check_fn);
    }
    if (r == 0 && !expected.empty()) {
      std::cerr << __func__ << " error: left entries:" << std::endl;
      for (auto& e : expected) {
        std::cerr << e.first << "/" << e.second << std::endl;
      }
      std::cerr << __func__ << " ************" << std::endl;
      r = -ENOTEMPTY;
    }
    return r;
  }

  int for_each_file_blockdiff(const char* relpath,
			      const char* snap1,
			      const char* snap2,
			      interval_set<uint64_t> *expected=nullptr,
                              interval_set<uint64_t> *actual=nullptr)
  {
    // Preserve expected-set subtraction for existing callers; exact-result
    // tests can collect the returned extents separately.
    if (actual) {
      actual->clear();
    }
    auto s1 = make_snap_name(snap1);
    auto s2 = make_snap_name(snap2);
    ceph_file_blockdiff_info info;
    int r = ceph_file_blockdiff_init(cmount,
				     dir_path,
				     relpath,
				     s1.c_str(),
				     s2.c_str(),
				     &info);
    if (r != 0) {
      std::cerr << " Failed to init file block snapdiff, ret:" << r << std::endl;
      return r;
    }

    r = 1;
    while (r > 0) {
      ceph_file_blockdiff_changedblocks blocks;
      r = ceph_file_blockdiff(&info, &blocks);
      if (r < 0) {
	std::cerr << " Failed to get next changed block, ret:" << r << std::endl;
	int finish_r = ceph_file_blockdiff_finish(&info);
	EXPECT_EQ(0, finish_r)
	  << "failed to finish blockdiff stream after error " << r;
	return r;
      }

      int nr_blocks = blocks.num_blocks;
      struct cblock *b = blocks.b;
      while (nr_blocks > 0) {
	std::cout << " == [" << b->offset << "~" << b->len << "] == " << std::endl;
	if (expected) {
	  expected->erase(b->offset, b->len);
	}
	if (actual) {
	  actual->union_insert(b->offset, b->len);
	}
	++b;
	--nr_blocks;
      }

      ceph_free_file_blockdiff_buffer(&blocks);
    }

    ceph_assert(0 == ceph_file_blockdiff_finish(&info));
    if (r < 0) {
      std::cerr << " Failed to block diff, ret:" << r
                << " " << relpath << ", " << snap1 << " vs. " << snap2
                << std::endl;
    }

    return r;
  }

  int conf_set(const char *option, const char *value) {
    return ceph_conf_set(cmount, option, value);
  }

  // start a blockdiff before its blocks are asked for
  int file_blockdiff_prepare(const char* relpath, const char* snap1,
                             const char* snap2, ceph_file_blockdiff_info *info)
  {
    auto s1 = make_snap_name(snap1);
    auto s2 = make_snap_name(snap2);
    return ceph_file_blockdiff_prepare(cmount, dir_path, relpath,
                                       s1.c_str(), s2.c_str(), info);
  }

  // read all the blocks of a blockdiff stream and release it
  int read_file_blockdiff(ceph_file_blockdiff_info *info,
                          interval_set<uint64_t> *actual)
  {
    actual->clear();
    uint64_t end = 0;
    int r = 1;
    while (r > 0) {
      ceph_file_blockdiff_changedblocks blocks;
      r = ceph_file_blockdiff(info, &blocks);
      if (r < 0) {
        break;
      }
      for (uint64_t i = 0; i < blocks.num_blocks; ++i) {
        // the blocks come in file order
        EXPECT_LE(end, blocks.b[i].offset);
        end = blocks.b[i].offset + blocks.b[i].len;
        actual->union_insert(blocks.b[i].offset, blocks.b[i].len);
      }
      ceph_free_file_blockdiff_buffer(&blocks);
    }
    int finish_r = ceph_file_blockdiff_finish(info);
    return r < 0 ? r : finish_r;
  }

  int read_range(const char* relpath, uint64_t offset, uint64_t len,
                 std::string* out)
  {
    auto file_path = make_file_path(relpath);
    int fd = ceph_open(cmount, file_path.c_str(), O_RDONLY, 0);
    if (fd < 0) {
      return fd;
    }
    out->resize(len);
    int r = ceph_read(cmount, fd, out->data(), len, offset);
    ceph_close(cmount, fd);
    out->resize(std::max(r, 0));
    return r;
  }

  int mkdir(const char* relpath)
  {
    auto path = make_file_path(relpath);
    return ceph_mkdir(cmount, path.c_str(), 0777);
  }
  int rmdir(const char* relpath)
  {
    auto path = make_file_path(relpath);
    return ceph_rmdir(cmount, path.c_str());
  }
  int purge_dir(const char* relpath0, bool inclusive = true)
  {
    int r =
      for_each_readdir(relpath0,
        [&](const dirent* dire, const struct ceph_statx* stx) {
          string relpath = concat_path(relpath0, dire->d_name);
	  if (S_ISDIR(stx->stx_mode)) {
            purge_dir(relpath.c_str());
            rmdir(relpath.c_str());
          } else {
            unlink(relpath.c_str());
          }
          return true;
        });
    if (r != 0) {
      return r;
    }
    if (*relpath0 != 0) {
      r = rmdir(relpath0);
    }
    return r;
  }

  void remove_all() {
    purge_dir("/", false);
  }

  ceph_mount_info* get_cmount() {
    return cmount;
  }

  void verify_snap_diff(vector<pair<string, uint64_t>>& expected,
                        const char* relpath,
                        const char* snap1,
                        const char* snap2);
  void print_snap_diff(const char* relpath,
		       const char* snap1,
                       const char* snap2);

  void write_blocks(const std::vector<std::tuple<int64_t,uint64_t,bool>> &changes,
		    interval_set<uint64_t> *expected=nullptr);

  void prepareSnapDiffLib1Cases();
  void prepareSnapDiffLib2Cases();
  void prepareSnapDiffLib3Cases();
  void prepareBlockDiffNoChangeWithUnchangedHead();
  void prepareBlockDiffNoChangeWithChangedHead();
  void prepareBlockDiffChangedBlockWithUnchangedHead(interval_set<uint64_t> *expected);
  void prepareBlockDiffChangedBlockWithChangedHead(interval_set<uint64_t> *expected);
  void prepareBlockDiffChangedBlockWithTruncatedBlock(interval_set<uint64_t> *expected);
  void prepareBlockDiffChangedBlockWithCustomObjectSize(interval_set<uint64_t> *expected);
  void prepareHugeSnapDiff(const std::string& name_prefix_start,
                           const std::string& name_prefix_bulk,
                           const std::string& name_prefix_end,
                           size_t file_count,
                           bool bulk_diff);
};

// Helper function to verify readdir_snapdiff returns expected results
void TestMount::verify_snap_diff(vector<pair<string, uint64_t>>& expected,
                                 const char* relpath,
                                 const char* snap1,
                                 const char* snap2)
{
  std::cout << "---------" << snap1 << " vs. " << snap2
            << " diff listing verification for /" << (relpath ? relpath : "")
            << std::endl;
  ASSERT_EQ(0,
    readdir_snapdiff_and_compare(relpath, snap1, snap2, expected));
};

// Helper function to print readdir_snapdiff results
void TestMount::print_snap_diff(const char* relpath,
				const char* snap1,
                                const char* snap2)
{
  std::cout << "---------" << snap1 << " vs. " << snap2
            << " diff listing for /" << (relpath ? relpath : "")
            << std::endl;
  ASSERT_EQ(0, for_each_readdir_snapdiff(relpath, snap1, snap2,
    [&](const dirent* dire, uint64_t snapid) {
      std::cout << dire->d_name << " snap " << snapid << std::endl;
      return true;
    }));
};

void TestMount::prepareBlockDiffNoChangeWithUnchangedHead()
{
  //************ snap1 *************
  //************ snap2 *************
  ASSERT_LE(0, write_random("fileA", 2, 4*1024*1024));
  ASSERT_EQ(0, mksnap("snap1"));
  ASSERT_EQ(0, mksnap("snap2"));
  /* head is not modified */
}

void TestMount::prepareBlockDiffNoChangeWithChangedHead()
{
  //************ snap1 *************
  //************ snap2 *************
  ASSERT_LE(0, write_random("fileA", 2, 4*1024*1024));
  ASSERT_EQ(0, mksnap("snap1"));
  ASSERT_EQ(0, mksnap("snap2"));

  /* modify head - fill up one object */
  ASSERT_LE(0, write_random("fileA", 1, 4 * 1024 * 1024, -1, true));
}

// make thos helper track file holes
void TestMount::write_blocks(const std::vector<std::tuple<int64_t,uint64_t,bool>> &changes,
			     interval_set<uint64_t> *expected)
{
  for (auto &change : changes) {
    int64_t offset = std::get<0>(change);
    uint64_t len = std::get<1>(change);
    bool trunc = std::get<2>(change);

    uint64_t count = (len / BLOCK_SIZE);
    uint64_t rem = (len % BLOCK_SIZE);
    if (count) {
      ASSERT_LE(0, write_random("fileA", count, BLOCK_SIZE, offset, trunc));
      if (expected) {
	expected->union_insert(offset, count*BLOCK_SIZE);
      }
    }
    if (rem) {
      offset += count * BLOCK_SIZE;
      ASSERT_LE(0, write_random("fileA", 1, rem, offset, trunc));
      if (expected) {
	expected->union_insert(offset, rem);
      }
    }
  }
}

void TestMount::prepareBlockDiffChangedBlockWithUnchangedHead(interval_set<uint64_t> *expected)
{
  //************ snap1 *************
  ASSERT_LE(0, write_random("fileA", 5, BLOCK_SIZE));
  ASSERT_EQ(0, mksnap("snap1"));

  //************ snap2 *************
  // overwrite first object w/ truncate
  // partly fill fourth object (creating a hole in previous blocks)
  srand(100);
  std::vector<std::tuple<int64_t,uint64_t,bool>> changes{
    std::make_tuple(0, BLOCK_SIZE, true),
    std::make_tuple((12*BLOCK_SIZE_FACTOR)+(rand()%100), 0.5*BLOCK_SIZE_FACTOR, false)
  };
  // we'll prepare expected set ourselves
  write_blocks(changes);

  ASSERT_EQ(0, mksnap("snap2"));
  /* head is not modified */
  auto &l = changes.back();
  /* blockdiff swallows holes */
  expected->union_insert(0, std::get<0>(l)+std::get<1>(l));
}

void TestMount::prepareBlockDiffChangedBlockWithChangedHead(interval_set<uint64_t> *expected)
{
  //************ snap1 *************
  ASSERT_LE(0, write_random("fileA", 5, 4*1024*1024));
  ASSERT_EQ(0, mksnap("snap1"));

  //************ snap2 *************
  // overwrite first object w/o truncate
  // partly fill third object (no holes)
  srand(100);
  std::vector<std::tuple<int64_t,uint64_t,bool>> changes{
    std::make_tuple(0, BLOCK_SIZE, false),
    std::make_tuple((8*BLOCK_SIZE_FACTOR)+(rand()%100), 0.5*BLOCK_SIZE_FACTOR, false)
  };
  write_blocks(changes, expected);
  ASSERT_EQ(0, mksnap("snap2"));

  /* modify head - fill up some objects */
  ASSERT_LE(0, write_random("fileA", 2, 4 * 1024 * 1024, -1, false));
}

void TestMount::prepareBlockDiffChangedBlockWithTruncatedBlock(interval_set<uint64_t> *expected)
{
  //************ snap1 *************
  ASSERT_LE(0, write_random("fileA", 4, 4*1024*1024));
  ASSERT_EQ(0, mksnap("snap1"));

  //************ snap2 *************
  // write some bytes in few objects
  // extend the file size
  std::vector<std::tuple<int64_t,uint64_t,bool>> changes{
    std::make_tuple(1*BLOCK_SIZE_FACTOR, 10, false),
    std::make_tuple((5*BLOCK_SIZE_FACTOR), 20, false),
    std::make_tuple((14*BLOCK_SIZE_FACTOR), 10*BLOCK_SIZE_FACTOR, false)
  };
  write_blocks(changes, expected);
  ASSERT_EQ(0, mksnap("snap2"));
}

void TestMount::prepareBlockDiffChangedBlockWithCustomObjectSize(interval_set<uint64_t> *expected)
{
  //************ snap1 *************
  auto file_path = make_file_path("fileA");
  ASSERT_EQ(0, ceph_mknod(cmount, file_path.c_str(), 0666, 0));
  std::string val = std::to_string(8 * BLOCK_SIZE_FACTOR);
  ASSERT_EQ(0, ceph_setxattr(cmount, file_path.c_str(), "ceph.file.layout.object_size", val.c_str(),
			     val.size(), 0));

  ASSERT_LE(0, write_random("fileA", 10, 4 * BLOCK_SIZE_FACTOR));
  ASSERT_EQ(0, mksnap("snap1"));

  std::vector<std::tuple<int64_t,uint64_t,bool>> changes{
    std::make_tuple(0, 40 * BLOCK_SIZE_FACTOR, false),
  };
  write_blocks(changes, expected);
  ASSERT_EQ(0, mksnap("snap2"));
}

/* The following method creates some files/folders/snapshots layout,
   described in the sheet below.
   We're to test SnapDiff readdir API against that structure.

* where:
  - xN denotes file 'x' version N.
  - X denotes folder name
  - * denotes no/removed file/folder
  - x(i) denotes file 'x' inode number 'i'
  - x(t) denotes file 'x' type 't' (symlink, reg)

#    snap1            snap2
# fileA1         | fileA2          |
# *              | fileB2          |
# fileC1         | *               |
# fileD1         | fileD1          |
# fileE1(i)      | fileE1(i')      |
# dirA           | dirA            |
# dirA/fileA1    | dirA/fileA2     |
# dirA/fileB1(t) | dirA/FileB1(t') |
# *              | dirB            |
# *              | dirB/fileb2     |
# dirC           | *               |
# dirC/filec1    | *               |
# dirD           | dirD            |
# dirD/fileD1    | dirD/fileD1     |
*/

void TestMount::prepareSnapDiffLib1Cases()
{
  //************ snap1 *************
  ASSERT_LE(0, write_full("fileA", "hello world"));
  ASSERT_LE(0, write_full("fileC", "hello world to be removed"));
  ASSERT_LE(0, write_full("fileD", "hello world unmodified"));
  ASSERT_LE(0, write_full("fileE", "hello world inode i"));
  ASSERT_EQ(0, mkdir("dirA"));
  ASSERT_LE(0, write_full("dirA/fileA", "file 'A/a' v1"));
  ASSERT_EQ(0, symlink("dirA/fileB", "dirA/fileA"));
  ASSERT_EQ(0, mkdir("dirC"));
  ASSERT_LE(0, write_full("dirC/filec", "file 'C/c' v1"));
  ASSERT_EQ(0, mkdir("dirD"));
  ASSERT_LE(0, write_full("dirD/filed", "file 'D/d' v1"));

  ASSERT_EQ(0, mksnap("snap1"));

  //************ snap2 *************
  ASSERT_LE(0, write_full("fileA", "hello world again in A"));
  ASSERT_LE(0, write_full("fileB", "hello world in B"));
  ASSERT_EQ(0, unlink("fileC"));
  ASSERT_EQ(0, unlink("fileE"));
  ASSERT_LE(0, write_full("fileE", "hello world inode i'"));

  ASSERT_LE(0, write_full("dirA/fileA", "file 'A/a' v2"));
  ASSERT_EQ(0, unlink("dirA/fileB"));
  ASSERT_LE(0, write_full("dirA/fileB", "file 'A/b' v1"));
  ASSERT_EQ(0, purge_dir("dirC"));
  ASSERT_EQ(0, mkdir("dirB"));
  ASSERT_LE(0, write_full("dirB/fileb", "file 'B/b' v2"));

  ASSERT_EQ(0, mksnap("snap2"));
}

/*
* Basic functionality testing for the SnapDiff readdir API
*/
TEST(LibCephFS, SnapDiffLib)
{
  TestMount test_mount;

  // Create simple directory tree with a couple of snapshots
  // to test against
  test_mount.prepareSnapDiffLib1Cases();

  uint64_t snapid1;
  uint64_t snapid2;

  // learn snapshot ids and do basic verification
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_GT(snapid1, 0);
  ASSERT_GT(snapid2, 0);
  ASSERT_GT(snapid2, snapid1);
  std::cout << snapid1 << " vs. " << snapid2 << std::endl;

  //
  // Make sure root listing for snapshot snap1 is as expected
  //
  {
    std::cout << "---------snap1 listing verification---------" << std::endl;
    string snap_path = test_mount.make_snap_path("snap1");
    vector<string> expected;
    expected.push_back("fileA");
    expected.push_back("fileC");
    expected.push_back("fileD");
    expected.push_back("fileE");
    expected.push_back("dirA");
    expected.push_back("dirC");
    expected.push_back("dirD");
    ASSERT_EQ(0,
      test_mount.readdir_and_compare(snap_path.c_str(), expected));
  }

  //
  // Make sure root listing for snapshot snap2 is as expected
  //
  {
    std::cout << "---------snap2 listing verification---------" << std::endl;
    string snap_path = test_mount.make_snap_path("snap2");
    vector<string> expected;
    expected.push_back("fileA");
    expected.push_back("fileB");
    expected.push_back("fileD");
    expected.push_back("fileE");
    expected.push_back("dirA");
    expected.push_back("dirB");
    expected.push_back("dirD");
    ASSERT_EQ(0,
      test_mount.readdir_and_compare(snap_path.c_str(), expected));
  }

  //
  // Print snap1 vs. snap2 delta for the root
  //
  test_mount.print_snap_diff("", "snap1", "snap2");

  //
  // Make sure snap1 vs. snap2 delta for the root is as expected
  //
  {
    vector<pair<string, uint64_t>> expected;
    expected.emplace_back("fileA", snapid2);
    expected.emplace_back("fileB", snapid2);
    expected.emplace_back("fileC", snapid1);
    expected.emplace_back("fileE", snapid1);
    expected.emplace_back("fileE", snapid2);
    expected.emplace_back("dirA", snapid2);
    expected.emplace_back("dirB", snapid2);
    expected.emplace_back("dirC", snapid1);
    expected.emplace_back("dirD", snapid2);
    test_mount.verify_snap_diff(expected, "", "snap1", "snap2");
  }

  json_spirit::mValue dump;
  {
    struct Cleanup
    {
      TestMount &test_mount;
      ~Cleanup()
      {
        // make sure to restore the default settings before leaving this block
        test_mount.tell_rank0_config("mds_max_caps_per_client");
        test_mount.tell_rank0_config("mds_session_cap_acquisition_throttle");
        test_mount.tell_rank0_config("mds_session_cap_acquisition_decay_rate");
        test_mount.tell_rank0_config("mds_op_history_size");
        test_mount.tell_rank0_config("mds_op_history_duration");
      }
    } cleanup {test_mount};
    // the following commands will be run with cap_acquisition_throttle triggered
    // to verify that such event is logged on the operations
    ASSERT_TRUE(test_mount.tell_rank0_config("mds_max_caps_per_client", "1"));
    ASSERT_TRUE(test_mount.tell_rank0_config("mds_session_cap_acquisition_throttle", "1"));
    ASSERT_TRUE(test_mount.tell_rank0_config("mds_session_cap_acquisition_decay_rate", "1"));
    ASSERT_TRUE(test_mount.tell_rank0_config("mds_op_history_size", "100"));
    ASSERT_TRUE(test_mount.tell_rank0_config("mds_op_history_duration", "600"));

    //
    // Make sure snap1 vs. snap2 delta for /dirA is as expected
    //
    {
      vector<pair<string, uint64_t>> expected;
      expected.emplace_back("fileA", snapid2);
      expected.emplace_back("fileB", snapid1);
      expected.emplace_back("fileB", snapid2);
      test_mount.verify_snap_diff(expected, "dirA", "snap1", "snap2");
    }

    //
    // Make sure snap1 vs. snap2 delta for /dirB is as expected
    //
    {
      vector<pair<string, uint64_t>> expected;
      expected.emplace_back("fileb", snapid2);
      test_mount.verify_snap_diff(expected, "dirB", "snap1", "snap2");
    }

    //
    // Make sure snap1 vs. snap2 delta for /dirC is as expected
    //
    {
      vector<pair<string, uint64_t>> expected;
      expected.emplace_back("filec", snapid1);
      test_mount.verify_snap_diff(expected, "dirC", "snap2", "snap1");
    }

    //
    // Make sure snap1 vs. snap2 delta for /dirD is as expected
    //
    {
      vector<pair<string, uint64_t>> expected;
      test_mount.verify_snap_diff(expected, "dirD", "snap1", "snap2");
    }

    // Make sure SnapDiff returns an error when provided with the same
    // snapshot name for both parties A and B.
    {
      string snap_path = test_mount.make_snap_path("snap2");
      string snap_other_path = snap_path;
      std::cout << "---------invalid snapdiff params, the same snaps---------" << std::endl;
      ASSERT_EQ(-EINVAL, test_mount.for_each_readdir_snapdiff(
        "",
        "snap2",
        "snap2",
        [&](const dirent* dire, uint64_t snapid) {
          return true;
        }));
    }
    // Make sure SnapDiff returns an error when provided with an empty
    // snapshot name for one of the parties
    {
      std::cout << "---------invalid snapdiff params, no snap_other ---------" << std::endl;
      string snap_path = test_mount.make_snap_path("snap2");
      string snap_other_path;
      ASSERT_EQ(-EINVAL, test_mount.for_each_readdir_snapdiff(
        "",
        "snap2",
        "",
        [&](const dirent* dire, uint64_t snapid) {
          return true;
        }));
    }

    // do this before the scope ends and cleanup is run
    dump = test_mount.tell_rank0("dump_historic_ops");
  }

  ASSERT_FALSE(dump.is_null());
  bool seen_cap_throttle_in_recent_op_events = false;
  try {
    for (const auto& op: dump.get_obj().at("ops").get_array()) {
      for (const auto& ev: op.get_obj().at("type_data").get_obj().at("events").get_array()) {
        if (ev.get_obj().at("event") == "cap_acquisition_throttle") {
	  seen_cap_throttle_in_recent_op_events = true;
	  goto done;
	}
      }
    }
    done:;
  }
  catch (const std::runtime_error &e) {
    std::cout << "error while parsing dump_historic_ops: " << e.what() << std::endl;
  }

  if (!seen_cap_throttle_in_recent_op_events) {
    std::cout << "couldn't find 'cap_acquisition_throttle' event in:" << std::endl;
    json_spirit::write(dump, std::cout, json_spirit::pretty_print);
  }

  ASSERT_TRUE(seen_cap_throttle_in_recent_op_events);

  std::cout << "------------- closing -------------" << std::endl;

  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

/* The following method creates some files/folders/snapshots layout,
   described in the sheet below.
   We're to test SnapDiff readdir API against that structure.

* where:
  - xN denotes file 'x' version N.
  - X denotes folder name
  - * denotes no/removed file/folder

#     snap1        snap2      snap3      head
# fileA1      | fileA2      | fileA2
# *           | fileB2      | fileB2
# fileC1      | *           | fileC3
# fileD1      | fileD1      | fileD3
# *           | *           | fileE3
# fileF1      | *           | *
# fileG1      | fileG2      | *
# dirA        | dirA        | *
# dirA/fileA1 | dirA/fileA2 | *
# *           | dirB        | *
# *           | dirB/fileb2 | *
# dirC        | *           | *
# dirC/filec1 | *           | *
# dirD        | dirD        | dirD
# dirD/filed1 | dirD/filed1 | dirD/filed1
*/
void TestMount::prepareSnapDiffLib2Cases()
{
  //************ snap1 *************
  ASSERT_LE(0, write_full("fileA", "hello world"));
  ASSERT_LE(0, write_full("fileC", "hello world to be removed temporarily"));
  ASSERT_LE(0, write_full("fileD", "hello world unmodified"));
  ASSERT_LE(0, write_full("fileF", "hello world to be removed completely"));
  ASSERT_LE(0, write_full("fileG", "hello world to be overwritten at snap2"));
  ASSERT_EQ(0, mkdir("dirA"));
  ASSERT_LE(0, write_full("dirA/fileA", "file 'A/a' v1"));
  ASSERT_EQ(0, mkdir("dirC"));
  ASSERT_LE(0, write_full("dirC/filec", "file 'C/c' v1"));
  ASSERT_EQ(0, mkdir("dirD"));
  ASSERT_LE(0, write_full("dirD/filed", "file 'D/d' v1"));

  ASSERT_EQ(0, mksnap("snap1"));

  //************ snap2 *************
  ASSERT_LE(0, write_full("fileA", "hello world again in A"));
  ASSERT_LE(0, write_full("fileB", "hello world in B"));
  ASSERT_LE(0, write_full("fileG", "hello world to be removed at snap3"));
  ASSERT_EQ(0, unlink("fileC"));
  ASSERT_EQ(0, unlink("fileF"));

  ASSERT_LE(0, write_full("dirA/fileA", "file 'A/a' v2"));
  ASSERT_EQ(0, mkdir("dirB"));
  ASSERT_LE(0, write_full("dirB/fileb", "file 'B/b' v2"));
  ASSERT_EQ(0, purge_dir("dirC"));

  ASSERT_EQ(0, mksnap("snap2"));

  //************ snap3 *************
  ASSERT_LE(0, write_full("fileC", "hello world in C recovered"));
  ASSERT_LE(0, write_full("fileD", "hello world in D now modified"));
  ASSERT_LE(0, write_full("fileE", "file 'E' created at snap3"));
  ASSERT_EQ(0, unlink("fileG"));
  ASSERT_EQ(0, purge_dir("dirA"));
  ASSERT_EQ(0, purge_dir("dirB"));
  ASSERT_EQ(0, mksnap("snap3"));
}

/* The following method creates a folder with tons of file
   updated between two snapshots
   We're to test SnapDiff readdir API against that structure.

* where:
  - xN denotes file 'x' version N.
  - X denotes folder name
  - * denotes no/removed file/folder

#    snap1         snap2
* aaaaA1     | aaaaA1    |
* aaaaB1     |    *      |
* *          | aaaaC2    |
* aaaaD1     | aaaaD2    |
# file<NNN>1 | file<NNN>2|
* fileZ1     | fileA1    |
* zzzzA1     | zzzzA1    |
* zzzzB1     |    *      |
* *          | zzzzC2    |
* zzzzD1     | zzzzD2    |
*/

void TestMount::prepareHugeSnapDiff(const std::string& name_prefix_start,
                                    const std::string& name_prefix_bulk,
                                    const std::string& name_prefix_end,
                                    size_t file_count,
                                    bool bulk_diff)
{
  //************ snap1 *************
  std::string startA = name_prefix_start + "A";
  std::string startB = name_prefix_start + "B";
  std::string startC = name_prefix_start + "C";
  std::string startD = name_prefix_start + "D";
  std::string endA = name_prefix_end + "A";
  std::string endB = name_prefix_end + "B";
  std::string endC = name_prefix_end + "C";
  std::string endD = name_prefix_end + "D";

  ASSERT_LE(0, write_full(startA.c_str(), "hello world"));
  ASSERT_LE(0, write_full(startB.c_str(), "hello world"));
  ASSERT_LE(0, write_full(startD.c_str(), "hello world"));
  for(size_t i = 0; i < file_count; i++) {
    auto s = name_prefix_bulk + stringify(i);
    ASSERT_LE(0, write_full(s.c_str(), "hello world"));
  }
  ASSERT_LE(0, write_full(endA.c_str(), "hello world"));
  ASSERT_LE(0, write_full(endB.c_str(), "hello world"));
  ASSERT_LE(0, write_full(endD.c_str(), "hello world"));

  ASSERT_EQ(0, mksnap("snap1"));

  ASSERT_LE(0, unlink(startB.c_str()));
  ASSERT_LE(0, write_full(startC.c_str(), "hello world2"));
  ASSERT_LE(0, write_full(startD.c_str(), "hello world2"));
  if (bulk_diff) {
    for(size_t i = 0; i < file_count; i++) {
      auto s = std::string(name_prefix_bulk) + stringify(i);
      ASSERT_LE(0, write_full(s.c_str(), "hello world2"));
    }
  }
  ASSERT_LE(0, unlink(endB.c_str()));
  ASSERT_LE(0, write_full(endC.c_str(), "hello world2"));
  ASSERT_LE(0, write_full(endD.c_str(), "hello world2"));
  ASSERT_EQ(0, mksnap("snap2"));
}

/*
* More versatile SnapDiff readdir API verification,
* includes 3 different snapshots and interleaving/repetitive calls to make sure
* the results aren't spoiled due to caching.
*/
TEST(LibCephFS, SnapDiffLib2)
{
  TestMount test_mount;

  test_mount.prepareSnapDiffLib2Cases();

  // Create simple directory tree with a couple of snapshots to test against
  uint64_t snapid1;
  uint64_t snapid2;
  uint64_t snapid3;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_EQ(0, test_mount.get_snapid("snap3", &snapid3));
  std::cout << snapid1 << " vs. " << snapid2 << " vs. " << snapid3 << std::endl;
  ASSERT_GT(snapid1, 0);
  ASSERT_GT(snapid2, 0);
  ASSERT_GT(snapid3, 0);
  ASSERT_GT(snapid2, snapid1);
  ASSERT_GT(snapid3, snapid2);

  // define a labda which verifies snap1/snap2/snap3 listings
  auto verify_snap_listing = [&]()
  {
    {
      string snap_path = test_mount.make_snap_path("snap1");

      std::cout << "---------snap1 listing verification---------" << std::endl;
      vector<string> expected;
      expected.push_back("fileA");
      expected.push_back("fileC");
      expected.push_back("fileD");
      expected.push_back("fileF");
      expected.push_back("fileG");
      expected.push_back("dirA");
      expected.push_back("dirC");
      expected.push_back("dirD");
      ASSERT_EQ(0,
        test_mount.readdir_and_compare(snap_path.c_str(), expected));
    }
    {
      std::cout << "---------snap2 listing verification---------" << std::endl;
      string snap_path = test_mount.make_snap_path("snap2");
      vector<string> expected;
      expected.push_back("fileA");
      expected.push_back("fileB");
      expected.push_back("fileD");
      expected.push_back("fileG");
      expected.push_back("dirA");
      expected.push_back("dirB");
      expected.push_back("dirD");
      ASSERT_EQ(0,
        test_mount.readdir_and_compare(snap_path.c_str(), expected));
    }
    {
      std::cout << "---------snap3 listing verification---------" << std::endl;
      string snap_path = test_mount.make_snap_path("snap3");
      vector<string> expected;
      expected.push_back("fileA");
      expected.push_back("fileB");
      expected.push_back("fileC");
      expected.push_back("fileD");
      expected.push_back("fileE");
      expected.push_back("dirD");
      ASSERT_EQ(0,
        test_mount.readdir_and_compare(snap_path.c_str(), expected));
    }
  };
  // Prepare expected delta for snap1 vs. snap2
  vector<pair<string, uint64_t>> snap1_2_diff_expected;
  snap1_2_diff_expected.emplace_back("fileA", snapid2);
  snap1_2_diff_expected.emplace_back("fileB", snapid2);
  snap1_2_diff_expected.emplace_back("fileC", snapid1);
  snap1_2_diff_expected.emplace_back("fileF", snapid1);
  snap1_2_diff_expected.emplace_back("fileG", snapid2);
  snap1_2_diff_expected.emplace_back("dirA", snapid2);
  snap1_2_diff_expected.emplace_back("dirB", snapid2);
  snap1_2_diff_expected.emplace_back("dirC", snapid1);
  snap1_2_diff_expected.emplace_back("dirD", snapid2);

  // Prepare expected delta for snap1 vs. snap3
  vector<pair<string, uint64_t>> snap1_3_diff_expected;
  snap1_3_diff_expected.emplace_back("fileA", snapid3);
  snap1_3_diff_expected.emplace_back("fileB", snapid3);
  snap1_3_diff_expected.emplace_back("fileC", snapid1);
  snap1_3_diff_expected.emplace_back("fileC", snapid3);
  snap1_3_diff_expected.emplace_back("fileD", snapid3);
  snap1_3_diff_expected.emplace_back("fileE", snapid3);
  snap1_3_diff_expected.emplace_back("fileF", snapid1);
  snap1_3_diff_expected.emplace_back("fileG", snapid1);
  snap1_3_diff_expected.emplace_back("dirA", snapid1);
  snap1_3_diff_expected.emplace_back("dirC", snapid1);
  snap1_3_diff_expected.emplace_back("dirD", snapid3);

  // Prepare expected delta for snap2 vs. snap3
  vector<pair<string, uint64_t>> snap2_3_diff_expected;
  snap2_3_diff_expected.emplace_back("fileC", snapid3);
  snap2_3_diff_expected.emplace_back("fileD", snapid3);
  snap2_3_diff_expected.emplace_back("fileE", snapid3);
  snap2_3_diff_expected.emplace_back("fileG", snapid2);
  snap2_3_diff_expected.emplace_back("dirA", snapid2);
  snap2_3_diff_expected.emplace_back("dirB", snapid2);
  snap2_3_diff_expected.emplace_back("dirD", snapid3);

  // Check snapshot listings on a cold cache
  verify_snap_listing();

  // Check snapshot listings on a warm cache
  verify_snap_listing(); // served from cache

  // Print snap1 vs. snap2 delta against the root folder
  test_mount.print_snap_diff("", "snap1", "snap2");

  // Verify snap1 vs. snap2 delta for the root
  test_mount.verify_snap_diff(snap1_2_diff_expected, "", "snap1", "snap2");

  // Check snapshot listings on a warm cache once again
  // to make sure it wasn't spoiled by SnapDiff
  verify_snap_listing(); // served from cache

  // Verify snap2 vs. snap1 delta
  test_mount.verify_snap_diff(snap1_2_diff_expected, "", "snap2", "snap1");

  // Check snapshot listings on a warm cache once again
  // to make sure it wasn't spoiled by SnapDiff
  verify_snap_listing(); // served from cache

  // Verify snap1 vs. snap3 delta for the root
  test_mount.verify_snap_diff(snap1_3_diff_expected, "", "snap1", "snap3");

  // Verify snap2 vs. snap3 delta for the root
  test_mount.verify_snap_diff(snap2_3_diff_expected, "", "snap2", "snap3");

  // Check snapshot listings on a warm cache once again
  // to make sure it wasn't spoiled by SnapDiff
  verify_snap_listing(); // served from cache

  // Print snap1 vs. snap2 delta against /dirA folder
  test_mount.print_snap_diff("dirA", "snap1", "snap2");

  // Verify snap1 vs. snap2 delta for /dirA
  {
    vector<pair<string, uint64_t>> expected;
    expected.emplace_back("fileA", snapid2);
    test_mount.verify_snap_diff(expected, "dirA", "snap1", "snap2");
  }

  // Print snap1 vs. snap2 delta against /dirB folder
  test_mount.print_snap_diff("dirB", "snap1", "snap2");

  // Verify snap1 vs. snap2 delta for /dirB
  {
    vector<pair<string, uint64_t>> expected;
    expected.emplace_back("fileb", snapid2);
    test_mount.verify_snap_diff(expected, "dirB", "snap1", "snap2");
  }

  // Print snap1 vs. snap2 delta against /dirD folder
  test_mount.print_snap_diff("dirD", "snap1", "snap2");

  // Verify snap1 vs. snap2 delta for /dirD
  {
    vector<pair<string, uint64_t>> expected;
    test_mount.verify_snap_diff(expected, "dirD", "snap1", "snap2");
  }

  // Check snapshot listings on a warm cache once again
  // to make sure it wasn't spoiled by SnapDiff
  verify_snap_listing(); // served from cache

  // Verify snap1 vs. snap2 delta for the root once again
  test_mount.verify_snap_diff(snap1_2_diff_expected, "", "snap1", "snap2");

  // Verify snap2 vs. snap3 delta for the root once again
  test_mount.verify_snap_diff(snap2_3_diff_expected, "", "snap3", "snap2");

  // Verify snap1 vs. snap3 delta for the root once again
  test_mount.verify_snap_diff(snap1_3_diff_expected, "", "snap1", "snap3");

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
  ASSERT_EQ(0, test_mount.rmsnap("snap3"));
}

/* The following method creates some files/folders/snapshots layout,
   described in the sheet below.
   We're to test SnapDiff against that structure.

* where:
  - xN denotes file 'x' version N.
  - X denotes folder name
  - * denotes no/removed file/folder

#     snap1        snap2      snap3      head
# a1     |     a1     |    a3    |    a4
# b1     |     b2     |    b3    |    b3
# c1     |     *      |    *     |    *
# *      |     d2     |    d3    |    d3
# f1     |     f2     |    *     |    *
# ff1    |     ff1    |    *     |    *
# g1     |     *      |    g3    |    g3
# *      |     *      |    *     |    h4
# i1     |     i1     |    i1    |    i1
# S      |     S      |    S     |    S
# S/sa1  |     S/sa2  |    S/sa3 |    S/sa3
# *      |     *      |    *     |    S/sh4
# *      |     T      |    T     |    T
# *      |     T/td2  |    T/td3 |    T/td3
# C      |     *      |    *     |    *
# C/cc1  |     *      |    *     |    *
# C/C1   |     *      |    *     |    *
# C/C1/c1|     *      |    *     |    *
# G      |     *      |    G     |    G
# G/gg1  |     *      |    G/gg3 |    G/gg3
# *      |     k2     |    *     |    *
# *      |     l2     |    l2    |    *
# *      |     K      |    *     |    *
# *      |     K/kk2  |    *     |    *
# *      |     *      |    H     |    H
# *      |     *      |    H/hh3 |    H/hh3
# I      |     I      |    I     |    *
# I/ii1  |     I/ii2  |    I/ii3 |    *
# I/iii1 |     I/iii1 |    I/iii3|    *
# *      |     *      |   I/iiii3|    *
# *      |    I/J     |  I/J     |    *
# *      |   I/J/i2   |  I/J/i3  |    *
# *      |   I/J/j2   |  I/J/j2  |    *
# *      |   I/J/k2   |    *     |    *
# *      |     *      |  I/J/l3  |    *
# L      |     L      |    L     |    L
# L/ll1  |    L/ll1   |   L/ll3  |    L/ll3
# L/LL   |    L/LL    |  L/LL    |    L/LL
# *      |    L/LL/ll2|  L/LL/ll3|    L/LL/ll4
# *      |    L/LM    |    *     |    *
# *      |    L/LM/lm2|    *     |    *
# *      |    L/LN    |    L/LN  |    *
*/
void TestMount::prepareSnapDiffLib3Cases()
{
  //************ snap1 *************
  ASSERT_LE(0, write_full("a", "file 'a' v1"));
  ASSERT_LE(0, write_full("b", "file 'b' v1"));
  ASSERT_LE(0, write_full("c", "file 'c' v1"));
  ASSERT_LE(0, write_full("e", "file 'e' v1"));
  ASSERT_LE(0, write_full("~e", "file '~e' v1"));
  ASSERT_LE(0, write_full("f", "file 'f' v1"));
  ASSERT_LE(0, write_full("ff", "file 'ff' v1"));
  ASSERT_LE(0, write_full("g", "file 'g' v1"));
  ASSERT_LE(0, write_full("i", "file 'i' v1"));

  ASSERT_EQ(0, mkdir("S"));
  ASSERT_LE(0, write_full("S/sa", "file 'S/sa' v1"));

  ASSERT_EQ(0, mkdir("C"));
  ASSERT_LE(0, write_full("C/cc", "file 'C/cc' v1"));

  ASSERT_EQ(0, mkdir("C/CC"));
  ASSERT_LE(0, write_full("C/CC/c", "file 'C/CC/c' v1"));

  ASSERT_EQ(0, mkdir("G"));
  ASSERT_LE(0, write_full("G/gg", "file 'G/gg' v1"));

  ASSERT_EQ(0, mkdir("I"));
  ASSERT_LE(0, write_full("I/ii", "file 'I/ii' v1"));
  ASSERT_LE(0, write_full("I/iii", "file 'I/iii' v1"));

  ASSERT_EQ(0, mkdir("L"));
  ASSERT_LE(0, write_full("L/ll", "file 'L/ll' v1"));
  ASSERT_EQ(0, mkdir("L/LL"));

  ASSERT_EQ(0, mksnap("snap1"));
  //************ snap2 *************

  ASSERT_LE(0, write_full("b", "file 'b' v2"));
  ASSERT_EQ(0, unlink("c"));
  ASSERT_LE(0, write_full("d", "file 'd' v2"));
  ASSERT_LE(0, write_full("e", "file 'e' v2"));
  ASSERT_LE(0, write_full("~e", "file '~e' v2"));
  ASSERT_LE(0, write_full("f", "file 'f' v2"));
  ASSERT_EQ(0, unlink("g"));

  ASSERT_LE(0, write_full("S/sa", "file 'S/sa' v2"));

  ASSERT_EQ(0, mkdir("T"));
  ASSERT_LE(0, write_full("T/td", "file 'T/td' v2"));

  ASSERT_EQ(0, purge_dir("C"));
  ASSERT_EQ(0, purge_dir("G"));

  ASSERT_LE(0, write_full("k", "file 'k' v2"));
  ASSERT_LE(0, write_full("l", "file 'l' v2"));

  ASSERT_EQ(0, mkdir("K"));
  ASSERT_LE(0, write_full("K/kk", "file 'K/kk' v2"));

  ASSERT_LE(0, write_full("I/ii", "file 'I/ii' v2"));

  ASSERT_EQ(0, mkdir("I/J"));
  ASSERT_LE(0, write_full("I/J/i", "file 'I/J/i' v2"));
  ASSERT_LE(0, write_full("I/J/j", "file 'I/J/j' v2"));
  ASSERT_LE(0, write_full("I/J/k", "file 'I/J/k' v2"));

  ASSERT_LE(0, write_full("L/LL/ll", "file 'L/LL/ll' v2"));

  ASSERT_EQ(0, mkdir("L/LM"));
  ASSERT_LE(0, write_full("L/LM/lm", "file 'L/LM/lm' v2"));

  ASSERT_EQ(0, mkdir("L/LN"));

  ASSERT_EQ(0, mksnap("snap2"));
    //************ snap3 *************

  ASSERT_LE(0, write_full("a", "file 'a' v3"));
  ASSERT_LE(0, write_full("b", "file 'b' v3"));
  ASSERT_LE(0, write_full("d", "file 'd' v3"));
  ASSERT_EQ(0, unlink("e"));
  ASSERT_EQ(0, unlink("~e"));
  ASSERT_EQ(0, unlink("f"));
  ASSERT_EQ(0, unlink("ff"));
  ASSERT_LE(0, write_full("g", "file 'g' v3"));

  ASSERT_LE(0, write_full("S/sa", "file 'S/sa' v3"));

  ASSERT_LE(0, write_full("T/td", "file 'T/td' v3"));

  ASSERT_EQ(0, mkdir("G"));
  ASSERT_LE(0, write_full("G/gg", "file 'G/gg' v3"));

  ASSERT_EQ(0, unlink("k"));

  ASSERT_EQ(0, purge_dir("K"));

  ASSERT_EQ(0, mkdir("H"));
  ASSERT_LE(0, write_full("H/hh", "file 'H/hh' v3"));

  ASSERT_LE(0, write_full("I/ii", "file 'I/ii' v3"));
  ASSERT_LE(0, write_full("I/iii", "file 'I/iii' v3"));
  ASSERT_LE(0, write_full("I/iiii", "file 'I/iiii' v3"));

  ASSERT_LE(0, write_full("I/J/i", "file 'I/J/i' v3"));
  ASSERT_EQ(0, unlink("I/J/k"));
  ASSERT_LE(0, write_full("I/J/l", "file 'I/J/l' v3"));

  ASSERT_LE(0, write_full("L/ll", "file 'L/ll' v3"));

  ASSERT_LE(0, write_full("L/LL/ll", "file 'L/LL/ll' v3"));

  ASSERT_EQ(0, purge_dir("L/LM"));

  ASSERT_EQ(0, mksnap("snap3"));
  //************ head *************
  ASSERT_LE(0, write_full("a", "file 'a' head"));

  ASSERT_LE(0, write_full("h", "file 'h' head"));

  ASSERT_LE(0, write_full("S/sh", "file 'S/sh' head"));

  ASSERT_EQ(0, unlink("l"));

  ASSERT_EQ(0, purge_dir("I"));

  ASSERT_LE(0, write_full("L/LL/ll", "file 'L/LL/ll' head"));

  ASSERT_EQ(0, purge_dir("L/LN"));
}

//
// This case tests SnapDiff functionality for snap1/snap2 snapshot delta
// It operates against FS layout created by prepareSnapDiffCases() method,
// see relevant table before that function for FS state overview.
//
TEST(LibCephFS, SnapDiffCases1_2)
{
  TestMount test_mount;

  // Create directory tree evolving through a bunch of snapshots
  test_mount.prepareSnapDiffLib3Cases();

  uint64_t snapid1;
  uint64_t snapid2;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  std::cout << snapid1 << " vs. " << snapid2 << std::endl;
  ASSERT_GT(snapid1, 0);
  ASSERT_GT(snapid2, 0);
  ASSERT_GT(snapid2, snapid1);

  // Print snapshot delta (snap1 vs. snap2) results for root in a
  // human-readable form.
  test_mount.print_snap_diff("", "snap1", "snap2");

  {
    // Make sure the root delta is as expected
    // One should use columns snap1 and snap2 from
    // the table preceeding prepareSnapDiffCases() function
    // to learn which names to expect in the delta.
    //
    //  - file 'a' is unchanged hence not present in delta
    //  - file 'ff' is unchanged hence not present in delta
    //  - file 'i' is unchanged hence not present in delta
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("b", snapid2);  // file 'b' is updated in snap2
    expected.emplace_back("c", snapid1);  // file 'c' is removed in snap2
    expected.emplace_back("d", snapid2);  // file 'd' is created in snap2
    expected.emplace_back("e", snapid2);  // file 'e' is updated in snap2
    expected.emplace_back("~e", snapid2); // file '~e' is updated in snap2
    expected.emplace_back("f", snapid2);  // file 'f' is updated in snap2
    expected.emplace_back("g", snapid1);  // file 'g' is removed in snap2
    expected.emplace_back("S", snapid2);  // folder 'S' is present in snap2 hence reported
    expected.emplace_back("T", snapid2);  // folder 'T' is created in snap2
    expected.emplace_back("C", snapid1);  // folder 'C' is removed in snap2
    expected.emplace_back("G", snapid1);  // folder 'G' is removed in snap2
    expected.emplace_back("k", snapid2);  // file 'k' is created in snap2
    expected.emplace_back("l", snapid2);  // file 'l' is created in snap2
    expected.emplace_back("K", snapid2);  // folder 'K' is created in snap2
    expected.emplace_back("I", snapid2);  // folder 'I' is created in snap2
    expected.emplace_back("L", snapid2);  // folder 'L' is present in snap2 but got more
                                       // subfolders
    test_mount.verify_snap_diff(expected, "", "snap1", "snap2");
  }
  {

    //
    // Make sure snapshot delta for /S (existed at both snap1 and snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("sa", snapid2);
    test_mount.verify_snap_diff(expected, "S", "snap1", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /T (created at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("td", snapid2);
    test_mount.verify_snap_diff(expected, "T", "snap1", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /C (removed at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("cc", snapid1);
    expected.emplace_back("CC", snapid1);
    test_mount.verify_snap_diff(expected, "C", "snap2", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /C/CC (removed at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("c", snapid1);
    test_mount.verify_snap_diff(expected, "C/CC", "snap2", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /I (created at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ii", snapid2);
    expected.emplace_back("J", snapid2);
    test_mount.verify_snap_diff(expected, "I", "snap1", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /I/J (created at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("i", snapid2);
    expected.emplace_back("j", snapid2);
    expected.emplace_back("k", snapid2);
    test_mount.verify_snap_diff(expected, "I/J", "snap1", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /L (extended at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("LL", snapid2);
    expected.emplace_back("LM", snapid2);
    expected.emplace_back("LN", snapid2);
    test_mount.verify_snap_diff(expected, "L", "snap1", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /L/LL (updated at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ll", snapid2);
    test_mount.verify_snap_diff(expected, "L/LL", "snap1", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /L/LN (created empty at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    test_mount.verify_snap_diff(expected, "L/LN", "snap1", "snap2");
  }

  {
    // Make sure snapshot delta for /L/LM (created at snap2)
    // is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("lm", snapid2);
    test_mount.verify_snap_diff(expected, "L/LM", "snap1", "snap2");
  }
  std::cout << "-------------" << std::endl;

  test_mount.remove_all();
  test_mount.rmsnap("snap1");
  test_mount.rmsnap("snap2");
  test_mount.rmsnap("snap3");
}

//
// This case tests SnapDiff functionality for snap2/snap3 snapshot delta
// retrieved through .snap path-based query API.
// It operates against FS layout created by prepareSnapDiffCases() method,
// see relevant table before that function for FS state overview.
//
TEST(LibCephFS, SnapDiffCases2_3)
{
  TestMount test_mount;

  // Create directory tree evolving through a bunch of snapshots
  test_mount.prepareSnapDiffLib3Cases();

  uint64_t snapid2;
  uint64_t snapid3;
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_EQ(0, test_mount.get_snapid("snap3", &snapid3));
  std::cout << snapid2 << " vs. " << snapid3 << std::endl;
  ASSERT_GT(snapid3, 0);
  ASSERT_GT(snapid3, 0);
  ASSERT_GT(snapid3, snapid2);

  // Print snapshot delta (snap2 vs. snap3) results for root in a
  // human-readable form.
  test_mount.print_snap_diff("", "snap2", "snap3");

  {
    // Make sure the root delta is as expected
    // One should use columns snap1 and snap2 from
    // the table preceeding prepareSnapDiffCases() function
    // to learn which names to expect in the delta.
    //
    //  - file 'c' is removed since snap1 hence not present in delta
    //  - file 'l' is unchanged hence not present in delta
    //  - file 'i' is unchanged hence not present in delta
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("a", snapid3);   // file 'a' is updated in snap3
    expected.emplace_back("b", snapid3);   // file 'b' is updated in snap3
    expected.emplace_back("d", snapid3);   // file 'd' is updated in snap3
    expected.emplace_back("~e", snapid2);  // file '~e' is removed in snap3
    expected.emplace_back("e", snapid2);   // file 'e' is removed in snap3
    expected.emplace_back("f", snapid2);   // file 'f' is removed in snap3
    expected.emplace_back("ff", snapid2);  // file 'ff' is removed in snap3
    expected.emplace_back("g", snapid3);   // file 'g' re-appeared in snap3
    expected.emplace_back("S", snapid3);   // folder 'S' is present in snap3 hence reported
    expected.emplace_back("T", snapid3);   // folder 'T' is present in snap3 hence reported
    expected.emplace_back("G", snapid3);   // folder 'G' re-appeared in snap3 hence reported
    expected.emplace_back("k", snapid2);   // file 'k' is removed in snap3
    expected.emplace_back("K", snapid2);   // folder 'K' is removed in snap3
    expected.emplace_back("H", snapid3);   // folder 'H' is created in snap3 hence reported
    expected.emplace_back("I", snapid3);   // folder 'I' is present in snap3 hence reported
    expected.emplace_back("L", snapid3);   // folder 'L' is present in snap3 hence reported
    test_mount.verify_snap_diff(expected, "", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /S (children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("sa", snapid3);
    test_mount.verify_snap_diff(expected, "S", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /T (children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("td", snapid3);
    test_mount.verify_snap_diff(expected, "T", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /G (re-appeared) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("gg", snapid3);
    test_mount.verify_snap_diff(expected, "G", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /K (removed) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("kk", snapid2);
    test_mount.verify_snap_diff(expected, "K", "snap3", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /H (created) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("hh", snapid3);
    test_mount.verify_snap_diff(expected, "H", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /I (children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ii", snapid3);
    expected.emplace_back("iii", snapid3);
    expected.emplace_back("iiii", snapid3);
    expected.emplace_back("J", snapid3);
    test_mount.verify_snap_diff(expected, "I", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /I/J (children updated/removed) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("i", snapid3);
    expected.emplace_back("k", snapid2);
        expected.emplace_back("l", snapid3);
    test_mount.verify_snap_diff(expected, "I/J", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /L (children updated/removed) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ll", snapid3);
    expected.emplace_back("LL", snapid3);
    expected.emplace_back("LM", snapid2);
    expected.emplace_back("LN", snapid3);
    test_mount.verify_snap_diff(expected, "L", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /L/LL (children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ll", snapid3);
    test_mount.verify_snap_diff(expected, "L/LL", "snap2", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /L/LM (removed) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("lm", snapid2);
    test_mount.verify_snap_diff(expected, "L/LM", "snap3", "snap2");
  }
  {
    //
    // Make sure snapshot delta for /L/LN (created empty) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    test_mount.verify_snap_diff(expected, "L/LN", "snap2", "snap3");
  }
  test_mount.remove_all();
  test_mount.rmsnap("snap1");
  test_mount.rmsnap("snap2");
  test_mount.rmsnap("snap3");
}

//
// This case tests SnapDiff functionality for snap1/snap3 snapshot delta
// retrieved through .snap path-based query API.
// It operates against FS layout created by prepareSnapDiffCases() method,
// see relevant table before that function for FS state overview.
//
TEST(LibCephFS, SnapDiffCases1_3)
{
  TestMount test_mount;

  // Create directory tree evolving through a bunch of snapshots
  test_mount.prepareSnapDiffLib3Cases();

  uint64_t snapid1;
  uint64_t snapid3;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap3", &snapid3));
  std::cout << snapid1 << " vs. " << snapid3 << std::endl;
  ASSERT_GT(snapid3, 0);
  ASSERT_GT(snapid3, 0);
  ASSERT_GT(snapid3, snapid1);

  // Print snapshot delta (snap2 vs. snap3) results for root in a
  // human-readable form.
  test_mount.print_snap_diff("", "snap1", "snap3");

  {
    // Make sure the root delta is as expected
    // One should use columns snap1 and snap3 from
    // the table preceeding prepareSnapDiffCases() function
    // to learn which names to expect in the delta.
    //
    //  - file 'i' is unchanged hence not present in delta
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("a", snapid3);  // file 'a' is updated in snap3
    expected.emplace_back("b", snapid3);  // file 'b' is updated in snap3
    expected.emplace_back("c", snapid1); // file 'c' is removed in snap2
    expected.emplace_back("d", snapid3);  // file 'd' is updated in snap3
    expected.emplace_back("~e", snapid1); // file '~e' is removed in snap3
    expected.emplace_back("e", snapid1);  // file 'e' is removed in snap3
    expected.emplace_back("f", snapid1);  // file 'f' is removed in snap3
    expected.emplace_back("ff", snapid1); // file 'ff' is removed in snap3
    expected.emplace_back("g", snapid1);  // file 'g' removed in snap2
    expected.emplace_back("g", snapid3);  // file 'g' removed in snap2 and
                                          // re-appeared in snap3
    expected.emplace_back("S", snapid3);  // folder 'S' is present in snap3 hence reported
    expected.emplace_back("T", snapid3);  // folder 'T' is present in snap3 hence reported
    expected.emplace_back("C", snapid1);  // folder 'C' is removed in snap2

    // folder 'G' is removed in snap2 and re-appeared in snap3
    // hence reporting it twice under different snapid
    expected.emplace_back("G", snapid1);
    expected.emplace_back("G", snapid3);

    expected.emplace_back("l", snapid3);   // file 'l' is created in snap2
    expected.emplace_back("H", snapid3);   // folder 'H' is created in snap3 hence reported
    expected.emplace_back("I", snapid3);   // folder 'I' is created in snap3 hence reported
    expected.emplace_back("L", snapid3);   // folder 'L' is created in snap3 hence reported
    test_mount.verify_snap_diff(expected, "", "snap3", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /S (children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("sa", snapid3);
    test_mount.verify_snap_diff(expected, "S", "snap3", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /T (created and children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("td", snapid3);
    test_mount.verify_snap_diff(expected, "T", "snap3", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /C (removed) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("cc", snapid1);
    expected.emplace_back("CC", snapid1);
    test_mount.verify_snap_diff(expected, "C", "snap3", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /C/CC (removed) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("c", snapid1);
    test_mount.verify_snap_diff(expected, "C/CC", "snap3", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /G (removed) is as expected
    // For this case (G@snap1 and G@snap3 are different entries)
    // the order in which snapshot names are provided is crucial.
    // Making  G@snap1 vs. snap3 delta returns everything from G@snap1
    // but omits any entries from G/snap3 (since it's a different entry).
    // And making  G@snap3 vs. snap1 delta returns everything from G@snap3
    // but nothing from snap1,

    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("gg", snapid1);
    test_mount.verify_snap_diff(expected, "G", "snap1", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /G (re-created) is as expected
    // The snapshot names order is important, see above.
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("gg", snapid3);
    test_mount.verify_snap_diff(expected, "G", "snap3", "snap1");
  }
  {
    //
    // Make sure snapshot delta for /H (created) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("hh", snapid3);
    test_mount.verify_snap_diff(expected, "H", "snap1", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /I (chinldren updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ii", snapid3);
    expected.emplace_back("iii", snapid3);
    expected.emplace_back("iiii", snapid3);
    expected.emplace_back("J", snapid3);
    test_mount.verify_snap_diff(expected, "I", "snap1", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /I/J (created at snap2) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("i", snapid3);
    expected.emplace_back("j", snapid3);
    expected.emplace_back("l", snapid3);
    test_mount.verify_snap_diff(expected, "I/J", "snap1", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /L is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ll", snapid3);
    expected.emplace_back("LL", snapid3);
    expected.emplace_back("LN", snapid3);
    test_mount.verify_snap_diff(expected, "L", "snap1", "snap3");
  }
  {
    //
    // Make sure snapshot delta for /L/LL (children updated) is as expected
    //
    vector<std::pair<string, uint64_t>> expected;
    expected.emplace_back("ll", snapid3);
    test_mount.verify_snap_diff(expected, "L/LL", "snap1", "snap3");
  }
  {
    vector<std::pair<string, uint64_t>> expected;
    test_mount.verify_snap_diff(expected, "L/LN", "snap1", "snap3");
  }
  std::cout << "-------------" << std::endl;

  test_mount.remove_all();
  test_mount.rmsnap("snap1");
  test_mount.rmsnap("snap2");
  test_mount.rmsnap("snap3");
}

/*
* SnapDiff readdir API testing for huge dir
* when delta is minor.
*/
TEST(LibCephFS, HugeSnapDiffSmallDelta)
{
  TestMount test_mount;

  long int file_count = 10000;
  printf("Seeding %ld files...\n", file_count);

  // Create simple directory tree with a couple of snapshots
  // to test against.
  string name_prefix_start = "aaaa";
  string name_prefix_bulk = "file";
  string name_prefix_end = "zzzz";
  test_mount.prepareHugeSnapDiff(name_prefix_start,
                                 name_prefix_bulk,
                                 name_prefix_end,
                                 file_count,
                                 false);

  uint64_t snapid1;
  uint64_t snapid2;

  // learn snapshot ids and do basic verification
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_GT(snapid1, 0);
  ASSERT_GT(snapid2, 0);
  ASSERT_GT(snapid2, snapid1);
  std::cout << snapid1 << " vs. " << snapid2 << std::endl;

  //
  // Make sure snap1 vs. snap2 delta for the root is as expected
  //
  {
    vector<pair<string, uint64_t>> expected;
    expected.emplace_back(name_prefix_start + "B", snapid1);
    expected.emplace_back(name_prefix_start + "C", snapid2);
    expected.emplace_back(name_prefix_start + "D", snapid2);

    expected.emplace_back(name_prefix_end + "B", snapid1);
    expected.emplace_back(name_prefix_end + "C", snapid2);
    expected.emplace_back(name_prefix_end + "D", snapid2);
    test_mount.verify_snap_diff(expected, "", "snap1", "snap2");
  }

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

/*
* SnapDiff readdir API testing for huge dir
* when delta is large
*/
TEST(LibCephFS, HugeSnapDiffLargeDelta)
{
  TestMount test_mount;

  // Calculate amount of files required to have multiple directory fragments
  // using relevant config parameters.
  // file_count = mds_bal_spli_size * mds_bal_fragment_fast_factor + 100
  char buf[256];
  int r = test_mount.conf_get("mds_bal_split_size", buf, sizeof(buf));
  ASSERT_TRUE(r >= 0);
  long int file_count = strtol(buf, nullptr, 10);
  r = test_mount.conf_get("mds_bal_fragment_fast_factor ", buf, sizeof(buf));
  ASSERT_TRUE(r >= 0);
  double factor = strtod(buf, nullptr);
  file_count *= factor;
  file_count += 100;
  printf("Seeding %ld files...\n", file_count);

  // Create simple directory tree with a couple of snapshots
  // to test against.

  string name_prefix_start = "aaaa";
  string name_prefix_bulk = "file";
  string name_prefix_end = "zzzz";

  test_mount.prepareHugeSnapDiff(name_prefix_start,
                                 name_prefix_bulk,
                                 name_prefix_end,
                                 file_count,
                                 true);
  uint64_t snapid1;
  uint64_t snapid2;

  // learn snapshot ids and do basic verification
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_GT(snapid1, 0);
  ASSERT_GT(snapid2, 0);
  ASSERT_GT(snapid2, snapid1);
  std::cout << snapid1 << " vs. " << snapid2 << std::endl;

  //
  // Make sure snap1 vs. snap2 delta for the root is as expected
  //
  {
    vector<pair<string, uint64_t>> expected;
    expected.emplace_back(name_prefix_start + "B", snapid1);
    expected.emplace_back(name_prefix_start + "C", snapid2);
    expected.emplace_back(name_prefix_start + "D", snapid2);
    for (size_t i = 0; i < (size_t)file_count; i++) {
      expected.emplace_back(name_prefix_bulk + stringify(i), snapid2);
    }
    expected.emplace_back(name_prefix_end + "B", snapid1);
    expected.emplace_back(name_prefix_end + "C", snapid2);
    expected.emplace_back(name_prefix_end + "D", snapid2);
    test_mount.verify_snap_diff(expected, "", "snap1", "snap2");
  }

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffHardlinkReplicaInode)
{
  TestMount test_mount("snapdiff_hardlink_replica", CEPH_SNAPDIFF_MODE);

  if (test_mount.tell_rank("1", "status").is_null()) {
    GTEST_SKIP() << "requires two active MDS ranks";
  }

  ASSERT_EQ(0, test_mount.mkdir("primary"));
  ASSERT_EQ(0, test_mount.mkdir("replica"));
  ASSERT_EQ(0, test_mount.mkdir("replica/empty"));
  ASSERT_EQ(0, test_mount.setxattr("", "ceph.dir.pin", "0"));
  ASSERT_EQ(0, test_mount.setxattr("primary", "ceph.dir.pin", "0"));
  ASSERT_EQ(0, test_mount.setxattr("replica", "ceph.dir.pin", "1"));
  ASSERT_TRUE(test_mount.wait_for_subtree_on_rank("replica", "1"));

  ASSERT_LE(0, test_mount.write_full("primary/file", "before"));
  ASSERT_EQ(0, test_mount.link("primary/file", "replica/link"));

  struct ceph_statx primary_stx;
  struct ceph_statx replica_stx;
  ASSERT_EQ(0, test_mount.statx("primary/file", &primary_stx,
                                CEPH_STATX_BASIC_STATS, 0));
  ASSERT_EQ(0, test_mount.statx("replica/link", &replica_stx,
                                CEPH_STATX_BASIC_STATS, 0));
  ASSERT_EQ(primary_stx.stx_ino, replica_stx.stx_ino);
  ASSERT_EQ(2U, primary_stx.stx_nlink);

  ASSERT_EQ(0, test_mount.mksnap("snap1"));
  ASSERT_EQ(0, test_mount.chmod("primary/file", 0600));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  uint64_t snapid1;
  uint64_t snapid2;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_LT(snapid1, snapid2);

  vector<pair<string, uint64_t>> primary_diff;
  ASSERT_EQ(0, test_mount.for_each_readdir_snapdiff(
    "primary", "snap1", "snap2",
    [&](const dirent* dire, uint64_t snapid) {
      primary_diff.emplace_back(dire->d_name, snapid);
      return true;
    }));
  EXPECT_NE(primary_diff.end(),
            std::find(primary_diff.begin(), primary_diff.end(),
                      std::make_pair(std::string("file"), snapid2)));

  vector<pair<string, uint64_t>> replica_diff;
  ASSERT_EQ(0, test_mount.for_each_readdir_snapdiff(
    "replica", "snap1", "snap2",
    [&](const dirent* dire, uint64_t snapid) {
      replica_diff.emplace_back(dire->d_name, snapid);
      return true;
    }));
  EXPECT_NE(replica_diff.end(),
            std::find(replica_diff.begin(), replica_diff.end(),
                      std::make_pair(std::string("link"), snapid2)));

  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

// A deleted directory is encoded as soon as it is found, while a remote
// dentry whose inode is not in the MDS cache ends the reply. If both have
// the same name, the reply must not end between them: the next request
// resumes after the last name and would never return the new entry.
TEST(LibCephFS, SnapDiffDeletedDirReplacedByRemoteNotInCache)
{
  TestMount test_mount("snapdiff_remote_same_name");

  ASSERT_EQ(0, test_mount.mkdir("d"));
  ASSERT_EQ(0, test_mount.mkdir("other"));
  ASSERT_EQ(0, test_mount.setxattr("d", "ceph.dir.pin", "0"));
  // unrelated entries, so "n" is not alone in the dirfrag
  for (const char* name : {"d/a", "d/b", "d/c", "d/x", "d/y", "d/z"}) {
    ASSERT_LE(0, test_mount.write_full(name, name));
  }
  ASSERT_EQ(0, test_mount.mkdir("d/n"));
  ASSERT_LE(0, test_mount.write_full("other/f", "data"));
  ASSERT_TRUE(test_mount.wait_for_subtree_on_rank("d", "0"));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // replace the directory by a hardlink to a file in another directory
  ASSERT_EQ(0, test_mount.rmdir("d/n"));
  ASSERT_EQ(0, test_mount.link("other/f", "d/n"));
  // new entries, so that the reply usually has entries before "n"
  const int new_files = 8;
  char path[PATH_MAX];
  for (int i = 0; i < new_files; i++) {
    snprintf(path, sizeof(path), "d/new%d", i);
    ASSERT_LE(0, test_mount.write_full(path, path));
  }
  // don't let caps held on the new files add snapshotted dentries
  test_mount.remount();
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  struct ceph_statx stx;
  ASSERT_EQ(0, test_mount.statx("other/f", &stx, CEPH_STATX_INO, 0));
  uint64_t snapid1;
  uint64_t snapid2;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));

  // Release the client's caps and drop the hardlinked inode from the MDS
  // cache, so that the snapdiff of "d" finds the remote dentry unloaded.
  auto in_mds_cache = [&](uint64_t ino) {
    cmdmap_t cmdmap;
    cmdmap["number"] = (int64_t)ino;
    // there is no JSON output for an inode that is not in the cache
    auto dump = test_mount.tell_rank0("dump inode", std::move(cmdmap));
    return dump.type() == json_spirit::obj_type &&
           dump.get_obj().count("ino") > 0;
  };
  auto drop_remote_inode = [&](bool load_deleted_dir) {
    test_mount.remount();
    bool dropped = false;
    for (int attempt = 0; attempt < 10 && !dropped; ++attempt) {
      if (attempt)
        sleep(1);
      ASSERT_FALSE(test_mount.tell_rank0("cache drop").is_null());
      dropped = !in_mds_cache(stx.stx_ino);
    }
    ASSERT_TRUE(dropped) << "inode 0x" << std::hex << stx.stx_ino
                         << " is still in the MDS cache";
    if (load_deleted_dir) {
      // The deleted directory is a remote dentry in the snapshot as well.
      // Load its inode, so that the reply has entries before the hardlink
      // and the remote dentry ends it in the middle of the group.
      struct ceph_statx dir_stx;
      auto path = test_mount.make_snap_path("snap1", "d/n");
      ASSERT_EQ(0, test_mount.statx(path.c_str(), &dir_stx,
                                    CEPH_STATX_INO, 0));
      ASSERT_FALSE(in_mds_cache(stx.stx_ino));
    }
  };

  vector<pair<string, uint64_t>> expected;
  expected.emplace_back("n", snapid1);
  expected.emplace_back("n", snapid2);
  for (int i = 0; i < new_files; i++) {
    expected.emplace_back("new" + stringify(i), snapid2);
  }

  for (bool load_deleted_dir : {false, true}) {
    SCOPED_TRACE(load_deleted_dir ? "deleted dir in cache"
                                  : "deleted dir not in cache");
    ASSERT_NO_FATAL_FAILURE(drop_remote_inode(load_deleted_dir));
    test_mount.verify_snap_diff(expected, "d", "snap1", "snap2");

    ASSERT_NO_FATAL_FAILURE(drop_remote_inode(load_deleted_dir));
    test_mount.verify_snap_diff(expected, "d", "snap2", "snap1");
  }

  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffNoChangeWithUnchangedHead)
{
  TestMount test_mount;

  test_mount.prepareBlockDiffNoChangeWithUnchangedHead();
  interval_set<uint64_t> actual;
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                 "fileA", "snap1", "snap2", nullptr, &actual));
  ASSERT_TRUE(actual.empty()) << "unexpected extents: " << actual;

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffNoChangeWithChangedHead)
{
  TestMount test_mount;

  test_mount.prepareBlockDiffNoChangeWithChangedHead();
  interval_set<uint64_t> actual;
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                 "fileA", "snap1", "snap2", nullptr, &actual));
  ASSERT_TRUE(actual.empty()) << "unexpected extents: " << actual;

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

struct BlockDiffSnapCleanup {
  TestMount& test_mount;
  ~BlockDiffSnapCleanup() {
    test_mount.rmsnap("snap2");
    test_mount.rmsnap("snap1");
  }
};

TEST(LibCephFS, BlockDiffMultiversionHardlink)
{
  TestMount test_mount("BlockDiffMultiversionHardlink");

  constexpr uint64_t block_size = 4 * 1024 * 1024;
  constexpr uint64_t write_offset = 8 * 1024 * 1024;
  constexpr uint64_t write_length = 1024 * 1024;

  ASSERT_LE(0, test_mount.write_random("fileA", 4, block_size));
  ASSERT_EQ(0, test_mount.link("fileA", "linkA"));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  ASSERT_LE(0, test_mount.write_random("fileA", 1, write_length,
                                      write_offset, false));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  for (const char* path : {"fileA", "linkA"}) {
    interval_set<uint64_t> expected;
    interval_set<uint64_t> actual;
    expected.union_insert(write_offset, write_length);
    ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                   path, "snap1", "snap2", nullptr, &actual));
    ASSERT_EQ(expected, actual) << "unexpected changed extents for " << path;
  }

  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, BlockDiffMultiversionHardlinkGrowth)
{
  TestMount test_mount("BlockDiffHardlinkGrowth");
  BlockDiffSnapCleanup cleanup{test_mount};
  constexpr uint64_t object_size = 4 * 1024 * 1024;
  constexpr uint64_t growth = object_size + 1024 * 1024;

  ASSERT_EQ(0, test_mount.create_file_with_layout("fileA", object_size));
  ASSERT_EQ(object_size, test_mount.write_random("fileA", 1, object_size, 0));
  ASSERT_EQ(0, test_mount.link("fileA", "linkA"));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // Grow from one object to three. Using snap2's size for snap1 would scan
  // the new objects instead of reporting the extent beyond snap1's EOF.
  ASSERT_EQ(growth, test_mount.write_random("fileA", 1, growth, object_size));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // The head size must not be used for either snapshot.
  ASSERT_EQ(object_size, test_mount.write_random("linkA", 1, object_size,
                                                 object_size + growth));
  ASSERT_EQ(0, test_mount.sync());

  for (const char* path : {"fileA", "linkA"}) {
    interval_set<uint64_t> expected;
    interval_set<uint64_t> actual;
    expected.insert(object_size, growth);
    ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                   path, "snap1", "snap2", nullptr, &actual));
    ASSERT_EQ(expected, actual) << "unexpected changed extents for " << path;
  }
}

TEST(LibCephFS, BlockDiffDifferentAuthRanks)
{
  TestMount test_mount("BlockDiffDifferentAuthRanks");
  if (test_mount.tell_rank("1", "status").is_null()) {
    GTEST_SKIP() << "requires two active MDS ranks";
  }
  BlockDiffSnapCleanup cleanup{test_mount};
  constexpr uint64_t object_size = 4 * 1024 * 1024;
  constexpr uint64_t write_length = 1024 * 1024;

  ASSERT_EQ(0, test_mount.mkdir("old"));
  ASSERT_EQ(0, test_mount.mkdir("new"));
  // Give the destination a dirfrag to export before moving the file.
  ASSERT_EQ(0, test_mount.mkdir("new/empty"));
  ASSERT_EQ(0, test_mount.setxattr("", "ceph.dir.pin", "0"));
  ASSERT_EQ(0, test_mount.setxattr("old", "ceph.dir.pin", "0"));
  ASSERT_EQ(0, test_mount.setxattr("new", "ceph.dir.pin", "1"));
  ASSERT_TRUE(test_mount.wait_for_subtree_on_rank("new", "1"));

  ASSERT_EQ(0, test_mount.create_file_with_layout("old/fileA", object_size));
  ASSERT_EQ(2 * object_size,
            test_mount.write_random("old/fileA", 2, object_size, 0));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // COW while the inode still has a single link, leaving a separate snapped
  // inode in the old parent on rank 0 before the head moves to rank 1.
  ASSERT_EQ(write_length,
            test_mount.write_random("old/fileA", 1, write_length, object_size));
  ASSERT_EQ(0, test_mount.sync());

  // Restore the old pathname with a hardlink so both snapshots contain it.
  ASSERT_EQ(0, test_mount.rename("old/fileA", "new/fileA"));
  ASSERT_EQ(0, test_mount.link("new/fileA", "old/fileA"));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // Grow head after snap2 to distinguish snap2's size from head's size.
  ASSERT_EQ(object_size,
            test_mount.write_random("new/fileA", 1, object_size, 2 * object_size));
  ASSERT_EQ(0, test_mount.sync());

  interval_set<uint64_t> expected;
  interval_set<uint64_t> actual;
  // The MDS is not auth for both snapshot inodes and reports the whole
  // file. A client that lists the objects itself reports what changed.
  char direct_scan[16];
  ASSERT_EQ(0, test_mount.conf_get("client_file_blockdiff_direct_scan",
                                   direct_scan, sizeof(direct_scan)));
  if (std::string(direct_scan) == "true") {
    expected.insert(object_size, write_length);
  } else {
    expected.insert(0, 2 * object_size);
  }
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                 "old/fileA", "snap1", "snap2", nullptr, &actual));
  ASSERT_EQ(expected, actual);
}

TEST(LibCephFS, BlockDiffReversedSnapshots)
{
  TestMount test_mount("BlockDiffReversedSnapshots");

  constexpr uint64_t block_size = 4 * 1024 * 1024;
  constexpr uint64_t write_offset = 8 * 1024 * 1024;
  constexpr uint64_t write_length = 1024 * 1024;

  // fileA is COWed between the snapshots, fileB is not -- the latter makes
  // both paths resolve to the same CInode.
  ASSERT_LE(0, test_mount.write_random("fileA", 4, block_size));
  ASSERT_LE(0, test_mount.write_random("fileB", 4, block_size));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  ASSERT_LE(0, test_mount.write_random("fileA", 1, write_length,
                                      write_offset, false));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // Snapshots must be supplied oldest first; the MDS must reject the
  // request rather than assert.
  for (const char* path : {"fileA", "fileB"}) {
    ASSERT_EQ(-EINVAL, test_mount.for_each_file_blockdiff(
                         path, "snap2", "snap1"))
      << "expected EINVAL for reversed snapshots on " << path;
  }

  // ...and still works in the correct order.
  interval_set<uint64_t> expected;
  interval_set<uint64_t> actual;
  expected.union_insert(write_offset, write_length);
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                 "fileA", "snap1", "snap2", nullptr, &actual));
  ASSERT_EQ(expected, actual);

  // Both snapshots select the same inode version for fileB.
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                 "fileB", "snap1", "snap2", nullptr, &actual));
  ASSERT_TRUE(actual.empty()) << "unexpected extents for fileB: " << actual;

  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffChangedBlockWithUnchangedHead)
{
  TestMount test_mount;

  interval_set<uint64_t> expected;
  test_mount.prepareBlockDiffChangedBlockWithUnchangedHead(&expected);
  std::cout << "expected=" << expected << std::endl;
  test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2", &expected);
  ASSERT_TRUE(expected.empty());

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffChangedBlockWithChangedHead)
{
  TestMount test_mount;

  interval_set<uint64_t> expected;
  test_mount.prepareBlockDiffChangedBlockWithChangedHead(&expected);
  std::cout << "expected=" << expected << std::endl;
  test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2", &expected);
  ASSERT_TRUE(expected.empty());

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffChangedBlockWithTruncatedBlock)
{
  TestMount test_mount;

  interval_set<uint64_t> expected;
  test_mount.prepareBlockDiffChangedBlockWithTruncatedBlock(&expected);
  std::cout << "expected=" << expected << std::endl;
  test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2", &expected);
  ASSERT_TRUE(expected.empty());

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffChangedBlockWithCustomObjectSize)
{
  TestMount test_mount;

  interval_set<uint64_t> expected;
  test_mount.prepareBlockDiffChangedBlockWithCustomObjectSize(&expected);
  std::cout << "expected=" << expected << std::endl;
  test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2", &expected);
  ASSERT_TRUE(expected.empty());

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, BlockDiffPartialTruncateThenSparseRegrow)
{
  TestMount test_mount("BlockDiffPartialTruncateThenSparseRegrow");

  constexpr uint64_t original_size = 16 * 1024 * 1024;
  constexpr uint64_t truncate_offset = 5 * 1024 * 1024;

  ASSERT_LE(0, test_mount.write_random("fileA", 4, 4 * 1024 * 1024));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  ASSERT_EQ(0, test_mount.truncate("fileA", truncate_offset));
  ASSERT_EQ(0, test_mount.truncate("fileA", original_size));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // The entire discarded range must be reported as changed.
  interval_set<uint64_t> expected;
  expected.union_insert(truncate_offset, original_size - truncate_offset);
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff(
                 "fileA", "snap1", "snap2", &expected));
  ASSERT_TRUE(expected.empty());

  std::cout << "------------- closing -------------" << std::endl;
  ASSERT_EQ(0, test_mount.purge_dir(""));
  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffDeletionRecreation) {
#ifdef _WIN32
  // Windows client is ~8x slower per file op; 1<<15 exceeds the test timeout
  int bulk_count = 1 << 12;
#else
  int bulk_count = 1 << 15;
#endif
  TestMount test_mount("/SnapdiffDeletionRecreation");

  ASSERT_EQ(0, test_mount.mkdir("bulk"));
  ASSERT_EQ(0, test_mount.mkdir("test"));

  int i;
  char path[PATH_MAX];
  for (i = 0; i < bulk_count; i++) {
    snprintf(path, PATH_MAX - 1, "bulk/%d", i);
    test_mount.write_full(path, path);
  }
  ASSERT_EQ(0, test_mount.mksnap("snap1"));
  // creation of snap1 done

  for (i = 0; i < bulk_count / 2; ++i) {
    snprintf(path, PATH_MAX - 1, "bulk/%d", i);
    ASSERT_EQ(0, test_mount.unlink(path));
    if (i >= bulk_count / 4) {
      ASSERT_EQ(0, test_mount.mkdir(path));
    }
  }
  for (i = bulk_count; i < 2 * bulk_count; ++i) {
    snprintf(path, PATH_MAX - 1, "bulk/%d", i);
    test_mount.write_full(path, path);
  }
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  uint64_t snapid1;
  uint64_t snapid2;

  // learn snapshot ids and do basic verification
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));

  vector <pair <string, uint64_t>> expected;
  for (int i = 0; i < 2 * bulk_count; ++i) {
    string dir = to_string(i);
    if (i < bulk_count / 4) {
      expected.push_back({dir, snapid1});
    } else if (i >= bulk_count / 4 && i < bulk_count / 2) {
      expected.push_back({dir, snapid1});
      expected.push_back({dir, snapid2});
    } else if (i >= bulk_count) {
      expected.push_back({dir, snapid2});
    }
  }
  test_mount.verify_snap_diff(expected, "bulk", "snap1", "snap2");

  test_mount.rmsnap("snap1");
  test_mount.rmsnap("snap2");
}

TEST(LibCephFS, SnapDiffStatDelta) {
  TestMount test_mount("");

  ASSERT_EQ(0, test_mount.mkdir("diffstat_delta"));
  string path1("diffstat_delta/1");
  test_mount.write_full(path1.c_str(), path1.c_str());

  string path2("diffstat_delta/2");
  test_mount.write_full(path2.c_str(), path2.c_str());

  ASSERT_EQ(0, test_mount.mksnap("snap1"));
  // creation of snap1 done

  {
    //update path1 ctime/mtime
    sleep(2);
    struct timeval times[2];
    utime_t _now = ceph_clock_now();
    _now.copy_to_timeval(&times[0]);
    _now.copy_to_timeval(&times[1]);
    ASSERT_EQ(0, test_mount.utimes(path1.c_str(), times));
  }
  test_mount.chmod(path2.c_str(), 0600);
  test_mount.sync();

  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  uint64_t snapid1;
  uint64_t snapid2;

  // learn snapshot ids and do basic verification
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  {
    vector <pair <string, uint64_t>> expected;
    expected.push_back({"1", snapid2});
    test_mount.verify_snap_diff(expected, "diffstat_delta", "snap1", "snap2");
  }
  {
    test_mount.set_diff_mask(CEPH_SNAPDIFF_MODE);
    vector <pair <string, uint64_t>> expected;
    expected.push_back({"2", snapid2});
    test_mount.verify_snap_diff(expected, "diffstat_delta", "snap1", "snap2");
  }
  {
    test_mount.set_diff_mask(CEPH_SNAPDIFF_MODE | CEPH_SNAPDIFF_CTIME);
    vector <pair <string, uint64_t>> expected;
    expected.push_back({ "1", snapid2 });
    expected.push_back({ "2", snapid2 });
    test_mount.verify_snap_diff(expected, "diffstat_delta", "snap1", "snap2");
  }
  {
    test_mount.set_diff_mask(CEPH_SNAPDIFF_CTIME);
    vector <pair <string, uint64_t>> expected;
    expected.push_back({"1", snapid2});
    expected.push_back({"2", snapid2 });
    test_mount.verify_snap_diff(expected, "diffstat_delta", "snap1", "snap2");
  }
  {
    test_mount.set_diff_mask(CEPH_SNAPDIFF_UID | CEPH_SNAPDIFF_GID);
    vector <pair <string, uint64_t>> expected;
    test_mount.verify_snap_diff(expected, "diffstat_delta", "snap1", "snap2");
  }

  test_mount.rmsnap("snap1");
  test_mount.rmsnap("snap2");
}

// remove snapshots even if an assertion fails
struct SnapCleanup {
  TestMount& test_mount;
  std::vector<const char*> snaps;
  ~SnapCleanup() {
    for (auto snap : snaps) {
      test_mount.rmsnap(snap);
    }
  }
};

// objects created between the snapshots, but not after snap2, are reported
TEST(LibCephFS, BlockDiffHolesFilledAroundNewerSnapshot)
{
  TestMount test_mount;
  SnapCleanup cleanup{test_mount, {"snap1", "snap2"}};
  const uint64_t obj = 4 * 1024 * 1024;
  const uint64_t blk = 1024 * 1024;
  ASSERT_EQ(0, test_mount.create_file_with_layout("fileA", obj));

  // objects 0 and 5 exist, 1-4 are holes
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 0));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 5 * obj));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // between the snapshots: change object 0, create objects 1 and 3
  ASSERT_LE(0, test_mount.write_random("fileA", 1, blk, 0));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, obj));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 3 * obj));
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // after snap2: create object 2, rewrite the start of object 3
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 2 * obj));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, blk, 3 * obj));

  interval_set<uint64_t> changed;
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2",
                                                  nullptr, &changed));
  std::cout << "changed=" << changed << std::endl;
  interval_set<uint64_t> expected;
  expected.insert(0, blk);
  expected.insert(obj, obj);
  expected.insert(3 * obj, obj);
  ASSERT_TRUE(changed.contains(expected))
    << "expected=" << expected << " changed=" << changed;
  // objects 2, 4 and 5 are not reported
  interval_set<uint64_t> unchanged;
  unchanged.insert(2 * obj, obj);
  unchanged.insert(4 * obj, 2 * obj);
  unchanged.intersection_of(changed);
  ASSERT_TRUE(unchanged.empty()) << "unchanged extents reported: " << unchanged;
}

// another client's setattr ends the snap2 inode at a foreign snapid, then
// object 1 is cloned at snap3
TEST(LibCephFS, BlockDiffHoleFilledAfterForeignSeqCow)
{
  TestMount test_mount;
  SnapCleanup cleanup{test_mount, {"snap1", "snap2", "snap3"}};
  TestMount other("blockdiff_other");
  SnapCleanup other_cleanup{other, {"foreign"}};
  const uint64_t obj = 4 * 1024 * 1024;
  const uint64_t blk = 1024 * 1024;
  ASSERT_EQ(0, test_mount.create_file_with_layout("fileA", obj));

  // objects 0 and 4 exist, 1-3 are holes
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 0));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 4 * obj));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // create object 1 between the snapshots
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, obj));
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // end the snap2 inode at a foreign snapid
  ASSERT_EQ(0, other.mksnap("foreign"));
  ASSERT_EQ(0, other.chmod_path(test_mount.make_file_path("fileA"), 0600));

  // clone object 1 at snap3
  ASSERT_EQ(0, test_mount.mksnap("snap3"));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, blk, obj));

  uint64_t snapid1, snapid2, foreign;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_EQ(0, other.get_snapid("foreign", &foreign));
  std::cout << "snap1=" << snapid1 << " snap2=" << snapid2
            << " foreign=" << foreign << std::endl;

  // object 1 in snap2 holds the data written between the snapshots
  std::string data;
  auto snap2_file = test_mount.make_snap_path("snap2", "fileA");
  ASSERT_EQ((int)obj, test_mount.read_range(snap2_file.c_str(), obj, obj, &data));
  ASSERT_EQ(std::string::npos, data.find('\0'));

  interval_set<uint64_t> changed;
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2",
                                                  nullptr, &changed));
  std::cout << "changed=" << changed << std::endl;
  interval_set<uint64_t> expected;
  expected.insert(obj, obj);
  ASSERT_EQ(expected, changed) << "changed=" << changed;
}

// same as above, but object 1 is truncated instead of rewritten
TEST(LibCephFS, BlockDiffHoleFilledTruncatedAfterForeignSeqCow)
{
  TestMount test_mount;
  SnapCleanup cleanup{test_mount, {"snap1", "snap2"}};
  TestMount other("blockdiff_other");
  SnapCleanup other_cleanup{other, {"foreign"}};
  const uint64_t obj = 4 * 1024 * 1024;
  const uint64_t blk = 1024 * 1024;
  ASSERT_EQ(0, test_mount.create_file_with_layout("fileA", obj));

  // objects 0 and 4 exist, 1-3 are holes
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 0));
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, 4 * obj));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // create object 1 between the snapshots
  ASSERT_LE(0, test_mount.write_random("fileA", 1, obj, obj));
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // end the snap2 inode at a foreign snapid
  ASSERT_EQ(0, other.mksnap("foreign"));
  ASSERT_EQ(0, other.chmod_path(test_mount.make_file_path("fileA"), 0600));

  // keep the first block of object 1
  ASSERT_EQ(0, test_mount.truncate("fileA", obj + blk));
  ASSERT_TRUE(test_mount.wait_for_truncate("fileA", obj + blk));

  uint64_t snapid1, snapid2, foreign;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  ASSERT_EQ(0, other.get_snapid("foreign", &foreign));
  std::cout << "snap1=" << snapid1 << " snap2=" << snapid2
            << " foreign=" << foreign << std::endl;

  // object 1 in snap2 still holds the data written between the snapshots
  std::string data;
  auto snap2_file = test_mount.make_snap_path("snap2", "fileA");
  ASSERT_EQ((int)obj, test_mount.read_range(snap2_file.c_str(), obj, obj, &data));
  ASSERT_EQ(std::string::npos, data.find('\0'));

  interval_set<uint64_t> changed;
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2",
                                                  nullptr, &changed));
  std::cout << "changed=" << changed << std::endl;
  interval_set<uint64_t> expected;
  expected.insert(obj, obj);
  ASSERT_EQ(expected, changed) << "changed=" << changed;
}

// punching out a whole object between the snapshots removes it
TEST(LibCephFS, BlockDiffObjectPunchedBetweenSnapshots)
{
  TestMount test_mount;
  SnapCleanup cleanup{test_mount, {"snap1", "snap2"}};
  const uint64_t obj = 4 * 1024 * 1024;
  ASSERT_EQ(0, test_mount.create_file_with_layout("fileA", obj));
  ASSERT_LE(0, test_mount.write_random("fileA", 3, obj, 0));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));
  ASSERT_EQ(0, test_mount.punch_hole("fileA", obj, obj));
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // object 1 reads as zeros in snap2
  std::string data;
  auto snap2_file = test_mount.make_snap_path("snap2", "fileA");
  ASSERT_EQ((int)obj, test_mount.read_range(snap2_file.c_str(), obj, obj, &data));
  ASSERT_EQ(std::string::npos, data.find_first_not_of('\0'));

  interval_set<uint64_t> changed;
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2",
                                                  nullptr, &changed));
  std::cout << "changed=" << changed << std::endl;
  interval_set<uint64_t> expected;
  expected.insert(obj, obj);
  ASSERT_EQ(expected, changed) << "changed=" << changed;
}

// What is in @changed has to cover every byte that differs between two
// versions of a file. Past the end of the older version only data counts:
// whoever applies the blocks sets the size, and gets zeros there.
static void verify_blocks_cover_changes(const std::string &older,
                                        const std::string &newer,
                                        const interval_set<uint64_t> &changed)
{
  for (uint64_t off = 0; off < newer.size(); ++off) {
    bool differs = off < older.size() ? older[off] != newer[off]
                                      : newer[off] != '\0';
    if (differs) {
      ASSERT_TRUE(changed.contains(off))
        << "offset " << off << " differs, changed=" << changed;
    }
  }
  if (!changed.empty()) {
    ASSERT_LE(changed.range_end(), newer.size());
  }
}

// The client can find the changed blocks by listing the objects of a file
// itself (client_file_blockdiff_direct_scan). It has to report what the MDS
// reports, and that has to cover what really changed.
TEST(LibCephFS, BlockDiffDirectScanMatchesMDS)
{
  TestMount test_mount("BlockDiffDirectScanMatchesMDS");
  const std::vector<const char*> snaps = {"snap0", "snap1", "snap2", "snap3",
                                          "snap4", "snap5"};
  SnapCleanup cleanup{test_mount, snaps};
  // small objects, so that there are many of them
  const uint64_t obj = 64 * 1024;
  const uint64_t max_size = 200 * obj;

  auto seed = std::random_device()();
  std::cout << "seed=" << seed << std::endl;
  std::mt19937 rng(seed);
  auto rnd = [&rng](uint64_t lo, uint64_t hi) {
    return std::uniform_int_distribution<uint64_t>(lo, hi)(rng);
  };

  ASSERT_EQ(0, test_mount.create_file_with_layout("fileA", obj));
  uint64_t size = 0;
  std::vector<std::string> content;
  for (size_t i = 0; i < snaps.size(); ++i) {
    for (auto n = rnd(1, 4); n > 0; --n) {
      uint64_t off = rnd(0, max_size - 1);
      uint64_t len = rnd(1, std::min<uint64_t>(5 * obj, max_size - off));
      ASSERT_LE(0, test_mount.write_random("fileA", 1, len, off));
      size = std::max(size, off + len);
    }
    if (rnd(0, 2) == 0) {
      // cut a part off
      size = rnd(0, size);
      std::cout << "truncate: " << size << std::endl;
      ASSERT_EQ(0, test_mount.truncate("fileA", size));
      ASSERT_TRUE(test_mount.wait_for_truncate("fileA", size));
    }
    if (rnd(0, 2) == 0) {
      // grow without data
      size = rnd(size, max_size);
      std::cout << "extend: " << size << std::endl;
      ASSERT_EQ(0, test_mount.truncate("fileA", size));
    }
    if (size > 0 && rnd(0, 2) == 0) {
      uint64_t off = rnd(0, size - 1);
      uint64_t len = rnd(1, std::min<uint64_t>(4 * obj, size - off));
      std::cout << "punch: [" << off << "~" << len << "]" << std::endl;
      ASSERT_EQ(0, test_mount.punch_hole("fileA", off, len));
    }
    ASSERT_EQ(0, test_mount.sync());
    ASSERT_EQ(0, test_mount.mksnap(snaps[i]));

    std::string data;
    auto snap_file = test_mount.make_snap_path(snaps[i], "fileA");
    ASSERT_EQ((int)size, test_mount.read_range(snap_file.c_str(), 0, size, &data));
    content.push_back(std::move(data));
  }

  int pair = 0;
  for (size_t i = 0; i < snaps.size(); ++i) {
    for (size_t j = i + 1; j < snaps.size(); ++j, ++pair) {
      std::cout << "---------" << snaps[i] << " vs " << snaps[j]
                << "---------" << std::endl;
      interval_set<uint64_t> mds, direct;
      ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_direct_scan", "false"));
      ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", snaps[i], snaps[j],
                                                      nullptr, &mds));
      ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_direct_scan", "true"));
      // also with few listings at a time, which then finish out of order
      // and have to be kept going one by one
      bool few = pair % 2;
      ASSERT_EQ(0, test_mount.conf_set(
                     "client_file_blockdiff_max_concurrent_object_scans",
                     few ? "3" : "64"));
      ASSERT_EQ(0, test_mount.conf_set(
                     "client_file_blockdiff_max_inflight_object_scans",
                     few ? "5" : "128"));
      ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", snaps[i], snaps[j],
                                                      nullptr, &direct));
      ASSERT_EQ(mds, direct) << "mds=" << mds << " direct=" << direct;
      verify_blocks_cover_changes(content[i], content[j], direct);
      if (HasFatalFailure()) {
        return;
      }
    }
  }
}

// Blockdiffs can be set up before their blocks are needed. The client then
// scans ahead as far as it has room.
TEST(LibCephFS, BlockDiffDirectScanPrepare)
{
  TestMount test_mount("BlockDiffDirectScanPrepare");
  SnapCleanup cleanup{test_mount, {"snap1", "snap2"}};
  const uint64_t obj = 64 * 1024;
  const int nfiles = 12;

  auto name = [](int i) { return "file" + std::to_string(i); };
  auto nobjs = [](int i) { return (uint64_t)(40 + 3 * i); };
  for (int i = 0; i < nfiles; ++i) {
    ASSERT_EQ(0, test_mount.create_file_with_layout(name(i).c_str(), obj));
    ASSERT_LE(0, test_mount.write_random(name(i).c_str(), 1, nobjs(i) * obj, 0));
  }
  ASSERT_EQ(0, test_mount.mkdir("dirA"));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // file i: a block in every (i+2)th object. file 3 is left alone.
  for (int i = 0; i < nfiles; ++i) {
    if (i == 3) {
      continue;
    }
    for (uint64_t o = i % 3; o < nobjs(i); o += i + 2) {
      ASSERT_LE(0, test_mount.write_random(name(i).c_str(), 1, 4096,
                                           o * obj + 8192));
    }
  }
  // one that grew and one that was cut
  ASSERT_EQ(0, test_mount.truncate(name(0).c_str(), (nobjs(0) + 3) * obj));
  ASSERT_EQ(0, test_mount.truncate(name(1).c_str(), 10 * obj + obj / 2));
  ASSERT_TRUE(test_mount.wait_for_truncate(name(1).c_str(), 10 * obj + obj / 2));
  ASSERT_LE(0, test_mount.write_random("fileN", 1, obj, 0));
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // what the MDS reports
  ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_direct_scan", "false"));
  std::vector<interval_set<uint64_t>> expected(nfiles);
  for (int i = 0; i < nfiles; ++i) {
    ASSERT_EQ(0, test_mount.for_each_file_blockdiff(name(i).c_str(), "snap1",
                                                    "snap2", nullptr,
                                                    &expected[i]));
    if (i == 3) {
      ASSERT_TRUE(expected[i].empty());
    } else {
      ASSERT_FALSE(expected[i].empty());
    }
  }
  // the MDS does nothing ahead
  ceph_file_blockdiff_info info;
  ASSERT_EQ(-EOPNOTSUPP, test_mount.file_blockdiff_prepare(name(0).c_str(),
                                                          "snap1", "snap2",
                                                          &info));

  // a new client: it holds no caps on the files, as one that only reads
  // the snapshots
  test_mount.remount();
  ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_direct_scan", "true"));
  ASSERT_EQ(-ENOENT, test_mount.file_blockdiff_prepare("fileN", "snap1",
                                                      "snap2", &info));
  ASSERT_EQ(-EINVAL, test_mount.file_blockdiff_prepare("dirA", "snap1",
                                                      "snap2", &info));
  ASSERT_EQ(-EINVAL, test_mount.file_blockdiff_prepare(name(0).c_str(), "snap2",
                                                      "snap1", &info));

  std::vector<ceph_file_blockdiff_info> infos(nfiles);
  auto prepare_all = [&]() {
    for (int i = 0; i < nfiles; ++i) {
      ASSERT_EQ(0, test_mount.file_blockdiff_prepare(name(i).c_str(), "snap1",
                                                     "snap2", &infos[i]));
    }
  };

  // all of them scanned ahead
  prepare_all();
  if (HasFatalFailure()) {
    return;
  }
  for (int i = 0; i < nfiles; ++i) {
    interval_set<uint64_t> actual;
    ASSERT_EQ(0, test_mount.read_file_blockdiff(&infos[i], &actual));
    ASSERT_EQ(expected[i], actual) << name(i) << " expected=" << expected[i]
                                   << " actual=" << actual;
  }

  // Next to no room: one scan runs ahead and one object is listed at a
  // time. The blocks are asked for in an order that finds most scans not
  // started.
  ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_max_scan_backlog", "1"));
  ASSERT_EQ(0, test_mount.conf_set(
                 "client_file_blockdiff_max_concurrent_object_scans", "1"));
  ASSERT_EQ(0, test_mount.conf_set(
                 "client_file_blockdiff_max_inflight_object_scans", "2"));
  prepare_all();
  if (HasFatalFailure()) {
    return;
  }
  for (int i = nfiles - 1; i >= 0; --i) {
    interval_set<uint64_t> actual;
    ASSERT_EQ(0, test_mount.read_file_blockdiff(&infos[i], &actual));
    ASSERT_EQ(expected[i], actual) << name(i) << " expected=" << expected[i]
                                   << " actual=" << actual;
  }

  // given up while they run, the room goes to the ones that are left
  ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_max_scan_backlog",
                                   "1048576"));
  ASSERT_EQ(0, test_mount.conf_set(
                 "client_file_blockdiff_max_concurrent_object_scans", "64"));
  ASSERT_EQ(0, test_mount.conf_set(
                 "client_file_blockdiff_max_inflight_object_scans", "8"));
  prepare_all();
  if (HasFatalFailure()) {
    return;
  }
  for (int i = 0; i < nfiles; i += 2) {
    ASSERT_EQ(0, ceph_file_blockdiff_finish(&infos[i]));
  }
  for (int i = 1; i < nfiles; i += 2) {
    interval_set<uint64_t> actual;
    ASSERT_EQ(0, test_mount.read_file_blockdiff(&infos[i], &actual));
    ASSERT_EQ(expected[i], actual) << name(i) << " expected=" << expected[i]
                                   << " actual=" << actual;
  }

  // a client that goes away with scans left running
  prepare_all();
  if (HasFatalFailure()) {
    return;
  }
  test_mount.remount();
}

// A snapshot can be taken while a client still holds data it wrote before
// it. The objects do not show that data until it is written out, so a scan
// of them has to wait for that, as a read of the snapshot does.
TEST(LibCephFS, BlockDiffDirectScanUnflushedWriters)
{
  TestMount test_mount("BlockDiffDirectScanUnflushedWriters");
  SnapCleanup cleanup{test_mount, {"snap1", "snap2"}};
  const uint64_t obj = 4 * 1024 * 1024;
  const uint64_t blk = 1024 * 1024;

  for (auto f : {"fileA", "fileB", "fileC", "fileD"}) {
    ASSERT_EQ(0, test_mount.create_file_with_layout(f, obj));
    ASSERT_LE(0, test_mount.write_random(f, 4, obj, 0));
  }
  ASSERT_EQ(0, test_mount.sync());
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  // another client, which keeps what it writes until it has to let go
  struct ceph_mount_info *writer;
  ASSERT_EQ(0, ceph_create(&writer, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(writer, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(writer, NULL));
  ASSERT_EQ(0, ceph_conf_set(writer, "client_oc_max_dirty_age", "300"));
  ASSERT_EQ(0, ceph_mount(writer, NULL));

  std::string data(blk, 'x');
  std::vector<int> fds;
  for (auto f : {"fileA", "fileB"}) {
    int fd = ceph_open(writer, test_mount.make_file_path(f).c_str(), O_WRONLY, 0);
    ASSERT_LE(0, fd);
    // a block in the second object, and two objects past the end
    ASSERT_EQ((int)blk, ceph_write(writer, fd, data.c_str(), blk, obj + blk));
    ASSERT_EQ((int)blk, ceph_write(writer, fd, data.c_str(), blk, 4 * obj));
    ASSERT_EQ((int)blk, ceph_write(writer, fd, data.c_str(), blk, 5 * obj + blk));
    fds.push_back(fd);
  }
  // and the client that asks for the blocks does the same to a third file
  int fd = ceph_open(test_mount.get_mount(),
                     test_mount.make_file_path("fileC").c_str(), O_WRONLY, 0);
  ASSERT_LE(0, fd);
  ASSERT_EQ((int)blk, ceph_write(test_mount.get_mount(), fd, data.c_str(), blk,
                                 2 * obj));
  // a file that is only held open for writing
  int idle_fd = ceph_open(writer, test_mount.make_file_path("fileD").c_str(),
                          O_WRONLY, 0);
  ASSERT_LE(0, idle_fd);
  fds.push_back(idle_fd);

  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  // what is past the objects of the older snapshot is reported as a whole
  interval_set<uint64_t> expected;
  expected.insert(obj + blk, blk);
  expected.insert(4 * obj, obj + 2 * blk);
  interval_set<uint64_t> expected_c;
  expected_c.insert(2 * obj, blk);

  // the MDS is asked
  interval_set<uint64_t> changed;
  ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_direct_scan", "false"));
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileA", "snap1", "snap2",
                                                  nullptr, &changed));
  ASSERT_EQ(expected, changed) << "changed=" << changed;

  // The client scans. A writer starts to write its data out when it sees
  // the snapshot, so a scan may or may not be started ahead here. Whichever
  // it is, the data has to show.
  ASSERT_EQ(0, test_mount.conf_set("client_file_blockdiff_direct_scan", "true"));
  auto direct_scan = [&](const char *f, interval_set<uint64_t> *actual) {
    ceph_file_blockdiff_info info;
    int r = test_mount.file_blockdiff_prepare(f, "snap1", "snap2", &info);
    std::cout << f << ": prepare r=" << r << std::endl;
    if (r == 0) {
      return test_mount.read_file_blockdiff(&info, actual);
    }
    EXPECT_EQ(-EAGAIN, r);
    return test_mount.for_each_file_blockdiff(f, "snap1", "snap2", nullptr,
                                              actual);
  };
  ASSERT_EQ(0, direct_scan("fileB", &changed));
  ASSERT_EQ(expected, changed) << "changed=" << changed;
  ASSERT_EQ(0, direct_scan("fileC", &changed));
  ASSERT_EQ(expected_c, changed) << "changed=" << changed;

  // Nothing says that the idle writer holds no data: the snapshot is a
  // view of the file it has caps on. That is found out when the blocks are
  // asked for, and it stays known.
  ceph_file_blockdiff_info info;
  ASSERT_EQ(-EAGAIN, test_mount.file_blockdiff_prepare("fileD", "snap1", "snap2",
                                                      &info));
  ASSERT_EQ(0, test_mount.for_each_file_blockdiff("fileD", "snap1", "snap2",
                                                  nullptr, &changed));
  ASSERT_TRUE(changed.empty()) << "changed=" << changed;
  ASSERT_EQ(0, test_mount.file_blockdiff_prepare("fileD", "snap1", "snap2",
                                                 &info));
  ASSERT_EQ(0, test_mount.read_file_blockdiff(&info, &changed));
  ASSERT_TRUE(changed.empty()) << "changed=" << changed;

  ASSERT_EQ(0, ceph_close(test_mount.get_mount(), fd));
  for (auto wfd : fds) {
    ASSERT_EQ(0, ceph_close(writer, wfd));
  }
  ceph_shutdown(writer);
}

// Large xattrs and varying file counts force overflow at the last entry.
TEST(LibCephFS, SnapDiffDeletedEntryAtFragEnd) {
  TestMount test_mount("snapdiff_deleted_frag_end");

  const int max_files = 24;
  const string xattr_value(60000, 'x');
  char path[PATH_MAX];
  for (int n = 1; n <= max_files; n++) {
    snprintf(path, sizeof(path), "d%d", n);
    ASSERT_EQ(0, test_mount.mkdir(path));
    for (int i = 0; i < n; i++) {
      snprintf(path, sizeof(path), "d%d/f%d", n, i);
      ASSERT_LE(0, test_mount.write_full(path, path));
      ASSERT_EQ(0, test_mount.setxattr(path, "user.big", xattr_value.c_str()));
    }
  }
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  for (int n = 1; n <= max_files; n++) {
    for (int i = 0; i < n; i++) {
      snprintf(path, sizeof(path), "d%d/f%d", n, i);
      ASSERT_EQ(0, test_mount.unlink(path));
    }
  }
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  uint64_t snapid1;
  uint64_t snapid2;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));

  for (int n = 1; n <= max_files; n++) {
    vector<pair<string, uint64_t>> expected;
    for (int i = 0; i < n; i++) {
      expected.emplace_back("f" + stringify(i), snapid1);
    }
    snprintf(path, sizeof(path), "d%d", n);
    SCOPED_TRACE(path);
    test_mount.verify_snap_diff(expected, path, "snap1", "snap2");
  }

  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffCreatedEntryAtFragEnd) {
  TestMount test_mount("snapdiff_created_frag_end");

  const int max_files = 24;
  const string xattr_value(60000, 'x');
  char path[PATH_MAX];
  for (int n = 1; n <= max_files; n++) {
    snprintf(path, sizeof(path), "d%d", n);
    ASSERT_EQ(0, test_mount.mkdir(path));
  }
  ASSERT_EQ(0, test_mount.mksnap("snap1"));

  for (int n = 1; n <= max_files; n++) {
    for (int i = 0; i < n; i++) {
      snprintf(path, sizeof(path), "d%d/f%d", n, i);
      ASSERT_LE(0, test_mount.write_full(path, path));
      ASSERT_EQ(0, test_mount.setxattr(path, "user.big", xattr_value.c_str()));
    }
  }
  // Drop caps before snap2 to avoid COW adding another head dentry.
  test_mount.remount();
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  uint64_t snapid1;
  uint64_t snapid2;
  ASSERT_EQ(0, test_mount.get_snapid("snap1", &snapid1));
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));

  for (int n = 1; n <= max_files; n++) {
    vector<pair<string, uint64_t>> expected;
    for (int i = 0; i < n; i++) {
      expected.emplace_back("f" + stringify(i), snapid2);
    }
    snprintf(path, sizeof(path), "d%d", n);
    SCOPED_TRACE(path);
    test_mount.verify_snap_diff(expected, path, "snap1", "snap2");
  }

  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}

TEST(LibCephFS, SnapDiffRemoteDentryNotInCache) {
  TestMount test_mount("snapdiff_remote_dentry");

  ASSERT_EQ(0, test_mount.mkdir("primary"));
  ASSERT_EQ(0, test_mount.mkdir("links"));
  ASSERT_EQ(0, test_mount.setxattr("links", "ceph.dir.pin", "0"));
  ASSERT_LE(0, test_mount.write_full("primary/file", "data"));
  ASSERT_EQ(0, test_mount.mksnap("snap1"));
  ASSERT_EQ(0, test_mount.link("primary/file", "links/link"));
  // Empty directories are not exported.
  ASSERT_TRUE(test_mount.wait_for_subtree_on_rank("links", "0"));
  ASSERT_EQ(0, test_mount.mksnap("snap2"));

  test_mount.remount();
  ASSERT_FALSE(test_mount.tell_rank0("cache drop").is_null());

  uint64_t snapid2;
  ASSERT_EQ(0, test_mount.get_snapid("snap2", &snapid2));
  vector<pair<string, uint64_t>> expected;
  expected.emplace_back("link", snapid2);
  test_mount.verify_snap_diff(expected, "links", "snap1", "snap2");

  ASSERT_EQ(0, test_mount.rmsnap("snap1"));
  ASSERT_EQ(0, test_mount.rmsnap("snap2"));
}
