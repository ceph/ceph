// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "rgw_sal_posix.h"
#include "driver/posix/posix_io_uring.h"
#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include <array>
#include <iostream>
#include <filesystem>
#include <functional>
#include <set>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <chrono>
#include <thread>
#include "common/common_init.h"
#include "common/errno.h"
#include "global/global_init.h"

using namespace rgw::sal;

const std::string ATTR1{"attr1"};
const std::string ATTR2{"attr2"};
const std::string ATTR3{"attr3"};
const std::string ATTR_OBJECT_TYPE{"object-type"};

namespace sf = std::filesystem;
class Environment* env;
sf::path base_path{"posixtest"};
std::unique_ptr<posix::Directory> root;
std::vector<const char*> args;
uint64_t curver = UINT64_MAX - 1;

class Environment : public ::testing::Environment {
public:
  boost::intrusive_ptr<CephContext> cct;
  std::unique_ptr<DoutPrefix> dp;
  DoutPrefixProvider* dpp{nullptr};

  Environment() {}

  virtual ~Environment() {}

  void SetUp() override {
    sf::remove_all(base_path);
    sf::create_directory(base_path);

    args.push_back("--rgw_multipart_min_part_size=32");
    args.push_back("--debug-rgw=20");
    args.push_back("--debug-ms=1");

    /* Proceed with environment setup */
    cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                      CODE_ENVIRONMENT_UTILITY,
                      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);

    //dpp = nullptr;
    dpp = new NoDoutPrefix(cct.get(), 1);

    root = std::make_unique<posix::Directory>(base_path, nullptr, cct.get());
    ASSERT_EQ(root->open(dpp), 0);
  }

  void TearDown() override {
    //sf::remove_all(base_path);
  }
};

static std::string to_base36(uint64_t v)
{
  if (v == 0) return "0";
  const char digits[] = "0123456789abcdefghijklmnopqrstuvwxyz";
  std::string result;
  while (v > 0) {
    result.insert(result.begin(), digits[v % 36]);
    v /= 36;
  }
  return result;
}

static uint64_t statx_mtime_ns(const struct statx& stx)
{
  return (uint64_t)stx.stx_mtime.tv_sec * 1000000000ULL
       + stx.stx_mtime.tv_nsec;
}

static std::string posix_version_id_from_statx(const struct statx& stx)
{
  return "mtime-" + to_base36(statx_mtime_ns(stx))
       + "-ino-" + to_base36(stx.stx_ino);
}
static inline void add_attr(Attrs& attrs, const std::string& name, const std::string& value)
{
  bufferlist bl;
  encode(value, bl);

  attrs[name] = bl;
}

class TestDirectory : public posix::Directory {
public:
  TestDirectory(std::string _name, posix::Directory* _parent, CephContext* _ctx) : posix::Directory(_name, _parent, _ctx)
    {}
  TestDirectory(std::string _name, posix::Directory* _parent, struct statx& _stx, CephContext* _ctx) : posix::Directory(_name, _parent, _stx, _ctx)
    {}
  virtual ~TestDirectory() { close(); }

  bool get_stat_done() { return stat_done; }
};

class TestFile : public posix::File {
public:
  TestFile(std::string _name, posix::Directory* _parent, CephContext* _ctx) : posix::File(_name, _parent, _ctx)
    {}
  TestFile(std::string _name, posix::Directory* _parent, struct statx& _stx, CephContext* _ctx) : posix::File(_name, _parent, _stx, _ctx)
    {}
  virtual ~TestFile() { close(); }

  bool get_stat_done() { return stat_done; }
};

std::string get_test_name()
{
  std::string suitename =
      testing::UnitTest::GetInstance()->current_test_info()->test_suite_name();
  std::string testname =
      testing::UnitTest::GetInstance()->current_test_info()->name();

  return suitename + testname;
}

template <typename F>
static bool test_decode_attr(Attrs &attrs, const char *name, F &f) {
  bufferlist bl;
  if (!posix::get_attr(attrs, name, bl)) {
    return false;
  }
  try {
    auto bufit = bl.cbegin();
    decode(f, bufit);
  } catch (buffer::error &err) {
    return false;
  }

  return true;
}


TEST(DirectWrite, PartialOverwritePreservesTailAndSize)
{
  std::unique_ptr<FILE, decltype(&fclose)> file(tmpfile(), fclose);
  ASSERT_NE(file, nullptr);
  const int fd = fileno(file.get());
  std::string expected(1000, 'a');
  ASSERT_EQ(::write(fd, expected.data(), expected.size()), 1000);
  for (int offset : {0, 250}) {
    bufferlist data;
    data.append(std::string(100, 'b'));
    ASSERT_EQ(posix_direct_write(fd, offset, data, env->dpp), 0);
    expected.replace(offset, 100, 100, 'b');
    std::string actual(4096, '\0');
    ASSERT_EQ(::pread(fd, actual.data(), actual.size(), 0), 1000);
    actual.resize(1000);
    EXPECT_EQ(actual, expected);
  }
}

// posix::Directory

TEST(FSEnt, DirCreate)
{
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::Directory> testdir = std::make_unique<posix::Directory>(dirname, root.get(), env->cct.get());

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testdir->create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));
}

TEST(FSEnt, DirBase)
{
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<TestDirectory> testdir = std::make_unique<TestDirectory>(dirname, root.get(), env->cct.get());

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testdir->create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  EXPECT_EQ(testdir->get_fd(), -1);
  EXPECT_EQ(testdir->get_name(), dirname);
  EXPECT_EQ(testdir->get_parent(), root.get());
  EXPECT_FALSE(testdir->exists());
  EXPECT_EQ(testdir->get_type(), posix::ObjectType::DIRECTORY);
  EXPECT_FALSE(testdir->get_stat_done());

  ret = testdir->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(testdir->get_fd(), 0);

  ret = testdir->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(testdir->get_stat_done());
  EXPECT_TRUE(S_ISDIR(testdir->get_stx().stx_mode));

  Attrs attrs;
  add_attr(attrs, ATTR1, ATTR1);
  add_attr(attrs, ATTR2, ATTR2);
  Attrs extra_attrs;
  add_attr(extra_attrs, ATTR3, ATTR3);

  ret = testdir->write_attrs(env->dpp, null_yield, attrs, &extra_attrs);
  EXPECT_EQ(ret, 0);

  attrs.clear();
  ret = testdir->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  std::string val;
  bool success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);
  posix::ObjectType type;
  success = posix::decode_attr(attrs, ATTR_OBJECT_TYPE.c_str(), type);
  EXPECT_TRUE(success);
  EXPECT_EQ(type.type, posix::ObjectType::DIRECTORY);

  ret = testdir->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(testdir->get_fd(), -1);

  bufferlist bl;
  ret = testdir->write(0, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, -EINVAL);

  ret = testdir->read(0, 50, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, -EINVAL);

  ret = testdir->link_temp_file(env->dpp, null_yield, dirname);
  EXPECT_EQ(ret, -EINVAL);

  std::string copyname{dirname + "-copy"};
  sf::path cp{base_path / copyname};
  sf::remove_all(cp);
  EXPECT_FALSE(sf::exists(cp));
  ret = testdir->copy(env->dpp, null_yield, root.get(), copyname);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(cp));
  EXPECT_TRUE(sf::is_directory(tp));

  std::unique_ptr<TestDirectory> copydir = std::make_unique<TestDirectory>(copyname, root.get(), env->cct.get());
  ret = copydir->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(copydir->get_fd(), 0);

  ret = copydir->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(copydir->get_stat_done());
  EXPECT_TRUE(S_ISDIR(copydir->get_stx().stx_mode));

  attrs.clear();
  ret = copydir->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);

  ret = copydir->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(copydir->get_fd(), -1);

  std::unique_ptr<posix::FSEnt> ent;
  ret = root->get_ent(env->dpp, null_yield, dirname, std::string(), ent);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(ent->get_type(), posix::ObjectType::DIRECTORY);

  ret = testdir->remove(env->dpp, null_yield, false, nullptr);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(sf::exists(tp));
}

TEST(FSEnt, DirAddDir)
{
  bool existed{false};
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::Directory> testdir = std::make_unique<posix::Directory>(dirname, root.get(), env->cct.get());
  int ret = testdir->create(env->dpp, &existed);
  EXPECT_EQ(ret, 0);

  ret = testdir->open(env->dpp);
  EXPECT_EQ(ret, 0);

  std::string subdirname{"SubDir"};
  sf::path sp{base_path / dirname / subdirname};
  std::unique_ptr<posix::Directory> subdir = std::make_unique<posix::Directory>(subdirname, testdir.get(), env->cct.get());
  ret = subdir->create(env->dpp, &existed);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::is_directory(sp));

  ret = subdir->open(env->dpp);
  EXPECT_EQ(ret, 0);

  std::string subsubdirname{"SubSubDir"};
  sf::path ssp{base_path / dirname / subdirname / subsubdirname };
  std::unique_ptr<posix::Directory> subsubdir = std::make_unique<posix::Directory>(subsubdirname, subdir.get(), env->cct.get());
  ret = subsubdir->create(env->dpp, &existed);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(ssp));
  EXPECT_TRUE(sf::is_directory(ssp));
}

TEST(FSEnt, DirRename)
{
  bool existed{false};
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::Directory> testdir = std::make_unique<posix::Directory>(dirname, root.get(), env->cct.get());
  int ret = testdir->create(env->dpp, &existed);
  EXPECT_EQ(ret, 0);

  ret = testdir->open(env->dpp);
  EXPECT_EQ(ret, 0);

  std::string subdirname{"SubDir"};
  sf::path sp{base_path / dirname / subdirname};
  std::unique_ptr<posix::Directory> subdir = std::make_unique<posix::Directory>(subdirname, testdir.get(), env->cct.get());
  ret = subdir->create(env->dpp, &existed);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::is_directory(sp));

  ret = subdir->open(env->dpp);
  EXPECT_EQ(ret, 0);

  std::string newsubdirname{"SubDir2"};
  sf::path nsp{base_path / dirname / newsubdirname};
  ret = subdir->rename(env->dpp, null_yield, testdir.get(), newsubdirname);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(nsp));
  EXPECT_TRUE(sf::is_directory(nsp));
  EXPECT_FALSE(sf::exists(sp));
  EXPECT_FALSE(sf::is_directory(sp));
}


// posix::File

TEST(FSEnt, FileCreateReal)
{
  std::string fname = get_test_name();
  sf::path tp{base_path / fname};
  TestFile testfile{fname, root.get(), env->cct.get()};

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testfile.create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_regular_file(tp));
}

TEST(FSEnt, FileCreateTemp)
{
  std::string fname = get_test_name();
  sf::path tp{base_path / fname};
  TestFile testfile{fname, root.get(), env->cct.get()};

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testfile.create(env->dpp, &existed, true);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_FALSE(sf::exists(tp));

  std::string temp_fname{fname + "-blargh"};
  ret = testfile.link_temp_file(env->dpp, null_yield, temp_fname);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_regular_file(tp));
}

TEST(FSEnt, FileBase)
{
  std::string fname = get_test_name();
  sf::path tp{base_path / fname};
  std::unique_ptr<TestFile> testfile = std::make_unique<TestFile>(fname, root.get(), env->cct.get());

  EXPECT_FALSE(sf::exists(tp));
  EXPECT_EQ(testfile->get_fd(), -1);

  bool existed{false};
  int ret = testfile->create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_regular_file(tp));
  // create() opens
  EXPECT_GT(testfile->get_fd(), 0);

  EXPECT_EQ(testfile->get_name(), fname);
  EXPECT_EQ(testfile->get_parent(), root.get());
  EXPECT_FALSE(testfile->exists());
  EXPECT_EQ(testfile->get_type(), posix::ObjectType::FILE);
  EXPECT_FALSE(testfile->get_stat_done());

  ret = testfile->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(testfile->get_fd(), 0);

  ret = testfile->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(testfile->get_stat_done());
  EXPECT_TRUE(S_ISREG(testfile->get_stx().stx_mode));

  Attrs attrs;
  add_attr(attrs, ATTR1, ATTR1);
  add_attr(attrs, ATTR2, ATTR2);
  Attrs extra_attrs;
  add_attr(extra_attrs, ATTR3, ATTR3);

  ret = testfile->write_attrs(env->dpp, null_yield, attrs, &extra_attrs);
  EXPECT_EQ(ret, 0);

  attrs.clear();
  ret = testfile->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  std::string val;
  bool success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);
  posix::ObjectType type;
  success = posix::decode_attr(attrs, ATTR_OBJECT_TYPE.c_str(), type);
  EXPECT_TRUE(success);
  EXPECT_EQ(type.type, posix::ObjectType::FILE);

  ret = testfile->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(testfile->get_fd(), -1);

  std::string copyname{fname + "-copy"};
  sf::path cp{base_path / copyname};
  EXPECT_FALSE(sf::exists(cp));
  ret = testfile->copy(env->dpp, null_yield, root.get(), copyname);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(cp));
  EXPECT_TRUE(sf::is_regular_file(tp));

  std::unique_ptr<TestFile> copyfile = std::make_unique<TestFile>(copyname, root.get(), env->cct.get());
  ret = copyfile->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(copyfile->get_fd(), 0);

  ret = copyfile->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(copyfile->get_stat_done());
  EXPECT_TRUE(S_ISREG(copyfile->get_stx().stx_mode));

  attrs.clear();
  ret = copyfile->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 0);

  ret = copyfile->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(copyfile->get_fd(), -1);

  std::unique_ptr<posix::FSEnt> ent;
  ret = root->get_ent(env->dpp, null_yield, fname, std::string(), ent);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(ent->get_type(), posix::ObjectType::FILE);

  ret = testfile->remove(env->dpp, null_yield, false, nullptr);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(sf::exists(tp));
}

TEST(FSEnt, FileReadWrite)
{
  std::string fname = get_test_name();
  sf::path tp{base_path / fname};
  std::unique_ptr<posix::File> testfile{std::make_unique<posix::File>(fname, root.get(), env->cct.get())};

  int ret = testfile->create(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_regular_file(tp));

  bufferlist bl;
  encode(fname, bl);
  int len = bl.length();
  ret = testfile->write(0, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(sf::file_size(tp), len);

  bl.clear();
  ret = testfile->read(0, 50, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, len);

  std::string result;
  EXPECT_NO_THROW({
    auto bufit = bl.cbegin();
    decode(result, bufit);
  });

  EXPECT_EQ(result, fname);
}

TEST(FSEnt, SymlinkBase)
{
  std::string fname = get_test_name();
  sf::path tp{base_path / fname};
  std::string target{"symlinktarget"};
  std::unique_ptr<posix::Symlink> testlink = std::make_unique<posix::Symlink>(fname, root.get(), target, env->cct.get());

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testlink->create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::is_symlink(tp));
  EXPECT_EQ(sf::read_symlink(tp), target);

  EXPECT_EQ(testlink->get_name(), fname);
  EXPECT_EQ(testlink->get_parent(), root.get());
  EXPECT_FALSE(testlink->exists());
  EXPECT_EQ(testlink->get_type(), posix::ObjectType::SYMLINK);

  std::unique_ptr<posix::FSEnt> ent;
  ret = root->get_ent(env->dpp, null_yield, fname, std::string(), ent);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(ent->get_type(), posix::ObjectType::SYMLINK);


  ret = testlink->remove(env->dpp, null_yield, false, nullptr);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(sf::exists(tp));
}

TEST(FSEnt, MPDirBase)
{
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::MPDirectory> testdir = std::make_unique<posix::MPDirectory>(dirname, root.get(), env->cct.get());

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testdir->create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  EXPECT_GE(testdir->get_fd(), 0);
  EXPECT_EQ(testdir->get_name(), dirname);
  EXPECT_EQ(testdir->get_parent(), root.get());
  EXPECT_FALSE(testdir->exists());
  EXPECT_EQ(testdir->get_type(), posix::ObjectType::MULTIPART);

  ret = testdir->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(testdir->get_fd(), 0);

  ret = testdir->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(S_ISDIR(testdir->get_stx().stx_mode));

  Attrs attrs;
  add_attr(attrs, ATTR1, ATTR1);
  add_attr(attrs, ATTR2, ATTR2);
  Attrs extra_attrs;
  add_attr(extra_attrs, ATTR3, ATTR3);

  ret = testdir->write_attrs(env->dpp, null_yield, attrs, &extra_attrs);
  EXPECT_EQ(ret, 0);

  attrs.clear();
  ret = testdir->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  std::string val;
  bool success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);
  posix::ObjectType type;
  success = posix::decode_attr(attrs, ATTR_OBJECT_TYPE.c_str(), type);
  EXPECT_TRUE(success);
  EXPECT_EQ(type.type, posix::ObjectType::MULTIPART);

  ret = testdir->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(testdir->get_fd(), -1);

  bufferlist bl;
  ret = testdir->write(0, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, -EINVAL);

  ret = testdir->read(0, 50, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, 0);

  ret = testdir->link_temp_file(env->dpp, null_yield, dirname);
  EXPECT_EQ(ret, 0);

  std::string copyname{dirname + "-copy"};
  sf::path cp{base_path / copyname};
  sf::remove_all(cp);
  EXPECT_FALSE(sf::exists(cp));
  ret = testdir->copy(env->dpp, null_yield, root.get(), copyname);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(cp));
  EXPECT_TRUE(sf::is_directory(tp));

  std::unique_ptr<posix::MPDirectory> copydir = std::make_unique<posix::MPDirectory>(copyname, root.get(), env->cct.get());
  ret = copydir->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(copydir->get_fd(), 0);

  ret = copydir->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(S_ISDIR(copydir->get_stx().stx_mode));

  attrs.clear();
  ret = copydir->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);

  ret = copydir->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(copydir->get_fd(), -1);

  std::unique_ptr<posix::FSEnt> ent;
  ret = root->get_ent(env->dpp, null_yield, dirname, std::string(), ent);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(ent->get_type(), posix::ObjectType::MULTIPART);

  ret = testdir->remove(env->dpp, null_yield, false, nullptr);
  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(sf::exists(tp));
}

TEST(FSEnt, MPDirTemp)
{
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::MPDirectory> testdir = std::make_unique<posix::MPDirectory>(dirname, root.get(), env->cct.get());

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testdir->create(env->dpp, &existed, true);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_FALSE(sf::exists(tp));

  std::string temp_fname; // unused
  ret = testdir->link_temp_file(env->dpp, null_yield, temp_fname);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  EXPECT_EQ(testdir->get_name(), dirname);
  EXPECT_EQ(testdir->get_parent(), root.get());
  EXPECT_EQ(testdir->get_type(), posix::ObjectType::MULTIPART);
}

TEST(FSEnt, MPDirReadWrite)
{
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::MPDirectory> testdir = std::make_unique<posix::MPDirectory>(dirname, root.get(), env->cct.get());
  int ret = testdir->create(env->dpp, nullptr);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  ret = testdir->open(env->dpp);
  EXPECT_EQ(ret, 0);

  bufferlist write_bl;
  int total_len{0};
  for (int part_num = 0; part_num < 4; ++part_num) {
    std::unique_ptr<posix::File> testfile = testdir->get_part_file(part_num);
    sf::path pp{tp / testfile->get_name()};

    ret = testfile->create(env->dpp, /*existed=*/nullptr, /*temp_file=*/false);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(sf::exists(pp));
    EXPECT_TRUE(sf::is_regular_file(pp));

    bufferlist bl;
    encode(dirname, bl);
    int len = bl.length();
    total_len += len;
    ret = testfile->write(0, bl, env->dpp, null_yield);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(sf::file_size(pp), len);
    write_bl.claim_append(bl);
  }

  ret = testdir->stat(env->dpp, true);
  EXPECT_EQ(ret, 0);

  bufferlist total_bl;
  std::string read_data;
  int left = total_len;
  int ofs{0};
  while (left > 0) {
    bufferlist bl;
    ret = testdir->read(ofs, left, bl, env->dpp, null_yield);
    EXPECT_GE(ret, 0);
    if (ret == 0)
      break;

    std::string result;
    EXPECT_NO_THROW({
      auto bufit = bl.cbegin();
      decode(result, bufit);
    });
    read_data += result;
    total_bl.claim_append(bl);
    left -= ret;
    ofs += ret;
  }

  EXPECT_EQ(total_bl.length(), total_len);
  EXPECT_EQ(total_bl, write_bl);

  EXPECT_EQ(read_data, dirname + dirname + dirname + dirname);
}

TEST(FSEnt, VerDirBase)
{
  std::string dirname = get_test_name();
  sf::path tp{base_path / dirname};
  std::unique_ptr<posix::VersionedDirectory> testdir = std::make_unique<posix::VersionedDirectory>(dirname, root.get(), env->cct.get());

  EXPECT_FALSE(sf::exists(tp));

  bool existed{false};
  int ret = testdir->create(env->dpp, &existed);

  EXPECT_EQ(ret, 0);
  EXPECT_FALSE(existed);
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  /* Create opens */
  EXPECT_NE(testdir->get_fd(), -1);
  EXPECT_EQ(testdir->get_name(), dirname);
  EXPECT_EQ(testdir->get_parent(), root.get());
  EXPECT_FALSE(testdir->exists());
  EXPECT_EQ(testdir->get_type(), posix::ObjectType::VERSIONED);

  ret = testdir->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(testdir->get_fd(), 0);

  ret = testdir->stat(env->dpp, false);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(S_ISDIR(testdir->get_stx().stx_mode));

  Attrs attrs;
  add_attr(attrs, ATTR1, ATTR1);
  add_attr(attrs, ATTR2, ATTR2);
  Attrs extra_attrs;
  add_attr(extra_attrs, ATTR3, ATTR3);

  ret = testdir->write_attrs(env->dpp, null_yield, attrs, &extra_attrs);
  EXPECT_EQ(ret, 0);

  attrs.clear();
  ret = testdir->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  std::string val;
  bool success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);
  posix::ObjectType type;
  success = test_decode_attr(attrs, ATTR_OBJECT_TYPE.c_str(), type);
  EXPECT_TRUE(success);
  EXPECT_EQ(type.type, posix::ObjectType::VERSIONED);

  ret = testdir->close();
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(testdir->get_fd(), -1);

  bufferlist bl;
  ret = testdir->write(0, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, 0);

  ret = testdir->read(0, 50, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, 0);

  ret = testdir->link_temp_file(env->dpp, null_yield, dirname);
  EXPECT_EQ(ret, -EINVAL);

  /* Can't test copy, there's no data in the object */

  std::unique_ptr<posix::FSEnt> ent;
  ret = root->get_ent(env->dpp, null_yield, dirname, std::string(), ent);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(ent->get_type(), posix::ObjectType::VERSIONED);

  // This will create a delete marker
  struct rgw::sal::Object::DeleteOp::Result result;
  ret = testdir->remove(env->dpp, null_yield, false, &result);
  EXPECT_EQ(ret, 0);

  std::unique_ptr<posix::VersionedDirectory> testdir2 = std::make_unique<posix::VersionedDirectory>(dirname, root.get(),
                                                 result.version_id, env->cct.get());

  ret = testdir2->open(env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_GT(testdir2->get_fd(), 0);

  // remove the delete marker
  ret = testdir2->remove(env->dpp, null_yield, false, nullptr);
  EXPECT_EQ(ret, 0);

  EXPECT_FALSE(sf::exists(tp));
}

TEST(FSEnt, VerDirReadWrite)
{
  std::string fname = get_test_name();
  std::unique_ptr<posix::VersionedDirectory> verdir{
      std::make_unique<posix::VersionedDirectory>(fname, root.get(), env->cct.get())};
  std::string instance_id{verdir->get_new_instance()};
  std::string vfname{"_%3A" + instance_id + "_" + fname};
  sf::path tp{base_path / fname};
  sf::path lp{tp / fname};

  int ret = verdir->create(env->dpp, /*existed=*/nullptr, /*temp_file=*/false);
  EXPECT_EQ(ret, 0);

  std::unique_ptr<posix::File> testfile{std::make_unique<posix::File>(vfname, verdir.get(), env->cct.get())};
  ret = verdir->add_file(env->dpp, std::move(testfile), /*existed=*/nullptr, /*temp_file=*/true);
  EXPECT_EQ(ret, 0);

  std::string temp_fname{fname + "-blargh"};
  ret = verdir->link_temp_file(env->dpp, null_yield, temp_fname);

  posix::FSEnt* cur = verdir->get_cur_version_ent();
  ret = cur->stat(env->dpp, true);
  std::string ver_id = posix_version_id_from_statx(cur->get_stx());
  std::string vfname2{"_%3A" + ver_id + "_" + fname};
  sf::path fp{tp / vfname2};

  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));
  EXPECT_TRUE(sf::exists(fp));
  EXPECT_TRUE(sf::is_regular_file(fp));
  EXPECT_TRUE(sf::exists(lp));
  EXPECT_TRUE(sf::is_symlink(lp));
  EXPECT_EQ(sf::read_symlink(lp), vfname2);

  bufferlist bl;
  encode(fname, bl);
  int len = bl.length();
  ret = verdir->write(0, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(sf::file_size(fp), len);

  bl.clear();
  ret = verdir->read(0, 50, bl, env->dpp, null_yield);
  EXPECT_EQ(ret, len);

  std::string result;
  EXPECT_NO_THROW({
    auto bufit = bl.cbegin();
    decode(result, bufit);
  });

  EXPECT_EQ(result, fname);

  Attrs attrs;
  add_attr(attrs, ATTR1, ATTR1);
  add_attr(attrs, ATTR2, ATTR2);
  Attrs extra_attrs;
  add_attr(extra_attrs, ATTR3, ATTR3);

  ret = verdir->write_attrs(env->dpp, null_yield, attrs, &extra_attrs);
  EXPECT_EQ(ret, 0);

  attrs.clear();
  ret = verdir->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  std::string val;
  bool success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);
  posix::ObjectType type;
  success = posix::decode_attr(attrs, ATTR_OBJECT_TYPE.c_str(), type);
  EXPECT_TRUE(success);
  EXPECT_EQ(type.type, posix::ObjectType::VERSIONED);

  posix::FSEnt* ent = verdir->get_cur_version_ent();
  attrs.clear();
  ret = ent->read_attrs(env->dpp, null_yield, attrs);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(attrs.size(), 4);
  success = test_decode_attr(attrs, ATTR1.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR1);
  success = test_decode_attr(attrs, ATTR2.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR2);
  success = test_decode_attr(attrs, ATTR3.c_str(), val);
  EXPECT_TRUE(success);
  EXPECT_EQ(val, ATTR3);
  success = posix::decode_attr(attrs, ATTR_OBJECT_TYPE.c_str(), type);
  EXPECT_TRUE(success);
  EXPECT_EQ(type.type, posix::ObjectType::FILE);
}

TEST(FSEnt, MPVerDirReadWrite)
{
  std::string testname = get_test_name();
  std::unique_ptr<posix::VersionedDirectory> verdir{
      std::make_unique<posix::VersionedDirectory>(testname, root.get(), env->cct.get())};
  std::string init_instance_id{verdir->get_new_instance()};
  std::string init_vfname{"_%3A" + init_instance_id + "_" + testname};
  sf::path vp{base_path / testname};
  sf::path lp{vp / testname};

  int ret = verdir->create(env->dpp, /*existed=*/nullptr, /*temp_file=*/false);
  EXPECT_EQ(ret, 0);

  std::unique_ptr<posix::MPDirectory> mpdir{std::make_unique<posix::MPDirectory>(init_vfname, verdir.get(), env->cct.get())};
  ret = verdir->add_file(env->dpp, std::move(mpdir), /*existed=*/nullptr, /*temp_file=*/true);
  EXPECT_EQ(ret, 0);

  std::string temp_fname{testname + "-blargh"};
  ret = verdir->link_temp_file(env->dpp, null_yield, temp_fname);
  EXPECT_EQ(ret, 0);

  std::string instance_id{verdir->get_cur_version()};
  std::string vfname{"_%3A" + instance_id + "_" + testname};
  sf::path mp{vp / vfname};

  EXPECT_TRUE(sf::exists(vp));
  EXPECT_TRUE(sf::is_directory(vp));
  EXPECT_TRUE(sf::exists(mp));
  EXPECT_TRUE(sf::is_directory(mp));
  EXPECT_TRUE(sf::exists(lp));
  EXPECT_TRUE(sf::is_symlink(lp));
  EXPECT_EQ(sf::read_symlink(lp), vfname);

  ret = verdir->open(env->dpp);
  EXPECT_EQ(ret, 0);

  posix::MPDirectory* mpp = static_cast<posix::MPDirectory*>(verdir->get_cur_version_ent());
  EXPECT_NE(mpp, nullptr);

  ret = mpp->open(env->dpp);
  EXPECT_EQ(ret, 0);

  bufferlist write_bl;
  int total_len{0};
  for (int part_num = 0; part_num < 4; ++part_num) {
    std::unique_ptr<posix::File> testfile = mpp->get_part_file(part_num);
    sf::path pp{mp / testfile->get_name()};

    ret = testfile->create(env->dpp, /*existed=*/nullptr, /*temp_file=*/false);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(sf::exists(pp));
    EXPECT_TRUE(sf::is_regular_file(pp));

    bufferlist bl;
    encode(testname, bl);
    int len = bl.length();
    total_len += len;
    ret = testfile->write(0, bl, env->dpp, null_yield);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(sf::file_size(pp), len);
    write_bl.claim_append(bl);
  }

  ret = verdir->stat(env->dpp, true);
  EXPECT_EQ(ret, 0);

  bufferlist total_bl;
  std::string read_data;
  int left = total_len;
  int ofs{0};
  while (left > 0) {
    bufferlist bl;
    ret = verdir->read(ofs, left, bl, env->dpp, null_yield);
    EXPECT_GE(ret, 0);
    if (ret == 0)
      break;

    std::string result;
    EXPECT_NO_THROW({
      auto bufit = bl.cbegin();
      decode(result, bufit);
    });
    read_data += result;
    total_bl.claim_append(bl);
    left -= ret;
    ofs += ret;
  }

  EXPECT_EQ(total_bl.length(), total_len);
  EXPECT_EQ(total_bl, write_bl);

  EXPECT_EQ(read_data, testname + testname + testname + testname);
}

template <typename YP>
struct TestMultipartCache : public posix::MultipartCache
{
public:
  TestMultipartCache() :
    MultipartCache(1, 1, 1, 1, file::listing::MultipartCachePolicy::writethrough)
  { }
  virtual ~TestMultipartCache() { }

  file::listing::MultipartListResult list_parts(const file::listing::MultipartCacheKey& key,
				 uint32_t marker, uint32_t max_parts,
				 const file::listing::fill_parts_fn_t& fill_fn) override {
    file::listing::MultipartListResult result;
    boost::container::flat_map<uint32_t, file::listing::MultipartPartInfo> parts;

    fill_fn(parts);
    auto it = parts.lower_bound(marker + 1);
    uint32_t count = 0;
    while (it != parts.end() && count < max_parts) {
      result.parts.push_back(it->second);
      result.next_marker = it->first;
      ++it;
      ++count;
    }
    result.truncated = (it != parts.end());
    return result;
  };

  void remove(const file::listing::MultipartCacheKey& key) override { }

  bool add_part(const file::listing::MultipartCacheKey& key,
                file::listing::MultipartPartInfo&& info) override {
    return false;
  }
};

class TestDriver : public POSIXDriver {
  /* The cache geometry, so a fixture can make it small enough to
   * evict.  Defaults are the small-but-not-evicting values the suite
   * has always used;  {1,1,1,8} makes a second upload evict the
   * first, which is the only way the stabilize callback runs. */
  std::array<uint64_t, 4> mp_sizes{16, 2, 2, 64};
public:
  void set_mp_cache_sizes(const std::array<uint64_t, 4>& s) { mp_sizes = s; }

public:
  std::string driver_base;

  TestDriver(std::string _base_path) :
    POSIXDriver(nullptr), driver_base(_base_path)
  {}
  virtual ~TestDriver() { RGWQuotaHandler::free_handler(quota_handler); }

  int init(const DoutPrefixProvider* dpp)
  {
    std::string cache_base = driver_base + "/cache";
    base_path = driver_base + "/root";

    std::string notif_option = "RedisNotify";
    root_dir =
        std::make_unique<posix::Directory>(base_path, nullptr, env->cct.get());
    int ret = root_dir->open(env->dpp);
    if (ret < 0) {
      if (ret == -ENOTDIR) {
        ldpp_dout(env->dpp, 0) << " ERROR: base path (" << base_path
                               << "): was not a directory." << dendl;
        return ret;
      } else if (ret == -ENOENT) {
        ret = root_dir->create(env->dpp);
        if (ret < 0) {
          ldpp_dout(env->dpp, 0)
              << " ERROR: could not create base path (" << base_path
              << "): " << cpp_strerror(-ret) << dendl;
          return ret;
        }
      }
    }
    quota_handler = RGWQuotaHandler::generate_handler(this, false);
    /* ordered listing cache */
    bucket_cache.reset(
        new posix::BucketCache(this, base_path, cache_base, notif_option, 100, 3, 3, 3));
    multipart_cache.reset(new TestMultipartCache<cohort::lru::NullYieldPolicy>());

    /* Small, like the bucket cache above:  the configured defaults are
     * large enough that nothing is ever evicted, and eviction is what
     * runs the stabilize callback.  Without a cache at all,
     * POSIXMultipartUpload::list_parts() returns -ENOENT and every
     * completion reports NoSuchUpload. */
    init_multipart_cache(dpp, mp_sizes[0], mp_sizes[1], mp_sizes[2],
			 mp_sizes[3],
			 file::listing::MultipartCachePolicy::writeback);

    ldpp_dout(env->dpp, 20) << "SUCCESS" << dendl;
    return 0;
  }
  virtual CephContext* ctx(void) override
  {
    return get_pointer(env->cct);
  }

  virtual std::unique_ptr<User> get_user(const rgw_user& u) override;
};

  class TestUser : public StoreUser {
    Attrs attrs;

  public:
    TestUser(TestDriver* _dr, const rgw_user& _u) :
      StoreUser(_u)
    {}
    TestUser(TestDriver* _dr, const RGWUserInfo& _i) :
      StoreUser(_i)
    {}
    TestUser(TestDriver* _dr) {}
    TestUser(TestUser& _o) = default;
    virtual ~TestUser() = default;

    virtual std::unique_ptr<User>
    clone() override
    {
      return std::unique_ptr<User>(new TestUser(*this));
    }
    virtual Attrs&
    get_attrs() override
    {
      return attrs;
    }
    virtual void
    set_attrs(Attrs& _attrs) override
    {
      attrs = _attrs;
    }
    virtual int
    read_attrs(const DoutPrefixProvider* dpp, optional_yield y) override
    {
      return 0;
    }
    virtual int
    merge_and_store_attrs(
        const DoutPrefixProvider* dpp,
        Attrs& new_attrs,
        optional_yield y) override
    {
      return 0;
    }
    virtual int
    read_usage(
        const DoutPrefixProvider* dpp,
        uint64_t start_epoch,
        uint64_t end_epoch,
        uint32_t max_entries,
        bool* is_truncated,
        RGWUsageIter& usage_iter,
        std::map<rgw_user_bucket, rgw_usage_log_entry>& usage) override
    {
      return 0;
    }
    virtual int
    trim_usage(
        const DoutPrefixProvider* dpp,
        uint64_t start_epoch,
        uint64_t end_epoch,
        optional_yield y) override
    {
      return 0;
    }
    virtual int
    load_user(const DoutPrefixProvider* dpp, optional_yield y) override
    {
      return 0;
    }
    virtual int
    store_user(
        const DoutPrefixProvider* dpp,
        optional_yield y,
        bool exclusive,
        RGWUserInfo* old_info = nullptr) override
    {
      return 0;
    }
    virtual int
    remove_user(const DoutPrefixProvider* dpp, optional_yield y) override
    {
      return 0;
    }
    virtual int
    verify_mfa(
        const std::string& mfa_str,
        bool* verified,
        const DoutPrefixProvider* dpp,
        optional_yield y) override
    {
      return 0;
    }
    virtual int
    list_groups(
        const DoutPrefixProvider* dpp,
        optional_yield y,
        std::string_view marker,
        uint32_t max_items,
        GroupList& listing) override
    {
      return -ENOTSUP;
    }
  };

  std::unique_ptr<User> TestDriver::get_user(const rgw_user& u)
  {
    return std::make_unique<TestUser>(this, u);
  }

  TEST(POSIXDriver, CreateDriver)
  {
    std::string name = get_test_name();
    sf::path bp{sf::absolute(sf::path{base_path / name})};
    sf::create_directory(bp);
    sf::create_directory(bp / "cache");
    sf::create_directory(bp / "root");
    TestDriver driver{bp};

    sf::path tp{bp / "root"};

    int ret = driver.init(env->dpp);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(sf::exists(tp));
    EXPECT_TRUE(sf::is_directory(tp));
  }

  class POSIXDriverTest : public ::testing::Test {
  protected:
    std::unique_ptr<TestDriver> driver;
    rgw_owner owner;
    ACLOwner acl_owner;
    sf::path bp;
    std::string testname;

  public:
    POSIXDriverTest() {}

    /* max entries, lanes, partitions, total part budget.  Overridden
     * by a fixture that needs eviction to happen. */
    virtual std::array<uint64_t, 4> mp_cache_sizes() const {
      return {16, 2, 2, 64};
    }

    void SetUp() {
      testname = get_test_name();
      bp = sf::path{sf::absolute(sf::path{base_path / testname})};
      sf::create_directory(bp);
      sf::create_directory(bp / "cache");
      sf::create_directory(bp / "root");
      driver = std::make_unique<TestDriver>(bp);
      driver->set_mp_cache_sizes(mp_cache_sizes());
      int ret = driver->init(env->dpp);
      EXPECT_EQ(ret, 0);

      rgw_user uid{"tenant", testname};
      owner = uid;
      acl_owner.id = owner;
      EXPECT_EQ(ret, 0);
    }

    void TearDown() { /*sf::remove_all(bp);*/ }
};

TEST_F(POSIXDriverTest, Bucket)
{
  RGWBucketInfo info;
  info.bucket.name = testname;
  info.owner = owner;
  info.creation_time = ceph::real_clock::now();

  std::unique_ptr<rgw::sal::Bucket> bucket = driver->get_bucket(info);
  EXPECT_NE(bucket.get(), nullptr);
  EXPECT_EQ(bucket->get_name(), testname);
  EXPECT_EQ(bucket->get_key().name, testname);
  EXPECT_EQ(bucket->get_key().tenant, "");
  EXPECT_EQ(bucket->get_key().bucket_id, "");
  EXPECT_FALSE(bucket->versioned());
  EXPECT_FALSE(bucket->versioning_enabled());

}

/* Buckets list in name order, a page at a time by the marker;  a call for 0
 * keys, as `radosgw-admin ... --max-entries` makes last, adds none and leaves
 * the truncation as it was. */
TEST_F(POSIXDriverTest, MetadataPagesBucketsByMarker)
{
  for (const char* n : {"b4", "b2", "b1", "b3"}) {
    sf::create_directory(sf::path{driver->driver_base} / "root" / n);
  }
  std::list<std::string> paged;
  std::string marker;
  for (const bool more : {true, false}) {
    void* h = nullptr;
    ASSERT_EQ(driver->meta_list_keys_init(env->dpp, "bucket", marker, &h), 0);
    std::list<std::string> keys, none;
    bool truncated = !more;
    ASSERT_EQ(driver->meta_list_keys_next(env->dpp, h, 2, keys, &truncated), 0);
    EXPECT_EQ(truncated, more);
    truncated = !more;
    ASSERT_EQ(driver->meta_list_keys_next(env->dpp, h, 0, none, &truncated), 0);
    EXPECT_EQ(truncated, more);
    EXPECT_TRUE(none.empty());
    marker = driver->meta_get_marker(h);
    driver->meta_list_keys_complete(h);
    paged.splice(paged.end(), keys);
  }
  EXPECT_EQ(paged, (std::list<std::string>{"b1", "b2", "b3", "b4"}));
}

/* No usage is kept, and the callers read on until told that there is no
 * more. */
TEST_F(POSIXDriverTest, ReadingTheUsageEnds)
{
  std::map<rgw_user_bucket, rgw_usage_log_entry> usage;
  RGWUsageIter iter;

  bool truncated = true;
  EXPECT_EQ(driver->read_all_usage(env->dpp, 0, UINT64_MAX, 1000, &truncated,
				   iter, usage), 0);
  EXPECT_FALSE(truncated);

  truncated = true;
  /* the driver's own, not the TestUser */
  auto user = driver->POSIXDriver::get_user(rgw_user{"usage"});
  EXPECT_EQ(user->read_usage(env->dpp, 0, UINT64_MAX, 1000, &truncated, iter,
			     usage), 0);
  EXPECT_FALSE(truncated);
  EXPECT_TRUE(usage.empty());
}

TEST_F(POSIXDriverTest, BucketCreate)
{
  std::unique_ptr<rgw::sal::Bucket> bucket;
  rgw::sal::Bucket::CreateParams createparams;

  RGWBucketInfo info;
  info.bucket.name = testname;
  info.owner = owner;
  info.creation_time = ceph::real_clock::now();
  bucket = driver->get_bucket(info);
  EXPECT_NE(bucket.get(), nullptr);

  sf::path tp{bp / "root" / testname};
  EXPECT_FALSE(sf::exists(tp));

  createparams.owner = owner;

  int ret = bucket->create(env->dpp, createparams, null_yield, rgw::sal::no_authenticated_user);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(bucket->get_name(), testname);
  EXPECT_EQ(bucket->get_key().name, testname);
  EXPECT_EQ(bucket->get_key().tenant, "");
  EXPECT_TRUE(bucket->get_key().bucket_id.starts_with(testname));

  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));
}

class POSIXBucketTest : public POSIXDriverTest {
protected:
  std::unique_ptr<rgw::sal::Bucket> bucket;

public:
  POSIXBucketTest() {}

  void SetUp() {
    POSIXDriverTest::SetUp();

    RGWBucketInfo info;
    info.bucket.name = testname;
    info.owner = owner;
    info.creation_time = ceph::real_clock::now();

    bucket = driver->get_bucket(info);
    EXPECT_NE(bucket.get(), nullptr);

    rgw::sal::Bucket::CreateParams createparams;
    createparams.owner = owner;
    int ret = bucket->create(env->dpp, createparams, null_yield, rgw::sal::no_authenticated_user);
    EXPECT_EQ(ret, 0);
  }

  void TearDown() {
    POSIXDriverTest::TearDown();
  }
};

TEST_F(POSIXBucketTest, Object)
{
  std::unique_ptr<rgw::sal::Object> object = bucket->get_object(rgw_obj_key(testname, "instance", "namespace"));
  EXPECT_NE(object.get(), nullptr);
  EXPECT_EQ(object->get_name(), testname);
  EXPECT_EQ(object->get_key().name, testname);
  EXPECT_EQ(object->get_bucket(), bucket.get());
  EXPECT_EQ(object->get_oid(), "_namespace:instance_" + testname);
  EXPECT_EQ(object->get_instance(), "instance");

}

/* Writers of one bucket's settings, each on its own handle, as concurrent
 * requests are.  Each changes one thing, and none may undo another's. */
class POSIXBucketSettingsTest : public POSIXBucketTest {
protected:
  std::unique_ptr<rgw::sal::Bucket> handle() {
    std::unique_ptr<rgw::sal::Bucket> h;
    EXPECT_EQ(driver->load_bucket(env->dpp, rgw_bucket{"", testname}, &h,
				  null_yield), 0);
    return h;
  }

  static Attrs one(const std::string& key, const std::string& v) {
    bufferlist bl;
    bl.append(v);
    return {{key, bl}};
  }
};

TEST_F(POSIXBucketSettingsTest, AWriteKeepsAnotherHandlesAttribute)
{
  auto a = handle();
  auto b = handle();
  auto tags = one(RGW_ATTR_TAGS, "tags");
  ASSERT_EQ(a->merge_and_store_attrs(env->dpp, tags, null_yield), 0);
  auto policy = one(RGW_ATTR_IAM_POLICY, "policy");
  ASSERT_EQ(b->merge_and_store_attrs(env->dpp, policy, null_yield), 0);

  auto fresh = handle();
  EXPECT_TRUE(fresh->get_attrs().contains(RGW_ATTR_TAGS));
  EXPECT_TRUE(fresh->get_attrs().contains(RGW_ATTR_IAM_POLICY));
}

TEST_F(POSIXBucketSettingsTest, AWriteKeepsAnotherHandlesVersioning)
{
  auto a = handle();
  auto b = handle();
  ASSERT_FALSE(a->versioned());
  a->get_info().flags |= BUCKET_VERSIONED;
  ASSERT_EQ(a->put_info(env->dpp, false, real_time(), null_yield), 0);
  auto tags = one(RGW_ATTR_TAGS, "tags");
  ASSERT_EQ(b->merge_and_store_attrs(env->dpp, tags, null_yield), 0);

  auto fresh = handle();
  EXPECT_TRUE(fresh->get_attrs().contains(RGW_ATTR_TAGS));
  EXPECT_TRUE(fresh->versioned());
}

TEST_F(POSIXBucketSettingsTest, ARemovalStillRemoves)
{
  auto tags = one(RGW_ATTR_TAGS, "tags");
  ASSERT_EQ(handle()->merge_and_store_attrs(env->dpp, tags, null_yield), 0);

  auto a = handle();
  auto b = handle();
  auto policy = one(RGW_ATTR_IAM_POLICY, "policy");
  ASSERT_EQ(a->merge_and_store_attrs(env->dpp, policy, null_yield), 0);
  b->get_attrs().erase(RGW_ATTR_TAGS);
  ASSERT_EQ(b->put_info(env->dpp, false, real_time(), null_yield), 0);

  auto fresh = handle();
  EXPECT_FALSE(fresh->get_attrs().contains(RGW_ATTR_TAGS));
  EXPECT_TRUE(fresh->get_attrs().contains(RGW_ATTR_IAM_POLICY));
}

/* The same handle again:  its second write is compared with its first. */
TEST_F(POSIXBucketSettingsTest, AHandleWritesMoreThanOnce)
{
  auto a = handle();
  auto tags = one(RGW_ATTR_TAGS, "tags");
  ASSERT_EQ(a->merge_and_store_attrs(env->dpp, tags, null_yield), 0);
  a->get_info().flags |= BUCKET_VERSIONED;
  ASSERT_EQ(a->put_info(env->dpp, false, real_time(), null_yield), 0);
  a->get_attrs().erase(RGW_ATTR_TAGS);
  a->get_info().flags &= ~BUCKET_VERSIONED;
  ASSERT_EQ(a->put_info(env->dpp, false, real_time(), null_yield), 0);

  auto fresh = handle();
  EXPECT_FALSE(fresh->get_attrs().contains(RGW_ATTR_TAGS));
  EXPECT_FALSE(fresh->versioned());
}

/* Each thread changes a setting of its own:  two of them fields of the one
 * value that holds many, one an attribute that it sets and removes. */
TEST_F(POSIXBucketSettingsTest, WritersAtOnceLoseNothing)
{
  constexpr int THREADS = 8;
  constexpr int ROUNDS = 100;
  std::atomic<int> failed{0}, lost{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < THREADS; ++t) {
    threads.emplace_back([&, t] {
      const std::string key = fmt::format("{}test-{}", RGW_ATTR_PREFIX, t);
      for (int i = 0; i < ROUNDS; ++i) {
	const std::string v = std::to_string(i);
	auto h = handle();
	int r;
	if (t == 0) {
	  h->get_info().flags ^= BUCKET_VERSIONED;
	  r = h->put_info(env->dpp, false, real_time(), null_yield);
	} else if (t == 1) {
	  h->get_info().requester_pays = !(i % 2);
	  r = h->put_info(env->dpp, false, real_time(), null_yield);
	} else if ((t == 2) && (i % 2)) {
	  h->get_attrs().erase(key);
	  r = h->put_info(env->dpp, false, real_time(), null_yield);
	} else {
	  auto mine = one(key, v);
	  r = h->merge_and_store_attrs(env->dpp, mine, null_yield);
	}
	if (r < 0) {
	  ++failed;
	}
	auto now = handle();
	if (t == 0) {
	  lost += (now->versioned() != !(i % 2));
	} else if (t == 1) {
	  lost += (now->get_info().requester_pays != !(i % 2));
	} else if ((t == 2) && (i % 2)) {
	  lost += now->get_attrs().contains(key);
	} else {
	  auto it = now->get_attrs().find(key);
	  lost += (it == now->get_attrs().end()) || (it->second.to_str() != v);
	}
      }
    });
  }
  for (auto& th : threads) {
    th.join();
  }
  EXPECT_EQ(failed, 0);
  EXPECT_EQ(lost, 0) << "of " << (THREADS * ROUNDS) << " writes";
}

TEST_F(POSIXBucketTest, ObjectWrite)
{
  sf::path tp{bp / "root" / testname / testname};
  EXPECT_FALSE(sf::exists(tp));

  std::unique_ptr<rgw::sal::Object> object = bucket->get_object(rgw_obj_key(testname));
  EXPECT_NE(object.get(), nullptr);

  std::unique_ptr<rgw::sal::Writer> writer = driver->get_atomic_writer(
      env->dpp, null_yield, object.get(), acl_owner, nullptr, 0, testname,
      rgw::sal::no_authenticated_user);
  EXPECT_NE(writer.get(), nullptr);

  int ret = writer->prepare(null_yield);
  EXPECT_EQ(ret, 0);

  int ofs{0};
  std::string etag;
  for (int i = 0; i < 4; ++i) {
    bufferlist bl;
    encode(testname, bl);
    int len = bl.length();

    ret = writer->process(std::move(bl), ofs);
    EXPECT_EQ(ret, 0);

    ofs += len;
  }

  ret = writer->process({}, ofs);
  EXPECT_EQ(ret, 0);

  ceph::real_time mtime;
  Attrs attrs;
  bufferlist bl;
  encode(ATTR1, bl);
  attrs[ATTR1] = bl;
  req_context rctx{env->dpp, null_yield, nullptr};

  ret = writer->complete(ofs, etag, &mtime, real_time(), attrs, std::nullopt,
                         real_time(), nullptr, nullptr, nullptr, nullptr,
                         nullptr, rctx, 0);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(object->get_size(), ofs);

  bufferlist getbl = object->get_attrs()[ATTR1];
  EXPECT_EQ(bl, getbl);

  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_regular_file(tp));
}

/* A PUT over a side-loaded file replaces the inode.
 *
 * The premise behind dropping the mode narrowings.  File::write()
 * fchmod()ed to 0600 on every write call;  if a PUT wrote *into* a
 * file that was already there, that call was re-permissioning
 * somebody else's file and dropping it would change behaviour.  It
 * does not:  File::create() opens O_TMPFILE and the result is linked
 * over the name, so the published object is always an inode this
 * driver made and its mode comes from that create.
 *
 * The inode assertion is the one that distinguishes the two cases --
 * the mode alone comes out 0600 either way.
 *
 * umask is pinned because `openat` applies it:  a create of 0644
 * lands at 0600 under a umask of 077, which would make this pass for
 * the wrong reason.
 */
TEST_F(POSIXBucketTest, APutOverASideLoadedFileReplacesTheInode)
{
  const mode_t saved = ::umask(022);
  auto restore = make_scope_guard([saved] { ::umask(saved); });

  const sf::path p{bp / "root" / testname / "sideloaded.bin"};
  {
    std::ofstream f(p);
    f << "not ours";
  }
  ASSERT_EQ(::chmod(p.c_str(), 0644), 0);
  struct stat before{};
  ASSERT_EQ(::stat(p.c_str(), &before), 0);
  ASSERT_EQ(before.st_mode & 07777, 0644u) << "the side-load did not take";

  auto obj = bucket->get_object(rgw_obj_key("sideloaded.bin"));
  auto writer = driver->get_atomic_writer(env->dpp, null_yield, obj.get(),
					  acl_owner, nullptr, 0, testname,
					  rgw::sal::no_authenticated_user);
  ASSERT_NE(writer.get(), nullptr);
  ASSERT_EQ(writer->prepare(null_yield), 0);

  bufferlist bl;
  bl.append("ours");
  const uint64_t len = bl.length();
  ASSERT_EQ(writer->process(std::move(bl), 0), 0);
  ASSERT_EQ(writer->process({}, len), 0);

  ceph::real_time mtime;
  Attrs attrs;
  std::string etag;
  req_context rctx{env->dpp, null_yield, nullptr};
  ASSERT_EQ(writer->complete(len, etag, &mtime, real_time(), attrs,
			     std::nullopt, real_time(), nullptr, nullptr,
			     nullptr, nullptr, nullptr, rctx, 0), 0);

  struct stat after{};
  ASSERT_EQ(::stat(p.c_str(), &after), 0);
  EXPECT_NE(after.st_ino, before.st_ino)
      << "the PUT wrote into the side-loaded file rather than replacing "
	 "it;  the mode narrowing in the write path is therefore not "
	 "redundant and must not be removed";
  EXPECT_EQ(after.st_mode & 07777, 0600u);
}

class POSIXObjectTest : public POSIXBucketTest {
protected:
  std::unique_ptr<rgw::sal::Object> object;
  uint64_t write_size{0};
  bufferlist write_data;

public:
  POSIXObjectTest() {}

  void SetUp() {
    POSIXBucketTest::SetUp();
    object = write_object(testname);
  }

  std::unique_ptr<rgw::sal::Object> write_object(std::string objname) {
    std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(rgw_obj_key(objname));
    EXPECT_NE(obj.get(), nullptr);

    std::unique_ptr<rgw::sal::Writer> writer = driver->get_atomic_writer(
        env->dpp, null_yield, obj.get(), acl_owner, nullptr, 0, testname,
        rgw::sal::no_authenticated_user);
    EXPECT_NE(writer.get(), nullptr);

    int ret = writer->prepare(null_yield);
    EXPECT_EQ(ret, 0);

    std::string etag;
    for (int i = 0; i < 4; ++i) {
      bufferlist bl;
      encode(objname, bl);
      int len = bl.length();

      write_data.append(bl);

      ret = writer->process(std::move(bl), write_size);
      EXPECT_EQ(ret, 0);

      write_size += len;
    }

    ret = writer->process({}, write_size);
    EXPECT_EQ(ret, 0);

    ceph::real_time mtime;
    Attrs attrs;
    add_attr(attrs, ATTR1, ATTR1);
    req_context rctx{env->dpp, null_yield, nullptr};
    ret = writer->complete(write_size, etag, &mtime, real_time(), attrs,
                           std::nullopt, real_time(), nullptr, nullptr, nullptr,
                           nullptr, nullptr, rctx, 0);
    EXPECT_EQ(ret, 0);

    return obj;
  }

  void TearDown() { POSIXBucketTest::TearDown(); }
};

class Read_CB : public RGWGetDataCB
{
public:
  bufferlist *save_bl;
  explicit Read_CB(bufferlist *_bl) : save_bl(_bl) {}
  ~Read_CB() override {}

  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    save_bl->append(bl);
    return 0;
  }
};

TEST_F(POSIXObjectTest, BucketList)
{
  std::unique_ptr<rgw::sal::Object> obj1 = write_object(testname + "-1");
  EXPECT_NE(obj1.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj2 = write_object(testname + "-2");
  EXPECT_NE(obj2.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj3 = write_object(testname + "-3");
  EXPECT_NE(obj3.get(), nullptr);

  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;

  int ret = bucket->list(env->dpp, params, 128, results, null_yield);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(results.is_truncated, false);

  EXPECT_EQ(results.objs.size(), 4);

  rgw_obj_key key(results.objs[0].key);
  EXPECT_EQ(key, object->get_key());
  rgw_obj_key key1(results.objs[1].key);
  EXPECT_EQ(key1, obj1->get_key());
  rgw_obj_key key2(results.objs[2].key);
  EXPECT_EQ(key2, obj2->get_key());
  rgw_obj_key key3(results.objs[3].key);
  EXPECT_EQ(key3, obj3->get_key());
}

TEST_F(POSIXObjectTest, BucketListV)
{
  std::unique_ptr<rgw::sal::Object> obj1 = write_object(testname + "-1");
  EXPECT_NE(obj1.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj2 = write_object(testname + "-2");
  EXPECT_NE(obj2.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj3 = write_object(testname + "-3");
  EXPECT_NE(obj3.get(), nullptr);

  rgw::sal::Bucket::ListParams params;
  params.list_versions = true;
  rgw::sal::Bucket::ListResults results;

  int ret = bucket->list(env->dpp, params, 128, results, null_yield);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(results.is_truncated, false);

  EXPECT_EQ(results.objs.size(), 4);

  rgw_obj_key key(results.objs[0].key);
  EXPECT_EQ(key, object->get_key());
  rgw_obj_key key1(results.objs[1].key);
  EXPECT_EQ(key1, obj1->get_key());
  rgw_obj_key key2(results.objs[2].key);
  EXPECT_EQ(key2, obj2->get_key());
  rgw_obj_key key3(results.objs[3].key);
  EXPECT_EQ(key3, obj3->get_key());
}

/* Objects are deleted while the listing cache is filled:  what is gone is
 * passed over, as is what is no object, and the rest is all there. */
TEST_F(POSIXObjectTest, AFillPassesOverWhatIsGone)
{
  for (int i = 0; i < 40; ++i) {
    ASSERT_NE(write_object("k" + std::to_string(i)).get(), nullptr);
  }
  const sf::path dir{bp / "root" / testname};
  ASSERT_EQ(::mkfifo((dir / "a-pipe").c_str(), 0600), 0);
  auto* pb = static_cast<POSIXBucket*>(bucket.get());
  const auto fill = [&](const std::function<void(const std::string&)>& first) {
    std::set<std::string> names;
    int ret = pb->fill_cache(env->dpp, null_yield,
      [&](const DoutPrefixProvider*, rgw_bucket_dir_entry& e) {
	if (names.empty()) {
	  first(e.key.name);
	}
	names.insert(e.key.name);
	return 0;
      });
    EXPECT_EQ(ret, 0);
    return names;
  };
  EXPECT_EQ(fill([](const std::string&) {}).size(), 41u);

  /* the names were read by then */
  const auto left = fill([&](const std::string& first) {
    for (int i = 0; i < 40; i += 2) {
      const std::string name = "k" + std::to_string(i);
      if (name != first) {
	sf::remove(dir / name);
      }
    }
  });
  for (int i = 1; i < 40; i += 2) {
    EXPECT_TRUE(left.contains("k" + std::to_string(i))) << i;
  }
  EXPECT_LE(left.size(), 22u);

  /* an error of the walk itself is returned */
  EXPECT_EQ(pb->fill_cache(env->dpp, null_yield,
    [](const DoutPrefixProvider*, rgw_bucket_dir_entry&) {
      return -EIO;
    }), -EIO);
}

TEST_F(POSIXObjectTest, ObjectRead)
{
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op(object->get_read_op(rgw::sal::no_authenticated_user));

  int ret = read_op->prepare(null_yield, env->dpp);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(object->get_size(), write_size);

  bufferlist bl;
  Read_CB cb(&bl);
  ret = read_op->iterate(env->dpp, 0, write_size, &cb, null_yield);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(write_data, bl);
}

TEST_F(POSIXObjectTest, ObjectDelete)
{
  sf::path tp{bp / "root" / testname / testname};
  EXPECT_TRUE(sf::exists(tp));

  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = object->get_delete_op(rgw::sal::no_authenticated_user);
  int ret = del_op->delete_obj(env->dpp, null_yield, 0);
  EXPECT_EQ(ret, 0);

  EXPECT_FALSE(sf::exists(tp));
}

TEST_F(POSIXObjectTest, ObjectCopy)
{
  sf::path sp{bp / "root" / testname / testname};
  EXPECT_TRUE(sf::exists(sp));

  std::string dstname{testname + "-dst"};
  sf::path dp{bp / "root" / testname / dstname};

  std::unique_ptr<rgw::sal::Object> dstobj = bucket->get_object(rgw_obj_key(dstname));
  EXPECT_NE(dstobj.get(), nullptr);
  EXPECT_FALSE(sf::exists(dp));

  RGWEnv rgw_env;
  req_info info(env->cct.get(), &rgw_env);
  rgw_zone_id zone;
  rgw_placement_rule placement;
  ceph::real_time mtime;
  Attrs attrs;
  std::string tag;

  int ret = object->copy_object(acl_owner,
	   std::get<rgw_user>(owner),
	   rgw::sal::no_authenticated_user,
	   &info,
	   zone,
	   dstobj.get(),
	   bucket.get(),
	   bucket.get(),
	   placement,
	   &mtime,
	   &mtime,
	   nullptr,
	   nullptr,
	   false,
	   nullptr,
	   nullptr,
	   ATTRSMOD_NONE,
	   false,
	   attrs,
	   RGWObjCategory::Main,
	   0,
	   boost::none,
	   nullptr,
	   &tag, /* use req_id as tag */
	   &tag,
	   nullptr,
	   nullptr,
	   nullptr,
	   env->dpp,
	   null_yield);
  EXPECT_EQ(ret, 0);

  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::exists(dp));
}

TEST_F(POSIXObjectTest, ObjectAttrs)
{
  int ret = object->get_obj_attrs(null_yield, env->dpp);
  EXPECT_EQ(ret, 0);

  bufferlist origbl;
  encode(ATTR1, origbl);

  // POSIXDriver adds attributes ("POSIX-Object-Type")
  EXPECT_EQ(object->get_attrs().size(), 2);
  EXPECT_EQ(object->get_attrs()[ATTR1], origbl);
  EXPECT_TRUE(object->get_attrs().contains(ATTR_OBJECT_TYPE));

  std::string addattr{"AddAttrO"};
  bufferlist addbl;
  encode(addattr, addbl);

  ret = object->modify_obj_attrs(addattr.c_str(), addbl, null_yield, env->dpp,
				 rgw::sal::no_authenticated_user);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(object->get_attrs().size(), 3);
  EXPECT_EQ(object->get_attrs()[ATTR1], origbl);
  EXPECT_EQ(object->get_attrs()[addattr], addbl);
  EXPECT_TRUE(object->get_attrs().contains(ATTR_OBJECT_TYPE));

  ret = object->delete_obj_attrs(env->dpp, ATTR1.c_str(), null_yield,
				 rgw::sal::no_authenticated_user);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(object->get_attrs().size(), 2);
  EXPECT_EQ(object->get_attrs()[addattr], addbl);
  EXPECT_TRUE(object->get_attrs().contains(ATTR_OBJECT_TYPE));
}

/* Attribute values are read into a 4 KiB buffer, and one that does not
 * fit is read again at its own size.  An empty value, a short one and
 * one longer than the buffer all read back as they were written. */
TEST_F(POSIXObjectTest, ObjectAttrsOfEveryLengthReadBack)
{
  const std::string empty{"EmptyAttr"}, longer{"LongAttr"};
  bufferlist emptybl, longbl;
  longbl.append(std::string(6000, 'v'));

  int ret = object->modify_obj_attrs(longer.c_str(), longbl, null_yield,
                                     env->dpp, rgw::sal::no_authenticated_user);
  if (ret == -ENOSPC || ret == -E2BIG) {
    GTEST_SKIP() << "the filesystem holds no 6000-byte attribute value "
                    "(ext4 caps them at one block);  run from XFS";
  }
  ASSERT_EQ(ret, 0);
  ASSERT_EQ(object->modify_obj_attrs(empty.c_str(), emptybl, null_yield,
                                     env->dpp, rgw::sal::no_authenticated_user),
            0);

  std::unique_ptr<rgw::sal::Object> fresh =
      bucket->get_object(rgw_obj_key(testname));
  ASSERT_EQ(fresh->get_obj_attrs(null_yield, env->dpp), 0);

  bufferlist origbl;
  encode(ATTR1, origbl);
  EXPECT_EQ(fresh->get_attrs()[ATTR1], origbl);
  ASSERT_TRUE(fresh->get_attrs().contains(longer));
  EXPECT_EQ(fresh->get_attrs()[longer], longbl);
  ASSERT_TRUE(fresh->get_attrs().contains(empty));
  EXPECT_EQ(fresh->get_attrs()[empty].length(), 0u);
}

/* A PUT builds its listing entry from the attributes it has just written
 * (FSEnt::fill_cache_from()), not from reading them back:  the entry is
 * the one a read of the file gives. */
TEST_F(POSIXObjectTest, AListingEntryFromTheWrittenAttributesIsTheOneReadGives)
{
  auto* pobj = static_cast<POSIXObject*>(object.get());
  bufferlist etag;
  etag.append("\"0123456789abcdef\"");
  ASSERT_EQ(pobj->modify_obj_attrs(RGW_ATTR_ETAG, etag, null_yield, env->dpp,
                                   rgw::sal::no_authenticated_user), 0);
  ASSERT_EQ(pobj->get_obj_attrs(null_yield, env->dpp), 0);
  posix::FSEnt* ent = pobj->get_fsent();
  ASSERT_NE(ent, nullptr);

  rgw_bucket_dir_entry read_bde, held_bde;
  ASSERT_EQ(ent->fill_cache(env->dpp, null_yield,
              [&](const DoutPrefixProvider*, rgw_bucket_dir_entry& e) {
                read_bde = e;
                return 0;
              }, posix::FSEnt::FLAG_NONE), 0);
  Attrs held = pobj->get_attrs();
  ASSERT_EQ(ent->fill_cache_from(env->dpp, null_yield,
              [&](const DoutPrefixProvider*, rgw_bucket_dir_entry& e) {
                held_bde = e;
                return 0;
              }, posix::FSEnt::FLAG_NONE, held), 0);

  ASSERT_EQ(read_bde.meta.etag, etag.to_str());
  EXPECT_EQ(held_bde.key, read_bde.key);
  EXPECT_EQ(held_bde.meta.etag, read_bde.meta.etag);
  EXPECT_EQ(held_bde.meta.owner, read_bde.meta.owner);
  EXPECT_EQ(held_bde.meta.owner_display_name, read_bde.meta.owner_display_name);
  EXPECT_EQ(held_bde.meta.size, read_bde.meta.size);
  EXPECT_EQ(held_bde.meta.mtime, read_bde.meta.mtime);
}

/* A read op takes the attributes an earlier one on the same handle read.
 * get_obj_attrs() adds what it reads to the handle's set, so a read shows
 * as a key it adds:  one another handle writes in between does not appear
 * on this handle, a fresh handle sees it, and after a write through this
 * handle the next read op reads the file and picks it up. */
TEST_F(POSIXObjectTest, AReadOpTakesTheAttributesAnEarlierOneRead)
{
  const auto prepare = [](rgw::sal::Object* o) {
    std::unique_ptr<rgw::sal::Object::ReadOp> rop(
        o->get_read_op(rgw::sal::no_authenticated_user));
    return rop->prepare(null_yield, env->dpp);
  };
  const auto add_through = [&](const std::string& name) {
    std::unique_ptr<rgw::sal::Object> other =
        bucket->get_object(rgw_obj_key(testname));
    ASSERT_EQ(other->get_obj_attrs(null_yield, env->dpp), 0);
    bufferlist bl;
    encode(name, bl);
    ASSERT_EQ(other->modify_obj_attrs(name.c_str(), bl, null_yield, env->dpp,
                                      rgw::sal::no_authenticated_user), 0);
  };
  const std::string between{"AddedBetweenReadOps"}, after{"AddedAfterAWrite"};

  /* as a PUT leaves it:  a read op on an object with no etag generates
   * its attributes, which writes them and reads them again */
  bufferlist etag;
  etag.append("\"0123456789abcdef\"");
  ASSERT_EQ(object->modify_obj_attrs(RGW_ATTR_ETAG, etag, null_yield, env->dpp,
                                     rgw::sal::no_authenticated_user), 0);

  ASSERT_EQ(prepare(object.get()), 0);
  ASSERT_TRUE(object->get_attrs().contains(ATTR1));
  ASSERT_NO_FATAL_FAILURE(add_through(between));

  ASSERT_EQ(prepare(object.get()), 0);
  EXPECT_FALSE(object->get_attrs().contains(between))
      << "a second read op read the attributes again";

  std::unique_ptr<rgw::sal::Object> fresh =
      bucket->get_object(rgw_obj_key(testname));
  ASSERT_EQ(prepare(fresh.get()), 0);
  EXPECT_TRUE(fresh->get_attrs().contains(between));

  bufferlist bl;
  encode(std::string("mine"), bl);
  ASSERT_EQ(object->modify_obj_attrs("AddedThroughTheHandle", bl, null_yield,
                                     env->dpp, rgw::sal::no_authenticated_user),
            0);
  ASSERT_NO_FATAL_FAILURE(add_through(after));
  ASSERT_EQ(prepare(object.get()), 0);
  EXPECT_TRUE(object->get_attrs().contains(after))
      << "a read op after a write through the handle took the old set";
}

/* A temporary file's attributes are written without the OFD lock or a
 * snapshot of old ones the first time, since nothing else can reach it
 * and it has none;  a second write before it is linked still takes the
 * snapshot, and removes what that write leaves out. */
TEST_F(POSIXBucketTest, ATempFilesSecondAttributeWriteRemovesWhatItDropped)
{
  auto* dir = static_cast<POSIXBucket*>(bucket.get())->get_dir();
  ASSERT_EQ(dir->open(env->dpp), 0);
  posix::File file(testname, dir, env->cct.get());
  posix::FSEnt& ent = file;
  ASSERT_EQ(ent.create(env->dpp, nullptr, /*temp_file=*/true), 0);

  Attrs both, one;
  add_attr(both, "kept", "kept");
  add_attr(both, "dropped", "dropped");
  add_attr(one, "kept", "kept");
  ASSERT_EQ(ent.write_attrs(env->dpp, null_yield, both, nullptr), 0);
  ASSERT_EQ(ent.write_attrs(env->dpp, null_yield, one, nullptr), 0);
  ASSERT_EQ(ent.link_temp_file(env->dpp, null_yield, "." + testname + ".tmp"), 0);

  Attrs read;
  ASSERT_EQ(ent.read_attrs(env->dpp, null_yield, read), 0);
  EXPECT_TRUE(read.contains("kept"));
  EXPECT_FALSE(read.contains("dropped"))
      << "the second write did not remove what it left out";
}

TEST_F(POSIXObjectTest, ReopenByNameAfterClosingTempRemovesStaleAttrs)
{
  auto* dir = static_cast<POSIXBucket*>(bucket.get())->get_dir();
  posix::File file(testname, dir, env->cct.get());
  ASSERT_EQ(file.create(env->dpp, nullptr, /*temp_file=*/true), 0);
  ASSERT_EQ(file.close(), 0);

  // write_attrs reopens the named object created by the fixture with ATTR1.
  Attrs replacement;
  ASSERT_EQ(file.write_attrs(env->dpp, null_yield, replacement, nullptr), 0);
  Attrs read;
  ASSERT_EQ(file.read_attrs(env->dpp, null_yield, read), 0);
  EXPECT_FALSE(read.contains(ATTR1));
}

/* A bucket load takes the directory's attributes from the cache while the
 * directory is the one they were read from, and reads them again once one
 * of them changes. */
TEST_F(POSIXBucketTest, ABucketLoadReusesItsAttributesUntilTheyChange)
{
  auto& cache = driver->get_bucket_attr_cache();
  cache.settle_ms = 0;
  const auto load = [&]() {
    std::unique_ptr<rgw::sal::Bucket> b;
    EXPECT_EQ(driver->load_bucket(env->dpp, rgw_bucket(std::string(), testname),
                                  &b, null_yield), 0);
    return b;
  };
  /* ctime settles against a coarse clock:  let it pass the creation's */
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  load();
  const auto hits = cache.hits.load();
  auto b = load();
  ASSERT_NE(b.get(), nullptr);
  EXPECT_EQ(cache.hits.load(), hits + 1)
      << "a second load read the directory's attributes again";

  const std::string meta = std::string(RGW_ATTR_META_PREFIX) + "cachetest";
  Attrs add;
  add[meta].append("v1");
  ASSERT_EQ(b->merge_and_store_attrs(env->dpp, add, null_yield), 0);
  auto after = load();
  ASSERT_NE(after.get(), nullptr);
  ASSERT_TRUE(after->get_attrs().contains(meta))
      << "a load after the change took the cached attributes";
  EXPECT_EQ(after->get_attrs()[meta].to_str(), "v1");
  cache.settle_ms = 2000;
}

/* The I/O settings are read on a change, not on every call. */
TEST(POSIXIOConfTest, AChangedSettingIsSeen)
{
  ConfigProxy& conf = env->cct->_conf;
  POSIXIOConf ioc(conf);
  const auto chunk = conf.get_val<Option::size_t>("rgw_posix_read_chunk_size");
  const auto policy = conf.get_val<std::string>("rgw_posix_sync_policy");
  EXPECT_EQ(ioc.read_chunk_size.load(), static_cast<int64_t>(chunk));

  /* one at a time:  any tracked change refreshes every value */
  conf.set_val_or_die("rgw_posix_read_chunk_size", std::to_string(chunk + 4096));
  conf.apply_changes(nullptr);
  EXPECT_EQ(ioc.read_chunk_size.load(), static_cast<int64_t>(chunk + 4096));
  conf.set_val_or_die("rgw_posix_sync_policy", "always");
  conf.apply_changes(nullptr);
  EXPECT_EQ(ioc.sync_policy.load(), rgw::posix::SyncPolicy::ALWAYS);

  conf.set_val_or_die("rgw_posix_read_chunk_size", std::to_string(chunk));
  conf.set_val_or_die("rgw_posix_sync_policy", policy);
  conf.apply_changes(nullptr);
}

TEST_F(POSIXBucketTest, MultipartUpload)
{
  std::string upload_id = "c0ffee";
  std::unique_ptr<rgw::sal::MultipartUpload> upload = bucket->get_multipart_upload(testname, rgw::sal::no_authenticated_user, upload_id);

  EXPECT_NE(upload.get(), nullptr);
  EXPECT_EQ(upload->get_meta(), testname + "." + upload_id);
  EXPECT_EQ(upload->get_key(), testname);
  EXPECT_EQ(upload->get_upload_id(), upload_id);
}

TEST_F(POSIXBucketTest, MPUploadCreate)
{
  std::string upload_id = "c0ffee";
  std::string mpname{".multipart_" + testname + "." + upload_id};
  sf::path tp{bp / "root" / testname / mpname};
  EXPECT_FALSE(sf::exists(tp));

  std::unique_ptr<rgw::sal::MultipartUpload> upload = bucket->get_multipart_upload(testname, rgw::sal::no_authenticated_user, upload_id);
  EXPECT_NE(upload.get(), nullptr);

  rgw_placement_rule placement;
  Attrs attrs;
  add_attr(attrs, ATTR1, ATTR1);
  int ret = upload->init(env->dpp, null_yield, acl_owner, placement, attrs);
  EXPECT_EQ(ret, 0);

  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));
}

class POSIXMPObjectTest : public POSIXBucketTest {
protected:
  std::unique_ptr<rgw::sal::MultipartUpload> def_upload;
  std::string mpname;
  bufferlist write_data;

public:
  POSIXMPObjectTest() {}

  void SetUp() {
    def_upload = get_upload("c0ffee");
  }

  std::unique_ptr<rgw::sal::MultipartUpload> get_upload(std::string upload_id) {
    POSIXBucketTest::SetUp();
    mpname = ".multipart_" + testname + "." + upload_id;

    std::unique_ptr<rgw::sal::MultipartUpload> upload =
      bucket->get_multipart_upload(testname, rgw::sal::no_authenticated_user, upload_id);
    EXPECT_NE(upload.get(), nullptr);

    rgw_placement_rule placement;
    Attrs attrs;
    add_attr(attrs, ATTR1, ATTR1);
    int ret = upload->init(env->dpp, null_yield, acl_owner, placement, attrs);
    EXPECT_EQ(ret, 0);

    return upload;
  }

  void TearDown() {
    POSIXBucketTest::TearDown();
  }

  int write_part(rgw::sal::MultipartUpload* upload, int part_num) {
    std::unique_ptr<rgw::sal::Writer> writer;
    rgw_placement_rule placement;
    std::string part_name = "part-" + fmt::format("{:0>5}", part_num);
    ACLOwner owner{bucket->get_owner()};

    writer = upload->get_writer(env->dpp, null_yield, nullptr, owner,
                                &placement, part_num, part_name,
                                rgw::sal::no_authenticated_user);
    EXPECT_NE(writer.get(), nullptr);

    int ret = writer->prepare(null_yield);
    EXPECT_EQ(ret, 0);

    int ofs{0};
    for (int i = 0; i < 4; ++i) {
      bufferlist bl;
      encode(testname + part_name, bl);
      int len = bl.length();

      write_data.append(bl);

      ret = writer->process(std::move(bl), ofs);
      EXPECT_EQ(ret, 0);

      ofs += len;
    }

    ret = writer->process({}, ofs);
    EXPECT_EQ(ret, 0);

    ceph::real_time mtime;
    Attrs attrs;
    bufferlist bl;
    encode(ATTR1, bl);
    attrs[ATTR1] = bl;
    req_context rctx{env->dpp, null_yield, nullptr};

    ret = writer->complete(ofs, part_name, &mtime, real_time(), attrs,
                           std::nullopt, real_time(), nullptr, nullptr, nullptr,
                           nullptr, nullptr, rctx, 0);
    EXPECT_EQ(ret, 0);

    return ofs;
  }
  uint64_t create_MPObj(rgw::sal::MultipartUpload* upload, std::string name) {
    std::map<int, std::string> parts;
    int part_count{4};
    uint64_t write_size{0};

    for (int i = 1; i <= part_count; ++i) {
      write_size += write_part(upload, i);
      parts[i] = "part-" + fmt::format("{:0>5}", i);
    }

    std::list<rgw_obj_index_key> remove_objs;
    bool compressed = false;
    RGWCompressionInfo cs_info;
    std::unique_ptr<Object> mp_obj = bucket->get_object(rgw_obj_key(name));
    off_t ofs{0};
    uint64_t accounted_size{0};
    std::string tag;
    rgw::sal::MultipartUpload::prefix_map_t processed_prefixes;
    ACLOwner owner;
    owner.id = bucket->get_owner();

    int ret = upload->complete(env->dpp, null_yield, get_pointer(env->cct), parts,
                               remove_objs, accounted_size, compressed, cs_info,
                               ofs, tag, owner, 0, mp_obj.get(), processed_prefixes);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(write_size, ofs);
    EXPECT_EQ(write_size, accounted_size);

    for (int i = 1; i <= part_count; ++i) {
      std::string part_name = "part-" + fmt::format("{:0>5}", i);
      sf::path tp{bp / "root" / testname / name / part_name};
      EXPECT_TRUE(sf::exists(tp));
      EXPECT_TRUE(sf::is_regular_file(tp));
    }

    return write_size;
  }
};

TEST_F(POSIXMPObjectTest, MPUploadWrite)
{
  std::unique_ptr<rgw::sal::Writer> writer;
  rgw_placement_rule placement;

  writer = def_upload->get_writer(env->dpp, null_yield, nullptr, acl_owner,
                              &placement, 1, "00001",
                              rgw::sal::no_authenticated_user);
  EXPECT_NE(writer.get(), nullptr);

  int ret = writer->prepare(null_yield);
  EXPECT_EQ(ret, 0);

  int ofs{0};
  std::string etag{"part-00001"};
  for (int i = 0; i < 4; ++i) {
    bufferlist bl;
    encode(testname, bl);
    int len = bl.length();

    ret = writer->process(std::move(bl), ofs);
    EXPECT_EQ(ret, 0);

    ofs += len;
  }

  ret = writer->process({}, ofs);
  EXPECT_EQ(ret, 0);

  ceph::real_time mtime;
  Attrs attrs;
  bufferlist bl;
  encode(ATTR1, bl);
  attrs[ATTR1] = bl;
  req_context rctx{env->dpp, null_yield, nullptr};

  ret = writer->complete(ofs, etag, &mtime, real_time(), attrs, std::nullopt,
                         real_time(), nullptr, nullptr, nullptr, nullptr,
                         nullptr, rctx, 0);
  EXPECT_EQ(ret, 0);

  sf::path tp{bp / "root" / testname / mpname / "part-00001" };
  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_regular_file(tp));
}

TEST_F(POSIXMPObjectTest, MPUploadComplete)
{
  create_MPObj(def_upload.get(), testname);
}

TEST_F(POSIXMPObjectTest, MPUploadRead)
{
  uint64_t write_size = create_MPObj(def_upload.get(), testname);

  std::unique_ptr<Object> mp_obj = bucket->get_object(rgw_obj_key(testname));
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op(mp_obj->get_read_op(rgw::sal::no_authenticated_user));

  int ret = read_op->prepare(null_yield, env->dpp);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(mp_obj->get_size(), write_size);

  bufferlist bl;
  Read_CB cb(&bl);
  ret = read_op->iterate(env->dpp, 0, write_size, &cb, null_yield);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(write_data, bl);
}

TEST_F(POSIXMPObjectTest, MPUploadCopy)
{
  create_MPObj(def_upload.get(), testname);

  sf::path sp{bp / "root" / testname / testname};
  std::string dstname{testname + "-dst"};
  sf::path dp{bp / "root" / testname / dstname};

  std::unique_ptr<Object> object = bucket->get_object(rgw_obj_key(testname));
  EXPECT_NE(object.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> dstobj = bucket->get_object(rgw_obj_key(dstname));
  EXPECT_NE(dstobj.get(), nullptr);
  EXPECT_FALSE(sf::exists(dp));

  RGWEnv rgw_env;
  req_info info(env->cct.get(), &rgw_env);
  rgw_zone_id zone;
  rgw_placement_rule placement;
  ceph::real_time mtime;
  Attrs attrs;
  std::string tag;

  int ret = object->copy_object(acl_owner,
	   std::get<rgw_user>(owner),
	   rgw::sal::no_authenticated_user,
	   &info,
	   zone,
	   dstobj.get(),
	   bucket.get(),
	   bucket.get(),
	   placement,
	   &mtime,
	   &mtime,
	   nullptr,
	   nullptr,
	   false,
	   nullptr,
	   nullptr,
	   ATTRSMOD_NONE,
	   false,
	   attrs,
	   RGWObjCategory::Main,
	   0,
	   boost::none,
	   nullptr,
	   &tag, /* use req_id as tag */
	   &tag,
	   nullptr,
	   nullptr,
	   nullptr,
	   env->dpp,
	   null_yield);
  EXPECT_EQ(ret, 0);

  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::exists(dp));
}

TEST_F(POSIXMPObjectTest, BucketList)
{
  std::unique_ptr<rgw::sal::MultipartUpload> up1 = get_upload("c0ffee-1");
  create_MPObj(up1.get(), testname + "-1");
  std::unique_ptr<Object> obj1 = bucket->get_object(rgw_obj_key(testname + "-1"));
  EXPECT_NE(obj1.get(), nullptr);
  std::unique_ptr<rgw::sal::MultipartUpload> up2 = get_upload("c0ffee-2");
  create_MPObj(up2.get(), testname + "-2");
  std::unique_ptr<Object> obj2 = bucket->get_object(rgw_obj_key(testname + "-2"));
  EXPECT_NE(obj2.get(), nullptr);
  std::unique_ptr<rgw::sal::MultipartUpload> up3 = get_upload("c0ffee-3");
  create_MPObj(up3.get(), testname + "-3");
  std::unique_ptr<Object> obj3 = bucket->get_object(rgw_obj_key(testname + "-3"));
  EXPECT_NE(obj3.get(), nullptr);

  rgw::sal::Bucket::ListParams params;
  params.list_versions = true;
  rgw::sal::Bucket::ListResults results;

  int ret = bucket->list(env->dpp, params, 128, results, null_yield);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(results.is_truncated, false);

  EXPECT_EQ(results.objs.size(), 3);

  for (auto ent : results.objs) {
    printf("%s\n", ent.key.to_string().c_str());
  }

  rgw_obj_key key1(results.objs[0].key);
  EXPECT_EQ(key1, obj1->get_key());
  rgw_obj_key key2(results.objs[1].key);
  EXPECT_EQ(key2, obj2->get_key());
  rgw_obj_key key3(results.objs[2].key);
  EXPECT_EQ(key3, obj3->get_key());
}

TEST_F(POSIXBucketTest, VersionedObjectWrite)
{
  bucket->get_info().flags |= BUCKET_VERSIONED;
  sf::path tp{bp / "root" / testname / testname};
  EXPECT_FALSE(sf::exists(tp));

  std::unique_ptr<rgw::sal::Object> object = bucket->get_object(rgw_obj_key(testname));
  EXPECT_NE(object.get(), nullptr);

  object->gen_rand_obj_instance_name();
  std::string inst_id = object->get_instance();

  std::unique_ptr<rgw::sal::Writer> writer = driver->get_atomic_writer(
      env->dpp, null_yield, object.get(), acl_owner, nullptr, 0, testname,
      rgw::sal::no_authenticated_user);
  EXPECT_NE(writer.get(), nullptr);

  int ret = writer->prepare(null_yield);
  EXPECT_EQ(ret, 0);

  int ofs{0};
  std::string etag;
  for (int i = 0; i < 4; ++i) {
    bufferlist bl;
    encode(testname, bl);
    int len = bl.length();

    ret = writer->process(std::move(bl), ofs);
    EXPECT_EQ(ret, 0);

    ofs += len;
  }

  ret = writer->process({}, ofs);
  EXPECT_EQ(ret, 0);

  ceph::real_time mtime;
  Attrs attrs;
  bufferlist bl;
  encode(ATTR1, bl);
  attrs[ATTR1] = bl;
  req_context rctx{env->dpp, null_yield, nullptr};

  ret = writer->complete(ofs, etag, &mtime, real_time(), attrs, std::nullopt,
                         real_time(), nullptr, nullptr, nullptr, nullptr,
                         nullptr, rctx, 0);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(object->get_size(), ofs);

  bufferlist getbl = object->get_attrs()[ATTR1];
  EXPECT_EQ(bl, getbl);

  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  POSIXObject* px_obj = static_cast<POSIXObject *>(object.get());
  ret = px_obj->stat(env->dpp);
  posix::VersionedDirectory *vdir = static_cast<posix::VersionedDirectory*>(px_obj->get_fsent());

  std::string ver_id = vdir->get_cur_version();
  std::string vfname{"_%3A" + ver_id + "_" + testname};
  sf::path op{tp / vfname};
  EXPECT_TRUE(sf::exists(op));
  EXPECT_TRUE(sf::is_regular_file(op));

  sf::path curver{tp / testname};
  EXPECT_TRUE(sf::exists(curver));
  EXPECT_TRUE(sf::is_symlink(curver));
  EXPECT_EQ(sf::read_symlink(curver), vfname);

  std::unique_ptr<rgw::sal::Object> obj2 = bucket->get_object(rgw_obj_key(testname));
  EXPECT_NE(obj2.get(), nullptr);

  obj2->gen_rand_obj_instance_name();
  inst_id = obj2->get_instance();

  writer.reset();
  writer = driver->get_atomic_writer(env->dpp, null_yield, obj2.get(), acl_owner, nullptr,
				     0, testname,
				     rgw::sal::no_authenticated_user);
  EXPECT_NE(writer.get(), nullptr);

  ret = writer->prepare(null_yield);
  EXPECT_EQ(ret, 0);

  std::string obj2_content{testname + "ver2"};
  ofs = 0;
  for (int i = 0; i < 4; ++i) {
    bufferlist bl;
    encode(obj2_content, bl);
    int len = bl.length();

    ret = writer->process(std::move(bl), ofs);
    EXPECT_EQ(ret, 0);

    ofs += len;
  }

  ret = writer->process({}, ofs);
  EXPECT_EQ(ret, 0);

  bl.clear();
  encode(ATTR1, bl);
  attrs[ATTR1] = bl;

  ret = writer->complete(ofs, etag, &mtime, real_time(), attrs, std::nullopt,
                         real_time(), nullptr, nullptr, nullptr, nullptr,
                         nullptr, rctx, 0);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(obj2->get_size(), ofs);

  getbl = obj2->get_attrs()[ATTR1];
  EXPECT_EQ(bl, getbl);

  EXPECT_TRUE(sf::exists(tp));
  EXPECT_TRUE(sf::is_directory(tp));

  px_obj = static_cast<POSIXObject *>(obj2.get());
  ret = px_obj->stat(env->dpp);
  posix::VersionedDirectory *vdir2 = static_cast<posix::VersionedDirectory*>(px_obj->get_fsent());
  ver_id = vdir2->get_cur_version();

  vfname = "_%3A" + ver_id + "_" + testname;
  sf::path o2p{tp / vfname};
  EXPECT_TRUE(sf::exists(o2p));
  EXPECT_TRUE(sf::is_regular_file(o2p));

  EXPECT_TRUE(sf::exists(curver));
  EXPECT_TRUE(sf::is_symlink(curver));
  EXPECT_EQ(sf::read_symlink(curver), vfname);

  std::unique_ptr<rgw::sal::Object> robj = bucket->get_object(rgw_obj_key(testname));
  EXPECT_NE(robj.get(), nullptr);

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op(robj->get_read_op(rgw::sal::no_authenticated_user));
  ret = read_op->prepare(null_yield, env->dpp);
  EXPECT_EQ(ret, 0);
  EXPECT_EQ(robj->get_key().instance, ver_id);
}

class POSIXVerObjectTest : public POSIXBucketTest {
protected:
  uint64_t write_size{0};
  bufferlist write_data;

public:
  POSIXVerObjectTest() {}

  void SetUp() {
    POSIXBucketTest::SetUp();

    bucket->get_info().flags |= BUCKET_VERSIONED;
  }

  std::unique_ptr<rgw::sal::Object>  write_version(std::string objname) {
    std::unique_ptr<rgw::sal::Object> object = bucket->get_object(rgw_obj_key(objname));
    EXPECT_NE(object.get(), nullptr);
    object->gen_rand_obj_instance_name();

    std::unique_ptr<rgw::sal::Writer> writer = driver->get_atomic_writer(
        env->dpp, null_yield, object.get(), acl_owner, nullptr, 0, testname,
        rgw::sal::no_authenticated_user);
    EXPECT_NE(writer.get(), nullptr);

    int ret = writer->prepare(null_yield);
    EXPECT_EQ(ret, 0);

    std::string etag;
    for (int i = 0; i < 4; ++i) {
      bufferlist bl;
      encode(objname, bl);
      int len = bl.length();

      write_data.claim_append(bl);

      ret = writer->process(std::move(bl), write_size);
      EXPECT_EQ(ret, 0);

      write_size += len;
    }

    ret = writer->process({}, write_size);
    EXPECT_EQ(ret, 0);

    ceph::real_time mtime;
    Attrs attrs;
    add_attr(attrs, ATTR1, ATTR1);
    req_context rctx{env->dpp, null_yield, nullptr};
    ret = writer->complete(write_size, etag, &mtime, real_time(), attrs,
                           std::nullopt, real_time(), nullptr, nullptr, nullptr,
                           nullptr, nullptr, rctx, 0);
    EXPECT_EQ(ret, 0);

    return object;
  }

  void TearDown() { POSIXBucketTest::TearDown(); }
};

TEST_F(POSIXVerObjectTest, url_encode)
{
  std::string objname = testname + "&foo";
  std::string encname = url_encode(objname, true);
  sf::path sp{bp / "root" / testname / encname};
  std::unique_ptr<rgw::sal::Object> obj1v1 = write_version(objname);
  EXPECT_NE(obj1v1.get(), nullptr);
  std::string obj1v1_inst = obj1v1->get_instance();

  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::is_directory(sp));

  std::string vfname1{"_%3A" + obj1v1_inst + "_" + encname};
  sf::path op1{sp / vfname1};
  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
}


TEST_F(POSIXVerObjectTest, BucketListV)
{
  std::unique_ptr<rgw::sal::Object> obj1v1 = write_version(testname + "-1");
  EXPECT_NE(obj1v1.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj1v2 = write_version(testname + "-1");
  EXPECT_NE(obj1v2.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj2v1 = write_version(testname + "-2");
  EXPECT_NE(obj2v1.get(), nullptr);
  std::unique_ptr<rgw::sal::Object> obj2v2 = write_version(testname + "-2");
  EXPECT_NE(obj2v2.get(), nullptr);

  rgw::sal::Bucket::ListParams params;
  params.list_versions = true;
  rgw::sal::Bucket::ListResults results;

  int ret = bucket->list(env->dpp, params, 128, results, null_yield);
  EXPECT_EQ(ret, 0);

  EXPECT_EQ(results.is_truncated, false);

  EXPECT_EQ(results.objs.size(), 4);

  for (auto ent : results.objs) {
    printf("%s\n", ent.key.to_string().c_str());
  }

  rgw_obj_key key1(results.objs[0].key);
  EXPECT_EQ(key1, obj1v2->get_key());
  rgw_obj_key key2(results.objs[1].key);
  EXPECT_EQ(key2, obj1v1->get_key());

  rgw_obj_key key4(results.objs[2].key);
  EXPECT_EQ(key4, obj2v2->get_key());
  rgw_obj_key key5(results.objs[3].key);
  EXPECT_EQ(key5, obj2v1->get_key());
}


/* A listing a page at a time, as a client pages it:  each page's marker is
 * the last row or common prefix of the page before, and a listing of
 * versions gives back "null" for one without a version.  Sorted, so a row
 * or prefix listed twice shows. */
static void walk_pages(rgw::sal::Bucket* bucket, const DoutPrefixProvider* dpp,
		       bool versions, const std::string& prefix,
		       const std::string& delim, int max,
		       std::vector<std::string>& rows)
{
  rgw::sal::Bucket::ListParams params;
  params.list_versions = versions;
  params.delim = delim;
  for (int page = 0; page < 1000; ++page) {
    params.prefix = prefix;
    rgw::sal::Bucket::ListResults results;
    ASSERT_EQ(bucket->list(dpp, params, max, results, null_yield), 0);
    for (const auto& e : results.objs) {
      const rgw_obj_key key{e.key};
      rows.push_back(key.name + " [" + key.instance + "]");
    }
    for (const auto& [common, unused] : results.common_prefixes) {
      rows.push_back(common + " (prefix)");
    }
    if (!results.is_truncated) {
      std::sort(rows.begin(), rows.end());
      return;
    }
    ASSERT_FALSE(results.objs.empty() && results.common_prefixes.empty());
    params.marker = results.next_marker;
    if (versions && params.marker.instance.empty()) {
      params.marker.instance = "null";
    }
  }
  FAIL() << "the listing has no last page";
}

/* A page starts at the row after its marker:  the pages are the listing
 * taken whole, for versions and for objects, with and without a delimiter
 * and a prefix. */
TEST_F(POSIXVerObjectTest, PagedListingsGiveEachRowAndPrefixOnce)
{
  for (int round = 0; round < 2; ++round) {
    for (const char* key : {"a", "p/a/1", "p/a/2", "p/b/1", "p/c/1", "p/d",
			    "p/e/1", "p/f", "q/1", "r"}) {
      ASSERT_NE(write_version(key).get(), nullptr);
    }
  }
  for (const bool versions : {true, false}) {
    for (const char* delim : {"", "/"}) {
      for (const char* prefix : {"", "p/"}) {
	std::vector<std::string> whole;
	ASSERT_NO_FATAL_FAILURE(walk_pages(bucket.get(), env->dpp, versions,
					   prefix, delim, 1000, whole));
	const size_t per = versions ? 2 : 1;
	const size_t expected = !*delim ? (*prefix ? 7 : 10) * per
	  : (*prefix ? 2 * per + 4 : 2 * per + 2);
	ASSERT_EQ(whole.size(), expected)
	  << "versions=" << versions << " delim='" << delim << "' prefix='"
	  << prefix << "'";
	for (const int max : {1, 2, 3, 4, 5, 7, 9, 20}) {
	  SCOPED_TRACE("versions=" + std::to_string(versions) + " delim='" +
		       delim + "' prefix='" + prefix + "', " +
		       std::to_string(max) + " rows a page");
	  std::vector<std::string> paged;
	  ASSERT_NO_FATAL_FAILURE(walk_pages(bucket.get(), env->dpp, versions,
					     prefix, delim, max, paged));
	  EXPECT_EQ(paged, whole);
	}
      }
    }
  }
}

/* As AFillPassesOverWhatIsGone, of an object's versions. */
TEST_F(POSIXVerObjectTest, AFillPassesOverVersionsThatAreGone)
{
  for (int i = 0; i < 12; ++i) {
    ASSERT_NE(write_version("k").get(), nullptr);
  }
  ASSERT_NE(write_version("other").get(), nullptr);
  const sf::path dir{bp / "root" / testname / "k"};
  ASSERT_TRUE(sf::is_directory(dir));
  std::set<std::string> removed;
  std::set<std::string> rows;
  bool k_seen = false;
  ASSERT_EQ(static_cast<POSIXBucket*>(bucket.get())->fill_cache(
    env->dpp, null_yield,
    [&](const DoutPrefixProvider*, rgw_bucket_dir_entry& e) {
      rows.insert(e.key.name + " " + e.key.instance);
      if ((e.key.name == "k") && !std::exchange(k_seen, true)) {
	/* all but this one, and the link to the current one */
	for (const auto& f : sf::directory_iterator(dir)) {
	  const std::string name = f.path().filename();
	  if (!f.is_symlink() &&
	      (name.find(e.key.instance) == std::string::npos)) {
	    removed.insert(name);
	  }
	}
	for (const auto& name : removed) {
	  sf::remove(dir / name);
	}
      }
      return 0;
    }), 0);
  EXPECT_EQ(removed.size(), 11u);
  EXPECT_EQ(rows.size(), 2u);
  EXPECT_EQ(std::ranges::count_if(rows, [](const auto& r) {
    return r.starts_with("other ");
  }), 1);
}

TEST_F(POSIXVerObjectTest, DeleteCurVersion)
{
  std::string srcname{testname + "-1"};
  std::unique_ptr<rgw::sal::Object> obj1v1 = write_version(srcname);
  EXPECT_NE(obj1v1.get(), nullptr);
  std::string obj1v1_inst = obj1v1->get_instance();
  std::unique_ptr<rgw::sal::Object> obj1v2 = write_version(srcname);
  EXPECT_NE(obj1v2.get(), nullptr);
  std::string obj1v2_inst = obj1v2->get_instance();
  std::unique_ptr<rgw::sal::Object> obj1v3 = write_version(srcname);
  EXPECT_NE(obj1v3.get(), nullptr);
  std::string obj1v3_inst = obj1v3->get_instance();
  sf::path sp{bp / "root" / testname / srcname};
  std::unique_ptr<rgw::sal::Object> delobj = bucket->get_object(rgw_obj_key(srcname));
  EXPECT_NE(delobj.get(), nullptr);
  EXPECT_TRUE(sf::exists(sp));
  sf::path ops{sp / srcname};

  std::string vfname1{"_%3A" + obj1v1_inst + "_" + srcname};
  sf::path op1{sp / vfname1};
  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
  std::string vfname2{"_%3A" + obj1v2_inst + "_" + srcname};
  sf::path op2{sp / vfname2};
  EXPECT_TRUE(sf::exists(op2));
  EXPECT_TRUE(sf::is_regular_file(op2));
  std::string vfname3{"_%3A" + obj1v3_inst + "_" + srcname};
  sf::path op3{sp / vfname3};
  EXPECT_TRUE(sf::exists(op3));
  EXPECT_TRUE(sf::is_regular_file(op3));
  EXPECT_TRUE(sf::exists(ops));
  EXPECT_TRUE(sf::is_symlink(ops));
  EXPECT_EQ(sf::read_symlink(ops), vfname3);


  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = delobj->get_delete_op(rgw::sal::no_authenticated_user);
  int ret = del_op->delete_obj(env->dpp, null_yield, 0);
  EXPECT_EQ(ret, 0);
  std::string delobj_inst = delobj->get_instance();
  std::string dfname{"_%3A" + delobj_inst + "_" + srcname};

  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
  EXPECT_TRUE(sf::exists(op2));
  EXPECT_TRUE(sf::is_regular_file(op2));
  EXPECT_TRUE(sf::exists(op3));
  EXPECT_TRUE(sf::is_regular_file(op3));
  // a temporary 0 byte file exists to represent a delete marker
  EXPECT_TRUE(sf::exists(ops));
  EXPECT_TRUE(sf::is_symlink(ops));
  /* Need to find a way to get the correct version */
  //EXPECT_EQ(sf::read_symlink(ops), dfname);

}

TEST_F(POSIXVerObjectTest, DeleteOldVersion)
{
  std::string srcname{testname + "-1"};
  std::unique_ptr<rgw::sal::Object> obj1v1 = write_version(srcname);
  EXPECT_NE(obj1v1.get(), nullptr);
  std::string obj1v1_inst = obj1v1->get_instance();
  std::unique_ptr<rgw::sal::Object> obj1v2 = write_version(srcname);
  EXPECT_NE(obj1v2.get(), nullptr);
  std::string obj1v2_inst = obj1v2->get_instance();
  std::unique_ptr<rgw::sal::Object> obj1v3 = write_version(srcname);
  EXPECT_NE(obj1v3.get(), nullptr);
  std::string obj1v3_inst = obj1v3->get_instance();
  sf::path sp{bp / "root" / testname / srcname};
  std::unique_ptr<rgw::sal::Object> delobj = bucket->get_object(rgw_obj_key(srcname, obj1v2_inst));
  EXPECT_NE(delobj.get(), nullptr);
  EXPECT_TRUE(sf::exists(sp));
  sf::path ops{sp / srcname};

  std::string vfname1{"_%3A" + obj1v1_inst + "_" + srcname};
  sf::path op1{sp / vfname1};
  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
  std::string vfname2{"_%3A" + obj1v2_inst + "_" + srcname};
  sf::path op2{sp / vfname2};
  EXPECT_TRUE(sf::exists(op2));
  EXPECT_TRUE(sf::is_regular_file(op2));
  std::string vfname3{"_%3A" + obj1v3_inst + "_" + srcname};
  sf::path op3{sp / vfname3};
  EXPECT_TRUE(sf::exists(op3));
  EXPECT_TRUE(sf::is_regular_file(op3));
  EXPECT_TRUE(sf::exists(ops));
  EXPECT_TRUE(sf::is_symlink(ops));
  EXPECT_EQ(sf::read_symlink(ops), vfname3);


  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = delobj->get_delete_op(rgw::sal::no_authenticated_user);
  int ret = del_op->delete_obj(env->dpp, null_yield, 0);
  EXPECT_EQ(ret, 0);

  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
  EXPECT_FALSE(sf::exists(op2));
  EXPECT_TRUE(sf::exists(op3));
  EXPECT_TRUE(sf::is_regular_file(op3));
  EXPECT_TRUE(sf::exists(ops));
  EXPECT_TRUE(sf::is_symlink(ops));
  EXPECT_EQ(sf::read_symlink(ops), vfname3);

}

TEST_F(POSIXVerObjectTest, ObjectCopy)
{
  std::string srcname{testname + "-1"};
  std::unique_ptr<rgw::sal::Object> obj1v1 = write_version(srcname);
  EXPECT_NE(obj1v1.get(), nullptr);
  std::string obj1v1_inst = obj1v1->get_instance();
  std::unique_ptr<rgw::sal::Object> obj1v2 = write_version(srcname);
  EXPECT_NE(obj1v2.get(), nullptr);
  std::string obj1v2_inst = obj1v2->get_instance();
  sf::path sp{bp / "root" / testname / srcname};
  std::unique_ptr<rgw::sal::Object> srcobj = bucket->get_object(rgw_obj_key(srcname));
  EXPECT_NE(srcobj.get(), nullptr);
  EXPECT_TRUE(sf::exists(sp));


  std::string dstname{testname + "-dst"};
  sf::path dp{bp / "root" / testname / dstname};

  std::unique_ptr<rgw::sal::Object> dstobj = bucket->get_object(rgw_obj_key(dstname));
  EXPECT_NE(dstobj.get(), nullptr);
  EXPECT_FALSE(sf::exists(dp));

  RGWEnv rgw_env;
  req_info info(env->cct.get(), &rgw_env);
  rgw_zone_id zone;
  rgw_placement_rule placement;
  ceph::real_time mtime;
  Attrs attrs;
  std::string tag;

  int ret = srcobj->copy_object(acl_owner,
	   std::get<rgw_user>(owner),
	   rgw::sal::no_authenticated_user,
	   &info,
	   zone,
	   dstobj.get(),
	   bucket.get(),
	   bucket.get(),
	   placement,
	   &mtime,
	   &mtime,
	   nullptr,
	   nullptr,
	   false,
	   nullptr,
	   nullptr,
	   ATTRSMOD_NONE,
	   false,
	   attrs,
	   RGWObjCategory::Main,
	   0,
	   boost::none,
	   nullptr,
	   &tag, /* use req_id as tag */
	   &tag,
	   nullptr,
	   nullptr,
	   nullptr,
	   env->dpp,
	   null_yield);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::exists(dp));

  std::string vfname1{"_%3A" + dstobj->get_instance() + "_" + dstname};
  sf::path op1{dp / vfname1};
  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
  sf::path ops{dp / dstname};
  EXPECT_TRUE(sf::exists(ops));
  EXPECT_TRUE(sf::is_symlink(ops));
  EXPECT_EQ(sf::read_symlink(ops), vfname1);
}

TEST_F(POSIXVerObjectTest, CopyVersion)
{
  std::string srcname{testname + "-1"};
  std::unique_ptr<rgw::sal::Object> obj1v1 = write_version(srcname);
  EXPECT_NE(obj1v1.get(), nullptr);
  std::string obj1v1_inst = obj1v1->get_instance();
  std::unique_ptr<rgw::sal::Object> obj1v2 = write_version(srcname);
  EXPECT_NE(obj1v2.get(), nullptr);
  std::string obj1v2_inst = obj1v2->get_instance();
  std::string vsrcname{"_%3A" + obj1v1_inst + "_" + srcname};
  sf::path sp{bp / "root" / testname / srcname / vsrcname};
  std::unique_ptr<rgw::sal::Object> srcobj = bucket->get_object(rgw_obj_key(srcname, obj1v1_inst));
  EXPECT_NE(srcobj.get(), nullptr);
  EXPECT_TRUE(sf::exists(sp));


  std::string dstname{testname + "-dst"};
  sf::path dp{bp / "root" / testname / dstname};

  std::unique_ptr<rgw::sal::Object> dstobj = bucket->get_object(rgw_obj_key(dstname));
  EXPECT_NE(dstobj.get(), nullptr);
  EXPECT_FALSE(sf::exists(dp));

  RGWEnv rgw_env;
  req_info info(env->cct.get(), &rgw_env);
  rgw_zone_id zone;
  rgw_placement_rule placement;
  ceph::real_time mtime;
  Attrs attrs;
  std::string tag;

  int ret = srcobj->copy_object(acl_owner,
	   std::get<rgw_user>(owner),
	   rgw::sal::no_authenticated_user,
	   &info,
	   zone,
	   dstobj.get(),
	   bucket.get(),
	   bucket.get(),
	   placement,
	   &mtime,
	   &mtime,
	   nullptr,
	   nullptr,
	   false,
	   nullptr,
	   nullptr,
	   ATTRSMOD_NONE,
	   false,
	   attrs,
	   RGWObjCategory::Main,
	   0,
	   boost::none,
	   nullptr,
	   &tag, /* use req_id as tag */
	   &tag,
	   nullptr,
	   nullptr,
	   nullptr,
	   env->dpp,
	   null_yield);
  EXPECT_EQ(ret, 0);
  EXPECT_TRUE(sf::exists(sp));
  EXPECT_TRUE(sf::exists(dp));

  std::string vfname1{"_%3A" + obj1v1_inst + "_" + dstname};
  sf::path op1{dp / vfname1};
  EXPECT_TRUE(sf::exists(op1));
  EXPECT_TRUE(sf::is_regular_file(op1));
  std::string vfname2{"_%3A" + obj1v2_inst + "_" + dstname};
  sf::path op2{dp / vfname2};
  EXPECT_FALSE(sf::exists(op2));
  sf::path ops{dp / dstname};
  EXPECT_TRUE(sf::exists(ops));
  EXPECT_TRUE(sf::is_symlink(ops));
  EXPECT_EQ(sf::read_symlink(ops), vfname1);
}

/* Versions of one key written and deleted all at once:  no write or delete
 * fails, and every version whose write succeeded is there until its own
 * delete. */
class POSIXVersionsAtOnceTest : public POSIXVerObjectTest {
protected:
  std::mutex m;
  std::map<std::string, int> failed;
  std::atomic<int> writes{0}, lost{0};
  const std::string key{"key"};

  void count(const char* what, int r) {
    std::lock_guard l(m);
    ++failed[fmt::format("{} {}", what, r)];
  }

  std::unique_ptr<rgw::sal::Bucket> open_bucket() {
    std::unique_ptr<rgw::sal::Bucket> b;
    EXPECT_EQ(driver->load_bucket(env->dpp, rgw_bucket{"", testname}, &b,
				  null_yield), 0);
    b->get_info().flags |= BUCKET_VERSIONED;
    return b;
  }

  /* the version written, or none */
  std::string put(rgw::sal::Bucket* b) {
    ++writes;
    auto obj = b->get_object(rgw_obj_key(key));
    obj->gen_rand_obj_instance_name();
    auto writer = driver->get_atomic_writer(env->dpp, null_yield, obj.get(),
					    acl_owner, nullptr, 0, "put",
					    rgw::sal::no_authenticated_user);
    int r = writer->prepare(null_yield);
    if (r < 0) {
      count("prepare", r);
      return {};
    }
    bufferlist bl;
    bl.append("body");
    if ((r = writer->process(std::move(bl), 0)) < 0 ||
	(r = writer->process({}, 4)) < 0) {
      count("process", r);
      return {};
    }
    Attrs attrs;
    add_attr(attrs, ATTR1, ATTR1);
    add_attr(attrs, RGW_ATTR_ETAG, "etag");
    add_attr(attrs, RGW_ATTR_ACL, "");
    ceph::real_time mtime;
    std::string etag;
    req_context rctx{env->dpp, null_yield, nullptr};
    r = writer->complete(4, etag, &mtime, real_time(), attrs, std::nullopt,
			 real_time(), nullptr, nullptr, nullptr, nullptr,
			 nullptr, rctx, 0);
    if (r < 0) {
      count("complete", r);
      return {};
    }
    return obj->get_instance();
  }

  bool there(const std::string& version) {
    return sf::exists(bp / "root" / testname / key /
		      ("_%3A" + version + "_" + key));
  }

  void del(rgw::sal::Bucket* b, const std::string& version) {
    lost += !there(version);
    auto obj = b->get_object(rgw_obj_key(key, version));
    auto op = obj->get_delete_op(rgw::sal::no_authenticated_user);
    if (const int r = op->delete_obj(env->dpp, null_yield, 0); r < 0) {
      count("delete", r);
    }
  }

  /* the versions listed are those on disk */
  void expect_listed() {
    std::set<std::string> listed, on_disk;
    auto b = open_bucket();
    rgw::sal::Bucket::ListParams params;
    params.list_versions = true;
    rgw::sal::Bucket::ListResults results;
    ASSERT_EQ(b->list(env->dpp, params, 100000, results, null_yield), 0);
    for (const auto& e : results.objs) {
      listed.insert("_%3A" + e.key.instance + "_" + key);
    }
    const auto dir = bp / "root" / testname / key;
    if (sf::exists(dir)) {
      for (const auto& e : sf::directory_iterator(dir)) {
	if (!e.is_symlink()) {
	  on_disk.insert(e.path().filename());
	}
      }
    }
    std::vector<std::string> gone, unlisted;
    std::set_difference(listed.begin(), listed.end(), on_disk.begin(),
			on_disk.end(), std::back_inserter(gone));
    std::set_difference(on_disk.begin(), on_disk.end(), listed.begin(),
			listed.end(), std::back_inserter(unlisted));
    EXPECT_EQ(gone.size(), 0u) << "listed, and not on disk";
    EXPECT_EQ(unlisted.size(), 0u) << "on disk, and not listed, of "
				   << on_disk.size();
  }

  void run(int writers, bool own_deletes, int deleters) {
    const auto until = std::chrono::steady_clock::now() +
      std::chrono::seconds(2);
    std::mutex qm;
    std::vector<std::string> q;
    std::vector<std::thread> threads;
    for (int w = 0; w < writers; ++w) {
      threads.emplace_back([&] {
	auto b = open_bucket();
	while (std::chrono::steady_clock::now() < until) {
	  const auto v = put(b.get());
	  if (v.empty()) {
	    continue;
	  }
	  if (own_deletes) {
	    del(b.get(), v);
	  } else {
	    std::lock_guard l(qm);
	    q.push_back(v);
	  }
	}
      });
    }
    for (int d = 0; d < deleters; ++d) {
      threads.emplace_back([&] {
	auto b = open_bucket();
	while (std::chrono::steady_clock::now() < until) {
	  std::vector<std::string> now;
	  {
	    std::lock_guard l(qm);
	    now.swap(q);
	  }
	  for (const auto& v : now) {
	    del(b.get(), v);
	  }
	}
      });
    }
    for (auto& t : threads) {
      t.join();
    }
    for (const auto& v : q) {
      lost += !there(v);
    }
    EXPECT_GT(writes, 0);
    EXPECT_EQ(lost, 0) << "of " << writes << " versions were gone";
    expect_listed();
    for (const auto& [what, n] : failed) {
      ADD_FAILURE() << n << " failed:  " << what << ", of " << writes
		    << " writes";
    }
  }
};

TEST_F(POSIXVersionsAtOnceTest, WritersOnly)
{
  run(4, false, 0);
}

TEST_F(POSIXVersionsAtOnceTest, AWriterBesideADeleter)
{
  run(1, false, 1);
}

TEST_F(POSIXVersionsAtOnceTest, WritersThatDeleteTheirOwn)
{
  run(4, true, 0);
}

TEST_F(POSIXVersionsAtOnceTest, AReaderAlwaysFindsAVersion)
{
  auto kept = open_bucket();
  ASSERT_FALSE(put(kept.get()).empty());
  std::atomic<bool> stop{false};
  std::atomic<int> reads{0};
  std::thread reader([&] {
    auto b = open_bucket();
    while (!stop) {
      auto obj = b->get_object(rgw_obj_key(key));
      auto op = obj->get_read_op(rgw::sal::no_authenticated_user);
      ++reads;
      if (const int r = op->prepare(null_yield, env->dpp); r < 0) {
	count("read", r);
      }
    }
  });
  std::thread timer([&] {
    std::this_thread::sleep_for(std::chrono::seconds(2));
    stop = true;
  });
  run(2, true, 0);
  timer.join();
  reader.join();
  EXPECT_GT(reads, 0);
  for (const auto& [what, n] : failed) {
    ADD_FAILURE() << n << " failed:  " << what << ", of " << reads << " reads";
  }
}

TEST_F(POSIXVersionsAtOnceTest, CompletionsThatDeleteTheirOwn)
{
  std::atomic<int> uploads{0};
  const auto until = std::chrono::steady_clock::now() +
    std::chrono::seconds(2);
  std::vector<std::thread> threads;
  for (int w = 0; w < 4; ++w) {
    threads.emplace_back([&] {
      auto b = open_bucket();
      while (std::chrono::steady_clock::now() < until) {
	++writes;
	auto upload = b->get_multipart_upload(
	  key, rgw::sal::no_authenticated_user,
	  fmt::format("c0ffee{}", uploads.fetch_add(1)));
	rgw_placement_rule placement;
	Attrs attrs;
	int r = upload->init(env->dpp, null_yield, acl_owner, placement, attrs);
	if (r < 0) {
	  count("init", r);
	  continue;
	}
	auto writer = upload->get_writer(env->dpp, null_yield, nullptr,
					 acl_owner, &placement, 1, "part",
					 rgw::sal::no_authenticated_user);
	bufferlist bl;
	bl.append(std::string(64, 'x'));
	ceph::real_time mtime;
	req_context rctx{env->dpp, null_yield, nullptr};
	const std::string etag{"part-00001"};
	if ((r = writer->prepare(null_yield)) < 0 ||
	    (r = writer->process(std::move(bl), 0)) < 0 ||
	    (r = writer->process({}, 64)) < 0 ||
	    (r = writer->complete(64, etag, &mtime, real_time(), attrs,
				  std::nullopt, real_time(), nullptr, nullptr,
				  nullptr, nullptr, nullptr, rctx, 0)) < 0) {
	  count("part", r);
	  continue;
	}
	std::map<int, std::string> parts{{1, etag}};
	std::list<rgw_obj_index_key> remove_objs;
	bool compressed = false;
	RGWCompressionInfo cs_info;
	auto obj = b->get_object(rgw_obj_key(key));
	off_t ofs{0};
	uint64_t accounted{0};
	std::string tag;
	ACLOwner own = acl_owner;
	rgw::sal::MultipartUpload::prefix_map_t processed;
	r = upload->complete(env->dpp, null_yield, get_pointer(env->cct), parts,
			     remove_objs, accounted, compressed, cs_info, ofs,
			     tag, own, 0, obj.get(), processed);
	if (r < 0) {
	  count("completion", r);
	  continue;
	}
	del(b.get(), obj->get_instance());
      }
    });
  }
  for (auto& t : threads) {
    t.join();
  }
  EXPECT_EQ(lost, 0) << "of " << writes << " versions were gone";
  for (const auto& [what, n] : failed) {
    ADD_FAILURE() << n << " failed:  " << what << ", of " << writes;
  }
}

TEST_F(POSIXVersionsAtOnceTest, TheNewestVersionLeftIsCurrent)
{
  auto b = open_bucket();
  std::vector<std::string> versions;
  const auto write = [&](int n) {
    for (int i = 0; i < n; ++i) {
      versions.push_back(put(b.get()));
      std::this_thread::sleep_for(std::chrono::milliseconds(3));
    }
  };
  write(60);
  /* leaves room among the old for the new */
  for (int i = 0; i < 20; ++i) {
    del(b.get(), versions[i * 2]);
    versions[i * 2].clear();
  }
  std::erase(versions, std::string{});
  write(20);
  int wrong = 0;
  const auto total = versions.size();
  while (versions.size() > 1) {
    del(b.get(), versions.back());
    versions.pop_back();
    wrong += sf::read_symlink(bp / "root" / testname / key / key) !=
      sf::path("_%3A" + versions.back() + "_" + key);
  }
  EXPECT_EQ(wrong, 0) << "of " << total << " versions left another current";
}

class POSIXVerMPObjectTest : public POSIXVerObjectTest {
protected:
  std::unique_ptr<rgw::sal::MultipartUpload> upload;
  std::string upload_id = "c0ffee";
  std::string mpname;
  uint64_t write_size{0};
  bufferlist write_data;

public:
  POSIXVerMPObjectTest() {}

  void SetUp() {
    POSIXVerObjectTest::SetUp();
    mpname = ".multipart_" + testname + "." + upload_id;

    upload = bucket->get_multipart_upload(testname, rgw::sal::no_authenticated_user, upload_id);
    EXPECT_NE(upload.get(), nullptr);

    rgw_placement_rule placement;
    Attrs attrs;
    add_attr(attrs, ATTR1, ATTR1);
    int ret = upload->init(env->dpp, null_yield, acl_owner, placement, attrs);
    EXPECT_EQ(ret, 0);
  }

  void TearDown() {
    POSIXVerObjectTest::TearDown();
  }

  int write_part(int part_num) {
    std::unique_ptr<rgw::sal::Writer> writer;
    rgw_placement_rule placement;
    std::string part_name = "part-" + fmt::format("{:0>5}", part_num);

    writer = upload->get_writer(env->dpp, null_yield, nullptr, acl_owner,
                                &placement, part_num, part_name,
                                rgw::sal::no_authenticated_user);
    EXPECT_NE(writer.get(), nullptr);

    int ret = writer->prepare(null_yield);
    EXPECT_EQ(ret, 0);

    int ofs{0};
    for (int i = 0; i < 4; ++i) {
      bufferlist bl;
      encode(testname + part_name, bl);
      int len = bl.length();

      write_data.append(bl);

      ret = writer->process(std::move(bl), ofs);
      EXPECT_EQ(ret, 0);

      ofs += len;
    }

    ret = writer->process({}, ofs);
    EXPECT_EQ(ret, 0);

    ceph::real_time mtime;
    Attrs attrs;
    bufferlist bl;
    encode(ATTR1, bl);
    attrs[ATTR1] = bl;
    req_context rctx{env->dpp, null_yield, nullptr};

    ret = writer->complete(ofs, part_name, &mtime, real_time(), attrs,
                           std::nullopt, real_time(), nullptr, nullptr, nullptr,
                           nullptr, nullptr, rctx, 0);
    EXPECT_EQ(ret, 0);

    return ofs;
  }
  void create_MPObj(std::string objname) {
    std::map<int, std::string> parts;
    int part_count{4};

    for (int i = 1; i <= part_count; ++i) {
      write_size += write_part(i);
      parts[i] = "part-" + fmt::format("{:0>5}", i);
    }

    std::list<rgw_obj_index_key> remove_objs;
    bool compressed = false;
    RGWCompressionInfo cs_info;
    std::unique_ptr<Object> mp_obj = bucket->get_object(rgw_obj_key(objname));
    off_t ofs{0};
    uint64_t accounted_size{0};
    std::string tag;
    rgw::sal::MultipartUpload::prefix_map_t processed_prefixes;
    ACLOwner owner;
    owner.id = bucket->get_owner();
    mp_obj->gen_rand_obj_instance_name();

    int ret = upload->complete(env->dpp, null_yield, get_pointer(env->cct), parts,
                               remove_objs, accounted_size, compressed, cs_info,
                               ofs, tag, owner, 0, mp_obj.get(), processed_prefixes);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(write_size, ofs);
    EXPECT_EQ(write_size, accounted_size);

    std::string inst_id = mp_obj->get_instance();
    rgw_obj_key key;
    auto posix_mp_obj = static_cast<POSIXObject*>(mp_obj.get());
    posix::FSEnt *fs = posix_mp_obj->get_fsent();
    std::string vfname{"_%3A" + fs->get_cur_version() + "_" + objname};
    sf::path op{bp / "root" / testname / objname / vfname };
    EXPECT_TRUE(sf::exists(op));
    EXPECT_TRUE(sf::is_directory(op));

    for (int i = 1; i <= part_count; ++i) {
      std::string part_name = "part-" + fmt::format("{:0>5}", i);
      sf::path pp{bp / "root" / testname / objname / vfname / part_name};
      EXPECT_TRUE(sf::exists(pp));
      EXPECT_TRUE(sf::is_regular_file(pp));
    }

    std::unique_ptr<Object> object = bucket->get_object(rgw_obj_key(objname));
    std::unique_ptr<rgw::sal::Object::ReadOp> read_op(object->get_read_op(rgw::sal::no_authenticated_user));

    ret = read_op->prepare(null_yield, env->dpp);
    EXPECT_EQ(ret, 0);

    std::string getver = object->get_instance();
    EXPECT_EQ(inst_id, getver);

    posix::ObjectType type{posix::ObjectType::VERSIONED};
    ret = posix::decode_attr(object->get_attrs(), ATTR_OBJECT_TYPE.c_str(), type);
    EXPECT_EQ(type.type, posix::ObjectType::VERSIONED);

    std::unique_ptr<Object> vobj = bucket->get_object(rgw_obj_key(objname, inst_id));
    std::unique_ptr<rgw::sal::Object::ReadOp> vread_op(vobj->get_read_op(rgw::sal::no_authenticated_user));

    ret = vread_op->prepare(null_yield, env->dpp);
    EXPECT_EQ(ret, 0);

    ret = posix::decode_attr(vobj->get_attrs(), ATTR_OBJECT_TYPE.c_str(), type);
    EXPECT_EQ(type.type, posix::ObjectType::VERSIONED);

    sf::path ops{bp / "root" / testname / objname / objname};
    EXPECT_TRUE(sf::exists(ops));
    EXPECT_TRUE(sf::is_symlink(ops));
    EXPECT_EQ(sf::read_symlink(ops), vfname);
  }
};

TEST_F(POSIXVerMPObjectTest, MPUploadComplete)
{
  create_MPObj(testname + "MPVER");
}


/* An evicted part's record reaches the disk.
 *
 * Under writeback, eviction is the only thing that writes a part's
 * xattr, so nothing else persists it.  The callback did the write
 * relative to `root_fd`, a member that was declared and never
 * assigned and whose only reader this was, so every stabilize opened
 * its staging directory relative to an uninitialized descriptor and
 * returned having written nothing.  The suite could not see it:  no
 * test forced an eviction and then looked.
 *
 * {1,1,1,8}, so the second upload below evicts the first.
 */
class POSIXEvictingMPTest : public POSIXBucketTest {
public:
  std::array<uint64_t, 4> mp_cache_sizes() const override {
    return {1, 1, 1, 8};
  }
};

TEST_F(POSIXEvictingMPTest, AnEvictedPartRecordReachesTheDisk)
{
  const std::string upload_id = "c0ffee";
  const std::string staging = ".multipart_" + testname + "." + upload_id;

  std::unique_ptr<rgw::sal::MultipartUpload> upload =
    bucket->get_multipart_upload(testname, rgw::sal::no_authenticated_user, upload_id);
  ASSERT_NE(upload.get(), nullptr);

  rgw_placement_rule placement;
  Attrs attrs;
  ASSERT_EQ(upload->init(env->dpp, null_yield, acl_owner, placement, attrs), 0);

  {
    std::unique_ptr<rgw::sal::Writer> writer =
      upload->get_writer(env->dpp, null_yield, nullptr, acl_owner, &placement,
			 1, "part-00001",
			 rgw::sal::no_authenticated_user);
    ASSERT_NE(writer.get(), nullptr);
    ASSERT_EQ(writer->prepare(null_yield), 0);
    bufferlist bl;
    bl.append(std::string(64, 'a'));
    ASSERT_EQ(writer->process(std::move(bl), 0), 0);
    ASSERT_EQ(writer->process(bufferlist(), 64), 0);
    ceph::real_time mtime;
    Attrs pattrs;
    req_context rctx{env->dpp, null_yield, nullptr};
    ASSERT_EQ(writer->complete(64, "etag", &mtime, real_time(), pattrs,
			       std::nullopt, real_time(), nullptr, nullptr,
			       nullptr, nullptr, nullptr, rctx, 0), 0);
  }

  /* a second upload, which evicts the first from a one-entry cache */
  {
    const std::string other_id = "decaf0";
    std::unique_ptr<rgw::sal::MultipartUpload> other =
      bucket->get_multipart_upload(testname + "-other", rgw::sal::no_authenticated_user, other_id);
    ASSERT_NE(other.get(), nullptr);
    ASSERT_EQ(other->init(env->dpp, null_yield, acl_owner, placement,
			  attrs), 0);
    std::unique_ptr<rgw::sal::Writer> writer =
      other->get_writer(env->dpp, null_yield, nullptr, acl_owner, &placement,
			1, "part-00001",
			rgw::sal::no_authenticated_user);
    ASSERT_NE(writer.get(), nullptr);
    ASSERT_EQ(writer->prepare(null_yield), 0);
    bufferlist bl;
    bl.append(std::string(64, 'z'));
    ASSERT_EQ(writer->process(std::move(bl), 0), 0);
    ASSERT_EQ(writer->process(bufferlist(), 64), 0);
    ceph::real_time mtime;
    Attrs pattrs;
    req_context rctx{env->dpp, null_yield, nullptr};
    ASSERT_EQ(writer->complete(64, "etag", &mtime, real_time(), pattrs,
			       std::nullopt, real_time(), nullptr, nullptr,
			       nullptr, nullptr, nullptr, rctx, 0), 0);
  }

  const sf::path part{bp / "root" / testname / staging / "part-00001"};
  ASSERT_TRUE(sf::exists(part)) << part;

  /* the record itself, which is what eviction was supposed to write */
  char buf[8192];
  ssize_t len = ::listxattr(part.c_str(), buf, sizeof(buf));
  ASSERT_GT(len, 0) << part << " carries no attributes at all";
  std::set<std::string> names;
  for (const char* q = buf; q < buf + len; q += strlen(q) + 1) {
    names.insert(q);
  }
  EXPECT_TRUE(names.contains(std::string("user.rgw.") + RGW_POSIX_ATTR_MPUPLOAD))
      << "the evicted part's record was not written";
}


int main(int argc, char *argv[]) {
  ::testing::InitGoogleTest(&argc, argv);

  env = new Environment();
  ::testing::AddGlobalTestEnvironment(env);

  return RUN_ALL_TESTS();
}

TEST_F(POSIXMPObjectTest, MPUploadWithDots)
{
  std::string objname = "host.example.com";
  std::unique_ptr<rgw::sal::MultipartUpload> upload = bucket->get_multipart_upload(objname, rgw::sal::no_authenticated_user, std::nullopt);

  ASSERT_NE(upload.get(), nullptr);
  EXPECT_EQ(upload->get_key(), objname);

  rgw_placement_rule placement;
  Attrs attrs;
  int ret = upload->init(env->dpp, null_yield, acl_owner, placement, attrs);
  ASSERT_EQ(ret, 0);

  std::string upload_id = upload->get_upload_id();
  ASSERT_FALSE(upload_id.empty());
  EXPECT_NE(upload_id, "com");
  EXPECT_EQ(upload_id.substr(0, 2), "2~");
}
