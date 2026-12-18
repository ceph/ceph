// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 * Copyright (C) 2023 IBM Corporation
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "gtest/gtest.h"
#include "common/ceph_argparse.h"
#include "include/buffer.h"
#include "include/stringify.h"
#include "include/cephfs/libcephfs.h"
#include "include/fs_types.h"
#include "include/rados/librados.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <dirent.h>
#include <sys/uio.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "json_spirit/json_spirit.h"

#include "include/fs_types.h"

#include "client/FSCrypt.h"
#include "fscrypt_conf.h"

#ifdef __linux__
#include <limits.h>
#include <sys/xattr.h>
#endif

#include "test.h"

using namespace std;

rados_t cluster;
#if defined(__linux__)
static string fscrypt_dir;

static char fscrypt_key[32];


int do_fscrypt_mount(struct ceph_mount_info *cmount, const char *root)
{
  int r;

  if (fscrypt_dir.empty()) {
    r = ceph_mount(cmount, root);
  } else {
    string new_root = fscrypt_dir;

    if (root) {
      new_root += root;
    }

    r = ceph_mount(cmount, new_root.c_str());
  }
  if (r < 0) {
    std::clog << __func__ << "() ceph_mount r=" << r << std::endl;
    return r;
  }

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 0);
  if (r < 0) {
    std::clog << __func__ << "() ceph_mount add_fscrypt_key r=" << r << std::endl;
    return r;
  }

  return 0;
}

string get_unique_dir_name()
{
  pid_t mypid = getpid();
  return string("ceph_test_libcephfs_fscrypt.") + stringify(mypid) + "." + stringify(rand());
}

void generate_remove_key_arg(char *keyid, fscrypt_remove_key_arg* arg){
  fscrypt_key_specifier key_spec;
  key_spec.type = FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER;
  key_spec.__reserved = 0;
  memcpy(key_spec.u.identifier, keyid, FSCRYPT_KEY_IDENTIFIER_SIZE);
  arg->removal_status_flags = 0;
  arg->key_spec = key_spec;
}

void populate_policy(char *keyid, struct fscrypt_policy_v2* policy) {
  memset(policy, 0, sizeof(struct fscrypt_policy_v2));
  policy->version = 2;
  policy->contents_encryption_mode = FSCRYPT_MODE_AES_256_XTS;
  policy->filenames_encryption_mode = FSCRYPT_MODE_AES_256_CTS;
  policy->flags = FSCRYPT_POLICY_FLAGS_PAD_32;
  memcpy(policy->master_key_identifier, keyid, FSCRYPT_KEY_IDENTIFIER_SIZE);
}

// Per-op waiter for ceph_ll_nonblocking_*
struct NbWait {
  std::mutex mtx;
  std::condition_variable cv;
  bool done = false;
  int64_t result = 0;

  void reset()
  {
    done = false;
    result = 0;
  }

  int64_t wait()
  {
    std::unique_lock lock(mtx);
    cv.wait(lock, [this] { return done; });
    return result;
  }

  bool wait_for(std::chrono::milliseconds timeout)
  {
    std::unique_lock lock(mtx);
    return cv.wait_for(lock, timeout, [this] { return done; });
  }
};

static void nb_io_cb(struct ceph_ll_io_info *io_info)
{
  auto* w = static_cast<NbWait*>(io_info->priv);
  std::lock_guard lock(w->mtx);
  w->result = io_info->result;
  w->done = true;
  w->cv.notify_one();
}

// client_oc false — ObjectCacher would hide the classic RMW race (tracker 84260).
static void fscrypt_mount_no_oc(struct ceph_mount_info** cmount)
{
  ASSERT_EQ(0, ceph_create(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(*cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(*cmount, NULL));
  ASSERT_EQ(0, ceph_conf_set(*cmount, "client_oc", "false"));
  ASSERT_EQ(0, do_fscrypt_mount(*cmount, NULL));
}

int init_mount(struct ceph_mount_info** cmount){
  int r = ceph_create(cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_create() r=" << r << std::endl;
    return r;
  }

  r = ceph_conf_read_file(*cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_conf_read_file() r=" << r << std::endl;
    return r;
  }

  r = ceph_conf_parse_env(*cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_parse_env() r=" << r << std::endl;
    return r;
  }

  r = ceph_mount(*cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_mount() r=" << r << std::endl;
    return r;
  }
  return 0;
}

int fscrypt_encrypt(const string& dir_path)
{
  struct ceph_mount_info *cmount;
  int r = ceph_create(&cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_create() r=" << r << std::endl;
    return r;
  }

  r = ceph_conf_read_file(cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_conf_read_file() r=" << r << std::endl;
    return r;
  }

  r = ceph_conf_parse_env(cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_parse_env() r=" << r << std::endl;
    return r;
  }

  r = ceph_mount(cmount, NULL);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_mount() r=" << r << std::endl;
    return r;
  }

  Inode *dir, *root;
  struct ceph_statx stx_dir;
  UserPerm *perms = ceph_mount_perms(cmount);

  r = ceph_ll_lookup_root(cmount, &root);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_ll_lookup_root() r=" << r << std::endl;
    return r;
  }

  r = ceph_ll_mkdir(cmount, root, dir_path.c_str(), 0755, &dir, &stx_dir, 0, 0, perms);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_ll_mkdir(" << dir_path << ") r=" << r << std::endl;
    return r;
  }

  for (int i = 0; i < (int)sizeof(fscrypt_key); ++i) {
    fscrypt_key[i] = (char)rand();
  }

  string key_fname = dir_path + ".key";
  int key_fd = ceph_open(cmount, key_fname.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  if (key_fd < 0) {
    std::clog << __func__ << "(): ceph_open() fd=" << key_fd << std::endl;
    return key_fd;
  }

  r = ceph_write(cmount, key_fd, fscrypt_key, sizeof(fscrypt_key), 0);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_write() r=" << r << std::endl;
    return r;
  }

  ceph_close(cmount, key_fd);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 0);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_add_fscrypt_key() r=" << r << std::endl;
    return r;
  }

  struct fscrypt_policy_v2 policy;
  policy.version = 2;
  policy.contents_encryption_mode = FSCRYPT_MODE_AES_256_XTS;
  policy.filenames_encryption_mode = FSCRYPT_MODE_AES_256_CTS;
  policy.flags = FSCRYPT_POLICY_FLAGS_PAD_32;
  memcpy(policy.master_key_identifier, keyid, FSCRYPT_KEY_IDENTIFIER_SIZE);

  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);
  if (fd < 0) {
    std::clog << __func__ << "(): ceph_open() r=" << r << std::endl;
    return fd;
  }

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  if (r < 0) {
    std::clog << __func__ << "(): ceph_set_fscrypt_policy() r=" << r << std::endl;
    return r;
  }

  ceph_shutdown(cmount);

  return 0;
}

static int init_fscrypt()
{
  string name = get_unique_dir_name();
  std::clog << __func__ << "(): fscrypt_dir=" << name << std::endl;

  fscrypt_dir = string("/") + name;

  int r = fscrypt_encrypt(name);
  if (r < 0) {
    return r;
  }

  libcephfs_test_set_mount_call(do_fscrypt_mount);
  libcephfs_test_set_dir_prefix(fscrypt_dir);
  libcephfs_test_set_is_encrypted(true);
  std::clog << __func__ << "(): init fscrypt done" << std::endl;

  return 0;
}


static int update_root_mode()
{
  struct ceph_mount_info *admin;
  int r = ceph_create(&admin, NULL);
  if (r < 0)
    return r;
  ceph_conf_read_file(admin, NULL);
  ceph_conf_parse_env(admin, NULL);
  ceph_conf_set(admin, "client_permissions", "false");
  r = ceph_mount(admin, "/");
  if (r < 0)
    goto out;
  r = ceph_chmod(admin, "/", 0777);
out:
  ceph_shutdown(admin);
  return r;
}

TEST(FSCrypt, MultipleUnlockLockClaims) {
  struct ceph_mount_info *cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1091);
  ASSERT_EQ(0, r);

  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);
  ASSERT_EQ(0, r);
  if (r < 0) {
    std::clog << __func__ << "() 1ceph_mount add_fscrypt_key r=" << r << std::endl;
  }

  //remove user 1 of 2, should return 0, but 0x2 status_flag
  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(2, arg.removal_status_flags);

   //remove suser 2 of 2, ret 0, 0x0 status_flag
  fscrypt_remove_key_arg arg2;
  generate_remove_key_arg(keyid, &arg2);

  r = ceph_remove_fscrypt_key(cmount, &arg2, 1091);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg2.removal_status_flags);
 ceph_shutdown(cmount);
}

TEST(FSCrypt, UnlockKeyUserDNE) {
  struct ceph_mount_info *cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1091);
  ASSERT_EQ(0, r);

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(2, arg.removal_status_flags);
  ceph_shutdown(cmount);
}

TEST(FSCrypt, UnlockKeyDNE) {
  struct ceph_mount_info *cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);
  ASSERT_EQ(0, r);

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(-ENOKEY, r);
  ASSERT_EQ(0, arg.removal_status_flags);
  ceph_shutdown(cmount);
}

//#warning key_remove todo: 'EINVAL: invalid key specifier type, or reserved bits were set' case

TEST(FSCrypt, SetPolicyEmptyDir) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);
  ASSERT_EQ(0, r);

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyNotEmptyDir) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));
  string dir2_path = "dir1/dir2";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir2_path.c_str(), 0777));

  string file_path = "dir1/file1";
  int fd = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd, fscrypt_key, sizeof(fscrypt_key), 0);
  ceph_close(cmount, fd);

  int fd2 = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy);
  ASSERT_EQ(-ENOTEMPTY, r);

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir2_path.c_str()));

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyAlreadyExistSamePolicy) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir2";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(0, r);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(0, r);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyAlreadyExistDifferentPolicy) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir2";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(0, r);

  char fscrypt_key2[32];
  for (int i = 0; i < (int)sizeof(fscrypt_key2); ++i) {
    fscrypt_key2[i] = (char)rand();
  }
  char keyid2[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key2, sizeof(fscrypt_key2), keyid2, 1299);

  struct fscrypt_policy_v2 policy2;
  populate_policy(keyid2, &policy2);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy2);
  ASSERT_EQ(-EEXIST, r);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyNonDir) {
  //can be file, symlink, device file etc
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  //setup policy
  struct fscrypt_policy_v2 policy;
  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  memset(keyid, 0, sizeof(keyid));
  populate_policy(keyid, &policy);

  //file
  string file_path = "file1";
  int fd = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(-ENOTDIR, r);
  ceph_close(cmount, fd);

  //symlink
  string symlink_path = "symlink1";
  r = ceph_symlink(cmount, file_path.c_str(), symlink_path.c_str());
  ASSERT_EQ(0, r);

  fd = ceph_open(cmount, symlink_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(-ENOTDIR, r);
  ceph_close(cmount, fd);

  //device file
  string mknod_path = "device1";
  r = ceph_mknod(cmount, mknod_path.c_str(), 0600, 55);
  fd = ceph_open(cmount, mknod_path.c_str(), O_RDWR, 0600);
  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(-ENOTDIR, r);

  ceph_close(cmount, fd);
  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));
  ASSERT_EQ(0, ceph_unlink(cmount, symlink_path.c_str()));
  ASSERT_EQ(0, ceph_unlink(cmount, mknod_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyNotSupported) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir2";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  policy.version = 2;
  policy.contents_encryption_mode = FSCRYPT_MODE_AES_256_CTS;
  policy.filenames_encryption_mode = FSCRYPT_MODE_AES_256_XTS;
  policy.flags = FSCRYPT_POLICY_FLAGS_PAD_32;
  memset(policy.__reserved, 0, sizeof(policy.__reserved));
  memcpy(policy.master_key_identifier, keyid, FSCRYPT_KEY_IDENTIFIER_SIZE);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(-EINVAL, r);

  policy.version = 1;
  policy.contents_encryption_mode = FSCRYPT_MODE_AES_256_XTS;
  policy.filenames_encryption_mode = FSCRYPT_MODE_AES_256_CTS;
  policy.flags = FSCRYPT_POLICY_FLAGS_PAD_32;
  memset(policy.__reserved, 0, sizeof(policy.__reserved));
  memcpy(policy.master_key_identifier, keyid, FSCRYPT_KEY_IDENTIFIER_SIZE);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ASSERT_EQ(-EINVAL, r);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}


TEST(FSCrypt, LockedListDir) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  string file_path = "dir1/file5";
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);

  int fd2 = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  ceph_close(cmount, fd);
  ceph_close(cmount, fd2);

  ino_t inode = 0;
  struct ceph_dir_result *rdir;
  struct dirent *result;
  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (strcmp(result->d_name, "file5") == 0) {
      inode = result->d_ino;
    }
  }
  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (result->d_ino == inode){
      file_path = dir_path;
      file_path.append("/");
      file_path.append(result->d_name);

      //check that we can get stat info
      struct ceph_statx stx;
      ceph_statx(cmount, file_path.c_str(), &stx, CEPH_SETATTR_SIZE, 0);

      ASSERT_EQ(sizeof(fscrypt_key), stx.stx_size);
      goto done;
    }
  }
  ASSERT_EQ(0,-1); //will fail

done:
  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ReadLockedDir) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  string file_path = "dir1/file5";
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);

  int fd2 = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  ceph_close(cmount, fd);
  ceph_close(cmount, fd2);

  ino_t inode = 0;
  struct ceph_dir_result *rdir;
  struct dirent *result;
  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (strcmp(result->d_name, "file5") == 0) {
      inode = result->d_ino;
    }
  }
  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (result->d_ino == inode){
      file_path = dir_path;
      file_path.append("/");
      file_path.append(result->d_name);
      goto read;
    }
  }
  ASSERT_EQ(0,-1); //will fail

read:
  fd2 = ceph_open(cmount, file_path.c_str(), O_RDWR, 0600);
  ASSERT_EQ(-ENOKEY, fd2);

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, WriteLockedDir) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  string dir_path2 = "dir1/dir3";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  string file_path = "dir1/file5";
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);

  int fd2 = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  ceph_close(cmount, fd);
  ceph_close(cmount, fd2);

  ino_t inode = 0;
  struct ceph_dir_result *rdir;
  struct dirent *result;
  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (strcmp(result->d_name, "file5") == 0) {
      inode = result->d_ino;
    }
  }
  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (result->d_ino == inode){
      file_path = dir_path;
      file_path.append("/");
      file_path.append(result->d_name);
      goto write;
    }
  }
  ASSERT_EQ(0,-1); //will fail

write:
  fd2 = ceph_open(cmount, file_path.c_str(), O_RDWR, 0600);
  ASSERT_EQ(-ENOKEY, fd2);

  ASSERT_EQ(-ENOKEY, ceph_mkdir(cmount, dir_path2.c_str(), 0777));

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, LockedCreateSnap) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  string file_path = "dir1/file5";
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);

  int fd2 = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  ceph_close(cmount, fd);
  ceph_close(cmount, fd2);

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  string snap_name = "snap1";
  ASSERT_EQ(0, ceph_mksnap(cmount, dir_path.c_str(), snap_name.c_str(), 0755, nullptr, 0));
  ASSERT_EQ(0, ceph_rmsnap(cmount, dir_path.c_str(), snap_name.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, RenameLockedSource) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  string src_path = "dir1/file5";
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);

  int fd2 = ceph_open(cmount, src_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  ceph_close(cmount, fd);
  ceph_close(cmount, fd2);

  ino_t inode = 0;
  struct ceph_dir_result *rdir;
  struct dirent *result;
  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (strcmp(result->d_name, "file5") == 0) {
      inode = result->d_ino;
    }
  }

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(ceph_opendir(cmount, "dir1", &rdir), 0);
  while ((result = ceph_readdir(cmount, rdir)) != NULL) {
    if (result->d_ino == inode){
      src_path = dir_path;
      src_path.append("/");
      src_path.append(result->d_name);
      break;
    }
  }
  ASSERT_EQ(ceph_closedir(cmount, rdir), 0);

  string dest_path = "file_dest";

  ASSERT_EQ(ceph_rename(cmount, src_path.c_str(), dest_path.c_str()), -ENOKEY);

  ASSERT_EQ(0, ceph_unlink(cmount, src_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, RenameLockedDest) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  string src_path = "file_src";
  string dest_path = "dir1/file_dest";
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);

  int fd2 = ceph_open(cmount, src_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  ceph_close(cmount, fd);
  ceph_close(cmount, fd2);

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(ceph_rename(cmount, src_path.c_str(), dest_path.c_str()), -ENOKEY);

  ASSERT_EQ(0, ceph_unlink(cmount, src_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, RemoveBusyFile) {
  struct ceph_mount_info *cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ceph_close(cmount, fd);
  
  string src_path = "file_src";
  string path = "";
  path.append(dir_path);
  path.append("/");
  path.append(src_path);
  int fd2 = ceph_open(cmount, path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(FSCRYPT_KEY_REMOVAL_STATUS_FLAG_FILES_BUSY, arg.removal_status_flags);
  ceph_close(cmount, fd2);

  ASSERT_EQ(0, ceph_unlink(cmount, path.c_str()));

  //actually remove the key
  generate_remove_key_arg(keyid, &arg);
  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ceph_close(cmount, fd2);
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, RemoveBusyCreate) {
  struct ceph_mount_info *cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir_busy";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));
  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ceph_close(cmount, fd);
  
  string src_path = "file_src";
  string path = "";
  path.append(dir_path);
  path.append("/");
  path.append(src_path);
  int fd2 = ceph_open(cmount, path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd2, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(FSCRYPT_KEY_REMOVAL_STATUS_FLAG_FILES_BUSY, arg.removal_status_flags);

  ceph_close(cmount, fd2);

  string src_path2 = "file2_src";
  string path2 = "";
  path2 = "";
  path2.append(dir_path);
  path2.append("/");
  path2.append(src_path2);
  int fd3 = ceph_open(cmount, path2.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  ASSERT_EQ(-ENOKEY, fd3);
  
  ASSERT_EQ(0, ceph_unlink(cmount, path.c_str()));

  //actually remove the key
  generate_remove_key_arg(keyid, &arg);
  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_unmount(cmount);
  ceph_shutdown(cmount);
}

// this test verifies that fuse client doesn't support falloate ops
// FALLOC_FL_COLLAPSE_RANGE, FALLOC_FL_COLLAPSE_RANGE, FALLOC_FL_INSERT_RANGE
// if this test fails, it means that these ops has been impleneted AND we must reject these ops for encrypted files
// see https://www.kernel.org/doc/html/v4.18/filesystems/fscrypt.html Access Semantics section
TEST(FSCrypt, FallocateNotImplemented) {
  struct ceph_mount_info *cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  // init fscrypt on dir
  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);
  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);
  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd, &policy);
  ceph_close(cmount, fd);

  //add file to fscrypt enabled directory and write some data to the file
  string file_name = "file1";
  string file_path = "";
  file_path.append(dir_path);
  file_path.append("/");
  file_path.append(file_name);
  fd = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd, fscrypt_key, sizeof(fscrypt_key), 0);
  ASSERT_EQ(32, r);

  // try to fallocate opened file with non supported flags
  r = ceph_fallocate(cmount, fd, FALLOC_FL_COLLAPSE_RANGE, 0, 64);
  ASSERT_EQ(-EOPNOTSUPP, r);
  r = ceph_fallocate(cmount, fd, FALLOC_FL_ZERO_RANGE, 0, 64);
  ASSERT_EQ(-EOPNOTSUPP, r);
  r = ceph_fallocate(cmount, fd, FALLOC_FL_INSERT_RANGE, 0, 64);
  ASSERT_EQ(-EOPNOTSUPP, r);

  // cleanup
  ceph_close(cmount, fd);
  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));

  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyAlreadyExistSamePolicyNotEmpty) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir3";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd2 = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy);

  ASSERT_EQ(0, r);

  string file_path = "dir3/file1";
  int fd = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd, fscrypt_key, sizeof(fscrypt_key), 0);
  ceph_close(cmount, fd);

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy);

  ASSERT_EQ(0, r);

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyAlreadyExistDifferentPolicyNotEmpty) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd2 = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy);

  ASSERT_EQ(0, r);

  string file_path = "dir1/file1";
  int fd = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd, fscrypt_key, sizeof(fscrypt_key), 0);
  ceph_close(cmount, fd);

  char fscrypt_key2[32];
  for (int i = 0; i < (int)sizeof(fscrypt_key2); ++i) {
    fscrypt_key2[i] = (char)rand();
  }
  char keyid2[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key2, sizeof(fscrypt_key2), keyid2, 1299);

  struct fscrypt_policy_v2 policy2;
  populate_policy(keyid2, &policy2);

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy2);

  ASSERT_EQ(-EEXIST, r);

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, SetPolicyAlreadyExistIgnorePadding) {
  struct ceph_mount_info* cmount;
  int r = init_mount(&cmount);
  ASSERT_EQ(0, r);

  string dir_path = "dir1";
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_path.c_str(), 0777));

  int fd2 = ceph_open(cmount, dir_path.c_str(), O_DIRECTORY, 0);

  char keyid[FSCRYPT_KEY_IDENTIFIER_SIZE];
  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy;
  populate_policy(keyid, &policy);

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy);

  ASSERT_EQ(0, r);

  string file_path = "dir1/file1";
  int fd = ceph_open(cmount, file_path.c_str(), O_RDWR|O_CREAT|O_TRUNC, 0600);
  r = ceph_write(cmount, fd, fscrypt_key, sizeof(fscrypt_key), 0);
  ceph_close(cmount, fd);

  r = ceph_add_fscrypt_key(cmount, fscrypt_key, sizeof(fscrypt_key), keyid, 1299);

  struct fscrypt_policy_v2 policy2;
  populate_policy(keyid, &policy2);

  // Depending on which kernel is used, __reserved len could be 4, 3 or removed.
  // Currently, we do not implement any other features outside original __reserved
  // size of 4. Let's below "initialize" where reserved is without referencing the
  // field. This way in the future if it disappears completely we'll have working
  // code.
  unsigned char* policy2_ptr = (unsigned char*)&policy2;
  *(policy2_ptr+4) = 3;
  *(policy2_ptr+5) = 4;
  *(policy2_ptr+6) = 5;
  *(policy2_ptr+7) = 6;

  r = ceph_set_fscrypt_policy_v2(cmount, fd2, &policy2);
  ASSERT_EQ(0, r);

  ASSERT_EQ(0, ceph_unlink(cmount, file_path.c_str()));

  fscrypt_remove_key_arg arg;
  generate_remove_key_arg(keyid, &arg);

  r = ceph_remove_fscrypt_key(cmount, &arg, 1299);
  ASSERT_EQ(0, r);
  ASSERT_EQ(0, arg.removal_status_flags);

  ASSERT_EQ(0, ceph_rmdir(cmount, dir_path.c_str()));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, FSCryptDummyEncryptionNoExistingRegularPolicy) {
  struct ceph_mount_info* cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));

  string name = get_unique_dir_name();
  name = string("/") + name;

  int r = ceph_mount(cmount, NULL);
  ASSERT_EQ(0, ceph_mkdir(cmount, name.c_str(), 0777));
  ceph_unmount(cmount);

  ASSERT_EQ(0, ceph_conf_set(cmount, "client_fscrypt_dummy_encryption", "true"));
  r = ceph_mount(cmount, name.c_str());
  ASSERT_EQ(0, r);

  int fd = ceph_open(cmount, ".", O_DIRECTORY, 0);

  fscrypt_policy_v2 policy;
  ASSERT_EQ(0, ceph_get_fscrypt_policy_v2(cmount, fd, &policy));


  ceph_shutdown(cmount);
}

namespace {

struct ZcWait {
  std::mutex mtx;
  std::condition_variable cv;
  bool done = false;
  int64_t result = 0;
  ceph_bufferlist* data = nullptr;

  int64_t wait()
  {
    std::unique_lock lock(mtx);
    cv.wait(lock, [this] { return done; });
    return result;
  }

  bool wait_for(std::chrono::milliseconds timeout)
  {
    std::unique_lock lock(mtx);
    return cv.wait_for(lock, timeout, [this] { return done; });
  }
};

void zc_io_cb(int64_t result, ceph_bufferlist* data, void* priv)
{
  auto* w = static_cast<ZcWait*>(priv);
  std::lock_guard lock(w->mtx);
  w->result = result;
  w->data = data;
  w->done = true;
  w->cv.notify_one();
}

// Mount into the process-wide encrypted root from init_fscrypt() via
// do_fscrypt_mount (key install included). client_oc=false is required because
// ZC still refuses ObjectCacher.
void zc_fscrypt_mount(struct ceph_mount_info** cmount)
{
  ASSERT_EQ(0, ceph_create(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(*cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(*cmount, NULL));
  ASSERT_EQ(0, ceph_conf_set(*cmount, "client_oc", "false"));
  ASSERT_EQ(0, do_fscrypt_mount(*cmount, NULL));
}

void zc_compare_read(ceph_bufferlist* rbl, const string& expected)
{
  ASSERT_NE(nullptr, rbl);
  ASSERT_EQ(expected.size(), ceph_bufferlist_length(rbl));
  struct iovec riov[16];
  int niov = ceph_bufferlist_to_iovec(rbl, riov, 16);
  ASSERT_GT(niov, 0);
  size_t pos = 0;
  for (int i = 0; i < niov; ++i) {
    ASSERT_LE(pos + riov[i].iov_len, expected.size());
    EXPECT_EQ(0,
              memcmp(expected.data() + pos, riov[i].iov_base, riov[i].iov_len));
    pos += riov[i].iov_len;
  }
  EXPECT_EQ(expected.size(), pos);
}

} // namespace

TEST(FSCrypt, ZeroCopyAsyncAlignedRoundTrip)
{
  // Plaintext alloc → async_write → async_read on an FSCrypt inode (4 KiB
  // aligned; crypto still copies into ciphertext/plaintext lists).
  // Mount root is already the encrypted dir from init_fscrypt/do_fscrypt_mount.
  struct ceph_mount_info* cmount = nullptr;
  zc_fscrypt_mount(&cmount);
  UserPerm* perms = ceph_mount_perms(cmount);

  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "zc_aligned", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t len = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(len);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  memset(wiov[0].iov_base, 0x3c, len);
  string expected(static_cast<char*>(wiov[0].iov_base), len);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(len), wwait.wait());

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, len, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(len), rwait.wait());
  zc_compare_read(rwait.data, expected);
  ceph_bufferlist_put(rwait.data);

  // Cross-check against the classic path.
  char verify[len];
  ASSERT_EQ(static_cast<int>(len), ceph_ll_read(cmount, fh, 0, len, verify));
  EXPECT_EQ(0, memcmp(expected.data(), verify, len));

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "zc_aligned", perms));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ZeroCopyAsyncMultiBlockReadOneIovec)
{
  // batrick: decrypt_bl used to emit one bufferlist segment per 4 KiB block,
  // so a multi-block ZC read needed a huge iovec array (or got -ERANGE).
  // Decrypt into one page-aligned plaintext buffer so to_iovec(..., 1) works.
  struct ceph_mount_info* cmount = nullptr;
  zc_fscrypt_mount(&cmount);
  UserPerm* perms = ceph_mount_perms(cmount);

  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "zc_multiblock", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t len = 256u * 1024u; // 64 FSCrypt blocks
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(len);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  for (size_t i = 0; i < len; ++i) {
    static_cast<char*>(wiov[0].iov_base)[i] = static_cast<char>(i & 0xff);
  }
  string expected(static_cast<char*>(wiov[0].iov_base), len);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(len), wwait.wait());

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, len, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(len), rwait.wait());
  ASSERT_NE(nullptr, rwait.data);
  ASSERT_EQ(len, ceph_bufferlist_length(rwait.data));

  struct iovec riov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(rwait.data, riov, 1))
      << "multi-block FSCrypt plaintext must fit in one iovec";
  ASSERT_EQ(len, riov[0].iov_len);
  EXPECT_EQ(0, memcmp(expected.data(), riov[0].iov_base, len));
  ceph_bufferlist_put(rwait.data);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "zc_multiblock", perms));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ZeroCopyAsyncUnalignedRoundTrip)
{
  // Unaligned WRITE forces FSCrypt RMW; READ decrypts a block-aligned span.
  struct ceph_mount_info* cmount = nullptr;
  zc_fscrypt_mount(&cmount);
  UserPerm* perms = ceph_mount_perms(cmount);

  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "zc_unaligned", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  // Seed a full block via classic write so RMW has plaintext neighbors.
  char seed[4096];
  memset(seed, 0xaa, sizeof(seed));
  ASSERT_EQ(static_cast<int>(sizeof(seed)),
            ceph_ll_write(cmount, fh, 0, sizeof(seed), seed));

  constexpr uint64_t off = 100;
  constexpr size_t len = 200;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(len);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  memset(wiov[0].iov_base, 0x5a, len);
  string expected(static_cast<char*>(wiov[0].iov_base), len);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, off, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(len), wwait.wait());

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, off, len, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(len), rwait.wait());
  zc_compare_read(rwait.data, expected);
  ceph_bufferlist_put(rwait.data);

  char verify[len];
  ASSERT_EQ(static_cast<int>(len), ceph_ll_read(cmount, fh, off, len, verify));
  EXPECT_EQ(0, memcmp(expected.data(), verify, len));

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "zc_unaligned", perms));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ZeroCopyAsyncShortReadPastPartialBlock)
{
  // 5000-byte encrypted file whose block 1 is a hole.
  // Write one FSCrypt block, then setattr size=5000 so 4096..4999 is sparse.
  // read(4100, 900) aligns to 4096..8192; short-read zero-fill makes
  // read_bytes=904 while decrypt_bl returns a 900-byte plaintext handle.
  // Result must be plaintext length (bl->length()), not read_bytes.
  struct ceph_mount_info* cmount = nullptr;
  zc_fscrypt_mount(&cmount);
  UserPerm* perms = ceph_mount_perms(cmount);

  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "zc_short_partial", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t block = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(block);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  memset(wiov[0].iov_base, 0xab, block);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(block), wwait.wait());

  constexpr size_t file_len = 5000;
  memset(&stx, 0, sizeof(stx));
  stx.stx_size = file_len;
  ASSERT_EQ(0, ceph_ll_setattr(cmount, file, &stx, CEPH_SETATTR_SIZE, perms));

  constexpr uint64_t off = 4100;
  constexpr size_t len = 900;
  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, off, len, 0, &rcomp));
  const int64_t got = rwait.wait();
  ASSERT_EQ(static_cast<int64_t>(len), got)
      << "async_read result must be logical plaintext length, not physical "
         "read_bytes after short-read zero-fill (got="
      << got << ")";
  ASSERT_NE(nullptr, rwait.data);
  ASSERT_EQ(len, ceph_bufferlist_length(rwait.data));
  // Hole range decrypts to zeros.
  struct iovec riov[4];
  int niov = ceph_bufferlist_to_iovec(rwait.data, riov, 4);
  ASSERT_GT(niov, 0);
  for (int i = 0; i < niov; ++i) {
    for (size_t j = 0; j < riov[i].iov_len; ++j) {
      EXPECT_EQ(0, static_cast<unsigned char*>(riov[i].iov_base)[j]);
    }
  }
  ceph_bufferlist_put(rwait.data);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "zc_short_partial", perms));
  ceph_shutdown(cmount);
}

/*
 * Hang repro: ms_async_op_threads=1, a second mount with the file open for
 * write, and an encrypted 5000-byte file with block 1 as a hole.
 * ceph_ll_async_read(4100, 900) must complete; the same read via
 * ceph_ll_nonblocking_readv_writev already does. A buggy path runs
 * finish_step/_getattr on the Objecter messenger worker and deadlocks when
 * that worker must also take the MDS getattr reply.
 */
TEST(FSCrypt, ZeroCopyAsyncShortReadHoleWithWriterAndOneMsgr)
{
  struct ceph_mount_info* cmount_r = nullptr;
  ASSERT_EQ(0, ceph_create(&cmount_r, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount_r, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount_r, NULL));
  ASSERT_EQ(0, ceph_conf_set(cmount_r, "client_oc", "false"));
  ASSERT_EQ(0, ceph_conf_set(cmount_r, "ms_async_op_threads", "1"));
  ASSERT_EQ(0, do_fscrypt_mount(cmount_r, NULL));

  struct ceph_mount_info* cmount_w = nullptr;
  ASSERT_EQ(0, ceph_create(&cmount_w, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount_w, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount_w, NULL));
  ASSERT_EQ(0, ceph_conf_set(cmount_w, "client_oc", "false"));
  ASSERT_EQ(0, ceph_conf_set(cmount_w, "ms_async_op_threads", "1"));
  ASSERT_EQ(0, do_fscrypt_mount(cmount_w, NULL));

  UserPerm* perms_r = ceph_mount_perms(cmount_r);
  UserPerm* perms_w = ceph_mount_perms(cmount_w);
  Inode* root_r = nullptr;
  Inode* root_w = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_r, &root_r));
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_w, &root_w));

  const char* filename = "zc_hole_msgr1";
  Inode* file_r = nullptr;
  Fh* fh_r = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount_r, root_r, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file_r, &fh_r, &stx,
                              0, 0, perms_r));

  constexpr size_t block = 4096;
  ceph_bufferlist* wbl = ceph_bufferlist_alloc(block);
  ASSERT_NE(nullptr, wbl);
  struct iovec wiov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
  memset(wiov[0].iov_base, 0xcd, block);

  ZcWait wwait;
  struct ceph_io_completion wcomp{zc_io_cb, &wwait};
  ASSERT_EQ(0, ceph_ll_async_write(cmount_r, fh_r, 0, wbl, 0, &wcomp));
  ASSERT_EQ(static_cast<int64_t>(block), wwait.wait());

  constexpr size_t file_len = 5000;
  memset(&stx, 0, sizeof(stx));
  stx.stx_size = file_len;
  ASSERT_EQ(0, ceph_ll_setattr(cmount_r, file_r, &stx, CEPH_SETATTR_SIZE,
                               perms_r));

  // Second client holds a write open so Fs may be revoked from the reader and
  // a short-read size getattr must go to the MDS.
  Inode* file_w = nullptr;
  Fh* fh_w = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup(cmount_w, root_w, filename, &file_w, &stx, 0, 0,
                              perms_w));
  ASSERT_EQ(0, ceph_ll_open(cmount_w, file_w, O_RDWR, &fh_w, perms_w));
  // Let cap revoke progress before the hole read.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  constexpr uint64_t off = 4100;
  constexpr size_t len = 900;

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount_r, fh_r, off, len, 0, &rcomp));
  ASSERT_TRUE(rwait.wait_for(std::chrono::seconds(30)))
      << "ceph_ll_async_read(4100, 900) hung with ms_async_op_threads=1 and "
         "a second writer open (likely C_ZC_Read::_getattr on msgr worker)";
  ASSERT_EQ(static_cast<int64_t>(len), rwait.result);
  ASSERT_NE(nullptr, rwait.data);
  ASSERT_EQ(len, ceph_bufferlist_length(rwait.data));
  ceph_bufferlist_put(rwait.data);

  ASSERT_EQ(0, ceph_ll_close(cmount_w, fh_w));
  ASSERT_EQ(0, ceph_ll_close(cmount_r, fh_r));
  ASSERT_EQ(0, ceph_ll_unlink(cmount_r, root_r, filename, perms_r));
  ASSERT_EQ(0, ceph_unmount(cmount_w));
  ASSERT_EQ(0, ceph_unmount(cmount_r));
  ceph_shutdown(cmount_w);
  ceph_shutdown(cmount_r);
}

static void concurrent_unaligned_ll_writes(struct ceph_mount_info* cmount,
					   const char* filename)
{
  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t nwrites = 32;
  constexpr size_t slice = 128;
  constexpr size_t total = nwrites * slice;
  std::vector<int> rcs(nwrites, -1);
  std::vector<std::thread> threads;
  threads.reserve(nwrites);
  for (size_t i = 0; i < nwrites; ++i) {
    threads.emplace_back([&, i] {
      std::string buf(slice, static_cast<char>('A' + (i % 26)));
      rcs[i] = ceph_ll_write(cmount, fh, i * slice, slice, buf.data());
    });
  }
  for (auto& t : threads) {
    t.join();
  }
  for (size_t i = 0; i < nwrites; ++i) {
    ASSERT_EQ(static_cast<int>(slice), rcs[i]) << "write " << i << " failed";
  }

  std::string out(total, '\0');
  ASSERT_EQ(static_cast<int>(total),
            ceph_ll_read(cmount, fh, 0, total, out.data()));
  for (size_t i = 0; i < nwrites; ++i) {
    const char expect = static_cast<char>('A' + (i % 26));
    for (size_t j = 0; j < slice; ++j) {
      EXPECT_EQ(expect, out[i * slice + j])
          << "lost/corrupt slice at off " << (i * slice + j);
    }
  }

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, filename, perms));
}

TEST(FSCrypt, ConcurrentUnalignedLlWrites)
{
  // Plain ll_write from many threads into one encrypted block loses slices
  // when WriteEncMgr RMW is not serialized (tracker 84260).
  struct ceph_mount_info* cmount = nullptr;
  fscrypt_mount_no_oc(&cmount);
  concurrent_unaligned_ll_writes(cmount, "ll_concurrent_rmw");
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ConcurrentUnalignedLlWritesPostWaitDelay)
{
  // Same workload as ConcurrentUnalignedLlWrites, but sleep 200ms after each
  // sync write's OSD completion wait and before client_lock / _write_success
  // (client_inject_write_postwait_latency_ms). That widens the window where
  // dropping the FSCrypt gate before in->size is updated lets the next RMW
  // skip the read (off >= stale size) and overwrite sibling slices — the
  // failure mode from https://github.com/ceph/ceph/pull/73781#discussion_r4971552689.
  struct ceph_mount_info* cmount = nullptr;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_set(cmount, "client_oc", "false"));
  ASSERT_EQ(0, ceph_conf_set(cmount, "client_inject_write_postwait_latency_ms",
			     "200"));
  ASSERT_EQ(0, do_fscrypt_mount(cmount, NULL));
  concurrent_unaligned_ll_writes(cmount, "ll_concurrent_rmw_postwait");
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ConcurrentUnalignedNonblockingWrites)
{
  // Tracker 84260 repro via classic nonblocking API (Ganesha path). Seed one
  // 4 KiB block of 'a', fire 32x 100-byte writes at offsets k*128 without
  // waiting between submits, then check every slice and the 'a' gaps.
  // Without Client::fscrypt_write_gates most slices are lost while each write
  // still reports success.
  struct ceph_mount_info* cmount = nullptr;
  fscrypt_mount_no_oc(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "nb_concurrent_rmw", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t block = 4096;
  constexpr size_t nwrites = 32;
  constexpr size_t slice = 100;
  constexpr size_t stride = 128;

  std::string seed(block, 'a');
  ASSERT_EQ(static_cast<int>(block),
            ceph_ll_write(cmount, fh, 0, block, seed.data()));
  ASSERT_EQ(0, ceph_ll_fsync(cmount, fh, false));

  std::vector<NbWait> waits(nwrites);
  std::vector<ceph_ll_io_info> infos(nwrites);
  std::vector<iovec> iovs(nwrites);
  std::vector<std::string> bufs(nwrites);
  for (size_t i = 0; i < nwrites; ++i) {
    bufs[i].assign(slice, static_cast<char>('A' + (i % 26)));
    iovs[i].iov_base = bufs[i].data();
    iovs[i].iov_len = slice;
    infos[i] = {};
    infos[i].callback = nb_io_cb;
    infos[i].priv = &waits[i];
    infos[i].fh = fh;
    infos[i].iov = &iovs[i];
    infos[i].iovcnt = 1;
    infos[i].off = static_cast<int64_t>(i * stride);
    infos[i].write = true;
    infos[i].fsync = false;
    ASSERT_EQ(0, ceph_ll_nonblocking_readv_writev(cmount, &infos[i]));
  }

  for (size_t i = 0; i < nwrites; ++i) {
    ASSERT_EQ(static_cast<int64_t>(slice), waits[i].wait())
        << "write " << i << " failed";
  }

  std::string out(block, '\0');
  ASSERT_EQ(static_cast<int>(block),
            ceph_ll_read(cmount, fh, 0, block, out.data()));

  size_t lost = 0;
  for (size_t i = 0; i < nwrites; ++i) {
    const size_t off = i * stride;
    const char expect = static_cast<char>('A' + (i % 26));
    for (size_t j = 0; j < slice; ++j) {
      if (out[off + j] != expect) {
        ++lost;
        EXPECT_EQ(expect, out[off + j])
            << "lost/corrupt slice at off " << (off + j);
      }
    }
    const size_t gap_end = (i + 1 < nwrites) ? (i + 1) * stride : block;
    for (size_t j = off + slice; j < gap_end; ++j) {
      EXPECT_EQ('a', out[j]) << "gap corrupt at off " << j;
    }
  }
  EXPECT_EQ(0u, lost) << "concurrent RMW dropped slices";

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "nb_concurrent_rmw", perms));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ConcurrentUnalignedNonblockingCloseWhileGateQueued)
{
  // Queued FSCrypt writers that finish after close must release the shared
  // per-inode gate; otherwise the next open/write hangs.
  struct ceph_mount_info* cmount = nullptr;
  fscrypt_mount_no_oc(&cmount);

  UserPerm* perms = ceph_mount_perms(cmount);
  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "nb_close_queued", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t nwrites = 64;
  constexpr size_t slice = 100;
  std::vector<NbWait> waits(nwrites);
  std::vector<ceph_ll_io_info> infos(nwrites);
  std::vector<iovec> iovs(nwrites);
  std::vector<std::string> bufs(nwrites);

  for (size_t i = 0; i < nwrites; ++i) {
    bufs[i].assign(slice, static_cast<char>('A' + (i % 26)));
    iovs[i].iov_base = bufs[i].data();
    iovs[i].iov_len = slice;
    infos[i] = {};
    infos[i].callback = nb_io_cb;
    infos[i].priv = &waits[i];
    infos[i].fh = fh;
    infos[i].iov = &iovs[i];
    infos[i].iovcnt = 1;
    infos[i].off = static_cast<int64_t>(i * slice);
    infos[i].write = true;
    infos[i].fsync = false;
    ASSERT_EQ(0, ceph_ll_nonblocking_readv_writev(cmount, &infos[i]));
  }

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  fh = nullptr;

  for (size_t i = 0; i < nwrites; ++i) {
    const int64_t rc = waits[i].wait();
    EXPECT_TRUE(rc == static_cast<int64_t>(slice) || rc == -EBADF)
        << "write " << i << " unexpected result " << rc;
  }

  // Reopen and probe with an unaligned write. A leaked gate hangs here.
  ASSERT_EQ(0, ceph_ll_open(cmount, file, O_RDWR, &fh, perms));
  NbWait probe;
  std::string pbuf(slice, 0x5a);
  iovec piov{pbuf.data(), slice};
  ceph_ll_io_info pinfo = {};
  pinfo.callback = nb_io_cb;
  pinfo.priv = &probe;
  pinfo.fh = fh;
  pinfo.iov = &piov;
  pinfo.iovcnt = 1;
  pinfo.off = 7;
  pinfo.write = true;
  ASSERT_EQ(0, ceph_ll_nonblocking_readv_writev(cmount, &pinfo));
  ASSERT_TRUE(probe.wait_for(std::chrono::seconds(30)))
      << "probe write timed out — FSCrypt write gate likely leaked after close";
  ASSERT_EQ(static_cast<int64_t>(slice), probe.result);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "nb_close_queued", perms));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ConcurrentUnalignedLlWriteCapRevoke)
{
  // https://github.com/ceph/ceph/pull/73781#discussion_r4971563791
  // Classic writers take Fr in WriteEncMgr::init(), wait on the FSCrypt
  // write gate, then RMW via _read(read_for_write) -> get_caps(Fr). A second
  // client's getattr (Fs) revokes Fr/Fw while writers are gated: get_caps
  // waits for reissue while those same Fr/Fw refs block the revoke — hang.
  // Two threads, 100-byte unaligned writes into one 4 KiB block + getattr
  // loop; fail if write progress stalls for 12s.
  struct ceph_mount_info* cmount_w = nullptr;
  fscrypt_mount_no_oc(&cmount_w);
  struct ceph_mount_info* cmount_g = nullptr;
  fscrypt_mount_no_oc(&cmount_g);

  UserPerm* perms_w = ceph_mount_perms(cmount_w);
  UserPerm* perms_g = ceph_mount_perms(cmount_g);
  Inode* root_w = nullptr;
  Inode* root_g = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_w, &root_w));
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_g, &root_g));

  const char* filename = "ll_unaligned_revoke";
  Inode* file_w = nullptr;
  Fh* fh_w = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount_w, root_w, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file_w, &fh_w, &stx,
                              0, 0, perms_w));

  Inode* file_g = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup(cmount_g, root_g, filename, &file_g, &stx, 0, 0,
                              perms_g));

  constexpr size_t slice = 100;
  constexpr size_t stride = 128;
  constexpr size_t nslots = 32; // one FSCrypt block
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> writes_done{0};

  std::thread getattr_thr([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      struct ceph_statx gstx;
      (void)ceph_ll_getattr(cmount_g, file_g, &gstx, CEPH_STATX_SIZE, 0,
                            perms_g);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  });

  auto writer = [&] {
    uint64_t i = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      const size_t slot = i++ % nslots;
      std::string buf(slice, static_cast<char>('A' + (slot % 26)));
      const int r = ceph_ll_write(cmount_w, fh_w,
                                  static_cast<int64_t>(slot * stride), slice,
                                  buf.data());
      if (r == static_cast<int>(slice)) {
        writes_done.fetch_add(1, std::memory_order_relaxed);
      }
    }
  };

  std::thread w0(writer);
  std::thread w1(writer);

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  uint64_t last_total = 0;
  auto last_progress = std::chrono::steady_clock::now();
  bool hung = false;
  while (std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    const uint64_t total = writes_done.load(std::memory_order_relaxed);
    if (total > last_total) {
      last_total = total;
      last_progress = std::chrono::steady_clock::now();
    } else if (std::chrono::steady_clock::now() - last_progress >
               std::chrono::seconds(12)) {
      hung = true;
      break;
    }
  }

  stop.store(true, std::memory_order_relaxed);
  if (hung) {
    // Deadlocked writers sit in get_caps / acquire_fscrypt_write_gate.
    w0.detach();
    w1.detach();
    getattr_thr.detach();
    EXPECT_FALSE(hung) << "no write progress for 12s under getattr revoke "
                          "(writes_done="
                       << writes_done.load() << ")";
    return;
  }

  w0.join();
  w1.join();
  getattr_thr.join();

  EXPECT_GT(writes_done.load(), 0u);

  ASSERT_EQ(0, ceph_ll_close(cmount_w, fh_w));
  ASSERT_EQ(0, ceph_ll_unlink(cmount_w, root_w, filename, perms_w));
  ceph_shutdown(cmount_w);
  ceph_shutdown(cmount_g);
}

TEST(FSCrypt, ZeroCopyAsyncConcurrentUnalignedWrites)
{
  // Concurrent unaligned writes into one FSCrypt block must not lose slices.
  // Without Client::fscrypt_write_gates, 32x 100-byte async writes into one
  // 4 KiB block report success but a later read finds most slices gone.
  struct ceph_mount_info* cmount = nullptr;
  zc_fscrypt_mount(&cmount);
  UserPerm* perms = ceph_mount_perms(cmount);

  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "zc_concurrent_rmw", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t nwrites = 32;
  constexpr size_t slice = 100;
  constexpr size_t total = nwrites * slice;
  std::vector<ZcWait> waits(nwrites);
  std::vector<ceph_io_completion> comps(nwrites);

  for (size_t i = 0; i < nwrites; ++i) {
    ceph_bufferlist* wbl = ceph_bufferlist_alloc(slice);
    ASSERT_NE(nullptr, wbl);
    struct iovec wiov[1];
    ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
    memset(wiov[0].iov_base, static_cast<int>('A' + (i % 26)), slice);
    comps[i] = ceph_io_completion{zc_io_cb, &waits[i]};
    ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, i * slice, wbl, 0, &comps[i]));
  }

  for (size_t i = 0; i < nwrites; ++i) {
    ASSERT_EQ(static_cast<int64_t>(slice), waits[i].wait())
        << "write " << i << " failed";
  }

  ZcWait rwait;
  struct ceph_io_completion rcomp{zc_io_cb, &rwait};
  ASSERT_EQ(0, ceph_ll_async_read(cmount, fh, 0, total, 0, &rcomp));
  ASSERT_EQ(static_cast<int64_t>(total), rwait.wait());
  ASSERT_NE(nullptr, rwait.data);
  ASSERT_EQ(total, ceph_bufferlist_length(rwait.data));

  struct iovec riov[64];
  int niov = ceph_bufferlist_to_iovec(rwait.data, riov, 64);
  ASSERT_GT(niov, 0);
  size_t pos = 0;
  for (int i = 0; i < niov; ++i) {
    for (size_t j = 0; j < riov[i].iov_len; ++j) {
      const size_t file_off = pos + j;
      const size_t wi = file_off / slice;
      const char expect = static_cast<char>('A' + (wi % 26));
      EXPECT_EQ(expect, static_cast<char*>(riov[i].iov_base)[j])
          << "lost/corrupt slice at off " << file_off;
    }
    pos += riov[i].iov_len;
  }
  EXPECT_EQ(total, pos);
  ceph_bufferlist_put(rwait.data);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "zc_concurrent_rmw", perms));
  ceph_shutdown(cmount);
}

TEST(FSCrypt, ZeroCopyAsyncCloseWhileGateQueued)
{
  // Queued FSCrypt ZC writers that restart after close must release the shared
  // per-inode gate on EBADF (and similar); otherwise the next open/write hangs.
  struct ceph_mount_info* cmount = nullptr;
  zc_fscrypt_mount(&cmount);
  UserPerm* perms = ceph_mount_perms(cmount);

  Inode* root = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount, &root));

  Inode* file = nullptr;
  Fh* fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount, root, "zc_close_queued", 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file, &fh, &stx, 0,
                              0, perms));

  constexpr size_t nwrites = 64;
  constexpr size_t slice = 100;
  std::vector<ZcWait> waits(nwrites);
  std::vector<ceph_io_completion> comps(nwrites);

  for (size_t i = 0; i < nwrites; ++i) {
    ceph_bufferlist* wbl = ceph_bufferlist_alloc(slice);
    ASSERT_NE(nullptr, wbl);
    struct iovec wiov[1];
    ASSERT_EQ(1, ceph_bufferlist_to_iovec(wbl, wiov, 1));
    memset(wiov[0].iov_base, static_cast<int>('A' + (i % 26)), slice);
    comps[i] = ceph_io_completion{zc_io_cb, &waits[i]};
    ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, i * slice, wbl, 0, &comps[i]));
  }

  // Close while writers are in flight / gated. Restarted waiters may see EBADF.
  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  fh = nullptr;

  for (size_t i = 0; i < nwrites; ++i) {
    const int64_t rc = waits[i].wait();
    EXPECT_TRUE(rc == static_cast<int64_t>(slice) || rc == -EBADF)
        << "write " << i << " unexpected result " << rc;
  }

  // Reopen the same inode and submit one unaligned write. If the gate leaked,
  // this hangs behind a stuck inflight owner.
  ASSERT_EQ(0, ceph_ll_open(cmount, file, O_RDWR, &fh, perms));
  ZcWait probe;
  ceph_bufferlist* pbl = ceph_bufferlist_alloc(slice);
  ASSERT_NE(nullptr, pbl);
  struct iovec piov[1];
  ASSERT_EQ(1, ceph_bufferlist_to_iovec(pbl, piov, 1));
  memset(piov[0].iov_base, 0x5a, slice);
  struct ceph_io_completion pcomp{zc_io_cb, &probe};
  ASSERT_EQ(0, ceph_ll_async_write(cmount, fh, 7, pbl, 0, &pcomp));
  ASSERT_TRUE(probe.wait_for(std::chrono::seconds(30)))
      << "probe write timed out — FSCrypt write gate likely leaked after close";
  ASSERT_EQ(static_cast<int64_t>(slice), probe.result);

  ASSERT_EQ(0, ceph_ll_close(cmount, fh));
  ASSERT_EQ(0, ceph_ll_unlink(cmount, root, "zc_close_queued", perms));
  ceph_shutdown(cmount);
}

/**
 * Gate-before-caps on ZeroCopy + caps-before-gate on classic can deadlock
 * under an Fs revoke from a second client (tracker review on 73781): the ZC
 * owner waits in get_caps(Fw) while classic writers hold Fw/Fr waiting for
 * the gate. Use aligned 4 KiB writes so the hang does not need RMW Fr.
 */
TEST(FSCrypt, MixedClassicZcWriteCapRevoke)
{
  struct ceph_mount_info* cmount_w = nullptr;
  fscrypt_mount_no_oc(&cmount_w);
  struct ceph_mount_info* cmount_g = nullptr;
  fscrypt_mount_no_oc(&cmount_g);

  UserPerm* perms_w = ceph_mount_perms(cmount_w);
  UserPerm* perms_g = ceph_mount_perms(cmount_g);
  Inode* root_w = nullptr;
  Inode* root_g = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_w, &root_w));
  ASSERT_EQ(0, ceph_ll_lookup_root(cmount_g, &root_g));

  const char* filename = "mixed_classic_zc_revoke";
  Inode* file_w = nullptr;
  Fh* fh_w = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, ceph_ll_create(cmount_w, root_w, filename, 0666,
                              O_RDWR | O_CREAT | O_TRUNC, &file_w, &fh_w, &stx,
                              0, 0, perms_w));

  Inode* file_g = nullptr;
  ASSERT_EQ(0, ceph_ll_lookup(cmount_g, root_g, filename, &file_g, &stx, 0, 0,
                              perms_g));

  constexpr size_t block = 4096;
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> classic_done{0};
  std::atomic<uint64_t> zc_done{0};

  std::thread getattr_thr([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      struct ceph_statx gstx;
      (void)ceph_ll_getattr(cmount_g, file_g, &gstx, CEPH_STATX_SIZE, 0,
                            perms_g);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  });

  auto classic_worker = [&] {
    std::string buf(block, 'C');
    uint64_t i = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      const int64_t off = static_cast<int64_t>((i++ % 8) * block);
      const int r = ceph_ll_write(cmount_w, fh_w, off, block, buf.data());
      if (r == static_cast<int>(block)) {
        classic_done.fetch_add(1, std::memory_order_relaxed);
      }
    }
  };

  auto zc_worker = [&] {
    uint64_t i = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      ceph_bufferlist* wbl = ceph_bufferlist_alloc(block);
      if (!wbl) {
        continue;
      }
      struct iovec wiov[1];
      if (ceph_bufferlist_to_iovec(wbl, wiov, 1) != 1) {
        ceph_bufferlist_put(wbl);
        continue;
      }
      memset(wiov[0].iov_base, 'Z', block);
      ZcWait wait;
      struct ceph_io_completion comp{zc_io_cb, &wait};
      const int64_t off = static_cast<int64_t>((i++ % 8) * block);
      if (ceph_ll_async_write(cmount_w, fh_w, off, wbl, 0, &comp) != 0) {
        continue;
      }
      if (!wait.wait_for(std::chrono::seconds(20))) {
        // Stall: leave stop for the watchdog; do not spin forever.
        break;
      }
      if (wait.result == static_cast<int64_t>(block)) {
        zc_done.fetch_add(1, std::memory_order_relaxed);
      }
    }
  };

  std::vector<std::thread> writers;
  writers.emplace_back(classic_worker);
  writers.emplace_back(classic_worker);
  writers.emplace_back(zc_worker);
  writers.emplace_back(zc_worker);

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  uint64_t last_total = 0;
  auto last_progress = std::chrono::steady_clock::now();
  bool hung = false;
  while (std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    const uint64_t total =
        classic_done.load(std::memory_order_relaxed) +
        zc_done.load(std::memory_order_relaxed);
    if (total > last_total) {
      last_total = total;
      last_progress = std::chrono::steady_clock::now();
    } else if (std::chrono::steady_clock::now() - last_progress >
               std::chrono::seconds(12)) {
      hung = true;
      break;
    }
  }

  stop.store(true, std::memory_order_relaxed);
  if (hung) {
    // Deadlocked writers sit in get_caps / acquire_fscrypt_write_gate and will
    // never observe stop. Detach so the assertion can fail the test cleanly.
    for (auto& t : writers) {
      t.detach();
    }
    getattr_thr.detach();
    EXPECT_FALSE(hung) << "no write progress for 12s with classic+ZC writers "
                          "under getattr revoke (classic_done="
                       << classic_done.load()
                       << " zc_done=" << zc_done.load() << ")";
    return;
  }

  for (auto& t : writers) {
    t.join();
  }
  getattr_thr.join();

  EXPECT_GT(classic_done.load(), 0u);
  EXPECT_GT(zc_done.load(), 0u);

  ASSERT_EQ(0, ceph_ll_close(cmount_w, fh_w));
  ASSERT_EQ(0, ceph_ll_unlink(cmount_w, root_w, filename, perms_w));
  ceph_shutdown(cmount_w);
  ceph_shutdown(cmount_g);
}

#endif

int main(int argc, char **argv)
{
  int r;
#if defined(__linux__)
  r = update_root_mode();
  if (r < 0)
    exit(1);
#endif
  ::testing::InitGoogleTest(&argc, argv);

  srand(getpid());

  r = rados_create(&cluster, NULL);
  if (r < 0)
    exit(1);

  r = rados_conf_read_file(cluster, NULL);
  if (r < 0)
    exit(1);

  rados_conf_parse_env(cluster, NULL);
  r = rados_connect(cluster);
  if (r < 0)
    exit(1);

#if defined(__linux__)
  r = init_fscrypt();
  if (r < 0)
    exit(1);
#endif
  // toggle the bool only after we are ready to run tests
  fscrypt_enabled = true;
  r = RUN_ALL_TESTS();

  rados_shutdown(cluster);

  return r;
}
