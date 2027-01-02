// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2021 Red Hat Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/compat.h"
#include "gtest/gtest.h"
#include "include/cephfs/libcephfs.h"
#include "include/fs_types.h"
#include "mds/mdstypes.h"
#include "include/stat.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <dirent.h>
#include <sys/uio.h>
#include <sys/time.h>
#include <string.h>

#ifndef _WIN32
#include <sys/resource.h>
#endif

#include "common/Clock.h"
#include "common/ceph_json.h"

#ifdef __linux__
#include <limits.h>
#include <sys/xattr.h>
#endif

#include <fmt/format.h>
#include <map>
#include <vector>
#include <thread>
#include <regex>
#include <string>

using namespace std;

TEST(LibCephFS, LayoutVerifyDefaultLayout) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d0/subdir", 0777));

  {
    char value[1024] = "";
    int r = 0;

    // check for default layout
    r = ceph_getxattr(cmount, "/", "ceph.dir.layout.json", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    std::clog << "layout:" << value << std::endl;
    ASSERT_STRNE((char*)NULL, strstr(value, "\"inheritance\": \"@default\""));
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0/subdir"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, LayoutSetAndVerifyNewAndInheritedLayout) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d0/subdir", 0777));

  std::string pool_name_set;

  {
    char value[1024] = "";
    int r = 0;

    r = ceph_getxattr(cmount, "/", "ceph.dir.layout.json", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);

    JSONParser json_parser;
    ASSERT_EQ(json_parser.parse(value, r), 1);
    ASSERT_EQ(json_parser.is_object(), 1);

    std::string pool_name;

    JSONDecoder::decode_json("pool_name", pool_name, &json_parser, true);

    pool_name_set = pool_name;

    // set a new layout
    std::string new_layout;
    new_layout += "{";
    new_layout += "\"stripe_unit\": 65536, ";
    new_layout += "\"stripe_count\": 1, ";
    new_layout += "\"object_size\": 65536, ";
    new_layout += "\"pool_name\": \"" + pool_name + "\"";
    new_layout +=  "}";

    ASSERT_EQ(0, ceph_setxattr(cmount, "test/d0", "ceph.dir.layout.json", (void*)new_layout.c_str(), new_layout.length(), XATTR_CREATE));
  }

  {
    char value[1024] = "";
    int r = 0;

    r = ceph_getxattr(cmount, "test/d0", "ceph.dir.layout.json", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    std::clog << "layout:" << value << std::endl;

    JSONParser json_parser;
    ASSERT_EQ(json_parser.parse(value, r), 1);
    ASSERT_EQ(json_parser.is_object(), 1);

    int64_t object_size;
    int64_t stripe_unit;
    int64_t stripe_count;
    std::string pool_name;
    std::string inheritance;

    JSONDecoder::decode_json("pool_name", pool_name, &json_parser, true);
    JSONDecoder::decode_json("object_size", object_size, &json_parser, true);
    JSONDecoder::decode_json("stripe_unit", stripe_unit, &json_parser, true);
    JSONDecoder::decode_json("stripe_count", stripe_count, &json_parser, true);
    JSONDecoder::decode_json("inheritance", inheritance, &json_parser, true);

    // now verify the layout
    ASSERT_EQ(pool_name.compare(pool_name_set), 0);
    ASSERT_EQ(object_size, 65536);
    ASSERT_EQ(stripe_unit, 65536);
    ASSERT_EQ(stripe_count, 1);
    ASSERT_EQ(inheritance.compare("@set"), 0);
  }

  {
    char value[1024] = "";
    int r = 0;

    JSONParser json_parser;
    std::string inheritance;

    // now check that the subdir layout is inherited
    r = ceph_getxattr(cmount, "test/d0/subdir", "ceph.dir.layout.json", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    std::clog << "layout:" << value << std::endl;
    ASSERT_EQ(json_parser.parse(value, r), 1);
    ASSERT_EQ(json_parser.is_object(), 1);
    JSONDecoder::decode_json("inheritance", inheritance, &json_parser, true);
    ASSERT_EQ(inheritance.compare("@inherited"), 0);
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0/subdir"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, LayoutSetBadJSON) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d0/subdir", 0777));

  {
    // set a new layout and verify the same
    const char *new_layout = "" // bad json without starting brace
      "\"stripe_unit\": 65536, "
      "\"stripe_count\": 1, "
      "\"object_size\": 65536, "
      "\"pool_name\": \"cephfs.a.data\", "
      "}";
    // try to set a malformed JSON, eg. without an open brace
    ASSERT_EQ(-EINVAL, ceph_setxattr(cmount, "test/d0", "ceph.dir.layout.json", (void*)new_layout, strlen(new_layout), XATTR_CREATE));
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0/subdir"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, LayoutSetBadPoolName) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d0/subdir", 0777));

  {
    // try setting a bad pool name
    ASSERT_EQ(-EINVAL, ceph_setxattr(cmount, "test/d0", "ceph.dir.layout.pool_name", (void*)"UglyPoolName", 12, XATTR_CREATE));
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0/subdir"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, LayoutSetBadPoolId) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d0/subdir", 0777));

  {
    // try setting a bad pool id
    ASSERT_EQ(-EINVAL, ceph_setxattr(cmount, "test/d0", "ceph.dir.layout.pool_id", (void*)"300", 3, XATTR_CREATE));
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0/subdir"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, LayoutSetInvalidFieldName) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d0/subdir", 0777));

  {
    // try to set in invalid field
    ASSERT_EQ(-ENODATA, ceph_setxattr(cmount, "test/d0", "ceph.dir.layout.bad_field", (void*)"300", 3, XATTR_CREATE));
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0/subdir"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d0"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, GetAndSetDirPin) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d1", 0777));

  {
    char value[1024] = "";
    int r = ceph_getxattr(cmount, "test/d1", "ceph.dir.pin", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    ASSERT_STREQ("-1", value);
  }

  {
    char value[1024] = "";
    int r = -1;

    ASSERT_EQ(0, ceph_setxattr(cmount, "test/d1", "ceph.dir.pin", (void*)"1", 1, XATTR_CREATE));

    r = ceph_getxattr(cmount, "test/d1", "ceph.dir.pin", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    ASSERT_STREQ("1", value);
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d1"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, GetAndSetDirDistribution) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d2", 0777));

  {
    char value[1024] = "";
    int r = ceph_getxattr(cmount, "test/d2", "ceph.dir.pin.distributed", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    ASSERT_STREQ("0", value);
  }

  {
    char value[1024] = "";
    int r = -1;

    ASSERT_EQ(0, ceph_setxattr(cmount, "test/d2", "ceph.dir.pin.distributed", (void*)"1", 1, XATTR_CREATE));

    r = ceph_getxattr(cmount, "test/d2", "ceph.dir.pin.distributed", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    ASSERT_STREQ("1", value);
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d2"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, GetAndSetDirRandom) {

  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  ASSERT_EQ(0, ceph_mkdirs(cmount, "test/d3", 0777));

  {
    char value[1024] = "";
    int r = ceph_getxattr(cmount, "test/d3", "ceph.dir.pin.random", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    ASSERT_STREQ("0", value);
  }

  {
    double val = (double)1.0/(double)128.0;
    std::stringstream ss;
    ss << val;
    ASSERT_EQ(0, ceph_setxattr(cmount, "test/d3", "ceph.dir.pin.random", (void*)ss.str().c_str(), strlen(ss.str().c_str()), XATTR_CREATE));

    char value[1024] = "";
    int r = -1;

    r = ceph_getxattr(cmount, "test/d3", "ceph.dir.pin.random", (void*)value, sizeof(value));
    ASSERT_GT(r, 0);
    ASSERT_LT(r, sizeof value);
    ASSERT_STREQ(ss.str().c_str(), value);
  }

  ASSERT_EQ(0, ceph_rmdir(cmount, "test/d3"));
  ASSERT_EQ(0, ceph_rmdir(cmount, "test"));

  ceph_shutdown(cmount);
}

TEST(LibCephFS, FsCrypt) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, NULL), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, NULL), 0);
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(ceph_mount(cmount, NULL), 0);

  char test_xattr_file[NAME_MAX];
  sprintf(test_xattr_file, "test_fscrypt_%d", getpid());
  int fd = ceph_open(cmount, test_xattr_file, O_RDWR|O_CREAT, 0666);
  ASSERT_GT(fd, 0);

  uint64_t size = 64;
  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "ceph.fscrypt.auth", "foo", 3, XATTR_CREATE));
  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "ceph.fscrypt.file", &size, sizeof(size), XATTR_CREATE));

  char buf[64];
  ASSERT_EQ(3, ceph_fgetxattr(cmount, fd, "ceph.fscrypt.auth", buf, sizeof(buf)));
  ASSERT_EQ(sizeof(size), ceph_fgetxattr(cmount, fd, "ceph.fscrypt.file", buf, sizeof(buf)));
  ASSERT_EQ(0, ceph_close(cmount, fd));

  ASSERT_EQ(0, ceph_unmount(cmount));
  ASSERT_EQ(0, ceph_mount(cmount, NULL));

  fd = ceph_open(cmount, test_xattr_file, O_RDWR, 0666);
  ASSERT_GT(fd, 0);
  ASSERT_EQ(3, ceph_fgetxattr(cmount, fd, "ceph.fscrypt.auth", buf, sizeof(buf)));
  ASSERT_EQ(sizeof(size), ceph_fgetxattr(cmount, fd, "ceph.fscrypt.file", buf, sizeof(buf)));

  ASSERT_EQ(0, ceph_close(cmount, fd));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

#define ACL_EA_ACCESS  "system.posix_acl_access"
#define ACL_EA_DEFAULT "system.posix_acl_default"

TEST(LibCephFS, Removexattr) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, NULL), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, NULL), 0);
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(ceph_mount(cmount, NULL), 0);

  char test_xattr_file[NAME_MAX];
  sprintf(test_xattr_file, "test_removexattr_%d", getpid());
  int fd = ceph_open(cmount, test_xattr_file, O_RDWR|O_CREAT, 0666);
  ASSERT_GT(fd, 0);

  // remove xattr
  ASSERT_EQ(-ENODATA, ceph_fremovexattr(cmount, fd, "user.remove.xattr"));
  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "user.remove.xattr", "foo", 3, XATTR_CREATE));
  ASSERT_EQ(0, ceph_fremovexattr(cmount, fd, "user.remove.xattr"));

  // remove xattr via setxattr & XATTR_REPLACE
  ASSERT_EQ(-ENODATA, ceph_fsetxattr(cmount, fd, "user.remove.xattr", nullptr, 0, XATTR_REPLACE));
  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "user.remove.xattr", "foo", 3, XATTR_CREATE));
  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "user.remove.xattr", nullptr, 0, XATTR_REPLACE));

  // ACL_EA_ACCESS and ACL_EA_DEFAULT are special and will always return success.
  // If the corresponding attributes exist already the first one will remove it
  // and the second one will remove the non-existing acl attributes.
  ASSERT_EQ(0, ceph_fremovexattr(cmount, fd, ACL_EA_ACCESS));
  ASSERT_EQ(0, ceph_fremovexattr(cmount, fd, ACL_EA_ACCESS));
  ASSERT_EQ(0, ceph_fremovexattr(cmount, fd, ACL_EA_DEFAULT));
  ASSERT_EQ(0, ceph_fremovexattr(cmount, fd, ACL_EA_DEFAULT));

  ASSERT_EQ(0, ceph_close(cmount, fd));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

static int get_auth_mds(struct ceph_mount_info *cmount, const char *path, long *rank)
{
  char value[64];
  int r = ceph_getxattr(cmount, path, "ceph.auth_mds", (void*)value, sizeof(value) - 1);
  if (r <= 0) {
    return r ? r : -ENODATA;
  }
  value[r] = '\0';
  char *end = nullptr;
  *rank = strtol(value, &end, 10);
  if (end == value || *end != '\0') {
    return -EINVAL;
  }
  return r;
}

TEST(LibCephFS, GetAuthMds) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, NULL), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, NULL), 0);
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(ceph_mount(cmount, NULL), 0);

  char test_dir[NAME_MAX];
  sprintf(test_dir, "test_auth_mds_dir_%d", getpid());
  ASSERT_EQ(0, ceph_mkdir(cmount, test_dir, 0777));

  // this suite runs with one active MDS, so pin the directory to rank 0
  ASSERT_EQ(0, ceph_setxattr(cmount, test_dir, "ceph.dir.pin", "0", 1, 0));

  char test_file[PATH_MAX];
  sprintf(test_file, "%s/file", test_dir);
  int fd = ceph_open(cmount, test_file, O_RDWR|O_CREAT, 0666);
  ASSERT_GT(fd, 0);

  // The pin is stored when setxattr returns, but the subtree moves later,
  // so poll until the vxattr shows the pinned rank.
  const char *paths[] = {test_dir, test_file};
  for (const char *path : paths) {
    long rank = -1;
    int r = 0;
    for (int i = 0; i < 30; ++i) {
      r = get_auth_mds(cmount, path, &rank);
      ASSERT_GT(r, 0);
      if (rank == 0) {
        break;
      }
      sleep(1);
    }
    ASSERT_EQ(0, rank);

    // a zero-sized buffer returns the length of the value
    ASSERT_EQ(r, ceph_getxattr(cmount, path, "ceph.auth_mds", nullptr, 0));

    // the vxattr is read-only
    ASSERT_EQ(-EOPNOTSUPP, ceph_setxattr(cmount, path, "ceph.auth_mds", "0", 1, 0));
    ASSERT_EQ(-EOPNOTSUPP, ceph_removexattr(cmount, path, "ceph.auth_mds"));
  }

  // the same rank through an open file handle
  {
    char value[64];
    int r = ceph_fgetxattr(cmount, fd, "ceph.auth_mds", (void*)value, sizeof(value) - 1);
    ASSERT_GT(r, 0);
    value[r] = '\0';
    ASSERT_STREQ("0", value);
  }

  ASSERT_EQ(0, ceph_close(cmount, fd));
  ASSERT_EQ(0, ceph_unlink(cmount, test_file));
  ASSERT_EQ(0, ceph_rmdir(cmount, test_dir));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, MksnapSubvolumeSnapshotVisibility) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));
  
  const char* SNAPSHOT_VISIBILITY_CONFIG = 
  "client_respect_subvolume_snapshot_visibility";
  const char* SNAPSHOT_VISIBILITY_VXATTR =
  "ceph.dir.subvolume.snaps.visible";

  // client should respect subvolume snapshot visibility
  ASSERT_EQ(0, ceph_conf_set(cmount, SNAPSHOT_VISIBILITY_CONFIG, "true"));

  const char *subvol_path = "subvol_test_mksnap";
  ASSERT_EQ(0, ceph_mkdir(cmount, subvol_path, 0777));

  // set the subvolume vxattr on the subvol_path
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, "ceph.dir.subvolume",
    (void*)"1", 1, XATTR_CREATE));
  
  // try mksnap
  ASSERT_EQ(0, ceph_mksnap(cmount, subvol_path, "snap1", 0777, nullptr, 0));

  // disable snapshot visibility
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, SNAPSHOT_VISIBILITY_VXATTR,
    (void*)"0", 1, XATTR_CREATE));

  // should not be able to create snap2
  ASSERT_EQ(-1, ceph_mksnap(cmount, subvol_path, "snap2", 0777, nullptr, 0));

  // enable snapshot visibility
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, SNAPSHOT_VISIBILITY_VXATTR,
    (void*)"1", 1, XATTR_CREATE));
  
  // now snap2 should get created
  ASSERT_EQ(0, ceph_mksnap(cmount, subvol_path, "snap2", 0777, nullptr, 0));

  // setting to false (FYI, default config value is false)
  ASSERT_EQ(0, ceph_conf_set(cmount, SNAPSHOT_VISIBILITY_CONFIG, "false"));
  // since client doesn't respect subvolume's snapshot visibility, mksnap
  // should go through irrespective of ceph.dir.subvolume.snaps.visible
  // set to 0.
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, SNAPSHOT_VISIBILITY_VXATTR,
    (void*)"0", 1, XATTR_CREATE));
  
  // snap3 should get created
  ASSERT_EQ(0, ceph_mksnap(cmount, subvol_path, "snap3", 0777, nullptr, 0));

  // cleanup
  ASSERT_EQ(0, ceph_rmsnap(cmount, subvol_path, "snap1"));
  ASSERT_EQ(0, ceph_rmsnap(cmount, subvol_path, "snap2"));
  ASSERT_EQ(0, ceph_rmsnap(cmount, subvol_path, "snap3"));
  ASSERT_EQ(0, ceph_rmdir(cmount, subvol_path));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, RmsnapSubvolumeSnapshotVisibility) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(0, ceph_create(&cmount, NULL));
  ASSERT_EQ(0, ceph_conf_read_file(cmount, NULL));
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(0, ceph_mount(cmount, "/"));

  const char* SNAPSHOT_VISIBILITY_CONFIG =
  "client_respect_subvolume_snapshot_visibility";
  const char* SNAPSHOT_VISIBILITY_VXATTR =
  "ceph.dir.subvolume.snaps.visible";

  // client should respect subvolume snapshot visibility
  ASSERT_EQ(0, ceph_conf_set(cmount, SNAPSHOT_VISIBILITY_CONFIG, "true"));

  const char *subvol_path = "subvol_test_rmsnap";
  ASSERT_EQ(0, ceph_mkdir(cmount, subvol_path, 0777));

  // set the subvolume vxattr on the subvol_path
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, "ceph.dir.subvolume",
    (void*)"1", 1, XATTR_CREATE));
  
  ASSERT_EQ(0, ceph_mksnap(cmount, subvol_path, "snap1", 0777, nullptr, 0));
  ASSERT_EQ(0, ceph_mksnap(cmount, subvol_path, "snap2", 0777, nullptr, 0));
  ASSERT_EQ(0, ceph_mksnap(cmount, subvol_path, "snap3", 0777, nullptr, 0));

  // disable snapshot visibility
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, SNAPSHOT_VISIBILITY_VXATTR,
    (void*)"0", 1, XATTR_CREATE));

  // should not be able to remove snaps
  ASSERT_EQ(-1, ceph_rmsnap(cmount, subvol_path, "snap1"));
  ASSERT_EQ(-1, ceph_rmsnap(cmount, subvol_path, "snap2"));

  // enable snapshot visibility
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, SNAPSHOT_VISIBILITY_VXATTR,
    (void*)"1", 1, XATTR_CREATE));

  // should be able to remove snaps
  ASSERT_EQ(0, ceph_rmsnap(cmount, subvol_path, "snap1"));
  ASSERT_EQ(0, ceph_rmsnap(cmount, subvol_path, "snap2"));

  // setting to false (FYI, default config value is false)
  ASSERT_EQ(0, ceph_conf_set(cmount, SNAPSHOT_VISIBILITY_CONFIG, "false"));
  // since client doesn't respect subvolume's snapshot visibility, rmsnap
  // should go through irrespective of ceph.dir.subvolume.snaps.visible
  // set to 0.
  ASSERT_EQ(0, ceph_setxattr(cmount, subvol_path, SNAPSHOT_VISIBILITY_VXATTR,
    (void*)"0", 1, XATTR_CREATE));
  // rmsnap should go through
  ASSERT_EQ(0, ceph_rmsnap(cmount, subvol_path, "snap3"));

  // cleanup
  ASSERT_EQ(0, ceph_rmdir(cmount, subvol_path));
  ceph_shutdown(cmount);
}

TEST(LibCephFS, AlternateName) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, NULL), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, NULL), 0);
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(ceph_mount(cmount, NULL), 0);

  char test_xattr_file[NAME_MAX];
  sprintf(test_xattr_file, "test_fscrypt_%d", getpid());
  int fd = ceph_open(cmount, test_xattr_file, O_RDWR|O_CREAT, 0666);
  ASSERT_GT(fd, 0);

  // check to ensure this fails as we do not have proper configs set to enter this mode
  ASSERT_EQ(-EPERM, ceph_fsetxattr(cmount, fd, "ceph.alternate_name", "foo", 3, XATTR_CREATE));

  // set proper confs
  ASSERT_EQ(ceph_conf_set(cmount, "client_fscrypt_as", "false"), 0);
  ASSERT_EQ(ceph_conf_set(cmount, "client_alternate_name_visible", "true"), 0);
  char buf[64];
  ASSERT_EQ(-ENODATA, ceph_fgetxattr(cmount, fd, "ceph.alternate_name", buf, sizeof(buf)));
  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "ceph.alternate_name", "foo", 3, XATTR_CREATE));

  ASSERT_EQ(0, ceph_unmount(cmount));
  ASSERT_EQ(0, ceph_mount(cmount, NULL));

  // Respawn rank 0 to verify replay state of empty to not empty.
  const char *cmd[1] = {"{\"prefix\": \"respawn\"}"};
  char *outbuf = nullptr, *outs = nullptr;
  size_t outbuf_len = 0, outs_len = 0;
  int ret = ceph_mds_command(cmount, "0", cmd, 1, nullptr, 0,
                            &outbuf, &outbuf_len, &outs, &outs_len);

  bool exiting = (ret == 0 && outbuf && outbuf_len > 0 &&
                  std::string(outbuf, outbuf_len).find("Respawning") != std::string::npos &&
                  outs_len == 0);
  ASSERT_EQ(exiting, true);

  if (outbuf) ceph_buffer_free(outbuf);
  if (outs) ceph_buffer_free(outs);

  // sleep some time to wait for mds to respawn
  std::this_thread::sleep_for(10s);

  fd = ceph_open(cmount, test_xattr_file, O_RDWR, 0666);
  ASSERT_GT(fd, 0);

  ASSERT_EQ(3, ceph_fgetxattr(cmount, fd, "ceph.alternate_name", buf, sizeof(buf)));
  ASSERT_EQ(0, memcmp("foo", buf, 3));

  ASSERT_EQ(0, ceph_fsetxattr(cmount, fd, "ceph.alternate_name", "foo", 3, XATTR_REPLACE));
  ASSERT_EQ(-EPERM, ceph_fsetxattr(cmount, fd, "ceph.alternate_name", "bar", 3, XATTR_REPLACE));

  ASSERT_EQ(-EINVAL, ceph_fremovexattr(cmount, fd, "ceph.alternate_name"));
  ASSERT_EQ(3, ceph_fgetxattr(cmount, fd, "ceph.alternate_name", buf, sizeof(buf)));
  ASSERT_EQ(0, memcmp("foo", buf, 3));

  ASSERT_EQ(0, ceph_close(cmount, fd));
  ASSERT_EQ(0, ceph_unlink(cmount, test_xattr_file));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}

// alternate_name is per dentry. Setting it through one hardlink must
// leave the other link unchanged.
TEST(LibCephFS, AlternateNameHardlink) {
  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, NULL), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, NULL), 0);
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, NULL));
  ASSERT_EQ(ceph_mount(cmount, NULL), 0);

  ASSERT_EQ(ceph_conf_set(cmount, "client_fscrypt_as", "false"), 0);
  ASSERT_EQ(ceph_conf_set(cmount, "client_alternate_name_visible", "true"), 0);

  char dir_a[NAME_MAX];
  char dir_b[NAME_MAX];
  char file_path[NAME_MAX];
  char link_path[NAME_MAX];
  char snap_link_path[NAME_MAX];
  snprintf(dir_a, sizeof(dir_a), "altname_a_%d", getpid());
  snprintf(dir_b, sizeof(dir_b), "altname_b_%d", getpid());
  snprintf(file_path, sizeof(file_path), "%s/file", dir_a);
  snprintf(link_path, sizeof(link_path), "%s/link", dir_b);
  snprintf(snap_link_path, sizeof(snap_link_path), "%s/.snap/snap1/link", dir_b);

  ASSERT_EQ(0, ceph_mkdir(cmount, dir_a, 0777));
  ASSERT_EQ(0, ceph_mkdir(cmount, dir_b, 0777));

  int fd = ceph_open(cmount, file_path, O_RDWR|O_CREAT, 0666);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(0, ceph_close(cmount, fd));
  ASSERT_EQ(0, ceph_link(cmount, file_path, link_path));
  // Snapshot the hardlink while its alternate_name is still empty.
  ASSERT_EQ(0, ceph_mksnap(cmount, dir_b, "snap1", 0755, nullptr, 0));

  const char *xattr = "ceph.alternate_name";
  const char *link_value = "from-link";
  const char *file_value = "from-file";
  char buf[64];

  ASSERT_EQ(0, ceph_setxattr(cmount, link_path, xattr, link_value, strlen(link_value), 0));

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ((int)strlen(link_value), ceph_getxattr(cmount, link_path, xattr, buf, sizeof(buf)));
  ASSERT_EQ(0, memcmp(buf, link_value, strlen(link_value)));

  // The cow clone keeps the pre-update name.
  ASSERT_EQ(-ENODATA, ceph_getxattr(cmount, snap_link_path, xattr, buf, sizeof(buf)));

  ASSERT_EQ(-ENODATA, ceph_getxattr(cmount, file_path, xattr, buf, sizeof(buf)));

  ASSERT_EQ(0, ceph_setxattr(cmount, file_path, xattr, file_value, strlen(file_value), 0));

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ((int)strlen(file_value), ceph_getxattr(cmount, file_path, xattr, buf, sizeof(buf)));
  ASSERT_EQ(0, memcmp(buf, file_value, strlen(file_value)));

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ((int)strlen(link_value), ceph_getxattr(cmount, link_path, xattr, buf, sizeof(buf)));
  ASSERT_EQ(0, memcmp(buf, link_value, strlen(link_value)));

  ASSERT_EQ(0, ceph_rmsnap(cmount, dir_b, "snap1"));
  ASSERT_EQ(0, ceph_unlink(cmount, link_path));
  ASSERT_EQ(0, ceph_unlink(cmount, file_path));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_b));
  ASSERT_EQ(0, ceph_rmdir(cmount, dir_a));
  ASSERT_EQ(0, ceph_unmount(cmount));
  ceph_shutdown(cmount);
}
