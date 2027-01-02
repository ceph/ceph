// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Tests for Ceph delegation handling
 *
 * (c) 2017, Jeff Layton <jlayton@redhat.com>
 */

#include "gtest/gtest.h"
#include "include/compat.h"
#include "include/cephfs/libcephfs.h"
#include "include/fs_types.h"
#include "include/stat.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <dirent.h>
#include <sys/uio.h>
#include <libgen.h>
#include <stdlib.h>
#include <cstring>

#ifdef __linux__
#include <sys/xattr.h>
#include <limits.h>
#endif

#include <map>
#include <string>
#include <vector>
#include <thread>
#include <atomic>
#include <chrono>
#include <future>

#define	CEPHFS_RECLAIM_TIMEOUT		60

/* execl argv[1] for ReclaimResetAfterMDSFailover child */
static const char DYING_FAILOVER[] = "--failover";
/* execl argv[1] for the ReclaimLocks child */
static const char DYING_LOCKS[] = "--locks";

/* The two ranges that the dying client locks: start and length. */
static const off_t LOCK_A[] = {0, 10};
static const off_t LOCK_B[] = {100, 10};

static int try_lock(struct ceph_mount_info *cmount, Fh *fh, const off_t *range,
		    uint64_t owner)
{
  struct flock fl;

  memset(&fl, 0, sizeof(fl));
  fl.l_type = F_WRLCK;
  fl.l_whence = SEEK_SET;
  fl.l_start = range[0];
  fl.l_len = range[1];
  return ceph_ll_setlk(cmount, fh, &fl, owner, 0);
}

static int dying_client(int argc, char **argv)
{
  struct ceph_mount_info *cmount;

  /* Caller must pass in the uuid */
  if (argc < 2)
    return 1;

  if (ceph_create(&cmount, nullptr) != 0)
    return 1;

  if (ceph_conf_read_file(cmount, nullptr) != 0)
    return 1;

  if (ceph_conf_parse_env(cmount, nullptr) != 0)
    return 1;

  if (ceph_init(cmount) != 0)
    return 1;

  ceph_set_session_timeout(cmount, CEPHFS_RECLAIM_TIMEOUT);

  if (ceph_start_reclaim(cmount, argv[1], CEPH_RECLAIM_RESET) != -ENOENT)
    return 1;

  ceph_set_uuid(cmount, argv[1]);

  if (ceph_mount(cmount, "/") != 0)
    return 1;

  Inode *root, *file;
  if (ceph_ll_lookup_root(cmount, &root) != 0)
    return 1;

  Fh *fh;
  struct ceph_statx stx;
  UserPerm *perms = ceph_mount_perms(cmount);

  if (ceph_ll_create(cmount, root, argv[1], 0666, O_RDWR|O_CREAT|O_EXCL,
		      &file, &fh, &stx, 0, 0, perms) != 0)
    return 1;

  return 0;
}

static int dying_client_failover(const char *uuid)
{
  struct ceph_mount_info *cmount;

  if (ceph_create(&cmount, nullptr) != 0) {
    return 1;
  }
  if (ceph_conf_read_file(cmount, nullptr) != 0) {
    return 1;
  }
  if (ceph_conf_parse_env(cmount, nullptr) != 0) {
    return 1;
  }
  if (ceph_init(cmount) != 0) {
    return 1;
  }

  ceph_set_session_timeout(cmount, 300);

  if (ceph_start_reclaim(cmount, uuid, CEPH_RECLAIM_RESET) != -ENOENT) {
    return 1;
  }

  ceph_set_uuid(cmount, uuid);

  if (ceph_mount(cmount, "/") != 0) {
    return 1;
  }

  if (ceph_mkdir(cmount, "/reclaim_failover_test", 0755) != 0 && errno != EEXIST) {
    return 1;
  }

  int fd = ceph_open(cmount, "/reclaim_failover_test/testfile",
    O_RDWR|O_CREAT, 0644);
  if (fd < 0) {
    return 1;
  }

  if (ceph_write(cmount, fd, "hello", 5, 0) < 0) {
    return 1;
  }

  if (ceph_fsync(cmount, fd, 0) != 0) {
    return 1;
  }

  /*since this is called from the child inside an execl(), returning from here
    without cloing fd would mimic client crash*/
  return 0;
}

/* Takes two file locks and exits without unmounting. */
static int dying_client_locks(const char *uuid)
{
  struct ceph_mount_info *cmount;

  if (ceph_create(&cmount, nullptr) != 0)
    return 1;
  if (ceph_conf_read_file(cmount, nullptr) != 0)
    return 1;
  if (ceph_conf_parse_env(cmount, nullptr) != 0)
    return 1;
  if (ceph_init(cmount) != 0)
    return 1;

  ceph_set_session_timeout(cmount, CEPHFS_RECLAIM_TIMEOUT);

  if (ceph_start_reclaim(cmount, uuid, CEPH_RECLAIM_RESET) != -ENOENT)
    return 1;
  ceph_finish_reclaim(cmount);
  ceph_set_uuid(cmount, uuid);

  if (ceph_mount(cmount, "/") != 0)
    return 1;

  Inode *root, *file;
  if (ceph_ll_lookup_root(cmount, &root) != 0)
    return 1;

  Fh *fh;
  struct ceph_statx stx;
  UserPerm *perms = ceph_mount_perms(cmount);

  if (ceph_ll_create(cmount, root, uuid, 0666, O_RDWR|O_CREAT|O_EXCL,
		     &file, &fh, &stx, 0, 0, perms) != 0)
    return 1;
  if (try_lock(cmount, fh, LOCK_A, 1) != 0)
    return 1;
  if (try_lock(cmount, fh, LOCK_B, 1) != 0)
    return 1;
  if (ceph_ll_fsync(cmount, fh, 0) != 0)
    return 1;

  return 0;
}

static void run_dying_client(const char *how, const char *uuid)
{
  const char *exe = "/proc/self/exe";
  pid_t pid = fork();

  ASSERT_GE(pid, 0);
  if (pid == 0) {
    errno = 0;
    execl(exe, exe, how, uuid, nullptr);
    _exit(1);
  }

  int status = 0;
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  ASSERT_EQ(WEXITSTATUS(status), 0);
}

static void mount_other(struct ceph_mount_info **cmount, const char *name,
			Fh **fh)
{
  ASSERT_EQ(ceph_create(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(*cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(*cmount, nullptr), 0);
  ASSERT_EQ(ceph_mount(*cmount, "/"), 0);

  Inode *root, *file;
  struct ceph_statx stx;
  UserPerm *perms = ceph_mount_perms(*cmount);

  ASSERT_EQ(ceph_ll_lookup_root(*cmount, &root), 0);
  ASSERT_EQ(ceph_ll_lookup(*cmount, root, name, &file, &stx, 0, 0, perms), 0);
  ASSERT_EQ(ceph_ll_open(*cmount, file, O_RDWR, fh, perms), 0);
}

static void mount_successor(struct ceph_mount_info **cmount, const char *uuid,
			    unsigned flags, int expect, Fh **fh)
{
  ASSERT_EQ(ceph_create(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(*cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(*cmount, nullptr), 0);
  ASSERT_EQ(ceph_init(*cmount), 0);
  ceph_set_session_timeout(*cmount, CEPHFS_RECLAIM_TIMEOUT);
  ASSERT_EQ(ceph_start_reclaim(*cmount, uuid, flags), expect);
  ceph_set_uuid(*cmount, uuid);
  ASSERT_EQ(ceph_mount(*cmount, "/"), 0);

  if (!fh)
    return;

  Inode *root, *file;
  struct ceph_statx stx;
  UserPerm *perms = ceph_mount_perms(*cmount);

  ASSERT_EQ(ceph_ll_lookup_root(*cmount, &root), 0);
  ASSERT_EQ(ceph_ll_lookup(*cmount, root, uuid, &file, &stx, 0, 0, perms), 0);
  ASSERT_EQ(ceph_ll_open(*cmount, file, O_RDWR, fh, perms), 0);
}

/*
 * CEPH_RECLAIM_LOCKS: nobody else gets a lock of the old session before the
 * successor has had the chance to set it again, and those that it does not
 * set are released when it says that it has finished.
 */
TEST(LibCephFS, ReclaimLocks) {
  char uuid[256];

  sprintf(uuid, "reclaimlocks:%x", getpid());
  run_dying_client(DYING_LOCKS, uuid);

  struct ceph_mount_info *other, *cmount;
  Fh *other_fh, *fh;

  mount_successor(&cmount, uuid, CEPH_RECLAIM_LOCKS, 0, &fh);

  /*
   * Only now can another client open the file: before, the MDS would have
   * waited for the dead client to give its caps back. The old session is
   * gone, its locks are not.
   */
  mount_other(&other, uuid, &other_fh);
  ASSERT_EQ(try_lock(other, other_fh, LOCK_A, 2), -EAGAIN);
  ASSERT_EQ(try_lock(other, other_fh, LOCK_B, 2), -EAGAIN);

  /* the successor sets one of the two again */
  ASSERT_EQ(try_lock(cmount, fh, LOCK_A, 1), 0);
  ASSERT_EQ(try_lock(other, other_fh, LOCK_B, 2), -EAGAIN);

  ceph_finish_reclaim(cmount);

  /* the one that was set again stays, the other one is free */
  ASSERT_EQ(try_lock(other, other_fh, LOCK_A, 2), -EAGAIN);
  int r = -EAGAIN;
  for (int i = 0; i < 50 && r == -EAGAIN; i++) {
    r = try_lock(other, other_fh, LOCK_B, 2);
    if (r == -EAGAIN)
      usleep(100000);
  }
  ASSERT_EQ(r, 0);

  ceph_unmount(cmount);
  ceph_release(cmount);
  ceph_unmount(other);
  ceph_release(other);
}

/* Without CEPH_RECLAIM_LOCKS the locks go with the old session. */
TEST(LibCephFS, ReclaimResetDropsLocks) {
  char uuid[256];

  sprintf(uuid, "reclaimdrops:%x", getpid());
  run_dying_client(DYING_LOCKS, uuid);

  struct ceph_mount_info *other, *cmount;
  Fh *other_fh;

  mount_successor(&cmount, uuid, CEPH_RECLAIM_RESET, 0, nullptr);
  mount_other(&other, uuid, &other_fh);
  ASSERT_EQ(try_lock(other, other_fh, LOCK_A, 2), 0);
  ASSERT_EQ(try_lock(other, other_fh, LOCK_B, 2), 0);

  ceph_unmount(cmount);
  ceph_release(cmount);
  ceph_unmount(other);
  ceph_release(other);
}

/* There is nothing to keep when there is no session with that uuid. */
TEST(LibCephFS, ReclaimLocksNoSession) {
  char uuid[256];
  struct ceph_mount_info *cmount;

  sprintf(uuid, "reclaimnone:%x", getpid());
  mount_successor(&cmount, uuid, CEPH_RECLAIM_LOCKS, -ENOENT, nullptr);
  ceph_unmount(cmount);
  ceph_release(cmount);
}

TEST(LibCephFS, ReclaimReset) {
  pid_t		pid;
  char		uuid[256];
  const char	*exe = "/proc/self/exe";

  sprintf(uuid, "simplereclaim:%x", getpid());

  pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    errno = 0;
    execl(exe, exe, uuid, nullptr);
    /* It won't be zero of course, which is sort of the point... */
    ASSERT_EQ(errno, 0);
  }

  /* parent - wait for child to exit */
  int ret;
  pid_t wp = wait(&ret);
  ASSERT_GE(wp, 0);
  ASSERT_EQ(WIFEXITED(ret), true);
  ASSERT_EQ(WEXITSTATUS(ret), 0);

  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, nullptr), 0);
  ASSERT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
  ASSERT_EQ(ceph_init(cmount), 0);
  ceph_set_session_timeout(cmount, CEPHFS_RECLAIM_TIMEOUT);
  ASSERT_EQ(ceph_start_reclaim(cmount, uuid, CEPH_RECLAIM_RESET), 0);
  ceph_set_uuid(cmount, uuid);
  ASSERT_EQ(ceph_mount(cmount, "/"), 0);

  Inode *root, *file;
  ASSERT_EQ(ceph_ll_lookup_root(cmount, &root), 0);
  UserPerm *perms = ceph_mount_perms(cmount);
  struct ceph_statx stx;
  ASSERT_EQ(ceph_ll_lookup(cmount, root, uuid, &file, &stx, 0, 0, perms), 0);
  Fh *fh;
  ASSERT_EQ(ceph_ll_open(cmount, file, O_WRONLY, &fh, perms), 0);

  ceph_unmount(cmount);
  ceph_release(cmount);
}

TEST(LibCephFS, ReclaimResetAfterMDSFailover) {
  char uuid[256];
  const char *exe = "/proc/self/exe";

  sprintf(uuid, "reclaim_failover:%x", getpid());

  pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    errno = 0;
    execl(exe, exe, DYING_FAILOVER, uuid, nullptr);
    ASSERT_EQ(errno, 0);
  }

  int status = 0;
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  ASSERT_EQ(WEXITSTATUS(status), 0);

  /* Get a separate client to kill mds because the same client cannot be used
     to reclaim since it needs to be done before mounting. */
  {
    struct ceph_mount_info *admin;

    ASSERT_EQ(ceph_create(&admin, nullptr), 0);
    ASSERT_EQ(ceph_conf_read_file(admin, nullptr), 0);
    ASSERT_EQ(ceph_conf_parse_env(admin, nullptr), 0);
    ASSERT_EQ(ceph_init(admin), 0);
    ASSERT_EQ(ceph_mount(admin, "/"), 0);

    /* Respawn rank 0 so that once it boots up it replays the ESession events
       in journal and recreates the old open session. */  
    const char *cmd[1] = {"{\"prefix\": \"respawn\"}"};
    char *outbuf = nullptr, *outs = nullptr;
    size_t outbuf_len = 0, outs_len = 0;
    int ret = ceph_mds_command(admin, "0", cmd, 1, nullptr, 0,
                              &outbuf, &outbuf_len, &outs, &outs_len);

    bool exiting = (ret == 0 && outbuf && outbuf_len > 0 &&
                    std::string(outbuf, outbuf_len).find("Respawning") != std::string::npos &&
                    outs_len == 0);
    ASSERT_EQ(exiting, true);

    if (outbuf) ceph_buffer_free(outbuf);
    if (outs) ceph_buffer_free(outs);
    ceph_unmount(admin);
    ceph_release(admin);
  }

  sleep(60);

  struct ceph_mount_info *cmount;
  ASSERT_EQ(ceph_create(&cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(cmount, nullptr), 0);
  ASSERT_EQ(ceph_init(cmount), 0);
  ceph_set_session_timeout(cmount, 300);
  /* Now reclaim the dead client's session. If auth_name was not preserved
     across journal replay, this will fail with -EPERM. */
  ASSERT_EQ(ceph_start_reclaim(cmount, uuid, CEPH_RECLAIM_RESET), 0);
  ceph_finish_reclaim(cmount);
  ceph_set_uuid(cmount, uuid);
  ASSERT_EQ(ceph_mount(cmount, "/"), 0);

  /* Verify we can still see the file the dead client had created */
  struct ceph_statx stx;
  ASSERT_EQ(ceph_statx(cmount, "/reclaim_failover_test/testfile", &stx, 0, 0), 0);

  ceph_unmount(cmount);
  ceph_release(cmount);
}

static int evict_client(struct ceph_mount_info *admin, uint64_t id)
{
  std::string cmd = "{\"prefix\": \"client evict\", \"filters\": [\"id=" +
                    std::to_string(id) + "\"]}";
  const char *cmdv[1] = {cmd.c_str()};
  char *outbuf = nullptr, *outs = nullptr;
  size_t outbuf_len = 0, outs_len = 0;
  int ret = ceph_mds_command(admin, "0", cmdv, 1, nullptr, 0,
                             &outbuf, &outbuf_len, &outs, &outs_len);
  if (outbuf) ceph_buffer_free(outbuf);
  if (outs) ceph_buffer_free(outs);
  return ret;
}

/* Create a new file, retrying until the client has reconnected or the
   timeout runs out. */
static bool create_eventually(struct ceph_mount_info *cmount,
                              const std::string& path, int timeout)
{
  for (int i = 0; i < timeout; ++i) {
    auto f = std::async(std::launch::async, [&] {
      return ceph_open(cmount, path.c_str(), O_CREAT|O_EXCL|O_WRONLY, 0644);
    });
    if (f.wait_for(std::chrono::seconds(timeout - i)) != std::future_status::ready)
      return false;
    int fd = f.get();
    if (fd >= 0) {
      ceph_close(cmount, fd);
      return true;
    }
    sleep(1);
  }
  return false;
}

TEST(LibCephFS, ReconnectStaleInterval) {
  struct ceph_mount_info *cmount, *admin;

  ASSERT_EQ(ceph_create(&cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_set(cmount, "client_reconnect_stale", "true"), 0);
  ASSERT_EQ(ceph_conf_set(cmount, "client_reconnect_stale_interval", "0"), 0);
  ASSERT_EQ(ceph_mount(cmount, "/"), 0);

  ASSERT_EQ(ceph_create(&admin, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(admin, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(admin, nullptr), 0);
  ASSERT_EQ(ceph_mount(admin, "/"), 0);

  std::string dir = "reconnect_stale_interval." + std::to_string(getpid());
  ASSERT_EQ(ceph_mkdir(cmount, dir.c_str(), 0755), 0);

  /* With no interval, the client reconnects after every eviction, not
     just after the first one. */
  for (int round = 0; round < 2; ++round) {
    ASSERT_EQ(evict_client(admin, ceph_get_instance_id(cmount)), 0);
    std::string path = dir + "/f" + std::to_string(round);
    ASSERT_TRUE(create_eventually(cmount, path, 60)) << "round " << round;
  }

  ceph_unmount(admin);
  ceph_release(admin);
  ceph_unmount(cmount);
  ceph_release(cmount);
}

/* The first reconnect does not wait for the interval. The interval here
   is longer than any host has been up, so on the monotonic clock
   "last reconnect + interval" is still in the future when the client is
   evicted for the first time. */
TEST(LibCephFS, ReconnectStaleFirstIgnoresInterval) {
  struct ceph_mount_info *cmount, *admin;

  ASSERT_EQ(ceph_create(&cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(cmount, nullptr), 0);
  ASSERT_EQ(ceph_conf_set(cmount, "client_reconnect_stale", "true"), 0);
  // 100 years is the maximum: the client adds the interval to a time point
  // in nanoseconds, which must not overflow
  ASSERT_EQ(ceph_conf_set(cmount, "client_reconnect_stale_interval",
                          "3153600001"), -EINVAL);
  ASSERT_EQ(ceph_conf_set(cmount, "client_reconnect_stale_interval",
                          "3153600000"), 0);
  ASSERT_EQ(ceph_mount(cmount, "/"), 0);

  ASSERT_EQ(ceph_create(&admin, nullptr), 0);
  ASSERT_EQ(ceph_conf_read_file(admin, nullptr), 0);
  ASSERT_EQ(ceph_conf_parse_env(admin, nullptr), 0);
  ASSERT_EQ(ceph_mount(admin, "/"), 0);

  std::string dir = "reconnect_stale_first." + std::to_string(getpid());
  ASSERT_EQ(ceph_mkdir(cmount, dir.c_str(), 0755), 0);

  ASSERT_EQ(evict_client(admin, ceph_get_instance_id(cmount)), 0);
  ASSERT_TRUE(create_eventually(cmount, dir + "/f", 60));

  ceph_unmount(admin);
  ceph_release(admin);
  ceph_unmount(cmount);
  ceph_release(cmount);
}

static int update_root_mode()
{
  struct ceph_mount_info *admin;
  int r = ceph_create(&admin, nullptr);
  if (r < 0)
    return r;
  ceph_conf_read_file(admin, nullptr);
  ceph_conf_parse_env(admin, nullptr);
  ceph_conf_set(admin, "client_permissions", "false");
  r = ceph_mount(admin, "/");
  if (r < 0)
    goto out;
  r = ceph_chmod(admin, "/", 01777);
out:
  ceph_shutdown(admin);
  return r;
}

int main(int argc, char **argv)
{
  int r = update_root_mode();
  if (r < 0)
    exit(1);

  ::testing::InitGoogleTest(&argc, argv);

  if (argc == 2)
    return dying_client(argc, argv);

  if (argc == 3 && strcmp(argv[1], DYING_LOCKS) == 0)
    return dying_client_locks(argv[2]);

  if (argc == 3 && strcmp(argv[1], DYING_FAILOVER) == 0) {
    r = dying_client_failover(argv[2]);
    if (r == 0) {
      return r;
    } else {
      exit(1);
    }
  }

  srand(getpid());

  return RUN_ALL_TESTS();
}
