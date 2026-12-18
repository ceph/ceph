
#include "Client.h"
#include "Inode.h"
#include "Dentry.h"
#include "Dir.h"
#include "MetaSession.h"
#include "MetaRequest.h"
#include "Fh.h"

#include "common/config.h"
#include "common/errno.h"

#include "messages/MClientCaps.h"
#include "messages/MClientReply.h"
#include "messages/MClientRequest.h"

#include "osd/OSDMap.h"
#include "mon/MonClient.h"

#if defined(__FreeBSD__)
#define XATTR_CREATE    0x1
#define XATTR_REPLACE   0x2
#elif !defined(_WIN32)
#include <sys/xattr.h>
#endif

#define dout_subsys ceph_subsys_client
#undef dout_prefix
#define dout_prefix *_dout << "client." << whoami << " "

#include "include/cephfs/ceph_ll_client.h"
#include "common/async/waiter.h"
#include "common/async/blocked_completion.h"
#include "osdc/Objecter.h"

#define  tout(cct)       if (!cct->_conf->client_trace.empty()) traceout



#if defined(__linux__)
int Client::add_fscrypt_key(const char *key_data, int key_len,
                            char* keyid, int user)
{
  auto& key_store = fscrypt->get_key_store();

  FSCryptKeyHandlerRef kh;

  int r = key_store.create((const char *)key_data, key_len, kh, user);
  if (r < 0) {
    ldout(cct, 0) << __func__ << "(): failed to create a new key: r=" << r << dendl;
    return r;
  }

  auto& k = kh->get_key();
  if (keyid) {
    memcpy(keyid, &k->get_identifier().raw, FSCRYPT_KEY_IDENTIFIER_SIZE);
  }
  return 0;
}


int Client::remove_fscrypt_key(fscrypt_remove_key_arg* kid, int user)
{
  auto& key_store = fscrypt->get_key_store();

  int r = key_store.invalidate(kid, user);
  if (kid->removal_status_flags & (FSCRYPT_KEY_REMOVAL_STATUS_FLAG_FILES_BUSY == 0)) {
    sync_fs();
  }
  return r;
}


int Client::set_fscrypt_policy_v2(int fd, const struct fscrypt_policy_v2& policy)
{
  Fh *f = get_filehandle(fd);
  if (!f) {
    return -EBADF;
  }

  return ll_set_fscrypt_policy_v2(f->inode.get(), policy);
}


int Client::_is_empty_directory(Inode *in, const UserPerm& perms)
{
  int r = 0;
  unsigned mask = CEPH_CAP_FILE_SHARED;

  std::scoped_lock lock(client_lock);

  if (!in->caps_issued_mask(mask, true)) {
    r = _ll_getattr(in, mask, perms);
  }
  if (!r && (in->dirstat.nsubdirs | in->dirstat.nfiles)) {
    r = -ENOTEMPTY;
  }

  return r;
}

int Client::ll_set_fscrypt_policy_v2(Inode *in, const struct fscrypt_policy_v2& policy)
{
  UserPerm perms(in->uid, in->gid);

  if (!in->is_dir()) {
    return -ENOTDIR;
  }

  if (in->is_fscrypt_enabled()) {
    struct fscrypt_policy_v2 policy2;
    in->fscrypt_ctx->convert_to(&policy2);

    struct fscrypt_policy_v2 policy_standardized;
    in->fscrypt_ctx->standardize(policy, &policy_standardized);
    if (memcmp(&policy_standardized, &policy2, sizeof(policy))) {
      return -EEXIST;
    }
    return 0;
  }

  int r = _is_empty_directory(in, perms);
  if (r < 0) {
    return r;
  }

  FSCryptContext fsc(cct);

  if (!fsc.is_supported_policy(policy)) {
    return -EINVAL;
  }

  fsc.init(policy);
  fsc.generate_new_nonce();

  bufferlist env_bl;

  fsc.encode(env_bl);

  r = ll_setxattr(in, "ceph.fscrypt.auth", (void *)env_bl.c_str(), env_bl.length(), CEPH_XATTR_CREATE, perms);
  if (r < 0) {
    ldout(cct, 0) << __func__ << "(): failed to set fscrypt_auth attr: r=" << r << dendl;
    return r;
  }

  uint64_t fsize = 0;
  r = ll_setxattr(in, "ceph.fscrypt.file", (void *)&fsize, sizeof(fsize), CEPH_XATTR_CREATE, perms);
  if (r < 0) {
    ldout(cct, 0) << __func__ << "(): failed to set fscrypt_file attr: r=" << r << dendl;
    return r;
  }

  return 0;
}


int Client::get_fscrypt_policy_v2(int fd, struct fscrypt_policy_v2* policy)
{
  Fh *f = get_filehandle(fd);
  if (!f) {
    return -EBADF;
  }

  return ll_get_fscrypt_policy_v2(f->inode.get(), policy);
}


int Client::ll_get_fscrypt_policy_v2(Inode *in, struct fscrypt_policy_v2* policy)
{
  if (in->is_fscrypt_enabled()) {
    in->fscrypt_ctx->convert_to(policy);
    if (policy->version != 2) {
      return -EINVAL;
    }
    return 0;
  }
  return -ENODATA;
}

int Client::is_encrypted(int fd, UserPerm& perms, char* enctag)
{
  Fh *f = get_filehandle(fd);
  if (!f) {
    return -EBADF;
  }

  auto *in = f->inode.get();
  if (in->is_fscrypt_enabled()) {
    std::scoped_lock lock(client_lock);
    char name[] = "user.ceph.subvolume.enctag";
    int r = _getxattr(in, name, enctag, sizeof(enctag), perms);
    // dir can be encrypted and xattr DNE if it isn't setup via mgr subvolume
    if (r < 0) {
      enctag = nullptr;
    }

    return 1;
  }
  enctag = nullptr;
  return -EINVAL;
}


int Client::ll_is_encrypted(Inode *in, UserPerm& perms, char *enctag)
{
  if (in->is_fscrypt_enabled()) {
    std::scoped_lock lock(client_lock);
    char name[] = "user.ceph.subvolume.enctag";
    int r = _getxattr(in, name, enctag, sizeof(enctag), perms);
    // dir can be encrypted and xattr DNE if it isn't setup via mgr subvolume
    if (r < 0) {
      enctag = nullptr;
    }

    return 1;
  }
  enctag = nullptr;
  return -EINVAL;
}


int Client::get_fscrypt_key_status(fscrypt_get_key_status_arg* arg) {
  ceph_fscrypt_key_identifier kid;
  int r = kid.init(arg->key_spec);
  if (r < 0) {
    return r;
  }
  unsigned int status = 0;
  unsigned int status_flags = 0;
  unsigned int user_count = 0;

  FSCryptKeyHandlerRef kh;
  r = fscrypt->get_key_store().find(kid, kh);

  if (!kh){
    status = FSCRYPT_KEY_STATUS_ABSENT;
    goto out;
  }

  user_count = kh->get_users().size();

  if (!kh->present) {
      status = FSCRYPT_KEY_STATUS_INCOMPLETELY_REMOVED;
  } else {
    status = FSCRYPT_KEY_STATUS_PRESENT;
  }
out:
  arg->status = status;
  arg->status_flags = status_flags; //TODO: implement this
  arg->user_count = user_count;
  return 0;
}
