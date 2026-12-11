// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM Corporation
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "client/ZeroCopyClient.h"

#include <errno.h>
#include <limits.h>

#include <limits>
#include <mutex>
#include <vector>

#include "client/Client.h"
#include "client/ClientSnapRealm.h"
#include "client/Fh.h"
#include "client/Inode.h"
#include "common/Clock.h"
#include "common/Cond.h"
#include "common/Finisher.h"
#include "include/Context.h"
#include "include/ceph_assert.h"
#include "include/ceph_fs.h"
#include "osdc/Filer.h"
#include "osdc/Objecter.h"

#if defined(__linux__)
#include "client/FSCrypt.h"
#endif

namespace ceph {

void ZeroCopyClient::queue_user_cb(Client* clnt, IoCallback cb, int64_t result,
                                   bufferlist data)
{
  ceph_assert(clnt);
  // Dedicated finisher: must not run on objecter_finisher. A callback that
  // blocks in get_caps() during an Fb revoke would stall C_ZC_Write
  // completions (which put the Fb the MDS is waiting for) queued behind it.
  clnt->zerocopy_finisher.queue(make_lambda_context(
      [cb = std::move(cb), result, data = std::move(data)](int) mutable {
        cb(IoResult{result, std::move(data)});
      }));
}

/**
 * Filer read completion. Objecter may invoke without client_lock; we take it for
 * size/cap/short-read bookkeeping, drop it for buffer assembly and for Filer
 * submit, then take one post-assembly client_lock section (read metrics,
 * aio counters, _put_fh) before zerocopy_finisher runs optional FSCrypt
 * decrypt and the user callback — never inline on a messenger worker or
 * objecter_finisher.
 *
 * Fr is put as soon as the OSD replies (see submit()), matching
 * C_Read_Sync_NonBlocking::retry(): short reads / -ENOENT are queued on
 * nonblocking_read_finisher so _getattr cannot block a messenger worker or
 * hold Fr across an MDS wait (tracker #83029).
 *
 * Ownership: complete() deletes this only when finish_step() returns true.
 * A short-read retry path returns false after submit() and must not touch any
 * member afterward — Objecter may complete inline (or on another worker) and
 * delete this once client_lock is released.
 *
 * API payload is always plaintext: ciphertext is decrypted on zerocopy_finisher
 * via decrypt_bl before @c cb (copy into a new bufferlist).
 */
class C_ZC_Read : public Context {
public:
  Client* clnt;
  Fh* fh;
  InodeRef in;
  uint64_t off; ///< logical (plaintext) offset
  uint64_t len; ///< logical (plaintext) length requested
  bufferlist* bl;
  IoCallback cb;
  uint64_t pos;
  uint64_t left;
  uint64_t wanted;
  uint64_t read_bytes = 0;
  bufferlist tbl;
  Filer* filer;
  file_layout_t layout;
  snapid_t snapid;
  uint64_t truncate_size;
  uint32_t truncate_seq;
  utime_t start_time;
  uint64_t read_start = 0;
  uint64_t read_len = 0;
#if defined(__linux__)
  // Per-op validator: avoid racing shared_ptr assigns on in->fscrypt_key_validator
  // from concurrent ZC reads (prepare stays under client_lock for inode fields).
  FSCryptKeyValidatorRef key_validator;
  FSCryptFDataDencRef fscrypt_denc;
  bufferlist encbl; ///< accumulates ciphertext when fscrypt_denc is set
#endif

  C_ZC_Read(Client* clnt, Fh* fh, InodeRef in, uint64_t off, uint64_t len,
            bufferlist* bl, IoCallback cb, Filer* filer, file_layout_t layout,
            snapid_t snapid, uint64_t truncate_size, uint32_t truncate_seq) :
    clnt(clnt), fh(fh), in(std::move(in)), off(off), len(len), bl(bl),
    cb(std::move(cb)), pos(off), left(len), wanted(len), filer(filer),
    layout(std::move(layout)), snapid(snapid), truncate_size(truncate_size),
    truncate_seq(truncate_seq), start_time(mono_clock_now())
  {
    fh->get();
  }

  ~C_ZC_Read() override
  {
    delete bl;
    // finish_step() normally _put_fh under the post-assembly lock and nulls
    // fh. If we still hold fh (e.g. destroy without finish_step), put under
    // client_lock: fh->put() alone never deletes and unmount can hang.
    if (fh) {
      std::lock_guard lock(clnt->client_lock);
      clnt->_put_fh(fh);
    }
  }

  // Requires client_lock: reads inode size/ctx and sets up aligned range + denc.
  // Does not submit to Filer — call submit() after unlocking.
  void prepare()
  {
    // Default plaintext range covers linux+non-fscrypt and non-linux. On
    // Linux, prepare_data_read matches Client::_read_async /
    // C_Read_Sync_NonBlocking::start: with a null fscrypt_ctx it leaves
    // read_start/read_len as off/len and fscrypt_denc null, so there is no
    // separate is_fscrypt_enabled() gate.
    read_start = off;
    read_len = len;
#if defined(__linux__)
    clnt->fscrypt->prepare_data_read(in->fscrypt_ctx, &key_validator, off, len,
                                     in->size, &read_start, &read_len,
                                     &fscrypt_denc);
#endif
    pos = read_start;
    left = read_len;
    wanted = read_len;
  }

  // Match C_Read_Finisher::finish_io metrics (fs top / subvolume tracker).
  // Requires client_lock. Static so the FSCrypt decrypt lambda (not a friend)
  // can call it after C_ZC_Read is deleted.
  static void account_read(Client* c, inodeno_t ino, utime_t started,
                           int64_t bytes)
  {
    ceph_assert(ceph_mutex_is_locked_by_me(c->client_lock));
    ceph_assert(bytes >= 0);
    c->update_read_io_size(bytes);
    utime_t lat = mono_clock_now();
    lat -= started;
    c->subvolume_tracker->add_metric(
        ino, SimpleIOMetric{false, lat, static_cast<uint32_t>(bytes)});
    ++c->nr_read_request;
    c->update_io_stat_read(lat);
  }

  // Filer/Objecter submit — must not hold client_lock (avoids serializing
  // concurrent ZC reads behind Objecter rwlock / message send under the mutex).
  //
  // Put Fr on the OSD reply before complete()/getattr, as
  // C_Read_Sync_NonBlocking::retry() does. Full reads and non-ENOENT errors
  // complete inline; short reads go to nonblocking_read_finisher so
  // finish_step's _getattr cannot deadlock a messenger worker or pin Fr
  // while the MDS waits to revoke it.
  void submit()
  {
    filer->read_trunc(
        in->ino, &layout, snapid, pos, left, &tbl, 0, truncate_size,
        truncate_seq, new LambdaContext([this](int r) {
          {
            std::scoped_lock l(clnt->client_lock);
            clnt->put_cap_ref(in.get(), CEPH_CAP_FILE_RD);
          }
          if ((r >= 0 && tbl.length() >= wanted) || (r < 0 && r != -ENOENT)) {
            complete(r);
            return;
          }
          // Short / -ENOENT: never run finish_step::_getattr on a
          // messenger worker (ms_async_op_threads=1 deadlocks when
          // that worker must also deliver the MDS reply).
          clnt->nonblocking_read_finisher.queue(
              new LambdaContext([this](int r) { complete(r); }), r);
        }));
  }

  // Default Context::complete always deletes this; short-read retries re-submit
  // the same object to Filer. Capture destroy-or-not as a local from
  // finish_step() so we never re-read members after unlock (UAF if another
  // worker completed and deleted us meanwhile).
  void complete(int r) override
  {
    if (finish_step(r)) {
      delete this;
    }
  }

  void finish(int r) override
  {
    // Context pure virtual; ownership is handled in complete() via finish_step().
    ceph_abort_msg("C_ZC_Read::finish should not be called");
  }

  // Returns true when this completion is finished and complete() should delete
  // this. Returns false after a short-read re-submit; caller must not touch
  // members after that (submit may complete inline once unlocked).
  bool finish_step(int r)
  {
    std::unique_lock lock(clnt->client_lock);

    auto effective_size = in->effective_size();
#if defined(__linux__)
    auto target_len = std::min(len,
                               effective_size > off ? effective_size - off : 0);
    bufferlist* pbl = (fscrypt_denc ? &encbl : bl);
#else
    bufferlist* pbl = bl;
#endif
    // Defer claim_append of this completion's tbl until we either retry
    // (must accumulate under lock) or leave client_lock on the success path
    // (large non-FSCrypt reads: avoid holding the mutex across MiB copies).
    bool have_tbl = false;

    if (r == -ENOENT) {
      r = 0;
    } else if (r < 0) {
      goto done;
    }

    if (tbl.length()) {
      r = tbl.length();
      read_bytes += r;
      pos += r;
      left -= r;
      have_tbl = true;
    }

    if (r >= 0 && static_cast<uint64_t>(r) < wanted) {
      // Short OSD read: materialize this chunk before zero-fill / getattr /
      // retry so accumulated ciphertext/plaintext stays in pbl across hops.
      if (have_tbl) {
        pbl->claim_append(tbl);
        have_tbl = false;
      }
      // Short OSD read: zero up to known EOF like C_Read_Sync_NonBlocking,
      // then re-check size. Retry the remainder only if the file grew / we
      // have not reached EOF yet.
      if (pos < effective_size) {
        int64_t some = effective_size - pos;
        if (static_cast<uint64_t>(some) > left) {
          some = left;
        }
        auto z = buffer::ptr_node::create(some);
        z->zero();
        pbl->push_back(std::move(z));
        read_bytes += some;
        pos += some;
        left -= some;
        if (left == 0) {
          goto success;
        }
      }

      {
        int gr = clnt->_getattr(in, CEPH_STAT_CAP_SIZE, fh->actor_perms);
        if (gr < 0) {
          r = gr;
          goto done;
        }
      }

      effective_size = in->effective_size();
      if (pos >= effective_size || left == 0) {
        goto success;
      }

      // Only continue while Fr is still issued: getting it back through
      // get_caps() may wait. Fr was put on the OSD reply; take a new ref
      // for the retry (put again when that OSD replies).
      if (!in->caps_issued_mask(CEPH_CAP_FILE_RD)) {
        goto success;
      }
      in->get_cap_ref(CEPH_CAP_FILE_RD);

      wanted = left;
      truncate_size = in->truncate_size;
      truncate_seq = in->truncate_seq;
      // Drop client_lock before submit. Holding it across Filer/Objecter submit
      // can deadlock if Objecter completes this Context inline (e.g.
      // _check_op_pool_dne) and finish_step tries to re-take client_lock.
      // Initial submits from async_read() are also unlocked after prepare().
      lock.unlock();
      submit();
      // Do not touch members after submit — an inline or concurrent completion
      // may delete this once client_lock is released.
      return false;
    }

  success:
    if (r >= 0) {
      // Buffer assembly does not touch Client state — drop client_lock so
      // concurrent ZC reads are not serialized on memcpy. FSCrypt decrypt
      // runs later on zerocopy_finisher (not this messenger worker).
      lock.unlock();
      if (have_tbl) {
        pbl->claim_append(tbl);
        have_tbl = false;
      }

#if defined(__linux__)
      const bool do_decrypt = static_cast<bool>(fscrypt_denc);
#else
      const bool do_decrypt = false;
#endif
      // Use int64_t for the byte count: assigning len/read_bytes to int r
      // would wrap for requests larger than INT_MAX.
      int64_t nbytes = 0;
      if (!do_decrypt) {
        // Match C_Read_Sync_NonBlocking: full physical read → report logical len.
        if (read_len == read_bytes) {
          nbytes = static_cast<int64_t>(len);
        } else {
          nbytes = static_cast<int64_t>(read_bytes);
        }
      }

      bufferlist assembled;
      if (do_decrypt) {
        // pbl is &encbl: ciphertext for the finisher.
        assembled = std::move(*pbl);
      } else {
        assembled = std::move(*bl);
      }

      // One post-assembly client_lock section: read metrics (match
      // C_Read_Finisher::finish_io), aio counters, and _put_fh. Fr was already
      // put on the OSD reply (submit() lambda). FSCrypt decrypt metrics wait
      // until plaintext length is known on zerocopy_finisher.
      lock.lock();
      Client* c = clnt;
      const inodeno_t ino = in->ino;
      const utime_t started = start_time;
      if (!do_decrypt) {
        account_read(c, ino, started, nbytes);
      }
      c->logger->inc(l_c_aio_completions);
      c->dec_aio_in_flight();
      IoCallback user_cb = std::move(cb);
      Fh* put_fh = fh;
      fh = nullptr;
      c->_put_fh(put_fh);
#if defined(__linux__)
      FSCryptFDataDencRef denc = std::move(fscrypt_denc);
#endif
      const uint64_t req_off = off;
      const uint64_t phys_start = read_start;
      const uint64_t phys_len = read_len;
#if defined(__linux__)
      const uint64_t logical_target = target_len;
#endif
      lock.unlock();

#if defined(__linux__)
      if (do_decrypt) {
        c->zerocopy_finisher.queue(make_lambda_context(
            [c, user_cb = std::move(user_cb), assembled = std::move(assembled),
             denc = std::move(denc), req_off, logical_target, phys_start,
             phys_len, started, ino](int) mutable {
              // Match _read_async: amp is ratio of physical span to logical
              // target as percent (e.g. 8192/900 -> 910).
              if (logical_target > 0) {
                uint64_t amp_x100 = (phys_len * 100) / logical_target;
                c->logger->inc(l_c_fscrypt_rd_amp, amp_x100);
              }
              std::vector<FSCryptFDataDenc::Segment> holes;
              auto dec_start = mono_clock_now();
              int64_t dr = denc->decrypt_bl(req_off, logical_target, phys_start,
                                            holes, &assembled);
              c->logger->tinc(l_c_fscrypt_dec_lat, mono_clock_now() - dec_start);
              if (dr < 0) {
                user_cb(IoResult{dr, {}});
                return;
              }
              bufferlist plain;
              plain.claim_append(assembled);
              // Match _read_async: result is decrypted plaintext length.
              dr = static_cast<int64_t>(plain.length());
              c->logger->tinc(l_c_fscrypt_rd_lat, mono_clock_now() - started);
              {
                std::lock_guard l(c->client_lock);
                account_read(c, ino, started, dr);
              }
              user_cb(IoResult{dr, std::move(plain)});
            }));
        return true;
      }
#endif
      ZeroCopyClient::queue_user_cb(c, std::move(user_cb), nbytes,
                                    std::move(assembled));
      return true;
    }

  done:
    // Fr was put on the OSD reply (submit() lambda); do not put again.
    clnt->logger->inc(l_c_aio_completions);
    clnt->dec_aio_in_flight();
    IoCallback user_cb = std::move(cb);
    bufferlist out;
    if (r >= 0) {
      out = std::move(*bl);
    }
    if (fh) {
      clnt->_put_fh(fh);
      fh = nullptr;
    }
    lock.unlock();
    // Match early-error / write paths: never call the user callback on the
    // Objecter messenger worker (blocking cb would stall OSD replies).
    ZeroCopyClient::queue_user_cb(clnt, std::move(user_cb), r, std::move(out));
    return true;
  }
};

/** Optional post-write fsync; runs under client_lock. */
class C_ZC_Fsync : public Context {
public:
  Client* clnt;
  InodeRef in;
  IoCallback cb;
  int64_t io_result;
  bool release_fscrypt_gate = false;

  C_ZC_Fsync(Client* clnt, InodeRef in, IoCallback cb, int64_t io_result,
             bool release_fscrypt_gate) :
    clnt(clnt), in(std::move(in)), cb(std::move(cb)), io_result(io_result),
    release_fscrypt_gate(release_fscrypt_gate)
  {}

  void finish(int r) override
  {
    ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
    const inodeno_t ino = in->ino;
    clnt->put_cap_ref(in.get(), CEPH_CAP_FILE_WR);
    // Match C_Write_Finisher: count the op complete only after optional fsync.
    clnt->logger->inc(l_c_aio_completions);
    clnt->dec_aio_in_flight();
    ZeroCopyClient::queue_user_cb(clnt, std::move(cb), r < 0 ? r : io_result,
                                  {});
    if (release_fscrypt_gate) {
      clnt->release_fscrypt_write_gate(ino);
    }
  }
};

/**
 * Filer write completion under client_lock (via C_Lock_Client_Finisher).
 * Updates size, drops BUFFER/WR (WR after optional fsync), then user cb.
 * Holds Client* only — never ZeroCopyClient* (stack wrappers must not be pinned).
 *
 * Payload lifetime: WriteEncMgr holds plaintext (and ciphertext after encrypt)
 * until Objecter completion; do not keep a separate held_bl.
 */
class C_ZC_Write : public Context {
public:
  Client* clnt;
  Fh* fh;
  InodeRef in;
  utime_t start;
  uint64_t req_ofs; ///< logical (plaintext) offset
  uint64_t req_size; ///< logical (plaintext) length
  uint64_t fpos; ///< 0 = do not update fh pos
  bool do_fsync;
  bool syncdataonly;
  IoCallback cb;
  ceph::ref_t<Client::WriteEncMgr> enc_mgr;
  bool release_fscrypt_gate = false;

  C_ZC_Write(Client* clnt, Fh* fh, InodeRef in, utime_t start, uint64_t req_ofs,
             uint64_t req_size, uint64_t fpos, bool do_fsync, bool syncdataonly,
             IoCallback cb, ceph::ref_t<Client::WriteEncMgr> enc_mgr,
             bool release_fscrypt_gate) :
    clnt(clnt), fh(fh), in(std::move(in)), start(start), req_ofs(req_ofs),
    req_size(req_size), fpos(fpos), do_fsync(do_fsync),
    syncdataonly(syncdataonly), cb(std::move(cb)), enc_mgr(std::move(enc_mgr)),
    release_fscrypt_gate(release_fscrypt_gate)
  {
    fh->get();
  }

  ~C_ZC_Write() override
  {
    // Destroyed under client_lock (C_Lock_Client_Finisher → complete). Do not
    // re-lock — match C_Readahead. fh->put() alone never deletes.
    ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
    clnt->_put_fh(fh);
  }

  void finish(int r) override
  {
    ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));

    // BUFFER is taken in arm_buffer_cap() (unencrypted unlocked submit) or
    // do_write() (FSCrypt RMW). Early RMW failures complete here without
    // submit — do not put a ref we never got.
    if (enc_mgr->did_submit_write()) {
      clnt->put_cap_ref(in.get(), CEPH_CAP_FILE_BUFFER);
    }

    const bool encrypted = enc_mgr->encrypted();
    const int64_t phys_ofs = enc_mgr->get_ofs();
    const uint64_t phys_size = enc_mgr->get_size();
    const inodeno_t ino = in->ino;

    int64_t result = r;
    if (r >= 0) {
      result = clnt->_write_success(fh, start, fpos, req_ofs, req_size,
                                    phys_ofs, phys_size, in.get(), encrypted);
      if (encrypted) {
        clnt->logger->tinc(l_c_fscrypt_wr_lat, mono_clock_now() - start);
      }
    }

    if (r >= 0 && do_fsync) {
      // Match C_Write_Finisher: kick C_nonblocking_fsync_state under the
      // client_lock we already hold. Do not call nonblocking_fsync() — that
      // entry point takes client_lock again and would assert. aio_in_flight
      // stays up until C_ZC_Fsync::finish (same as C_Write_Finisher).
      // FSCrypt gate stays held through fsync so the next RMW cannot overlap.
      auto* fsync_ctx = new C_ZC_Fsync(clnt, in, std::move(cb), result,
                                       release_fscrypt_gate);
      release_fscrypt_gate = false;
      auto* state = new Client::C_nonblocking_fsync_state(clnt, in.get(),
                                                          syncdataonly,
                                                          fsync_ctx);
      state->advance();
      return;
    }

    clnt->put_cap_ref(in.get(), CEPH_CAP_FILE_WR);
    clnt->logger->inc(l_c_aio_completions);
    clnt->dec_aio_in_flight();
    ZeroCopyClient::queue_user_cb(clnt, std::move(cb), result, {});
    if (release_fscrypt_gate) {
      clnt->release_fscrypt_write_gate(ino);
    }
  }
};

ZeroCopyClient::ZeroCopyClient(Client* client) : client(client) {}

namespace {

// buffer::create_page_aligned takes unsigned.
constexpr size_t max_buffer_raw_len()
{
  return std::numeric_limits<unsigned>::max();
}

bool fits_buffer_raw_len(size_t len) { return len <= max_buffer_raw_len(); }

} // namespace

bufferlist ZeroCopyClient::alloc_buffers(size_t len)
{
  bufferlist bl;
  if (len == 0) {
    return bl;
  }
  // create_page_aligned takes unsigned; oversize would truncate and assert.
  // Return empty so the C API can yield NULL instead of aborting the process.
  if (!fits_buffer_raw_len(len)) {
    return bl;
  }
  // One page-aligned raw of exact @p len: base is CEPH_PAGE_SIZE-aligned for
  // readv/DMA; length matches the WRITE so to_iovec yields a single segment
  // (FSAL IOV_MAX-friendly).
  bl.push_back(bufferptr(buffer::create_page_aligned(len)));
  ceph_assert(bl.length() == len);
  return bl;
}

int ZeroCopyClient::bufferlist_to_iovec(const bufferlist& bl, struct iovec* iov,
                                        int max_iov)
{
  if (iov == nullptr && bl.get_num_buffers() > 0) {
    return -EINVAL;
  }
  if (max_iov < 0) {
    return -EINVAL;
  }

  int n = 0;
  for (const auto& p : bl.buffers()) {
    if (p.length() == 0) {
      continue;
    }
    if (n >= max_iov) {
      return -ERANGE;
    }
    iov[n].iov_base = const_cast<char*>(p.c_str());
    iov[n].iov_len = p.length();
    ++n;
  }
  return n;
}

// ZeroCopyClient talks Filer/Objecter only and does not implement the classic
// inline_data path. Match Client::_read/_write: refresh when unknown, then
// refuse inlined files (deprecated) with -EOPNOTSUPP. Requires client_lock.
// Private static so we can call Client::_getattr (friend of ZeroCopyClient).
int ZeroCopyClient::reject_if_inline_data(Client* client, Inode* in, Fh* fh)
{
  if (in->inline_version == 0) {
    int r = client->_getattr(in, CEPH_STAT_CAP_INLINE_DATA, fh->actor_perms,
                             true);
    if (r < 0) {
      return r;
    }
    ceph_assert(in->inline_version > 0);
  }
  if (in->inline_version < CEPH_INLINE_NONE) {
    return -EOPNOTSUPP;
  }
  return 0;
}

int ZeroCopyClient::async_read(Fh* fh, uint64_t off, uint64_t len, IoCallback cb)
{
  if (!client || !cb) {
    return -EINVAL;
  }
  // Filer-only by design: refuse when client_oc is on so ZC cannot race
  // classic ll I/O on the same mount.
  if (client->cct->_conf->client_oc) {
    return -EOPNOTSUPP;
  }

  Client::RWRef_t mref_reader(client->mount_state, Client::CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied()) {
    queue_user_cb(client, std::move(cb), -ENOTCONN, {});
    return 0;
  }

  std::unique_lock lock(client->client_lock);

  if (fh == nullptr || !client->_ll_fh_exists(fh)) {
    lock.unlock();
    queue_user_cb(client, std::move(cb), -EBADF, {});
    return 0;
  }
  if ((fh->mode & CEPH_FILE_MODE_RD) == 0) {
    lock.unlock();
    queue_user_cb(client, std::move(cb), -EBADF, {});
    return 0;
  }
  if (len == 0) {
    lock.unlock();
    queue_user_cb(client, std::move(cb), 0, {});
    return 0;
  }

  Inode* in = fh->inode.get();
  int r = reject_if_inline_data(client, in, fh);
  if (r < 0) {
    lock.unlock();
    queue_user_cb(client, std::move(cb), r, {});
    return 0;
  }

  // Match ll_read: IoResult / classic paths cannot usefully return more than
  // INT_MAX (FSCRYPT_MAXIO_SIZE when encrypted). Clamp before Filer submit.
#if defined(__linux__)
  if (in->is_fscrypt_enabled()) {
    len = std::min(len, static_cast<uint64_t>(FSCRYPT_MAXIO_SIZE));
  } else {
    len = std::min(len, static_cast<uint64_t>(INT_MAX));
  }
#else
  len = std::min(len, static_cast<uint64_t>(INT_MAX));
#endif

  int have = 0;
  // Want Fc like the O_DIRECT path of _read(): we still always use Filer and
  // @p have is unused after this call, but wanting Fc makes the I/O wait while
  // the MDS revokes that cap instead of proceeding under a revoke in flight.
  r = client->get_caps(fh, CEPH_CAP_FILE_RD, CEPH_CAP_FILE_CACHE, &have, -1);
  if (r < 0) {
    lock.unlock();
    queue_user_cb(client, std::move(cb), r, {});
    return 0;
  }

  // Clamp to cached size only when Fs or Fc is issued. Without those, size may
  // be stale (another client holds Fw): classic uncached paths
  // (C_Read_Sync_NonBlocking, _read_sync) submit the full request, zero-fill
  // only to the known size, then _getattr and continue. Match that — do not
  // early-EOF here. Use effective_size - off (not off + len) so a wrapped sum
  // cannot skip the cut.
  if (in->caps_issued_mask(CEPH_CAP_FILE_SHARED, true) ||
      in->caps_issued_mask(CEPH_CAP_FILE_CACHE, true)) {
    auto effective_size = in->effective_size();
    if (off >= effective_size) {
      client->put_cap_ref(in, CEPH_CAP_FILE_RD);
      lock.unlock();
      queue_user_cb(client, std::move(cb), 0, {});
      return 0;
    }
    const uint64_t max_len = effective_size - off;
    if (len > max_len) {
      len = max_len;
    }
  }

  auto* bl = new bufferlist();
  auto* read_ctx = new C_ZC_Read(client, fh, InodeRef(in), off, len, bl,
                                 std::move(cb), client->filer.get(), in->layout,
                                 in->snapid, in->truncate_size,
                                 in->truncate_seq);

  // Match _read / C_Read_Finisher: count from Filer submit through final
  // completion (short-read retries stay a single in-flight op).
  client->logger->inc(l_c_aio_ops);
  client->inc_aio_in_flight();

  // prepare_data_read needs client_lock for inode fields; Filer submit does not.
  read_ctx->prepare();
  lock.unlock();
  read_ctx->submit();
  return 0;
}

int ZeroCopyClient::async_write(Fh* fh, uint64_t off, bufferlist data,
                                IoCallback cb, bool fsync, bool syncdataonly)
{
  return async_write_submit(client, fh, off, std::move(data), std::move(cb),
                            fsync, syncdataonly, false /* gate not held */);
}

int ZeroCopyClient::async_write_submit(Client* client, Fh* fh, uint64_t off,
                                       bufferlist data, IoCallback cb,
                                       bool fsync, bool syncdataonly,
                                       bool fscrypt_gate_held)
{
  if (!client || !cb) {
    return -EINVAL;
  }
  // Filer-only by design: same client_oc refusal as async_read.
  if (client->cct->_conf->client_oc) {
    return -EOPNOTSUPP;
  }

  // Restarted waiters already own Client::fscrypt_write_gates. Track release
  // from the first check that can fail so we never leak the gate on early
  // return (ENOTCONN / EBADF / …).
  bool hold_fscrypt_gate = fscrypt_gate_held;
  inodeno_t gate_ino =
      (fscrypt_gate_held && fh && fh->inode) ? fh->inode->ino : inodeno_t();
  std::unique_lock<decltype(client->client_lock)> lock(client->client_lock,
                                                       std::defer_lock);

  auto release_gate_unlocked = [&]() {
    if (!hold_fscrypt_gate) {
      return;
    }
    if (!lock.owns_lock()) {
      lock.lock();
    }
    client->release_fscrypt_write_gate(gate_ino);
    hold_fscrypt_gate = false;
  };

  uint64_t size = data.length();
  if (size < 1) {
    // Empty payload: complete as 0 bytes written (write(2)-like) via the
    // callback, matching other validation errors. Avoids a synchronous
    // -EINVAL after C ABI already consumed the ceph_bufferlist handle.
    release_gate_unlocked();
    if (lock.owns_lock()) {
      lock.unlock();
    }
    queue_user_cb(client, std::move(cb), 0, {});
    return 0;
  }

  Client::RWRef_t mref_reader(client->mount_state, Client::CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied()) {
    release_gate_unlocked();
    if (lock.owns_lock()) {
      lock.unlock();
    }
    queue_user_cb(client, std::move(cb), -ENOTCONN, {});
    return 0;
  }

  if (!lock.owns_lock()) {
    lock.lock();
  }

  if (fh == nullptr || !client->_ll_fh_exists(fh)) {
    release_gate_unlocked();
    if (lock.owns_lock()) {
      lock.unlock();
    }
    queue_user_cb(client, std::move(cb), -EBADF, {});
    return 0;
  }
  if ((fh->mode & CEPH_FILE_MODE_WR) == 0) {
    release_gate_unlocked();
    if (lock.owns_lock()) {
      lock.unlock();
    }
    queue_user_cb(client, std::move(cb), -EBADF, {});
    return 0;
  }

  Inode* in = fh->inode.get();
  gate_ino = in->ino;
  if (in->snapid != CEPH_NOSNAP) {
    release_gate_unlocked();
    if (lock.owns_lock()) {
      lock.unlock();
    }
    queue_user_cb(client, std::move(cb), -EROFS, {});
    return 0;
  }

  {
    int ir = reject_if_inline_data(client, in, fh);
    if (ir < 0) {
      release_gate_unlocked();
      if (lock.owns_lock()) {
        lock.unlock();
      }
      queue_user_cb(client, std::move(cb), ir, {});
      return 0;
    }
  }

  const bool fscrypt =
#if defined(__linux__)
      in->is_fscrypt_enabled();
#else
      false;
#endif

  // Serialize FSCrypt ZC writes on the shared Client gate (same as classic
  // WriteEncMgr). Plaintext writes stay concurrent across inodes.
  if (fscrypt) {
    auto& gate = client->fscrypt_write_gates[in->ino];
    if (fscrypt_gate_held) {
      // Restarted waiter already owns the gate (inflight stays set).
      hold_fscrypt_gate = true;
      gate_ino = in->ino;
    } else if (gate.inflight) {
      fh->get();
      gate.waiting.emplace_back([client, fh, off, data = std::move(data),
                                 cb = std::move(cb), fsync,
                                 syncdataonly]() mutable {
        // Runs on nonblocking_read_finisher (via release_fscrypt_write_gate).
        // Gate remains held (fscrypt_gate_held). Drop the queue's Fh ref after
        // submit.
        (void)ZeroCopyClient::async_write_submit(client, fh, off,
                                                 std::move(data), std::move(cb),
                                                 fsync, syncdataonly,
                                                 true /* fscrypt_gate_held */);
        std::lock_guard l(client->client_lock);
        client->_put_fh(fh);
      });
      lock.unlock();
      return 0;
    } else {
      gate.inflight = true;
      hold_fscrypt_gate = true;
      gate_ino = in->ino;
    }
  }

  // Match ll_write: clamp payload to INT_MAX / FSCRYPT_MAXIO_SIZE.
  {
    uint64_t max_len = static_cast<uint64_t>(INT_MAX);
#if defined(__linux__)
    if (fscrypt) {
      max_len = static_cast<uint64_t>(FSCRYPT_MAXIO_SIZE);
    }
#endif
    if (size > max_len) {
      bufferlist trimmed;
      trimmed.substr_of(data, 0, max_len);
      data = std::move(trimmed);
      size = max_len;
    }
  }

  uint64_t offset = off;
  uint64_t fpos = 0;
  if (static_cast<int64_t>(off) < 0) {
    client->lock_fh_pos(fh);
    if (fh->flags & O_APPEND) {
      auto lr = client->_lseek(fh, 0, SEEK_END);
      if (lr < 0) {
        client->unlock_fh_pos(fh);
        release_gate_unlocked();
        if (lock.owns_lock()) {
          lock.unlock();
        }
        queue_user_cb(client, std::move(cb), lr, {});
        return 0;
      }
    }
    offset = fh->pos;
    if (offset > std::numeric_limits<uint64_t>::max() - size) {
      client->unlock_fh_pos(fh);
      release_gate_unlocked();
      if (lock.owns_lock()) {
        lock.unlock();
      }
      queue_user_cb(client, std::move(cb), -EFBIG, {});
      return 0;
    }
    fpos = offset + size;
    client->unlock_fh_pos(fh);
  }

  auto fail_before_submit = [&](int err) {
    release_gate_unlocked();
    if (lock.owns_lock()) {
      lock.unlock();
    }
    queue_user_cb(client, std::move(cb), err, {});
  };

  if (offset > std::numeric_limits<uint64_t>::max() - size) {
    fail_before_submit(-EFBIG);
    return 0;
  }
  const uint64_t endoff = offset + size;
  if (endoff > client->mdsmap->get_max_filesize() && endoff > in->size) {
    fail_before_submit(-EFBIG);
    return 0;
  }
  if (client->objecter->osdmap_pool_full(in->layout.pool_id)) {
    fail_before_submit(-ENOSPC);
    return 0;
  }

  if (endoff > in->size &&
      client->is_quota_bytes_exceeded(in, endoff - in->size, fh->actor_perms)) {
    fail_before_submit(-EDQUOT);
    return 0;
  }

  utime_t start = mono_clock_now();

  int have = 0;
  // Want Fb like the O_DIRECT path of _write(): @p have is unused (Filer-only),
  // but wanting Fb makes each write wait out an Fb revoke. Without that want,
  // do_write() still takes an Fb reference per write, so a steady write load
  // could keep Fb pinned and stop an Fb revoke from completing.
  int r = client->get_caps(fh, CEPH_CAP_FILE_WR | CEPH_CAP_AUTH_SHARED,
                           CEPH_CAP_FILE_BUFFER, &have, endoff);
  if (r < 0) {
    fail_before_submit(r);
    return 0;
  }
  client->put_cap_ref(in, CEPH_CAP_AUTH_SHARED);

  r = client->clear_suid_sgid(in, fh->actor_perms);
  if (r < 0) {
    client->put_cap_ref(in, CEPH_CAP_FILE_WR);
    fail_before_submit(r);
    return 0;
  }

  if (!in->snaprealm) {
    client->put_cap_ref(in, CEPH_CAP_FILE_WR);
    fail_before_submit(-EINVAL);
    return 0;
  }

  // Filer → Objecter write path. WriteEncMgr performs optional FSCrypt
  // RMW+encrypt (copy into ciphertext bl) then filer->write_trunc. BUFFER is
  // taken in arm_buffer_cap() (plain) or do_write() (FSCrypt).
  auto enc_mgr = ceph::make_ref<Client::WriteEncMgr_NotBuffered>(
      client, fh, offset, size, data, true /* async */);
  if (hold_fscrypt_gate) {
    // We own Client::fscrypt_write_gates; WriteEncMgr must not acquire/release.
    enc_mgr->set_fscrypt_gate_external();
  }
  r = enc_mgr->init();
  if (r < 0) {
    client->put_cap_ref(in, CEPH_CAP_FILE_WR);
    fail_before_submit(r);
    return 0;
  }

  auto* write_ctx = new C_ZC_Write(client, fh, InodeRef(in), start, offset,
                                   size, fpos, fsync, syncdataonly,
                                   std::move(cb), enc_mgr, hold_fscrypt_gate);
  hold_fscrypt_gate = false; // C_ZC_Write / C_ZC_Fsync owns release

  Context* filer_onfinish =
      new C_OnFinisher(new Client::C_Lock_Client_Finisher(client, write_ctx),
                       &client->objecter_finisher);

  // Match _write / C_Write_Finisher (held through optional fsync).
  client->logger->inc(l_c_aio_ops);
  client->inc_aio_in_flight();

  // Unencrypted: take BUFFER, copy layout/snap/truncate under client_lock,
  // unlock, then Filer/Objecter submit (match read path). Holding
  // the lock across write_trunc serializes Objecter and risks lock-order issues
  // with objecter rwlock. Only FSCrypt RMW needs client_lock.
  if (!enc_mgr->encrypted()) {
    enc_mgr->arm_buffer_cap();
    const file_layout_t layout = in->layout;
    const SnapContext snapc = in->snaprealm->get_snap_context();
    const uint64_t truncate_size = in->truncate_size;
    const uint32_t truncate_seq = in->truncate_seq;
    const inodeno_t ino = in->ino;
    int64_t woff = 0;
    uint64_t wsize = 0;
    bufferlist* pbl = nullptr;
    enc_mgr->get_write_params(&woff, &wsize, &pbl);
    lock.unlock();
    client->filer->write_trunc(ino, &layout, snapc, woff, wsize, *pbl,
                               ceph::real_clock::now(), 0, truncate_size,
                               truncate_seq, filer_onfinish);
    return 0;
  }

  // Encrypted: RMW + encrypt under client_lock (shared FSCrypt write gate).
  // On early sync RMW failure, try_finish does not run iofinish — complete
  // the finisher ourselves so C_ZC_Write unwinds caps / aio / user cb / gate.
  r = enc_mgr->read_modify_write(filer_onfinish);
  if (r < 0) {
    enc_mgr->cancel_unarmed_iofinish();
    filer_onfinish->complete(r);
  }
  lock.unlock();
  return 0;
}

int64_t ZeroCopyClient::read(Fh* fh, uint64_t off, uint64_t len, bufferlist* out)
{
  if (!out) {
    return -EINVAL;
  }
  C_SaferCond cond;
  int r = async_read(fh, off, len, [&cond, out](IoResult&& res) {
    if (res.result >= 0) {
      *out = std::move(res.data);
    }
    cond.complete(res.result);
  });
  if (r < 0) {
    return r;
  }
  return cond.wait();
}

int64_t ZeroCopyClient::write(Fh* fh, uint64_t off, bufferlist data, bool fsync)
{
  C_SaferCond cond;
  int r = async_write(
      fh, off, std::move(data),
      [&cond](IoResult&& res) { cond.complete(res.result); }, fsync, false);
  if (r < 0) {
    return r;
  }
  return cond.wait();
}

} // namespace ceph
