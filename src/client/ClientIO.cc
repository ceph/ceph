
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

#include <utility>
#include "include/stringify.h"
#include "common/async/waiter.h"
#include "osdc/Filer.h"
#include "osdc/Objecter.h"

#define dout_subsys ceph_subsys_client
#undef dout_prefix
#define dout_prefix *_dout << "client." << whoami << " "

#define  tout(cct)       if (!cct->_conf->client_trace.empty()) traceout




void Client::update_read_io_size(size_t size) {
  total_read_ops++;
  total_read_size += size;

  if (logger) {
    auto o_avg = logger->get(l_c_rd_sz_avg);
    auto o_sqsum = logger->get(l_c_rd_sz_sqsum);

    auto n_avg = calc_average(o_avg, size, total_read_ops);
    auto n_sqsum = calc_sq_sum(o_sqsum, o_avg, n_avg, size, total_read_ops);

    logger->set(l_c_rd_sz_avg, (uint64_t)n_avg);
    logger->set(l_c_rd_sz_sqsum, (uint64_t)n_sqsum);
  }
}


void Client::update_write_io_size(size_t size) {
  total_write_ops++;
  total_write_size += size;

  if (logger) {
    auto o_avg = logger->get(l_c_wr_sz_avg);
    auto o_sqsum = logger->get(l_c_wr_sz_sqsum);

    auto n_avg = calc_average(o_avg, size, total_write_ops);
    auto n_sqsum = calc_sq_sum(o_sqsum, o_avg, n_avg, size, total_write_ops);

    logger->set(l_c_wr_sz_avg, (uint64_t)n_avg);
    logger->set(l_c_wr_sz_sqsum, (uint64_t)n_sqsum);
  }
}


// ------------
// read, write

loff_t Client::lseek(int fd, loff_t offset, int whence)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  tout(cct) << "lseek" << std::endl;
  tout(cct) << fd << std::endl;
  tout(cct) << offset << std::endl;
  tout(cct) << whence << std::endl;

  std::scoped_lock lock(client_lock);
  Fh *f = get_filehandle(fd);
  if (!f)
    return -EBADF;
#if defined(__linux__) && defined(O_PATH)
  if (f->flags & O_PATH)
    return -EBADF;
#endif
  return _lseek(f, offset, whence);
}


loff_t Client::_lseek(Fh *f, loff_t offset, int whence)
{
  Inode *in = f->inode.get();
  bool whence_check = false;
  loff_t pos = -1;

  switch (whence) {
  case SEEK_END:
    whence_check = true;
  break;

#ifdef SEEK_DATA
  case SEEK_DATA:
    whence_check = true;
  break;
#endif

#ifdef SEEK_HOLE
  case SEEK_HOLE:
    whence_check = true;
  break;
#endif
  }

  if (whence_check) {
    int r = _getattr(in, CEPH_STAT_CAP_SIZE, f->actor_perms);
    if (r < 0)
      return r;
  }

  switch (whence) {
  case SEEK_SET:
    pos = offset;
    break;

  case SEEK_CUR:
    pos = f->pos + offset;
    break;

  case SEEK_END:
    pos = in->effective_size() + offset;
    break;

#ifdef SEEK_DATA
  case SEEK_DATA:
    if (offset < 0 || static_cast<uint64_t>(offset) >= in->effective_size())
      return -ENXIO;
    pos = offset;
    break;
#endif

#ifdef SEEK_HOLE
  case SEEK_HOLE:
    if (offset < 0 || static_cast<uint64_t>(offset) >= in->effective_size())
      return -ENXIO;
    pos = in->effective_size();
    break;
#endif

  default:
    ldout(cct, 1) << __func__ << ": invalid whence value " << whence << dendl;
    return -EINVAL;
  }

  if (pos < 0) {
    return -EINVAL;
  } else {
    f->pos = pos;
  }

  ldout(cct, 8) << "_lseek(" << f << ", " << offset << ", " << whence << ") = " << f->pos << dendl;
  return f->pos;
}



void Client::lock_fh_pos(Fh *f)
{
  ldout(cct, 10) << __func__ << " " << f << dendl;

  if (f->pos_locked || !f->pos_waiters.empty()) {
    ceph::condition_variable cond;
    f->pos_waiters.push_back(&cond);
    ldout(cct, 10) << __func__ << " BLOCKING on " << f << dendl;
    std::unique_lock l{client_lock, std::adopt_lock};
    cond.wait(l, [f, me=&cond] {
      return !f->pos_locked && f->pos_waiters.front() == me;
    });
    l.release();
    ldout(cct, 10) << __func__ << " UNBLOCKING on " << f << dendl;
    ceph_assert(f->pos_waiters.front() == &cond);
    f->pos_waiters.pop_front();
  }

  f->pos_locked = true;
}


void Client::unlock_fh_pos(Fh *f)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

  ldout(cct, 10) << __func__ << " " << f << dendl;
  f->pos_locked = false;
  if (!f->pos_waiters.empty()) {
    // only wake up the oldest waiter
    auto cond = f->pos_waiters.front();
    cond->notify_one();
  }
}


int Client::uninline_data(Inode *in, Context *onfinish)
{
  if (!in->inline_data.length()) {
    onfinish->complete(0);
    return 0;
  }

  char oid_buf[32];
  snprintf(oid_buf, sizeof(oid_buf), "%llx.00000000", (long long unsigned)in->ino);
  object_t oid = oid_buf;

  ObjectOperation create_ops;
  create_ops.create(false);

  objecter->mutate(oid,
		   OSDMap::file_to_object_locator(in->layout),
		   create_ops,
		   in->snaprealm->get_snap_context(),
		   ceph::real_clock::now(),
		   0,
		   NULL);

  bufferlist inline_version_bl;
  encode(in->inline_version, inline_version_bl);

  ObjectOperation uninline_ops;
  uninline_ops.cmpxattr("inline_version",
                        CEPH_OSD_CMPXATTR_OP_GT,
                        CEPH_OSD_CMPXATTR_MODE_U64,
                        inline_version_bl);
  bufferlist inline_data = in->inline_data;
  uninline_ops.write(0, inline_data, in->truncate_size, in->truncate_seq);
  uninline_ops.setxattr("inline_version", stringify(in->inline_version));

  objecter->mutate(oid,
		   OSDMap::file_to_object_locator(in->layout),
		   uninline_ops,
		   in->snaprealm->get_snap_context(),
		   ceph::real_clock::now(),
		   0,
		   onfinish);

  return 0;
}


//

// blocking osd interface

int Client::read(int fd, char *buf, loff_t size, loff_t offset)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;
  if (logger) {
    inc_sync_in_flight();
  }

  tout(cct) << "read" << std::endl;
  tout(cct) << fd << std::endl;
  tout(cct) << size << std::endl;
  tout(cct) << offset << std::endl;

  std::unique_lock lock(client_lock);
  Fh *f = get_filehandle(fd);
  if (!f) {
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }
#if defined(__linux__) && defined(O_PATH)
  if (f->flags & O_PATH) {
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }
#endif
  bufferlist bl;
#if defined(__linux__)
  /* We can't return bytes written larger than INT_MAX, clamp size to
   * that or FSCRYPT_MAXIO_SIZE*/
  Inode *in = f->inode.get();
  if (in->is_fscrypt_enabled()) {
    size = std::min(size, (loff_t)FSCRYPT_MAXIO_SIZE);
  } else {
    size = std::min(size, (loff_t)INT_MAX);
  }
#else
  size = std::min(size, (loff_t)INT_MAX);
#endif
  int r = _read(f, offset, size, &bl);
  ldout(cct, 3) << "read(" << fd << ", " << (void*)buf << ", " << size << ", " << offset << ") = " << r << dendl;
  if (r >= 0) {
    lock.unlock();
    bl.begin().copy(bl.length(), buf);
    r = bl.length();
  }
  if (logger) {
    dec_sync_in_flight();
  }
  return r;
}


int Client::preadv(int fd, const struct iovec *iov, int iovcnt, loff_t offset)
{
  return _preadv_pwritev(fd, iov, iovcnt, offset, false);
}


void Client::C_Read_Finisher::finish_io(int r)
{
  utime_t lat;

  // Caller holds client_lock so we don't need to take it.

  if (r >= 0) {
    if (is_read_async) {
    } else {
      // may need to retry on short read
    }

    clnt->update_read_io_size(size);
    if (movepos) {
      // adjust fd pos
      f->pos = offset + r;
    }
    
    lat = mono_clock_now();
    lat -= start;
    clnt->subvolume_tracker->add_metric(in->ino, SimpleIOMetric{false, lat, static_cast<uint32_t>(r)});
    ++clnt->nr_read_request;
    clnt->update_io_stat_read(lat);
  }

  iofinished = true;

  if (have_caps) {
    clnt->put_cap_ref(in, CEPH_CAP_FILE_RD);
  }

  if (movepos) {
    clnt->unlock_fh_pos(f);
  }

  clnt->logger->inc(l_c_aio_completions);
  clnt->dec_aio_in_flight();
  onfinish->complete(r);
  delete this;
}

void Client::C_Read_Sync_NonBlocking::start()
{
#if defined(__linux__)
  clnt->fscrypt->prepare_data_read(in->fscrypt_ctx,
                            &in->fscrypt_key_validator,
			    off, len, in->size,
			    &read_start, &read_len,
			    &fscrypt_denc);

  pos = read_start;
  left = read_len;
#else
  pos = off;
  left = len;

#endif
  retry();
}

void Client::C_Read_Sync_NonBlocking::retry()
{
  // finish() may have to ask the MDS for the file size (a short read
  // without the Fs cap) and wait for the reply. It must not wait in the
  // Objecter's dispatch, on a messenger worker thread: that thread may be
  // the one that has to read the reply. Nor on objecter_finisher, which
  // completes the writes whose cap references the MDS may be waiting for
  // before it answers.
  //
  // The Fr reference is put as soon as the OSD has replied, before the
  // completion is queued: a completion waiting for the MDS on the finisher
  // must not keep the reads queued behind it from giving back the
  // references the MDS is waiting for (it may have to revoke Fr from this
  // client before it can answer). Nothing in the dispatch blocks:
  // client_lock is not held across a wait for the MDS.
  filer->read_trunc(in->ino, &in->layout, in->snapid, pos, left, &tbl, 0,
                    in->truncate_size, in->truncate_seq,
                    new LambdaContext([this](int r) {
                      if (have_caps) {
                        std::scoped_lock l(clnt->client_lock);
                        clnt->put_cap_ref(in, CEPH_CAP_FILE_RD);
                      }
                      // Only a short read (or ENOENT) can get to the getattr
                      // in finish(): anything else completes here, and does
                      // not wait behind a completion that waits for the MDS.
                      if ((r >= 0 && tbl.length() >= (unsigned)wanted) ||
                          (r < 0 && r != -ENOENT)) {
                        complete(r);
                        return;
                      }
                      clnt->nonblocking_read_finisher.queue(
                        new LambdaContext([this](int r) { complete(r); }), r);
                    }));
}


/**
 * The following method implements most of what _read_sync does, but in a
 * way that works with the non-blocking read path.
 */
void Client::C_Read_Sync_NonBlocking::finish(int r)
{
  clnt->client_lock.lock();

  auto effective_size = in->effective_size();

#if defined(__linux__)
  auto target_len = std::min(len, effective_size - off);
  bufferlist encbl;
  bufferlist *pbl = (fscrypt_denc ? &encbl : bl);
#else
  bufferlist *pbl = bl;
#endif
  if (r == -ENOENT) {
    // if we get ENOENT from OSD, assume 0 bytes returned
    r = 0;
  } else if (r < 0) {
    // pass error to caller
    goto error;
  }

  if (tbl.length()) {
    r = tbl.length();

    read += r;
    pos += r;
    left -= r;
    pbl->claim_append(tbl);
  }

  // short read?
  if (r >= 0 && r < wanted) {
    if (pos < effective_size) {
      // zero up to known EOF
      int64_t some = effective_size - pos;
      if (some > left)
        some = left;
      auto z = buffer::ptr_node::create(some);
      z->zero();
      pbl->push_back(std::move(z));
      read += some;
      pos += some;
      left -= some;
      if (left == 0)
        goto success;
    }

    // reverify size
    {
      // As in the blocking path (_read), the Fr reference is not held
      // while waiting for the MDS (retry() put it when the OSD replied).
      r = clnt->_getattr(in, CEPH_STAT_CAP_SIZE, f->actor_perms);
      if (r < 0)
        goto error;
    }

    // The size may have grown: read on, as _read() does.  Only while Fr
    // is still issued: getting it back through get_caps() may wait.
    if ((uint64_t)pos < in->effective_size() && have_caps &&
        in->caps_issued_mask(CEPH_CAP_FILE_RD)) {
      in->get_cap_ref(CEPH_CAP_FILE_RD);  // put by retry() on the OSD reply
      wanted = left;
      retry();
      clnt->client_lock.unlock();
      return;
    }

    // eof, or Fr was revoked meanwhile: a short read.
  }

success:
  if (r >= 0) {
#if defined(__linux__)
    if (fscrypt_denc) {
      // Read amplification is the ratio of aligned physical span to logical
      // read size (e.g. read(4000, 8192) spans 0..12288 -> amp 1.5).
      if (target_len > 0) {
        uint64_t amp_x100 = (read_len * 100) / target_len;
        clnt->logger->inc(l_c_fscrypt_rd_amp, amp_x100);
      }
      std::vector<ObjectCacher::ObjHole> holes;
      auto dec_start = mono_clock_now();
      r = fscrypt_denc->decrypt_bl(off, target_len, read_start, holes, pbl);
      clnt->logger->tinc(l_c_fscrypt_dec_lat, mono_clock_now() - dec_start);
      if (r < 0) {
	ldout(clnt->cct, 20) << __func__ << "(): failed to decrypt buffer: r=" << r << dendl;
      }
      bl->claim_append(*pbl);
      clnt->logger->tinc(l_c_fscrypt_rd_lat, mono_clock_now() - start_time);
    }
#endif
    // r is expected to hold value of effective bytes read.
    // in the case of fscrypt, this will be the logical size. So if all bytes read
    // is equal to read_len, then display logical size.
    if ((int)read_len == read) {
      r = len;
    } else {
      r = read;
    }

    clnt->subvolume_tracker->add_metric(in->ino, SimpleIOMetric(false, mono_clock_now() - start_time, r));
  }
error:

  // onfinish puts the Fr reference it was created with, before client_lock
  // is released: give it one to put.
  if (have_caps)
    in->get_cap_ref(CEPH_CAP_FILE_RD);
  onfinish->complete(r);
  fini = true;

  clnt->client_lock.unlock();
}


int64_t Client::_read(Fh *f, int64_t offset, uint64_t size, bufferlist *bl,
                      Context *onfinish, bool read_for_write)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

  ldout(cct, 10) << __func__ << " " << f->inode.get() << " " << offset << "~"
                 << size << dendl;

  if ((f->mode & CEPH_FILE_MODE_RD) == 0 && !read_for_write)
    return -EBADF;

  // zero bytes read is not supported by osd
  if (size == 0) {
    if (onfinish) {
      onfinish->complete(0);
    }
    return 0;
  }

  int want, have = 0;
  bool movepos = false;
  std::unique_ptr<Context> iofinish = nullptr;
  std::unique_ptr<C_Read_Finisher> crf = nullptr;
  int64_t rc = 0;
  const auto& conf = cct->_conf;
  Inode *in = f->inode.get();
  utime_t lat;
  utime_t start = mono_clock_now();
  CRF_iofinish *crf_iofinish = nullptr;

  //bool lazy = f->mode == CEPH_FILE_MODE_LAZY;

  if (offset < 0) {
    lock_fh_pos(f);
    offset = f->pos;
    movepos = true;
  }
  loff_t start_pos = offset;

  if (in->inline_version == 0) {
    auto r = _getattr(in, CEPH_STAT_CAP_INLINE_DATA, f->actor_perms, true);
    if (r < 0) {
      rc = r;
      goto done;
    }
    ceph_assert(in->inline_version > 0);
  }

retry:
  if (f->mode & CEPH_FILE_MODE_LAZY)
    want = CEPH_CAP_FILE_CACHE | CEPH_CAP_FILE_LAZYIO;
  else
    want = CEPH_CAP_FILE_CACHE;
  {
    auto r = get_caps(f, CEPH_CAP_FILE_RD, want, &have, -1);
    if (r < 0) {
      rc = r;
      goto done;
    }
  }
  if (f->flags & O_DIRECT)
    have &= ~(CEPH_CAP_FILE_CACHE | CEPH_CAP_FILE_LAZYIO);

  if (in->inline_version < CEPH_INLINE_NONE) {
    uint32_t len = in->inline_data.length();
    uint64_t endoff = offset + size;
    if (endoff > in->effective_size())
      endoff = in->effective_size();

    if (offset < len) {
      if (endoff <= len) {
        bl->substr_of(in->inline_data, offset, endoff - offset);
      } else {
        bl->substr_of(in->inline_data, offset, len - offset);
        bl->append_zero(endoff - len);
      }
      rc = endoff - offset;
    } else if ((uint64_t)offset < endoff) {
      bl->append_zero(endoff - offset);
      rc = endoff - offset;
    } else {
      rc = 0;
    }
    goto success;
  }

  if (onfinish) {
     crf_iofinish = new CRF_iofinish();
     iofinish.reset(crf_iofinish);

     crf.reset(new
       C_Read_Finisher(this, onfinish, iofinish.get(),
                       !conf->client_debug_force_sync_read &&
                         conf->client_oc &&
                         (have & (CEPH_CAP_FILE_CACHE |
                                  CEPH_CAP_FILE_LAZYIO)),
                       have, movepos, f, in, f->pos, offset, size));

    crf_iofinish->CRF = crf.get();
    // Track aio here so both the ObjectCacher path and C_Read_Sync_NonBlocking
    // (used by ceph_ll_nonblocking_readv_writev when client_oc is off / no Fc)
    // update aio_in_flight / aio_in_flight_peak.
    logger->inc(l_c_aio_ops);
    inc_aio_in_flight();
  }

  // There are three cases to be handled at this point:
  //
  // CAES 1 - blocking or non-blocking caller with the client holding Fc caps
  //          and client_debug_force_sync_read being default (`false)
  //
  // CASE 2 - non-blocking caller with sync read from the OSD (since client
  //          does not have the required caps or the above config is set)
  //
  // CASE 3 - blocking call by the caller

  if (!conf->client_debug_force_sync_read &&
      conf->client_oc &&
      (have & (CEPH_CAP_FILE_CACHE | CEPH_CAP_FILE_LAZYIO))) {
    // CAES 1 - blocking or non-blocking caller with the client holding Fc caps
    //          and client_debug_force_sync_read being default (`false)

    if (f->flags & O_RSYNC) {
      _flush_range(in, offset, size);
    }
    rc = _read_async(f, offset, size, bl, iofinish.get());

    if (onfinish) {
      // handle non-blocking caller (onfinish != nullptr), we can now safely
      // release all the managed pointers, but we might need to do something
      // with iofinisher.
      Context *iof = iofinish.release();
      crf.release();

      if (rc < 0)
        iof->complete(rc);

      // allow caller to wait on onfinish...
      return 0;
    }

    if (rc < 0)
      goto done;
  } else if (onfinish) {
    // CASE 2 - non-blocking caller with sync read from the OSD (since client
    //          does not have the required caps or the above config is set)

    // handle _sync_read without blocking...
    // This sounds odd, but we want to accomplish what is done in the else
    // branch below but in a non-blocking fashion. The code in _read_sync
    // is duplicated and modified and exists in
    // C_Read_Sync_NonBlocking::finish().

    C_Read_Sync_NonBlocking *crsa =
      new C_Read_Sync_NonBlocking(this, iofinish.release(), f, in, f->pos,
                                  offset, size, bl, filer.get(), have);
      crf.release();

      // Now make first attempt at performing _read_sync
      crsa->start();

      // Now the C_Read_Sync_NonBlocking is going to handle EVERYTHING else
      // Allow caller to wait on onfinish...
      return 0;
  } else {
    // CASE 3 - blocking call by the caller

    if (f->flags & O_DIRECT)
      _flush_range(in, offset, size);

    bool checkeof = false;
    rc = _read_sync(f, offset, size, bl, &checkeof);
    if (rc < 0)
      goto done;
    if (checkeof) {
      offset += rc;
      size -= rc;

      put_cap_ref(in, CEPH_CAP_FILE_RD);
      have = 0;
      // reverify size
      {
        auto r = _getattr(in, CEPH_STAT_CAP_SIZE, f->actor_perms);
        if (r < 0) {
          rc = r;
          goto done;
        }
      }

      // eof?  short read.
      if ((uint64_t)offset < in->effective_size())
	goto retry;
    }
  }

success:
  ceph_assert(rc >= 0);
  update_read_io_size(bl->length());
  if (movepos) {
    // adjust fd pos
    f->pos = start_pos + rc;
  }
  
  lat = mono_clock_now();
  lat -= start;
  subvolume_tracker->add_metric(in->ino, SimpleIOMetric{false, lat, bl->length()});
  ++nr_read_request;
  update_io_stat_read(lat);

done:
  // done!
  if (have) {
    put_cap_ref(in, CEPH_CAP_FILE_RD);
  }
  if (movepos) {
    unlock_fh_pos(f);
  }
  return rc;
}


Client::C_Readahead::C_Readahead(Client *c, Fh *f) :
    client(c), f(f), start_time(mono_clock_now()) {
  f->get();
  f->readahead.inc_pending();
}


Client::C_Readahead::~C_Readahead() {
  f->readahead.dec_pending();
  client->_put_fh(f);
}


void Client::C_Readahead::finish(int r) {
  lgeneric_subdout(client->cct, client, 20) << "client." << client->get_nodeid() << " " << "C_Readahead on " << f->inode << dendl;
  client->put_cap_ref(f->inode.get(), CEPH_CAP_FILE_RD | CEPH_CAP_FILE_CACHE);
  if (r > 0) {
    client->update_read_io_size(r);
    client->subvolume_tracker->add_metric(f->inode->ino, SimpleIOMetric(false, mono_clock_now()-start_time, r));
  }
}


void Client::do_readahead(Fh *f, Inode *in, uint64_t off, uint64_t len)
{
  if(f->readahead.get_min_readahead_size() > 0) {
    pair<uint64_t, uint64_t> readahead_extent = f->readahead.update(off, len, in->effective_size());
    if (readahead_extent.second > 0) {
      ldout(cct, 20) << "readahead " << readahead_extent.first << "~" << readahead_extent.second
		     << " (caller wants " << off << "~" << len << ")" << dendl;
      Context *onfinish2 = new C_Readahead(this, f);
      int r2 = objectcacher->file_read(&in->oset, &in->layout, in->snapid,
				       readahead_extent.first, readahead_extent.second,
				       NULL, 0, onfinish2);
      if (r2 > 0) {
	logger->inc(l_c_osdc_hit);
      } else if (r2 == 0) {
	logger->inc(l_c_osdc_miss);
      }

      if (r2 == 0) {
	ldout(cct, 20) << "readahead initiated, c " << onfinish2 << dendl;
	get_cap_ref(in, CEPH_CAP_FILE_RD | CEPH_CAP_FILE_CACHE);
      } else {
	ldout(cct, 20) << "readahead was no-op, already cached" << dendl;
	delete onfinish2;
      }
    }
  }
}


void Client::C_Read_Async_Finisher::finish(int r)
{
#if defined(__linux__)
  if (denc && r > 0) {
      // Read amplification is the ratio of aligned physical span to logical
      // read size (e.g. read(4000, 8192) spans 0..12288 -> amp 1.5).
      if (len > 0) {
        uint64_t amp_x100 = (read_len * 100) / len;
        clnt->logger->inc(l_c_fscrypt_rd_amp, amp_x100);
      }
      std::vector<ObjectCacher::ObjHole> holes;
      auto dec_start = mono_clock_now();
      r = denc->decrypt_bl(off, len, read_start, holes, bl);
      clnt->logger->tinc(l_c_fscrypt_dec_lat, mono_clock_now() - dec_start);
      if (r < 0) {
        // ldout(cct, 20) << __func__ << "(): failed to decrypt buffer: r=" << r << dendl;
      } else {
        r = bl->length();
      }
  }
#endif
  // Do read ahead as long as we aren't completing with 0 bytes
  if (r != 0)
    clnt->do_readahead(f, in, off, len);

  // aio_in_flight is tracked by C_Read_Finisher when used from _read.
  onfinish->complete(r);
}


int Client::_read_async(Fh *f, uint64_t off, uint64_t len, bufferlist *bl,
			Context *onfinish)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

  const auto& conf = cct->_conf;
  Inode *in = f->inode.get();
  std::unique_ptr<Context> io_finish = nullptr;
  C_SaferCond *io_finish_cond = nullptr;

  ldout(cct, 10) << __func__ << " " << *in << " " << off << "~" << len << dendl;
  
  uint64_t read_start;
  uint64_t read_len;

  auto effective_size = in->effective_size();
  if (off + len > effective_size) {
    len = effective_size - off;
  }

#if defined(__linux__)
  FSCryptFDataDencRef fscrypt_denc;
  fscrypt->prepare_data_read(in->fscrypt_ctx,
                             &in->fscrypt_key_validator,
                             off, len, in->size,
                             &read_start, &read_len,
                             &fscrypt_denc);
#else
  read_start = off;
  read_len = len;
#endif

  // get Fc cap ref before commencing read
  get_cap_ref(in, CEPH_CAP_FILE_CACHE);

  if (onfinish != nullptr) {
    // aio_in_flight is incremented by _read when it creates C_Read_Finisher.
    io_finish.reset(new C_Read_Async_Finisher(this, onfinish, f, in, bl,
                                              f->pos, off, len,
#if defined(__linux__)
                                              fscrypt_denc,
#endif
					      read_start, read_len));
  }

  // trim read based on file size?
  if ((off >= effective_size) || (len == 0)) {
    // read is requested at the EOF or the read len is zero, therefore release
    // Fc cap first before proceeding further
    put_cap_ref(in, CEPH_CAP_FILE_CACHE);

    // If not async, immediate return of 0 bytes
    if (onfinish == nullptr) {
      return 0;
    }

    // Release C_Read_Async_Finisher from managed pointer, we need to complete
    // immediately. The C_Read_Async_Finisher is safely handled and won't be
    // abandoned.

    // Complete the crf immediately with 0 bytes
    io_finish.release()->complete(0);

    // Signal async completion
    return 0;
  }

  auto target_len = std::min(len, effective_size - off);
  
  ldout(cct, 10) << " min_bytes=" << f->readahead.get_min_readahead_size()
                 << " max_bytes=" << f->readahead.get_max_readahead_size()
                 << " max_periods=" << conf->client_readahead_max_periods << dendl;

  // read (and possibly block)
  //
  int r = 0;
  if (onfinish == nullptr) {
    io_finish_cond = new C_SaferCond("Client::_read_async flock");
    io_finish.reset(io_finish_cond);
  }

  auto start_time = mono_clock_now();

  std::vector<ObjectCacher::ObjHole> holes;
  r = objectcacher->file_read_ex(&in->oset, &in->layout, in->snapid,
                                 read_start, read_len, bl, 0, &holes, io_finish.get());
  if (r > 0) {
    logger->inc(l_c_osdc_hit);
  } else if (r == 0) {
    logger->inc(l_c_osdc_miss);
  }

  if (onfinish != nullptr) {
    // put the cap ref since we're releasing C_Read_Async_Finisher
    put_cap_ref(in, CEPH_CAP_FILE_CACHE);
    // Release C_Read_Async_Finisher from managed pointer, either
    // file_read will result in non-blocking complete, or we need to complete
    // immediately. In either case, the C_Read_Async_Finisher is safely
    // handled and won't be abandoned.
    Context *crf = io_finish.release();
    if (r != 0) {
      // need to do readahead, so complete the crf
      crf->complete(r);
    }
    return 0;
  }

  // Wait for the blocking read to complete and then do readahead
  if (r == 0) {
    client_lock.unlock();
    r = io_finish_cond->wait();

    client_lock.lock();
    put_cap_ref(in, CEPH_CAP_FILE_CACHE);
  } else {
    put_cap_ref(in, CEPH_CAP_FILE_CACHE);
  }

  if (r >= 0) {
#if defined(__linux__) 
    if (fscrypt_denc) {
      // Read amplification is the ratio of aligned physical span to logical
      // read size (e.g. read(4000, 8192) spans 0..12288 -> amp 1.5).
      if (target_len > 0) {
        uint64_t amp_x100 = (read_len * 100) / target_len;
        logger->inc(l_c_fscrypt_rd_amp, amp_x100);
      }
      auto dec_start = mono_clock_now();
      r = fscrypt_denc->decrypt_bl(off, target_len, read_start, holes, bl);
      logger->tinc(l_c_fscrypt_dec_lat, mono_clock_now() - dec_start);
      if (r < 0) {
        ldout(cct, 20) << __func__ << "(): failed to decrypt buffer: r=" << r << dendl;
        return r;
      }
      logger->tinc(l_c_fscrypt_rd_lat, mono_clock_now() - start_time);
    }
#endif
    r = bl->length();

    update_read_io_size(bl->length());
    subvolume_tracker->add_metric(in->ino, SimpleIOMetric{false, mono_clock_now() - start_time, bl->length()});
  } else {
    put_cap_ref(in, CEPH_CAP_FILE_CACHE);
  }

  do_readahead(f, in, off, len);

  return r;
}


int Client::_read_sync(Fh *f, uint64_t off, uint64_t len, bufferlist *bl,
		       bool *checkeof)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));
  if (len == 0) {
    // zero byte read is not supported by OSD
    return 0;
  }

  Inode *in = f->inode.get();

  auto effective_size = in->effective_size();
  auto target_len = std::min(len, effective_size - off);
uint64_t read_start;
  uint64_t read_len;

#if defined(__linux__)
  FSCryptFDataDencRef fscrypt_denc;
  fscrypt->prepare_data_read(in->fscrypt_ctx,
                             &in->fscrypt_key_validator,
                             off, len, in->size,
                             &read_start, &read_len,
                             &fscrypt_denc);
#else
  read_start = off;
  read_len = len;
#endif
  uint64_t pos = read_start;
  int left = read_len;
  int read = 0;

  bufferlist encbl;
#if defined(__linux__) 
  bufferlist *pbl = (fscrypt_denc ? &encbl : bl);
#else
  bufferlist *pbl = bl;
#endif
  ldout(cct, 10) << __func__ << " " << *in << " " << off << "~" << len << dendl;

  auto start_time = mono_clock_now();
  // 0 success, 1 continue and < 0 error happen.
  auto wait_and_copy = [&](C_SaferCond &onfinish, bufferlist &tbl, int wanted) {
    int r = onfinish.wait();

    // if we get ENOENT from OSD, assume 0 bytes returned
    if (r == -ENOENT)
      r = 0;
    if (r < 0)
      return r;

    if (tbl.length()) {
      r = tbl.length();

      read += r;
      pos += r;
      left -= r;
      pbl->claim_append(tbl);
    }

    // short read?
    if (r >= 0 && r < wanted) {
      if (pos < effective_size) {
	// zero up to known EOF
	int64_t some = effective_size - pos;
	if (some > left)
	  some = left;
	auto z = buffer::ptr_node::create(some);
	z->zero();
	pbl->push_back(std::move(z));
	read += some;
	pos += some;
	left -= some;
	if (left == 0)
          return 0;
      }

      *checkeof = true;
      return 0;
    }
    return 1;
  };

  int r = 0;

  while (left > 0) {
    C_SaferCond onfinish("Client::_read_sync flock");
    bufferlist tbl;

    int wanted = left;

    // TODO: Incorporate holes into the read
    filer->read_trunc(in->ino, &in->layout, in->snapid,
		      pos, left, &tbl, 0,
		      in->truncate_size, in->truncate_seq,
		      &onfinish);
    client_lock.unlock();
    r = wait_and_copy(onfinish, tbl, wanted);
    client_lock.lock();
    if (!r)
      break;
    if (r < 0)
      return r;
  }

  if (r >= 0) {
#if defined(__linux__)
    if (fscrypt_denc) {
      // Read amplification is the ratio of aligned physical span to logical
      // read size (e.g. read(4000, 8192) spans 0..12288 -> amp 1.5).
      if (target_len > 0) {
        uint64_t amp_x100 = (read_len * 100) / target_len;
        logger->inc(l_c_fscrypt_rd_amp, amp_x100);
      }
      std::vector<ObjectCacher::ObjHole> holes;
      auto dec_start = mono_clock_now();
      r = fscrypt_denc->decrypt_bl(off, target_len, read_start, holes, pbl);
      logger->tinc(l_c_fscrypt_dec_lat, mono_clock_now() - dec_start);
      if (r < 0) {
        ldout(cct, 20) << __func__ << "(): failed to decrypt buffer: r=" << r << dendl;
      }

      read = pbl->length();
      bl->claim_append(*pbl);
      logger->tinc(l_c_fscrypt_rd_lat, mono_clock_now() - start_time);
    } else
#endif
      read = pbl->length();
  }
  return read;
}


int Client::write(int fd, const char *buf, loff_t size, loff_t offset) 
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;
  if (logger) {
    inc_sync_in_flight();
  }

  tout(cct) << "write" << std::endl;
  tout(cct) << fd << std::endl;
  tout(cct) << size << std::endl;
  tout(cct) << offset << std::endl;

  std::scoped_lock lock(client_lock);
  Fh *fh = get_filehandle(fd);
  if (!fh) {
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }
#if defined(__linux__) && defined(O_PATH)
  if (fh->flags & O_PATH) {
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }
#endif
#if defined(__linux__)
  /* We can't return bytes written larger than INT_MAX, clamp size to
   * that or FSCRYPT_MAXIO_SIZE*/
  Inode *in = fh->inode.get();
  if (in->is_fscrypt_enabled()) {
    size = std::min(size, (loff_t)FSCRYPT_MAXIO_SIZE);
  } else {
    size = std::min(size, (loff_t)INT_MAX);
  }
#else
  size = std::min(size, (loff_t)INT_MAX);
#endif
  bufferlist bl;
  bl.append(buf, size);
  int r = _write(fh, offset, size, std::move(bl));
  ldout(cct, 3) << "write(" << fd << ", \"...\", " << size << ", " << offset << ") = " << r << dendl;
  if (logger) {
    dec_sync_in_flight();
  }
  return r;
}


int Client::pwritev(int fd, const struct iovec *iov, int iovcnt, int64_t offset)
{
  return _preadv_pwritev(fd, iov, iovcnt, offset, true);
}


int64_t Client::_preadv_pwritev_locked(Fh *fh, const struct iovec *iov,
                                       int iovcnt, int64_t offset,
                                       bool write, bool clamp_to_int,
                                       Context *onfinish, bufferlist *blp,
                                       bool do_fsync, bool syncdataonly)
{
    ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

#if defined(__linux__) && defined(O_PATH)
    if (fh->flags & O_PATH)
        return -EBADF;
#endif
    if(iovcnt < 0) {
      return -EINVAL;
    }
    size_t totallen = 0;
    for (int i = 0; i < iovcnt; i++) {
        totallen += iov[i].iov_len;
    }

    /*
     * Some of the API functions take 64-bit size values, but only return
     * 32-bit signed integers. Clamp the I/O sizes in those functions so that
     * we don't do I/Os larger than the values we can return.
     */
    bufferlist data;
    if (clamp_to_int) {
#if defined(__linux__)
  /* We can't return bytes written larger than INT_MAX, clamp size to
   * that or FSCRYPT_MAXIO_SIZE*/
      Inode *in = fh->inode.get();
      if (in->is_fscrypt_enabled()) {
        totallen = std::min(totallen, (size_t)FSCRYPT_MAXIO_SIZE);
      } else {
        totallen = std::min(totallen, (size_t)INT_MAX);
      }
#else
      totallen = std::min(totallen, (size_t)INT_MAX);
#endif
      size_t total_appended = 0;
      for (int i = 0; i < iovcnt; i++) {
        if (iov[i].iov_len > 0) {
          if (total_appended + iov[i].iov_len >= totallen) {
            data.append((const char *)iov[i].iov_base, totallen - total_appended);
            break;
          } else {
            data.append((const char *)iov[i].iov_base, iov[i].iov_len);
            total_appended += iov[i].iov_len;
          }
        }
      }
    } else {
      for (int i = 0; i < iovcnt; i++) {
        data.append((const char *)iov[i].iov_base, iov[i].iov_len);
      }
    }

    if (write) {
        int64_t w = _write(fh, offset, totallen, std::move(data), onfinish, do_fsync, syncdataonly);
        ldout(cct, 3) << "pwritev(" << fh << ", \"...\", " << totallen << ", " << offset << ") = " << w << dendl;
        return w;
    } else {
        bufferlist bl;
        int64_t r = _read(fh, offset, totallen, blp ? blp : &bl,
                          onfinish);
        ldout(cct, 3) << "preadv(" << fh << ", " <<  offset << ") = " << r << dendl;
        if (r <= 0) {
          return r;
        }

        client_lock.unlock();
        copy_bufferlist_to_iovec(iov, iovcnt, blp ? blp : &bl, r);
        client_lock.lock();
        return r;
    }
}


int Client::_preadv_pwritev(int fd, const struct iovec *iov, int iovcnt,
                            int64_t offset, bool write, Context *onfinish,
                            bufferlist *blp)
{
    RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
    if (!mref_reader.is_state_satisfied())
      return -ENOTCONN;

    tout(cct) << fd << std::endl;
    tout(cct) << offset << std::endl;

    if (onfinish == nullptr && logger) {
      inc_sync_in_flight();
    }
    std::scoped_lock cl(client_lock);
    Fh *fh = get_filehandle(fd);
    if (!fh) {
      if (onfinish == nullptr && logger) {
        dec_sync_in_flight();
      }
      return -EBADF;
    }
    auto r = _preadv_pwritev_locked(fh, iov, iovcnt, offset, write, true,
                                    onfinish, blp);
    if (onfinish == nullptr && logger) {
      dec_sync_in_flight();
    }
    return r;
}


int64_t Client::_write_success(Fh *f, utime_t start, uint64_t fpos,
                               int64_t request_offset, uint64_t request_size,
                               int64_t offset, uint64_t size, Inode *in,
                               bool encrypted)
{
  utime_t lat;
  uint64_t totalwritten;
  int64_t r;

  update_write_io_size(size);
  // time
  lat = mono_clock_now();
  lat -= start;

  subvolume_tracker->add_metric(in->ino, SimpleIOMetric{true, lat, static_cast<uint32_t>(size)});
  ++nr_write_request;
  update_io_stat_write(lat);

  if (fpos) {
    lock_fh_pos(f);
    f->pos = fpos;
    unlock_fh_pos(f);
  }
  totalwritten = size;
  r = (int64_t)request_size;

  // extend file?
  if (request_size + request_offset > in->effective_size()) {
    if (encrypted) {
      in->set_effective_size(request_size + request_offset);
      in->mark_caps_dirty(CEPH_CAP_FILE_WR);
    }
    ldout(cct, 7) << "in->effective_size()=" << in->effective_size() << dendl;
    in->size = totalwritten + offset;
    in->mark_caps_dirty(CEPH_CAP_FILE_WR);

    if (is_quota_bytes_approaching(in, f->actor_perms)) {
      check_caps(in, CHECK_CAPS_NODELAY);
    } else if (is_max_size_approaching(in)) {
      check_caps(in, 0);
    }

    ldout(cct, 7) << "wrote to " << totalwritten+offset << ", effective size " << request_size + request_offset << ", extending file size" << dendl;
  } else {
    ldout(cct, 7) << "wrote to " << totalwritten+offset << ", effective size " << request_size + request_offset << ", leaving file size at " << in->size << dendl;
  }

  // mtime
  in->mtime = in->ctime = ceph_clock_now();
  in->change_attr++;
  in->mark_caps_dirty(CEPH_CAP_FILE_WR);

  return r;
}


void Client::C_Lock_Client_Finisher::finish(int r)
{
  std::scoped_lock lock(clnt->client_lock);
  onfinish->complete(r);
}


void Client::C_Write_Finisher::finish_io(int r)
{
  bool fini;

  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));

  clnt->put_cap_ref(in, CEPH_CAP_FILE_BUFFER);

  if (r >= 0) {
    if (is_file_write) {
      if ((f->flags & O_SYNC) || (f->flags & O_DSYNC)) {
        clnt->_flush_range(in, offset, size);
      }
    }

    r = clnt->_write_success(f, start, fpos, req_ofs, req_size, offset, size, in, encrypted);
  }

  iofinished = true;
  iofinished_r = r;
  fini = try_complete();

  if (fini)
    delete this;
}


void Client::C_Write_Finisher::finish_onuninline(int r)
{
  // Called by _write with client_lock held.
  onuninlinefinished = true;
  onuninlinefinished_r = r;

  if (try_complete())
    delete this;
}


void Client::C_Write_Finisher::finish_fsync(int r)
{
  bool fini;
  client_t const whoami = clnt->whoami;  // For the benefit of ldout prefix

  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));

  ldout(clnt->cct, 3) << "finish_fsync r = " << r << dendl;

  fsync_finished = true;
  fsync_r = r;
  fini = try_complete();

  if (fini)
    delete this;
}


bool Client::C_Write_Finisher::try_complete()
{
  client_t const whoami = clnt->whoami;  // For the benefit of ldout prefix

  ldout(clnt->cct, 19) << "C_Write_Finisher::try_complete this " << this 
                       << " onuninlinefinished " << onuninlinefinished
                       << " iofinished " << iofinished
                       << " iofinished_r " << iofinished_r
                       << " fsync_finished " << fsync_finished
                       << dendl;

  if (onuninlinefinished && iofinished && !fsync_finished && iofinished_r >= 0) {
    // Done with I/O AND uninline, but we want to do fsync
    CWF_fsync_finish *fsync_f = new CWF_fsync_finish(this);
    C_nonblocking_fsync_state *state = new C_nonblocking_fsync_state(clnt, in, syncdataonly, fsync_f);

    // Kick fsync off... and all will magically complete eventually...
    ldout(clnt->cct, 19) << "kickoff fsync onfinish " << onfinish << dendl;
    state->advance();
  } else if (onuninlinefinished && iofinished) {
    // Now we are REALLY done...
    clnt->put_cap_ref(in, CEPH_CAP_FILE_WR);

    if (fsync_r < 0) {
      ldout(clnt->cct, 19) << " complete with fsync_r " << fsync_r << dendl;
      onfinish->complete(fsync_r);
    } else if (onuninlinefinished_r < 0 && onuninlinefinished_r != -ECANCELED) {
      ldout(clnt->cct, 19) << " complete with onuninlinefinished_r " << onuninlinefinished_r << dendl;
      onfinish->complete(onuninlinefinished_r);
    } else {
      ldout(clnt->cct, 19) << " complete with iofinished_r " << iofinished_r << dendl;
      onfinish->complete(iofinished_r);
    }
    if (encrypted) {
      clnt->logger->tinc(l_c_fscrypt_wr_lat, mono_clock_now() - start);
    }
    clnt->logger->inc(l_c_aio_completions);
    clnt->dec_aio_in_flight();
    onfinish = nullptr;
    return true;
  }

  return false;
}


Client::WriteEncMgr::WriteEncMgr(Client *clnt,
                                 Fh *f, int64_t offset, uint64_t size,
                                 bufferlist& bl,
                                 bool async) : clnt(clnt), whoami(clnt->whoami),
                                                   cct(clnt->cct),
#if defined(__linux__)
						   fscrypt(clnt->fscrypt.get()),
#endif
     						   f(f), in(f->inode.get()),
                                                   offset(offset), size(size), bl(bl),
                                                   async(async)
{
  start = mono_clock_now();
#if defined(__linux__)
  denc = fscrypt->get_fdata_denc(in->fscrypt_ctx, &in->fscrypt_key_validator);
#endif
  pbl = &bl;
}


Client::WriteEncMgr::~WriteEncMgr()
{
}


int Client::WriteEncMgr::init()
{
#if defined(__linux__)
  if (!denc) {
    return 0;
  }

  endoff = offset + size;

  int want = CEPH_CAP_FILE_RD;
  int have;
  int r = clnt->get_caps(f, CEPH_CAP_FILE_RD, want, &have, endoff);
  if (r < 0) {
    return r;
  }
#endif
  return 0;
}


int Client::WriteEncMgr::read(uint64_t off, uint64_t len, bufferlist *bl,
                                     iofinish_method_ctx<WriteEncMgr> *ioctx)
{
  ldout(cct, 20) << __func__ << " off=" << off << " len=" << len << " bl=" << bl << " ioctx=" << ioctx << dendl;
  get();

  if (off >= in->size) {
    ioctx->finish(0);
    return 0;
  }

  int r = clnt->_read(f, off, len, bl, ioctx->ctx(), true);
  if (r < 0) {
    ioctx->cancel(r);
    put();
  }

  ioctx->release();

  return r;
}


int Client::WriteEncMgr::read_modify_write(Context *_iofinish)
{
  get();
  iofinish = new LambdaContext([this, _iofinish](int r) {
    this->put();
    if(_iofinish) {
      _iofinish->complete(r);
    }
  });

#if defined(__linux__)
  if (!denc)
    return do_write();
#else
    return do_write();
#endif

#if defined(__linux__)
  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));

  int r = 0;

  start_block = fscrypt_block_from_ofs(offset);
  start_block_ofs = fscrypt_block_start(offset);
  ofs_in_start_block = fscrypt_ofs_in_block(offset);
  end_block = fscrypt_block_from_ofs(endoff - 1);
  end_block_ofs = fscrypt_block_start(endoff - 1);
  ofs_in_end_block = fscrypt_ofs_in_block(endoff - 1);

  // Write amplification is the ratio of aligned physical span to logical
  // write size (e.g. write(4000, 8192) spans 0..12288 -> amp 1.5).
  if (size > 0) {
    uint64_t aligned_end = fscrypt_next_block_start(offset + size);
    uint64_t amp_x100 = ((aligned_end - start_block_ofs) * 100) / size;
    clnt->logger->inc(l_c_fscrypt_wr_amp, amp_x100);
  }

  need_read_start = ofs_in_start_block > 0 || (ofs_in_start_block == 0 && ((endoff - offset) < FSCRYPT_BLOCK_SIZE));
  need_read_end = (endoff <= in->effective_size() && ofs_in_end_block < FSCRYPT_BLOCK_SIZE && start_block != end_block);
  read_start_size = FSCRYPT_BLOCK_SIZE;

  bool need_read = need_read_start | need_read_end;


  if (need_read_start) {
    finish_read_start_ctx.reset(new iofinish_method_ctx<WriteEncMgr>(*this, &WriteEncMgr::finish_read_start_cb, &aioc));

    r = read(start_block_ofs, read_start_size, &startbl, finish_read_start_ctx.get());
    if (r < 0) {
      finish_read_start_ctx.reset();

      ldout(cct, 0) << "failed to read first block: r=" << r << dendl;
      goto done;
    }
  }

  if (need_read_end) {
    finish_read_end_ctx.reset(new iofinish_method_ctx<WriteEncMgr>(*this, &WriteEncMgr::finish_read_end_cb, &aioc));

    r = read(end_block_ofs, FSCRYPT_BLOCK_SIZE, &endbl, finish_read_end_ctx.get());
    if (r < 0) {
      finish_read_end_ctx.reset();

      ldout(cct, 0) << "failed to read end block: r=" << r << dendl;
      goto done;
    }
  }

  is_ready_to_finish = true;

  if (need_read && !async) {
    clnt->client_lock.unlock();

    if (finish_read_start_ctx) {
      finish_read_start_ctx->wait();
    }

    if (finish_read_end_ctx) {
      finish_read_end_ctx->wait();
    }

    clnt->client_lock.lock();

    r = aioc.get_retcode();
    // fallthrough
  }


done:
  if (async) {
    if (finish_read_start_ctx) {
      finish_read_start_ctx->release();
    }

    if (finish_read_end_ctx) {
      finish_read_end_ctx->release();
    }
  }

  try_finish(r);
  return r;
#endif
}


#if defined(__linux__)
void Client::WriteEncMgr::finish_read_start(int r)
{
  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
  ldout(cct, 10) << __func__ << dendl;

  if (r >= 0) {
    std::lock_guard l{lock};
    int read_len = startbl.length();
    if (read_len < read_start_size) {
      startbl.append_zero(read_start_size - read_len);
    }

    /* prepend data from the start of the first block */
    bufferlist newbl;
    startbl.splice(0, ofs_in_start_block, &newbl);

    unsigned int orig_len = bl.length();

    /* append new data */
    newbl.claim_append(bl);

    if (startbl.length() > orig_len) {
      /* can happen if start and end are in the same block */
      bufferlist tail;
      startbl.splice(orig_len, startbl.length()-orig_len, &tail);
      newbl.claim_append(tail);

      if (newbl.length() < FSCRYPT_BLOCK_SIZE) {
        newbl.append_zero(FSCRYPT_BLOCK_SIZE - newbl.length());
      }
    }

    bl.swap(newbl);
  }

  try_finish(r);
}


void Client::WriteEncMgr::finish_read_end(int r)
{
  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
  ldout(cct, 10) << __func__ << dendl;

  if (r >= 0) {
    std::lock_guard l{lock};
    if (endbl.length() > ofs_in_end_block) {
      bufferlist tail;
      endbl.splice(ofs_in_end_block + 1, endbl.length() - ofs_in_end_block - 1, &tail);

      bl.claim_append(tail);
    }
  }

  try_finish(r);
}


bool Client::WriteEncMgr::do_try_finish(int r)
{
  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
  ldout(cct, 10) << __func__ << dendl;

  if (!aioc.is_complete()) {
    return false;
  }

  if (r >= 0) {
    offset = start_block_ofs;

    pbl = &encbl;
    auto enc_start = mono_clock_now();
    r = denc->encrypt_bl(offset, bl.length(), bl, &encbl);
    clnt->logger->tinc(l_c_fscrypt_enc_lat, mono_clock_now() - enc_start);
    if (r < 0) {
      ldout(cct, 0) << "failed to encrypt bl: r=" << r << dendl;
    }

    size = encbl.length();
  }

  clnt->put_cap_ref(in, CEPH_CAP_FILE_RD);

  update_write_params();

  r = do_write();
  return true;
}

#endif

void Client::WriteEncMgr_Buffered::update_write_params()
{
  if (iofinish) {
    static_cast<CWF_iofinish *>(iofinish)->CWF->update_write_params(offset, size);
  }
}


int Client::WriteEncMgr_Buffered::do_write()
{
  ldout(cct, 10) << __func__ << dendl;
  int r =  0;

  // do buffered write
  if (!in->oset.dirty_or_tx)
    clnt->get_cap_ref(in, CEPH_CAP_FILE_CACHE | CEPH_CAP_FILE_BUFFER);

  clnt->get_cap_ref(in, CEPH_CAP_FILE_BUFFER);

  // async, caching, non-blocking.
  r = clnt->objectcacher->file_write(&in->oset, &in->layout,
                                     in->snaprealm->get_snap_context(),
                                     offset, size, *pbl, ceph::real_clock::now(),
                                     0, iofinish,
                                     !async
                                     ? clnt->objectcacher->CFG_block_writes_upfront()
                                     : false);

  return r;
}


int Client::WriteEncMgr_NotBuffered::do_write()
{
  ldout(cct, 10) << __func__ << dendl;
  clnt->get_cap_ref(in, CEPH_CAP_FILE_BUFFER);

  clnt->filer->write_trunc(in->ino, &in->layout, in->snaprealm->get_snap_context(),
                           offset, size, *pbl, ceph::real_clock::now(), 0,
                           in->truncate_size, in->truncate_seq,
                           iofinish);

  return 0;
}


int64_t Client::_write(Fh *f, int64_t offset, uint64_t size, bufferlist bl,
	               Context *onfinish, bool do_fsync, bool syncdataonly)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

  uint64_t fpos = 0;
  Inode *in = f->inode.get();
  std::unique_ptr<C_SaferCond> onuninline = nullptr;
  CWF_iofinish *cwf_iofinish = NULL;
  C_SaferCond *cond_iofinish = NULL;

  if (size < 1) { // zero bytes write is not supported by osd
    return -EINVAL;
  }

  if ( (uint64_t)(offset+size) > mdsmap->get_max_filesize() && //exceeds config
       (uint64_t)(offset+size) > in->size ) { //exceeds filesize 
      return -EFBIG;              
	}
  ldout(cct, 7) << "_write fh " << f << " size " << size << " offset " << offset << dendl;

  if (objecter->osdmap_pool_full(in->layout.pool_id)) {
    return -ENOSPC;
  }

  ceph_assert(in->snapid == CEPH_NOSNAP);

  // was Fh opened as writeable?
  if ((f->mode & CEPH_FILE_MODE_WR) == 0)
    return -EBADF;

  // use/adjust fd pos?
  if (offset < 0) {
    lock_fh_pos(f);
    /*
     * FIXME: this is racy in that we may block _after_ this point waiting for caps, and size may
     * change out from under us.
     */
    if (f->flags & O_APPEND) {
      auto r = _lseek(f, 0, SEEK_END);
      if (r < 0) {
        unlock_fh_pos(f);
        return r;
      }
    }
    offset = f->pos;
    fpos = offset+size;
    unlock_fh_pos(f);
  }

  // check quota
  uint64_t endoff = offset + size;
  if (endoff > in->size && is_quota_bytes_exceeded(in, endoff - in->size,
						   f->actor_perms)) {
    return -EDQUOT;
  }

  //bool lazy = f->mode == CEPH_FILE_MODE_LAZY;

  ldout(cct, 10) << "cur file size is " << in->size << dendl;

  // time it.
  utime_t start = mono_clock_now();

  if (in->inline_version == 0) {
    int r = _getattr(in, CEPH_STAT_CAP_INLINE_DATA, f->actor_perms, true);
    if (r < 0)
      return r;
    ceph_assert(in->inline_version > 0);
  }

  int want, have;
  if (f->mode & CEPH_FILE_MODE_LAZY)
    want = CEPH_CAP_FILE_BUFFER | CEPH_CAP_FILE_LAZYIO;
  else
    want = CEPH_CAP_FILE_BUFFER;
  int r = get_caps(f, CEPH_CAP_FILE_WR|CEPH_CAP_AUTH_SHARED, want, &have, endoff);
  if (r < 0)
    return r;

  put_cap_ref(in, CEPH_CAP_AUTH_SHARED);
  if (size > 0) {
    r = clear_suid_sgid(in, f->actor_perms);
    if (r < 0) {
      put_cap_ref(in, CEPH_CAP_FILE_WR);
      return r;
    }
  }

  uint64_t request_offset = offset;
  uint64_t request_size = size;

  if (f->flags & O_DIRECT)
    have &= ~(CEPH_CAP_FILE_BUFFER | CEPH_CAP_FILE_LAZYIO);

  bool buffered_write = (cct->_conf->client_oc && (have & (CEPH_CAP_FILE_BUFFER | CEPH_CAP_FILE_LAZYIO)));
  ceph::ref_t<WriteEncMgr> enc_mgr;

  if (buffered_write) {
    enc_mgr = ceph::make_ref<WriteEncMgr_Buffered>(this, f,
						   offset, size, bl,
						   !!onfinish);
  } else {
    enc_mgr = ceph::make_ref<WriteEncMgr_NotBuffered>(this, f,
						      offset, size, bl,
						      !!onfinish);
  }


  r = enc_mgr->init();
  if (r < 0) {
    ldout(cct, 0) << __func__ << "(): enc_mgr init failed (r=" << r << ")" << dendl;
    put_cap_ref(in, CEPH_CAP_FILE_WR);
    return r;
  }

  ldout(cct, 10) << __func__ << ": enc_mgr=" << enc_mgr << dendl;

  ldout(cct, 10) << " snaprealm " << *in->snaprealm << dendl;

  std::unique_ptr<Context> iofinish = nullptr;
  std::unique_ptr<C_Write_Finisher> cwf = nullptr;
  std::unique_ptr<Context> filer_iofinish = nullptr;
  
  if (in->inline_version < CEPH_INLINE_NONE) {
    if (endoff > cct->_conf->client_max_inline_size ||
        endoff > CEPH_INLINE_MAX_SIZE ||
        !(have & CEPH_CAP_FILE_BUFFER)) {
      onuninline.reset(new C_SaferCond("Client::_write_uninline_data flock"));
      uninline_data(in, onuninline.get());
    } else {
      get_cap_ref(in, CEPH_CAP_FILE_BUFFER);

      uint32_t len = in->inline_data.length();

      if (endoff < len)
        in->inline_data.begin(endoff).copy(len - endoff, bl); // XXX

      if (offset < len)
        in->inline_data.splice(offset, len - offset);
      else if (offset > len)
        in->inline_data.append_zero(offset - len);

      in->inline_data.append(bl);
      in->inline_version++;

      put_cap_ref(in, CEPH_CAP_FILE_BUFFER);

      goto success;
    }
  }

  if (onfinish) {
     cwf_iofinish = new CWF_iofinish();
     iofinish.reset(cwf_iofinish);

     cwf.reset(new
       C_Write_Finisher(this, onfinish, nullptr == onuninline,
                        cct->_conf->client_oc &&
                          (have & (CEPH_CAP_FILE_BUFFER |
                                 CEPH_CAP_FILE_LAZYIO)),
                        f, in, fpos,
                        request_offset, request_size,
                        offset, size,
                        do_fsync, syncdataonly, enc_mgr->encrypted()));

    cwf_iofinish->CWF = cwf.get();
      logger->inc(l_c_aio_ops);
      inc_aio_in_flight();
  }

  if (cct->_conf->client_oc &&
      (have & (CEPH_CAP_FILE_BUFFER | CEPH_CAP_FILE_LAZYIO))) {

    // do buffered write

    // async, caching, non-blocking.
    ldout(cct, 10) << " _write_oc " << dendl;
    r = enc_mgr->read_modify_write(iofinish.get());
    if (r < 0) {
      ldout(cct, 0) << __func__ << "(): enc_mgr read failed (r=" << r << ")" << dendl;
      put_cap_ref(in, CEPH_CAP_FILE_WR);
      return r;
    }

    if (onfinish) {
      // handle non-blocking caller (onfinish != nullptr), we can now safely
      // release all the managed pointers, but we might need to do something
      // with iofinisher.
      Context *iof = iofinish.release();
      C_Write_Finisher *cwfp = cwf.release();

      if (r < 0) {
        // should not get here, but...
        iof->complete(r);
      }

      if (nullptr != onuninline) {
        client_lock.unlock();
        int uninline_ret = onuninline->wait();
        client_lock.lock();

        if (uninline_ret >= 0 || uninline_ret == -ECANCELED) {
          in->inline_data.clear();
          in->inline_version = CEPH_INLINE_NONE;
          in->mark_caps_dirty(CEPH_CAP_FILE_WR);
          check_caps(in, 0);
        }

        cwfp->finish_onuninline(uninline_ret);
      }

      // allow caller to wait on onfinish...
      ldout(cct, 10) << " _write_oc_1" << dendl;
      return 0;
    }

    put_cap_ref(in, CEPH_CAP_FILE_BUFFER);

    if (r < 0)
      goto done;

    // flush cached write if O_SYNC is set on file fh
    // O_DSYNC == O_SYNC on linux < 2.6.33
    // O_SYNC = __O_SYNC | O_DSYNC on linux >= 2.6.33
    if ((f->flags & O_SYNC) || (f->flags & O_DSYNC)) {
      _flush_range(in, offset, size);
    }
  } else {
    if (f->flags & O_DIRECT)
      _flush_range(in, offset, size);

    // simple, non-atomic sync write
    if (onfinish == nullptr) {
      // We need a safer condition to wait on.
      cond_iofinish = new C_SaferCond();
      filer_iofinish.reset(cond_iofinish);
    } else {
      //Register a wrapper callback C_Lock_Client_Finisher for the C_Write_Finisher which takes 'client_lock'.
      //Use C_OnFinisher for callbacks. The op_cancel_writes has to be called without 'client_lock' held because
      //the callback registered here needs to take it. This would cause incorrect lock order i.e., objecter->rwlock
      //taken by objecter's op_cancel and then 'client_lock' taken by callback. To fix the lock order, queue
      //the callback using the finisher
      filer_iofinish.reset(new C_OnFinisher(new C_Lock_Client_Finisher(this, iofinish.get()), &objecter_finisher));
    }

    auto delay = get_injected_write_delay_secs();
    if (unlikely(delay > 0)) {
      ldout(cct, 20) << __func__ << ": delaying write for " << delay << " seconds" << dendl;
      client_lock.unlock();
      sleep(delay);
      client_lock.lock();
    }

    ldout(cct, 10) << " _write_filer" << dendl;
    enc_mgr->read_modify_write(filer_iofinish.get());

    if (onfinish) {
      // handle non-blocking caller (onfinish != nullptr), we can now safely
      // release all the managed pointers
      filer_iofinish.release();
      iofinish.release();
      onuninline.release();
      cwf.release();

      // allow caller to wait on onfinish...
      ldout(cct, 10) << " _write_filer_2" << dendl;
      return 0;
    }

    client_lock.unlock();
    r = cond_iofinish->wait();
    client_lock.lock();
    put_cap_ref(in, CEPH_CAP_FILE_BUFFER);
    if (r < 0)
      goto done;
  }

  // if we get here, write was successful, update client metadata
success:

  // do not get here if non-blocking caller (onfinish != nullptr)
  ldout(cct, 10) << " _write_filer_succeess" << dendl;
  r = _write_success(f, start, fpos, request_offset, request_size, enc_mgr->get_ofs(), enc_mgr->get_size(), in, enc_mgr->encrypted());
  if (enc_mgr->encrypted()) {
    logger->tinc(l_c_fscrypt_wr_lat, mono_clock_now() - start);
  }

  if (r >= 0 && do_fsync) {
    int64_t r1;
    client_lock.unlock();
    r1 = _fsync(f, false);
    if (r1 < 0)
      r = r1;
    client_lock.lock();
  }

done:

  // can not get here if non-blocking caller (onfinish != nullptr)

  if (nullptr != onuninline) {
    client_lock.unlock();
    int uninline_ret = onuninline->wait();
    client_lock.lock();

    if (uninline_ret >= 0 || uninline_ret == -ECANCELED) {
      in->inline_data.clear();
      in->inline_version = CEPH_INLINE_NONE;
      in->mark_caps_dirty(CEPH_CAP_FILE_WR);
      check_caps(in, 0);
    } else
      r = uninline_ret;
  }

  put_cap_ref(in, CEPH_CAP_FILE_WR);
  return r;
}


int Client::truncate(const char *relpath, loff_t length, const UserPerm& perms) 
{
  struct ceph_statx stx;
  stx.stx_size = length;
  return setattrx(relpath, &stx, CEPH_SETATTR_SIZE, perms);
}


int Client::ftruncate(int fd, loff_t length, const UserPerm& perms) 
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  tout(cct) << __func__ << std::endl;
  tout(cct) << fd << std::endl;
  tout(cct) << length << std::endl;

  std::scoped_lock lock(client_lock);
  Fh *f = get_filehandle(fd);
  if (!f)
    return -EBADF;
#if defined(__linux__) && defined(O_PATH)
  if (f->flags & O_PATH)
    return -EBADF;
#endif
  if ((f->mode & CEPH_FILE_MODE_WR) == 0)
    return -EBADF;
  struct stat attr;
  attr.st_size = length;
  return _setattr(f->inode, &attr, CEPH_SETATTR_SIZE, perms);
}


int Client::fsync(int fd, bool syncdataonly) 
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  tout(cct) << "fsync" << std::endl;
  tout(cct) << fd << std::endl;
  tout(cct) << syncdataonly << std::endl;

  std::scoped_lock lock(client_lock);
  Fh *f = get_filehandle(fd);
  if (!f)
    return -EBADF;
#if defined(__linux__) && defined(O_PATH)
  if (f->flags & O_PATH)
    return -EBADF;
#endif
  int r = _fsync(f, syncdataonly);
  if (r == 0) {
    // The IOs in this fsync were okay, but maybe something happened
    // in the background that we shoudl be reporting?
    r = f->take_async_err();
    ldout(cct, 5) << "fsync(" << fd << ", " << syncdataonly
                  << ") = 0, async_err = " << r << dendl;
  } else {
    // Assume that an error we encountered during fsync, even reported
    // synchronously, would also have applied the error to the Fh, and we
    // should clear it here to avoid returning the same error again on next
    // call.
    ldout(cct, 5) << "fsync(" << fd << ", " << syncdataonly << ") = "
                  << r << dendl;
    f->take_async_err();
  }
  return r;
}


void Client::C_nonblocking_fsync_state::advance()
{
  Context *advancer;
  client_t const whoami = clnt->whoami;  // For the benefit of ldout prefix

  ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance"
                       << " progress " << progress
                       << " flush_wait " << flush_wait
                       << " flush_completed " << flush_completed
                       << " result " << result
                       << " waitfor_safe " << waitfor_safe
                       << " onfinish " << onfinish
                       << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));

  switch (progress) {
  case 0:
    ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - case 0" << dendl;
    progress = 1;

    if (clnt->cct->_conf->client_oc) {
      Context *finisher = new C_nonblocking_fsync_flush_finisher(clnt, this);
      flush_wait = true;
      tmp_ref = in; // take a reference; C_SaferCond doesn't and _flush won't either
      clnt->_flush(in, finisher);
      ldout(clnt->cct, 15) << "using return-valued form of _fsync" << dendl;
    }

    if (!syncdataonly && in->dirty_caps) {
      clnt->check_caps(in, CHECK_CAPS_NODELAY|CHECK_CAPS_SYNCHRONOUS);
      if (in->flushing_caps)
        flush_tid = clnt->last_flush_tid;
    } else {
      ldout(clnt->cct, 10) << "no metadata needs to commit" << dendl;
    }

    ldout(clnt->cct, 10) << __func__ <<": in->unsafe_ops=" << in->unsafe_ops.size() << dendl;

    if (!syncdataonly && !in->unsafe_ops.empty()) {
      waitfor_safe = true;
      clnt->flush_mdlog_sync(in);

      advancer = new C_nonblocking_fsync_state_advancer(clnt, this);
      req = in->unsafe_ops.back();
      ldout(clnt->cct, 15) << "waiting on unsafe requests, last tid " << req->get_tid() <<  dendl;

      req->get();
      req->waitfor_safe.push_back(advancer);
      // ------------  here is a state machine break point
      return;
    }

    // skip and fall through

  case 1:
    ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - case 1" << dendl;
    progress = 2;

    if (waitfor_safe) {
      clnt->put_request(req);
      waitfor_safe = false;
    }

    if (flush_wait && !flush_completed) {
      // wait on a real reply instead of guessing
      ldout(clnt->cct, 15) << "waiting on data to flush" << dendl;
      // ------------  here is a state machine break point
      return;
    } else {
      // FIXME: this can starve
      if (in->cap_refs[CEPH_CAP_FILE_BUFFER] > 0) {
        ldout(clnt->cct, 10) << "ino " << in->ino << " has " << in->cap_refs[CEPH_CAP_FILE_BUFFER]
                             << " uncommitted, waiting" << dendl;
        advancer = new C_nonblocking_fsync_state_advancer(clnt, this);
        in->waitfor_commit.push_back(advancer);
        // ------------  here is a state machine break point but we have to
        //               return to this case because this might loop.
        progress = 1;
        return;
      }
    }

    // skip and fall through

  case 2:
    ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - case 2" << dendl;

    if (flush_completed) {
      // we waited for real reply above, now we have it... retrieve result
      ldout(clnt->cct, 15) << "got " << result << " from flush writeback" << dendl;
    }

    if (result != 0) {
      // ERROR!
      ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - ERROR!" << dendl;
      break;
    }

    if (flush_tid <= 0) {
      // DONE!
      ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - DONE!" << dendl;
      break;
    }

    // fall through
    progress = 3;

  case 3:
  case 4:
    ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - case " << progress << dendl;
    ldout(clnt->cct, 15) << "in->flushing_cap_tids.empty() " << in->flushing_cap_tids.empty()
                         << " in->flushing_caps " << in->flushing_caps
                         << dendl; 
    // do equivalent of wait_sync_caps(in, flush_tid)
    if (in->flushing_caps) {
      ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - flushing_caps" << dendl;
      map<ceph_tid_t, int>::iterator it = in->flushing_cap_tids.begin();
      ceph_assert(it != in->flushing_cap_tids.end());

      ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance" 
                           << " it->first " << it->first
                           << " flush_tid " << flush_tid
                           << dendl;
      if (it->first <= flush_tid) {
        ldout(clnt->cct, 10) << __func__ << " on " << *in << " flushing "
                             << ccap_string(it->second) << " flush_tid " << flush_tid
                             << " last " << it->first << dendl;
        advancer = new C_nonblocking_fsync_state_advancer(clnt, this);
        ldout(clnt->cct, 10) << "Adding onfinish " << onfinish
                             << " for C_nonblocking_fsync_state " << this
                             << dendl;
        if (progress == 3)
          in->waitfor_caps.push_back(advancer);
        else
          in->waitfor_caps_pending.push_back(advancer);
        // ------------  here is a state machine break point
        //               the advancer completion will resume with case 3
        progress = 4;
        return;
      }

      // DONE!
      ldout(clnt->cct, 15) << "Client::C_nonblocking_fsync_state::advance - DONE!" << dendl;
    }
  }

  if (result == 0) {
    ldout(clnt->cct, 10) << "ino " << in->ino << " has no uncommitted writes" << dendl;
  } else {
    ldout(clnt->cct, 8) << "ino " << in->ino << " failed to commit to disk! "
                        << cpp_strerror(-result) << dendl;
  }

  utime_t lat;

  lat = mono_clock_now();
  lat -= start;
  clnt->logger->tinc(l_c_fsync, lat);

  onfinish->complete(result);

  // we're done
  delete this;
}


void Client::C_nonblocking_fsync_state::complete_flush(int r)
{
  client_t const whoami = clnt->whoami;  // For the benefit of ldout prefix

  ldout(clnt->cct, 15) << "complete_flush"
                       << " r " << r
                       << " progress " << progress
                       << dendl;

  flush_completed = true;
  result = r;
  if (progress == 2)
    advance();
}


void Client::C_nonblocking_fsync_state_advancer::finish(int r)
{
  client_t const whoami = clnt->whoami;  // For the benefit of ldout prefix

  ldout(clnt->cct, 15) << "C_nonblocking_fsync_state_advancer::finish"
                       << " r " << r
                       << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(clnt->client_lock));
  state->advance();
}


int64_t Client::nonblocking_fsync(Inode *in, bool syncdataonly, Context *onfinish)
{
  C_nonblocking_fsync_state *state = new C_nonblocking_fsync_state(this, in, syncdataonly, onfinish);

  ldout(cct, 10) << __func__ << dendl;

  std::unique_lock cl(client_lock);
  // Kick fsync off...
  state->advance();
  return 0;
}


int Client::_fsync(Inode *in, bool syncdataonly)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

  int r = 0;
  std::unique_ptr<C_SaferCond> object_cacher_completion = nullptr;
  ceph_tid_t flush_tid = 0;
  InodeRef tmp_ref;
  utime_t lat;
  utime_t start = mono_clock_now();

  ldout(cct, 8) << "_fsync on " << *in << " " << (syncdataonly ? "(dataonly)":"(data+metadata)") << dendl;
  
  if (cct->_conf->client_oc) {
    object_cacher_completion.reset(new C_SaferCond("Client::_fsync::lock"));
    tmp_ref = in; // take a reference; C_SaferCond doesn't and _flush won't either
    _flush(in, object_cacher_completion.get());
    ldout(cct, 15) << "using return-valued form of _fsync" << dendl;
  }
  
  if (!syncdataonly && in->dirty_caps) {
    check_caps(in, CHECK_CAPS_NODELAY|CHECK_CAPS_SYNCHRONOUS);
    if (in->flushing_caps)
      flush_tid = last_flush_tid;
  } else ldout(cct, 10) << "no metadata needs to commit" << dendl;

  if (!syncdataonly && !in->unsafe_ops.empty()) {
    flush_mdlog_sync(in);

    MetaRequest *req = in->unsafe_ops.back();
    ldout(cct, 15) << "waiting on unsafe requests, last tid " << req->get_tid() <<  dendl;

    req->get();
    wait_on_context_list(req->waitfor_safe);
    put_request(req);
  }

  if (nullptr != object_cacher_completion) { // wait on a real reply instead of guessing
    client_lock.unlock();
    ldout(cct, 15) << "waiting on data to flush" << dendl;
    r = object_cacher_completion->wait();
    client_lock.lock();
    ldout(cct, 15) << "got " << r << " from flush writeback" << dendl;
  } else {
    // FIXME: this can starve
    while (!in->is_last_cap_ref(CEPH_CAP_FILE_BUFFER)) {
      ldout(cct, 10) << "ino " << in->ino << " has " << in->cap_refs[CEPH_CAP_FILE_BUFFER]
		     << " uncommitted, waiting" << dendl;
      wait_on_context_list(in->waitfor_commit);
    }
  }

  if (!r) {
    if (flush_tid > 0)
      wait_sync_caps(in, flush_tid);

    ldout(cct, 10) << "ino " << in->ino << " has no uncommitted writes" << dendl;
  } else {
    ldout(cct, 8) << "ino " << in->ino << " failed to commit to disk! "
		  << cpp_strerror(-r) << dendl;
  }
   
  lat = mono_clock_now();
  lat -= start;
  logger->tinc(l_c_fsync, lat);

  return r;
}


int Client::_fsync(Fh *f, bool syncdataonly)
{
  ldout(cct, 8) << "_fsync(" << f << ", " << (syncdataonly ? "dataonly)":"data+metadata)") << dendl;
  return _fsync(f->inode.get(), syncdataonly);
}


int Client::_lazyio(Fh *fh, int enable)
{
  Inode *in = fh->inode.get();
  ldout(cct, 20) << __func__ << " " << *in << " " << !!enable << dendl;

  if (!!(fh->mode & CEPH_FILE_MODE_LAZY) == !!enable)
    return 0;

  int orig_mode = fh->mode;
  if (enable) {
    fh->mode |= CEPH_FILE_MODE_LAZY;
    in->get_open_ref(fh->mode);
    in->put_open_ref(orig_mode);
    check_caps(in, CHECK_CAPS_NODELAY);
  } else {
    fh->mode &= ~CEPH_FILE_MODE_LAZY;
    in->get_open_ref(fh->mode);
    in->put_open_ref(orig_mode);
    check_caps(in, 0);
  }

  return 0;
}


int Client::lazyio(int fd, int enable)
{
  std::scoped_lock l(client_lock);
  Fh *f = get_filehandle(fd);
  if (!f)
    return -EBADF;

  return _lazyio(f, enable);
}


int Client::ll_lazyio(Fh *fh, int enable)
{
  ldout(cct, 3) << __func__ << " " << fh << " " << fh->inode->ino << " " << !!enable << dendl;
  tout(cct) << __func__ << std::endl;

  std::scoped_lock lock(client_lock);
  return _lazyio(fh, enable);
}


int Client::lazyio_propagate(int fd, loff_t offset, size_t count)
{
  std::scoped_lock l(client_lock);
  ldout(cct, 3) << "op: client->lazyio_propagate(" << fd
          << ", " << offset << ", " << count << ")" << dendl;
  
  Fh *f = get_filehandle(fd);
  if (!f)
    return -EBADF;

  // for now
  _fsync(f, true);

  return 0;
}


int Client::lazyio_synchronize(int fd, loff_t offset, size_t count)
{
  std::scoped_lock l(client_lock);
  ldout(cct, 3) << "op: client->lazyio_synchronize(" << fd
          << ", " << offset << ", " << count << ")" << dendl;
  
  Fh *f = get_filehandle(fd);
  if (!f)
    return -EBADF;
  Inode *in = f->inode.get();
  
  _fsync(f, true);
  if (_release(in)) {
    int r =_getattr(in, CEPH_STAT_CAP_SIZE, f->actor_perms);
    if (r < 0) 
      return r;
  }
  return 0;
}


loff_t Client::ll_lseek(Fh *fh, loff_t offset, int whence)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  tout(cct) << "ll_lseek" << std::endl;
  tout(cct) << offset << std::endl;
  tout(cct) << whence << std::endl;

  std::scoped_lock lock(client_lock);
  return _lseek(fh, offset, whence);
}


int Client::ll_read(Fh *fh, loff_t off, loff_t len, bufferlist *bl)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied()) {
    return -ENOTCONN;
  }
  if (logger) {
    inc_sync_in_flight();
  }

#if defined(__linux__)
  /* We can't return bytes written larger than INT_MAX, clamp size to
   * that or FSCRYPT_MAXIO_SIZE*/
  Inode *in = fh->inode.get();
  if (in->is_fscrypt_enabled()) {
    len = std::min(len, (loff_t)FSCRYPT_MAXIO_SIZE);
  } else {
  /* We can't return bytes written larger than INT_MAX, clamp len to that */
    len = std::min(len, (loff_t)INT_MAX);
  }
#else
  len = std::min(len, (loff_t)INT_MAX);
#endif
  std::scoped_lock lock(client_lock);
  if (fh == NULL || !_ll_fh_exists(fh)) {
    ldout(cct, 3) << "(fh)" << fh << " is invalid" << dendl;
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }

  ldout(cct, 3) << "ll_read " << fh << " " << fh->inode->ino << " " << " " << off << "~" << len << dendl;
  tout(cct) << "ll_read" << std::endl;
  tout(cct) << (uintptr_t)fh << std::endl;
  tout(cct) << off << std::endl;
  tout(cct) << len << std::endl;

  int r = _read(fh, off, len, bl);
  ldout(cct, 3) << "ll_read " << fh << " " << off << "~" << len << " = " << r
		<< dendl;
  if (logger) {
    dec_sync_in_flight();
  }
  return r;
}


int Client::ll_read_block(Inode *in, uint64_t blockid,
			  char *buf,
			  uint64_t offset,
			  uint64_t length,
			  file_layout_t* layout)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  vinodeno_t vino = _get_vino(in);
  object_t oid = file_object_t(vino.ino, blockid);
  C_SaferCond onfinish;
  bufferlist bl;

  objecter->read(oid,
		 object_locator_t(layout->pool_id),
		 offset,
		 length,
		 vino.snapid,
		 &bl,
		 CEPH_OSD_FLAG_READ,
                 &onfinish);

  int r = onfinish.wait();
  if (r >= 0) {
      bl.begin().copy(bl.length(), buf);
      r = bl.length();
  }

  return r;
}

int Client::ll_write_block(Inode *in, uint64_t blockid,
			   char* buf, uint64_t offset,
			   uint64_t length, file_layout_t* layout,
			   uint64_t snapseq, uint32_t sync)
{
  vinodeno_t vino = ll_get_vino(in);
  int r = 0;
  std::unique_ptr<C_SaferCond> onsafe = nullptr;

  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  if (length == 0) {
    return -EINVAL;
  }
  if (true || sync) {
    /* if write is stable, the epilogue is waiting on
     * flock */
    onsafe.reset(new C_SaferCond("Client::ll_write_block flock"));
  }
  object_t oid = file_object_t(vino.ino, blockid);
  SnapContext fakesnap;
  ceph::bufferlist bl;
  if (length > 0) {
    bl.push_back(buffer::copy(buf, length));
  }

  ldout(cct, 1) << "ll_block_write for " << vino.ino << "." << blockid
		<< dendl;

  fakesnap.seq = snapseq;

  /* lock just in time */
  objecter->write(oid,
		  object_locator_t(layout->pool_id),
		  offset,
		  length,
		  fakesnap,
		  bl,
		  ceph::real_clock::now(),
		  0,
		  onsafe.get());

  if (nullptr != onsafe) {
    r = onsafe->wait();
  }

  if (r < 0) {
    return r;
  } else {
    return length;
  }
}


int Client::ll_commit_blocks(Inode *in,
			     uint64_t offset,
			     uint64_t length)
{
    /*
    BarrierContext *bctx;
    vinodeno_t vino = _get_vino(in);
    uint64_t ino = vino.ino;

    ldout(cct, 1) << "ll_commit_blocks for " << vino.ino << " from "
		  << offset << " to " << length << dendl;

    if (length == 0) {
      return -EINVAL;
    }

    std::scoped_lock lock(client_lock);
    map<uint64_t, BarrierContext*>::iterator p = barriers.find(ino);
    if (p != barriers.end()) {
      barrier_interval civ(offset, offset + length);
      p->second->commit_barrier(civ);
    }
    */
    return 0;
}


int Client::ll_write(Fh *fh, loff_t off, loff_t len, const char *data)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied()) {
    return -ENOTCONN;
  }
  if (logger) {
    inc_sync_in_flight();
  }

#if defined(__linux__)
  /* We can't return bytes written larger than INT_MAX, clamp size to
   * that or FSCRYPT_MAXIO_SIZE*/
  Inode *in = fh->inode.get();
  if (in->is_fscrypt_enabled()) {
    len = std::min(len, (loff_t)FSCRYPT_MAXIO_SIZE);
  } else {
    len = std::min(len, (loff_t)INT_MAX);
  }
#else
  len = std::min(len, (loff_t)INT_MAX);
#endif
  std::scoped_lock lock(client_lock);
  if (fh == NULL || !_ll_fh_exists(fh)) {
    ldout(cct, 3) << "(fh)" << fh << " is invalid" << dendl;
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }

  ldout(cct, 3) << "ll_write " << fh << " " << fh->inode->ino << " " << off <<
    "~" << len << dendl;
  tout(cct) << "ll_write" << std::endl;
  tout(cct) << (uintptr_t)fh << std::endl;
  tout(cct) << off << std::endl;
  tout(cct) << len << std::endl;

  bufferlist bl;
  bl.append(data, len);
  int r = _write(fh, off, len, std::move(bl));
  ldout(cct, 3) << "ll_write " << fh << " " << off << "~" << len << " = " << r
		<< dendl;
  if (logger) {
    dec_sync_in_flight();
  }
  return r;
}


int64_t Client::ll_writev(struct Fh *fh, const struct iovec *iov, int iovcnt, int64_t off)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied()) {
    return -ENOTCONN;
  }
  if (logger) {
    inc_sync_in_flight();
  }

  std::scoped_lock cl(client_lock);
  if (fh == NULL || !_ll_fh_exists(fh)) {
    ldout(cct, 3) << "(fh)" << fh << " is invalid" << dendl;
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }
  auto r = _preadv_pwritev_locked(fh, iov, iovcnt, off, true, true);
  if (logger) {
    dec_sync_in_flight();
  }
  return r;
}


int64_t Client::ll_readv(struct Fh *fh, const struct iovec *iov, int iovcnt, int64_t off)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied()) {
    return -ENOTCONN;
  }
  if (logger) {
    inc_sync_in_flight();
  }

  std::scoped_lock cl(client_lock);
  if (fh == NULL || !_ll_fh_exists(fh)) {
    ldout(cct, 3) << "(fh)" << fh << " is invalid" << dendl;
    if (logger) {
      dec_sync_in_flight();
    }
    return -EBADF;
  }
  auto r = _preadv_pwritev_locked(fh, iov, iovcnt, off, false, true);
  if (logger) {
    dec_sync_in_flight();
  }
  return r;
}


int64_t Client::ll_preadv_pwritev(struct Fh *fh, const struct iovec *iov,
                                  int iovcnt, int64_t offset, bool write,
                                  Context *onfinish, bufferlist *bl,
                                  bool do_fsync, bool syncdataonly)
{
    int64_t retval = -1;
    if (onfinish == nullptr && logger) {
      inc_sync_in_flight();
    }

    RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
    if (!mref_reader.is_state_satisfied()) {
      retval = -ENOTCONN;
      if (onfinish != nullptr) {
        onfinish->complete(retval);
        /* async call should always return zero to caller and allow the
        caller to wait on callback for the actual errno. */
        retval = 0;
      }
      if (onfinish == nullptr && logger) {
        dec_sync_in_flight();
      }
      return retval;
    }

    retval = 0;
    std::unique_lock cl(client_lock);

    if(fh == NULL || !_ll_fh_exists(fh)) {
      ldout(cct, 3) << "(fh)" << fh << " is invalid" << dendl;
      retval = -EBADF;
    }

    if (retval != 0) {
      if (onfinish != nullptr) {
        cl.unlock();
        onfinish->complete(retval);
        cl.lock();
        retval = 0;
      }
      if (onfinish == nullptr && logger) {
        dec_sync_in_flight();
      }
      return retval;
    }

    retval = _preadv_pwritev_locked(fh, iov, iovcnt, offset, write, true,
                                    onfinish, bl, do_fsync, syncdataonly);
    /* There are two scenarios with each having two cases to handle here
    1) async io
      1.a) r == 0:
        async call in progress, the context will be automatically invoked,
        so just return the retval (i.e. zero).
      1.b) r < 0:
        There was an error; no context completion should've took place so
        complete the context with retval followed by returning zero to the
        caller.
    2) sync io
      2.a) r >= 0:
        sync call success; return the no. of bytes read/written.
      2.b) r < 0:
        sync call failed; return the errno. */

    if (retval < 0) {
      if (onfinish != nullptr) {
        //async io failed
        cl.unlock();
        onfinish->complete(retval);
        cl.lock();
        /* async call should always return zero to caller and allow the
        caller to wait on callback for the actual errno/retval. */
        retval = 0;
      }
    }
    if (onfinish == nullptr && logger) {
      dec_sync_in_flight();
    }
    return retval;
}


int Client::ll_flush(Fh *fh)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  ldout(cct, 3) << "ll_flush " << fh << " " << fh->inode->ino << " " << dendl;
  tout(cct) << "ll_flush" << std::endl;
  tout(cct) << (uintptr_t)fh << std::endl;

  std::scoped_lock lock(client_lock);
  return _flush(fh);
}


int Client::ll_fsync(Fh *fh, bool syncdataonly)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  ldout(cct, 3) << "ll_fsync " << fh << " " << fh->inode->ino << " " << dendl;
  tout(cct) << "ll_fsync" << std::endl;
  tout(cct) << (uintptr_t)fh << std::endl;

  std::scoped_lock lock(client_lock);
  int r = _fsync(fh, syncdataonly);
  if (r) {
    // If we're returning an error, clear it from the FH
    fh->take_async_err();
  }
  return r;
}


int Client::ll_sync_inode(Inode *in, bool syncdataonly)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  ldout(cct, 3) << "ll_sync_inode " << _get_vino(in) << " " << dendl;
  tout(cct) << "ll_sync_inode" << std::endl;
  tout(cct) << (uintptr_t)in << std::endl;

  std::scoped_lock lock(client_lock);
  return _fsync(in, syncdataonly);
}


int Client::_fallocate(Fh *fh, int mode, int64_t offset, int64_t length)
{
  ceph_assert(ceph_mutex_is_locked_by_me(client_lock));

  if (offset < 0 || length <= 0)
    return -EINVAL;

  if (mode == 0 || (mode & ~(FALLOC_FL_KEEP_SIZE | FALLOC_FL_PUNCH_HOLE)))
    return -EOPNOTSUPP;

  if ((mode & FALLOC_FL_PUNCH_HOLE) && !(mode & FALLOC_FL_KEEP_SIZE))
    return -EOPNOTSUPP;

  Inode *in = fh->inode.get();

  if (objecter->osdmap_pool_full(in->layout.pool_id) &&
      !(mode & FALLOC_FL_PUNCH_HOLE)) {
    return -ENOSPC;
  }

  if (in->snapid != CEPH_NOSNAP)
    return -EROFS;

  if ((fh->mode & CEPH_FILE_MODE_WR) == 0)
    return -EBADF;

  uint64_t size = offset + length;
  if (!(mode & (FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)) &&
      size > in->size &&
      is_quota_bytes_exceeded(in, size - in->size, fh->actor_perms)) {
    return -EDQUOT;
  }

  int have;
  int r = get_caps(fh, CEPH_CAP_FILE_WR, CEPH_CAP_FILE_BUFFER, &have, -1);
  if (r < 0)
    return r;

  r = clear_suid_sgid(in, fh->actor_perms);
  if (r < 0) {
    put_cap_ref(in, CEPH_CAP_FILE_WR);
    return r;
  }

  std::unique_ptr<C_SaferCond> onuninline = nullptr;
  if (mode & FALLOC_FL_PUNCH_HOLE) {
    if (in->inline_version < CEPH_INLINE_NONE &&
        (have & CEPH_CAP_FILE_BUFFER)) {
      bufferlist bl;
      auto inline_iter = in->inline_data.cbegin();
      int len = in->inline_data.length();
      if (offset < len) {
        if (offset > 0)
          inline_iter.copy(offset, bl);
        int size = length;
        if (offset + size > len)
          size = len - offset;
        if (size > 0)
          bl.append_zero(size);
        if (offset + size < len) {
          inline_iter += size;
          inline_iter.copy(len - offset - size, bl);
        }
        in->inline_data = bl;
        in->inline_version++;
      }
      in->mtime = in->ctime = ceph_clock_now();
      in->change_attr++;
      in->mark_caps_dirty(CEPH_CAP_FILE_WR);
    } else {
      if (in->inline_version < CEPH_INLINE_NONE) {
        onuninline.reset(new C_SaferCond("Client::_fallocate_uninline_data flock"));
        uninline_data(in, onuninline.get());
      }

      C_SaferCond onfinish("Client::_punch_hole flock");

      get_cap_ref(in, CEPH_CAP_FILE_BUFFER);

      _invalidate_inode_cache(in, offset, length);
      filer->zero(in->ino, &in->layout,
		  in->snaprealm->get_snap_context(),
		  offset, length,
		  ceph::real_clock::now(),
		  0, true, &onfinish);
      in->mtime = in->ctime = ceph_clock_now();
      in->change_attr++;
      in->mark_caps_dirty(CEPH_CAP_FILE_WR);

      client_lock.unlock();
      onfinish.wait();
      client_lock.lock();
      put_cap_ref(in, CEPH_CAP_FILE_BUFFER);
    }
  } else if (!(mode & FALLOC_FL_KEEP_SIZE)) {
    uint64_t size = offset + length;
    if (size > in->effective_size()) {
      if (in->is_fscrypt_enabled()) {
        in->set_effective_size(size);
#if defined(__linux__)
        size = fscrypt_next_block_start(size);
#endif
      }
      in->size = size;
      in->mtime = in->ctime = ceph_clock_now();
      in->change_attr++;
      in->mark_caps_dirty(CEPH_CAP_FILE_WR);

      if (is_quota_bytes_approaching(in, fh->actor_perms)) {
        check_caps(in, CHECK_CAPS_NODELAY);
      } else if (is_max_size_approaching(in)) {
	check_caps(in, 0);
      }
    }
  }

  if (nullptr != onuninline) {
    client_lock.unlock();
    int ret = onuninline->wait();
    client_lock.lock();

    if (ret >= 0 || ret == -ECANCELED) {
      in->inline_data.clear();
      in->inline_version = CEPH_INLINE_NONE;
      in->mark_caps_dirty(CEPH_CAP_FILE_WR);
      check_caps(in, 0);
    } else
      r = ret;
  }

  put_cap_ref(in, CEPH_CAP_FILE_WR);
  return r;
}


int Client::ll_fallocate(Fh *fh, int mode, int64_t offset, int64_t length)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  ldout(cct, 3) << __func__ << " " << fh << " " << fh->inode->ino << " " << dendl;
  tout(cct) << __func__ << " " << mode << " " << offset << " " << length << std::endl;
  tout(cct) << (uintptr_t)fh << std::endl;

  std::scoped_lock lock(client_lock);
  return _fallocate(fh, mode, offset, length);
}


int Client::fallocate(int fd, int mode, loff_t offset, loff_t length)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  tout(cct) << __func__ << " " << fd << mode << " " << offset << " " << length << std::endl;

  std::scoped_lock lock(client_lock);
  Fh *fh = get_filehandle(fd);
  if (!fh)
    return -EBADF;
#if defined(__linux__) && defined(O_PATH)
  if (fh->flags & O_PATH)
    return -EBADF;
#endif
  return _fallocate(fh, mode, offset, length);
}


int Client::ll_release(Fh *fh)
{
  RWRef_t mref_reader(mount_state, CLIENT_MOUNTING);
  if (!mref_reader.is_state_satisfied())
    return -ENOTCONN;

  ldout(cct, 3) << __func__ << " (fh)" << fh << " " << fh->inode->ino << " " <<
    dendl;
  tout(cct) << __func__ << " (fh)" << std::endl;
  tout(cct) << (uintptr_t)fh << std::endl;

  std::scoped_lock lock(client_lock);

  ll_unclosed_fh_set.erase(fh);
  return _release_fh(fh);
}
