// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_IO_ASYNC_OPERATION_H
#define LIBRBD_IO_ASYNC_OPERATION_H

#include "include/ceph_assert.h"
#include "include/xlist.h"
#include <list>

class Context;

namespace librbd {

class ImageCtx;

namespace io {

class AsyncOperation {
public:
  // Whether a later flush may skip this operation.
  enum class FlushPolicy {
    MUST_WAIT,
    MAY_SKIP,
  };

  // Whether this flush may skip earlier reads.
  enum class FlushMode {
    FULL,
    SKIP_READS,
  };

  AsyncOperation()
    : m_image_ctx(NULL), m_xlist_item(this)
  {
  }

  ~AsyncOperation()
  {
    ceph_assert(!m_xlist_item.is_on_list());
  }

  inline bool started() const {
    return m_xlist_item.is_on_list();
  }

  void start_op(ImageCtx &image_ctx,
                FlushPolicy policy = FlushPolicy::MUST_WAIT);
  void finish_op();

  // Skip reads only if there are no earlier writes or flushes in flight.
  void flush(Context *on_finish, FlushMode mode = FlushMode::FULL);

private:

  ImageCtx *m_image_ctx;
  FlushPolicy m_flush_policy;
  xlist<AsyncOperation *>::item m_xlist_item;
  std::list<Context *> m_flush_contexts;

};

} // namespace io
} // namespace librbd

#endif // LIBRBD_IO_ASYNC_OPERATION_H
