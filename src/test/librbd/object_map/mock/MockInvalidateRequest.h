// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/container_concepts.h"
#include <vector>

#include "librbd/object_map/InvalidateRequest.h"

// template definitions
#include "librbd/object_map/InvalidateRequest.cc"

namespace librbd {
namespace object_map {

template <typename I>
struct MockInvalidateRequestBase {
  static std::vector<InvalidateRequest<I>*> s_requests;
  uint64_t snap_id = 0;
  bool force = false;
  Context *on_finish = nullptr;

  static InvalidateRequest<I>* create(I &image_ctx, uint64_t snap_id,
                                      bool force, Context *on_finish) {
    ceph_assert(!s_requests.empty());
    InvalidateRequest<I>* req = s_requests.front();
    req->snap_id = snap_id;
    req->force = force;
    req->on_finish = on_finish;
    ceph::util::pop_front(s_requests);
    return req;
  }

  MockInvalidateRequestBase() {
    s_requests.push_back(static_cast<InvalidateRequest<I>*>(this));
  }

  MOCK_METHOD0(send, void());
};

template <typename I>
std::vector<InvalidateRequest<I>*> MockInvalidateRequestBase<I>::s_requests;

} // namespace object_map
} // namespace librbd
