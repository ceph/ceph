// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/seastore_dma_alloc.h"

#include "include/buffer.h"
#ifdef HAVE_CRIMSON_SPDK
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/spdk_dma_buffer.h"
#endif

namespace crimson::os::seastore {

#ifdef HAVE_CRIMSON_SPDK
namespace {

// seastore_spdk_transport_id is a startup option, so read it once per shard
// on first use instead of looking it up on every allocation.
bool spdk_transport_active()
{
  static thread_local const bool active =
    !crimson::common::local_conf().get_val<std::string>(
      "seastore_spdk_transport_id").empty();
  return active;
}

}
#endif

bool is_spdk_dma_active()
{
#ifdef HAVE_CRIMSON_SPDK
  return spdk_transport_active();
#else
  return false;
#endif
}

ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_dma_or_page_aligned(
  size_t len)
{
#ifdef HAVE_CRIMSON_SPDK
  if (spdk_transport_active()) {
    return create_spdk_dma(len);
  }
#endif
  return ceph::buffer::create_page_aligned(len);
}

}
