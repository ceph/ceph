// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <vector>

#include "cls/rgw/cls_rgw_types.h"

// Split a GC object chain into non-empty batches.
//
// max_chunk must be greater than zero. Each batch's encoded size is
// base_encoded_size plus the encoded size of its objects. A batch with
// more than one object does not exceed max_chunk. An object that does
// not fit even on its own is still emitted, as a batch by itself:
// dropping it and retrying the same object never terminates, and
// enqueueing an empty batch in its place floods the GC queue.
inline std::vector<cls_rgw_obj_chain>
rgw_gc_split_chain(const cls_rgw_obj_chain& chain,
                   uint64_t max_chunk,
                   size_t base_encoded_size)
{
  std::vector<cls_rgw_obj_chain> batches;
  cls_rgw_obj_chain broken_chain;
  size_t total_encoded_size = base_encoded_size;

  for (const auto& obj : chain.objs) {
    const size_t obj_encoded_size = obj.estimate_encoded_size();
    if (!broken_chain.objs.empty() &&
        total_encoded_size + obj_encoded_size > max_chunk) {
      batches.push_back(std::move(broken_chain));
      broken_chain = cls_rgw_obj_chain{};
      total_encoded_size = base_encoded_size;
    }
    broken_chain.objs.push_back(obj);
    total_encoded_size += obj_encoded_size;
  }
  if (!broken_chain.objs.empty()) {
    batches.push_back(std::move(broken_chain));
  }
  return batches;
}
