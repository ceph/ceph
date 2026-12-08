// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/LocalFileSource.h"
#include <atomic>

namespace librbd {
namespace migration {

namespace {

std::atomic<bool> local_file_source_allowed_flag{false};

} // anonymous namespace

void allow_local_file_source(bool allowed) {
  local_file_source_allowed_flag.store(allowed, std::memory_order_relaxed);
}

bool local_file_source_allowed() {
  return local_file_source_allowed_flag.load(std::memory_order_relaxed);
}

} // namespace migration
} // namespace librbd
