// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_types.h"

namespace crimson::osd {

/**
 * find_write_in_flight
 *
 * Looks for the write with this version among those that not all replicas have
 * answered yet. It can have finished while one before it, to another object,
 * has not: a lower version among them says nothing.
 *
 * @param writes maps a tid to an object with these members: at_version, which
 *        is eversion_t() for a write to a temp object, and pending, the number
 *        of answers that are missing
 * @return nullptr if the write is not in flight
 */
template <typename Writes>
auto find_write_in_flight(Writes &writes, const eversion_t &at_version)
  -> decltype(&writes.begin()->second)
{
  for (auto &[tid, write] : writes) {
    if (write.at_version == at_version && write.pending) {
      return &write;
    }
  }
  return nullptr;
}

}
