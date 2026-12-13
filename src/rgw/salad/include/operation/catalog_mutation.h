// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/metadata_source_cut.h"

#include <string>

namespace rgw::salad::operation {

// The durable source capture whose partition has been applied through the
// reported position:
struct catalog_mutation_progress final {
  std::string capture;
  metadata_source_event_position applied_through;
};

} // namespace rgw::salad::operation
