// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"

namespace rgw::salad::operation {

// Backend-observed read costs, separate from route result shape.
struct read_source_metrics final {
  data::object_count scanned = 0;
  data::object_count matched = 0;
  data::object_count backend_round_trips = 0;
  data::object_count current_lookups = 0;
  data::object_count version_lookups = 0;
  data::object_count current_misses = 0;
  data::object_count version_misses = 0;
};

} // namespace rgw::salad::operation
