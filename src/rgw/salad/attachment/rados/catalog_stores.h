// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_binding.h"

namespace rgw::salad::attachment {

// This is the one runtime-to-static catalog composition boundary for RGW:
using catalog_stores = operation::catalog_store_set<
  operation::rados_catalog_store,
  operation::foundationdb_catalog_store>;

} // namespace rgw::salad::attachment
