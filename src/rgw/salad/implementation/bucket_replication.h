// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_REPLICATION_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_REPLICATION_H

#include "domain.h"

#include <string>

namespace ceph::salad::domain::rgw {

inline const std::string replication_enabled_group = "s3-bucket-replication:enabled";
inline const std::string replication_disabled_group = "s3-bucket-replication:disabled";

} // namespace ceph::salad::domain::rgw

#endif
