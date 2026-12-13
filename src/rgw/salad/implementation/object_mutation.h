// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_MUTATION_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_OBJECT_MUTATION_H

#include "domain.h"
#include "salad/attachment/rados/rgw_object_metadata_result.h"
#include "common/async/yield_context.h"

#include <map>
#include <optional>
#include <string>

class RGWOp;
struct req_state;
namespace rgw::sal { class Driver; class Object; }

namespace ceph::salad::domain::rgw {

int log_object_mutation(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  native::sal::Object& object, optional_yield y);

#ifdef WITH_RADOSGW_RADOS
int log_object_mutation(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  const native::salad::integration::rgw_object_metadata_result& metadata, optional_yield y);

int mutate_object_attributes(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  native::salad::integration::rgw_object_metadata_result& metadata,
  std::map<std::string, ceph::buffer::list> attrs,
  std::map<std::string, ceph::buffer::list> removed_attrs, optional_yield y, bool log_op = true);

int mutate_object_attribute(RGWOp& operation, native::sal::Driver* driver, req_state& state,
  native::salad::integration::rgw_object_metadata_result& metadata, std::string name,
  std::optional<ceph::buffer::list> value, optional_yield y);
#endif

} // namespace ceph::salad::domain::rgw

#endif
