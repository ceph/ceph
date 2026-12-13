// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_DOMAIN_H
 #define RGW_SALAD_IMPLEMENTATION_DOMAIN_H

namespace rgw {}

namespace ceph::salad::domain::rgw {

// Select Ceph's namespace once, inside the native binding:
namespace native = ::rgw;

} // namespace ceph::salad::domain::rgw

namespace ceph::salad {

namespace rgw = domain::rgw;

} // namespace ceph::salad

namespace ceph::salad::datum {

// Native adapters beneath Datum keep their existing Ceph namespace lookup:
namespace rgw = ceph::salad::domain::rgw::native;

} // namespace ceph::salad::datum

namespace salad = ceph::salad;

namespace rgw::salad {

// Import the vocabulary without shadowing Ceph's surrounding namespace:
namespace domain = ceph::salad::domain;

} // namespace rgw::salad

#endif // RGW_SALAD_IMPLEMENTATION_DOMAIN_H
