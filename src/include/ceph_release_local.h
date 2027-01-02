// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab

#pragma once

/*
 * Local changes to the extended feature registry.  This header defines
 * nothing on main, and stays that way.
 *
 * A build that carries more than its release (a backported feature, or a
 * test build) fills this header, so that no other file needs a local
 * change.  It may define:
 *
 *   CEPH_FEATURES_EXT_LOCAL_RELEASES(X)
 *     X(NAME, release) moves the extended feature NAME of
 *     include/ceph_features_ext.h to another release, typically the
 *     release a backport takes it to.  The number, the name and the
 *     contract stay as main lists them.  A feature that is UNRELEASED on
 *     main may be given a release here only once its row has merged there.
 *
 *   CEPH_FEATURES_EXT_VENDOR_LIST(X)
 *     X(number, NAME, "name", peers, release) allocates a feature inside
 *     a block that CEPH_FEATURES_EXT_VENDOR_BLOCKS delegates to the vendor.
 *     The columns mean what they mean in CEPH_FEATURES_EXT_LIST.
 *
 * For example:
 *
 *   #define CEPH_FEATURES_EXT_LOCAL_RELEASES(X) \
 *     X(EXAMPLE_A, umbrella)  // backported to umbrella
 *
 * See doc/dev/feature-registry.rst.
 */
