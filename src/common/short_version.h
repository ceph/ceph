// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <compare>
#include <string_view>

// Helpers for the short version of a Ceph build: the "ceph_version_short"
// value of the daemon metadata, for example "23.1.0", "23.0.0-rc.1",
// "22.0.0-dev+169066.gcb03ba2e3", "20.3.0-3803-g63ca1ffb5a2" or
// "20.1.0-144.el9cp".

namespace ceph {

// Return true if v has one of these forms:
//  - X.Y.Z[-PRE][+BUILD]: Semantic Versioning 2.0. The first identifier of
//    PRE starts with a letter, for example "dev", "rc.1" or "stream".
//    PRE and BUILD are identifiers of [0-9A-Za-z-] separated by '.'.
//  - X.Y.Z-N-g<hex>: an upstream build of the old "git describe" scheme.
//  - X.Y.Z-N.el<digits><letters>: a downstream build.
// X, Y, Z and N are decimal numbers.
bool short_version_is_valid(std::string_view v);

// Compare two short versions. The result is a total order:
//  - A string that does not start with a numeric X.Y.Z core is lower than
//    all other strings. Two such strings compare as text.
//  - The cores compare as numbers.
//  - For the same core: unknown suffix < pre-release < release <
//    old-scheme suffix ("-N-g<hex>", "-N.el..."). An unknown suffix is
//    a suffix of no form above, for example "19.2.1.5" or "19.2.1~rc1".
//    Two pre-releases compare by the rules of Semantic Versioning 2.0.
//    Two old-scheme suffixes compare by N, then as text.
//  - Build metadata breaks a tie: no build metadata is lower, and two
//    values compare identifier by identifier.
//  - Different strings that are equal by the rules above compare as text.
std::strong_ordering compare_short_versions(std::string_view a,
                                            std::string_view b);

} // namespace ceph
