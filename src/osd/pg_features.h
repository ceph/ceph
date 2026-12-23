// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

/* These are the features that an OSD reports for a PG in an interval. Once the
 * PG has gone active, the primary has the set that all acting OSDs reported.
 * Most features depend only on the version of the OSD, but one can also differ
 * for each PG and interval, such as CAN_MERGE.
 * Mechanically, pretty much the same as include/ceph_features.h */

using pg_feature_vec_t = uint64_t;
static constexpr pg_feature_vec_t PG_FEATURE_INCARNATION_1 = 0ull;

#define DEFINE_PG_FEATURE(bit, incarnation, name)			\
  static constexpr pg_feature_vec_t PG_FEATURE_##name = (1ull << bit);	\
  static constexpr pg_feature_vec_t PG_FEATUREMASK_##name =		\
    (1ull << bit) | PG_FEATURE_INCARNATION_##incarnation;

#define PG_HAVE_FEATURE(x, name)				\
  (((x) & (PG_FEATUREMASK_##name)) == (PG_FEATUREMASK_##name))

DEFINE_PG_FEATURE(0, 1, PCT)
/* The OSD can do the merge that is pending for the PG, if any. See crimson's
 * PG::can_merge(). */
DEFINE_PG_FEATURE(1, 1, CAN_MERGE)

static constexpr pg_feature_vec_t PG_FEATURE_NONE = 0ull;
static constexpr pg_feature_vec_t PG_FEATURE_CRIMSON_ALL =
  PG_FEATURE_PCT |
  PG_FEATURE_CAN_MERGE;
static constexpr pg_feature_vec_t PG_FEATURE_CLASSIC_ALL =
  PG_FEATURE_PCT;
