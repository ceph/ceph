// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>

#include "common/hobject.h"
#include "osd/ECCommon.h"
#include "osd/ECMsgTypes.h"
#include "osd/ECUtil.h"

class DoutPrefixProvider;

namespace crimson::osd {

/**
 * Fold one shard's reply to an EC sub-read into the results of its read op:
 * the buffers read, the extents read, the attrs and the errors. The caller
 * then decides whether the op has what it needs to complete.
 */
void merge_ec_sub_read_reply(
  const ECUtil::stripe_info_t &sinfo,
  ECSubReadReply &mop,
  std::map<hobject_t, ECCommon::read_request_t> &to_read,
  std::map<hobject_t, ECCommon::read_result_t> &complete_map,
  bool do_redundant_reads,
  const DoutPrefixProvider &dpp);

} // namespace crimson::osd
