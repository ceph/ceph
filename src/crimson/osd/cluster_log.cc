// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/cluster_log.h"

#include <string>
#include <tuple>

#include <seastar/core/sharded.hh>
#include <seastar/core/smp.hh>

#include "include/ceph_assert.h"
#include "crimson/common/exception.h"
#include "crimson/common/logclient.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/osd/state.h"

namespace crimson::osd {

ClusterLog& ClusterLog::get()
{
  static ClusterLog cluster_log;
  return cluster_log;
}

void ClusterLog::set_channel(LogChannel *new_channel)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  channel = new_channel;
}

void ClusterLog::do_log(clog_type prio, std::stringstream& ss)
{
  // Nobody waits for this. The OSD resets the channel before it goes away.
  std::ignore = seastar::smp::submit_to(
    PRIMARY_CORE,
    [this, prio, msg = ss.str()] {
      if (channel) {
        std::stringstream lines(msg);
        channel->do_log(prio, lines);
      }
    });
}

} // namespace crimson::osd
