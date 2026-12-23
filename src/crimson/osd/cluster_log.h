// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sstream>

#include "common/ostream_temp.h"

class LogChannel;

namespace crimson::osd {

/**
 * ClusterLog
 *
 * Takes messages for the cluster log on any reactor. The LogChannel of the
 * OSD, and the LogClient behind it, may only be used on PRIMARY_CORE, so the
 * messages are passed on to there.
 */
class ClusterLog final : public OstreamTemp::OstreamTempSink {
public:
  static ClusterLog& get();

  /// Where the messages go from now on; they are dropped if it is nullptr.
  /// Only to be called on PRIMARY_CORE.
  void set_channel(LogChannel *new_channel);

  void do_log(clog_type prio, std::stringstream& ss) final;

private:
  ClusterLog() = default;

  // only to be used on PRIMARY_CORE
  LogChannel *channel = nullptr;
};

} // namespace crimson::osd
