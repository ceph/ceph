// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <functional>
#include <tuple>
#include <utility>
#include <vector>

class Message;

namespace crimson::osd {

/**
 * Pass every message of a batch to send(), in order, before returning.
 *
 * ECCommon::RMWPipeline sends the sub-writes of an op, one per shard, as one
 * batch, and counts on all of them having gone out when the call returns, as
 * the classic OSDService::send_message_osd_cluster() does. Otherwise the next
 * op's batch can reach a shard first, and the shard asserts in
 * PeeringState::add_log_entry().
 *
 * So call send() for every message here, and do not chain the calls:
 * seastar::do_for_each() and co_await move on in a later task when the
 * reactor needs to preempt, even when the future is already available, and
 * then() waits whenever send()'s future is not available yet.
 *
 * send(osd, msg) takes msg, and must hand it on in order before it
 * returns. ShardServices::send_to_osd() does: on the PG's cluster lane it
 * sends msg before it returns; without one it submits msg to the core of
 * the OSD singleton, and smp's FIFO keeps the order. Its futures are not
 * waited for.
 */
template <typename SendFunc>
void send_all_in_order(
  std::vector<std::pair<int, Message*>>& messages,
  SendFunc&& send)
{
  for (auto& [osd, msg] : messages) {
    std::ignore = std::invoke(send, osd, msg);
  }
  messages.clear();
}

} // namespace crimson::osd
