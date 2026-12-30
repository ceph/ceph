// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <functional>
#include <tuple>
#include <utility>
#include <vector>

class Message;

namespace crimson::osd {

// Call send(osd, msg) for every message before returning, without chaining:
// ECCommon counts on an op's whole batch going out before the next op's.
// See: https://tracker.ceph.com/issues/84447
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
