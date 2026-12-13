// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/async/yield_context.h"

#include <boost/asio/cancellation_signal.hpp>

#include <stop_token>

namespace rgw::salad::attachment {

// Carries RGW coroutine cancellation into standard cooperative stop points:
class yield_stop_bridge final {
  std::stop_source source;
  boost::asio::cancellation_slot slot;

 public:
  explicit yield_stop_bridge(const optional_yield y)
  {
    if (!y) {
      return;
    }

    const auto state = y.get_yield_context().get_cancellation_state();
    slot = state.slot();

    if (slot.is_connected()) {
      slot.assign([source = source](const auto cancellation) mutable {
        if (boost::asio::cancellation_type::none != cancellation) {
          source.request_stop();
        }
      });
    }

    if (boost::asio::cancellation_type::none != state.cancelled()) {
      source.request_stop();
    }
  }

  yield_stop_bridge(const yield_stop_bridge&) = delete;
  yield_stop_bridge(yield_stop_bridge&&) = delete;

  ~yield_stop_bridge()
  {
    if (slot.is_connected()) {
      slot.clear();
    }
  }

  yield_stop_bridge& operator=(const yield_stop_bridge&) = delete;
  yield_stop_bridge& operator=(yield_stop_bridge&&) = delete;

  std::stop_token token() const noexcept
  {
    return source.get_token();
  }
};

} // namespace rgw::salad::attachment
