// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "crimson/osd/pg.h"
#include "crimson/osd/pg_activation_blocker.h"

namespace crimson::osd {

void PGActivationBlocker::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg->get_pgid();
}

void PGActivationBlocker::unblock()
{
  if (p.available()) {
    // stopped, and nobody may wait any more
    return;
  }
  p.set_value();
  p = {};
}

seastar::future<>
PGActivationBlocker::wait(PGActivationBlocker::BlockingEvent::TriggerI&& trigger)
{
  const auto &state = pg->get_peering_state();
  if (state.is_active() || (peered_is_enough && state.is_peered())) {
    return seastar::now();
  } else {
    return trigger.maybe_record_blocking(p.get_shared_future(), *this);
  }
}

seastar::future<> PGActivationBlocker::stop()
{
  if (!p.available()) {
    p.set_exception(crimson::common::system_shutdown_exception());
  }
  return seastar::now();
}

void PGReadableBlocker::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg->get_pgid();
}

void PGReadableBlocker::unblock()
{
  if (p.available()) {
    // stopped, and nobody may wait any more
    return;
  }
  p.set_value();
  p = {};
}

seastar::future<>
PGReadableBlocker::wait(PGReadableBlocker::BlockingEvent::TriggerI&& trigger)
{
  return trigger.maybe_record_blocking(p.get_shared_future(), *this);
}

seastar::future<> PGReadableBlocker::stop()
{
  if (!p.available()) {
    p.set_exception(crimson::common::system_shutdown_exception());
  }
  return seastar::now();
}

} // namespace crimson::osd
