// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./scrub_resources.h"

#include <fmt/format.h>
#include <fmt/ranges.h>
#ifdef WITH_CRIMSON
#include "crimson/common/log.h"
SET_SUBSYS(osd);
using namespace crimson::osd::scrub;
#else
#include "common/debug.h"
#endif
#include "include/ceph_assert.h"
#include "osd/osd_types_fmt.h"


using ScrubResources = Scrub::ScrubResources;
using LocalResourceWrapper = Scrub::LocalResourceWrapper;

#ifndef WITH_CRIMSON
ScrubResources::ScrubResources(
    log_upwards_t log_access,
    const ceph::common::ConfigProxy& config)
    : log_upwards{log_access}
    , conf{config}
{}

// ------------------------- scrubbing as primary on this OSD -----------------

// can we increase the number of concurrent scrubs performed by Primaries
// on this OSD? note that counted separately from the number of scrubs
// performed by replicas.
bool ScrubResources::can_inc_scrubs() const
{
  std::lock_guard lck{resource_lock};
  return can_inc_local_scrubs_unlocked();

}
#endif
#ifdef WITH_CRIMSON
int ScrubResources::get_scrubs_local() const
{
  return scrubs_local;
}

std::unique_ptr<LocalResourceWrapper> ScrubResources::inc_scrubs_local(
    bool is_high_priority, int scrubs_total)
{
  LOG_PREFIX(ScrubResources::inc_scrubs_local);
  if (is_high_priority || scrubs_total < crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs")) {
    ++scrubs_local;
    DEBUG(
          "{} -> {} (max {})", (scrubs_local - 1),
          scrubs_local,
          crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
    return std::make_unique<LocalResourceWrapper>(*this);
  } else {
    DEBUG(
          "Cannot add local scrubs. Current counter ({}) >= max ({})",
          scrubs_total,
          crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
    return nullptr;
  }
}
#else
std::unique_ptr<LocalResourceWrapper> ScrubResources::inc_scrubs_local(
    bool is_high_priority,
    const SchedEntry& active_target)
{

  std::lock_guard lck{resource_lock};
  if (is_high_priority || can_inc_local_scrubs_unlocked()) {
    ++scrubs_local;
    active_scrubs.insert_or_assign(active_target.pgid, active_target);
    log_upwards(fmt::format(
	"{}: {} -> {} (max {})", __func__, (scrubs_local - 1), scrubs_local,
	conf->osd_max_scrubs));

    return std::make_unique<LocalResourceWrapper>(*this, active_target.pgid);
  }
  return nullptr;
}

std::vector<Scrub::SchedEntry> ScrubResources::get_active_scrubs() const
{
  std::vector<SchedEntry> active;
  std::lock_guard lck{resource_lock};
  active.reserve(active_scrubs.size());
  for (const auto& [pgid, entry] : active_scrubs) {
    active.push_back(entry);
  }
  return active;
}

bool ScrubResources::can_inc_local_scrubs_unlocked() const
{
  if (scrubs_local < conf->osd_max_scrubs) {
    return true;
  }
  log_upwards(fmt::format(
      "{}: Cannot add local scrubs. Current counter ({}) >= max ({})", __func__,
      scrubs_local, conf->osd_max_scrubs));

  return false;
}
#endif
#ifdef WITH_CRIMSON
void ScrubResources::dec_scrubs_local()
#else
void ScrubResources::dec_scrubs_local(spg_t pgid)
#endif
{
#ifndef WITH_CRIMSON
   std::lock_guard lck{resource_lock};
   active_scrubs.erase(pgid);
   log_upwards(fmt::format(
       "{}:  {} -> {} (max {})", __func__, scrubs_local, (scrubs_local - 1),
       conf->osd_max_scrubs));
#else
  LOG_PREFIX(ScrubResources::dec_scrubs_local);
  DEBUG(
      "{} -> {} (max {})", scrubs_local,
      (scrubs_local - 1),
      crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
#endif
  --scrubs_local;
  ceph_assert(scrubs_local >= 0);
}


void ScrubResources::dump_scrub_reservations(ceph::Formatter* f) const
{
#ifndef WITH_CRIMSON
  std::lock_guard lck{resource_lock};
#endif
  f->dump_int("scrubs_local", scrubs_local);
#ifdef WITH_CRIMSON
f->dump_int("osd_max_scrubs", crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
#else
  f->dump_int("osd_max_scrubs", conf->osd_max_scrubs);
#endif
}

// --------------- LocalResourceWrapper

#ifdef WITH_CRIMSON
Scrub::LocalResourceWrapper::LocalResourceWrapper(
    ScrubResources& resource_bookkeeper)
    : m_resource_bookkeeper{resource_bookkeeper}
{}

Scrub::LocalResourceWrapper::~LocalResourceWrapper()
{
  m_resource_bookkeeper.dec_scrubs_local();
}
#else
Scrub::LocalResourceWrapper::LocalResourceWrapper(
    ScrubResources& resource_bookkeeper,
    spg_t pgid)
    : m_resource_bookkeeper{resource_bookkeeper}
    , m_pgid{pgid}
{}

Scrub::LocalResourceWrapper::~LocalResourceWrapper()
{
  m_resource_bookkeeper.dec_scrubs_local(m_pgid);
}
#endif

