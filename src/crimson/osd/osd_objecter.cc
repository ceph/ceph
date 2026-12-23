// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/osd_objecter.h"

#include <cerrno>
#include <utility>

#include "include/ceph_features.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "osd/OSDMap.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/osd/shard_services.h"

SET_SUBSYS(osd);

namespace crimson::osd {

template <typename Func>
void OSDObjecter::in_background(Func&& func)
{
  std::ignore = seastar::try_with_gate(
    gate, std::forward<Func>(func)
  ).handle_exception([](std::exception_ptr ep) {
    // The connections to OSDs are lossless: nothing to do but wait for the
    // next map.
    LOG_PREFIX(OSDObjecter::in_background);
    DEBUG("{}", ep);
  });
}

seastar::future<OSDObjecter::result_t> OSDObjecter::read(
  const spg_t& owner,
  const object_t& oid,
  const object_locator_t& oloc,
  snapid_t snapid,
  std::vector<OSDOp>&& ops,
  uint32_t flags)
{
  if (stopped) {
    return seastar::make_exception_future<result_t>(
      crimson::common::system_shutdown_exception());
  }
  auto [it, inserted] = in_flight.try_emplace(shard_services.get_tid());
  ceph_assert(inserted);
  op_t& op = it->second;
  op.owner = owner;
  op.oid = oid;
  op.oloc = oloc;
  op.snapid = snapid;
  op.ops = std::move(ops);
  op.flags = flags |
    CEPH_OSD_FLAG_READ |
    CEPH_OSD_FLAG_ONDISK |
    CEPH_OSD_FLAG_KNOWN_REDIR |
    CEPH_OSD_FLAG_SUPPORTSPOOLEIO;
  auto ret = op.done.get_future();
  maybe_send(it, true);
  return ret;
}

void OSDObjecter::cancel(const spg_t& owner, std::exception_ptr error)
{
  LOG_PREFIX(OSDObjecter::cancel);
  for (auto it = in_flight.begin(); it != in_flight.end(); ) {
    if (it->second.owner == owner) {
      DEBUG("pg {} tid {} {}", owner, it->first, it->second.hobj);
      it->second.done.set_exception(error);
      it = in_flight.erase(it);
    } else {
      ++it;
    }
  }
}

void OSDObjecter::stop()
{
  stopped = true;
  for (auto& [tid, op] : in_flight) {
    op.done.set_exception(crimson::common::system_shutdown_exception());
  }
  in_flight.clear();
}

void OSDObjecter::handle_map()
{
  const epoch_t epoch = shard_services.get_map()->get_epoch();
  // The primary may have changed and changed back in a map that we did not
  // get. It drops then what was sent before.
  const bool skipped = epoch != last_epoch + 1;
  last_epoch = epoch;
  for (auto it = in_flight.begin(); it != in_flight.end(); ) {
    auto cur = it++;
    maybe_send(cur, skipped);
  }
}

void OSDObjecter::handle_reply(boost::intrusive_ptr<MOSDOpReply> m)
{
  LOG_PREFIX(OSDObjecter::handle_reply);
  auto it = in_flight.find(m->get_tid());
  if (it == in_flight.end()) {
    DEBUG("tid {} is not in flight", m->get_tid());
    return;
  }
  op_t& op = it->second;
  if (m->get_retry_attempt() >= 0 &&
      m->get_retry_attempt() != op.attempts - 1) {
    DEBUG("tid {} ignoring the reply to attempt {}, now at {}",
	  m->get_tid(), m->get_retry_attempt(), op.attempts - 1);
    return;
  }
  if (m->is_redirect_reply()) {
    WARN("tid {} {} is redirected, which is not supported",
	 m->get_tid(), op.hobj);
    complete(it, {-EOPNOTSUPP, 0, {}});
    return;
  }
  if (m->get_result() == -EAGAIN) {
    DEBUG("tid {} {} got EAGAIN, sending it again", m->get_tid(), op.hobj);
    maybe_send(it, true);
    return;
  }
  DEBUG("tid {} {} result {} uv{}",
	m->get_tid(), op.hobj, m->get_result(), m->get_user_version());
  result_t result{m->get_result(), m->get_user_version(), {}};
  m->claim_ops(result.ops);
  complete(it, std::move(result));
}

void OSDObjecter::complete(ops_t::iterator it, result_t&& result)
{
  it->second.done.set_value(std::move(result));
  in_flight.erase(it);
}

int OSDObjecter::calc_target(const OSDMap& osdmap, op_t& op, target_t& target)
{
  // a subset of Objecter::_calc_target()
  const pg_pool_t* pool = osdmap.get_pg_pool(op.oloc.pool);
  pg_t raw_pgid;
  if (!pool ||
      osdmap.object_locator_to_pg(op.oid, op.oloc, raw_pgid) < 0) {
    return -ENOENT;
  }
  if (pool->has_flag(pg_pool_t::FLAG_EIO)) {
    return -EIO;
  }
  op.hobj = hobject_t(
    op.oid, op.oloc.key, op.snapid, raw_pgid.ps(), raw_pgid.pool(),
    op.oloc.nspace);

  const pg_t pgid = pool->raw_pg_to_pg(raw_pgid);
  std::vector<int> up, acting;
  int up_primary, acting_primary;
  osdmap.pg_to_up_acting_osds(
    pgid, &up, &up_primary, &acting, &acting_primary);

  target.pgid = spg_t(pgid);
  target.pg_num = pool->get_pg_num();
  if (acting_primary < 0 || osdmap.test_flag(CEPH_OSDMAP_PAUSERD)) {
    return 0;
  }
  target.osd = acting_primary;
  target.up_from = osdmap.get_up_from(acting_primary);
  if (pool->is_erasure()) {
    // An OSD can have more than one shard, and the primary shard need not be
    // the first one in the acting set.
    std::vector<int> primary_first = acting;
    if (osdmap.has_pgtemp(pgid)) {
      primary_first = osdmap.pgtemp_primaryfirst(*pool, acting);
    }
    for (unsigned i = 0; i < primary_first.size(); ++i) {
      if (primary_first[i] == acting_primary) {
	target.pgid.reset_shard(
	  osdmap.pgtemp_undo_primaryfirst(*pool, pgid, shard_id_t(i)));
	break;
      }
    }
  }
  return 0;
}

void OSDObjecter::maybe_send(ops_t::iterator it, bool force)
{
  LOG_PREFIX(OSDObjecter::maybe_send);
  op_t& op = it->second;
  const auto osdmap = shard_services.get_map();
  target_t target;
  if (int r = calc_target(*osdmap, op, target); r < 0) {
    DEBUG("tid {} {} pool {}: {}", it->first, op.oid.name, op.oloc.pool, r);
    complete(it, {r, 0, {}});
    return;
  }
  const bool changed = !(target == op.target);
  op.target = target;
  if (op.target.osd < 0) {
    DEBUG("tid {} {} pg {} has no primary in e{}, or reads are paused",
	  it->first, op.hobj, op.target.pgid, osdmap->get_epoch());
    // nobody else may tell us about a later map
    in_background([this, next=osdmap->get_epoch() + 1] {
      return shard_services.osdmap_subscribe(version_t{next}, false);
    });
  } else if (changed || force) {
    send(it->first, op, osdmap->get_epoch());
  }
}

void OSDObjecter::send(ceph_tid_t tid, op_t& op, epoch_t epoch)
{
  LOG_PREFIX(OSDObjecter::send);
  // makes the request id unique across the restarts of this OSD
  const int inc = shard_services.get_up_epoch();
  auto m = crimson::make_message<MOSDOp>(
    inc, tid, op.hobj, op.target.pgid, epoch, op.flags,
    CEPH_FEATURES_SUPPORTED_DEFAULT);
  m->ops = op.ops;
  m->set_reqid(osd_reqid_t(entity_name_t::OSD(whoami), inc, tid));
  m->set_retry_attempt(op.attempts++);
  m->set_priority(crimson::common::local_conf().get_val<uint64_t>(
    "osd_client_op_priority"));
  DEBUG("osd.{} {}", op.target.osd, *m);
  in_background([this, osd=op.target.osd, epoch, m=std::move(m)]() mutable {
    return shard_services.send_to_osd(osd, std::move(m), epoch);
  });
}

} // namespace crimson::osd
