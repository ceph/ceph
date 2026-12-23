// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ops_executer.h"

#include <algorithm>
#include <cerrno>
#include <functional>
#include <iterator>
#include <set>
#include <tuple>

#include <boost/range/adaptor/filtered.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/algorithm_ext/push_back.hpp>
#include <boost/range/algorithm/max_element.hpp>
#include <boost/range/numeric.hpp>

#include <fmt/format.h>
#include <fmt/ostream.h>

#include <seastar/core/thread.hh>

#include "common/snap_fmt.h"
#include "include/intarith.h"
#include "crimson/common/log.h"
#include "crimson/osd/exceptions.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/watch.h"
#include "osd/ClassHandler.h"
#include "osd/SnapMapper.h"
#include "osd/osd_perf_counters.h"

SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }

  bool op_may_allocate(uint16_t op) {
    switch (op) {
    case CEPH_OSD_OP_CREATE:
    case CEPH_OSD_OP_WRITE:
    case CEPH_OSD_OP_WRITEFULL:
    case CEPH_OSD_OP_WRITESAME:
    case CEPH_OSD_OP_APPEND:
    case CEPH_OSD_OP_COPY_FROM:
    case CEPH_OSD_OP_COPY_FROM2:
      return true;
    default:
      return false;
    }
  }

  /// true if the op can change the data of an object and does not replace it
  bool op_modifies_data(uint16_t op) {
    switch (op) {
    case CEPH_OSD_OP_WRITE:
    case CEPH_OSD_OP_WRITEFULL:
    case CEPH_OSD_OP_WRITESAME:
    case CEPH_OSD_OP_APPEND:
    case CEPH_OSD_OP_ZERO:
    case CEPH_OSD_OP_TRUNCATE:
    case CEPH_OSD_OP_TRIMTRUNC:
    case CEPH_OSD_OP_TMAPPUT:
    case CEPH_OSD_OP_TMAPUP:
      return true;
    default:
      return false;
    }
  }
}

namespace crimson::osd {

// workaround for clang 19
// when a .cc file includes ops_executer.h but doesn't include the pg.h,
// it seems that clang++-19 can't retrieve the type hierarchy of PG, so
// that the destructor of boost::intrusive_ptr<PG> could not find the hidden
// friend of intrusive_ptr_release.
// Moving the destructor invocation of intrusive_ptr to this file could
// solve this issue.
OpsExecuter::~OpsExecuter()
{
  drop_copy_temp();
}

void OpsExecuter::drop_copy_temp()
{
  if (copy_temp) {
    pg->remove_temp_object(copy_temp->oid, copy_temp->epoch_created);
    copy_temp.reset();
  }
}

OpsExecuter::call_ierrorator::future<> OpsExecuter::do_op_call(OSDOp& osd_op)
{
  std::string cname, mname;
  ceph::bufferlist indata;
  try {
    auto bp = std::begin(osd_op.indata);
    bp.copy(osd_op.op.cls.class_len, cname);
    bp.copy(osd_op.op.cls.method_len, mname);
    bp.copy(osd_op.op.cls.indata_len, indata);
  } catch (buffer::error&) {
    logger().warn("call unable to decode class + method + indata");
    return crimson::ct_error::invarg::make();
  }

  // NOTE: opening a class can actually result in dlopen(), and thus
  // blocking the entire reactor. Thankfully to ClassHandler's cache
  // this is supposed to be extremely infrequent.
  ClassHandler::ClassData* cls;
  int r = ClassHandler::get_instance().open_class(cname, &cls);
  if (r) {
    logger().warn("class {} open got {}", cname, cpp_strerror(r));
    if (r == -ENOENT) {
      return crimson::ct_error::operation_not_supported::make();
    } else if (r == -EPERM) {
      // propagate permission errors
      return crimson::ct_error::permission_denied::make();
    }
    return crimson::ct_error::input_output_error::make();
  }

  ClassHandler::ClassMethod* method = cls->get_method(mname);
  if (!method) {
    logger().warn("call method {}.{} does not exist", cname, mname);
    return crimson::ct_error::operation_not_supported::make();
  }

  const auto flags = method->get_flags();

  if (flags & CLS_METHOD_WR) {
    check_init_op_params(modified_by::user);
  }

  logger().debug("calling method {}.{}, num_read={}, num_write={}",
                 cname, mname, num_read, num_write);
  const auto prev_rd = num_read;
  const auto prev_wr = num_write;
  return interruptor::async(
    [this, method, indata=std::move(indata)]() mutable {
      ceph::bufferlist outdata;
      auto cls_context = reinterpret_cast<cls_method_context_t>(this);
      const auto ret = method->exec(cls_context, indata, outdata);
      return std::make_pair(ret, std::move(outdata));
    }
  ).then_interruptible(
    [this, prev_rd, prev_wr, &osd_op, flags]
    (auto outcome) -> call_errorator::future<> {
      auto& [ret, outdata] = outcome;
      osd_op.rval = ret;

      logger().debug("do_op_call: method returned ret={}, outdata.length()={}"
                     " while num_read={}, num_write={}",
                     ret, outdata.length(), num_read, num_write);
      if (num_read > prev_rd && !(flags & CLS_METHOD_RD)) {
        logger().error("method tried to read object but is not marked RD");
        osd_op.rval = -EIO;
        return crimson::ct_error::input_output_error::make();
      }
      if (num_write > prev_wr && !(flags & CLS_METHOD_WR)) {
        logger().error("method tried to update object but is not marked WR");
        osd_op.rval = -EIO;
        return crimson::ct_error::input_output_error::make();
      }
      // ClientRequest::do_process() leaves the output out of the reply if the
      // request has changed something and RETURNVEC is not set. With
      // RETURNVEC, PG::run_executer() limits its size.
      // please refer cls/cls_hello.cc to details.
      osd_op.op.extent.length = outdata.length();
      osd_op.outdata.claim_append(outdata);
      if (ret < 0) {
        return crimson::stateful_ec{
          std::error_code(-ret, std::generic_category()) };
      } else {
        return seastar::now();
      }
    }
  );
}

static watch_info_t create_watch_info(const OSDOp& osd_op,
                                      const OpsExecuter::ExecutableMessage& msg,
                                      entity_addr_t peer_addr)
{
  using crimson::common::local_conf;
  const uint32_t timeout =
    osd_op.op.watch.timeout == 0 ? local_conf()->osd_client_watch_timeout
                                 : osd_op.op.watch.timeout;
  return {
    osd_op.op.watch.cookie,
    timeout,
    peer_addr
  };
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_watch(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  logger().debug("{}", __func__);
  struct connect_ctx_t {
    ObjectContext::watch_key_t key;
    crimson::net::ConnectionXcoreRef conn;
    watch_info_t info;

    connect_ctx_t(
      const OSDOp& osd_op,
      const ExecutableMessage& msg,
      crimson::net::ConnectionXcoreRef conn)
      : key(osd_op.op.watch.cookie, msg.get_reqid().name),
        conn(conn),
        info(create_watch_info(osd_op, msg, conn->get_peer_addr())) {
    }
  };

  return with_effect_on_obc(
    connect_ctx_t{ osd_op, get_message(), conn },
    [&](auto& ctx) {
      const auto& entity = ctx.key.second;
      auto [it, emplaced] =
        os.oi.watchers.try_emplace(ctx.key, std::move(ctx.info));
      if (emplaced) {
        logger().info("registered new watch {} by {}", it->second, entity);
        txn.nop();
      } else {
        logger().info("found existing watch {} by {}", it->second, entity);
      }
      return seastar::now();
    },
    [](auto&& ctx, ObjectContextRef obc, Ref<PG> pg) {
      assert(pg);
      auto [it, emplaced] = obc->watchers.try_emplace(ctx.key, nullptr);
      if (emplaced) {
        const auto& [cookie, entity] = ctx.key;
        it->second = crimson::osd::Watch::create(
          obc, ctx.info, entity, std::move(pg));
        logger().info("op_effect: added new watcher: {}", ctx.key);
      } else {
        logger().info("op_effect: found existing watcher: {}", ctx.key);
      }
      return it->second->connect(std::move(ctx.conn), true /* will_ping */);
    }
  );
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_reconnect(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  const entity_name_t& entity = get_message().get_reqid().name;
  const auto& cookie = osd_op.op.watch.cookie;
  if (!os.oi.watchers.count(std::make_pair(cookie, entity))) {
    return crimson::ct_error::not_connected::make();
  } else {
    logger().info("found existing watch by {}", entity);
    return do_op_watch_subop_watch(osd_op, os, txn);
  }
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_unwatch(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  logger().info("{}", __func__);

  struct disconnect_ctx_t {
    ObjectContext::watch_key_t key;
    disconnect_ctx_t(const OSDOp& osd_op, const ExecutableMessage& msg)
      : key(osd_op.op.watch.cookie, msg.get_reqid().name) {
    }
  };
  return with_effect_on_obc(disconnect_ctx_t{ osd_op, get_message() },
    [&] (auto& ctx) {
      const auto& entity = ctx.key.second;
      if (auto nh = os.oi.watchers.extract(ctx.key); !nh.empty()) {
        logger().info("removed watch {} by {}", nh.mapped(), entity);
        txn.nop();
      } else {
        logger().info("can't remove: no watch by {}", entity);
      }
      return seastar::now();
    },
    [] (auto&& ctx, ObjectContextRef obc, Ref<PG>) {
      if (auto nh = obc->watchers.extract(ctx.key); !nh.empty()) {
        return seastar::do_with(std::move(nh.mapped()),
                         [ctx](auto&& watcher) {
          logger().info("op_effect: disconnect watcher {}", ctx.key);
          return watcher->remove();
        });
      } else {
        logger().info("op_effect: disconnect failed to find watcher {}", ctx.key);
        return seastar::now();
      }
    });
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_ping(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  const entity_name_t& entity = get_message().get_reqid().name;
  const auto& cookie = osd_op.op.watch.cookie;
  const auto key = std::make_pair(cookie, entity);

  // Note: WATCH with PING doesn't cause may_write() to return true,
  // so if there is nothing else in the transaction, this is going
  // to run do_osd_op_effects, but not write out a log entry */
  if (!os.oi.watchers.count(key)) {
    return crimson::ct_error::not_connected::make();
  }
  auto it = obc->watchers.find(key);
  if (it == std::end(obc->watchers) || !it->second->is_connected()) {
    return crimson::ct_error::timed_out::make();
  }
  logger().info("found existing watch by {}", entity);
  it->second->got_ping(ceph_clock_now());
  return seastar::now();
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  logger().debug("{}", __func__);
  if (!os.exists) {
    return crimson::ct_error::enoent::make();
  }
  switch (osd_op.op.watch.op) {
    case CEPH_OSD_WATCH_OP_WATCH:
      return do_op_watch_subop_watch(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_RECONNECT:
      return do_op_watch_subop_reconnect(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_PING:
      return do_op_watch_subop_ping(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_UNWATCH:
      return do_op_watch_subop_unwatch(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_LEGACY_WATCH:
      logger().warn("ignoring CEPH_OSD_WATCH_OP_LEGACY_WATCH");
      return crimson::ct_error::invarg::make();
  }
  logger().warn("unrecognized WATCH subop: {}", osd_op.op.watch.op);
  return crimson::ct_error::invarg::make();
}

static uint64_t get_next_notify_id(epoch_t e)
{
  // FIXME
  static std::uint64_t next_notify_id = 0;
  return (((uint64_t)e) << 32) | ((uint64_t)(next_notify_id++));
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_notify(
  OSDOp& osd_op,
  const ObjectState& os)
{
  logger().debug("{}, msg epoch: {}", __func__, get_message().get_map_epoch());

  if (!os.exists) {
    return crimson::ct_error::enoent::make();
  }
  struct notify_ctx_t {
    crimson::net::ConnectionXcoreRef conn;
    notify_info_t ninfo;
    const uint64_t client_gid;
    const epoch_t epoch;

    notify_ctx_t(const ExecutableMessage& msg,
                 crimson::net::ConnectionXcoreRef conn)
      : conn(conn),
        client_gid(msg.get_reqid().name.num()),
        epoch(msg.get_map_epoch()) {
    }
  };
  return with_effect_on_obc(
    notify_ctx_t{ get_message(), conn },
    [&](auto& ctx) {
      try {
        auto bp = osd_op.indata.cbegin();
        uint32_t ver; // obsolete
        ceph::decode(ver, bp);
        ceph::decode(ctx.ninfo.timeout, bp);
        ceph::decode(ctx.ninfo.bl, bp);
      } catch (const buffer::error&) {
        ctx.ninfo.timeout = 0;
      }
      if (!ctx.ninfo.timeout) {
        using crimson::common::local_conf;
        ctx.ninfo.timeout = local_conf()->osd_default_notify_timeout;
      }
      ctx.ninfo.notify_id = get_next_notify_id(ctx.epoch);
      ctx.ninfo.cookie = osd_op.op.notify.cookie;
      // return our unique notify id to the client
      ceph::encode(ctx.ninfo.notify_id, osd_op.outdata);
      return seastar::now();
    },
    [](auto&& ctx, ObjectContextRef obc, Ref<PG>) {
      auto alive_watchers = obc->watchers | boost::adaptors::map_values
        | boost::adaptors::filtered(
          [] (const auto& w) {
            // FIXME: filter as for the `is_ping` in `Watch::start_notify`
            return w->is_alive();
          });
      return crimson::osd::Notify::create_n_propagate(
        std::begin(alive_watchers),
        std::end(alive_watchers),
        std::move(ctx.conn),
        ctx.ninfo,
        ctx.client_gid,
        obc->obs.oi.user_version);
    }
  );
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_list_watchers(
  OSDOp& osd_op,
  const ObjectState& os)
{
  logger().debug("{}", __func__);

  obj_list_watch_response_t response;
  for (const auto& [key, info] : os.oi.watchers) {
    logger().debug("{}: key cookie={}, entity={}",
                   __func__, key.first, key.second);
    assert(key.first == info.cookie);
    assert(key.second.is_client());
    response.entries.emplace_back(watch_item_t{
      key.second, info.cookie, info.timeout_seconds, info.addr});
  }
  response.encode(osd_op.outdata, get_message().get_features());
  return watch_ierrorator::now();
}

OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_notify_ack(
  OSDOp& osd_op,
  const ObjectState& os)
{
  logger().debug("{}", __func__);

  struct notifyack_ctx_t {
    const entity_name_t entity;
    uint64_t watch_cookie;
    uint64_t notify_id;
    ceph::bufferlist reply_bl;

    notifyack_ctx_t(const ExecutableMessage& msg)
      : entity(msg.get_reqid().name) {
    }
  };
  return with_effect_on_obc(notifyack_ctx_t{ get_message() },
    [&] (auto& ctx) -> watch_errorator::future<> {
      try {
        auto bp = osd_op.indata.cbegin();
        ceph::decode(ctx.notify_id, bp);
        ceph::decode(ctx.watch_cookie, bp);
        if (!bp.end()) {
          ceph::decode(ctx.reply_bl, bp);
        }
      } catch (const buffer::error&) {
        // here we behave differently than ceph-osd. For historical reasons,
        // it falls back to using `osd_op.op.watch.cookie` as `ctx.notify_id`.
        // crimson just returns EINVAL if the data cannot be decoded.
        return crimson::ct_error::invarg::make();
      }
      return watch_errorator::now();
    },
    [] (auto&& ctx, ObjectContextRef obc, Ref<PG>) {
      logger().info("notify_ack watch_cookie={}, notify_id={}",
                    ctx.watch_cookie, ctx.notify_id);
      return seastar::do_for_each(obc->watchers,
        [ctx=std::move(ctx)] (auto& kv) {
          const auto& [key, watchp] = kv;
          static_assert(
            std::is_same_v<std::decay_t<decltype(watchp)>,
                           seastar::shared_ptr<crimson::osd::Watch>>);
          auto& [cookie, entity] = key;
          if (ctx.entity != entity) {
            logger().debug("skipping watch {}; entity name {} != {}",
                           key, entity, ctx.entity);
            return seastar::now();
          }
          if (ctx.watch_cookie != cookie) {
            logger().debug("skipping watch {}; cookie {} != {}",
                           key, ctx.watch_cookie, cookie);
            return seastar::now();
          }
          logger().info("acking notify on watch {}", key);
          return watchp->notify_ack(ctx.notify_id, ctx.reply_bl);
        });
  });
}

// Defined here because there is a circular dependency between OpsExecuter and PG
template <class Func>
auto OpsExecuter::do_const_op(Func&& f) {
  // TODO: pass backend as read-only
  return std::forward<Func>(f)(pg->get_backend(), std::as_const(obc->obs));
}

template <class Func>
auto OpsExecuter::do_read_attr_cache(Func&& f) {
  ++num_read;
  // TODO: pass backend as read-only
  return std::invoke(
    std::forward<Func>(f),
    pg->get_backend(),
    std::as_const(obc->attr_cache),
    obc->obs.oi.soid,
    initial_obs_exists);
}

// Defined here because there is a circular dependency between OpsExecuter and PG
template <class Func>
auto OpsExecuter::do_write_op(Func&& f, OpsExecuter::modified_by m) {
  ++num_write;
  check_init_op_params(m);
  return std::forward<Func>(f)(pg->get_backend(), obc->obs, txn);
}
OpsExecuter::call_errorator::future<> OpsExecuter::do_assert_ver(
  OSDOp& osd_op,
  const ObjectState& os)
{
  if (!osd_op.op.assert_ver.ver) {
    return crimson::ct_error::invarg::make();
  } else if (osd_op.op.assert_ver.ver < os.oi.user_version) {
    return crimson::ct_error::erange::make();
  } else if (osd_op.op.assert_ver.ver > os.oi.user_version) {
    return crimson::ct_error::value_too_large::make();
  }
  return seastar::now();
}

OpsExecuter::list_snaps_iertr::future<> OpsExecuter::do_list_snaps(
  OSDOp& osd_op,
  const ObjectState& os,
  const SnapSet& ss)
{
  if (msg->get_snapid() != CEPH_SNAPDIR) {
    logger().debug("LIST_SNAPS with incorrect context");
    return crimson::ct_error::invarg::make();
  }

  obj_list_snap_response_t resp;
  resp.clones.reserve(ss.clones.size() + 1);
  for (auto &clone: ss.clones) {
    clone_info ci;
    ci.cloneid = clone;

    {
      auto p = ss.clone_snaps.find(clone);
      if (p == ss.clone_snaps.end()) {
	logger().error(
	  "OpsExecuter::do_list_snaps: {} has inconsistent "
	  "clone_snaps, missing clone {}",
	  os.oi.soid,
	  clone);
	return crimson::ct_error::invarg::make();
      }
      ci.snaps.reserve(p->second.size());
      ci.snaps.insert(ci.snaps.end(), p->second.rbegin(), p->second.rend());
    }

    {
      auto p = ss.clone_overlap.find(clone);
      if (p == ss.clone_overlap.end()) {
	logger().error(
	  "OpsExecuter::do_list_snaps: {} has inconsistent "
	  "clone_overlap, missing clone {}",
	  os.oi.soid,
	  clone);
	return crimson::ct_error::invarg::make();
      }
      ci.overlap.reserve(p->second.num_intervals());
      ci.overlap.insert(ci.overlap.end(), p->second.begin(), p->second.end());
    }

    {
      auto p = ss.clone_size.find(clone);
      if (p == ss.clone_size.end()) {
	logger().error(
	  "OpsExecuter::do_list_snaps: {} has inconsistent "
	  "clone_size, missing clone {}",
	  os.oi.soid,
	  clone);
	return crimson::ct_error::invarg::make();
      }
      ci.size = p->second;
    }
    resp.clones.push_back(std::move(ci));
  }

  if (!os.oi.is_whiteout()) {
    clone_info ci;
    ci.cloneid = CEPH_NOSNAP;
    ci.size = os.oi.size;
    resp.clones.push_back(std::move(ci));
  }
  resp.seq = ss.seq;
  logger().debug(
    "OpsExecuter::do_list_snaps: {}, resp.clones.size(): {}",
    os.oi.soid,
    resp.clones.size());
  resp.encode(osd_op.outdata);
  return read_ierrorator::now();
}

OpsExecuter::copy_get_iertr::future<> OpsExecuter::do_copy_get(
  OSDOp& osd_op)
{
  // the source side of a copy_from: see PrimaryLogPG::do_copy_get()
  object_copy_data_t reply;
  uint64_t max_len = 0;
  bool decoded = false;
  try {
    auto p = osd_op.indata.cbegin();
    decode(reply.cursor, p);
    decode(max_len, p);
    decoded = true;
  } catch (const ceph::buffer::error&) {
    logger().warn("do_copy_get: cannot decode the cursor");
  }
  if (!decoded) {
    co_await copy_get_iertr::future<>(crimson::ct_error::invarg::make());
  }
  co_await read_copy_chunk(obc, max_len, osd_op.op.flags, reply);
  encode(reply, osd_op.outdata, get_message().get_features());
}

OpsExecuter::copy_get_iertr::future<> OpsExecuter::read_copy_chunk(
  ObjectContextRef src,
  uint64_t max_len,
  uint32_t flags,
  object_copy_data_t& reply)
{
  const object_info_t& oi = src->obs.oi;
  co_await pg->get_backend().copy_get(
    src->obs, src->attr_cache, max_len, flags, reply);

  reply.size = oi.size;
  reply.mtime = oi.mtime;
  ceph_assert(src->ssc);
  if (oi.soid.is_snap()) {
    const auto& clone_snaps = src->ssc->snapset.clone_snaps;
    if (auto p = clone_snaps.find(oi.soid.snap); p != clone_snaps.end()) {
      reply.snaps = p->second;
    } else {
      logger().error("read_copy_chunk: {} is not in snapset {}",
		     oi.soid, src->ssc->snapset);
      co_await copy_get_iertr::future<>(
	crimson::ct_error::input_output_error::make());
    }
  } else {
    reply.snap_seq = src->ssc->snapset.seq;
  }
  if (oi.is_data_digest()) {
    reply.flags |= object_copy_data_t::FLAG_DATA_DIGEST;
    reply.data_digest = oi.data_digest;
  }
  if (oi.is_omap_digest()) {
    reply.flags |= object_copy_data_t::FLAG_OMAP_DIGEST;
    reply.omap_digest = oi.omap_digest;
  }
  reply.truncate_seq = oi.truncate_seq;
  reply.truncate_size = oi.truncate_size;
  reply.watchers = oi.watchers;
  if (reply.cursor.is_complete()) {
    // The target puts them in its log, so that a request that the source
    // has executed is not executed again there.
    pg->get_log().get_log().get_object_reqids(
      oi.soid, 10, &reply.reqids, &reply.reqid_return_codes);
  }
  logger().debug(
    "read_copy_chunk: {} size={} data={} omap={} attrs={} offset={} complete={}",
    oi.soid, reply.size, reply.data.length(), reply.omap_data.length(),
    reply.attrs.size(), reply.cursor.data_offset, reply.cursor.is_complete());
}

std::optional<OpsExecuter::copy_source_t>
OpsExecuter::decode_copy_source(const OSDOp& osd_op)
{
  const ceph_osd_op& op = osd_op.op;
  copy_source_t source;
  source.snapid = uint64_t(op.copy_from.snapid);
  try {
    auto p = osd_op.indata.cbegin();
    decode(source.oid, p);
    decode(source.oloc, p);
    if (op.op == CEPH_OSD_OP_COPY_FROM2 &&
	(op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ)) {
      uint32_t truncate_seq;
      uint64_t truncate_size;
      decode(truncate_seq, p);
      decode(truncate_size, p);
      source.truncate.emplace(truncate_seq, truncate_size);
    }
  } catch (const ceph::buffer::error&) {
    return std::nullopt;
  }
  return source;
}

ObjectContextLoader::load_obc_iertr::future<> OpsExecuter::read_own_clone(
  ObjectContextRef src,
  uint64_t max_len,
  uint32_t flags,
  version_t& user_version,
  object_copy_data_t& chunk,
  int& result)
{
  const size_t num_earlier_writes = num_write - 1;
  if (src == obc && num_earlier_writes > 0) {
    // The state is no longer that of the object in the store.
    result = -EINVAL;
    co_return;
  }
  // as do_assert_ver() for a source that is read with a request
  if (const version_t v = src->obs.oi.user_version; !user_version) {
    user_version = v;
  } else if (user_version != v) {
    result = user_version < v ? -ERANGE : -EOVERFLOW;
    co_return;
  }
  result = co_await read_copy_chunk(
    std::move(src), max_len, flags, chunk
  ).si_then([]() -> int {
    return 0;
  }).handle_error_interruptible(
    copy_get_ertr::all_same_way([](const auto &code) -> int {
      return -code.value();
    })
  );
}

OpsExecuter::interruptible_future<int> OpsExecuter::read_copy_source(
  const copy_source_t& source,
  const hobject_t& hoid,
  bool own_clone,
  const ceph_osd_op& op,
  uint64_t max_len,
  version_t& user_version,
  object_copy_data_t& chunk)
{
  const uint32_t op_flags = op.copy_from.src_fadvise_flags;
  if (own_clone) {
    // A request would wait for the lock of the head, which we hold.
    const auto resolved = resolve_oid(obc->get_head_ss(), hoid);
    if (!resolved) {
      co_return -ENOENT;
    }
    int result = 0;
    // the head if it has not changed since the snap
    auto read = resolved->is_head() ?
      read_own_clone(obc, max_len, op_flags, user_version, chunk, result) :
      pg->obc_loader.with_clone_obc_only<RWState::RWREAD>(
	obc, *resolved,
	[this, max_len, op_flags, &user_version, &chunk, &result](
	  ObjectContextRef, ObjectContextRef src) {
	  return read_own_clone(
	    std::move(src), max_len, op_flags, user_version, chunk, result);
	}, false);
    const int load_err = co_await std::move(read).si_then([]() -> int {
      return 0;
    }).handle_error_interruptible(
      ObjectContextLoader::load_obc_ertr::all_same_way(
	[](const auto &code) -> int {
	  return -code.value();
	})
    );
    co_return load_err ? load_err : result;
  }

  std::vector<OSDOp> ops(user_version ? 2 : 1);
  if (user_version) {
    // Fails if the source has changed since the previous chunk, or since
    // the client has seen it.
    ops.front().op.op = CEPH_OSD_OP_ASSERT_VER;
    ops.front().op.assert_ver.ver = user_version;
  }
  ops.back().op.op = CEPH_OSD_OP_COPY_GET;
  ops.back().op.flags = op_flags;
  encode(chunk.cursor, ops.back().indata);
  encode(max_len, ops.back().indata);

  // The other flags are for cache tiers, which we do not have.
  const uint32_t read_flags =
    (op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_RWORDERED) ?
    CEPH_OSD_FLAG_RWORDERED : 0;

  auto reply = co_await interruptor::make_interruptible(
    pg->get_shard_services().get_objecter().read(
      pg->get_pgid(), source.oid, source.oloc, source.snapid,
      std::move(ops), read_flags));
  if (reply.result < 0) {
    co_return reply.result;
  }
  bool decoded = false;
  if (!reply.ops.empty()) {
    try {
      auto p = reply.ops.back().outdata.cbegin();
      decode(chunk, p);
      decoded = true;
    } catch (const ceph::buffer::error&) {
    }
  }
  if (!decoded) {
    logger().error("read_copy_source: cannot decode the reply for {}", hoid);
    co_return -EIO;
  }
  if (!user_version) {
    user_version = reply.user_version;
  }
  co_return 0;
}

OpsExecuter::interruptible_future<int> OpsExecuter::copy_from(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  // see PrimaryLogPG::do_osd_ops(), start_copy(), process_copy_chunk() and
  // finish_copyfrom()
  LOG_PREFIX(OpsExecuter::copy_from);
  using crimson::common::local_conf;
  const ceph_osd_op& op = osd_op.op;
  if (op.op == CEPH_OSD_OP_COPY_FROM2 &&
      (op.copy_from.flags2 & ~CEPH_OSD_COPY_FROM_FLAGS)) {
    DEBUGDPP("invalid flags", *pg);
    co_return -EINVAL;
  }
  if ((op.copy_from.flags | op.copy_from.flags2) &
      (CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION |
       CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION_HAS_RES |
       CEPH_OSD_COPY_FROM_FLAG2_POOL_MIGRATION_HAS_CLONES)) {
    DEBUGDPP("pool migration is not supported", *pg);
    co_return -EOPNOTSUPP;
  }
  const auto source = decode_copy_source(osd_op);
  if (!source) {
    DEBUGDPP("cannot decode the source", *pg);
    co_return -EINVAL;
  }

  const hobject_t soid = os.oi.soid;
  pg_t raw_pg;
  if (pg->get_osdmap()->object_locator_to_pg(
	source->oid, source->oloc, raw_pg) < 0) {
    DEBUGDPP("no pool {}", *pg, source->oloc.pool);
    co_return -ENOENT;
  }
  const hobject_t src{
    source->oid, source->oloc.key, source->snapid, raw_pg.ps(),
    raw_pg.pool(), source->oloc.nspace};
  const bool own_clone = src.get_head() == soid.get_head();
  if (own_clone && !src.is_snap()) {
    DEBUGDPP("copy from self is invalid", *pg);
    co_return -EINVAL;
  }

  const pg_pool_t& pool = pg->get_pgpool().info;
  // an EC pool wants all chunks but the last one to be full stripes
  uint64_t max_len = std::max<uint64_t>(
    local_conf()->osd_copyfrom_max_chunk, 1);
  if (const uint64_t align = pool.required_alignment();
      align && max_len % align) {
    max_len += align - max_len % align;
  }

  auto& backend = pg->get_backend();
  version_t user_version = op.copy_from.src_version;
  DEBUGDPP("{} from {} uv{} max_len {}",
	   *pg, soid, src, user_version, max_len);

  object_copy_cursor_t written; // what the temp object has
  object_copy_data_t chunk;
  std::map<std::string, ceph::bufferlist, std::less<>> attrs;
  uint32_t data_digest = -1;
  uint32_t omap_digest = -1;
  bool has_omap = false;
  while (true) {
    chunk = object_copy_data_t{};
    chunk.cursor = written;
    const int read_err = co_await read_copy_source(
      *source, src, own_clone, op, max_len, user_version, chunk);
    if (read_err < 0) {
      DEBUGDPP("{} from {} uv{}: error {}",
	       *pg, soid, src, user_version, read_err);
      co_return read_err;
    }
    // The data is written at the offset of the previous cursor.
    if (chunk.cursor.data_offset !=
	  written.data_offset + chunk.data.length() ||
	(chunk.cursor.data_complete ?
	 chunk.cursor.data_offset != chunk.size :
	 chunk.data.length() != max_len)) {
      ERRORDPP("{} from {}: got {} bytes at {}, up to {} of {}",
	       *pg, soid, src, chunk.data.length(), written.data_offset,
	       chunk.cursor.data_offset, chunk.size);
      co_return -EIO;
    }
    if (chunk.omap_header.length() || chunk.omap_data.length()) {
      has_omap = true;
      if (!pool.supports_omap()) {
	DEBUGDPP("{} from {}: no omap in this pool", *pg, soid, src);
	co_return -EOPNOTSUPP;
      }
    }
    const int limits_err = co_await interruptor::make_interruptible(
      backend.check_copied_limits(chunk));
    if (limits_err < 0) {
      INFODPP("{} from {}: too large for the store: {}",
	      *pg, soid, src, limits_err);
      co_return limits_err;
    }

    data_digest = chunk.data.crc32c(data_digest);
    omap_digest = chunk.omap_header.crc32c(omap_digest);
    if (chunk.omap_data.length()) {
      // without the number of entries
      ceph::bufferlist entries;
      entries.substr_of(chunk.omap_data, 4, chunk.omap_data.length() - 4);
      omap_digest = entries.crc32c(omap_digest);
    }
    for (auto& [name, val] : chunk.attrs) {
      attrs["_" + name] = std::move(val);
    }
    if (chunk.cursor.is_complete()) {
      break;
    }

    // Write out what we have so far, to not keep all of it in memory.
    osd_op_params_t temp_params;
    if (written.is_initial()) {
      if (copy_temp) {
	// The replicas can be told of one temp object only.
	INFODPP("{} from {}: a second large copy_from in one request",
		*pg, soid, src);
	co_return -EOPNOTSUPP;
      }
      copy_temp = copy_temp_t{
	soid.make_temp_hobject(fmt::format(
	  "temp_copyfrom_{}_{}_{}",
	  pg->get_pgid(),
	  pg->get_interval_start_epoch(),
	  pg->get_shard_services().get_tid())),
	pg->get_osdmap_epoch()};
      temp_params.new_temp_oid = copy_temp->oid;
    }
    ceph::os::Transaction temp_txn(pg->min_peer_features());
    backend.write_copied_chunk(
      copy_temp->oid, written, chunk, op.flags, temp_txn);
    ObjectContextRef temp_obc = new ObjectContext(copy_temp->oid);
    temp_obc->obs.exists = true;
    co_await pg->submit_temp_transaction(
      std::move(temp_obc), std::move(temp_params), std::move(temp_txn));
    written = chunk.cursor;
    DEBUGDPP("{} from {}: at {} of {}",
	     *pg, soid, src, written.data_offset, chunk.size);
  }

  const bool has_data_digest =
    chunk.flags & object_copy_data_t::FLAG_DATA_DIGEST;
  const bool has_omap_digest =
    chunk.flags & object_copy_data_t::FLAG_OMAP_DIGEST;
  if (has_data_digest && data_digest != chunk.data_digest) {
    pg->get_clog_error() << fmt::format(
      "{} copy from {} to {} data digest {:#x} != source {:#x}",
      pg->get_pgid(), src, soid, data_digest, chunk.data_digest);
    co_return -EIO;
  }
  if (has_omap_digest && omap_digest != chunk.omap_digest) {
    pg->get_clog_error() << fmt::format(
      "{} copy from {} to {} omap digest {:#x} != source {:#x}",
      pg->get_pgid(), src, soid, omap_digest, chunk.omap_digest);
    co_return -EIO;
  }
  if (local_conf()->osd_debug_inject_copyfrom_error) {
    ERRORDPP("{} from {}: injecting a failure", *pg, soid, src);
    co_return -EIO;
  }

  // Nothing fails from here on.
  const coll_t& cid = pg->get_collection_ref()->get_cid();
  object_info_t& oi = os.oi;
  const uint64_t old_size = oi.size;
  if (os.exists) {
    txn.remove(cid, ghobject_t{soid});
    // also if the source has no omap: that of the target is gone
    osd_op_params->clean_regions.mark_omap_dirty();
  } else {
    os.exists = true;
    delta_stats.num_objects++;
  }
  if (written.is_initial()) {
    backend.write_copied_chunk(soid, written, chunk, op.flags, txn);
  } else {
    backend.write_copied_chunk(copy_temp->oid, written, chunk, op.flags, txn);
    txn.collection_move_rename(
      cid, ghobject_t{copy_temp->oid}, cid, ghobject_t{soid});
    osd_op_params->discard_temp_oid = copy_temp->oid;
  }
  data_not_in_txn = !written.is_initial();
  if (!attrs.empty()) {
    txn.setattrs(cid, ghobject_t{soid}, attrs);
  }

  oi.user_version = user_version;
  if (has_data_digest) {
    oi.set_data_digest(data_digest);
  } else {
    oi.clear_data_digest();
  }
  if (has_omap_digest) {
    oi.set_omap_digest(omap_digest);
  } else {
    oi.clear_omap_digest();
  }
  if (source->truncate) {
    std::tie(oi.truncate_seq, oi.truncate_size) = *source->truncate;
  } else {
    oi.truncate_seq = chunk.truncate_seq;
    oi.truncate_size = chunk.truncate_size;
  }
  oi.mtime = chunk.mtime;
  osd_op_params->mtime = utime_t();
  extra_reqids = std::move(chunk.reqids);
  extra_reqid_return_codes = std::move(chunk.reqid_return_codes);
  if (oi.is_whiteout()) {
    oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts--;
  }
  if (oi.is_omap()) {
    oi.clear_flag(object_info_t::FLAG_OMAP);
    delta_stats.num_objects_omap--;
  }
  if (has_omap) {
    oi.set_flag(object_info_t::FLAG_OMAP);
    delta_stats.num_objects_omap++;
    osd_op_params->clean_regions.mark_omap_dirty();
  }
  if (old_size > 0) {
    interval_set<uint64_t> old_data;
    old_data.insert(0, old_size);
    osd_op_params->modified_ranges.union_of(old_data);
  }
  oi.size = chunk.size;
  osd_op_params->clean_regions.mark_data_region_dirty(
    0, std::max<uint64_t>(old_size, oi.size));
  delta_stats.num_bytes += oi.size;
  delta_stats.num_bytes -= old_size;
  delta_stats.num_wr++;
  delta_stats.num_wr_kb += shift_round_up(oi.size, 10);
  pg->get_perf_logger().inc(l_osd_copyfrom);
  DEBUGDPP("{} from {} uv{}: size {}, was {}",
	   *pg, soid, src, user_version, oi.size, old_size);
  co_return 0;
}

OpsExecuter::call_ierrorator::future<> OpsExecuter::do_copy_from(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  const bool had_temp = copy_temp.has_value();
  const int r = co_await copy_from(osd_op, os, txn);
  if (r < 0) {
    if (!had_temp) {
      drop_copy_temp();
    }
    co_await call_ierrorator::future<>(crimson::stateful_ec{
      std::error_code(-r, std::generic_category())});
  }
}

OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::execute_op(OSDOp& osd_op)
{
  return do_execute_op(osd_op).handle_error_interruptible(
    osd_op_errorator::all_same_way([&osd_op](auto e, auto&& e_raw)
      -> OpsExecuter::osd_op_errorator::future<> {
        // All ops except for CMPEXT should have rval set to -e.value(),
        // CMPEXT sets rval itself and shouldn't be overridden.
        if (e.value() != ct_error::cmp_fail_error_value) {
          osd_op.rval = -e.value();
        }
        if ((osd_op.op.flags & CEPH_OSD_OP_FLAG_FAILOK) &&
	  e.value() != EAGAIN && e.value() != EINPROGRESS) {
          return osd_op_errorator::now();
        } else {
          return std::move(e_raw);
	}
      }));
}

OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::do_execute_op_remote_full_checked(OSDOp& osd_op)
{
  // This reactor does not host the SeaStore shard. Asking it locally hits
  // an inactive shard and aborts in get_sharded_store(). Query the reactor
  // that owns the PG's data, then continue on this reactor.
  if (co_await interruptor::make_interruptible(pg->is_store_full())) {
    logger().debug(
      "handling op {} on object {}: store full, returning EAGAIN",
      ceph_osd_op_name(osd_op.op.op),
      get_target());
    co_await interruptible_errorated_future<osd_op_errorator>(
      crimson::ct_error::eagain::make());
    co_return;
  }
  co_await do_execute_op_body(osd_op);
}

OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::do_execute_op(OSDOp& osd_op)
{
  // TODO: dispatch via call table?
  // TODO: we might want to find a way to unify both input and output
  // of each op.
  logger().debug(
    "handling op {} on object {}",
    ceph_osd_op_name(osd_op.op.op),
    get_target());
  // alter a -1 truncate to a 0 truncate, taken from
  // PrimaryLogPG::do_osd_ops(). cephfs sends truncate_seq 1 and
  // truncate_size -1 for a file that was never truncated.
  if (ceph_osd_op& op = osd_op.op;
      ceph_osd_op_uses_extent(op.op) &&
      op.extent.truncate_seq == 1 &&
      op.extent.truncate_size == (-1ULL)) {
    op.extent.truncate_size = 0;
    op.extent.truncate_seq = 0;
  }
  // A change of a part of a stripe needs the rest of the stripe for the
  // parity. After a large copy_from or a rollback the backend can neither find
  // it in the transaction nor read it from the target.
  if (data_not_in_txn && pg->get_pgpool().info.is_erasure() &&
      op_modifies_data(osd_op.op.op)) {
    logger().info(
      "{} of {} after a large copy_from or a rollback in one request",
      ceph_osd_op_name(osd_op.op.op),
      get_target());
    return crimson::ct_error::operation_not_supported::make();
  }
  // Best-effort capacity gate (failsafe): drop data-allocating ops before a
  // transaction is created if the store that will receive the write is full.
  // This is Crimson's analog to classic's osd_failsafe_full_ratio check
  // (PrimaryLogPG::do_op()), preventing allocator exhaustion assert aborts
  // when the store fills before the monitor's pool FLAG_FULL has propagated.
  // We reply -EAGAIN so the client resends, matching both classic's silent
  // drop and Crimson's own mon-driven full path (PG::run_executer, pg.cc).
  //
  // When crimson has more reactors than seastore shards, the PG runs on an
  // alien reactor whose local store shard is inactive. Fullness lives on the
  // owning reactor; resident_store_full() is nullopt in that case.
  if (op_may_allocate(osd_op.op.op) &&
      !get_message().has_flag(CEPH_OSD_FLAG_FULL_TRY)) {
    if (auto full = pg->resident_store_full()) {
      if (*full) {
        logger().debug(
          "handling op {} on object {}: store full, returning EAGAIN",
          ceph_osd_op_name(osd_op.op.op),
          get_target());
        return crimson::ct_error::eagain::make();
      }
    } else {
      return do_execute_op_remote_full_checked(osd_op);
    }
  }
  return do_execute_op_body(osd_op);
}

bool OpsExecuter::may_write_at(uint64_t offset) const
{
  const auto& pool = pg->get_pgpool().info;
  // the size is 0 if there is no object
  return !pool.requires_aligned_append() ||
    (offset == obc->obs.oi.size && offset % pool.required_alignment() == 0);
}

OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::do_execute_op_body(OSDOp& osd_op)
{
  switch (const ceph_osd_op& op = osd_op.op; op.op) {

  case CEPH_OSD_OP_SYNC_READ:
    [[fallthrough]];
  case CEPH_OSD_OP_READ:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.read(os, initial_obs_stored, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_SPARSE_READ:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.sparse_read(os, initial_obs_stored, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_CHECKSUM:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.checksum(os, initial_obs_stored.size, osd_op);
    });
  case CEPH_OSD_OP_CMPEXT:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.cmp_ext(os, initial_obs_stored.size, osd_op);
    });
  case CEPH_OSD_OP_GETXATTR:
    return do_read_attr_cache([this, &osd_op](auto& backend,
					      const auto& attr_cache,
					      const auto& soid,
					      bool exists) {
      return backend.getxattr(soid, exists, attr_cache, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_GETXATTRS:
    return do_read_attr_cache([this, &osd_op](auto& backend,
					      const auto& attr_cache,
					      const auto& soid,
					      bool exists) {
      return backend.get_xattrs(soid, exists, attr_cache, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_CMPXATTR:
    return do_read_attr_cache([this, &osd_op](auto& backend,
					      const auto& attr_cache,
					      const auto& soid,
					      bool exists) {
      return backend.cmp_xattr(soid, exists, attr_cache, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_RMXATTR:
    return do_write_op([&osd_op](auto& backend, auto& os, auto& txn) {
      return backend.rm_xattr(os, osd_op, txn);
    });
  case CEPH_OSD_OP_CREATE:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.create(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_WRITE:
    if (!may_write_at(op.extent.offset)) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.write(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_WRITESAME:
    // without a length it does nothing
    if (op.writesame.length && !may_write_at(op.writesame.offset)) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.write_same(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_WRITEFULL:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.writefull(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_ROLLBACK:
    return do_write_op([this, &head=obc, &osd_op](
      auto& backend, auto& os, auto& txn) {
      ceph_assert(obc->ssc);
      const auto num_ops = txn.get_num_ops();
      return backend.rollback(os, obc->ssc->snapset,
			      osd_op, txn, *osd_op_params, delta_stats,
                              head, pg->obc_loader, snapc, rollback_to
      ).safe_then_interruptible([this, &os, &txn, num_ops] {
	// it does nothing if the snapshot has the head
	if (txn.get_num_ops() != num_ops) {
	  data_not_in_txn = os.exists && !os.oi.is_whiteout();
	}
	return PGBackend::rollback_iertr::now();
      });
    });
  case CEPH_OSD_OP_APPEND:
    if (!may_write_at(obc->obs.oi.size)) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.append(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_TRIMTRUNC:
    // a trimtrunc is a truncate to truncate_size, taken from
    // PrimaryLogPG::do_osd_ops(). the mds sends it for every object of a
    // file it truncates (Filer::truncate()).
    osd_op.op.extent.offset = osd_op.op.extent.truncate_size;
    [[fallthrough]];
  case CEPH_OSD_OP_TRUNCATE:
    if (pg->get_pgpool().info.requires_aligned_append()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // FIXME: rework needed. Move this out to do_write_op(), introduce
      // do_write_op_no_user_modify()...
      return backend.truncate(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_ZERO:
    // behind the end of an object it does nothing
    if (pg->get_pgpool().info.requires_aligned_append() &&
	(!obc->obs.exists || op.extent.offset < obc->obs.oi.size)) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.zero(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_SETALLOCHINT:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.set_allochint(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_SETXATTR:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.setxattr(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_DELETE:
  {
    bool whiteout = false;
    if (should_whiteout(obc->ssc->snapset, snapc)) {  // existing obj is old
      logger().debug("{} has or will have clones, will whiteout {}",
                     __func__, obc->obs.oi.soid);
      whiteout = true;
    }
    return do_write_op([this, whiteout](
      auto& backend, auto& os, auto& txn) {
      struct emptyctx_t {};
      return with_effect_on_obc(
	emptyctx_t{},
	[&](auto &ctx) {
	  int num_bytes = 0;
	  // Calculate num_bytes to be removed
	  if (obc->obs.oi.soid.is_snap()) {
	    ceph_assert(obc->ssc->snapset.clone_overlap.count(
			  obc->obs.oi.soid.snap));
	    num_bytes = obc->ssc->snapset.get_clone_bytes(
	      obc->obs.oi.soid.snap);
	  } else {
	    num_bytes = obc->obs.oi.size;
	  }
	  // what follows makes a new object
	  data_not_in_txn = false;
	  return backend.remove(os, txn, *osd_op_params,
				delta_stats, whiteout, num_bytes);
	},
	[](auto &&ctx, ObjectContextRef obc, Ref<PG>) {
	  return seastar::do_for_each(
	    obc->watchers,
	    [](auto &p) { return p.second->remove(); }
	  ).then([obc] {
	    obc->watchers.clear();
	    return seastar::now();
	  });
	});
    });
  }
  case CEPH_OSD_OP_CALL:
    return this->do_op_call(osd_op);
  case CEPH_OSD_OP_STAT:
    // note: stat does not require RD
    return do_const_op([this, &osd_op] (/* const */auto& backend, const auto& os) {
      return backend.stat(os, osd_op, delta_stats);
    });

  case CEPH_OSD_OP_TMAPPUT:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.tmapput(os, osd_op, txn, delta_stats, *osd_op_params);
    });
  case CEPH_OSD_OP_TMAPUP:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto &txn) {
      return backend.tmapup(
	os, initial_obs_stored.size, osd_op, txn, delta_stats, *osd_op_params);
    });
  case CEPH_OSD_OP_TMAPGET:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.tmapget(os, initial_obs_stored.size, osd_op, delta_stats);
    });

  // OMAP
  case CEPH_OSD_OP_OMAPGETKEYS:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.omap_get_keys(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPGETVALS:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.omap_get_vals(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAP_CMP:
    return  do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.omap_cmp(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPGETHEADER:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.omap_get_header(
	os, std::as_const(obc->omap_header), osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPGETVALSBYKEYS:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      return backend.omap_get_vals_by_keys(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPSETVALS:
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.omap_set_vals(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_OMAPSETHEADER:
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.omap_set_header(os, osd_op, txn, *osd_op_params,
        delta_stats);
    });
  case CEPH_OSD_OP_OMAPRMKEYRANGE:
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.omap_remove_range(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_OMAPRMKEYS:
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([&osd_op, this](auto& backend, auto& os, auto& txn) {
      return backend.omap_remove_key(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_OMAPCLEAR:
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return backend.omap_clear(os, osd_op, txn, *osd_op_params, delta_stats);
    });

  // watch/notify
  case CEPH_OSD_OP_WATCH:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      return do_op_watch(osd_op, os, txn);
    }, modified_by::sys);
  case CEPH_OSD_OP_LIST_WATCHERS:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      return do_op_list_watchers(osd_op, os);
    });
  case CEPH_OSD_OP_NOTIFY:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      return do_op_notify(osd_op, os);
    });
  case CEPH_OSD_OP_NOTIFY_ACK:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      return do_op_notify_ack(osd_op, os);
    });
  case CEPH_OSD_OP_ASSERT_VER:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      return do_assert_ver(osd_op, os);
    });
  case CEPH_OSD_OP_LIST_SNAPS:
    return do_snapset_op([this, &osd_op](const auto &os, const auto &ss) {
      return do_list_snaps(osd_op, os, ss);
    });
  case CEPH_OSD_OP_COPY_GET:
    return do_read_op([this, &osd_op](auto&, const auto&) {
      return do_copy_get(osd_op);
    });
  case CEPH_OSD_OP_COPY_FROM:
    [[fallthrough]];
  case CEPH_OSD_OP_COPY_FROM2:
    // sys: the target gets the user_version of the source
    return do_write_op([this, &osd_op](auto&, auto& os, auto& txn) {
      return do_copy_from(osd_op, os, txn);
    }, modified_by::sys);

  default:
    logger().warn("unknown op {}", ceph_osd_op_name(op.op));
    return crimson::ct_error::operation_not_supported::make();
  }
}

OpsExecuter::interruptible_future<int> OpsExecuter::check_rmw_reads()
{
  if (txn.empty()) {
    return interruptor::make_ready_future<int>(0);
  }
  return pg->get_backend().check_rmw_reads(obc, rollback_to, txn);
}

OpsExecuter::rep_op_fut_t
OpsExecuter::flush_changes_and_submit(
  const std::vector<OSDOp>& ops,
  SnapMapper& snap_mapper,
  OSDriver& osdriver)
{
  const bool want_mutate = !txn.empty();
  // osd_op_params are instantiated by every wr-like operation.
  assert(osd_op_params || !want_mutate);
  assert(obc);

  auto submitted = interruptor::now();
  auto all_completed = interruptor::now();

  if (want_mutate) {
    make_writeable();

    osd_op_params->at_version = pg->get_next_version();
    osd_op_params->pg_trim_to = pg->get_pg_trim_to();
    osd_op_params->pg_committed_to = pg->get_pg_committed_to();
    osd_op_params->last_complete = pg->get_info().last_complete;

    std::vector<pg_log_entry_t> log_entries;

    if (cloning_ctx) {
      log_entries.emplace_back(complete_cloning_ctx());
    }

    log_entries.emplace_back(prepare_head_update(ops, txn));

    // must follow prepare_head_update(): it accounts for the bytes the newest
    // clone now holds on to.
    osd_op_params->delta_stats = delta_stats;

    if (auto log_rit = log_entries.rbegin(); log_rit != log_entries.rend()) {
      ceph_assert(log_rit->version == osd_op_params->at_version);
    }
    // txn renames it
    copy_temp.reset();
    auto [_submitted, _all_completed] = co_await pg->submit_transaction(
      std::move(obc),
      cloning_ctx ? std::move(cloning_ctx->clone_obc) : nullptr,
      std::move(rollback_to),
      nullptr,  // head_obc: only a snap trim gives one
      std::move(txn),
      std::move(*osd_op_params),
      std::move(log_entries)
    );

    submitted = std::move(_submitted);
    all_completed = std::move(_all_completed);
  } else {
    apply_stats();
  }

  if (op_effects.size()) [[unlikely]] {
    // need extra ref pg due to apply_stats() which can be executed after
    // informing snap mapper
    all_completed =
      std::move(all_completed).then_interruptible([this, pg=this->pg] {
      // let's do the cleaning of `op_effects` in destructor
      return interruptor::do_for_each(op_effects,
        [pg=std::move(pg)](auto& op_effect) {
        return op_effect->execute(pg);
      });
    });
  }

  co_return std::make_tuple(
    std::move(submitted),
    std::move(all_completed));
}

pg_log_entry_t OpsExecuter::prepare_head_update(
  const std::vector<OSDOp>& ops,
  ceph::os::Transaction &txn)
{
  LOG_PREFIX(OpsExecuter::prepare_head_update);
  assert(obc->obs.oi.soid.snap >= CEPH_MAXSNAP);
  assert(obc->obs.oi.soid.is_head());

  update_clone_overlap();
  if (cloning_ctx) {
    obc->ssc->snapset = std::move(cloning_ctx->new_snapset);
  }
  if (snapc.seq > obc->ssc->snapset.seq) {
     // update snapset with latest snap context
     obc->ssc->snapset.seq = snapc.seq;
  }

  version_t user_version = obc->obs.oi.user_version;
  if (osd_op_params->user_modify) {
    // as PrimaryLogPG::finish_ctx() does. The user_version of an object can
    // be ahead of the versions of the PG, and a user must not see it go back.
    user_version = std::max<version_t>(
      std::max<version_t>(pg->get_last_user_version(), user_version) + 1,
      osd_op_params->at_version.version);
  }

  // What a resent request gets as its result, see ClientRequest::do_process().
  // If the last op has failed, it was allowed to.
  const int32_t return_code = op_info.allows_returnvec() && !ops.empty() ?
    std::max<int32_t>(ops.back().rval.code, 0) : 0;

  pg_log_entry_t ret{
    obc->obs.exists ?
      pg_log_entry_t::MODIFY : pg_log_entry_t::DELETE,
    obc->obs.oi.soid,
    osd_op_params->at_version,
    obc->obs.oi.version,
    user_version,
    osd_op_params->req_id,
    osd_op_params->mtime,
    return_code};

  if (op_info.allows_returnvec()) {
    // also the per-op values are recorded in the pg log
    ret.set_op_returns(ops);
    DEBUGDPP("op returns: {}", *pg, ret.op_returns);
  }
  ret.clean_regions = std::move(osd_op_params->clean_regions);
  ret.extra_reqids = std::move(extra_reqids);
  ret.extra_reqid_return_codes = std::move(extra_reqid_return_codes);

  if (obc->obs.exists) {
    obc->obs.oi.prior_version = obc->obs.oi.version;
    obc->obs.oi.version = osd_op_params->at_version;
    obc->obs.oi.user_version = user_version;
    obc->obs.oi.last_reqid = osd_op_params->req_id;
    if (osd_op_params->mtime != utime_t()) {
      // not after a copy_from, which takes the mtime of the source
      obc->obs.oi.mtime = osd_op_params->mtime;
      obc->obs.oi.local_mtime = ceph_clock_now();
    }

    // Mark the object dirty if it was clean before this write transaction.
    // This mirrors classic OSD's make_writeable() and must happen exactly once
    // per transaction, based on the object's state at operation start.
    if (!initial_obs_dirty) {
      obc->obs.oi.set_flag(object_info_t::FLAG_DIRTY);
      ++delta_stats.num_objects_dirty;
    }

    obc->ssc->exists = true;
    pg->get_backend().set_metadata(
      obc->obs.oi.soid,
      obc->obs.oi,
      obc->obs.oi.soid.is_head() ? &(obc->ssc->snapset) : nullptr,
      txn);
  } else {
    // reset cached ObjectState without enforcing eviction
    obc->obs.oi = object_info_t(obc->obs.oi.soid);
  }

  DEBUGDPP("entry: {}", *pg, ret);
  return ret;
}

// Defined here because there is a circular dependency between OpsExecuter and PG
uint32_t OpsExecuter::get_pool_stripe_width() const {
  return pg->get_pgpool().info.get_stripe_width();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
uint64_t OpsExecuter::get_up_osd_features() const {
  return pg->get_osdmap()->get_up_osd_features();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
ceph_release_t OpsExecuter::get_require_osd_release() const {
  return pg->get_osdmap()->require_osd_release;
}

// Defined here because there is a circular dependency between OpsExecuter and PG
ceph_release_t OpsExecuter::get_require_min_compat_client() const {
  return pg->get_osdmap()->get_require_min_compat_client();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
seastar::future<uint64_t> OpsExecuter::get_store_min_alloc_size() {
  return pg->get_backend().get_store_min_alloc_size();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
version_t OpsExecuter::get_last_user_version() const
{
  return pg->get_last_user_version();
}

void OpsExecuter::update_snapc()
{
  if (internal) {
    return;
  }
  // If the request has removed the object, it has decided without a new
  // snapshot of the pool that no whiteout is needed. A clone needs the head.
  if (const auto& pool = pg->get_pgpool();
      pool.info.is_pool_snaps_mode() && obc->obs.exists) {
    snapc = pool.snapc;
  }
  pg->filter_snapc(snapc.snaps);
}

void OpsExecuter::make_writeable()
{
  update_snapc();
  if (!initial_obs ||
      !should_clone(*initial_obs, obc->ssc->snapset, snapc)) {
    return;
  }
  ceph::os::Transaction clone_txn(txn.get_data_features());
  prepare_cloning_ctx(
    snapc,
    *initial_obs,
    obc->ssc->snapset,
    pg->get_backend(),
    clone_txn);
  clone_txn.append(txn);
  txn = std::move(clone_txn);
}

void OpsExecuter::prepare_cloning_ctx(
  const SnapContext& snapc,
  const ObjectState& initial_obs,
  const SnapSet& initial_snapset,
  PGBackend& backend,
  ceph::os::Transaction& txn)
{
  LOG_PREFIX(OpsExecuter::prepare_cloning_ctx);
  const hobject_t& soid = initial_obs.oi.soid;
  logger().debug("{} {} snapset={} snapc={}",
                 __func__, soid,
                 initial_snapset, snapc);

  cloning_ctx = std::make_unique<CloningContext>();
  cloning_ctx->new_snapset = initial_snapset;

  // clone object, the snap field is set to the seq of the SnapContext
  // at its creation.
  cloning_ctx->coid = soid;
  cloning_ctx->coid.snap = snapc.seq;

  // existing snaps are stored in descending order in snapc,
  // cloned_snaps vector will hold all the snaps stored until snapset.seq
  const std::vector<snapid_t> cloned_snaps = [&] {
    auto last = std::find_if(
      std::begin(snapc.snaps), std::end(snapc.snaps),
      [&](snapid_t snap_id) { return snap_id <= initial_snapset.seq; });
    return std::vector<snapid_t>{std::begin(snapc.snaps), last};
  }();

  // make clone here, but populate in metadata in complete_cloning_ctx
  backend.clone_for_write(soid, cloning_ctx->coid, txn);

  cloning_ctx->clone_obc = prepare_clone(cloning_ctx->coid, initial_obs);

  delta_stats.num_objects++;
  if (cloning_ctx->clone_obc->obs.oi.is_dirty()) {
    delta_stats.num_objects_dirty++;
  }
  if (cloning_ctx->clone_obc->obs.oi.is_omap()) {
    delta_stats.num_objects_omap++;
  }
  if (cloning_ctx->clone_obc->obs.oi.is_cache_pinned()) {
    delta_stats.num_objects_pinned++;
  }
  if (cloning_ctx->clone_obc->obs.oi.has_manifest()) {
    delta_stats.num_objects_manifest++;
  }
  delta_stats.num_object_clones++;
  // newsnapset is obc's ssc
  cloning_ctx->new_snapset.clones.push_back(cloning_ctx->coid.snap);
  cloning_ctx->new_snapset.clone_size[cloning_ctx->coid.snap] = initial_obs.oi.size;
  cloning_ctx->new_snapset.clone_snaps[cloning_ctx->coid.snap] = cloned_snaps;

  // clone_overlap should contain an entry for each clone
  // (an empty interval_set if there is no overlap)
  auto &overlap = cloning_ctx->new_snapset.clone_overlap[cloning_ctx->coid.snap];
  if (initial_obs.oi.size) {
    overlap.insert(0, initial_obs.oi.size);
  }

  // log clone
  DEBUGDPP("cloning v {} to {} v {} snaps={} snapset={}", *pg,
	   initial_obs.oi.version, cloning_ctx->coid,
	   osd_op_params->at_version, cloned_snaps, cloning_ctx->new_snapset);
}

pg_log_entry_t OpsExecuter::complete_cloning_ctx()
{
  ceph_assert(cloning_ctx);
  const auto &coid = cloning_ctx->coid;
  cloning_ctx->clone_obc->obs.oi.version = osd_op_params->at_version;

  osd_op_params->at_version.version++;

  pg->get_backend().set_metadata(
    cloning_ctx->coid,
    cloning_ctx->clone_obc->obs.oi,
    nullptr /* snapset */,
    txn);

  pg_log_entry_t ret{
    pg_log_entry_t::CLONE,
    coid,
    cloning_ctx->clone_obc->obs.oi.version,
    cloning_ctx->clone_obc->obs.oi.prior_version,
    cloning_ctx->clone_obc->obs.oi.user_version,
    osd_reqid_t(),
    cloning_ctx->clone_obc->obs.oi.mtime, // will be replaced in `apply_to()`
    0
  };
  ceph_assert(cloning_ctx->new_snapset.clone_snaps.count(coid.snap));
  encode(cloning_ctx->new_snapset.clone_snaps[coid.snap], ret.snaps);
  ret.clean_regions.mark_data_region_dirty(0, cloning_ctx->clone_obc->obs.oi.size);
  ret.mtime = cloning_ctx->clone_obc->obs.oi.mtime;
  return ret;
}

void OpsExecuter::update_clone_overlap() {
  interval_set<uint64_t> *newest_overlap;
  if (cloning_ctx) {
    if (cloning_ctx->new_snapset.clone_overlap.empty()) {
      return;
    }
    newest_overlap =
      &cloning_ctx->new_snapset.clone_overlap.rbegin()->second;
  } else if (op_info.may_write()
    && obc->obs.exists
    && !obc->ssc->snapset.clones.empty()
    && !obc->ssc->snapset.clone_overlap.empty()) {
    newest_overlap =
      &obc->ssc->snapset.clone_overlap.rbegin()->second;
  } else {
    return;
  }

  assert(osd_op_params);
  osd_op_params->modified_ranges.intersection_of(*newest_overlap);
  newest_overlap->subtract(osd_op_params->modified_ranges);
  delta_stats.num_bytes += osd_op_params->modified_ranges.size();
}

ObjectContextRef OpsExecuter::prepare_clone(
  const hobject_t& coid,
  const ObjectState& initial_obs)
{
  ceph_assert(pg->is_primary());
  ObjectState clone_obs{coid};
  clone_obs.exists = true;
  // clone_obs.oi.version will be populated in complete_cloning_ctx
  clone_obs.oi.prior_version = initial_obs.oi.version;
  clone_obs.oi.copy_user_bits(initial_obs.oi);
  clone_obs.oi.clear_flag(object_info_t::FLAG_WHITEOUT);

  osd_op_params->at_version.version++;

  auto [clone_obc, existed] = pg->obc_registry.get_cached_obc(std::move(coid));
  ceph_assert(!existed);

  clone_obc->set_clone_state(std::move(clone_obs));
  clone_obc->ssc = obc->ssc;
  // The backend fills clone_obc->attr_cache from the clone op in txn
  // when the request is submitted.
  return clone_obc;
}

void OpsExecuter::apply_stats()
{
  pg->apply_stats(get_target(), delta_stats);
}

OpsExecuter::OpsExecuter(Ref<PG> _pg,
                         ObjectContextRef _obc,
                         const OpInfo& op_info,
                         abstracted_msg_t&& msg,
                         crimson::net::ConnectionXcoreRef conn,
                         const SnapContext& _snapc)
  : pg(std::move(_pg)),
    obc(std::move(_obc)),
    op_info(op_info),
    msg(std::move(msg)),
    conn(conn),
    txn(pg->min_peer_features()),
    initial_obs_dirty(obc->obs.oi.is_dirty()),
    initial_obs_exists(obc->obs.exists),
    initial_obs_stored(obc->obs.oi),
    snapc(_snapc)
{
  // The ops use it too: a removed object stays as a whiteout for its clones.
  pg->filter_snapc(snapc.snaps);
  if (op_info.may_write() && obc->obs.exists) {
    initial_obs = obc->obs;
  }
}

static inline std::unique_ptr<const PGLSFilter> get_pgls_filter(
  const std::string& type,
  bufferlist::const_iterator& iter)
{
  // storing non-const PGLSFilter for the sake of ::init()
  std::unique_ptr<PGLSFilter> filter;
  if (type.compare("plain") == 0) {
    filter = std::make_unique<PGLSPlainFilter>();
  } else {
    std::size_t dot = type.find(".");
    if (dot == type.npos || dot == 0 || dot == type.size() - 1) {
      throw crimson::osd::invalid_argument{};
    }

    const std::string class_name = type.substr(0, dot);
    const std::string filter_name = type.substr(dot + 1);
    ClassHandler::ClassData *cls = nullptr;
    int r = ClassHandler::get_instance().open_class(class_name, &cls);
    if (r != 0) {
      logger().warn("can't open class {}: {}", class_name, cpp_strerror(r));
      if (r == -EPERM) {
        // propogate permission error
        throw crimson::osd::permission_denied{};
      } else {
        throw crimson::osd::invalid_argument{};
      }
    } else {
      ceph_assert(cls);
    }

    ClassHandler::ClassFilter * const class_filter = cls->get_filter(filter_name);
    if (class_filter == nullptr) {
      logger().warn("can't find filter {} in class {}", filter_name, class_name);
      throw crimson::osd::invalid_argument{};
    }

    filter.reset(class_filter->fn());
    if (!filter) {
      // Object classes are obliged to return us something, but let's
      // give an error rather than asserting out.
      logger().warn("buggy class {} failed to construct filter {}",
                    class_name, filter_name);
      throw crimson::osd::invalid_argument{};
    }
  }

  ceph_assert(filter);
  int r = filter->init(iter);
  if (r < 0) {
    logger().warn("error initializing filter {}: {}", type, cpp_strerror(r));
    throw crimson::osd::invalid_argument{};
  }

  // successfully constructed and initialized, return it.
  return filter;
}

static PG::interruptible_future<hobject_t> pgls_filter(
  const PGLSFilter& filter,
  const PGBackend& backend,
  const hobject_t& sobj)
{
  if (std::string xattr = filter.get_xattr(); !xattr.empty()) {
    logger().debug("pgls_filter: filter is interested in xattr={} for obj={}",
                   xattr, sobj);
    return backend.getxattr(sobj, std::move(xattr)).safe_then_interruptible(
      [&filter, sobj] (ceph::bufferlist val) {
        logger().debug("pgls_filter: got xvalue for obj={}", sobj);

        const bool filtered = filter.filter(sobj, val);
        return seastar::make_ready_future<hobject_t>(filtered ? sobj : hobject_t{});
      }, crimson::ct_error::enodata::handle([&filter, sobj] {
        logger().debug("pgls_filter: no such xattr for obj={}", sobj);

        if (filter.reject_empty_xattr()) {
          return seastar::make_ready_future<hobject_t>();
        }
        ceph::bufferlist val;
        const bool filtered = filter.filter(sobj, val);
        return seastar::make_ready_future<hobject_t>(filtered ? sobj : hobject_t{});
      }), crimson::ct_error::enoent::handle([sobj] {
        // the primary does not have the object (yet)
        logger().debug("pgls_filter: obj={} does not exist", sobj);
        return seastar::make_ready_future<hobject_t>();
      }));
  } else {
    ceph::bufferlist empty_lvalue_bl;
    const bool filtered = filter.filter(sobj, empty_lvalue_bl);
    return seastar::make_ready_future<hobject_t>(filtered ? sobj : hobject_t{});
  }
}

/**
 * pgls_list_objects
 *
 * List at most list_size head objects of the PG, in order, from lower_bound
 * on. That includes the objects that the primary is missing, and leaves out
 * those that it still has but that are deleted.
 *
 * @param [in] in_my_namespace whether to list an object of this namespace
 * @return the objects, and the position to continue from: pg_end if there
 *         are no more
 */
static PG::interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>>
pgls_list_objects(
  const PG& pg,
  const hobject_t lower_bound,
  const hobject_t pg_end,
  const uint64_t list_size,
  const std::function<bool(const hobject_t&)> in_my_namespace)
{
  // Read the missing set before the store. An object that is recovered in
  // the meantime is then found in both places, and not in neither of them.
  std::vector<hobject_t> missing;
  std::set<hobject_t> deleted;
  const auto& missing_items = pg.get_local_missing().get_items();
  const auto& missing_loc = pg.get_peering_state().get_missing_loc();
  // one more than can be returned, to know where to continue
  for (auto it = missing_items.lower_bound(lower_bound);
       it != missing_items.end() && missing.size() <= list_size;
       ++it) {
    const hobject_t& obj = it->first;
    if (missing_loc.is_deleted(obj)) {
      deleted.insert(obj);
    } else if (obj.is_head() && in_my_namespace(obj)) {
      missing.push_back(obj);
    }
  }

  auto [stored, next] = co_await pg.get_backend().list_objects(
    lower_bound, pg_end, list_size, list_size);
  std::erase_if(stored, [&deleted, &in_my_namespace](const hobject_t& obj) {
    return !obj.is_head() || !in_my_namespace(obj) || deleted.contains(obj);
  });

  std::vector<hobject_t> objects;
  std::set_union(stored.begin(), stored.end(),
                 missing.begin(), missing.end(),
                 std::back_inserter(objects));
  // the store was not listed from next on
  objects.erase(std::lower_bound(objects.begin(), objects.end(), next),
                objects.end());
  if (objects.size() > list_size) {
    next = objects[list_size];
    objects.resize(list_size);
  }
  co_return std::make_tuple(
    std::move(objects), next.is_max() ? pg_end : next);
}

static PG::interruptible_future<ceph::bufferlist> do_pgnls_common(
  const hobject_t& pg_start,
  const hobject_t& pg_end,
  const PG& pg,
  const hobject_t& lower_bound,
  const std::string& nspace,
  const uint64_t limit,
  const PGLSFilter* const filter)
{
  if (!(lower_bound.is_min() ||
        lower_bound.is_max() ||
        (lower_bound >= pg_start && lower_bound < pg_end))) {
    // this should only happen with a buggy client.
    logger().warn("outside of PG bounds");
    throw crimson::osd::invalid_argument{};
  }

  // as in the classic OSD: the client does not get to decide how many
  // entries are listed (and held in memory) by a single request.
  const auto list_size = std::min<uint64_t>(
    crimson::common::local_conf()->osd_max_pgls, limit);
  auto in_my_namespace = [nspace](const hobject_t& obj) {
    using crimson::common::local_conf;
    if (obj.get_namespace() == local_conf()->osd_hit_set_namespace) {
      return false;
    } else if (nspace == librados::all_nspaces) {
      return true;
    } else {
      return obj.get_namespace() == nspace;
    }
  };
  return pgls_list_objects(
    pg, lower_bound, pg_end, list_size, std::move(in_my_namespace)
  ).then_interruptible(
    [&backend = pg.get_backend(), filter](auto&& ret)
    -> PG::interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> {
      auto& [objects, next] = ret;
      auto to_pglsed = [&backend, filter] (const hobject_t& obj)
		       -> PG::interruptible_future<hobject_t> {
        // this transformation looks costly. However, I don't have any
        // reason to think PGLS* operations are critical for, let's say,
        // general performance.
        //
        // from tchaikov: "another way is to use seastar::map_reduce(),
        // to 1) save the effort to filter the already filtered objects
        // 2) avoid the space to keep the tuple<bool, object> even if
        // the object is filtered out".
        if (filter) {
          return pgls_filter(*filter, backend, obj);
        } else {
          return seastar::make_ready_future<hobject_t>(obj);
        }
      };

      auto range = objects | boost::adaptors::transformed(to_pglsed);
      logger().debug("do_pgnls_common: finishing the 1st stage of pgls");
      return seastar::when_all_succeed(std::begin(range),
                                       std::end(range)).then(
        [next=std::move(next)] (auto items) mutable {
          // the sole purpose of this chaining is to pass `next` to 2nd
          // stage altogether with items
          logger().debug("do_pgnls_common: 1st done");
          return seastar::make_ready_future<
            std::tuple<std::vector<hobject_t>, hobject_t>>(
              std::move(items), std::move(next));
      });
  }).then_interruptible(
    [] (auto&& ret) {
      auto& [items, next] = ret;
      auto is_matched = [] (const auto& obj) {
        return !obj.is_min();
      };
      auto to_entry = [] (const auto& obj) {
        return librados::ListObjectImpl{
          obj.get_namespace(), obj.oid.name, obj.get_key()
        };
      };

      pg_nls_response_t response;
      boost::push_back(response.entries, items | boost::adaptors::filtered(is_matched)
                                               | boost::adaptors::transformed(to_entry));
      response.handle = next;
      ceph::bufferlist out;
      encode(response, out);
      logger().debug("do_pgnls_common: response.entries.size()= {}",
                     response.entries.size());
      return seastar::make_ready_future<ceph::bufferlist>(std::move(out));
  });
}

static PG::interruptible_future<> do_pgnls(
  const PG& pg,
  const std::string& nspace,
  OSDOp& osd_op)
{
  hobject_t lower_bound;
  try {
    ceph::decode(lower_bound, osd_op.indata);
  } catch (const buffer::error&) {
    logger().warn("unable to decode PGNLS handle");
    throw crimson::osd::invalid_argument{};
  }
  const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
  const auto pg_end = \
    pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
  return do_pgnls_common(pg_start,
                         pg_end,
                         pg,
                         lower_bound,
                         nspace,
                         osd_op.op.pgls.count,
                         nullptr /* no filter */)
    .then_interruptible([&osd_op](bufferlist bl) {
      osd_op.outdata = std::move(bl);
      return seastar::now();
  });
}

static PG::interruptible_future<> do_pgnls_filtered(
  const PG& pg,
  const std::string& nspace,
  OSDOp& osd_op)
{
  std::string cname, mname, type;
  auto bp = osd_op.indata.cbegin();
  try {
    ceph::decode(cname, bp);
    ceph::decode(mname, bp);
    ceph::decode(type, bp);
  } catch (const buffer::error&) {
    throw crimson::osd::invalid_argument{};
  }

  auto filter = get_pgls_filter(type, bp);

  hobject_t lower_bound;
  try {
    lower_bound.decode(bp);
  } catch (const buffer::error&) {
    logger().warn("unable to decode PGNLS_FILTER description");
    throw crimson::osd::invalid_argument{};
  }

  logger().debug("{}: cname={}, mname={}, type={}, lower_bound={}, filter={}",
                 __func__, cname, mname, type, lower_bound,
                 static_cast<const void*>(filter.get()));
  return seastar::do_with(std::move(filter),
    [&, lower_bound=std::move(lower_bound)](auto&& filter) {
      const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
      const auto pg_end = pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
      return do_pgnls_common(pg_start,
                             pg_end,
                             pg,
                             lower_bound,
                             nspace,
                             osd_op.op.pgls.count,
                             filter.get())
        .then_interruptible([&osd_op](bufferlist bl) {
          osd_op.outdata = std::move(bl);
          return seastar::now();
      });
  });
}

static PG::interruptible_future<ceph::bufferlist> do_pgls_common(
  const hobject_t& pg_start,
  const hobject_t& pg_end,
  const PG& pg,
  const hobject_t& lower_bound,
  const std::string& nspace,
  const uint64_t limit,
  const PGLSFilter* const filter)
{
  if (!(lower_bound.is_min() ||
        lower_bound.is_max() ||
        (lower_bound >= pg_start && lower_bound < pg_end))) {
    // this should only happen with a buggy client.
    logger().warn("outside of PG bounds");
    throw crimson::osd::invalid_argument{};
  }

  using entries_t = decltype(pg_ls_response_t::entries);
  // as in the classic OSD: the client does not get to decide how many
  // entries are listed (and held in memory) by a single request.
  const auto list_size = std::min<uint64_t>(
    crimson::common::local_conf()->osd_max_pgls, limit);
  return pgls_list_objects(
    pg, lower_bound, pg_end, list_size,
    [nspace](const hobject_t& obj) { return obj.get_namespace() == nspace; }
  ).then_interruptible(
    [&backend = pg.get_backend(), filter](auto&& ret) {
      auto& [objects, next] = ret;
      return PG::interruptor::when_all(
        PG::interruptor::map_reduce(std::move(objects),
          [&backend, filter](const hobject_t& obj)
	  -> PG::interruptible_future<hobject_t>{
            if (filter) {
              return pgls_filter(*filter, backend, obj);
            } else {
              return seastar::make_ready_future<hobject_t>(obj);
            }
          },
          entries_t{},
          [](entries_t entries, hobject_t obj) {
            if (!obj.is_min()) {
              entries.emplace_back(obj.oid, obj.get_key());
            }
            return entries;
          }),
        seastar::make_ready_future<hobject_t>(next));
    }).then_interruptible([](auto&& ret) {
      auto entries = std::get<0>(ret).get();
      auto next = std::get<1>(std::move(ret)).get();
      pg_ls_response_t response;
      response.handle = next;
      response.entries = std::move(entries);
      ceph::bufferlist out;
      encode(response, out);
      logger().debug("{}: response.entries.size()=",
                     __func__, response.entries.size());
      return seastar::make_ready_future<ceph::bufferlist>(std::move(out));
  });
}

static PG::interruptible_future<> do_pgls(
   const PG& pg,
   const std::string& nspace,
   OSDOp& osd_op)
{
  hobject_t lower_bound;
  auto bp = osd_op.indata.cbegin();
  try {
    lower_bound.decode(bp);
  } catch (const buffer::error&) {
    logger().warn("unable to decode PGLS handle");
    throw crimson::osd::invalid_argument{};
  }
  const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
  const auto pg_end =
    pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
  return do_pgls_common(pg_start,
			pg_end,
			pg,
			lower_bound,
			nspace,
			osd_op.op.pgls.count,
			nullptr /* no filter */)
    .then_interruptible([&osd_op](bufferlist bl) {
      osd_op.outdata = std::move(bl);
      return seastar::now();
    });
}

static PG::interruptible_future<> do_pgls_filtered(
  const PG& pg,
  const std::string& nspace,
  OSDOp& osd_op)
{
  std::string cname, mname, type;
  auto bp = osd_op.indata.cbegin();
  try {
    ceph::decode(cname, bp);
    ceph::decode(mname, bp);
    ceph::decode(type, bp);
  } catch (const buffer::error&) {
    throw crimson::osd::invalid_argument{};
  }

  auto filter = get_pgls_filter(type, bp);

  hobject_t lower_bound;
  try {
    lower_bound.decode(bp);
  } catch (const buffer::error&) {
    logger().warn("unable to decode PGLS_FILTER description");
    throw crimson::osd::invalid_argument{};
  }

  logger().debug("{}: cname={}, mname={}, type={}, lower_bound={}, filter={}",
                 __func__, cname, mname, type, lower_bound,
                 static_cast<const void*>(filter.get()));
  return seastar::do_with(std::move(filter),
    [&, lower_bound=std::move(lower_bound)](auto&& filter) {
      const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
      const auto pg_end = pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
      return do_pgls_common(pg_start,
                            pg_end,
                            pg,
                            lower_bound,
                            nspace,
                            osd_op.op.pgls.count,
                            filter.get())
        .then_interruptible([&osd_op](bufferlist bl) {
          osd_op.outdata = std::move(bl);
          return seastar::now();
      });
  });
}

static PG::interruptible_future<> do_scrub_ls(
  const PG& pg,
  const MOSDOp* m,
  OSDOp& osd_op)
{
  int r = pg.do_scrub_ls(m, &osd_op);

  if (r < 0) {
    if (r == -EINVAL) {
      throw crimson::osd::invalid_argument{};
    } else if (r == -EAGAIN) {
      throw crimson::osd::error(std::errc::resource_unavailable_try_again);
    } else if (r == -ENOENT) {
      throw crimson::osd::object_not_found{};
    } else {
      throw crimson::osd::make_error(r);
    }
  }

  return seastar::now();
}

PgOpsExecuter::interruptible_future<>
PgOpsExecuter::execute_op(OSDOp& osd_op)
{
  logger().debug("handling op {}", ceph_osd_op_name(osd_op.op.op));
  switch (const ceph_osd_op& op = osd_op.op; op.op) {
  case CEPH_OSD_OP_PGLS:
    return do_pgls(pg, nspace, osd_op);
  case CEPH_OSD_OP_PGLS_FILTER:
    return do_pgls_filtered(pg, nspace, osd_op);
  case CEPH_OSD_OP_PGNLS:
    return do_pgnls(pg, nspace, osd_op);
  case CEPH_OSD_OP_PGNLS_FILTER:
    return do_pgnls_filtered(pg, nspace, osd_op);
  case CEPH_OSD_OP_SCRUBLS:
    return do_scrub_ls(pg, m, osd_op);
  case CEPH_OSD_OP_PG_HITSET_LS:
    [[fallthrough]];
  case CEPH_OSD_OP_PG_HITSET_GET:
    // there are no hit sets
    throw crimson::osd::error(std::errc::operation_not_supported);
  default:
    // as in PrimaryLogPG::do_pg_op(), this is not EOPNOTSUPP
    logger().warn("unknown op {}", ceph_osd_op_name(op.op));
    throw crimson::osd::invalid_argument{};
  }
}

} // namespace crimson::osd
