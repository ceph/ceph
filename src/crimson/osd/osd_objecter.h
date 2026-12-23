// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <exception>
#include <map>
#include <vector>

#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>

#include "common/hobject.h"
#include "include/types.h"
#include "osd/osd_types.h"

class OSDMap;

class MOSDOpReply;

namespace crimson::osd {

class ShardServices;

/**
 * OSDObjecter
 *
 * Reads objects of other PGs on behalf of a PG: the source of a copy_from.
 * It sends the ops to the primary of the object, as a client does, also if
 * that is this OSD or even the same PG.
 *
 * There is one per reactor, for the PGs of that reactor. The requests go
 * over the cluster messenger of the reactor (ShardServices::send_to_osd()),
 * and so do the replies.
 *
 * It does what the Objecter does for such a read: find the primary with the
 * current osdmap, and send the op again once a new map makes another OSD the
 * primary, or the same one after a restart, or splits or merges the PG. It
 * does not know cache tiers and pool migration, which crimson OSDs do not
 * support.
 */
class OSDObjecter {
public:
  struct result_t {
    int result = 0;             ///< negative errno if the read failed
    version_t user_version = 0; ///< of the object
    std::vector<OSDOp> ops;     ///< with the outdata, empty if none was sent
  };

  OSDObjecter(ShardServices& shard_services, int whoami)
    : shard_services(shard_services), whoami(whoami) {}

  /**
   * read
   *
   * @param owner [in] PG that waits for the result, see cancel()
   * @param flags [in] CEPH_OSD_FLAG_* in addition to those of any read
   *
   * Resolves once the primary has replied. The pool does not exist: -ENOENT.
   * Fails if the owner cancels it or the OSD stops. An interruption of the
   * caller does not end the wait: the owner must cancel it.
   */
  seastar::future<result_t> read(
    const spg_t& owner,
    const object_t& oid,
    const object_locator_t& oloc,
    snapid_t snapid,
    std::vector<OSDOp>&& ops,
    uint32_t flags);

  /// Fail the reads of a PG with the given error: it has a new interval, or
  /// stops.
  void cancel(const spg_t& owner, std::exception_ptr error);

  /// Called for each osdmap, once ShardServices has it.
  void handle_map();

  void handle_reply(boost::intrusive_ptr<MOSDOpReply> m);

  /// Fail all the reads, and any later one.
  void stop();

  /// Wait until nothing refers to this object any more. After stop().
  seastar::future<> close() {
    return gate.close();
  }

private:
  struct target_t {
    int osd = -1;       ///< -1 if there is nobody to send the op to
    epoch_t up_from = 0;
    spg_t pgid;
    unsigned pg_num = 0;
    bool operator==(const target_t&) const = default;
  };
  struct op_t {
    spg_t owner;
    object_t oid;
    object_locator_t oloc;
    snapid_t snapid;
    std::vector<OSDOp> ops;
    uint32_t flags = 0;
    hobject_t hobj;
    target_t target;
    int attempts = 0;
    seastar::promise<result_t> done;
  };
  // references to the ops stay valid
  using ops_t = std::map<ceph_tid_t, op_t>;

  /// Returns 0, or the error to complete the op with
  static int calc_target(const OSDMap& osdmap, op_t& op, target_t& target);

  /// Send the op if its target is another one than before, or if force.
  void maybe_send(ops_t::iterator it, bool force);
  void send(ceph_tid_t tid, op_t& op, epoch_t epoch);
  void complete(ops_t::iterator it, result_t&& result);

  template <typename Func>
  void in_background(Func&& func);

  ShardServices& shard_services;
  const int whoami;
  ops_t in_flight;
  /// the last map that handle_map() has seen
  epoch_t last_epoch = 0;
  bool stopped = false;
  seastar::gate gate;
};

} // namespace crimson::osd
