// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <optional>

#include <seastar/core/future.hh>

#include "crimson/common/gated.h"
#include "crimson/common/type_helpers.h"
#include "crimson/os/futurized_store.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/shard_services.h"


#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGScan.h"
#include "osd/ECCommon.h"
#include "osd/recovery_types.h"
#include "osd/osd_types.h"

class PGBackend;

namespace crimson::osd {
class PG;

class ECRecoveryBackend : public crimson::osd::RecoveryBackend,
			  private ECCommon::RecoveryBackend {
public:
  ECRecoveryBackend(crimson::osd::PG& pg,
		    crimson::osd::ShardServices& shard_services,
		    crimson::os::CollectionRef coll,
		    ECBackend* backend);

  interruptible_future<> handle_recovery_op(
    Ref<MOSDFastDispatchOp> m,
    crimson::net::ConnectionXcoreRef conn) final;

  interruptible_future<> recover_object(
    const hobject_t& soid,
    eversion_t need) final;

  seastar::future<> on_stop() final {
    return gate.close();
  }

  /// Forget the recoveries in progress: their messages belong to the
  /// interval that ended, and they hold obcs that are no longer valid.
  void drop_recovery_ops() final {
    recovery_ops.clear();
  }

  void check_recovery_sources(const OSDMapRef& newmap) final;

  interruptible_future<> handle_push(
    Ref<MOSDPGPush> m);

  /// handle_recovery_push() has put soid into t, which completes the object
  void on_local_recover(
    const hobject_t& soid,
    const ObjectRecoveryInfo& recovery_info,
    bool is_delete,
    ceph::os::Transaction& t);

private:
  /// Work that nobody else waits for: stop() has to
  crimson::common::Gated gate;

  /// Complete the read tid, which lost its last source, in a later task
  void finish_read_later(ceph_tid_t tid);

  /// The version of the object that the transaction which is submitted next
  /// completes, from on_local_recover() for commit_txn_send_replies(). The
  /// two run in one step.
  std::optional<eversion_t> recovered_version;

  /// The primary could not load soid, or the head of the clone soid: mark it
  /// as missing on the primary and end the attempt to recover soid
  void on_load_failure(
    const hobject_t& soid,
    eversion_t need);

  void commit_txn_send_replies(
    ceph::os::Transaction&& txn,
    std::map<int, MOSDPGPushReply*> replies) override;

  interruptible_future<> after_commit(
    std::map<int, Ref<MOSDPGPushReply>> to_send,
    epoch_t epoch,
    std::optional<eversion_t> recovered,
    eversion_t last_complete);

  void maybe_load_obc(
    const std::map<std::string, ceph::bufferlist, std::less<>>& raw_attrs,
    RecoveryOp &op) final;

  interruptible_future<> handle_push_reply(
    Ref<MOSDPGPushReply> m);
};

} // namespace crimson::osd
