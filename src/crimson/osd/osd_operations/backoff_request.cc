// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "backoff_request.h"

#include "common/Formatter.h"

#include "crimson/osd/osd.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/pg.h"

SET_SUBSYS(osd);

namespace crimson::osd {

BackoffRequest::BackoffRequest(
  crimson::net::ConnectionRef&& conn,
  Ref<MOSDBackoff> &&req)
  : RemoteOperation{std::move(conn)},
    req{std::move(req)}
{}

void BackoffRequest::print(std::ostream& os) const
{
  os << "BackoffRequest(" << *req << ")";
}

void BackoffRequest::dump_detail(Formatter *f) const
{
  f->open_object_section("BackoffRequest");
  f->dump_stream("pgid") << req->pgid;
  f->dump_unsigned("op", req->op);
  f->dump_unsigned("id", req->id);
  f->dump_stream("begin") << req->begin;
  f->dump_stream("end") << req->end;
  f->dump_unsigned("map_epoch", req->map_epoch);
  f->close_section();
}

ConnectionPipeline &BackoffRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).client_request_conn_pipeline;
}

PerShardPipeline &BackoffRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_client_request_pipeline();
}

seastar::future<> BackoffRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  LOG_PREFIX(BackoffRequest::with_pg);
  DEBUGDPP("{}", *pg, *this);

  IRef ref = this;
  return interruptor::with_interruption([this, pg] {
    if (req->op == CEPH_OSD_BACKOFF_OP_ACK_BLOCK) {
      pg->handle_backoff_ack(get_foreign_connection(), *req);
    }
    return interruptor::make_interruptible(handle.complete());
  }, [](std::exception_ptr) {
    return seastar::now();
  }, pg, pg->get_osdmap_epoch()).finally([this, ref=std::move(ref)] {
    handle.exit();
  });
}

}
