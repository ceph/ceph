// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <seastar/core/future.hh>

#include "crimson/osd/osd_operations/internal_client_request.h"
#include "osd/object_state_fmt.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson {
  template <>
  struct EventBackendRegistry<osd::InternalClientRequest> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
}

SET_SUBSYS(osd);

namespace crimson::osd {

InternalClientRequest::InternalClientRequest(Ref<PG> pg)
  : pg(pg), start_epoch(pg->get_osdmap_epoch())
{
  assert(bool(this->pg));
  assert(this->pg->is_primary());
}

InternalClientRequest::~InternalClientRequest()
{
  LOG_PREFIX(InternalClientRequest::~InternalClientRequest);
  DEBUGI("{}: destroying", *this);
}

void InternalClientRequest::print(std::ostream &) const
{
}

void InternalClientRequest::dump_detail(Formatter *f) const
{
}

CommonPGPipeline& InternalClientRequest::client_pp()
{
  return pg->request_pg_pipeline;
}

InternalClientRequest::interruptible_future<>
InternalClientRequest::with_interruption()
{
  LOG_PREFIX(InternalClientRequest::with_interruption);
  assert(pg->is_active());

  obc_orderer = pg->obc_loader.get_obc_orderer(get_target_oid());
  auto obc_manager = pg->obc_loader.get_obc_manager(
    *obc_orderer,
    get_target_oid());

  // acquire throttle BEFORE entering exclusive obc_pp.process stage
  // consistent with ClientRequest pattern -- orderer preserves ordering
  auto throttle = co_await interruptor::make_interruptible(
    pg->shard_services.get_throttle(
      scheduler::params_t{
        1,
        0,
        0,
        SchedulerClass::client},
      scheduler::throttle_level_t::foreground));

  co_await enter_stage<interruptor>(obc_orderer->obc_pp().process);

  DEBUGI("{}: generating ops", *this);

  auto osd_ops = create_osd_ops();

  DEBUGI("InternalClientRequest: got {} OSDOps to execute",
	 std::size(osd_ops));
  [[maybe_unused]] const int ret = op_info.set_from_op(
    std::as_const(osd_ops), pg->get_pgid().pgid, *pg->get_osdmap());
  assert(ret == 0);

  while (true) {
    bool unfound = co_await pg->do_recover_missing(
      get_target_oid(), osd_reqid_t());

    if (unfound) {
      throw std::system_error(
	std::make_error_code(std::errc::operation_canceled),
	fmt::format("{} is unfound, drop it!", get_target_oid()));
    }

    const bool loaded = co_await pg->obc_loader.load_and_lock(
      obc_manager, pg->get_lock_type(op_info)
    ).si_then([]() -> bool {
      return true;
    }).handle_error_interruptible(
      PG::load_obc_ertr::all_same_way([](const auto &) -> bool {
	return false;
      })
    );
    if (!loaded) {
      const bool recovers = co_await pg->recovers_failed_load(
	get_target_oid());
      if (!recovers) {
	ERRORDPP("{} error when loading {}", *pg, *this, get_target_oid());
	ceph_abort_msg("cannot load the object of an internal request");
      }
    } else if (!pg->is_unreadable_object(get_target_oid())) {
      break;
    }

    // The primary has lost its copy since the check for missing objects, see
    // ClientRequest::process_op(). Release the lock and wait for the recovery.
    DEBUGDPP("{}: {} is missing, starting over", *pg, *this, get_target_oid());
    obc_manager = pg->obc_loader.get_obc_manager(
      *obc_orderer,
      get_target_oid());
  }

  auto params = get_do_osd_ops_params();
  OpsExecuter ox(
    pg, obc_manager.get_obc(), op_info, params, params.get_connection(),
    SnapContext{});
  ox.set_internal();
  co_await pg->run_executer(
    ox, obc_manager.get_obc(), op_info, osd_ops
  ).handle_error_interruptible(
    crimson::ct_error::assert_all("{} {} {}: got unexpected error {}",
      std::cref(*pg), FNAME, std::cref(*this), get_target_oid())
  );

  auto [submitted, completed] = co_await pg->submit_executer(
    std::move(ox), osd_ops);

  co_await std::move(submitted);

  co_await enter_stage<interruptor>(obc_orderer->obc_pp().wait_repop);

  co_await std::move(completed);

  DEBUGDPP("{}: complete", *pg, *this);
  co_await interruptor::make_interruptible(handle.complete());
  // throttle destructs here
  co_return;
}

seastar::future<> InternalClientRequest::start()
{
  track_event<StartEvent>();
  LOG_PREFIX(InternalClientRequest::start);
  DEBUGI("{}: in repeat", *this);

  return interruptor::with_interruption([this]() mutable {
    return with_interruption();
  }, [](std::exception_ptr eptr) {
    return seastar::now();
  }, pg, start_epoch).then([this] {
    track_event<CompletionEvent>();
  }).handle_exception_type([](std::system_error &error) {
    logger().debug("error {}, message: {}", error.code(), error.what());
    return seastar::now();
  }).finally([this] {
    logger().debug("{}: exit", *this);
    return handle.complete();
  });
}

} // namespace crimson::osd

