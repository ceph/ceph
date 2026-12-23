#include "crimson/common/coroutine.h"
#include "crimson/osd/object_context_loader.h"
#include "osd/osd_types_fmt.h"
#include "osd/object_state_fmt.h"

SET_SUBSYS(osd);

namespace crimson::osd {

using crimson::common::local_conf;


ObjectContextLoader::load_and_lock_fut
ObjectContextLoader::load_and_lock_head(Manager &manager, RWState::State lock_type)
{
  LOG_PREFIX(ObjectContextLoader::load_and_lock_head);
  DEBUGDPP("{} {}", dpp, manager.target, lock_type);
  auto releaser = manager.get_releaser();
  ceph_assert(manager.target.is_head());

  if (manager.head_state.is_empty()) {
    auto [obc, _] = obc_registry.get_cached_obc(manager.target);
    manager.set_state_obc(manager.head_state, obc);
  }
  if (manager.target_state.is_empty()) {
    manager.set_state_obc(manager.target_state, manager.head_state.obc);
  }

  if (manager.target_state.obc->loading_started) {
    co_await manager.target_state.lock_to(lock_type);
    // A prior caller may have held the excl lock while loading failed,
    // leaving loading_started=true but fully_loaded=false.  Detect this
    // and propagate object_corrupted so the caller can handle it properly.
    if (!manager.target_state.obc->is_loaded()) {
      ERRORDPP("obc {} was previously loaded with an error (loading_started but"
               " not fully_loaded), returning object_corrupted",
               dpp, manager.target);
      co_await load_obc_iertr::future<>(
        crimson::ct_error::object_corrupted::make());
    }
  } else {
    manager.target_state.lock_excl_sync();
    manager.target_state.obc->loading_started = true;
    co_await load_obc(
      manager.target_state.obc,
      backend.load_metadata(manager.target_state.obc->get_oid()));
    manager.target_state.demote_excl_to(lock_type);
  }
  releaser.cancel();
}

ObjectContextLoader::load_and_lock_fut
ObjectContextLoader::load_and_lock_clone(
  Manager &manager, RWState::State lock_type, bool lock_head)
{
  LOG_PREFIX(ObjectContextLoader::load_and_lock_clone);
  DEBUGDPP("{} {}", dpp, manager.target, lock_type);
  auto releaser = manager.get_releaser();

  ceph_assert(!manager.target.is_head());

  if (manager.head_state.is_empty()) {
    auto [obc, _] = obc_registry.get_cached_obc(manager.target.get_head());
    manager.set_state_obc(manager.head_state, obc);
  }

  if (!manager.head_state.obc->loading_started) {
    // caller is responsible for pre-populating a loaded obc if lock_head is
    // false
    ceph_assert(lock_head);
    manager.head_state.lock_excl_sync();
    manager.head_state.obc->loading_started = true;
    co_await load_obc(
      manager.head_state.obc,
      backend.load_metadata(manager.head_state.obc->get_oid()));
    manager.head_state.demote_excl_to(RWState::RWREAD);
  } else if (lock_head) {
    co_await manager.head_state.lock_to(RWState::RWREAD);
    // A prior load may have failed; if so the head obc is not fully loaded.
    if (!manager.head_state.obc->is_loaded()) {
      ERRORDPP("head obc {} was previously loaded with an error, returning"
               " object_corrupted", dpp, manager.head_state.obc->get_oid());
      co_await load_obc_iertr::future<>(
        crimson::ct_error::object_corrupted::make());
    }
  }

  if (manager.options.resolve_clone) {
    // target_state must be empty because we won't know which object to load
    // until now
    ceph_assert(manager.target_state.is_empty());
    auto resolved_oid = resolve_oid(
      manager.head_state.obc->get_head_ss(),
      manager.target);
    if (!resolved_oid) {
      ERRORDPP("clone {} not found", dpp, manager.target);
      co_await load_obc_iertr::future<>(
	crimson::ct_error::enoent::make()
      );
    }
    // note: might be head if snap was taken after most recent write!
    manager.target = *resolved_oid;
  }

  if (manager.target.is_head()) {
    /* Yes, we assert at the top that manager.target is not head.  However, it's
     * possible that the requested snap (the resolve_clone path above) actually
     * maps to head (a read on an rbd snapshot more recent than the most recent
     * write on this specific rbd block, for example).
     *
     * In such an event, it's hypothetically possible that lock_type isn't
     * RWREAD, in which case we need to drop and reacquire the lock.  However,
     * this case is at present impossible.  Actual client requests cannot write
     * to a snapshot and will therefore always be RWREAD.  The pathways that
     * actually can mutate a clone do not set resolve_clone, so target will not
     * become head here.
     */
    ceph_assert(manager.options.resolve_clone);
    ceph_assert(manager.target_state.is_empty());
    manager.set_state_obc(manager.target_state, manager.head_state.obc);
    if (lock_type != manager.head_state.state) {
      // This case isn't actually possible at the moment for the above reason.
      manager.head_state.release_lock();
      co_await manager.target_state.lock_to(lock_type);
    } else {
      manager.target_state.state = manager.head_state.state;
      manager.head_state.state = RWState::RWNONE;
    }
  } else {
    // caller may have already populated this if !resolve_clone
    if (manager.target_state.is_empty()) {
      auto [obc, _] = obc_registry.get_cached_obc(manager.target);
      manager.set_state_obc(manager.target_state, obc);
    }

    if (manager.target_state.obc->loading_started) {
      co_await manager.target_state.lock_to(RWState::RWREAD);
      // A prior load may have failed; if so the target obc is not fully loaded.
      if (!manager.target_state.obc->is_loaded()) {
        ERRORDPP("clone obc {} was previously loaded with an error, returning"
                 " object_corrupted", dpp, manager.target);
        co_await load_obc_iertr::future<>(
          crimson::ct_error::object_corrupted::make());
      }
      if (!manager.target_state.obc->ssc) {
 // A cached clone obc may have a null ssc if created via
 // create_cached_obc_from_push_data.  This interface
 // is responsible for fixing that if found.
 manager.target_state.obc->ssc = manager.head_state.obc->ssc;
      }
    } else {
      manager.target_state.lock_excl_sync();
      manager.target_state.obc->loading_started = true;
      co_await load_obc(
        manager.target_state.obc,
        backend.load_metadata(manager.target_state.obc->get_oid()));
      manager.target_state.obc->set_clone_ssc(manager.head_state.obc->ssc);
      manager.target_state.demote_excl_to(RWState::RWREAD);
    }
  }

  // Check if objects are corrupted (missing snapset)
  if (!manager.target_state.obc->ssc || !manager.head_state.obc->ssc) {
    LOG_PREFIX(ObjectContextLoader::load_and_lock_clone);
    ERRORDPP("object {} or head {} has null ssc - corrupted snapset",
             dpp, manager.target, manager.head_state.obc->get_oid());
    co_await load_obc_iertr::future<>(
      crimson::ct_error::object_corrupted::make()
    );
  }

  ceph_assert(manager.target_state.obc->ssc);
  ceph_assert(manager.head_state.obc->ssc);
  releaser.cancel();
}

ObjectContextLoader::load_and_lock_fut
ObjectContextLoader::load_and_lock(Manager &manager, RWState::State lock_type)
{
  LOG_PREFIX(ObjectContextLoader::load_and_lock);
  DEBUGDPP("{} {}", dpp, manager.target, lock_type);
  if (manager.target.is_head()) {
    return load_and_lock_head(manager, lock_type);
  } else {
    return load_and_lock_clone(manager, lock_type);
  }
}

interruptible::interruptible_future<IOInterruptCondition>
ObjectContextLoader::lock_and_set_from_push_data(
  Manager &manager, push_data_t data)
{
  LOG_PREFIX(ObjectContextLoader::lock_and_set_from_push_data);
  auto releaser = manager.get_releaser();
  auto &state = manager.target_state;
  while (true) {
    manager.set_state_obc(
      state, obc_registry.get_cached_obc(manager.target).first);
    if (!state.obc->loading_started) {
      // new: those who load an obc lock it first, so nobody has the lock
      state.lock_excl_sync();
      break;
    }
    if (state.obc->is_request_pending()) {
      DEBUGDPP("waiting for the reads of {}", dpp, manager.target);
    }
    co_await state.lock_to(RWState::RWEXCL);
    if (state.obc->is_valid()) {
      break;
    }
    // dropped from the registry while we waited, others use a new one
    manager.release_state(state);
  }
  set_from_push_data(state.obc, std::move(data));
  releaser.cancel();
}

ObjectContextLoader::load_obc_iertr::future<>
ObjectContextLoader::load_obc(
  ObjectContextRef obc,
  PGBackend::load_metadata_iertr::future<PGBackend::loaded_object_md_t::ref> _md)
{
  LOG_PREFIX(ObjectContextLoader::load_obc);
  auto md = co_await std::move(_md);
  if (obc->is_loaded()) {
    // The recovery has set the state in the meantime. What we read is older.
    DEBUGDPP("obc {} has been set while it was loaded", dpp, obc->get_oid());
    co_return;
  }
  if (md->os.oi.soid.is_head() && !md->ssc) {
	  ERRORDPP("oid {} missing snapsetcontext",
               dpp, md->os.oi.soid);
	  co_await load_obc_iertr::future<>(
          crimson::ct_error::object_corrupted::make());
  }
  load_obc(obc, std::move(md));
}

void
ObjectContextLoader::load_obc(
  ObjectContextRef obc,
  PGBackend::loaded_object_md_t::ref md)
{
  const hobject_t& oid = md->os.oi.soid;
  LOG_PREFIX(ObjectContextLoader::load_obc);
  DEBUGDPP("loaded obs {} for {}", dpp, md->os.oi, oid);
  if (oid.is_head()) {
    ceph_assert(md->ssc);
    obc->set_head_state(std::move(md->os),
		      std::move(md->ssc));
    on_head_loaded(obc);
  } else {
    // we load and set the ssc only for head obc.
    // For clones, the head's ssc will be referenced later.
    // See set_clone_ssc
    obc->set_clone_state(std::move(md->os));
  }
  obc->attr_cache = std::move(md->attr_cache);
  obc->omap_header = std::move(md->omap_header);
  DEBUGDPP("loaded obc {} for {}", dpp, obc->obs.oi, obc->obs.oi.soid);
}

void ObjectContextLoader::notify_on_change(bool is_primary)
{
  LOG_PREFIX(ObjectContextLoader::notify_on_change);
  DEBUGDPP("is_primary: {}", dpp, is_primary);
  for (auto& obc : obc_set_accessing) {
    DEBUGDPP("interrupting obc: {}", dpp, obc.get_oid());
    obc.interrupt(::crimson::common::actingset_changed(is_primary));
  }
}
}
