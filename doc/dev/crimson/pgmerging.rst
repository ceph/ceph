===========================================
PG Merge Synchronization in Crimson
===========================================

This document describes the infrastructure used to coordinate the merging
of Placement Groups (PGs) in Crimson.

Background
----------
Crimson utilizes a shared-nothing memory model where each PG is owned by
a specific CPU core. Merging requires cross-core coordination while
maintaining memory safety and epoch consistency.

Upgrades
--------
The PGs of a pool only merge if the pool has the flag
``crimson_allow_pg_merge``. Leave it unset until all OSDs of the cluster are
upgraded.

An OSD on Seastore may not be able to merge two PGs (see
:ref:`seastore_cross_shard`), and the primary has to find that out before
``pg_num`` drops. A primary with an older version does not check it. An OSD that
has the two PGs in different shards then loses the objects of the source PG, and
if it had the last good copy, they are gone.

If only another acting OSD has an older version, the primary refuses the merge,
and the monitor clears the flag. Set it again after the upgrade.

Core Concepts
-------------

.. _migration_safety:

Migration Safety (Memory Ownership)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
PGs are managed by their ``birth_shard``. To prevent cross-shard
deallocation crashes:

1. **Extraction**: ``ShardServices::extract_pg()`` removes the source PG
   from its shard map so it stops receiving messages.
2. **Transportation**: The PG crosses cores in a ``seastar::foreign_ptr``.
3. **Storage**: The target shard stores each source in
   ``crimson::local_shared_foreign_ptr<Ref<PG>>`` inside the target PG's
   rendezvous map. When the target drops the last reference after
   ``PG::merge_from()``, destruction is routed back to the source
   ``birth_shard``.

.. _synchronization:

Target and Source PG Synchronization
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Merging involves a race between source PGs checking in and the target PG
reaching the merge point in ``PGAdvanceMap``.

Synchronization state lives on the **target PG**, not in a per-shard
registry:

* **``merge_rendezvous_t``**: A map of arrived sources plus a
  ``seastar::semaphore`` counting first-time registrations. The target has
  one for each epoch that merges PGs into it. An OSD that was down may have
  to catch up with several merges, and the PGs do not advance at the same
  speed: a source of a later merge can arrive before the sources of the
  merge that the target is waiting for.
* **``PG::add_merge_source()``**: Called on the target's shard when
  ``ShardServices::register_merge_source()`` delivers a source PG.
  Duplicate source pgids are ignored (idempotent under replay).
* **``PG::collect_merge_sources(epoch, expected)``**: Waits on the
  rendezvous of ``epoch`` until all ``expected`` sources have arrived (one
  semaphore signal per first insert), then returns them and drops the
  rendezvous.  Fails if the OSD is shutting down.
* **``PG::reset_merge_rendezvous()``**: Drops in-flight handoffs on
  ``PG::stop()`` and when the OSD shuts down: a source that has not arrived
  by then may never come.

**Cross-shard handoff**: ``register_merge_source()`` resolves the target
shard, extracts the source locally, and uses ``invoke_on`` to call
``add_merge_source()`` on the target PG.

.. _missing_participants:

Missing Participants
~~~~~~~~~~~~~~~~~~~~
The target waits for all sources, and a source is handed to a target that has
to exist, but an OSD may have only some of the PGs of a merge. When
``pgp_num`` drops, a source moves to the OSDs of its target. An OSD that is
still removing its old copy of the source has no target, and an OSD that was
down in the meantime has a target without the source.

As the classic OSD does in ``OSDShard::prime_merges()``, crimson creates an
empty PG for each one that is missing, at the epoch before the merge. The merge
then finds all of its PGs. ``PeeringState::merge_from()`` marks the merged PG as
incomplete, so that it is backfilled or removed later.

* ``PGShardManager::create_missing_merge_pgs()`` does this each time that
  ``OSD::committed_osd_maps()`` broadcasts a map, before any PG starts to
  advance. It takes the PGs of all shards through the changes of ``pg_num`` up
  to the new map, so it knows of the PGs that a split will create on the way.
  The empty PG goes to the core of the PG that it merges with. It is written to
  the store like any other PG: after a restart, the merge finds it there.
* The PGs of a merge must not come or go between that point and the merge:

  * A PG that a message creates starts at an old epoch and catches up on its
    own. ``PGShardManager::run_with_pg_maybe_create()`` does not create it if it
    would go through a merge on the way, or through a split, whose children the
    OSD may have already. Both begin a new interval, in which the peers send new
    messages. ``create_missing_merge_pgs()`` waits for the PGs that are already
    being created.
  * ``PG::do_delete_work()`` does not remove the collection of a PG that a newer
    map merges. The PG stays, without objects, and takes part in the merge.

.. _map_consistency:

Map Advancement and Pipeline Stalling
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
To ensure the merge occurs between PGs at the same logical time:

* ``PGAdvanceMap::check_for_merges()`` detects ``pg_num`` shrink between
  map epochs and returns a ``merge_result_t`` (source, target, or none).
* ``merge_pg()`` performs merge-specific work only (rendezvous collection,
  ``PG::merge_snap_mappers()`` and ``PG::merge_from()`` on the target).
* A single ``PGAdvanceMap`` operation may batch multiple map epochs
  (``from`` through ``to``). Only a **merge source** stops the epoch
  loop early: ``finish_merge_source()`` commits ``rctx``, stops the PG,
  and calls ``register_merge_source()``. A **merge target** runs
  ``merge_from()`` at the merge epoch, then continues advancing through
  the remaining epochs up to ``to`` (matching classic OSD behavior).
  Normal completion at the end of ``advance()`` activates the final map
  and commits ``rctx`` (also covering a completed merge target).
* The target does not call ``merge_from()`` until sources frozen at the
  merge epoch have arrived on its rendezvous.
* When one of the epochs splits the PG, each child gets a ``PGAdvanceMap``
  operation of its own for the epochs that follow, and the PG goes on without
  waiting for them. A later epoch of the same batch may merge a child back,
  and then the PG waits for it on its rendezvous. The operation of the PG
  completes when those of its children have completed.
* Each PG has a snap mapper object of its own. ``merge_snap_mappers()``
  copies the keys of the sources to the target's object, in transactions
  that are committed before the one of ``merge_from()``. The target ignores
  the copies until the merge widens its hash prefixes, and a crash before
  that only means that they are copied again. An earlier version left the
  keys with the parent when it split a PG. The merge keeps such a key only
  if its clone is in one of the merging PGs, and that PG has no keys for it.

.. _seastore_cross_shard:

Seastore Cross-Shard Merges
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Seastore does not support merging collections across its shards. PGs on
different cores are in different shards of the store, unless the OSD has more
cores than the store has shards. Once ``pg_num`` has dropped, the monitor does
not take it back, so the OSDs have to decide while the merge is only pending
(``pg_num_pending`` is below ``pg_num``):

* ``PG::can_merge()`` tells whether the OSD has the PG and the ones that it is
  about to merge with in one shard. If not, the PG leaves out
  ``PG_FEATURE_CAN_MERGE`` from the PG features that it reports to the primary
  in its notify. The pending merge starts a new interval, so the primary gets a
  notify from each acting OSD. An OSD that does not have the PG yet leaves out
  the feature too, as the PG may be created on any core.
* When the PG is clean, the primary sends
  ``MOSDPGReadyToMerge{ ready=true }`` only if all acting OSDs reported the
  feature, for the source and for the target. Otherwise it sends
  ``ready=false``, and the monitor sets ``pg_num_pending`` back to ``pg_num``.
* The OSD that can not merge the PGs sends ``MOSDPGStopMerge`` to the monitor
  (once per pool), and so does the primary, as an OSD with an older version does
  not. The monitor clamps ``pg_num_target`` to ``pg_num`` and clears
  ``FLAG_CRIMSON_ALLOW_PG_MERGE`` for that pool until operators re-enable
  merging (``crimson_allow_pg_merge``). Without that, the manager would try the
  merge again and again.

So the PGs that are going to merge should be in one shard from the start:

* The new PGs of a split are created in the shard of the PG that is split.
* Before a merge, the manager lowers ``pgp_num``. Most of the sources then move
  to the OSDs of their targets, where they are created anew. As long as a pool
  is about to shrink, an OSD that creates a PG looks for one that it is going to
  merge with, and maps the new PG to the shard of that one. See
  ``ShardServices::get_merge_pg_num()`` and
  ``PGShardMapping::get_or_create_pg_mapping()``. Other PGs still go to the core
  with the fewest PGs, so this does not change how a pool that does not shrink
  is spread.

A PG that is on an OSD already stays in its shard, because the shard is where its
objects are. If the source and the target of a merge were both on an OSD before
``pgp_num`` dropped, they may be in different shards, and the OSD stops the
merge. The cluster log tells which OSD that was. To let the pool shrink:

#. Set the pool's ``crimson_allow_pg_merge`` again, and set ``pgp_num`` to the
   number of PGs that the pool shall have. Leave ``pg_num``.
#. When all PGs are clean, mark the OSD out. Wait until all PGs are clean and the
   OSD has none (``num_pgs`` in ``ceph tell osd.<id> status``), and mark it in
   again. It then creates its PGs anew, each next to the ones that it will merge
   with.
#. Repeat this for the other OSDs that stop a merge, or for all.
#. Set ``pg_num``.

If there is no other OSD that can take the PGs in the meantime, destroy the OSD
and create it again instead.

An OSD that was down does not have a say, and may find that the merge has been
done, while its own PGs are in different shards. ``finish_merge_source()`` then
marks the source as incomplete and hands it to the target. The target takes such
a source for missing, and is incomplete after the merge, as with
:ref:`missing_participants`, so it is backfilled.

``ShardServices::start_pg_removal()`` removes the objects and the collection of
the source in the background. That may take a while, and the OSD can not use a
new map before all of its PGs have handled it, so the merge does not wait. But
a PG with the same id can only be created when the old one is gone. If the
target is split again before that, the split waits for the removal, and the
whole OSD waits with it for the new map. That takes a pool whose ``pg_num`` goes
down and up again within that time.

If the OSD stops during the removal, the source is still there at the next
start:

* If the target has not merged yet, the merge begins anew. If the source is gone
  already, an empty PG takes its place.
* If the target has merged, ``PGShardManager::create_missing_merge_pgs()`` finds
  that its epoch is past the merge, and continues with the removal. The target
  may be gone as well, if it was the source of a later merge. Then the epoch of
  the PG that it was merged into counts.

Cleanup
-------
After ``complete_rctx()``, the target releases its ``local_shared_foreign_ptr``
references; source PG objects are destroyed on their ``birth_shard``.

When the OSD finishes consuming a new OSDMap in ``OSD::committed_osd_maps()``,
``OSDSingletonState::prune_sent_ready_to_merge()`` drops ``sent_ready_to_merge_source``
entries (and stale ``pools_merge_stopped_reported`` pool ids) for PGs that no
longer exist in the committed map, mirroring classic ``OSD::consume_map()``.
