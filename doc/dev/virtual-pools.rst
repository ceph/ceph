===============
 Virtual Pools
===============

.. note:: This describes a prototype. Nothing here is a stable interface, and
   the list of what is missing at the end is long.

Background
==========

Every pool has its own placement groups, and the number of PGs an OSD can carry
is limited: each PG costs memory, CPU for every OSDMap epoch, and peering work.
A cluster with many pools therefore has to spread a fixed budget of PGs over
them. Small pools end up with few PGs, which makes them unevenly distributed
and slow to recover, and the number of pools a cluster can have at all is
limited to some hundreds.

Most uses of "many pools" do not need separate placement. They need a separate
name, separate usage numbers, a quota, and a way to delete everything at once:
one pool per tenant, per Kubernetes storage class or per OpenStack project.

A virtual pool gives exactly that and no placement of its own. It is a named
set of RADOS namespaces in another pool, its *base pool*, and shares the base
pool's PGs, CRUSH rule, replication or erasure coding, and snapshots. Creating
a virtual pool creates no PGs.

What a client sees
==================

::

    ceph osd pool create-virtual <name> <base pool>
    ceph osd pool rm-virtual <name>
    ceph osd pool set-quota <name> max_objects|max_bytes <n>
    ceph osd pool get-quota <name>

A virtual pool has an id from the same sequence as pool ids and a name from the
same name space as pool names. Clients open it by name or id like any pool:
``rados -p <name>``, ``rbd create <name>/image``,
``rados_ioctx_create()``. It is listed by ``rados lspools`` and has its own row
in ``ceph df``, with the base pool in parentheses. Inside it, namespaces work
as in a real pool.

Design
======

OSDMap
------

The OSDMap has a table ``vpools``: id -> (base pool id, name), and three
smaller ones: ``vpool_quotas``, ``vpools_full`` (the ids that are over their
quota) and ``vpools_purging`` (removed virtual pools whose objects still have
to be deleted, with the epoch of the removal). A virtual pool costs about 26
bytes in the map plus its name. There is no ``pg_pool_t`` for it.

Object names
------------

An object ``(namespace N, name O)`` of virtual pool ``V`` is stored in the base
pool as ``(namespace "vpool.<V>/N", name O)``. The Objecter makes the
translation when it computes the target of an operation
(``Objecter::_calc_target``); from there on the operation is an ordinary one on
the base pool. OSDs do not translate names. Object listings are translated
back in librados: the prefix is removed, and a listing of all namespaces lists
the base pool and keeps the objects with the prefix.

Because the prefix contains the id and not the name, a virtual pool that is
removed and created again under the same name starts empty.

Usage
-----

Each PG counts objects and bytes per virtual pool in
``pg_stat_t::vpool_stats``, updated in the same place as the PG's other
statistics when a write commits. The manager sums them
(``PGMapDigest::vpool_sum``) for ``ceph df`` and for the quota check.

The per-PG numbers are signed and only their sum over the PGs of the base pool
is meaningful: when a PG splits, the child starts at zero for every virtual
pool its parent knows and the parent keeps the totals, since counting the
objects that moved would mean listing them. An entry in a PG's map, even at
zero, means "this PG may hold objects of that virtual pool". On a merge the
numbers are added.

Quota
-----

Quotas work as for pools: the monitor compares usage with the quota
(``OSDMonitor::update_pools_status``) and puts the id into ``vpools_full``.
Clients then block writes to that virtual pool, or get ``EDQUOT`` if they asked
for it with ``FULL_TRY``. OSDs check as well, in
``PrimaryLogPG::prepare_transaction``, so a client with an old map cannot
continue to write. Other virtual pools and the base pool are not affected.
As with pool quotas, usage can overshoot the limit by what is written until the
new map arrives.

Removal
-------

``rm-virtual`` removes the id from ``vpools``, so clients can no longer open
it, and adds it to ``vpools_purging``. Each primary PG of the base pool then
deletes the objects with that prefix in the background, as an item of the
OSD's operation queue: it lists the PG, deletes what it finds in batches
through the normal replicated-write path, and removes clones through the same
code as snapshot trimming. When a PG is done it records the epoch in its
statistics (``vpool_purged_epoch``); once every PG of the base pool reports an
epoch at or after the removal, the monitor drops the entry from
``vpools_purging``. A PG that changes primary or restarts in between starts its
scan again.

A base pool cannot be removed while it has virtual pools.

What is missing
===============

* **Compatibility.** There is no feature bit. A client or OSD that does not
  know about virtual pools must not see a map that has any; today nothing
  prevents that. The kernel clients are not changed.
* **Access control** has not been tested (the prototype was only run without
  cephx). An OSD sees an operation on the base pool in the translated
  namespace, so a capability would have to name
  ``pool=<base> namespace=vpool.<id>/*``; capabilities that name the virtual
  pool are not implemented.
* **Statistics.** Every write to a virtual pool makes the PG write its whole
  ``pg_info_t`` instead of the small fast-info update, because the per-pool
  counters are not part of the fast info. The counters also make each PG's
  statistics report larger by one entry per virtual pool that the PG has seen
  (about 3.8 KiB per PG with 300 virtual pools). They should move into
  per-PG omap keys that are written and reported only when they change.
* **Scrub** does not check or repair the per-pool counters.
* **Removal** scans the whole PG for every removal instead of once for a batch
  of removals, and it lists objects rather than using an index of what a
  virtual pool holds.
* **Pool snapshots**, ``rados cppool``, cache statistics, ``rados df`` and the
  manager modules that walk the pool list (autoscaler, balancer, Prometheus,
  dashboard) have not been looked at.
* **CephFS and RGW** on virtual pools have not been tried. RBD works,
  including clones between two virtual pools of one base pool and between a
  virtual pool and a real pool.
* Nothing limits the number of virtual pools, and nothing has been measured
  beyond 300 of them on a small test cluster.
