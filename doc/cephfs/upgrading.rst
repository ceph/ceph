.. _upgrade-mds-cluster:

Upgrading the MDS Cluster
=========================

.. meta::
   :description: Upgrade the MDS daemons of a CephFS cluster in the right order: turn off standby-replay, reduce each file system to one rank, upgrade and restart each MDS, then restore max_mds.
   :ceph-page-type: procedure

Currently the MDS cluster does not have built-in versioning or file system
flags to support seamless upgrades of the MDSs without potentially causing
assertions or other faults due to incompatible messages or other functional
differences. For this reason, it's necessary during any cluster upgrade to
reduce the number of active MDS for a file system to one first so that two
active MDS do not communicate with different versions.

The proper sequence for upgrading the MDS cluster is:

1. For each file system, disable and stop standby-replay daemons.

::

    ceph fs set <fs_name> allow_standby_replay false

In Pacific, the standby-replay daemons are stopped for you after running this
command. Older versions of Ceph require you to stop these daemons manually.

::

    ceph fs dump # find standby-replay daemons
    ceph mds fail mds.<X>


2. For each file system, reduce the number of ranks to 1:

::

    ceph fs set <fs_name> max_mds 1

This command can fail with ``EBUSY`` while a rank drains or is drained (see
:ref:`cephfs-drain`). Clear each drain first, and wait until each rank is
``up:active``. This also applies to rank 0: while rank 0 drains or is
drained, its MDS daemon is in ``up:draining``.

3. Wait for cluster to stop non-zero ranks where only rank 0 is active and the rest are standbys.

::

    ceph status # wait for MDS to finish stopping

4. For each MDS, upgrade packages and restart. Note: to reduce failovers, it is
   recommended -- but not strictly necessary -- to first upgrade standby daemons.

::

    # use package manager to update cluster
    systemctl restart ceph-mds.target

5. For each file system, restore the previous max_mds and allow_standby_replay settings for your cluster:

::

    ceph fs set <fs_name> max_mds <old_max_mds>
    ceph fs set <fs_name> allow_standby_replay <old_allow_standby_replay>


Incompat features
-----------------

A release can add an incompat feature to the MDS map of a file system. After
a file system has a feature, an MDS daemon that does not support the feature
cannot hold a rank of the file system. The Monitors do not give a rank to
such an MDS daemon, and such an MDS daemon stops when it gets the MDS map. For
this reason, a downgrade of the MDS daemons of the file system is not
possible.

The Monitors add the features of an upgraded MDS daemon to a file system when
they give a rank to the MDS daemon in one of these conditions:

- The file system is down: it has no rank in the ``in`` set.
- The file system has one rank, and standby-replay is off.
- The file system has no running MDS daemon, and standby-replay is off.

The procedure above makes sure that the second condition occurs.

When a file system gets a feature, each MDS daemon of the file system that
does not support the feature stops. For example, if you increase ``max_mds``
while an MDS daemon of the older release holds rank 0, the Monitors give the
new rank to an upgraded standby daemon and add its features. Then the MDS
daemon of rank 0 stops. Do not increase ``max_mds`` until all MDS daemons run
the new release.

.. note:: You cannot use ``ceph fs drain`` during the upgrade to Vampire. The
   drain commands need all Monitors and all MDS daemons of the file system to
   run Vampire or later. Use them for later upgrades and for maintenance (see
   :ref:`cephfs-drain`). Clear each drain, also the drain of rank 0, and
   wait until each rank is ``up:active``, before you start a ``cephadm``
   upgrade. Otherwise, the command of the upgrade that sets ``max_mds`` to 1
   can fail with ``EBUSY``, and the upgrade pauses. With the ``fail_fs``
   option, the upgrade waits for each rank that is not ``up:active``, also
   for rank 0 in ``up:draining``, and pauses after 10 minutes (see
   :doc:`/cephadm/upgrade`).

The Vampire release adds the incompat feature ``fragmented root directory``.
This feature lets the MDS fragment the root directory (see
:ref:`cephfs-root-dirfrags`). The drain of rank 0 needs this feature (see
:ref:`cephfs-drain-rank-0`). To show the features of a file system, run this
command:

::

    ceph fs compat show <fs_name>

.. warning:: Do not remove the feature with ``ceph fs compat <fs_name>
   rm_incompat 13``. Then an MDS daemon of an older release can hold a rank of
   the file system, but it cannot read a fragmented root directory.
