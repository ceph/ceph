.. _rados-crush-map:

============
 CRUSH Maps
============

.. meta::
   :description: Place OSDs and buckets in the CRUSH hierarchy, set device classes, create and delete rules, and manage weight sets, tunables and primary affinity.
   :ceph-page-type: procedure

The :abbr:`CRUSH (Controlled Replication Under Scalable Hashing)` algorithm
computes where Ceph stores and retrieves data. The :term:`CRUSH` map is a
hierarchy of buckets with :term:`OSDs <Ceph OSD>` at the leaves, plus
:term:`CRUSH rules <CRUSH rule>` that spread object replicas or shards across
failure domains. The tasks on this page change the hierarchy, device classes,
rules, weight sets and tunables of a running cluster.

Prerequisites
=============

- A running Ceph cluster.
- A host where the ``ceph`` command reaches the cluster with a
  :term:`keyring <Keyring>` whose Monitor capabilities allow write access to
  ``osd`` commands, such as the ``client.admin`` keyring. Every
  ``ceph osd crush`` command that changes the CRUSH map needs this access. See
  :ref:`user-management`.
- For a change of tunables and for MSR rules, the release of every client
  that connects to the cluster. The ``ceph features`` command reports it.
- For a rule written by hand, such as the rules in `Custom CRUSH Rules`_, the
  ``crushtool`` command. See :ref:`rados-crush-map-edits`.

CRUSH Location
==============

The location of an OSD within the CRUSH map's hierarchy is referred to as its
``CRUSH location``. A CRUSH location is a list of key-value pairs. For example,
an OSD in a particular row, rack, chassis and host, under the ``default`` CRUSH
root (as on most clusters), has the following CRUSH location::

  root=default row=row11 rack=rack451 chassis=chassis1138 host=host1701

.. note::

   #. The order of the keys does not matter.
   #. The key name (left of ``=``) must be a valid CRUSH ``type``. See
      :ref:`crush_map_default_types`. The types can be customized by
      modifying the CRUSH map.

To set the CRUSH location of an OSD, set the ``crush_location`` option in the
central configuration database, for example:

.. prompt:: bash #

   ceph config set osd.1701 crush_location "root=default row=row11 rack=rack451 chassis=chassis1138 host=host1701"

OSDs read the central configuration before they work out their location, so the
option applies at their next start.

If the OSDs do not run in containers, you can instead add the option to the
legacy ``ceph.conf`` file on the host of the OSD, for example::

   crush_location = root=default row=row11 rack=rack451 chassis=chassis1138 host=host1701

.. note:: If you set ``crush_location``, include ``root=default``, because
   existing CRUSH rules refer to it.

When this option has been added, every time the OSD starts it verifies that it
is in the lowest-level bucket of this location (usually its host) and moves
itself there if it is not. An OSD that is already in that bucket does not move,
even if the bucket is in another rack or row. To move the bucket, see
`Moving a Bucket`_.

To disable this automatic CRUSH map management, run the following command:

.. prompt:: bash #

   ceph config set osd osd_crush_update_on_start false

If the OSDs do not run in containers, you can instead add the following to the
``[osd]`` section of the legacy ``ceph.conf`` file::

   osd_crush_update_on_start = false

This is unnecessary in most cases.

If ``crush_location`` is not set explicitly, OSDs use a default of
``root=default host=HOSTNAME``, where the host name is the output of the
``hostname -s`` command.

Custom location hooks
---------------------

A custom location hook generates a more complete CRUSH location when a daemon
starts. This is useful when some location fields are not known at the time the
central configuration is set or the legacy ``ceph.conf`` file is written (for
example, the fields ``rack`` or ``datacenter`` when a single configuration is
deployed across multiple data centers), or when an OSD's host can change, for
example when its drive moves to another host. Since the hook runs at each
start, the OSD moves itself at its next restart while
``osd_crush_update_on_start`` is ``true``.

If a host moves to another rack, move its bucket as described in
`Moving a Bucket`_. An OSD that is already in its host bucket does not move,
whatever rack the hook prints.

The hook runs when the daemon starts, and only when ``crush_location`` is not
set. If ``crush_location`` is set, it is used and the hook does not run.
Clients that read the location hook configuration, including ``radosgw``,
``rbd-mirror``, ``ceph-fuse`` and ``rados``, also run the hook when they
start. If the hook cannot be read or run, fails, times out or prints a
location that does not parse, the daemon or client exits at start.

To enable the hook, set ``crush_location_hook`` to the path of an executable
file (often a script) in the central configuration database, for example:

.. prompt:: bash #

   ceph config set osd crush_location_hook /path/to/customized-ceph-crush-location

If the OSDs do not run in containers, you can instead add the option to the
legacy ``ceph.conf`` file::

   crush_location_hook = /path/to/customized-ceph-crush-location

On a cluster that cephadm deployed, OSDs run in containers, and the root file
system of the host is mounted at ``/rootfs`` in each OSD container. Before you
set the option, put the script and any file that it reads on every OSD host,
readable by every user (the script also executable). Begin their paths with
``/rootfs``, both in the option and in the script, for example
``/rootfs/etc/rack``.

Ceph runs the hook with arguments that include the following::

  --id ID --type TYPE

The hook should ignore arguments that it does not use. Here ``ID`` is the
daemon identifier or (in the case of OSDs) the OSD number, and ``TYPE`` is
the daemon type: ``osd``, ``mds``, ``mgr``, ``mon``, or ``client`` for a
client. The hook outputs a single line to ``stdout`` that contains the CRUSH
location description. :confval:`crush_location_hook_timeout` limits how long
the hook can run, in seconds.

For example, a simple hook that specifies a rack location via a value in the
file ``/etc/rack`` (assuming it contains no spaces) might be as follows::

  #!/bin/sh
  echo "root=default rack=$(cat /etc/rack) host=$(hostname -s)"

.. confval:: crush_location_hook_timeout


CRUSH structure
===============

The CRUSH map consists of (1) a hierarchy that describes the physical topology
of the cluster and (2) a set of rules that defines data placement policy. The
hierarchy has devices (OSDs) at the leaves and internal nodes corresponding to
other physical features or groupings: hosts, racks, rows, data centers, and so
on. The rules determine how replicas are placed in terms of that hierarchy (for
example, 'three replicas in different racks').

Because CRUSH computes storage locations algorithmically, Ceph clients
communicate with OSDs directly rather than through a centralized server or
broker. Ceph therefore avoids a single point of failure, a performance
bottleneck, and a physical limit to its scalability. For a detailed discussion
of CRUSH, see
`CRUSH - Controlled, Scalable, Decentralized Placement of Replicated Data`_.

By reflecting the physical organization of the installation, the hierarchy
lets CRUSH model (and thereby address) the potential for correlated device
failures. Factors relevant to the hierarchy include chassis, racks, physical
proximity, a shared power source, shared networking, and failure domains.
CRUSH placement policies then distribute object replicas or shards across
failure domains while maintaining the desired distribution. For example, to
address the possibility of concurrent failures, it might be desirable to ensure
that data replicas are on devices that reside in or rely upon different
shelves, racks, power supplies, controllers, or physical locations.

With the default CRUSH location of each OSD (see `CRUSH Location`_) and the
configured CRUSH failure domain, replicas or erasure-code shards are
distributed across hosts, so that the failure of a single host or other kinds
of failures do not affect availability. For larger clusters, choose the
failure domain carefully: see `Creating a rule for a replicated pool`_.

Devices
-------

Devices are individual OSDs that store data (usually one device for each
storage drive).  Devices are identified by an ``id`` (a non-negative integer)
and a ``name`` (usually ``osd.N``, where ``N`` is the device's ``id``).

By default, every OSD has a *device class* that CRUSH rules can target. Device
classes are especially useful when mixing device types within hosts. See
`Device classes`_.

.. _crush_map_default_types:

Types and Buckets
-----------------

"Bucket", in the context of CRUSH, is a term for any of the internal nodes in
the hierarchy: hosts, racks, rows, and so on. The CRUSH map defines a series of
*types* that are used to identify these nodes. Default types include:

- ``osd``
- ``host``
- ``chassis``
- ``rack``
- ``row``
- ``pdu``
- ``pod``
- ``room``
- ``datacenter``
- ``zone``
- ``region``
- ``root``

Most clusters use only a handful of these types, and other types can be defined
as needed.

The hierarchy is built with devices (normally of type ``osd``) at the leaves
and non-device types as the internal nodes. The root node is of type ``root``.
For example:


.. ditaa::

                        +-----------------+ 
                        |{o}root default  |
                        +--------+--------+     
                                 |
                 +---------------+---------------+
                 |                               |
          +------+------+                 +------+------+
          |{o}host foo  |                 |{o}host bar  | 
          +------+------+                 +------+------+
                 |                               |
         +-------+-------+               +-------+-------+
         |               |               |               |
   +-----+-----+   +-----+-----+   +-----+-----+   +-----+-----+
   |   osd.0   |   |   osd.1   |   |   osd.2   |   |   osd.3   | 
   +-----------+   +-----------+   +-----------+   +-----------+


Each node (device or bucket) in the hierarchy has a *weight* that indicates the
relative proportion of the total data that should be stored by that device or
hierarchy subtree. Weights are set at the leaves, indicating the size of the
device. These weights automatically sum in an 'up the tree' direction: that is,
the weight of the ``root`` node will be the sum of the weights of all devices
contained under it. Weights are typically measured in tebibytes (TiB). Very
large clusters scale the stored weights down to fit; see :ref:`weight-shift`.

To get a simple view of the cluster's CRUSH hierarchy, including weights, run
the following command:

.. prompt:: bash $

   ceph osd tree

Rules
-----

CRUSH rules define policy governing how data is distributed across the devices
in the hierarchy. The rules define placement as well as replication strategies
or distribution policies that allow you to specify exactly how CRUSH places
data replicas. For example, you might create one rule selecting a pair of
targets for two-way mirroring, another rule for selecting three targets in two
different data centers for three-way replication, and yet another rule for
erasure coding across six storage devices. For a detailed discussion of CRUSH
rules, see **Section 3.2** of `CRUSH - Controlled, Scalable, Decentralized
Placement of Replicated Data`_.

CRUSH rules can be created via the command-line by specifying the *pool type*
that they will govern (replicated or erasure coded), the *failure domain*, and
optionally a *device class*.  In rare cases, CRUSH rules must be created by
manually editing the CRUSH map.
For more information, see :ref:`rados-crush-map-edits`.

To see the rules that are defined for the cluster, run the following command:

.. prompt:: bash $

   ceph osd crush rule ls

To view the contents of the rules, run the following command:

.. prompt:: bash $

   ceph osd crush rule dump

.. _device_classes:

Device classes
--------------

Each OSD gets a device *class* automatically. When an OSD starts, it sets its
own class, unless the CRUSH map already gives it one. It uses the class stored
on the OSD, if there is one. Otherwise it uses the type of its device: ``hdd``
if the kernel reports the device as rotational, and ``ssd`` if it does not.
NVMe devices also get ``ssd``: only the SPDK NVMe driver or an administrator
sets the ``nvme`` class. To stop OSDs from setting their class at start, set
``osd_class_update_on_start`` (default ``true``) to ``false``.

The names of device classes are arbitrary. An administrator can specify the
class when an OSD is created, for example with ``crush_device_class`` in a
cephadm OSD service specification, or change it later with the commands below.

To explicitly set the device class of one or more OSDs, run a command of the
following form:

.. prompt:: bash $

   ceph osd crush set-device-class <class> <osd-name> [...]

Once a device class has been set, it cannot be changed to another class until
the old class is unset. To remove the old class of one or more OSDs, run a
command of the following form:

.. prompt:: bash $

   ceph osd crush rm-device-class <osd-name> [...]

This restriction allows administrators to set device classes that won't be
changed on OSD restart or by a script.

To create a placement rule that targets a specific device class, run a command
of the following form:

.. prompt:: bash $

   ceph osd crush rule create-replicated <rule-name> <root> <failure-domain> <class>

For the parameters of this command, see `Creating a rule for a replicated
pool`_.

.. warning:: Changing the CRUSH rule of a pool can move the pool's data to the
   devices that the new rule selects.

To apply the new placement rule to a specific pool, run a command of the
following form:

.. prompt:: bash $

   ceph osd pool set <pool-name> crush_rule <rule-name>

Device classes are implemented by creating one or more "shadow" CRUSH
hierarchies.  For each device class in use, there will be a shadow hierarchy
that contains only devices of that class. CRUSH rules can then distribute data
across the relevant shadow hierarchy.  This approach is fully backward
compatible with older Ceph clients. To view the CRUSH hierarchy with shadow
items displayed, run the following command:

.. prompt:: bash #

   ceph osd crush tree --show-shadow

Some older clusters that were created before the Luminous release rely on
manually crafted CRUSH maps to maintain per-device-type hierarchies. For these
clusters, there is a *reclassify* tool available that can help them transition
to device classes without triggering unwanted data movement (see
:ref:`crush-reclassify`).

Weight sets
-----------

A *weight set* is an alternative set of weights to use when calculating data
placement. The normal weights associated with each device in the CRUSH map are
set in accordance with the device size and indicate how much data should be
stored where. However, because CRUSH is a probabilistic pseudorandom placement
process, there is always some variation from this ideal distribution (in the
same way that rolling a die sixty times will likely not result in exactly ten
ones and ten sixes). Weight sets allow the cluster to perform numerical
optimization based on the specifics of your cluster (for example: hierarchy,
pools) to achieve a balanced distribution.

Ceph supports two types of weight sets:

.. list-table::
   :header-rows: 1
   :widths: 12 30 28 30

   * - Weight set
     - What it holds
     - Clients
     - What it can correct
   * - **compat**
     - A single alternative set of weights for each device and each node in
       the cluster.
     - Backward compatible with previous versions of Ceph: older clients can
       still connect to the cluster when a compat weight set is being used to
       balance data.
     - Not all anomalies. For example, PGs for different pools might be of
       different sizes and have different load levels, but are mostly treated
       alike by the balancer.
   * - **per-pool**
     - A weight set for each data pool. Weights can be adjusted for each
       position of placement.
     - Every client, server and daemon must support per-pool weight sets.
       See `Creating per-pool weight sets`_.
     - Placement can be optimized for each data pool, and the optimizer can
       correct for a skew of data toward devices and buckets with small weights
       relative to their peers.

The skew toward items with small weights does not depend on the size of the
cluster. It arises whenever a
rule places the replicas or shards of a PG on items of unequal weight, for
example hosts or racks: when a draw lands on an item that the PG already uses,
CRUSH draws again, and because larger items are more likely to have been
chosen already, the extra draws favor the smaller items. The skew is greater
when the items differ more in weight and when there are few items relative to
the number of replicas or shards. For example, if an erasure-coded pool with
six shards per PG uses a ``rack`` failure domain with eight racks, three of
which have half the weight of the other five, then each of the three smaller
racks receives about 30% more data than its weight calls for.

When weight sets are in use, the output of ``ceph osd crush tree`` shows the
weights associated with each node in the hierarchy in a separate column,
labeled either as ``(compat)`` or as the pool name.

If both *compat* and *per-pool* weight sets are in use, data placement for a
particular pool will use its own per-pool weight set if present. If only
*compat* weight sets are in use, data placement will use the compat weight set.
If neither are in use, data placement will use the normal CRUSH weights.

Weight sets can be set up and adjusted manually. The ``ceph-mgr`` *balancer*
module can also create and adjust the compat weight set automatically, but
only in its ``crush-compat`` mode. Its default ``upmap`` mode does not create
or adjust weight sets, and no mode manages per-pool weight sets. See
:ref:`balancer`.

Modifying the CRUSH map
=======================

.. warning:: Commands that change where an OSD or a bucket sits in the
   hierarchy, a CRUSH weight, or a weight set can move data. On a cluster that
   already stores a great deal of data, they can move much of it. Watch
   ``ceph -s`` until backfill has finished, and consider throttling recovery
   and backfill for large changes.

.. _addosd:

Adding/Moving an OSD
--------------------

.. note:: Under normal conditions, OSDs automatically add themselves to the
   CRUSH map when they are created. The commands in this section are rarely
   needed. If cephadm or another orchestrator, such as Rook, manages the
   cluster, it is best to add OSDs through the orchestrator instead of with
   these commands. For cephadm, see :ref:`cephadm-deploy-osds`.

To add an OSD to the CRUSH map of a running cluster, run a command of the
following form:

.. prompt:: bash #

   ceph osd crush add {name} {weight} root={root} [{bucket-type}={bucket-name} ...]

To move or reweight an OSD that is already in the CRUSH map, run a command of
the following form:

.. prompt:: bash $

   ceph osd crush set {name} {weight} root={root} [{bucket-type}={bucket-name} ...]

``ceph osd crush set`` fails for an OSD that is not in the CRUSH map. Both
commands fail for an OSD that does not exist in the OSD map. Their parameters
are as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``name``
     - The full name of the OSD.
     - String
     - Yes
     - ``osd.1701``
   * - ``weight``
     - The CRUSH weight of the OSD. See :confval:`osd_crush_initial_weight`.
     - Double
     - Yes
     - ``2.0``
   * - ``root``
     - The root of the CRUSH hierarchy in which the OSD resides (normally
       ``default``).
     - Key-value pair
     - Yes
     - ``root=default``
   * - Location
     - The OSD's CRUSH location below the root, as pairs of a bucket type and a
       bucket name. See `CRUSH Location`_.
     - Key-value pairs
     - No
     - ``datacenter=A room=room1 row=row11 rack=rack451 host=host1701``

In the following example, the command moves ``osd.1701``, which is already in
the CRUSH map, to a new location and sets its CRUSH weight to ``1.0``:

.. prompt:: bash $

   ceph osd crush set osd.1701 1.0 root=default datacenter=A room=room1 row=row11 rack=rack451 host=host1701


Adjusting OSD weight
--------------------

.. note:: Under normal conditions, OSDs automatically add themselves to the
   CRUSH map with the correct weight when they are created. The command in this
   section is rarely needed.

To adjust an OSD's CRUSH weight in a running cluster, run a command of the
following form:

.. prompt:: bash $

   ceph osd crush reweight {name} {weight}

Its parameters are as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``name``
     - The full name of the OSD.
     - String
     - Yes
     - ``osd.1701``
   * - ``weight``
     - The CRUSH weight of the OSD.
     - Double
     - Yes
     - ``2.0``


.. _removeosd:

Removing an OSD
---------------

.. note:: OSDs are normally removed from the CRUSH map as a result of the
   ``ceph osd purge`` command. This command is rarely needed.

To remove an OSD from the CRUSH map of a running cluster, run a command of the
following form:

.. prompt:: bash $

   ceph osd crush rm {name}

``ceph osd crush remove`` is a deprecated name for the same command. Its
parameter is as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``name``
     - The full name of the OSD.
     - String
     - Yes
     - ``osd.1701``


Adding a CRUSH Bucket
---------------------

.. note:: Buckets are implicitly created when an OSD is added and the command
   that creates it specifies a ``{bucket-type}={bucket-name}`` as part of the
   OSD's location (provided that a bucket with that name does not already
   exist). The command in this section is typically used when manually
   adjusting the structure of the hierarchy after OSDs have already been
   created. One use of this command is to move a series of hosts to a new
   rack-level bucket.  Another use of this command is to add new ``host``
   buckets (OSD nodes) to a dummy ``root`` so that the buckets don't receive
   any data until they are ready to receive data. When they are ready, move the
   buckets to the ``default`` root or to any other root as described below.

To add a bucket in the CRUSH map of a running cluster, run a command of the
following form:

.. prompt:: bash $

   ceph osd crush add-bucket {bucket-name} {bucket-type} [{bucket-type}={bucket-name} ...]

With the optional location, the command also places the new bucket in the
hierarchy. Without it, the new bucket has no parent. The parameters are as
follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``bucket-name``
     - The full name of the bucket.
     - String
     - Yes
     - ``rack451``
   * - ``bucket-type``
     - The type of the bucket. This type must already exist in the CRUSH
       hierarchy.
     - String
     - Yes
     - ``rack``
   * - Location
     - The bucket's location in the CRUSH hierarchy.
     - Key-value pairs
     - No
     - ``root=default row=row11``

In the following example, the command adds the ``rack451`` bucket to the
CRUSH map with no parent:

.. prompt:: bash $

   ceph osd crush add-bucket rack451 rack

The command prints ``added bucket rack451 type rack to crush map``.

Moving a Bucket
---------------

To move a bucket to a different location or position in the CRUSH map
hierarchy, run a command of the following form:

.. prompt:: bash $

   ceph osd crush move {bucket-name} {bucket-type}={bucket-name} [...]

Its parameters are as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``bucket-name``
     - The name of the bucket that you are moving.
     - String
     - Yes
     - ``host1701``
   * - Location
     - The bucket's new location in the CRUSH hierarchy.
     - Key-value pairs
     - Yes
     - ``datacenter=A room=room1 row=row11 rack=rack451``

Renaming a bucket
-----------------

To rename a bucket while maintaining its position in the CRUSH map hierarchy,
run a command of the following form:

.. prompt:: bash #

   ceph osd crush rename-bucket {oldname} {newname}

Swapping Buckets
----------------

To exchange the positions of two buckets in the CRUSH hierarchy in a single
step, run a command of the following form:

.. prompt:: bash $

   ceph osd crush swap-bucket {source-bucket} {dest-bucket} [--yes-i-really-mean-it]

The two buckets trade places: the name, contents, and weight of each bucket
move to the other bucket's position in the hierarchy. Bucket IDs do not
change. Because the swap is a single CRUSH map update, data moves once, from
the OSDs that were under ``{dest-bucket}`` to the OSDs that were under
``{source-bucket}``.

By default, the Monitor refuses the swap unless ``{source-bucket}`` is an
orphan (that is, it has no parent in the hierarchy) and both buckets use the
same bucket algorithm. Pass ``--yes-i-really-mean-it`` to override either
check. Neither bucket can be an ancestor of the other, and both arguments must
be buckets, not OSDs.

The usual use is to replace a set of OSDs with new ones without draining the
old OSDs to the rest of the cluster first. The same steps replace a rack, with
buckets of type ``rack``. For example, to replace the OSDs of ``host1701``
with the OSDs of a new host, ``host1702``:

#. Add the new host as a bucket that is not attached to the hierarchy:

   .. prompt:: bash $

      ceph osd crush add-bucket host1702 host

   The command prints ``added bucket host1702 type host to crush map``.

#. Provision the OSDs of the new host.

#. Swap the new bucket with the bucket that it replaces:

   .. prompt:: bash $

      ceph osd crush swap-bucket host1702 host1701

   The command prints ``swapped bucket of host1702 to host1701``. The new OSDs
   take over the old bucket's position, and the old OSDs are left
   in an unattached bucket from which they can be removed once the data has
   migrated.

The parameters of ``ceph osd crush swap-bucket`` are as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``source-bucket``
     - The bucket whose contents take over the position of ``dest-bucket``.
       Normally an orphan bucket.
     - String
     - Yes
     - ``host1702``
   * - ``dest-bucket``
     - The bucket that ``source-bucket`` replaces in the hierarchy.
     - String
     - Yes
     - ``host1701``

Removing a Bucket
-----------------

.. note:: A bucket must already be empty before it is removed from the CRUSH
   hierarchy. In other words, there must not be OSDs or any other CRUSH buckets
   within it. A bucket that a CRUSH rule names in a ``take`` step cannot be
   removed either. The Monitor does not check whether the rules in use can
   still place every replica or shard on the buckets that are left, so check
   this before you empty a bucket.

To remove a bucket from the CRUSH hierarchy, run a command of the following
form:

.. prompt:: bash $

   ceph osd crush rm {bucket-name}

Its parameter is as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``bucket-name``
     - The name of the bucket that is being removed.
     - String
     - Yes
     - ``rack451``

In the following example, the command removes the ``rack451`` bucket from the
hierarchy:

.. prompt:: bash $

   ceph osd crush rm rack451

Creating a compat weight set
----------------------------

.. note:: The ``balancer`` module creates the compat weight set when its mode
   is set to ``crush-compat``, and adjusts it when it balances in that mode.
   Its default mode, ``upmap``, does not use a compat weight set. See
   :ref:`balancer`.

Weight sets can be created only when every bucket in the CRUSH map uses the
``straw2`` algorithm. Otherwise the commands that create a weight set fail
with "crush map contains one or more bucket(s) that are not straw2". See
`hammer (CRUSH_V4)`_ to convert the buckets.

To create a *compat* weight set, run the following command:

.. prompt:: bash $

   ceph osd crush weight-set create-compat

To adjust the weights of the compat weight set, run a command of the following
form:

.. prompt:: bash $

   ceph osd crush weight-set reweight-compat {name} {weight}

To destroy the compat weight set, run the following command:

.. prompt:: bash $

   ceph osd crush weight-set rm-compat

Creating per-pool weight sets
-----------------------------

.. note:: ``ceph osd crush weight-set create`` fails if
   ``require_min_compat_client`` is set to a release older than ``luminous``.
   New clusters start with ``luminous``. To check the setting, run
   ``ceph osd get-require-min-compat-client``.

To create a weight set for a specific pool, run a command of the following
form:

.. prompt:: bash $

   ceph osd crush weight-set create {pool-name} {mode}

Its parameters are as follows:

.. list-table::
   :header-rows: 1
   :widths: 15 40 15 10 20

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``pool-name``
     - The name of a RADOS pool.
     - String
     - Yes
     - ``pool1701``
   * - ``mode``
     - Either ``flat`` or ``positional``. A *flat* weight set has a single
       weight for each device or bucket. A *positional* weight set has a
       potentially different weight for each position in the resulting
       placement mapping. For example: if a pool has a replica count of ``3``,
       then a positional weight set will have three weights for each device
       and bucket.
     - String
     - Yes
     - ``flat``

To adjust the weight of an item in a weight set, run a command of the following
form:

.. prompt:: bash $

   ceph osd crush weight-set reweight {pool-name} {item-name} {weight [...]}

To list existing weight sets, run the following command:

.. prompt:: bash $

   ceph osd crush weight-set ls

To remove a weight set, run a command of the following form:

.. prompt:: bash $

   ceph osd crush weight-set rm {pool-name}


Creating a rule for a replicated pool
-------------------------------------

When you create a CRUSH rule for a replicated pool, you must choose a
failure domain. For example, if you select a
failure domain of ``host``, then CRUSH will ensure that each replica of the
data is stored on a unique host.  Alternatively, if you select a failure domain
of ``rack``, then each replica of the data will be stored in a different rack.
Choose the failure domain according to the size of the cluster and its CRUSH
topology. For example, distributing replicas across racks is typical for mid-
to large-sized clusters. :ref:`fdcalc` shows how the CRUSH weights of the
failure domains limit the raw capacity that a pool can use.

The entire cluster hierarchy is typically nested beneath a root node that is
named ``default``. If you have customized your hierarchy, you might want to
create a rule nested beneath some other node in the hierarchy.  In creating
this rule for the customized hierarchy, the node type doesn't matter, and in
particular the rule does not have to be nested beneath a ``root`` node.

It is possible to create a rule that restricts data placement to a specific
*class* of device. OSDs set their own class (see `Device classes`_), and these
device classes can be customized. One might set the ``device class`` of OSDs
to ``nvme`` to distinguish them from SATA SSDs, or one might set them to
something arbitrary like ``ssd-testing`` or ``ssd-ethel`` so that rules and
pools can be flexibly constrained to use (or avoid using) specific subsets of
OSDs based on specific requirements.

To create a rule for a replicated pool, run a command of the following form:

.. prompt:: bash $

   ceph osd crush rule create-replicated {name} {root} {failure-domain-type} [{class}]

Its parameters are as follows:

.. list-table::
   :header-rows: 1
   :widths: 20 40 15 10 15

   * - Parameter
     - Description
     - Type
     - Required
     - Example
   * - ``name``
     - The name of the rule.
     - String
     - Yes
     - ``rule1701``
   * - ``root``
     - The name of the CRUSH bucket under which data is to be placed.
     - String
     - Yes
     - ``default``
   * - ``failure-domain-type``
     - The CRUSH bucket type within which anti-affinity is enforced for
       placement.
     - String
     - Yes
     - ``rack``
   * - ``class``
     - The device class on which data is to be placed.
     - String
     - No
     - ``ssd``

Creating a rule for an erasure-coded pool
-----------------------------------------

For an erasure-coded pool, similar decisions need to be made: what the failure
domain is, which node in the hierarchy data will be placed under (usually
``default``), and whether placement is restricted to a specific device class.
However, erasure-code pools are created in a different way: there is a need to
construct them carefully with reference to the erasure code plugin in use. For
this reason, these decisions must be incorporated into the **erasure-code
profile**.  A CRUSH rule will then be created from the erasure-code profile,
either explicitly or automatically when the profile is used to create a pool.

To list the erasure-code profiles, run the following command:

.. prompt:: bash $

   ceph osd erasure-code-profile ls

To view a specific existing profile, run a command of the following form:

.. prompt:: bash $

   ceph osd erasure-code-profile get {profile-name}

Under normal conditions, profiles should never be modified; instead, a new
profile should be created and used when creating either a new pool or a new
rule for an existing pool.

An erasure-code profile consists of a set of key-value pairs. Most of these
key-value pairs govern the behavior of the erasure code that encodes data in
the pool. However, key-value pairs that begin with ``crush-`` govern the CRUSH
rule that is created.

The relevant erasure-code profile properties are as follows:

.. list-table::
   :header-rows: 1
   :widths: 30 50 20

   * - Profile key
     - What it sets
     - Default
   * - ``crush-root``
     - The name of the CRUSH root under which to place data.
     - ``default``
   * - ``crush-failure-domain``
     - The CRUSH bucket type used in the distribution of erasure-coded shards.
     - ``host``
   * - ``crush-osds-per-failure-domain``
     - The maximum number of OSDs to place in each failure domain. Using a
       value greater than one will cause a CRUSH MSR rule to be created (see
       `CRUSH MSR Rules`_), and then ``crush-num-failure-domains`` must also
       be specified.
     - ``0``, which places one OSD in each failure domain, as ``1`` does
   * - ``crush-num-failure-domains``
     - The number of failure domains to map. Must be specified if
       ``crush-osds-per-failure-domain`` is greater than one. With ``0``, the
       rule maps as many failure domains as the pool has shards.
     - ``0``
   * - ``crush-device-class``
     - The device class on which to place data.
     - None, which means that all devices are used.
   * - ``crush-zone-failure-domain``
     - The CRUSH bucket type of the zones of a pool or rule over more than one
       zone. This key is available in Vampire and later.
     - :confval:`osd_pool_default_zone_failure_domain`
   * - ``k`` and ``m`` (and, for the ``lrc`` plugin, ``l``)
     - The number of erasure-code shards, which affects the resulting CRUSH
       rule.
     -

After a profile is defined, you can create a CRUSH rule by running a command of
the following form. The ``{num_zones}`` argument is available in Vampire and
later. If you omit ``{profile-name}``, the rule uses the profile named
``default``:

.. prompt:: bash $

   ceph osd crush rule create-erasure {name} [{profile-name}] [{num_zones}]

``num_zones`` (default ``1``) is the number of zones that the rule spans. A
rule over more than one zone places the ``k+m`` shards in each of
``num_zones`` buckets of the profile's ``crush-zone-failure-domain`` type, or
of :confval:`osd_pool_default_zone_failure_domain` if the profile does not set
one.

.. note:: When creating a new pool, it is not necessary to create the rule
   explicitly. If only the erasure-code profile is specified and the rule
   argument is omitted, then Ceph will create the CRUSH rule automatically.

Replicated CRUSH rules over zones
---------------------------------

Ceph generates a CRUSH rule for each replicated pool that is stretched over
zones without being given one: by ``ceph osd pool create {pool-name}
--num_zones 2``, by ``ceph osd pool set {pool-name} num_zones 2``, and by
``ceph mon enable_stretch_mode``. The generated
rule has this form, from the pool's ``replica`` and the
:confval:`osd_pool_default_root`, :confval:`osd_pool_default_zone_failure_domain`,
:confval:`osd_pool_default_osd_failure_domain` and
:confval:`osd_pool_default_class` defaults, unless the command gives them::

   rule {pool-name} {
      id 2
      type replicated
      step take {root}
      step choose firstn {num_zones} type {zone_failure_domain}
      step chooseleaf firstn {replica} type {osd_failure_domain}
      step emit
   }

If ``{osd_failure_domain}`` is ``osd``, the rule uses ``step choose firstn``
instead of ``step chooseleaf firstn``.

A rule shared by several pools, or a rule over three or more zones for an
individual stretch pool (see :ref:`individual_stretch_pools`), is written by hand: get the
CRUSH map with ``ceph osd getcrushmap``, decompile it with ``crushtool -d``, add
a rule of the form above with an unused ``id``, compile it with ``crushtool
-c`` and set it with ``ceph osd setcrushmap``.

.. _rados-crush-msr-rules:

CRUSH MSR Rules
---------------

Creating an erasure-code profile with a ``crush-osds-per-failure-domain``
value greater than one will cause a CRUSH MSR rule type to be created
instead of a normal CRUSH rule.  Normal crush rules cannot retry prior
steps when an out OSD is encountered and rely on CHOOSELEAF steps to
permit moving OSDs to new hosts.  However, CHOOSELEAF rules don't
support more than a single OSD per failure domain.  MSR rules, new in
Squid, support multiple OSDs per failure domain by retrying all prior
steps when an out OSD is encountered.  Using MSR rules requires that
OSDs and clients are required to support the CRUSH_MSR feature bit
(Squid or newer).


Deleting rules
--------------

The Monitors delete a rule automatically when the last pool that uses it is
deleted or given another rule, unless it is the default replicated rule. To
delete a rule that no pool uses, run a command of the following form:

.. prompt:: bash $

   ceph osd crush rule rm {rule-name}

.. _weight-shift:

Weight shift
============

CRUSH weights have no unit: placement depends only on the ratios between them.
By convention, an OSD's weight is its capacity in TiB, so that a 4 TiB OSD has
a weight of 4.0.

CRUSH stores each weight as a 32-bit fixed-point number with 16 integer bits
and 16 fractional bits (a "16.16" format), and a bucket's weight is the sum of
everything below it. A bucket's weight can be at most 65535.0, or 32767.0 if
another bucket contains it. At 1.0 per TiB, that limits a single ``root`` to
about 65 PiB.

The CRUSH map's ``weight_shift`` raises that limit: a stored weight of 1.0
stands for ``2^weight_shift`` TiB, and raising the shift by one halves every
stored weight. Placement depends only on the ratios between weights, so this
moves no data (apart from rounding each weight to the nearest raw unit), and
clients need no support for it.

The CLI is unaffected: ``ceph osd tree``, ``ceph osd df`` and ``ceph osd crush
reweight`` always use 1.0 per TiB. Only the raw weights shown by ``crushtool``
and ``ceph osd crush dump`` are scaled.

The shift is 0 by default. The Monitors raise it when added capacity would
overflow a bucket, and log a message when they do. There is one shift for the
whole CRUSH map: the Monitors check every bucket, including those under other
roots, buckets linked under more than one parent, and the shadow buckets of
device classes, and a new shift rescales them all. This requires
``require_osd_release`` to be set to a release that supports ``weight_shift``,
because every Monitor and OSD must be able to store it.

To see the current value:

.. prompt:: bash $

   ceph osd crush dump | jq '.weight_shift, .weight_unit_bytes'

To set it manually ahead of a large expansion, enter a command of the
following form:

.. prompt:: bash $

   ceph osd crush set-weight-shift {shift}

The shift can be 0 to 16. Setting it fails with ``EPERM`` until
``require_osd_release`` supports it, and lowering it fails with ``ERANGE`` if
the weights would no longer fit.

The limit on a single device's weight applies to the stored weight, so the
largest device grows with the shift: ``crushtool`` accepts devices up to 1000
TiB at a shift of 0, and up to 16000 TiB at a shift of 4.

.. note:: When editing a CRUSH map by hand, keep the ``tunable weight_shift``
   line that ``crushtool -d`` emits. Without it, every weight in the map would
   stand for a different capacity. ``ceph osd setcrushmap`` refuses such a map
   unless ``--yes-i-really-mean-it`` is passed.


.. _crush-map-tunables:

Tunables
========

The CRUSH algorithm that is used to calculate the placement of data has been
improved over time. To support changes in behavior, Ceph provides sets of
tunables that determine which legacy or optimal version of CRUSH is used.

To use newer tunables, all Ceph clients and daemons must support the new
major release of CRUSH. For this reason, the tunables come in ``profiles``
that are named after the Ceph version in which they were introduced. For
example, the ``firefly`` tunables were first supported by the Firefly release
and do not work with older clients (for example, clients running Dumpling).
After a cluster's tunables profile is changed from a legacy set to a newer or
``optimal`` set, the ``ceph-mon`` and ``ceph-osd`` daemons refuse connections
from older clients that do not support the new CRUSH features.

.. _non-optimal-tunables-warning:

Clearing the Legacy Tunables Warning
------------------------------------

Ceph raises the ``OLD_CRUSH_TUNABLES`` health warning,
``crush map has legacy tunables (require {release}, min is {minimum})``, when
the oldest release that the CRUSH map requires is older than
:confval:`mon_crush_min_required_version` (default ``hammer``) and
:confval:`mon_warn_on_legacy_crush_tunables` is ``true``.

Ceph also raises the ``OLD_CRUSH_STRAW_CALC_VERSION`` health warning,
``crush map has straw_calc_version=0``, unless
:confval:`mon_warn_on_crush_straw_calc_version_zero` is ``false``. To clear
it, run the following command (see `straw_calc_version tunable`_ for its
migration impact):

.. prompt:: bash #

   ceph osd crush set-tunable straw_calc_version 1

There are two different ways to clear ``OLD_CRUSH_TUNABLES``:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Choice
     - Effect
   * - Apply optimal tunables, the values of the
       :ref:`default profile <rados_operations_crush_map_default_profile_definition>`
     - Data moves, possibly a great deal (see the migration impact of each
       profile below). Clients that do not support the new values cannot
       connect: for example, CephFS or RBD kernel clients older than Linux
       kernel v4.5, or ``librados`` clients older than Jewel.
   * - Silence the warning
     - CRUSH does not change, and no data moves.

Applying the optimal tunables is generally preferred, but take special care
where data movement might affect performance: for example, in production
clusters.

To apply the optimal tunables:

#. Record the current values of the tunables:

   .. prompt:: bash #

      ceph osd crush show-tunables

   The output includes the ``profile``, ``straw_calc_version``,
   ``optimal_tunables``, ``legacy_tunables`` and ``minimum_required_version``
   fields. Note the values of ``profile`` and ``straw_calc_version``.

#. Apply the optimal tunables:

   .. warning:: This command moves data and stops clients that do not support
      the new values from connecting. See the table above.

   .. prompt:: bash #

      ceph osd crush tunables optimal

   Run ``ceph osd crush show-tunables`` again: ``optimal_tunables`` is now
   ``1``, and ``profile`` is ``jewel``.

#. If the new values generate too much load for the cluster to handle,
   unacceptably slow the operation of the cluster, or cause a
   client-compatibility problem, go back to the profile that you recorded in
   the first step:

   .. prompt:: bash #

      ceph osd crush tunables {PROFILE}

   The ``argonaut`` and ``legacy`` profiles are the same: both set the
   argonaut values and set ``straw_calc_version`` to ``0``. The ``bobtail``,
   ``firefly``, ``hammer`` and ``jewel`` profiles do not change
   ``straw_calc_version``. If ``straw_calc_version`` now differs from the value
   that you recorded, restore it with
   ``ceph osd crush set-tunable straw_calc_version {VALUE}``.
   If ``show-tunables`` reports the profile ``unknown``, no single profile
   restores the previous values.

To silence the warning without making any changes to CRUSH, set the option
for the Monitors in the central configuration database:

.. prompt:: bash #

   ceph config set mon mon_warn_on_legacy_crush_tunables false

Tuning CRUSH
------------

- Adjusting the values of CRUSH tunables will result in the shift of one or
  more PGs from one storage node to another. If the Ceph cluster is already
  storing a great deal of data, be prepared for significant data movement.
- When the ``ceph-osd`` and ``ceph-mon`` daemons get the updated map, they
  immediately begin rejecting new connections from clients that do not support
  the new feature. However, already-connected clients are effectively
  grandfathered in, and any of these clients that do not support the new
  feature will malfunction.
- If the CRUSH tunables are set to newer (non-legacy) values and subsequently
  reverted to the legacy values, ``ceph-osd`` daemons will not be required to
  support any of the newer CRUSH features associated with the newer
  (non-legacy) values. However, the OSD peering process requires the
  examination and understanding of old maps, which is why the warning below
  applies.

The simplest way to adjust CRUSH tunables is to apply them in matched sets
known as *profiles*. Ceph supports the following profiles:

.. _rados_operations_crush_map_default_profile_definition:

.. _client-versions-that-support-crush-tunables2:

.. _client-versions-that-support-crush-tunables3:

.. _client-versions-that-support-crush-v4:

.. _client-versions-that-support-crush-tunables5:

.. list-table::
   :header-rows: 1
   :widths: 14 38 16 16 16

   * - Profile
     - Values
     - CRUSH feature
     - Ceph clients
     - Kernel clients (CephFS and RBD)
   * - ``legacy`` and ``argonaut``: the legacy behavior from
       `argonaut (legacy)`_ and earlier
     - ``choose_local_tries`` 2, ``choose_local_fallback_tries`` 5,
       ``choose_total_tries`` 19, ``chooseleaf_descend_once`` 0,
       ``chooseleaf_vary_r`` 0, ``chooseleaf_stable`` 0; ``straw2`` buckets
       not allowed; ``straw_calc_version`` 0. Both names set the same values.
     - None
     - All
     - All
   * - ``bobtail``: the values supported by the
       `bobtail (CRUSH_TUNABLES2)`_ release
     - ``choose_local_tries`` 0, ``choose_local_fallback_tries`` 0,
       ``choose_total_tries`` 50, ``chooseleaf_descend_once`` 1,
       ``chooseleaf_vary_r`` 0, ``chooseleaf_stable`` 0; ``straw2`` buckets
       not allowed; ``straw_calc_version`` unchanged.
     - CRUSH_TUNABLES2
     - v0.55 and later, including Bobtail (v0.56.x)
     - Linux kernel v3.9 and later
   * - ``firefly``: the values supported by the
       `firefly (CRUSH_TUNABLES3)`_ release
     - As ``bobtail``, with ``chooseleaf_vary_r`` 1.
     - CRUSH_TUNABLES3
     - v0.78 (Firefly) and later
     - Linux kernel v3.15 and later
   * - ``hammer``: the values supported by the `hammer (CRUSH_V4)`_ release
     - As ``firefly``, with ``straw2`` buckets allowed.
     - CRUSH_V4
     - v0.94 (Hammer) and later
     - Linux kernel v4.1 and later
   * - ``jewel``: the values supported by the `jewel (CRUSH_TUNABLES5)`_
       release
     - As ``hammer``, with ``chooseleaf_stable`` 1.
     - CRUSH_TUNABLES5
     - v10.2.0 (Jewel) and later
     - Linux kernel v4.5 and later
   * - ``optimal``: the best values for the current version of Ceph
     - The ``jewel`` values, with ``straw_calc_version`` 1.
     - CRUSH_TUNABLES5
     - v10.2.0 (Jewel) and later
     - Linux kernel v4.5 and later
   * - ``default``: the default values of a new cluster that has been
       installed from scratch
     - The same values as ``optimal``.
     - CRUSH_TUNABLES5
     - v10.2.0 (Jewel) and later
     - Linux kernel v4.5 and later

.. warning:: Applying a profile might trigger a great deal of data movement.
   Consult release notes and documentation before changing the profile on a
   running cluster. Consider throttling recovery and backfill parameters in
   order to limit the backfill resulting from a specific change. If the
   cluster has previously used non-legacy CRUSH values, do not run old
   versions of the ``ceph-osd`` daemon, even if the latest version of the map
   has been reverted so as to use the legacy defaults.

To apply a profile to a running cluster, run a command of the following form:

.. prompt:: bash $

   ceph osd crush tunables {PROFILE}

argonaut (legacy)
-----------------

The legacy CRUSH behavior used by Argonaut and older releases has known
problems, such as PGs that map to too few OSDs. Each of the profiles described
below fixes some of these problems.

bobtail (CRUSH_TUNABLES2)
-------------------------

The ``bobtail`` tunable profile provides the following improvements:

- For hierarchies with a small number of devices in leaf buckets, some PGs
  might map to fewer than the desired number of replicas, resulting in
  ``undersized`` PGs.  This is known to happen in the case of hierarchies with
  ``host`` nodes that have a small number of OSDs (1 to 3) nested beneath each
  host.

- For large clusters, a small percentage of PGs might map to fewer than the
  desired number of OSDs. This is known to happen when there are multiple
  hierarchy layers in use (for example, ``row``, ``rack``, ``host``,
  ``osd``).

- When one or more OSDs are marked ``out``, data tends to be redistributed
  to nearby OSDs instead of across the entire hierarchy.

The tunables introduced in the Bobtail release are as follows:

.. list-table::
   :header-rows: 1
   :widths: 30 12 12 46

   * - Tunable
     - Legacy
     - Optimal
     - What it does
   * - ``choose_local_tries``
     - ``2``
     - ``0``
     - Number of local retries.
   * - ``choose_local_fallback_tries``
     - ``5``
     - ``0``
     - Number of local retries that fall back to an exhaustive search of the
       bucket.
   * - ``choose_total_tries``
     - ``19``
     - ``50``
     - Total number of attempts to choose an item. Subsequent testing
       indicates that ``50`` is appropriate for typical clusters. For
       large or unusual clusters, an even larger value might be necessary.
   * - ``chooseleaf_descend_once``
     - ``0``
     - ``1``
     - Whether a recursive ``chooseleaf`` attempt will retry, or try only once
       and allow the original placement to retry.

Migration impact: moving from the ``argonaut`` tunables to the ``bobtail``
tunables triggers a moderate amount of data movement. Use caution on a cluster
that is already populated with data.

firefly (CRUSH_TUNABLES3)
-------------------------

chooseleaf_vary_r
~~~~~~~~~~~~~~~~~

This ``firefly`` tunable profile fixes a problem with ``chooseleaf`` CRUSH step
behavior. This problem arose when a large fraction of OSDs were marked
``out``, which resulted in PG mappings with too few OSDs.

This profile was introduced in the Firefly release, and adds a new tunable as
follows:

- ``chooseleaf_vary_r``: Whether a recursive chooseleaf attempt will start
  with a non-zero value of ``r``, as determined by the number of attempts the
  parent has already made. The legacy default value is ``0``, but with this
  value CRUSH is sometimes unable to find a mapping. The optimal value (in
  terms of computational cost and correctness) is ``1``.

Migration impact: for existing clusters that store a great deal of data,
changing this tunable from ``0`` to ``1`` will trigger a large amount of data
migration; a value of ``4`` or ``5`` will allow CRUSH to still find a valid
mapping and will cause less data to move.

straw_calc_version tunable
~~~~~~~~~~~~~~~~~~~~~~~~~~

There were problems with the internal weights calculated and stored in the
CRUSH map for ``straw`` algorithm buckets. When there were buckets with a CRUSH
weight of ``0`` or with a mix of different and unique weights, CRUSH would
distribute data incorrectly (that is, not in proportion to the weights).

This tunable, introduced in the Firefly release, is as follows:

- ``straw_calc_version``: A value of ``0`` preserves the old, broken
  internal-weight calculation; a value of ``1`` fixes the problem.

Migration impact: changing this tunable to a value of ``1`` and then adjusting
a straw bucket (either by adding, removing, or reweighting an item or by using
the reweight-all command) can trigger a small to moderate amount of data
movement provided that the cluster has hit one of the problematic conditions.

Changing this tunable does not change clients' minimum Ceph or kernel release.
``ceph osd crush set-tunable straw_calc_version 1`` sets it alone, without
changing the other tunables (see `Clearing the Legacy Tunables Warning`_).

hammer (CRUSH_V4)
-----------------

The ``hammer`` tunable profile does not affect the mapping of existing CRUSH
maps simply by changing the profile. However:

- There is a new bucket algorithm supported: ``straw2``. This new algorithm
  fixes several limitations in the original ``straw``. More specifically, the
  old ``straw`` buckets would change some mappings that should not have
  changed when a weight was adjusted, while ``straw2`` achieves the original
  goal of changing mappings only to or from the bucket item whose weight has
  changed.

- The ``straw2`` type is the default type for any newly created buckets.

- A CRUSH map that has a ``straw2`` bucket requires the ``hammer`` release.
  This does not raise ``OLD_CRUSH_TUNABLES``, because the default
  :confval:`mon_crush_min_required_version` is ``hammer``.

Migration impact: changing a bucket type from ``straw`` to ``straw2`` will
trigger a small amount of data movement, depending on how much the bucket
items' weights vary from each other. When the weights are all the same no data
will move, and the more variance there is in the weights the more movement
there will be.

To convert every ``straw`` bucket in the CRUSH map to ``straw2``, run the
following command:

.. prompt:: bash #

   ceph osd crush set-all-straw-buckets-to-straw2

jewel (CRUSH_TUNABLES5)
-----------------------

The ``jewel`` tunable profile improves the overall behavior of CRUSH. As a
result, fewer mappings change when an OSD is marked ``out`` of
the cluster. This improvement results in significantly less data movement.

The new tunable introduced in the Jewel release is as follows:

- ``chooseleaf_stable``: Determines whether a recursive chooseleaf attempt
  will use a better value for an inner loop that greatly reduces the number of
  mapping changes when an OSD is marked ``out``. The legacy value is ``0``,
  and the new value of ``1`` uses the new approach.

Migration impact: changing this value on an existing cluster will result in a
very large amount of data movement because nearly every PG mapping is likely
to change.

Tuning Primary OSD Selection
============================

When a Ceph client reads or writes data, it first contacts the primary OSD in
each affected PG's acting set. By default, the first OSD in the acting set is
the primary OSD (also known as the "lead OSD"). For example, in the acting set
``[2, 3, 4]``, ``osd.2`` is listed first and is therefore the primary OSD.
However, sometimes it is clear that an OSD is not well suited to act as the
lead as compared with other OSDs (for example, if the OSD has a slow drive or a
slow controller). To prevent performance bottlenecks (especially on read
operations) and at the same time maximize the utilization of your hardware, you
can influence the selection of the primary OSD either by adjusting "primary
affinity" values, or by crafting a CRUSH rule that selects OSDs that are better
suited to act as the lead rather than other OSDs.

To determine whether tuning Ceph's selection of primary OSDs will improve
cluster performance, pool redundancy strategy must be taken into account. For
replicated pools, this tuning can be especially useful, because by default read
operations are served from the primary OSD of each PG. For erasure-coded pools,
however, the speed of read operations can be increased by enabling **fast
read** (see :ref:`pool-settings` and :ref:`fast_read <fast_read>`).

.. _rados_ops_primary_affinity:

Primary Affinity
----------------

**Primary affinity** is a characteristic of an OSD that governs the likelihood
that a given OSD will be selected as the primary OSD in a given acting set.

A common case for adjusting primary affinity is a cluster with a mix of drive
sizes or speeds: for example, some older racks with 1.9 TB SATA SSDs and some
newer racks with 3.84 TB SATA SSDs. The latter will on average be assigned
twice the number of PGs and will thus serve twice the number of write and read
operations, so they will be busier than the former. In such a scenario, you
might make a rough assignment of primary affinity as inversely proportional to
OSD size. Such an assignment will not be 100% optimal, but it can readily
achieve a 15% improvement in overall read throughput by means of a more even
utilization of SATA interface bandwidth and CPU cycles. This 15% improvement
was achieved on an actual Ceph cluster.

By default, every Ceph OSD has a primary affinity value of ``1``. In a cluster
in which every OSD has this default value, all OSDs are equally likely to act
as a primary OSD.

By reducing the value of a Ceph OSD's primary affinity, you make CRUSH less
likely to select the OSD as primary in a PG's acting set. To change the weight
value associated with a specific OSD's primary affinity, run a command of the
following form:

.. prompt:: bash $

   ceph osd primary-affinity <osd-id> <weight>

The primary affinity of an OSD can be set to any real number in the range
``[0-1]`` inclusive, where ``0`` indicates that the OSD is used as primary only
if no other OSD in the acting set is selected, and ``1`` indicates that the OSD
is maximally likely to be used as a primary. When the weight is between these
extremes, its value indicates roughly
how likely it is that CRUSH will select the OSD associated with it as a
primary.

The process by which CRUSH selects the lead OSD is not a mere function of a
simple probability determined by relative affinity values. Nevertheless,
measurable results can be achieved even with first-order approximations of
desirable primary affinity values.


Custom CRUSH Rules
------------------

Some clusters balance cost and performance by mixing SSDs and HDDs in the same
replicated pool. By setting the primary affinity of HDD OSDs to ``0``,
operations will be directed to an SSD OSD in each acting set. Alternatively,
you can define a CRUSH rule that always selects an SSD OSD as the primary OSD
and then selects HDDs for the remaining OSDs. Given this rule, each PG's acting
set will contain an SSD OSD as the primary and have the remaining OSDs on HDDs.
Such rules are added by editing the CRUSH map, with an ``id`` that no other
rule uses. See :ref:`rados-crush-map-edits`.

For example, see the following CRUSH rule::

    rule mixed_replicated_rule {
            id 11
            type replicated
            step take default class ssd
            step chooseleaf firstn 1 type host
            step emit
            step take default class hdd
            step chooseleaf firstn 0 type host
            step emit
    }

This rule chooses an SSD as the first OSD. For an ``N``-times replicated pool,
this rule maps each PG to the SSD OSD and to the first ``N-1`` HDD OSDs that
the second step chooses. The two steps choose hosts independently, so the SSD
OSD might be on the same host as one of the HDD OSDs.

To keep every replica on a different host, you might place SSDs and HDDs in
different hosts. However, taking this approach means that all client requests
will be received by hosts with SSDs. For this reason, it might be advisable to
have faster CPUs for SSD OSDs and more modest CPUs for HDD OSDs, since the
latter will under normal circumstances serve only replica writes and recovery
operations. Here
the CRUSH roots ``ssd_hosts`` and ``hdd_hosts`` are under a strict requirement
not to contain any of the same servers, as seen in the following CRUSH rule::

        rule mixed_replicated_rule_two {
               id 1
               type replicated
               step take ssd_hosts class ssd
               step chooseleaf firstn 1 type host
               step emit
               step take hdd_hosts class hdd
               step chooseleaf firstn -1 type host
               step emit
        }

.. note:: If a primary SSD OSD fails, then requests to the associated PG will
   be temporarily served from a slower HDD OSD until the PG's data has been
   replicated onto the replacement primary SSD OSD.

Verification
============

- Check the location and CRUSH weight of an OSD:

  .. prompt:: bash #

     ceph osd tree

  The OSD is listed under the buckets of its CRUSH location, with its CRUSH
  weight.

- Check the device class of an OSD:

  .. prompt:: bash #

     ceph osd crush get-device-class osd.1701

  The command prints the class. ``ceph osd crush tree --show-shadow`` also
  shows the shadow hierarchy of each device class in use.

- Check a rule and the pool that uses it:

  .. prompt:: bash #

     ceph osd crush rule dump rule1701

  .. prompt:: bash #

     ceph osd pool get pool1701 crush_rule

  The first command prints the steps of the rule, and the second prints the
  name of the rule that the pool uses.

- List the weight sets:

  .. prompt:: bash #

     ceph osd crush weight-set ls

  The output lists ``(compat)`` for the compat weight set and the name of
  each pool that has a per-pool weight set, one on each line.

- Check the tunables after a change:

  .. prompt:: bash #

     ceph osd crush show-tunables

  The ``profile`` and ``minimum_required_version`` fields show the new
  values.

- Check that the legacy tunables warnings are gone:

  .. prompt:: bash #

     ceph health detail

  The output shows neither ``OLD_CRUSH_TUNABLES`` nor
  ``OLD_CRUSH_STRAW_CALC_VERSION``.

- After a change that moves data, watch the cluster until backfill has
  finished:

  .. prompt:: bash #

     ceph -s

  No PGs are in the ``backfilling`` or ``backfill_wait`` state.

Troubleshooting
===============

- **"osd.<id> has already bound to class '<old-class>', can not reset class to
  '<new-class>'; use 'ceph osd crush rm-device-class <id>' to remove old class
  first"**, from ``ceph osd crush set-device-class``. The OSD already has a
  device class. Remove it with ``ceph osd crush rm-device-class``, then set the
  new class. See `Device classes`_.
- **"<name> does not exist. Create it before updating the crush map"**, from
  ``ceph osd crush add`` or ``ceph osd crush set``. The OSD does not exist in
  the OSD map. Create the OSD first. See :ref:`adding-and-removing-osds`.
- **"unable to set item id <id> name '<name>' weight <weight> at location
  <location>: does not exist"**, from ``ceph osd crush set``. The OSD is not
  yet in the CRUSH map. Add it with ``ceph osd crush add``. See
  :ref:`addosd`.
- **"source item <name> is not an orphan bucket; pass --yes-i-really-mean-it
  to proceed anyway" or "source bucket alg <alg> != dest bucket alg <alg>;
  pass --yes-i-really-mean-it to proceed anyway"**, from
  ``ceph osd crush swap-bucket``. The source bucket has a parent in the
  hierarchy, or the two buckets use different bucket algorithms. Swap from an
  orphan bucket that uses the same algorithm, or pass
  ``--yes-i-really-mean-it``. See `Swapping Buckets`_.
- **"crush rule <name> (<id>) is in use"**, from ``ceph osd crush rule rm``. A
  pool still uses the rule. Give each such pool another rule with
  ``ceph osd pool set {pool-name} crush_rule {rule-name}``, which can move its
  data.
- **ceph osd crush rm fails with ENOTEMPTY or EBUSY for a bucket.** The
  Monitor gives no message text. ``ENOTEMPTY`` means that the bucket still
  holds OSDs or other buckets, and ``EBUSY`` means that a CRUSH rule takes it.
  Move or remove what the bucket holds, or change the rules that take it, then
  remove the bucket. See `Removing a Bucket`_.
- **"new crush map requires client version <release> but
  require_min_compat_client is <release>"**, from ``ceph osd crush tunables``.
  The profile needs a newer client release than the cluster's
  ``require_min_compat_client`` setting. Check the releases of the connected
  clients with ``ceph features`` and the setting with
  ``ceph osd get-require-min-compat-client``. Choose a profile that the
  clients support, or upgrade the clients and raise the setting with
  ``ceph osd set-require-min-compat-client``.
- **"Could not change CRUSH: features <features> unsupported by:"** followed
  by ``the monitor cluster`` or a list of OSDs, from
  ``ceph osd crush tunables``. The Monitors or the listed OSDs do not support
  the features that the profile needs. Upgrade them, then apply the profile
  again. If nothing follows ``Could not change CRUSH:``, an OSD that changes
  state in the next OSD map, such as one that is starting, lacks the
  features. Wait a moment and run the command again. If that OSD is up, the
  message then names it.
- **An OSD returns to its old place in the hierarchy after a restart.** At
  every start, an OSD that is not in the lowest-level bucket of its CRUSH
  location (usually its host) moves itself there. The CRUSH location is the
  value of ``crush_location``, the output of the location hook, or the default
  ``root=default host=HOSTNAME``. Set ``crush_location`` to the new location,
  or set ``osd_crush_update_on_start`` to ``false``. See `CRUSH Location`_.
- **OLD_CRUSH_TUNABLES or OLD_CRUSH_STRAW_CALC_VERSION in ceph health
  detail.** See `Clearing the Legacy Tunables Warning`_.

Next Steps
==========

- Use a rule for a pool. See :ref:`rados_pools`.
- Balance data across OSDs. See :ref:`balancer`.
- Edit the CRUSH map by hand. See :ref:`rados-crush-map-edits`.
- Add or remove OSDs. See :ref:`adding-and-removing-osds`.

Additional Resources
====================

- :ref:`rados-crush-map-edits`
- :ref:`balancer`
- :ref:`upmap`
- :ref:`read_balancer`
- :ref:`erasure-code-profiles`
- :ref:`fdcalc`
- :ref:`individual_stretch_pools`
- :ref:`stretch_mode`
- :ref:`health-checks`
- :ref:`monitor-config-reference`
- :ref:`rados_config_pool_pg_crush_ref`
- :doc:`/dev/crush-msr`
- :doc:`/man/8/crushtool`
- :doc:`/cephadm/host-management`
- `CRUSH - Controlled, Scalable, Decentralized Placement of Replicated Data`_

.. _CRUSH - Controlled, Scalable, Decentralized Placement of Replicated Data: https://ceph.io/assets/pdfs/weil-crush-sc06.pdf
