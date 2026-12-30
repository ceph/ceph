.. _rados-crush-map-edits:

================================
 Manually Editing the CRUSH Map
================================

.. meta::
   :description: Get, decompile, edit, compile, test and set a CRUSH map by hand, look up the syntax of each section, and convert legacy SSD hierarchies to device classes.
   :ceph-page-type: procedure

This procedure changes the :term:`CRUSH` map in a text editor. It is an
advanced task, for changes that no ``ceph osd crush`` command can make, such
as a :term:`CRUSH rule` written by hand or a ``set_choose_tries`` step. For
all other changes, see :ref:`rados-crush-map`.

Work through these sections in order:

#. :ref:`getcrushmap`
#. :ref:`decompilecrushmap`
#. :ref:`editcrushmap`
#. :ref:`compilecrushmap`
#. :ref:`testcrushmap`
#. :ref:`setcrushmap`

Prerequisites
=============

- A running Ceph cluster.
- A host where the ``ceph`` command reaches the cluster with a
  :term:`keyring <Keyring>` whose Monitor capabilities allow write access to
  ``osd`` commands, such as the ``client.admin`` keyring.
  ``ceph osd getcrushmap`` is an ``osd`` read command, and
  ``ceph osd setcrushmap`` is an ``osd`` write command. See
  :ref:`user-management`.
- The ``crushtool`` command. It comes with the ``ceph-base`` package, and
  ``cephadm shell`` provides it (see :ref:`cephadm-enable-cli`). The shell
  runs in a container that is removed when you exit, so files that you write
  outside a directory mounted from the host are lost. To persist the CRUSH
  map files on the host, start the shell with
  ``cephadm shell --mount {directory}`` and work in the mounted directory:
  for example, ``cephadm shell --mount /root/crush1701`` makes the host
  directory ``/root/crush1701`` appear as ``/mnt/crush1701`` in the
  container.
- For an edit that needs newer client features, such as a change of tunables
  or an MSR rule, the release of every client that connects to the cluster.
  The ``ceph features`` command reports it. See :ref:`crush-map-tunables`.
- A time when data movement is acceptable. A new CRUSH map can move data as
  soon as it is set.

.. _getcrushmap:

Get the CRUSH Map
=================

#. Get the CRUSH map of the cluster and write it to a file:

   .. prompt:: bash #

      ceph osd getcrushmap -o crush1701.bin

   Ceph writes (``-o``) the compiled CRUSH map to ``crush1701.bin``, and the
   command prints the version of the CRUSH map, a whole number. Note the
   number: :ref:`setcrushmap` uses it. Because the map is compiled, you must
   decompile it before you can edit it.

.. _decompilecrushmap:

Decompile the CRUSH Map
=======================

#. Decompile the map into a text file:

   .. prompt:: bash #

      crushtool -d crush1701.bin -o crush1701.txt

   The command prints nothing on success. ``crush1701.txt`` starts with the
   line ``# begin crush map``, followed by the sections that `Sections`_
   lists.

.. _editcrushmap:

Edit the CRUSH Map
==================

.. warning:: Keep the ``tunable`` lines at the top of the file. The
   decompiled map lists only the tunables whose values differ from the
   legacy values, and the compiler starts from the legacy values. If you
   delete a ``tunable`` line, that tunable returns to its legacy value in the
   compiled map.

#. Open ``crush1701.txt`` in a text editor, and change at least one of these
   sections:

   - The devices. See :ref:`crushmapdevices`.
   - The buckets. See :ref:`crushmapbuckets`.
   - The rules. See :ref:`crushmaprules`.

   As you edit, follow these rules:

   - Do not change the ``id`` lines that the decompiled map marks
     ``# do not change unnecessarily``.
   - Give a new rule an ``id`` and a name that no other rule uses.
   - Keep the sections in this order: tunables, devices and types, then
     buckets, then rules, then ``choose_args``. The compiler stops with
     ``buckets must be defined before rules`` when a bucket follows a rule.

.. _compilecrushmap:

Recompile the CRUSH Map
=======================

#. Compile the edited map:

   .. prompt:: bash #

      crushtool -c crush1701.txt -o crush1701-new.bin

   The command prints nothing on success. With ``-v``, it prints what it
   parses and ends with ``wrote crush map to crush1701-new.bin``. If the file
   has a syntax error, the command prints
   ``crush1701.txt:{line} error: parse error at '{text}'`` and writes no map.
   See `Troubleshooting`_.

.. _testcrushmap:

Test the CRUSH Map
==================

Both steps run ``crushtool`` on local files. They change nothing in the
cluster.

#. Check that the edited rule maps every input to enough
   :term:`OSDs <Ceph OSD>`:

   .. prompt:: bash #

      crushtool -i crush1701-new.bin --test --show-bad-mappings \
         --rule {rule-id} --num-rep {pool-size}

   ``{rule-id}`` is the ``id`` of the rule in ``crush1701.txt``, and
   ``{pool-size}`` is the ``size`` of a pool that uses the rule. By default,
   ``crushtool`` tests the inputs ``0`` to ``1023``; ``--min-x`` and
   ``--max-x`` change the range. The command prints nothing when every input
   maps to ``{pool-size}`` OSDs. Otherwise, it prints one line for each input
   that fails, in this form:

   .. code-block:: none

      bad mapping rule {rule-id} x {x} num_rep {pool-size} result [{osd-ids}]

   For a ``firstn`` rule, the result list is shorter than ``{pool-size}``. For
   an ``indep`` rule, a position that CRUSH could not fill holds
   ``2147483647`` (no OSD found). ``crushtool`` treats every device in the map
   as ``in`` with a reweight of 1.0, so the test ignores the reweights and the
   ``out`` state of the OSDs in the cluster.

#. Compare the edited map with the map from the cluster:

   .. prompt:: bash #

      crushtool -i crush1701.bin --compare crush1701-new.bin \
         --num-rep {pool-size}

   For each rule of ``crush1701.bin``, the command prints a line in this
   form:

   .. code-block:: none

      rule {rule-id} had {changed}/{total} mismatched mappings ({ratio})

   The ratio is the share of the sampled inputs whose placement changes: an
   estimate of the share of placement groups that the new map remaps. An
   input counts as changed if its list of OSDs differs in any way, so less
   data than this share might move. The last line is
   ``maps appear equivalent`` when nothing changes, or
   ``warning: maps are NOT equivalent`` (with exit status 1) when anything
   changes. That warning is the expected result of an edit that is meant to
   move data. A rule that exists only in ``crush1701-new.bin`` is checked by
   the first step, not by this one.

For a worked example of these tests on a rule that needs more tries, see the
section "CRUSH Gives up too Soon" in
:doc:`/rados/troubleshooting/troubleshooting-pg`. For ``--compare`` after a
conversion to device classes, see `--compare flag`_.

.. _setcrushmap:

Set the CRUSH Map
=================

#. Load the compiled map into the cluster, with the version that
   :ref:`getcrushmap` printed:

   .. warning:: The new map takes effect at once, and data moves for every
      placement group whose placement changes. Once a map with newer features
      is set, the daemons refuse connections from older clients. See
      :ref:`crush-map-tunables`.

   .. prompt:: bash #

      ceph osd setcrushmap -i crush1701-new.bin {version}

   Ceph loads (``-i``) the compiled CRUSH map from the file that you name,
   and the command prints the new version of the CRUSH map. The ``{version}``
   argument is optional. With it, the Monitor refuses the map if the CRUSH map
   changed after you got it, and prints
   ``prior_version {version} != crush version {current}``.

   Before it accepts the map, the Monitor checks the map against
   ``require_min_compat_client`` and against the features of the Monitors
   and OSDs, checks that the rule of every pool exists and fits the pool's
   type, and runs a smoke test of the map, unless
   ``mon_osd_crush_smoke_test`` is ``false`` (the default is ``true``).

To check the result, see `Verification`_.

Sections
========

A decompiled CRUSH map has six main sections, in this order:

.. list-table::
   :header-rows: 1
   :widths: 15 55 30

   * - Section
     - What it holds
     - Where this page covers it
   * - tunables
     - The preamble at the top of the map: the *tunables* that are not part
       of legacy CRUSH behavior. Tunables correct old bugs, add
       optimizations, or carry other changes made over the years to improve
       CRUSH's behavior.
     - :ref:`editcrushmap`, `Manually Tuning CRUSH`_
   * - devices
     - One line for each OSD.
     - :ref:`crushmapdevices`
   * - types
     - The types of bucket that the hierarchy uses: its levels.
     - `CRUSH-Map Bucket Types`_
   * - buckets
     - The hierarchical aggregation of storage locations (for example, rows,
       racks, chassis, hosts) and their weights: each node of the hierarchy,
       its type, and the devices or other nodes that it contains.
     - :ref:`crushmapbuckets`
   * - rules
     - The policy for how data is distributed across devices in the
       hierarchy.
     - :ref:`crushmaprules`
   * - choose_args
     - Alternative weights for the hierarchy, adjusted to optimize data
       placement. A single ``choose_args`` map can serve the whole cluster,
       or there can be one map for each pool.
     - Not on this page. ``ceph osd crush weight-set`` commands manage them:
       see the Weight sets section of :ref:`rados-crush-map`.

For the order in which the compiler accepts the sections, see
:ref:`editcrushmap`.

.. _crushmapdevices:

CRUSH-Map Devices
=================

Devices are individual OSDs that store data. The devices section usually has
one device for each OSD daemon in the cluster. Each device has an ``id`` (a
non-negative integer) and a ``name`` (usually ``osd.N``, where ``N`` is the
device's ``id``).

.. _crush-map-device-class:

A device can also have a *device class*: for example, ``hdd`` or ``ssd``.
Device classes make it possible for CRUSH rules to target devices: a rule can
select only OSDs that match certain characteristics. For example, you might
want one RBD pool only on SSDs and another RBD pool only on HDDs. To set the
class of an OSD with a command, see :ref:`device_classes`.

Each line of the devices section takes this form:

.. code-block:: none

   device {num} {osd.name} [class {class}]

For example:

.. code-block:: none

   # devices
   device 0 osd.0 class ssd
   device 1 osd.1 class hdd
   device 2 osd.2
   device 3 osd.3

On a running cluster, ``ceph osd tree`` shows the class of each OSD in its
``CLASS`` column. ``ceph device ls`` lists physical storage devices with their
hosts, daemons and wear, not CRUSH devices.

In most cases, each device maps to a corresponding ``ceph-osd`` daemon. This
daemon might map to a single storage device, a pair of devices (for example,
one for data and one for the BlueStore DB or WAL), or in some cases a small
RAID device or a partition of a larger storage device.

CRUSH-Map Bucket Types
======================

The types section defines the types of bucket: the levels of the hierarchy.
The hierarchy has nodes and leaves. Node buckets (also known as non-leaf
buckets) typically represent physical locations, and aggregate other nodes or
leaves. Leaf buckets represent ``ceph-osd`` daemons and their storage media.

.. tip:: In the context of CRUSH, the term "bucket" refers to a node in the
   hierarchy (that is, to a location or a piece of physical hardware). In the
   context of RADOS Gateway APIs, however, the term "bucket" has a different
   meaning.

Each type takes this form:

.. code-block:: none

   # types
   type {num} {type-name}

To add a type, add a line under the list of types with ``type``, a unique
number and a name. By convention, there is exactly one leaf type, and it is
``type 0``. You can give the leaf type any name (for example: ``osd``,
``disk``, ``drive``, ``storage``).

A new cluster has these types:

.. code-block:: none

   # types
   type 0 osd
   type 1 host
   type 2 chassis
   type 3 rack
   type 4 row
   type 5 pdu
   type 6 pod
   type 7 room
   type 8 datacenter
   type 9 zone
   type 10 region
   type 11 root

.. _crushmapbuckets:

CRUSH-Map Bucket Hierarchy
==========================

To map placement groups (PGs) to OSDs across failure domains, a CRUSH map
defines a hierarchy of the types listed under ``# types``. The purpose of the
bucket hierarchy is to segregate the leaf nodes according to their failure
domains (for example: hosts, chassis, racks, power distribution units, pods,
rows, rooms, and data centers). Except for the leaf nodes that represent
OSDs, the hierarchy is arbitrary, and you can define it according to your
own needs.

We recommend adapting the CRUSH map to your hardware-naming conventions, and
using bucket names that clearly reflect the physical hardware. Clear names
make the cluster easier to administer, and problems easier to troubleshoot
when an OSD or other hardware malfunctions and the administrator needs
access to the physical hardware.

In the following example, the hierarchy has ``osd`` leaf buckets and two
buckets at the ``host`` level, which are in turn children of a ``rack``
bucket:

.. ditaa::
                          +-------------+
                          | {o}rack1701 |
                          +------+------+
                                 |
                 +---------------+---------------+
                 |                               |
          +------+------+                 +------+------+
          | {o}host1701 |                 | {o}host1702 |
          +------+------+                 +------+------+
                 |                               |
         +-------+-------+               +-------+-------+
         |               |               |               |
   +-----+-----+   +-----+-----+   +-----+-----+   +-----+-----+
   |   osd.0   |   |   osd.1   |   |   osd.2   |   |   osd.3   |
   +-----------+   +-----------+   +-----------+   +-----------+

.. note:: The higher type-number ``rack`` bucket aggregates the
   lower type-number ``host`` buckets, which in turn aggregate the
   ``osd`` buckets of type 0, the lowest level.

The leaf nodes are the storage devices that the devices section at the
beginning of the CRUSH map already declares, so there is no need to declare
them as buckets. The second-lowest bucket type in the hierarchy usually
aggregates the devices: usually the server that houses the storage devices.
In high-density environments, it is common to have multiple hosts or nodes in
a single chassis: blades or twins. Anticipate the consequences of a chassis
failure. For example, during the replacement of a chassis after a node
failure, all of the chassis's hosts and their OSDs are ``down`` and thus
unavailable. Avoid placing multiple replicas or shards of data within a
single such chassis, which in this case is a *failure domain*.

To declare a bucket, write its type, which the types section must define,
then a unique name made of letters, digits, hyphens (``-``), underscores
(``_``) and dots (``.``), then its lines in braces, in the order of this
table:

.. list-table::
   :header-rows: 1
   :widths: 35 15 50

   * - Line
     - Required
     - Meaning
   * - ``id {negative-integer}``
     - No
     - A unique ID for the bucket, a negative integer. If you omit it, the
       compiler assigns one.
   * - ``id {negative-integer} class {class}``
     - No
     - The ID of the bucket's shadow bucket for one device class. The
       decompiler writes one such line for each device class in use.
   * - ``alg {algorithm}``
     - Yes
     - The bucket algorithm: ``uniform``, ``list``, ``tree``, ``straw`` or
       ``straw2``. Usually ``straw2``. See `Bucket Algorithms`_.
   * - ``hash {hash}``
     - No
     - The hash: ``0`` or ``rjenkins1``, which are the same. Usually ``0``.
       See `Hash`_.
   * - ``item {item-name} [weight {weight}] [pos {position}]``
     - No, zero or more
     - An item of the bucket, a node bucket or a leaf, with its weight. The
       weight reflects the relative weight of the item. ``pos`` places the
       item at a fixed position in the bucket. See `Weighting Bucket Items`_.

To declare a node bucket, use the following syntax:

.. code-block:: none

   [bucket-type] [bucket-name] {
       id [a unique negative numeric ID]
       alg [the bucket algorithm: uniform | list | tree | straw | straw2 ]
       hash [the hash: 0 by default]
       item [item-name] weight [weight]
   }

A decompiled map shows the weight of a bucket only as a comment,
``# weight``.

For example, the following declares the two host buckets and the rack bucket
of the diagram above. The OSDs are declared as items within the host buckets:

.. code-block:: none

   host host1701 {
       id -1
       alg straw2
       hash 0
       item osd.0 weight 1.00
       item osd.1 weight 1.00
   }

   host host1702 {
       id -2
       alg straw2
       hash 0
       item osd.2 weight 1.00
       item osd.3 weight 1.00
   }

   rack rack1701 {
       id -3
       alg straw2
       hash 0
       item host1701 weight 2.00
       item host1702 weight 2.00
   }

.. note:: In this example, the rack bucket does not contain any OSDs. Instead,
   it contains lower-level host buckets and includes the sum of their weight in
   the item entry.

Bucket Algorithms
-----------------

Ceph supports five bucket algorithms. Each balances performance against
reorganization efficiency. If you are unsure which algorithm to use, use
``straw2``. For a more technical discussion than is offered here, see
**Section 3.4** of
`CRUSH - Controlled, Scalable, Decentralized Placement of Replicated Data`_.

.. list-table::
   :header-rows: 1
   :widths: 10 35 25 30

   * - Algorithm
     - How it chooses
     - Use it when
     - Data movement when items change
   * - ``uniform``
     - Maps replicas into the bucket in constant time.
     - All items have **exactly** the same weight: for example, machines
       with the same physical configuration that are commissioned or
       decommissioned in sets, as after a bulk purchase. Do not use it when
       devices have different weights.
     - Poor when items are added or removed.
   * - ``list``
     - Aggregates its items as a linked list, governed by the
       :abbr:`RUSH (Replication Under Scalable Hashing)`:sub:`P` algorithm.
       An object either moves to the newest item, with an appropriate
       probability, or stays on the older items as before.
     - The bucket **never shrinks or very rarely shrinks**.
     - Optimal when items are added. Removing items from the middle or the
       tail of the list can cause a significant amount of unnecessary data
       movement.
   * - ``tree``
     - A binary search tree, governed by the
       :abbr:`RUSH (Replication Under Scalable Hashing)`:sub:`T` algorithm.
       Placement time is O(log n). More efficient than ``list`` for
       buckets that contain many items.
     - Large sets of devices or nested buckets. However, ``tree`` has
       been buggy. Prefer ``straw2``.
     - Like ``list``, it divides and conquers: it either gives certain items
       precedence (for example, those at the beginning of a list) or avoids
       considering entire subtrees of items. That
       improves placement performance, but can reorganize data
       suboptimally when an item is added, removed or reweighted.
   * - ``straw``
     - All items in the bucket "compete" against each other for replica
       placement, through a process analogous to drawing straws.
     - Prefer ``straw2``, which improves on ``straw``.
     - Can move data between items when the weight of a neighbor changes.
   * - ``straw2``
     - Like ``straw``, all items compete by drawing straws.
     - The default choice, and when you are unsure.
     - Avoids data movement between items when neighbor weights change: when
       the weight of an item changes (including when it is added to or
       removed from the cluster), data moves only to or from that item.
       Neighbor weights are not taken into account.

The compiler rejects a ``uniform`` bucket whose items have different weights.
No tunables profile allows ``tree`` buckets. Buckets that ``ceph osd crush``
commands create get ``straw2`` when the map's tunables allow it.

Hash
----

Each bucket uses a hash algorithm. Ceph has one, ``rjenkins1``. To select it,
enter ``0`` as the hash setting (``hash 0``); ``hash rjenkins1`` is the same.

.. _weightingbucketitems:

Weighting Bucket Items
----------------------

Ceph stores bucket weights in 16.16 fixed point (steps of 1/65536), which
allows for fine-grained weighting. A weight is the relative difference
between device capacities. We recommend using ``1.00`` as the relative weight
for a 1 TiB storage device.
In such a scenario, a weight of ``0.50`` represents approximately 512 GiB, and
a weight of ``3.00`` represents approximately 3 TiB. By default, a new OSD
gets its size in TiB as its weight: see :confval:`osd_crush_initial_weight`.
Buckets higher in the CRUSH hierarchy have a weight that is the sum of the
weights of the leaf items that the bucket aggregates.

An ``item`` line without a weight gives the item a weight of ``1.00`` if it
is a device, or the total weight of the bucket if it is a bucket. The
compiler rejects a device weight above ``1000`` (``100`` in Umbrella and
earlier) and a bucket weight above ``65535``.

.. _crushmaprules:

CRUSH Map Rules
===============

A CRUSH rule defines how CRUSH places the data of a pool. A new cluster's
CRUSH map has one rule, ``replicated_rule``. A replicated pool that is
created without a rule uses the rule that
:confval:`osd_pool_default_crush_rule` names. Its default, ``-1``, means the
replicated rule with the lowest ID. If you
are running a large cluster, you might create many pools, and each of those
pools might have its own non-default CRUSH rule. In most cases, there is no
need to modify the default rule. For what rules do, see
:ref:`rados-crush-map`.

A normal CRUSH rule takes the following form:

.. code-block:: none

   rule <rulename> {

       id [a unique integer ID]
       type [replicated|erasure]
       step take <bucket-name> [class <device-class>]
       step [choose|chooseleaf] [firstn|indep] <N> type <bucket-type>
       step emit
   }

CRUSH MSR (Multi-Step Retry) rules are a distinct type of CRUSH rule that
supports retrying steps and provides better support for configurations that
require multiple OSDs within each failure domain. They need Squid or later.
See :ref:`rados-crush-msr-rules`. MSR rules take the following form:

.. code-block:: none

   rule <rulename> {

       id [a unique integer ID]
       type [msr_indep|msr_firstn]
       step take <bucket-name> [class <device-class>]
       step choosemsr <N> type <bucket-type>
       step emit
   }

The fields of a rule:

.. list-table::
   :header-rows: 1
   :widths: 10 50 15 25

   * - Field
     - Meaning
     - Required
     - Values
   * - ``id``
     - A unique integer that identifies the rule. Rules written for older
       releases might use the keyword ``ruleset`` instead.
     - Yes, no default
     - An integer that no other rule uses
   * - ``type``
     - The type of replication strategy that the rule enforces.
       ``msr_firstn`` and ``msr_indep`` are a distinct descent algorithm that
       supports retrying steps within the rule, and therefore multiple OSDs
       per failure domain.
     - Yes, no default
     - ``replicated``, ``erasure``, ``msr_firstn``, ``msr_indep``

Rules written for older releases might also hold ``min_size`` and
``max_size`` lines after ``type``. The compiler ignores them with a warning.

The steps of a rule:

.. list-table::
   :header-rows: 1
   :widths: 30 35 15 20

   * - Step
     - What it does
     - Follows
     - Example
   * - ``step take <bucket-name> [class <device-class>]``
     - Takes a bucket name and iterates down the tree. If the
       ``device-class`` argument is given, it must match a class assigned to
       OSDs within the cluster, and only devices of that class are included.
     - Required. Comes first, or after ``set_`` steps or ``step emit``.
     - ``step take default``
   * - ``step choose firstn|indep {num} type {bucket-type}``
     - Selects ``{num}`` buckets of the given type from within the current
       bucket. ``{num}`` is usually the number of replicas in the pool (the
       pool size).
     - ``step take`` or ``step choose``
     - ``step choose firstn 1 type row``
   * - ``step chooseleaf firstn|indep {num} type {bucket-type}``
     - Selects a set of buckets of the given type, and chooses a leaf node
       (that is, an OSD) from the subtree of each bucket in the set. The
       number of buckets in the set is usually the pool size. With
       ``chooseleaf``, there is no need to select a device in a separate
       step.
     - ``step take`` or ``step choose``
     - ``step chooseleaf firstn 0 type row``
   * - ``step choosemsr {num} type {bucket-type}``
     - Selects ``{num}`` buckets of the given type. The choose step that
       ``msr_firstn`` and ``msr_indep`` rules require: they must use
       ``choosemsr`` rather than ``choose`` or ``chooseleaf``.
     - ``step take`` or ``step choosemsr``; the last one precedes
       ``step emit``
     - ``step choosemsr 3 type host``
   * - ``step emit``
     - Outputs the current value on the top of the stack and empties the
       stack. Typically used at the end of a rule, but might also be used to
       choose from different trees in the same rule.
     - The last ``choose``, ``chooseleaf`` or ``choosemsr`` step
     - ``step emit``
   * - ``step set_choose_tries {n}``
     - Overrides the ``choose_total_tries`` tunable for this rule only.
     - Comes before the choose steps that it affects
     - ``step set_choose_tries 100``
   * - ``step set_chooseleaf_tries {n}``
     - Sets the number of tries that the ``chooseleaf`` steps of this rule
       make to find a leaf under each chosen bucket. Without it, a
       ``firstn`` step makes one try if the ``chooseleaf_descend_once``
       tunable is ``1`` (otherwise the number of choose tries), and an
       ``indep`` step makes one try.
     - Comes before the choose steps that it affects
     - ``step set_chooseleaf_tries 5``
   * - ``step set_choose_local_tries {n}``
     - Overrides the ``choose_local_tries`` tunable for this rule only.
     - Comes before the choose steps that it affects
     - ``step set_choose_local_tries 0``
   * - ``step set_choose_local_fallback_tries {n}``
     - Overrides the ``choose_local_fallback_tries`` tunable for this rule
       only.
     - Comes before the choose steps that it affects
     - ``step set_choose_local_fallback_tries 0``
   * - ``step set_chooseleaf_vary_r {n}``
     - Overrides the ``chooseleaf_vary_r`` tunable for this rule only.
     - Comes before the choose steps that it affects
     - ``step set_chooseleaf_vary_r 1``
   * - ``step set_chooseleaf_stable {n}``
     - Overrides the ``chooseleaf_stable`` tunable for this rule only.
     - Comes before the choose steps that it affects
     - ``step set_chooseleaf_stable 1``
   * - ``step set_msr_descents {n}``
     - Overrides the ``msr_descents`` tunable for this MSR rule only.
     - Comes first in an MSR rule, before ``step take``
     - ``step set_msr_descents 100``
   * - ``step set_msr_collision_tries {n}``
     - Overrides the ``msr_collision_tries`` tunable for this MSR rule only.
     - Comes first in an MSR rule, before ``step take``
     - ``step set_msr_collision_tries 100``

.. important:: A single CRUSH rule can be assigned to multiple pools, but
   a single pool cannot have multiple CRUSH rules.

The value of ``{num}`` in ``choose``, ``chooseleaf`` and ``choosemsr`` steps:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - ``{num}``
     - Buckets chosen
   * - ``0``
     - ``pool-num-replicas`` buckets (as many buckets as are available)
   * - ``pool-num-replicas > {num} > 0``
     - That many buckets
   * - ``{num} >= pool-num-replicas``
     - ``pool-num-replicas`` buckets: a rule never returns more OSDs than
       the pool size
   * - ``{num} < 0`` (``choose`` and ``chooseleaf``)
     - The pool size less the absolute value of ``{num}``: for example,
       ``-1`` chooses one bucket fewer than the pool size
       (``pool-num-replicas + {num}`` buckets)

.. note:: ``firstn`` or ``indep`` determines which replacement strategy CRUSH
   uses when items (OSDs) are marked ``out``. CRUSH skips an OSD that is
   ``out``, not one that is only ``down``. By default, Ceph marks a ``down``
   OSD ``out`` after :confval:`mon_osd_down_out_interval`. When the rule is
   used with replicated pools, ``firstn`` is used. When the rule is used with
   erasure-coded pools, ``indep`` is used.

   Suppose that a PG is stored on OSDs 1, 2, 3, 4, and 5 and then OSD 3 is
   marked ``out``.

   When in ``firstn`` mode, CRUSH simply adjusts its calculation to select
   OSDs 1 and 2, then selects 3 and discovers that 3 is ``out``, retries and
   selects 4 and 5, and finally goes on to select a new OSD: OSD 6. The final
   CRUSH mapping transformation is therefore 1, 2, 3, 4, 5 → 1, 2, 4, 5, 6.

   However, if you were storing an erasure-coded pool, the above sequence
   would have changed the data that is mapped to OSDs 4, 5, and 6. The
   ``indep`` mode attempts to avoid this unwanted consequence. When in
   ``indep`` mode, CRUSH can be expected to select 3, discover that 3 is
   ``out``, retry, and select 6. The final CRUSH mapping transformation is
   therefore 1, 2, 3, 4, 5 → 1, 2, 6, 4, 5.

.. _crush-reclassify:

Migrating from a legacy SSD rule to device classes
==================================================

CRUSH maps written before device classes existed (before the Luminous
release) might keep a parallel hierarchy for each device type, edited by
hand, so that rules can target one device type, such as SSD. Device classes
achieve this more transparently.

.. warning:: If your cluster is migrated from an existing manually customized
   per-device map to new device class rules without the ``crushtool``
   options that follow, all data in the system will be reshuffled.

The ``crushtool`` utility has options that transform a legacy rule and
hierarchy, so that you can start using device class rules. These are the
options for the three types of transformation:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Option
     - What it does
   * - ``--reclassify-root <root-name> <device-class>``
     - Rewrites the rules that take the root without a class, and renumbers
       the buckets under the root so that no data moves.
   * - ``--set-subtree-class <bucket-name> <device-class>``
     - Marks every device in the subtree rooted at ``<bucket-name>`` with the
       device class.
   * - ``--reclassify-bucket <match-pattern> <device-class> <default-parent>``
     - Merges a parallel type-specific hierarchy into the normal hierarchy.
   * - ``--reclassify-bucket <bucket-name> <device-class> <base-bucket>``
     - Maps a single bucket, without a wildcard.

``--reclassify-root`` and ``--reclassify-bucket`` take effect only when the
command also has ``--reclassify``.

``--reclassify-root`` examines everything under ``root-name`` in the
hierarchy and rewrites any rules that reference the specified root and that
have the form ``take <root-name>`` so that they instead have the form
``take <root-name> class <device-class>``. It also renumbers the buckets in
such a way that the old IDs are used for the specified class's "shadow tree",
and as a result no data movement takes place. For example, suppose you have
the following as an existing rule:

.. code-block:: none

   rule replicated_rule {
      id 0
      type replicated
      step take default
      step chooseleaf firstn 0 type rack
      step emit
   }

If the root ``default`` is reclassified as class ``hdd``, the new rule will be
as follows:

.. code-block:: none

   rule replicated_rule {
      id 0
      type replicated
      step take default class hdd
      step chooseleaf firstn 0 type rack
      step emit
   }

``--set-subtree-class`` is typically used together with
``--reclassify-root``, to ensure that all devices in that root are labeled
with the correct class. In certain circumstances, however, some of those
devices are correctly labeled with a different class and must not be
relabeled. In that case, leave out ``--set-subtree-class``. The remapping
process will not be perfect, because the previous rule had an effect on
devices of multiple classes but the adjusted rules will map only to devices
of the specified device class. However, when there are not many outlier
devices, the resulting level of data movement is often within tolerable
limits.

``--reclassify-bucket`` with a pattern merges a parallel type-specific
hierarchy with the normal hierarchy. For example, many users have maps that
resemble the following:

.. code-block:: none

   host host1701 {
      id -2           # do not change unnecessarily
      # weight 109.152
      alg straw2
      hash 0  # rjenkins1
      item osd.0 weight 9.096
      item osd.1 weight 9.096
      item osd.2 weight 9.096
      item osd.3 weight 9.096
      item osd.4 weight 9.096
      item osd.5 weight 9.096
      ...
   }

   host host1701-ssd {
      id -10          # do not change unnecessarily
      # weight 2.000
      alg straw2
      hash 0  # rjenkins1
      item osd.80 weight 2.000
      ...
   }

   root default {
      id -1           # do not change unnecessarily
      alg straw2
      hash 0  # rjenkins1
      item host1701 weight 110.967
      ...
   }

   root ssd {
      id -18          # do not change unnecessarily
      # weight 16.000
      alg straw2
      hash 0  # rjenkins1
      item host1701-ssd weight 2.000
      ...
   }

This option reclassifies each bucket that matches a pattern of the form
``%suffix`` or ``prefix%``. In the example above, the pattern is ``%-ssd``.
For each matched bucket, the remaining portion of the name (the part that
matches the ``%`` wildcard) specifies the *base bucket*. All devices in the
matched bucket are labeled with the specified device class and then moved to
the base bucket. If the base bucket does not exist (for example,
``host1702-ssd`` exists but ``host1702`` does not), then it is created and
linked under the specified *default parent* bucket. In each case, care is
taken to preserve the old bucket IDs for the new shadow buckets in order to
prevent data movement. Any rules with ``take`` steps that reference the old
buckets are adjusted accordingly.

``--reclassify-bucket`` without a wildcard maps a single bucket. In the
example above, it maps the ``ssd`` bucket to the ``default`` bucket.

To convert a map that consists of the fragments above:

#. Get the CRUSH map:

   .. prompt:: bash #

      ceph osd getcrushmap -o original

   The command prints the version of the CRUSH map.

#. Convert the map:

   .. prompt:: bash #

      crushtool -i original --reclassify \
        --set-subtree-class default hdd \
        --reclassify-root default hdd \
        --reclassify-bucket %-ssd ssd default \
        --reclassify-bucket ssd ssd default \
        -o adjusted

   The command prints each step of the conversion, in lines such as
   ``classify_root default (-1) as hdd`` and ``renumbering bucket``.

#. Check the conversion and apply it, as `--compare flag`_ describes.

``--compare`` flag
==================

A ``--compare`` flag is available to make sure that the conversion performed
in :ref:`Migrating from a legacy SSD rule to device classes
<crush-reclassify>` is correct. This flag tests a large sample of inputs
against the CRUSH map and checks that the expected result is output. The
options that control these inputs are the same as the options that apply to
the ``--test`` command. For an illustration of how this ``--compare`` command
applies to the above example, see the following:

.. prompt:: bash #

   crushtool -i original --compare adjusted --min-rep 1 --max-rep 10

.. code-block:: none

  rule 0 had 0/10240 mismatched mappings (0)
  rule 1 had 0/10240 mismatched mappings (0)
  maps appear equivalent

If the command finds any differences, the ratio of remapped inputs is reported
in the parentheses.

When you are satisfied with the adjusted map, apply it to the cluster. Read
the warning in :ref:`setcrushmap` first.

.. prompt:: bash #

   ceph osd setcrushmap -i adjusted

The command prints the new version of the CRUSH map.

Manually Tuning CRUSH
=====================

To change tunables, apply a profile with ``ceph osd crush tunables
{profile}``. See :ref:`crush-map-tunables`. This section instead sets single
tunables with ``crushtool``. Do this only if you have verified that all
clients are running recent code.

#. Extract the latest CRUSH map:

   .. prompt:: bash #

      ceph osd getcrushmap -o /tmp/crush

   The command prints the version of the CRUSH map.

#. Adjust the tunables. The values below (``0``, ``0`` and ``50``) are the
   values of the ``bobtail`` profile and of every later profile, ``optimal``
   and ``default`` included:

   .. prompt:: bash #

      crushtool -i /tmp/crush --set-choose-local-tries 0 --set-choose-local-fallback-tries 0 --set-choose-total-tries 50 -o /tmp/crush.new

   The command prints nothing on success.

#. Reinject the modified map:

   .. warning:: Use this step with **extreme care**. Data moves, and clients
      that do not support the new values cannot connect. See the warning in
      :ref:`setcrushmap`.

   .. prompt:: bash #

      ceph osd setcrushmap -i /tmp/crush.new

   The command prints the new version of the CRUSH map.

Legacy Values
=============

To set the legacy values of the CRUSH tunables on the map that you extracted
in `Manually Tuning CRUSH`_:

#. Set the legacy values:

   .. warning:: Be careful when running old versions of the ``ceph-osd``
      daemon after reverting to legacy values, because the feature bit is not
      perfectly enforced.

   .. prompt:: bash #

      crushtool -i /tmp/crush --set-choose-local-tries 2 --set-choose-local-fallback-tries 5 --set-choose-total-tries 19 --set-chooseleaf-descend-once 0 --set-chooseleaf-vary-r 0 -o /tmp/crush.legacy

   The command prints nothing on success. It leaves ``chooseleaf_stable`` as
   it is: add ``--set-chooseleaf-stable 0`` to set its legacy value too.

#. Inject the map, as in :ref:`setcrushmap`:

   .. warning:: Data moves for every placement group whose placement
      changes. See the warning in :ref:`setcrushmap`.

   .. prompt:: bash #

      ceph osd setcrushmap -i /tmp/crush.legacy

   The command prints the new version of the CRUSH map.

``ceph osd crush tunables legacy`` sets these values in one command, together
with the other legacy values: ``chooseleaf_stable`` ``0``, the legacy set of
allowed bucket algorithms, and ``straw_calc_version`` ``0``. With
``straw_calc_version`` ``0``, Ceph raises the ``OLD_CRUSH_STRAW_CALC_VERSION``
health warning (``crush map has straw_calc_version=0``) while
:confval:`mon_warn_on_crush_straw_calc_version_zero` is ``true`` (the
default). After either method, Ceph might also raise the
``OLD_CRUSH_TUNABLES`` health warning. See `Troubleshooting`_.

Verification
============

- Check an edited rule:

  .. prompt:: bash #

     ceph osd crush rule dump rule1701

  ``rule1701`` stands for the name of the rule that you edited. The output
  shows the steps of the rule as you wrote them.

- Check the edited hierarchy:

  .. prompt:: bash #

     ceph osd tree

  The output shows the edited buckets with their weights, and the class of
  each OSD in the ``CLASS`` column.

- Check the tunables after `Manually Tuning CRUSH`_ or `Legacy values`_:

  .. prompt:: bash #

     ceph osd crush show-tunables

  The output shows the value of each tunable, the ``profile`` that the values
  match (``unknown`` if they match none), and the
  ``minimum_required_version`` of clients.

- After a change that moves data, watch the cluster until backfill has
  finished:

  .. prompt:: bash #

     ceph -s

  No PGs are in the ``backfilling`` or ``backfill_wait`` state.

Troubleshooting
===============

- **The shell cannot find crushtool.** The host has no ``crushtool``
  command. Install the ``ceph-base`` package, or run the commands inside
  ``cephadm shell``. See `Prerequisites`_.
- **"crush1701.txt:{line} error: parse error at '{text}'"**, from
  ``crushtool -c``. The line that the message names does not follow the
  syntax of its section: for example, a ``weight`` line in a bucket. Correct
  the line and compile again. To find the syntax of a section, see the
  `Sections`_ table.
- **"bucket type '{type}' is not defined"**, from ``crushtool -c``. A bucket
  declaration starts with a type that the types section does not define.
  Add the type (see `CRUSH-Map Bucket Types`_), or correct the bucket's type.
- **"bucket or device '{name}' is already defined"**, from ``crushtool -c``.
  Two buckets, or a bucket and a device, have the same name. Give each bucket
  a unique name.
- **"item '{name}' in bucket '{bucket}' is not defined"**, from
  ``crushtool -c``. An ``item`` line names a device or bucket that is not
  declared before the bucket that contains it. Declare the device in the
  devices section, or move the declaration of the item bucket above the
  bucket that contains it.
- **"in rule '{rule}' step take {bucket} no matching bucket for class
  {class}"**, from ``crushtool -c``. The map has no shadow bucket of that
  class for the bucket that the ``take`` step names. Check the class names in
  the devices section and in the rule.
- **"rule {id} already exists"** or **"rule name '{name}' already
  defined"**, from ``crushtool -c``. Two rules have the same ``id`` or the
  same name. Give the new rule an ``id`` and a name that no other rule uses.
- **"WARNING: min_size is no longer supported, ignoring"** (or the same for
  ``max_size``), from ``crushtool -c``. The rule was written for an older
  release. The compiler ignores the line, and the map compiles. Delete the
  line to stop the warning.
- **"device weight limited to 1000"** (``100`` in Umbrella and earlier),
  from ``crushtool -c``. An ``item`` line gives a device a weight above the
  limit. Weights are in TiB: see `Weighting Bucket Items`_. Correct the
  weight.
- **"must specify --num-rep or both --min-rep and --max-rep"**, from
  ``crushtool --test``. Add ``--num-rep {pool-size}``, or both ``--min-rep``
  and ``--max-rep``.
- **"Failed to parse crushmap: {reason}"**, from ``ceph osd setcrushmap``.
  The file is not a compiled map: for example, it is the decompiled text
  file. Set the compiled file, ``crush1701-new.bin``.
- **"prior_version {version} != crush version {current}"**, from
  ``ceph osd setcrushmap``. The CRUSH map changed after you got it. Start
  again from :ref:`getcrushmap`, so that you do not undo the other change.
- **"pool {pool-id} references crush_rule {rule-id} but it is not
  present"**, from ``ceph osd setcrushmap``. The new map lacks a rule that a
  pool uses. Keep the rule in the map, or first give the pool another rule
  (see :ref:`setpoolvalues`).
- **"pool {pool-id} type does not match rule {rule-id}"**, from
  ``ceph osd setcrushmap``. A pool uses a rule whose ``type`` does not fit
  the type of the pool. Correct the ``type`` line of the rule.
- **"new crush map requires client version {release} but
  require_min_compat_client is {release}"**, from ``ceph osd setcrushmap``.
  The new map needs features of a newer client release than the cluster's
  ``require_min_compat_client`` setting allows. Check the releases of the
  connected clients with ``ceph features``. Remove the feature from the map,
  or upgrade the clients and raise the setting with
  ``ceph osd set-require-min-compat-client``.
- **"Could not change CRUSH: {details}"**, from ``ceph osd setcrushmap``.
  The Monitors or the OSDs that the message names do not support the
  features that the new map needs. Upgrade them, then set the map again.
- **"crush smoke test failed with {code}: {details}"**, from
  ``ceph osd setcrushmap``. The Monitor's test of the new map failed. Test
  the map as in :ref:`testcrushmap`, correct it, and set it again.
- **"rule {id} includes take on root {root} class {class}"** followed by
  ``failed to reclassify map``, from ``crushtool --reclassify``. A rule
  already takes that root with a device class, so ``--reclassify-root``
  cannot reclassify it. The class is printed as a number. Leave out
  ``--reclassify-root`` for that root.
- **"default parent {name} does not exist"** followed by
  ``failed to reclassify map``, from ``crushtool --reclassify``. The default
  parent of a ``--reclassify-bucket`` option is not a bucket in the map. Name
  a bucket that exists, such as ``default``.
- **"crush map has legacy tunables (require {release}, min is {minimum})"**,
  the ``OLD_CRUSH_TUNABLES`` health warning, after `Legacy values`_. The map
  needs only a release older than :confval:`mon_crush_min_required_version`
  (default ``hammer``), and :confval:`mon_warn_on_legacy_crush_tunables` is
  ``true`` (the default). See :ref:`crush-map-tunables`.

Next Steps
==========

- Give a pool the edited rule. See :ref:`setpoolvalues`.
- Balance data across OSDs after the change. See :ref:`balancer`.
- Make later CRUSH changes with ``ceph osd crush`` commands. See
  :ref:`rados-crush-map`.
- If a recent release still needs a manual edit, tell the developers at
  dev@ceph.io so that future releases can avoid it.

Additional Resources
====================

- :ref:`rados-crush-map`
- :ref:`crush-map-tunables`
- :ref:`rados-crush-msr-rules`
- :doc:`/man/8/crushtool`
- :doc:`/rados/troubleshooting/troubleshooting-pg`
- :ref:`rados_config_pool_pg_crush_ref`
- `CRUSH - Controlled, Scalable, Decentralized Placement of Replicated Data`_

.. _CRUSH - Controlled, Scalable, Decentralized Placement of Replicated Data: https://ceph.io/assets/pdfs/weil-crush-sc06.pdf
