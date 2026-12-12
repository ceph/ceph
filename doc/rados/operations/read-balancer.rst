.. _read_balancer:

=======================================
Operating the Read (Primary) Balancer
=======================================

.. meta::
   :description: Balance the primary PGs of replicated pools across OSDs with the read balancer, online through the balancer module or offline with osdmaptool, and remove pg-upmap-primary mappings.
   :ceph-page-type: procedure

You might be wondering: How can I improve performance in my Ceph cluster?
One important data point you can check is the ``read_balance_score`` on each
of your replicated pools.

This metric, available via ``ceph osd pool ls detail`` (see :ref:`rados_pools`
for more details) indicates read performance, or how balanced the primaries are
for each replicated pool. In most cases, if a ``read_balance_score`` is above 1
(for instance, 1.5), this means that your pool has unbalanced primaries and that
you may want to try improving your read performance with the read balancer.

Online Optimization
===================

Enabling
--------

To enable automatic read balancing, you must turn on the *balancer module*
(enabled by default in new clusters) and set the mode to ``read`` or ``upmap-read``:

.. prompt:: bash $

   ceph balancer on
   ceph balancer mode <read|upmap-read>

Both the ``read`` and ``upmap-read`` modes make use of ``pg-upmap-primary``. In order
to use ``pg-upmap-primary``, the cluster cannot have any pre-Reef clients.

If you want to use a different balancer or if you want to make your
own custom ``pg-upmap-primary`` entries, you might want to turn off the balancer in
order to avoid conflict:

.. prompt:: bash $

   ceph balancer off

To allow use of the new feature on an existing cluster, you must restrict the
cluster to supporting only Reef (and newer) clients.  To do so, run the
following command:

.. prompt:: bash $

   ceph osd set-require-min-compat-client reef

Do not lower an already-higher value: that would prevent features that
depend on a newer release from working.  This command will fail if any
pre-Reef clients or daemons are connected to the Monitors. To see which
client versions are in use, run the following command:

.. prompt:: bash $

   ceph features

See :ref:`require_min_compat_client` for what the
``set-require-min-compat-client`` command does and how to choose an
appropriate release argument.

Balancer Module
---------------

The `balancer` module for ``ceph-mgr`` will automatically balance the number of
primary PGs per OSD if set to ``read`` or ``upmap-read`` mode. See :ref:`balancer`
for more information.

Offline Optimization
====================

Primaries are updated with an offline optimizer that is built into the
:ref:`osdmaptool`.

#. Grab the latest copy of your osdmap:

   .. prompt:: bash $

      ceph osd getmap -o om

#. Run the optimizer:

   .. prompt:: bash $

      osdmaptool om --read out.txt --read-pool <pool name> [--vstart] 

   It is highly recommended that you run the capacity balancer before running the
   balancer to ensure optimal results. See :ref:`upmap` for details on how to balance
   capacity in a cluster.

#. Apply the changes:

   .. prompt:: bash $

      source out.txt

   In the above example, the proposed changes are written to the output file
   ``out.txt``. The commands in this procedure are normal Ceph CLI commands
   that can be run in order to apply the changes to the cluster.

   If you are working in a vstart cluster, you may pass the ``--vstart`` parameter
   as shown above so the CLI commands are formatted with the `./bin/` prefix.

   Note that any time the number of pgs changes (for instance, if the PG autoscaler [:ref:`pg-autoscaler`]
   kicks in), you should consider rechecking the scores and rerunning the balancer if needed.

To see some details about what the tool is doing, you can pass
``--debug-osd 10`` to ``osdmaptool``. To see even more details, pass
``--debug-osd 20`` to ``osdmaptool``.

Troubleshooting
===============

Removing pg-upmap-primary mappings
------------------------------------

For scenarios where you need to manually remove ``pg-upmap-primary`` mappings, Ceph provides the following
developer-level commands. These commands should be used with caution, as they directly modify
primary PG mappings and can impact read performance (this excludes any data movement).

.. note::

  These commands are useful for cleaning up unexpected
  ``pg-upmap-primary`` state. For example, on some releases
  ``pg-upmap-primary`` mappings were retained in the OSD map for pools
  that had already been deleted, and such stale mappings could crash
  Monitors with a ``pg_upmap_primaries.empty()`` assertion when an
  older-format OSD map was encoded.

To remove a specific ``pg-upmap-primary`` mapping, use:

.. prompt:: bash $

   ceph osd rm-pg-upmap-primary <pgid>

If you need to clear **all** ``pg-upmap-primary`` mappings in your cluster, you may use the
following command to either remove all mappings or optionally remove mappings for a single pool:

.. prompt:: bash $

   ceph osd rm-pg-upmap-primary-all {pool name}

Unable to Use Kernel Client
---------------------------

If you are unable to use the kernel client to map RBD images or mount a filesystem while
``pg-upmap-primary`` mappings are in your cluster, this is because ``pg-upmap-primary``
is not yet supported by the kernel client (as of 2025-09-08).

Follow these steps to confirm this scenario:

1. Confirm that your cluster contains ``pg-upmap-primary`` mappings:

.. prompt:: bash $

   ceph osd dump | grep "pg_upmap_primary"

2. Check for this error message in the kernel log:

.. code-block:: console

   $ dmesg | tail
   
   [73393.901029] libceph: mon2 (1)10.64.24.186:6789 feature set mismatch, my 2f018fb87aa4aafe < server's 2f018fb8faa4aafe, missing 80000000
   [73393.901037] libceph: mon2 (1)10.64.24.186:6789 missing required protocol features

Those details confirm that the cluster is using features that the kernel client doesn't support.
Until the kernel client supports ``pg-upmap-primary``, you must remove the mappings to successfully
perform mounts. You may do so with the following commands:

1. If using the balancer module, change the mode back to one that does not use ``pg-upmap-primary``.
   This prevents additional mappings from being made:

.. prompt:: bash $

   ceph balancer mode upmap

2. Remove all ``pg-upmap-primary`` mappings:

.. prompt:: bash $

   ceph osd rm-pg-upmap-primary-all
