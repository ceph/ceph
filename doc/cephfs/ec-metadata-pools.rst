.. _cephfs-ec-metadata-pools:

============================================================
Erasure-coded metadata and default data pools (Tech Preview)
============================================================

.. warning:: Using erasure-coded (EC) pools as the CephFS metadata pool or the
   default data pool is a **tech preview** feature. Performance testing of these
   configurations has not been completed. It is not recommended for production
   use, and the behavior and recommendations described on this page may change
   in future releases. See `Why this is a tech preview`_.

By default, CephFS uses replicated pools for the metadata pool and the default
data pool (the data pool given to ``ceph fs new``). This page describes how to
use erasure-coded pools for these pools instead.

Using EC pools as extra data pools (data pools other than the default data
pool), for example by adding an EC pool to the file system and setting it in
the layout of the root directory, is not a tech preview feature. See
:ref:`create-fs` and :ref:`adding-data-pool-to-file-system`.

Why use EC metadata or default data pools
=========================================

Replicated pools remain the recommended choice and are the best-tested
configuration. The main reason to allow EC metadata and default data pools is
that it simplifies the configuration: one type of pool can be used for all
purposes, and users are no longer required to create a replicated pool solely
to satisfy the metadata pool and default data pool requirements.

Using one pool type for all of the pools in a file system also helps avoid
mistakes where different pool types end up providing different levels of
redundancy or resiliency to failures. This is most useful in environments such
as stretch clusters, or where custom CRUSH rules are used, because the CRUSH
rules for the metadata and data pools then follow the same placement logic and
failure-domain assumptions.

In the longer term, using the same type of pool for metadata and data may
permit a single pool to be used for both.

We do not expect EC metadata pools to be recommended ahead of replicated pools
for metadata. Replicated pools are expected to have better performance than EC
pools for metadata.

EC pools may be preferable to replicated pools as the default data pool, if
performance testing shows good results.

Why this is a tech preview
==========================

Performance testing of EC metadata pools and EC default data pools with typical
CephFS workloads has not been completed. Until it has, the performance of these
configurations compared with replicated pools is not known, and the
recommendation to use replicated pools remains in place. Use EC metadata and
default data pools only in test environments, or where you are able to evaluate
their performance for your workload.

Requirements
============

- The OSDs backing the pools must use :term:`BlueStore`.
- EC overwrites must be enabled on the pool.
- EC optimizations are required for EC metadata pools, and recommended for EC
  default data pools. Enabling EC optimizations improves the performance of an
  EC pool, in particular for small-object reads and writes, such as when CephFS
  updates inode backtraces in the default data pool.
- A pool used for CephFS metadata must support RADOS *omap* data structures.
  Replicated pools always support them. EC pools support them only when EC
  optimizations are enabled.
- The EC pools must be created before the file system. Pass them to
  ``ceph fs new``, or to ``ceph fs volume create`` with ``--meta-pool`` and
  ``--data-pool``. Both commands take the same flags to confirm EC pools (see
  below).

Limitations
===========

- fscrypt is not supported with the kernel client when file data is stored in
  an EC pool. The kernel client relies on sparse reads to find unwritten
  blocks in encrypted files, and EC pools do not report these holes to the
  kernel client.

Using EC pools with CephFS
==========================

Enable EC overwrites, and then EC optimizations, on each EC pool that will be
used for the metadata pool or the default data pool:

.. code:: bash

    ceph osd pool set my_ec_pool allow_ec_overwrites true
    ceph osd pool set my_ec_pool allow_ec_optimizations true

An EC metadata pool can only be used together with EC data pools.
``ceph fs new`` and ``ceph fs volume create`` fail, and change nothing, if the
metadata pool is erasure-coded and the default data pool is not, whatever flags
are given. Likewise, ``ceph fs add_data_pool`` fails, and changes nothing, if
the file system has an EC metadata pool and the pool being added is not
erasure-coded. The supported combinations are:

- a replicated metadata pool with a replicated default data pool
- a replicated metadata pool with an EC default data pool
- an EC metadata pool with an EC default data pool

If you created an EC metadata pool by mistake, either delete it and start
again if the file system holds no data yet, or use pool migration to convert
it to a replicated pool.

If you want to use a replicated data pool with an existing file system that 
has an EC metadata pool, migrate the EC metadata pool to a replicated pool 
first, and then add the replicated data pool.

When you create the file system, you must confirm each EC pool:

- Use the ``--yes-i-really-really-mean-it`` flag to specify an EC pool as the
  metadata pool.
- Use the ``--force`` flag to specify an EC pool as the default data pool.

EC default data pools use the ``--force`` flag because ``ceph fs new`` has
accepted an EC default data pool with ``--force`` for many releases, and
existing scripts and tools rely on this. EC metadata pools are new, so they
use the ``--yes-i-really-really-mean-it`` flag, which does not turn off any
other checks.

.. warning:: ``--force`` also turns off other checks on the pools, for example
   the checks that the metadata pool is empty and that the pools are not
   already in use by another file system or application. See
   :ref:`create-fs`.

Here is a complete example of how a file system can be set up using an EC
metadata pool and an EC default data pool:

.. code:: bash

    ceph osd erasure-code-profile set ec_profile plugin=isa k=4 m=2 technique=reed_sol_van stripe_unit=4K crush-failure-domain=osd

    ceph osd pool create cephfs_metadata_ec erasure ec_profile
    ceph osd pool set cephfs_metadata_ec allow_ec_overwrites true
    ceph osd pool set cephfs_metadata_ec allow_ec_optimizations true

    ceph osd pool create cephfs_data_ec erasure ec_profile
    ceph osd pool set cephfs_data_ec allow_ec_overwrites true
    ceph osd pool set cephfs_data_ec allow_ec_optimizations true

    ceph fs new fs_name cephfs_metadata_ec cephfs_data_ec --force --yes-i-really-really-mean-it

Alternatively, create a volume with the same pools (see :ref:`fs-volumes-and-subvolumes`):

.. code:: bash

    ceph fs volume create vol_name --meta-pool cephfs_metadata_ec --data-pool cephfs_data_ec --force --yes-i-really-really-mean-it

The erasure-code-profile values used above are only an example. With
``k=4 m=2`` and ``crush-failure-domain=osd``, each pool needs at least six
OSDs. You may use any valid erasure-code-profile that supports EC
optimizations. The metadata and data pools can use different
erasure-code-profiles; there is no requirement for them to match.

For an EC metadata pool, we suggest keeping the profile simple: use ``m=2``
or more, and do not use more than ``k=4``. ``m`` sets how many failures the
pool can survive (``m=2`` gives a level of protection similar to three
replicas), and the metadata pool is too small for a larger ``k`` to save much
capacity.

See also
========

- :ref:`create-fs`
- :ref:`ecpool`
- :ref:`file-layouts`
- :doc:`/rados/operations/pools`
