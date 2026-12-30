===========
 Journaler
===========

.. meta::
   :description: The three advanced options of the MDS journaler: how often it writes the journal header, and how many striping periods it prefetches and zeroes ahead.
   :ceph-page-type: reference

The MDS journaler writes metadata updates into the CephFS metadata pool as a
segmented journal. Clients and the MDS rely on that journal for recovery after
a failover. The options below tune how often the journaler updates its write
head and how aggressively it prefetches or pre-zeros upcoming journal periods.

These settings are advanced. Leave the defaults unless you are tuning a
metadata-heavy workload or debugging journal performance. Related MDS
topics include :ref:`cephfs_mds_cache_configuration` and the MDS pages under
:ref:`ceph-file-system`.

.. confval:: journaler_write_head_interval
.. confval:: journaler_prefetch_periods
.. confval:: journaler_prezero_periods
