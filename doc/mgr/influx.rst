=============
Influx Module
=============

.. meta::
   :description: The Manager influx module that sends pool and daemon statistics to an InfluxDB server: its settings, the influxdb Python package it needs, how to enable and debug it, and some of its counters.
   :ceph-page-type: reference

.. mgr_module:: influx

The influx module continuously collects and sends time series data to an
influxdb database.

--------
Enabling
--------

.. note::

   The module needs the ``influxdb`` Python package in the environment of
   every Manager daemon. The Ceph container image does not include this
   package, so in a cephadm deployment ``ceph mgr module enable influx``
   fails with ``module 'influx' reports that it cannot run on the active
   manager daemon: influxdb python module not found``.

To enable the module, use the following command:

.. prompt:: bash #

   ceph mgr module enable influx

If you wish to subsequently disable the module, you can use the equivalent
*disable* command:

.. prompt:: bash #

   ceph mgr module disable influx

-------------
Configuration
-------------

For the influx module to send statistics to an InfluxDB server, it
is necessary to configure the servers address and some authentication
credentials.

Set configuration values using the following command:

.. prompt:: bash #

   ceph config set mgr mgr/influx/<key> <value>


The most important settings are :confval:`mgr/influx/hostname`,
:confval:`mgr/influx/username` and :confval:`mgr/influx/password`.
For example, a typical configuration might look like this:

.. prompt:: bash #

   ceph config set mgr mgr/influx/hostname influx.mydomain.com
   ceph config set mgr mgr/influx/username admin123
   ceph config set mgr mgr/influx/password p4ssw0rd

If InfluxDB is reached through a reverse proxy that serves it under a URL path
instead of at the root of the host, set :confval:`mgr/influx/path`. For example,
for an InfluxDB server at ``https://example.com/metrics``:

.. prompt:: bash #

   ceph config set mgr mgr/influx/hostname example.com
   ceph config set mgr mgr/influx/port 443
   ceph config set mgr mgr/influx/ssl true
   ceph config set mgr mgr/influx/path metrics

The module reads its settings when it starts. Set them before you enable the
module, or disable and enable the module after you change them:

.. prompt:: bash #

   ceph mgr module disable influx
   ceph mgr module enable influx

Following is the list of all configuration settings:

.. confval:: hostname
.. confval:: username
.. confval:: password
.. confval:: interval
.. confval:: database
.. confval:: port
.. confval:: path
.. confval:: ssl
.. confval:: verify_ssl
.. confval:: threads
.. confval:: batch_size

---------
Debugging
---------

By default, a few debugging statements as well as error statements have been set to print in the log files. Users can add more if necessary.
To make use of the debugging option in the module:

- Add this to the ``ceph.conf`` file.

  .. code-block:: ini

     [mgr]
        debug_mgr = 20  

- Run ``ceph mgr self-test module influx`` (requires the ``selftest`` module)
  to print the pool and daemon statistics that the module collects,
  without sending them.
- Run ``ceph influx send`` to make the module send its statistics at once.
  The command replies ``Sending data to Influx`` even when sending fails.
  Failures are written to the Manager log. Some also raise health checks,
  such as ``MGR_INFLUX_NO_SERVER`` and ``MGR_INFLUX_DB_LIST_FAILED``; check
  them with ``ceph health detail``.
- Check the Manager log. Users may find it easier to filter the log for
  ``[influx``: each message from this module contains that tag, followed by
  the log level, for example ``[influx ERROR influx]``.

--------------------
Interesting counters
--------------------

The following tables describe a subset of the values output by
this module.

^^^^^
Pools
^^^^^

+---------------+-----------------------------------------------------+
|Counter        | Description                                         |
+===============+=====================================================+
|stored         | Bytes stored in the pool not including copies       |
+---------------+-----------------------------------------------------+
|max_avail      | Max available number of bytes in the pool           |
+---------------+-----------------------------------------------------+
|objects        | Number of objects in the pool                       |
+---------------+-----------------------------------------------------+
|wr_bytes       | Number of bytes written in the pool                 |
+---------------+-----------------------------------------------------+
|dirty          | Number of objects in a cache-tier pool not yet      |
|               | flushed to the base pool (always 0 for other pools) |
+---------------+-----------------------------------------------------+
|rd_bytes       | Number of bytes read in the pool                    |
+---------------+-----------------------------------------------------+
|stored_raw     | Bytes used in pool including copies made            |
+---------------+-----------------------------------------------------+

^^^^
OSDs
^^^^

+------------+------------------------------------+
|Counter     | Description                        |
+============+====================================+
|op_w        | Client write operations            |
+------------+------------------------------------+
|op_in_bytes | Client operations total write size |
+------------+------------------------------------+
|op_r        | Client read operations             |
+------------+------------------------------------+
|op_out_bytes| Client operations total read size  |
+------------+------------------------------------+


+------------------------+---------------------------------------------------------------------------+
|Counter                 | Description                                                               |
+========================+===========================================================================+
|op_wip                  | Replication operations currently being processed (primary)                |
+------------------------+---------------------------------------------------------------------------+
|op_latency              | Latency of client operations (including queue time)                       |
+------------------------+---------------------------------------------------------------------------+
|op_process_latency      | Latency of client operations (excluding queue time)                       |
+------------------------+---------------------------------------------------------------------------+
|op_prepare_latency      | Latency of client operations (excluding queue time and wait for finished) |
+------------------------+---------------------------------------------------------------------------+
|op_r_latency            | Latency of read operation (including queue time)                          |
+------------------------+---------------------------------------------------------------------------+
|op_r_process_latency    | Latency of read operation (excluding queue time)                          |
+------------------------+---------------------------------------------------------------------------+
|op_w_in_bytes           | Client data written                                                       |
+------------------------+---------------------------------------------------------------------------+
|op_w_latency            | Latency of write operation (including queue time)                         |
+------------------------+---------------------------------------------------------------------------+
|op_w_process_latency    | Latency of write operation (excluding queue time)                         |
+------------------------+---------------------------------------------------------------------------+
|op_w_prepare_latency    | Latency of write operations (excluding queue time and wait for finished)  |
+------------------------+---------------------------------------------------------------------------+
|op_rw                   | Client read-modify-write operations                                       |
+------------------------+---------------------------------------------------------------------------+
|op_rw_in_bytes          | Client read-modify-write operations write in                              |
+------------------------+---------------------------------------------------------------------------+
|op_rw_out_bytes         | Client read-modify-write operations read out                              |
+------------------------+---------------------------------------------------------------------------+
|op_rw_latency           | Latency of read-modify-write operation (including queue time)             |
+------------------------+---------------------------------------------------------------------------+
|op_rw_process_latency   | Latency of read-modify-write operation (excluding queue time)             |
+------------------------+---------------------------------------------------------------------------+
|op_rw_prepare_latency   | Latency of read-modify-write operations (excluding queue time             |
|                        | and wait for finished)                                                    |
+------------------------+---------------------------------------------------------------------------+
|op_before_queue_op_lat  | Latency of I/O before calling queue (before really queue into ShardedOpWq)|
+------------------------+---------------------------------------------------------------------------+

Latency counters are sent as running totals in nanoseconds: each value is
the sum of the latencies that the daemon has recorded. The module does not
send the number of operations with it.

