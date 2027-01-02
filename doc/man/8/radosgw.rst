:orphan:

===============================
 radosgw -- rados REST gateway
===============================

.. meta::
   :description: The radosgw options for the Ceph Object Gateway daemon, a minimal Beast configuration, example commands for creating a key and starting a service, and the usage log settings.
   :ceph-page-type: reference

.. program:: radosgw

Synopsis
========

| **radosgw**


Description
===========

:program:`radosgw` is an HTTP REST gateway for the RADOS object store, a part
of the Ceph distributed storage system. It embeds an HTTP frontend (Beast by
default; Civetweb is also available) and does not require a separate FastCGI
capable web server. See :ref:`rgw_frontends` for frontend options.


Options
=======

.. option:: -c ceph.conf, --conf=ceph.conf

   Use ``ceph.conf`` configuration file instead of the default
   ``/etc/ceph/ceph.conf`` to determine monitor addresses during startup.

.. option:: -m monaddress[:port]

   Connect to specified monitor (instead of looking through ``ceph.conf``).

.. option:: -i ID, --id ID

   Set the ID portion of name for radosgw

.. option:: -n TYPE.ID, --name TYPE.ID

   Set the RADOS user name for the gateway (e.g. client.radosgw.gateway)

.. option:: --cluster NAME

   Set the cluster name (default: ceph)

.. option:: -d

   Run in foreground, log to stderr

.. option:: -f

   Run in foreground, log to usual location

.. option:: --rgw-zone=zone

   The zone where radosgw runs


Configuration
=============

Configure the gateway client in ``ceph.conf`` (or via the central config
store). A minimal Beast example listening on port 8080::

	[client.radosgw.gateway]
	host = {hostname}
	keyring = /etc/ceph/ceph.client.radosgw.keyring
	log_file = /var/log/ceph/client.radosgw.gateway.log
	rgw_frontends = beast port=8080

See :ref:`rgw_frontends` for Beast and Civetweb options, including SSL
endpoints.

#. Generate a key for radosgw to use for authentication with the cluster. ::

	ceph-authtool -C -n client.radosgw.gateway --gen-key /etc/ceph/keyring.radosgw.gateway
	ceph-authtool -n client.radosgw.gateway --cap mon 'profile rgw' --cap osd 'profile rgw' /etc/ceph/keyring.radosgw.gateway

#. Add the key to the auth entries. ::

	ceph auth add client.radosgw.gateway --in-file=keyring.radosgw.gateway

#. Start the radosgw service, for example::

	systemctl start ceph-radosgw@rgw.`hostname -s`
	systemctl enable ceph-radosgw@rgw.`hostname -s`

Usage Logging
=============

:program:`radosgw` maintains an asynchronous usage log. It accumulates
statistics about user operations and flushes it periodically. The
logs can be accessed and managed through :program:`radosgw-admin`.

The information that is being logged contains total data transfer,
total operations, and total successful operations. The data is being
accounted in an hourly resolution under the bucket owner, unless the
operation was done on the service (e.g., when listing a bucket) in
which case it is accounted under the operating user.

Following is an example configuration::

        [client.radosgw.gateway]
            rgw_enable_usage_log = true
            rgw_usage_log_tick_interval = 30
            rgw_usage_log_flush_threshold = 1024
            rgw_usage_max_shards = 32
            rgw_usage_max_user_shards = 1


The total number of shards determines how many total objects hold the
usage log information. The per-user number of shards specify how many
objects hold usage information for a single user. The tick interval
configures the number of seconds between log flushes, and the flush
threshold specify how many entries can be kept before resorting to
synchronous flush.

.. warning:: All RGW instances and ``radosgw-admin`` commands must use the
   same value for ``rgw_usage_max_shards``. If values differ between daemons
   or between the cluster and the admin tool, usage log reads and trims
   will target different objects than where data was written, causing
   seemingly empty results or failed cleanup. Use
   ``ceph config set global rgw_usage_max_shards <N>`` to enforce a
   consistent value across the cluster. Alternatively, ``radosgw-admin``
   supports the ``--rgw-usage-max-shards`` command-line parameter.


Availability
============

:program:`radosgw` is part of Ceph, a massively scalable, open-source, distributed
storage system. Please refer to the Ceph documentation at https://docs.ceph.com for
more information.


See also
========

:doc:`ceph <ceph>`\(8)
:doc:`radosgw-admin <radosgw-admin>`\(8)
