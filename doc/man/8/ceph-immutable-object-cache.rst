:orphan:

======================================================================
 ceph-immutable-object-cache -- Ceph daemon for immutable object cache
======================================================================

.. meta::
   :description: Options of ceph-immutable-object-cache, the daemon that keeps copies of RADOS objects in a local directory, with the paths searched for configuration files and keyrings.
   :ceph-page-type: reference

.. program:: ceph-immutable-object-cache

Synopsis
========

| **ceph-immutable-object-cache**


Description
===========

:program:`ceph-immutable-object-cache` is a daemon for object cache of RADOS
objects among Ceph clusters. It will promote the objects to a local directory
upon promote requests, and future reads will be serviced from these cached
objects.

It connects to local clusters via the RADOS protocol, relying on
default search paths to find ceph.conf files, Monitor addresses and
authentication information for them, i.e. ``/etc/ceph/$cluster.conf``,
``/etc/ceph/$cluster.keyring``, and
``/etc/ceph/$cluster.$name.keyring``, where ``$cluster`` is the
human-friendly name of the cluster, and ``$name`` is the RADOS user to
connect as, e.g. ``client.ceph-immutable-object-cache``.


Options
=======

.. option:: -c ceph.conf, --conf=ceph.conf

   Use ``ceph.conf`` configuration file instead of the default
   ``/etc/ceph/ceph.conf`` to determine Monitor addresses during startup.

.. option:: -m monaddress[:port]

   Connect to specified Monitor (instead of looking through ``ceph.conf``).

.. option:: -i ID, --id ID

   Set the ID portion of name for ceph-immutable-object-cache

.. option:: -n TYPE.ID, --name TYPE.ID

   Set the RADOS user name for the gateway (e.g. client.ceph-immutable-object-cache)

.. option:: --cluster NAME

   Set the cluster name (default: ceph)

.. option:: -d

   Run in foreground, log to stderr

.. option:: -f

   Run in foreground, log to usual location


Availability
============

:program:`ceph-immutable-object-cache` is part of Ceph, a massively scalable, open-source, distributed
storage system. Please refer to the Ceph documentation at https://docs.ceph.com for
more information.


See also
========

:doc:`rbd <rbd>`\(8)
