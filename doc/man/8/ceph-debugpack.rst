:orphan:

=============================================
 ceph-debugpack -- ceph debug packer utility
=============================================

.. meta::
   :description: Synopsis and configuration file option of ceph-debugpack, which builds a tarball of core files, Ceph configuration and a cluster report to share with developers after a crash.
   :ceph-page-type: reference

.. program:: ceph-debugpack

Synopsis
========

| **ceph-debugpack** [ *options* ] *filename.tar.gz*


Description
===========

**ceph-debugpack** will build a tarball containing various items that are
useful for debugging crashes. The resulting tarball can be shared with
Ceph developers when debugging a problem.

The tarball will include the binaries for ceph-mds, ceph-osd, ceph-mon, and radosgw; any
log files; the ceph.conf configuration file; any core files we can
find; and (if the system is running) dumps of the current cluster state
as reported by 'ceph report'.


Options
=======

.. option:: -c ceph.conf, --conf=ceph.conf

   Use *ceph.conf* configuration file instead of the default
   ``/etc/ceph/ceph.conf`` to determine Monitor addresses during
   startup.


Availability
============

**ceph-debugpack** is part of Ceph, a massively scalable, open-source, distributed storage system. Please
refer to the Ceph documentation at https://docs.ceph.com for more
information.


See also
========

:doc:`ceph <ceph>`\(8)
:doc:`ceph-post-file <ceph-post-file>`\(8)
