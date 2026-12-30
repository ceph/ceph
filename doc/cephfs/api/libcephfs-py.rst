.. _cephfs-api-python:

===================
 LibCephFS (Python)
===================

.. meta::
   :description: Look up the LibCephFS, DirResult and DirEntry classes of the cephfs Python module, which gives Python programs access to CephFS through libcephfs.
   :ceph-page-type: reference

.. highlight:: python

The ``cephfs`` Python module gives Python programs access to :term:`CephFS`
through libcephfs. Its ``LibCephFS`` class mounts a file system and works on
its files and directories. Its ``DirResult`` class holds an open directory,
and its ``DirEntry`` class holds one entry of that directory.

API calls
=========

.. automodule:: cephfs
    :members: DirEntry, DirResult, LibCephFS
