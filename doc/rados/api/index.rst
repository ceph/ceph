.. _rados api:

===========================
 Ceph Storage Cluster APIs
===========================

.. meta::
   :description: The Ceph Storage Cluster APIs: an introduction to librados, its C, C++ and Python interfaces, the libcephsqlite library for SQLite, and the SDK for Ceph object classes.
   :ceph-page-type: assembly

The :term:`Ceph Storage Cluster` has a messaging layer protocol that enables
clients to interact with a :term:`Ceph Monitor` and a :term:`Ceph OSD Daemon`.
``librados`` provides this functionality to :term:`Ceph Client`\s in the form of
a library.  All Ceph Clients either use ``librados`` or the same functionality
encapsulated in ``librados`` to interact with the object store.  For example,
``librbd`` and ``libcephfs`` leverage this functionality. You may use
``librados`` to interact with Ceph directly (e.g., an application that talks to
Ceph, your own interface to Ceph, etc.).


.. toctree::
   :maxdepth: 2 

   Introduction to librados <librados-intro>
   librados (C) <librados>
   librados (C++) <libradospp>
   librados (Python) <python>
   librados-tso (Timestamp Oracle) <librados-tso>
   libcephsqlite (SQLite) <libcephsqlite>
   object class <objclass-sdk>
