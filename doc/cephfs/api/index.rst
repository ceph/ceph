.. _cephfs api:

============
 CephFS APIs
============

.. meta::
   :description: The CephFS APIs: the libcephfs binding for Java and the cephfs module for Python, for applications that use CephFS without a kernel mount.
   :ceph-page-type: assembly

These pages document language bindings for talking to CephFS without going
through a kernel mount. Use them when you embed CephFS access in an
application.

- **Java**: the ``libcephfs`` JNI binding.
- **Python**: the ``cephfs`` module built on ``libcephfs``.

For mount and administration topics, see :ref:`ceph-file-system`.

.. toctree::
   :maxdepth: 2

   libcephfs (Java) <libcephfs-java>
   libcephfs (Python) <libcephfs-py>
