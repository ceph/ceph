.. _cephfs api:

============
 CephFS APIs
============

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
