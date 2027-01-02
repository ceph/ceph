.. _radosgw swift:

===============================
 Ceph Object Gateway Swift API
===============================

.. meta::
   :description: Which OpenStack Swift features the Ceph Object Gateway supports, with links to its Swift operations, tutorial, and client examples.
   :ceph-page-type: reference

The :term:`Ceph Object Gateway` supports a RESTful API that is compatible
with the basic data access model of the `Swift API`_.

.. _radosgw-swift-enable:

Enabling the Swift API
----------------------

The Ceph Object Gateway serves the Swift API only when
:confval:`rgw_enable_apis` includes ``swift``, and its built-in TempAuth
authentication only when it includes ``swift_auth``. The default list
includes neither. To serve both, set :confval:`rgw_enable_apis` to the
default list with ``swift`` and ``swift_auth`` added, for example:

.. prompt:: bash #

   ceph config set client.rgw rgw_enable_apis "s3, s3control, s3website, swift, swift_auth, admin, sts, iam, notifications, s3vectors"

The gateways read :confval:`rgw_enable_apis` at startup, so restart them after
changing it. Gateways whose Swift clients authenticate only through
:ref:`Keystone <radosgw-keystone>` do not need ``swift_auth``.

API
---

.. toctree::
   :maxdepth: 1

   Authentication <swift/auth>
   Service Ops <swift/serviceops>
   Container Ops <swift/containerops>
   Object Ops <swift/objectops>
   Temp URL Ops <swift/tempurl>
   Tutorial <swift/tutorial>
   Java <swift/java>
   Python <swift/python>
   Ruby <swift/ruby>

Features Support
----------------

+---------------------------------+-----------------+----------------------------------------+
| Feature                         | Status          | Remarks                                |
+=================================+=================+========================================+
| **Authentication**              | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Get Account Metadata**        | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Swift ACLs**                  | Supported       | Supports a subset of Swift ACLs        |
+---------------------------------+-----------------+----------------------------------------+
| **List Containers**             | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Delete Container**            | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Create Container**            | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Get Container Metadata**      | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Update Container Metadata**   | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Delete Container Metadata**   | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **List Objects**                | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Static Website**              | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Create Object**               | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Create Large Object**         | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Delete Object**               | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Get Object**                  | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Copy Object**                 | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Get Object Metadata**         | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Update Object Metadata**      | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Expiring Objects**            | Supported       |                                        |
+---------------------------------+-----------------+----------------------------------------+
| **Temporary URLs**              | Partial Support | No support for container-level keys    |
+---------------------------------+-----------------+----------------------------------------+
| **Object Versioning**           | Partial Support | No support for ``X-History-Location``  |
+---------------------------------+-----------------+----------------------------------------+
| **CORS**                        | Supported       | Set through container metadata         |
+---------------------------------+-----------------+----------------------------------------+

.. note:: Swift object versioning is off by default. A request that
   sets ``X-Versions-Location`` on a container fails with HTTP status 412
   unless :confval:`rgw_swift_versioning_enabled` is ``true``.

Additional Resources
--------------------

- :ref:`S3 API <radosgw s3>`
- :ref:`radosgw-keystone`
- :ref:`radosgw-user-management`
- :ref:`radosgw-config-ref`

.. _Swift API: https://docs.openstack.org/api-ref/object-store/index.html
