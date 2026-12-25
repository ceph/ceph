.. _radosgw-compression:

===========
Compression
===========

.. meta::
   :description: Enable Ceph Object Gateway (RGW) server-side compression with lz4, snappy, zlib or zstd on a placement target storage class, and read the compression statistics of a bucket.
   :ceph-page-type: procedure

The Ceph Object Gateway supports server-side compression of uploaded objects.

.. note:: The Reef release added a :ref:`feature_compress_encrypted` zonegroup
   feature to enable compression with :ref:`Server-Side Encryption <radosgw-encryption>`.

Supported compression plugins include the following:

* lz4
* snappy
* zlib
* zstd

.. note:: Ceph Object Gateway compression is performed by RGW daemons only
   for RGW objects, and is distinct from BlueStore compression that is performed 
   by OSDs at pool granularity. It is typical to only enable one or the other. 
   Enabling at both levels does not cause a problem, but one should make the decision 
   based on the use case. If your cluster only serves object storage and the nodes 
   where RGW runs have more available CPU than OSD nodes, RGW level compression may be appealing. 
   Compressing at the OSD level does mean compressing the same user data more 
   than once since it is post-replication, but in a cluster with far more OSDs 
   than RGWs this strategy may result in better performance.

.. toctree::
   :maxdepth: 1

   QAT Acceleration for Encryption and Compression <qat-accel>
   UADK Acceleration for Compression <uadk-accel>


Configuration
=============

Compression can be enabled on a storage class in the Zone's placement target
by providing the ``--compression=<type>`` option to the command
``radosgw-admin zone placement modify``.

The compression ``type`` refers to the name of the compression plugin that will
be used when writing new object data. Each compressed object remembers which
plugin was used, so any change to this setting will neither affect Ceph's
ability to decompress existing objects nor require existing objects to be
recompressed.

Compression settings apply to all new objects uploaded to buckets using this
placement target. Compression can be disabled by setting the ``type`` to an
empty string or ``none``.

For example:

.. prompt:: bash #

   radosgw-admin zone placement modify --rgw-zone default \
                                         --placement-id default-placement \
                                         --storage-class STANDARD \
                                         --compression zlib

::

  {
  ...
      "placement_pools": [
          {
              "key": "default-placement",
              "val": {
                  "index_pool": "default.rgw.buckets.index",
                  "storage_classes": {
                      "STANDARD": {
                          "data_pool": "default.rgw.buckets.data",
                          "compression_type": "zlib"
                      }
                  },
                  "data_extra_pool": "default.rgw.buckets.non-ec",
                  "index_type": 0,
              }
          }
      ],
  ...
  }

.. note:: A ``default`` zone is created for you if you have not done any
   previous :ref:`Multisite Configuration <multisite>`.

Multipart Uploads
-----------------

The compression ``type`` of a multipart upload is determined when the upload is
initiated, and all of its parts use it. Changing the setting while a multipart
upload is in progress does not affect that upload; only multipart uploads
initiated afterwards use the new ``type``.

.. note:: Multipart uploads initiated before upgrading to a release with this
   behavior do not record their compression ``type``, so their remaining parts
   use the current setting. If the setting changes while such an upload is in
   progress, CompleteMultipartUpload can fail with ``InvalidPart``. Avoid
   changing the compression ``type`` until all RGW daemons are upgraded and
   multipart uploads that were in progress during the upgrade have completed.

.. note:: For encrypted multipart uploads, toggling the
   :ref:`feature_compress_encrypted` zonegroup feature while an upload is in
   progress can still cause CompleteMultipartUpload to fail with
   ``InvalidPart``.


Statistics
==========

Run the ``radosgw-admin bucket stats`` command to see compression statistics
for a given bucket:

.. prompt:: bash #

   radosgw-admin bucket stats --bucket=<name>

::

  {
  ...
      "usage": {
          "rgw.main": {
              "size": 1075028,
              "size_actual": 1331200,
              "size_utilized": 592035,
              "size_kb": 1050,
              "size_kb_actual": 1300,
              "size_kb_utilized": 579,
              "num_objects": 104
          }
      },
  ...
  }

Other commands and APIs will report object and bucket sizes based on their
uncompressed data.

The ``size_utilized`` and ``size_kb_utilized`` fields represent the actual
bytes stored on disk, in bytes and kilobytes respectively. This value reflects
the effects of both compression and encryption:

* With compression only: size after compression
* With AEAD encryption only (e.g., AES-256-GCM): size after encryption
  (includes authentication tag overhead)
* With both compression and encryption: size after compression then encryption

See :ref:`radosgw-encryption` for details on encryption algorithms.

