================
Bucket Inventory
================

.. versionadded:: Umbrella

.. contents::

Bucket inventory delivers reports that list the objects in a bucket, with
selected metadata, to a destination bucket. RGW generates a new report on a
daily or weekly schedule (see `Schedule`_). Each report is a listing of the
bucket at the time it was generated and is not updated afterwards.

Reading a report is an alternative to listing the bucket through the API,
which takes many requests when the bucket holds many objects. Reports suit
recurring jobs that need metadata for every object, such as auditing
encryption or replication status, selecting objects for batch processing, or
loading object metadata into analytics tools.

Reports are written as either `Parquet`_ (``.parquet``) or gzip-compressed
``CSV`` (``.csv.gz``) files, together with a ``manifest.json`` and
``manifest.checksum`` using the same layout as `AWS S3 Inventory`_. Tools that
read AWS inventory reports can read these as well.

A bucket can have up to 1000 inventory configurations. Each one has its own
destination, format, prefix filter, schedule, version selection, optional
report encryption, and list of fields.

.. note::

    - ``Parquet`` (when built with Apache Arrow) and gzip-compressed ``CSV``
      formats are supported. ``ORC`` is rejected.
    - See `Destination Bucket`_ for what the destination bucket needs.


Configuration
-------------

The configuration is set with the `PutBucketInventoryConfiguration`_ API. For
example, with the AWS CLI:

.. prompt:: bash $

   aws s3api put-bucket-inventory-configuration --bucket mybucket --id daily \
     --inventory-configuration file://inventory.json

where ``inventory.json`` contains:

.. code-block:: json

   {
     "Id": "daily",
     "IsEnabled": true,
     "Filter": {"Prefix": "data/"},
     "IncludedObjectVersions": "All",
     "Schedule": {"Frequency": "Daily"},
     "Destination": {
       "S3BucketDestination": {
         "Bucket": "arn:aws:s3:::inventory-bucket",
         "Format": "Parquet",
         "Prefix": "reports",
         "Encryption": {"SSEKMS": {"KeyId": "my-kms-key"}}
       }
     },
     "OptionalFields": [
       "Size", "LastModifiedDate", "ETag", "StorageClass",
       "EncryptionStatus", "ChecksumAlgorithm"
     ]
   }

To use a destination bucket of another tenant, use ``tenant:bucket`` as the
bucket name in the ARN (e.g. ``arn:aws:s3:::tenant2:inventory-bucket``).
If ``AccountId`` is specified on ``S3BucketDestination``, it is validated
against the owner of the destination bucket when the configuration is set
and before every report delivery.

The other configuration APIs are supported as well:

- `GetBucketInventoryConfiguration`_
- `ListBucketInventoryConfigurations`_ (paginated at up to 100 configurations
  per response via ``continuation-token`` / ``NextContinuationToken``)
- `DeleteBucketInventoryConfiguration`_

Setting, changing or deleting a configuration requires the
``s3:PutInventoryConfiguration`` permission on the source bucket. Reading or
listing them requires ``s3:GetInventoryConfiguration``.


Destination Bucket
------------------

The destination bucket must exist in the same cluster, and it cannot be the
source bucket. It can be in another tenant. It is an ordinary bucket: it can
have lifecycle rules of its own, for example to expire old reports.

Report encryption:

- If ``Destination.S3BucketDestination.Encryption`` is specified (``SSE-S3``
  or ``SSE-KMS`` with ``KeyId``), report data files and manifests are encrypted
  with that configuration.
- Otherwise, if the destination bucket has a default encryption policy
  (``AES256`` or ``aws:kms``), that default encryption is applied to the
  delivered reports.

Report objects are written by RGW itself, not through a client request, so
placement target compression (Parquet and ``.csv.gz`` are already compressed)
and destination bucket/user quotas are not applied.

Reports are written to the destination bucket as the ``s3.amazonaws.com``
service principal, so the destination bucket must have a policy that allows
this principal to put objects. The policy is checked when the configuration
is set and again before every report. For example:

.. code-block:: json

   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"Service": "s3.amazonaws.com"},
       "Action": "s3:PutObject",
       "Resource": "arn:aws:s3:::inventory-bucket/*",
       "Condition": {
         "ArnLike": {"aws:SourceArn": "arn:aws:s3:::mybucket"},
         "StringEquals": {"aws:SourceAccount": "<owner of mybucket>"}
       }
     }]
   }

The conditions are optional. ``aws:SourceArn`` limits delivery to reports of
the given source buckets, and ``aws:SourceAccount`` to source buckets owned by
the given user or account. When report encryption is enabled,
``s3:x-amz-server-side-encryption`` (and ``s3:x-amz-server-side-encryption-aws-kms-key-id``
for SSE-KMS) are also populated in the policy evaluation environment.


Report Contents
---------------

Each row in the report describes one object, or one object version if
``IncludedObjectVersions`` is ``All``. If ``Filter.Prefix`` is configured,
only objects matching that prefix are included. Rows are ordered by key.
The ``bucket`` and ``key`` columns are always present (in CSV format, ``Key``
is URL-encoded per the AWS S3 Inventory specification). With ``All``, the
``version_id``, ``is_latest`` and ``is_delete_marker`` columns are added.
Objects that were written before versioning was enabled on the bucket have
the version id ``null``. Delete markers include ``LastModifiedDate`` (and
``ObjectOwner`` when present) and have no size, ETag, storage class, or
object-attribute fields.

All 19 AWS S3 Inventory ``OptionalFields`` are accepted:

- Populated directly from the bucket index (zero per-object reads):
  ``Size``, ``LastModifiedDate``, ``ETag``, ``StorageClass``,
  ``IsMultipartUploaded``, ``ObjectOwner``, and ``LifecycleExpirationDate``
  (when the bucket's lifecycle rules do not filter on object tags).
- Populated via lazy per-object attribute reads (only fetched when at least
  one of these fields is selected):
  ``EncryptionStatus``, ``BucketKeyStatus``, ``ChecksumAlgorithm``,
  ``ReplicationStatus``, ``ObjectLockRetainUntilDate``, ``ObjectLockMode``,
  ``ObjectLockLegalHoldStatus``, ``ObjectAccessControlList`` (Base64-encoded
  JSON in AWS S3 Inventory ``2022-11-10`` format), and
  ``LifecycleExpirationDate`` (when lifecycle rules filter on object tags).
- Accepted in configuration and schema, but always empty/``null`` (features
  not implemented in RGW):
  ``ObjectLockEventHoldStatus``, ``ObjectLockEventHoldDuration``,
  ``IntelligentTieringAccessTier``, and ``IntelligentTieringReferenceDate``.


Report Layout
-------------

Reports are written under ``<prefix>/<source bucket>/<configuration id>/`` in
the destination bucket (without the leading ``<prefix>/`` if no prefix is
set). For a source bucket in a non-default tenant, ``<source bucket>`` is
``<tenant>:<bucket>``.

- ``data/<uuid>.parquet`` or ``data/<uuid>.csv.gz``: the report
- ``<YYYY-MM-DD>T00-00Z/manifest.json``: the list of report files, their size
  and MD5 checksum, and the schema of the report
- ``<YYYY-MM-DD>T00-00Z/manifest.checksum``: the MD5 of ``manifest.json``

``manifest.json`` is written last, so a report is complete once its manifest
exists.


Schedule
--------

Reports are generated by the lifecycle worker, which visits each bucket once a
day (see ``rgw_lifecycle_work_time``). A ``Daily`` configuration produces one
report per day (UTC). A ``Weekly`` configuration produces one report a week,
on a day of the week that is derived from the source bucket's name. If a day's
report already exists, it is not generated again on that day.

Buckets without inventory configurations are not affected.

For testing, ``rgw_lc_debug_interval`` shortens the lifecycle cycle, and a
lifecycle pass (including inventory) can be started manually with:

.. prompt:: bash #

   radosgw-admin lc process --bucket <source bucket>


.. _Parquet: https://parquet.apache.org/
.. _AWS S3 Inventory: https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory.html
.. _PutBucketInventoryConfiguration: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketInventoryConfiguration.html
.. _GetBucketInventoryConfiguration: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketInventoryConfiguration.html
.. _ListBucketInventoryConfigurations: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBucketInventoryConfigurations.html
.. _DeleteBucketInventoryConfiguration: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketInventoryConfiguration.html
