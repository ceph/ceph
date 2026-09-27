.. _radosgw-cloud-transition:

================
Cloud Transition
================

This feature makes it possible to transition S3 objects to a remote cloud
service as part of the `object lifecycle
<https://docs.aws.amazon.com/AmazonS3/latest/dev/object-lifecycle-mgmt.html>`_
via :ref:`storage_classes`. The transition is unidirectional: data cannot be
transitioned back from the remote zone. The purpose of this feature is to
enable data transition to multiple cloud providers. Cloud providers compatible
with AWS (S3) are supported.

We use a special storage class of tier type ``cloud-s3`` or
``cloud-s3-glacier`` to configure the remote cloud S3 object store service to
which data is transitioned. These classes are defined in terms of zonegroup
placement targets and, unlike regular storage classes, do not need a data pool.

User credentials for the remote cloud object store service must be
configured. Note that source ACLs will not be preserved. It is possible
to map permissions of specific source users to specific destination users.


Cloud Storage Class Tier Type
-----------------------------

* ``tier-type`` (string)

  The type of remote cloud service that will be used to transition objects.
  The below tier types are supported:

  * ``cloud-s3`` : Regular S3 compatible object store service.

  * ``cloud-s3-glacier`` : S3 Glacier or Tape storage services.

.. _radosgw_cloud_tier_configuration:

Cloud Storage Class Tier Configuration
--------------------------------------

::

  {
    "access_key": <access>,
    "secret": <secret>,
    "endpoint": <endpoint>,
    "region": <region>,
    "host_style": <path | virtual>,
    "acls": [ { "type": <id | email | uri>,
                "source_id": <source_id>,
                "dest_id": <dest_id> } ... ],
    "location_constraint": <location-constraint>,
    "target_path": <target_path>,
    "target_by_bucket": <true | false>,
    "target_by_bucket_prefix": <template>,
    "target_storage_class": <target-storage-class>,
    "multipart_sync_threshold": {object_size},
    "multipart_min_part_size": {part_size},
    "retain_head_object": <true | false>,
    "retain_current_version": <true | false>
  }


Cloud Transition Specific Configurables
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

* ``access_key`` (string)

  The remote cloud S3 access key.

* ``secret`` (string)

  The secret key for the remote cloud S3 service.

* ``endpoint`` (string)

  URL of remote cloud S3 service.

* ``region`` (string)

  The remote cloud S3 service region name.

* ``host_style`` (path | virtual)

  Type of host style to be used when accessing the remote cloud S3 service
  (default: ``path``).

* ``acls`` (array)

  Contains a list of ``acl_mappings``.

* ``acl_mapping`` (container)

  Each ``acl_mapping`` structure contains ``type``, ``source_id``, and
  ``dest_id``. These define the ACL mutation to be done on each object. An ACL
  mutation makes it possible to convert a source userid to a destination
  userid.

* ``type`` (id | email | uri)

  ACL type: ``id`` defines userid, ``email`` defines user by email,
  and ``uri`` defines user by ``uri`` (group).

* ``source_id`` (string)

  ID of user in the source zone.

* ``dest_id`` (string)

  ID of user on the destination.

* ``target_path`` (string)

  A string that defines how the target path is constructed. The target path
  specifies a prefix to which the source bucket-name/object-name is appended.
  If not specified and ``target_by_bucket`` is ``false``, the ``target_path``
  created is ``rgwx-${zonegroup}-${storage_class}-cloud-bucket``.

  Supports the template variables ``${zonegroup}`` and ``${storage_class}``.

  The ``target_path`` value is only used when ``target_by_bucket`` is ``false``.

  For example: ``target_path = rgwx-${zonegroup}-archive/``

* ``target_by_bucket`` (boolean)

  When enabled, each source bucket transitions to a dedicated destination
  bucket rather than sharing a common target. Defaults to ``false`` to
  preserve the legacy behavior.

  When RGW creates a destination bucket, the CreateBucket request carries
  the tags of the source bucket. On AWS this requires ``s3:TagResource``
  in addition to ``s3:CreateBucket``. If the request with tags fails,
  RGW retries without tags. A destination bucket that already exists
  keeps its tags.

* ``target_by_bucket_prefix`` (string)

  Optional template used when ``target_by_bucket`` is true to derive the
  destination bucket name. Supports the variables ``${zonegroup}``,
  ``${storage_class}``, ``${bucket}``, ``${tenant}``, and ``${owner}``.
  The ``${owner}`` variable expands to the bucket owner's identifier
  (the user ID for user-owned buckets, or the account ID for account-owned
  buckets). If unset, the template falls back to the built-in default
  ``rgwx-${zonegroup}-${storage_class}-${bucket}``.

.. note::
   S3 bucket naming constraints still apply on the destination side
   (lowercase letters and numbers, 3-63 characters, no slashes). RGW
   lowercases the derived bucket name. If you include slashes or invalid
   characters in a custom template, bucket creation may still fail on the
   target cloud.

For example, to enable per-bucket targeting with a custom prefix:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup default \
                                              --placement-id default-placement \
                                              --storage-class CLOUDTIER \
                                              --tier-config=target_by_bucket=true,\
                                              target_by_bucket_prefix=archive-${owner}-${bucket}

* ``location_constraint`` (string)

  Specifies the region where the target bucket will be created on the remote
  S3 endpoint. For AWS, specify this only if the region is other than
  US East (``us-east-1``).

* ``target_storage_class`` (string)

  A string that defines the target storage class to which the object transitions.
  If not specified, the object is transitioned to the ``STANDARD`` storage class.

* ``retain_head_object`` (true | false)

  If ``true``, the metadata of the object transitioned to the cloud service is retained
  as a cloud-tiered stub. If ``false`` (default), the object is deleted after the transition.
  This option applies to non-versioned objects and non-current versions in versioned buckets.
  For current versions in versioned buckets, see ``retain_current_version``.
  Setting this to ``false`` also clears ``retain_current_version``.

* ``retain_current_version`` (true | false)

  If ``true``, when transitioning current versions in versioned buckets, the HEAD
  object is retained as a cloud-tiered stub instead of creating a delete marker.
  The stub has size=0 and storage class set to the cloud tier name.
  If ``false`` (default), a delete marker is created and the transitioned version
  becomes non-current, matching the behavior of LifecycleExpiration.
  This option only applies to current versions in versioned buckets.
  Requires ``retain_head_object`` to be ``true``.


S3 Specific Configurables
~~~~~~~~~~~~~~~~~~~~~~~~~

Currently, cloud transition will work only with backends that are compatible with
AWS S3 protocol. There are a few configurables that can be used to tweak behavior
when accessing cloud services::

  {
    "multipart_sync_threshold": {object_size},
    "multipart_min_part_size": {part_size}
  }

* ``multipart_sync_threshold`` (integer)

  Objects this size or larger will be transitioned to the cloud using multipart upload.
  For compressed objects sent decompressed, this compares the uncompressed size.

* ``multipart_min_part_size`` (integer)

  Minimum part size to use when transitioning objects using multipart upload.


How to Configure
~~~~~~~~~~~~~~~~

See :ref:`adding_a_storage_class` for how to configure storage-class for a zonegroup. The cloud transition requires a creation of a special storage class with tier type defined as ``cloud-s3`` or ``cloud-s3-glacier``.

.. note:: If you have not performed previous :ref:`Multisite Configuration <multisite>`,
          a ``default`` zone and zonegroup are created for you, and changes
          to the zone/zonegroup will not take effect until the Ceph Object
          Gateways (RGW daemons) are restarted. If you have created a realm for multisite,
          the zone/zonegroup changes will take effect once the changes are
          committed with ``radosgw-admin period update --commit``.

.. prompt:: bash #

   radosgw-admin zonegroup placement add --rgw-zonegroup={zone-group-name} \
                                           --placement-id={placement-id} \
                                           --storage-class={storage-class-name} \
                                           --tier-type=cloud-s3 

For example

.. prompt:: bash #

   radosgw-admin zonegroup placement add --rgw-zonegroup=default \
                                           --placement-id=default-placement \
                                           --storage-class=CLOUDTIER --tier-type=cloud-s3

::

  [
      {
          "key": "default-placement",
          "val": {
              "name": "default-placement",
              "tags": [],
              "storage_classes": [
                  "CLOUDTIER",
                  "STANDARD"
              ],
              "tier_targets": [
                  {
                      "key": "CLOUDTIER",
                      "val": {
                          "tier_type": "cloud-s3",
                          "storage_class": "CLOUDTIER",
                          "retain_head_object": "false",
                          "s3": {
                              "endpoint": "",
                              "access_key": "",
                              "secret": "",
                              "host_style": "path",
                              "location_constraint": "",
                              "target_storage_class": "",
                              "target_path": "",
                              "acl_mappings": [],
                              "multipart_sync_threshold": 33554432,
                              "multipart_min_part_size": 33554432
                          }
                      }
                  }
              ]
          }
      }
  ]

.. note:: Once a storage class
          of ``--tier-type=cloud-s3`` or ``--tier-type=cloud-s3-glacier``
          is created it cannot be later modified to any other storage class type.

The tier configuration can be then performed using the following command:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup={zone-group-name} \
                                              --placement-id={placement-id} \
                                              --storage-class={storage-class-name} \
                                              --tier-config={key}={val}[,{key}={val}]

The ``key`` in the configuration specifies the config variable to be updated, and
the ``val`` specifies its new value.

For example:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup default \
                                              --placement-id default-placement \
                                              --storage-class CLOUDTIER \
                                              --tier-config=endpoint=http://XX.XX.XX.XX:YY,\
                                              access_key=<access_key>,secret=<secret>, \
                                              multipart_sync_threshold=44432, \
                                              multipart_min_part_size=44432, \
                                              retain_head_object=true

Nested tier configuration values can be accessed using periods. This notation
works similarly to how nested fields are accessed in JSON with tools like ``jq``.
Note that the use of period separators ``(.)`` is specific to key access within ``--tier-config``,
and should not be confused with Ceph RGW patterns for realm/zonegroup/zone. 
For example:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup={zone-group-name} \
                                              --placement-id={placement-id} \
                                              --storage-class={storage-class-name} \
                                              --tier-config=acls.source_id=${source-id}, \
                                              acls.dest_id=${dest-id}

Configuration array entries can be accessed by specifying the specific entry to
be referenced enclosed in square brackets, and adding a new array entry can be
performed with an empty array `[]`.
For example, creating a new ``acl`` array entry:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup={zone-group-name} \
                                              --placement-id={placement-id} \
                                              --storage-class={storage-class-name} \
                                              --tier-config=acls[].source_id=${source-id}, \
                                              acls[${source-id}].dest_id=${dest-id}, \
                                              acls[${source-id}].type=email

An entry can be removed by supplying ``--tier-config-rm={key}``.

For example:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup default \
                                              --placement-id default-placement \
                                              --storage-class CLOUDTIER \
                                              --tier-config-rm=acls.source_id=testid
   radosgw-admin zonegroup placement modify --rgw-zonegroup default \
                                              --placement-id default-placement \
                                              --storage-class CLOUDTIER \
                                              --tier-config-rm=target_path

.. warning:: Objects already transitioned to a cloud storage class cannot be
   restored after the storage class is removed, and lifecycle rules that
   transition objects to it fail. Remove a cloud storage class only when no
   object and no lifecycle rule uses it.

The storage class can be removed using the following command:

.. prompt:: bash #

   radosgw-admin zonegroup placement rm --rgw-zonegroup={zone-group-name} \
                                          --placement-id={placement-id} \
                                          --storage-class={storage-class-name}

For example:

.. prompt:: bash #

   radosgw-admin zonegroup placement rm --rgw-zonegroup default \
                                          --placement-id default-placement \
                                          --storage-class CLOUDTIER

::

  [
      {
          "key": "default-placement",
          "val": {
              "name": "default-placement",
              "tags": [],
              "storage_classes": [
                  "STANDARD"
              ]
          }
      }
  ]


Object Modification and Limitations
-----------------------------------

The cloud storage class, once configured, can be used like any other storage
class when defining bucket lifecycle (LC) rules. For example::

  <LifecycleConfiguration>
    <Rule>
      ....
      <Transition>
        ....
        <StorageClass>CLOUDTIER</StorageClass>
      </Transition>
    </Rule>
  </LifecycleConfiguration>

Since the transition is unidirectional, when configuring S3
lifecycle rules, the cloud storage class should be specified
last among all the storage classes the object transitions to.
Subsequent rules (if any) do not apply post-transition to the cloud.

Compressed objects are decompressed before uploading to the cloud. Encrypted
objects, including compressed encrypted objects, are uploaded as stored, with
their encryption attributes kept only on the retained source stub, so they are
not transitioned when ``retain_head_object`` is false.

Due to API limitations, there is no way to preserve the original object
modification time and ETag, which are stored as metadata attributes
on the destination objects, as shown below::

  x-amz-meta-rgwx-source: rgw
  x-amz-meta-rgwx-source-etag: ed076287532e86365e841e92bfc50d8c
  x-amz-meta-rgwx-source-key: lc.txt
  x-amz-meta-rgwx-source-encrypted: true (encrypted objects only)
  x-amz-meta-rgwx-source-mtime: 1608546349.757100363
  x-amz-meta-rgwx-versioned-epoch: 0

In order to allow cloud services to detect the source and map
user-defined ``x-amz-meta-`` attributes, two additional new
attributes are added to the objects being transitioned:

* ``x-rgw-cloud`` : ``true``/``false``

   ``true``, by default, if the object is being transitioned from RGW.

* ``x-rgw-cloud-keep-attrs`` : ``true`` / ``false``

   If set to default ``true``, the cloud service should map and store all
   the ``x-amz-meta-*`` attributes. If it cannot, then the operation should fail.

   If set to ``false``, the cloud service can ignore such attributes and
   just store the object data being sent.

By default, post-transition, the source object gets deleted. But it is possible
to retain its metadata with updated values (including ``storage-class``
and ``object-size``) by setting the config option ``retain_head_object``
to true. However a ``GET`` operation on such an object will still fail
with an ``InvalidObjectState`` error. Any other operations against original
source objects will be for its metadata entries only keeping transitioned
objects intact.

For example:

.. prompt:: bash $

   s3cmd info s3://bucket/lc.txt

::

  s3://bucket/lc.txt (object):
     File size: 12
     Last mod:  Mon, 21 Dec 2020 10:25:56 GMT
     MIME type: text/plain
     Storage:   CLOUDTIER
     MD5 sum:   ed076287532e86365e841e92bfc50d8c
     SSE:       none
     Policy:    none
     CORS:      none
     ACL:       M. Tester: FULL_CONTROL
     x-amz-meta-s3cmd-attrs: atime:1608466266/ctime:1597606156/gid:0/gname:root/md5:ed076287532e86365e841e92bfc50d8c/mode:33188/mtime:1597605793/uid:0/uname:root
  
.. prompt:: bash $

   s3cmd get s3://bucket/lc.txt lc_restore.txt

::

  download: 's3://bucket/lc.txt' -> 'lc_restore.txt'  [1 of 1]
  ERROR: S3 error: 403 (InvalidObjectState)

To avoid object name collisions across buckets, the source bucket name is
prepended to the target object name. If the object is versioned, the object's
``versionid`` is appended.

Below is the object name format::

  s3://<target_path>/<source_bucket_name>/<source_object_name>(-<source_object_version_id>)

The version id is appended for non-current versions. The ``null`` version is
stored under the bare object name, without a suffix.

Null versions transitioned by earlier releases are stored as
``<source_object_name>-null``. A restore looks for the bare name and will not
find them, so any such objects have to be copied back from the cloud service
manually.

.. _versioned_objects:

Versioned Objects
~~~~~~~~~~~~~~~~~

For versioned objects:

* If both ``retain_head_object`` and ``retain_current_version`` are ``true``,
  current versions are updated in place to be cloud-tiered stubs (size=0,
  CloudTiered category). No delete marker is created. The version ID is
  appended to the cloud object key.

* If ``retain_current_version`` is ``false`` (default), current versions are made
  non-current with a delete marker created, matching the behavior of LifecycleExpiration.

* For non-current versions, the ``retain_head_object`` setting applies.

* If a version, current or non-current, is locked (it has an unexpired
  object lock retention period or a legal hold), its transition is skipped,
  so its data stays in the cluster. It is transitioned by a later
  lifecycle run once the lock no longer applies.


Restoring Objects
-----------------
The objects transitioned to cloud can now be restored. For more information, refer to
:ref:`Restoring Objects from Cloud <radosgw-cloud-restore>`.


Retry Behavior
--------------
When the remote cloud endpoint reports a transient error, RGW retries the
request with backoff rather than failing the lifecycle action immediately.

If the retry budget is exhausted the operation is not completed and is
retried on the next lifecycle pass.

.. confval:: rgw_cloud_tier_retry_limit
.. confval:: rgw_cloud_tier_retry_delay_ms
.. confval:: rgw_cloud_tier_retry_max_ms


Future Work
-----------

* Send presigned redirect or read-through the objects transitioned to cloud.

* Support transition to other cloud providers (like Azure).
