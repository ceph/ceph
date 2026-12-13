.. _radosgw-cloud-restore:

=============
Cloud Restore
=============

The :doc:`cloud-transition` feature makes it possible to transition objects to a remote
cloud service. The ``cloud-restore`` feature described below enables restoration
of those transitioned objects from the remote S3 endpoints into the local
RGW deployment.

This feature currently enables the restoration of objects transitioned to
S3-compatible cloud services. In order to facilitate this,
the ``retain_head_object`` option should be set to ``true``
in the ``tier-config`` when configuring the storage class.

Objects can be restored using the `S3 RestoreObject <https://docs.aws.amazon.com/AmazonS3/latest/API/API_RestoreObject.html>`_
API. The restored copies will be retained within RGW only for the number
of ``days`` specified. However if ``days`` is not provided, the restored copies
are considered permanent and will be treated as regular objects.
In addition, by enabling the ``allow_read_through`` option,
the `S3 GetObject <https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html>`_
API can be used to restore the object temporarily.


Experimental durable admission
-------------------------------

Native RADOS deployments can opt in to ``rgw_restore_durable_admission`` (default
``false``, requires restart). This saves a private request record before changing
the object's status to Pending. The record retains the selected bucket instance,
object version, source generation, requested days, originating zone, and complete
tier policy, remote bucket, and remote object identity. Workers can recover an acknowledged request after a frontend crash,
or an append that committed despite a lost acknowledgement, without adopting a
later tier configuration. A replaced source generation cannot inherit the request.
An error response does not establish whether a queued request was committed.

New records use version 4 in ``restore.intent.v4.<shard>`` in the Restore pool.
Existing ``restore.<shard>``, ``restore.intent.v2.<shard>``, and
``restore.intent.v3.<shard>`` records retain their wire formats and processing
policies. Before enabling admission, quiesce new Restore submissions, upgrade every
frontend, native head mutator, and Restore worker to support version 4, and drain all three
older namespaces. This includes gateways that do not themselves submit Restore
requests, because ordinary replacement and deletion must preserve publication
proofs, and readers must recognize logically absent proof-only heads. The new
writer refuses admission while older work remains. Resume submissions after this
coordinated activation; mixed old and
new writers are unsupported. Keep ``rgw_restore_max_objs`` unchanged while any
queue contains work. This protocol cannot reconstruct policy missing from a
version-1 Pending object that has no queue record.

Disabling new admission preserves recovery of accepted version-2, version-3, and version-4
requests. Drain every namespace before removing this capability or downgrading.
Private request records contain cloud credentials; completion candidates can also
contain endpoint credentials. Maintain service-only access to the Restore pool.
Credential rotation does not rewrite accepted requests or prepared deliveries.

Version-3 and version-4 workers persist native completion notification payloads and destination
policy before publishing restored data. They confirm the exact publication before
sending events. Confirmed delivery survives replacement or deletion of the local
object and changes to notification configuration. Success requires a synchronous
endpoint acknowledgement or a persistent notification queue commit acknowledgement;
it does not require the persistent queue's eventual endpoint delivery. A delivery
error requeues the request without blocking later entries in the shard. Retries
preserve event IDs and may deliver duplicates,
including after an acknowledgement is lost or only some destinations succeed.
Read-through waiters can use published data while event delivery is pending.
For version 4, a retained native publication proof also establishes data readiness
while journal reads or confirmation acknowledgements are unavailable; delivery
continues retrying independently.

Version 4 writes an attempt-bound publication proof in the same native atomic
operation as the restored head. Ordinary replacement and deletion retain that
proof until notification delivery is acknowledged. Recovery can therefore confirm
publication after replacement or deletion without fetching again or adopting the
current object's metadata. A retained proof alone does not make a deleted object
visible. Source admission also checks the frozen physical head version, so a late
worker cannot admit an older source generation after a completed receipt is removed.

After all destinations acknowledge, version-4 workers clear candidate payloads,
remove the exact head proof with a version check, and remove the receipt. A bounded
background scan retries interrupted cleanup and reclaims stale unpublished
candidates. Live-head cleanup uses the native attribute/index mutation path to
advance the metadata-source witness and preserves the object's modification time.
It waits while a newer Restore attempt owns Pending status. Version-3
receipts remain retained indefinitely: an unconfirmed older candidate whose head
was replaced or deleted remains ambiguous and cannot safely be upgraded or
discarded. Resolve and drain older work before activating the new protocol.


Experimental multipart layout preservation
-----------------------------------------

Native RADOS deployments can enable ``rgw_preserve_multipart_layout`` (default
``false``, requires restart) to capture original multipart boundaries before cloud
transition retires the local parts. A separate versioned native object attribute
records each actual part number, logical byte size, and optional native checksum.
Restore retains that record while rebuilding the physical data layout. Part GET,
HEAD, and ObjectParts enumeration use the saved logical boundaries, independently
of the cloud service's upload chunks or the restored RADOS stripe sizes.

Upgrade every frontend and reader before enabling capture. Captured records remain
readable when capture is disabled; do not downgrade readers while these records
exist. The initial implementation supports plain multipart objects. Encrypted or
compressed multipart transition fails before retiring the local source when capture
is enabled. Objects already transitioned without a record cannot recover their
original boundaries from their multipart ETag. This setting is independent of
durable Restore admission.


Cloud Storage Class Tier Configuration
--------------------------------------

The :ref:`radosgw_cloud_tier_configuration`
of the storage class configured for data transition is used to restore
objects as well::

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
      "target_storage_class": <target-storage-class>,
      "multipart_sync_threshold": {object_size},
      "multipart_min_part_size": {part_size},
      "retain_head_object": <true | false>
    }

The below options have been added to the tier configuration to facilitate object restoration.

* ``restore_storage_class`` (string)

  The storage class to which object data is to be restored. Default value is ``STANDARD``.


Read-through Specific Configurables
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

* ``allow_read_through`` (``true`` | ``false``)

  If ``true``, enables ``read-through``. Objects can then be restored using the ``S3 GetObject`` API.

* ``read_through_restore_days`` (integer)

  The duration for which objects restored via ``read-through`` are retained.
  Default value is ``1`` day.

For example:

.. prompt:: bash #

   radosgw-admin zonegroup placement modify --rgw-zonegroup default \
                                              --placement-id default-placement \
                                              --storage-class CLOUDTIER \
                                              --tier-config=endpoint=http://XX.XX.XX.XX:YY,\
                                              access_key=<access_key>,secret=<secret>, \
                                              retain_head_object=true, \
                                              restore_storage_class=COLDTIER, \
                                              allow_read_through=true, \
                                              read_through_restore_days=10



S3 Glacier Specific Configurables
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To restore objects archived in an S3 Glacier or Tape cloud storage class, the
data must first be restored to the cloud service before being read and
downloaded into RGW. To enable this process, ensure the storage class
is configured with ``--tier-type=cloud-s3-glacier``. Additionally,
the following configurables should be set accordingly:

* ``glacier_restore_days`` (integer)

  The duration for which the objects are to be restored on the remote cloud service.

* ``glacier_restore_tier_type`` (``Standard`` | ``Expedited`` | ``NoTier``)

  The type of retrieval within the cloud service, which may represent different
  pricing. Supported options are ``Standard``, ``Expedited`` and ``NoTier``.

  ``NoTier`` for the s3 servers which does not follow options in ``Tier`` as per s3 protocol.


For example:

.. prompt:: bash #

   radosgw-admin zonegroup placement add --rgw-zonegroup=default \
                                           --placement-id=default-placement \
                                           --storage-class=CLOUDTIER-GLACIER --tier-type=cloud-s3-glacier
   radosgw-admin zonegroup placement modify --rgw-zonegroup default \
                                              --placement-id default-placement \
                                              --storage-class CLOUDTIER \
                                              --tier-config=endpoint=http://XX.XX.XX.XX:YY,\
                                              access_key=XXXXX,secret=YYYYY, \
                                              retain_head_object=true, \
                                              target_storage_class=Glacier, \
                                              ............ \
                                              ............ \
                                              restore_storage_class=COLDTIER, \
                                              glacier_restore_days=2, \
                                              glacier_restore_tier_type=Expedited

::

    [
        {
            "key": "default-placement",
            "val": {
                "name": "default-placement",
                "tags": [],
                "storage_classes": [
                    "CLOUDTIER-GLACIER",
                    "STANDARD"
                ],
                "tier_targets": [
                    {
                        "key": "CLOUDTIER-GLACIER",
                        "val": {
                            "tier_type": "cloud-s3-glacier",
                            "storage_class": "CLOUDTIER-GLACIER",
                            "retain_head_object": "true",
                            "s3": {
                                "endpoint": http://XX.XX.XX.XX:YY,
                                "access_key": "XXXXX",
                                "secret": "YYYYY",
                                "host_style": "path",
                                "target_storage_class": "Glacier",
                                .......
                                .......
                            }
                            "allow_read_through": true,
                            "read_through_restore_days": 10,
                            "restore_storage_class": "COLDTIER",
                            "s3-glacier": {
                                "glacier_restore_days": 2
                                "glacier_restore_tier_type": "Expedited"
                            }
                        }
                    }
                ]
            }
        }
    ]


Examples of Restore Objects
---------------------------

Using the S3 RestoreObject CLI
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The `S3 restore-object <https://awscli.amazonaws.com/v2/documentation/api/latest/reference/s3api/restore-object.html>`_
CLI supports these options:

.. prompt:: bash $

   aws s3api restore-object --bucket <value> \
                              --key <value> \
                              [--version-id <value>] \
                              --restore-request (structure) { \
                                Days=<integer> \
                              }


.. note:: The parameter ``Days`` is optional and if not provided, the object is restored permanently.

Example 1:

.. prompt:: bash $

   aws s3api restore-object --bucket bucket1 --key doc1.rtf \
                              [--version-id 3sL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY+MTRCxf3vjVBH40Nr8X8gdRQBpUMLUo] \
                              --restore-request Days=10 \
                              ....


This will restore the object ``doc1.rtf`` at an optional version,
for the duration of 10 days.

.. note:: The restoration period of these temporary copies can be updated by reissuing the request with a new period.


Example 2:

.. prompt:: bash $

   aws s3api restore-object --bucket bucket1 --key doc2.rtf --restore-request {} ....


This will restore the object ``doc2.rtf`` permanently and it will be treated as regular object.


Using the S3 GetObject CLI
~~~~~~~~~~~~~~~~~~~~~~~~~~

Ensure that the ``allow_read_through`` tier-config option is enabled.

Example 3:

.. prompt:: bash $

   aws s3api get-object --bucket bucket1 --key doc3.rtf ....


This will restore the object ``doc3.rtf`` for ``read_through_restore_days`` days.

The ``rgw_read_through_timeout_ms`` configuration option controls how long the
``GET`` request will wait for restore completion before returning a timeout error.
The default is 10000 milliseconds (10 seconds). Setting this to 0 disables waiting,
requiring clients to poll for completion by retrying the ``GET`` request.


Verifying the Restoration Status
--------------------------------
Verify the status of the restoration by issuing
an `S3 HeadObject <https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html#API_HeadObject_ResponseSyntax>`_
request. The response includes the ``x-amz-restore`` header if object restoration
is in progress or a copy of it is already restored.

Example:

.. prompt:: bash $

   aws s3api head-object --key doc1.rtf --bucket bucket1 ....


The ``radosgw-admin`` CLI can be used to check restoration status and other
details.

Example:

.. prompt:: bash #

   radosgw-admin object stat --bucket bucket1 --object doc1.rtf



Restored Object Properties
--------------------------

Storage
~~~~~~~
Objects are restored to the storage class configured via ``restore_storage_class``
in the tier-config. However, as
per `S3 RestoreObject <https://docs.aws.amazon.com/AmazonS3/latest/API/API_RestoreObject.html>`_
API the storage class of restored objects should remain unchanged. Therefore, for
temporary copies, the ``x-amz-storage-class`` will continue to reflect the
original cloud-tier storage class.


mtime
~~~~~
The ``mtime`` of the transitioned and restored objects should remain unchanged.


Lifecycle
~~~~~~~~~
``Temporary`` copies are not subject to transition to the cloud. However, as is the
case with cloud-transitioned objects, they can be deleted via regular lifecycle (LC)
expiration rules or an external S3 ``delete`` request.

``Permanent`` copies are treated as regular objects and are subject to applicable LC
policies.


Replication
~~~~~~~~~~~
``Temporary`` copies are not replicated and will be retained only by the zone
on which the restore request is initiated.

``Permanent`` copies are replicated like other regular objects.


Versioned Objects
~~~~~~~~~~~~~~~~~

The behavior of restoring versioned objects depends on whether the source
tier was configured with ``retain_current_version`` (see
:ref:`radosgw-cloud-transition`).

``retain_current_version=false`` (default)
   At transition, the original current version becomes non-current and a
   delete marker is written as the new current. Restoring with an explicit
   ``--version-id`` updates that non-current version in place. Restoring
   without a ``--version-id`` operates on whatever the OLH currently
   resolves to (typically the delete marker or a null-version overwrite).

``retain_current_version=true``
   At transition, the original current version is replaced in place with
   a cloud-tier stub but remains the current version. Restoring without a
   ``--version-id`` resolves the current version via the OLH and updates
   that version's data, leaving it as current.

In either case, an explicit ``--version-id`` targets that exact version.
For a suspended bucket where a null-version overwrite became current
after transition, restoring without a ``--version-id`` updates the
null-version slot.



Future Work
-----------

* Admin Ops

* Notifications

