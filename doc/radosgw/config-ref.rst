.. _radosgw-config-ref:

======================================
 Ceph Object Gateway Config Reference
======================================

The following options can be set in the central configuration database or in
the Ceph configuration file, ``ceph.conf``. An option that is not set in either
place takes its default value.

.. note:: Most deployments are best served by setting options in the central
   configuration database with ``ceph config set`` instead of in
   ``ceph.conf``. The database keeps every gateway's settings in one place,
   and ``ceph config dump`` shows them. See :ref:`ceph-conf-database`.

A Ceph Object Gateway reads its settings from the section for its own Ceph
name, ``client.{name}``. A gateway deployed by cephadm is named
``client.rgw.{daemon-id}``. A gateway started by hand has the name given by
its ``--name`` (or ``-n``) option, such as ``client.radosgw.gateway`` in
:doc:`/man/8/radosgw`. Neither ``rgw`` nor ``radosgw`` is required in the name.

The central configuration database and ``ceph.conf`` match section names
differently:

- In the central configuration database, a section applies to every daemon
  whose name begins with it, compared one dot-separated part at a time:
  ``client.rgw`` applies to ``client.rgw.foo`` but not to ``client.rgw1``.
  For example, this command applies to every gateway named ``client.rgw.*``,
  which includes every gateway deployed by cephadm:

  .. prompt:: bash #

     ceph config set client.rgw rgw_enable_usage_log true

- In ``ceph.conf``, a daemon reads only the section for its full name, then
  ``[client]``, then ``[global]``. A ``[client.rgw]`` section applies only to a
  gateway named exactly ``client.rgw``. To apply a setting to every gateway and
  to ``radosgw-admin`` commands, put it in ``[client]`` or ``[global]``.

.. confval:: rgw_frontends
.. confval:: rgw_data
.. confval:: rgw_enable_apis
.. confval:: rgw_cache_enabled
.. confval:: rgw_cache_lru_size
.. confval:: rgw_dns_name
.. confval:: rgw_dns_s3website_name
.. confval:: rgw_script_uri
.. confval:: rgw_request_uri
.. confval:: rgw_print_continue
.. confval:: rgw_remote_addr_param
.. confval:: rgw_op_thread_timeout
.. confval:: rgw_op_thread_suicide_timeout
.. confval:: rgw_thread_pool_size
.. confval:: rgw_heap_release_interval
.. confval:: rgw_heap_release_bytes
.. confval:: rgw_num_control_oids
.. confval:: rgw_init_timeout
.. confval:: rgw_mime_types_file
.. confval:: rgw_s3_success_create_obj_status
.. confval:: rgw_resolve_cname
.. confval:: rgw_obj_stripe_size
.. confval:: rgw_extended_http_attrs
.. confval:: rgw_exit_timeout_secs
.. confval:: rgw_graceful_stop
.. confval:: rgw_get_obj_window_size
.. confval:: rgw_get_obj_max_req_size
.. confval:: rgw_multipart_min_part_size
.. confval:: rgw_relaxed_s3_bucket_names
.. confval:: rgw_list_buckets_max_chunk
.. confval:: rgw_override_bucket_index_max_shards
.. confval:: rgw_curl_wait_timeout_ms
.. confval:: rgw_copy_obj_progress
.. confval:: rgw_copy_obj_progress_every_bytes
.. confval:: rgw_max_copy_obj_concurrent_io
.. confval:: rgw_admin_entry
.. confval:: rgw_content_length_compat
.. confval:: rgw_bucket_quota_ttl
.. confval:: rgw_user_quota_bucket_sync_interval
.. confval:: rgw_user_quota_sync_interval
.. confval:: rgw_bucket_default_quota_max_objects
.. confval:: rgw_bucket_default_quota_max_size
.. confval:: rgw_user_default_quota_max_objects
.. confval:: rgw_user_default_quota_max_size
.. confval:: rgw_account_default_quota_max_objects
.. confval:: rgw_account_default_quota_max_size
.. confval:: rgw_verify_ssl
.. confval:: rgw_rest_conn_connect_to_resolved_ips
.. confval:: rgw_rest_conn_ip_fail_timeout_secs
.. confval:: rgw_max_chunk_size
.. confval:: rgw_multi_obj_del_max_aio
.. confval:: rgw_smb_frontends
.. confval:: rgw_smb_run_dedup_threads
.. confval:: rgw_smb_run_quota_threads
.. confval:: rgw_smb_run_restore_threads
.. confval:: rgw_smb_run_gc_threads
.. confval:: rgw_smb_run_lc_threads
.. confval:: rgw_smb_run_sync_thread

S3 RDMA Settings
================

For dependencies, build instructions, deployment examples, and the S3 RDMA
request protocol, see :ref:`radosgw-s3rdma`. The guide includes the complete
:ref:`S3 RDMA configuration reference <radosgw-cuobj-config-ref>` and
:ref:`memory sizing and transfer limits <radosgw-cuobj-buffer-limits>`.

Lifecycle Settings
==================

Bucket Lifecycle (LC) configuration can be used to manage your objects so that
they are stored effectively throughout their lifetimes. In past releases,
lifecycle processing was rate-limited by single-threaded processing. As of the
Nautilus release, the Ceph Object Gateway allows for parallel-thread processing
of bucket lifecycles across additional Ceph Object Gateway instances and
replaces in-order index-shard enumeration with a random ordered sequence.

Two options in particular are relevant to adjusting the aggressiveness of
lifecycle processing:

.. confval:: rgw_lc_max_worker
.. confval:: rgw_lc_max_wp_worker

These values can be tuned based upon your specific workload to further increase
the aggressiveness of lifecycle processing. For a workload with a large number
of buckets (thousands), raise the number of workers by increasing
:confval:`rgw_lc_max_worker` from the default value of 3. But for a workload
with a higher number of objects per bucket (hundreds of thousands), raise the
number of parallel threads by increasing :confval:`rgw_lc_max_wp_worker` from
the default value of 3.

.. note:: Before increasing either of these values, validate the current
   Cluster performance and Ceph Object Gateway utilization.

The lifecycle maintenance thread must also be enabled on at least one RGW
daemon for each zone. 

.. confval:: rgw_enable_lc_threads

Each Ceph Object Gateway that runs lifecycle threads starts a lifecycle run
once a day, at the start of the window set by
:confval:`rgw_lifecycle_work_time`, in the host's local time. A run that is
still going at the end of that window continues until it has processed every
bucket.

.. confval:: rgw_lifecycle_work_time

In multisite deployments, beginning with the Quincy 17.2.8 and Reef releases,
every zone processes lifecycle for the buckets that it holds. A zone adds a
bucket to its lifecycle list when the bucket's lifecycle configuration syncs to
it, so a zone that is promoted to master keeps processing. To check, run
``radosgw-admin lc list`` in each zone.

Garbage Collection Settings
===========================

The Ceph Object Gateway allocates storage for new objects immediately.

The Ceph Object Gateway purges the storage space used for deleted and overwritten 
objects in the Ceph Storage cluster some time after the gateway deletes the 
objects from the bucket index. The process of purging the deleted object data 
from the Ceph Storage cluster is known as Garbage Collection or GC.

To view the queue of objects awaiting garbage collection, execute the following

.. prompt:: bash #

   radosgw-admin gc list

.. note:: Specify ``--include-all`` to list all entries, including unexpired
   Garbage Collection objects.

Garbage collection is a background activity that may
execute continuously or during times of low loads, depending upon how the
administrator configures the Ceph Object Gateway. By default, the Ceph Object
Gateway conducts GC operations continuously. Since GC operations are a normal
part of Ceph Object Gateway operations, especially with object delete
operations, objects eligible for garbage collection exist most of the time.

Some workloads may temporarily or permanently outpace the rate of garbage
collection activity. This is especially true of delete-heavy workloads, where
many objects get stored for a short period of time and then deleted. For these
types of workloads, administrators can increase the priority of garbage
collection operations relative to other operations with the following
configuration parameters.

.. confval:: rgw_gc_max_objs
.. confval:: rgw_gc_obj_min_wait
.. confval:: rgw_gc_processor_max_time
.. confval:: rgw_gc_processor_period
.. confval:: rgw_gc_max_concurrent_io

:Tuning Garbage Collection for Delete Heavy Workloads:

As an initial step towards tuning Ceph Garbage Collection to be more
aggressive the following options are suggested to be increased from their
default configuration values::

  rgw_gc_max_concurrent_io = 20
  rgw_gc_max_trim_chunk = 64

.. note:: Modifying these values requires a restart of the RGW service.

Once these values have been increased from default please monitor for performance of the cluster during Garbage Collection to verify no adverse performance issues due to the increased values.

At least one RGW in each zone must have the garbage collection maintenance
thread running:

.. confval:: rgw_enable_gc_threads

Dedup Settings
==============

At least one RGW in each zone must have the dedup background thread running
for dedup operations to function:

.. confval:: rgw_enable_dedup_threads

Multisite Settings
==================

Set the following options for each gateway, in the section for its name, as
described at the start of this page.

.. confval:: rgw_zone
.. confval:: rgw_zonegroup
.. confval:: rgw_realm
.. confval:: rgw_run_sync_thread
.. confval:: rgw_data_log_window
.. confval:: rgw_data_log_changes_size
.. confval:: rgw_data_log_num_shards
.. confval:: rgw_md_log_max_shards
.. confval:: rgw_data_sync_poll_interval
.. confval:: rgw_meta_sync_poll_interval
.. confval:: rgw_bucket_sync_spawn_window
.. confval:: rgw_data_sync_spawn_window
.. confval:: rgw_meta_sync_spawn_window

.. important:: The values of :confval:`rgw_data_log_num_shards` and
   :confval:`rgw_md_log_max_shards` should not be changed after sync has
   started.

S3 Settings
===========

.. confval:: rgw_s3_auth_use_ldap

Swift Settings
==============

.. confval:: rgw_enforce_swift_acls
.. confval:: rgw_swift_tenant_name
.. confval:: rgw_swift_token_expiration
.. confval:: rgw_swift_url
.. confval:: rgw_swift_url_prefix
.. confval:: rgw_swift_auth_url
.. confval:: rgw_swift_auth_entry
.. confval:: rgw_swift_account_in_url
.. confval:: rgw_swift_versioning_enabled
.. confval:: rgw_trust_forwarded_https
.. confval:: rgw_service_provider_name

Logging Settings
================

.. confval:: rgw_log_nonexistent_bucket
.. confval:: rgw_log_object_name
.. confval:: rgw_log_object_name_utc
.. confval:: rgw_usage_max_shards
.. confval:: rgw_usage_max_user_shards
.. confval:: rgw_enable_ops_log
.. confval:: rgw_enable_usage_log
.. confval:: rgw_ops_log_rados
.. confval:: rgw_ops_log_socket_path
.. confval:: rgw_ops_log_data_backlog
.. confval:: rgw_usage_log_flush_threshold
.. confval:: rgw_usage_log_tick_interval
.. confval:: rgw_log_http_headers

Keystone Settings
=================

.. confval:: rgw_keystone_url
.. confval:: rgw_keystone_admin_domain
.. confval:: rgw_keystone_admin_project
.. confval:: rgw_keystone_admin_tenant
.. confval:: rgw_keystone_admin_user
.. confval:: rgw_keystone_admin_password
.. confval:: rgw_keystone_admin_password_path
.. confval:: rgw_keystone_accepted_roles
.. confval:: rgw_keystone_token_cache_size
.. confval:: rgw_keystone_verify_ssl
.. confval:: rgw_keystone_service_token_enabled
.. confval:: rgw_keystone_service_token_accepted_roles
.. confval:: rgw_keystone_expired_token_cache_expiration

Server-side Encryption Settings
===============================

.. confval:: rgw_crypt_s3_kms_backend
.. confval:: rgw_crypt_sse_algorithm

Barbican Settings
=================

.. confval:: rgw_barbican_url
.. confval:: rgw_keystone_barbican_user
.. confval:: rgw_keystone_barbican_password
.. confval:: rgw_keystone_barbican_tenant
.. confval:: rgw_keystone_barbican_project
.. confval:: rgw_keystone_barbican_domain

HashiCorp Vault Settings
========================

.. confval:: rgw_crypt_vault_auth
.. confval:: rgw_crypt_vault_token_file
.. confval:: rgw_crypt_vault_addr
.. confval:: rgw_crypt_vault_prefix
.. confval:: rgw_crypt_vault_secret_engine
.. confval:: rgw_crypt_vault_namespace

SSE-S3 Settings
===============

.. confval:: rgw_crypt_sse_s3_backend
.. confval:: rgw_crypt_sse_s3_vault_secret_engine
.. confval:: rgw_crypt_sse_s3_key_template
.. confval:: rgw_crypt_sse_s3_vault_auth
.. confval:: rgw_crypt_sse_s3_vault_token_file
.. confval:: rgw_crypt_sse_s3_vault_addr
.. confval:: rgw_crypt_sse_s3_vault_prefix
.. confval:: rgw_crypt_sse_s3_vault_namespace
.. confval:: rgw_crypt_sse_s3_vault_verify_ssl
.. confval:: rgw_crypt_sse_s3_vault_ssl_cacert
.. confval:: rgw_crypt_sse_s3_vault_ssl_clientcert
.. confval:: rgw_crypt_sse_s3_vault_ssl_clientkey

KMS Secrets Cache Settings
==========================

.. confval:: rgw_crypt_s3_kms_cache_enabled
.. confval:: rgw_crypt_s3_kms_cache_max_size
.. confval:: rgw_crypt_s3_kms_cache_positive_ttl
.. confval:: rgw_crypt_s3_kms_cache_transient_error_ttl
.. confval:: rgw_crypt_s3_kms_cache_negative_ttl

.. _Encryption: ../encryption

QoS Settings
============

The ``beast`` frontend is not limited by :confval:`rgw_thread_pool_size`
when it comes to accepting new connections, so a scheduler abstraction was introduced in the Nautilus release
to support additional methods of scheduling requests.

Currently the scheduler defaults to a throttler that limits active
connections to a configured limit. QoS rate limiting based on mClock is currently
*experimental* phase and not recommended for production. The current
implementation of the *dmclock_client* op queue divides RGW ops into admin, auth
(swift auth, sts) metadata, and data requests.


.. confval:: rgw_max_concurrent_requests
.. confval:: rgw_scheduler_type
.. confval:: rgw_dmclock_auth_res
.. confval:: rgw_dmclock_auth_wgt
.. confval:: rgw_dmclock_auth_lim
.. confval:: rgw_dmclock_admin_res
.. confval:: rgw_dmclock_admin_wgt
.. confval:: rgw_dmclock_admin_lim
.. confval:: rgw_dmclock_data_res
.. confval:: rgw_dmclock_data_wgt
.. confval:: rgw_dmclock_data_lim
.. confval:: rgw_dmclock_metadata_res
.. confval:: rgw_dmclock_metadata_wgt
.. confval:: rgw_dmclock_metadata_lim

.. _Architecture: ../../architecture/ceph-protocol#data-striping
.. _Pool Configuration: ../../rados/configuration/pool-pg-config-ref/
.. _Cluster Pools: ../../rados/operations/pools
.. _Rados cluster handles: ../../rados/api/librados-intro/#step-2-configuring-a-cluster-handle
.. _Barbican: ../barbican
.. _Encryption: ../encryption
.. _HTTP Frontends: ../frontends
.. _RGW_SMB Frontends: ../smb

D4N Settings
============

D4N is a caching architecture that utilizes Redis to speed up S3 object storage 
operations by establishing shared databases among Ceph Object Gateway (RGW) daemons.

The D4N architecture can only function on one Redis instance at a time. 
The address is configurable and can be changed by accessing the parameters 
below.

.. confval:: rgw_d4n_address
.. confval:: rgw_d4n_l1_datacache_persistent_path
.. confval:: rgw_d4n_l1_datacache_disk_reserve
.. confval:: rgw_d4n_l1_evict_cache_on_start
.. confval:: rgw_d4n_l1_fadvise
.. confval:: rgw_lfuda_sync_frequency
.. confval:: rgw_d4n_l1_datacache_address

D4N Asynchronous I/O Backend Settings
--------------------------------------

D4N supports two asynchronous I/O backends for cache read/write
operations: ``libaio`` (POSIX AIO, the default) and ``liburing`` (io_uring).
The active backend is selected at startup via :confval:`rgw_d4n_io_backend_type`.

.. confval:: rgw_d4n_io_backend_type

If the ``liburing`` backend is selected but liburing is unavailable or
initialization fails, the gateway automatically falls back to ``libaio``.
The ``liburing`` backend requires Linux kernel 5.1 or later.

.. note:: The ``liburing`` backend and all ``rgw_d4n_io_uring_*`` options are *experimental*.

liburing Settings
~~~~~~~~~~~~~~~~~

The following options apply only when :confval:`rgw_d4n_io_backend_type` is set to ``liburing``.

.. confval:: rgw_d4n_io_uring_queue_depth
.. confval:: rgw_d4n_io_uring_direct_io
.. confval:: rgw_d4n_io_uring_sqpoll
.. confval:: rgw_d4n_io_uring_sq_thread_idle_ms
.. confval:: rgw_d4n_io_uring_iopoll

libaio Settings
~~~~~~~~~~~~~~~~~

The following options apply only when :confval:`rgw_d4n_io_backend_type` is set to ``libaio``.

.. confval:: rgw_d4n_libaio_aio_threads
.. confval:: rgw_d4n_libaio_aio_num

Topic Persistency Settings
==========================

Topic persistency will repeatedly push notifications until they succeed.
For more information, see `Bucket Notifications`_.

The default behavior is to push indefinitely and as frequently as possible.
With these settings you can control how long and how often to retry an
unsuccessful notification by configuring the maximum retention time and/or
maximum number of retries.
The interval between push retries can be configured via the sleep duration
parameter.

All of these options default to the value `0`, which means that persistent
retention is indefinite, and notifications are retried as frequently as possible.

.. confval:: rgw_topic_persistency_time_to_live
.. confval:: rgw_topic_persistency_max_retries
.. confval:: rgw_topic_persistency_sleep_duration

.. _Bucket Notifications: ../notifications
   
Cloud Restore Settings
======================

Cloud Restore feature currently enables the restoration of objects transitioned to S3-compatible cloud services into Ceph Object Gateway (RGW). The restore requests are asynchronously processed by Restore worker thread in the background. 

.. confval:: rgw_restore_max_objs
.. confval:: rgw_restore_lock_max_time
.. confval:: rgw_restore_processor_period

These values can be tuned based upon your specific workload to further increase the aggressiveness of restore processing. 

Global CORS
===========

Configuration options that allows administrators to define a global CORS policy applied at the gateway level, affecting all buckets served by RGW.
Previously, CORS (Cross-Origin Resource Sharing) support in RGW is limited to per-bucket configuration using the Get/PutBucketCors API, following the standard AWS S3 behavior.
While this suffices for most use cases, it becomes a blocker when using browser-based tools that require interaction with gateway-wide resources, such as listing all buckets accessible to a user.
These configuration options are necessary to enable CORS-based access for tools like S3 Browser, which need to list and create buckets across the gateway from a browser client.

.. confval:: rgw_gcors_allow_origins
.. confval:: rgw_gcors_allow_headers
.. confval:: rgw_gcors_allow_methods
.. confval:: rgw_gcors_expose_headers

S3 Tables and Iceberg Catalog
=============================

Configuration options for the S3 Tables Control Plane, Apache Iceberg REST
Catalog, and Arrow Flight SQL server (enabled when ``s3tables`` is included in
:confval:`rgw_enable_apis`). See :ref:`RGW-s3tables`.

.. confval:: rgw_iceberg_prefix
.. confval:: rgw_iceberg_tso_domain
.. confval:: rgw_iceberg_embedded_tso
.. confval:: rgw_iceberg_default_format_version
.. confval:: rgw_iceberg_commit_retries
.. confval:: rgw_iceberg_lock_ttl_ms
.. confval:: rgw_iceberg_max_concurrent
.. confval:: rgw_iceberg_page_size_max
.. confval:: rgw_iceberg_gc_interval
.. confval:: rgw_iceberg_history_retention
.. confval:: rgw_iceberg_metadata_cache_size
.. confval:: rgw_iceberg_credentials_duration
.. confval:: rgw_iceberg_signing_names
.. confval:: rgw_iceberg_max_request_size
.. confval:: rgw_iceberg_txn_idle_timeout
.. confval:: rgw_iceberg_flight_bind_addr
.. confval:: rgw_iceberg_flight_tls_cert
.. confval:: rgw_iceberg_flight_tls_key
