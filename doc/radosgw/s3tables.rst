.. _RGW-s3tables:

=========================================
S3 Tables and Apache Iceberg REST Catalog
=========================================

.. versionadded:: Vampire

.. contents::

Amazon S3 Tables and Apache Iceberg REST Catalog support inside the Ceph Object
Gateway (RGW) provides a transactional, managed table catalog backed by Ceph
RADOS. Catalog metadata (table buckets, namespaces, table pointers, policies,
and reverse UUID indexes) is stored with Snapshot Isolation and multi-key
atomicity using ``cls_percolator`` / ``librados-percolator`` and a Timestamp
Oracle (``ceph-tso`` or embedded ``librados-tso``), while immutable Iceberg
metadata JSON files and table data files reside in RGW-managed S3 backing
buckets.

RGW exposes three interoperable interfaces over the same catalog state:

1. **AWS S3 Tables Control Plane API** (Smithy ``2018-05-10`` ``restJson1``,
   signed with AWS Signature Version 4 service ``s3tables``).
2. **Apache Iceberg REST Catalog API** (served under
   ``/<rgw_iceberg_prefix>/v1/...``, default ``/iceberg/v1/...``, signed with
   SigV4 using ``s3tables``, ``execute-api``, or ``s3``).
3. **Arrow Flight SQL / ADBC Catalog Server** (optional gRPC metadata & DDL
   interface for ``INFORMATION_SCHEMA`` inspection, ``SHOW``/``DESCRIBE``, SQL
   DDL, and Flight SQL metadata RPCs).
4. **Arrow Flight Streaming Tier** (high-throughput streaming write streams,
   background Parquet/Iceberg compaction, MVCC read sessions, and a
   commit-ordered change feed; see :ref:`RGW-s3tables-streaming`).

Activation and Prerequisites
----------------------------

Build Requirement
~~~~~~~~~~~~~~~~~

S3 Tables and Iceberg catalog support is compiled when Ceph is built with
``-DWITH_RADOSGW_ICEBERG=ON`` (requires the Rust toolchain to build the
``rgw-iceberg`` shared library, plus ``librados-percolator`` and
``librados-tso``).

Enabling via ``rgw_enable_apis``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. note:: To enable the S3 Tables Control Plane, Apache Iceberg REST Catalog,
   and optional Arrow Flight SQL server, :confval:`rgw_enable_apis` must
   contain ``s3tables`` (alongside ``s3``). For vended table credentials
   (``X-Iceberg-Access-Delegation: vended-credentials``), ``sts`` must also be
   enabled.

``s3tables`` is included in the default value of :confval:`rgw_enable_apis`:

.. prompt:: bash #

   ceph config set client.rgw rgw_enable_apis "s3, s3control, s3website, swift, swift_auth, admin, sts, iam, notifications, s3vectors, s3tables"

To disable S3 Tables and Iceberg catalog initialization on a gateway, omit
``s3tables`` from :confval:`rgw_enable_apis`.

Timestamp Oracle (TSO)
~~~~~~~~~~~~~~~~~~~~~~

Percolator catalog transactions require a monotonic Timestamp Oracle in the
configured :confval:`rgw_iceberg_tso_domain` (default ``default``):

- **Multi-gateway / production deployments (recommended):** Run one or more
  ``ceph-tso`` daemons registered with the Ceph Monitor TSO service and keep
  :confval:`rgw_iceberg_embedded_tso` set to ``false`` (default).
- **Single-gateway / development deployments:** Set
  :confval:`rgw_iceberg_embedded_tso` to ``true`` to run an in-process
  ``librados-tso`` server inside ``radosgw``.

Credential Vending (STS)
~~~~~~~~~~~~~~~~~~~~~~~~

To support ``X-Iceberg-Access-Delegation: vended-credentials`` and
``GET .../credentials``, configure RGW STS on the gateway:

.. code-block:: ini

   [client.rgw]
   rgw sts key = <16-byte-encryption-key>
   rgw s3 auth use sts = true

Arrow Flight SQL (Optional)
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The gRPC Arrow Flight SQL server is disabled by default. To enable it, set
:confval:`rgw_iceberg_flight_bind_addr` (for example ``0.0.0.0:18815``) and
optionally configure TLS with :confval:`rgw_iceberg_flight_tls_cert` and
:confval:`rgw_iceberg_flight_tls_key`.

Catalog RADOS Pool
~~~~~~~~~~~~~~~~~~

Catalog Percolator state is stored in the zone's ``s3tables_pool`` (configured
in ``RGWZoneParams``, defaulting to ``<zone>.rgw.meta:s3tables``). Each
account's table bucket directory lives in object ``tbdir.<account_id>``, and
each table bucket's namespaces, tables, and UUID reverse index live in object
``tb.<table_bucket_uuid>``.

Configuration Options
---------------------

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

Resource Model, ARNs, and Managed Storage
-----------------------------------------

RGW implements the AWS S3 Tables resource hierarchy:

- **Table Bucket:** Top-level catalog container (mapped to an Iceberg
  ``warehouse`` / ``prefix``). ARN format::

     arn:aws:s3tables:<region>:<account-id>:bucket/<table-bucket-name>

- **Namespace:** Logical grouping inside a table bucket. S3 Tables uses
  single-level namespaces; Iceberg REST also supports multi-level namespaces
  (separated by ``%1F`` / ``0x1F`` in URLs and ``.`` in policy condition keys).
- **Table:** Managed Apache Iceberg table identified by a stable UUID. ARN
  format::

     arn:aws:s3tables:<region>:<account-id>:bucket/<table-bucket-name>/table/<table-uuid>

Each Table Bucket automatically provisions an internal managed RGW backing
bucket named ``s3t-<table_bucket_uuid>`` (tagged with
``user.rgw.s3tables_managed``). Every table in that bucket receives a managed
warehouse prefix ``s3://s3t-<table_bucket_uuid>/<table_uuid>``; immutable
metadata files are stored under ``.../metadata/<NNNNN>-<uuid>.metadata.json``.
External / unmanaged table locations are rejected.

Accounts
~~~~~~~~

Table bucket names are unique per account (or per tenant for legacy non-account
users). RGW accounts use 20-character account IDs (``RGW...``, generated
automatically by ``radosgw-admin account create`` or supplied explicitly via
``--account-id``); AWS SDKs such as ``boto3`` accept these ARNs directly.

Supported API Coverage
----------------------

AWS S3 Tables Control Plane API
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

RGW implements the 21 core control-plane operations from the AWS S3 Tables
``2018-05-10`` Smithy specification (protocol ``aws.protocols#restJson1``,
SigV4 signing name ``s3tables``, JSON error bodies with ``x-amzn-errortype``):

.. list-table::
   :header-rows: 1
   :widths: 28 38 8 26

   * - Operation
     - HTTP Method & Path
     - Status
     - IAM Action
   * - ``CreateTableBucket``
     - ``PUT /buckets``
     - 200
     - ``s3tables:CreateTableBucket``
   * - ``GetTableBucket``
     - ``GET /buckets/{tableBucketARN}``
     - 200
     - ``s3tables:GetTableBucket``
   * - ``ListTableBuckets``
     - ``GET /buckets`` (``prefix``, ``continuationToken``, ``maxBuckets``, ``type``)
     - 200
     - ``s3tables:ListTableBuckets``
   * - ``DeleteTableBucket``
     - ``DELETE /buckets/{tableBucketARN}``
     - 204
     - ``s3tables:DeleteTableBucket``
   * - ``PutTableBucketPolicy``
     - ``PUT /buckets/{tableBucketARN}/policy``
     - 200
     - ``s3tables:PutTableBucketPolicy``
   * - ``GetTableBucketPolicy``
     - ``GET /buckets/{tableBucketARN}/policy``
     - 200
     - ``s3tables:GetTableBucketPolicy``
   * - ``DeleteTableBucketPolicy``
     - ``DELETE /buckets/{tableBucketARN}/policy``
     - 204
     - ``s3tables:DeleteTableBucketPolicy``
   * - ``CreateNamespace``
     - ``PUT /namespaces/{tableBucketARN}``
     - 200
     - ``s3tables:CreateNamespace``
   * - ``GetNamespace``
     - ``GET /namespaces/{tableBucketARN}/{namespace}``
     - 200
     - ``s3tables:GetNamespace``
   * - ``ListNamespaces``
     - ``GET /namespaces/{tableBucketARN}`` (``prefix``, ``continuationToken``, ``maxNamespaces``)
     - 200
     - ``s3tables:ListNamespaces``
   * - ``DeleteNamespace``
     - ``DELETE /namespaces/{tableBucketARN}/{namespace}``
     - 204
     - ``s3tables:DeleteNamespace``
   * - ``CreateTable``
     - ``PUT /tables/{tableBucketARN}/{namespace}``
     - 200
     - ``s3tables:CreateTable``
   * - ``GetTable``
     - ``GET /get-table`` (``tableArn`` or ``tableBucketARN`` + ``namespace`` + ``name``)
     - 200
     - ``s3tables:GetTable``
   * - ``ListTables``
     - ``GET /tables/{tableBucketARN}`` (``namespace``, ``prefix``, ``continuationToken``, ``maxTables``)
     - 200
     - ``s3tables:ListTables``
   * - ``DeleteTable``
     - ``DELETE /tables/{tableBucketARN}/{namespace}/{name}`` (optional ``versionToken``)
     - 204
     - ``s3tables:DeleteTable``
   * - ``RenameTable``
     - ``PUT /tables/{tableBucketARN}/{namespace}/{name}/rename``
     - 204
     - ``s3tables:RenameTable``
   * - ``GetTableMetadataLocation``
     - ``GET /tables/{tableBucketARN}/{namespace}/{name}/metadata-location``
     - 200
     - ``s3tables:GetTableMetadataLocation``
   * - ``UpdateTableMetadataLocation``
     - ``PUT /tables/{tableBucketARN}/{namespace}/{name}/metadata-location``
     - 200
     - ``s3tables:UpdateTableMetadataLocation``
   * - ``PutTablePolicy``
     - ``PUT /tables/{tableBucketARN}/{namespace}/{name}/policy``
     - 200
     - ``s3tables:PutTablePolicy``
   * - ``GetTablePolicy``
     - ``GET /tables/{tableBucketARN}/{namespace}/{name}/policy``
     - 200
     - ``s3tables:GetTablePolicy``
   * - ``DeleteTablePolicy``
     - ``DELETE /tables/{tableBucketARN}/{namespace}/{name}/policy``
     - 204
     - ``s3tables:DeleteTablePolicy``

``CreateTable`` supports all Smithy ``metadata.iceberg`` fields: ``schema``
(primitive fields with optional ``id``), ``schemaV2`` (nested ``struct``,
``list``, ``map``, ``schema-id``, ``identifier-field-ids``, ``doc``),
``partitionSpec``, ``writeOrder``, ``properties``, as well as omitted
``metadata`` (initializing an empty-schema Iceberg v2 table).

``UpdateTableMetadataLocation`` validates that the new ``metadataLocation``
resides under the table's managed ``warehouseLocation``, ends with
``.metadata.json`` or ``.metadata.json.gz``, points to a valid Iceberg
metadata object in the backing bucket, and matches the current ``versionToken``
using Percolator compare-and-swap.

Smithy error responses set ``x-amzn-errortype`` to ``BadRequestException``
(400), ``ForbiddenException`` (403), ``NotFoundException`` (404),
``ConflictException`` (409), ``TooManyRequestsException`` (429),
``InternalServerErrorException`` (500), or ``ServiceUnavailableException``
(503).

Apache Iceberg REST Catalog API
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Served under ``/<rgw_iceberg_prefix>/v1`` (default ``/iceberg/v1``), routed
after virtual-host rewriting so regular S3 objects at
``<bucket>.<domain>/iceberg/v1/...`` are never intercepted:

- ``GET /iceberg/v1/config`` (``warehouse`` = Table Bucket ARN or name; returns
  percent-encoded ``prefix`` and advertised endpoints)
- ``POST /iceberg/v1/flight-token`` (mints a short-lived HMAC-SHA256 bearer
  token for Arrow Flight SQL)
- ``GET /iceberg/v1/{prefix}/namespaces`` (``parent``, ``pageToken``, ``pageSize``)
- ``POST /iceberg/v1/{prefix}/namespaces``
- ``GET /iceberg/v1/{prefix}/namespaces/{namespace}``
- ``HEAD /iceberg/v1/{prefix}/namespaces/{namespace}``
- ``DELETE /iceberg/v1/{prefix}/namespaces/{namespace}``
- ``POST /iceberg/v1/{prefix}/namespaces/{namespace}/properties``
- ``GET /iceberg/v1/{prefix}/namespaces/{namespace}/tables`` (``pageToken``, ``pageSize``)
- ``POST /iceberg/v1/{prefix}/namespaces/{namespace}/tables`` (supports
  ``stage-create: true`` and ``X-Iceberg-Access-Delegation: vended-credentials``)
- ``GET /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}`` (supports
  ``snapshots=all|refs``, ``ETag`` / ``If-None-Match`` ``304 Not Modified``,
  and ``X-Iceberg-Access-Delegation: vended-credentials``)
- ``HEAD /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}``
- ``POST /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}`` (full
  Iceberg ``requirements`` + ``updates`` evaluation including ``assert-create``
  and optimistic conflict detection returning ``409 CommitFailedException``)
- ``DELETE /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}``
  (``purgeRequested=true`` is rejected with ``400``)
- ``POST /iceberg/v1/{prefix}/tables/rename``
- ``POST /iceberg/v1/{prefix}/transactions/commit`` (true atomic multi-table
  Percolator transaction; all-or-nothing rollback on any requirement failure)
- ``GET /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials``
- ``POST /iceberg/v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics``

Iceberg format versions 1, 2, and 3 are supported (default controlled by
:confval:`rgw_iceberg_default_format_version`, default ``2``).

Arrow Flight SQL / ADBC Catalog Server
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When :confval:`rgw_iceberg_flight_bind_addr` is configured, RGW starts a gRPC
Arrow Flight SQL server exposing metadata queries and DDL over the same
IAM-enforced catalog:

- **Authentication:** Either ``Authorization: Bearer <token>`` (obtained from
  ``POST /iceberg/v1/flight-token``) or direct AWS SigV4 gRPC headers.
- **Metadata SQL queries (via DataFusion, zero data-file scans):**

  - ``SELECT ... FROM <namespace>.INFORMATION_SCHEMA.<table>``
  - ``SELECT ... FROM <catalog>.<namespace>.INFORMATION_SCHEMA.<table>``
  - ``SELECT ... FROM information_schema.<table>``
  - Supported virtual tables: ``SCHEMATA``, ``TABLES``, ``VIEWS``, ``COLUMNS``
    (CLS-filtered with ``masking_policy``), ``COLUMN_PRIVILEGES``,
    ``MASKING_POLICIES``, ``POLICY_REFERENCES``, ``SNAPSHOTS``, ``REFS``,
    ``HISTORY``, and ``TABLE_PROPERTIES``.
  - ``SHOW CATALOGS``, ``SHOW NAMESPACES`` / ``SHOW SCHEMAS``, ``SHOW TABLES``,
    ``SHOW GRANTS ON [TABLE] <ns>.<table>``, ``SHOW MASKING POLICIES``,
    and ``DESCRIBE [TABLE] <ns>.<table>`` (CLS-filtered).

- **Catalog DDL:** ``CREATE`` / ``DROP`` ``NAMESPACE`` / ``SCHEMA``, ``CREATE``
  / ``ALTER`` / ``DROP`` ``TABLE`` (``ADD COLUMN``, ``DROP COLUMN``,
  ``RENAME COLUMN``, ``RENAME TO``, ``SET TBLPROPERTIES``,
  ``UNSET TBLPROPERTIES``).
- **Column-Level Security (CLS) & Masking Policy DDL:**

  - Column privileges (requires ``s3tables:PutTablePolicy``; bound to Iceberg
    ``field_id`` so ``RENAME COLUMN`` never bypasses a rule):

    .. code-block:: sql

       GRANT SELECT (id, name, dept, ssn) ON hr.employees
         TO 'arn:aws:iam::RGW00000123456789012:user/IcebergAnalyst';
       DENY SELECT (dept) ON hr.employees TO PUBLIC;
       REVOKE SELECT (dept) ON hr.employees
         FROM 'arn:aws:iam::RGW00000123456789012:user/IcebergAnalyst';

  - Masking policies (requires ``s3tables:PutTableBucketPolicy`` to
    create/alter/drop and ``s3tables:PutTablePolicy`` to attach/detach; supports
    scalar DataFusion expressions plus context functions ``CURRENT_PRINCIPAL()``,
    ``CURRENT_USER()``, ``CURRENT_ROLE()``, ``CURRENT_ACCOUNT()``,
    ``IS_ADMIN()``, and ``IS_ROOT()``):

    .. code-block:: sql

       CREATE MASKING POLICY hr.mask_ssn AS (val STRING) RETURNS STRING ->
         CASE WHEN IS_ADMIN() THEN val ELSE CONCAT('***-**-', RIGHT(val, 4)) END;
       ALTER TABLE hr.employees ALTER COLUMN ssn SET MASKING POLICY hr.mask_ssn;
       ALTER MASKING POLICY hr.mask_ssn SET BODY -> 'REDACTED';
       ALTER TABLE hr.employees ALTER COLUMN ssn UNSET MASKING POLICY;
       DROP MASKING POLICY hr.mask_ssn;

  - **Enforcement & fail-closed vending:** Column policies intersect with S3
    Tables IAM (``s3tables:GetTableData`` is still required). Wildcard reads
    (``SELECT *`` / ``columns=[]``) prune disallowed columns; explicit
    projections or ``WHERE``/``filter`` references to disallowed columns return
    ``PERMISSION_DENIED``; masking expressions execute *before* user
    ``WHERE``/``filter`` predicates to close inference side-channels; and direct
    S3 credential vending (``GET /credentials``, ``loadTable`` with
    ``vended-credentials``, and ``CreateReadSession mode='engine'``) fails closed
    with ``403`` / ``PERMISSION_DENIED`` for column-restricted principals.

- **User-table ``SELECT`` queries:** ``SELECT`` queries against S3 Tables user
  tables execute via DataFusion over server-mode MVCC read sessions (combining
  flushed Iceberg Parquet files and live unflushed streaming log tails with CLS
  pruning and pre-filter column masking). DML
  (``INSERT``/``UPDATE``/``DELETE``/``MERGE``) remains ``UNIMPLEMENTED`` over
  Flight SQL; ingest rows via Arrow Flight ``DoPut`` streams or S3 FileIO.
- **Flight SQL metadata RPCs & transactions:** ``GetCatalogs``,
  ``GetDbSchemas``, ``GetTables``, ``GetTableTypes``, ``GetSqlInfo``,
  ``BeginTransaction``, ``Commit``, and ``Rollback``.

Unsupported / Deferred Features
-------------------------------

The following features are intentionally out of scope in the current
implementation:

- **Deferred S3 Tables Smithy operations (43 of 64 model operations):**
  table/bucket maintenance & compaction jobs (``*/maintenance*``), table record
  expiration (``/table-record-expiration*``), encryption/storage-class/logging/
  metrics configuration endpoints (``*/encryption``, ``*/storage-class``,
  ``*/logging``, ``*/metrics``), table/bucket replication
  (``/table*-replication*``), table migrations (``/*-table-migration``),
  resource tagging (``/tag/{resourceArn}``), Storage Lens (``/storagelens*``),
  and streaming row ingest (``PutRows`` / ``GetChannel``).
- **Apache Iceberg Views:** Omitted from ``/v1/config`` advertised endpoints
  (internal catalog records carry a forward-compatible entity ``kind`` field).
- **Drop with purge (``purgeRequested=true``):** Rejected with HTTP ``400``;
  data file reclamation is deferred to future maintenance workflows.
- **External / unmanaged table locations:** All tables must reside inside
  their Table Bucket's managed ``s3t-<table_bucket_uuid>`` backing bucket.
- **Multisite active-active catalog writes:** Catalog write operations are
  restricted to the metadata master zone (non-master zones return ``503``).

Permissions and IAM Policies
----------------------------

Anonymous access is not allowed. Authorization combines identity policies,
session policies, Table Bucket resource policies, and Table resource policies
using AWS S3 Tables IAM semantics.

Supported IAM Actions
~~~~~~~~~~~~~~~~~~~~~

- ``s3tables:*``
- ``s3tables:CreateTableBucket``
- ``s3tables:DeleteTableBucket``
- ``s3tables:GetTableBucket``
- ``s3tables:ListTableBuckets``
- ``s3tables:PutTableBucketPolicy``
- ``s3tables:GetTableBucketPolicy``
- ``s3tables:DeleteTableBucketPolicy``
- ``s3tables:CreateNamespace``
- ``s3tables:DeleteNamespace``
- ``s3tables:GetNamespace``
- ``s3tables:ListNamespaces``
- ``s3tables:CreateTable``
- ``s3tables:DeleteTable``
- ``s3tables:GetTable``
- ``s3tables:ListTables``
- ``s3tables:RenameTable``
- ``s3tables:GetTableMetadataLocation``
- ``s3tables:UpdateTableMetadataLocation``
- ``s3tables:GetTableData``
- ``s3tables:PutTableData``
- ``s3tables:PutTablePolicy``
- ``s3tables:GetTablePolicy``
- ``s3tables:DeleteTablePolicy``

Condition Keys
~~~~~~~~~~~~~~

Table Bucket and identity policies can scope access to specific namespaces or
tables using the case-insensitive condition keys:

- ``s3tables:namespace`` (multi-level namespaces joined with ``.``, e.g.
  ``sales`` or ``sales.2026``)
- ``s3tables:tableName``

For example, granting read-only access to tables in the ``sales`` namespace
via ``PutTableBucketPolicy``::

   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"AWS": "arn:aws:iam::RGW00000123456789012:user/analyst"},
       "Action": ["s3tables:GetTable", "s3tables:GetTableData"],
       "Resource": "arn:aws:s3tables:us-east-1:RGW00000123456789012:bucket/analytics/table/*",
       "Condition": {
         "StringEquals": {
           "s3tables:namespace": "sales"
         }
       }
     }]
   }

Vended Table Credentials
~~~~~~~~~~~~~~~~~~~~~~~~

When a client requests ``X-Iceberg-Access-Delegation: vended-credentials`` (or
calls ``GET .../credentials``), RGW evaluates ``s3tables:GetTableData`` (and
``s3tables:PutTableData`` for read-write access) and mints a short-lived STS
session token (duration controlled by
:confval:`rgw_iceberg_credentials_duration`) with an inline session policy
restricted exclusively to ``arn:aws:s3:::s3t-<tb_uuid>/<table_uuid>/*`` and
prefix-scoped ``s3:ListBucket``. Access to sibling tables or unrelated S3
buckets with the vended credentials returns ``403 AccessDenied``.

Usage Examples
--------------

1. Create an Account and User
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. prompt:: bash #

   radosgw-admin account create --account-id RGW00000123456789012 --account-name analytics
   radosgw-admin user create --uid iceberg-root --display-name IcebergRoot \
     --account-id RGW00000123456789012 --account-root \
     --access-key AKIAEXAMPLE000000001 --secret-key SuperSecretExampleKey0000000000000001

2. Manage Table Buckets and Tables via ``boto3``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

   import boto3

   s3t = boto3.client(
       "s3tables",
       region_name="default",
       endpoint_url="http://rgw-host:8080",
       aws_access_key_id="AKIAEXAMPLE000000001",
       aws_secret_access_key="SuperSecretExampleKey0000000000000001",
   )

   tb_arn = s3t.create_table_bucket(name="analytics")["arn"]
   s3t.create_namespace(tableBucketARN=tb_arn, namespace=["sales"])
   s3t.create_table(
       tableBucketARN=tb_arn,
       namespace="sales",
       name="orders",
       format="ICEBERG",
       metadata={
           "iceberg": {
               "schemaV2": {
                   "type": "struct",
                   "fields": [
                       {"id": 1, "name": "order_id", "type": "long", "required": True},
                       {"id": 2, "name": "amount", "type": "double", "required": False},
                   ],
               }
           }
       },
   )
   tbl = s3t.get_table(tableBucketARN=tb_arn, namespace="sales", name="orders")
   print(tbl["tableARN"], tbl["metadataLocation"])

3. Connect via Apache Iceberg REST Catalog (PyIceberg)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

   from pyiceberg.catalog import load_catalog

   catalog = load_catalog(
       "ceph_s3tables",
       **{
           "type": "rest",
           "uri": "http://rgw-host:8080/iceberg",
           "warehouse": tb_arn,
           "rest.sigv4-enabled": "true",
           "rest.signing-name": "s3tables",
           "rest.signing-region": "default",
           "header.X-Iceberg-Access-Delegation": "vended-credentials",
       },
   )
   print(catalog.list_namespaces())
   table = catalog.load_table("sales.orders")

4. Query Metadata via Arrow Flight SQL
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

First mint a bearer token via ``POST /iceberg/v1/flight-token`` (signed with
SigV4), then connect any Arrow Flight SQL / ADBC client to
``rgw_iceberg_flight_bind_addr`` with ``Authorization: Bearer <token>``:

.. code-block:: sql

   SELECT table_name, format FROM sales.INFORMATION_SCHEMA.TABLES;
   SELECT column_name, data_type, is_nullable FROM sales.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'orders';
   CREATE TABLE sales.customers (id BIGINT NOT NULL, email VARCHAR);
   ALTER TABLE sales.customers ADD COLUMN tier VARCHAR;

MVCC Garbage Collection and Observability
-----------------------------------------

- **MVCC GC:** A background worker elects a single leader via ``cls_lock`` on
  object ``catalog.gc`` every :confval:`rgw_iceberg_gc_interval` seconds,
  persists a monotonic ``safe_point_ts`` behind
  :confval:`rgw_iceberg_history_retention`, and reclaims superseded Percolator
  MVCC versions across ``tb.*`` and ``tbdir.*`` objects. Paged listing tokens
  older than ``safe_point_ts`` are rejected with HTTP ``400``.
- **Perf Counters:** Exposed under the ``rgw_iceberg`` counter group:
  ``commits``, ``conflicts``, ``retries``, ``unknown_resolved``,
  ``unknown_unresolved``, ``locks_resolved``, ``gc_versions_removed``, and
  ``slowdowns``.
- **Ops Log:** Operations populate ``iceberg_meta`` (``table_bucket_arn``,
  ``namespace``, ``table_name``, ``table_uuid``, ``commit_ts``) in RGW ops log
  entries.
