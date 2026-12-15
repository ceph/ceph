.. _RGW-s3tables-streaming:

==================================
S3 Tables Streaming Tier (Flight)
==================================

.. versionadded:: Vampire

.. contents::

The RGW S3 Tables Streaming Tier adds BigQuery-style high-throughput streaming
writes, MVCC snapshot read sessions, and a commit-ordered change feed directly
to managed Apache Iceberg tables in the :ref:`RGW S3 Tables catalog
<RGW-s3tables>`.

- **Immediate visibility:** Rows appended to write streams land in append-only
  RADOS segment logs and become readable as soon as their stream commits.
- **Automatic columnar compaction to Iceberg:** A background flusher converts
  committed log rows into standard Parquet data files and Iceberg v2 snapshots
  inside the table's managed ``s3t-<table_bucket_uuid>`` bucket. Any Iceberg
  engine (Spark, DuckDB, Trino, PyIceberg) reads the flushed snapshots
  unchanged.
- **Zero-gap, zero-duplicate handoff:** The flusher advances the table's
  Iceberg metadata pointer and each stream's flushed watermark in a **single
  RADOS Percolator transaction**, so at every TSO timestamp a row is in the log
  tail or in a Parquet file, never both and never neither.

Architecture and Storage Layout
-------------------------------

All streaming components run inside ``radosgw`` alongside the S3 Tables /
Iceberg catalog:

- **Arrow Flight endpoint:** Plain Arrow Flight RPCs (``DoAction``, ``DoPut``,
  ``DoGet``) are served on the existing :confval:`rgw_iceberg_flight_bind_addr`
  port alongside Flight SQL. Blocking C++/RADOS calls run on a bounded worker
  pool (:confval:`rgw_stream_io_threads`).
- **Dedicated segment pool:** Row payloads are written to append-only RADOS
  objects named ``seg.<table_uuid>.<stream_id>.<segno>`` in the zone's
  ``s3tables_stream_pool`` (configured in ``RGWZoneParams``, defaulting to
  ``<zone>.rgw.s3tables.streams``). Use a **replicated** RADOS pool so small
  appends do not incur full erasure-coded stripe writes.
- **Percolator state objects:** Stream metadata (``s/<stream_id>``), compact
  inline visibility counters (``v/<stream_id>``, under 256 bytes for 1PC fast
  paths), flusher watermarks (``w/<stream_id>``), flush state (``f``), and live
  read sessions (``rs.<table_uuid>`` / ``r/<session_id>``) live in the catalog
  pool (``s3tables_pool``), sharded across ``st.<table_uuid>.<shard>``
  (:confval:`rgw_stream_state_shards`, fixed per table on first stream
  creation).
- **Segment framing (``CSEG``):** Each append writes a 32-byte header (magic
  ``CSEG``, version, compression flags, ``first_row``, ``row_count``,
  ``schema_id``, ``payload_len``, CRC-32C) followed by an Arrow IPC
  record-batch message compressed per :confval:`rgw_stream_ipc_compression`
  (``lz4_frame``, ``zstd``, or ``none``). Segment xattrs ``seg.rows`` and
  ``seg.bytes`` guard every append via RADOS ``cmpxattr``.
- **Managed bucket write protection:** Direct S3 ``PUT`` and ``DELETE``
  operations against managed ``s3t-*`` buckets using regular account
  credentials are refused with ``403 AccessDenied``; only internal catalog/flush
  writes and prefix-scoped vended STS sessions are permitted.

Activation and Prerequisites
----------------------------

1. Enable S3 Tables and the Arrow Flight server on ``radosgw`` (see
   :ref:`RGW-s3tables`):

   .. code-block:: ini

      [client.rgw]
      rgw enable apis = s3, s3control, s3website, swift, swift_auth, admin, sts, iam, notifications, s3vectors, s3tables
      rgw sts key = <16-byte-encryption-key>
      rgw s3 auth use sts = true
      rgw iceberg flight bind addr = 0.0.0.0:18815

2. Ensure :confval:`rgw_iceberg_history_retention` is greater than or equal to
   :confval:`rgw_stream_log_retention` (both default to ``24h``). At startup,
   ``radosgw`` refuses configurations where MVCC history retention is shorter
   than stream log retention because the change feed requires both segments and
   Percolator visibility history.

3. Ensure the zone's ``s3tables_stream_pool`` is backed by a replicated pool.

Authentication and Authorization
--------------------------------

All streaming Flight calls accept the same authentication mechanisms as Flight
SQL:

- Bearer tokens minted via ``POST /iceberg/v1/flight-token`` (SigV4
  authenticated).
- SigV4 gRPC call metadata headers.

IAM authorization uses the S3 Tables action model:

- ``s3tables:PutTableData``: required for write stream creation, appends,
  finalization, abort, ``FlushRows``, ``BatchCommitWriteStreams``, and
  ``FlushTable``.
- ``s3tables:GetTableData``: required for ``CreateReadSession``, ``DoGet`` read
  tasks, and ``ReadChanges`` change feeds.

Streams and read sessions record the creating principal; requests from any
other principal fail with ``PERMISSION_DENIED``.

Write Streams
-------------

Four write stream types are supported:

.. list-table::
   :header-rows: 1

   * - Type
     - Offsets
     - Rows become visible
     - Delivery guarantee
   * - ``DEFAULT``
     - Server-assigned
     - When acknowledged
     - At-least-once (auto-created and finalized per ``DoPut``)
   * - ``COMMITTED``
     - Client-supplied
     - When acknowledged (1PC Percolator commit)
     - Exactly-once
   * - ``PENDING``
     - Client-supplied
     - Atomically on ``BatchCommitWriteStreams`` (may span tables)
     - Exactly-once; cross-table atomic
   * - ``BUFFERED``
     - Client-supplied
     - Up to the offset passed to ``FlushRows``
     - Exactly-once

Control Actions (``DoAction``)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each action uses the action name as the Flight action type and a UTF-8 JSON
payload:

- ``CreateWriteStream``: ``{"table": {"table_arn": "..."}, "type": "COMMITTED"}``
  -> returns ``stream_id``, ``table_uuid``, ``schema_id``, and
  ``arrow_schema_b64``.
- ``GetWriteStream``: ``{"stream_id": "..."}`` -> returns ``type``, ``state``,
  ``next_offset``, ``visible_rows``, and ``final_rows``.
- ``FinalizeWriteStream``: ``{"stream_id": "..."}`` -> marks the stream
  ``FINALIZED`` and returns ``final_rows``.
- ``AbortWriteStream``: ``{"stream_id": "..."}`` -> marks the stream
  ``ABORTED`` so segment GC reclaims its segments immediately.
- ``FlushRows`` (``BUFFERED`` streams): ``{"stream_id": "...", "offset": N}``
  -> advances visibility to ``N`` and returns ``visible_rows`` and
  ``commit_ts``.
- ``BatchCommitWriteStreams`` (``PENDING`` streams):
  ``{"stream_ids": ["...", "..."]}`` -> atomically commits all finalized
  streams in one Percolator transaction (even across tables and table buckets)
  and returns the shared ``commit_ts``.
- ``FlushTable``: ``{"table": {"table_arn": "..."}}`` -> triggers an immediate
  flush cycle on the table.

Appending Rows (``DoPut``)
~~~~~~~~~~~~~~~~~~~~~~~~~~

Open a ``DoPut`` stream with a ``FlightDescriptor`` command JSON:

- Explicit stream: ``{"stream_id": "<sid>", "offset": 0}``
- Default stream: ``{"table": {"table_arn": "<arn>"}}``

The first Flight message carries the Arrow schema matching the stream's schema
(checked by ``PARQUET:field_id`` metadata or column names/types). Each batch
receives a ``PutResult`` whose ``app_metadata`` is
``{"offset": N, "rows": k, "commit_ts": C}`` (``commit_ts`` is omitted for
``PENDING`` and ``BUFFERED`` streams). Re-sending an already-acknowledged
offset returns ``ALREADY_EXISTS`` carrying the stream's ``next_offset``; a
future gap returns ``OUT_OF_RANGE``.

If ``radosgw`` crashes between a segment append and its visibility commit on a
``COMMITTED`` stream, the next append detects ``seg.rows > v.rows``, truncates
the unacknowledged tail bytes under a ``cmpxattr`` guard, and retries cleanly.

Schema Changes and Table Drops
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

- Adding an optional column to a table while write streams are open is allowed;
  existing streams continue writing their original schema and rows read back
  with ``NULL`` in the added column.
- Incompatible schema changes (dropping, renaming, type promotion, or adding a
  required column) return ``409 Conflict`` while ``OPEN`` or uncommitted
  ``FINALIZED`` streams exist.
- Dropping a table atomically aborts its streams and closes its read sessions
  in the same catalog transaction; renaming a table preserves ``table_uuid``
  and does not disrupt active streams.

Flusher and Segment Garbage Collection
--------------------------------------

Background flush threads (:confval:`rgw_stream_flush_threads`) discover active
tables via ``streams.active``, acquire an exclusive ``cls_lock`` lease
(:confval:`rgw_stream_flush_lease`) on ``st.<table_uuid>.0``, and flush when
unflushed visible bytes reach :confval:`rgw_stream_flush_bytes` or the oldest
unflushed row exceeds :confval:`rgw_stream_flush_interval`.

Each cycle:

1. Reads ``s/``, ``v/``, ``w/``, the table pointer, and current Iceberg
   metadata at a single snapshot timestamp ``F``.
2. Projects stream batches onto the table's current schema by field ID, fans
   rows out by the table's default partition spec, optionally sorts within
   :confval:`rgw_stream_flush_memory`, and streams Parquet files directly into
   ``s3t-<table_bucket_uuid>`` via SAL.
3. Builds an Iceberg v2 fast-append manifest and manifest list (recording
   ``ceph.stream-flush`` in the snapshot summary) and commits both the catalog
   table pointer and the new ``w/<stream_id>`` watermarks in one Percolator
   transaction.
4. On concurrent Iceberg commit conflicts (such as external compaction),
   rebases the manifest list onto the new ``main`` snapshot without rewriting
   the Parquet data files or manifest.

Flushed segments are reclaimed once every live read session reads past the
flushed watermark and the segment's last append is older than
:confval:`rgw_stream_log_retention`.

MVCC Read Sessions
------------------

Read sessions return an exact MVCC snapshot at timestamp ``T``, seamlessly
combining the Iceberg snapshot current at ``T`` with every stream's committed,
unflushed tail ``[w.flushed_rows, v.rows)`` at ``T``:

- ``CreateReadSession``:
  ``{"table": {"table_arn": "..."}, "read_ts": 0, "columns": [...], "filter": "region = 'us'", "mode": "server"}``
  returns ``session_id``, ``read_ts``, ``expires_ms``, ``arrow_schema_b64``,
  and ``endpoints``.
- **Server mode** (default): both file tasks (ranged Parquet reads with
  position-delete filtering) and tail tasks (decoded ``CSEG`` frames) are
  served via ``DoGet`` using HMAC-SHA256 signed tickets, with column projection
  and DataFusion SQL predicate evaluation. Equality deletes return
  ``UNIMPLEMENTED`` in server mode.
- **Engine mode** (``"mode": "engine"``): file endpoints return Iceberg
  ``FileScanTask`` JSON in ``app_metadata`` for direct reading with vended S3
  credentials, while tail tasks return ``DoGet`` tickets. When column-level
  security or masking policies are active for the caller, engine mode is
  rejected with ``PERMISSION_DENIED`` (fail-closed) so raw Parquet data cannot
  bypass column restrictions; callers must use ``"mode": "server"`` or ADBC
  ``SELECT``.
- **Column-level security & masking:** Both ``CreateReadSession`` (server mode)
  and ``ReadChanges`` enforce ADBC DDL column grants, denies, and masking
  policies (pruning disallowed columns on ``columns=[]``, rejecting explicit
  disallowed projections or ``filter`` column references with
  ``PERMISSION_DENIED``, and applying masking expressions before evaluating
  ``filter`` predicates).
- ``RenewReadSession`` / ``CloseReadSession`` extend or immediately release the
  session. Active ``rs.<table_uuid>`` session records hold back both segment
  GC and the catalog MVCC GC safe point.

Change Feed (``ReadChanges``)
-----------------------------

Consumers subscribe to newly committed stream rows via ``DoGet`` with a JSON
ticket:

.. code-block:: json

   {
     "command": "ReadChanges",
     "table": {"table_arn": "arn:aws:s3tables:..."},
     "start_ts": 0,
     "columns": ["id", "region", "val"],
     "filter": "region = 'us'"
   }

The stream emits:

1. An initial Arrow Schema message matching the projected table schema.
2. Row batches with ``app_metadata``
   ``{"type": "rows", "commit_ts": C, "stream_id": S, "first_row": N}``
   strictly ordered by ``(commit_ts, stream_id, first_row)``.
3. Monotonic resolved-timestamp markers with ``app_metadata``
   ``{"type": "resolved", "ts": R}`` (and no record batch), promising that no
   subsequent row will ever arrive with ``commit_ts <= R``. Heartbeats are sent
   at least every :confval:`rgw_stream_feed_heartbeat`.

Resolved timestamps are computed using ``cls_percolator`` ``scan_locks("v/")``,
which raises each shard object's Concurrency Manager ``max_ts`` to the poll's
read timestamp in the same OSD operation so racing 1PC appends can never commit
at or below a resolved timestamp already emitted. Cross-table
``BatchCommitWriteStreams`` transactions appear with the identical ``commit_ts``
in each table's feed.

To resume after disconnect without gaps (the kappa pattern), pass the last
received ``resolved`` timestamp as ``start_ts`` and deduplicate on
``(stream_id, offset)``. If ``start_ts`` falls behind catalog GC or segment
retention, ``ReadChanges`` fails with ``OUT_OF_RANGE`` instructing the consumer
to re-bootstrap from a read session.

Python Example (``pyarrow.flight``)
-----------------------------------

.. code-block:: python

   import base64, json
   import pyarrow as pa
   import pyarrow.flight as pf

   client = pf.connect("grpc+tcp://127.0.0.1:18815")
   opts = pf.FlightCallOptions(headers=[(b"authorization", f"Bearer {token}".encode())])

   # 1. Create a COMMITTED write stream and append a batch
   cs = json.loads(list(client.do_action(
       pf.Action("CreateWriteStream", json.dumps({
           "table": {"table_arn": table_arn},
           "type": "COMMITTED",
       }).encode()), options=opts))[0].body.to_pybytes())
   schema = pa.ipc.read_schema(pa.py_buffer(base64.b64decode(cs["arrow_schema_b64"])))

   desc = pf.FlightDescriptor.for_command(
       json.dumps({"stream_id": cs["stream_id"], "offset": 0}).encode())
   writer, reader = client.do_put(desc, schema, options=opts)
   writer.write_batch(batch)
   ack = json.loads(reader.read().to_pybytes())
   writer.done_writing()
   writer.close()

   # 2. Open an MVCC ReadSession seeing flushed Parquet + unflushed log tail
   rs = json.loads(list(client.do_action(
       pf.Action("CreateReadSession", json.dumps({
           "table": {"table_arn": table_arn},
           "filter": "region = 'us'",
           "mode": "server",
       }).encode()), options=opts))[0].body.to_pybytes())
   for ep in rs["endpoints"]:
       tbl = client.do_get(pf.Ticket(base64.b64decode(ep["ticket_b64"])), options=opts).read_all()

   # 3. Subscribe to the Change Feed starting at the read session's timestamp
   feed = client.do_get(pf.Ticket(json.dumps({
       "command": "ReadChanges",
       "table": {"table_arn": table_arn},
       "start_ts": rs["read_ts"],
   }).encode()), options=opts)
   chunk = feed.read_chunk()

Configuration Options
---------------------

.. confval:: rgw_stream_io_threads
.. confval:: rgw_stream_flush_threads
.. confval:: rgw_stream_max_open_streams
.. confval:: rgw_stream_max_inflight_bytes
.. confval:: rgw_stream_segment_bytes
.. confval:: rgw_stream_max_append_bytes
.. confval:: rgw_stream_ipc_compression
.. confval:: rgw_stream_state_shards
.. confval:: rgw_stream_idle_timeout
.. confval:: rgw_stream_pending_ttl
.. confval:: rgw_stream_flush_lease
.. confval:: rgw_stream_flush_bytes
.. confval:: rgw_stream_flush_interval
.. confval:: rgw_stream_flush_memory
.. confval:: rgw_stream_log_retention
.. confval:: rgw_stream_read_session_ttl
.. confval:: rgw_stream_read_task_bytes
.. confval:: rgw_stream_feed_poll_ms
.. confval:: rgw_stream_feed_heartbeat

Performance Counters
--------------------

The ``rgw_stream`` perf-counter group exposes:

- ``appends``: total committed/buffered/pending append frames accepted
- ``append_bytes``: total encoded bytes appended to segment objects
- ``duplicates``: duplicate offset retries rejected with ``ALREADY_EXISTS``
- ``reconciles``: crash-recovery segment truncations/reconciliations performed
- ``flush_cycles``: completed flusher cycles
- ``flush_rows``: total rows flushed into Parquet/Iceberg snapshots
- ``flush_conflicts``: catalog commit conflicts rebased by the flusher
- ``flush_unknown``: ambiguous flush commit outcomes resolved via ``resolve_txn_status``
- ``segments_deleted``: segment objects reclaimed by segment GC
- ``read_sessions``: currently active read sessions
- ``feed_resolved_lag_ms``: lag (ms) between latest poll TSO timestamp and emitted resolved timestamp
