# SALad FoundationDB Boundary

SALad uses FoundationDB through libfdb. Code under `src/rgw/salad` and its
tests must not include `foundationdb/fdb_c.h` or call the FoundationDB C API.
FoundationDB transactions, conflict ranges, atomic operations, versionstamps,
scans, watches, and error semantics enter through public libfdb interfaces.

This is a library boundary, not an attempt to hide FoundationDB semantics.
SALad still designs its durable protocols around conflicts, replay, transaction
limits, and indeterminate commits. Domain key layout, receipts, generations,
frontiers, and convergence state remain SALad responsibilities.

Ceph generally promises strong consistency. SALad therefore fails closed on an
incomplete or stale projection and never treats a timed-out FDB commit as a
proved abort. Any indeterminate durable outcome must be reconciled before a
contradictory result or dependent state can become visible.

## Replay Discipline

A libfdb transactor callback may execute more than once. Prefer returning a new
value from the callback. Use `ceph::libfdb::staged()` for caller-owned output
that must be published only after a confirmed commit. Captured input is
read-only; non-idempotent external I/O does not belong in the callback.

Attempt telemetry is different from transaction output. A counter intended to
measure physical work may deliberately accumulate across replays, but its name
and documentation must make that meaning explicit. Durable progress cannot be
such a counter: it needs an idempotent database identity and a receipt or other
state-machine evidence.

## Extension Rule

A missing mechanism belongs in libfdb when it expresses FoundationDB behavior
and would be useful outside one SALad operation. Add it once, with focused
libfdb tests and documentation. SALad integration code should contain only the
domain policy that maps that mechanism into the metadata workflow.

The current audit found no direct FoundationDB C API use in SALad production
or test code. The imported libfdb surface already provides the transactions,
result-aware commits, staged output, conflict ranges, atomic operations,
versionstamps, typed values, and scans used by the current slice.

The dependency base includes the current libfdb foundation and its separately
stacked experimental concurrency extension. Select the latter with
`LIBFDB_EXPERIMENTAL_CONCURRENCY=ASIO` or `NVIDIA_STDEXEC` together with
`WITH_RADOSGW_FDB=ON`. The retired `WITH_RADOSGW_FDB_EXECUTION` option is replaced
by this selector. The extension preserves native backend composition; its
presence does not convert synchronous SALad readers into asynchronous callers.
Clear an enabled old cache entry with `-UWITH_RADOSGW_FDB_EXECUTION` when
reconfiguring an existing build; an enabled retired option is rejected explicitly.

The owning Transactor returns a structured committed value and attempt status.
`integration/libfdb_transaction.h` maps that result into SALad's existing value
and replay telemetry, without keeping a second transaction engine. The same
adapter retains cooperative stop checks and one absolute operation deadline,
enforced during backend waits by the native transaction timeout. It does not
cancel a possibly submitted commit; confirmed commit results remain authoritative.

`integration/libfdb_failure.h` keeps a failed owner's complete structured evidence:
primary and recovery causes, phase, attempt history, and commit knowledge. Its
exception carries a mapped generic errno for the legacy RGW/admin boundary, while
projection consumers inspect the structured classification first. Domain validation
exceptions retain their identity only when noncommit is known. Application-origin
exceptions resembling native FDB errors do not acquire native retry semantics.

The target failure kinds `outcome_unknown` and `may_complete_later` distinguish an
uncertain quiescent result from a submission that might still finish. Earlier
uncertainty survives later failures. Neither state is cancellation, malformed
data, or retry exhaustion merely because a native predicate or timeout says so.
Retry preparation can fail for several reasons; its original and recovery causes
are retained rather than labeling every retryable error a retry-limit failure.
Unstructured native exceptions cannot establish completion knowledge and map
conservatively to EIO. Only standard generic/system error codes are returned as
errno values; raw FDB or foreign-category numbers never pass through unchanged.

After an uncertain update, the next bounded service call observes durable target
progress before advancing source retention or applying more work. Existing mutation
receipts and execution fencing continue to govern reconciliation. No automatic
unknown-commit replay or new transaction engine is added. The internal request-budget
adapter accepts plain values or void and domain exceptions; it explicitly rejects
expected-returning bodies so libfdb's application-error normalization cannot be
silently mistaken for a nested value. Typed application-result composition remains
available through libfdb's own interfaces when a consumer needs it.

## Extension Ledger

| Mechanism | State | Action |
| --- | --- | --- |
| Range streaming policy | Uses the current library contract | The FDB integration boundary sets the public `query_options.streaming_mode` enum; domain and request entry code remain independent of it. |
| Semantic error classification | Adopted at the shared SALad boundary | Complete owner failure evidence is retained; domain outcomes distinguish uncertain and possibly late completion. Legacy errno translation follows completion knowledge and category, not native predicates alone. |
| Typed decode failures | Shared library conversion boundary | Serializer status failures retain their standard category in `libfdb_exception`; thrown application failures preserve identity. SALad maps malformed target state at its existing boundary. |
| Native metadata field codec | Adopted at the RGW boundary | HEAD attributes decode directly into the owning RGW map with exact-size native buffers. The same codec encodes native fragments without generic attribute vectors or flattening. Stored bytes match the producer schema. Active/prepared receipts decode without raw byte staging; admission retains existing schema and authority error ordering. |
| Batch Transactors | Available in the D4N topic, not currently required by SALad | Do not import them merely to sequence the cross-RADOS/FDB workflow. SALad progress is durable domain progress across calls and cannot be replaced by an in-memory transaction batch. Reassess when one bounded FDB step needs to split or resume several independent transactions. If imported, keep the generic core independent of D4N and make its FDB adapter use libfdb exclusively. |
| Value plus replay metadata | Available and adopted | Structured Transactor results own the returned value and attempt status. SALad returns the committed value directly and derives replay telemetry from its attempt count, without default-constructing and staging a second output. |
| Grouped point reads | Available and adopted | `get_all()` issues independent reads before waiting. SALad uses it for projection evidence, hot catalog authority checks, and convergence state/receipt groups while preserving one transaction snapshot. Dependent key discovery remains sequential. |
| Prepared encoded value | Available and adopted | Projection chunk accounting serializes each mutation once, then passes the owned bytes through `preencoded()` for synchronous transaction writes. This avoids a second serialization without exposing `fdb_c` or letting a borrowed value escape the transactor callback. |
| Write-limit diagnosis | Partial public surface | libfdb now publishes FoundationDB's fixed byte limits. A checked or prepared write API could enforce them once at the common serialization boundary. |
| Stop and deadline-aware transactions | SALad request policy around the shared owner | The shared adapter checks `std::stop_token` before work, before commit and between retries, and supplies the remaining absolute deadline as a native transaction timeout. One deadline spans all subtransactions of an operation. A confirmed commit wins; no possibly submitted commit is asynchronously cancelled. |

The Batch Transactor decision must preserve transaction boundaries. A SALad
page and its durable receipt currently commit atomically; automatically
splitting that unit would weaken replay identity rather than improve it.

## Native NVIDIA request execution

FDB-enabled SALAD builds select NVIDIA stdexec. HEAD, LIST, and catalog mutation
observe/apply use the native asynchronous transaction owner; there is no synchronous
request-path alternative. Independent point reads use `experimental::get_all()`;
range scans await owning windows and consume borrowed rows before releasing them.
Cursor advancement is serialized within the same transaction snapshot. Task
continuations and codecs resume on one bounded Boost.Asio application queue (two
workers per process), including every replay attempt, instead of blocking the FDB
network thread. `implementation/asio_pool.h` hosts NVIDIA's existing scheduler
base with an explicitly sized queue compatible with Ceph's executor settings;
the transaction body and its guards are unchanged.
The existing Ceph terminal bridge suspends an RGW coroutine when a yield context is
available. Standalone/background consumers use the same native path with a blocking
terminal wait; unchanged migration/materialization owners retain synchronous APIs.

`experimental::transact(with_result, retry_if(...), db, options, body)` extends the
existing NVIDIA owner with an owning tuple and full structured failure evidence.
It does not introduce a second retry engine. Its body uses exception_ptr errors and
nothrow-movable owning values. Policy/on_error failures retain the original cause;
unknown or unconfirmed commits are not replayed by default. Submitted commits are
not cancelled, and a confirmed commit wins over a late stop. The SALAD terminal
adapter applies the same absolute budget and existing semantic error translation.

HEAD, LIST, and mutation observation select the owner's explicit
`commit_after_op::no_commit` mode. Their bodies only read and return owning values;
successful `observation_result` status remains `not_submitted`. Mutation application
retains the default committing owner. Both modes share retry, stop, scheduling,
budget, and failure translation. HEAD and LIST observations use snapshot mode:
they still read one fresh transaction version and check authority, generation,
schema, and pool, without accumulating read-conflict ranges for an unused commit.
Shared mutation readers retain their serializable default.

LIST feeds each owned native window through the same borrowed page consumer used
by synchronous listing ranges. It moves only response fields into final rows and
retains grouping, filtering and lookahead state across windows. Native row bytes
supply grouped continuation keys; a completed common prefix uses an encoded upper
bound instead. No intermediate vector of canonical candidates or second policy
pass is required. The result owns its rows and continuation; native windows remain
alive through decoding and sink consumption. Point-value helpers use the public
libfdb grouped-read interface rather than private callback dispatch. Per-attempt
bounded-scan diagnostics count native read windows, including multiple windows for
one logical selection; they do not count earlier failed transaction attempts.

The projected LIST decoder uses the approved full Datum wire order but does not allocate
the unused content-type and user-data strings. It bounds the complete native value and
checks complete consumption and boolean representations. Only kept fields escape as an
owning listing observation; partial scratch records and discarded spans remain private
to decoding. The scanner borrows its decoder and offers its actual result type directly
to the consumer, without a canonical-record normalizer. The differential fixture supplies
its complete-record decoder separately. Neither path changes the durable representation.

Warm HEAD groups three native reads: activation, projection evidence, and HEAD.
Activation stores its active generation and receipt together; projection evidence
stores state with its proof header. Both use the private paired-record envelope
`0x8001` through libfdb's existing codec and `preencoded()` write boundary. Their
decoders own the final fields; the encoding view borrows its source fields.
The mutation owner revokes `current_head` in the same activation record it read,
retaining its serializable conflict. No cross-request admission cache is added.

Existing split records remain readable. Synchronous administrative owners promote
them in the same committing transaction; native no-commit readers only complete
external fields. Oversized combined proofs retain the separate proof header within
the same snapshot. Quarantined proofless state and whole-generation release retain
their original meaning. The outer envelope fences older binaries from silently
writing the split format over a promoted record; downgrade requires compatible
state restoration or reprojection. Public libfdb APIs and domain record schemas
remain unchanged.

| Mechanism | State | Action |
| --- | --- | --- |
| Native structured asynchronous owner | Added to libfdb, adopted by live SALAD FDB paths | Reuses native attempt/recovery/commit machinery, preserving structured evidence instead of collapsing it into exceptions. |
| Native grouped asynchronous reads | Added to libfdb, adopted | Owns keys/results, overlaps independent reads, resumes user codecs on the task scheduler, preserves absent/empty/binary values and application-origin failures. |
| RGW coroutine terminal | Existing Ceph bridge, adopted | Forward the existing optional_yield at narrow runtime boundaries; no new request execution framework. |

The request adapter forwards its standard stop token to the existing terminal
bridge, which combines it with Asio cancellation. Standalone callers get the same
native implementation and a blocking terminal, rather than an alternative backend.
The async `for_each` traversal intentionally discards callback results; it cannot
express Datum's per-row accept/stop contract for max+1 pages, filtered cursors, and
delimiter skips. These bounded listing consumers therefore use the existing owning
window primitive directly, without speculative prefetch beyond a page boundary.

The separate direct publication provider uses the same asynchronous transaction owner.
Its grouped raw point reads retain native futures while decoding G/R before obsolete
ownership or current cells. Empty optional slots issue no dummy reads. Preparation writes
only immutable intent and ownership; publication uses the shared object image and native
preencoded writes/atomic accounting in that same transaction. A negative durable outcome
returns normally so accompanying creator-quiescence updates commit. HEAD uses snapshot
reads and no-commit completion. These tasks introduce no blocking request wait; their backend qualification is
separate from HTTP S3 activation.


The runtime raw point-batch overload `get(raw, txn, vector<string>, mode)` now serves
both direct publication erases and the older native index batch reader. It owns inputs
and native point results under one bounded callback pipeline. Scalar initiation and
extraction remain the common primitive. This removes the two consumers' per-key
sequence adapters and optional completion slots without unifying their distinct G/R
wire formats or their different partial-outcome contracts. Produced rows stay in execution
state; an unstarted recipe can be copied without requiring native results to be copyable.
Native NVIDIA and Asio qualification covers ordering, missing and duplicate keys,
lifetime after transaction release, empty/cancelled batches, native errors, and both
serializable and snapshot conflict behavior. No Ceph type or SAL handle enters this API.
