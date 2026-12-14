# Formal P Specification for RGW Percolator-Guarded Multipart Completions

This directory contains an executable [P language](https://p-org.github.io/P/) formal
specification and PChecker verification suite for Ceph RGW's Percolator-guarded
Multipart Upload (MPU) state machine (`rgw_percolator_mpu_guard`), built atop
`cls_percolator`, `librados-percolator`, and `librados-tso`.

## Architecture Modeled
- `PSrc/PercolatorStore.p`: Linearizable Percolator coordination store
  (`perc.s3.mpu.<bucket_id>.<upload_id>` and `perc.s3.obj.<bucket_id>.<oid>`)
  implementing atomic `OPEN -> COMPLETING -> COMPLETED | ABORTED` transitions,
  tag-guarded `COMPLETING -> OPEN` revert, and `COMPLETING` fencing (`-EBUSY`).
- `PSrc/RadosCluster.p`: RADOS `.meta` object with expirable `cls_lock` leases
  and unique lock cookies, part tail objects including re-uploaded `past_prefixes`,
  versioned and unversioned head objects with `RGW_ATTR_TAIL_TAG`, precondition
  rejections, unversioned head-race cancellation (`meta.canceled`), post-head
  write errors, and `cleanup_orphaned_parts()` GC.
- `PSrc/Workers.p`: Concurrent `CompleteWorker` (including retries, post-head
  crashes before `COMPLETED`, post-`COMPLETED` crashes before `.meta` delete,
  deferred part-history GC, and deterministic `COMPLETING -> COMPLETED` forward
  recovery), `AbortWorker`, `LifecycleWorker` (`RGWLC::handle_multipart_expiration`,
  including stale `.meta` cleanup on `COMPLETED` without touching parts), and
  `ObjectMutatorWorker` (part re-uploads, external `PutObject` overwrites, and
  `DeleteObject`).
- `PSpec/SafetySpecs.p`: Three global safety invariants:
  1. `NoDataLossSpec` — No part tail object referenced by any live head object
     is ever GC'd or deleted while that head object remains live.
  2. `NoDuplicatePartOwnershipSpec` — Two distinct live head object versions
     never simultaneously reference the same un-refcounted multipart part tail.
  3. `MutualExclusionAndIdempotencySpec` — `Complete` and `Abort` never both
     succeed for the same upload, and every idempotent `Complete` retry returns
     the exact committed `(etag, versionId)` even after head overwrite or deletion.

## Test Matrix (Paired Buggy vs. Production)

| Test Case | Protocol Variant / Fault Injected | Expected |
|---|---|---|
| `tcBuggyNoPercolatorGuard` | Stock RGW without Percolator guard (post-head crash + lock expiry -> Abort/LC GCs live parts) | **Caught** (`NoDataLossSpec`) |
| `tcBuggyOverwriteCompleting` | `begin_complete` overwrites existing `COMPLETING` instead of returning `-EBUSY` + head recovery | **Caught** (`NoDuplicatePartOwnershipSpec` / `NoDataLossSpec`) |
| `tcBuggyUnconditionalRevert` | Reverts `COMPLETING -> OPEN` after ambiguous post-head error | **Caught** (`NoDataLossSpec`) |
| `tcBuggyEarlyPartHistoryGc` | Runs `cleanup_part_history` before `begin_complete` across part re-upload + crash | **Caught** (`NoDataLossSpec`) |
| `tcFixedUnversionedFaultMatrix` | Production protocol (unversioned): crashes, lock expiry, head-race cancel, overwrite/delete, precondition revert, LC (5,000 PCT-3) | **0 bugs** |
| `tcFixedVersionedFaultMatrix` | Production protocol (versioned): crashes, forward recovery, version deletion, idempotent `versionId` (5,000 PCT-3) | **0 bugs** |
| `tcFixedPartReuploadMatrix` | Production protocol: part re-upload (`past_prefixes`), deferred part-history GC, post-head crash, `cleanup_orphaned_parts` (5,000 PCT-3) | **0 bugs** |
| `tcFixedFullVersionedReuploadMatrix` | Production protocol: combined versioned + part re-upload + external mutator + crashes + LC (5,000 PCT-3) | **0 bugs** |

## Running PChecker

```bash
cd src/rgw/model/percolator_mpu
p compile
p check -tc tcFixedUnversionedFaultMatrix -s 5000 --sch-pct 3
p check -tc tcFixedVersionedFaultMatrix -s 5000 --sch-pct 3
p check -tc tcFixedPartReuploadMatrix -s 5000 --sch-pct 3
p check -tc tcFixedFullVersionedReuploadMatrix -s 5000 --sch-pct 3
```
