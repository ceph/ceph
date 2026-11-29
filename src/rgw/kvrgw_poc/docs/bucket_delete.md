# PutObject and DeleteBucket protocol

## Problem

Object metadata is keyed by `bucket_id`, resolved once from `B <tenant_id> <bucket_name>`. Without coordination, DeleteBucket could race with in-flight PUT and leave orphan `:O:` entries. **`P:O` is the commit token** — Phase 3 must verify it still exists before writing `:O:`.

---

**Bucket cache:** `(tenant_id, bucket_name) → bucket_id`. Write paths `Get(B)` in Phase 1 only. Phase 3 gates on `get(P:O)`, not `Get(B)`. Invalidate cache on DeleteBucket.

---

## DeleteBucket

### FDB transaction

1. `Get(B)` → if missing, success (idempotent).
2. RangeScan the bucket's `:O:` and version keys, limit 1 each → if hit, `BucketNotEmpty`.
3. Delete `B`. Commit.
4. Invalidate local bucket cache.

DeleteBucket does not touch `P:` keys. `P:` keys are `[P][shard_count][shard_id][lane][ts][type]...` and carry no bucket prefix, so there is no per-bucket scan and no forced sweep. Leftover pending entries of the deleted bucket are promoted to `G:O` by the periodic sweeper once they are older than `min_age_sec_` (default 60 s, `KVRGW_SWEEPER_MIN_AGE_SEC`). The only effect is that blobs of failed PUTs are freed about 60–70 s after the delete.

---

## PutObject — Phase 1 FDB transaction

1. Generate `ref_tag`.
2. `Get(B)` → if missing, invalidate cache, `NoSuchBucket`.
3. `Put(P:O)` — value: `estimated_size`, `content_type_hint`, `created_at_unix`.
4. Commit.

---

## PutObject — Phase 2 (no KV)

Write blob to storage tier by `ref_tag`; compute etag.

---

## PutObject — Phase 3 FDB transaction

**If `P:O` exists** — normal commit:

1. If `:O:` exists with same ref_tag → delete `P:O`; commit (orphan cleanup).
2. Else if `:O:` exists (overwrite) → move old `:O:` to `G:O`.
3. Write `:O:`; delete `P:O`. Commit.

**If `P:O` missing** — txn retry / failure path:

1. If `:O:` has this ref_tag → success (already committed).
2. Else if `B` missing → `NoSuchBucket`.
3. Else → `InternalFailure` (sweeper aborted upload).

---

## Sweeper — stale P:O

The sweeper reads each lane `[P][sc][sid][lane]` up to `[P][sc][sid][lane][now − min_age_sec_]` (paged), so only aged rows are read. For each aged `P:O`:

- If committed `:O:` with same ref_tag → delete `P:O` only.
- Else → txn `put(G:O)` + `delete(P:O)`; GcWorker frees blob from `G:O`.

---

## Concurrent delete vs in-flight PUT

DeleteBucket verifies the bucket is empty and deletes `B`. A PUT that commits after the delete fails in Phase 3 because it verifies the bucket (`NoSuchBucket`), so no `:O:` is committed into a deleted bucket. The PUT's pending `P:O` is cleaned up by the periodic sweeper.
