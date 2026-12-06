# P: Pending Key Refactor — Plan

Background, FDB analysis and open items: [`P_and_G_discussion.md`](P_and_G_discussion.md).

## Why

Phase 1 crash-recovery records (`P:G`, `P:O` and `P:M` entries) live in the single transient `P:` range. Keys are written and deleted within about a second, so the range never grows enough for FDB to split it, and a few storage servers carry all of its load (about 3 at ~97% CPU, about 15 idle). Moving the keys under `S:<bucket_id>` (`df3fe55`) spread the load but made the sweeper scan per bucket, so its cost scales with the number of buckets ever created. This plan pre-splits `P:` into lanes with FDB `rangeconfig`, so the keys spread across servers. A timestamp in the key makes each lane ordered by age, so the sweeper reads only the aged rows, and its cost no longer depends on the number of buckets.

Scope: only `P:G`, `P:O`, `P:M` and the sweeper. `G:` (including `G:G`) is untouched and is done later. The `ref_tag` layout stays as at `HEAD`.

## Design

- One lane byte directly after `P`: `[P][lane]` is one contiguous range holding all three types. The lane count is **a runtime value, `lanes_p()`**, not a compile-time constant (amended by step 12; steps 1–11 were first built with `kLanesP = 128`). It is read once from the environment variable `KVRGW_LANE_COUNT`, which is set from the `lane_count` parameter of the `FDB-ConfigXX.txt` file. **There is no default and no fallback**: `lane_count` is required in the FDB config, valid values are 1..255 (0 is not supported), and an unset, empty, non-numeric or out-of-range `KVRGW_LANE_COUNT` is an error. The maximum 255 means lanes `0..254`, so the end key `[P][lane+1]` never overflows.
- A 4-byte timestamp follows the lane: plain big-endian seconds, not reversed, so keys inside a lane sort oldest first. It is captured once per task and used for both the key and the value's `mtime`.
- The key is built once per task, together with the timestamp, and carried in the task context. Nothing rebuilds a key after it was written. Batch Phase 1 retries happen only before any key is built (see step 4), so they cannot leave a second key behind.

  | Type | Key | Size |
  |---|---|---|
  | `P:G` | `[P][lane][ts 4B BE][G][ref_tag_0 12B]` | 19B |
  | `P:O` | `[P][lane][ts 4B BE][O][bucket_id 8B][ref_tag 12B]` | 27B |
  | `P:M` | `[P][lane][ts 4B BE][M][bucket_id 8B][ref_tag 12B]` | 27B |

  The type byte is at offset 6. The timestamp comes before the type, so one bounded read per lane returns all three types in age order.

  **Superseded by step 16:** the layouts, sizes, offsets and scan bounds in this Design section and in steps 1–15 are the first version. The current layout has `shard_count 2B` and `shard_id 2B` between `P` and `lane`: `P:G` 23B, `P:O` 31B, `P:M` 31B, type byte at offset 10, lane range `[P][sc][sid][lane]`. See step 16.

- The lane comes from a `thread_local` counter seeded randomly: `lane = counter++ % lanes_p()`. The lane and the timestamp are chosen once per task. A task is one batch, one single PUT, or one multipart complete or abort. All `P:` keys created by one batch share its lane, so the `P:` part of a batch's Phase 1 and Phase 3 transactions touches one lane range. Keys are then carried and deleted by the stored key, never rebuilt.
- The sweeper scans each lane separately, from `[P][lane]` up to `[P][lane][now − min_age_sec_]`, paged. It dispatches each row on the type byte at offset 6. Young rows are never read. There is no per-bucket scan.
- Without a bucket prefix in the key, there is no forced sweep per bucket. Bucket delete no longer triggers one.
- A script applies the RangeConfig (one range per lane, distinct `teamID`). No backward compatibility: a clean install is required. The sweeper uses `lanes_p()`, so changing the lane count also needs a clean install, and **every backend instance of a cluster must run with the same `KVRGW_LANE_COUNT`**: a sweeper scans only lanes `0 .. lanes_p()-1` and would miss rows that an instance with a larger count wrote. There is no runtime check for this.

## Starting state

The tree starts at commit `314a47c055c` (tracked files clean). All paths in the steps are under `backend/`. Line numbers refer to that commit and drift as the steps are applied, so find each place by the named function or symbol, and use the line only as a hint.

- `P:O` and `P:G` currently live in the `S:` namespace: they are built with `KeyHeaderS(ns 'S', shard_count, shard_id, bucket_id, cat)` and `cat = kCategoryPending` (`'P'`) or `'G'` (`keys.cpp:298`, `:318`). They are keyed by `bucket_id`, which is why the sweeper scans per bucket.
- `P:M` has its own header, `KeyHeaderPM` (`[ns 'P'][cat 'M'][bucket_id 8B]`, 10B) in `key_buf.hpp:119`.
- `PoKeyParts` (`keys.hpp:52`) and `PmKeyParts` (`keys.hpp:120`) hold `bucket_id` and `ref_tag`.

## Steps

1. **Key headers** (`key_buf.hpp`): add `KeyHeaderPO` and `KeyHeaderPOGroup` (these replace the `KeyHeaderS` use for `P:O` / `P:G`), and add `lane` and a 4B big-endian `ts` before `cat` in `KeyHeaderPM`. The header is 7 bytes: `[ns][lane][ts 4B][cat]`. Update the `static_assert` sizes and layout comments.
2. **Lane counter**: add `kLanesP = 128` in `constants.hpp` and `uint8_t next_lane()` in `keys.hpp` / `keys.cpp`. The counter advances once per task, not once per key. Remove `kCategoryPending`.
3. **Builders and parsers** (`keys.cpp`, `keys.hpp`):
   - `make_po_key(bucket_id, ref_tag, lane, ts, out)`, `make_group_po_key(group_ref_tag, lane, ts, out)` (drop its `bucket_id`), `make_pm_key(bucket_id, ref_tag, lane, ts, out)`.
   - `parse_po_key`, `parse_group_po_key`, `parse_pm_key`: new `cat` offset (6) and sizes (27B / 19B / 27B). Add `lane` and `ts` fields to `PoKeyParts` and `PmKeyParts`, filled by the parsers. Make `parse_group_po_key` return the same kind of parts struct (it returns `bool` today), so the sweeper can read `ts` from the key without decoding the value. The sweeper handlers may ignore the fields they do not need.
   - Remove `make_p_bucket_prefix`, `make_group_po_bucket_prefix`, `make_pm_bucket_prefix`. Keep `make_p_prefix` and `make_g_prefix`. Add a builder for the per-lane scan bounds (`[P][lane]` and `[P][lane][cutoff_ts]`).
4. **Creation sites** call `next_lane()` once per task and read one timestamp per task. The same timestamp goes into the key and into the value's `mtime`:
   - Batch Phase 1 (`flush_as_group_po` at `service_impl.cpp:586`, also drop its `bid`; `flush_as_single_po` at `:599`): `start_batch` calls `next_lane()` once, after the `has_storage_entry` check (`:563`) so an inline-only batch does not use a lane, and before the accumulation loop. Both flush lambdas use that lane for every key they write. The timestamp is `accumulator.created_at_unix`, which is set once per group at `:621`. The key and the value are both built from the same accumulator, so they already agree, and no new field is needed. `start_batch` is retried only for a bucket-resolution error (`:556`) or a `begin_transaction` error (`:610`), both before any key is built, and a Phase 1 commit failure fails the batch without a retry (`:235–243`). So `ib.phase1_key_count = 0` at `:541` and the rebuild on retry stay as they are.
   - Single PUT (`put_object_storage_tier`, `:2696`): read `now_unix()` once at the top and use it for the key and for `po_gc.mtime` (`:2700`). The key is carried into Phase 3 (step 5), so Phase 3 retries reuse it.
   - Multipart complete (`complete_multipart_upload_step3`, key at `service_impl_multipart.cpp:1555`, value at `:1719`): read the timestamp once before the key is built, keep it in the step's context (for example `Step3Result`, `service_impl.hpp:934`), and pass it to `write_gm_header`.
   - Multipart abort (key at `:2011`, value at `:2028`): the key is built before the TXN 3 retry loop, but `now_unix()` is called again on every attempt inside it. Read the timestamp once before the key is built and use it in the loop.
5. **Stop rebuilding `P:O` keys**:
   - `put_prepare` (`service_impl.cpp:2387`) takes the key the PUT already built, carried in `PutInTxnParams` and the `put_object_phase3` arguments.
   - `move_po_to_go` (`gc_value.cpp:196`) takes the stored `po_key`. The sweeper passes the scanned key, and `service_impl.cpp:2542` passes `ctx.po_key`. Drop the rebuild at `gc_value.cpp:202–203`.
   - Afterwards `grep` each builder: only creation sites may call it. Rebuilding is no longer possible anyway, because the timestamp cannot be recomputed.
6. **Sweeper** (`sweeper.cpp`, `sweeper.hpp`):
   - `sweep_once`: remove the `B:` header scan. Loop over lanes `0 .. kLanesP-1`, with one bounded `sweep_range` per lane. The end bound is `[P][lane][cutoff]`, where `cutoff` is the first timestamp that is too young (`now − min_age_sec_ + 1`, clamped to the `uint32_t` range).
   - `sweep_range`: page through the lane using `holder.more()` and `holder.back()`, with a new transaction per page (as `process_pm_entry` does).
   - Route each row on the type byte: `G` → `process_group_po_entry`, `M` → `process_pm_entry`, `O` → single `P:O` handler. Each handler keeps its own age check on the value as a backstop (clock skew between RGWs shifts the key timestamp the same way it shifts `mtime`).
   - Remove `process_bucket` and the `force` plumbing that only served it (check nothing else sets `force`).
   - Fix the stale lane comment at `sweeper.cpp:272`.
7. **Bucket delete** (`service_impl.cpp:3647`): remove `sweeper_.process_bucket(bucket_id, true)`. This is decided: the keys have no bucket prefix, so a per-bucket forced sweep is not possible. Leftover pending entries of the deleted bucket are promoted by the periodic sweep after `min_age_sec_` (default 60 s, `KVRGW_SWEEPER_MIN_AGE_SEC`). Checked, no test change needed: the `rb --force` in `scripts/test_gc_delete_queue.py:422` is in a `finally` cleanup block with its result ignored, and the scripts that check cleanup after `rb` (`test_data_tiers.sh`) poll for up to 30 s with a 1–2 s `min_age`. A PUT that commits after the bucket delete fails in `put_finalize` because it verifies the bucket, so no `:O:` can land in a deleted bucket. The only effect is that blobs of failed PUTs are freed later (about 70 s at the defaults). Step 10 documents this.
8. **RangeConfig script** under `scripts/`: one `rangeconfig set` per lane, `[P][lane]` to `[P][lane+1]`, distinct `teamID` per range, no `replication`. The lane count is the required `--lanes N` argument (1..255), with no default. `reload.sh` passes the `lane_count` of the FDB config (step 12).
   - Write every key byte as `\xNN` (lane bytes include space, `"`, `'`, `;` and `\`).
   - Without `--clean`: apply when no lane ranges exist, do nothing when the count matches, error out when it differs. With `--clean`: remove the existing `[P]` lane ranges, then apply. It resets placement only and cannot check that the cluster is empty. Use on a fresh install.
9. **Tests**:
   - `l_key_test.cpp` (`:98–192`): replace the `S:P` / `S:G` cases with `P:O`, `P:G`, `P:M` cases (lane byte and timestamp equal the arguments, timestamp is big-endian, sizes 27B / 19B / 27B, the type byte is at offset 6, rejection of other types and namespaces). Add a case that keys with a smaller timestamp sort before keys with a larger one inside one lane.
   - `put_condition_test.cpp`: rewrite `count_po` (`:274–297`) as a paged scan of all lanes counting `P:O` rows for the bucket and `P:G` rows across buckets; add `lane` and `ts` to `make_pm_key` at `:554`.
   - `multipart_key_test.cpp:819`: add `lane` and `ts` to `make_pm_key`.
   - New `next_lane` test: N calls on one thread hit every lane equally (± 1); threads started together do not all begin on the same lane.
   - New batch test: a batch with 9 or 10 storage entries writes two `P:` keys, and both have the same lane byte. Consecutive batches use consecutive lanes.
   - New sweeper test: more than `kSweeperMaxKeys` young rows of all three types in one lane, plus older `P:G`, `P:M` and `P:O` rows in the same lane. The aged rows are promoted, each routed to its own handler, and the young rows are untouched. Also check that rows in several lanes are all reached.
10. **Docs and tools**:
    - Update `S:P` / `S:G` comments (`sweeper.cpp`, `keys.cpp`) and mark `plans/refactor-group-po-to-s-group-plan.md` as superseded. Update the `process_bucket` mentions in `plans/multipart.md` and `plans/fixing_agent_mess.md`.
    - In `P_and_G_discussion.md`, update the key tables and §8.5–§8.6 for the timestamp, the lane per task and the per-lane sweeper scan, and mark the §7 `ref_tag` item as deferred with `G:`. Replace §9.5 (96-bit reversal) with a note that the `ref_tag` layout is unchanged in this plan. In §9.3, replace the line about a Phase 3 batch of up to 20 entries making at least 3 groups on adjacent lanes: a batch has at most `kMaxBatchSize` entries, groups hold at most 8, and all of a batch's `P:` keys now share one lane.
    - `docs/bucket_delete.md`: rewrite the sections that describe a per-bucket `:P:` scan and a force-abort of all `P:` entries in the delete transaction. The code at `service_impl.cpp:3647` does a forced sweep after the commit, and after this plan there is no forced sweep at all. Describe the 60 s delay and the periodic sweep instead.
    - Other files in `docs/` that mention `process_bucket`, `P:O`, `P:G`, `P:M` or the `[P]` layout (for example `architecture.md`, `batch_put_design.md`, `background-and-admin.md`, `Listing-and-Key-Scheme.md`, `poc_as_built.md`): `grep` each one and update only the statements about the `P:` key layout and the sweeper scan.
    - `scripts/fdb_list.sh` (`:173–190`): the `P` decoder still uses the old `[ns][shard_count][shard_id][bucket_id][cat]` layout. Decode the new `P` keys instead: lane, 4B timestamp, type byte at offset 6, then the type's fields.
11. **Validate**:
    - Build from the repo root (`/home/gbenhano/ceph_kvrgw_poc/ceph/src/rgw/kvrgw_poc`): `cmake -S backend -B build && cmake --build build -j"$(nproc)" --target l_key_test multipart_key_test put_condition_test create_bucket_test multipart_gc_test`. Run the whole build once as well, so any caller of a removed function (`process_bucket`, the `*_bucket_prefix` builders, `kCategoryPending`) shows up as a compile error.
    - `l_key_test` and `multipart_key_test` are pure unit tests (`./build/l_key_test`, `./build/multipart_key_test`).
    - `put_condition_test`, `create_bucket_test` and `multipart_gc_test` link `kvrgw` and need a healthy FDB cluster (`.fdb/fdb.cluster`, started with `scripts/start_fdb.sh`). `scripts/run_backend_fdb_tests.sh put_condition_test multipart_gc_test` runs them and pauses any running frontends first (they would otherwise claim the tests' `G:` entries); it runs `put_condition_test` with `KVRGW_BATCH_SIZE` 1 and 10. Run `create_bucket_test` directly (`./build/create_bucket_test`) with no frontend running. Not verified: whether it needs anything beyond FDB.
    - `scripts/test_gc_delete_queue.py --endpoint <rgw url> --gc-ctl <path to scripts/gc_ctl.sh> --bucket <name>` needs a running RGW against the cluster (`scripts/start_multi.sh`). Its `--gc-ctl` and `--endpoint` values come from that setup; read the script's `main()` (`:340` onward) before running it.
    - Do not commit. Only the user commits.
12. **Runtime lane count** (added after the first perf run; steps 1–11 are already implemented with the constant `kLanesP`). There is no default and no fallback anywhere in this chain:
    - `constants.hpp`: remove `kLanesP`; add `kMaxLanesP = 255`.
    - `keys.hpp` / `keys.cpp`: add `uint32_t lanes_p()`. It reads `KVRGW_LANE_COUNT` once (function-local static, thread-safe). Unset, empty, non-numeric, `0` or above `kMaxLanesP` prints an error and calls `std::abort()`, as `run_network()` does in `kvrgw_runtime.cpp`. Put the parsing in a pure function `parse_lane_count(const char*)` (returns the value, or 0 for invalid) so a unit test can reach it without the static. `next_lane()` uses `lanes_p()`.
    - `sweeper.cpp:81`: loop to `lanes_p()`.
    - `kvrgw_runtime.cpp`: call `lanes_p()` once in `KvRgwRuntime::start`, so a missing or bad value fails at startup, and log the lane count there.
    - Tests: `l_key_test.cpp` and `p_lane_test.cpp` use `lanes_p()` instead of `kLanesP`, and call `setenv("KVRGW_LANE_COUNT", "128", 0)` at the top of `main()` (an explicit value from the caller wins). Every test that starts the runtime (`put_condition_test`, `multipart_*`, `batch_mixed_test`, `create_bucket_test`, `d_write_test`, `o_value_layout_test`) does the same, so direct runs work; the scripts need no change for them. Add a `parse_lane_count` test: `1` and `255` valid; unset, empty, `0`, `256`, `-1`, `abc` invalid.
    - `gen_docker_compose.sh`: write `x-lane-count: N` from the `| lane_count | N |` row of the FDB config md, next to `x-fdb-configure`. Fail if the row is missing. Add `kvrgw_lane_count()` in `kvrgw-common.sh`, which reads it from `fdb-cluster/docker-compose.yml` and fails if it is missing or not 1..255.
    - `reload.sh --clean`: `N=$(kvrgw_lane_count)` and always run `set_p_lanes.sh --lanes N`, then the settle wait.
    - `kvrgw_start_instance` (`kvrgw-common.sh:610`) and the instance launch in `run_perf_from_def.sh:401` export `KVRGW_LANE_COUNT` (from `kvrgw_lane_count` and from the `lane_count` row of `FDB_MD`). `run_perf_from_def.sh` fails if the row is missing. Other scripts that start a backend (`run_list_test.sh`, `test_*.sh`) must get the variable from the same source or fail.
    - `set_p_lanes.sh`: `--lanes N` is required, accepts 1..255 (it accepts 1..256 now, with a default read from `kLanesP`), and the `kLanesP` parsing is removed.
    - Docs: replace the compile-time `kLanesP` statements in `P_and_G_discussion.md` (lines 94, 150, 169, 173, 197, 221), `docs/background-and-admin.md`, `docs/POC-Knowledge.md` and `docs/poc_as_built.md`.
    - Consequence: there is no unsplit A/B baseline any more. An older perf result (such as `..._171022`) is the only unlaned reference.
13. **`lane_count` in the FDB config** (`FDB-ConfigXX.txt` → `FDB-ConfigXX.md`):
    - `FDB-ConfigXX.txt`: `lane_count: N` is required, an integer 1..255.
    - `scripts/gen_fdb_config.sh`: parse it next to `throttle` and `storage_hard_limit_mb`, fail when it is missing, not an integer, or outside 1..255, and write `| lane_count | N |` into the "FDB Cluster Settings" table. Note in the generated md that `N` is also the backend's lane count (step 12 passes it as `KVRGW_LANE_COUNT`).
    - Add `lane_count: 128` to every existing `FDB-ConfigXX.txt` (they fail generation otherwise), and regenerate the md files that are kept in the tree.
14. **`lane_stats` in the perf test definition** (`Perf-Test-XX.txt` → `Perf-Test-XX.md`):
    - `Perf-Test-XX.txt`: `lane_stats: full|none`, default `none` when the line is missing.
    - `scripts/gen_perf_test.sh`: parse it with that default, reject any other value, add `| lane_stats | ... |` to the "Stats Collection" table, and add a "Lane Stats" description block next to the FDB and KVRGW stats blocks.
    - `scripts/run_perf_from_def.sh`: read it with `get_md_field`. A missing value means `none`, so older generated perf md files still run; do not add it to the required-field list at line 82. Reject a value other than `full` / `none`.
15. **Lane placement sampler** (needs step 14; runs only with `lane_stats=full`):
    - `collect_lane_stats` in `run_perf_from_def.sh`, started and killed like the other collectors, sampling at `sample_interval`.
    - One `fdbcli` call per sample, with all `lane_count` commands `getlocation \x50\x%02x` joined by `;` (not one process per lane). Output file `lanes_${TIMESTAMP}.log`: a `ts=` line, then `lane_count addr=N` for every storage server of the cluster (servers holding no lane included, so they show up at 0), then one `lane L: addr addr addr` line per lane.
    - Background: the check after the first lane run (`getlocation` over 128 lanes) showed lanes on 15 of the 18 servers. 4510 held 41 lane replicas against an average of 21.3, and 4500, 4505 and 4507 held about none. The sampler records how that placement develops during a run.
    - Validation: `bash -n`, a run of both generators on a sample txt, and a short sampler run against the live cluster.
16. **Shard fields in the `P:` keys** (amendment, decided after steps 1–15 were built). The design keeps the shard concept so the system can later grow to a multi-shard cluster. `P:` keys carry `shard_count` and `shard_id` like `S`, `D` and `G`. The POC always uses `kShardCount = 1` and `kShardId = 0` (`constants.hpp:24`), so the bytes are constant today. New layout, shard fields first:

    | Type | Key | Size |
    |---|---|---|
    | `P:G` | `[P][shard_count 2B BE][shard_id 2B BE][lane 1B][ts 4B BE][G][ref_tag_0 12B]` | 23B |
    | `P:O` | `[P][shard_count 2B BE][shard_id 2B BE][lane 1B][ts 4B BE][O][bucket_id 8B][ref_tag 12B]` | 31B |
    | `P:M` | `[P][shard_count 2B BE][shard_id 2B BE][lane 1B][ts 4B BE][M][bucket_id 8B][ref_tag 12B]` | 31B |

    Offsets: `shard_count` 1, `shard_id` 3, `lane` 5, `ts` 6, `cat` 10. Header sizes: 11B for `P:G`, 19B for `P:O` and `P:M`. The lane range is now `[P][sc][sid][lane]` to `[P][sc][sid][lane+1]`, so a shard's lanes stay contiguous and `RangeScan(P + shard_count + shard_id)` (the resharding drain scan in the design docs) works again. The code keeps one fixed shard; nothing chooses a shard or loops over shards yet. This changes the on-disk key format: a clean install is required (existing `[P][lane]` rangeconfig entries and `P:` keys are incompatible).

    Code changes (all under `backend/`):
    - `key_buf.hpp`: add `shard_count` and `shard_id` (`uint16_t`, set with `htons`, as in `KeyHeaderS`) between `ns` and `lane` in `KeyHeaderPO`, `KeyHeaderPOGroup` and `KeyHeaderPM`. Constructors take them (`sc`, `si`). Update the `static_assert` sizes (19, 11, 19) and the layout comment.
    - `keys.hpp` / `keys.cpp`: `make_po_key`, `make_group_po_key`, `make_pm_key` pass `kShardCount` / `kShardId` into the header (callers do not change). `make_p_lane_range` builds `begin = [P][sc][sid][lane]` (len 6) and `end = begin + ts BE4` (len 10). The three `parse_*` functions use the new sizes (31B, 23B, 31B) and `offsetof` values, and fill `shard_count` and `shard_id` in `PoKeyParts`, `PoGroupKeyParts` and `PmKeyParts` (added fields, not validated: the key is accepted for any shard). `make_p_prefix` stays `[P]`.
    - `sweeper.cpp:117–120`: no change, it already uses `offsetof(KeyHeaderPOGroup, cat)`. Check that nothing else hard-codes offset 6 or the old sizes.
    - `service_impl.cpp`, `service_impl_multipart.cpp`: no change expected (they call the builders). Confirm with `grep` after the build.
    - `scripts/set_p_lanes.sh`: begin key `\x50\x00\x01\x00\x00\xNN`, end key the same with `lane+1`. A lane 255 never exists (max count 255 means lanes 0..254), so the special-case end key can be removed. `existing_lanes` recognises the new 6-byte begin / end form (`b[0]==0x50`, `b[1:5]==00 01 00 00`, lane `b[5]`). The `--clean` path removes only ranges it recognises: on a cluster that still holds old two-byte `[P][lane]` ranges, `reload.sh --clean` wipes the cluster first, so the old ranges are gone.
    - `scripts/run_perf_from_def.sh:646`: `getlocation \x50\x00\x01\x00\x00\x%02x`.
    - `scripts/fdb_list.sh:173–185`: decode `[P][sc 2B][sid 2B][lane][ts][type]...` and show shard count / id.
    - Tests: `l_key_test.cpp` (`:126–266`: offsets 6 → 10, sizes 27 / 19 / 27 → 31 / 23 / 31, the prefix bytes `data[1..]` shift by 4, `begin.len == 6`, `end.len == 10`, add a check that `shard_count`, `shard_id` are 1 and 0 and that the parsed parts carry them; the truncation cases `substr(0, 22)` / `substr(0, 26)` for `P:O` and `P:M` become 26 / 30, and `substr(0, 15)` / `substr(0, 18)` for `P:G` become 19 / 22); `p_lane_test.cpp` and `put_condition_test.cpp` use the parsers and `make_p_prefix`, so they need no offset change, but check them. `multipart_key_test.cpp:820` only calls `parse_pm_key`.
    - Validation: full build, `l_key_test`, `multipart_key_test`, `p_lane_test`, `scripts/run_backend_fdb_tests.sh put_condition_test multipart_gc_test`, `bash -n` on the changed scripts, `set_p_lanes.sh --lanes 4 --dry-run` (check the printed keys), then a clean `reload.sh --clean` and `getlocation` on a lane key.
    - **Inventory of every place that states the `P:` layout, size or offset** (from a repo-wide scan; update all of them in step 16/17, and re-grep at the end for `lane 1B`, `[P][lane`, `offset 6`, `27B`/`19B` next to `P:`, `7B`, `\x50\x`):
      - Code comments: `key_buf.hpp:115–150` (layout, 7B header, sizes 27/19/27); `keys.hpp:111, 126, 139, 146`; `keys.cpp:346, 355, 412` (key layout comments); `constants.hpp:103–106`; `sweeper.cpp:67–69, 116, 291`; `sweeper.hpp:34`; `service_impl.cpp:574–575` and `:657` only say "Group P:O", no layout, leave; `gc_value.cpp:50, 80`, `gc_value.hpp:87, 109` are value layouts, leave.
      - Tests: `l_key_test.cpp:112, 126–128, 130–234, 262–266`; `p_lane_test.cpp` and `put_condition_test.cpp` comments only mention `P:` types, no layout (check after the build); `multipart_key_test.cpp` calls only.
      - Scripts: `scripts/set_p_lanes.sh` (header comment lines 15–20, `lane_begin`, `lane_end`, `existing_lanes`, user messages saying "[P] lane ranges" stay valid); `scripts/run_perf_from_def.sh:638–646`; `scripts/gen_perf_test.sh:405` and `Perf-Test-Put-6-Long-Name.md:91` (text "[P][lane] shard", keep, still correct in meaning); `scripts/fdb_list.sh:173–185`; `scripts/reload.sh:48` (no change).
      - Docs with the lane layout today: `docs/background-and-admin.md:25, 31–32, 49` (offset 6 → 10); `docs/poc_as_built.md:340, 423` (P:O line in the §5 key schema; add `P:G` / `P:M` there if missing); `docs/bucket_delete.md:22, 59`; `docs/perf_testing.md:479, 568`; `docs/POC-Knowledge.md:100–102, 329`; `plans/P_and_G_discussion.md:31–36, 46, 84, 92, 134–144, 173–174, 222` (tables and offset 6 → 10; the historic rows before `df3fe55` stay as history).
      - Docs with the old per-shard layout (`P` = 14B header + `object_name`): `docs/Listing-and-Key-Scheme.md:410–417, 462, 478, 482, 494, 546`; `docs/S3-Operations-Over-KV.md:1375–1402, 1416 onward`; `docs/Bucket-State-Management.md:250, 262`; `docs/batch_put_design.md:252–260` (Group P:O key format, `P:<shard_count><shard_id><bucket_id><G><group_ref_tag>` with `KeyHeaderS`: now `[P][sc][sid][lane][ts][G][ref_tag_0]`, no `bucket_id`); `docs/child-kv-operations.md:556` (`P:M` row, only if it states a layout: check).
      - Docs that mention `P:O` only as a protocol step (`get(P:O)`, `delete(P:O)`: `architecture.md`, `batch_mode.md`, `transaction-safety.md`, `fdb_scale_test.md`, `Versioned-Bucket-Operations.md`, `bucket_cache.md`, `cpp-data-structures.md`, `update_plan.md`, `new_frontend_model.md`): no layout, leave unchanged.
      - Superseded plans (`plans/refactor-group-po-to-s-group-plan.md`, `plans/multipart_checksum.md`, `plans/fixing_agent_mess.md`, `plans/multipart.md`): leave as history, except for the superseded mark already planned in step 10.
17. **Design docs and POC-Knowledge** (the four design docs describe the lane layout with the shard fields as the design; `POC-Knowledge.md` records POC specifics). After step 16 the code matches the design layout, so no docs-vs-code gap row is needed for the P key shape. Edit only the statements about the `P` layout, the sweeper scan, `bucket_id` and `ref_tag`; verify each against the code:
    - `docs/Listing-and-Key-Scheme.md`: rewrite the `P` section (lines 407–417) to the layout of step 16, with the field table and parsing offsets; update the key-construction, parsing and size-table references (lines 462, 478, 482, 494, 546). The `bucket_id` row (221), `ref_tag` row (226) and `L N bucket_id` row (341): add bit-reversal (see below). Describe `P:A` as reserved in the same lane format (not implemented in the POC) and `P:M` as above.
    - `docs/S3-Operations-Over-KV.md`: rewrite "P Namespace Key Format" and the bodies table (lines 1375–1402), the "Operation Types" text where it depends on `object_name` in the key, and the Sweeper Protocol (from line 1416): per-lane bounded reads of rows older than the threshold, rows of one lane ordered by age, sweeper dispatches on the type byte. Fix the Phase 1 / Phase 3 wording at lines 344 and 378 (the P entry's lane is chosen per task; the entry records the object name in its value, not in the key). Rework the resharding drain text at line 1402: the `P + shard_count + shard_id` prefix scan still addresses one shard and covers all of its lanes.
    - `docs/Bucket-State-Management.md`: the bucket-delete scans (lines 250, 262: `:P:<shard><bucket_id>`, `:M:<shard><bucket_id>`) become scans of all lanes of the shard, filtering on the `bucket_id` inside the key; update lines 167–187 for the per-lane age-bounded sweeper. Use the wording of `docs/bucket_delete.md`.
    - `docs/KV-Based-Design-For-RGW.md`: `ref_tag` generation (463–469), `bucket_id` (391), and the `P:O` / `P:M` mentions (272, 553–557, 966).
    - `docs/POC-Knowledge.md`: §3 table rows for `P:O`, `P:G`, `P:M` (lines 100–102: add the shard fields, new sizes 31 / 23 / 31, header sizes 19 / 11 / 19); §11 `ref_tag.hpp` bullet (line 371): the sequence part is stored bit-reversed; the `L:` row (line 60): `bucket_id` is stored bit-reversed while the counter stays sequential. §14: add a row for the POC-only `P:G` group key and for the two bit-reversals. Also fix any other mention of the 7B `P` header or offset 6.
    - Other docs that already show the lane layout (`docs/background-and-admin.md`, `docs/bucket_delete.md`, `docs/perf_testing.md`, `docs/poc_as_built.md`, `plans/P_and_G_discussion.md`): update the key tables and sizes to the shard form.
    - **Bit-reversal text** (new in the design docs):
      - `bucket_id` (8B): `bucket_id_t::from_counter` (`typed_ids.cpp:110`) stores `htobe64(bit_reverse64(counter))`, so consecutive buckets land far apart in the key space and their `S`, `D` and `P` ranges spread across storage servers. The `L N bucket_id` counter stays sequential.
      - `ref_tag` (12B): `[rgw_id 4B BE][bit_reverse64(seq) 8B BE]` (`ref_tag.cpp:108`). Only the sequence part is reversed; the size and the 24-char hex form are unchanged, and `rgw_id` keeps the tag unique across instances.
18. **Validate the docs**: after editing, `grep` `docs/` for the old forms (`\[header 14B\]` in the `P` sections, `P:O  [header`, `object_name.*ref_tag` next to `P:`) and for `27B` / `19B` next to `P:`, and re-read each changed section against `keys.cpp` and `key_buf.hpp`.




## Follow-up verification (after the change is implemented)

Not part of the implementation steps. Run these once the code and the script are in place:

1. **`rangeconfig` and `\xNN` keys.** With the step 8 script, set, show and remove one range at each of these lanes, which are the lane bytes `fdbcli` is most likely to mishandle:
   - 0x00 (NUL), 0x20 (space), 0x22 (`"`), 0x27 (`'`), 0x3B (`;`), 0x5C (`\`) and 0x7F (the last lane at 128 lanes).
   - The maximum lane count is 255 (last lane 0xFE), so the end key `[P][lane+1]` never overflows and lane 0xFF is never used.

   If `rangeconfig` rejects `\xNN` keys, change the script to pass the keys another way, then run it for all lanes.
2. **Per-server load and lane placement.** Run a perf test. Check the load per storage server, and count lane shards per storage server (expect about `3 * lanes / 18` each).
3. **Tail-append risk.** Each lane is now append-only at its tail while its head is deleted constantly. During the perf run, check whether the bounded per-lane sweeper reads are slowed by it.
