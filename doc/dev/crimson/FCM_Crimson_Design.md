# Support for ExtBlkDev plugin interface for Crimson OSD / SeaStore

[//]: # (Structure per DesignDocTemplate.md; content guidance per DesignDocGuidance.md)
[//]: # (Requirements source: FCM_Crimson_req.md)

| | |
|---|---|
| **Status** | Draft — for Approach Review |
| **Target release** | Q1 2027 Vampire `<TBD — confirm with PM>` |
| **Component** | `src/crimson/os/seastore`, `src/crimson/osd`, `src/extblkdev` |
| **Document date** | 2026-12-06 |

---

## 1. Approach & Planning

This design document discusses about providing a plugin interface for Crimson
OSD, equivalent to ExtBlkDev existing in Classic OSD. The plugin interface is
intended for backend devices that might have hardware assists that provide
additional functionality such as thin provisioning and/or compression.

In this document, we use the [IBM’s Flash Core Module
(FCM)](https://www.redbooks.ibm.com/redpapers/pdfs/redp5725.pdf) as an example
of such a device.
The FCM is a NVMe device that provides a logical LBA space that is larger than
the physical NAND capacity, and it can report the physical capacity and
utilization through NVMe log pages. The FCM also supports discard (trim)
commands to reclaim physical space.


### High-Level Solution

The solution has four parts. Three of them mirror what Classic already does; the fourth
(crash-safe discard) is genuinely new, because SeaStore's free-space bookkeeping differs
fundamentally from BlueStore's.

**1. A Seastar-native "device capability provider" inside SeaStore.**

<a name="solution-1-native-provider"></a>
Classic loads a shared object through `CephContext::get_plugin_registry()`. Crimson's
`CephContext` has no plugin registry and Crimson is a statically-linked Seastar binary, so
instead SeaStore gains a small, statically-registered `DeviceCapabilityProvider` interface
with an FCM implementation. The *knowledge* — the NVMe log page numbers, offsets and field
semantics — is factored out of the Classic plugin into a shared, dependency-free header so
that Classic and Crimson can never drift apart.

However, we need to retain the use of dlopen to load the plugin, a requirement
is that 3rd parties may develop these plugins outside of the Ceph source tree.

**Resolution (implemented).** Rather than invent a second plugin interface, we
reuse the existing `ExtBlkDevInterface` / `ExtBlkDevPlugin` ABI verbatim and
give Crimson's `CephContext` the `PluginRegistry` it was missing. A third party
therefore writes one plugin against one documented interface, the same one the
classic OSD already uses.

Three consequences fall out of that choice and are worth stating plainly,
because they constrain what a plugin author may do:

1. **A plugin binary is specific to one OSD flavour.** Under `WITH_CRIMSON` the
   name `CephContext` denotes `crimson::common::CephContext`, an unrelated type
   to the classic one, so a single `.so` cannot be loaded by both `ceph-osd`
   and `crimson-osd`. The in-tree FCM plugin is therefore built twice:
   `libceph_ebd_fcm.so` for classic and `libceph_ebd_fcm_crimson.so` for
   Crimson. A third party must do the same.

2. **A plugin binary is specific to one Ceph version.** `PluginRegistry::load()`
   already refuses any plugin whose `__ceph_plugin_version()` differs from
   `CEPH_GIT_NICE_VER`. That is pre-existing behaviour, not something this epic
   introduces, but it means "ship a plugin out of tree" implies "rebuild it for
   each Ceph release". It also makes the interface safe to extend: a stale
   plugin cannot load, so adding virtuals cannot produce a vtable mismatch.

3. **A Crimson plugin runs on a non-reactor thread and must behave
   accordingly.** Plugin methods block on device ioctls, so Crimson calls them
   from a dedicated poller thread (§3.3). Crimson's `dout`, its `ConfigProxy`
   and its `PerfCounters` collection are all resolved through the *calling
   shard*, and that thread is not a shard, so a plugin must not touch any of
   them. Configuration instead reaches a plugin through a tunables channel --
   `ExtBlkDevPlugin::get_tunable_keys()` declares what the plugin reads, the
   caller samples it on a reactor, and a tunables-aware `factory()` overload
   plus `set_tunables()` deliver it. Diagnostics come back as negative errnos
   that the caller logs. All of this is documented in the threading contract at
   the top of `src/extblkdev/ExtBlkDevInterface.h`; none of it applies to the
   classic OSD.

Two plugins ship in tree:

| Library | Plugin name | Purpose |
|---|---|---|
| `libceph_ebd_fcm_crimson.so` | `fcm_crimson` | Real FCM hardware |
| `libceph_ebd_fcm_fake.so` | `fcm_fake` | Simulator for clusters with no FCM |

The simulator models an over-provisioned compressing drive from the *allocated*
size of the backing file, so that real discards genuinely reclaim simulated
capacity and a discard regression shows up exactly as it would on hardware. It
reports a permanent health warning saying its figures are simulated.


**2. Physical capacity flows into the existing full-state machinery.**

<a name="solution-2-physical-capacity"></a>
SeaStore's `store_statfs_t` is overridden with the drive's physical numbers, apportioned to
this shard's partition, exactly as `BlueStore::_get_statfs_overall()` does. Everything
downstream — `OSD::check_full_status()`, `MOSDFull`, the monitor's pool `FLAG_FULL`, the
per-shard failsafe gate in `OpsExecuter::do_execute_op()` — then works unchanged. This is
the key simplification: **we do not build a new read-only mechanism, we feed the correct
numbers into the one that already exists and already allows deletes.**

**3. Discard in SeaStore.**

<a name="solution-3-discard"></a>
A `discard()` primitive is added to `BlockIODriver`, and is driven from the two points
where SeaStore actually frees physical space: `RBMCleaner::mark_space_free()` for the
random-block backend and `BlockSegmentManager::release()` for the segmented backend.

**4. Crash-safe reconciliation.**

<a name="solution-4-crash-safe"></a>
Because SeaStore reconstructs its free-space picture from metadata at mount rather than
from a persisted free list, we can turn that into an advantage: after an unclean shutdown
the OSD knows exactly which regions are free, and sweeps them with discard in the
background. A clean-shutdown flag means the sweep is skipped in the normal case.

```mermaid
flowchart LR
    subgraph HW["FCM drive"]
        NAND["Physical NAND<br/>e.g. 5.1 TiB"]
        LOG["Logical LBA space<br/>e.g. 31 TiB (≈6×)"]
        NAND -.->|"HW compression<br/>+ dedup"| LOG
    end

    subgraph NEW["New in this epic"]
        DCP["Device capability provider<br/>(reads NVMe log pages<br/>0xCA + 0xE0)"]
        DISC["Discard pipeline<br/>(+ crash-safe sweep)"]
    end

    subgraph SS["SeaStore"]
        STAT["store_statfs_t<br/>physical, apportioned"]
        FREE["free-space events"]
    end

    subgraph OSD["Crimson OSD"]
        FULL["check_full_status()<br/>nearfull/full/failsafe"]
        PERF["perf counters,<br/>metadata, alerts"]
    end

    MON["Monitor<br/>pool FLAG_FULL"]

    LOG --> DCP
    DCP --> STAT
    DCP --> PERF
    STAT --> FULL
    FULL --> MON
    FREE --> DISC
    DISC -->|"BLKDISCARD"| LOG
```

**Alternatives considered and rejected:**

- *Port the dlopen ExtBlkDev plugin framework to Crimson* (add `PluginRegistry` to
  `crimson::common::CephContext`). Rejected: the plugin ABI is built around the Classic
  `CephContext`, `PerfCounters` and blocking syscalls; loading it into a Seastar reactor
  would require solving the blocking-ioctl problem anyway, and would pull Classic's
  `CephContext` surface into Crimson for a single consumer. The shared-decoder approach
  gets the anti-drift benefit at a fraction of the cost. Given the requirement
  that 3rd parties may develop their own providers, we will need to reconsider
  this alternative.
- *Let SeaStore keep reporting logical capacity and have the monitor scale it by a
  configured compression ratio.* Rejected: the ratio is data-dependent and varies over
  time; this is exactly the over-provisioning guesswork the feature exists to remove.
- *Discard lazily from a periodic background scan only (no inline discard).* Rejected:
  requirement R4 is that physical capacity is reclaimed promptly; a scan-only design lets
  the drive fill with garbage between scans, which on a 6:1 over-provisioned device can be
  the difference between healthy and read-only.
- *Make the pool read-only through a new SeaStore-specific mechanism.* Rejected as
  redundant — see part 2 above.

### User Experience

**Day-1 deployment.** The administrator enables the provider the same way as on Classic,
with a SeaStore-namespaced option:

```
[osd]
    osd_objectstore = seastore
    seastore_extblkdev_plugins = fcm_crimson
    seastore_enable_discard = true
```

`ceph-volume`/`cephadm` then create the OSD as usual. At mkfs SeaStore detects the FCM,
records `capability_provider = fcm` in the device superblock, and from then on requires it.

**Steady state.** Nothing new to do. `ceph osd df` shows physical capacity. Savings are
visible via:

```
ceph tell osd.4 dump_metrics seastore_extblkdev
ceph osd metadata osd.4            # ..._fcm_device_physical_size, ..._logical_size
```
<!-- 
The Classic FCM plugin exposes the counters via `ceph tell osd.N perfcounters_dump, whereas Crimson uses dump_metrics
ceph tell osd.4 dump_metrics seastore_device_capability
-->

**Approaching full.** The usual progression, driven by physical NAND:

```
HEALTH_WARN 1 nearfull osd(s)
HEALTH_ERR 1 full osd(s); 1 pool(s) full
```

Clients receive `EAGAIN`/block on writes; reads and deletes continue. The administrator
deletes data, adds capacity, or raises the ratios — the standard recovery.

**Error cases.** New warnings in the `SEASTORE_DEVICE` health class, each with a documented
remedy (see §2).

**New terminology the operator must understand:**

| Term | Meaning |
|---|---|
| *Logical capacity* | The LBA space the drive advertises (≈6× physical on an FCM). |
| *Physical capacity* | Real NAND, post-compression and post-dedup. What Ceph now reports. |
| *Capability provider* | The SeaStore component that queries a drive for its real state. The Crimson counterpart of a Classic ExtBlkDev plugin. |
| *Discard / Trim* | Telling the drive a region is no longer in use so the NAND can be reclaimed. |
| *Discard backlog* | Freed regions whose discard has not yet been issued to the drive. |

CLI-only for MVP; Dashboard visualisation is a follow-on.

### Limitations

- **What:** SPDK transport (`seastore_spdk_transport_id`) is not supported with FCM.  

  **Why:** The SPDK driver bypasses the kernel block layer, so `BLKDISCARD` and the NVMe
  char-device admin passthrough are unavailable; equivalent SPDK NVMe admin + DSM calls are
  needed.  

  **Permanent or first-release?** First-release. Follow-on epic planned; the
  provider interface is designed so an SPDK implementation drops in behind it.

- **What:** ZBD/ZNS backend is not covered.  

  **Why:** FCMs are not zoned devices, and zone
  reset already acts as a discard.  

  **Permanent.**

- **What:** Multiple SeaStore partitions (OSDs or shards) on one FCM device, and FCM
  devices combined via LVM/MD, are detected and warned about but not made to work.  

  **Why:** Identical to Classic (`fcm-plugin.rst`, "FCM multivolume"): the drive has no
  notion of the host's partitioning, so physical availability would be double-counted.  

  **Permanent** for LVM/MD; the multi-*shard*-on-one-device case **is** handled correctly
  by apportionment (see §3), because SeaStore knows its own shard layout.

- **What:** Dedup counters (log page `0xE0`) are best-effort.  

  **Why:** Not all FCM firmware levels implement the page.  

  **First-release**; the design degrades to reporting zeros and
  logging at debug level rather than failing, as Classic does.

- **What:** `CAP_SYS_ADMIN` is required.

  **Why:** NVMe admin passthrough is privileged.

  **Permanent** (kernel constraint); mitigated as described in §3.

- **What:** Dedup statistics are whole-drive figures and must not be summed across OSDs
  sharing a drive.  

  **Why:** The hardware reports them per device, not per namespace or
  partition.

  **Permanent**; mitigated by labelling the counters clearly and documenting it.

- **What:** CRUSH weight is not auto-corrected when a provider is adopted after OSD
  creation.

  **Why:** Same gap as Classic.

  **First-release**; tracked separately.

### Delivery Target

- **Target release:** Q1 2027 (Vampire)

### Milestones

| # | Milestone | Completion criterion |
|---|---|---|
| M1 | Design approved | Approach + Design review sign-off recorded here |
| M2 | Spike complete: discard in SeaStore | Prototype issuing `BLKDISCARD` from `RBMCleaner::mark_space_free()` on a vstart cluster, with measured latency impact |
| M3 | Capability provider framework merged | `DeviceCapabilityProvider` + FCM implementation + shared decoder; unit tests green |
| M4 | Physical statfs merged | `store_statfs_t` override + apportionment; `ceph osd df` correct on FCM hardware |
| M5 | Discard merged (steady state) | Inline discard for both backends, behind `seastore_enable_discard` |
| M6 | Crash-safe reconciliation merged | Unclean-shutdown sweep + clean-shutdown flag; `kill -9` test passes |
| M7 | Observability merged | Perf counters, metadata, `SEASTORE_DEVICE` health warnings (incl. `os_alerts` plumbing in Crimson) |
| M8 | Feature complete | All MVP stories merged |
| M9 | Performance baseline established | Latency/throughput vs. non-FCM SeaStore baseline recorded |
| M10 | Merge to main delivery branch complete | — |

Dates deliberately omitted pending M2, which is the main source of schedule uncertainty.


### Risks

- **Risk:** Discard latency on the SeaStore write path. `BLKDISCARD` is synchronous in the
  kernel and can be slow; SeaStore's reclaim path is on the critical path for space reuse.

  **Likelihood / Impact:** Medium / High.  

  **Mitigation:** Discards are issued asynchronously through Seastar's syscall thread pool,
  chunked (`seastore_discard_max_length`) and concurrency-bounded
  (`seastore_discard_max_concurrent`), never on a reactor thread. Space is returned to the
  allocator only when the discard completes (as BlueStore does), with a bounded backlog
  after which SeaStore falls back to releasing immediately and relying on the
  reconciliation sweep. M2 spike measures this before commitment.

- **Risk:** Seastar's syscall thread pool is shared with ordinary file operations; long
  discards could starve them.

  **Likelihood / Impact:** Medium / Medium.

  **Mitigation:** Chunking plus a hard cap on in-flight discards; the spike measures
  thread-pool queueing. If it proves problematic, fall back to a dedicated discard thread
  with `seastar::alien` completion.

- **Risk:** Crash-safety design is wrong and freed space leaks permanently, or worse, a
  discard is issued against a region that has been reallocated — **data loss**.  

  **Likelihood / Impact:** Low / Critical.  

  **Mitigation:** The ordering argument is written out explicitly in [Solution §3](#solution-3-discard) and must be
  reviewed as a correctness argument, not a description. Targeted unit tests plus an
  error-injection suite that kills the OSD at each ordering point. The design deliberately
  makes the discard-issue point *downstream* of the durable metadata commit, so a region is
  never discardable while still referenced.

- **Risk:** FCM hardware unavailable in the upstream lab.  

  **Likelihood / Impact:** Medium / High.  

  **Mitigation:** Build a software **FCM emulator (second plugin)** (a `DeviceCapabilityProvider` that fakes
  the log pages with a configurable compression ratio, plus a loop/`dm-thin` device that
  honours discard) so that everything except the real NVMe ioctl is CI-testable. Escalate
  hardware booking at M1. Confirm quantity/duration with the lab team.

- **Risk:** Concurrent SeaStore cleaner/RBM refactors conflict with the hooks added here.  

  **Likelihood / Impact:** Medium / Medium.  

  **Mitigation:** Keep hooks minimal and behind a single interface; identify the SeaStore
  cleaner component lead early and agree the insertion points at M1.

- **Risk:** Firmware variance — log page `0xE0` absent or with different field layout.  

  **Likelihood / Impact:** Medium / Low.  

  **Mitigation:** Treat `0xE0` as optional with a soft failure (as Classic does); agree a
  documented minimum firmware level with the FCM firmware team.

- **Risk:** Privileged operation (`CAP_SYS_ADMIN`) in a Seastar process raises a security
  review objection.   

  **Likelihood / Impact:** Low / Medium.  

  **Mitigation:** Confine the effective capability to a single dedicated helper thread
  ([Solution §3](#solution-3-discard)); engage security review at design time, not at merge time.

---

## 2. Externally-Visible Changes

### What Can Go Wrong

| # | Failure condition | How the user finds out | Recovery action |
|---|---|---|---|
| F1 <a name="fail-f1"></a>| Capability provider recorded at mkfs, but not loaded at mount (misconfiguration, missing capability) | Health warning `SEASTORE_DEVICE: provider 'fcm' not loaded`; OSD log at `derr`. OSD **starts** but reports logical capacity. | Set `seastore_device_capability_providers = fcm`; grant `CAP_SYS_ADMIN`; restart the OSD. |
| F2 <a name="fail-f2"></a>| Provider recorded as `fcm` at mkfs, a different provider active now | `SEASTORE_DEVICE: provider 'fcm' used on mkfs, but now uses provider '<x>'` | Correct the configuration and restart; if the device was genuinely replaced, redeploy the OSD. |
| F3 <a name="fail-f3"></a>| NVMe log page `0xCA` read fails (permissions, firmware, device error) | `SEASTORE_DEVICE: failed accessing FCM utilization log`; capacity figures go stale, then the OSD falls back to logical capacity after `seastore_extblkdev_stale_timeout`. | Check `CAP_SYS_ADMIN` (run as root, or `setcap cap_sys_admin=p` + `--set-keepcaps=true`); check `dmesg` for NVMe errors. |
| F4 <a name="fail-f1"></a>| Log page `0xE0` (dedup) unsupported | No warning (best-effort); dedup counters report 0; debug-level log line. | Upgrade FCM firmware if dedup reporting is required. |
| F5 <a name="fail-f5"></a>| Discard disabled while running on an FCM | `SEASTORE_DEVICE: discard not enabled - free space will leak` | Set `seastore_enable_discard = true` (runtime-changeable). |
| F6 <a name="fail-f6"></a>| Device rejects discard (`EOPNOTSUPP`) | `SEASTORE_DEVICE: device does not support discard`; discard is disabled for that device; the OSD keeps running. | Verify the drive/stack supports discard; avoid interposing layers that strip it. |
| F7 <a name="fail-f7"></a>| Discard backlog exceeds its bound (drive discarding slower than SeaStore frees) | Perf counter `discard_backlog_bytes` rises; warning `SEASTORE_DEVICE: discard backlog exceeds limit` after a sustained period. Space is released to the allocator without discard; the reconciliation sweep will catch up. | Reduce write rate, or raise `seastore_discard_max_concurrent`. Usually indicates an unsuitable drive. |
| F8 <a name="fail-f8"></a>| Physical capacity exhausted despite all of the above | OSD reaches failsafe; `HEALTH_ERR ... pool(s) full`; writes get `EAGAIN`/block. | Delete data (always possible by design), add OSDs, or raise ratios. |
| F9 <a name="fail-f9"></a>| FCM device spans multiple raw devices / partitions | `SEASTORE_DEVICE: multi-device fcm will not work properly` | Redeploy the OSD with a 1:1 device mapping. Not recoverable in place. |
| F10 <a name="fail-f10"></a>| Capacity poll stalls (device hang) | The poll has a timeout; stale figures are flagged; stall detector does **not** fire because the poll is off-reactor. `SEASTORE_DEVICE: FCM query timed out`. | Investigate the drive; the OSD continues on stale-then-logical figures. |

### Command Line Interface (CLI)

**No new CLI commands or subcommands are introduced.** The feature is surfaced entirely
through existing commands, with new fields and new configuration options.

Existing commands whose *output* changes on FCM-backed Crimson OSDs:

| Command | Change |
|---|---|
| `ceph osd df` | `SIZE`, `AVAIL`, `RAW USE`, `%USE` reflect physical NAND instead of logical capacity. No format change. |
| `ceph osd metadata <id>` | New keys (see below). |
| `ceph tell osd.<id> dump_metrics` | New `seastore_extblkdev` and `seastore_discard` metric groups (see below). |
| `ceph health detail` | New `SEASTORE_DEVICE` warning class. |

**New OSD metadata keys** (emitted by `OSD::_send_boot()`, `crimson/osd/osd.cc`):

| Key | Format | Condition |
|---|---|---|
| `seastore_fcm` | `true`, or `fake` for the simulator | Plugin active |
| `seastore_fcm_device_physical_size` | decimal bytes | FCM provider active |
| `seastore_fcm_device_logical_size` | decimal bytes | FCM provider active |
| `seastore_fcm_partition_physical_size` | decimal bytes | FCM provider active |
| `seastore_fcm_partition_logical_size` | decimal bytes | FCM provider active |

Names deliberately mirror the Classic `bluestore_bdev_fcm_*` keys with a `seastore_`
prefix, so that tooling can find either.

**New metrics.** Crimson's objectstore instrumentation is Seastar metrics, not
`PerfCounters`, so these are exported under the metric groups
`seastore_extblkdev` and `seastore_discard` and read with
`ceph tell osd.N dump_metrics` (not `perfcounters_dump`, and not Classic's
`perf dump` — a support trip-hazard worth calling out in the DST material).
Each carries a `device` label. The names mirror Classic's `extblkdev` logger
field-for-field so existing scrapers need only a prefix change:

| Counter | Unit | Description |
|---|---|---|
| `fcm` | none | Provider-name marker (value irrelevant, as in Classic) |
| `dev_phy_size` | bytes | Device physical (NAND) size |
| `dev_log_size` | bytes | Device logical size |
| `dev_phy_util` | bytes | Device physical utilisation |
| `dev_log_util` | bytes | Device logical utilisation |
| `part_phy_size` | bytes | Partition physical size (apportioned) |
| `part_log_size` | bytes | Partition logical size |
| `part_phy_avail` | bytes | Partition physical available |
| `part_log_avail` | bytes | Partition logical available |
| `dev_dedup_nas` | none (16 kB DSS units) | Active deduplicated slots |
| `dev_dedup_nml` | none (16 kB DSS units) | LBAs mapped to slots |
| `dev_dedup_nlo` | none (counter) | LBAs overwritten (monotonic) |
| `dev_dedup_spu` | bytes | NAND bytes used by the dedup engine |
| `query_errors` | counter | Failed log-page queries |
| `query_stale_seconds` | none | Age of the newest successful query |

Plus metric group `seastore_discard`:

| Counter | Unit | Description |
|---|---|---|
| `discard_ops` | counter | Discard requests issued |
| `discard_bytes` | bytes (counter) | Bytes discarded |
| `discard_errors` | counter | Discard failures |
| `discard_backlog_bytes` | bytes | Freed but not yet discarded |
| `discard_inflight` | none | Discards currently in flight |
| `discard_latency` | time (avg) | Per-request discard latency |
| `sweep_bytes` | bytes (counter) | Bytes discarded by the reconciliation sweep |

**Python bindings / Dashboard REST API / Dashboard:** No REST API change is required for
MVP — the metrics travel through the existing perf-counter and OSD-metadata channels that
the Dashboard and Prometheus module already consume. A Dashboard story should be raised to
*display* compression/dedup savings; that is a stretch goal, not MVP.

### Cluster Log & Health Checks

**Cluster log events.** All are low-frequency (state transitions only), so no throttling
beyond edge-triggering is needed.

| Event | Type | Meaning / user action |
|---|---|---|
| `osd.N: FCM capability provider active: physical=<x> logical=<y>` | Informational | Logged once at mount. Confirms the provider is working. |
| `osd.N: FCM capability provider recorded at mkfs but not active` | Error | See [F1](#fail-f1). |
| `osd.N: full status failsafe engaged, now <p>% full (physical)` | Error | Already emitted by `OSD::check_full_status()`; the message gains "(physical)" when a provider is active. |
| `osd.N: FCM utilization log unreadable, falling back to logical capacity` | Error | Edge-triggered. See [F3](#fail-f3). |
| `osd.N: device rejected discard, disabling discard for this device` | Warning | Edge-triggered. See [F6](#fail-f6). |
| `osd.N: starting free-space discard reconciliation sweep (<n> bytes)` / `...completed` | Informational | Start/end of the post-unclean-shutdown sweep. Explains a burst of device activity. |

**Health checks** — new class `SEASTORE_DEVICE`, aggregated by the monitor exactly like
`EXTBLKDEV` (see `PGMap.cc:3399`, which already folds `osd_stat_t::os_alerts` into health):

| Check text | Severity | Condition | Resolution |
|---|---|---|---|
| `provider '<p>' not loaded` | WARN | Recorded at mkfs, absent now | [F1](#faill-f1) |
| `provider '<p>' used on mkfs, but now uses provider '<q>'` | WARN | Mismatch | [F2](#fail-f2)|
| `failed accessing FCM utilization log` | WARN | Log-page query failing | [F3](#fail-f3) |
| `discard not enabled - free space will leak` | WARN | Provider active and `seastore_enable_discard=false` | [F5](#fail-f4) |
| `device does not support discard` | WARN | `EOPNOTSUPP` from the device | [F6](#fail-f6) |
| `discard backlog exceeds limit` | WARN | Backlog over bound for > 5 min | [F7](#fail-f7) |
| `multi-device fcm will not work properly` | WARN | >1 raw device behind the SeaStore device | [F9](#fail-f9) |

Wording is kept identical to Classic's `EXTBLKDEV` texts wherever the condition is the
same, so that existing runbooks and support knowledge transfer directly.

### Other API Interfaces

<a name="other-interfaces"></a>
- **RADOS:** No protocol change. Client-visible behaviour changes only in that a pool on an
  FCM-backed Crimson OSD becomes full at the correct (physical) point. Writes to a full
  pool are refused through the existing mechanism; `CEPH_OSD_FLAG_FULL_TRY` continues to
  override as today.
- **RBD / NFS / SMB / S3:** No change.
- **REST API:** No change for MVP.
- **Wire messages:** No new or changed message types. `osd_stat_t::os_alerts` is an
  existing, already-encoded field that Crimson simply begins to populate — no encoding
  change, no feature bit.
- **Performance statistics for Grafana:** The new perf counters are exported through the
  existing Prometheus mgr module path. A Grafana panel for FCM compression/dedup savings
  is a stretch goal; raise a story for the Dashboard squad.


---

## 3. Design

### External Changes / Interfaces

Beyond [§2](#solution-2-physical-capacity), one on-disk change: the SeaStore device superblock
(`device_superblock_t`, `crimson/os/seastore/device.h:166`) gains two fields —
the recorded capability-provider name and a clean-shutdown flag. See [*Upgrade &
Backwards Compatibility*](#upgrade) for the compatibility argument.

### Detailed Design

#### 3.1 How Classic OSD does it today

Establishing the baseline precisely matters, because the design below is justified largely
by "parity with the behaviour operators already depend on".

```mermaid
flowchart TB
    subgraph CLASSIC["Classic OSD process (threaded)"]
        OSD["OSD<br/>tick → osd_stat"]
        BS["BlueStore"]
        ALLOC["Allocator<br/>(free list)"]
        KD["KernelDevice"]
        DT["Discard threads<br/>(bdev_async_discard_threads)"]
        REG["CephContext::<br/>PluginRegistry"]
        PLG["libceph_ebd_fcm.so<br/>ExtBlkDevFcm"]
    end

    DEV[("FCM /dev/nvmeXn1")]
    MON["Monitor"]

    REG -. "dlopen at<br/>_open_bdev()" .-> PLG
    KD -->|"detect_ebd()"| PLG
    PLG -->|"ioctl NVME_ADMIN<br/>Get Log Page 0xCA / 0xE0"| DEV
    PLG -->|"get_state() → ExtBlkDevState<br/>{log_total, log_avail,<br/> phy_total, phy_avail}"| KD
    KD -->|"get_ebd_state()"| BS
    BS -->|"_get_statfs_overall():<br/>total = phy_total<br/>avail = min(alloc_free, phy_avail)"| OSD
    OSD -->|"MOSDPGStats / MOSDFull"| MON
    MON -->|"pool FLAG_FULL"| OSD

    BS -->|"_txc_release_alloc():<br/>try_discard(txc->released)"| KD
    KD --> DT
    DT -->|"BLKDISCARD ioctl"| DEV
    DT -->|"discard_cb →<br/>alloc->release()"| ALLOC

    PLG -->|"collect_alerts()"| KD
    KD -->|"_log_alerts()"| BS
    BS -->|"statfs(alerts) →<br/>osd_stat.os_alerts"| OSD
    OSD -->|"HEALTH_WARN EXTBLKDEV"| MON

    PLG -->|"collect_metadata()<br/>bluestore_bdev_fcm_*"| OSD
```

Three mechanisms are worth naming explicitly, because each needs a Crimson counterpart.

**(a) Capacity substitution.** `BlueStore::_get_statfs_overall()` (`BlueStore.cc:8789`):

```c++
ExtBlkDevState ebd_state;
if (bdev->get_ebd_state(ebd_state) == 0) {
  buf->total     += ebd_state.get_physical_total();
  bfree           = min(bfree, ebd_state.get_physical_avail());
  buf->allocated  = physical_total - physical_avail;
} else {
  buf->total     += bdev->get_size();
}
```

The allocator's own free count is *not* discarded — the OSD is limited by whichever of the
logical allocator and the physical NAND is more constrained. That `min()` is the whole
safety property, and it is cheap.

**(b) Apportionment.** `ExtBlkDevFcm::get_fcm_utilization_core()` computes
`frac = partition_logical_size / Σ device_logical_size` and scales every device-level
figure by it, so that two OSDs on one drive do not each claim the full NAND. (The
documentation warns this still over-counts availability for *partitioned* FCMs, which is
why multi-volume is warned about rather than supported.)

**(c) Discard ordering.** `BlueStore::_txc_release_alloc()` (`BlueStore.cc:11572`) is the
critical ordering:

```mermaid
sequenceDiagram
    participant TXC as TransContext
    participant BS as BlueStore
    participant KD as KernelDevice
    participant DT as Discard thread
    participant A as Allocator
    participant DEV as Device

    TXC->>BS: _txc_release_alloc(txc)
    Note over BS: txc->released is already durable<br/>in RocksDB (deferred/kv committed)
    BS->>KD: try_discard(txc->released)
    alt queued successfully
        KD-->>BS: true  (allocator NOT yet updated)
        KD->>DT: enqueue
        DT->>DEV: BLKDISCARD
        DEV-->>DT: done
        DT->>A: discard_cb → alloc->release()
    else discard disabled / queue full
        KD-->>BS: false
        BS->>A: alloc->release()  (immediate)
    end
```

The extent is only returned to the allocator *after* the discard completes. This makes it
impossible for a region to be reallocated and rewritten while a discard against it is still
in flight. On umount, `_close_bdev()` (`BlueStore.cc:4675`) drains the discard queue *before*
persisting the allocator, and on fast shutdown it folds the still-queued discards back into
the allocator first. Anything missed is re-derivable because BlueStore persists its free
list. **This is the property SeaStore must reproduce by a different route, because SeaStore
does not persist a free list.**

#### 3.2 Target architecture in Crimson / SeaStore

```mermaid
flowchart TB
    subgraph CRIM["Crimson OSD process (Seastar)"]
        subgraph R0["reactor / shard 0 .. N"]
            OSDC["OSD<br/>check_full_status()"]
            SS["SeaStore::Shard"]
            EPM["ExtentPlacementManager"]
            CLN["RBMCleaner / SegmentCleaner"]
            RBM["BlockRBManager /<br/>BlockSegmentManager"]
            DRV["BlockIODriver<br/>(+ discard)"]
            DQ["DiscardQueue<br/>(per device, per shard)"]
            DCP["DeviceCapabilityProvider<br/>(FcmCapabilityProvider)"]
        end
        TP["Seastar syscall<br/>thread pool"]
        HT["FCM helper thread<br/>(CAP_SYS_ADMIN effective)"]
    end

    DEV[("FCM /dev/nvmeXn1<br/>+ /dev/nvmeX")]
    MON["Monitor"]

    DCP -. "poll every<br/>seastore_fcm_query_interval" .-> HT
    HT -->|"ioctl NVME_ADMIN<br/>log 0xCA / 0xE0"| DEV
    HT -. "alien::submit_to" .-> DCP

    DCP -->|"device_capability_state_t<br/>(apportioned per partition)"| CLN
    CLN -->|"get_stat(): min(logical, physical)"| SS
    SS -->|"store_statfs_t"| OSDC
    OSDC -->|"MOSDFull / osd_stat"| MON
    MON -->|"pool FLAG_FULL"| OSDC

    EPM -->|"retire extent"| CLN
    CLN -->|"mark_space_free() /<br/>release(segment)"| DQ
    DQ -->|"discard(off,len)"| DRV
    DRV --> TP
    TP -->|"ioctl BLKDISCARD"| DEV
    DQ -->|"on completion:<br/>allocator free"| RBM

    DCP -->|"perf counters,<br/>metadata, alerts"| OSDC
```

The four components, and what each is responsible for:

| Component | Responsibility |
|---|---|
| `DeviceCapabilityProvider` (new, `crimson/os/seastore/device_capability.h`) | Abstract: "tell me this device's real logical/physical size and utilisation, its metadata, and any alerts". One implementation per hardware family. Owns its own polling cadence and caching. |
| `FcmCapabilityProvider` (new) | FCM implementation. Detects PCI vendor `0x1014`/device `0x0634`, queries NVMe log pages `0xCA` and `0xE0` off-reactor, apportions device figures to this partition. |
| `fcm_log_page.h` (new, shared) | Pure, dependency-free decoding of the two log pages: command construction, field offsets, unit conversions. Included by **both** `ExtBlkDevPluginFcm.cc` and `FcmCapabilityProvider` so Classic and Crimson cannot drift. |
| `DiscardQueue` (new, `crimson/os/seastore/discard_queue.h`) | Per-device, per-shard. Accepts free ranges, coalesces them, chunks them, bounds concurrency, issues them via `BlockIODriver::discard()`, and invokes a completion callback that performs the actual allocator release. Owns the backlog bound and its perf counters. |

Design patterns in play: *Strategy* for the provider (same shape as the existing
`BlockIODriver` transport selection, `block_io_driver.h:101`); *Bridge* between SeaStore's
space-reclaim events and the transport-specific discard primitive; *Observer* for the
cached capability state that several consumers read.

#### 3.3 Reading FCM state without stalling a reactor

This is the first thing Crimson forces us to solve differently. The Classic plugin does a
blocking `ioctl(NVME_IOCTL_ADMIN_CMD)` and juggles `CAP_SYS_ADMIN` in the thread's effective
set around it. Neither is acceptable on a Seastar reactor thread: a blocking syscall stalls
every fiber on that shard.

Two viable mechanisms exist in-tree:

1. `seastar::file::ioctl()` (`seastar/src/core/file.cc:322`) submits to the reactor's
   syscall thread pool and returns a `future<int>` — already used by the ZBD segment
   manager for `BLKZONE*` ioctls (`segment_manager/zbd.cc:192`).
2. A dedicated helper thread owned by the provider, with results returned via
   `seastar::alien::submit_to()` (the pattern used in `crimson/common/buffer_seastar.cc`).

**We choose (2) for the capability poll and (1) for discard.** The reason is capabilities:
Linux capability sets are *per-thread*, copied at `clone()` time. Running `ceph-osd` with
`setcap cap_sys_admin=p` + `--set-keepcaps=true` leaves every thread with the capability
*permitted* but not *effective*. Option (1) would require raising the effective bit inside
an arbitrary, shared thread-pool worker for the duration of the ioctl — racy and
hard to reason about, since other work shares those threads. A dedicated thread raises
`CAP_SYS_ADMIN` into its own effective set exactly once at mount and never lowers it; no
other thread in the process ever has the capability effective. That is both simpler and
strictly less privileged than Classic, which raises and lowers it on whichever thread
happens to call `get_state()`.

Discard needs no elevated capability (`BLKDISCARD` on an opened block device requires only
write access), so it uses the plain `seastar::file::ioctl()` path.

```mermaid
sequenceDiagram
    participant SH as SeaStore shard (reactor)
    participant P as FcmCapabilityProvider
    participant HT as FCM helper thread
    participant DEV as /dev/nvmeX

    Note over P,HT: at mount: open device, spawn thread, cap_set_proc(CAP_SYS_ADMIN, EFFECTIVE) once

    loop every seastore_fcm_query_interval (default 15s)
        HT->>DEV: ioctl(NVME_IOCTL_ADMIN_CMD, log 0xCA)
        DEV-->>HT: {phy_size, phy_util, log_size, log_util}
        HT->>DEV: ioctl(NVME_IOCTL_ADMIN_CMD, log 0xE0)  [best effort]
        DEV-->>HT: {NAS, NML, NLO, SPU}
        HT-->>P: alien\:\:submit_to(owner_shard, update(state))
        P->>P: apportion by partition fraction → stamp last_success
    end

    SH->>P: get_state()   (never blocks)
    P-->>SH: cached device_capability_state_t + staleness
```

Consumers never block. If the poll has not succeeded for `seastore_extblkdev_stale_timeout`
(default 120 s), `get_state()` reports the state as *stale*; SeaStore then falls back to
logical capacity and raises alert [F3](#fail-f3). Falling back to logical is the conservative choice in
one direction and the dangerous one in the other — we fall back rather than freeze because
a frozen-stale figure that happens to say "plenty of room" is worse than a visibly wrong
figure accompanied by a health error. This is an explicit trade-off and is called out in the
operator documentation.

**Why the poll interval is safe.** The FCM's physical utilisation can only move at the rate
the OSD writes to it (plus background GC inside the drive, which only frees). The worst case
is therefore bounded by `write_bandwidth × query_interval`: at 15 s and a 5 GB/s drive, under
75 GB of unobserved physical consumption — well inside the failsafe headroom reserved in
[§3.5](#read_delete-r3) on any sensibly-sized FCM. The interval is configurable for extreme cases.

#### 3.4 Physical capacity in `store_statfs_t`, and the apportionment argument

SeaStore's statfs today comes from the cleaner (`async_cleaner.h:1465`, `:1862`) and reflects
only logical allocator accounting. We add the same `min()` substitution BlueStore performs:

```c++
store_statfs_t RBMCleaner::get_stat() const {
  store_statfs_t st = <existing logical accounting>;
  if (auto cap = capability->get_state(); cap && !cap->is_stale()) {
    st.total     = cap->partition_physical_total;
    st.available = std::min(st.available, cap->partition_physical_avail);
    st.allocated = cap->partition_physical_total - cap->partition_physical_avail;
  }
  return st;
}
```

The identical change is made in `SegmentCleaner::get_stat()`.

**The apportionment problem is sharper in Crimson than in Classic.** `SeaStore::stat()`
(`seastore.cc:1143`) performs a `map_reduce` over `shard_stores`, and within each shard over
`mshard_stores`, summing `store_statfs_t` values. If every partition reported the device's
physical capacity, the OSD's reported size would be *P × physical*, where *P* is the number
of SeaStore partitions. On a 16-shard OSD that is a 16× overstatement — catastrophically
worse than reporting logical capacity.

Each partition therefore reports only its share. SeaStore knows its own layout exactly:
`device_superblock_t::shard_infos[i].size` (`device.h:137`) gives each partition's usable
byte count. So:

```
frac_i = shard_info[i].size / Σ_j shard_info[j].size (1<=j<=P)
partition_physical_total_i = device_physical_total × frac_i
partition_physical_avail_i = device_physical_avail × frac_i
```

**Why this is correct.** Three properties:

1. *No double counting.* $`\sum_{i=1}^{P} frac_i = 1`$ by construction, so summing the partitions'
   reported totals yields exactly the device total — which is what `SeaStore::stat()` needs.
2. *Fairness matches reality.* The partitions are equal-sized slices of one LBA space, and
   the drive compresses uniformly across that space, so a partition's expected share of NAND
   is proportional to its share of LBA space. Deviation is possible if one partition holds
   far more compressible data than another; the effect is bounded and self-correcting
   (a partition that compresses better simply consumes less of the shared NAND, and the
   device-level figure, which is what the `min()` ultimately gates on, is still right).
3. *Conservative under skew.* Because each partition gates on `min(logical_avail,
   physical_avail × frac)`, a partition whose data compresses badly hits its physical limit
   first and stops writing. That is the desired direction of error: it triggers protection
   early, never late.

This is the same reasoning the Classic plugin uses for partitions
(`frac = partition_logical_size / Σ device_logical_size`), applied to SeaStore's shard
layout. With multiple data devices per SeaStore instance, the device figures are summed
first and then apportioned, exactly as the plugin sums over `fcm_devices`.

```mermaid
flowchart LR
    DEVP["Device physical<br/>5.1 TiB total / 2.9 TiB avail"]
    subgraph APP["Apportionment by shard_infos[i].size"]
      S0["shard 0: frac 0.25<br/>1.28 TiB / 0.73 TiB"]
      S1["shard 1: frac 0.25"]
      S2["shard 2: frac 0.25"]
      S3["shard 3: frac 0.25"]
    end
    MIN0["min(logical_avail,<br/>physical_avail)"]
    SUM["SeaStore::stat()<br/>map_reduce sum<br/>= 5.1 TiB / 2.9 TiB ✓"]

    DEVP --> S0 & S1 & S2 & S3
    S0 --> MIN0 --> SUM
    S1 --> SUM
    S2 --> SUM
    S3 --> SUM
```

#### 3.5 Read-and-delete-only: satisfying R3

<a name="read_delete-r3"></a>
No new mechanism is built. The existing chain, all of which is already in the tree, is fed
corrected numbers:

```mermaid
stateDiagram-v2
    [*] --> none
    none --> nearfull: ratio > nearfull_ratio
    nearfull --> backfillfull: ratio > backfillfull_ratio
    backfillfull --> full: ratio > full_ratio
    full --> failsafe: ratio > failsafe_ratio OR any shard is_storage_full()
    failsafe --> full: deletes reduce ratio
    full --> backfillfull: deletes reduce ratio
    backfillfull --> nearfull: deletes reduce ratio
    nearfull --> none: deletes reduce ratio

    note right of nearfull
        HEALTH_WARN nearfull osd(s)
        writes still accepted
    end note
    note right of full
        MOSDFull → mon sets pool FLAG_FULL
        clients blocked from writing
    end note
    note right of failsafe
        OpsExecuter::do_execute_op() returns
        EAGAIN for allocating ops only.
        DELETE / TRUNCATE / ZERO / omap-rm
        are NOT in op_may_allocate() —
        they proceed. This is R3.
    end note
```

With `ratio = store_statfs_t.get_used_raw() / store_statfs_t.total` now computed from
physical NAND, `OSD::calc_full_state()` (`crimson/osd/osd.cc:1327`) produces the right state
at the right physical fill level, `send_full_update()` tells the monitor, and the monitor
sets the pool's full flag.

**Why deletes still work — the correctness argument for R3.** Two independent guards:

1. **Op-level.** `op_may_allocate()` (`crimson/osd/ops_executer.cc:33`) enumerates exactly
   `CREATE`, `WRITE`, `WRITEFULL`, `WRITESAME`, `APPEND`, `COPY_FROM2`. Deletion, truncation
   and omap removal are absent, so the failsafe gate in `do_execute_op()` never rejects them.
2. **Capacity-level.** Requirement 3 of `FCM_Crimson_req.md` is the sharp one: SeaStore must
   *write* metadata to delete. So the failsafe must engage while there is still enough
   physical NAND to absorb the deletion transactions. We reserve that headroom explicitly:

```
reserve_bytes = max(seastore_fcm_delete_reserve_min,          # default 8 GiB
                    seastore_fcm_delete_reserve_ratio × total) # default 0.02
effective_physical_avail = max(0, raw_physical_avail - reserve_bytes)
```

The reserve is subtracted *before* `store_statfs_t.available` is published, so every
downstream consumer — the ratios, the monitor, the per-shard `is_storage_full()` failsafe —
sees a device that is "full" while the real drive still holds the reserve. The reserve is
then available to the deletion path, which is the only path still permitted to allocate.

Sizing the reserve: a SeaStore deletion transaction writes a journal record plus the dirty
LBA/backref tree extents it touches. The default 2%-or-8-GiB floor is roughly three orders
of magnitude above the worst-case single-transaction footprint and gives room for the GC
activity that deletion triggers. **This default must be validated empirically by the M2
spike and the fill-to-exhaustion test** — the number is a starting point, not a derivation,
and it is the single most important tunable in this design.

An important subtlety: the reserve must be expressed in *physical* bytes but consumed by
*logical* writes, and the compression ratio of SeaStore's own metadata is unknown. We size
the reserve conservatively by assuming metadata compresses at 1:1 — i.e. the worst case.

#### 3.6 Discard in SeaStore

SeaStore frees physical space at exactly two places, and both are already clean interfaces:

| Backend | Free point | Granularity |
|---|---|---|
| Random block (default; `seastore_data_backend_type = RANDOM_BLOCK`) | `RBMCleaner::mark_space_free()` (`async_cleaner.cc:2000`) | Arbitrary extents |
| Segmented | `BlockSegmentManager::release()` (`segment_manager/block.cc:529`) | Whole segments (`seastore_segment_size`, default 64 MiB) |

A `discard()` method is added to `BlockIODriver` alongside the existing read/write
primitives:

```cpp
// block_io_driver.h
using discard_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::operation_not_supported>;
virtual discard_ertr::future<> discard(uint64_t offset, uint64_t length) = 0;
virtual bool is_discard_supported() const = 0;
```

The kernel driver implements it as `file::ioctl(BLKDISCARD, range)`, matching what
`KernelDevice::_discard()` does via `BlkDev::discard()`. We deliberately do **not** use
`seastar::file::discard()`, which is `fallocate(FALLOC_FL_PUNCH_HOLE|FALLOC_FL_KEEP_SIZE)`
(`seastar/src/core/file.cc:368`): on a raw block device that maps to write-zeroes-with-unmap
and returns `EOPNOTSUPP` on many drives, whereas `BLKDISCARD` is the primitive BlueStore has
field experience with. When SeaStore is backed by a *file* rather than a block device (the
vstart/test configuration), `fallocate` punch-hole is the correct primitive and is selected
by inspecting the opened file's mode — this also makes the whole path testable in CI without
a block device. The SPDK driver returns `operation_not_supported` for MVP.

**Steady-state ordering (RBM).** We reproduce BlueStore's invariant: *an extent is not
reusable until its discard has completed.*

```mermaid
sequenceDiagram
    participant TM as TransactionManager
    participant CL as RBMCleaner
    participant DQ as DiscardQueue
    participant DRV as BlockIODriver
    participant AL as AvlAllocator
    participant DEV as Device

    Note over TM: transaction committed (extent retirement is DURABLE in the journal)
    TM->>CL: mark_space_free(paddr, len)
    CL->>CL: stats.used_bytes -= len
    alt discard enabled and backlog within bound
        CL->>DQ: enqueue(paddr, len)
        Note over DQ: coalesce adjacent ranges (extent NOT yet in allocator)
        DQ->>DRV: discard(off, chunk)   [≤ seastore_discard_max_length]
        DRV->>DEV: ioctl(BLKDISCARD)
        DEV-->>DRV: ok
        DRV-->>DQ: ok
        DQ->>AL: free(paddr, len)
        DQ->>CL: maybe_wake_blocked_io()
    else discard disabled / unsupported / backlog full
        CL->>AL: free(paddr, len)   (immediate, as today)
        Note over CL: region left undiscarded (reconciliation sweep will catch it)
    end
```

**Why this is safe.** The region is unreachable from any live metadata the moment
`mark_space_free()` is called — that call happens after the transaction retiring the extent
is durable. The region is not in the allocator until the discard completes, so no concurrent
transaction can allocate it. Therefore a `BLKDISCARD` in flight can never overlap a live or
newly-allocated extent. This is precisely BlueStore's argument, transplanted: BlueStore
holds the extent out of `alloc` between `try_discard()` and `discard_cb`; SeaStore holds it
out of `AvlAllocator` between `enqueue()` and completion.

**Backpressure.** Holding extents out of the allocator consumes free space, so an unbounded
backlog is itself a capacity risk. `seastore_discard_max_backlog_bytes` (default 1 GiB)
bounds it; past the bound the queue degrades to immediate release without discard and bumps
`discard_backlog_bytes`, raising alert [F7](#fail-f7). Correctness is preserved because the
reconciliation sweep ([§3.7](#crash-safe-reconciliation)) is the backstop. This mirrors
`bdev_async_discard_max_pending` in Classic.

**Segmented backend.** Simpler, and strictly better placed:

```mermaid
sequenceDiagram
    participant SC as SegmentCleaner
    participant SM as BlockSegmentManager
    participant DQ as DiscardQueue
    participant DEV as Device

    SC->>SM: release(segment_id)
    SM->>SM: tracker->set(s_id, EMPTY)
    SM->>DEV: tracker->write_out()   [DURABLE: segment is EMPTY]
    SM->>DQ: enqueue(segment_offset, segment_size)
    Note over SM: release() completes here → segment is reusable immediately
    DQ->>DEV: ioctl(BLKDISCARD) × chunks
```

Here the segment *state tracker is persisted* before the discard is issued
(`block.cc:548-553`). That gives crash safety for free: after any restart, every segment
marked `EMPTY` in the tracker is known to contain nothing live, so re-discarding it is
always safe and always sufficient. We therefore do **not** hold the segment out of the
allocator — a 64 MiB segment is too large to stall on — and rely entirely on the mount-time
sweep for the crash case. Discarding an already-discarded range is a no-op on the device.

#### 3.7 Crash-safe reconciliation — the new part

<a name="crash-safe-reconciliation"></a>
This is the requirement (R4) with no Classic analogue, because BlueStore persists a free
list and SeaStore does not: SeaStore's `AvlAllocator` is rebuilt at mount by replaying
backref/LBA metadata (`RBMCleaner::mount()`, `async_cleaner.cc:2102`, which opens the RBMs
and lets `mark_space_used()` repopulate during cache replay).

That property, which first looks like a problem, is actually the solution: **after mount,
SeaStore knows the exact set of free regions, derived from authoritative metadata.** Any
region that is free is, by definition, not referenced by anything live, and is therefore
safe to discard. So the crash case does not need a persisted intent log at all.

The state of any physical region, from the discard subsystem's point of view:

```mermaid
stateDiagram-v2
    [*] --> Free: mkfs / sweep
    Free --> Allocated: allocator hands it out
    Allocated --> Retired: transaction retiring the extent is durable
    Retired --> PendingDiscard: DiscardQueue_enqueue()
    PendingDiscard --> Free: BLKDISCARD completes → allocator free
    Retired --> FreeUndiscarded: backlog full / discard disabled / unsupported
    FreeUndiscarded --> Free: reconciliation sweep discards it
    PendingDiscard --> FreeUndiscarded: crash (queue lost)

    note right of Retired
        Unreachable from live metadata.
        Not in the allocator.
        Safe to discard from here on.
    end note
    note right of FreeUndiscarded
        Correct but wasteful: NAND still held.
        Never incorrect — only a capacity leak,
        and always bounded by the next sweep.
    end note
```

The invariant that makes this safe, stated plainly:

> **A region is enqueued for discard only after the metadata retiring it is durable, and is
> returned to the allocator only after the discard completes or is abandoned. Therefore no
> region is ever simultaneously discardable and reachable.**

A crash can only move a region from `PendingDiscard` to `FreeUndiscarded` — that is, it can
only lose *work*, never *correctness*.

**The sweep.** `device_superblock_t` gains `clean_unmount` (and the recorded provider name).
It is cleared on mount and set on a clean unmount *after* the discard queue has drained — the
direct analogue of `BlueStore::_close_bdev()` draining before persisting the allocator
(`BlueStore.cc:4675-4697`).

```mermaid
sequenceDiagram
    participant M as SeaStore::mount()
    participant SB as device_superblock_t
    participant CL as Cleaner (allocator rebuilt)
    participant SW as ReconciliationSweep
    participant DEV as Device

    M->>SB: read
    M->>CL: mount() → replay metadata → allocator populated
    alt sb.clean_unmount == false  (crash, or first mount after upgrade)
        M->>SW: start background sweep
        loop over free extents from the allocator, rate-limited
            SW->>DEV: ioctl(BLKDISCARD, extent chunk)
        end
        SW->>M: done (log + clog event)
    else clean_unmount == true
        Note over M: skip sweep — nothing can be undiscarded
    end
    M->>SB: (clean_unmount = false) write
    Note over M: ... OSD runs ...
    M->>M: umount: drain DiscardQueue
    M->>SB: (clean_unmount = true) write
```

For the segmented backend the sweep iterates segments in state `EMPTY` instead of allocator
extents — cheaper and exactly equivalent.

**Cost of the sweep.** Bounded by the amount of free space, which on a nearly-full OSD (the
case where it matters) is small, and on a nearly-empty OSD is large but harmless. It runs in
the background at `seastore_discard_sweep_bytes_per_second` (default 256 MiB/s), does not
block mount, and does not block I/O. Crucially, the sweep is also the mechanism that makes
the `FreeUndiscarded` degradation paths (backlog overflow, transient `EOPNOTSUPP`) eventually
self-correcting — which is why we are comfortable degrading to immediate release under
pressure. A periodic sweep (`seastore_discard_sweep_interval`, default 24 h, 0 to disable)
closes the loop for long-lived OSDs that never restart.

**mkfs.** With `seastore_discard_on_mkfs = true` (default `true` when a capability provider
is active, matching the Umbrella+ BlueStore behaviour), SeaStore discards the whole device
at mkfs, addressing the "Redeploy and discard" problem documented for Classic.

#### 3.8 Observability, and closing the `os_alerts` gap

Crimson currently never populates `osd_stat_t::os_alerts`, so the entire health-warning
channel is missing. The monitor side already works (`PGMap.cc:3399` folds `os_alerts` into
health output), so only the Crimson half is needed:

1. `FuturizedStore::Shard` gains `collect_alerts(osd_alert_list_t&)`, defaulting to a no-op.
2. `SeaStore::Shard` implements it by delegating to the capability provider and the discard
   queue.
3. `OSD::update_stats()` (`crimson/osd/osd.cc:1294`) collects alerts alongside `stat()` and
   passes them into `update_osd_stat()`, which sets `osd_stat.os_alerts`.

This is a small, self-contained change that benefits any future Crimson health reporting,
not just FCM. The alert class string is `SEASTORE_DEVICE`.

Perf counters are registered with `crimson::common::local_perf_coll()` and surface through
the existing `perfcounters_dump` asok hook (`crimson/admin/osd_admin.cc:363`).
Note the command name differs from Classic (`perfcounters_dump` vs `perf dump`); the
documentation must say so, and the DST material must call it out, because it is a common
support trip-hazard.

OSD metadata is added in `OSD::_send_boot()` (`crimson/osd/osd.cc:794`), which already
assembles `m->metadata`.

#### 3.9 Debugging when it goes wrong

<a name="debugging"></a>
| Symptom | First thing to look at |
|---|---|
| OSD read-only unexpectedly | `dump_metrics seastore_extblkdev` → compare `part_phy_avail` against `part_log_avail`. If physical is the binding constraint, the feature is working as designed. |
| Capacity figures look wrong | `query_errors` and `query_stale_seconds`. Non-zero/large means the provider is not reading the drive — check capabilities. |
| Space not being reclaimed | `dump_metrics seastore_discard` → `discard_backlog_bytes`, `discard_errors`, `discard_ops`. Zero `discard_ops` with the provider active means discard is disabled or unsupported. |
| OSD size is N× too large | Apportionment bug — compare `part_phy_size × num_partitions` against `dev_phy_size`. |
| Long device activity after restart | Expected: the reconciliation sweep. `sweep_bytes` and the clog events confirm it. |

Debug logging goes under the existing `seastore_device`/`seastore_cleaner` subsystems.
A new asok command is *not* added; everything above is reachable through existing hooks,
which keeps the support surface small.

must-gather / `ceph-crash` additions: the `seastore_extblkdev` and
`seastore_discard` metric dumps, and the device superblock contents (provider name,
`clean_unmount`).

#### 3.10 Security

- **Privilege.** `CAP_SYS_ADMIN` is required for NVMe admin passthrough. The design confines
  it to a single dedicated thread that raises it into its own effective set at mount; the
  reactor threads and the syscall thread pool never have it effective. This is a reduction
  in exposure relative to Classic. No new setuid binary, no new daemon.
- **Data exposure.** The log pages return only capacity counters — no user data, no keys, no
  identifiers. Nothing sensitive is logged.
- **Destructive primitive.** `BLKDISCARD` destroys data. The ordering invariant in [§3.7](#crash-safe-reconciliation) is
  the control; it is enforced structurally (a region reaches the queue only from the
  `Retired` state) rather than by convention. A debug option
  (`seastore_discard_validate_free`, default off) cross-checks each range against the
  allocator before issuing, for use in test and in field escalations.
- **Denial of service.** A malicious or broken device could hang the ioctl. The poll runs
  off-reactor with a timeout, so it degrades to stale data rather than hanging the OSD.
- **Cryptography.** None introduced or changed.

#### 3.11 System resource considerations

- **Memory (persistent).** Two small fields added to `device_superblock_t`: a short string
  and a bool. Negligible.
- **Memory (runtime).** One `FcmCapabilityProvider` per device per partition: a few hundred
  bytes of cached counters. The `DiscardQueue` holds an `interval_set` of pending ranges,
  hard-bounded by `seastore_discard_max_backlog_bytes` (1 GiB of *described* space, not of
  memory); coalescing keeps the interval count small. Worst case a few MiB per device.
- **Scalability.** Everything is per-device and per-partition; nothing scales with object,
  PG or pool count. The sweep scales with free space, not with object count.
- **CPU.** The poll is two ioctls per device per 15 s — immeasurable. Discard costs one
  thread-pool round trip per chunk; at the default 2 GiB chunk the rate is bounded by the
  device, not the host. The coalescing in `DiscardQueue` is O(log n) per insert.
- **I/O.** Discard traffic is proportional to freed space, i.e. proportional to overwrite
  rate. This is new device traffic that did not exist before and is the main thing the M2
  spike must quantify.

#### 3.12 Considerations for the Device native allocation block size

For Industry Standard NVMe drives, the I/O block allocation size is 4 KB.
However, External Block Devices like FCMs use internally a larger 16 KB block
size (even though their interface supports a 512-byte block size). The FCM will
always read/write the whole 16 KB block, if a write is issued for less than a
whole 16 KB block then the FCM has to perform a read-modify-write to make the
update. This is very convenient for Crimson/SeaStore: according to the 
[documentation](https://docs.ceph.com/en/reef/dev/seastore) SeaStore does not issue
random 4 KB overwrites directly to the NVMe namespace. Instead, it packs small
records, deltas, and 4 KB extents into large sequential log segments (typically
≥256 MB) in memory and flushes them sequentially to the drive. Because writes
are already coalesced into large sequential streams, the FCM receives large,
compression-friendly payloads even when SeaStore's logical block_size is 4 KB.

### Upgrade & Backwards Compatibility
<a name="upgrade"></a>
- **Messages & wire APIs:** Unchanged. `osd_stat_t::os_alerts` is an existing encoded field;
  Crimson begins populating it, which requires no feature bit — monitors of any supported
  version already decode and aggregate it.
- **Daemon dependencies:** None. The feature is entirely local to the OSD plus the monitor's
  pre-existing full-ratio and health-aggregation logic. No mon flag, no feature bit.
- **On-disk metadata:** `device_superblock_t` (`device.h:166`) is DENC-encoded with
  `DENC_START(1, 1, p)`. Two fields are appended and the struct version is bumped to
  `DENC_START(2, 1, p)` with the new fields read conditionally on `struct_v >= 2`. The
  compat version stays at 1, so **older code reads a v2 superblock successfully, ignoring
  the new fields** — which is correct, because old code neither discards nor records a
  provider. New code reading a v1 superblock defaults `capability_provider` to empty and
  `clean_unmount` to **false**, which conservatively triggers one reconciliation sweep on the
  first mount after upgrade. That is the desired behaviour: an OSD upgraded onto this code
  has, by definition, never discarded anything.
- **SeaStore is experimental and has no on-disk format guarantee across releases**, so this
  is a stronger compatibility position than strictly required. There is no corpus entry for
  `device_superblock_t`; if one is added later the change must follow `doc/dev/encoding.rst`.
- **Downgrade:** Supported. A v2 superblock read by older code is handled as above. The only
  loss is that the `clean_unmount` flag stops being maintained, so the first mount back on
  new code sweeps again — correct, if slightly wasteful.
- **Enabling on an existing OSD:** Setting `seastore_device_capability_providers = fcm` on an
  OSD created without it is allowed and takes effect at the next mount; the provider name is
  recorded then. As in Classic, the CRUSH weight is *not* adjusted automatically and must be
  corrected by the operator — documented, and the reason the Classic doc's "CRUSH weight"
  section must be extended rather than duplicated.

### Limits and Config Settings

**Limits**

| Name | Value | Hard/Soft | Notes |
|---|---|---|---|
| FCM devices per SeaStore device | 1 | Soft (warned, not enforced) | >1 raises alert [F9](#fail-f9); availability is double-counted. Same as Classic. |
| Discard backlog | `seastore_discard_max_backlog_bytes`, default 1 GiB | Hard | Past it, space is released without discard; the sweep reclaims later. |
| Capacity staleness before fallback | `seastore_extblkdev_stale_timeout`, default 120 s | Hard | Then falls back to logical capacity + alert [F3](#fail-f3). |
| Delete reserve | 2% of physical, min 8 GiB | Hard | Physical NAND withheld from `available` so deletion can always proceed. **To be validated by test.** |

**Config settings** (all new, in `src/common/options/crimson.yaml.in`, `seastore_` namespace
to match the existing convention)

| Name | Type | Default | Level | Notes |
|---|---|---|---|---|
| `seastore_extblkdev_plugins` | str | *(empty)* | advanced | Space-separated ExtBlkDev plugin names to load, e.g. `fcm_crimson`. Each resolves to `<plugin_dir>/extblkdev/libceph_ebd_<name>.so`. Empty (the default) disables the feature and dlopen()s nothing. Startup-only. Mirrors `osd_extblkdev_plugins`. |
| `seastore_require_extblkdev_plugin` | bool | `true` | advanced | If a provider was recorded at mkfs and is absent now, raise a health warning. Mirrors `bluestore_use_ebd`. |
| `seastore_extblkdev_query_interval` | secs | `15` | advanced | Capacity/dedup poll period. Matches the Classic plugin's hard-coded 15 s. |
| `seastore_extblkdev_stale_timeout` | secs | `120` | advanced | Age after which cached capability state is treated as unusable. |
| `seastore_extblkdev_delete_reserve_ratio` | float | `0.02` | advanced | Fraction of physical capacity withheld so deletes can always proceed (R3). |
| `seastore_extblkdev_delete_reserve_min` | size | `8_G` | advanced | Floor for the above. |
| `seastore_enable_discard` | bool | `false` | advanced | Master switch. Runtime-changeable. Default `false` matches `bdev_enable_discard`; a health warning fires if a provider is active and this is off. |
| `seastore_discard_on_mkfs` | bool | `true` | advanced | Whole-device discard at mkfs. |
| `seastore_discard_max_length` | size | `2_G` | advanced | Max bytes per `BLKDISCARD`. Mirrors `bdev_max_discard_length`. |
| `seastore_discard_max_concurrent` | uint | `4` | advanced | In-flight discards per device per shard. Bounds syscall-thread-pool occupancy. Runtime. |
| `seastore_discard_max_backlog_bytes` | size | `1_G` | advanced | Backlog bound; see Limits. Runtime. |
| `seastore_discard_sweep_bytes_per_second` | size | `256_M` | advanced | Rate limit for the reconciliation sweep. Runtime. |
| `seastore_discard_sweep_interval` | secs | `86400` | advanced | Periodic sweep for long-lived OSDs. `0` disables. |
| `seastore_discard_validate_free` | bool | `false` | dev | Cross-check every range against the allocator before discarding. Test/escalation only; costs CPU. |

No existing setting changes its default. `bdev_enable_discard` and friends remain
BlueStore-only.

### Security & Packaging

**New open-source / 3rd-party components?** No. No new dependencies. The implementation uses
`linux/nvme_ioctl.h` (kernel UAPI, already used by `ExtBlkDevPluginFcm.cc`), `libcap`
(already a dependency of `src/extblkdev`), and Seastar facilities already in use.

**New deliverable / container / package?** No. Everything links into the existing
`crimson-osd` binary. Unlike Classic, no `.so` plugin is produced, so there is nothing new
for the build team to package or install. The shared `fcm_log_page.h` is a header-only
refactor of existing code and changes no installed artefact.

**Cryptographic changes?** None. No keys, passwords or secrets are read, stored, logged or
transmitted.

**Security risk from setting or interface changes?** One item for security review: the OSD
process must hold `CAP_SYS_ADMIN` in its permitted set (or run as root) for the capability
provider to function. This is not new — it is the documented requirement for the Classic FCM
plugin (`doc/rados/bluestore/fcm-plugin.rst`, "FCM permissions") — but the Crimson design
*reduces* the exposure: exactly one dedicated thread ever holds the capability in its
effective set, for the lifetime of the mount, and that thread executes only the two
fixed-opcode log-page reads. No user-controlled input reaches the ioctl. Deployments that do
not set `seastore_extblkdev_plugins` need no capability at all.

### Debug Strategy & Performance Counters

Covered in [§3.9](#debugging). Summary:

- **In-field debugging:** `ceph tell osd.N dump_metrics seastore_extblkdev` and
  `... seastore_discard`; `ceph osd metadata`; `ceph health detail`; OSD log under the
  `seastore_device` subsystem.
- **Debug data collection:** Add both perf-counter dumps and the device superblock contents
  to must-gather. Default log levels are sufficient — all state transitions (provider
  active/failed, discard disabled, sweep start/end, full-state changes) are logged at
  INFO/ERR without raising levels. This is deliberate: the first occurrence in the field must
  be diagnosable without a reproduction.
- **Callhome / telemetry:** Report whether a capability provider is active and which one, and
  the achieved compression ratio (`dev_log_util / dev_phy_util`) bucketed. This gives both
  feature-adoption data and an early signal if real-world compression ratios are far from the
  6:1 the hardware is provisioned for. No capacity absolutes, no identifiers.
- **Performance counters:** Listed in [§2](#other-interfaces). Grafana/Dashboard updates are a stretch goal with a
  separate Dashboard-squad story.


---

## 4. Test/Validation Strategy

### Unit Tests

New `make check` targets under `src/test/crimson/seastore/`, following the existing
`unittest_seastore_*` pattern:

| Target | Covers |
|---|---|
| `unittest_fcm_log_page` | The shared decoder: field offsets, unit conversions (DSS 16 kB → bytes), underflow guards (`util > size`), zero-size rejection. Runs against captured byte buffers — **no hardware, no ioctl**, so it runs everywhere. Also linked into the Classic plugin's tests so both sides share coverage. |
| `unittest_seastore_capability_provider` | Apportionment arithmetic: *N* shards sum to the device total; multi-device summation; staleness transitions; fallback to logical. Uses a mock provider. |
| `unittest_seastore_discard_queue` | Coalescing, chunking to `max_length`, concurrency bound, backlog bound and degradation-to-immediate-release, error propagation, `EOPNOTSUPP` latch-off. |
| `unittest_seastore_discard_ordering` | **The correctness invariant.** Asserts that a range is absent from the allocator for the whole interval between enqueue and completion, under randomised interleavings. |
| `unittest_seastore_reconciliation` | Sweep enumerates exactly the free set; `clean_unmount` suppresses it; v1→v2 superblock upgrade forces one sweep. |
| `unittest_seastore_full_reserve` | The delete reserve is subtracted from `available`; `is_storage_full()` engages with the reserve still intact. |

**The FCM emulator.** The single most important piece of test infrastructure. A
`DeviceCapabilityProvider` implementation that synthesises log-page responses from a
configurable compression ratio and a model of physical consumption, paired with a backing
file (or loop device) that honours `fallocate` punch-hole. It lets the *entire* design —
capacity substitution, apportionment, full-state transitions, discard ordering, the sweep —
be exercised in CI with no FCM hardware. Only the real NVMe ioctl and real drive behaviour
need hardware. Building this is an early, high-priority story, not an afterthought; the
hardware-availability risk is mitigated almost entirely by it.

Key difference between harness and hardware, and how it is managed: the emulator's
compression is deterministic and instantaneous, whereas a real FCM compresses
asynchronously and its reported utilisation lags writes. Tests that depend on timing (the
poll interval, staleness, the reserve) must therefore also run on hardware; they are
explicitly tagged as such.

### CI / Automation

- Extend `src/test/crimson/seastore/` so the new unit targets run under `ninja check` and
  `run-make-check.sh` — the primary gate.
- Extend the existing `qa/suites/crimson-rados/` suites with an FCM-emulator configuration
  (`seastore_extblkdev_plugins = fcm_fake`, `seastore_enable_discard = true`) so
  the full OSD path is exercised nightly against a vstart/teuthology cluster without
  hardware.
- Add a `qa/standalone/crimson/` script covering fill-to-full-and-delete against the
  emulator, reusing `qa/standalone/ceph-helpers.sh`.
- Reuse `qa/tasks/thrashosds.py` with discard enabled to catch ordering bugs under restart
  churn.
- A hardware-gated suite (manually triggered, not in the nightly gate) runs the same tests
  against real FCM drives in the lab. Delivery into the regression suite happens with the
  final merge; the suites land incrementally with each milestone so that CI coverage never
  lags the code.

### Configurations

| Configuration | Purpose |
|---|---|
| vstart, file-backed SeaStore, emulator provider, discard on | Minimum end-to-end coverage; developer loop and CI |
| 3-node teuthology, emulator provider, RANDOM_BLOCK backend | Default backend, cluster-level behaviour |
| 3-node teuthology, emulator provider, SEGMENTED backend | Second free-point (`BlockSegmentManager::release()`) |
| Single node, real FCM, 1 OSD, 1:1 device mapping | The supported production shape; capacity accuracy vs. Classic |
| Single node, real FCM, multi-shard SeaStore | Apportionment correctness — the N× regression this design must not have |
| Single node, real FCM, 2 OSDs on partitions | Negative test: alert F9 fires |
| Real FCM, discard disabled | Negative test: alert F5 fires; leak is demonstrable |
| Non-FCM NVMe, provider configured | Graceful no-op: no provider attaches, OSD behaves exactly as today |

Hardware dependency: at least two FCM drives (one for the 1:1 case, one for the partitioned
negative test), for the duration of M4–M9. **Confirm availability with the lab team at M1**
— flagged in Risks.

### Functional Test Coverage

| Acceptance criterion | Test |
|---|---|
| US-1: `osd df` matches Classic within 2% | Hardware: fill identically-configured Classic and Crimson OSDs, compare |
| US-1: no N× overstatement with N shards | Multi-shard hardware + emulator config; assert `Σ part_phy_size == dev_phy_size` |
| US-1: updates within one reporting interval | Emulator: step the physical figure, assert propagation |
| US-2: nearfull→full→failsafe at physical ratios | Emulator + hardware: write incompressible data, assert each transition and the monitor's pool flag |
| US-2: deletes succeed at refusal point, OSD recovers | `qa/standalone` fill-then-delete-everything; assert all deletes succeed and the OSD returns below nearfull |
| US-2: reads/truncate/omap-rm succeed while full | Op-matrix test against a full OSD |
| US-3: no monotonic leak under 3× overwrite | Hardware: compare device physical utilisation against expected live-set/ratio |
| US-3: `kill -9` leaves nothing undiscarded | Error injection + sweep; compare utilisation before and after |
| US-4: counters and metadata present and correct | Emulator + hardware: scrape and compare against the drive's own reported values |
| US-5: mkfs discard | Hardware: fill, redeploy with `seastore_discard_on_mkfs=true`, assert near-zero utilisation |

Stories US-1 and US-2 cannot be tested end-to-end until M4 is complete (physical statfs);
US-3 needs M5+M6. Coordination: the emulator (delivered before M3) makes each story
independently testable before the hardware configuration exists, which is what keeps the
stories from serialising.

What hardware finds that unit tests will not: real compression-ratio variability and
reporting lag; real `BLKDISCARD` latency and its effect on write p99; firmware quirks in log
page `0xE0`; the actual time the drive takes to return NAND after a discard.

Each trial must record: drive model and firmware level, SeaStore backend and shard count,
compression ratio of the test data, workload mix, Ceph version, and the full
`seastore_extblkdev` metric set at start and end.

### I/O Path Stress & Data Integrity

Error injections, each run with background `rados bench` and `fio`-via-RBD load:

| Injection | On which configuration | What it must prove |
|---|---|---|
| `SIGKILL` the OSD mid-discard | Emulator + hardware, both backends | Sweep reclaims everything; no data loss; OSD remounts |
| `SIGKILL` between retire-commit and enqueue | Emulator (fault point) | Region ends `FreeUndiscarded`, then swept — never lost, never double-allocated |
| Discard returns `EIO` | Emulator | Counted, space still released, OSD survives |
| Discard returns `EOPNOTSUPP` | Emulator | Latched off for the device, alert F6, OSD survives |
| Log-page read fails permanently | Emulator | Fallback to logical, alert F3, OSD survives |
| Log-page read hangs | Emulator | Timeout, stale state, **no reactor stall** (assert via the Seastar stall detector) |
| Backlog saturation | Emulator with an artificially slow discard | Degradation to immediate release; no unbounded memory; sweep reclaims |
| Fill to physical exhaustion with discard disabled | Hardware | OSD goes read-only before the drive hard-fails; deletes still work |

**Data integrity** is verified throughout by `ceph_test_rados` with its built-in content
verification, plus an explicit write-known-pattern / kill / restart / read-back-and-verify
loop. The discard path is the one place in this epic where a bug destroys data, so the
read-back verification runs on every error-injection case, not just a sample.

Workloads to exercise: 4 KiB and 4 MiB objects; 100% write, 70/30, 100% overwrite;
sequential and random; sparse writes and truncates (which produce irregular free ranges —
the hardest case for coalescing); snapshots and clones; highly-compressible, incompressible,
and highly-duplicated data (the last two are what make the FCM's reported ratio move).

Results are tracked in the epic's test-trial record and reviewed at the exit review.

### Upgrade Testing

- **Upgrade sources:** The previous release and the one before it, for Crimson OSDs created
  without a capability provider.
- **Data structures changing:** Only `device_superblock_t` (v1→v2). Test: mount a v1
  superblock with new code, assert the OSD starts, assert `clean_unmount` defaults to false,
  assert exactly one reconciliation sweep runs, assert the superblock is rewritten as v2.
- **Downgrade:** Mount a v2 superblock with old code; assert it starts and ignores the new
  fields. Then re-upgrade and assert a sweep runs.
- **During/after upgrade:** Run I/O throughout, run the full CLI surface after, and run the
  error injections above on the upgraded cluster.
- **Enabling the provider on an existing OSD:** The main operator-visible upgrade path.
  Assert the provider attaches, capacity drops to physical, the health warning about CRUSH
  weight is documented, and no data is lost.
- Since SeaStore carries no cross-release on-disk guarantee today, these tests prove more
  than is strictly required — deliberately, because the discard feature makes a botched
  upgrade destructive rather than merely inconvenient.

### Error Recovery / RAS Testing

For each condition F1–F10 in §2: inject it (config manipulation, capability stripping,
emulator fault injection, or a `dm-flakey`/`dm-error` layer), assert the documented health
warning and log line appear with the documented text, follow the documented recovery action
verbatim, and assert the system returns to a healthy state. The recovery actions in §2 are
treated as a test script, not as prose — if an action cannot be followed mechanically, the
documentation is the defect.

### Performance

Performance-sensitive aspects, with thresholds:

| Aspect | Benchmark | Acceptance threshold |
|---|---|---|
| Capability poll overhead | Steady-state 4 KiB random write, provider on vs. off | p99 write latency delta ≤ 1%; zero reactor stalls above the detector threshold |
| Discard overhead | 100% overwrite, discard on vs. off | p99 write latency delta ≤ 5%; throughput delta ≤ 5% |
| Reconciliation sweep impact | Sweep running concurrently with client I/O | Client p99 delta ≤ 10% while sweeping |
| Mount time | Unclean mount with a large free set | Sweep must not extend mount; mount time delta ≤ 1 s |
| Capacity accuracy | vs. the drive's own `nvme` CLI output | Within 2% |
| Degraded system | One OSD down, backfill in progress, discard on | No additional failures; thresholds above relaxed to 15% |

The Crimson/SeaStore performance team runs these, with an interlock at M9. Tools: `fio`,
`rados bench`, `ceph_test_rados`, Seastar's built-in metrics and stall detector, and the
drive's own counters via `nvme-cli` as the external oracle. The squad needs no new tooling
beyond familiarity with `nvme-cli` log-page dumps.

### Interoperability

- **Operating systems:** RHEL 9 / CentOS Stream 9 (the Crimson build target). Minimum kernel
  version must support `BLKDISCARD` on NVMe and NVMe admin passthrough — effectively any
  supported kernel, but the exact minimum must be stated in the documentation.
- **Hardware:** IBM FlashCore Module, PCI vendor `0x1014` / device `0x0634`. Minimum firmware
  level to be agreed with the FCM firmware team — specifically whether log page `0xE0` is
  present. Test at least two firmware levels, including one without `0xE0`, to prove the
  soft-failure path.
- **Not supported, and tested to fail cleanly:** LVM, device-mapper and MD RAID over FCM;
  multiple partitions per FCM.
- **cephadm / ceph-volume:** Deploying a Crimson OSD on an FCM through the orchestrator,
  including the capability grant.
- **Monitoring stack:** Prometheus mgr module scrape of the new counters; Grafana rendering.

Discuss coverage with the storage-hardware specialist in the test team.

### UI Testing

No GUI changes in MVP, so no GUI test story is strictly required for this epic. However, the
Dashboard already renders OSD capacity and health warnings, and both change on FCM hardware
(capacity becomes physical; a new `SEASTORE_DEVICE` warning class appears). **Raise a story
for the Dashboard squad** to confirm the existing OSD and health views render the new warning
class correctly and that no capacity view assumes logical capacity. If the stretch goal of
displaying compression/dedup savings is taken, it needs its own GUI test coverage.

---

## 5. Maintenance (on Epic closure)

- **Related future epics identified during delivery:**
  - SPDK transport support for FCM (NVMe admin + DSM over SPDK).
  - Automatic CRUSH weight correction when a capability provider is adopted after OSD
    creation (affects Classic equally).
  - Dashboard/Grafana visualisation of hardware compression and deduplication savings.
  - Generalising `DeviceCapabilityProvider` to other thin-provisioned/compressing drives
    (the Crimson counterpart of the VDO plugin).
