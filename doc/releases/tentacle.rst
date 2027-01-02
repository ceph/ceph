========
Tentacle
========

.. meta::
   :description: Release notes for Ceph Tentacle from v20.2.0 on: notable changes by component, security fixes, changelogs, and upgrade instructions from Reef or Squid.
   :ceph-page-type: reference

Tentacle is the 20th stable release of Ceph.

.. important::

   **Upgrade to the latest minor release of Tentacle.** Upgrades from Squid
   v19.2.6 to Tentacle releases earlier than v20.2.4 may fail: v20.2.4
   introduced the key type changes, so Tentacle daemons older than v20.2.4
   fail to start. The Managers upgrade, the rest may not, and the only way out
   is to redeploy the Managers with the previous image and start over.

   This is a specific case of a general rule: upgrading to the **latest** minor
   release of the target series is the only supported and tested path from an
   older release. A release cannot be tested against releases that did not exist
   when it shipped -- v19.2.6 postdates v20.2.3, so v19.2.6 to v20.2.3 was never
   a tested combination.

v20.2.7 Tentacle
================

This is the seventh minor release in the Tentacle series. We recommend that all clusters running an earlier release update to this release.

Release Date
------------

TBD

Notable Changes
---------------

RADOS / OSD / BlueStore
-----------------------

* Erasure coding: fixed a bug in pools with ``allow_ec_optimizations`` that could return zeros in place of written data, with no error and nothing reported by deep scrub. Clusters that use this option should upgrade.
* Erasure coding: fixed a second bug in pools with ``allow_ec_optimizations``. If an OSD failure caused the rollback of a truncate to a size that is not aligned to 4 KiB, zeros could be restored in place of the original data or parity, with no error at the time.
* BlueFS: fixed an assert that aborted OSDs at startup on hosts with a page size larger than 4 KiB, such as 16 KiB or 64 KiB aarch64 kernels. The regression was introduced in v20.2.3.
* BlueFS: fixed a race that could lose a file's metadata update although ``fsync`` returned success. At the next start, the OSD could fail with the RocksDB error ``Corruption: file is too short``.
* New pools with the PG autoscaler on now start with ``osd_pool_default_pg_num`` placement groups instead of 1. Pool creation fails if the new pool would exceed ``mon_max_pg_per_osd``; the new flag ``--force-pg-limit`` overrides this check.
* Fixed several SnapMapper issues, including clones left without snap mapper entries, which scrub reported as errors, and slow rescans of purged snapshots.
* OSD and MDS daemons no longer drop and re-establish their Manager sessions every ``ms_connection_idle_timeout``.
* Fixed a Monitor crash when ``allow_standby_replay`` is set within ``ceph fs new``.
* Fixed the offline PG check in the Manager, which could skip PGs whose last acting OSD was not in the checked set.
* Fixed false "stuck peering" warnings.

RGW (RADOS Gateway)
-----------------------

* ``CopyObject`` now applies the default encryption of the destination bucket, and can re-encrypt an object in place.
* Added support for ``BlockedEncryptionTypes`` in the bucket encryption configuration, which can block new SSE-C uploads. The new option ``rgw_s3_block_sse_c_by_default`` applies this to new buckets.
* The Beast frontend can now reload SSL certificates without a restart. Set the new ``ssl_reload`` option to an interval in seconds. It is off by default.
* Lua scripting: added a ``postAuth`` hook that runs after authorization, and access to bucket tags.
* Authenticated cross-origin requests are now verified against the CORS rules, and a crash in CORS preflight handling is fixed.
* Backported fixes for restoring objects from cloud storage.
* Fixed ``DeleteObjectTagging`` resetting the modification time of an object.
* Fixed the sync status of a period during multisite failover and failback, a regression introduced in v20.2.2.
* Fixed several issues in ``radosgw-admin bucket radoslist`` and ``rgw-gap-list``.

CephFS
-----------------------

* Subvolume group pins can now be set on the default group, ``_nogroup``.
* MDS: fixed an MDS that could stay in ``up:rejoin`` when a directory object is missing, and a rank that could stay in ``up:stopping`` because of stray reintegration requests.
* MDS: fixed several aborts with multiple active ranks.
* Fixed a client hang when stale sessions are closed.
* Fixed ``ceph_readdirplus_r()`` skipping a directory entry at a fragment boundary.
* Backported bug fixes for ``cephfs-mirror``.

RBD
-----------------------

* Setting and removing image metadata no longer requires the exclusive lock, unless journaling is enabled.
* Updates to removed group snapshots are now rejected.

cephadm / ceph-volume
-----------------------

* OSD and MDS keyrings are now rotated during an upgrade when a health warning reports an insecure key type for the daemon.
* When cephadm redeploys or reconfigures an OSD on its own, it now checks first that the OSD is safe to stop. Actions that the user schedules are not blocked.
* Fixed staggered upgrades.
* OSD specs with ``method: raw`` and encryption now require ``tpm2: true``. Use ``method: lvm`` for encryption without TPM2.
* The node-proxy endpoints of the cephadm agent now require a node-proxy keyring.
* ``ceph-volume`` no longer deadlocks when it writes many debug logs.

Dashboard
-----------------------

* The CRUSH map viewer now uses the same order as ``ceph osd tree`` and keeps its expanded state on refresh.

Platform and Packaging
-----------------------

* The release notes now come with Ceph: run ``man ceph-news`` on a host with the ``ceph-common`` package. This man page is not available on EL9.
* The ISA erasure code plugin is now enabled for ppc64le.

Changelog
---------

* bluefs: assert in append_try_flush aborts OSDs on 16K page-size hosts (`pr#72073 <https://github.com/ceph/ceph/pull/72073>`_, Ming Lei)
* ceph-volume: fix deadlock when a lot of debug logs are generated (`pr#74292 <https://github.com/ceph/ceph/pull/74292>`_, Manuel Federanko)
* ceph-volume: read ceph.conf as UTF-8 regardless of locale (`pr#74940 <https://github.com/ceph/ceph/pull/74940>`_, Abraham Pérez)
* ceph.spec.in,cmake: do not build ceph-news(7) on EL9 (`pr#76115 <https://github.com/ceph/ceph/pull/76115>`_, Yuri Weinstein)
* cephadm: don't exec the osd key rotation helper from /tmp (`pr#74472 <https://github.com/ceph/ceph/pull/74472>`_, Matthew N. Heler)
* cephadm: fix staggered upgrade (`pr#69725 <https://github.com/ceph/ceph/pull/69725>`_, Guillaume Abrioux)
* cephadm: reject raw encrypted OSD specs without TPM2 (`pr#73436 <https://github.com/ceph/ceph/pull/73436>`_, Guillaume Abrioux)
* cephfs_mirror: A few bug fix backports (`pr#70945 <https://github.com/ceph/ceph/pull/70945>`_, Kotresh HR, Venky Shankar, Emmanuel Ferdman, Jos Collin)
* client: advance the iterator in _kick_stale_sessions (`pr#73610 <https://github.com/ceph/ceph/pull/73610>`_, Anthony D'Atri)
* cls/2pc_queue: skip NO_ID when the reservation id wraps (`pr#73872 <https://github.com/ceph/ceph/pull/73872>`_, Matthew N. Heler)
* cls/rbd: reject updates to removed group snapshots (`pr#73532 <https://github.com/ceph/ceph/pull/73532>`_, Prasanna Kumar Kalever)
* common/options: clarify osd_max_backfills vs osd_recovery_max_active (`pr#73112 <https://github.com/ceph/ceph/pull/73112>`_, Anthony D'Atri)
* common/options: fix typos and improve language; mon: harmonize options fmt_desc with long_desc (`pr#73461 <https://github.com/ceph/ceph/pull/73461>`_, Anthony D'Atri, Ville Ojamo)
* doc/cephfs: describe automatic reconnection after eviction (`pr#74575 <https://github.com/ceph/ceph/pull/74575>`_, Anthony D'Atri)
* doc/rados/api: generate the librados Python reference from the classes (`pr#74482 <https://github.com/ceph/ceph/pull/74482>`_, Anthony D'Atri)
* doc/rados/configuration: Remove wpq recommendation warning for EC clusters (`pr#72785 <https://github.com/ceph/ceph/pull/72785>`_, Sridhar Seshasayee)
* erasure-code: Enable isa for ppc64le target (`pr#67848 <https://github.com/ceph/ceph/pull/67848>`_, T K Chandra Hasan)
* handle presigned SigV2 requests (`pr#72387 <https://github.com/ceph/ceph/pull/72387>`_, Nithya Balachandran)
* libcephfs/client: ceph_readdirplus_r() skips entry at a dirfrag hash boundary (`pr#71796 <https://github.com/ceph/ceph/pull/71796>`_, Md Mahamudur Rahaman Sajib)
* librbd: relax exclusive lock requirement for image-meta set/rm (`pr#73284 <https://github.com/ceph/ceph/pull/73284>`_, Ilya Dryomov)
* mds: add heartbeat_reset in open_undef_inodes_dirfrags (`pr#73025 <https://github.com/ceph/ceph/pull/73025>`_, Xiubo Li)
* mds: clear `batch_op_map` when the batch op is released (`pr#71793 <https://github.com/ceph/ceph/pull/71793>`_, Max Kellermann)
* mds: compute ephemeral split floor before requeuing pins (`pr#73863 <https://github.com/ceph/ceph/pull/73863>`_, Venky Shankar)
* mds: do not advance snap_purged_thru on a partial dirfrag fetch (`pr#73861 <https://github.com/ceph/ceph/pull/73861>`_, Venky Shankar)
* mds: do not let a newer openfiles header shrink the table on load (`pr#73865 <https://github.com/ceph/ceph/pull/73865>`_, Venky Shankar)
* mds: do not replicate an xlocked dentry whose linkage is projected (`pr#73624 <https://github.com/ceph/ceph/pull/73624>`_, Xiubo Li, Anthony D'Atri)
* mds: don't ack dirfrag replicas whose inode isn't replicated to the peer (`pr#74387 <https://github.com/ceph/ceph/pull/74387>`_, Anthony D'Atri)
* mds: drop stray reintegration requests that will get no reply (`pr#74091 <https://github.com/ceph/ceph/pull/74091>`_, Anthony D'Atri)
* mds: fix rejoin hang when dirfrag object is missing on disk (`pr#73027 <https://github.com/ceph/ceph/pull/73027>`_, Xiubo Li)
* mds: reset heartbeat in cache-wide walks during resolve and rejoin (`pr#73074 <https://github.com/ceph/ceph/pull/73074>`_, Venky Shankar)
* mds: take waiting flock on unlock if owner itself is waiting (`pr#71790 <https://github.com/ceph/ceph/pull/71790>`_, Max Kellermann)
* mds: tolerate stale version in CDir::mark_dirty (`pr#71679 <https://github.com/ceph/ceph/pull/71679>`_, Xiubo Li)
* mgr/cephadm: require a node-proxy keyring on agent GET endpoints (`pr#73101 <https://github.com/ceph/ceph/pull/73101>`_, Guillaume Abrioux)
* mgr/cephadm: rotate OSD/MDS keyrings at upgrade time and based off health warnings (`pr#72755 <https://github.com/ceph/ceph/pull/72755>`_, Adam King)
* mgr/cephadm: validate mgmt-gateway virtual_ip (`pr#72087 <https://github.com/ceph/ceph/pull/72087>`_, Redouane Kachach)
* mgr/DaemonServer: _check_offlines_pgs must not skip PGs whose last acting OSD is not in the set (`pr#73230 <https://github.com/ceph/ceph/pull/73230>`_, Frédéric Nass)
* mgr/dashboard : Carbonize configuration form (`pr#70466 <https://github.com/ceph/ceph/pull/70466>`_, Naman Munet, Abhishek Desai)
* mgr/dashboard: fix dashboard and cephadm e2e CI failures (`pr#75886 <https://github.com/ceph/ceph/pull/75886>`_, Afreen Misbah, Naman Munet, David Galloway, Pedro Gonzalez Gomez, Aashish Sharma, Kefu Chai, Nizamudeen A, Abhishek Desai)
* mgr/dashboard: order CRUSH map viewer like `ceph osd tree` (`pr#73451 <https://github.com/ceph/ceph/pull/73451>`_, Martin Vobruba)
* mgr/dashboard: preserve CRUSH tree expanded state on refresh (`pr#73454 <https://github.com/ceph/ceph/pull/73454>`_, Martin Vobruba)
* mgr/MgrClient: send keepalives on the mgr session (`pr#73343 <https://github.com/ceph/ceph/pull/73343>`_, Anthony D'Atri)
* mgr/nfs: reuse CephfsClient for path checks and earmark resolver (`pr#72293 <https://github.com/ceph/ceph/pull/72293>`_, Shweta Bhosale)
* mgr/orchestrator: accept device paths that contain colons (`pr#73437 <https://github.com/ceph/ceph/pull/73437>`_, Guillaume Abrioux)
* mgr/progress: compare up set instead of acting set (`pr#68433 <https://github.com/ceph/ceph/pull/68433>`_, Kamoltat Sirivadhna)
* mgr/prometheus: iterate over a copy of the rbd_stats pool ids (`pr#73158 <https://github.com/ceph/ceph/pull/73158>`_, Anthony D'Atri)
* mgr/snap_schedule: do not assume wall clock does not tick (`pr#71752 <https://github.com/ceph/ceph/pull/71752>`_, Kefu Chai)
* mgr: leave read balance scores out of the osd_map getter (`pr#74009 <https://github.com/ceph/ceph/pull/74009>`_, Anthony D'Atri)
* mgr: lock DaemonState::lock, not ActivePyModules::lock, when reading daemon metadata (`pr#72721 <https://github.com/ceph/ceph/pull/72721>`_, Nitzan Mordechai)
* mgr: take DaemonState::lock in get_daemon_health_metrics() (`pr#72540 <https://github.com/ceph/ceph/pull/72540>`_, Liang Zheng)
* mon/OSDMonitor: keep size and bucket target for a pool created in degraded stretch mode (`pr#73122 <https://github.com/ceph/ceph/pull/73122>`_, Alex Ainscow)
* mon: Avoid false stuck peering warning (`pr#71776 <https://github.com/ceph/ceph/pull/71776>`_, Mohit Agrawal)
* mon: do not ack osd new until cephx can auth as osd.N (`pr#71968 <https://github.com/ceph/ceph/pull/71968>`_, Alexander Indenbaum)
* mon: fix mon crash when using 'set allow_standby_replay' within 'fs new' (`pr#72613 <https://github.com/ceph/ceph/pull/72613>`_, Igor Fedotov)
* Mon: Prevent pool creation if it will exceed mon_max_pg_per_osd (`pr#71034 <https://github.com/ceph/ceph/pull/71034>`_, Casey Bodley, Eric Zhang)
* mon: simplify discard queue health warning (`pr#72854 <https://github.com/ceph/ceph/pull/72854>`_, Jaya Prakash)
* monitoring/ceph-mixin/dashboards_out: Correct panel title in ceph-cluster-advanced.json (`pr#73085 <https://github.com/ceph/ceph/pull/73085>`_, Anthony D'Atri)
* monitoring/ceph-mixin: scope test queries per dashboard (`pr#73253 <https://github.com/ceph/ceph/pull/73253>`_, Kefu Chai)
* Ok to stop check for osd redeploy or reconfig (`pr#72033 <https://github.com/ceph/ceph/pull/72033>`_, Dan van der Ster, Shweta Bhosale)
* os/bluestore/BlueFS: reserve the log-extension seq before releasing dirty.lock (`pr#71593 <https://github.com/ceph/ceph/pull/71593>`_, Igor Fedotov, Igro Fedotov, Ming Lei)
* os/bluestore: Skip unconfigured allocators in free-score (`pr#71219 <https://github.com/ceph/ceph/pull/71219>`_, Manya Dogra)
* osd/ECTransaction: do not re-clone data a truncate has already backed up (`pr#73988 <https://github.com/ceph/ceph/pull/73988>`_, Alex Ainscow)
* osd/ECUtil: zero the gap between extents that share a page (`pr#73832 <https://github.com/ceph/ceph/pull/73832>`_, Alex Ainscow)
* osd/PrimaryLogPG: mark omap dirty when copy_from replaces an object (`pr#73156 <https://github.com/ceph/ceph/pull/73156>`_, Alex Ainscow, Matty Williams)
* osd/SnapMapper: fix SnapMapper::Scrubber shard parsing (`pr#73806 <https://github.com/ceph/ceph/pull/73806>`_, Matan Breizman, ethanwu)
* osd/SnapMapper: stop rescanning purged_snaps per mapping key (`pr#74456 <https://github.com/ceph/ceph/pull/74456>`_, Ante Kuspilic)
* osd/SnapMapper::update_snaps() to handle a missing OBJ\_ record (`pr#73804 <https://github.com/ceph/ceph/pull/73804>`_, Ronen Friedman)
* osd: fix PrimaryLogPG op ordering during laggy state (`pr#72688 <https://github.com/ceph/ceph/pull/72688>`_, Dror Guy)
* pybind/mgr/volumes: allow setting pins on the default group (`pr#74246 <https://github.com/ceph/ceph/pull/74246>`_, Neeraj Pratap Singh)
* qa/cephadm: fix test_set_mon_crush_locations test (`pr#72454 <https://github.com/ceph/ceph/pull/72454>`_, Adam King)
* qa/rgw: point the java s3tests at a Maven Central mirror (`pr#73589 <https://github.com/ceph/ceph/pull/73589>`_, Adam C. Emerson)
* qa/rgw: remove ragweed from multifs subsuite (`pr#73299 <https://github.com/ceph/ceph/pull/73299>`_, Casey Bodley)
* qa/tasks/mgr/dashboard: write non-zero data in test_copy (`pr#73390 <https://github.com/ceph/ceph/pull/73390>`_, David Galloway)
* qa/tasks/rebuild_mondb: preserve client and mgr keys across rebuild (`pr#72042 <https://github.com/ceph/ceph/pull/72042>`_, Nitzan Mordechai)
* qa: fixing missed switch for alternatice auth config (`pr#71975 <https://github.com/ceph/ceph/pull/71975>`_, Igor Fedotov)
* ReleaseNotes: a new format for easier backports (`pr#75607 <https://github.com/ceph/ceph/pull/75607>`_, Patrick Donnelly)
* rgw/iam: emit ResponseMetadata after the Result element (`pr#73964 <https://github.com/ceph/ceph/pull/73964>`_, Benoît Knecht)
* rgw/jcksum: attach trust-all HTTP client to S3Client in PutObjects (`pr#72623 <https://github.com/ceph/ceph/pull/72623>`_, Christopher Smith)
* rgw/lc: don't report a canceled transition as transitioned (`pr#73260 <https://github.com/ceph/ceph/pull/73260>`_, Oguzhan Ozmen)
* rgw/lua: Add new Lua postAuth hook that is being run after authorization (`pr#71618 <https://github.com/ceph/ceph/pull/71618>`_, Emin Sunacoglu, Yuval Lifshitz)
* rgw/rados: fix DeleteObjectTagging resetting object mtime to epoch (`pr#73392 <https://github.com/ceph/ceph/pull/73392>`_, Matthew N. Heler)
* rgw/rados: fix init/shutdown order for RGWIndexCompletionManager (`pr#66520 <https://github.com/ceph/ceph/pull/66520>`_, Casey Bodley)
* rgw/rgw-gap-list: drop the locator from rados ls output (`pr#72630 <https://github.com/ceph/ceph/pull/72630>`_, Matthew N. Heler)
* rgw/s3: reject malformed POST attribute indices (`pr#74976 <https://github.com/ceph/ceph/pull/74976>`_, Matthew N. Heler)
* rgw/s3: support BlockedEncryptionTypes in bucket encryption configuration (`pr#72633 <https://github.com/ceph/ceph/pull/72633>`_, Matthew N. Heler)
* rgw/test_multi: Include missing thread import (`pr#73590 <https://github.com/ceph/ceph/pull/73590>`_, Adam C. Emerson)
* rgw/testing: allow maven and gradle repos to be specified (`pr#73001 <https://github.com/ceph/ceph/pull/73001>`_, J. Eric Ivancich)
* rgw: Add Bucket tags attribute for Lua scripts (`pr#68564 <https://github.com/ceph/ceph/pull/68564>`_, Emin Sunacoglu, Emin Mert Sunacoglu)
* rgw: add minimums for gc, lc, usage and get_obj options (`pr#73940 <https://github.com/ceph/ceph/pull/73940>`_, Matthew N. Heler)
* rgw: beast add ssl hot-reload (`pr#66290 <https://github.com/ceph/ceph/pull/66290>`_, Anthony D'Atri, Yuval Lifshitz, Henry Richter)
* rgw: cloud-restore related backports (`pr#69613 <https://github.com/ceph/ceph/pull/69613>`_, Soumya Koduri)
* rgw: fix period's sync_status during failover/failback (`pr#72687 <https://github.com/ceph/ceph/pull/72687>`_, Shilpa Jagannath)
* rgw: let CopyObject re-encrypt objects (`pr#74053 <https://github.com/ceph/ceph/pull/74053>`_, Matthew N. Heler)
* rgw: radoslist --rgw-obj-fs lists the objects of open uploads (`pr#72625 <https://github.com/ceph/ceph/pull/72625>`_, Matthew N. Heler)
* rgw: radoslist prints the tenant with the bucket name (`pr#72626 <https://github.com/ceph/ceph/pull/72626>`_, Matthew N. Heler)
* rgw: radoslist skips the head stat of delete markers (`pr#72627 <https://github.com/ceph/ceph/pull/72627>`_, Matthew N. Heler)
* rgw: radoslist stats the olh of a versioned key starting with '_' (`pr#72692 <https://github.com/ceph/ceph/pull/72692>`_, Matthew N. Heler)
* rgw: resolve multipart part head in its storage class pool (`pr#73219 <https://github.com/ceph/ceph/pull/73219>`_, Oguzhan Ozmen)
* rgw: return AccountAlreadyExists when account modify hits a taken name (`pr#73875 <https://github.com/ceph/ceph/pull/73875>`_, Matthew N. Heler)
* rgw: stop leaving refcount tags behind on shared tails (`pr#72824 <https://github.com/ceph/ceph/pull/72824>`_, Matthew N. Heler)
* rgw: verify non-preflight authenticated cross origin requests, fix CORS preflight crash (`pr#75214 <https://github.com/ceph/ceph/pull/75214>`_, Dominik Raddatz, Ali Masarwa)
* rgw:remove redundant ls in log message (`pr#73396 <https://github.com/ceph/ceph/pull/73396>`_, qiuxinyidian)
* rgw_file: Return actual error code for extended attribute methods (`pr#72682 <https://github.com/ceph/ceph/pull/72682>`_, Vinit Agnihotri)
* script/buildcontainer-setup: fix package install on debian trixie (`pr#73161 <https://github.com/ceph/ceph/pull/73161>`_, David Galloway)
* SimpleRADOSStriper: ensure all AIO completions are awaited in shrink_alloc error path (`pr#71905 <https://github.com/ceph/ceph/pull/71905>`_, Patrick Donnelly)
* SimpleRADOSStriper: fix incorrect variable usage in allocation growth calculation (`pr#71903 <https://github.com/ceph/ceph/pull/71903>`_, Patrick Donnelly)
* SimpleRADOSStriper: retrieve AIO return values with get_return_value() (`pr#71908 <https://github.com/ceph/ceph/pull/71908>`_, Patrick Donnelly)
* src/common/options: add descriptions to mgr messenger throttle options (`pr#73268 <https://github.com/ceph/ceph/pull/73268>`_, Anthony D'Atri)
* test/ceph-helpers: add timeout to ceph pg query (`pr#73339 <https://github.com/ceph/ceph/pull/73339>`_, Nitzan Mordechai)
* test/rgw/multisite: replace removed ConfigParser.readfp() (`pr#73243 <https://github.com/ceph/ceph/pull/73243>`_, Oguzhan Ozmen)

v20.2.6 Tentacle
================

This is the sixth minor release in the Tentacle series. We recommend that all users update to this release.

Release Date
------------

December 21, 2026

Notable Changes
---------------

* RGW: This release contains a fix for a vulnerability in Swift TempURLs in which a user with a write grant could read another user's objects by adding an ``X-Copy-From`` header. For this to work both URLs needed to be created with ``radosgw-admin`` and share the anonymous tenant. No admin actions are needed beyond the upgrade. See `GHSA-hx7p-2crw-hxhc <https://github.com/ceph/ceph/security/advisories/GHSA-hx7p-2crw-hxhc>`_.
* This release also contains RPM packaging changes: ``ceph.spec.in`` no longer supports RHEL 8.

Changelog
---------

* ceph.spec.in: drop RHEL 8 support and use pkgconfig() when possible (`pr#75345 <https://github.com/ceph/ceph/pull/75345>`_, Kefu Chai)
* rgw: disallow temp urls to be used with x-copy-from headers (`pr#75403 <https://github.com/ceph/ceph/pull/75403>`_, J. Eric Ivancich)

v20.2.5 Tentacle
================

This is the fifth minor release in the Tentacle series. We recommend that all users update to this release.

Release Date
------------

November 2, 2026

Notable Changes
---------------

Security
-----------------------

* CephX: hardened service ticket verification.

RGW (RADOS Gateway)
-----------------------

* Added AES-256-GCM support for server-side encryption.
* Added support for a global CORS rule, and CORS rules are now matched the way Amazon S3 matches them.
* Added ``radosgw-admin bucket suspend`` and ``unsuspend`` commands.
* Added ``--shard-id`` support to ``radosgw-admin gc process`` and ``gc list``.
* ``radosgw-admin bilog trim`` now requires ``--yes-i-really-mean-it``.
* STS Lite is deprecated for Tentacle.
* Fixed conditional writes on versioning-suspended buckets.
* Fixed SigV4 signature handling so ``Content-Type`` is no longer always required in the signature and ``x-amz-content-sha256`` need not be a signed header.
* S3 ``GetUsage`` now reads the user usage log.
* Added Keystone scope information to ops logging.
* Fixed several multisite issues: bucket object-lock sync, bucket reshard racing with index updates, and bilog autotrim on archive zones and stale bucket instance metadata.

RADOS / OSD / BlueStore
-----------------------

* BlueStore: fixed unsharing blobs on remove, stray spanning blobs produced by ``ExtentMap::reshard``, onode cache stalls, and expanded space being added to the allocator after allocmap recovery.
* BlueStore: BlueFS spillover cleaner improvements.
* Autoscaler: PG autoscaling is now allowed for overlapped CRUSH roots, and PG distribution is fixed.
* Scrub now auto-corrects accounting-only stat mismatches.
* mClock: bounded the ``high_priority`` queue drain to prevent starvation.
* ``pg_upmap_primary`` mappings are now removed for PG merge targets.
* The read balancer no longer aborts on float rounding.
* Reverted the ``msg/async/ProtocolV2`` connection-speedup and netsplit grace period change.

CephFS
-----------------------

* MDS now persists the session ``auth_name`` in the ``ESession`` journal event.
* The client accounts for mixed quotas in ``statfs``.
* ``cephfs-journal-tool`` can now scan and flush the journal in batches.
* Fixed ``ceph fs perf stats`` handling of the ``json-pretty`` output format.

RBD
-----------------------

* It's possible to specify the source cluster's ``mon_host`` and ``key`` for
  ``native`` format migration via the migration spec now.  This eliminates the
  dependency on a ``<cluster-name>.conf`` file in a known location, which is
  rather rigid and also challenging to disseminate in some environments.  The
  key can be embedded in the migration spec or just referenced from there while
  stored in the MON config-key store.
* Fixed a use-after-free in trash purge on image open error.
* Fixed ``list_snaps()`` handling of non-existent groups in ``pybind/rbd``.

cephadm / NVMe-oF
-----------------------

* Added a command to send signals to daemons.
* Upgrades onto hosts whose CPU cannot run the target release are now blocked.
* NVMe-oF gateways are disabled and enabled around host maintenance.
* Added CNC and Prometheus frequency fields to the NVMe-oF spec file, ``--keep-connections`` to the NVMe-oF CLI, and ``--force`` to the NVMe-oF CLI ``delete kmip server`` command.
* Fixed several NVMe-oF gateway monitor issues, including stretched-cluster relocate and beacon timeouts for gateways in the Created state.

Dashboard
-----------------------

* Upgraded Angular (19, then 20.3.29).
* Backported the notification panel, overview page fixes, and a batch of other dashboard fixes.
* OAuth2 SSO configuration fixes.

Platform and Packaging
-----------------------

* Ubuntu 24.04 is now a supported distro and container host.
* Builds now use FUSE 3, and the C standard moved from C99 to C11.
* s390x CRC assembly no longer requires an ELF executable stack.

Changelog
---------

* auth/cephx: harden service ticket verification (`pr#72127 <https://github.com/ceph/ceph/pull/72127>`_, Dan van der Ster, Matthew Heler)
* blk/kernel : skip AIO thread for devices with size < block_size (`pr#70381 <https://github.com/ceph/ceph/pull/70381>`_, Jaya Prakash)
* blk:Warning added for discard queue overflow (`pr#71602 <https://github.com/ceph/ceph/pull/71602>`_, Jaya Prakash)
* bluestore: Fix unsharing blobs on remove (`pr#70488 <https://github.com/ceph/ceph/pull/70488>`_, Adam Kupczyk)
* ceph-objectstore-tool: update clear-snapset command doc (`pr#66918 <https://github.com/ceph/ceph/pull/66918>`_, Ronen Friedman, Naveen Naidu)
* ceph.spec.in: build with fuse 3 (`pr#65813 <https://github.com/ceph/ceph/pull/65813>`_, Andreas Stieger)
* cephadm/smb: Bind mount /run with 0755 (`pr#69514 <https://github.com/ceph/ceph/pull/69514>`_, Anoop C S)
* cephadm: add command to send signals to daemons (`pr#65590 <https://github.com/ceph/ceph/pull/65590>`_, Adam King)
* cephadm: disable/enable NVMe-oF gateways during host maintenance (`pr#70414 <https://github.com/ceph/ceph/pull/70414>`_, Alexander Indenbaum)
* cephadm: pass wal/db slot count to ceph-volume (`pr#65597 <https://github.com/ceph/ceph/pull/65597>`_, Ksawery Dziekoński)
* cephfs: fix monclient not subscribed monmap/config (`pr#66468 <https://github.com/ceph/ceph/pull/66468>`_, Shaohui Wang)
* client: account for mixed quotas in statfs (`pr#66470 <https://github.com/ceph/ceph/pull/66470>`_, Christopher Hoffman)
* cmake: update C standard from C99 to C11 (`pr#67743 <https://github.com/ceph/ceph/pull/67743>`_, Edwin Rodriguez)
* common: drop stack singleton object of temp messenger for foreground ceph daemons (`pr#66896 <https://github.com/ceph/ceph/pull/66896>`_, dongdong tao)
* common: Log when we leak and disallow inlining (`pr#69975 <https://github.com/ceph/ceph/pull/69975>`_, Brad Hubbard)
* dashboard: use metadata = event.get('refs', {}) instead of dict(event.get('refs', {})) (`pr#70225 <https://github.com/ceph/ceph/pull/70225>`_, Aarti Dhikale)
* doc/cephadm: document the cephfs-proxy sidecar (`pr#71266 <https://github.com/ceph/ceph/pull/71266>`_, Emmanuel Ameh)
* doc/cephadm: fix spec webhook key name in services/monitoring.rst (`pr#71426 <https://github.com/ceph/ceph/pull/71426>`_, Ville Ojamo)
* doc/cephfs: Remove spaces from command (`pr#68295 <https://github.com/ceph/ceph/pull/68295>`_, Zac Dover)
* doc/man: document ceph-bluestore-tool set-label-key and rm-label-key (`pr#71245 <https://github.com/ceph/ceph/pull/71245>`_, Akshay Nazare)
* doc/rados: cephx upgrade OSD key rotation step to update osd_key bluestore label (`pr#71226 <https://github.com/ceph/ceph/pull/71226>`_, Adam King)
* doc/rados: fix command syntax in add-or-rm-mons.rst (`pr#68251 <https://github.com/ceph/ceph/pull/68251>`_, Ville Ojamo)
* doc/radosgw: deprecate STS Lite for tentacle (`pr#66054 <https://github.com/ceph/ceph/pull/66054>`_, Casey Bodley)
* doc/radosgw: document account-root for PUT and POST /admin/user (`pr#68770 <https://github.com/ceph/ceph/pull/68770>`_, Casey Bodley)
* doc/radosgw: Small improvements in s3_objects_dedup.rst (`pr#70545 <https://github.com/ceph/ceph/pull/70545>`_, Ville Ojamo)
* doc: correct inverted logic for health warning check (`pr#71229 <https://github.com/ceph/ceph/pull/71229>`_, Patrick Donnelly)
* doc: document ceph nvmeof CLI subcommands for target configuration (`pr#71268 <https://github.com/ceph/ceph/pull/71268>`_, Emmanuel Ameh, oduameh)
* doc: remove past release notes (`pr#71471 <https://github.com/ceph/ceph/pull/71471>`_, Patrick Donnelly, Ville Ojamo)
* erasure-code/clay: decode sub-chunks in place (`pr#72182 <https://github.com/ceph/ceph/pull/72182>`_, Lumir Sliva)
* fix make check / API / cli / qa breakage from the cephx (CVE-2025-30156) merge (`pr#71191 <https://github.com/ceph/ceph/pull/71191>`_, David Galloway)
* fix unreachable code path (`pr#65695 <https://github.com/ceph/ceph/pull/65695>`_, Kushal Deb)
* libcephfs: convert ceph errno to host-based errno (`pr#65826 <https://github.com/ceph/ceph/pull/65826>`_, Rishabh Dave)
* librbd/cache/pwl: cancel periodic_stats timer before perf_stop() (`pr#70425 <https://github.com/ceph/ceph/pull/70425>`_, Sun Yuechi)
* librbd/migration/NativeFormat: support specifying mon_host and key via spec (`pr#70285 <https://github.com/ceph/ceph/pull/70285>`_, Ilya Dryomov, Leonid Chernin)
* librbd: fix use-after-free in trash purge on image open error (`pr#70428 <https://github.com/ceph/ceph/pull/70428>`_, Sun Yuechi)
* mclock_common, mClockScheduler: Bound high_priority drain to prevent starvation (`pr#72029 <https://github.com/ceph/ceph/pull/72029>`_, Sridhar Seshasayee)
* mds/Server: return after responding on error paths (`pr#70748 <https://github.com/ceph/ceph/pull/70748>`_, Sun Yuechi)
* mds: persist session auth_name in ESession journal event (`pr#69262 <https://github.com/ceph/ceph/pull/69262>`_, Dhairya Parmar)
* mgr, osd, mon: remove pg_upmap_primary mappings for PG merge targets (`pr#71049 <https://github.com/ceph/ceph/pull/71049>`_, Laura Flores)
* mgr/ActivePyModules: fix dangling string_view in get_perf_schema_python (`pr#68107 <https://github.com/ceph/ceph/pull/68107>`_, Nitzan Mordechai)
* mgr/ActivePyModules: refactor perf schema section management to use RAII (`pr#70503 <https://github.com/ceph/ceph/pull/70503>`_, stzuraski898)
* mgr/cephadm/nvmeof: Add fields for prometheus frequency to NVMEOF spec file (`pr#65552 <https://github.com/ceph/ceph/pull/65552>`_, Gil Bregman)
* mgr/cephadm: Add CNC fields to NVMEoF spec file (`pr#71026 <https://github.com/ceph/ceph/pull/71026>`_, Gil Bregman)
* mgr/cephadm: block upgrades onto hosts whose CPU cannot run the target release (`pr#72513 <https://github.com/ceph/ceph/pull/72513>`_, David Galloway)
* mgr/cephadm: drop orphaned noautoscale cleanup in _mark_upgrade_complete (`pr#71206 <https://github.com/ceph/ceph/pull/71206>`_, David Galloway)
* mgr/cephadm: fix custom alertmanager webhooks (`pr#64693 <https://github.com/ceph/ceph/pull/64693>`_, Adam King)
* mgr/cephadm: set mgr cap for NVMeoF to allow cmd "service dump" (`pr#70610 <https://github.com/ceph/ceph/pull/70610>`_, Vallari Agrawal)
* mgr/cephadm: show NO DATA when a host is missing a hardware category (`pr#71726 <https://github.com/ceph/ceph/pull/71726>`_, Guillaume Abrioux)
* mgr/cephadm: suppress CEPHADM_FAILED_DAEMON for services being removed (`pr#70117 <https://github.com/ceph/ceph/pull/70117>`_, Avan Thakkar)
* mgr/cephadm: update osdspec_affinity bdev label on set-spec-affinity (`pr#71732 <https://github.com/ceph/ceph/pull/71732>`_, Guillaume Abrioux)
* mgr/crash: fix race in do_post() (`pr#72275 <https://github.com/ceph/ceph/pull/72275>`_, Nitzan Mordechai)
* mgr/DaemonServer: erase daemon_connections ref on reset for all peer types (`pr#71009 <https://github.com/ceph/ceph/pull/71009>`_, Sunnatillo)
* mgr/dashboard: Add --keep-connections parameter to NVMEoF CLI (`pr#71386 <https://github.com/ceph/ceph/pull/71386>`_, Gil Bregman)
* mgr/dashboard: add account name duplicate check (`pr#70063 <https://github.com/ceph/ceph/pull/70063>`_, Naman Munet)
* mgr/dashboard: Add force parameter to NVMEoF CLI delete kmip server command (`pr#71314 <https://github.com/ceph/ceph/pull/71314>`_, Gil Bregman)
* mgr/dashboard: add more html lint rules and fixer (`pr#71217 <https://github.com/ceph/ceph/pull/71217>`_, Nizamudeen A, Afreen Misbah)
* mgr/dashboard: add validation for username (`pr#70325 <https://github.com/ceph/ceph/pull/70325>`_, Sagar Gopale)
* mgr/dashboard: backport notification panel to tentacle (`pr#70460 <https://github.com/ceph/ceph/pull/70460>`_, Afreen Misbah, Shashiranjan singh, Shashiranjan Singh, Aryan-coder06, Aashish Sharma, Anikait Sehwag, Abhishek Desai, Naman Munet)
* mgr/dashboard: Backport of overview page fixes (`pr#70286 <https://github.com/ceph/ceph/pull/70286>`_, Afreen Misbah)
* mgr/dashboard: Batch backport (`pr#70670 <https://github.com/ceph/ceph/pull/70670>`_, Afreen Misbah, Naman Munet, Sagar Gopale, Dnyaneshwari Talwekar, Anurag Raut, Pedro Gonzalez Gomez)
* mgr/dashboard: bump angular 20.3.29 (`pr#72483 <https://github.com/ceph/ceph/pull/72483>`_, Afreen Misbah, Nizamudeen A)
* mgr/dashboard: disable ibm telemetry on CI env (`pr#70478 <https://github.com/ceph/ceph/pull/70478>`_, Nizamudeen A)
* mgr/dashboard: fix osd_removal status dict serialization (`pr#71324 <https://github.com/ceph/ceph/pull/71324>`_, Nizamudeen A)
* mgr/dashboard: fix rgw-accounts unit test failure (`pr#71270 <https://github.com/ceph/ceph/pull/71270>`_, Nizamudeen A)
* mgr/dashboard: fix stale metrics in hardware dashboards (`pr#70584 <https://github.com/ceph/ceph/pull/70584>`_, Afreen Misbah)
* mgr/dashboard: fix unncessary traceback when bucket not exist (`pr#70174 <https://github.com/ceph/ceph/pull/70174>`_, Nizamudeen A)
* mgr/dashboard: fix-user-creation-validation (`pr#69979 <https://github.com/ceph/ceph/pull/69979>`_, Sagar Gopale)
* mgr/dashboard: hide number spinners for fixed priority values (`pr#70772 <https://github.com/ceph/ceph/pull/70772>`_, Sagar Gopale)
* mgr/dashboard: multisite sync-policy page should include daemon selection (`pr#70065 <https://github.com/ceph/ceph/pull/70065>`_, Naman Munet)
* mgr/dashboard: oauth2 sso configuration fixes and oauth2-proxy prerequisit (`pr#68895 <https://github.com/ceph/ceph/pull/68895>`_, Pedro Gonzalez Gomez, Alexandre Jardon)
* mgr/dashboard: set MOTD fails on FIPS enabled systems (`pr#70374 <https://github.com/ceph/ceph/pull/70374>`_, Aashish Sharma)
* mgr/dashboard: skip RGW daemons whose frontend is unreachable (`pr#72046 <https://github.com/ceph/ceph/pull/72046>`_, Matthew N. Heler)
* mgr/dashboard: Stale RGW user/account metadata cache in mgr after delete and recreate (`pr#70195 <https://github.com/ceph/ceph/pull/70195>`_, Naman Munet)
* mgr/dashboard: tolerate nodeenv leaving no src directory behind (`pr#72168 <https://github.com/ceph/ceph/pull/72168>`_, David Galloway)
* mgr/dashboard: Update nvmeof proto/submodule to 1.7.23 (`pr#71333 <https://github.com/ceph/ceph/pull/71333>`_, Vallari Agrawal)
* mgr/dashboard: upgrade angular to 19 (`pr#69763 <https://github.com/ceph/ceph/pull/69763>`_, Nizamudeen A)
* mgr/rook: don't leak a watcher thread per orchestrator call (`pr#71754 <https://github.com/ceph/ceph/pull/71754>`_, Kefu Chai)
* mgr/smb: Allow whitespace in share login names (`pr#66595 <https://github.com/ceph/ceph/pull/66595>`_, Anoop C S)
* mgr/smb: fix sqlite3.InternalError crash on lost RADOS lock (`pr#71321 <https://github.com/ceph/ceph/pull/71321>`_, Nitzan Mordechai)
* mgr/smb: gracefully handle transient sqlitedb errors (`pr#70115 <https://github.com/ceph/ceph/pull/70115>`_, Avan Thakkar)
* Mgr: Allow autoscaling for overlapped roots + mgr: Fix autoscaling PG distribution (`pr#70730 <https://github.com/ceph/ceph/pull/70730>`_, Eric Zhang)
* mgr: change cleanup and scanning cephfs connection logs to be less noisy (`pr#69096 <https://github.com/ceph/ceph/pull/69096>`_, Indira Sawant, Omid Yoosefi)
* mgr: don't record a crash dump for NotImplementedError from dispatch_remote (`pr#71041 <https://github.com/ceph/ceph/pull/71041>`_, Nitzan Mordechai, Sebastian Marschke)
* mgr: fix PyObject leak in the remote() pickle calls (`pr#69857 <https://github.com/ceph/ceph/pull/69857>`_, Kefu Chai)
* mgr: forward the root-logger fallback at the record's own level (`pr#70960 <https://github.com/ceph/ceph/pull/70960>`_, Kefu Chai)
* mon: surface data dir + db size as perf counters (`pr#71149 <https://github.com/ceph/ceph/pull/71149>`_, Lumir Sliva)
* monitoring: Rename Ceph Object - Sync Overview - Replication (objects) from Source Zone (`pr#70269 <https://github.com/ceph/ceph/pull/70269>`_, Aashish Sharma)
* node-proxy: don't crash on empty Redfish logout (`pr#71728 <https://github.com/ceph/ceph/pull/71728>`_, Guillaume Abrioux)
* nvmeofgw: arm beacon timeouts for GWs in Created state (`pr#70319 <https://github.com/ceph/ceph/pull/70319>`_, Leonid Chernin)
* nvmeofgw: stop proposing a new epoch for healthy locations (`pr#71997 <https://github.com/ceph/ceph/pull/71997>`_, Leonid Chernin)
* nvmeofgw: stretched cluster fix relocate (`pr#70321 <https://github.com/ceph/ceph/pull/70321>`_, Leonid Chernin)
* os/bluestore: BlueFS Spillover Cleaner Evolution (`pr#69249 <https://github.com/ceph/ceph/pull/69249>`_, Jaya Prakash)
* os/bluestore: do not add expanded space to allocator after allocmap recovery (`pr#70293 <https://github.com/ceph/ceph/pull/70293>`_, Igor Fedotov)
* os/bluestore: Fix ExtentMap::reshard produce stray spanning blobs (`pr#70487 <https://github.com/ceph/ceph/pull/70487>`_, Igor Fedotov, Adam Kupczyk)
* os/bluestore: Fix problem with onode cache causing stalls (`pr#70490 <https://github.com/ceph/ceph/pull/70490>`_, Adam Kupczyk)
* os/bluestore: Re-introduce truncation in `BlueRocksWritableFile.Close()` (`pr#71855 <https://github.com/ceph/ceph/pull/71855>`_, Igor Fedotov, Viliam Durina)
* osd/OSDMap: don't abort on float rounding in read balancer (`pr#72026 <https://github.com/ceph/ceph/pull/72026>`_, Lumir Sliva)
* osd/PeeringState: don't clear PG rebuild latch on same-primary interval restart (`pr#70991 <https://github.com/ceph/ceph/pull/70991>`_, Sridhar Seshasayee)
* osd/PeeringState: Record the departing primary's rebuild segment on handover & survive a PG split (`pr#71671 <https://github.com/ceph/ceph/pull/71671>`_, Sridhar Seshasayee)
* osd/scrub: auto-correct accounting-only stat mismatches (`pr#70649 <https://github.com/ceph/ceph/pull/70649>`_, Ronen Friedman)
* osd: Correct missing list on divergent merge of partial writes (`pr#70570 <https://github.com/ceph/ceph/pull/70570>`_, Alex Ainscow)
* osd: Set projected_size to current_size on cache invalidate (`pr#72012 <https://github.com/ceph/ceph/pull/72012>`_, Alex Ainscow)
* pybind/mgr/status: drop asserts that fight the defaultdict defaults (`pr#68954 <https://github.com/ceph/ceph/pull/68954>`_, Kefu Chai)
* pybind/rbd: handle non-existent groups properly in list_snaps() (`pr#70257 <https://github.com/ceph/ceph/pull/70257>`_, VinayBhaskar-V)
* pybind/rbd: reset element count on iterator errors (`pr#71338 <https://github.com/ceph/ceph/pull/71338>`_, Ramana Raja)
* qa,src: replace deprecated egrep/fgrep with grep -E/grep -F (`pr#71917 <https://github.com/ceph/ceph/pull/71917>`_, Lumir Sliva)
* qa/distros: add ubuntu 24.04 as supported distro/container host (`pr#72064 <https://github.com/ceph/ceph/pull/72064>`_, Redouane Kachach, Patrick Donnelly, Adam King, Casey Bodley)
* qa/distros: ask for Rocky by major, not a point release (`pr#71194 <https://github.com/ceph/ceph/pull/71194>`_, David Galloway)
* qa/dnsmasq: use managed dnsmasq instead of editing resolv.conf (`pr#70400 <https://github.com/ceph/ceph/pull/70400>`_, Casey Bodley, Adam C. Emerson)
* qa/multisite: fix test_bucket_remove false failure on bucket deletion check (`pr#70406 <https://github.com/ceph/ceph/pull/70406>`_, Shilpa Jagannath)
* qa/rgw: bump tempest version from 34.1.0 to 45.0.0 (`pr#72341 <https://github.com/ceph/ceph/pull/72341>`_, Casey Bodley, Adam C. Emerson)
* qa/suites/nvmeof/upgrade: use refresh True for wait_for_service (`pr#70620 <https://github.com/ceph/ceph/pull/70620>`_, Vallari Agrawal)
* qa/tasks: move smb related task funcs out of cephadm.py to smb.py (`pr#65890 <https://github.com/ceph/ceph/pull/65890>`_, John Mulligan)
* qa/tests: fix POOL_FULL ignorelist pattern in upgrade tests (`pr#70508 <https://github.com/ceph/ceph/pull/70508>`_, Yuri Weinstein)
* qa/workunits/nvmeof/basic_tests.sh: reinstall nvme-cli for rocky10 (`pr#71374 <https://github.com/ceph/ceph/pull/71374>`_, Vallari Agrawal)
* qa/workunits/rados/test.sh: add timeout mechanism and more info to workloads with parallel tests (`pr#65059 <https://github.com/ceph/ceph/pull/65059>`_, Kamoltat Sirivadhna, Laura Flores)
* qa: Add new task module template.py (`pr#65756 <https://github.com/ceph/ceph/pull/65756>`_, John Mulligan)
* qa: fix mds_upgrade_sequence cephadm bootstrap failure (roleless + mon roles) (`pr#72538 <https://github.com/ceph/ceph/pull/72538>`_, David Galloway)
* qa: fix misleading "in cluster log" failures during cluster log scan (`pr#68447 <https://github.com/ceph/ceph/pull/68447>`_, Redouane Kachach)
* qa: get_rand_pg_acting_set needs to wait for pool to create PGs (`pr#70516 <https://github.com/ceph/ceph/pull/70516>`_, Bill Scales)
* qa: Handle TypeError in test_filelock (`pr#69094 <https://github.com/ceph/ceph/pull/69094>`_, Karthik U S)
* radosgw-admin: 'account rm --purge-data' deletes oidc by account id (`pr#71530 <https://github.com/ceph/ceph/pull/71530>`_, Casey Bodley)
* radosgw-admin: warn before changing quota metadata on secondary zones (`pr#71354 <https://github.com/ceph/ceph/pull/71354>`_, Casey Bodley)
* Revert "Merge PR #71699 into tentacle" (`pr#72599 <https://github.com/ceph/ceph/pull/72599>`_, Patrick Donnelly)
* Revert "Merge PR #72012 into tentacle" (`pr#72650 <https://github.com/ceph/ceph/pull/72650>`_, Alex Ainscow)
* Revert: "only msgr commits in msg/async/ProtocolV2: Speed up connection logic when peer restarts & Added Netsplit Grace Period" (`pr#71847 <https://github.com/ceph/ceph/pull/71847>`_, Kamoltat (Junior) Sirivadhna)
* rgw/admin: add --yes-i-really-mean-it gate to bilog trim admin command (`pr#72404 <https://github.com/ceph/ceph/pull/72404>`_, Oguzhan Ozmen)
* rgw/admin: fix infinite loop in role list pagination (`pr#71310 <https://github.com/ceph/ceph/pull/71310>`_, Ashish Singh)
* rgw/admin: guard bilog autotrim on non-exporting (archive) zones (`pr#70457 <https://github.com/ceph/ceph/pull/70457>`_, Oguzhan Ozmen)
* rgw/amqp: check the iterator before dereferencing it (`pr#71748 <https://github.com/ceph/ceph/pull/71748>`_, Kefu Chai)
* rgw/auth: Fixed Content-Type always needing to be in the signature and don't require x-amz-content-sha256 in signed headers (`pr#71364 <https://github.com/ceph/ceph/pull/71364>`_, Casey Bodley, Adam C. Emerson, Elliot Courant)
* rgw/cloud-restore: strip quotes from ETag on cloud tier fetch (`pr#71414 <https://github.com/ceph/ceph/pull/71414>`_, Matthew N. Heler)
* rgw/http: look up requests by id when applying state changes (`pr#71493 <https://github.com/ceph/ceph/pull/71493>`_, Matthew N. Heler)
* rgw/http: skip pause/resume when the request already finished (`pr#71596 <https://github.com/ceph/ceph/pull/71596>`_, Matthew N. Heler)
* rgw/lc: report x-amz-expiration only for the current version (`pr#70494 <https://github.com/ceph/ceph/pull/70494>`_, Lumir Sliva)
* rgw/lua: cache lua bytecode (`pr#70843 <https://github.com/ceph/ceph/pull/70843>`_, Nithya Balachandran)
* rgw/multisite: drain children before collect() returns error in RGWInitDataSyncStatusCoroutine() (`pr#71699 <https://github.com/ceph/ceph/pull/71699>`_, Shilpa Jagannath)
* rgw/multisite: sync bucket obj_lock (`pr#70500 <https://github.com/ceph/ceph/pull/70500>`_, Shilpa Jagannath)
* rgw/reshard: bucket reshard may race with bucket index update (`pr#70497 <https://github.com/ceph/ceph/pull/70497>`_, Shilpa Jagannath)
* rgw/s3: don't require sse-c headers to complete a multipart upload (`pr#71842 <https://github.com/ceph/ceph/pull/71842>`_, Matthew N. Heler)
* rgw/s3: reject an empty x-amz-server-side-encryption header (`pr#71535 <https://github.com/ceph/ceph/pull/71535>`_, Matthew N. Heler)
* rgw/testing: update cpanm command to be more robust (`pr#72258 <https://github.com/ceph/ceph/pull/72258>`_, J. Eric Ivancich)
* rgw: account presigned POST bytes_received in usage log (`pr#68959 <https://github.com/ceph/ceph/pull/68959>`_, Lumir Sliva)
* rgw: Add AES-256-GCM support for RGW server-side encryption (`pr#71238 <https://github.com/ceph/ceph/pull/71238>`_, Matthew N. Heler)
* rgw: Add Keystone scope information to ops logging (`pr#71580 <https://github.com/ceph/ceph/pull/71580>`_, Filipp Akinfiev)
* rgw: add radosgw-admin bucket suspend/unsuspend commands (`pr#71103 <https://github.com/ceph/ceph/pull/71103>`_, ramin.najarbashi)
* rgw: add support for --shard-id in gc process and gc list commands (`pr#70452 <https://github.com/ceph/ceph/pull/70452>`_, Nathan Hoad)
* RGW: add support global CORS rule (`pr#72141 <https://github.com/ceph/ceph/pull/72141>`_, Ali Masarwa)
* rgw: copy_obj_data() record uncompressed size for a compressed source (`pr#70241 <https://github.com/ceph/ceph/pull/70241>`_, Oguzhan Ozmen)
* rgw: fix bilog autotrim of stale bucket.instance metadata after peer deletion (`pr#70456 <https://github.com/ceph/ceph/pull/70456>`_, Oguzhan Ozmen)
* rgw: fix cloud tier multipart resume starting at part number 0 (`pr#71415 <https://github.com/ceph/ceph/pull/71415>`_, Matthew N. Heler)
* rgw: fix conditional writes on versioning-suspended buckets (`pr#72050 <https://github.com/ceph/ceph/pull/72050>`_, Matthew N. Heler)
* rgw: fix frontend crash in abort_early() on client disconnect (`pr#68982 <https://github.com/ceph/ceph/pull/68982>`_, Shilpa Jagannath)
* rgw: fix log_remove spurious -EIO on non-existent FIFO shards (`pr#70303 <https://github.com/ceph/ceph/pull/70303>`_, Shilpa Jagannath)
* rgw: fix memory leak in RGWHTTPManager thread cleanup (`pr#68957 <https://github.com/ceph/ceph/pull/68957>`_, Kefu Chai)
* rgw: fix use-after-free on cancellation in shard_io::async_reads() (`pr#71135 <https://github.com/ceph/ceph/pull/71135>`_, Casey Bodley)
* rgw: Lua Package management fixes (`pr#71514 <https://github.com/ceph/ceph/pull/71514>`_, Nithya Balachandran)
* rgw: match CORS rules like Amazon S3 (`pr#69647 <https://github.com/ceph/ceph/pull/69647>`_, ramin.najarbashi)
* rgw: Policy evalaution logging (`pr#70533 <https://github.com/ceph/ceph/pull/70533>`_, Adam C. Emerson)
* rgw: read user usage log in S3 GetUsage (`pr#71100 <https://github.com/ceph/ceph/pull/71100>`_, ramin.najarbashi)
* rgw: redirect to the endpoint of the bucket's zonegroup (`issue#64983 <http://tracker.ceph.com/issues/64983>`_, `pr#71522 <https://github.com/ceph/ceph/pull/71522>`_, ramin.najarbashi)
* rgw: rgw_rest_account.cc: Fix quota variable types from int32_t to int64_t (`pr#70393 <https://github.com/ceph/ceph/pull/70393>`_, Theofilos Mouratidis)
* rgw: skip writing ObjectCache when incoming obj_version is stale (`pr#71060 <https://github.com/ceph/ceph/pull/71060>`_, Saravanan Palanisamy)
* s390x CRC assembly not requiring ELF execstack (`pr#67478 <https://github.com/ceph/ceph/pull/67478>`_, Aliaksei Makarau)
* src/pybind/mgr: handle json-pretty output format for `ceph fs perf stats` command (`pr#69348 <https://github.com/ceph/ceph/pull/69348>`_, Neeraj Pratap Singh)
* test/encoding/readable: Add backward incompat checks (`pr#67394 <https://github.com/ceph/ceph/pull/67394>`_, Nitzan Mordechai)
* test/libcephfs: validate asynchronous write and fsync executing concurrently (`issue#71515 <http://tracker.ceph.com/issues/71515>`_, `pr#65648 <https://github.com/ceph/ceph/pull/65648>`_, Venky Shankar)
* test/mds: fix flaky RepeatedQuiesceAwait (`pr#69034 <https://github.com/ceph/ceph/pull/69034>`_, Kefu Chai)
* tools/cephfs: allow scanning and flushing journal in batches (`pr#70276 <https://github.com/ceph/ceph/pull/70276>`_, Kefu Chai, Dhairya Parmar)
* vstart.sh: only skip fs volume create when there's no mgr to run it (`pr#70019 <https://github.com/ceph/ceph/pull/70019>`_, Kefu Chai)
* win32_deps_bild: bump openssl version (`pr#71204 <https://github.com/ceph/ceph/pull/71204>`_, Lucian Petrut)


v20.2.4 Tentacle
================

This is the fourth minor release in the Tentacle series. We recommend that all users update to this release.

Release Date
------------

August 19, 2026

Notable Changes
---------------

* :ref:`CVE-2025-30156` is an authentication bypass in CephX caused by misuse of AES-CBC.
* :ref:`CVE-2026-39944` shares the unauthenticated-encryption root cause of CVE-2025-30156, but applies it to RGW's STS session tokens resulting in improper verification of a cryptographic signature.
* :ref:`CVE-2026-50152` is an improper authorization flaw in the Ceph Monitor subscription handler.
* :ref:`CVE-2026-54330` is a flaw in RGW not properly verifying its SigV4 cryptographic signatures in RGW's SigV4 verifier.


.. _tentacle-20-2-4-critical-upgrade-steps:

Critical Upgrade Steps
----------------------

* Please review the :ref:`CVE-2025-30156-upgrade-steps` on the :ref:`CVE-2025-30156` documentation.
* Please review the :ref:`CVE-2026-54330-upgrade-steps` on the :ref:`CVE-2026-54330` documentation.
* Please review the :ref:`CVE-2026-50152-recommendations` on the :ref:`CVE-2026-50152` documentation.

Changelog
---------

* :ref:`CVE-2026-54330`: RGW SigV4 header injection escalation (5978c866d4a0812fbb024745c4f1e79aaecd6c6a)
* :ref:`CVE-2026-50152`: Monitor config-key store unauthorized read (d971bb2b6199f70b1708a20a63fa944ee7a94727)
* :ref:`CVE-2026-39944`: RGW STS token bit-flip privilege escalation (8ad1f32c954b663e12ab551b5e983e9aadfd1e55)
* :ref:`CVE-2025-30156`: CephX authentication bypass (8ad1f32c954b663e12ab551b5e983e9aadfd1e55)


v20.2.3 Tentacle
================

This is the third minor release in the Tentacle series. We recommend that all users update to this release.

Release Date
------------

August 5, 2026

Notable Changes
---------------

MDS (Metadata Server)
----------------------

* Fixed a crash and shutdown hang that could occur when ephemeral pins were active and ``max_mds`` was set to 0.
* Session reclaim could miss blocklisting an old session; this is now handled correctly.
* Fixed a case where scrub was unable to identify damage from an irreparable hard link.

OSD (Object Storage Daemon)
----------------------------

* BlueStore: Fixed a BlueFS WAL envelope-mode bug that caused write buffer misalignment.
* Erasure Coding: Fixed truncate+write planning for EC shard sizes.
* Fixed a condition that prevented rolling forward of PG log entries.
* Prevented ``OSDMap::check_health()`` from asserting when new OSDs are found in a subtree.
* Scrub: "repairing" scrubs are now allowed at all times.

RGW (RADOS Gateway)
---------------------

* Added the ``ssl_ciphersuites`` option for the Beast front-end to support TLS 1.3 cipher customization.
* Fixed PutObject's ``canned_acl`` comparison bug affecting ``BlockPublicAcls``.
* Fixed crashes occurring on realm reload.
* Implemented CopyObject support for encrypted objects.
* Added mTLS client-certificate authentication support for Kafka notifications.
* Fixed removal of delete markers in lifecycle processing.

RADOS / librados / neorados
-----------------------------

* neorados: Fixed an infinite trim loop on empty data log shards.
* Fixed cancellation-slot cleanup in librados/asio's associated executor.

Dashboard
-----------------

* Added a hardware-monitoring dashboard backed by node-proxy metrics.
* Fixed a bind-address regression caused by CherryPy isolation.
* Added support for adding hosts via CSV upload.
* NVMeoF: multiple CLI and UI backports (EC pool support, IO statistics, role management).
* Object: The global RGW Roles tab has been removed. Role management is now
  scoped under RGW Accounts, where roles can be listed, created, edited, and
  deleted for a selected account.

ceph-volume
-----------

* Reworked OSD mapper lifecycle handling (LVM + raw) for activate.
* Improved detection of rotational media under dm-crypt to bypass the workqueue correctly.
* Fixed OSD re-deployment issues with disk-selection filters and DB devices.
* Added retry handling for ``lvs`` when it returns an empty result or a "devices file is missing" error.

NVMe-oF
-------

* Added configurable delayed failback (default 0, no delay) to accommodate initiators that recover paths with a delay.
* Gateways in the DELETING state now ignore beacons and send empty maps instead of processing them.
* ``rbd_with_crc32c`` is now enabled by default via cephadm.
* Introduced a new NVMeoF mgr module. The module automatically creates the
  ``".nvmeof"`` metadata pool if it does not already exist. Gateway-group state
  files are stored in this pool unless the user specifies another pool. The
  module is enabled automatically on fresh installs; on upgrades from an older
  cluster, it must be enabled manually.

RBD
---

* Fixed a use-after-free bug releasing object map locks during deep copy.
* Fixed memory leaks in PWL discard operations.
* Obsolete primary mirror snapshots are now pruned after relocation.

Changelog
---------

* [Stretch Mode] mon: restrict changing mon election strategy post stretch mode (`pr#65457 <https://github.com/ceph/ceph/pull/65457>`_, Kamoltat Sirivadhna)
* ceph-exporter: fix systemd unit (`pr#70193 <https://github.com/ceph/ceph/pull/70193>`_, Henry Hirsch)
* ceph-volume: detect rotational media under dm-crypt for workqueue bypass (`pr#69228 <https://github.com/ceph/ceph/pull/69228>`_, Guillaume Abrioux)
* ceph-volume: fallback to default for empty get_file_contents values (`pr#68883 <https://github.com/ceph/ceph/pull/68883>`_, Guillaume Abrioux)
* ceph-volume: fix argparse dmcrypt opts: use str type (`pr#68882 <https://github.com/ceph/ceph/pull/68882>`_, Guillaume Abrioux)
* ceph-volume: fix raw activate when device path is stale (`pr#69410 <https://github.com/ceph/ceph/pull/69410>`_, Guillaume Abrioux)
* ceph-volume: fix re-deployment of OSD issues with disk selection filters and DB Devices (`pr#69093 <https://github.com/ceph/ceph/pull/69093>`_, Raimund Sacherer)
* ceph-volume: has_bluestore_label checks all bluestore label replica o… (`pr#68586 <https://github.com/ceph/ceph/pull/68586>`_, Guillaume Abrioux, Redouane Kachach)
* ceph-volume: make TPM2 PCR policy configurable (default to PCR 7) (`pr#68681 <https://github.com/ceph/ceph/pull/68681>`_, Guillaume Abrioux)
* ceph-volume: OSD mapper lifecycle (LVM + raw) for activate (`pr#69091 <https://github.com/ceph/ceph/pull/69091>`_, Guillaume Abrioux)
* ceph-volume: pass --set-keepcaps for FCM crush device class on mkfs (`pr#68633 <https://github.com/ceph/ceph/pull/68633>`_, Guillaume Abrioux)
* ceph-volume: retry lvs after empty result and "devices file is missing" stderr (`pr#69206 <https://github.com/ceph/ceph/pull/69206>`_, Guillaume Abrioux)
* ceph-volume: skip internal raid mirror LVs in inventory (`pr#69703 <https://github.com/ceph/ceph/pull/69703>`_, Guillaume Abrioux)
* cephadm/nvmeof: enable rbd_with_crc32c by default (`pr#66957 <https://github.com/ceph/ceph/pull/66957>`_, Alexander Indenbaum)
* cephadm: fix EndPoint to handle bracketed IPv6 addresses (`pr#68573 <https://github.com/ceph/ceph/pull/68573>`_, Redouane Kachach)
* Containerfile: Support pulp repo URLs (`pr#69581 <https://github.com/ceph/ceph/pull/69581>`_, David Galloway)
* doc/rados/configuration: recommend wpq for EC clusters seeing slow ops (`pr#68943 <https://github.com/ceph/ceph/pull/68943>`_, Matthew N. Heler)
* doc/rbd: clarify mirror resync snapshot behavior (`pr#70080 <https://github.com/ceph/ceph/pull/70080>`_, Miki Patel)
* Include s3tests in Ceph repo (`pr#69775 <https://github.com/ceph/ceph/pull/69775>`_, Adam C. Emerson)
* journal/ObjectPlayer: don't acquire locks in destructor (`pr#70015 <https://github.com/ceph/ceph/pull/70015>`_, Kefu Chai)
* librados/asio: clear cancellation slot in associated executor (`pr#69050 <https://github.com/ceph/ceph/pull/69050>`_, Casey Bodley)
* librbd/pwl: fix memory leaks in discard operations (`pr#68955 <https://github.com/ceph/ceph/pull/68955>`_, Kefu Chai)
* librbd: fix use-after-free releasing object map locks in deep copy (`pr#70010 <https://github.com/ceph/ceph/pull/70010>`_, Kefu Chai)
* mds/MDSMap: Enhance set_min_compat_client to validate iterator range before sorting feature bits (`pr#65533 <https://github.com/ceph/ceph/pull/65533>`_, Edwin Rodriguez)
* mds: fix crash and shutdown hang when ephemeral pins active and max_mds is 0 (`pr#69486 <https://github.com/ceph/ceph/pull/69486>`_, chungfengz)
* mds: for an irreparable hard link scrub is not able to identify the damage (`pr#68853 <https://github.com/ceph/ceph/pull/68853>`_, Md Mahamudur Rahaman Sajib)
* mds: prevent CDir omap commit with empty updates/removals/header (`issue#76455 <http://tracker.ceph.com/issues/76455>`_, `pr#69502 <https://github.com/ceph/ceph/pull/69502>`_, Venky Shankar)
* mds: session reclaim could miss blocklisting an old session (`pr#69504 <https://github.com/ceph/ceph/pull/69504>`_, Venky Shankar)
* messages: MOSDOpReply encode and decode errorcode32_t with PGID64 fea… (`pr#66269 <https://github.com/ceph/ceph/pull/66269>`_, Nitzan Mordechai)
* mgr/cephadm: Add degraded namespace flag to NVMEoF spec file (`pr#69679 <https://github.com/ceph/ceph/pull/69679>`_, Gil Bregman)
* mgr/cephadm: Add IO statistics enable field to the cephadm NVMEoF spec file (`pr#70312 <https://github.com/ceph/ceph/pull/70312>`_, Gil Bregman)
* mgr/cephadm: renames ceph_device to ceph_device_lvm (`pr#68751 <https://github.com/ceph/ceph/pull/68751>`_, Robert Sander)
* mgr/DaemonServer: Aggregate and globally sort OSDs for ok-to-upgrade (`pr#69542 <https://github.com/ceph/ceph/pull/69542>`_, Sridhar Seshasayee)
* mgr/DaemonServer: auto-tune stats period when message queue gets backed up (`pr#69015 <https://github.com/ceph/ceph/pull/69015>`_, Nitzan Mordechai)
* mgr/DaemonServer: clarify ok-to-upgrade error message for CRUSH buckets (`pr#69369 <https://github.com/ceph/ceph/pull/69369>`_, Sridhar Seshasayee)
* mgr/DaemonServer: Make an ok-to-upgrade error message more generic (`pr#70392 <https://github.com/ceph/ceph/pull/70392>`_, Sridhar Seshasayee)
* mgr/dashboard:  Add hardware monitoring dashboard using node proxy metrics (`pr#69925 <https://github.com/ceph/ceph/pull/69925>`_, Afreen Misbah)
* mgr/dashboard: "Access Denied" being shown on overview page for read-only user (`pr#68786 <https://github.com/ceph/ceph/pull/68786>`_, Devika Babrekar)
* mgr/dashboard: Add "connection get_io_statistics" to NVMeoF CLI (`pr#67844 <https://github.com/ceph/ceph/pull/67844>`_, Gil Bregman)
* mgr/dashboard: Add EC pools support to NVMEoF CLI (`pr#69142 <https://github.com/ceph/ceph/pull/69142>`_, Gil Bregman)
* mgr/dashboard: Add Hosts via CSV Upload (`pr#69213 <https://github.com/ceph/ceph/pull/69213>`_, Sagar Gopale)
* mgr/dashboard: Align RGW role management with Carbon and scope to accounts (`pr#69589 <https://github.com/ceph/ceph/pull/69589>`_, Sagar Gopale)
* mgr/dashboard: Backport cephadm e2e test fixes (`pr#69848 <https://github.com/ceph/ceph/pull/69848>`_, Afreen Misbah, Nizamudeen A)
* mgr/dashboard: Carbonize cluster-wide OSD flags modal (`pr#69022 <https://github.com/ceph/ceph/pull/69022>`_, Sagar Gopale)
* mgr/dashboard: Combining Quorum tables data on Monitors page (`pr#69534 <https://github.com/ceph/ceph/pull/69534>`_, Devika Babrekar)
* mgr/dashboard: fix bind address regression from CherryPy isolation (`pr#69715 <https://github.com/ceph/ceph/pull/69715>`_, Afreen Misbah)
* mgr/dashboard: fix errors after PR merge https://github.com/ceph/ceph/pull/68566 (`pr#70184 <https://github.com/ceph/ceph/pull/70184>`_, Tomer Haskalovitch)
* mgr/dashboard: Fix for EC profile creation modal scrollbar (`pr#69661 <https://github.com/ceph/ceph/pull/69661>`_, Devika Babrekar)
* mgr/dashboard: Fix username validation for special characters by URL-encoding user lookup requests (`pr#69953 <https://github.com/ceph/ceph/pull/69953>`_, Aashish Sharma)
* mgr/dashboard: fix zone creation in rgw service creation form (`pr#69705 <https://github.com/ceph/ceph/pull/69705>`_, Aashish Sharma)
* mgr/dashboard: introduce details card component (`pr#67633 <https://github.com/ceph/ceph/pull/67633>`_, Naman Munet, Nizamudeen A)
* mgr/dashboard: introduce NvmeofCLICommand's success_message_template and success_message_map parameters to allow meaningful success messages (`pr#67964 <https://github.com/ceph/ceph/pull/67964>`_, Tomer Haskalovitch)
* mgr/dashboard: introduce traddr for backward compatibility (`pr#68566 <https://github.com/ceph/ceph/pull/68566>`_, Tomer Haskalovitch)
* mgr/dashboard: NVMeoF backports (`pr#70271 <https://github.com/ceph/ceph/pull/70271>`_, Vallari Agrawal, Tomer Haskalovitch)
* mgr/dashboard: rbd-mirroring - hide create/import token buttons for (`pr#69951 <https://github.com/ceph/ceph/pull/69951>`_, Aashish Sharma)
* mgr/dashboard: skip the table when an nvmeof cli result has no columns (`pr#69709 <https://github.com/ceph/ceph/pull/69709>`_, Kefu Chai)
* mgr/nvmeof: change pool application to nvmeof-meta instead of rbd (`pr#70444 <https://github.com/ceph/ceph/pull/70444>`_, Tomer Haskalovitch)
* mgr/pg_autoscaler: Add 'osd pool get threshold' command which returns the current threshold value (`pr#68692 <https://github.com/ceph/ceph/pull/68692>`_, Connor Fawcett)
* mgr/smb: fix incorrect referenced variable (`pr#69150 <https://github.com/ceph/ceph/pull/69150>`_, Xavi Hernandez)
* mgr/snap_schedule: restrict retention period multipliers set (`pr#67265 <https://github.com/ceph/ceph/pull/67265>`_, Milind Changire)
* mgr: filter root logger fallback (`pr#69927 <https://github.com/ceph/ceph/pull/69927>`_, Matthew N Heler)
* mgr: handle SIGTERM/SIGINT in standby mgr to avoid CEPHADM_FAILED_DAEMON (`pr#69780 <https://github.com/ceph/ceph/pull/69780>`_, Nitzan Mordechai)
* mgr: Properly set description in labeled get_perf_schema_python (`pr#69818 <https://github.com/ceph/ceph/pull/69818>`_, stzuraski898)
* mgr: replace deprecated PyImport_ImportModuleNoBlock with PyImport_ImportModule (`pr#69665 <https://github.com/ceph/ceph/pull/69665>`_, Kefu Chai)
* mon/config: trim whitespace in config target (`pr#69803 <https://github.com/ceph/ceph/pull/69803>`_, Nitzan Mordechai)
* mon/HealthMonitor: avoid MON_DOWN for freshly added Monitor (`pr#67323 <https://github.com/ceph/ceph/pull/67323>`_, Anoop C S, Patrick Donnelly)
* mon/MonClient: check stopping for auth request handling (`pr#68508 <https://github.com/ceph/ceph/pull/68508>`_, Patrick Donnelly)
* mon/OSDMonitor: remove unused crush rules after erasure code pools deleted (`pr#69075 <https://github.com/ceph/ceph/pull/69075>`_, Nitzan Mordechai)
* mon: fix ConnectionTracker::notify_rank_removed (`pr#69720 <https://github.com/ceph/ceph/pull/69720>`_, Kamoltat (Junior) Sirivadhna)
* monitoring: Add subvolume dashboard (`pr#67592 <https://github.com/ceph/ceph/pull/67592>`_, Ankush Behl, Aashish Sharma)
* neorados/cls/log: fix infinite trim loop on empty data log shards (`pr#69113 <https://github.com/ceph/ceph/pull/69113>`_, Oguzhan Ozmen)
* node-proxy: atollon hardware monitoring (FCM stats, temperatures, fan speed..) (`pr#69708 <https://github.com/ceph/ceph/pull/69708>`_, Guillaume Abrioux)
* nvmeof: Change the NVMEOF image version to 1.7 (`pr#69980 <https://github.com/ceph/ceph/pull/69980>`_, Gil Bregman)
* nvmeofgw : do not process starting  beacons from GWs in DELETING state (`pr#69025 <https://github.com/ceph/ceph/pull/69025>`_, Leonid Chernin)
* nvmeofgw: delay failback (`pr#69236 <https://github.com/ceph/ceph/pull/69236>`_, Leonid Chernin)
* nvmeofgw:fix forcing unavailable gw exit by sending (`pr#69518 <https://github.com/ceph/ceph/pull/69518>`_, Leonid Chernin)
* os/bluestore: Fix BlueFS WAL envelope mode rendering write buffer misalignment (`pr#68426 <https://github.com/ceph/ceph/pull/68426>`_, Adam Kupczyk, Igor Fedotov)
* osd/ECTransaction: fix truncate+write planning for EC shard sizes (`pr#70249 <https://github.com/ceph/ceph/pull/70249>`_, Alex Ainscow)
* osd/PeeringState: add perf counters for PG rebuild times (`pr#69965 <https://github.com/ceph/ceph/pull/69965>`_, Sridhar Seshasayee)
* osd/PrimaryLogPG: encode an empty data_bl for empty sparse reads (`pr#67357 <https://github.com/ceph/ceph/pull/67357>`_, Ilya Dryomov)
* osd/scheduler: Classify subOp reads according to op priority for mClock (`pr#69773 <https://github.com/ceph/ceph/pull/69773>`_, Sridhar Seshasayee)
* osd/scrub: 'repairing' scrubs allowed at all times (`pr#69160 <https://github.com/ceph/ceph/pull/69160>`_, Ronen Friedman)
* osd: Fix condition for rolling forward pg log entries (`pr#69575 <https://github.com/ceph/ceph/pull/69575>`_, Matty Williams)
* osd: prevent OSDMap::check_health() from asserting due to new OSDs found in subtree (`pr#68865 <https://github.com/ceph/ceph/pull/68865>`_, Radoslaw Zarzynski)
* osdc: deliver neorados completions to associated executor (`pr#69742 <https://github.com/ceph/ceph/pull/69742>`_, Radoslaw Zarzynski, Shilpa Jagannath, Casey Bodley)
* pybind/cephfs, mgr/volumes: introduce non-recursive rmtree(), refactor purge() to use it and add MDS optimizations (`pr#65812 <https://github.com/ceph/ceph/pull/65812>`_, Rishabh Dave)
* python-common: multi-line for yaml (`pr#68579 <https://github.com/ceph/ceph/pull/68579>`_, Timothy Q Nguyen)
* qa/cephfs: increase clones for test_for_6_ongoing_clones (`pr#68645 <https://github.com/ceph/ceph/pull/68645>`_, Rishabh Dave)
* qa/rgw/upgrade: remove rocky from reef upgrade (`pr#69845 <https://github.com/ceph/ceph/pull/69845>`_, Casey Bodley)
* qa/rgw: remove ragweed from verify subsuite (`pr#69115 <https://github.com/ceph/ceph/pull/69115>`_, Casey Bodley)
* qa/standalone: fix/improve bluefs tests (`pr#67885 <https://github.com/ceph/ceph/pull/67885>`_, Igor Fedotov)
* qa/suite/rados/encoder: update release N-2 for ceph-dencoder tests (`pr#67176 <https://github.com/ceph/ceph/pull/67176>`_, Nitzan Mordechai, Kefu Chai)
* qa/suites/nvmeof: set beacon grace and connect panic (`pr#69338 <https://github.com/ceph/ceph/pull/69338>`_, Vallari Agrawal)
* qa/suites/rados: temporarily disable ceph-post-file test (`pr#68610 <https://github.com/ceph/ceph/pull/68610>`_, Laura Flores)
* qa/suites/rbd/valgrind: pin to centos_9.stream instead of rpm_latest (`pr#70131 <https://github.com/ceph/ceph/pull/70131>`_, Ilya Dryomov)
* qa/suites/upgrade: ignore fs down variant (`pr#70403 <https://github.com/ceph/ceph/pull/70403>`_, Patrick Donnelly)
* qa/tasks/keystone: restart mariadb for rocky and alma linux too (`pr#67542 <https://github.com/ceph/ceph/pull/67542>`_, Kyr Shatskyy)
* qa/tasks/mgr: test_module_selftest set influx hostname to avoid warnings (`pr#67801 <https://github.com/ceph/ceph/pull/67801>`_, Nitzan Mordechai)
* qa/tasks/thrashosds-health: fine tune ignorelist for degraded and undersized pgs (`pr#67338 <https://github.com/ceph/ceph/pull/67338>`_, Laura Flores)
* qa/tests: Add client-upgrade-tentacle-umbrella test (`pr#69888 <https://github.com/ceph/ceph/pull/69888>`_, Yuri Weinstein)
* qa: fix nvmeof upgrade from v20.2.0 (`pr#69729 <https://github.com/ceph/ceph/pull/69729>`_, Vallari Agrawal)
* qa: ignore evicted client warnings for singletone bluestore (`pr#69377 <https://github.com/ceph/ceph/pull/69377>`_, Nitzan Mordechai)
* qa: ignore expected MON_DOWN (`pr#68515 <https://github.com/ceph/ceph/pull/68515>`_, Patrick Donnelly)
* qa: pykmip task defaults to ceph fork (`pr#70091 <https://github.com/ceph/ceph/pull/70091>`_, Casey Bodley)
* rbd-mirror: prune obsolete primary mirror snapshots after relocation (`pr#69762 <https://github.com/ceph/ceph/pull/69762>`_, Miki Patel, Prasanna Kumar Kalever)
* Revive nvme module (`pr#67933 <https://github.com/ceph/ceph/pull/67933>`_, Laura Flores, Redouane Kachach, Vallari Agrawal, Avan Thakkar, Tomer Haskalovitch)
* rgw/beast: add ssl_ciphersuites option for tls 1.3 (`pr#69178 <https://github.com/ceph/ceph/pull/69178>`_, Casey Bodley)
* rgw/bucket-logging: handle SigV2 presigned URLs (`pr#68968 <https://github.com/ceph/ceph/pull/68968>`_, Nithya Balachandran)
* rgw/datalog: Remove use of 'detached' in `rgw_log_backing` watch (`pr#69967 <https://github.com/ceph/ceph/pull/69967>`_, Adam C. Emerson)
* rgw/gc: mark rgw_gc_max_objs as startup-only (`pr#68993 <https://github.com/ceph/ceph/pull/68993>`_, Matthew N. Heler)
* rgw/http: use a dedicated mutex for reqs_change_state (`pr#69935 <https://github.com/ceph/ceph/pull/69935>`_, Matthew N. Heler)
* rgw/iam: fix NotEquals handling for multiple values (`pr#67214 <https://github.com/ceph/ceph/pull/67214>`_, liubingrun)
* rgw/iam: match value of Null condition (`pr#68444 <https://github.com/ceph/ceph/pull/68444>`_, Casey Bodley)
* rgw/kafka: add mTLS client certificate auth support for Kafka notifications (`issue#67427 <http://tracker.ceph.com/issues/67427>`_, `pr#69216 <https://github.com/ceph/ceph/pull/69216>`_, Jan Radon, Matthew N. Heler)
* rgw/lc: Warn against changing rgw_lc_max_objs once lifecycle is in use (`pr#69787 <https://github.com/ceph/ceph/pull/69787>`_, Matthew N. Heler)
* rgw/lua: Add Lua functionality for blocking requests (`pr#68599 <https://github.com/ceph/ceph/pull/68599>`_, mertsunacoglu)
* rgw/notification: Prevent reserved_size leak by decrementing overhead on commit/abort (`pr#67576 <https://github.com/ceph/ceph/pull/67576>`_, Krunal Chheda, kchheda3)
* rgw/notify: fix reading the entries in a loop (`pr#66491 <https://github.com/ceph/ceph/pull/66491>`_, Yuval Lifshitz, Nithya Balachandran, N Balachandran)
* rgw/restore: take the hash mod HASH_PRIME when picking a shard (`pr#69607 <https://github.com/ceph/ceph/pull/69607>`_, Matthew N. Heler)
* rgw/rgw_lua_utils: fix memory leak in luaL_error() formatting (`pr#70018 <https://github.com/ceph/ceph/pull/70018>`_, Kefu Chai)
* rgw/s3: fix PutObject's canned_acl comparisons for BlockPublicAcls (`pr#69480 <https://github.com/ceph/ceph/pull/69480>`_, Casey Bodley)
* rgw/sns: ListTopics uses account root arn for policy evaluation (`pr#69273 <https://github.com/ceph/ceph/pull/69273>`_, Casey Bodley)
* rgw: `account rm --purge-data` can delete users/roles/groups/oidcs too (`pr#68059 <https://github.com/ceph/ceph/pull/68059>`_, Casey Bodley)
* rgw: avoid doubled ARN in GetBucketReplication for pre-existing data (`pr#69024 <https://github.com/ceph/ceph/pull/69024>`_, Lumir Sliva)
* rgw: Fix crashes on realm reload (`pr#70262 <https://github.com/ceph/ceph/pull/70262>`_, Lumir Sliva, Adam C. Emerson, Oguzhan Ozmen)
* rgw: fix overflow of outstanding counter in SimpleThrottler (`pr#67692 <https://github.com/ceph/ceph/pull/67692>`_, Xinying Song)
* rgw: implement CopyObject for encrypted objects (`pr#69277 <https://github.com/ceph/ceph/pull/69277>`_, Matthew Heler, Casey Bodley, Matthew N. Heler, Seena Fallah)
* rgw: ListRoles returns "Access Denied" for a regular user with valid allow policy (`pr#68028 <https://github.com/ceph/ceph/pull/68028>`_, Theofilos Mouratidis)
* rgw: return an etag header for all successful complete-multipart (`pr#70108 <https://github.com/ceph/ceph/pull/70108>`_, Matt Benjamin)
* rgw: RGWSI_Notify drains the finisher before deleting RGWWatchers (`pr#66522 <https://github.com/ceph/ceph/pull/66522>`_, Casey Bodley)
* rgw: stop crashing when an admin tries to assume a nonexistent role (`pr#69001 <https://github.com/ceph/ceph/pull/69001>`_, Matthew N. Heler)
* rgw: use local error code in handle_individual_object() (`pr#69740 <https://github.com/ceph/ceph/pull/69740>`_, Casey Bodley)
* rgwlc: fix removal of delete markers (SAL) (`pr#69543 <https://github.com/ceph/ceph/pull/69543>`_, Matt Benjamin)
* test/ceph-helpers: Pass timeout and add timeout for commands in test_pg_scrub (`pr#66888 <https://github.com/ceph/ceph/pull/66888>`_, Nitzan Mordechai)
* test/kafka: support archived kafka versions (`pr#70301 <https://github.com/ceph/ceph/pull/70301>`_, Yuval Lifshitz, Adam C. Emerson)
* test/rgw/notification: fix rabbitmq dependency for rocky10 (`pr#69291 <https://github.com/ceph/ceph/pull/69291>`_, Yuval Lifshitz)
* test: rados singleton-bluestore missing mds for cephtool tests (`pr#68689 <https://github.com/ceph/ceph/pull/68689>`_, Nitzan Mordechai)


v20.2.2 Tentacle
================

This is the second minor release in the Tentacle series. We recommend that all users update to this release.

Release Date
------------

June 16, 2026

Notable Changes
---------------

* Rocky 10 package-based installs are now supported starting with v20.2.2. Please see the `supported platforms <https://docs.ceph.com/en/latest/start/os-recommendations/#platforms>`_ for current and planned support in Ceph.

MDS (Metadata Server)
---------------------

* Segmentation fault fixed due to incorrect queueing of request retries.

OSD (Object Storage Daemon)
---------------------------

* PGLog Missed List: Fixed a bug to ensure the correct version is attached to the missing list when ignoring log entries.
* Data Integrity Asserts: Added assertions to explicitly catch potential corruption in the OSD missing list.

RGW (RADOS Gateway)
-------------------

* Lifecycle Management: Fixed lifecycle transition issues affecting encrypted multipart objects.
* REST & Query Handling: RESTArgs::get_string() now properly URL-decodes incoming query parameters.

RADOS / librados / neorados
---------------------------

* Linger Operations: Rewrote safety checks to eliminate use-after-free vulnerabilities and LingerOp memory leaks when an unwatch operation returns ENOTCONN. Replaced the flawed is_valid_watch() check with a safe linger_by_cookie() lookup which safely manages LingerOp references using intrusive_ptr. Ensured librados linger callbacks hold a persistent reference to LingerOp to protect against races with simultaneous linger_cancel() requests. Configured librados::IoCtxImpl::aio_unwatch() to asynchronously deliver ENOTCONN to AioCompletion instead of returning the error directly.
* Watch/Notify: Fixed neorados notification queue bounds enforcement so that an overflow marker is only appended on the first message exceeding capacity, rather than duplicating it on every subsequent message. Prevented double-cleanup triggers in watch/notify operations when incoming errors arrive after maybe_cleanup() runs. Fixed a bug where notify would lose original error values by ensuring it no longer attempts to decode empty responses. Enhanced io_context shutdown procedures to clear handlers and route cleanly through linger_cancel to avoid use-after-free states.
* Async Utilities: Fixed an issue regarding the improper removal of objects from the async service list.

Dashboard
-----------------

* NVMeoF Revamp: Complete UI overhaul with DHCHAP controller key support, namespace encryption, and secure listeners configuration.
* Pools & RGW: Added stretch cluster validation for pools, fixed RGW restart/stop issues, storage class restrictions, sync policy fixes, and MSR EC Profile support.
* NFS: Toggle visibility for CephFS snapshots, fixed export creation and path value consistency issues

ceph-volume
-----------

* Inventory Scanning: Enhanced inventory discovery logic to automatically skip RAM disk devices (/dev/ram*).

External Block Device (extblkdev)
---------------------------------

* Plugin Stability: Fixed an assertion failure in the FCM plugin when encountering multivolume devices.

Changelog
---------
* (tentacle) ceph-volume: backport PRs 67047 and 67240 (`pr#67343 <https://github.com/ceph/ceph/pull/67343>`_, Guillaume Abrioux, Parfait Detchenou)
* [tentacle] bluestore, extblkdev: Now plugins can raise health warnings (`pr#68663 <https://github.com/ceph/ceph/pull/68663>`_, Adam Kupczyk, Igor Fedotov, Martin Ohmacht)
* Backporting PRs 67236 and 67419 (`pr#67533 <https://github.com/ceph/ceph/pull/67533>`_, Adam King)
* Beacon diff + Stretched cluster (`pr#68347 <https://github.com/ceph/ceph/pull/68347>`_, Leonid Chernin, Samuel Just)
* ceph-volume: include LVM mapper devices in get_devices() (`pr#67989 <https://github.com/ceph/ceph/pull/67989>`_, Guillaume Abrioux)
* ceph-volume: skip /dev/ram\* devices in inventory (`pr#68552 <https://github.com/ceph/ceph/pull/68552>`_, Ujjawal Anand)
* ceph-volume: skip mkfs discard for LVM NVMe OSDs (`pr#68286 <https://github.com/ceph/ceph/pull/68286>`_, Ujjawal Anand)
* ceph-volume: skip redundant NVMe mkfs discards (`pr#67341 <https://github.com/ceph/ceph/pull/67341>`_, Ujjawal Anand)
* ceph-volume: skip virtual cdrom devices in inventory (`pr#68108 <https://github.com/ceph/ceph/pull/68108>`_, Ujjawal Anand)
* ceph.spec.in: replace golang github prometheus with promtool binary path (`pr#68420 <https://github.com/ceph/ceph/pull/68420>`_, Nizamudeen A)
* ceph_mon: Fix shutdown order to destroy Monitor before closing mon store (`pr#68399 <https://github.com/ceph/ceph/pull/68399>`_, Prashant D)
* cephadm: wait for latest osd map after ceph-volume before OSD deploy (`pr#68379 <https://github.com/ceph/ceph/pull/68379>`_, Guillaume Abrioux)
* cephfs: MDCache request cleanup (`pr#66469 <https://github.com/ceph/ceph/pull/66469>`_, Abhishek Lekshmanan)
* Check if `HTTP_X_AMZ_COPY_SOURCE` header is empty (`pr#66027 <https://github.com/ceph/ceph/pull/66027>`_, Suyash Dongre)
* client: adjust `Fb` cap ref count check during synchronous fsync() (`issue#73624 <http://tracker.ceph.com/issues/73624>`_, `pr#65913 <https://github.com/ceph/ceph/pull/65913>`_, Venky Shankar)
* client: crash caused by invalid iterator in _readdir_cache_cb (`pr#65957 <https://github.com/ceph/ceph/pull/65957>`_, Zhansong Gao)
* container/build.sh: add 'rocky-10' suffix if necessary (`pr#67895 <https://github.com/ceph/ceph/pull/67895>`_, Dan Mick)
* container/build.sh: FROM_IMAGE=rockylinux-10 default for >=tentacle backports (`pr#67960 <https://github.com/ceph/ceph/pull/67960>`_, Matan Breizman, David Galloway, John Mulligan, Dan Mick)
* debian: package mgr/smb in ceph-mgr-modules-core (`pr#67510 <https://github.com/ceph/ceph/pull/67510>`_, Roland Sommer)
* debian: remove invoke-rc.d calls from postrm scripts (`pr#67354 <https://github.com/ceph/ceph/pull/67354>`_, Kefu Chai)
* debian: remove stale distutils override from py3dist-overrides (`pr#68276 <https://github.com/ceph/ceph/pull/68276>`_, Thomas Lamprecht, Max R. Carrara, Kefu Chai)
* doc: Batch backport for start/hardware-recommendations.rst (`pr#67907 <https://github.com/ceph/ceph/pull/67907>`_, Anthony D'Atri, Marc Methot, Pierre Riteau, Ville Ojamo)
* extblkdev: Fix FCM plugin asserting on multivolume devices (`pr#68877 <https://github.com/ceph/ceph/pull/68877>`_, Adam Kupczyk)
* found duplicate series for the match group {fs_id="-1"} (`pr#68369 <https://github.com/ceph/ceph/pull/68369>`_, bst2002git)
* Implement Admin REST APIs for Setting Account Quota (`pr#66905 <https://github.com/ceph/ceph/pull/66905>`_, Nicholas Liu, Jiffin Tony Thottan)
* kv/RocksDB: Add instrumentation to BinnedLRUCache (`pr#67349 <https://github.com/ceph/ceph/pull/67349>`_, Adam Kupczyk)
* libcephsqlite: ensure atexit handlers are registered after openssl (`pr#68263 <https://github.com/ceph/ceph/pull/68263>`_, Patrick Donnelly)
* librbd/cache/pwl: WriteLogOperationSet::cell can be garbage (`pr#67705 <https://github.com/ceph/ceph/pull/67705>`_, Ilya Dryomov)
* librbd/migration/QCOWFormat: avoid use-after-free in execute_request() (`pr#68188 <https://github.com/ceph/ceph/pull/68188>`_, Ilya Dryomov)
* librbd/mirror: detect trashed snapshots in UnlinkPeerRequest (`pr#67583 <https://github.com/ceph/ceph/pull/67583>`_, Ilya Dryomov)
* librbd: avoid losing sparseness in read_parent() (`pr#68463 <https://github.com/ceph/ceph/pull/68463>`_, Ilya Dryomov)
* librbd: don't complete ImageUpdateWatchers::shut_down() prematurely (`pr#67581 <https://github.com/ceph/ceph/pull/67581>`_, Ilya Dryomov)
* librbd: rbd_aio_write_with_crc32c (`pr#68038 <https://github.com/ceph/ceph/pull/68038>`_, Alexander Indenbaum)
* mds: add ref counting to LogSegment (`pr#68439 <https://github.com/ceph/ceph/pull/68439>`_, Milind Changire)
* mds: add retry request to MDSRank wait queue rather via finisher (`issue#76031 <http://tracker.ceph.com/issues/76031>`_, `pr#68905 <https://github.com/ceph/ceph/pull/68905>`_, Venky Shankar)
* mds: scrub pins more inodes than the mds_cache_memory_limit (`pr#67808 <https://github.com/ceph/ceph/pull/67808>`_, Md Mahamudur Rahaman Sajib)
* mds: use SimpleLock::WAIT_ALL for wait mask (`pr#68313 <https://github.com/ceph/ceph/pull/68313>`_, Patrick Donnelly)
* mgr/cephadm: Add KMIP server support for NVMeoF gateway (`pr#68086 <https://github.com/ceph/ceph/pull/68086>`_, Gil Bregman)
* mgr/cephadm: add rbd_with_crc32c parameter to nvmeof service spec (`pr#66933 <https://github.com/ceph/ceph/pull/66933>`_, Alexander Indenbaum)
* mgr/cephadm: fix mgmt-gateway startup on IPv6 VIP (`pr#68387 <https://github.com/ceph/ceph/pull/68387>`_, Kobi Ginon)
* mgr/cephadm: include cluster FSID in root CA Common Name (CN) (`pr#64692 <https://github.com/ceph/ceph/pull/64692>`_, Redouane Kachach, Kushal Deb)
* mgr/cephadm: serialize OSD class before returning for OSD rm status (`pr#69226 <https://github.com/ceph/ceph/pull/69226>`_, Adam King)
* mgr/DaemonServer: Implement ok-to-upgrade command (`pr#66948 <https://github.com/ceph/ceph/pull/66948>`_, Sridhar Seshasayee)
* mgr/DaemonServer: Limit search for OSDs to upgrade within the crush bucket (`pr#68350 <https://github.com/ceph/ceph/pull/68350>`_, Sridhar Seshasayee)
* mgr/dashboard : Add bottom padding for dashboard screens (`pr#68523 <https://github.com/ceph/ceph/pull/68523>`_, Abhishek Desai)
* mgr/dashboard : add stretch cluster validation for pools form (`pr#68476 <https://github.com/ceph/ceph/pull/68476>`_, Afreen Misbah, Abhishek Desai)
* mgr/dashboard : Fix RGW restart/stop issue (`pr#68554 <https://github.com/ceph/ceph/pull/68554>`_, Abhishek Desai)
* mgr/dashboard : fix-non-versioning-bucket-issue (`pr#68520 <https://github.com/ceph/ceph/pull/68520>`_, Abhishek Desai)
* mgr/dashboard : Fixes EC profile used pool empty (`pr#68730 <https://github.com/ceph/ceph/pull/68730>`_, Abhishek Desai)
* mgr/dashboard : Restrict create storage class with existing name (`pr#68475 <https://github.com/ceph/ceph/pull/68475>`_, Abhishek Desai)
* mgr/dashboard: [RGW-NFS]: User level export creation via UI fails with 500 - Internal Server Error (`pr#67013 <https://github.com/ceph/ceph/pull/67013>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: [snap-visibility]Edit Client config option remains stuck in loading when nfs user is configured (`pr#68542 <https://github.com/ceph/ceph/pull/68542>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: [storage-class]: Deleting local storage class from UI does not remove its entry from zone (`pr#67949 <https://github.com/ceph/ceph/pull/67949>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: Add DHCHAP controller key to NVME host commands (`pr#67600 <https://github.com/ceph/ceph/pull/67600>`_, Gil Bregman)
* mgr/dashboard: add helper text to bucket form > policy and other spacing fixes (`pr#67871 <https://github.com/ceph/ceph/pull/67871>`_, Naman Munet)
* mgr/dashboard: Add location to gateway info command in NVMeoF CLI (`pr#68345 <https://github.com/ceph/ceph/pull/68345>`_, Gil Bregman)
* mgr/dashboard: Add namespace encryption support to NVMeoF CLI (`pr#68339 <https://github.com/ceph/ceph/pull/68339>`_, Gil Bregman)
* mgr/dashboard: Add nvmeof_top_cli service (`pr#67566 <https://github.com/ceph/ceph/pull/67566>`_, Vallari Agrawal)
* mgr/dashboard: Add option to edit zone with keys/ (`pr#68317 <https://github.com/ceph/ceph/pull/68317>`_, Aashish Sharma)
* mgr/dashboard: Add option to set motd via api (`pr#68678 <https://github.com/ceph/ceph/pull/68678>`_, Aashish Sharma)
* mgr/dashboard: Add overview page (`pr#67840 <https://github.com/ceph/ceph/pull/67840>`_, Afreen Misbah, Devika Babrekar, Aashish Sharma, Abhishek Desai, Naman Munet, Nizamudeen A)
* mgr/dashboard: Add port and secure-listeners to subsystem add NVMeoF CLI command (`pr#68370 <https://github.com/ceph/ceph/pull/68370>`_, Vallari Agrawal, Gil Bregman)
* mgr/dashboard: Add restore events in notification screen (`pr#67912 <https://github.com/ceph/ceph/pull/67912>`_, pujashahu, pujaoshahu)
* mgr/dashboard: Add secure and verify-host-name to "listener add" on NVMeoF CLI (`pr#67799 <https://github.com/ceph/ceph/pull/67799>`_, Gil Bregman)
* mgr/dashboard: Adding rados ns option into add_ns_req (`pr#67470 <https://github.com/ceph/ceph/pull/67470>`_, gadi-didi)
* mgr/dashboard: Allow empty port value when adding a listener in NVMEoF CLI (`pr#68766 <https://github.com/ceph/ceph/pull/68766>`_, Gil Bregman)
* mgr/dashboard: Batch backport nvmeof revamp (`pr#67839 <https://github.com/ceph/ceph/pull/67839>`_, Afreen Misbah, Nizamudeen A, Sagar Gopale, pujaoshahu, Puja Shahu, Ville Ojamo)
* mgr/dashboard: Bump lodash (`pr#68695 <https://github.com/ceph/ceph/pull/68695>`_, Afreen Misbah)
* mgr/dashboard: bump nvmeof submodule to 1.6.5 (`pr#67326 <https://github.com/ceph/ceph/pull/67326>`_, Vallari Agrawal, Tomer Haskalovitch)
* mgr/dashboard: carbonize-osd-flags-modal (`pr#68133 <https://github.com/ceph/ceph/pull/68133>`_, Afreen Misbah, Sagar Gopale)
* mgr/dashboard: Difference in "path" value observed when rgw user level export created via dashboard vs cli (`pr#68583 <https://github.com/ceph/ceph/pull/68583>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: fix subvolume group corruption from smb share form (`pr#68103 <https://github.com/ceph/ceph/pull/68103>`_, Nizamudeen A)
* mgr/dashboard: Fix tags in subvolume list and subvolume groups list (`pr#68382 <https://github.com/ceph/ceph/pull/68382>`_, pujaoshahu)
* mgr/dashboard: Making 'ISA' as default plugin for EC profiles created through dashboard (`pr#68373 <https://github.com/ceph/ceph/pull/68373>`_, Devika Babrekar)
* mgr/dashboard: mgr/dashboard: Carbonize Realm Name and Token block in Multi-site Replication Wizard (`pr#68546 <https://github.com/ceph/ceph/pull/68546>`_, Sagar Gopale)
* mgr/dashboard: Misleading warning when no eligible devices are available for OSD creation (`pr#67637 <https://github.com/ceph/ceph/pull/67637>`_, Naman Munet)
* mgr/dashboard: nfs export creation fails with obj deserialization (`pr#67564 <https://github.com/ceph/ceph/pull/67564>`_, Nizamudeen A)
* mgr/dashboard: NFS: Toggle visibility of CephFS snapshots (`pr#67636 <https://github.com/ceph/ceph/pull/67636>`_, Afreen Misbah, Dnyaneshwari Talwekar)
* mgr/dashboard: Option to select archive option while Import Multi-site Token (`pr#68513 <https://github.com/ceph/ceph/pull/68513>`_, Aashish Sharma)
* mgr/dashboard: remove sync_from entry when sync_from_all is true (`pr#68536 <https://github.com/ceph/ceph/pull/68536>`_, Aashish Sharma)
* mgr/dashboard: Rename Alert breadcrumb to Alert Rules (`pr#68238 <https://github.com/ceph/ceph/pull/68238>`_, Sagar Gopale)
* mgr/dashboard: sync policy created for a bucket in Object >> Multi-site >> Sync-policy, is not reflecting under bucket's replication (`pr#68512 <https://github.com/ceph/ceph/pull/68512>`_, Naman Munet)
* mgr/dashboard:Adding MSR EC Profile via dashboard (`pr#68349 <https://github.com/ceph/ceph/pull/68349>`_, Devika Babrekar)
* mgr/smb: fix error handling for fundamental resource parsing (`pr#65861 <https://github.com/ceph/ceph/pull/65861>`_, John Mulligan)
* mgr/test_orchestrator: fixing daemon_action method signature (`pr#69231 <https://github.com/ceph/ceph/pull/69231>`_, Redouane Kachach)
* mgr: add config to load modules in main interpreter instead of subinterpreter (`pr#67515 <https://github.com/ceph/ceph/pull/67515>`_, Nitzan Mordhai, Nitzan Mordechai, Samuel Just)
* mgr: ensure that all modules have started before advertising active mgr (`pr#67850 <https://github.com/ceph/ceph/pull/67850>`_, Laura Flores)
* mgr: fix continous smb MgrDBNotReady (`pr#68598 <https://github.com/ceph/ceph/pull/68598>`_, Pedro Gonzalez Gomez)
* mgr: fix PyObject\* refcounting in TTLCache and cleanup logic (`pr#66482 <https://github.com/ceph/ceph/pull/66482>`_, Nitzan Mordechai)
* mgr: guard close_section calls in get_perf_schema_python (`pr#69436 <https://github.com/ceph/ceph/pull/69436>`_, Lumir Sliva)
* mgr: isolated CherryPy to prevent global state sharing (`pr#67465 <https://github.com/ceph/ceph/pull/67465>`_, Nizamudeen A, Anmol Babu)
* mon [stretch-mode]: Allow a max bucket weight diff threshold (`pr#67790 <https://github.com/ceph/ceph/pull/67790>`_, Kamoltat Sirivadhna, Kamoltat (Junior) Sirivadhna)
* mon/AuthMonitor: add osd w cap for superuser client (`pr#68314 <https://github.com/ceph/ceph/pull/68314>`_, Venky Shankar, Patrick Donnelly)
* monitoring: Fix application overview to show Raw used (`pr#68794 <https://github.com/ceph/ceph/pull/68794>`_, Ankush Behl)
* mr/dashboard: remove rgw_servers filter from radosgw-sync-overview grafana dashboard (`pr#68604 <https://github.com/ceph/ceph/pull/68604>`_, Aashish Sharma)
* neorados: Fix Neorados CephContext leak (`pr#67513 <https://github.com/ceph/ceph/pull/67513>`_, Adam C. Emerson)
* neorados: specify alignments for aligned_storage (`pr#67512 <https://github.com/ceph/ceph/pull/67512>`_, Casey Bodley)
* neorados: Various Fixes to Watch/Notify (`pr#68776 <https://github.com/ceph/ceph/pull/68776>`_, Adam C. Emerson, Casey Bodley)
* node-proxy: major refactor and various fixes (`pr#67418 <https://github.com/ceph/ceph/pull/67418>`_, Guillaume Abrioux)
* nvmeof: Change the NVMEOF image version to 1.6 (`pr#68415 <https://github.com/ceph/ceph/pull/68415>`_, Gil Bregman)
* nvmeofgw: fix issue of delete all gws from the pool/group (`pr#67942 <https://github.com/ceph/ceph/pull/67942>`_, Leonid Chernin)
* orch/cephadm: fix osd.default creation (`pr#68121 <https://github.com/ceph/ceph/pull/68121>`_, Guillaume Abrioux)
* os/bluestore: track compression\_\*blob_size\* parameters for online update (`pr#67888 <https://github.com/ceph/ceph/pull/67888>`_, Igor Fedotov)
* os/bluestore:fix bluestore_volume_selection_reserved_factor usage (`pr#66837 <https://github.com/ceph/ceph/pull/66837>`_, Igor Fedotov)
* osd/scrub: support an operator-abort command (`pr#67031 <https://github.com/ceph/ceph/pull/67031>`_, Ronen Friedman)
* osd: add pg-upmap-primary to clean_pg_upmaps (`pr#67407 <https://github.com/ceph/ceph/pull/67407>`_, Laura Flores)
* osd: Allow multiple objects with same version in missing list (`pr#69450 <https://github.com/ceph/ceph/pull/69450>`_, Alex Ainscow)
* osd: Avoid assertion on empty object read when reading multiple objects (`pr#68714 <https://github.com/ceph/ceph/pull/68714>`_, Alex Ainscow)
* osd: Avoid pwlc spanning intervals (`pr#68708 <https://github.com/ceph/ceph/pull/68708>`_, Bill Scales)
* osd: Change rmissing map key from version_t to eversion_t (`pr#68716 <https://github.com/ceph/ceph/pull/68716>`_, Alex Ainscow)
* osd: Deleting PG should discard pwlc (`pr#68709 <https://github.com/ceph/ceph/pull/68709>`_, Bill Scales)
* osd: FastEC: always update pwlc epoch when activating (`pr#68710 <https://github.com/ceph/ceph/pull/68710>`_, Bill Scales)
* osd: Fix bug when calculating min_peer_features (`pr#69159 <https://github.com/ceph/ceph/pull/69159>`_, Bill Scales)
* osd: Fix incorrect rollback logic for partial write OI (`pr#68715 <https://github.com/ceph/ceph/pull/68715>`_, Alex Ainscow)
* osd: PGLog Attach correct version to missing list when ignoring log entries (`pr#68718 <https://github.com/ceph/ceph/pull/68718>`_, Alex Ainscow)
* osd: Twiddle should create a full sized vector for optimized EC (`pr#68717 <https://github.com/ceph/ceph/pull/68717>`_, Alex Ainscow)
* pybind/mgr: call new _ceph_exit for killpoints (`pr#68518 <https://github.com/ceph/ceph/pull/68518>`_, Patrick Donnelly)
* pybind/mgr: update modules to use independent CLICommand subtypes with distinct COMMAND attributes (`pr#67511 <https://github.com/ceph/ceph/pull/67511>`_, Kefu Chai, Samuel Just)
* qa/cephadm: derive container image from cephadm release (`pr#68328 <https://github.com/ceph/ceph/pull/68328>`_, Lumir Sliva)
* qa/cephfs: lua to respect missing kernel in yaml (`pr#67293 <https://github.com/ceph/ceph/pull/67293>`_, Kyr Shatskyy)
* qa/cephfs: treat "implicit declaration of function" for blogbench workunit for newer gcc version (`issue#75380 <http://tracker.ceph.com/issues/75380>`_, `pr#68820 <https://github.com/ceph/ceph/pull/68820>`_, Venky Shankar)
* qa/distros: add rocky 10.0 as supported distro/container host (`pr#68569 <https://github.com/ceph/ceph/pull/68569>`_, Patrick Donnelly, Casey Bodley, Adam King, David Galloway)
* qa/radosgw_admin: replace boto2 with boto3 (`pr#68739 <https://github.com/ceph/ceph/pull/68739>`_, Adam C. Emerson, Casey Bodley)
* qa/rgw/multisite: remove duplicate test_suspended_delete_marker_incremental_sync (`pr#68846 <https://github.com/ceph/ceph/pull/68846>`_, Oguzhan Ozmen)
* qa/rgw/upgrade: symlinks are explicit about distro versions (`pr#68057 <https://github.com/ceph/ceph/pull/68057>`_, Casey Bodley)
* qa/rgw: Revive crypt kmip (`pr#68371 <https://github.com/ceph/ceph/pull/68371>`_, Kyr Shatskyy)
* qa/suites/fs: fix extraneous distro links (`pr#69251 <https://github.com/ceph/ceph/pull/69251>`_, Patrick Donnelly)
* qa/suites/upgrade: ignore osd in unknown state (`pr#69307 <https://github.com/ceph/ceph/pull/69307>`_, Patrick Donnelly)
* qa/suites/upgrade: ignore undersized PG during stress splits (`pr#69310 <https://github.com/ceph/ceph/pull/69310>`_, Patrick Donnelly)
* qa/suites/upgrade: update upgrade paths and exclude rocky10 from non-supported distros (`pr#68660 <https://github.com/ceph/ceph/pull/68660>`_, Yaarit Hatuka, Laura Flores)
* qa/suites: remove centos restriction from valgrind yaml (`issue#18126 <http://tracker.ceph.com/issues/18126>`_, `issue#20360 <http://tracker.ceph.com/issues/20360>`_, `pr#67519 <https://github.com/ceph/ceph/pull/67519>`_, Samuel Just)
* qa/suites: use tagged version of reef (`pr#68357 <https://github.com/ceph/ceph/pull/68357>`_, Laura Flores)
* qa/tasks/backfill_toofull.py: Fix assert failures with & without compression (`pr#68118 <https://github.com/ceph/ceph/pull/68118>`_, Sridhar Seshasayee)
* qa/tasks/keystone: upgrade keystone to 2025.2 (`pr#67757 <https://github.com/ceph/ceph/pull/67757>`_, Kyr Shatskyy)
* qa/tasks/quiescer: remove racy assertion (`pr#68510 <https://github.com/ceph/ceph/pull/68510>`_, Patrick Donnelly)
* qa/tasks: capture CommandCrashedError when running nvme list cmd (`pr#69232 <https://github.com/ceph/ceph/pull/69232>`_, Redouane Kachach)
* qa/tasks: make rbd_mirror_thrash inherit from ThrasherGreenlet (`pr#67795 <https://github.com/ceph/ceph/pull/67795>`_, Ilya Dryomov)
* qa/tasks: update egrep to 'grep -E' (`pr#67518 <https://github.com/ceph/ceph/pull/67518>`_, Nitzan Mordechai, Samuel Just)
* qa/workunits/ceph-helpers-root: Add Rocky support for install packages (`pr#67507 <https://github.com/ceph/ceph/pull/67507>`_, Nitzan Mordechai)
* qa/workunits/rbd: drop racy assert in test_tasks_recovery() (`pr#68190 <https://github.com/ceph/ceph/pull/68190>`_, Ilya Dryomov)
* qa/workunits: Add updated kernel archive URL (`pr#68169 <https://github.com/ceph/ceph/pull/68169>`_, Brad Hubbard)
* qa: add 'refresh' config to cephadm.wait_for_service (`pr#67038 <https://github.com/ceph/ceph/pull/67038>`_, Vallari Agrawal)
* qa: add MDS_INSUFFICIENT_STANDBY to ignorelist (`pr#69036 <https://github.com/ceph/ceph/pull/69036>`_, Patrick Donnelly)
* qa: Add nvmeof upgrade from v20.2.0 (`pr#68149 <https://github.com/ceph/ceph/pull/68149>`_, Vallari Agrawal)
* qa: allow multiple mgr sessions during eviction test (`pr#68316 <https://github.com/ceph/ceph/pull/68316>`_, Patrick Donnelly)
* qa: cephfs suite changes for rocky (`pr#68374 <https://github.com/ceph/ceph/pull/68374>`_, Patrick Donnelly)
* qa: Fix coredumps caused by udisks (`pr#67526 <https://github.com/ceph/ceph/pull/67526>`_, Vallari Agrawal)
* qa: Fix nvmeof 'errors during thrashing' (`pr#68148 <https://github.com/ceph/ceph/pull/68148>`_, Vallari Agrawal)
* qa: fix setting rbd_sparse_read_threshold_bytes in test_migration_clone() (`pr#68617 <https://github.com/ceph/ceph/pull/68617>`_, Ilya Dryomov)
* qa: fix TypeError in delay (`pr#67617 <https://github.com/ceph/ceph/pull/67617>`_, Jos Collin)
* qa: fixing cephadm mgmt-gateway test to remove openssl dependency (`pr#67820 <https://github.com/ceph/ceph/pull/67820>`_, Redouane Kachach)
* qa: ignore cephadm failed daemon warnings during thrashing (`pr#69309 <https://github.com/ceph/ceph/pull/69309>`_, Patrick Donnelly)
* qa: ignore POOL_FULL for rbd tests exercising full pools (`pr#69304 <https://github.com/ceph/ceph/pull/69304>`_, Patrick Donnelly)
* qa: install nvme-cli only if distro remains rocky10 (`pr#69252 <https://github.com/ceph/ceph/pull/69252>`_, Patrick Donnelly)
* qa: krbd_rxbounce.sh: do more reads to generate more errors (`pr#67455 <https://github.com/ceph/ceph/pull/67455>`_, Ilya Dryomov)
* qa: Leak_StillReachable RocksDB error_handler (`pr#68524 <https://github.com/ceph/ceph/pull/68524>`_, Nitzan Mordechai)
* qa: rbd_mirror_fsx_compare.sh doesn't error out as expected (`pr#67797 <https://github.com/ceph/ceph/pull/67797>`_, Ilya Dryomov)
* qa: Remove cephadm e2e tests from teuthology (`pr#68818 <https://github.com/ceph/ceph/pull/68818>`_, Afreen Misbah)
* qa: resolve py3.12 regression for random.sample (`pr#68315 <https://github.com/ceph/ceph/pull/68315>`_, Patrick Donnelly)
* qa: suppress false positive delete map mismatch errors (`pr#68431 <https://github.com/ceph/ceph/pull/68431>`_, Casey Bodley, Nitzan Mordechai)
* qa: suppress MismatchedFree operator delete RocksDB (`pr#67508 <https://github.com/ceph/ceph/pull/67508>`_, Nitzan Mordechai)
* rgw/beast: use strand executor for timeout timer to prevent concurrent socket access (`pr#68506 <https://github.com/ceph/ceph/pull/68506>`_, Oguzhan Ozmen)
* rgw/lc: Do not delete DM if its at end of pagination list (`pr#67573 <https://github.com/ceph/ceph/pull/67573>`_, kchheda3)
* rgw/multisite: check the local bucket's versioning status when replicating deletion from remote (`pr#66168 <https://github.com/ceph/ceph/pull/66168>`_, Jane Zhu)
* RGW/multisite: fix bucket-full-sync infinite loop caused by stale bucket_list_result reuse (`pr#67923 <https://github.com/ceph/ceph/pull/67923>`_, Oguzhan Ozmen)
* RGW/Multisite: fix uninitialized LatencyMonitor causing spurious "OSD cluster is overloaded" warning (`pr#68803 <https://github.com/ceph/ceph/pull/68803>`_, Oguzhan Ozmen)
* rgw/s3: Always include x-amz-content-sha256 header in AWS v4 signatures (`pr#66358 <https://github.com/ceph/ceph/pull/66358>`_, Shilpa Jagannath, Matthew N. Heler)
* rgw/tests: add os-specific java 1.7 install commands to keycloak task (`pr#67982 <https://github.com/ceph/ceph/pull/67982>`_, J. Eric Ivancich)
* rgw/website: preserve nameservers for future use in dnsmasq (`pr#67061 <https://github.com/ceph/ceph/pull/67061>`_, Kyr Shatskyy)
* rgw/zone: remove duplicated startup logic in RGWSI_Zone (`pr#66300 <https://github.com/ceph/ceph/pull/66300>`_, Casey Bodley)
* rgw: bucket logging fixes (`pr#66769 <https://github.com/ceph/ceph/pull/66769>`_, Nithya Balachandran, N Balachandran, Yuval Lifshitz, Casey Bodley)
* RGW: Change prerequest hook to run after authorization process (`pr#68594 <https://github.com/ceph/ceph/pull/68594>`_, Emin Sunacoglu)
* rgw: discard olh\_ attributes when copying object from a versioning-suspended bucket to a versioning-disabled bucket (`pr#65557 <https://github.com/ceph/ceph/pull/65557>`_, Jane Zhu)
* rgw: fix 'bucket stats' when bucket index doesn't exist (`pr#68505 <https://github.com/ceph/ceph/pull/68505>`_, Casey Bodley)
* rgw: fix lifecycle transition of encrypted multipart objects (`pr#68826 <https://github.com/ceph/ceph/pull/68826>`_, Marcus Watts)
* rgw: handle plain-text object tags in RGWObjTags::decode() (`pr#67927 <https://github.com/ceph/ceph/pull/67927>`_, Oguzhan Ozmen)
* rgw: java s3-tests change setting of JAVA_HOME (`pr#68226 <https://github.com/ceph/ceph/pull/68226>`_, J. Eric Ivancich)
* rgw: read_obj_policy() consults s3:prefix when deciding between 403/404 (`pr#68651 <https://github.com/ceph/ceph/pull/68651>`_, Casey Bodley)
* RGW: remove custom copy constructor for RGWObjectCtx and enforce no copy/move (`pr#67440 <https://github.com/ceph/ceph/pull/67440>`_, Oguzhan Ozmen)
* src/ceph-volume: fast device unavailable as error (`pr#67916 <https://github.com/ceph/ceph/pull/67916>`_, Timothy Q Nguyen)
* test/rgw/kafka: fix kafka relase to more recent one (`pr#67993 <https://github.com/ceph/ceph/pull/67993>`_, Yuval Lifshitz)
* test/rgw/lua: ignore hours for zero mtime (`pr#67468 <https://github.com/ceph/ceph/pull/67468>`_, Kyr Shatskyy)
* test/rgw/notification: do not use netstat in the code (`pr#68142 <https://github.com/ceph/ceph/pull/68142>`_, Yuval Lifshitz)
* test/rgw/notification: fix the cloudevents package version (`pr#68704 <https://github.com/ceph/ceph/pull/68704>`_, Yuval Lifshitz, Adam C. Emerson)
* test/rgw: remove depracated boto dependency (`pr#68344 <https://github.com/ceph/ceph/pull/68344>`_, Yuval Lifshitz)
* test: use json_extract instead of awkward json_tree (`pr#67321 <https://github.com/ceph/ceph/pull/67321>`_, Patrick Donnelly)
* This change introduces the shared memory communication (SMC-D) for the cluster network (`pr#68254 <https://github.com/ceph/ceph/pull/68254>`_, Aliaksei Makarau)
* tools/ceph-kvstore-tool: fix crash on db close (`pr#68406 <https://github.com/ceph/ceph/pull/68406>`_, Igor Fedotov, Max Kellermann)
* upgrade suites update for Rocky10 and missing centos (`pr#68733 <https://github.com/ceph/ceph/pull/68733>`_, Nitzan Mordechai)

v20.2.1 Tentacle
================

This is the first minor release in the Tentacle series. We recommend that all users update to this release.

Release Date
------------

April 06, 2026

Notable Changes
---------------

OSD / BlueStore
---------------

* EC Recovery: Fixed a length calculation bug in erase_after_ro_offset() that caused empty shards to retain data, leading to shard_size >= tobj_size assertion failures when recovering small objects in EC pools.
* BlueFS Volume Selector: Updated the BlueFS volume selector to properly account for file size changes when recovering the WAL in envelope mode.
* BlueFS: Fixed a bug where stat() missed the actual file size update after indexing WAL envelope files.

Monitor (mon)
-------------

* Fast EC Restrictions: Denied the ability to enable EC optimizations ("fast EC") for non-4K-aligned chunk sizes. Unaligned chunk sizes handled by fast EC perform poorly and suffer from bugs, so attempts to force this configuration are now rejected.
* Peering: Ensured ceph pg repeer proposes a correctly sized pg temp, as optimized EC cannot cope with mismatched sizes.
* NVMeoF Gateway: Added a new nvme-gw listeners command to display all existing listeners (including auto-listeners) inside a pool/group.
* NVMeoF Failover: Overhauled the NVMeoF Gateway fast-failover logic. Beacon timeouts are now evaluated within prepare_beacon to support shorter intervals, and the mechanism for detecting monitor slowness was improved.

librbd & rbd-mirror
-------------------

* RBD: Introduced a new ``RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT`` policy for ``rbd_lock_acquire()``. This is a low-level interface intended to allow a peer to grab exclusive lock manually for short periods of time with other peers pausing their activity and waiting for the lock to be released rather than instantly aborting I/O and returning an error. It's possible to switch from ``RBD_LOCK_MODE_EXCLUSIVE`` to ``RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT`` policy and vice versa even if the lock is already held.

Ceph Object Gateway (RGW)
-------------------------

* Multi-Part Operations: Fixed conditional validation handling in MultiWrite, Delete, and MultiDelete workflows.

mgr/dashboard
-------------

* UI Navigation: Redesigned the main landing page; the "Dashboard" navigation item was renamed to "Overview" and uses a new carbonized productive card layout.
* NVMeoF Management: Added the nvmeof get_subsystems CLI command, fixed JSON output indentation for NVMeoF CLI commands, and reverted the server_addr API parameter back to traddr for consistency.
* Hosts View: Fixed a bug causing the IP addresses of hosts to be hidden on the Hosts page due to an issue with fact merging.
* Forms & Modals: Standardized forms onto the Carbon Design System, including the pools form, service form, multi-site realm token export modal, delete zone modal, and password change forms.
* Form Validation: Generalized form error handling and validations using a new cdValidate directive.

mgr/cephadm
-----------

* Monitoring Stack: Bumped the default container image versions for the monitoring stack: Prometheus to v3.6.0, Node-exporter to v1.9.1, Alertmanager to v0.28.1, and Grafana to v12.2.0.

Security Changes
----------------

* Monitoring Stack Images: Updated Prometheus, Alertmanager, and Grafana container image versions, picking up upstream security and stability fixes.

Configuration Changes
---------------------

* ``bluefs_check_volume_selector_on_mount``: The previous bluefs_check_volume_selector_on_umount debug setting was renamed and repurposed. It now checks for volume selector inconsistencies on both mount and unmount phases.

* ``mon_nvmeofgw_beacon_grace``: The default grace period before marking a gateway as failed has been reduced from 10 seconds to 7 seconds for faster failover.

* ``nvmeof_mon_client_tick_period``: The default beacon tick interval has been lowered from 2 seconds to 1 second.


Changelog
---------

* [rgw][tentacle] backport of cloud-restore related PRs (`pr#65830 <https://github.com/ceph/ceph/pull/65830>`_, Soumya Koduri)
* Add normalization and casesensitive options to the subvolume group creation command (`pr#65564 <https://github.com/ceph/ceph/pull/65564>`_, Venky Shankar, Xavi Hernandez)
* auth: msgr2 can return incorrect allowed_modes through AuthBadMethodFrame (`pr#65336 <https://github.com/ceph/ceph/pull/65336>`_, Miki Patel)
* backports variants improvements and Dockerfile.build changes (`pr#66010 <https://github.com/ceph/ceph/pull/66010>`_, John Mulligan, Zack Cerza)
* Beacon diff (`pr#66958 <https://github.com/ceph/ceph/pull/66958>`_, Leonid Chernin, Samuel Just)
* blk/kernel: bring "bdev_async_discard" config parameter back (`pr#65609 <https://github.com/ceph/ceph/pull/65609>`_, Igor Fedotov)
* blk/kernel: improve DiscardThread life cycle (`pr#65213 <https://github.com/ceph/ceph/pull/65213>`_, Igor Fedotov)
* bluestore/BlueFS: fix bytes_written_slow counter with aio_write (`pr#66355 <https://github.com/ceph/ceph/pull/66355>`_, chungfengz)
* build-with-container: add argument groups to organize options (`pr#65628 <https://github.com/ceph/ceph/pull/65628>`_, John Mulligan)
* build-with-container: build image variants (`pr#65946 <https://github.com/ceph/ceph/pull/65946>`_, John Mulligan)
* ceph-mixin: Update monitoring mixin (`pr#65692 <https://github.com/ceph/ceph/pull/65692>`_, Aashish Sharma, SuperQ, Ankush Behl)
* ceph-volume: fix UdevData initialisation from empty /run/udev/data/\* file (`pr#65923 <https://github.com/ceph/ceph/pull/65923>`_, Matteo Paramatti)
* ceph-volume: lvm.Lvm.setup_metadata_devices refactor (`pr#65925 <https://github.com/ceph/ceph/pull/65925>`_, Guillaume Abrioux)
* ceph-volume: support additional dmcrypt params (`pr#65544 <https://github.com/ceph/ceph/pull/65544>`_, Guillaume Abrioux)
* ceph-volume: use udev data instead of LVM subprocess in get_devices() (`pr#65921 <https://github.com/ceph/ceph/pull/65921>`_, Guillaume Abrioux)
* ceph_release, doc/dev: update tentacle as stable release (`pr#65988 <https://github.com/ceph/ceph/pull/65988>`_, Laura Flores)
* cephadm, debian/rules: Use system packages for cephadm bundled dependencies (`pr#66256 <https://github.com/ceph/ceph/pull/66256>`_, Kefu Chai)
* cephadm: fix building rpm-sourced cephadm zippapp on el10 (`pr#65292 <https://github.com/ceph/ceph/pull/65292>`_, John Mulligan)
* cephadm: set default image for tentacle release (`pr#65719 <https://github.com/ceph/ceph/pull/65719>`_, Adam King)
* cephadm: support custom distros by falling back to ID_LIKE (`pr#65696 <https://github.com/ceph/ceph/pull/65696>`_, bachmanity1)
* cephfs-journal-tool: Journal trimming issue (`pr#65601 <https://github.com/ceph/ceph/pull/65601>`_, Kotresh HR)
* client: fix async/sync I/O stalling due to buffer list exceeding INT_MAX (`pr#65256 <https://github.com/ceph/ceph/pull/65256>`_, Dhairya Parmar)
* client: fix dump_mds_requests to valid json format (`issue#73639 <http://tracker.ceph.com/issues/73639>`_, `pr#66156 <https://github.com/ceph/ceph/pull/66156>`_, haoyixing)
* client: fix unmount hang after lookups (`pr#65254 <https://github.com/ceph/ceph/pull/65254>`_, Dhairya Parmar)
* client: use path supplied in statfs (`pr#65132 <https://github.com/ceph/ceph/pull/65132>`_, Christopher Hoffman)
* common/frag: properly convert frag_t to net/store endianness (`pr#66540 <https://github.com/ceph/ceph/pull/66540>`_, Patrick Donnelly, Max Kellermann)
* common: Allow PerfCounters to return a provided service ID (`pr#65587 <https://github.com/ceph/ceph/pull/65587>`_, Adam C. Emerson)
* debian/control: add iproute2 to build dependencies (`pr#66737 <https://github.com/ceph/ceph/pull/66737>`_, Kefu Chai)
* debian/control: Add libxsimd-dev build dependency for vendored Arrow (`pr#66248 <https://github.com/ceph/ceph/pull/66248>`_, Kefu Chai)
* debian/control: record python3-packaging dependency for ceph-volume (`pr#66590 <https://github.com/ceph/ceph/pull/66590>`_, Thomas Lamprecht, Max R. Carrara)
* doc/cephfs: fix docs for pause_purging and pause_cloning (`pr#66452 <https://github.com/ceph/ceph/pull/66452>`_, Rishabh Dave)
* doc/mgr/smb: document the 'provider' option for smb share (`pr#65617 <https://github.com/ceph/ceph/pull/65617>`_, Sachin Prabhu)
* doc/radosgw: change all intra-docs links to use ref (1 of 6) (`pr#67043 <https://github.com/ceph/ceph/pull/67043>`_, Ville Ojamo)
* doc/radosgw: change all intra-docs links to use ref (2 of 6) (`pr#67084 <https://github.com/ceph/ceph/pull/67084>`_, Ville Ojamo)
* doc/radosgw: Cosmetic improvements and ref links in account.rst (`pr#67064 <https://github.com/ceph/ceph/pull/67064>`_, Ville Ojamo)
* doc/rbd/rbd-config-ref: add clone settings section (`pr#66175 <https://github.com/ceph/ceph/pull/66175>`_, Ilya Dryomov)
* doc: add Tentacle to os recommendations (`pr#66464 <https://github.com/ceph/ceph/pull/66464>`_, Casey Bodley, Joseph Mundackal)
* doc: fetch releases from main branch (`pr#67002 <https://github.com/ceph/ceph/pull/67002>`_, Patrick Donnelly)
* doc: Pin pip to <25.3 for RTD as a workaround for pybind in admin/doc-read-the-docs.txt (`pr#66106 <https://github.com/ceph/ceph/pull/66106>`_, Ville Ojamo)
* doc: Remove sphinxcontrib-seqdiag Python package from RTD builds (`pr#67296 <https://github.com/ceph/ceph/pull/67296>`_, Ville Ojamo)
* doc: Update dashboard pending release notes (`pr#65984 <https://github.com/ceph/ceph/pull/65984>`_, Afreen Misbah)
* encode: Fix bad use of DENC_DUMP_PRE (`pr#66565 <https://github.com/ceph/ceph/pull/66565>`_, Adam Kupczyk)
* Fast failover (`pr#67150 <https://github.com/ceph/ceph/pull/67150>`_, leonidc, Leonid Chernin)
* Fix multifs auth caps check (`pr#65358 <https://github.com/ceph/ceph/pull/65358>`_, Kotresh HR)
* Form retains old data when switching from edit to create (`pr#65654 <https://github.com/ceph/ceph/pull/65654>`_, pujashahu)
* Generalize error handling for angular forms (`pr#66904 <https://github.com/ceph/ceph/pull/66904>`_, Afreen Misbah)
* github: pin GH Actions to SHA-1 commit (`pr#65761 <https://github.com/ceph/ceph/pull/65761>`_, Ernesto Puerta)
* install-deps.sh: install proper compiler version on Debian/Ubuntu (`pr#66015 <https://github.com/ceph/ceph/pull/66015>`_, Dan Mick)
* install-deps: Replace apt-mirror (`pr#66672 <https://github.com/ceph/ceph/pull/66672>`_, David Galloway)
* libcephfs: New feature - add ceph_setlk and ceph_getlk functions (`pr#65258 <https://github.com/ceph/ceph/pull/65258>`_, Giorgos Kappes)
* librbd: fix ExclusiveLock::accept_request() when !is_state_locked() (`pr#66628 <https://github.com/ceph/ceph/pull/66628>`_, Ilya Dryomov)
* librbd: introduce RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT (`pr#67279 <https://github.com/ceph/ceph/pull/67279>`_, Ilya Dryomov)
* mds/FSMap: fix join_fscid being incorrectly reset for active MDS during filesystem removal (`pr#65777 <https://github.com/ceph/ceph/pull/65777>`_, ethanwu)
* mds/MDSDaemon: unlock `mds_lock` while shutting down Beacon and others (`pr#64885 <https://github.com/ceph/ceph/pull/64885>`_, Max Kellermann)
* mds: dump export_ephemeral_random_pin as double (`pr#65163 <https://github.com/ceph/ceph/pull/65163>`_, Enrico Bocchi)
* mds: fix rank 0 marked damaged if stopping fails after Elid flush (`pr#65778 <https://github.com/ceph/ceph/pull/65778>`_, ethanwu)
* mds: Fix readdir when osd is full (`pr#65346 <https://github.com/ceph/ceph/pull/65346>`_, Kotresh HR)
* mds: fix snapdiff result fragmentation (`pr#65362 <https://github.com/ceph/ceph/pull/65362>`_, Igor Fedotov, Md Mahamudur Rahaman Sajib)
* mds: include auth credential in session dump (`pr#65255 <https://github.com/ceph/ceph/pull/65255>`_, Patrick Donnelly)
* mds: Return ceph.dir.subvolume vxattr (`pr#65779 <https://github.com/ceph/ceph/pull/65779>`_, Edwin Rodriguez)
* mds: skip charmap handler check for MDS requests (`pr#64953 <https://github.com/ceph/ceph/pull/64953>`_, Patrick Donnelly)
* mds: wrong snap check for directory with parent snaps (`pr#65259 <https://github.com/ceph/ceph/pull/65259>`_, Patrick Donnelly)
* mgr/alerts: enforce ssl context to SMTP_SSL (`pr#66140 <https://github.com/ceph/ceph/pull/66140>`_, Nizamudeen A)
* mgr/cephadm: Add some new fields to the cephadm NVMEoF spec file (`pr#66987 <https://github.com/ceph/ceph/pull/66987>`_, Gil Bregman)
* mgr/cephadm: bump monitoring stack versions (`pr#65895 <https://github.com/ceph/ceph/pull/65895>`_, Nizamudeen A)
* mgr/cephadm: Change the default of max hosts per namespace in NVMEoF to 16 (`pr#66819 <https://github.com/ceph/ceph/pull/66819>`_, Gil Bregman)
* mgr/cephadm: don't mark nvmeof daemons without pool and group in name as stray (`pr#65594 <https://github.com/ceph/ceph/pull/65594>`_, Adam King)
* mgr/cephadm: update grafana conf for disconnected environment (`pr#66209 <https://github.com/ceph/ceph/pull/66209>`_, Nizamudeen A)
* mgr/cephadm: Use a persistent volume to store Loki DB (`pr#66023 <https://github.com/ceph/ceph/pull/66023>`_, Aashish Sharma)
* mgr/DaemonServer: fixed mistype for mgr_osd_messages (`pr#63345 <https://github.com/ceph/ceph/pull/63345>`_, Konstantin Shalygin)
* mgr/DaemonState: Minimise time we hold the DaemonStateIndex lock (`pr#65464 <https://github.com/ceph/ceph/pull/65464>`_, Brad Hubbard)
* mgr/dasboard : Carbonize pools form (`pr#66789 <https://github.com/ceph/ceph/pull/66789>`_, Abhishek Desai, Ankit Kumar)
* mgr/dashboard :  Fixed labels issue (`pr#66603 <https://github.com/ceph/ceph/pull/66603>`_, Abhishek Desai)
* mgr/dashboard : Carbonize -> Report an issue modal (`pr#66048 <https://github.com/ceph/ceph/pull/66048>`_, Abhishek Desai)
* mgr/dashboard : fix - about model tooltip issue (`pr#66276 <https://github.com/ceph/ceph/pull/66276>`_, Devika Babrekar)
* mgr/dashboard : fix - CephFS Authorize Modal Update issue (`pr#66419 <https://github.com/ceph/ceph/pull/66419>`_, Devika Babrekar)
* mgr/dashboard : fix css for carbon input fields (`pr#65490 <https://github.com/ceph/ceph/pull/65490>`_, Abhishek Desai)
* mgr/dashboard : Fix secure-monitoring-stack creds issue (`pr#65943 <https://github.com/ceph/ceph/pull/65943>`_, Abhishek Desai)
* mgr/dashboard : Fixed mirrored image usage info bar (`pr#65491 <https://github.com/ceph/ceph/pull/65491>`_, Abhishek Desai)
* mgr/dashboard : Fixed usage bar for secondary site in rbd mirroing (`pr#65927 <https://github.com/ceph/ceph/pull/65927>`_, Abhishek Desai)
* mgr/dashboard : Fixed warning icon colour issue with carbon colour (`pr#66271 <https://github.com/ceph/ceph/pull/66271>`_, Abhishek Desai)
* mgr/dashboard : Hide suppressed  alert on landing page (`pr#65737 <https://github.com/ceph/ceph/pull/65737>`_, Abhishek Desai)
* mgr/dashboard : Remove subalerts details for multiple subalerts (`pr#66295 <https://github.com/ceph/ceph/pull/66295>`_, Abhishek Desai)
* mgr/dashboard : Skip calls until secure_monitoring_stack is enabled (`pr#65673 <https://github.com/ceph/ceph/pull/65673>`_, Abhishek Desai)
* mgr/dashboard: --no-group-append default value to False, aligned with old cli" (`pr#65678 <https://github.com/ceph/ceph/pull/65678>`_, Tomer Haskalovitch)
* mgr/dashboard: Add Archive zone configuration to the Dashboard (`pr#67131 <https://github.com/ceph/ceph/pull/67131>`_, Aashish Sharma)
* mgr/dashboard: add customizations to table-actions (`pr#65956 <https://github.com/ceph/ceph/pull/65956>`_, Naman Munet)
* mgr/dashboard: Add full page tearsheet component (`pr#66892 <https://github.com/ceph/ceph/pull/66892>`_, Afreen Misbah)
* mgr/dashboard: Add generic wizard component (`pr#66893 <https://github.com/ceph/ceph/pull/66893>`_, Afreen Misbah)
* mgr/dashboard: add get_subsystem nvme command (`pr#66941 <https://github.com/ceph/ceph/pull/66941>`_, Tomer Haskalovitch)
* mgr/dashboard: add indentation to the json output of nvmeof cli commands (`pr#66940 <https://github.com/ceph/ceph/pull/66940>`_, Tomer Haskalovitch)
* mgr/dashboard: add multiple ceph users deletion (`pr#65658 <https://github.com/ceph/ceph/pull/65658>`_, Pedro Gonzalez Gomez)
* mgr/dashboard: add nsid param to ns add command (`pr#65677 <https://github.com/ceph/ceph/pull/65677>`_, Tomer Haskalovitch)
* mgr/dashboard: add nsid param to ns list command (`pr#65749 <https://github.com/ceph/ceph/pull/65749>`_, Tomer Haskalovitch)
* mgr/dashboard: Add overview page and change 'Dashboard' to 'Overview' (`pr#67118 <https://github.com/ceph/ceph/pull/67118>`_, Afreen Misbah)
* mgr/dashboard: Add productive card component (`pr#67147 <https://github.com/ceph/ceph/pull/67147>`_, Afreen Misbah)
* mgr/dashboard: add text-label-list component (`pr#66312 <https://github.com/ceph/ceph/pull/66312>`_, Pedro Gonzalez Gomez)
* mgr/dashboard: Adding QAT Compression dropdown on RGW Service form (`pr#66642 <https://github.com/ceph/ceph/pull/66642>`_, Devika Babrekar)
* mgr/dashboard: allow deletion of non-default zone and zonegroup (`pr#66211 <https://github.com/ceph/ceph/pull/66211>`_, Aashish Sharma)
* mgr/dashboard: Allow FQDN in Connect Cluster form -> Cluster API URL (`pr#65622 <https://github.com/ceph/ceph/pull/65622>`_, Aashish Sharma)
* mgr/dashboard: Blank entry for Storage Capacity in dashboard under Cluster > Expand Cluster > Review (`pr#65705 <https://github.com/ceph/ceph/pull/65705>`_, Naman Munet)
* mgr/dashboard: bump validator package to address vulnerability (`pr#66227 <https://github.com/ceph/ceph/pull/66227>`_, Naman Munet)
* mgr/dashboard: Carbonize - Multisite Zone (`pr#67117 <https://github.com/ceph/ceph/pull/67117>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: Carbonize Administration module > Create Realm/Zone group/zone (`pr#66986 <https://github.com/ceph/ceph/pull/66986>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: Carbonize multisite sync policy forms (`pr#66302 <https://github.com/ceph/ceph/pull/66302>`_, Naman Munet)
* mgr/dashboard: carbonize service form (`pr#66978 <https://github.com/ceph/ceph/pull/66978>`_, Pedro Gonzalez Gomez)
* mgr/dashboard: Carbonize the Change Password Form (`pr#66401 <https://github.com/ceph/ceph/pull/66401>`_, Afreen Misbah)
* mgr/dashboard: carbonize-delete-zone-modal (`pr#67100 <https://github.com/ceph/ceph/pull/67100>`_, Sagar Gopale)
* mgr/dashboard: carbonize-delete-zonegroup-modal (`pr#67014 <https://github.com/ceph/ceph/pull/67014>`_, Sagar Gopale)
* mgr/dashboard: carbonized-multisite-export-realm-token-modal (`pr#66649 <https://github.com/ceph/ceph/pull/66649>`_, Sagar Gopale)
* mgr/dashboard: change the default max namespace from 4096 to None in subsystem add command (`pr#65951 <https://github.com/ceph/ceph/pull/65951>`_, Tomer Haskalovitch)
* mgr/dashboard: Edit user via UI throwing multiple server errors (`pr#66081 <https://github.com/ceph/ceph/pull/66081>`_, Naman Munet)
* mgr/dashboard: empty-data-message (`pr#66902 <https://github.com/ceph/ceph/pull/66902>`_, Sagar Gopale)
* mgr/dashboard: fetch all namespaces in a gateway group (`pr#67140 <https://github.com/ceph/ceph/pull/67140>`_, Afreen Misbah)
* mgr/dashboard: fix command alias help message (`pr#65750 <https://github.com/ceph/ceph/pull/65750>`_, Tomer Haskalovitch)
* mgr/dashboard: fix dashboard freeze on missing smb permissions (`pr#65873 <https://github.com/ceph/ceph/pull/65873>`_, Pedro Gonzalez Gomez)
* mgr/dashboard: fix data mismatch in Advance section in Tiering (`pr#65672 <https://github.com/ceph/ceph/pull/65672>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: Fix display of IP address in host page (`pr#67146 <https://github.com/ceph/ceph/pull/67146>`_, Afreen Misbah)
* mgr/dashboard: fix icon alignment in navigation header (`pr#66091 <https://github.com/ceph/ceph/pull/66091>`_, Naman Munet)
* mgr/dashboard: fix misaligned text links on login page (`pr#66052 <https://github.com/ceph/ceph/pull/66052>`_, prik73, Afreen Misbah)
* mgr/dashboard: fix missing schedule interval in rbd API (`pr#65560 <https://github.com/ceph/ceph/pull/65560>`_, Nizamudeen A)
* mgr/dashboard: fix multi-cluster route reload logic (`pr#66504 <https://github.com/ceph/ceph/pull/66504>`_, Aashish Sharma)
* mgr/dashboard: fix multisite wizard realm configuration mode (`pr#66017 <https://github.com/ceph/ceph/pull/66017>`_, Aashish Sharma)
* mgr/dashboard: fix None force param handling in ns add_host so it won't raise exceptions (`pr#65679 <https://github.com/ceph/ceph/pull/65679>`_, Tomer Haskalovitch)
* mgr/dashboard: fix ns add and resize commands help (`pr#66939 <https://github.com/ceph/ceph/pull/66939>`_, Tomer Haskalovitch)
* mgr/dashboard: fix oauth2-service creation UI error (`pr#66139 <https://github.com/ceph/ceph/pull/66139>`_, Nizamudeen A)
* mgr/dashboard: fix prometheus API error when not configured (`pr#65856 <https://github.com/ceph/ceph/pull/65856>`_, Nizamudeen A)
* mgr/dashboard: fix rbd form mirroring toggle (`pr#65874 <https://github.com/ceph/ceph/pull/65874>`_, Nizamudeen A)
* mgr/dashboard: fix RBD mirror schedule inheritance in pool and image APIs (`pr#67107 <https://github.com/ceph/ceph/pull/67107>`_, Imran Imtiaz)
* mgr/dashboard: fix smb button and table column (`pr#65657 <https://github.com/ceph/ceph/pull/65657>`_, Pedro Gonzalez Gomez)
* mgr/dashboard: Fix table width expansion on manager module dropdown selection #74089 (`pr#66647 <https://github.com/ceph/ceph/pull/66647>`_, Sagar Gopale)
* mgr/dashboard: fix the separation between CLI and API only commands (`pr#65781 <https://github.com/ceph/ceph/pull/65781>`_, Tomer Haskalovitch)
* mgr/dashboard: Fix timestamps in APIs (`pr#66029 <https://github.com/ceph/ceph/pull/66029>`_, Afreen Misbah)
* mgr/dashboard: fix total capacity value in dashboard (`pr#65647 <https://github.com/ceph/ceph/pull/65647>`_, Nizamudeen A)
* mgr/dashboard: fix typo in error when gw does not exist (`pr#66956 <https://github.com/ceph/ceph/pull/66956>`_, Tomer Haskalovitch)
* mgr/dashboard: fix zone update API forcing STANDARD storage class (`pr#65619 <https://github.com/ceph/ceph/pull/65619>`_, Aashish Sharma)
* mgr/dashboard: fixes for quick-bootstrap script (`pr#67040 <https://github.com/ceph/ceph/pull/67040>`_, Nizamudeen A)
* mgr/dashboard: FS - Attach Command showing undefined for MountData (`pr#65675 <https://github.com/ceph/ceph/pull/65675>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: Group similar alerts (`pr#65493 <https://github.com/ceph/ceph/pull/65493>`_, Abhishek Desai)
* mgr/dashboard: Handle pool creation in tiering local storage class creation (`pr#65680 <https://github.com/ceph/ceph/pull/65680>`_, Dnyaneshwari, Naman Munet)
* mgr/dashboard: Maintain sentence case consistency in side nav bar titles (`pr#66050 <https://github.com/ceph/ceph/pull/66050>`_, Aashish Sharma)
* mgr/dashboard: ns list now support not passing nqn param (`pr#65897 <https://github.com/ceph/ceph/pull/65897>`_, Tomer Haskalovitch)
* mgr/dashboard: raise exception if both size and rbd_image_size are being passed in ns add (`pr#65816 <https://github.com/ceph/ceph/pull/65816>`_, Tomer Haskalovitch)
* mgr/dashboard: rbd consistency group and snapshot APIs (`pr#66935 <https://github.com/ceph/ceph/pull/66935>`_, Imran Imtiaz)
* mgr/dashboard: Remove illegible texts from the dashboard (`pr#66306 <https://github.com/ceph/ceph/pull/66306>`_, Afreen Misbah)
* mgr/dashboard: remove not needed 'cli_version' field from gw info com… (`pr#66942 <https://github.com/ceph/ceph/pull/66942>`_, Tomer Haskalovitch)
* mgr/dashboard: Remove the time dropdown from grafana iframe (`pr#65853 <https://github.com/ceph/ceph/pull/65853>`_, Abhishek Desai)
* mgr/dashboard: removes nx folder (`pr#67003 <https://github.com/ceph/ceph/pull/67003>`_, Afreen Misbah)
* mgr/dashboard: rename 'Zone Group' labels to 'Zonegroup' (`pr#66790 <https://github.com/ceph/ceph/pull/66790>`_, Sagar Gopale)
* mgr/dashboard: Rename Alerts tab to All Alerts (`pr#66532 <https://github.com/ceph/ceph/pull/66532>`_, Sagar Gopale)
* mgr/dashboard: Rename side-nav panel items (`pr#65846 <https://github.com/ceph/ceph/pull/65846>`_, Naman Munet)
* mgr/dashboard: replace bootstrap badges with carbon tags (`pr#66350 <https://github.com/ceph/ceph/pull/66350>`_, pujaoshahu)
* mgr/dashboard: replace usage or progress bar with carbon meter chart (`pr#66934 <https://github.com/ceph/ceph/pull/66934>`_, Naman Munet)
* mgr/dashboard: rgw accounts form group mode disable option is not working (`pr#66351 <https://github.com/ceph/ceph/pull/66351>`_, Naman Munet)
* mgr/dashboard: server side table rendering improvements (`pr#65828 <https://github.com/ceph/ceph/pull/65828>`_, Nizamudeen A)
* mgr/dashboard: service creation fails if service name is same as sevice type (`pr#66481 <https://github.com/ceph/ceph/pull/66481>`_, Naman Munet)
* mgr/dashboard: Set max subsystem count to 512 rather than 4096 (`pr#66284 <https://github.com/ceph/ceph/pull/66284>`_, Afreen Misbah)
* mgr/dashboard: support gw get_stats and listener info (`pr#65896 <https://github.com/ceph/ceph/pull/65896>`_, Tomer Haskalovitch)
* mgr/dashboard: Tiering form - Placement Target in Advanced Section (`pr#65653 <https://github.com/ceph/ceph/pull/65653>`_, Dnyaneshwari Talwekar)
* mgr/dashboard: update teuth_ref hash in api test (`pr#66706 <https://github.com/ceph/ceph/pull/66706>`_, Nizamudeen A)
* mgr/dashboard:[NFS] add Subvolume Groups and Subvolumes in "Edit NFS Export form" (`pr#65650 <https://github.com/ceph/ceph/pull/65650>`_, Dnyaneshwari Talwekar)
* mgr/prometheus: Handle empty/invalid JSON from orch get-security-config (`pr#65906 <https://github.com/ceph/ceph/pull/65906>`_, Sunnatillo)
* mgr/telemetry: add 'ec_optimizations' flag to 'basic_pool_flags' collection (`pr#65969 <https://github.com/ceph/ceph/pull/65969>`_, Laura Flores)
* mgr/vol: handling the failed non-atomic operation (`pr#65728 <https://github.com/ceph/ceph/pull/65728>`_, Neeraj Pratap Singh)
* mgr/vol: keep and show clone source info (`pr#64650 <https://github.com/ceph/ceph/pull/64650>`_, Rishabh Dave)
* mgr/volumes: Keep mon caps if auth key has remaining mds/osd caps (`pr#65262 <https://github.com/ceph/ceph/pull/65262>`_, Enrico Bocchi)
* mgr/volumes: remove unnecessary log error lines from earmark handling (`pr#66991 <https://github.com/ceph/ceph/pull/66991>`_, Avan Thakkar)
* mgr: avoid explicit dropping of ref (`pr#65005 <https://github.com/ceph/ceph/pull/65005>`_, Milind Changire)
* mgr:python: avoid pyo3 errors by running certain cryptographic functions in a child process (`pr#66794 <https://github.com/ceph/ceph/pull/66794>`_, Nizamudeen A, John Mulligan, Paulo E. Castro)
* mon/FSCommands: avoid unreachable code triggering compiler warning (`pr#65261 <https://github.com/ceph/ceph/pull/65261>`_, Patrick Donnelly)
* mon/MgrMonitor: add a space before "is already disabled" (`pr#64687 <https://github.com/ceph/ceph/pull/64687>`_, Zehua Qi)
* mon/OSDMonitor.cc: optionally display availability status in json (`pr#65794 <https://github.com/ceph/ceph/pull/65794>`_, Shraddha Agrawal)
* mon: Add command "nvme-gw listeners" (`pr#66584 <https://github.com/ceph/ceph/pull/66584>`_, Vallari Agrawal)
* mon: ceph pg repeer should propose a correctly sized pg temp (`pr#66324 <https://github.com/ceph/ceph/pull/66324>`_, Alex Ainscow)
* mon: Deny EC optimizations (fast EC) for non-4k-aligned chunk-sizes (`pr#67319 <https://github.com/ceph/ceph/pull/67319>`_, Alex Ainscow)
* monc: synchronize tick() of MonClient with shutdown() (`pr#66916 <https://github.com/ceph/ceph/pull/66916>`_, Radoslaw Zarzynski)
* monitoring: fix "In" OSDs in Cluster-Advanced grafana panel. Also change units from decbytes to bytes wherever used in the panel (`pr#65670 <https://github.com/ceph/ceph/pull/65670>`_, Aashish Sharma)
* monitoring: fix "Total gateway" and "Ceph Health NVMeoF WARNING" grafana graphs (`pr#66225 <https://github.com/ceph/ceph/pull/66225>`_, Vallari Agrawal)
* monitoring: fix CephPgImbalance alert rule expression (`pr#66828 <https://github.com/ceph/ceph/pull/66828>`_, Aashish Sharma)
* monitoring: Fix Filesystem grafana dashboard units (`pr#66018 <https://github.com/ceph/ceph/pull/66018>`_, Ankush Behl)
* monitoring: fix MTU Mismatch alert rule and expr (`pr#65708 <https://github.com/ceph/ceph/pull/65708>`_, Aashish Sharma)
* monitoring: fix rgw_servers filtering in rgw sync overview grafana (`pr#66989 <https://github.com/ceph/ceph/pull/66989>`_, Aashish Sharma)
* monitoring: Fixes for smb overview (`pr#66019 <https://github.com/ceph/ceph/pull/66019>`_, Ankush Behl)
* monitoring: make cluster matcher backward compatible for pre-reef metrics (`pr#66984 <https://github.com/ceph/ceph/pull/66984>`_, Aashish Sharma)
* monitoring: update NVMeoFTooManyNamespaces to 4096 ns (`pr#67039 <https://github.com/ceph/ceph/pull/67039>`_, Vallari Agrawal)
* monitoring: upgrade grafana version to 12.3.1 (`pr#66963 <https://github.com/ceph/ceph/pull/66963>`_, Aashish Sharma)
* nvmeof: refactor beacon timer for exact frequency timing with drift correction (`pr#66536 <https://github.com/ceph/ceph/pull/66536>`_, Alexander Indenbaum)
* Objecter: respect higher epoch subscription in tick (`pr#66972 <https://github.com/ceph/ceph/pull/66972>`_, Nitzan Mordechai)
* os/bluestore: cumulative patch to fix extent map resharding and around (`pr#65964 <https://github.com/ceph/ceph/pull/65964>`_, Igor Fedotov, Adam Kupczyk, Jaya Prakash)
* os/bluestore: fix vselector update after enveloped WAL recovery (`pr#67333 <https://github.com/ceph/ceph/pull/67333>`_, Igor Fedotov, Adam Kupczyk)
* os/bluestore: introduce device type specific allocation policy (`pr#66839 <https://github.com/ceph/ceph/pull/66839>`_, Igor Fedotov)
* osd/ECUtil: Fix erase_after_ro_offset length calculation and add tests (`pr#66825 <https://github.com/ceph/ceph/pull/66825>`_, Alex Ainscow)
* osd/PeeringState: re-evaluate full OSDs while waiting for recovery re… (`pr#65701 <https://github.com/ceph/ceph/pull/65701>`_, Nitzan Mordechai)
* osd/scrub: do not reduce min chunk on preemption (`pr#66214 <https://github.com/ceph/ceph/pull/66214>`_, Ronen Friedman)
* osd/scrub: fix blocked scrub accounting (`pr#66220 <https://github.com/ceph/ceph/pull/66220>`_, Ronen Friedman)
* osd/scrub: new/modified perf counters for scrub preemption (`pr#66234 <https://github.com/ceph/ceph/pull/66234>`_, Ronen Friedman)
* osd: Do not remove objects with divergent logs if only partial writes (`pr#66725 <https://github.com/ceph/ceph/pull/66725>`_, Alex Ainscow)
* osd: Fix fast EC truncate to whole stripe (`pr#66543 <https://github.com/ceph/ceph/pull/66543>`_, Alex Ainscow)
* osd: Fix for num_bytes mismatch occurring from snapshot workloads with partial writes in fast_ec (`pr#67137 <https://github.com/ceph/ceph/pull/67137>`_, Jon Bailey)
* osd: Fix memory leak of ECDummyOp (`pr#66977 <https://github.com/ceph/ceph/pull/66977>`_, Alex Ainscow)
* osd: Fix stats mismatch cluster error seen during scrubbing occasionally (`pr#65793 <https://github.com/ceph/ceph/pull/65793>`_, Jon Bailey)
* osd: Relax missing entry assert for partial writes (`pr#65860 <https://github.com/ceph/ceph/pull/65860>`_, Alex Ainscow)
* osd: stop scrub_purged_snaps() from ignoring osd_beacon_report_interval (`pr#65478 <https://github.com/ceph/ceph/pull/65478>`_, Radoslaw Zarzynski)
* pickup object corpus 20.2.0 380 gdbcbbd3f281 (`pr#66592 <https://github.com/ceph/ceph/pull/66592>`_, Nitzan Mordechai)
* prometheus: Add Cephadm orch ps output metric to prometheus (`pr#66760 <https://github.com/ceph/ceph/pull/66760>`_, Ankush Behl)
* pybind/mgr/dashboard: dashboard/requirements-lint.txt: re-pin rsscheck (`pr#66877 <https://github.com/ceph/ceph/pull/66877>`_, Ronen Friedman)
* pybind/mgr/pg_autoscaler: Introduce dynamic threshold to improve scal… (`pr#66871 <https://github.com/ceph/ceph/pull/66871>`_, Prashant D)
* pybind/mgr: pin cheroot version in requirements-required.txt (`pr#65635 <https://github.com/ceph/ceph/pull/65635>`_, Adam King)
* pybind/rados: Add list_lockers() and break_lock() to Rados Python interface (`pr#65098 <https://github.com/ceph/ceph/pull/65098>`_, Gil Bregman)
* qa/multisite: switch to boto3 (`pr#67318 <https://github.com/ceph/ceph/pull/67318>`_, Shilpa Jagannath, Adam C. Emerson)
* qa/rgw: bucket notifications use pynose (`pr#67449 <https://github.com/ceph/ceph/pull/67449>`_, Casey Bodley, Adam C. Emerson)
* qa/standalone/availability.sh: retry after feature is turned on (`pr#67226 <https://github.com/ceph/ceph/pull/67226>`_, Shraddha Agrawal)
* qa/suites/nvmeof: add upgrade sub-suite (`pr#65583 <https://github.com/ceph/ceph/pull/65583>`_, Vallari Agrawal)
* qa/suites/rados/thrash-old-clients: Add OSD warnings to ignore list (`pr#65369 <https://github.com/ceph/ceph/pull/65369>`_, Naveen Naidu)
* qa/suites/rbd/valgrind: don't hardcode os_type in memcheck.yaml (`pr#66196 <https://github.com/ceph/ceph/pull/66196>`_, Ilya Dryomov)
* qa/suites/upgrade: add "Replacing daemon mds" to ignorelist (`issue#50279 <http://tracker.ceph.com/issues/50279>`_, `issue#71615 <http://tracker.ceph.com/issues/71615>`_, `pr#64888 <https://github.com/ceph/ceph/pull/64888>`_, Venky Shankar)
* qa/suites: wait longer before stopping OSDs with valgrind (`pr#63716 <https://github.com/ceph/ceph/pull/63716>`_, Nitzan Mordechai)
* qa/tasks/ceph_manager: population must be a sequence (`pr#64746 <https://github.com/ceph/ceph/pull/64746>`_, Kyr Shatskyy)
* qa/tasks/qemu: rocky 10 enablement (`pr#67283 <https://github.com/ceph/ceph/pull/67283>`_, Ilya Dryomov)
* qa/tasks/rbd_mirror_thrash: don't use random.randrange() on floats (`pr#67163 <https://github.com/ceph/ceph/pull/67163>`_, Ilya Dryomov)
* qa/tasks/workunit: fix no module named 'pipes' (`pr#66250 <https://github.com/ceph/ceph/pull/66250>`_, Kyr Shatskyy)
* qa/tests: added inital draft for tentacle-p2p (`pr#67765 <https://github.com/ceph/ceph/pull/67765>`_, Patrick Donnelly, Yuri Weinstein)
* qa/tests: added messages to the whitelist (`pr#65645 <https://github.com/ceph/ceph/pull/65645>`_, Laura Flores, Yuri Weinstein)
* qa/tests: wait for module to be available for connection (`pr#67196 <https://github.com/ceph/ceph/pull/67196>`_, Nizamudeen A)
* qa/valgrind.supp: make gcm_cipher_internal suppression more resilient (`pr#67281 <https://github.com/ceph/ceph/pull/67281>`_, Ilya Dryomov)
* qa/workunits/nvmeof/basic_tests: use nvme-cli 2.13 (`pr#67285 <https://github.com/ceph/ceph/pull/67285>`_, Vallari Agrawal)
* qa/workunits/rados: remove cache tier test (`pr#65540 <https://github.com/ceph/ceph/pull/65540>`_, Nitzan Mordechai)
* qa/workunits/rbd: adapt rbd_mirror.sh for trial nodes (`pr#67152 <https://github.com/ceph/ceph/pull/67152>`_, Ilya Dryomov)
* qa/workunits/rbd: reduce randomized sleeps in live import tests (`pr#67154 <https://github.com/ceph/ceph/pull/67154>`_, Ilya Dryomov)
* qa/workunits/rbd: use the same qemu-iotests version throughout (`pr#67282 <https://github.com/ceph/ceph/pull/67282>`_, Ilya Dryomov)
* qa/workunits/rgw: drop netstat usage (`pr#67184 <https://github.com/ceph/ceph/pull/67184>`_, Kyr Shatskyy)
* qa/workunits: add Rocky Linux support to librados tests (`pr#67091 <https://github.com/ceph/ceph/pull/67091>`_, Nitzan Mordechai)
* qa: Disable OSD benchmark from running for tests (`pr#67068 <https://github.com/ceph/ceph/pull/67068>`_, Sridhar Seshasayee)
* qa: don't assume that /dev/sda or /dev/vda is present in unmap.t (`pr#67077 <https://github.com/ceph/ceph/pull/67077>`_, Ilya Dryomov)
* qa: Fix test_with_health_warn_with_2_active_MDSs (`pr#65260 <https://github.com/ceph/ceph/pull/65260>`_, Kotresh HR)
* qa: ignore cluster warning (evicting unresponsive ...) with tasks/mgr-osd-full (`issue#73278 <http://tracker.ceph.com/issues/73278>`_, `pr#66125 <https://github.com/ceph/ceph/pull/66125>`_, Venky Shankar)
* qa: Improve scalability test (`pr#66224 <https://github.com/ceph/ceph/pull/66224>`_, Vallari Agrawal)
* qa: krbd_blkroset.t: eliminate a race in the open_count test (`pr#67075 <https://github.com/ceph/ceph/pull/67075>`_, Ilya Dryomov)
* qa: Run RADOS suites with ec optimizations on and off (`pr#65471 <https://github.com/ceph/ceph/pull/65471>`_, Jamie Pryde)
* qa: suppress OpenSSL valgrind leaks (`pr#65660 <https://github.com/ceph/ceph/pull/65660>`_, Laura Flores)
* rbd-mirror: add cluster fsid to remote meta cache key (`pr#66297 <https://github.com/ceph/ceph/pull/66297>`_, Mykola Golub)
* rbd-mirror: allow incomplete demote snapshot to sync after rbd-mirror daemon restart (`pr#66164 <https://github.com/ceph/ceph/pull/66164>`_, VinayBhaskar-V)
* Relax scrub of shard sizes for upgraded EC pools (`pr#66021 <https://github.com/ceph/ceph/pull/66021>`_, Alex Ainscow)
* Revert "Merge pull request #66958 from Hezko/wip-74413-tentacle" (`pr#67750 <https://github.com/ceph/ceph/pull/67750>`_, Patrick Donnelly)
* Revert "PrimeryLogPG: don't accept ops with mixed balance_reads and rwordered flags" (`pr#66611 <https://github.com/ceph/ceph/pull/66611>`_, Radoslaw Zarzynski)
* RGW | fix conditional Delete, MultiDelete and Put (`pr#65949 <https://github.com/ceph/ceph/pull/65949>`_, Ali Masarwa)
* RGW | fix conditional MultiWrite (`pr#67425 <https://github.com/ceph/ceph/pull/67425>`_, Ali Masarwa)
* rgw/account: bucket acls are not completely migrated once the user is migrated to an account (`pr#65666 <https://github.com/ceph/ceph/pull/65666>`_, kchheda3)
* rgw/admin: Add max-entries and marker to bucket list (`pr#65485 <https://github.com/ceph/ceph/pull/65485>`_, Tobias Urdin)
* rgw/lc: LCOpAction_CurrentExpiration checks mtime for delete markers (`pr#65965 <https://github.com/ceph/ceph/pull/65965>`_, Casey Bodley)
* rgw/tentacle: clean up .rgw_op.cc.swn file (`pr#66161 <https://github.com/ceph/ceph/pull/66161>`_, Soumya Koduri)
* rgw: add metric when send message with kafka and ampq (`pr#65904 <https://github.com/ceph/ceph/pull/65904>`_, Hoai-Thu Vuong)
* rgw: fix 'bucket rm --bypass-gc' for copied objects (`pr#66004 <https://github.com/ceph/ceph/pull/66004>`_, Casey Bodley)
* rgw: fix `radosgw-admin object unlink ...` (`pr#66151 <https://github.com/ceph/ceph/pull/66151>`_, J. Eric Ivancich)
* RGW: multi object delete op; skip olh update for all deletes but the last one (`pr#65488 <https://github.com/ceph/ceph/pull/65488>`_, Oguzhan Ozmen)
* rgw: update keystone repo stable branch to 2024.2 (`pr#66241 <https://github.com/ceph/ceph/pull/66241>`_, Kyr Shatskyy)
* rpm: default to gcc-toolset-13, not just for crimson (`pr#65752 <https://github.com/ceph/ceph/pull/65752>`_, John Mulligan, Casey Bodley)
* scripts/build/ceph.spec.in: fix rhel version checks (`pr#66865 <https://github.com/ceph/ceph/pull/66865>`_, Ronen Friedman)
* src/ceph_osd, osd: Implement running benchmark during OSD creation - Phase 1 (`pr#65522 <https://github.com/ceph/ceph/pull/65522>`_, Sridhar Seshasayee)
* src: Move the decision to build the ISA plugin to the top level make file (`pr#67894 <https://github.com/ceph/ceph/pull/67894>`_, Alex Ainscow)
* sync build-with-container patches from main (`pr#65843 <https://github.com/ceph/ceph/pull/65843>`_, John Mulligan, Dan Mick)
* systemd services: fix installing ceph-volume@ (`pr#66861 <https://github.com/ceph/ceph/pull/66861>`_, Thomas Lamprecht)
* tasks/cbt_performance: Tolerate exceptions during performance data up… (`pr#66102 <https://github.com/ceph/ceph/pull/66102>`_, Nitzan Mordechai)
* test/ceph_assert.cc: Disable core files (`pr#66334 <https://github.com/ceph/ceph/pull/66334>`_, Bob Ham)
* test/neorados: Catch timeouts in Poll test (`pr#65605 <https://github.com/ceph/ceph/pull/65605>`_, Adam C. Emerson)
* test: disable known flaky tests in run-rbd-unit-tests (`pr#67559 <https://github.com/ceph/ceph/pull/67559>`_, Ilya Dryomov)
* tools: handle get-attr as read-only ops in ceph_objectstore_tool (`pr#66537 <https://github.com/ceph/ceph/pull/66537>`_, Jaya Prakash)

v20.2.0 Tentacle
================

Release Date
------------

November 18, 2025

Highlights
----------

*See the sections below for more details on these items.*

CephFS

* Directories may now be configured with case-insensitive or normalized
  directory entry names.
* Modifying the FS setting variable ``max_mds`` when a cluster is unhealthy
  now requires users to pass the confirmation flag (``--yes-i-really-mean-it``).
* ``EOPNOTSUPP`` (Operation not supported) is now returned by the CephFS FUSE
  client for ``fallocate`` for the default case (i.e. ``mode == 0``).

Dashboard

* Support has been added for NVMe/TCP gateway groups and multiple
  namespaces, multi-cluster management, OAuth 2.0 integration, and enhanced
  RGW/SMB features including multi-site automation, tiering, policies,
  lifecycles, notifications, and granular replication.

Integrated SMB support

* Ceph clusters now offer an SMB Manager module that works like the existing
  NFS subsystem. The new SMB support allows the Ceph cluster to automatically
  create Samba-backed SMB file shares connected to CephFS. The ``smb`` module
  can configure both basic Active Directory domain or standalone user
  authentication. The Ceph cluster can host one or more virtual SMB clusters
  which can be truly clustered using Samba's CTDB technology. The ``smb``
  module requires a cephadm-enabled Ceph cluster and deploys container images
  provided by the ``samba-container`` project. The Ceph dashboard can be used
  to configure SMB clusters and shares. A new ``cephfs-proxy`` daemon is
  automatically deployed to improve scalability and memory usage when connecting
  Samba to CephFS; see :ref:`smb-cephfs-proxy`.

MGR

* Users now have the ability to force-disable always-on modules.
* The ``restful`` and ``zabbix`` modules (deprecated since 2020) have been
  officially removed.

RADOS

* FastEC: Long-anticipated performance and space amplification
  optimizations are added for erasure-coded pools. See
  :ref:`rados_ops_erasure_coding_optimizations`.
* BlueStore: Improved compression and a new, faster WAL (write-ahead-log).
* Data Availability Score: Users can now track a data availability score
  for each pool in their cluster.
* OMAP: All components have been switched to the faster OMAP iteration
  interface, which improves RGW bucket listing and scrub operations.

Crimson

* SeaStore Tech Preview: SeaStore object store is now deployable
  alongside Crimson-OSD, mainly for early testing and experimentation.
  Community feedback is encouraged to help with future improvements.

RBD

* New live migration features: RBD images can now be instantly imported
  from another Ceph cluster (native format) or from a wide variety of
  external sources/formats.
* There is now support for RBD namespace remapping while mirroring between
  Ceph clusters.
* Several commands related to group and group snap info were added or
  improved, and ``rbd device map`` command now defaults to ``msgr2``.

RGW

* Added support for S3 ``GetObjectAttributes``.
* For compatibility with AWS S3, ``LastModified`` timestamps are now truncated
  to the second. Note that during upgrade, users may observe these timestamps
  moving backwards as a result.
* Bucket resharding now does most of its processing before it starts to block
  write operations. This should significantly reduce the client-visible impact
  of resharding on large buckets.
* RGW: The User Account feature introduced in Squid provides first-class support for
  IAM APIs and policy. Our preliminary STS support was based on tenants, and
  exposed some IAM APIs to admins only. This tenant-level IAM functionality is now
  deprecated in favor of accounts. While we'll continue to support the tenant feature
  itself for namespace isolation, the following features will be removed no sooner
  than the V release:

    * Tenant-level IAM APIs including CreateRole, PutRolePolicy and PutUserPolicy,
    * Use of tenant names instead of accounts in IAM policy documents,
    * Interpretation of IAM policy without cross-account policy evaluation,
    * S3 API support for cross-tenant names such as `Bucket='tenant:bucketname'`
    * STS Lite and `sts:GetSessionToken`.

Cephadm
-------

* A new cephadm-managed ``mgmt-gateway`` service provides a single, TLS-terminated
  entry point for Ceph management endpoints such as the Dashboard and the monitoring
  stack. The gateway is implemented as an NGINX-based reverse proxy that fronts Prometheus,
  Grafana, and Alertmanager, so users no longer need to connect to those daemons directly or
  know which hosts they run on. When combined with the new ``oauth2-proxy`` service, which
  integrates with external identity providers using the OpenID Connect (OIDC) / OAuth 2.0
  protocols, the gateway can enforce centralized authentication and single sign-on (SSO) for
  both the Ceph Dashboard and the rest of the monitoring stack.
* High availability for the Ceph Dashboard and the Prometheus-based monitoring stack is now
  provided via the cephadm-managed ``mgmt-gateway``. NGINX high-availability mechanisms allow
  the mgmt-gateway to detect healthy instances of the Dashboard, Prometheus, Grafana, and Alertmanager,
  route traffic accordingly, and handle manager failover transparently. When deployed with a virtual
  IP and multiple ``mgmt-gateway`` instances, this architecture keeps management access available
  even during daemon or host failures.
* A new ``certmgr`` cephadm subsystem centralizes certificate lifecycle management for cephadm-managed
  services. certmgr acts as a cluster-internal root CA for cephadm-signed certificates, it can also
  consume user-provided certificates, and tracks how each certificate was provisioned. It standardizes
  HTTPS configuration for services such as RGW and the mgmt-gateway, automates renewal and rotation of
  cephadm-signed certificates, and raises health warnings when certificates are invalid, expiring or misconfigured.
  With certmgr, cephadm-signed certificates are available across all cephadm-managed services, providing
  secure defaults out of the box.
    
CephFS
------

* Directories may now be configured with case-insensitive or
  normalized directory entry names. This is an inheritable configuration,
  making it apply to an entire directory tree.

  For more information, see :ref:`charmap`.

* It is now possible to pause the threads that asynchronously purge
  deleted subvolumes by using the config option
  ``mgr/volumes/pause_purging``.

* It is now possible to pause the threads that asynchronously clone
  subvolume snapshots by using the config option
  ``mgr/volumes/pause_cloning``.

* Modifying the setting ``max_mds`` when a cluster is
  unhealthy now requires users to pass the confirmation flag
  (``--yes-i-really-mean-it``). This has been added as a precaution to inform
  users that modifying ``max_mds`` may not help with troubleshooting or recovery
  efforts. Instead, it might further destabilize the cluster.

* ``EOPNOTSUPP`` (Operation not supported) is now returned by the CephFS
  FUSE client for ``fallocate`` in the default case (i.e., ``mode == 0``) since
  CephFS does not support disk space reservation. The only flags supported are
  ``FALLOC_FL_KEEP_SIZE`` and ``FALLOC_FL_PUNCH_HOLE``.

* The ``ceph fs subvolume snapshot getpath`` command now allows users
  to get the path of a snapshot of a subvolume. If the snapshot is not present,
  ``ENOENT`` is returned.

* The ``ceph fs volume create`` command now allows users to pass
  metadata and data pool names to be used for creating the volume. If either
  is not passed, or if either is a non-empty pool, the command will abort.

* The format of the pool namespace name for CephFS volumes has been changed
  from ``fsvolumens__<subvol-name>`` to
  ``fsvolumens__<subvol-grp-name>_<subvol-name>`` to avoid namespace collisions
  when two subvolumes located in different subvolume groups have the same name.
  Even with namespace collisions, there were no security issues, since the MDS
  auth cap is restricted to the subvolume path. Now, with this change, the
  namespaces are completely isolated.

* If the subvolume name passed to the command ``ceph fs subvolume info``
  is a clone, the output will now also contain a "source" field that tells the
  user the name of the source snapshot along with the name of the volume,
  subvolume group, and subvolume in which the source snapshot is located.
  For clones created with Tentacle or an earlier release, the value of this
  field will be ``N/A``. Regular subvolumes do not have a source subvolume and
  therefore the output for them will not contain a "source" field regardless of
  the release.

Crimson / SeaStore
------------------

The Crimson project continues to progress, with the Squid release marking the
first technical preview available for Crimson.
The Tentacle release introduces a host of improvements and new functionalities
that enhance the robustness, performance, and usability
of both Crimson-OSD and the SeaStore object store.
In this release, SeaStore can now be deployed alongside the Crimson-OSD!
Early testing and experimentation are highly encouraged and we’d greatly
appreciate any initial feedback rounds from the community to help guide future
improvements.
Check out the Crimson project updates blog post for Tentacle
where we highlight some of the work included in the latest release, moving us
closer to fully replacing the existing Classical OSD in the future: 
https://ceph.io/en/news/blog/2025/crimson-T-release/

If you're new to the Crimson project, please visit the project
page for more information and resources: https://ceph.io/en/news/crimson

Dashboard
---------

* There is now added support for NVMe/TCP gateway groups and multiple
  namespaces, multi-cluster management, OAuth 2.0 integration, and enhanced
  RGW/SMB features including multi-site automation, tiering, policies,
  lifecycles, notifications, and granular replication.

MGR
---

* The Ceph Manager's always-on modulues/plugins can now be force-disabled.
  This can be necessary in cases where we wish to prevent the manager from being
  flooded by module commands when Ceph services are down or degraded.

* ``mgr/restful``, ``mgr/zabbix``: both modules, already deprecated since 2020, have been
  finally removed. They have not been actively maintained in the last years,
  and started suffering from vulnerabilities in their dependency chain (e.g.:
  CVE-2023-46136). An alternative for the ``restful`` module is the ``dashboard`` module,
  which provides a richer and better maintained RESTful API. Regarding the ``zabbix`` module,
  there are alternative monitoring solutions, like ``prometheus``, which is the most
  widely adopted among the Ceph user community.

RADOS
-----

* Long-anticipated performance and space amplification optimizations (FastEC)
  are added for erasure-coded pools, including partial reads and partial writes.

* A new implementation of the Erasure Coding I/O code provides substantial
  performance improvements and some capacity improvements. The new code is
  designed to optimize performance when using Erasure Coding with block storage
  (RBD) and file storage (CephFS) but will have benefits for object storage
  (RGW), in particular when using smaller sized objects. A new flag
  ``allow_ec_optimizations`` must be set on each pool to switch to using the
  new code. Existing pools can be upgraded once the OSD and Monitor daemons
  have been updated. There is no need to update the clients. See
  :ref:`rados_ops_erasure_coding_optimizations` for how to enable
  optimizations and for tuning guidance.

* The default plugin for erasure coded pools has been changed from Jerasure to
  ISA-L. Clusters created on Tentacle or later releases will use ISA-L as the
  default plugin when creating a new pool. Clusters that upgrade to the T release
  will continue to use their existing default values. The default values can be
  overridden by creating a new erasure code profile and selecting it when
  creating a new pool. ISA-L is recommended for new pools because the Jerasure
  library is no longer maintained.

* BlueStore now has better compression and a new, faster WAL (write-ahead-log).

* All components have been switched to the faster OMAP iteration interface, which
  improves RGW bucket listing and scrub operations.

* It is now possible to bypass ``ceph_assert()`` in extreme cases to help with
  disaster recovery.

* Testing improvements for dencoding verification were added.

* A new command, ``ceph osd pool availability-status``, has been added that
  allows users to view the availability score for each pool in a cluster. A pool
  is considered unavailable if any PG in the pool is not ``active`` or if
  there are unfound objects. Otherwise the pool is considered available. The
  score is updated every one second by default. This interval can be changed
  using the new config option ``pool_availability_update_interval``. The feature
  is off by default. A new config option ``enable_availability_tracking`` can be
  used to turn on the feature if required. Another command is added to clear the
  availability status for a specific pool:

  ::

    ceph osd pool clear-availability-status <pool-name>

  This feature is in tech preview.

  Related links:

  - Feature ticket: https://tracker.ceph.com/issues/67777
  - Documentation: :ref:`data_availability_score`

* Leader monitor and stretch mode status are now included in the ``ceph status``
  output.

  Related tracker: https://tracker.ceph.com/issues/70406

* The ``ceph df`` command reports incorrect ``MAX AVAIL`` for stretch mode pools
  when CRUSH rules use multiple take steps for datacenters. ``PGMap::get_rule_avail``
  incorrectly calculates available space from only one datacenter. As a workaround,
  define CRUSH rules with ``take default`` and ``choose firstn 0 type datacenter``.
  See https://tracker.ceph.com/issues/56650#note-6 for details.

  Upgrading a cluster configured with a CRUSH rule with multiple take steps can
  lead to data shuffling, as the new CRUSH changes may necessitate data
  redistribution. In contrast, a stretch rule with a single-take configuration
  will not cause any data movement during the upgrade process.

* Added convenience function ``librados::AioCompletion::cancel()`` with the same
  behavior as ``librados::IoCtx::aio_cancel()``.

* The configuration parameter ``osd_repair_during_recovery`` has been removed.
  That configuration flag used to control whether an operator-initiated "repair
  scrub" would be allowed to start on an OSD that is performing a recovery. In
  this Ceph version, operator-initiated scrubs and repair scrubs are never blocked
  by a repair being performed.

* Fixed issue of recovery/backfill hang due to improper handling of items in the
  dmclock's background clean-up thread.

  Related tracker: https://tracker.ceph.com/issues/61594

* The OSD's IOPS capacity used by the mClock scheduler is now also checked to
  determine if it's below a configured threshold value defined by:

  - ``osd_mclock_iops_capacity_low_threshold_hdd`` – set to 50 IOPS
  - ``osd_mclock_iops_capacity_low_threshold_ssd`` – set to 1000 IOPS

  The check is intended to handle cases where the measured IOPS is unrealistically
  low. If such a case is detected, the IOPS capacity is either set to the last
  valid value or the configured default to avoid affecting cluster performance
  (slow or stalled ops).

* Documentation has been updated with steps to override OSD IOPS capacity
  configuration.

  Related links:

  - Tracker ticket: https://tracker.ceph.com/issues/70774
  - Documentation: :ref:`override_max_iops_capacity`

* pybind/rados: Fixes ``WriteOp.zero()`` in the original reversed order of arguments
  ``offset`` and ``length``. When pybind calls ``WriteOp.zero()``, the argument passed
  does not match ``rados_write_op_zero``, and offset and length are swapped, which
  results in an unexpected response.

RBD
---

* RBD images can now be instantly imported from another Ceph cluster. The
  migration source spec for ``native`` format has grown ``cluster_name`` and
  ``client_name`` optional fields for connecting to the source cluster after
  parsing the respective ``ceph.conf``-like configuration file.

* With the help of the new NBD stream (``"type": "nbd"``), RBD images can now
  be instantly imported from a wide variety of external sources/formats. The
  exact set of supported formats and their features depends on the capabilities
  of the NBD server.

* While mirroring between Ceph clusters, the local and remote RBD namespaces
  don't need to be the same anymore (but the pool names still do). Using the
  new ``--remote-namespace`` option of ``rbd mirror pool enable`` command, it's
  now possible to pair a local namespace with an arbitrary remote namespace in
  the respective pool, including mapping a default namespace to a non-default
  namespace and vice versa, at the time mirroring is configured.

* All Python APIs that produce timestamps now return "aware" ``datetime``
  objects instead of "naive" ones (i.e., those including time zone information
  instead of those not including it). All timestamps remain in UTC, but
  including ``timezone.utc`` makes it explicit and avoids the potential of the
  returned timestamp getting misinterpreted. In Python 3, many ``datetime``
  methods treat "naive" ``datetime`` objects as local times.

* ``rbd group info`` and ``rbd group snap info`` commands are introduced to
  show information about a group and a group snapshot respectively.

* ``rbd group snap ls`` output now includes the group snapshot IDs. The header
  of the column showing the state of a group snapshot in the unformatted CLI
  output is changed from ``STATUS`` to ``STATE``. The state of a group snapshot
  that was shown as ``ok`` is now shown as ``complete``, which is more
  descriptive.

* In ``rbd mirror image status`` and ``rbd mirror pool status --verbose``
  outputs, ``mirror_uuids`` field has been renamed to ``mirror_uuid`` to
  highlight that the value is always a single UUID and never a list of any
  kind.

* Moving an image that is a member of a group to trash is no longer
  allowed. The ``rbd trash mv`` command now behaves the same way as ``rbd rm``
  in this scenario.

* ``rbd device map`` command now defaults to ``msgr2`` for all device types.
  ``-o ms_mode=legacy`` can be passed to continue using ``msgr1`` with krbd.

* The family of diff-iterate APIs has been extended to allow diffing from or
  between non-user type snapshots which can only be referred to by their IDs.

* Fetching the mirroring mode of an image is invalid if the image is
  disabled for mirroring. The public APIs -- C++ ``mirror_image_get_mode()``,
  C ``rbd_mirror_image_get_mode()``, and Python ``Image.mirror_image_get_mode()``
  -- will return ``EINVAL`` when mirroring is disabled.

* Promoting an image is invalid if the image is not enabled for mirroring.
  The public APIs -- C++ ``mirror_image_promote()``,
  C ``rbd_mirror_image_promote()``, and Python ``Image.mirror_image_promote()``
  -- will return EINVAL instead of ENOENT when mirroring is not enabled.

* Requesting a resync on an image is invalid if the image is not enabled
  for mirroring. The public APIs -- C++ ``mirror_image_resync()``,
  C ``rbd_mirror_image_resync()``, and Python ``Image.mirror_image_resync()``
  -- will return EINVAL instead of ENOENT when mirroring is not enabled.

RGW
---

* Multiple fixes: Lua scripts will no longer run uselessly against health checks,
  properly quoted ``ETag`` values returned by S3 ``CopyPart``, ``PostObject``, and
  ``CompleteMultipartUpload`` responses.

* IAM policy evaluation now supports conditions ``ArnEquals`` and ``ArnLike``,
  along with their ``Not`` and ``IfExists`` variants.

* Added BEAST frontend option ``so_reuseport`` which facilitates running multiple
  RGW instances on the same host by sharing a single TCP port.

* Replication policies now validate permissions using
  ``s3:ReplicateObject``, ``s3:ReplicateDelete``, and ``s3:ReplicateTags`` for
  destination buckets. For source buckets, both
  ``s3:GetObjectVersionForReplication`` and ``s3:GetObject(Version)`` are
  supported. Actions like ``s3:GetObjectAcl``, ``s3:GetObjectLegalHold``, and
  ``s3:GetObjectRetention`` are also considered when fetching the source object.
  Replication of tags is controlled by the
  ``s3:GetObject(Version)Tagging`` permission.

* Adding missing quotes to the ``ETag`` values returned by S3 ``CopyPart``,
  ``PostObject``, and ``CompleteMultipartUpload`` responses.

* ``PutObjectLockConfiguration`` can now be used to enable S3 Object Lock on an
  existing versioning-enabled bucket that was not created with Object Lock enabled.

* The ``x-amz-confirm-remove-self-bucket-access`` header is now supported by
  ``PutBucketPolicy``. Additionally, the root user will always have access to
  modify the bucket policy, even if the current policy explicitly denies access.

* Added support for the ``RestrictPublicBuckets`` property of the S3
  ``PublicAccessBlock`` configuration.

* The HeadBucket API now reports the ``X-RGW-Bytes-Used`` and ``X-RGW-Object-Count``
  headers only when the ``read-stats`` querystring is explicitly included in the
  API request.

Telemetry
---------

* The ``basic`` channel in telemetry now captures the ``ec_optimizations``
  flag, which will allow us to gauge feature adoption for the new
  FastEC improvements.
  To opt into telemetry, run ``ceph telemetry on``.

Upgrading from Reef or Squid
----------------------------

.. warning::

   Review the :ref:`tentacle-20-2-4-critical-upgrade-steps` before upgrading
   from Reef or Squid to 20.2.4 or later.

Before starting, ensure that your cluster is stable and healthy with no
``down``, ``recovering``, ``incomplete``, ``undersized`` or ``backfilling`` PGs.
You can temporarily disable the PG autoscaler for all pools during the upgrade
by running ``ceph osd pool set noautoscale`` before beginning, and if the
autoscaler is desired after completion, running ``ceph osd pool unset
noautoscale`` after upgrade success is confirmed.

.. note::

   You can monitor the progress of your upgrade at each stage with the ``ceph versions`` command, which will tell you what Ceph version(s) are running for each type of daemon.

.. note::

   Upgrade to the latest minor release of Tentacle. Upgrades from Squid v19.2.6
   to Tentacle releases earlier than v20.2.4 may fail: v20.2.4 introduced the key
   type changes, so Tentacle daemons older than v20.2.4 fail to start. The
   Managers upgrade, the rest may not, and the only way out is to redeploy the
   Managers with the previous image and start over.

Upgrading Cephadm Clusters
--------------------------

If your cluster is deployed with cephadm (first introduced in Octopus), then the upgrade process is entirely automated. To initiate the upgrade,

.. prompt:: bash #

    ceph orch upgrade start --image quay.io/ceph/ceph:v20.2.0

The same process is used to upgrade to future minor releases.

Upgrade progress can be monitored with

.. prompt:: bash #

    ceph orch upgrade status

Upgrade progress can also be monitored with ``ceph -s`` (which provides a simple progress bar) or more verbosely with

.. prompt:: bash #

    ceph -W cephadm

The upgrade can be paused or resumed with

.. prompt:: bash #

    ceph orch upgrade pause  # to pause
    ceph orch upgrade resume # to resume

or canceled with

.. prompt:: bash #

    ceph orch upgrade stop

Note that canceling the upgrade simply stops the process. There is no ability to downgrade back to Reef or Squid.

Upgrading Non-cephadm Clusters
------------------------------

.. note::

   1. If your cluster is running Reef (18.2.x) or later, you might choose
      to first convert it to use cephadm so that the upgrade to Tentacle is automated (see above).
      For more information, see https://docs.ceph.com/en/tentacle/cephadm/adoption/.

   2. If your cluster is running Reef (18.2.x) or later, systemd unit file
      names have changed to include the cluster fsid. To find the correct
      systemd unit file name for your cluster, run following command:

      ::

        systemctl -l | grep <daemon type>

      Example:

      .. prompt:: bash $

        systemctl -l | grep mon | grep active

      ::

        ceph-6ce0347c-314a-11ee-9b52-000af7995d6c@mon.f28-h21-000-r630.service                                           loaded active running   Ceph mon.f28-h21-000-r630 for 6ce0347c-314a-11ee-9b52-000af7995d6c

#. Set the ``noout`` flag for the duration of the upgrade. (Optional, but recommended.)

   .. prompt:: bash #

      ceph osd set noout

#. Upgrade Monitors by installing the new packages and restarting the Monitor daemons. For example, on each Monitor host

   .. prompt:: bash #

      systemctl restart ceph-mon.target

   Once all Monitors are up, verify that the Monitor upgrade is complete by looking for the ``tentacle`` string in the mon map. The command

   .. prompt:: bash #

      ceph mon dump | grep min_mon_release

   should report:

   .. prompt:: bash #

      min_mon_release 20 (tentacle)

   If it does not, that implies that one or more Monitors haven't been upgraded and restarted and/or the quorum does not include all Monitors.

#. Upgrade ``ceph-mgr`` daemons by installing the new packages and restarting all Manager daemons. For example, on each Manager host,

   .. prompt:: bash #

      systemctl restart ceph-mgr.target

   Verify the ``ceph-mgr`` daemons are running by checking ``ceph -s``:

   .. prompt:: bash #

      ceph -s

   ::

     ...
       services:
        mon: 3 daemons, quorum foo,bar,baz
        mgr: foo(active), standbys: bar, baz
     ...

#. Upgrade all OSDs by installing the new packages and restarting the ``ceph-osd`` daemons on all OSD hosts

   .. prompt:: bash #

      systemctl restart ceph-osd.target

#. Upgrade all CephFS MDS daemons. For each CephFS file system,

   #. Disable standby_replay:

      .. prompt:: bash #

         ceph fs set <fs_name> allow_standby_replay false

   #. Reduce the number of ranks to 1. (Make note of the original number of MDS daemons first if you plan to restore it later.)

      .. prompt:: bash #

         ceph status # ceph fs set <fs_name> max_mds 1

   #. Wait for the cluster to deactivate any non-zero ranks by periodically checking the status

      .. prompt:: bash #

         ceph status

   #. Take all standby MDS daemons offline on the appropriate hosts with

      .. prompt:: bash #

         systemctl stop ceph-mds@<daemon_name>

   #. Confirm that only one MDS is online and is rank 0 for your FS

      .. prompt:: bash #

         ceph status

   #. Upgrade the last remaining MDS daemon by installing the new packages and restarting the daemon

      .. prompt:: bash #

         systemctl restart ceph-mds.target

   #. Restart all standby MDS daemons that were taken offline

      .. prompt:: bash #

         systemctl start ceph-mds.target

   #. Restore the original value of ``max_mds`` for the volume

      .. prompt:: bash #

         ceph fs set <fs_name> max_mds <original_max_mds>

#. Upgrade all ``radosgw`` daemons by upgrading packages and restarting daemons on all hosts

   .. prompt:: bash #

      systemctl restart ceph-radosgw.target

#. Complete the upgrade by disallowing pre-Tentacle OSDs and enabling all new Tentacle-only functionality

   .. prompt:: bash #

      ceph osd require-osd-release tentacle

#. If you set ``noout`` at the beginning, be sure to clear it with

   .. prompt:: bash #

      ceph osd unset noout

#. Consider transitioning your cluster to use the cephadm deployment and orchestration framework to simplify
   cluster management and future upgrades. For more information on converting an existing cluster to cephadm,
   see :ref:`cephadm-adoption`.

Post-upgrade
------------

#. Verify the cluster is healthy with ``ceph health``.

#. Consider enabling the :ref:`telemetry` to send anonymized usage statistics
   and crash information to Ceph upstream developers. To see what would
   be reported without actually sending any information to anyone,

   .. prompt:: bash #

      ceph telemetry preview-all

   If you are comfortable with the data that is reported, you can opt-in to automatically report high-level cluster metadata with

   .. prompt:: bash #

      ceph telemetry on

   The public dashboard that aggregates Ceph telemetry can be found at https://telemetry-public.ceph.com/.

Upgrading from Pre-Reef Releases (like Quincy)
----------------------------------------------

You **must** first upgrade to Reef (18.2.z) or Squid (19.2.z) before upgrading to Tentacle.
