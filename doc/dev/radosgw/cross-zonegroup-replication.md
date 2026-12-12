# cross-zonegroup replication

this doc proposes cross-zonegroup replication (CRR), where a PutBucketReplication (PBR) rule replicates a bucket into a destination bucket in another zonegroup of the same realm. normal multisite sync inside one zonegroup (DR) doesn't change. only the master zones of the two zonegroups talk to each other, and every other zone gets the data through DR

the examples below use two zonegroups. US has east-1 (master) and east-2. EU has eu-1 (master) and eu-2. a rule on bucket `photos` (in US) replicates it to `photos-replica` (in EU)

## motivation

zonegroups split a realm into independent data domains. buckets and their data stay in the zonegroup where they were created, while bucket and user metadata is shared realm-wide. rgw has no way to replicate data across that boundary: data sync only connects zones of the same zonegroup, and admin sync policy, at zonegroup or bucket level, only works between those zones

S3 users already have an api for this: PutBucketReplication. AWS uses it to copy a bucket into a bucket in another region. CRR maps that onto rgw: an admin decides which zonegroup pairs may exchange data, and bucket owners decide which buckets replicate, with no admin sync policy involved

the existing data sync code still does the replication. CRR mostly adds the logic that lets it see a zone in another zonegroup, and keeps the cross-zonegroup traffic to one link per zonegroup pair

## enabling it

an admin allows a zonegroup pair, then a bucket owner writes a rule

every pair is off by default. https://github.com/ceph/ceph/pull/61862 gives each zonegroup the settings `cross_zonegroup_import` and `cross_zonegroup_export`, and `should_sync_from()` decides whether a pair may replicate. #61862 also adds a realm-wide default that `should_sync_from()` takes into account, set to enabled, which turns every pair on. CRR changes that default to allowed, so that only the zonegroup settings can enable a pair. the zonegroup settings are distributed through the period, so every site sees them after a period commit, and removing them stops new replication at the next period reload

PutBucketReplication, GetBucketReplication and DeleteBucketReplication don't change, and the rule is stored the same way, in `bucket_info.sync_policy` under `s3-bucket-replication:enabled` and `:disabled`. CRR adds checks to Put: the destination bucket must exist and differ from the source, and the zonegroups of the two buckets and decide whether the rule is cross-zonegroup. a cross-zonegroup rule needs the pair to be allowed, and probably shouldn't specify source or destination zones

rgw rejects the PutBucketReplication request itself with MethodNotAllowed when the zonegroup has no sync policy of its own. DR still runs in that setup, from the default policy that `convert_old_sync_config()` builds, but the handler treats that default as a legacy config and refuses the replication api on it. that check runs in `op_put()`, before the request body is parsed, so it can't see the destination. CRR moves it into the op after the rules are parsed, and refuses only when a rule's destination is in the same zonegroup

that keeps same-region replication (SRR in AWS terms, a rule between two buckets of one zonegroup) refused on default DR for now. AWS allows SRR, so rgw will have to allow it later too

`radosgw-admin sync status`, `bucket sync status` and `bucket sync info` report sources from other zonegroups

CRR doesn't replicate between secondary zones across zonegroups, never replicates a bucket into itself (a bucket belongs to one zonegroup), and doesn't need admin sync policy. DeleteMarkerReplication is TBD

## why it doesn't work across zonegroups

a write to `photos` on east-2 takes three hops to reach every zone, and only the middle hop is new: DR copies it to east-1, eu-1 fetches it from east-1 into `photos-replica`, then DR copies it to eu-2

rgw can't do the middle hop. every peer list is built from the local zonegroup only, so eu-1 has no connection, sync thread or policy handler for east-1, and the sync policy can't resolve the pipe. a single-zone zonegroup writes no logs at all, and the source trims its logs without waiting for the other zonegroup. storing another zonegroup's bucket instance can fail, and the bilog status that trim reads breaks once a bucket has a pipe into a non-owned bucket. the sections below look at these one at a time

## non-owned buckets

metadata sync has no zonegroup filter, so every zone receives every bucket instance. a zone stores it like a local bucket and selects local placement for it. that fails when the placement target exists only in the owning zonegroup, and otherwise creates an empty local index

instead, a zone stores a non-owned bucket, one whose zonegroup (`bucket_info.zonegroup`) isn't the local zonegroup, as indexless: sync needs its metadata to find the rule, but not a local index, placement, lifecycle or notifications. sync and bilog trim skip non-owned buckets, so east-2 never tries to sync `photos-replica`

## letting the masters see each other

the bucket sync policy only narrows what the zonegroup-level policy allows. `RGWBucketSyncFlowManager::init()` drops any bucket pipe that `allowed_data_flow()` on the zonegroup level doesn't allow, and a PBR group without data flow takes its zones from the zonegroup level. that level only lists local zones, so the PBR pipe from east-1 to eu-1 is silently dropped

to get around this, each zone builds one extra zonegroup-level group, `s3-crr`, from the pair settings. it has one directional flow per allowed pair, master to master only, and one all-to-all pipe. with status ALLOWED rather than ENABLED it moves no data by itself: an allowed pair plus a PBR rule replicates, an allowed pair without a rule doesn't replicate anything

the alternative is to call `should_sync_from()` in every consumer of the zonegroup policy (flow filter, default flow, the zone's source/target lists, trim). the generated group keeps that in one place, and everything below it stays existing code

at startup, a master zone also registers a policy handler for each other zonegroup's master listed in `s3-crr`, so that lookups of east-1's policy on eu-1 resolve (`get_sync_policy_handler()` returns nothing for a zone outside the local zonegroup). it also creates a connection to that master, and the existing code starts one data sync thread per source as it does for local zones. `radosgw-admin sync status` on eu-1 then shows east-1 as a source

## logs and trim

the source master writes datalog and bilog entries if it has local peers or a remote importer, so a single-zone zonegroup can be a source

east-1 keeps its normal datalog for DR, and adds a separate datalog per destination zonegroup that only holds entries for buckets with a rule into that zonegroup. eu-1 reads only its own log. each log trims on its own: the local datalog waits for local peers and the EU log waits only for eu-1, so a slow importer can't block DR trim. this builds on the per-zone datalog from https://github.com/ceph/ceph/pull/67456, keyed by destination zonegroup instead of by zone

bilog trim on east-1 waits for every zone that syncs `photos`, which now includes eu-1, so east-1 needs a connection to eu-1

the rule also creates a pipe inside US, from east-1:`photos` to east-2:`photos-replica`, because a PBR pipe lists all zones. if east-2 skips it because EU owns `photos-replica`, the pipe never gets a sync status. when east-1 asks east-2 for its bilog status on `photos`, that missing status makes east-2 return -ENOENT. east-1 then leaves east-2 out and trims up to eu-1's position, which can drop entries east-2 hasn't synced yet

there seem to be two ways to fix this:

option 1, skip these pipes where they are read. the bilog status call skips pipes into non-owned buckets and answers with the statuses it has. only when no pipe is left does it report the peer as not interested in the bucket, so trim leaves it out. this is how https://github.com/ceph/ceph/pull/59911 handles such pipes: sync skips them (0685f31), and its NotApplicable state (786666d) does the same for bilog status. the downside is that every reader of the pipe needs its own check, and `sync info` and `bucket sync status` still list pipes that never run

option 2, don't create these pipes at all. Put loads the destination bucket for its checks anyway (see enabling it), so it can also store the destination zonegroup on each cross-zonegroup pipe (a new optional field on `rgw_sync_bucket_entities`). when the bucket handler builds pipes, it drops a pipe that has this field if its destination zone isn't in that zonegroup, or its source zone isn't in the source bucket's zonegroup. that also drops the matching pipe in EU, where eu-1 resolves a source pipe from eu-2:`photos` through `photos-replica`'s source hints. the bilog status call doesn't need any change, and pipes without the field behave as they do now

## starting replication on a new rule

PutBucketReplication only writes metadata. so when the source master stores a bucket that just enabled a cross-zonegroup rule, it adds one datalog entry for that bucket. without it, a bucket with no new writes would never start syncing

each new bucket pair starts with a full sync, then switches to incremental. full sync lists only the source zonegroup's buckets that have a rule into this zonegroup

the first full sync copies existing objects unless the zonegroup feature `skip-existing-object-replication-policy` from https://github.com/ceph/ceph/pull/61003 is on. it skips them for pipes between different buckets, which matches AWS, and is on by default for new zonegroups while existing ones opt in. a pipe within the same bucket (DR) always runs full sync. when existing objects are skipped, incremental sync starts from the oldest entry still in the bilog. writes made after the rule was added are kept only if east-1 doesn't trim the bilog before eu-1 creates its sync status. trim leaves a peer without sync status out of the trim minimum, so bilog trim probably needs to hold back for a peer that has a pipe but no status yet

## iam roles

a rule can specify an iam role, as in AWS, so that replication checks permissions as that role instead of the bucket owner

https://github.com/ceph/ceph/pull/74592 adds the `iam:PassRole` action, stores the role's arn and id on each pipe (old versions can decode the pipe but refuse to replicate it), checks the destination write as the role (the trust policy must allow `s3.amazonaws.com`, and the role's policies must allow `s3:ReplicateObject`), and returns the role from GetBucketReplication

still missing: PutBucketReplication has to look up the role, check that the caller has `iam:PassRole` on it, and set it on every pipe, including for account owners. the source read isn't checked as the role yet

## bidirectional pipes and chain replication

a rule replicates one way, as in AWS: objects written to `photos-replica` stay in EU unless a PBR rule on `photos-replica` adds a pipe back to `photos`

pipes in both directions don't loop. each bilog entry carries a `zones_trace` (`rgw_zone_set`) of the (zone, bucket) pairs that already wrote the change, and bucket sync skips an entry whose `zones_trace` already has the pipe's destination zone and bucket. with a rule back from `photos-replica`, east-1 finds (east-1, `photos`) in the `zones_trace` and skips the entry

rgw replicates along a chain of rules: with a rule on bucket A to B and a rule on B to C, objects written to A reach B and then C. AWS doesn't: an object that arrived in B as a replica isn't replicated again, so A's objects never reach C. CRR keeps the rgw behaviour, and whether to match AWS is an open question. if we did, a PBR pipe could skip objects that arrived from a different bucket, which each replica's `RGW_ATTR_OBJ_REPLICATION_TRACE` records. DR copies stay in the same bucket, so east-1's copy of `photos` from east-2 would still go on to eu-1

## master change

a new destination master starts fresh against the source master with a full sync, skipping objects it already has. a new source master gets a fresh full sync from the importer, then incremental. sync status for sources that are no longer peers, and extra datalogs on a zone that is no longer master, need cleanup

## admin sync policy

inside a zonegroup, a bucket should have the same contents on every zone. admin sync policy breaks that with forbidden or not-enabled groups, one-way flows, pipes limited to some zones, prefix and tag filters on same-bucket pipes, bucket-level flow overrides, `bucket sync disable` and zones in PBR rules. the idea is to phase it out over a few releases once CRR lands: warn and add a migration check first, then refuse new admin policy unless forced, then remove the commands while still decoding old fields

existing deployments with admin sync policy have to end up with symmetric buckets, and their old policy config and the RADOS objects it left behind have to be removed, either automatically or with a radosgw-admin command (to decide). it should:

- remove the zonegroup sync policy groups, so the zonegroup falls back to the default DR policy from zone `sync_from`
- remove admin groups from each bucket's `bucket_info.sync_policy`, keeping only the `s3-bucket-replication:*` groups, and clear the zones in PBR rules and the `bucket sync disable` flag (`BUCKET_DATASYNC_DISABLED`)
- delete the sync status objects of pipes that no longer exist (`bucket.full-sync-status.*` and `bucket.sync-status.*` in the log pool) and the sync hint objects (`bucket.sync-source-hints.*`, `bucket.sync-target-hints.*`) that only admin pipes needed

an admin pipe with one source bucket, one destination bucket and no zone list could be rewritten as a PBR rule: the command could move it into the source bucket's `s3-bucket-replication:enabled` group as `MODE_USER` with the bucket owner, after checking that the owner can write to the destination bucket. replication keeps running, since sync reads the stored policy. but admin pipes only exist within one zonegroup, so these are SRR rules: until SRR is allowed on default DR, the owner can get and delete them, but a PutBucketReplication that includes them is refused

other admin pipes, and a same-bucket config that keeps a bucket off some zones, have no equivalent and need an operator decision first, so the command reports these and stops instead of removing them. once DR covers a bucket on every zone, a full sync fills in the zones that were missing it. full sync only adds objects, so an object that exists on one zone only is synced back to every zone

## archive zone and object lock

an archive zone keeps every version of every bucket it syncs. it forces versioning on in that zone only, turns each synced overwrite into a new version, ignores synced deletes and renames a deleted bucket instead of removing it. so its buckets hold more than the same buckets on the other zones, which breaks the symmetry rule above

object lock might take its place, but not as a per-zone setting: object lock is part of the bucket's metadata, so it's the same on every zone. it protects a version from deletion until its retain-until date or while a legal hold is set, needs versioning on the bucket, and is set per bucket by its owner. compared with the archive zone, it

- stops deletes on every zone, instead of keeping a copy after a delete
- forces versioning on every zone
- keeps a version only until its retention date
- covers only the buckets that turn it on

to evaluate: PBR into a bucket with object lock, for example in a separate archive zonegroup through CRR, might come closer to the archive zone. it keeps a separate copy and leaves the source bucket as is. but a delete of a version on the source still deletes the locked replica through sync, so this needs PBR to stop replicating deletes of a specific version, or sync deletes to honour object lock

## gaps compared to AWS

replication time control: AWS lets a rule promise that 99.99% of new objects replicate within 15 minutes, with metrics for pending bytes, pending operations and latency, and events for objects that miss the threshold. rgw doesn't support it

replica modification sync: with pipes in both directions, AWS sends metadata changes made on a replica (tags, ACLs, object lock settings) back to the source only when the rule on the replica's bucket enables ReplicaModifications. rgw always does: these changes are written with `FLAG_LOG_OP`, bump the object's mtime by 1ns and drop its replication trace, so the pipe back to the source re-fetches the whole object

## open questions

- how could we allow SRR on default DR? every zone of the zonegroup is both a source and a destination of the rule, so each zone would fetch from every other zone while DR also syncs the destination bucket between them
  - to evaluate: a local copy-object instead of a pipe
- should we match AWS and stop chain replication between buckets, for PBR pipes only?
- should PBR pipes follow AWS on deletes? rgw ignores DeleteMarkerReplication and replicates delete markers and deletes of a specific version on every PBR pipe. AWS replicates delete markers only when DeleteMarkerReplication is enabled, and never replicates deletes of a specific version
- should full sync filter the list of all bucket instances, or walk the importer's local sync-hint objects?
- once admin sync policy is gone, should PBR between different buckets and zone `sync_from` (archive and pull-only zones) stay?
- could we replace the archive zone with PBR into a bucket with object lock?


# TODO

much of this exists in https://github.com/ceph/ceph/pull/59911 and https://github.com/ceph/ceph/pull/67456; commits will be cherry-picked or reworked from there

-[ ] zonegroup pair opt-in (rebase #61862, realm default changed to allowed)
-[ ] PutBucketReplication checks and cross-zonegroup Put on default DR
-[ ] non-owned buckets stored indexless (rework #59911)
-[ ] sync skips non-owned buckets (#59911)
-[ ] fix bilog trim for pipes that are outside their bucket's zonegroup (option 1 or 2 in logs and trim)
-[ ] radosgw-admin fixes for indexless buckets and cross-zonegroup status (#59911)
-[ ] generating s3-crr group
-[ ] policy handlers, connections and sync threads between masters only (rework #59911)
-[ ] log when a remote importer exists
-[ ] full sync limited to the source zonegroup's buckets with a rule
-[ ] datalog per destination zonegroup (rework #67456)
-[ ] datalog entry for new rules
-[ ] skip-existing-object-replication-policy for PBR (rework #61003)
-[ ] master change and cleanup
-[ ] iam roles (#74592)
-[ ] multisite tests (port #59911's zonegroup tests to boto3, without admin policy)
-[ ] admin sync policy deprecation
-[ ] later: allow SRR (same-zonegroup PBR) on default DR
