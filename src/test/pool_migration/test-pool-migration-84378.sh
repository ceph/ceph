#!/usr/bin/env bash
#
# Pool migration, tracker 84378: after migrating an RBD data pool or a clone
# parent pool, rbd info shows the .migrate-N stub as data_pool and parent,
# and the other RBD wrong-pool problems listed on the tracker (R1-R12).
#   https://tracker.ceph.com/issues/84378
#
# After 'ceph osd pool migrate X', the old pool id is the stub '.migrate-N'
# (with migration_target) and the name X belongs to the new pool, the tip,
# which holds the data. RBD stores pool ids (the image header's data_pool_id,
# parent specs, child and group records), and those stay the stub's id; the
# tracker expects them, and the I/O path, to stay as they are, and the pool
# that holds the data to be shown and compared. The checks:
#
#   T84378-data_pool    rbd info data_pool names the tip
#   T84378-parent       rbd info parent names the tip
#   T84378-children     rbd children names the tip
#   T84378-stored_ids   the header's data_pool_id and the clone's parent pool
#                       id are still the stub's ids
#   T84378-io           reads of the image and the clone still work
#   R1   rbd snap unprotect refuses, and rbd children lists, a v1 clone of a
#        snapshot whose pool was migrated
#   R2   removing a v2 clone after its pool was migrated detaches it from the
#        parent snapshot (no ghost child)
#   R3   rbd group snap rm / group image remove after the group's pool migrated
#   R4   the pool names rbd-mirror would look up on the peer cluster
#   R9   rbd_support: a schedule from before the migration is listed for the
#        pool, not .migrate-N, and an image is scheduled under one pool id
#   R10  rbd mirror pool enable with a clone and its parent in a migrated pool
#   R11  rbd migration prepare of a parent with a clone, in a migrated pool
#   R12  rbd trash purge --threshold with a migrated data pool
#
# Each check prints
#   RESULT <id>: ISSUE         the stub was used (the bug is shown)
#   RESULT <id>: OK            the pool that holds the data was used
#   RESULT <id>: INCONCLUSIVE  the check could not tell
# and the summary lists them all. The script exits 1 if any check is ISSUE or
# INCONCLUSIVE. The same script runs on a build with and without the fixes.
#
# By default the pools are migrated to replicated pools. PM_EC=1 migrates the
# tracker's data pool and parent pool (pm_rbd_data, pm_rbd_par) to an ISA
# k=2 m=1 erasure coded pool with --enable_ec_optimizations, as in the
# tracker. SKIP_SLOW=1 skips R9's mirror snapshot schedule check (it waits
# 150s).
#
# Not covered: rbd-mirror across two clusters (R4 checks the names it would
# use), rbd migration status and the dashboard. The rbd migration abort
# segfault is tracker 84416.
#
# Run it from anywhere; BUILD (default <source>/build, a build with vstart) and
# SRC (default the source tree this script is in) can be set. It uses
# src/vstart.sh and src/stop.sh, and stop.sh stops every ceph daemon owned by
# this user (and runs sudo commands), so use a test machine. Set CEPH_CONF if
# /etc/ceph/ceph.conf names a real cluster.

set -uo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SRC=${SRC:-$(cd "$HERE/../../.." && pwd)}
BUILD=${BUILD:-$SRC/build}
DEST=$BUILD/pm84378-$(date +%Y%m%d-%H%M%S)
CONF=$DEST/ceph.conf
export CEPH_DEV=1
export PYTHONPATH="$BUILD/lib/cython_modules/lib.3:$SRC/src/pybind${PYTHONPATH:+:$PYTHONPATH}"
export LD_LIBRARY_PATH="$BUILD/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

cd "$BUILD" || exit 1

note(){ printf '\n=== %s\n' "$*"; }
quiet(){ grep -v 'dangerous and experimental' >&2; }
ceph(){ timeout 120 "$BUILD/bin/ceph" -c "$CONF" "$@" 2> >(quiet); }
rbd(){ timeout 180 "$BUILD/bin/rbd" -c "$CONF" "$@" 2> >(quiet); }
pools_json(){ ceph osd pool ls detail --show-all -f json; }
pyj(){ python3 -c "import sys, json; d = json.load(sys.stdin); $1"; }
pid(){ pools_json | pyj "print(([x['pool_id'] for x in d if x['pool_name'] == '$1'] + [''])[0])"; }
# the stub whose migration_target is pool $1 (the last one, for a chain)
stub_of(){ local t; t=$(pid "$1"); pools_json | pyj "
s = [x['pool_name'] for x in d if x.get('migration_target') == $t]
print(s[-1] if s else '')"; }
migrating(){ pools_json | pyj "
p = [x for x in d if x['pool_name'] == '$1']
sys.exit(0 if p and 'migration_src' in p[-1] else 1)"; }
all_clean(){ ceph pg ls -f json | pyj "
s = [p['state'] for p in d['pg_stats']]
sys.exit(0 if s and all(x == 'active+clean' for x in s) else 1)"; }
wait_for(){ # tries cmd...
    local tries=$1; shift
    while [ "$tries" -gt 0 ]; do "$@" && return 0; sleep 2; tries=$((tries-1)); done
    return 1
}
# migrate pool $1 to completion; the remaining args are the layout of the new
# pool (default: replicated, size 2)
migrate_wait(){
    local p=$1; shift
    [ $# -gt 0 ] || set -- --pool_type replicated --size 2
    if ! ceph osd pool migrate "$p" --pg_num 4 "$@" --yes-i-really-mean-it >/dev/null; then
        echo "  migrate of $p FAILED" >&2; return 1
    fi
    done_mig(){ ! migrating "$1"; }
    if ! wait_for 150 done_mig "$p"; then
        echo "  migration of $p did not finish" >&2; return 1
    fi
    echo "  migrated $p: stub $(stub_of "$p") (id $(pid "$(stub_of "$p")")), new $p id $(pid "$p")"
}
mkpool(){ ceph osd pool create "$1" 4 4 replicated --autoscale-mode off >/dev/null 2>&1; }
mkrbdpool(){ mkpool "$1" && rbd pool init "$1"; }

declare -A RES DESC
ORDER=()
result(){ # id verdict text...
    local id=$1 v=$2; shift 2
    RES[$id]=$v; DESC[$id]="$*"; ORDER+=("$id")
    echo "  RESULT $id: $v - $*"
}

if pgrep -u "$(id -u)" -x 'ceph-(mon|osd|mgr|mds)' >/dev/null; then
    echo "ceph daemons of this user are already running; not starting" >&2
    exit 1
fi
mkdir -p "$DEST"
note "build $(git -C "$SRC" log --oneline -1)"

note "starting a cluster under $DEST"
if ! MON=1 MGR=1 OSD=3 MDS=0 FS=0 RGW=0 NFS=0 VSTART_DEST="$DEST" \
        "$SRC/src/vstart.sh" -n -d -x -l --without-dashboard > "$DEST/vstart.log" 2>&1; then
    echo "vstart failed; see $DEST/vstart.log" >&2
    exit 1
fi
trap 'VSTART_DEST="$DEST" "$SRC/src/stop.sh" >/dev/null 2>&1' EXIT
up3(){ [ "$(ceph osd stat -f json | pyj 'print(d.get("num_up_osds", 0))')" -ge 3 ]; }
wait_for 60 up3 || { echo "OSDs did not come up" >&2; exit 1; }
ceph config set global enable_experimental_unrecoverable_data_corrupting_features poolmigration
ceph osd set-require-min-compat-client vampire --yes-i-really-mean-it >/dev/null 2>&1 \
    || ceph osd set-require-min-compat-client vampire
ceph osd pool set noautoscale >/dev/null 2>&1
ceph config set global osd_pool_default_size 2
ceph config set global osd_pool_default_min_size 1
ceph config set global osd_pool_default_pg_num 4
ceph config set global osd_pool_default_pgp_num 4
ceph config set global mon_max_pg_per_osd 1000
ceph config set mgr mgr/rbd_support/log_level debug >/dev/null 2>&1

# ---------------------------------------------------------------- setup
note "setup: the tracker's images"
for p in pm_rbd_meta pm_rbd_data pm_rbd_par pm_rbd_child; do
    mkrbdpool "$p" || { echo "pool $p failed" >&2; exit 1; }
done
# an image with a separate data pool, and a v2 clone of a parent in another pool
rbd create --size 16 --data-pool pm_rbd_data pm_rbd_meta/dpimg
rbd bench --io-type write --io-size 64K --io-total 4M --io-pattern seq pm_rbd_meta/dpimg >/dev/null
rbd snap create pm_rbd_meta/dpimg@s1 >/dev/null
rbd create --size 8 pm_rbd_par/par
rbd bench --io-type write --io-size 64K --io-total 1M --io-pattern seq pm_rbd_par/par >/dev/null
rbd snap create pm_rbd_par/par@s >/dev/null
rbd snap protect pm_rbd_par/par@s
rbd clone pm_rbd_par/par@s pm_rbd_child/ch
DPIMG_MD5=$(rbd export pm_rbd_meta/dpimg - 2>/dev/null | md5sum | cut -d' ' -f1)
CH_MD5=$(rbd export pm_rbd_child/ch - 2>/dev/null | md5sum | cut -d' ' -f1)
echo "  before: dpimg data_pool $(rbd info pm_rbd_meta/dpimg --format json | pyj "print(d.get('data_pool'))"), ch parent $(rbd info pm_rbd_child/ch --format json | pyj "print(d['parent']['pool'])")"

note "setup: RBD pools and images for R1-R12"
for p in r1p r1c r2p r2c r3g r9 r9m r10 r10c r11 r12 r12c r12d r12e; do
    mkrbdpool "$p" || { echo "pool $p failed" >&2; exit 1; }
done
# R1: v1 clone, parent pool to be migrated
rbd create --size 8 r1p/par
rbd bench --io-type write --io-size 64K --io-total 8M --io-pattern seq r1p/par >/dev/null
rbd snap create r1p/par@s >/dev/null
rbd snap protect r1p/par@s
rbd clone --rbd_default_clone_format 1 r1p/par@s r1c/ch
R1_CHILD_MD5=$(rbd export r1c/ch - 2>/dev/null | md5sum | cut -d' ' -f1)
echo "  R1 before: children of r1p/par@s: $(rbd children r1p/par@s | tr '\n' ' ')"
# R2: v2 clones, child pool to be migrated
rbd create --size 8 r2p/par
rbd bench --io-type write --io-size 64K --io-total 1M r2p/par >/dev/null
rbd snap create r2p/par@s >/dev/null
rbd clone --rbd_default_clone_format 2 r2p/par@s r2c/ch
rbd clone --rbd_default_clone_format 2 r2p/par@s r2c/ch2
echo "  R2 before: children of r2p/par@s: $(rbd children r2p/par@s | tr '\n' ' ')"
# R3: group with a group snapshot
rbd create --size 8 r3g/gi
rbd group create r3g/g
rbd group image add r3g/g r3g/gi
rbd group snap create r3g/g@gs
echo "  R3 before: snaps of r3g/gi: $(rbd snap ls --all r3g/gi --format json | pyj "print(len(d))")"
# R9: a trash purge schedule on r9; snapshot mirroring on r9m
rbd trash purge schedule add --pool r9 1d
rbd mirror pool enable r9m image >/dev/null
rbd create --size 8 r9m/mi
rbd mirror image enable r9m/mi snapshot >/dev/null
R9_IMAGE_ID=$(rbd info r9m/mi --format json | pyj "print(d['id'])")
# R10: journaling clone and parent in one pool (the clone sorts first), and a control pool
for p in r10 r10c; do
    rbd create --size 8 --image-feature layering,exclusive-lock,journaling "$p/z-par"
    rbd snap create "$p/z-par@s" >/dev/null
    rbd clone --rbd_default_clone_format 2 --image-feature layering,exclusive-lock,journaling \
        "$p/z-par@s" "$p/a-ch"
done
# R11: parent with a clone in one pool; live migration works before the pool migration
rbd create --size 8 r11/par
rbd snap create r11/par@s >/dev/null
rbd clone --rbd_default_clone_format 2 r11/par@s r11/ch
if rbd migration prepare r11/par r11/par2 >/dev/null 2>&1 && rbd migration abort r11/par2 >/dev/null 2>&1; then
    echo "  R11 before: rbd migration prepare + abort of r11/par: ok"
else
    echo "  R11 before: rbd migration prepare + abort of r11/par FAILED (control)"
fi
# R12: trashed images whose data pools are r12d (migrated) and r12e (not)
rbd create --size 8 --data-pool r12d r12/ti
rbd create --size 8 --data-pool r12e r12c/tc
for i in r12/ti r12c/tc; do rbd bench --io-type write --io-size 64K --io-total 4M "$i" >/dev/null; done
rbd trash mv r12/ti
rbd trash mv r12c/tc
wait_for 90 all_clean || echo "  (PGs not all clean yet)"

# ------------------------------------------------------------ migrations
note "migrations"
if [ "${PM_EC:-0}" = 1 ]; then
    ceph osd erasure-code-profile set pm_isa plugin=isa k=2 m=1 crush-failure-domain=osd
    EC_ARGS=(--pool_type erasure --erasure_code_profile pm_isa --enable_ec_optimizations)
    migrate_wait pm_rbd_data "${EC_ARGS[@]}" || exit 1
    migrate_wait pm_rbd_par "${EC_ARGS[@]}" || exit 1
else
    migrate_wait pm_rbd_data || exit 1
    migrate_wait pm_rbd_par || exit 1
fi
for p in r1p r2c r3g r9 r9m r10 r11 r12d; do
    migrate_wait "$p" || exit 1
done

# --------------------------------------------------------------- checks
note "T84378: rbd info data_pool and parent"
dp=$(rbd info pm_rbd_meta/dpimg --format json | pyj "print(d.get('data_pool', ''))")
echo "  pm_rbd_meta/dpimg data_pool: $dp"
[ "$dp" = pm_rbd_data ] && result T84378-data_pool OK "data_pool $dp" \
    || result T84378-data_pool ISSUE "data_pool $dp"
par=$(rbd info pm_rbd_child/ch --format json | pyj "p = d['parent']; print('%s/%s@%s' % (p['pool'], p['image'], p['snapshot']))")
echo "  pm_rbd_child/ch parent: $par"
[ "$par" = pm_rbd_par/par@s ] && result T84378-parent OK "parent $par" \
    || result T84378-parent ISSUE "parent $par"

note "T84378: the stored ids stay the stub's"
DATA_STUB_ID=$(pid "$(stub_of pm_rbd_data)"); PAR_STUB_ID=$(pid "$(stub_of pm_rbd_par)")
DPIMG_ID=$(rbd info pm_rbd_meta/dpimg --format json | pyj "print(d['id'])")
ids=$(python3 - "$CONF" "$DPIMG_ID" <<'EOF'
import struct, sys, rados
c = rados.Rados(conffile=sys.argv[1]); c.connect()
io = c.open_ioctx('pm_rbd_meta')
with rados.ReadOpCtx() as op:
    it, _ = io.get_omap_vals_by_keys(op, ('data_pool_id',))
    io.operate_read_op(op, 'rbd_header.' + sys.argv[2])
    print(struct.unpack('<q', dict(it)['data_pool_id'])[0])
EOF
)
pid_par=$(rbd info pm_rbd_child/ch --format json | pyj "print(d['parent'].get('pool_id', ''))" 2>/dev/null)
echo "  header data_pool_id $ids (stub $DATA_STUB_ID); parent pool_id '$pid_par' (stub $PAR_STUB_ID)"
if [ "$ids" != "$DATA_STUB_ID" ]; then
    result T84378-stored_ids ISSUE "the header's data_pool_id was rewritten: $ids, stub $DATA_STUB_ID"
elif [ -n "$pid_par" ] && [ "$pid_par" != "$PAR_STUB_ID" ]; then
    result T84378-stored_ids ISSUE "the parent spec's pool id is $pid_par, stub $PAR_STUB_ID"
else
    result T84378-stored_ids OK "data_pool_id $ids, parent pool_id ${pid_par:-(not shown)}"
fi

note "T84378: I/O"
md5=$(rbd export pm_rbd_meta/dpimg - 2>/dev/null | md5sum | cut -d' ' -f1)
cmd5=$(rbd export pm_rbd_child/ch - 2>/dev/null | md5sum | cut -d' ' -f1)
echo "  dpimg md5 $DPIMG_MD5 -> $md5, ch md5 $CH_MD5 -> $cmd5"
if [ "$md5" = "$DPIMG_MD5" ] && [ "$cmd5" = "$CH_MD5" ]; then
    result T84378-io OK "both images read back the same data"
else
    result T84378-io ISSUE "the data read back changed"
fi

note "R1: v1 clone of a parent whose pool was migrated"
kids=$(rbd children r1p/par@s 2>&1 | tr '\n' ' ')
echo "  rbd children r1p/par@s: '$kids'"
if rbd snap unprotect r1p/par@s >/dev/null 2>&1; then
    echo "  rbd snap unprotect r1p/par@s: SUCCEEDED although r1c/ch is a v1 clone of it"
    rbd snap rm r1p/par@s >/dev/null 2>&1 && echo "  rbd snap rm r1p/par@s: removed"
    md5=$(rbd export r1c/ch - 2>/dev/null | md5sum | cut -d' ' -f1)
    echo "  r1c/ch md5 before $R1_CHILD_MD5, now $md5"
    result R1 ISSUE "unprotect allowed with a v1 child; children: '$kids'"
else
    case "$kids" in
    *.migrate-*) result R1 ISSUE "unprotect refused, but children shows the stub: '$kids'" ;;
    *r1c/ch*) result R1 OK "unprotect refused, children lists r1c/ch" ;;
    *) result R1 ISSUE "unprotect refused but children misses r1c/ch: '$kids'" ;;
    esac
fi

note "R2 and T84378-children: v2 clone removed after its pool was migrated"
rbd rm r2c/ch >/dev/null 2>&1; echo "  rbd rm r2c/ch: rc $?"
kids=$(rbd children r2p/par@s 2>&1 | tr '\n' ' ')
echo "  rbd children r2p/par@s: '$kids'"
case "$kids" in
*/ch\ *|*rror*) result R2 ISSUE "the removed clone is still attached: '$kids'" ;;
*) result R2 OK "only ch2 left: '$kids'" ;;
esac
case "$kids" in
*.migrate-*) result T84378-children ISSUE "rbd children shows the stub: '$kids'" ;;
*r2c/ch2*) result T84378-children OK "'$kids'" ;;
*) result T84378-children INCONCLUSIVE "'$kids'" ;;
esac

note "R3: group of a migrated pool"
rbd group snap rm r3g/g@gs >/dev/null 2>"$DEST/r3-snaprm.err"; src=$?
left=$(rbd snap ls --all r3g/gi --format json | pyj "print(len(d))")
echo "  rbd group snap rm r3g/g@gs: rc $src ($(head -c 200 "$DEST/r3-snaprm.err")); snaps left on r3g/gi: $left"
rbd group image remove r3g/g r3g/gi >/dev/null 2>"$DEST/r3-rm.err"; irc=$?
echo "  rbd group image remove r3g/g r3g/gi: rc $irc ($(head -c 200 "$DEST/r3-rm.err"))"
[ "$src" = 0 ] && [ "$left" = 0 ] && result R3-snap OK "group snap removed with its image snap" \
    || result R3-snap ISSUE "group snap rm rc $src, image snaps left $left"
[ "$irc" = 0 ] && result R3-image OK "image removed from the group" \
    || result R3-image ISSUE "group image remove rc $irc"

note "R4: pool names rbd-mirror would map to the peer cluster"
names=$(python3 - "$CONF" "$PAR_STUB_ID" "$DATA_STUB_ID" <<'EOF'
import sys, rados
c = rados.Rados(conffile=sys.argv[1]); c.connect()
out = []
for i in sys.argv[2:]:
    io = c.open_ioctx2(int(i))
    out.append("%s:%s/%s" % (i, c.pool_reverse_lookup(int(i)), io.get_pool_name()))
print(" ".join(out))
EOF
)
echo "  id:reverse_lookup/ioctx name for the clone's parent pool id and the image's data pool id: $names"
case "$names" in
*.migrate-*) result R4 ISSUE "rbd-mirror would look up '.migrate-N' on the peer: $names" ;;
*pm_rbd_par/pm_rbd_par*pm_rbd_data/pm_rbd_data*) result R4 OK "$names" ;;
*) result R4 INCONCLUSIVE "$names" ;;
esac

note "R9: rbd_support schedules"
ls_pool=$(rbd trash purge schedule ls --pool r9 2>&1 | tr '\n' ' ')
ls_all=$(rbd trash purge schedule ls -R 2>&1 | tr '\n' ' ')
echo "  trash purge schedule ls --pool r9: '$ls_pool'"
echo "  trash purge schedule ls -R: '$ls_all'"
case "$ls_pool$ls_all" in
*.migrate-*) result R9-schedule ISSUE "the schedule is shown under the stub" ;;
*) case "$ls_pool" in *1d*) result R9-schedule OK "listed for r9" ;;
                       *) result R9-schedule ISSUE "not listed for r9: '$ls_pool'" ;; esac ;;
esac
if [ "${SKIP_SLOW:-0}" = 1 ]; then
    echo "  SKIP_SLOW=1: the mirror snapshot schedule check is skipped"
else
    mark=$(wc -l < "$DEST/out/mgr.x.log")
    rbd mirror snapshot schedule add 1m
    echo "  waiting 150s for the 1m mirror snapshot schedule"
    sleep 150
    rbd mirror snapshot schedule remove 1m
    ids=$(tail -n +"$mark" "$DEST/out/mgr.x.log" | grep -o "CreateSnapshotRequests.add: [0-9]*/[^/]*/$R9_IMAGE_ID" \
          | sed 's/.*add: \([0-9]*\)\/.*/\1/' | sort -u | tr '\n' ' ')
    nsnap=$(tail -n +"$mark" "$DEST/out/mgr.x.log" | grep -c "CreateSnapshotRequests.add: [0-9]*/[^/]*/$R9_IMAGE_ID")
    echo "  snapshot requests for r9m/mi ($R9_IMAGE_ID): $nsnap, pool ids used: $ids"
    nids=$(echo "$ids" | wc -w)
    if [ "$nids" -gt 1 ]; then result R9-mirror ISSUE "the image was scheduled under pool ids $ids"
    elif [ "$nids" = 1 ]; then result R9-mirror OK "one pool id ($ids), $nsnap requests"
    else result R9-mirror INCONCLUSIVE "no snapshot requests seen"; fi
fi

note "R10: rbd mirror pool enable with a same-pool clone parent"
ctl=$(rbd mirror pool enable r10c pool 2>&1); crc=$?
mig=$(rbd mirror pool enable r10 pool 2>&1); mrc=$?
echo "  control r10c: rc $crc $ctl"
echo "  migrated r10: rc $mrc $mig"
if [ "$mrc" = 0 ]; then result R10 OK "pool mirroring enabled"
elif [ "$crc" = 0 ]; then result R10 ISSUE "rc $mrc: $(echo "$mig" | tail -1)"
else result R10 INCONCLUSIVE "control failed too"; fi

note "R11: rbd migration prepare of a parent with a clone, after the pool migration"
out=$(rbd migration prepare r11/par r11/par2 2>&1); prc=$?
echo "  rbd migration prepare r11/par r11/par2: rc $prc $(echo "$out" | tail -2 | tr '\n' ' ')"
if [ "$prc" = 0 ]; then
    rbd migration abort r11/par2 >/dev/null 2>&1; echo "  abort: rc $?"
    result R11 OK "prepare succeeded"
else
    result R11 ISSUE "prepare failed: $(echo "$out" | grep -o 'parent is not source image' | head -1)"
fi

note "R12: rbd trash purge --threshold 0 (r12/ti: data in migrated r12d; control r12c/tc: data in r12e)"
rbd trash purge r12 --threshold 0 >/dev/null 2>&1; echo "  purge r12 rc $?"
rbd trash purge r12c --threshold 0 >/dev/null 2>&1; echo "  purge r12c rc $?"
left=$(for p in r12 r12c; do rbd trash ls "$p" --format json | pyj "print(' '.join(x['name'] for x in d))"; done | tr '\n' ' ')
echo "  left in the trash: '$left'"
case "$left" in
*ti*) case "$left" in *tc*) result R12 INCONCLUSIVE "nothing purged" ;;
                          *) result R12 ISSUE "ti (migrated data pool) not purged, control tc purged" ;; esac ;;
*) result R12 OK "both purged" ;;
esac

note "summary ($(git -C "$SRC" log --oneline -1))"
bad=0
for id in "${ORDER[@]}"; do
    printf '  %-22s %-13s %s\n' "$id" "${RES[$id]}" "${DESC[$id]}"
    [ "${RES[$id]}" != OK ] && bad=$((bad + 1))
done
echo "  $bad check(s) not OK; logs: $DEST"
[ "$bad" = 0 ]
