#!/usr/bin/env bash
#
# Pool migration, tracker 84269: after a CephFS data pool migration, fs ls,
# fs status and fs volume info show the .migrate-N stub, and fs volume
# rename / rm act on the stub.
#   https://tracker.ceph.com/issues/84269
#
# After 'ceph osd pool migrate cephfs.pmv.data', the old pool id is the stub
# '.migrate-N' (with migration_target) and the name cephfs.pmv.data belongs to
# the new pool, the tip, which holds the data. The MDSMap keeps the stub's id,
# and that is correct (file layouts store it and clients redirect the I/O),
# so the checks below expect:
#
#   T84269-fs_ls          fs ls names the tip, not the stub
#   T84269-fs_ls_ids      fs ls -f json keeps the stored (stub) id
#   T84269-mdsmap         fs get: the MDSMap still lists the stub's id
#   T84269-fs_status      fs status: the tip's name, the stored id, USED of the
#                         whole chain (not 0) and AVAIL of the tip
#   T84269-volume_info    fs volume info: the tip's name, USED and AVAIL as above
#   T84269-rename         fs volume rename renames the tip (and its cephfs
#                         application metadata), the stub keeps .migrate-N
#   T84269-rm             fs volume rm removes the fs and every pool of the
#                         data pool chain
#
# Each check prints
#   RESULT <id>: ISSUE         the stub was used (the bug is shown)
#   RESULT <id>: OK            the pool that holds the data was used
#   RESULT <id>: INCONCLUSIVE  the check could not tell
# and the summary lists them all. The script exits 1 if any check is ISSUE or
# INCONCLUSIVE. The same script runs on a build with and without the fixes.
#
# Not covered: the dashboard (controllers/cephfs.py) and the prometheus
# ceph_fs_metadata data_pools label, which keeps raw ids.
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
DEST=$BUILD/pm84269-$(date +%Y%m%d-%H%M%S)
CONF=$DEST/ceph.conf
export CEPH_DEV=1
export PYTHONPATH="$BUILD/lib/cython_modules/lib.3:$SRC/src/pybind${PYTHONPATH:+:$PYTHONPATH}"
export LD_LIBRARY_PATH="$BUILD/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

cd "$BUILD" || exit 1

note(){ printf '\n=== %s\n' "$*"; }
quiet(){ grep -v 'dangerous and experimental' >&2; }
ceph(){ timeout 120 "$BUILD/bin/ceph" -c "$CONF" "$@" 2> >(quiet); }
rados(){ timeout 180 "$BUILD/bin/rados" -c "$CONF" "$@" 2> >(quiet); }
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
# ceph df stats of pool id $1: field $2
df_stat(){ ceph df -f json | pyj "
p = [x for x in d['pools'] if x['id'] == $1]
print(p[0]['stats']['$2'] if p else 0)"; }
wait_for(){ # tries cmd...
    local tries=$1; shift
    while [ "$tries" -gt 0 ]; do "$@" && return 0; sleep 2; tries=$((tries-1)); done
    return 1
}
# migrate pool $1 to completion; extra args go to the migrate command
migrate_wait(){
    local p=$1; shift
    if ! ceph osd pool migrate "$p" --pool_type replicated --size "${MIG_SIZE:-2}" --pg_num 4 "$@" \
            --yes-i-really-mean-it >/dev/null; then
        echo "  migrate of $p FAILED" >&2; return 1
    fi
    done_mig(){ ! migrating "$1"; }
    if ! wait_for 150 done_mig "$p"; then
        echo "  migration of $p did not finish" >&2; return 1
    fi
    echo "  migrated $p: stub $(stub_of "$p") (id $(pid "$(stub_of "$p")")), new $p id $(pid "$p")"
}
# true if $1 and $2 are within 10% of each other (max_avail moves a little
# between two reads of the stats)
near(){ python3 -c "import sys; a, b = int('$1'), int('$2'); sys.exit(0 if abs(a - b) <= max(a, b) * 0.1 else 1)"; }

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
if ! MON=1 MGR=1 OSD=3 MDS=1 FS=0 RGW=0 NFS=0 VSTART_DEST="$DEST" \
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
ceph config set mon mon_allow_pool_delete true

# ---------------------------------------------------------------- setup
note "setup: fs volume pmv with one data pool, 50 objects in it"
ceph fs volume create pmv >/dev/null || { echo "fs volume create failed" >&2; exit 1; }
mds_up(){ ceph fs status pmv -f json | pyj "
sys.exit(0 if any(m['state'] == 'active' for m in d['mdsmap']) else 1)"; }
wait_for 60 mds_up || { echo "no active MDS for pmv" >&2; exit 1; }
head -c $((512 * 1024)) /dev/urandom > "$DEST/obj"
for i in $(seq 1 50); do rados -p cephfs.pmv.data put "obj$i" "$DEST/obj" || exit 1; done
META_ID=$(pid cephfs.pmv.meta)
echo "  before: $(ceph fs ls | grep 'name: pmv')"

# ------------------------------------------------------------ migration
note "migration of cephfs.pmv.data"
migrate_wait cephfs.pmv.data || exit 1
TIP_ID=$(pid cephfs.pmv.data)
STUB=$(stub_of cephfs.pmv.data)
STUB_ID=$(pid "$STUB")
echo "  stub $STUB (id $STUB_ID), tip cephfs.pmv.data (id $TIP_ID), metadata pool id $META_ID"
# the PG stats lag behind the migration: wait for the tip to report the objects
tip_has_objects(){ [ "$(df_stat "$TIP_ID" objects)" -ge 50 ]; }
wait_for 60 tip_has_objects || echo "  (the tip reports $(df_stat "$TIP_ID" objects) objects)"
CHAIN_USED=$(( $(df_stat "$STUB_ID" bytes_used) + $(df_stat "$TIP_ID" bytes_used) ))
TIP_AVAIL=$(df_stat "$TIP_ID" max_avail)
echo "  ceph df: used by the chain $CHAIN_USED, stub $(df_stat "$STUB_ID" bytes_used), tip avail $TIP_AVAIL"

# --------------------------------------------------------------- checks
note "fs ls"
ls=$(ceph fs ls 2>&1 | grep 'name: pmv')
echo "  $ls"
case "$ls" in
*.migrate-*) result T84269-fs_ls ISSUE "$ls" ;;
*"data pools: [cephfs.pmv.data ]"*) result T84269-fs_ls OK "$ls" ;;
*) result T84269-fs_ls INCONCLUSIVE "$ls" ;;
esac
lsj=$(ceph fs ls -f json | pyj "
f = [x for x in d if x['name'] == 'pmv'][0]
print(f['data_pools'], f['data_pool_ids'])")
echo "  fs ls -f json data_pools, data_pool_ids: $lsj"
[ "$lsj" = "['cephfs.pmv.data'] [$STUB_ID]" ] && result T84269-fs_ls_ids OK "$lsj" \
    || result T84269-fs_ls_ids ISSUE "expected ['cephfs.pmv.data'] [$STUB_ID]: $lsj"

note "fs get: the MDSMap is not repointed"
dp=$(ceph fs get pmv -f json | pyj "print(d['mdsmap']['data_pools'])")
[ "$dp" = "[$STUB_ID]" ] && result T84269-mdsmap OK "data_pools $dp" \
    || result T84269-mdsmap ISSUE "expected [$STUB_ID]: $dp"

note "fs status"
st=$(ceph fs status pmv -f json | pyj "
p = [x for x in d['pools'] if x['type'] == 'data'][0]
print(p['id'], p['name'], p['used'], p['avail'])")
echo "  data pool (id name used avail): $st"
read -r s_id s_name s_used s_avail <<< "$st"
if [ "$s_name" != cephfs.pmv.data ]; then
    result T84269-fs_status ISSUE "named $s_name, used $s_used"
elif [ "$s_id" != "$STUB_ID" ]; then
    result T84269-fs_status ISSUE "id $s_id, not the stored id $STUB_ID"
elif [ "${s_used:-0}" -le 0 ] || ! near "$s_used" "$CHAIN_USED"; then
    result T84269-fs_status ISSUE "used $s_used, the chain uses $CHAIN_USED"
elif ! near "$s_avail" "$TIP_AVAIL"; then
    result T84269-fs_status ISSUE "avail $s_avail, the tip has $TIP_AVAIL"
else
    result T84269-fs_status OK "$st"
fi

note "fs volume info"
vi=$(ceph fs volume info pmv 2>&1 | pyj "
p = d['pools']['data'][0]
print(p['name'], p['used'], p['avail'])" 2>&1)
echo "  data pool (name used avail): $vi"
read -r v_name v_used v_avail <<< "$vi"
if [ "$v_name" != cephfs.pmv.data ]; then
    result T84269-volume_info ISSUE "$vi"
elif ! [[ "$v_used" =~ ^[0-9]+$ ]] || [ "$v_used" -le 0 ] || ! near "$v_used" "$CHAIN_USED"; then
    result T84269-volume_info ISSUE "used $v_used, the chain uses $CHAIN_USED"
elif ! near "$v_avail" "$TIP_AVAIL"; then
    result T84269-volume_info ISSUE "avail $v_avail, the tip has $TIP_AVAIL"
else
    result T84269-volume_info OK "$vi"
fi

note "fs volume rename pmv pmv2"
ceph fs fail pmv >/dev/null
ceph fs set pmv refuse_client_session true --yes-i-really-mean-it >/dev/null 2>&1 \
    || ceph fs set pmv refuse_client_session true >/dev/null
out=$(ceph fs volume rename pmv pmv2 --yes-i-really-mean-it 2>&1); rrc=$?
echo "  rc $rrc: $out"
chain(){ pools_json | pyj "
print(' '.join('%s:%s:%s' % (x['pool_id'], x['pool_name'], x.get('application_metadata', {}).get('cephfs', {}))
               for x in d if x['pool_id'] in ($TIP_ID, $STUB_ID)))"; }
names=$(chain)
echo "  data pool chain (id:name:cephfs app): $names"
echo "  $(ceph fs ls 2>&1 | grep 'name: pmv2')"
case "$names" in
*"$TIP_ID:cephfs.pmv2.data:{'data': 'pmv2'}"*)
    case "$names" in
    *"$STUB_ID:.migrate-"*) result T84269-rename OK "$names" ;;
    *) result T84269-rename ISSUE "the stub was renamed: $names" ;;
    esac ;;
*) result T84269-rename ISSUE "the pool that holds the data was not renamed: $names" ;;
esac

note "fs volume rm pmv2"
out=$(ceph fs volume rm pmv2 --yes-i-really-mean-it 2>&1); vrc=$?
echo "  rc $vrc: $out"
left=$(pools_json | pyj "print(' '.join(x['pool_name'] for x in d if x['pool_id'] in ($TIP_ID, $STUB_ID, $META_ID)))")
fsleft=$(ceph fs ls -f json | pyj "print(len(d))")
if [ "$vrc" = 0 ] && [ -z "$left" ] && [ "$fsleft" = 0 ]; then
    result T84269-rm OK "the volume, its metadata pool and its data pool chain were removed"
else
    result T84269-rm ISSUE "rc $vrc, file systems left $fsleft, pools left: '$left'"
fi

note "summary ($(git -C "$SRC" log --oneline -1))"
bad=0
for id in "${ORDER[@]}"; do
    printf '  %-22s %-13s %s\n' "$id" "${RES[$id]}" "${DESC[$id]}"
    [ "${RES[$id]}" != OK ] && bad=$((bad + 1))
done
echo "  $bad check(s) not OK; logs: $DEST"
[ "$bad" = 0 ]
