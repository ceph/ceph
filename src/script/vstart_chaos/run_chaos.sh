#!/bin/bash
# One chaos run, start to finish, on the vstart cluster in $CEPH_BUILD
# (see env.sh), from the source root:
#
#   CEPH_BUILD=$PWD/build src/script/vstart_chaos/run_chaos.sh [options]
#
# CEPH_BUILD defaults to the main checkout's build/ even when the scripts are
# in a worktree; set it explicitly there. The run prints the build dir and
# its binaries' version before destroying anything.
#
#   1. stop the running cluster (by its pid files) and wipe it
#   2. create a fresh cluster with one test pool (setup_cluster.sh)
#   3. optionally rolling-restart mons/OSDs onto a binary snapshot
#      (upgrade_cluster.sh)
#   4. run chaos.py with every read policy, and with a multi-zone pool every
#      zone failover variant
#   5. summarise: result, cycles, findings, crashes, asserts, final health
#
# usage: run_chaos.sh [options]
#   -s DIR    binary snapshot to run (default: the binaries in $CEPH_BUILD)
#   -b DIR    build dir to snapshot first into a new dir under $CHAOS_SNAPS
#             (e.g. a worktree's build/); overrides -s
#   -S SEED   chaos seed (default random)
#   -t SECS   wall-clock limit for the chaos phase (default 36000)
#   -c N      number of cycles, 0 = until failure/limit (default 0)
#   -n NAME   run name (default chaos-<date>-s<seed>)
#   -p TYPE   pool type: erasure (default, or replicated with --crimson) or replicated
#   -C, --crimson
#             use crimson-osd instead of classic ceph-osd
#             (defaults pool type to replicated unless -p is given)
#   --crimson-store STORE
#             seastore (default) or bluestore
#   --crimson-smp N
#             number of Seastar reactor cores per crimson-osd (default 1)
#   --crimson-memory SIZE
#             Seastar memory limit per crimson-osd (default 2G)
#   --pg-log-debug
#             enable osd_debug_verify_pg_log_keys on OSDs
#   --osd-count N
#             number of OSDs in the vstart cluster (default 8)
#   -z N      zones: 1 (default) or 2.  With 2 the pool spans two datacenters
#             in stretch mode: a --num_zones 2 pool where the monitors support
#             it, otherwise global stretch mode (replicated pools only, so
#             without --num_zones in $CEPH_BUILD/bin/ceph-mon -z 2 needs
#             -p replicated)
#   -g        with -z 2, use global stretch mode even where --num_zones exists
#   -k K -m M EC profile (default 2+1)
#   -r N      replicated pool size per zone (default 3, or 2 with zones;
#             global stretch mode needs 2)
#   -L        single-zone EC pool without allow_ec_optimizations
#   -l LEVELS daemon log levels, as file/memory levels (the memory levels
#             reach the log only when a daemon crashes):
#               low      as default, but 1 in the file for the OSDs' monc,
#                        objecter, mgrc, reserver and objclass and for the
#                        manager, which vstart -d logs at 10 to 20
#               default  debug_osd and debug_mon 1/20, debug_ms 0/5
#               high     debug_osd and debug_mon 20 and debug_ms 1 on OSDs
#                        and monitors, for the detail of stuck ops
#             Besides up to 1G while the cluster is created, a two-zone EC
#             2+1 run logs about 0.1G (low), 0.3G (default) or 65G (high)
#             an hour to $CEPH_BUILD/out, so keep high runs short (-c, -t);
#             -D osd:osd=10 roughly halves high
#   -D LIST   more levels after -l, comma separated
#             [osd:|mon:|mgr:]SUBSYS=LEVEL[/MEMLEVEL], for every daemon type
#             without a prefix, e.g. -D osd=10,ms=1 or -D osd:bluestore=1/20
#   -x        stop the cluster after the run (default: leave it for inspection)
#   -y        do not ask before destroying the existing cluster
# Extra arguments after -- are passed to chaos.py.
#
# To run several at once on one host, give each its own CEPH_BUILD and its own
# CEPH_PORT (first monitor port, default 30000).
set -e
. "$(dirname "$0")/env.sh"
B=$CEPH_BUILD
SNAP=
BUILD_DIR='' SEED='' LIMIT=36000 CYCLES=0 NAME='' STOP=0 YES=0 POOL_TYPE_SET=0
export POOL=chaos POOL_TYPE=erasure ZONES=1 K=2 M=1 REPLICAS='' EC_OPT=1 GLOBAL_STRETCH=0 \
       LOG_LEVELS=default DEBUG_LEVELS='' \
       CRIMSON=${CRIMSON:-0} CRIMSON_STORE=${CRIMSON_STORE:-seastore} CRIMSON_SMP=${CRIMSON_SMP:-1} CRIMSON_MEM=${CRIMSON_MEM:-2G} \
       OSD=${OSD:-8} PG_LOG_DEBUG=${PG_LOG_DEBUG:-0}

# Pre-parse long options (preserving -- and everything after it for chaos.py)
SHORT_ARGS=()
while [ $# -gt 0 ]; do
    case "$1" in
        --) SHORT_ARGS+=("$@"); break ;;
        --crimson) CRIMSON=1; shift ;;
        --crimson-store) CRIMSON_STORE=${2:?--crimson-store requires an argument}; shift 2 ;;
        --crimson-store=*) CRIMSON_STORE=${1#*=}; shift ;;
        --crimson-smp) CRIMSON_SMP=${2:?--crimson-smp requires an argument}; shift 2 ;;
        --crimson-smp=*) CRIMSON_SMP=${1#*=}; shift ;;
        --crimson-memory) CRIMSON_MEM=${2:?--crimson-memory requires an argument}; shift 2 ;;
        --crimson-memory=*) CRIMSON_MEM=${1#*=}; shift ;;
        --pg-log-debug) PG_LOG_DEBUG=1; shift ;;
        --osd-count) OSD=${2:?--osd-count requires an argument}; shift 2 ;;
        --osd-count=*) OSD=${1#*=}; shift ;;
        --help) SHORT_ARGS+=(-h); shift ;;
        --*) echo "unknown option: $1"; exit 2 ;;
        *) SHORT_ARGS+=("$1"); shift ;;
    esac
done
set -- "${SHORT_ARGS[@]}"

while getopts "Cs:b:S:t:c:n:p:z:gk:m:r:Ll:D:xyh" o; do
    case $o in
        C) CRIMSON=1 ;;
        s) SNAP=$OPTARG ;; b) BUILD_DIR=$OPTARG ;; S) SEED=$OPTARG ;;
        t) LIMIT=$OPTARG ;; c) CYCLES=$OPTARG ;; n) NAME=$OPTARG ;;
        p) POOL_TYPE=$OPTARG; POOL_TYPE_SET=1 ;; z) ZONES=$OPTARG ;; g) GLOBAL_STRETCH=1 ;; r) REPLICAS=$OPTARG ;;
        k) K=$OPTARG ;; m) M=$OPTARG ;; L) EC_OPT=0 ;; x) STOP=1 ;; y) YES=1 ;;
        l) LOG_LEVELS=$OPTARG ;; D) DEBUG_LEVELS=$OPTARG ;;
        h|*) sed -n '2,/^set -e/p' $0 | sed '$d; s/^# \{0,1\}//'; exit 2 ;;
    esac
done
shift $((OPTIND - 1))
if [ "$CRIMSON" = 1 ] && [ "$POOL_TYPE_SET" = 0 ]; then
    POOL_TYPE=replicated
fi
SEED=${SEED:-$((RANDOM * 32768 + RANDOM))}
NAME=${NAME:-chaos-$(date +%m%d-%H%M)-s$SEED}
R=$CHAOS_RUNS/$NAME
[ -e "$R" ] && { echo "$R already exists"; exit 1; }
say() { echo "[$(date +%T)] $*"; }

running_daemons() {
    for f in $B/out/*.pid; do
        [ -e "$f" ] && kill -0 "$(cat "$f")" 2>/dev/null && basename "$f" .pid
    done
}

stop_cluster() {
    local pids=() p wait_secs=60
    [ "$CRIMSON" = 1 ] && wait_secs=10
    for f in "$B"/out/*.pid; do
        [ -e "$f" ] || continue
        p=$(cat "$f"); kill -0 "$p" 2>/dev/null && pids+=("$p")
    done
    [ ${#pids[@]} = 0 ] && return 0
    say "stopping ${#pids[@]} daemons"
    kill "${pids[@]}" 2>/dev/null || true
    for _ in $(seq 1 "$wait_secs"); do
        p=0; for x in "${pids[@]}"; do kill -0 "$x" 2>/dev/null && p=1; done
        [ $p = 0 ] && return 0; sleep 1
    done
    kill -9 "${pids[@]}" 2>/dev/null || true
}

# --- 0. preflight
case $POOL_TYPE in erasure|replicated) ;; *) echo "-p must be erasure or replicated"; exit 2 ;; esac
case $ZONES in 1|2) ;; *) echo "-z must be 1 or 2"; exit 2 ;; esac
case $CRIMSON_STORE in seastore|bluestore) ;; *) echo "--crimson-store must be seastore or bluestore"; exit 2 ;; esac
case $LOG_LEVELS in low|default|high) ;; *) echo "-l must be low, default or high"; exit 2 ;; esac
for kv in ${DEBUG_LEVELS//,/ }; do
    [[ $kv =~ ^((osd|mon|mgr):)?[a-z0-9_]+=[0-9]+(/[0-9]+)?$ ]] ||
        { echo "-D: '$kv' is not [osd:|mon:|mgr:]SUBSYS=LEVEL[/MEMLEVEL]"; exit 2; }
done
[ -x $B/bin/ceph-mon ] || { echo "no $B/bin/ceph-mon: set CEPH_BUILD to a build dir"; exit 1; }
OSD_BIN=$([ "$CRIMSON" = 1 ] && echo crimson-osd || echo ceph-osd)
[ -x "$B/bin/$OSD_BIN" ] || { echo "no $B/bin/$OSD_BIN: build $OSD_BIN first"; exit 1; }
# setup_cluster.sh runs on $B's monitors whatever -s or -b say
GLOBAL=
if [ $ZONES = 2 ]; then
    if [ $GLOBAL_STRETCH = 1 ]; then
        GLOBAL="-g"
    elif ! grep -qaF 'name=num_zones,type=CephInt' $B/bin/ceph-mon; then
        GLOBAL="-z 2 with $B/bin/ceph-mon (no 'osd pool create --num_zones')"
    fi
    if [ -n "$GLOBAL" ] && { [ $POOL_TYPE = erasure ] || [ "${REPLICAS:-2}" != 2 ]; }; then
        echo "$GLOBAL takes a replicated pool (-p replicated) with 2 copies per zone"; exit 2
    fi
fi
if [ $POOL_TYPE = erasure ]; then
    CONFIG="erasure k=$K m=$M"
    [ $ZONES = 1 ] && [ $EC_OPT = 0 ] && CONFIG="$CONFIG legacy"
else
    CONFIG="replicated size/zone=${REPLICAS:-$([ $ZONES = 1 ] && echo 3 || echo 2)}"
fi
CONFIG="$CONFIG zones=$ZONES"
[ -n "$GLOBAL" ] && CONFIG="$CONFIG global-stretch"
[ "$CRIMSON" = 1 ] && CONFIG="$CONFIG crimson($CRIMSON_STORE,smp=$CRIMSON_SMP,mem=$CRIMSON_MEM)"
[ "$PG_LOG_DEBUG" = 1 ] && CONFIG="$CONFIG pg-log-debug"
CONFIG="$CONFIG osds=$OSD logs=$LOG_LEVELS${DEBUG_LEVELS:+ debug=$DEBUG_LEVELS}"
for p in $(pgrep -f '^python3 [c]haos.py' || true); do
    # a run on the cluster of another build dir is no problem, if CEPH_PORT
    # keeps their monitors apart; one that cannot be read may be on this one
    other=$(tr '\0' '\n' 2>/dev/null < "/proc/$p/environ" | sed -n 's/^CEPH_BUILD=//p' || true)
    if [ -z "$other" ] || [ "$(realpath -q "$other")" = "$(realpath "$B")" ]; then
        echo "a chaos run is already in progress (pid $p)"; exit 1
    fi
done
ver=$($B/bin/ceph-mon --version 2>/dev/null | head -1)
top=$(git -C $B rev-parse --show-toplevel 2>/dev/null || true)
WHERE="CEPH_BUILD=$B: ${ver:-ceph-mon --version failed}; source $top at $(git -C $B log -1 --format='%h %s' 2>/dev/null || true)"
[ "$top" = "$(git -C $CHAOS_DIR rev-parse --show-toplevel)" ] || WHERE="$WHERE (not the tree of $CHAOS_DIR)"
up=$(running_daemons | tr '\n' ' ')
if { [ -n "$up" ] || [ -d $B/dev ]; } && [ $YES = 0 ]; then
    echo "$WHERE"
    read -r -p "Destroy the vstart cluster in $B (${up:-not running})? [y/N] " a
    [ "$a" = y ] || exit 1
fi
if [ -n "$BUILD_DIR" ]; then
    SNAP=$CHAOS_SNAPS/$(basename "$(dirname "$(realpath "$BUILD_DIR")")")-$(date +%m%d-%H%M)
    say "snapshotting $BUILD_DIR -> $SNAP"
    mkdir -p $CHAOS_SNAPS
    $CHAOS_DIR/make_snapshot.sh $BUILD_DIR $SNAP
fi
[ -z "$SNAP" ] || [ -x "$SNAP/bin/$OSD_BIN" ] || { echo "no snapshot ($OSD_BIN) at $SNAP"; exit 1; }
# vstart devices are sparse: 8 x (4G block + 512M db + 128M wal) plus logs can
# grow to ~40G over a long run; chaos.py stops cleanly below 10G free
# dev/ and out/ can be links to another file system than $B's
data=; for d in dev out; do [ -d "$B/$d" ] && data="$data $B/$d/"; done
free=$(( $(df --output=avail -k ${data:-$B} | tail -n +2 | sort -n | head -1) / 1048576 ))
old=$(du -sk "$B/dev/" 2>/dev/null | cut -f1)
reclaim=$(( ${old:-0} / 1048576 ))
if [ $((free + reclaim)) -lt 20 ]; then
    echo "${data:-$B} has ${free}G free (+${reclaim}G from the old cluster); need at least 20G"; exit 1
elif [ $((free + reclaim)) -lt 40 ]; then
    echo "warning: ${data:-$B} has $((free + reclaim))G for the cluster; a long run may stop on the disk guard"
fi
[ $LOG_LEVELS = high ] && echo "warning: -l high logs tens of G an hour; chaos.py stops below 10G free"
mkdir -p $R
exec > >(tee -a $R/run.log) 2>&1
say "$WHERE"
say "run $NAME: binaries ${SNAP:-$B/bin} ($(cat $SNAP/VERSION 2>/dev/null || git -C $B log -1 --format='%h %s')), seed $SEED, $CONFIG, limit ${LIMIT}s"

# --- 1+2. fresh cluster
stop_cluster
# vstart.sh -n keeps the daemon logs of the cluster it replaces
rm -f "$B"/out/{osd,mon,mgr}.*.{log,stdout} "$B"/out/cluster.mon.*.log
say "creating cluster"
T0=$(date +%s)
OSD=$OSD $CHAOS_DIR/setup_cluster.sh > $R/setup.log 2>&1 || {
    say "setup failed, see $R/setup.log"; grep '^setup_cluster.sh: ' $R/setup.log; exit 1; }

# --- 3. onto the snapshot
if [ -n "$SNAP" ]; then
    say "upgrading daemons to $SNAP"
    $CHAOS_DIR/upgrade_cluster.sh $SNAP > $R/upgrade.log 2>&1 || { say "upgrade failed, see $R/upgrade.log"; exit 1; }
    export CHAOS_BIN_DIR=$SNAP/bin LD_LIBRARY_PATH=$SNAP/lib:$LD_LIBRARY_PATH \
           CEPH_ARGS="--erasure_code_dir=$SNAP/lib --plugin_dir=$SNAP/lib"
fi
ceph -s | sed 's/^/    /'

# --- 4. chaos
say "chaos started (tail -f $R/chaos.out)"
CHAOS_EXTRA=()
[ "$CRIMSON" = 1 ] && CHAOS_EXTRA+=(--crimson)
set +e
( cd $CHAOS_DIR && python3 chaos.py --pool $POOL --cycles $CYCLES --duration $LIMIT \
    --seed $SEED --quiesce-every 30 --revive-timeout 2400 --clean-timeout 2400 \
    --read-policies none,localize,balance \
    --zf-variants standard,osds_first,flap,surviving_loss,mon_only \
    --rundir $R/chaos "${CHAOS_EXTRA[@]}" "$@" > $R/chaos.out 2>&1 )
rc=$?
set -e
if { [ $rc != 0 ] && [ $rc != 124 ]; } || grep -qs DUP_ACTING $R/chaos/findings.log; then
    say "archiving daemon logs to $R/daemon-logs.tar.gz"
    tar -C $B/out -czf $R/daemon-logs.tar.gz $(cd $B/out && ls osd.*.log osd.*.stdout mon.*.log mon.*.stdout mgr.*.log mgr.*.stdout 2>/dev/null) || true
fi

# --- 5. conclusion
{
echo "=============== $NAME summary ==============="
echo "binaries : ${SNAP:-$B/bin}  $(cat $SNAP/VERSION 2>/dev/null || git -C $B log -1 --format='%h %s')"
echo "config   : $CONFIG"
echo "pool     : $(grep -m1 -oE '\] pool [^ ]+ id=.*' $R/chaos.out | cut -c8-)"
echo "seed     : $SEED"
echo "duration : $(( ($(date +%s) - T0) / 60 )) min"
last=$(grep -oE 'cycle [0-9]+' $R/chaos.out | tail -1)
case $rc in
    0)   res="PASS: completed $CYCLES cycles" ;;
    124) res="PASS: stopped at the time limit or on SIGTERM, no failure" ;;
    *)   res="STOPPED rc=$rc: $(grep -m1 'FATAL' $R/chaos.out | sed 's/.*>> //')" ;;
esac
echo "result   : $res"
echo "cycles   : ${last#cycle }"
echo "actions  :"
awk '{print $3}' $R/chaos/timeline.log 2>/dev/null | sed 's/\[.*//' | sort | uniq -c | sort -rn | sed 's/^/    /'
echo "findings :"
[ -s $R/chaos/findings.log ] && sed 's/^/    /' $R/chaos/findings.log || echo "    none"
echo "asserts/aborts in daemon logs:"
grep -aHE 'FAILED ceph_assert|\*\*\* Caught signal|ceph_assert\(|Aborting on shard|Got SIG(ABRT|SEGV|BUS|ILL|FPE)|bad_alloc' $B/out/{osd,mon}.*.{log,stdout} 2>/dev/null \
    | sort -u | head -20 | sed 's/^/    /' || true
echo "health   : $(ceph health 2>/dev/null)"
echo "diag     : $(ls -d $R/chaos/diag-* 2>/dev/null | tr '\n' ' ')"
} | tee $R/SUMMARY

# --- 6. teardown
if [ $STOP = 1 ]; then
    stop_cluster
    say "cluster stopped"
else
    say "cluster left running for inspection (stop with: $0 ... -x, or src/stop.sh)"
fi
exit $rc
