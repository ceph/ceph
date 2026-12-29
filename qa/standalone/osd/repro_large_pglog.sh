#!/usr/bin/env bash
#
# Reproduce https://tracker.ceph.com/issues/54115: a few thousand PG log
# entries using far more osd_pglog memory than their count suggests.
#
# On an EC pool, overwriting an xattr stores the old value in the log entry
# (ObjectModDesc::setattrs) so the write can be rolled back. Replicated pools
# drop the rollback data, so the same workload there is the control.
#
# The rbd scenario needs no large client xattr: every head write rewrites the
# SnapSet xattr, which grows with snapshots and random overwrites.
#
# Usage: bash repro_large_pglog.sh WORKDIR     (WORKDIR must not exist yet)
# Not executable on purpose: teuthology runs every executable file in this directory.
# Env:   BUILD=<build dir> ENTRIES=3000 BIG=100000 SMALL=64 PORT=7310
#        ONLY_BIG=1 skips the two control scenarios
#        SNAPS=<n> runs only the rbd scenario, with n snapshots
#
# Runs its own mon, mgr and 3 OSDs, and only kills daemons whose pid files are
# in WORKDIR, so a running vstart cluster is not touched.

: "${1:?usage: bash $0 WORKDIR}"
dir=$(readlink -m "$1")
[ -e "$dir" ] && { echo "$dir already exists" >&2; exit 1; }

export CEPH_ROOT=$(readlink -f "$(dirname "${BASH_SOURCE[0]}")/../../..")
BUILD=${BUILD:-$CEPH_ROOT/build}
export CEPH_LIB=$BUILD/lib
export PATH=$BUILD/bin:$CEPH_ROOT/src:$PATH
export LD_LIBRARY_PATH=$CEPH_LIB:$LD_LIBRARY_PATH
export PYTHONPATH=$CEPH_LIB/cython_modules/lib.3:$CEPH_ROOT/src/pybind:$CEPH_ROOT/src/python-common
export CEPH_CONF=/dev/null
export CEPH_ASOK_DIR=$dir/asok

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

ENTRIES=${ENTRIES:-3000}
BIG=${BIG:-100000}
SMALL=${SMALL:-64}

export CEPH_MON="127.0.0.1:${PORT:-7310}" # git grep '\<7310\>' : there must be only one
export CEPH_ARGS="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none --mon-host=$CEPH_MON "
# same log length as in the tracker
OSD_OPTS="--debug-osd=1 --debug-ms=0 --debug-monc=1 --osd-min-pg-log-entries=$ENTRIES --osd-max-pg-log-entries=$ENTRIES"

function overwrite_xattr() {
    local pool=$1 size=$2 i
    head -c $size /dev/zero | tr '\0' x > $dir/xattr
    for i in $(seq 0 15); do
        rados -p $pool create obj$i || return 1
    done
    # 16 writers, each with its own object
    seq $ENTRIES | xargs -P 16 -I{} sh -c \
        "rados -p $pool setxattr obj\$(({} % 16)) big < $dir/xattr" || return 1
}

# osd_pglog is per OSD, so each scenario uses a single pool with one PG
# usage: report LABEL PGID [EXPECTED osd_pg_log_large_entries on every OSD]
function report() {
    local label=$1 pgid=$2 expected=$3 id n rss large
    n=$(ceph pg $pgid query 2>/dev/null | jq .info.stats.log_size)
    for id in 0 1 2; do
        rss=$(($(ps -o rss= -p $(cat $dir/osd.$id.pid)) * 1024))
        CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$id) dump_mempools 2>/dev/null |
            jq -r --arg l "$label" --arg o "osd.$id" --argjson n "$n" --argjson rss "$rss" '
              .mempool.by_pool as $p | $p.osd_pglog as $g |
              "RESULT \($l) \($o) entries=\($n) pglog_bytes=\($g.bytes) bytes_per_entry=\($g.bytes / $n | floor) buffer_anon_bytes=\($p.buffer_anon.bytes) rss_bytes=\($rss)"'
        large=$(CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$id) perf dump osd 2>/dev/null |
            jq .osd.osd_pg_log_large_entries)
        echo "RESULT $label osd.$id large_entries=$large expected=${expected:-any}"
        if [ -n "$expected" ] && [ "$large" != "$expected" ]; then
            echo "RESULT $label osd.$id FAILED: wrong osd_pg_log_large_entries"
            return 1
        fi
    done
}

function scenario() {
    local label=$1 type=$2 size=$3 expected=$4 pgid
    if [ $type = erasure ]; then
        # removing the previous pool also removed its profile
        ceph osd erasure-code-profile set ecprofile k=2 m=1 crush-failure-domain=osd || return 1
        ceph osd pool create test 1 1 erasure ecprofile || return 1
    else
        ceph osd pool create test 1 1 replicated || return 1
    fi
    wait_for_clean || return 1
    pgid=$(ceph osd dump --format json | jq -r '.pools[] | select(.pool_name == "test") | .pool').0
    overwrite_xattr test $size || return 1
    flush_pg_stats || return 1
    report $label $pgid $expected || return 1
    [ "$5" = keep ] && { PGID=$pgid; return 0; }
    ceph osd pool rm test test --yes-i-really-really-mean-it || return 1
    # the next scenario needs an empty log on every OSD
    sleep 5
}

# random 4K writes to a 16M image on an EC data pool, with a snapshot per round
function scenario_rbd() {
    local pgid i
    local bench="rbd bench --io-type write --rbd-cache=false meta/img"
    ceph osd erasure-code-profile set ecprofile k=2 m=1 crush-failure-domain=osd || return 1
    ceph osd pool create meta 1 1 replicated || return 1
    ceph osd pool create test 1 1 erasure ecprofile || return 1
    ceph osd pool set test allow_ec_overwrites true || return 1
    wait_for_clean || return 1
    rbd pool init meta || return 1
    rbd create meta/img --size 16M --data-pool test --image-feature layering,data-pool || return 1
    $bench --io-size 1M --io-total 16M --io-pattern seq || return 1
    for i in $(seq 1 $SNAPS); do
        rbd snap create --no-progress meta/img@s$i || return 1
        $bench --io-size 4K --io-total 8M --io-pattern rand || return 1
    done
    # replace the whole log with writes made after the last snapshot
    $bench --io-size 4K --io-total $(($ENTRIES * 4096)) --io-pattern rand || return 1
    flush_pg_stats || return 1
    pgid=$(ceph osd dump --format json | jq -r '.pools[] | select(.pool_name == "test") | .pool').0
    # with snapshots the count depends on the random writes
    report rbd-ec-snaps-$SNAPS $pgid $([ $SNAPS = 0 ] && echo 0)
}

function main() {
    run_mon $dir a --mon_allow_pool_delete=true || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2; do
        run_osd $dir $id $OSD_OPTS || return 1
    done
    if [ -n "$SNAPS" ]; then
        scenario_rbd
        return
    fi
    if [ -z "$ONLY_BIG" ]; then
        scenario ec-small-xattr erasure $SMALL 0 || return 1
        scenario replicated-big-xattr replicated $BIG 0 || return 1
    fi
    # the first overwrite of each of the 16 objects has no old value to store
    local expected=$(($ENTRIES - 16))
    [ $BIG -gt 65536 ] || expected=0
    scenario ec-big-xattr erasure $BIG $expected keep || return 1

    kill_daemons $dir TERM osd || return 1
    # encoded size of the newest entry, as stored in the pgmeta omap
    local shard key
    for shard in 0 1 2; do
        local cot="ceph-objectstore-tool --data-path $dir/0 --pgid ${PGID}s$shard"
        key=$($cot '' list-omap 2>/dev/null | grep -E '^[0-9]{10}\.' | tail -1)
        [ -n "$key" ] && echo "RESULT ec-big-xattr on-disk osd.0 shard=$shard key=$key value_bytes=$($cot '' get-omap $key 2>/dev/null | wc -c)"
    done
    # entries read back from disk at boot
    for id in 0 1 2; do
        activate_osd $dir $id $OSD_OPTS || return 1
    done
    wait_for_clean || return 1
    # only writes are counted
    report ec-big-xattr-after-restart $PGID 0
}

mkdir -p $dir $CEPH_ASOK_DIR || exit 1
ulimit -n 4096
cd $dir
main > $dir/run.log 2>&1
r=$?
grep ^RESULT $dir/run.log
grep -h "large pg log entry" $dir/osd.*.log
[ $r = 0 ] || echo "FAILED, see $dir/run.log" >&2
kill_daemons $dir KILL
exit $r
