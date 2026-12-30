#!/bin/bash
# Rolling restart of the vstart cluster in $CEPH_BUILD onto the binaries
# of a snapshot directory (bin/ + lib/), e.g. one made by make_snapshot.sh.
# The cluster keeps running from $CEPH_BUILD (its ceph.conf, dev/, out/);
# only the mon and osd executables and their libraries change.
# Source the printed exports before running chaos against the upgraded cluster.
set -e
S=${1:?snapshot dir}
. "$(dirname "$0")/env.sh"
B=$CEPH_BUILD
export LD_LIBRARY_PATH=$S/lib:$LD_LIBRARY_PATH
export CEPH_ARGS="--erasure_code_dir=$S/lib --plugin_dir=$S/lib"
waitpid_gone() { for i in $(seq 1 120); do kill -0 $1 2>/dev/null || return 0; sleep 1; done; return 1; }
clean() {
    for _ in $(seq 1 90); do
        bad=$(env -u CEPH_ARGS ceph pg ls -f json 2>/dev/null |
              jq '[.pg_stats[] | select(.state | startswith("active+clean") | not)] | length')
        [ "$bad" = 0 ] && return 0; sleep 5
    done; echo "not clean"; return 1
}
start_mon() {
    for _ in $(seq 1 12); do
        env -u CEPH_KEYRING $S/bin/ceph-mon -i $1 -c $B/ceph.conf >/dev/null 2>&1 && return 0
        sleep 10
    done; echo "mon.$1 did not start"; return 1
}
full_quorum() {
    for _ in $(seq 1 60); do
        [ "$(env -u CEPH_ARGS ceph quorum_status -f json | jq '.quorum_names|length')" = 3 ] && return 0
        sleep 3
    done; echo "the monitors are not all in quorum"; return 1
}
for m in a b c; do
    pid=$(cat $B/out/mon.$m.pid); kill $pid; waitpid_gone $pid
    start_mon $m
    full_quorum
    echo "mon.$m -> $(readlink /proc/$(cat $B/out/mon.$m.pid)/exe)"
done
for o in $(env -u CEPH_ARGS ceph osd ls); do
    pid=$(cat $B/out/osd.$o.pid)
    exe=$(readlink "/proc/$pid/exe" 2>/dev/null || true)
    is_crimson=${CRIMSON:-0}
    case "$exe" in *crimson-osd) is_crimson=1 ;; esac
    if [ "$is_crimson" = 1 ]; then
        kill "$pid" 2>/dev/null || true
        for _ in $(seq 1 15); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 1
        done
        kill -9 "$pid" 2>/dev/null || true
        waitpid_gone "$pid"
        rm -f "$B/out/osd.$o.pid"
        setsid env -u CEPH_KEYRING $S/bin/crimson-osd -i $o -c $B/ceph.conf >>"$B/out/osd.$o.stdout" 2>&1 </dev/null &
        for _ in $(seq 1 60); do
            [ -s "$B/out/osd.$o.pid" ] && kill -0 "$(cat "$B/out/osd.$o.pid")" 2>/dev/null && break
            sleep 1
        done
    else
        kill $pid; waitpid_gone $pid
        env -u CEPH_KEYRING $S/bin/ceph-osd -i $o -c $B/ceph.conf >/dev/null 2>&1
    fi
    sleep 5; clean
    echo "osd.$o -> $(readlink /proc/$(cat $B/out/osd.$o.pid)/exe)"
done
echo "export CHAOS_BIN_DIR=$S/bin LD_LIBRARY_PATH=$S/lib:\$LD_LIBRARY_PATH CEPH_ARGS=\"$CEPH_ARGS\""
