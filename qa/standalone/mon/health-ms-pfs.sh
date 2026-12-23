#!/usr/bin/env bash

# The MS_PFS_NOT_ENFORCED health warning: raised only if ms_pfs is require
# and crc or msgr1 connections are still allowed, naming each cause.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7190" # git grep '\<7190\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) "
    CEPH_ARGS+="--auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    # only v2 addresses, unless a test asks for v1
    export V2_ARGS="--mon-host=[v2:$CEPH_MON]"

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# auth "none" connections can only be crc, so the client modes stay as they
# are and only the mode lists of the servers matter for the check

# start_mon <dir> <options...>: a monitor with these options, then prints
# the detail of the check.  The leader raises checks from its tick (5 s),
# so give it 20 s; prints nothing if the check is not raised by then.
function start_mon() {
    local dir=$1
    shift
    local i out
    run_mon $dir a "$@" >&2 || return 1
    for i in $(seq 20); do
        out=$(ceph health detail --format json |
              jq -r '.checks.MS_PFS_NOT_ENFORCED // empty | .detail[].message')
        [ -n "$out" ] && break
        sleep 1
    done
    echo -n "$out"
}

SECURE="--ms_mon_cluster_mode=secure --ms_mon_service_mode=secure
        --ms_cluster_mode=secure --ms_service_mode=secure"

function TEST_not_raised_without_require() {
    local dir=$1
    local CEPH_ARGS="$CEPH_ARGS $V2_ARGS"
    local out
    out=$(start_mon $dir --ms_pfs=prefer) || return 1
    test -z "$out" || return 1
}

function TEST_names_each_cause() {
    local dir=$1
    local CEPH_ARGS="$CEPH_ARGS $V2_ARGS"
    local out
    # the default mode lists all contain crc, msgr1 is bound by default
    out=$(start_mon $dir --ms_pfs=require) || return 1
    echo "$out"
    for opt in ms_mon_cluster_mode ms_mon_service_mode ms_cluster_mode \
               ms_service_mode; do
        grep "^$opt = .*crc" <<< "$out" || return 1
    done
    grep "^ms_bind_msgr1 = true" <<< "$out" || return 1
    # client lists do not matter, and the monitor has no v1 address
    ! grep "client_mode" <<< "$out" || return 1
    ! grep "^mon.a has a msgr1 address" <<< "$out" || return 1
    test $(wc -l <<< "$out") = 5 || return 1

    # and it can be turned off
    ceph config set mon mon_warn_on_ms_pfs_not_enforced false
    wait_for_health_gone MS_PFS_NOT_ENFORCED || return 1
}

function wait_for_health_gone() {
    local i
    for i in $(seq 30); do
        ceph health detail | grep -q "$1" || return 0
        sleep 1
    done
    return 1
}

function TEST_msgr1_monitor() {
    local dir=$1
    local CEPH_ARGS="$CEPH_ARGS --mon-host=[v2:$CEPH_MON,v1:127.0.0.1:7191]"
    local out
    out=$(start_mon $dir --ms_pfs=require $SECURE --ms_mon_service_mode="secure crc" \
          --ms_bind_msgr1=false) || return 1
    echo "$out"
    grep "^ms_mon_service_mode = 'secure crc'" <<< "$out" || return 1
    grep "^mon.a has a msgr1 address" <<< "$out" || return 1
    test $(wc -l <<< "$out") = 2 || return 1
}

main health-ms-pfs "$@"
