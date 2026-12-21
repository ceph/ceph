#!/usr/bin/env bash
#
# Recovery push from a primary whose own shard has a bad hinfo (legacy EC).
#
# When the primary pushes an object to a replica and cannot get a valid
# hinfo for its own shard, it must mark its own shard missing, rebuild the
# object from the other shards and then push it.
#
# continue_recovery_op() used to erase the RecoveryOp from recovery_ops and
# then hand op.hoid, which lived inside the erased entry, to
# on_failed_pull().  With an object name too long for the std::string
# short-string buffer the allocator had overwritten the freed name, the
# lookup in PrimaryLogPG::recovering missed and the primary failed
# ceph_assert(recovering.count(soid)).  A short name lives inside the freed
# map node and usually survived, so both lengths are tested.
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7157" # git grep '\<7157\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--osd_mclock_override_recovery_settings=true "
    # The hinfo check is only in the legacy EC backend.
    CEPH_ARGS+="--osd_pool_default_flag_ec_optimizations=false "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function osd_alive() {
    local dir=$1
    local id=$2
    local pid=$(cat $dir/osd.$id.pid 2>/dev/null)
    test -n "$pid" && kill -0 $pid 2>/dev/null
}

#
# Write $objname while one non-primary shard is down, so that shard is
# missing it; remove hinfo_key from the primary's shard; then bring the
# missing shard back, so the primary must push the object.
#
function recover_with_bad_primary_hinfo() {
    local dir=$1
    local objname=$2
    local poolname=ecpool

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    # k=2 m=2: with the primary's shard unusable and one shard missing
    # there are still k good shards to rebuild the object from.
    for id in 0 1 2 3 ; do
        run_osd $dir $id || return 1
    done
    ceph osd set noout || return 1

    ceph osd erasure-code-profile set myprofile \
        plugin=jerasure k=2 m=2 crush-failure-domain=osd || return 1
    create_pool $poolname 1 1 erasure myprofile || return 1
    ceph osd pool set $poolname allow_ec_overwrites true || return 1
    test "$(ceph osd pool get $poolname allow_ec_optimizations --format=json | \
            jq -r '.allow_ec_optimizations')" = "false" || return 1
    wait_for_clean || return 1

    local pgid=$(get_pg $poolname $objname)
    local -a osds=($(get_osds $poolname $objname))
    local primary=${osds[0]}
    local down=${osds[1]}
    echo "object $objname (${#objname} chars) pg $pgid acting ${osds[*]}" \
         "primary osd.$primary, will stop osd.$down"

    # 1. The replica misses the write.
    kill_daemons $dir TERM osd.$down || return 1
    ceph osd down osd.$down
    wait_for_peered || return 1
    dd if=/dev/urandom of=$dir/ORIGINAL bs=4096 count=4 2>/dev/null
    rados --pool $poolname put $objname $dir/ORIGINAL || return 1

    # 2. The primary's own shard loses its hinfo.  The helper stops the
    #    OSD, runs ceph-objectstore-tool and starts it again, so the
    #    primary has no cached hinfo for the object afterwards.
    _objectstore_tool_nowait $dir $primary $objname rm-attr hinfo_key || return 1
    wait_for_peered || return 1
    test "$(get_primary $poolname $objname)" = "$primary" || return 1

    # 3. The replica returns; the primary must push the object to it.
    activate_osd $dir $down || return 1

    local i
    for i in $(seq 1 120) ; do
        osd_alive $dir $primary || break
        grep -q "has inconsistent hinfo" $dir/osd.$primary.log && break
        sleep 1
    done
    sleep 5    # on_failed_pull runs right after the inconsistent hinfo message

    grep -q "has inconsistent hinfo" $dir/osd.$primary.log || {
        echo "FAIL: the primary never reached the inconsistent-hinfo path"
        return 1
    }
    if grep -q "FAILED ceph_assert(recovering.count(soid))" $dir/osd.$primary.log ; then
        grep -B 3 -A 12 "FAILED ceph_assert(recovering.count(soid))" \
             $dir/osd.$primary.log | head -40
        echo "FAIL: osd.$primary asserted in on_failed_pull for $objname"
        return 1
    fi
    if ! osd_alive $dir $primary ; then
        tail -50 $dir/osd.$primary.log
        echo "FAIL: osd.$primary died during recovery of $objname"
        return 1
    fi

    # The primary marks its own shard missing, pulls the object from the
    # other shards and then pushes it to the replica.
    grep -q "primary missing oid .*:::$objname:head" $dir/osd.$primary.log || {
        echo "FAIL: on_failed_pull did not mark the primary's shard missing"
        return 1
    }
    wait_for_clean || return 1
    rados --pool $poolname get $objname $dir/COPY || return 1
    cmp $dir/ORIGINAL $dir/COPY || return 1
    echo "PASS: $objname recovered without an assert"
}

# Object names like the ones rados bench writes are well past the
# 15-character short-string limit.
function TEST_recovery_bad_primary_hinfo_long_name() {
    local dir=$1
    recover_with_bad_primary_hinfo $dir \
        benchmark_data_recovery_bad_hinfo_object219 || return 1
}

# The same sequence with a name that fits the short-string buffer.
function TEST_recovery_bad_primary_hinfo_short_name() {
    local dir=$1
    recover_with_bad_primary_hinfo $dir obj219 || return 1
}

main test-erasure-recovery-bad-hinfo "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh test-erasure-recovery-bad-hinfo.sh"
# End:
