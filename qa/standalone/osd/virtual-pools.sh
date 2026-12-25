#!/usr/bin/env bash
#
# Copyright (c) 2026 Clyso Technologies Inc.
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Library Public License for more details.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7360" # git grep '\<7360\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function start_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=3 || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    run_osd $dir 1 || return 1
    run_osd $dir 2 || return 1

    ceph osd pool create base 8 || return 1
    ceph osd pool application enable base rados || return 1
    wait_for_clean || return 1
}

# id of virtual pool $1, empty if there is none
function vpool_id() {
    ceph osd dump --format json | \
        jq -r ".virtual_pools[] | select(.pool_name == \"$1\") | .pool"
}

# objects of pool $1 in "ceph df"
function df_objects() {
    ceph df --format json | \
        jq -r ".pools[] | select(.name == \"$1\") | .stats.objects"
}

function df_stored() {
    ceph df --format json | \
        jq -r ".pools[] | select(.name == \"$1\") | .stats.stored"
}

# wait until "ceph df" shows $2 objects in pool $1
function wait_for_df_objects() {
    local pool=$1
    local want=$2
    local i
    for i in $(seq 1 60) ; do
        test "$(df_objects $pool)" = "$want" && return 0
        sleep 1
    done
    echo "pool $pool: $(df_objects $pool) objects in ceph df, want $want"
    return 1
}

function put_objects() {
    local pool=$1
    local count=$2
    local file=$3
    local nspace=$4
    local i
    for i in $(seq 1 $count) ; do
        rados -p $pool ${nspace:+-N $nspace} put obj$i $file || return 1
    done
}

function TEST_create_and_namespaces() {
    local dir=$1

    start_cluster $dir || return 1

    ceph osd pool create-virtual tenant1 base || return 1
    ceph osd pool create-virtual tenant2 base || return 1
    local id1=$(vpool_id tenant1)
    # creating it again is not an error and changes nothing
    ceph osd pool create-virtual tenant1 base || return 1
    test "$(vpool_id tenant1)" = "$id1" || return 1
    # pools and virtual pools share one name space
    ! ceph osd pool create-virtual base base || return 1
    ! ceph osd pool create tenant1 8 || return 1
    ceph osd pool create other 8 || return 1
    ! ceph osd pool rename other tenant1 || return 1
    ! ceph osd pool create-virtual tenant1 other || return 1
    # the base pool must exist and must not be virtual itself
    ! ceph osd pool create-virtual tenant3 nosuchpool || return 1
    ! ceph osd pool create-virtual tenant3 tenant1 || return 1

    local id2=$(vpool_id tenant2)
    test -n "$id1" || return 1
    test -n "$id2" || return 1
    test "$id1" != "$id2" || return 1
    rados lspools | grep -qx tenant1 || return 1
    rados lspools | grep -qx tenant2 || return 1

    dd if=/dev/urandom of=$dir/data bs=4096 count=1 || return 1
    put_objects tenant1 5 $dir/data || return 1
    put_objects tenant1 3 $dir/data ns || return 1
    put_objects tenant2 2 $dir/data || return 1
    put_objects base 4 $dir/data || return 1

    # each pool sees its own objects, under the names it wrote them with
    test "$(rados -p tenant1 ls | wc -l)" = 5 || return 1
    test "$(rados -p tenant1 -N ns ls | wc -l)" = 3 || return 1
    test "$(rados -p tenant1 ls --all | wc -l)" = 8 || return 1
    ! rados -p tenant1 ls --all | grep -q vpool || return 1
    test "$(rados -p tenant2 ls --all | wc -l)" = 2 || return 1
    test "$(rados -p base ls | wc -l)" = 4 || return 1

    # in the base pool they live in the namespaces of the virtual pool
    test "$(rados -p base ls --all | grep -c "^vpool\.$id1/")" = 8 || return 1
    test "$(rados -p base ls --all | grep -c "^vpool\.$id2/")" = 2 || return 1

    rados -p tenant1 get obj1 $dir/out || return 1
    cmp $dir/data $dir/out || return 1
    rados -p tenant1 -N ns get obj1 $dir/out || return 1
    cmp $dir/data $dir/out || return 1
    ! rados -p tenant2 get obj5 $dir/out || return 1
}

function TEST_stats() {
    local dir=$1

    start_cluster $dir || return 1

    ceph osd pool create-virtual tenant1 base || return 1
    ceph osd pool create-virtual tenant2 base || return 1

    dd if=/dev/urandom of=$dir/data bs=4096 count=1 || return 1
    put_objects tenant1 20 $dir/data || return 1
    put_objects tenant2 7 $dir/data || return 1
    put_objects base 3 $dir/data || return 1

    wait_for_df_objects tenant1 20 || return 1
    wait_for_df_objects tenant2 7 || return 1
    test "$(df_stored tenant1)" = $((20 * 4096)) || return 1
    test "$(df_stored tenant2)" = $((7 * 4096)) || return 1
    # the base pool's own numbers still cover everything in its PGs
    wait_for_df_objects base 30 || return 1

    rados -p tenant1 rm obj1 || return 1
    rados -p tenant1 rm obj2 || return 1
    rados -p tenant2 truncate obj1 1024 || return 1
    wait_for_df_objects tenant1 18 || return 1
    test "$(df_stored tenant1)" = $((18 * 4096)) || return 1
    test "$(df_stored tenant2)" = $((6 * 4096 + 1024)) || return 1

    # the counts survive a split, a merge and a restart of the OSDs
    ceph osd pool set base pg_num 16 || return 1
    sleep 5
    wait_for_clean || return 1
    wait_for_df_objects tenant1 18 || return 1
    wait_for_df_objects tenant2 7 || return 1

    ceph osd pool set base pg_num 8 || return 1
    sleep 5
    wait_for_clean || return 1
    wait_for_df_objects tenant1 18 || return 1
    wait_for_df_objects tenant2 7 || return 1

    kill_daemons $dir TERM osd || return 1
    activate_osd $dir 0 || return 1
    activate_osd $dir 1 || return 1
    activate_osd $dir 2 || return 1
    wait_for_clean || return 1
    put_objects tenant1 2 $dir/data || return 1
    wait_for_df_objects tenant1 20 || return 1
    wait_for_df_objects tenant2 7 || return 1
    test "$(df_stored tenant1)" = $((20 * 4096)) || return 1
}

function TEST_quota() {
    local dir=$1

    start_cluster $dir || return 1

    ceph osd pool create-virtual tenant1 base || return 1
    ceph osd pool create-virtual tenant2 base || return 1
    ceph osd pool set-quota tenant1 max_objects 10 || return 1
    ceph osd pool get-quota tenant1 --format json | \
        jq -e '.quota_max_objects == 10' || return 1

    dd if=/dev/urandom of=$dir/data bs=4096 count=1 || return 1
    put_objects tenant1 10 $dir/data || return 1

    local i
    for i in $(seq 1 60) ; do
        ceph health detail | grep -q "virtual pool 'tenant1' is full" && break
        sleep 1
    done
    ceph health detail | grep -q POOL_FULL || return 1
    ceph health detail | grep -q "virtual pool 'tenant1' is full" || return 1
    ceph osd dump --format json | \
        jq -e '.virtual_pools[] | select(.pool_name == "tenant1") | .full_quota' || return 1

    # a write to the full pool blocks; its neighbours are not affected
    ! timeout 10 rados -p tenant1 put blocked $dir/data || return 1
    put_objects tenant2 3 $dir/data || return 1
    put_objects base 3 $dir/data || return 1

    # deleting is still possible, and lifting the quota unblocks writes
    rados -p tenant1 rm obj1 --force-full || return 1
    ceph osd pool set-quota tenant1 max_objects 0 || return 1
    for i in $(seq 1 60) ; do
        ceph health detail | grep -q POOL_FULL || break
        sleep 1
    done
    ! ceph health detail | grep -q POOL_FULL || return 1
    timeout 60 rados -p tenant1 put unblocked $dir/data || return 1
}

function TEST_remove() {
    local dir=$1

    start_cluster $dir || return 1

    ceph osd pool create-virtual tenant1 base || return 1
    ceph osd pool create-virtual tenant2 base || return 1
    local id1=$(vpool_id tenant1)

    dd if=/dev/urandom of=$dir/data bs=4096 count=1 || return 1
    put_objects tenant1 30 $dir/data || return 1
    put_objects tenant1 5 $dir/data ns || return 1
    put_objects tenant2 6 $dir/data || return 1
    put_objects base 4 $dir/data || return 1

    # objects with clones are removed too
    rbd create --size 16 tenant1/img || return 1
    rbd bench --io-type write --io-size 4M --io-total 16M tenant1/img || return 1
    rbd snap create tenant1/img@snap1 || return 1
    rbd bench --io-type write --io-size 4M --io-total 16M tenant1/img || return 1
    test "$(rados -p base ls --all | grep -c "^vpool\.$id1/")" -gt 35 || return 1

    wait_for_df_objects tenant2 6 || return 1

    ceph osd pool rm-virtual tenant1 || return 1
    ! rados lspools | grep -qx tenant1 || return 1
    ! rados -p tenant1 ls || return 1

    # the OSDs delete the objects in the background; the map keeps the
    # removed pool until every PG of the base pool has finished
    local i
    for i in $(seq 1 120) ; do
        test "$(ceph osd dump --format json | jq '.virtual_pools_purging | length')" = 0 && break
        sleep 1
    done
    test "$(ceph osd dump --format json | jq '.virtual_pools_purging | length')" = 0 || return 1
    test "$(rados -p base ls --all | grep -c "^vpool\.$id1/")" = 0 || return 1

    # nothing else was touched
    test "$(rados -p tenant2 ls | wc -l)" = 6 || return 1
    test "$(rados -p base ls | wc -l)" = 4 || return 1
    wait_for_df_objects tenant2 6 || return 1

    # a new pool of the same name gets a new id and starts empty
    ceph osd pool create-virtual tenant1 base || return 1
    test "$(vpool_id tenant1)" != "$id1" || return 1
    test "$(rados -p tenant1 ls --all | wc -l)" = 0 || return 1

    # a base pool that still has virtual pools cannot be removed
    ceph config set mon mon_allow_pool_delete true || return 1
    ! ceph osd pool rm base base --yes-i-really-really-mean-it || return 1
    ceph osd pool rm-virtual tenant1 || return 1
    ceph osd pool rm-virtual tenant2 || return 1
    ceph osd pool rm base base --yes-i-really-really-mean-it || return 1
}

main virtual-pools "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh virtual-pools.sh"
# End:
