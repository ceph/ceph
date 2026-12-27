#!/usr/bin/env bash
# On an EC pool, a delete renames the object to a generation object and a
# partial overwrite clones the old extents to one, so that the write can be
# rolled back. When the log entry can no longer be rolled back, the OSD must
# remove that generation object. Crimson OSDs did not, so the generation
# objects stayed in the store for ever.
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-log-trim.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7231" # git grep '\<7231\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# number of generation objects in the store of osd.$id, which must be down
function count_generation_objects() {
    local dir=$1
    local id=$2

    crimson-objectstore-tool --data-path $dir/$id \
        --op list --format json > $dir/list.$id || return 1
    # the list must have the objects, or the count says nothing
    grep -q '"oid": *"obj6"' $dir/list.$id || return 1
    # grep -c fails when it counts nothing
    grep -c '"generation"' $dir/list.$id || true
}

function TEST_ec_log_trim_removes_generation_objects() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=seastore \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    # one PG, so that each write rolls the log forward for the earlier ones
    create_pool ecpool 1 1 erasure ecprofile || return 1
    wait_for_clean || return 1
    ceph osd pool ls detail

    head -c $((2 * 32768)) /dev/urandom > $dir/data
    head -c 1000 /dev/urandom > $dir/patch
    local i
    for i in $(seq 1 10); do
        timeout 60 rados -p ecpool put obj$i $dir/data || return 1
    done
    # each partial overwrite stashes the old extents on the shards that
    # it writes: the first data shard and the parity shard
    for i in $(seq 1 10); do
        timeout 60 rados -p ecpool put obj$i $dir/patch --offset 5000 || return 1
    done
    # each delete stashes the object
    for i in $(seq 1 5); do
        timeout 60 rados -p ecpool rm obj$i || return 1
    done
    # A sub-write rolls the log forward up to the writes that all shards
    # have committed, and a client gets its reply only then. So these
    # writes of new objects, which stash nothing, roll everything above
    # forward on every shard.
    for i in 1 2; do
        timeout 60 rados -p ecpool put new$i $dir/data || return 1
    done

    # the OSDs ran the code under test
    if ! grep -E 'trim_rollback_object: trim .*obj[0-9]+' \
            $dir/osd.*.log; then
        echo "no generation object was trimmed"
        return 1
    fi

    for i in $(seq 6 10); do
        timeout 60 rados -p ecpool stat obj$i || return 1
    done

    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done

    # crimson OSDs do not stop on TERM
    kill_daemons $dir KILL osd || return 1
    local count
    local failed=false
    for id in 0 1 2; do
        count=$(count_generation_objects $dir $id)
        if [ -z "$count" ]; then
            echo "cannot list the objects of osd.$id"
            return 1
        fi
        if [ "$count" -ne 0 ]; then
            echo "osd.$id has $count generation objects:"
            grep '"generation"' $dir/list.$id
            failed=true
        fi
    done
    ! $failed
}

main ec-log-trim "$@"
