#!/usr/bin/env bash
# Functions for the tests that run on BlueStore and on SeaStore.

# STORES=seastore ../qa/run-standalone.sh ... tests only that one
STORES=${STORES:-bluestore seastore}
STORE=bluestore

# run_on_stores <dir> [<function>...]: each test on each store
function run_on_stores() {
    local dir=$1
    shift
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    local STORE func
    for STORE in $STORES; do
        for func in $funcs; do
            echo "running $func on $STORE"
            setup $dir || return 1
            if ! $func $dir; then
                echo "FAILED: $func on $STORE"
                return 1
            fi
            teardown $dir || return 1
        done
    done
}

# for run_mon: the monitors take overwrites of EC pools on BlueStore only
STORE_MON_ARGS="--mon-debug-no-require-bluestore-for-ec-overwrites=true"

# run_store_osd <dir> <id> [<option>...]: a crimson OSD on $STORE. Not on
# CyanStore: it persists only at umount, so an OSD that is KILLed restarts empty.
function run_store_osd() {
    local dir=$1
    local id=$2
    shift 2
    local -a store_args=(--osd-objectstore=$STORE)
    if [ $STORE = seastore ]; then
        store_args+=(--seastore-device-size=16G)
    fi
    run_crimson_osd $dir $id "${store_args[@]}" \
        --crimson-reactor-backend=epoll "$@" || return 1
}

# store_op <dir> <id> <option>...: the offline tool on the store of a stopped OSD
function store_op() {
    local dir=$1
    local id=$2
    shift 2
    local tool=ceph-objectstore-tool
    [ $STORE = seastore ] && tool=crimson-objectstore-tool
    timeout 120 $tool --type $STORE --data-path $dir/$id "$@"
}
