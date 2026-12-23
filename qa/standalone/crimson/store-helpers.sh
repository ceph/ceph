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

# Options of an OSD for a test that needs a backfill. An OSD that has nothing
# of a PG only needs one if the PG log does not go back to the first write any
# more. Else it recovers from the log, and that can have 10000 entries.
SHORT_PG_LOG="--osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"

# For a test in which clients write during a backfill: it takes small steps, so
# that there are many of them, and moves 200 objects in a second at most. A fast
# host does more than 2000, and is done before the clients have begun.
# There is no osd_recovery_sleep in crimson, but mClock can limit a class to a
# part of the capacity.
PACED_BACKFILL="$SHORT_PG_LOG --osd-backfill-scan-min=4 --osd-backfill-scan-max=8 \
--osd-op-queue=mclock_scheduler --osd-mclock-profile=custom \
--osd-mclock-scheduler-background-best-effort-lim=1 \
--osd-mclock-max-capacity-iops-hdd=200 --osd-mclock-max-capacity-iops-ssd=200"

# wait_until_moved <pool> <osd>: until the PGs are clean without this OSD,
# which has been marked out. The last reports may still be from before that, and
# wait_for_clean returns at once then.
function wait_until_moved() {
    local pool=$1
    local osd=$2
    local i
    for ((i = 0; i < 150; i++)); do
        if ceph pg ls-by-pool $pool -f json |
                jq -e --argjson osd $osd '.pg_stats | length > 0 and
                    all(.acting | index($osd) == null)' > /dev/null; then
            wait_for_clean
            return
        fi
        sleep 2
    done
    ceph pg ls-by-pool $pool
    echo "osd.$osd still has PGs of $pool"
    return 1
}

# without_each_osd <dir> <osds> <command>...
#
# Run the command with each of these OSDs down in turn: with all of them up,
# nothing reads the parity shards of an EC pool. Look at all OSDs before
# failing.
function without_each_osd() {
    local dir=$1
    local osds=$2
    shift 2
    local result=0
    ceph osd set noout || return 1
    local id
    for id in $osds; do
        echo "without osd.$id"
        local -a cmd
        mapfile -d '' -t cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
        kill_daemons $dir KILL osd.$id || return 1
        ceph osd down $id || return 1
        wait_for_osd down $id || return 1
        wait_for_peered || return 1
        "$@" || result=1
        "${cmd[@]}" &
        wait_for_osd up $id || return 1
        wait_for_clean || return 1
    done
    ceph osd unset noout || return 1
    return $result
}

# is_gone <object>: $POOL does not have the object. Another error, such as EIO,
# is not that.
function is_gone() {
    local oid=$1
    local err
    if err=$(timeout 120 rados -p $POOL stat $oid 2>&1 > /dev/null); then
        echo "WRONG $oid: it is there"
        return 1
    fi
    if [[ "$err" != *'(2) No such file or directory'* ]]; then
        echo "WRONG $oid: not ENOENT, but '${err:-a timeout}'"
        return 1
    fi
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
