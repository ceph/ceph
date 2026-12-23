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

# wait_for_log_lines <file> <pattern> <number>: until the file has so many lines
# with the pattern
function wait_for_log_lines() {
    local i
    for ((i = 0; i < 300; i++)); do
        [ $(grep -c -- "$2" $1) -ge $3 ] && return 0
        sleep 0.2
    done
    echo "SETUP FAILED: not $3 times '$2' in $1"
    return 1
}

# create_behind_removals <dir> <pool> <primary> <target> <object>...
#
# osd.<target> has objects that the primary does not have any more. It is a
# backfill target, and nobackfill has held up the backfill so far. Clients
# create these objects again as soon as the primary has told the target to
# remove them. The target is stopped meanwhile: when it goes on, it has the
# removals and the writes to handle at once. Needs make_file().
function create_behind_removals() {
    local dir=$1
    local primary=$3
    local target=$4
    # the stopped OSDs miss their heartbeats
    ceph osd set nodown || return 1
    local -a clients=()
    local result=0
    create_with_stopped_target "$@" || result=1
    # also after an error, or they cannot be terminated
    kill -CONT $(cat $dir/osd.$primary.pid) $(cat $dir/osd.$target.pid)
    local client
    for client in ${clients[@]}; do
        if ! wait $client; then
            echo "WRONG: a write failed"
            result=1
        fi
    done
    ceph osd unset nodown || return 1
    return $result
}

function create_with_stopped_target() {
    local dir=$1
    local pool=$2
    local primary=$3
    local target=$4
    shift 4
    local log=$dir/osd.$primary.log
    local target_log=$dir/osd.$target.log
    local scanned='ReplicaBackfillInterval filled, leaving'
    wait_for_log_lines $log 'on hold because of an osdmap flag' 1 || return 1

    # The target has to answer the scan. So that it does nothing after that,
    # the primary does not get the answer before the target is stopped again.
    kill -STOP $(cat $dir/osd.$target.pid) || return 1
    local scans=$(grep -c -- "$scanned" $target_log)
    ceph osd unset nobackfill || return 1
    wait_for_log_lines $log "do_request_replica_scan: target.osd=$target" 1 || return 1
    sleep 1
    kill -STOP $(cat $dir/osd.$primary.pid) || return 1
    kill -CONT $(cat $dir/osd.$target.pid) || return 1
    wait_for_log_lines $target_log "$scanned" $((scans + 1)) || return 1
    # it sends the answer right after this line
    sleep 1
    kill -STOP $(cat $dir/osd.$target.pid) || return 1
    kill -CONT $(cat $dir/osd.$primary.pid) || return 1
    wait_for_log_lines $log 'BACKFILL removing' $# || return 1

    local name client
    for name in "$@"; do
        make_file $dir/$name.data 8
        timeout 240 rados -p $pool put $name $dir/$name.data &
        clients+=($!)
    done
    # long enough for the primary to send the writes, and less than its lease
    sleep 5
    for client in ${clients[@]}; do
        if ! kill -0 $client; then
            echo "SETUP FAILED: a write completed without osd.$target"
            return 1
        fi
    done
}

# no_late_removal <dir>: no OSD has handled a removal after a later write. It
# does not remove the new object then, as that has a later version. So the
# objects alone do not show that the order was wrong.
function no_late_removal() {
    local dir=$1
    if grep -- 'not removing .*, it is v ' $dir/osd.*.log; then
        echo "WRONG: a removal was handled after a later write"
        return 1
    fi
}

# comes_up_again <osd>
#
# Mark the OSD down, and wait until it has told a monitor that it is up. Only an
# OSD that gets new maps from a monitor, and can send it messages, does that.
function comes_up_again() {
    local id=$1
    local up_from=".osds[] | select(.osd == $id and .up == 1) | .up_from"
    local before after i
    before=$(ceph osd dump -f json | jq "$up_from") || return 1
    ceph osd down $id || return 1
    for ((i = 0; i < 120; i++)); do
        after=$(timeout 60 ceph osd dump -f json | jq "$up_from")
        [ ${after:-0} -gt ${before:-0} ] && return 0
        sleep 1
    done
    echo "WRONG: osd.$id does not come up again"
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

# has_stopped_cleanly <dir> <osd>: for an OSD that has ended after a SIGTERM.
# If OSD::stop() fails half way, the OSD leaves out the rest, such as the umount
# of the store, and ends all the same. Only its log shows that.
function has_stopped_cleanly() {
    local dir=$1
    local id=$2
    # A fatal signal, a failed assert included, logs "Aborting Got SIG... on
    # shard N - Stopping all shards"
    if grep 'Stopping all shards\|error while stopping osd' $dir/osd.$id.log; then
        echo "WRONG: osd.$id did not stop cleanly"
        return 1
    fi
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

# BlueStore writes little data to its log first, and from there to its place on
# the device. It can do the second step again when it is mounted, and would undo
# what damage_device did. With this option of the OSD there is no first step.
WRITE_IN_PLACE=--bluestore-prefer-deferred-size-hdd=0

# damage_device <dir> <id> <file>: change one byte of the data that begins as
# the file does, on the device of the OSD. Not with the offline tool: it stores
# the checksum of what it writes, so the store takes that data as good.
function damage_device() {
    local dir=$1
    local id=$2
    local file=$3
    python3 - $dir/$id/block $file << 'EOF'
import os
import sys

BLOCK = 4096
CHUNK = 256 * BLOCK

with open(sys.argv[2], 'rb') as f:
    start = f.read(64)
if len(start) != 64:
    sys.exit('the file is too short')

found = 0
fd = os.open(sys.argv[1], os.O_RDWR)
pos = 0
while True:
    try:
        # most of the device is a hole
        pos = os.lseek(fd, pos, os.SEEK_DATA)
    except OSError:
        break
    pos -= pos % BLOCK
    chunk = os.pread(fd, CHUNK, pos)
    if not chunk:
        break
    at = chunk.find(start)
    while at >= 0:
        # BlueStore can have another copy in its log, but not at a block
        if at % BLOCK == 0:
            os.pwrite(fd, bytes([start[32] ^ 0xff]), pos + at + 32)
            found += 1
        at = chunk.find(start, at + 1)
    pos += len(chunk)
os.fsync(fd)
os.close(fd)
print('damaged the data at %d places of %s' % (found, sys.argv[1]))
sys.exit(found == 0)
EOF
}
