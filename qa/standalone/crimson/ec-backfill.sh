#!/usr/bin/env bash
# Backfill of a PG of an EC pool of crimson OSDs. Afterwards each object is
# read with each OSD down in turn, so that every shard has to be right, the
# one that was backfilled above all.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-backfill.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7293" # git grep '\<7293\>' : there must be only one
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

POOL=ecpool
OSDS=
OSD_ARGS=

# Crimson OSDs $OSDS and a k=2 m=1 pool with one PG
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id --osd-objectstore=bluestore $OSD_ARGS \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1
    save_command_lines $dir
}

# the OSD's command line, as run_crimson_osd built it
declare -A OSD_CMDLINE

function save_command_lines() {
    local dir=$1
    local id
    for id in $OSDS; do
        local -a cmd
        mapfile -d '' cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
        OSD_CMDLINE[$id]=$(printf '%q ' "${cmd[@]}")
    done
}

function start_osd() {
    local id=$1
    eval "${OSD_CMDLINE[$id]}" '&'
    wait_for_osd up $id || return 1
}

function kill_osd() {
    local dir=$1
    local id=$2
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "an OSD crashed"
        return 1
    fi
}

# The state as the primary has it now. What 'ceph pg ls' shows is some
# seconds old.
function pg_state() {
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    timeout 60 ceph pg $pgid query | jq -r .state
}

# With 0 every backfill waits until the number is raised again.
function set_max_backfills() {
    local number=$1
    local id
    for id in $OSDS; do
        CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$id) \
            config set osd_max_backfills $number || return 1
    done
}

function backfill_happened() {
    local dir=$1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.*.log; then
        echo "there was no backfill: this test says nothing"
        return 1
    fi
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# patch_file <file> <data> <offset in KiB>
function patch_file() {
    dd if=$2 of=$1 bs=1024 seek=$3 conv=notrunc 2>/dev/null
}

# same_data <file> <object> [<snapshot>]
function same_data() {
    local file=$1
    local oid=$2
    local snap=$3
    local out=$(mktemp)
    if ! timeout 120 rados -p $POOL ${snap:+-s $snap} get $oid $out; then
        echo "WRONG $oid ${snap:+at $snap}: cannot read it"
        rm -f $out
        return 1
    fi
    if ! cmp $file $out; then
        echo "WRONG $oid ${snap:+at $snap}: not the right data"
        rm -f $out
        return 1
    fi
    rm -f $out
}

function is_gone() {
    local oid=$1
    timeout 120 rados -p $POOL stat $oid
    case $? in
        0) echo "WRONG $oid: it is back"; return 1;;
        124) echo "WRONG $oid: stat hangs"; return 1;;
    esac
}

# check_on_every_shard <dir> <function>
#
# Run the function with all OSDs up, and with each OSD of the PG down in
# turn. Look at all of them before failing.
function check_on_every_shard() {
    local dir=$1
    local func=$2
    local result=0
    $func $dir || result=1
    ceph osd set noout || return 1
    local id
    for id in $(get_osds $POOL obj); do
        echo "without osd.$id"
        kill_osd $dir $id || return 1
        wait_for_peered || return 1
        $func $dir || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    ceph osd unset noout || return 1
    return $result
}

# The shard at position $1 of the PG moves to the OSD that has none
function move_shard() {
    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: moving shard $1 away from osd.${acting[$1]}"
    ceph osd out ${acting[$1]} || return 1
}

HOT="hot1 hot2 hot3 hot4 hot5 hot6 hot7 hot8"

# One write to a hot object, and the same to the file that has its data. $3
# is the last snapshot, if there is one.
function hot_write() {
    local dir=$1
    local oid=$2
    local snap=$3
    local file=$dir/$oid
    case $((RANDOM % (${#snap} > 0 ? 5 : 4))) in
        0)
            make_file $file.write $((8 + RANDOM % 120))
            timeout 120 rados -p $POOL put $oid $file.write || return 1
            cp $file.write $file
            ;;
        1)
            make_file $file.write 5
            timeout 120 rados -p $POOL append $oid $file.write || return 1
            cat $file.write >> $file
            ;;
        4)
            # also right after the clone has been made, and before the
            # backfill has pushed it
            timeout 120 rados -p $POOL rollback $oid $snap || return 1
            cp $dir/at.$snap.$oid $file
            ;;
        *)
            local offset=$((1 + RANDOM % ($(stat -c %s $file) / 1024 - 1)))
            make_file $file.write 4
            timeout 120 rados -p $POOL put $oid $file.write \
                --offset $((offset * 1024)) || return 1
            patch_file $file $file.write $offset
            ;;
    esac
}

function check_hot_objects() {
    local dir=$1
    local result=0
    local oid file snap
    for oid in $HOT; do
        same_data $dir/$oid $oid || result=1
        for file in $dir/at.*.$oid; do
            snap=$(basename $file .$oid)
            same_data $file $oid ${snap#at.} || result=1
        done
    done
    for file in $dir/added*.data; do
        oid=$(basename $file .data)
        same_data $file $oid || result=1
    done
    for file in $dir/removed*.gone; do
        oid=$(basename $file .gone)
        is_gone $oid || result=1
    done
    # this compares the data
    if ! timeout 300 rados -p $POOL bench 120 seq -t 16 --run-name cold > $dir/seq.out; then
        echo "WRONG: cold objects"
        tail -20 $dir/seq.out
        result=1
    fi
    return $result
}

# Clients overwrite the same few objects, make clones of them, roll them back,
# and create and remove others, all the time while a shard is backfilled. The
# backfill is held back until they run.
function backfill_with_writes() {
    local dir=$1
    local position=$2

    local OSDS="0 1 2 3"
    # small steps, so that there are many of them
    local OSD_ARGS="--osd-backfill-scan-min=4 --osd-backfill-scan-max=8"
    setup_cluster $dir || return 1
    timeout 300 rados -p $POOL bench 120 write -b 65536 -t 16 \
        --max-objects 4000 --no-cleanup --run-name cold > /dev/null || return 1
    local oid n
    for oid in $HOT; do
        make_file $dir/$oid 64
        timeout 120 rados -p $POOL put $oid $dir/$oid || return 1
    done
    for n in $(seq 1 40); do
        timeout 120 rados -p $POOL put removed$n $dir/hot1 || return 1
    done

    set_max_backfills 0 || return 1
    move_shard $position || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        [[ "$(pg_state)" == *backfill_wait* ]] && break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "no backfill is waiting: this test says nothing"
        timeout 60 ceph pg ls-by-pool $POOL
        return 1
    fi
    local round=0 in_backfill=0
    local snap=
    while true; do
        case "$(pg_state)" in
            *backfilling*) in_backfill=$((in_backfill + 1));;
            *backfill*|*remapped*|*degraded*|*recover*|*peering*|*activating*);;
            *clean*) break;;
        esac
        round=$((round + 1))
        if [ $round = 1000 ]; then
            echo "the PG does not get clean"
            timeout 60 ceph pg ls-by-pool $POOL
            return 1
        fi
        if [ $((round % 4)) = 2 ] && [ $round -lt 40 ]; then
            snap=snap$round
            timeout 120 rados -p $POOL mksnap $snap || return 1
            for oid in $HOT; do
                cp $dir/$oid $dir/at.$snap.$oid
            done
        fi
        local -a clients=()
        for oid in $HOT; do
            hot_write $dir $oid $snap &
            clients+=($!)
        done
        if [ $round = 4 ]; then
            set_max_backfills 1 || return 1
        fi
        if [ $round -le 40 ]; then
            make_file $dir/added$round.data 20
            timeout 120 rados -p $POOL put added$round $dir/added$round.data || return 1
            timeout 120 rados -p $POOL rm removed$round || return 1
            touch $dir/removed$round.gone
        fi
        local client
        for client in ${clients[@]}; do
            if ! wait $client; then
                echo "a write failed"
                no_osd_crashed $dir
                return 1
            fi
        done
    done
    echo "$round rounds of writes, $in_backfill of them during the backfill"
    if [ $in_backfill -lt 3 ]; then
        echo "too few writes during the backfill: this test says nothing"
        return 1
    fi
    wait_for_clean || return 1
    backfill_happened $dir || return 1
    local result=0
    check_on_every_shard $dir check_hot_objects || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_backfill_with_writes_data_shard() {
    backfill_with_writes $1 1
}

function TEST_backfill_with_writes_parity_shard() {
    backfill_with_writes $1 2
}

function TEST_backfill_with_writes_primary() {
    backfill_with_writes $1 0
}

# how many times the OSDs have logged $2
function count_in_logs() {
    local dir=$1
    cat $dir/osd.*.log | grep -c -- "$2"
}

ROLLED=$(seq -f rolled%g 1 24)

function check_rolled_back() {
    local dir=$1
    local result=0
    local oid
    for oid in $ROLLED; do
        same_data $dir/$oid $oid || result=1
        same_data $dir/at.snap.$oid $oid snap || result=1
    done
    return $result
}

# One write to each of $ROLLED at a time: put, append, or rollback to the
# snapshot "snap". The files that have their data are changed, too.
function change_rolled_back() {
    local dir=$1
    local change=$2
    local result=0
    local -a clients=()
    local oid client
    for oid in $ROLLED; do
        [ $change = rollback ] || make_file $dir/$oid.write $((8 + RANDOM % 60))
        case $change in
            put) timeout 120 rados -p $POOL put $oid $dir/$oid.write &;;
            append) timeout 120 rados -p $POOL append $oid $dir/$oid.write &;;
            rollback) timeout 120 rados -p $POOL rollback $oid snap &;;
        esac
        clients+=($!)
    done
    for client in ${clients[@]}; do
        wait $client || result=1
    done
    if [ $result != 0 ]; then
        echo "a write failed"
        return 1
    fi
    for oid in $ROLLED; do
        case $change in
            put) cp $dir/$oid.write $dir/$oid;;
            append) cat $dir/$oid.write >> $dir/$oid;;
            rollback) cp $dir/at.snap.$oid $dir/$oid;;
        esac
    done
}

# A write makes a clone while the push of the head is queued. The push of the
# clone goes to the end of the queue, so for some time the target has the head
# and not the clone. It cannot do a rollback to the clone then.
function TEST_backfill_with_rollback_to_a_missing_clone() {
    local dir=$1

    local OSDS="0 1 2 3"
    # The backfill scans the PG once, queues the pushes of all objects, and
    # then does 10 of them in a second. There is no osd_recovery_sleep in
    # crimson, but mClock can limit a class to a part of the capacity.
    local OSD_ARGS="--osd-backfill-scan-min=1000 --osd-backfill-scan-max=1000 \
--osd-op-queue=mclock_scheduler --osd-mclock-profile=custom \
--osd-mclock-scheduler-background-best-effort-lim=1 \
--osd-mclock-max-capacity-iops-hdd=10 --osd-mclock-max-capacity-iops-ssd=10"
    setup_cluster $dir || return 1
    timeout 300 rados -p $POOL bench 120 write -b 4096 -t 16 \
        --max-objects 200 --no-cleanup --run-name cold > /dev/null || return 1
    change_rolled_back $dir put || return 1
    move_shard 1 || return 1
    local queued i
    for ((i = 0; i < 120; i++)); do
        queued=$(count_in_logs $dir 'PGRecovery::enqueue_push: obj=')
        [ $queued -ge 224 ] && break
        sleep 0.5
    done
    if [ $i = 120 ]; then
        echo "SETUP FAILED: $queued pushes are queued, not 224"
        return 1
    fi

    local oid
    timeout 120 rados -p $POOL mksnap snap || return 1
    for oid in $ROLLED; do
        cp $dir/$oid $dir/at.snap.$oid
    done
    change_rolled_back $dir put || return 1
    local round skipped=0
    for ((round = 1; round <= 60; round++)); do
        change_rolled_back $dir rollback || return 1
        skipped=$(count_in_logs $dir 'is rolled back to .* still miss')
        # enough: more writes would only hide what went wrong before
        [ $skipped -ge 12 ] && break
        [[ "$(pg_state)" == *backfilling* ]] || break
        change_rolled_back $dir append || return 1
    done
    echo "$skipped rollbacks to a clone that the target missed, in $round rounds"
    if [ $skipped = 0 ]; then
        echo "SETUP FAILED: the target had all clones before the rollbacks"
        return 1
    fi
    wait_for_clean || return 1
    local result=0
    check_on_every_shard $dir check_rolled_back || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function check_clone() {
    local dir=$1
    local result=0
    same_data $dir/clone.old obj snap1 || result=1
    same_data $dir/clone.new obj || result=1
    return $result
}

# A clone is named after its newest snapshot. It has to be backfilled also
# if that snapshot is gone and the clone is only there for an older one.
function TEST_backfill_clone_without_its_newest_snap() {
    local dir=$1

    local OSDS="0 1 2 3"
    setup_cluster $dir || return 1
    make_file $dir/clone.old 100
    make_file $dir/clone.new 80
    timeout 120 rados -p $POOL put obj $dir/clone.old || return 1
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    timeout 120 rados -p $POOL mksnap snap2 || return 1
    timeout 120 rados -p $POOL put obj $dir/clone.new || return 1
    timeout 120 rados -p $POOL rmsnap snap2 || return 1
    # the clone has two snapshots until it is trimmed
    local i
    for ((i = 0; i < 60; i++)); do
        timeout 120 rados -p $POOL listsnaps obj |
            awk '$1 ~ /^[0-9]+$/ {n = split($2, snaps, ",")} END {exit n != 1}' && break
        sleep 1
    done
    timeout 120 rados -p $POOL listsnaps obj
    if [ $i = 60 ]; then
        echo "snap2 was not trimmed"
        return 1
    fi

    move_shard 1 || return 1
    sleep 5
    wait_for_clean || return 1
    backfill_happened $dir || return 1
    local result=0
    check_on_every_shard $dir check_clone || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function check_objects() {
    local dir=$1
    local result=0
    local file
    for file in $dir/obj*.data; do
        same_data $file $(basename $file .data) || result=1
    done
    for file in $dir/snapped/*; do
        same_data $file $(basename $file) snap1 || result=1
    done
    local n
    for n in $(seq 21 30); do
        is_gone obj$n || result=1
    done
    return $result
}

# An OSD was down for more writes than the PG log keeps. It has old versions
# of the objects when the backfill goes through what it has.
function backfill_of_an_old_shard() {
    local dir=$1
    local position=$2

    local OSDS="0 1 2"
    local OSD_ARGS="--osd-min-pg-log-entries=5 --osd-max-pg-log-entries=10 --osd-pg-log-trim-min=1"
    setup_cluster $dir || return 1
    ceph osd set noout || return 1
    local n
    for n in $(seq 1 30); do
        make_file $dir/obj$n.data $((20 + n))
        timeout 120 rados -p $POOL put obj$n $dir/obj$n.data || return 1
    done
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    mkdir $dir/snapped
    for n in $(seq 1 30); do
        cp $dir/obj$n.data $dir/snapped/obj$n
    done
    for n in $(seq 1 5); do
        make_file $dir/obj$n.data $((20 + n))
        timeout 120 rados -p $POOL put obj$n $dir/obj$n.data || return 1
    done

    local -a acting=($(get_osds $POOL obj))
    local id=${acting[$position]}
    echo "acting ${acting[*]}: osd.$id misses the writes"
    kill_osd $dir $id || return 1
    wait_for_peered || return 1
    for n in $(seq 6 20) $(seq 31 40); do
        make_file $dir/obj$n.data $((30 + n))
        timeout 120 rados -p $POOL put obj$n $dir/obj$n.data || return 1
    done
    for n in $(seq 21 30); do
        timeout 120 rados -p $POOL rm obj$n || return 1
        rm $dir/obj$n.data
    done
    start_osd $id || return 1
    wait_for_clean || return 1
    backfill_happened $dir || return 1
    local result=0
    check_on_every_shard $dir check_objects || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_backfill_of_an_old_data_shard() {
    backfill_of_an_old_shard $1 1
}

function TEST_backfill_of_an_old_parity_shard() {
    backfill_of_an_old_shard $1 2
}

function TEST_backfill_of_an_old_primary() {
    backfill_of_an_old_shard $1 0
}

main ec-backfill "$@"
