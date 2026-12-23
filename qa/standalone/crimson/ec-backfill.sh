#!/usr/bin/env bash
# Backfill of a PG of an EC pool of crimson OSDs. Afterwards each object is
# read with each OSD down in turn, so that every shard has to be right, the
# one that was backfilled above all.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-backfill.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7293" # git grep '\<7293\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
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
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 || return 1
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
    local OSD_ARGS="$PACED_BACKFILL"
    setup_cluster $dir || return 1
    timeout 300 rados -p $POOL bench 120 write -b 65536 -t 16 \
        --max-objects 2000 --no-cleanup --run-name cold > /dev/null || return 1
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
    local OSD_ARGS="$SHORT_PG_LOG --osd-backfill-scan-min=1000 --osd-backfill-scan-max=1000 \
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
    local round skipped=0 failed=0
    for ((round = 1; round <= 60; round++)); do
        change_rolled_back $dir rollback || { failed=1; break; }
        skipped=$(count_in_logs $dir 'is rolled back to .* still miss')
        # enough: more writes would only hide what went wrong before
        [ $skipped -ge 12 ] && break
        [[ "$(pg_state)" == *backfilling* ]] || break
        change_rolled_back $dir append || { failed=1; break; }
    done
    if ! no_osd_crashed $dir; then
        echo "WRONG: the target crashed at a rollback to a clone that it misses"
        return 1
    fi
    [ $failed = 0 ] || return 1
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
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    make_file $dir/clone.old 100
    make_file $dir/clone.new 80
    # these are what the log has lost when the shard moves
    local i
    for ((i = 0; i < 10; i++)); do
        timeout 120 rados -p $POOL put other$i $dir/clone.old || return 1
    done
    timeout 120 rados -p $POOL put obj $dir/clone.old || return 1
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    timeout 120 rados -p $POOL mksnap snap2 || return 1
    timeout 120 rados -p $POOL put obj $dir/clone.new || return 1
    timeout 120 rados -p $POOL rmsnap snap2 || return 1
    # the clone has two snapshots until it is trimmed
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

    local -a acting=($(get_osds $POOL obj))
    move_shard 1 || return 1
    wait_until_moved $POOL ${acting[1]} || return 1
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

function check_created_again() {
    local dir=$1
    local result=0
    local file
    for file in $dir/*.data; do
        same_data $file $(basename $file .data) || result=1
    done
    return $result
}

# Backfill removes objects from its target, and clients create them again at
# once. The target must not do the removal after the write.
function TEST_backfill_with_creates_behind_removals() {
    local dir=$1

    local OSDS="0 1 2"
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    ceph osd set noout || return 1
    local names=$(seq -f again%g 1 40)
    local name
    for name in kept1 kept2 kept3 $names; do
        make_file $dir/$name.data 20
        timeout 120 rados -p $POOL put $name $dir/$name.data || return 1
    done
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} target=${acting[1]}
    echo "acting ${acting[*]}: osd.$target misses that objects are deleted"
    kill_osd $dir $target || return 1
    wait_for_peered || return 1
    for name in $names; do
        timeout 120 rados -p $POOL rm $name || return 1
    done
    ceph osd set nobackfill || return 1
    start_osd $target || return 1
    create_behind_removals $dir $POOL $p $target $names || return 1
    wait_for_clean || return 1
    local result=0
    check_on_every_shard $dir check_created_again || result=1
    no_late_removal $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# The backfill scans the PG once, queues the pushes of all objects, and then does
# 10 of them in a second, see
# TEST_backfill_with_rollback_to_a_missing_clone().
SLOW_BACKFILL="$SHORT_PG_LOG --osd-backfill-scan-min=1000 --osd-backfill-scan-max=1000 \
--osd-op-queue=mclock_scheduler --osd-mclock-profile=custom \
--osd-mclock-scheduler-background-best-effort-lim=1 \
--osd-mclock-max-capacity-iops-hdd=10 --osd-mclock-max-capacity-iops-ssd=10"

QUEUED=$(seq -f queued%g 1 24)

# Clients overwrite each of these objects at the same time, always with the same
# length: an old shard then has wrong data, and not too little of it.
function put_new_data() {
    local dir=$1
    shift
    local -a clients=()
    local result=0
    local oid client
    for oid in "$@"; do
        make_file $dir/$oid 40
        timeout 120 rados -p $POOL put $oid $dir/$oid &
        clients+=($!)
    done
    for client in ${clients[@]}; do
        wait $client || result=1
    done
    if [ $result != 0 ]; then
        echo "a write failed"
        no_osd_crashed $dir
    fi
    return $result
}

# objects that are neither changed nor looked at. The pushes of the others are
# somewhere between theirs.
function put_cold_objects() {
    timeout 300 rados -p $POOL bench 120 write -b 4096 -t 16 \
        --max-objects 200 --no-cleanup --run-name cold > /dev/null
}

# until the backfill has queued all pushes, of the cold objects and of $QUEUED
function wait_for_queued_pushes() {
    local dir=$1
    local queued i
    for ((i = 0; i < 120; i++)); do
        queued=$(count_in_logs $dir 'PGRecovery::enqueue_push: obj=')
        [ $queued -ge 224 ] && return 0
        sleep 0.5
    done
    echo "SETUP FAILED: $queued pushes are queued, not 224"
    return 1
}

# wait_for_clean() waits long for a PG that has lost its primary
function wait_for_clean_or_crash() {
    local dir=$1
    local i
    for ((i = 0; i < 150; i++)); do
        no_osd_crashed $dir || return 1
        [[ "$(pg_state)" == *clean* ]] && break
        sleep 2
    done
    wait_for_clean || return 1
}

# $dir/<object>.last says whether the last change deleted the object
function check_queued() {
    local dir=$1
    local result=0
    local oid
    for oid in $QUEUED; do
        if grep -qs deleted $dir/$oid.last; then
            is_gone $oid || result=1
        else
            same_data $dir/$oid $oid || result=1
        fi
    done
    return $result
}

# A backfill has two targets. One was down for a while and has most objects. The
# other one is new, and its push of an object is queued when a client overwrites
# the object. Only the new one can wait for the push, the other one needs the
# write.
function TEST_backfill_with_writes_that_one_target_has_to_get() {
    local dir=$1

    local OSDS="0 1 2 3"
    local OSD_ARGS=$SLOW_BACKFILL
    setup_cluster $dir || return 1
    put_cold_objects || return 1
    put_new_data $dir $QUEUED || return 1

    local -a acting=($(get_osds $POOL obj))
    local back=${acting[1]}
    local id new
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || new=$id
    done
    echo "acting ${acting[*]}: osd.$back misses some writes, osd.$new is new"
    ceph osd set noout || return 1
    ceph osd set nobackfill || return 1
    kill_osd $dir $back || return 1
    wait_for_peered || return 1
    # more than the PG log keeps, also when it is not trimmed for some writes
    put_new_data $dir $(seq -f other%g 1 20) || return 1
    move_shard 2 || return 1
    start_osd $back || return 1
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    local expected=$(jq -nc --arg a "$back(1)" --arg b "$new(2)" '[$a, $b] | sort')
    local targets i
    for ((i = 0; i < 60; i++)); do
        targets=$(timeout 60 ceph pg $pgid query | jq -c '.backfill_targets | sort')
        [ "$targets" = "$expected" ] && break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "SETUP FAILED: the backfill targets are $targets, not $expected"
        return 1
    fi
    ceph osd unset nobackfill || return 1
    wait_for_queued_pushes $dir || return 1

    put_new_data $dir $QUEUED || return 1
    local waiting=$(count_in_logs $dir \
        "shipping empty opt to osd\.$new(2), object .*:::queued")
    echo "$waiting writes before the push of their object to osd.$new"
    if [ $waiting = 0 ]; then
        echo "SETUP FAILED: all objects were pushed before the writes"
        return 1
    fi
    wait_for_clean_or_crash $dir || return 1
    local result=0
    check_on_every_shard $dir check_queued || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# A client overwrites an object while the recovery of its shard is under way: the
# old data has been read, or some of it, and is not pushed yet. The write has to
# wait for the end of that, or the push brings the old data back.
function TEST_backfill_with_a_write_behind_the_recovery_reads() {
    local dir=$1

    local OSDS="0 1 2 3"
    # A stopped OSD does not renew the read lease. It must not run out here.
    local OSD_ARGS="$SHORT_PG_LOG --osd_pool_default_read_lease_ratio=10"
    setup_cluster $dir || return 1
    local n
    # more writes than the PG log keeps
    for n in 1 2 3 4 5 6; do
        put_new_data $dir obj || return 1
    done
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} dead=${acting[1]} source=${acting[2]}
    echo "acting ${acting[*]}: osd.$dead is lost, its shard needs osd.$source"
    ceph osd set nobackfill || return 1
    kill_daemons $dir KILL osd.$dead || return 1
    # or the PG waits until the lease of osd.$dead has run out
    ceph osd down --definitely-dead $dead || return 1
    wait_for_osd down $dead || return 1
    ceph osd out $dead || return 1
    wait_for_log_lines $dir/osd.$p.log 'on hold because of an osdmap flag' 1 || return 1

    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local client=
    local result=0
    write_behind_reads $dir $p $source || result=1
    # also after an error, or it cannot be terminated
    kill -CONT $(cat $dir/osd.$source.pid)
    if [ -n "$client" ] && ! wait $client; then
        echo "WRONG obj: the write failed"
        result=1
    fi
    ceph osd unset nodown || return 1
    [ $result = 0 ] || return 1

    wait_for_clean_or_crash $dir || return 1
    backfill_happened $dir || return 1
    # The lost shard has data, so this reads it. The other shards got the write
    # in any case.
    same_data $dir/obj obj || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# write_behind_reads <dir> <primary> <source>
#
# Start the backfill, and overwrite obj when the source has been sent the read
# for its recovery. The source is stopped, and stays so. $client, which the
# caller must declare, is the process that writes.
function write_behind_reads() {
    local dir=$1
    local log=$dir/osd.$2.log
    local source=$3
    local sent="do_read_op: will send msg .* to osd\.$source\$"
    local before=$(grep -c -- "$sent" $log)
    kill -STOP $(cat $dir/osd.$source.pid) || return 1
    ceph osd unset nobackfill || return 1
    wait_for_log_lines $log "$sent" $((before + 1)) || return 1
    make_file $dir/obj 40
    timeout 120 rados -p $POOL put obj $dir/obj &
    client=$!
    # long enough for the primary to do its part of the write, unless it waits
    sleep 5
    if ! kill -0 $client; then
        echo "SETUP FAILED: the write completed without osd.$source"
        return 1
    fi
}

# change_queued <dir> <object> <change>...: one after the other. The file that
# has the data of the object is changed, too, and $dir/<object>.last says what
# the last change was, for check_queued().
function change_queued() {
    local dir=$1
    local oid=$2
    local change
    shift 2
    for change in "$@"; do
        make_file $dir/$oid.write 40
        case $change in
            put)
                timeout 120 rados -p $POOL put $oid $dir/$oid.write || return 1
                cp $dir/$oid.write $dir/$oid
                echo written > $dir/$oid.last
                ;;
            append)
                timeout 120 rados -p $POOL append $oid $dir/$oid.write || return 1
                cat $dir/$oid.write >> $dir/$oid
                echo written > $dir/$oid.last
                ;;
            delete)
                timeout 120 rados -p $POOL rm $oid || return 1
                echo deleted > $dir/$oid.last
                ;;
        esac
    done
}

# Clients delete objects, and create some of them again, while the push of these
# is queued. The push then finds the last one of these changes. There is no
# snapshot, with which a deleted object would leave a whiteout to push.
function TEST_backfill_with_deletes_and_creates() {
    local dir=$1

    local OSDS="0 1 2 3"
    local OSD_ARGS=$SLOW_BACKFILL
    setup_cluster $dir || return 1
    put_cold_objects || return 1
    put_new_data $dir $QUEUED || return 1
    move_shard 1 || return 1
    wait_for_queued_pushes $dir || return 1

    local -a clients=()
    local n client
    for n in $(seq 1 4 24); do
        change_queued $dir queued$n delete &
        clients+=($!)
        change_queued $dir queued$((n + 1)) delete put &
        clients+=($!)
        change_queued $dir queued$((n + 2)) delete put delete &
        clients+=($!)
        change_queued $dir queued$((n + 3)) delete put append &
        clients+=($!)
    done
    local result=0
    for client in ${clients[@]}; do
        wait $client || result=1
    done
    if [ $result != 0 ]; then
        echo "a write failed"
        no_osd_crashed $dir
        return 1
    fi
    wait_for_clean_or_crash $dir || return 1
    local deleted=$(count_in_logs $dir 'recover_object: .*:::queued.* has been deleted')
    echo "$deleted pushes found that the object had been deleted"
    if [ $deleted = 0 ]; then
        echo "SETUP FAILED: all objects were pushed before they were deleted"
        return 1
    fi
    check_on_every_shard $dir check_queued || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function check_queued_and_clones() {
    local dir=$1
    local result=0
    check_queued $dir || result=1
    local oid
    for oid in $QUEUED; do
        same_data $dir/at.snap.$oid $oid snap || result=1
    done
    return $result
}

# Clients overwrite objects after a snapshot, while the pushes of these objects
# are queued. The backfill has passed the place of the clones that this makes, so
# each of them needs a push of its own. Nothing is rolled back to the clones: the
# test is about them only.
function TEST_backfill_with_clones_of_queued_objects() {
    local dir=$1

    local OSDS="0 1 2 3"
    local OSD_ARGS=$SLOW_BACKFILL
    setup_cluster $dir || return 1
    put_cold_objects || return 1
    put_new_data $dir $QUEUED || return 1
    local -a acting=($(get_osds $POOL obj))
    local id new
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || new=$id
    done
    move_shard 1 || return 1
    wait_for_queued_pushes $dir || return 1

    timeout 120 rados -p $POOL mksnap snap || return 1
    local oid
    for oid in $QUEUED; do
        cp $dir/$oid $dir/at.snap.$oid
    done
    put_new_data $dir $QUEUED || return 1
    local waiting=$(count_in_logs $dir \
        "shipping empty opt to osd\.$new(1), object .*:::queued")
    echo "$waiting writes before the push of their object to osd.$new"
    if [ $waiting = 0 ]; then
        echo "SETUP FAILED: all objects were pushed before the writes"
        return 1
    fi
    wait_for_clean_or_crash $dir || return 1
    local result=0
    check_on_every_shard $dir check_queued_and_clones || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function check_kept_objects() {
    local dir=$1
    local result=0
    local file
    for file in $dir/kept*.data; do
        same_data $file $(basename $file .data) || result=1
    done
    return $result
}

function pushes_received() {
    grep -c ' handle_push: MOSDPGPush' $1/osd.$2.log
}

# The target of a backfill goes down when it has a part of its shard. When it is
# back it knows how much that is, so that only the rest needs space. See the
# test of the same name in replicated-recovery.sh.
function TEST_interrupted_backfill_needs_space_for_the_rest() {
    local dir=$1

    local OSDS="0 1 2 3"
    # Small steps, and not more than 100 in a second: there are more than 5
    # seconds left to interrupt the backfill.
    local OSD_ARGS="--osd-backfill-scan-min=4 --osd-backfill-scan-max=8"
    OSD_ARGS+=" --osd-min-pg-log-entries=5 --osd-max-pg-log-entries=10"
    OSD_ARGS+=" --osd-pg-log-trim-min=1"
    OSD_ARGS+=" --osd-op-queue=mclock_scheduler --osd-mclock-profile=custom"
    OSD_ARGS+=" --osd-mclock-scheduler-background-best-effort-lim=1"
    OSD_ARGS+=" --osd-mclock-max-capacity-iops-hdd=100"
    OSD_ARGS+=" --osd-mclock-max-capacity-iops-ssd=100"
    setup_cluster $dir || return 1
    # all objects have the same size, and 32 KiB of each are for the target
    local objects=1020
    timeout 300 rados -p $POOL bench 60 write -b 65536 -t 16 \
        --max-objects 1000 --no-cleanup > /dev/null || return 1
    local n
    for n in $(seq 1 20); do
        make_file $dir/kept$n.data 64
        timeout 120 rados -p $POOL put kept$n $dir/kept$n.data || return 1
    done

    local -a acting=($(get_osds $POOL obj))
    local id target
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || target=$id
    done
    move_shard 1 || return 1
    local i
    for ((i = 0; i < 1200; i++)); do
        [ $(pushes_received $dir $target) -gt 400 ] && break
        sleep 0.1
    done
    # The primary sends its stats with a write, and the target must not take
    # them for its own.
    n=$((RANDOM % 20 + 1))
    make_file $dir/kept$n.data 64
    timeout 120 rados -p $POOL put kept$n $dir/kept$n.data || return 1
    kill_osd $dir $target || return 1
    local pushed=$(pushes_received $dir $target)
    echo "osd.$target went down after $pushed pushes"
    start_osd $target || return 1
    wait_for_clean || return 1

    # one line for each time that the backfill was accepted
    grep -o '[0-9]* of [0-9]* bytes are here' $dir/osd.$target.log > $dir/accepted
    cat $dir/accepted
    if [ $(wc -l < $dir/accepted) -lt 2 ] || [ $pushed -lt 200 ] ||
           [ $pushed -gt $((objects - 100)) ]; then
        echo "SETUP FAILED: the backfill was not interrupted"
        return 1
    fi
    local had total
    read had _ total _ <<< $(tail -n 1 $dir/accepted)
    local rest=$(((total - had) / 32768))
    local expected=$((objects - pushed))
    echo "space for $rest objects, and $expected were not there"
    if [ $rest -gt $((expected + pushed / 2)) ] ||
           [ $rest -lt $((expected - pushed / 2)) ]; then
        echo "WRONG: osd.$target needs space for about $expected objects, not $rest"
        return 1
    fi
    local result=0
    check_on_every_shard $dir check_kept_objects || result=1
    no_osd_crashed $dir || result=1
    return $result
}

main ec-backfill "$@"
