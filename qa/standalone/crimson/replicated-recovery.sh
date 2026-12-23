#!/usr/bin/env bash
# Recovery and backfill of a PG of a replicated pool of crimson OSDs when
# something is wrong: a copy is lost or damaged, a target is too full, or
# clients roll back and delete the objects that are on their way. Afterwards
# each object is read with each OSD down in turn, so that every copy has to
# be right.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/replicated-recovery.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7299" # git grep '\<7299\>' : there must be only one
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

POOL=testpool
# a test can have its own values of these
OSDS="0 1 2"
SIZE=2
OSD_ARGS=

# Crimson OSDs $OSDS and a pool with one PG of $SIZE copies. Sets PG.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # BlueStore: CyanStore persists only at umount, so an OSD that is
        # KILLed restarts empty.
        run_crimson_osd $dir $id --osd-objectstore=bluestore $OSD_ARGS \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    create_pool $POOL 1 1 replicated || return 1
    ceph osd pool set $POOL size $SIZE || return 1
    # one OSD has to take the writes that the others miss
    ceph osd pool set $POOL min_size 1 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
    PG=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
}

# the command line that run_crimson_osd built, for start_osd
function save_cmdline() {
    local dir=$1
    local id=$2
    mapfile -d '' -t "CMD_$id" < /proc/$(cat $dir/osd.$id.pid)/cmdline
}

# start_osd <id> [<option>...]
function start_osd() {
    local id=$1
    shift
    local -n cmd=CMD_$id
    "${cmd[@]}" "$@" &
    wait_for_osd up $id || return 1
}

function stop_osd() {
    local dir=$1
    local id=$2
    # KILL: test the peering and recovery, not the shutdown
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

function store_tool() {
    local dir=$1
    local id=$2
    shift 2
    timeout 120 ceph-objectstore-tool --type bluestore --data-path $dir/$id \
        --force "$@"
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "an OSD crashed"
        return 1
    fi
}

# how many times the OSDs have logged $2
function count_in_logs() {
    local dir=$1
    cat $dir/osd.*.log | grep -c -- "$2"
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# The state as the primary has it now. What 'ceph pg ls' shows is some
# seconds old.
function pg_state() {
    timeout 60 ceph pg $PG query 2>/dev/null | jq -r .state
}

# wait_for_pg_state <part of the state>
function wait_for_pg_state() {
    local i
    for ((i = 0; i < 90; i++)); do
        [[ "$(pg_state)" == *$1* ]] && return 0
        sleep 1
    done
    echo "$PG did not become $1"
    timeout 60 ceph pg ls-by-pool $POOL
    return 1
}

# same_data <file> <object> [<snapshot>]
function same_data() {
    local file=$1
    local oid=$2
    local snap=$3
    local out=$(mktemp)
    local result=0
    if ! timeout 120 rados -p $POOL ${snap:+-s $snap} get $oid $out; then
        echo "WRONG $oid ${snap:+at $snap}: cannot read it"
        result=1
    elif ! cmp $file $out; then
        echo "WRONG $oid ${snap:+at $snap}: not the right data"
        result=1
    fi
    rm -f $out
    return $result
}

function is_gone() {
    local oid=$1
    timeout 120 rados -p $POOL stat $oid
    case $? in
        0) echo "WRONG $oid: it is there"; return 1;;
        124) echo "WRONG $oid: stat hangs"; return 1;;
    esac
}

# The data of the object <name> is in $dir/<name>.data, and what it had at a
# snapshot in $dir/<name>.at.<snapshot>. With $dir/<name>.gone it is deleted.
function check_objects() {
    local dir=$1
    local result=0
    local file name
    for file in $dir/*.data; do
        same_data $file $(basename $file .data) || result=1
    done
    for file in $(ls $dir | grep '\.at\.'); do
        same_data $dir/$file ${file%.at.*} ${file#*.at.} || result=1
    done
    for file in $(ls $dir | grep '\.gone$'); do
        is_gone ${file%.gone} || result=1
    done
    return $result
}

# Check the objects with each OSD of the PG down in turn. Look at all of them
# before failing.
function check_every_copy() {
    local dir=$1
    local result=0
    local id
    for id in $(get_osds $POOL obj); do
        echo "without osd.$id"
        stop_osd $dir $id || return 1
        wait_for_peered || return 1
        check_objects $dir || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    return $result
}

function put_objects() {
    local dir=$1
    shift
    local name
    for name in "$@"; do
        make_file $dir/$name.data 64
        timeout 120 rados -p $POOL put $name $dir/$name.data || return 1
    done
}

# The only OSD that should have the last version of an object has lost it. The
# primary must not ask for it again and again: the object is unfound, and can
# be deleted.
function TEST_last_source_lost_its_copy() {
    local dir=$1

    local OSDS="0 1"
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} source=${acting[1]}
    echo "acting ${acting[*]}: osd.$source gets the object and loses it"
    stop_osd $dir $p || return 1
    wait_for_peered || return 1
    make_file $dir/lost 64
    timeout 120 rados -p $POOL put lost $dir/lost || return 1
    stop_osd $dir $source || return 1
    store_tool $dir $source lost remove || return 1
    start_osd $source || return 1
    start_osd $p || return 1

    wait_for_pg_state recovery_unfound || return 1
    timeout 60 ceph pg $PG list_unfound | jq -e '.num_unfound == 1' || return 1
    same_data $dir/kept.data kept || return 1
    timeout 120 ceph pg $PG mark_unfound_lost delete || return 1
    wait_for_clean || return 1
    is_gone lost || return 1
    # a new object of the same name
    put_objects $dir lost || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# The only OSD that has an object goes down when a part of it has been pulled.
# It is not in the acting set, so the interval goes on, and the primary has to
# end the recovery by itself. It gets the object when the OSD is back.
function TEST_only_source_goes_down_during_pull() {
    local dir=$1

    local OSDS="0 1"
    # 2048 answers for the object below
    local OSD_ARGS="--osd-recovery-max-chunk=16384"
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL obj))
    local source=${acting[0]} p=${acting[1]}
    echo "acting ${acting[*]}: only osd.$source gets the object"
    stop_osd $dir $p || return 1
    wait_for_peered || return 1
    make_file $dir/big.data 32768
    timeout 120 rados -p $POOL put big $dir/big.data || return 1

    # With one copy, and that not on osd.$source, osd.$source is a stray. Take
    # it out before the other one is back, which would be purged otherwise.
    ceph osd pool set $POOL size 1 --yes-i-really-mean-it || return 1
    ceph osd out $source || return 1
    # hold the recovery back until we watch it
    start_osd $p --osd-max-backfills=0 || return 1
    wait_for_pg_state recovery_wait || return 1
    if [ "$(get_osds $POOL obj)" != $p ]; then
        echo "SETUP FAILED: acting is $(get_osds $POOL obj), not $p"
        return 1
    fi
    set_max_backfills 1 || return 1
    local i
    for ((i = 0; i < 600; i++)); do
        grep -q 'submitting transaction, incomplete' $dir/osd.$p.log && break
        sleep 0.1
    done
    stop_osd $dir $source || return 1

    local state=0
    wait_for_pg_state recovery_unfound || state=1
    no_osd_crashed $dir || return 1
    if ! grep -q 'no source is left for .*:big:head' $dir/osd.$p.log; then
        echo "SETUP FAILED: osd.$source did not go down during the pull"
        return 1
    fi
    [ $state = 0 ] || return 1
    timeout 60 ceph pg $PG list_unfound | jq -e '.num_unfound == 1' || return 1
    same_data $dir/kept.data kept || return 1

    start_osd $source || return 1
    wait_for_clean || return 1
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

DAMAGED="noinfo badinfo badsnaps"

# damage_copies <dir> <osd>: its copies of $DAMAGED, while it is stopped
function damage_copies() {
    local dir=$1
    local id=$2
    # says that much more follows than there is
    printf '\377\001\377\377\377\377\377' > $dir/garbage
    store_tool $dir $id noinfo rm-attr _ || return 1
    store_tool $dir $id badinfo set-attr _ $dir/garbage || return 1
    store_tool $dir $id badsnaps set-attr snapset $dir/garbage || return 1
}

# The client must get EIO, and not wait or bring the OSD down.
function damage_is_seen() {
    local dir=$1
    local result=0
    local name
    for name in $DAMAGED; do
        if timeout 60 rados -p $POOL get $name $dir/out 2> $dir/err ||
                ! grep -q '(5) Input/output error' $dir/err; then
            echo "WRONG $name: the client did not get EIO"
            cat $dir/err
            result=1
        fi
    done
    return $result
}

# Another OSD misses the objects that the primary has damaged copies of. Both
# get them from the third one.
function TEST_recovery_with_damaged_primary() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} missing=${acting[2]}
    echo "acting ${acting[*]}: osd.$p has the damage, osd.$missing no copy"
    stop_osd $dir $missing || return 1
    wait_for_peered || return 1
    put_objects $dir $DAMAGED || return 1
    sleep 5
    stop_osd $dir $p || return 1
    damage_copies $dir $p || return 1
    start_osd $p || return 1
    wait_for_peered || return 1
    damage_is_seen $dir || return 1

    start_osd $missing || return 1
    wait_for_clean || return 1
    check_objects $dir || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# As before, but the other OSD is a backfill target.
function TEST_backfill_with_damaged_primary() {
    local dir=$1

    local OSDS="0 1 2 3"
    local SIZE=3
    setup_cluster $dir || return 1
    put_objects $dir kept1 kept2 $DAMAGED || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} away=${acting[2]}
    echo "acting ${acting[*]}: osd.$p has the damage, osd.$away is left"
    sleep 5
    stop_osd $dir $p || return 1
    damage_copies $dir $p || return 1
    start_osd $p || return 1
    wait_for_clean || return 1
    damage_is_seen $dir || return 1

    ceph osd out $away || return 1
    sleep 5
    wait_for_clean || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.*.log; then
        echo "there was no backfill: this test says nothing"
        return 1
    fi
    check_objects $dir || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# Nothing is missing, so only a scrub finds the damage.
function TEST_repair_of_damaged_primary() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    put_objects $dir kept $DAMAGED || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]}
    sleep 5
    stop_osd $dir $p || return 1
    damage_copies $dir $p || return 1
    start_osd $p || return 1
    wait_for_clean || return 1
    damage_is_seen $dir || return 1

    ceph pg repair $PG || return 1
    local name i
    for name in $DAMAGED; do
        for ((i = 0; i < 60; i++)); do
            timeout 60 rados -p $POOL stat $name && break
            sleep 2
        done
        if [ $i = 60 ]; then
            echo "WRONG $name: it was not repaired"
            return 1
        fi
    done
    wait_for_clean || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# wait_for_backfillfull <0 or 1>: until the osdmap has all or none of $OSDS
# as too full for a backfill
function wait_for_backfillfull() {
    local want=0
    [ $1 = 1 ] && want=$(wc -w <<< $OSDS)
    local have i
    for ((i = 0; i < 60; i++)); do
        have=$(ceph osd dump -f json | \
            jq '[.osds[] | select(.state | index("backfillfull"))] | length')
        [ "$have" = $want ] && return 0
        sleep 1
    done
    echo "$have OSDs are backfillfull, not $want"
    return 1
}

# A backfill waits while the target is too full, and goes on when it is not
# any more. $2 is what the target logs when it turns the backfill down.
function backfill_too_full() {
    local dir=$1
    local message=$2

    local OSD_ARGS="$OSD_ARGS --osd-backfill-retry-interval=3"
    setup_cluster $dir || return 1
    put_objects $dir $(seq -f obj%g 1 20) || return 1

    # An OSD with nothing on it is more than this full. The order matters:
    # each ratio has to be higher than the one before.
    ceph osd set-nearfull-ratio 0.0000001 || return 1
    ceph osd set-backfillfull-ratio 0.0000002 || return 1
    wait_for_backfillfull 1 || return 1
    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd out ${acting[1]} || return 1
    wait_for_pg_state backfill_toofull || return 1
    # more than once: the primary tries again
    local i
    for ((i = 0; i < 60; i++)); do
        [ $(cat $dir/osd.*.log | grep -c "$message") -ge 3 ] && break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "no OSD logs '$message' again and again"
        return 1
    fi

    ceph osd set-backfillfull-ratio 0.98 || return 1
    ceph osd set-nearfull-ratio 0.97 || return 1
    wait_for_backfillfull 0 || return 1
    wait_for_clean || return 1
    local -a now=($(get_osds $POOL obj))
    echo "now acting ${now[*]}"
    if [[ " ${now[*]} " == *" ${acting[1]} "* ]]; then
        echo "the copy did not move: this test says nothing"
        return 1
    fi
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_backfill_too_full_for_reservation() {
    backfill_too_full $1 'backfill reservation rejected: too full'
}

# The target gets too full when the backfill is running already: it does not
# answer the scan.
function TEST_backfill_too_full_for_scan() {
    local OSD_ARGS="--osd-debug-skip-full-check-in-backfill-reservation=true"
    backfill_too_full $1 'canceling backfill: too full'
}

HOT="hot1 hot2 hot3 hot4 hot5 hot6 hot7 hot8"

# One change of a hot object, and the same to the file that has its data. $3
# is the last snapshot, if there is one.
function hot_write() {
    local dir=$1
    local oid=$2
    local snap=$3
    local file=$dir/$oid.data
    case $((RANDOM % 4)) in
        0)
            # a new object right after the old one is deleted
            make_file $dir/$oid.write $((8 + RANDOM % 60))
            timeout 120 rados -p $POOL rm $oid || return 1
            timeout 120 rados -p $POOL put $oid $dir/$oid.write || return 1
            cp $dir/$oid.write $file
            ;;
        1)
            make_file $dir/$oid.write 5
            timeout 120 rados -p $POOL append $oid $dir/$oid.write || return 1
            cat $dir/$oid.write >> $file
            ;;
        *)
            [ -n "$snap" ] || return 0
            timeout 120 rados -p $POOL rollback $oid $snap || return 1
            cp $dir/$oid.at.$snap $file
            ;;
    esac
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

# Clients delete, create and roll back the same few objects all the time while
# a copy is backfilled. The backfill is held back until they run.
function TEST_backfill_with_rollbacks_and_deletes() {
    local dir=$1

    # small steps, so that there are many of them
    local OSD_ARGS="--osd-backfill-scan-min=4 --osd-backfill-scan-max=8"
    setup_cluster $dir || return 1
    timeout 300 rados -p $POOL bench 60 write -b 65536 -t 16 \
        --max-objects 2000 --no-cleanup --run-name cold > /dev/null || return 1
    put_objects $dir $HOT || return 1

    set_max_backfills 0 || return 1
    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd out ${acting[1]} || return 1
    wait_for_pg_state backfill_wait || return 1

    local round=0 in_backfill=0
    local snap= oid client
    while true; do
        case "$(pg_state)" in
            *backfilling*) in_backfill=$((in_backfill + 1));;
            *backfill*|*remapped*|*degraded*|*recover*|*peering*|*activating*);;
            *clean*) break;;
        esac
        round=$((round + 1))
        if [ $round = 500 ]; then
            echo "the PG does not get clean"
            timeout 60 ceph pg ls-by-pool $POOL
            return 1
        fi
        if [ $((round % 4)) = 2 ] && [ $round -lt 40 ]; then
            snap=snap$round
            timeout 120 rados -p $POOL mksnap $snap || return 1
            for oid in $HOT; do
                cp $dir/$oid.data $dir/$oid.at.$snap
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
    local result=0
    check_every_copy $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# change_object <dir> <object> <change>...
#
# The changes are rm, put, append, and rollback to the snapshot "snap". They
# are made to the files that say what the object should be, too.
function change_object() {
    local dir=$1
    local oid=$2
    shift 2
    local file=$dir/$oid.data
    local change
    for change in "$@"; do
        case $change in
            rm)
                timeout 120 rados -p $POOL rm $oid || return 1
                mv $file $dir/$oid.gone
                ;;
            put)
                make_file $dir/$oid.write $((8 + RANDOM % 60))
                timeout 120 rados -p $POOL put $oid $dir/$oid.write || return 1
                mv $dir/$oid.write $file
                rm -f $dir/$oid.gone
                ;;
            append)
                make_file $dir/$oid.write 5
                timeout 120 rados -p $POOL append $oid $dir/$oid.write || return 1
                cat $dir/$oid.write >> $file
                ;;
            rollback)
                timeout 120 rados -p $POOL rollback $oid snap || return 1
                cp $dir/$oid.at.snap $file
                ;;
        esac
    done
}

# wait_for_clients <pid>...: all of them have to succeed
function wait_for_clients() {
    local result=0
    local client
    for client in "$@"; do
        wait $client || result=1
    done
    [ $result = 0 ] || echo "a write failed"
    return $result
}

# The same changes to several objects at a time
#
# change_objects <dir> "<object>..." <change>...
function change_objects() {
    local dir=$1
    local names=$2
    shift 2
    local -a clients=()
    local oid
    for oid in $names; do
        change_object $dir $oid "$@" &
        clients+=($!)
    done
    wait_for_clients ${clients[@]}
}

function make_snap() {
    local dir=$1
    shift
    timeout 120 rados -p $POOL mksnap snap || return 1
    local oid
    for oid in "$@"; do
        cp $dir/$oid.data $dir/$oid.at.snap
    done
}

# With these a backfill scans the PG once, queues the pushes of all objects,
# and then does 10 of them in a second. There is no osd_recovery_sleep in
# crimson, but mClock can limit a class to a part of the capacity.
SLOW_BACKFILL="--osd-backfill-scan-min=1000 --osd-backfill-scan-max=1000 \
--osd-op-queue=mclock_scheduler --osd-mclock-profile=custom \
--osd-mclock-scheduler-background-best-effort-lim=1 \
--osd-mclock-max-capacity-iops-hdd=10 --osd-mclock-max-capacity-iops-ssd=10"

# start_slow_backfill <dir> <object>...
#
# A cluster with these and other objects, and a backfill that has queued the
# pushes of all of them. That leaves about 20 seconds until the last one.
function start_slow_backfill() {
    local dir=$1
    shift

    local OSD_ARGS="$SLOW_BACKFILL"
    setup_cluster $dir || return 1
    timeout 300 rados -p $POOL bench 120 write -b 4096 -t 16 \
        --max-objects 200 --no-cleanup --run-name cold > /dev/null || return 1
    put_objects $dir "$@" || return 1
    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd out ${acting[1]} || return 1
    local queued i
    for ((i = 0; i < 120; i++)); do
        queued=$(count_in_logs $dir 'PGRecovery::enqueue_push: obj=')
        [ $queued -ge $((200 + $#)) ] && return 0
        sleep 0.5
    done
    echo "SETUP FAILED: $queued pushes are queued, not $((200 + $#))"
    return 1
}

# Clients delete objects, and create some of them again, while the push of
# these is queued. The push then finds the last one of these changes. There is
# no snapshot, with which a deleted object would leave a whiteout to push.
function TEST_backfill_with_deletes_and_creates() {
    local dir=$1

    start_slow_backfill $dir $(seq -f obj%g 1 24) || return 1
    local -a clients=()
    local n
    for n in $(seq 1 4 24); do
        change_object $dir obj$n rm &
        clients+=($!)
        change_object $dir obj$((n + 1)) rm put &
        clients+=($!)
        change_object $dir obj$((n + 2)) rm put rm &
        clients+=($!)
        change_object $dir obj$((n + 3)) rm put append &
        clients+=($!)
    done
    wait_for_clients ${clients[@]} || return 1
    wait_for_clean || return 1
    local removed=$(count_in_logs $dir 'not found on primary, removing it from the peers')
    echo "$removed pushes found that the object had been deleted"
    if [ $removed = 0 ]; then
        echo "SETUP FAILED: all objects were pushed before they were deleted"
        return 1
    fi
    check_objects $dir || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# A write makes a clone while the push of the head is queued. The push of the
# clone goes to the end of the queue, so for some time the target has the head
# and not the clone. It cannot do a rollback to the clone then.
function TEST_backfill_with_rollback_to_a_missing_clone() {
    local dir=$1

    local names=$(seq -f obj%g 1 24)
    start_slow_backfill $dir $names || return 1
    make_snap $dir $names || return 1
    change_objects $dir "$names" put || return 1
    local round skipped=0
    for ((round = 1; round <= 60; round++)); do
        change_objects $dir "$names" rollback || return 1
        skipped=$(count_in_logs $dir 'is rolled back to .* still miss')
        # enough: more writes would only hide what went wrong before
        [ $skipped -ge 12 ] && break
        [[ "$(pg_state)" == *backfilling* ]] || break
        change_objects $dir "$names" append || return 1
    done
    echo "$skipped rollbacks to a clone that the target missed, in $round rounds"
    if [ $skipped = 0 ]; then
        echo "SETUP FAILED: the target had all clones before the rollbacks"
        return 1
    fi
    wait_for_clean || return 1
    check_objects $dir || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# An OSD that missed a few writes is recovered in the background, without being
# in the acting set. Clients do not wait for that, except if they roll back an
# object: the OSD needs the clone for that.
function TEST_rollback_waits_for_async_recovery() {
    local dir=$1

    local SIZE=3
    # in the background no matter how little it is
    local OSD_ARGS="--osd-async-recovery-min-cost=0"
    setup_cluster $dir || return 1
    local names="rolled1 rolled2 rolled3"
    put_objects $dir kept $names || return 1
    make_snap $dir $names || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} behind=${acting[2]}
    echo "acting ${acting[*]}: osd.$behind misses the clones"
    # nothing is recovered until a client needs it
    set_max_backfills 0 || return 1
    stop_osd $dir $behind || return 1
    wait_for_peered || return 1
    change_objects $dir "$names" put || return 1
    start_osd $behind || return 1
    wait_for_pg_state recovery_wait || return 1
    acting=($(get_osds $POOL obj))
    if [ "${acting[0]}" != $p ] || [[ " ${acting[*]} " == *" $behind "* ]]; then
        echo "SETUP FAILED: acting is ${acting[*]}, osd.$behind is no async recovery target"
        return 1
    fi

    change_objects $dir "$names" rollback || return 1
    local name
    for name in $names; do
        # the clone: a head has "head" in place of the number
        if ! grep -q "need to wait for recovery, [^ ]*:$name:[0-9a-f]* version" $dir/osd.$p.log; then
            echo "WRONG $name: the rollback did not wait for the clone"
            return 1
        fi
    done
    if [[ "$(pg_state)" != *recovery_wait* ]]; then
        echo "SETUP FAILED: the recovery was not held back"
        return 1
    fi
    set_max_backfills 1 || return 1
    wait_for_clean || return 1
    check_objects $dir || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

main replicated-recovery "$@"
