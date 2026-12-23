#!/usr/bin/env bash
# Recovery from the PG log in EC pools of crimson OSDs: a clone whose newest
# snapshot is gone, deleted objects, damaged attributes, and OSDs that die while
# they recover.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-recovery.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7294" # git grep '\<7294\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=ecpool
OSDS="0 1 2"
# parity shards
M=1
# more options for each OSD
OSD_ARGS=

# Crimson OSDs, three if the test does not say otherwise, and a k=2 pool with
# one PG
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_store_osd $dir $id --debug-osd=20 $OSD_ARGS || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=$M \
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

function up_from() {
    ceph osd dump -f json | jq ".osds[] | select(.osd == $1) | .up_from"
}

# Has the OSD booted since it was up from epoch $2? An empty epoch does not
# tell: the command has failed.
function has_booted() {
    local now=$(up_from $1)
    [ -n "$now" ] && [ -n "$2" ] && [ "$now" != "$2" ]
}

# Wait for each to boot: the map can call it up although it was killed.
function start_osds() {
    local -A before
    local id
    for id in "$@"; do
        before[$id]=$(up_from $id)
        eval "${OSD_CMDLINE[$id]}" '&'
    done
    for id in "$@"; do
        local i
        for ((i = 0; i < 90; i++)); do
            has_booted $id ${before[$id]} && break
            sleep 1
        done
        if [ $i = 90 ]; then
            echo "osd.$id did not boot"
            return 1
        fi
    done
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

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# same_data <file> <pool> <object> [<snapshot>]
function same_data() {
    local file=$1
    local pool=$2
    local oid=$3
    local snap=$4
    local out=$(mktemp)
    local result=0
    if ! timeout 120 rados -p $pool ${snap:+-s $snap} get $oid $out; then
        echo "WRONG $pool/$oid ${snap:+at $snap}: cannot read it"
        result=1
    elif ! cmp $file $out; then
        echo "WRONG $pool/$oid ${snap:+at $snap}: not the right data"
        result=1
    fi
    rm -f $out
    return $result
}

# check_on_every_shard <dir> <function>
#
# Run the function with all OSDs up, and with each OSD down in turn. Look at
# all of them before failing. With two parity shards, also stop two OSDs: a read
# takes the first two shards that are left, and that is never the last one if
# only one OSD is down.
function check_on_every_shard() {
    local dir=$1
    local func=$2
    local result=0
    $func $dir || result=1
    ceph osd set noout || return 1
    local id
    for id in $OSDS; do
        echo "without osd.$id"
        kill_osd $dir $id || return 1
        wait_for_peered || return 1
        $func $dir || result=1
        start_osds $id || return 1
        wait_for_clean || return 1
    done
    if [ $M = 2 ]; then
        # the pool has one PG, so any object will do
        local -a acting=($(get_osds $POOL kept))
        echo "without osd.${acting[1]} and osd.${acting[2]}"
        kill_osd $dir ${acting[1]} || return 1
        kill_osd $dir ${acting[2]} || return 1
        wait_for_peered || return 1
        $func $dir || result=1
        start_osds ${acting[1]} ${acting[2]} || return 1
        wait_for_clean || return 1
    fi
    ceph osd unset noout || return 1
    return $result
}

function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

function check_clone() {
    local dir=$1
    local result=0
    same_data $dir/clone.old $POOL obj snap1 || result=1
    same_data $dir/clone.new $POOL obj || result=1
    return $result
}

# A clone is named after its newest snapshot. A shard misses the change that
# the trim of this snapshot makes to the clone: the shard is stopped with
# SIGSTOP, and killed when the others have made the change. PGs are not
# trimmed while an OSD is down, so there is no simpler way. The PG gets
# active without the shard before the shard comes back, so the change stays.
#
# The trim changes only attributes, which are on the first data shard and the
# parity shards. The other data shards have not missed anything then, and the
# clone must not be recovered on them.
#
# clone_without_its_newest_snap <dir> <position of the shard> <recovered or not>
function clone_without_its_newest_snap() {
    local dir=$1
    local position=$2
    local expected=$3

    setup_cluster $dir || return 1
    make_file $dir/clone.old 100
    make_file $dir/clone.new 80
    timeout 120 rados -p $POOL put obj $dir/clone.old || return 1
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    timeout 120 rados -p $POOL mksnap snap2 || return 1
    timeout 120 rados -p $POOL put obj $dir/clone.new || return 1
    wait_for_clean || return 1
    # let the roll-forward of the writes finish
    sleep 5

    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]} id=${acting[$position]}
    [ $primary = $(get_primary $POOL obj) ] || return 1
    echo "acting ${acting[*]}: osd.$id misses the trim"
    ceph osd set noout || return 1
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$id.pid) || return 1
    local before=$(commits $dir $primary)
    timeout 120 rados -p $POOL rmsnap snap2 || return 1
    local i
    for ((i = 0; i < 100; i++)); do
        [ $(commits $dir $primary) -gt $before ] && break
        sleep 0.2
    done
    # the other shard
    sleep 2
    kill -KILL $(cat $dir/osd.$id.pid)
    if [ $i = 100 ]; then
        echo "the primary did not trim the snapshot"
        return 1
    fi
    ceph osd unset nodown || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    timeout 120 rados -p $POOL put other $dir/clone.new || return 1

    start_osds $id || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    if ! grep -q 'recover_object: .*:::other:head,' $dir/osd.$primary.log; then
        echo "nothing was recovered: this test says nothing"
        return 1
    fi
    local recovered=not
    grep -q 'recover_object: .*:::obj:[0-9a-f]*,' $dir/osd.$primary.log && recovered=recovered
    local result=0
    if [ $recovered != $expected ]; then
        echo "WRONG: the clone was $recovered, expected: $expected"
        result=1
    fi
    check_on_every_shard $dir check_clone || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_clone_without_its_newest_snap_data_shard() {
    clone_without_its_newest_snap $1 1 not
}

function TEST_clone_without_its_newest_snap_parity_shard() {
    clone_without_its_newest_snap $1 2 recovered
}

function check_created_again() {
    local dir=$1
    local result=0
    local n
    for n in $(seq 6 10); do
        same_data $dir/again $POOL gone$n || result=1
    done
    return $result
}

# primary_was_told_of_recovery <dir> <primary> <osd>
#
# An OSD that has recovered all it missed tells the primary, which has to take
# this message. It makes no difference to an EC pool what it says.
function primary_was_told_of_recovery() {
    local dir=$1
    local p=$2
    local id=$3
    local i
    for ((i = 0; i < 20; i++)); do
        grep -q "replica osd.$id lcod" $dir/osd.$p.log && return 0
        sleep 1
    done
    echo "WRONG: osd.$p did not take the message that osd.$id has recovered"
    grep 'unhandled message' $dir/osd.$p.log | head -5
    return 1
}

# Objects are deleted while a shard is down. Recovery has to delete them on
# this shard, or their old data turns up in new objects of the same name.
function deleted_while_down() {
    local dir=$1
    local position=$2

    setup_cluster $dir || return 1
    make_file $dir/old 100
    local n
    for n in $(seq 1 10); do
        timeout 120 rados -p $POOL put gone$n $dir/old || return 1
    done
    timeout 120 rados -p $POOL put obj $dir/old || return 1
    local -a acting=($(get_osds $POOL obj))
    local id=${acting[$position]}
    echo "acting ${acting[*]}: osd.$id misses the deletes"
    ceph osd set noout || return 1
    kill_osd $dir $id || return 1
    for n in $(seq 1 10); do
        timeout 120 rados -p $POOL rm gone$n || return 1
    done
    start_osds $id || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    # the primary itself has nobody to tell
    if [ $position != 0 ]; then
        primary_was_told_of_recovery $dir ${acting[0]} $id || return 1
    fi

    # 4 KiB after a hole of 80 KiB
    make_file $dir/new 4
    dd if=/dev/zero of=$dir/again bs=1024 count=80 2>/dev/null
    cat $dir/new >> $dir/again
    for n in $(seq 6 10); do
        timeout 120 rados -p $POOL put gone$n $dir/new --offset 81920 || return 1
    done
    local result=0
    check_on_every_shard $dir check_created_again || result=1
    no_osd_crashed $dir || result=1

    kill_daemons $dir TERM osd || return 1
    for id in $OSDS; do
        store_op $dir $id --op list > $dir/list.$id || return 1
        if ! grep -q '"oid":"obj"' $dir/list.$id; then
            echo "osd.$id: obj is not listed"
            return 1
        fi
        if grep '"oid":"gone[1-5]"' $dir/list.$id; then
            echo "WRONG osd.$id: it still has deleted objects"
            result=1
        fi
    done
    return $result
}

function TEST_deleted_while_data_shard_is_down() {
    deleted_while_down $1 1
}

function TEST_deleted_while_parity_shard_is_down() {
    deleted_while_down $1 2
}

function TEST_deleted_while_primary_is_down() {
    deleted_while_down $1 0
}

# wait_until <seconds> <command>...
function wait_until() {
    local end=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -ge $end ] && return 1
        sleep 0.2
    done
}

# Is this jq expression true for the answer of the primary to a query? $PG is
# the PG.
function pg_is() {
    timeout 60 ceph pg $PG query 2>/dev/null | jq -e "$1" > /dev/null
}

function has_unfound() {
    timeout 60 ceph pg $PG list_unfound 2>/dev/null |
        jq -e ".num_unfound == $1" > /dev/null
}

# set_max_backfills <osd> <number>: with 0, the PGs that it is the primary of
# do not start to recover, except for the objects that a client needs
function set_max_backfills() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) \
        config set osd_max_backfills $2 || return 1
}

# Has osd.$2 sent $4 reads to osd.$3?
function has_read_from() {
    [ $(grep -c "do_read_op: will send msg .* to osd\.$3\$" $1/osd.$2.log) -ge $4 ]
}

# Has osd.$2 sent $4 pushes to osd.$3?
function has_pushed_to() {
    [ $(grep -c "pop shard=$3([0-9]*), oid=" $1/osd.$2.log) -ge $4 ]
}

# Has osd.$2 recovered $3 objects?
function has_recovered() {
    [ $(grep -c 'PGRecovery::on_global_recover: ' $1/osd.$2.log) -ge $3 ]
}

# Do $3 recoveries of osd.$2 wait for a slot?
function wait_for_slots() {
    local log=$1/osd.$2.log
    local all=$(grep -c 'PGRecovery::recover_object_with_throttle: ' $log)
    local started=$(grep -c 'PGRecovery::recover_object_with_throttle: got throttle' $log)
    [ $((all - 2 * started)) -ge $3 ]
}

MISSED="missed1 missed2 missed3 missed4 missed5"

# miss_writes <dir> <osd>: the OSD is down while $MISSED are written
function miss_writes() {
    local dir=$1
    local id=$2
    local name
    kill_osd $dir $id || return 1
    wait_for_peered || return 1
    for name in $MISSED; do
        make_file $dir/$name.data 200
        timeout 120 rados -p $POOL put $name $dir/$name.data || return 1
    done
    start_osds $id || return 1
    if ! wait_until 120 pg_is '.state | contains("recovery_wait")'; then
        echo "SETUP FAILED: the recovery was not held back"
        return 1
    fi
}

function check_missed() {
    local dir=$1
    local result=0
    local name
    for name in kept $MISSED; do
        same_data $dir/$name.data $POOL $name || result=1
    done
    return $result
}

# An OSD that is out but up still has its shard, and recovery reads from it.
# It goes down when some objects wait for what it sends, and others for a slot,
# so that their recovery has not read anything yet. This is no new interval.
# What can be recovered without this OSD must be recovered, and the rest is
# unfound until it is back. A client that needs such an object waits for that.
function TEST_source_goes_down_during_recovery() {
    local dir=$1

    local OSDS="0 1 2 3"
    # all objects start at once, and three get a slot
    local OSD_ARGS="--osd-recovery-max-single-start=8 --crimson-osd-scheduler-concurrency=4"
    setup_cluster $dir || return 1
    make_file $dir/kept.data 200
    timeout 120 rados -p $POOL put kept $dir/kept.data || return 1
    local PG=$(get_pg $POOL kept)
    local -a acting=($(get_osds $POOL kept))
    local p=${acting[0]} behind=${acting[1]} source=${acting[2]}
    ceph osd set noout || return 1
    set_max_backfills $p 0 || return 1
    miss_writes $dir $behind || return 1

    # With its shard and that of osd.$behind missing, osd.$source is needed for
    # all but the first object.
    ceph osd out $source || return 1
    if ! wait_until 120 pg_is "(.acting | index($source) == null) and
            (.state | contains(\"recovery_wait\"))" ||
       ! wait_until 60 has_unfound 0; then
        timeout 60 ceph pg $PG query
        echo "SETUP FAILED: osd.$source is no source outside of the acting set"
        return 1
    fi
    echo "acting was ${acting[*]}, is $(get_osds $POOL kept):" \
        "osd.$behind misses objects, osd.$source is out"
    # a stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$source.pid) || return 1
    timeout 400 rados -p $POOL get missed1 $dir/client.out &
    local client=$!
    if ! wait_until 60 has_read_from $dir $p $source 1; then
        echo "SETUP FAILED: the client does not wait for a recovery"
        return 1
    fi
    set_max_backfills $p 1 || return 1
    if ! wait_until 60 has_read_from $dir $p $source 3 ||
       ! wait_until 60 wait_for_slots $dir $p 2; then
        echo "SETUP FAILED: too few recoveries have started"
        return 1
    fi
    kill -KILL $(cat $dir/osd.$source.pid)
    ceph osd unset nodown || return 1
    ceph osd down $source || return 1
    wait_for_osd down $source || return 1

    local result=0
    if ! wait_until 120 pg_is '.state | contains("recovery_unfound")' ||
       ! has_unfound 5; then
        timeout 60 ceph pg $PG query | jq '.state, .recovery_state'
        echo "WRONG: the primary still waits for osd.$source"
        result=1
    fi
    no_osd_crashed $dir || return 1
    [ $result = 0 ] || return 1
    same_data $dir/kept.data $POOL kept || return 1
    if ! kill -0 $client; then
        echo "WRONG missed1: the client did not wait for the object"
        return 1
    fi

    start_osds $source || return 1
    if ! wait $client || ! cmp $dir/missed1.data $dir/client.out; then
        echo "WRONG missed1: the client did not get the object in the end"
        result=1
    fi
    no_osd_crashed $dir || return 1
    wait_for_clean || return 1
    ceph osd unset noout || return 1
    check_on_every_shard $dir check_missed || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# The PG gets into a new interval while its primary recovers objects. It has to
# start again with them, although nothing has ended their first recovery, and
# what arrives late from the first interval does not count.
#
# start_recovery_that_waits_for <dir> <position> <function>
#
# Stop the OSD at this position of the acting set with SIGSTOP, and let the
# primary recover $MISSED. The function says whether it has got as far as to
# wait for the stopped OSD.
#
# The stopped OSD cannot grant a reservation, so there is no recovery in the
# background. But clients that write to an object that a shard misses have it
# recovered at once.
#
# Sets PG, acting, p, behind, source, other and clients of the caller
function start_recovery_that_waits_for() {
    local dir=$1
    local position=$2
    local started=$3

    setup_cluster $dir || return 1
    make_file $dir/kept.data 200
    timeout 120 rados -p $POOL put kept $dir/kept.data || return 1
    PG=$(get_pg $POOL kept)
    acting=($(get_osds $POOL kept))
    p=${acting[0]} behind=${acting[1]} source=${acting[2]} other=${acting[3]}
    echo "acting ${acting[*]}: osd.$behind misses objects," \
        "osd.${acting[$position]} stops during the recovery"
    ceph osd set noout || return 1
    set_max_backfills $p 0 || return 1
    miss_writes $dir $behind || return 1
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.${acting[$position]}.pid) || return 1
    local name
    clients=()
    for name in $MISSED; do
        make_file $dir/$name.piece 4
        dd if=$dir/$name.piece of=$dir/$name.data bs=1024 seek=100 \
            conv=notrunc 2>/dev/null || return 1
        timeout 400 rados -p $POOL put $name $dir/$name.piece --offset 102400 &
        clients+=($!)
    done
    if ! wait_until 60 $started $dir $p ${acting[$position]} 5; then
        echo "SETUP FAILED: the recovery does not wait for osd.${acting[$position]}"
        return 1
    fi
    # from the next interval on
    set_max_backfills $p 1 || return 1
}

function wait_for_clients() {
    local result=0
    local pid
    for pid in "$@"; do
        if ! wait $pid; then
            echo "WRONG: a client could not write"
            result=1
        fi
    done
    return $result
}

function TEST_source_leaves_the_acting_set_during_recovery() {
    local dir=$1

    local OSDS="0 1 2 3"
    local M=2
    local PG p behind source other
    local -a acting clients
    start_recovery_that_waits_for $dir 2 has_read_from || return 1

    # this works with nodown, too
    local before=$(up_from $source)
    ceph osd down $source || return 1
    wait_for_osd down $source || return 1
    if ! wait_until 120 pg_is "(.acting | index($source) == null) and
            (.state | startswith(\"active\"))" ||
       ! wait_until 60 has_recovered $dir $p 5; then
        no_osd_crashed $dir || return 1
        timeout 60 ceph pg $PG query | jq '.state, .recovery_state'
        echo "WRONG: the PG does not recover without osd.$source"
        return 1
    fi
    wait_for_clients ${clients[@]} || return 1
    # now it answers the reads of the old interval
    kill -CONT $(cat $dir/osd.$source.pid) || return 1
    if ! wait_until 90 has_booted $source "$before"; then
        echo "osd.$source did not boot again"
        return 1
    fi
    ceph osd unset nodown || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    check_on_every_shard $dir check_missed || return 1
    no_osd_crashed $dir || return 1
}

function TEST_late_push_of_an_earlier_interval() {
    local dir=$1

    local OSDS="0 1 2 3"
    local M=2
    local PG p behind source other
    local -a acting clients
    start_recovery_that_waits_for $dir 1 has_pushed_to || return 1

    # An OSD that has nothing to do with the recovery. The PG cannot peer
    # before osd.$behind goes on, and that has the pushes first.
    kill -KILL $(cat $dir/osd.$other.pid)
    ceph osd down $other || return 1
    wait_for_osd down $other || return 1
    sleep 2
    kill -CONT $(cat $dir/osd.$behind.pid) || return 1
    if ! wait_until 120 pg_is "(.acting | index($other) == null) and
            (.state | startswith(\"active\")) and
            (.state | test(\"recover\") | not)"; then
        no_osd_crashed $dir || return 1
        timeout 60 ceph pg $PG query | jq '.state, .recovery_state'
        echo "WRONG: the PG does not recover without osd.$other"
        return 1
    fi
    wait_for_clients ${clients[@]} || return 1
    check_missed $dir || return 1
    # The primary is in the new interval before osd.$behind goes on. So what
    # osd.$behind gets with an epoch of the earlier one is late. It drops the
    # push, or applies it, and then the reply does not count.
    local ended=$(ceph osd dump -f json |
        jq ".osds[] | select(.osd == $other).down_at")
    local late=$(sed -n -E \
        's/.*(discarding|handle_push:) MOSDPGPush\([^ ]+ ([0-9]+)\/.*/\2/p' \
        $dir/osd.$behind.log | awk -v ended=$ended '$1 < ended' | wc -l)
    echo "$late pushes came after the interval had ended with epoch $ended"
    if [ $late = 0 ]; then
        echo "SETUP FAILED: no push was of the earlier interval"
        return 1
    fi
    ceph osd unset nodown || return 1
    start_osds $other || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    check_on_every_shard $dir check_missed || return 1
    no_osd_crashed $dir || return 1
}

# Recovery takes the object info and the snapset from one of the shards that it
# reads. If they are damaged there, it has to use another shard. If there is no
# other one, the object is unfound. It must not bring the OSD down.
function TEST_damaged_attributes_on_a_source() {
    local dir=$1

    local OSDS="0 1 2 3"
    local M=2
    setup_cluster $dir || return 1
    local pgid=$(ceph osd map $POOL good -f json | jq -r .pgid)
    local -a acting=($(get_osds $POOL good))
    local p=${acting[0]}
    echo "acting ${acting[*]}: osd.$p misses the objects"
    ceph osd set noout || return 1
    kill_osd $dir $p || return 1
    wait_for_peered || return 1
    make_file $dir/data 100
    local oid
    for oid in good badinfo badsnaps allbad; do
        timeout 120 rados -p $POOL put $oid $dir/data || return 1
    done

    # Shard 0 is made from shards 1 and 2 if they are good. Shard 1 has no
    # snapset, so the attributes come from shard 2.
    kill_daemons $dir TERM osd || return 1
    ceph osd down $OSDS || return 1
    printf '\377\001\377\377\377\377\377' > $dir/garbage
    store_op $dir ${acting[2]} --force badinfo set-attr _ $dir/garbage || return 1
    store_op $dir ${acting[2]} --force badsnaps set-attr snapset $dir/garbage || return 1
    local shard
    for shard in 2 3; do
        store_op $dir ${acting[$shard]} --force allbad set-attr _ $dir/garbage || return 1
    done
    start_osds $OSDS || return 1

    local i
    for ((i = 0; i < 90; i++)); do
        no_osd_crashed $dir || return 1
        timeout 60 ceph pg $pgid query 2>/dev/null |
            jq -e '.state | test("recovery_unfound")' > /dev/null && break
        sleep 1
    done
    timeout 60 ceph pg $pgid list_unfound > $dir/unfound || return 1
    cat $dir/unfound
    local result=0
    if ! jq -e '[.objects[].oid.oid] == ["allbad"]' $dir/unfound > /dev/null; then
        echo "WRONG: allbad is not the only unfound object"
        result=1
    fi
    for oid in good badinfo badsnaps; do
        same_data $dir/data $POOL $oid || result=1
    done
    for oid in badinfo badsnaps allbad; do
        if ! grep -q "bad object info or snapset of .*:$oid:head" $dir/osd.$p.log; then
            echo "SETUP FAILED: osd.$p did not read the damaged copy of $oid"
            result=1
        fi
    done
    no_osd_crashed $dir || result=1
    return $result
}

# A backfill pushes a clone and its head, and the primary cannot load the head:
# its snapset is damaged. It adds the head to what it misses itself, with the
# version that the backfill target misses. That of the clone is older. A
# recovery that ends with it brings the OSD down, as the target needs a later
# one. The PG log does not go back to these writes.
#
# The first recovery of the head can have begun with the right version. So let
# it fail, and there is a second one: it reads from a shard with the same
# damage, and OSD_ARGS has the option with which one bad shard is an error even
# if there are enough others.
function TEST_backfill_clone_of_damaged_head() {
    local dir=$1

    local OSDS="0 1 2 3 4"
    local M=2
    local OSD_ARGS="$SHORT_PG_LOG --osd-read-ec-check-for-errors=true"
    setup_cluster $dir || return 1
    make_file $dir/clone.old 100
    make_file $dir/clone.new 80
    timeout 120 rados -p $POOL put obj $dir/clone.old || return 1
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    timeout 120 rados -p $POOL put obj $dir/clone.new || return 1
    # these move the log on
    local i
    for ((i = 0; i < 10; i++)); do
        timeout 120 rados -p $POOL put other$i $dir/clone.old || return 1
    done
    # let the roll-forward of the writes finish
    sleep 5

    # Shards 0 and 3 are made from shards 1 and 2. Shard 1 has no snapset, so
    # the attributes come from shard 2.
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} source=${acting[2]} away=${acting[3]}
    echo "acting ${acting[*]}: osd.$p and osd.$source have the damage, osd.$away is left"
    ceph osd set noout || return 1
    kill_daemons $dir TERM osd || return 1
    ceph osd down $OSDS || return 1
    printf '\377\001\377\377\377\377\377' > $dir/garbage
    local id head
    for id in $p $source; do
        head=$(store_op $dir $id --head --op list obj) || return 1
        store_op $dir $id --force "$head" set-attr snapset $dir/garbage || return 1
    done
    start_osds $OSDS || return 1
    wait_for_clean || return 1

    ceph osd out $away || return 1
    if ! wait_until_moved $POOL $away; then
        no_osd_crashed $dir
        return 1
    fi
    no_osd_crashed $dir || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.$p.log; then
        echo "SETUP FAILED: osd.$p did no backfill"
        return 1
    fi
    if ! grep -q "for the primary's own copy of .*:obj:[0-9a-f]*\$" $dir/osd.$p.log; then
        echo "SETUP FAILED: the push of the clone did not find the damage"
        return 1
    fi
    if ! grep -q 'hoid=.*:obj:head not ignoring errors' $dir/osd.$p.log; then
        echo "SETUP FAILED: no recovery of the head failed"
        return 1
    fi
    check_on_every_shard $dir check_clone || return 1
    no_osd_crashed $dir || return 1
}

WRITERS="1 2 3"
OBJECTS=40
# the pool that killed_during_recovery looks at
TESTED_POOL=

# Overwrite one object until $dir/stop exists. $dir/busy<n> is what the last
# write put there. A write that is under way when the OSDs die ends when they
# are back.
function writer() {
    local dir=$1
    local n=$2
    local file=$dir/busy$n
    while [ ! -e $dir/stop ]; do
        make_file $file.next $((4 + RANDOM % 60))
        timeout 300 rados -p $TESTED_POOL put busy$n $file.next || return 1
        mv $file.next $file
    done
}

# stop_writers <dir> <pid>...: without OSDs, their last write does not end
function stop_writers() {
    local dir=$1
    shift
    touch $dir/stop
    local pid
    for pid in "$@"; do
        # its timeout, which passes the signal on to rados
        pkill -TERM -P $pid
    done
    wait "$@"
}

# for_all_objects <command>...
#
# Run the command with the number of each object as its last argument, for
# ten objects at the same time.
function for_all_objects() {
    local result=0
    local n first pid
    for ((first = 1; first <= OBJECTS; first += 10)); do
        local -a pids=()
        for ((n = first; n < first + 10 && n <= OBJECTS; n++)); do
            "$@" $n &
            pids+=($!)
        done
        for pid in ${pids[@]}; do
            wait $pid || result=1
        done
    done
    return $result
}

function put_object() {
    timeout 120 rados -p $TESTED_POOL put obj$2 $1
}

function check_object() {
    local dir=$1
    local n=$2
    local result=0
    same_data $dir/new $TESTED_POOL obj$n || result=1
    same_data $dir/old $TESTED_POOL obj$n snap || result=1
    return $result
}

function check_all() {
    local dir=$1
    local result=0
    local n
    for n in $WRITERS; do
        same_data $dir/busy$n $TESTED_POOL busy$n || result=1
    done
    for_all_objects check_object $dir || result=1
    return $result
}

# last_logged <dir> <osd> <PG>: the version of the last log entry on disk
function last_logged() {
    local dir=$1
    local id=$2
    local pgid=$3
    if [ $STORE = seastore ]; then
        # crimson-objectstore-tool cannot show the log, but the omap keys of
        # the PG's meta object are <epoch>.<version> for a log entry
        store_op $dir $id --pgid $pgid '' list-omap |
            sed -n -E 's/^[0-9]{10}\.0*([0-9]+)$/\1/p' | sort -n | tail -n 1
    else
        store_op $dir $id --pgid $pgid --op log |
            jq -r '.pg_log_t.log[-1].version // empty' | sed "s/.*'//"
    fi
}

# The PG info on disk must not be older than the log: what is newer than
# last_update is dropped when the OSD starts.
function info_matches_log_on() {
    local dir=$1
    local id=$2
    local result=0
    local pgid
    local pgs=$(store_op $dir $id --op list-pgs)
    if [ -z "$pgs" ]; then
        echo "SETUP FAILED: cannot list the PGs of osd.$id"
        return 1
    fi
    for pgid in $pgs; do
        local updated=$(store_op $dir $id --pgid $pgid --op info |
                            jq -r '.last_update' | sed "s/.*'//")
        local logged=$(last_logged $dir $id $pgid)
        echo "osd.$id $pgid: last_update $updated, log up to $logged"
        [ -n "$updated" ] || return 1
        if [ -z "$logged" ] && [ $updated -gt 0 ]; then
            echo "SETUP FAILED: cannot see the log of osd.$id $pgid"
            return 1
        fi
        if [ "${logged:-0}" -gt $updated ]; then
            echo "WRONG osd.$id $pgid: the PG info is older than the log"
            result=1
        fi
    done
    return $result
}

function info_matches_log() {
    local dir=$1
    local result=0
    local id pid
    local -a pids=()
    for id in $OSDS; do
        info_matches_log_on $dir $id &
        pids+=($!)
    done
    for pid in ${pids[@]}; do
        wait $pid || result=1
    done
    return $result
}

# The OSDs append to their logs when they start again. LOG_START has the
# size that each log had before.
declare -A LOG_START

function remember_logs() {
    local dir=$1
    local id
    for id in $OSDS; do
        LOG_START[$id]=$(stat -c %s $dir/osd.$id.log)
    done
}

# count_new <dir> <pattern>: in the logs since remember_logs
function count_new() {
    local dir=$1
    local pattern=$2
    local id
    for id in $OSDS; do
        tail -c +$((${LOG_START[$id]} + 1)) $dir/osd.$id.log
    done | grep -c "$pattern"
}

# with the version: the function logs more than this about an object
function started_recoveries() {
    count_new $1 "recover_object: [^ ]*, [0-9]*'[0-9]*\$"
}

function ended_recoveries() {
    count_new $1 'PGRecovery::on_global_recover: '
}

# Kill all OSDs when the recovery of $2 objects has started
function kill_during_recovery() {
    local dir=$1
    local count=$2
    local end=$((SECONDS + 150))
    while [ $(started_recoveries $dir) -lt $count ]; do
        if [ $SECONDS -ge $end ]; then
            echo "there was no recovery of $count objects"
            return 1
        fi
        sleep 0.05
    done
    kill_daemons $dir KILL osd || return 1
}

# All OSDs die at some moment while objects and clones are recovered and
# clients write to other objects of the same PG. When they are back, no
# write that completed may be lost. What can go wrong depends on the moment,
# so try several.
function killed_during_recovery() {
    local dir=$1
    local TESTED_POOL=$2

    ceph osd set noout || return 1
    # large enough for the recovery to take longer than the way to the kill
    local n round
    local in_recovery=0
    for round in 1 2 3 4; do
        make_file $dir/old 1024
        make_file $dir/new 768
        if [ $round != 1 ]; then
            timeout 120 rados -p $TESTED_POOL rmsnap snap || return 1
        fi
        for_all_objects put_object $dir/old || return 1
        timeout 120 rados -p $TESTED_POOL mksnap snap || return 1
        wait_for_clean || return 1

        # every OSD in turn: they are different shards
        local id=$((round % 3))
        kill_osd $dir $id || return 1
        for_all_objects put_object $dir/new || return 1
        rm -f $dir/stop
        local -a writers=()
        for n in $WRITERS; do
            writer $dir $n &
            writers+=($!)
        done
        # The OSD misses each object and its clone.
        local missing=$((OBJECTS * 2))
        remember_logs $dir
        # This has to run before the OSD boots: the recovery can be over when
        # start_osds returns.
        kill_during_recovery $dir $((1 + RANDOM % (missing / 3))) &
        local killer=$!
        if ! start_osds $id; then
            touch $dir/stop
            kill $killer
            return 1
        fi
        wait $killer
        local killed=$?
        touch $dir/stop
        [ $killed = 0 ] || return 1
        # nothing is written to the logs any more
        local ended=$(ended_recoveries $dir)
        echo "round $round: killed after the recovery of $ended objects, of $missing or more"
        [ $ended -lt $missing ] && in_recovery=$((in_recovery + 1))

        if ! info_matches_log $dir; then
            # or they write to the cluster of the next test
            stop_writers $dir ${writers[@]}
            return 1
        fi
        start_osds $OSDS || return 1
        local pid
        for pid in ${writers[@]}; do
            if ! wait $pid; then
                echo "a write failed"
                no_osd_crashed $dir
                return 1
            fi
        done
        wait_for_clean || return 1
        check_all $dir || return 1
        no_osd_crashed $dir || return 1
    done
    if [ $in_recovery -lt 3 ]; then
        echo "only $in_recovery kills were during a recovery: this test says too little"
        return 1
    fi
    check_on_every_shard $dir check_all || return 1
    no_osd_crashed $dir || return 1
}

function TEST_killed_during_recovery_ec() {
    local dir=$1

    setup_cluster $dir || return 1
    killed_during_recovery $dir $POOL || return 1
}

function TEST_killed_during_recovery_replicated() {
    local dir=$1

    setup_cluster $dir || return 1
    create_pool reppool 1 1 replicated || return 1
    ceph osd pool set reppool size 3 || return 1
    ceph osd pool set reppool min_size 2 || return 1
    wait_for_clean || return 1
    killed_during_recovery $dir reppool || return 1
}

main ec-recovery "$@"
