#!/usr/bin/env bash
# 'ceph pg <pgid> mark_unfound_lost delete' on crimson OSDs: an unfound
# object is deleted on all shards, clients that wait for it go on, the PG
# gets clean, and a copy that turns up later does not bring the object back.
# Writes that wait for the object, and those that come while it is deleted,
# all end up in the new object.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/mark-unfound-lost.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7295" # git grep '\<7295\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool
OSDS="0 1 2"
OSD_ARGS=

# Crimson OSDs $OSDS and a pool of type $2 with one PG
function setup_cluster() {
    local dir=$1
    local type=$2

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        create_pool $POOL 1 1 erasure ecprofile || return 1
        # for the appends of a part of a stripe
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
        ceph osd pool set $POOL min_size 2 || return 1
    else
        create_pool $POOL 1 1 replicated || return 1
        ceph osd pool set $POOL size 3 || return 1
        # one OSD has to take the write that is lost
        ceph osd pool set $POOL min_size 1 || return 1
    fi
    ceph osd set noout || return 1
    wait_for_clean || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "an OSD crashed"
        return 1
    fi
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

function wait_for_pg_active() {
    local pgid=$1
    local i
    for ((i = 0; i < 60; i++)); do
        if timeout 60 ceph pg $pgid query 2>/dev/null | jq -e '.state | test("active")' >/dev/null; then
            return 0
        fi
        sleep 1
    done
    echo "$pgid did not become active"
    return 1
}

# Does list_unfound of the PG list $2? It also fails when the PG reports no
# unfound objects.
function lists_unfound() {
    local pgid=$1
    local oid=$2
    timeout 60 ceph pg $pgid list_unfound 2>/dev/null |
        jq -e --arg oid $oid \
           '([.. | objects | .num_unfound? | numbers] | first) as $n
            | $n > 0 and ([.. | objects | .oid? | strings] | index($oid) != null)' \
           >/dev/null
}

function wait_for_unfound() {
    local pgid=$1
    local oid=$2
    local i
    for ((i = 0; i < 120; i++)); do
        lists_unfound $pgid $oid &&
            timeout 60 ceph pg $pgid query 2>/dev/null |
                jq -e '.state | test("recovery_unfound|backfill_unfound")' >/dev/null &&
            return 0
        sleep 1
    done
    timeout 60 ceph pg $pgid list_unfound
    timeout 60 ceph pg ls-by-pool $POOL
    echo "$oid did not become unfound"
    return 1
}

PARTS=40

# delete_with_writers <dir> <pgid> <object>
#
# Delete the unfound objects while clients append to one of them. Some have
# been waiting for it, the others come while it is deleted. All of them have
# to be done one after the other, on the object as the one before left it.
function delete_with_writers() {
    local dir=$1
    local pgid=$2
    local oid=$3
    local n pid
    local -a writers=()
    for n in $(seq 1 $PARTS); do
        dd if=/dev/urandom of=$dir/part.$n bs=4096 count=1 2>/dev/null
    done
    for n in $(seq 1 10); do
        timeout 300 rados -p $POOL append $oid $dir/part.$n &
        writers+=($!)
    done
    sleep 3
    for pid in ${writers[@]}; do
        if ! kill -0 $pid 2>/dev/null; then
            echo "a client could write to an unfound object"
            return 1
        fi
    done

    timeout 120 ceph pg $pgid mark_unfound_lost delete &
    local deleter=$!
    for n in $(seq 11 $PARTS); do
        timeout 300 rados -p $POOL append $oid $dir/part.$n &
        writers+=($!)
        sleep 0.1
    done
    if ! wait $deleter; then
        echo "mark_unfound_lost delete failed"
        return 1
    fi
    for pid in ${writers[@]}; do
        if ! wait $pid; then
            echo "a write to $oid failed"
            return 1
        fi
    done
}

# Is $2 what the writers of delete_with_writers have appended, each part once?
# They were not started one after the other, so any order is right.
function has_all_parts() {
    local dir=$1
    local oid=$2
    rm -rf $dir/parts
    mkdir $dir/parts || return 1
    timeout 120 rados -p $POOL get $oid $dir/parts.out || return 1
    split -a 4 -b 4096 $dir/parts.out $dir/parts/ || return 1
    local want=$(cat $dir/part.[0-9]* | wc -c)
    local have=$(cat $dir/parts.out | wc -c)
    if [ $want != $have ]; then
        echo "WRONG $oid: $have bytes, not $want: writes were lost"
        return 1
    fi
    want=$(md5sum $dir/part.[0-9]* | cut -d' ' -f1 | sort)
    have=$(md5sum $dir/parts/* | cut -d' ' -f1 | sort)
    if [ "$want" != "$have" ]; then
        echo "WRONG $oid: not the data of the writes"
        return 1
    fi
}

# $2 is the pool type, $3 what 'revert' answers
function mark_unfound_lost_test() {
    local dir=$1
    local type=$2
    local revert_error=$3

    setup_cluster $dir $type || return 1
    local pgid=$(ceph osd map $POOL lost1 -f json | jq -r .pgid)
    # on an EC pool acting is in shard order: the primary is shard 0
    local acting=($(ceph osd map $POOL lost1 -f json | jq -r '.acting[]'))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]}
    echo "pg $pgid: primary osd.$p, then osd.$s1 and osd.$s2"
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/new bs=1024 count=32 2>/dev/null
    local oid
    for oid in lost1 lost3 kept1; do
        timeout 120 rados -p $POOL put $oid $dir/data || return 1
    done

    # Write lost1 and lost3 again, and lost2 for the first time, so that too
    # few shards are left. EC: the primary and s1 take the writes, then s1 is
    # gone. Replicated: s1 alone takes them.
    stop_osd $dir $s2 || return 1
    if [ $type = replicated ]; then
        stop_osd $dir $p || return 1
    fi
    for oid in lost1 lost2 lost3; do
        timeout 120 rados -p $POOL put $oid $dir/new || return 1
    done
    if [ $type = replicated ]; then
        # The others know what they miss only if they get the log of s1. Do
        # not let them recover then: no backfills, no recovery reservation.
        start_osd $p --osd-max-backfills=0 || return 1
        start_osd $s2 --osd-max-backfills=0 || return 1
        wait_for_pg_active $pgid || return 1
        sleep 5
        stop_osd $dir $s1 || return 1
        stop_osd $dir $p || return 1
        stop_osd $dir $s2 || return 1
        ceph osd lost $s1 --yes-i-really-mean-it || return 1
        start_osd $p || return 1
        start_osd $s2 || return 1
    else
        stop_osd $dir $s1 || return 1
        # see ec-unfound-object.sh
        ceph osd lost $s1 --yes-i-really-mean-it || return 1
        start_osd $s2 || return 1
    fi
    wait_for_pg_active $pgid || return 1
    for oid in lost1 lost2 lost3; do
        wait_for_unfound $pgid $oid || return 1
    done

    # this one waits for the object
    timeout 300 rados -p $POOL stat lost1 > $dir/stat.out 2>&1 &
    local waiter=$!
    sleep 3
    if ! kill -0 $waiter 2>/dev/null; then
        echo "a client could use an unfound object"
        cat $dir/stat.out
        return 1
    fi

    timeout 60 ceph pg $pgid mark_unfound_lost revert > $dir/revert.out 2>&1
    local ret=$?
    cat $dir/revert.out
    if [ $ret = 0 ] || ! grep -q "$revert_error" $dir/revert.out; then
        echo "revert: exit code $ret, or not the message '$revert_error'"
        return 1
    fi
    lists_unfound $pgid lost1 || return 1

    delete_with_writers $dir $pgid lost3 || return 1
    wait $waiter
    ret=$?
    cat $dir/stat.out
    if ! grep -q 'No such file' $dir/stat.out; then
        echo "the client that waited got exit code $ret, not ENOENT"
        return 1
    fi
    is_gone lost1 || return 1
    is_gone lost2 || return 1
    has_all_parts $dir lost3 || return 1
    timeout 60 rados -p $POOL get kept1 $dir/kept1.out || return 1
    cmp $dir/data $dir/kept1.out || return 1
    timeout 60 ceph pg $pgid list_unfound | jq -e '.num_unfound == 0' || return 1
    # new objects of the same name
    timeout 120 rados -p $POOL put lost2 $dir/data || return 1

    # s1 still has the objects
    start_osd $s1 || return 1
    wait_for_clean || return 1
    is_gone lost1 || return 1
    has_all_parts $dir lost3 || return 1
    # with each OSD down in turn, so that every shard has to be right
    for id in $p $s1 $s2; do
        stop_osd $dir $id || return 1
        wait_for_pg_active $pgid || return 1
        is_gone lost1 || return 1
        has_all_parts $dir lost3 || return 1
        for oid in kept1 lost2; do
            timeout 120 rados -p $POOL get $oid $dir/$oid.out || return 1
            cmp $dir/data $dir/$oid.out || return 1
        done
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || return 1

    timeout 60 ceph pg $pgid mark_unfound_lost delete 2>&1 |
        grep 'no unfound objects' || return 1

    kill_daemons $dir TERM osd || return 1
    for id in $OSDS; do
        store_op $dir $id --op list > $dir/list.$id || return 1
        grep -q '"oid":"kept1"' $dir/list.$id || return 1
        if grep '"oid":"lost1"' $dir/list.$id; then
            echo "osd.$id still has the lost object"
            return 1
        fi
    done
}

function TEST_mark_unfound_lost_erasure() {
    mark_unfound_lost_test $1 erasure "mode must be 'delete' for ec pool"
}

function TEST_mark_unfound_lost_replicated() {
    mark_unfound_lost_test $1 replicated "not supported by crimson-osd"
}

# A clone and its head are both unfound. Each OSD that is left has to delete
# both. The primary has room for more recoveries than its own deletes need, and
# must not send the delete of a clone before it has done its own: that recovery
# would never end.
function TEST_mark_unfound_lost_clone_and_head() {
    local dir=$1

    local OSD_ARGS="--osd-recovery-max-single-start=10"
    setup_cluster $dir erasure || return 1
    local pgid=$(ceph osd map $POOL lost -f json | jq -r .pgid)
    local -a acting=($(get_osds $POOL lost))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]}
    echo "pg $pgid: primary osd.$p, then osd.$s1 and osd.$s2"
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/new bs=1024 count=32 2>/dev/null
    local oid
    for oid in lost lost_too kept; do
        timeout 120 rados -p $POOL put $oid $dir/data || return 1
    done
    timeout 120 rados -p $POOL mksnap snap || return 1

    # the primary and s1 make the clones, then s1 is gone
    stop_osd $dir $s2 || return 1
    for oid in lost lost_too; do
        timeout 120 rados -p $POOL put $oid $dir/new || return 1
    done
    stop_osd $dir $s1 || return 1
    # see ec-unfound-object.sh
    ceph osd lost $s1 --yes-i-really-mean-it || return 1
    start_osd $s2 || return 1
    wait_for_pg_active $pgid || return 1
    wait_for_unfound $pgid lost || return 1
    if ! timeout 60 ceph pg $pgid list_unfound | jq -e '.num_unfound == 4'; then
        timeout 60 ceph pg $pgid list_unfound
        echo "SETUP FAILED: not two clones and two heads"
        return 1
    fi

    timeout 120 ceph pg $pgid mark_unfound_lost delete || return 1
    local i missing
    for ((i = 0; i < 60; i++)); do
        missing=$(timeout 60 ceph pg $pgid list_unfound | jq .num_missing)
        [ "$missing" = 0 ] && break
        sleep 1
    done
    no_osd_crashed $dir || return 1
    if [ "$missing" != 0 ]; then
        echo "WRONG: the recovery of $missing deletes does not end"
        return 1
    fi

    start_osd $s1 || return 1
    wait_for_clean || return 1
    for oid in lost lost_too; do
        is_gone $oid || return 1
        timeout 60 rados -p $POOL -s snap get $oid $dir/out > $dir/get.out 2>&1
        if ! grep -q 'No such file' $dir/get.out; then
            cat $dir/get.out
            echo "WRONG $oid: it is there at the snapshot, or the read hangs"
            return 1
        fi
        # a new object of the same name
        timeout 120 rados -p $POOL put $oid $dir/data || return 1
        timeout 120 rados -p $POOL get $oid $dir/out || return 1
        cmp $dir/data $dir/out || return 1
    done
    timeout 120 rados -p $POOL -s snap get kept $dir/out || return 1
    cmp $dir/data $dir/out || return 1
    no_osd_crashed $dir || return 1
}

# fail_shards <object> <shard>...: reads of these shards fail from now on
function fail_shards() {
    local name=$1
    shift
    local -a acting=($(get_osds $POOL $name))
    local shard
    for shard in "$@"; do
        local out
        out=$(CEPH_ARGS='' timeout 60 ceph --admin-daemon \
            $(get_asok_path osd.${acting[$shard]}) \
            injectdataerr $POOL $name $shard)
        if [ "$out" != ok ]; then
            echo "injectdataerr for shard $shard of $name: '$out'"
            return 1
        fi
    done
}

# A shard moves to another OSD, and the backfill cannot read one of the
# objects from enough shards. This is only found out then, so the PG does not
# do log recovery first. The backfill stops there, and has to go on once the
# object has been deleted.
function TEST_mark_unfound_lost_in_backfill() {
    local dir=$1

    local OSDS="0 1 2 3"
    # BlueStore gets a copy of the configuration when the OSD starts. The PG log
    # is short, so that it does not go back to the first write: the new OSD
    # would only need log recovery then.
    local OSD_ARGS="--$STORE-debug-inject-read-err=true"
    OSD_ARGS+=" --osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"
    setup_cluster $dir erasure || return 1
    local pgid=$(ceph osd map $POOL lost1 -f json | jq -r .pgid)
    local -a acting=($(get_osds $POOL lost1))
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    local oid
    for oid in lost1 kept1 kept2 kept3 kept4; do
        timeout 120 rados -p $POOL put $oid $dir/data || return 1
    done

    fail_shards lost1 1 2 || return 1
    echo "acting ${acting[*]}: moving shard 2 away from osd.${acting[2]}"
    ceph osd out ${acting[2]} || return 1
    wait_for_unfound $pgid lost1 || return 1
    if ! timeout 60 ceph pg $pgid query | jq -e '.state | test("backfill_unfound")' >/dev/null; then
        echo "it was not the backfill that stopped: this test says nothing"
        return 1
    fi

    delete_with_writers $dir $pgid lost1 || return 1
    has_all_parts $dir lost1 || return 1
    wait_for_clean || return 1
    # the shard has moved
    acting=($(get_osds $POOL lost1))
    echo "now acting ${acting[*]}"
    for id in ${acting[@]}; do
        stop_osd $dir $id || return 1
        wait_for_pg_active $pgid || return 1
        has_all_parts $dir lost1 || return 1
        for oid in kept1 kept2 kept3 kept4; do
            timeout 120 rados -p $POOL get $oid $dir/$oid.out || return 1
            cmp $dir/data $dir/$oid.out || return 1
        done
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || return 1
}

# A clone is unfound, but its head is not. After 'mark_unfound_lost delete' the
# clone is still in the snapset of the head, and no OSD misses it. The head
# must not be copied from it then, when a repair pushes the head to an OSD. That
# is only tried while the object context of the clone is in the cache of the
# primary: a client that reads the snapshot is enough.
function TEST_mark_unfound_lost_clone_is_no_source() {
    local dir=$1

    local OSD_ARGS="--$STORE-debug-inject-read-err=true"
    setup_cluster $dir replicated || return 1
    local pgid=$(ceph osd map $POOL obj -f json | jq -r .pgid)
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]}
    echo "pg $pgid: primary osd.$p, then osd.$s1 and osd.$s2"
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/4k bs=1024 count=4 2>/dev/null

    # s2 does not know the object at all, and s1 alone makes the clone
    stop_osd $dir $s2 || return 1
    timeout 120 rados -p $POOL put obj $dir/data || return 1
    timeout 120 rados -p $POOL mksnap snap || return 1
    stop_osd $dir $p || return 1
    timeout 120 rados -p $POOL put obj $dir/4k --offset 16384 || return 1
    dd if=$dir/4k of=$dir/data bs=4096 seek=4 conv=notrunc 2>/dev/null

    # The primary may not recover anything by itself. It gets the head from s1
    # because a client needs it, but not the clone.
    start_osd $p --osd-max-backfills=0 || return 1
    wait_for_pg_active $pgid || return 1
    timeout 120 rados -p $POOL get obj $dir/out || return 1
    if ! cmp $dir/data $dir/out; then
        echo "WRONG obj: not what was written"
        return 1
    fi
    stop_osd $dir $s1 || return 1
    stop_osd $dir $p || return 1
    # s2 has nothing, but mark_unfound_lost would want to ask it first
    ceph osd lost $s1 --yes-i-really-mean-it || return 1
    ceph osd lost $s2 --yes-i-really-mean-it || return 1
    start_osd $p || return 1
    wait_for_pg_active $pgid || return 1
    wait_for_unfound $pgid obj || return 1
    if ! timeout 60 ceph pg $pgid list_unfound | jq -e '.num_unfound == 1'; then
        timeout 60 ceph pg $pgid list_unfound
        echo "SETUP FAILED: not the clone alone is unfound"
        return 1
    fi

    timeout 120 ceph pg $pgid mark_unfound_lost delete || return 1
    local i missing
    for ((i = 0; i < 60; i++)); do
        missing=$(timeout 60 ceph pg $pgid list_unfound | jq .num_missing)
        [ "$missing" = 0 ] && break
        sleep 1
    done
    if [ "$missing" != 0 ]; then
        echo "WRONG: the recovery of $missing deletes does not end"
        return 1
    fi
    start_osd $s2 || return 1
    start_osd $s1 || return 1
    wait_for_clean || return 1

    # a new interval would empty the cache, so there may be none from here on
    timeout 120 rados -p $POOL -s snap get obj $dir/out > $dir/get.out 2>&1
    if ! grep -q 'No such file' $dir/get.out; then
        cat $dir/get.out
        echo "WRONG obj: it is there at the snapshot, or the read hangs"
        return 1
    fi
    # the repair finds that s2 cannot read the head
    local out
    out=$(CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$s2) \
        injectdataerr $POOL obj)
    if [ "$out" != ok ]; then
        echo "SETUP FAILED: injectdataerr for obj: '$out'"
        return 1
    fi
    local pid=$(cat $dir/osd.$s2.pid)
    local log=$dir/osd.$p.log
    local first=$(($(wc -l < $log) + 1))
    ceph pg repair $pgid || return 1
    for ((i = 0; i < 120; i++)); do
        if ! kill -0 $pid 2>/dev/null; then
            tail -n 30 $dir/osd.$s2.log
            echo "WRONG: osd.$s2 has aborted when the head came"
            return 1
        fi
        tail -n +$first $log | grep -q '::on_global_recover: .*:obj:head' && break
        sleep 1
    done
    if [ $i = 120 ]; then
        echo "SETUP FAILED: the repair has not pushed the head"
        return 1
    fi
    if ! tail -n +$first $log | grep 'calc_head_subsets .* candidate prev .* overlap \['; then
        echo "SETUP FAILED: nobody looked at the clone for the recovery of the head"
        return 1
    fi

    wait_for_clean || return 1
    # with each OSD down in turn, so that every copy has to be right
    for id in $p $s1 $s2; do
        stop_osd $dir $id || return 1
        wait_for_pg_active $pgid || return 1
        timeout 120 rados -p $POOL get obj $dir/out || return 1
        if ! cmp $dir/data $dir/out; then
            echo "WRONG obj: not what was written, without osd.$id"
            return 1
        fi
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || return 1
}

# deletes_at_once <log> <first line>: how many objects are being deleted at
# the same time by the recovery, at most
function deletes_at_once() {
    tail -n +$2 $1 |
        sed -nE -e "s/.*::recover_delete: (.*), [0-9]+'[0-9]+$/begin \1/p" \
                -e 's/.*::on_global_recover: ([^ ]*).*/end \1/p' |
        awk '
        $1 == "begin" && !($2 in running) { running[$2]; if (++n > max) max = n }
        $1 == "end" && ($2 in running) { delete running[$2]; --n }
        END { print max + 0 }'
}

# Backfill has stopped at many objects that cannot be read. When they are given
# up, it deletes all of them. That has to be done a few at a time, as with the
# objects that it copies.
function TEST_mark_unfound_lost_many_in_backfill() {
    local dir=$1
    local OBJECTS=40

    local OSDS="0 1 2 3"
    # see TEST_mark_unfound_lost_in_backfill
    local OSD_ARGS="--$STORE-debug-inject-read-err=true"
    OSD_ARGS+=" --osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"
    setup_cluster $dir erasure || return 1
    local pgid=$(ceph osd map $POOL lost1 -f json | jq -r .pgid)
    local -a acting=($(get_osds $POOL lost1))
    dd if=/dev/urandom of=$dir/data bs=1024 count=16 2>/dev/null
    local i
    for ((i = 1; i <= OBJECTS; i++)); do
        timeout 120 rados -p $POOL put lost$i $dir/data || return 1
    done
    timeout 120 rados -p $POOL put kept $dir/data || return 1
    for ((i = 1; i <= OBJECTS; i++)); do
        fail_shards lost$i 1 2 || return 1
    done

    # there is no limit yet, so backfill comes to all of the objects
    echo "acting ${acting[*]}: moving shard 2 away from osd.${acting[2]}"
    ceph osd out ${acting[2]} || return 1
    wait_for_unfound $pgid lost1 || return 1
    local unfound
    for ((i = 0; i < 60; i++)); do
        unfound=$(timeout 60 ceph pg $pgid list_unfound | jq .num_unfound)
        [ "$unfound" = $OBJECTS ] && break
        sleep 1
    done
    if [ "$unfound" != $OBJECTS ] ||
           ! timeout 60 ceph pg $pgid query |
               jq -e '.state | test("backfill_unfound")' >/dev/null; then
        echo "SETUP FAILED: backfill has stopped at $unfound objects, not $OBJECTS"
        return 1
    fi

    ceph config set osd crimson_osd_scheduler_concurrency 3 || return 1
    for ((i = 0; i < 30; i++)); do
        [ "$(CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${acting[0]}) \
                config get crimson_osd_scheduler_concurrency |
                jq -r .crimson_osd_scheduler_concurrency)" = 3 ] && break
        sleep 1
    done
    if [ $i = 30 ]; then
        echo "SETUP FAILED: osd.${acting[0]} still has no limit"
        return 1
    fi
    local log=$dir/osd.${acting[0]}.log
    local first=$(($(wc -l < $log) + 1))
    timeout 300 ceph pg $pgid mark_unfound_lost delete || return 1
    wait_for_clean || return 1

    local n=$(deletes_at_once $log $first)
    echo "at most $n of $OBJECTS objects were deleted at once"
    if [ $n = 0 ]; then
        echo "SETUP FAILED: the recovery has deleted nothing"
        return 1
    fi
    # Two slots are for the recovery, and one object is deleted without. The
    # rest is for what the log shows late.
    if [ $n -gt 8 ]; then
        echo "WRONG: $n objects were deleted at once, with a limit of 3 operations"
        return 1
    fi
    for ((i = 1; i <= OBJECTS; i++)); do
        is_gone lost$i || return 1
    done
    timeout 120 rados -p $POOL get kept $dir/out || return 1
    cmp $dir/data $dir/out || return 1
    no_osd_crashed $dir || return 1
}

# Only a clone is lost, and its head is not. Once the clone has been deleted, a
# rollback to its snapshot has nothing to copy: it removes the object, as if
# that had not been there when the snapshot was taken.
function TEST_rollback_to_lost_clone() {
    local dir=$1

    setup_cluster $dir erasure || return 1
    local pgid=$(ceph osd map $POOL lost -f json | jq -r .pgid)
    local -a acting=($(get_osds $POOL lost))
    local p=${acting[0]} s1=${acting[1]} s2=${acting[2]}
    echo "pg $pgid: primary osd.$p, then osd.$s1 and osd.$s2"
    local id
    for id in $OSDS; do
        save_cmdline $dir $id || return 1
    done
    local name
    for name in old new newer; do
        dd if=/dev/urandom of=$dir/$name bs=1024 count=64 2>/dev/null
    done
    timeout 120 rados -p $POOL put lost $dir/old || return 1
    timeout 120 rados -p $POOL mksnap snap || return 1

    # The primary and s1 make the clone. s2 gets the head when it is written to
    # again, and no clone, as the recovery is on hold. Then s1 is gone.
    stop_osd $dir $s2 || return 1
    timeout 120 rados -p $POOL put lost $dir/new || return 1
    ceph osd set norecover || return 1
    start_osd $s2 || return 1
    wait_for_pg_active $pgid || return 1
    timeout 120 rados -p $POOL put lost $dir/newer || return 1
    stop_osd $dir $s1 || return 1
    # see ec-unfound-object.sh
    ceph osd lost $s1 --yes-i-really-mean-it || return 1
    ceph osd unset norecover || return 1
    wait_for_unfound $pgid lost || return 1
    timeout 60 ceph pg $pgid list_unfound > $dir/unfound
    if ! jq -e '.num_unfound == 1' $dir/unfound ||
            ! timeout 60 rados -p $POOL get lost $dir/out ||
            ! cmp $dir/newer $dir/out; then
        cat $dir/unfound
        echo "SETUP FAILED: it is not just the clone that is unfound"
        return 1
    fi

    timeout 120 ceph pg $pgid mark_unfound_lost delete || return 1
    if ! timeout 60 rados -p $POOL get lost $dir/out ||
            ! cmp $dir/newer $dir/out; then
        echo "WRONG: the head is not there any more"
        return 1
    fi
    local result=0
    if ! timeout 60 rados -p $POOL rollback lost snap; then
        echo "WRONG: the rollback fails"
        result=1
    fi
    no_osd_crashed $dir || return 1
    is_gone lost || result=1

    start_osd $s1 || return 1
    wait_for_clean || return 1
    is_gone lost || result=1
    # a new object of the same name
    timeout 120 rados -p $POOL put lost $dir/new || return 1
    timeout 120 rados -p $POOL get lost $dir/out || return 1
    cmp $dir/new $dir/out || result=1
    no_osd_crashed $dir || result=1
    return $result
}

main mark-unfound-lost "$@"
