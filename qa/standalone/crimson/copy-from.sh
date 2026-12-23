#!/usr/bin/env bash
# The op copy_from on crimson OSDs: the primary of the target reads the source
# from the primary of the source, in chunks, and writes a source of more than
# one chunk to a temp object first. `rados cp` sends one copy_from.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/copy-from.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7226" # git grep '\<7226\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

OSDS="0 1 2"
OSD_ARGS=
# osd_copyfrom_max_chunk. A stripe of the EC pool is 8 KiB.
CHUNK=65536
PG_NUM=1

# The pools rep and ec, and the replicated pool other. With $PG_NUM 1, all
# objects of a pool are in one PG.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # The options for injectdataerr must be there when the OSD starts.
        run_store_osd $dir $id --debug-osd=20 \
            --osd-copyfrom-max-chunk=$CHUNK \
            --bluestore-debug-inject-read-err=true \
            --seastore-debug-inject-read-err=true $OSD_ARGS || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=4K \
        crush-failure-domain=osd || return 1
    create_pool ec $PG_NUM $PG_NUM erasure ecprofile || return 1
    ceph osd pool set ec allow_ec_overwrites true || return 1
    create_pool rep $PG_NUM $PG_NUM || return 1
    create_pool other 1 1 || return 1
    wait_for_clean || return 1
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

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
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

# copy <pool> <object> <target pool> <target object> [<option of rados>...]
function copy() {
    local pool=$1
    local oid=$2
    local target_pool=$3
    local target=$4
    shift 4
    timeout 300 rados -p $pool --target-pool $target_pool "$@" cp $oid $target
}

# copy_fails <dir> <error> <arguments of copy>...: it fails with that error
function copy_fails() {
    local dir=$1
    local error=$2
    shift 2
    copy "$@" 2> $dir/err
    local rc=$?
    cat $dir/err
    if [ $rc = 124 ]; then
        echo "WRONG copy $*: no reply"
        return 1
    elif [ $rc = 0 ]; then
        echo "WRONG copy $*: it did not fail"
        return 1
    elif ! grep -q "($error) " $dir/err; then
        echo "WRONG copy $*: the error is not $error"
        return 1
    fi
}

function is_absent() {
    local pool=$1
    local oid=$2
    if timeout 60 rados -p $pool stat $oid; then
        echo "WRONG $pool/$oid exists"
        return 1
    fi
}

function list_store() {
    local dir=$1
    local id=$2
    store_op $dir $id --op list > $dir/list.$id 2>&1 || return 1
    if ! grep -q '"oid"' $dir/list.$id; then
        echo "osd.$id: nothing listed"
        return 1
    fi
}

# Kills the OSDs. A new interval or a restart would remove the temp objects.
function no_temp_objects() {
    local dir=$1
    # the removal of the last one goes on after the reply
    sleep 5
    kill_daemons $dir KILL osd || return 1
    local result=0
    local id
    for id in $OSDS; do
        list_store $dir $id || return 1
        if grep temp_copyfrom $dir/list.$id; then
            echo "WRONG osd.$id: a temp object is left"
            result=1
        fi
    done
    return $result
}

function scrub_is_clean() {
    local pool pgid
    local result=0
    for pool in "$@"; do
        for pgid in $(ceph pg ls-by-pool $pool -f json | jq -r '.pg_stats[].pgid'); do
            pg_deep_scrub $pgid || return 1
        done
        if ceph pg ls-by-pool $pool | grep inconsistent; then
            echo "WRONG: pool $pool is inconsistent"
            result=1
        fi
    done
    return $result
}

# wait_for_more_than <number> <command>...: until it prints a larger number
function wait_for_more_than() {
    local before=$1
    shift
    local i
    for ((i = 0; i < 300; i++)); do
        [ $("$@") -gt $before ] && return 0
        sleep 0.2
    done
    echo "SETUP FAILED: $*: $("$@") after 60 seconds, not more than $before"
    return 1
}

# how many copies have started to read their source
function copies_started() {
    cat $1/osd.*.log | grep -c 'copy_from.* uv[0-9]* max_len [0-9]*'
}

# how many chunks of large copies the OSDs have written
function chunks_written() {
    cat $1/osd.*.log | grep -c 'copy_from.*: at [0-9]* of [0-9]*'
}

# Wait until a copy in the background has written some, but not all chunks.
function wait_for_chunks() {
    local dir=$1
    local before=$2
    local client=$3
    local i
    for ((i = 0; i < 600; i++)); do
        [ $(chunks_written $dir) -gt $((before + 2)) ] && break
        sleep 0.1
    done
    if [ $i = 600 ] || ! kill -0 $client; then
        echo "SETUP FAILED: the copy is not running"
        return 1
    fi
}

# To let a copy take as long as needed, stop the OSD with its source: put
# other/src on osd.3, and the PGs of rep and ec on the other OSDs. The caller
# sets OSDS to "0 1 2 3" and PG_NUM to 1.
function setup_source_on_osd_3() {
    local dir=$1

    setup_cluster $dir || return 1
    ceph balancer off || return 1
    ceph osd pool set other size 2 || return 1
    ceph osd pg-upmap $(get_pg other src) 3 0 || return 1
    local pool
    for pool in rep ec; do
        ceph osd pg-upmap $(get_pg $pool target) 0 1 2 || return 1
    done
    sleep 2
    wait_for_clean || return 1
    [ $(get_primary other src) = 3 ] || return 1
    for pool in rep ec; do
        [[ " $(echo $(get_osds $pool target)) " != *" 3 "* ]] || return 1
    done
}

# Stop osd.3 while a copy in the background reads its source there.
function stop_source_of_copy() {
    local dir=$1
    local before=$2
    local client=$3
    wait_for_chunks $dir $before $client || return 1
    kill -STOP $(cat $dir/osd.3.pid) || return 1
    # a copy that has read all of its source ends now
    sleep 2
    if ! kill -0 $client; then
        echo "SETUP FAILED: the copy has ended"
        return 1
    fi
}

# The names of the objects say how many chunks they have.
function make_sources() {
    local dir=$1
    local pool=$2
    # not whole stripes, and one of exactly one chunk
    make_file $dir/small 5
    make_file $dir/one $((CHUNK / 1024))
    make_file $dir/many 1021
    > $dir/empty
    local oid
    for oid in small one many empty; do
        timeout 60 rados -p $pool put $oid $dir/$oid || return 1
        timeout 60 rados -p $pool setxattr $oid name $oid || return 1
    done
}

function check_copy() {
    local dir=$1
    local oid=$2
    local pool=$3
    local target=$4
    same_data $dir/$oid $pool $target || return 1
    local names=$(timeout 60 rados -p $pool listxattr $target | tr '\n' ' ')
    if [ "$names" != "name " ]; then
        echo "WRONG $pool/$target: its xattrs are $names"
        return 1
    fi
    local value=$(timeout 60 rados -p $pool getxattr $target name)
    if [ "$value" != $oid ]; then
        echo "WRONG $pool/$target: the xattr is '$value'"
        return 1
    fi
}

# "<pool>/<object> mtime <mtime>, size <size>"
function mtime_and_size() {
    timeout 60 rados -p $1 stat $2 | sed 's/.* mtime //'
}

function copies() {
    local dir=$1
    local pool=$2
    local result=0
    local oid target

    make_sources $dir $pool || return 1
    timeout 60 rados -p $pool put existing $dir/many || return 1
    timeout 60 rados -p $pool setxattr existing old value || return 1
    # so that the mtimes differ if the copy gets a new one
    sleep 2
    for oid in small one many empty; do
        if ! copy $pool $oid $pool $oid.copy; then
            echo "WRONG $pool/$oid: the copy failed"
            result=1
            continue
        fi
        check_copy $dir $oid $pool $oid.copy || result=1
        if [ "$(mtime_and_size $pool $oid)" != "$(mtime_and_size $pool $oid.copy)" ]; then
            echo "WRONG $pool/$oid.copy: not the mtime and size of the source"
            result=1
        fi
        # what the target had before must go
        copy $pool $oid $pool existing || result=1
        check_copy $dir $oid $pool existing || result=1
        # from another pool, which can have its primary on another OSD
        copy $pool $oid other $oid.$pool || result=1
        check_copy $dir $oid other $oid.$pool || result=1
        copy other $oid.$pool $pool $oid.back || result=1
        check_copy $dir $oid $pool $oid.back || result=1
        # the target takes other writes
        cat $dir/$oid $dir/small > $dir/appended
        timeout 60 rados -p $pool append $oid.back $dir/small || result=1
        same_data $dir/appended $pool $oid.back || result=1
    done

    copy_fails $dir 2 $pool nothing $pool nothing.copy || result=1
    is_absent $pool nothing.copy || result=1
    copy_fails $dir 22 $pool many $pool many || result=1
    same_data $dir/many $pool many || result=1

    ceph tell osd.\* config set osd_debug_inject_copyfrom_error true || return 1
    for oid in small many; do
        copy_fails $dir 5 $pool $oid $pool $oid.failed || result=1
        is_absent $pool $oid.failed || result=1
        copy_fails $dir 5 $pool $oid $pool existing || result=1
        check_copy $dir empty $pool existing || result=1
    done
    ceph tell osd.\* config set osd_debug_inject_copyfrom_error false || return 1
    return $result
}

function TEST_copies() {
    local dir=$1

    setup_cluster $dir || return 1
    local result=0
    copies $dir rep || result=1
    copies $dir ec || result=1
    scrub_is_clean rep ec other || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

function omap_of() {
    timeout 60 rados -p $1 getomapheader $2 | tail -n +2
    timeout 60 rados -p $1 listomapvals $2
}

# More than one chunk of omap, and a pool that cannot take it
function TEST_copy_omap() {
    local dir=$1

    setup_cluster $dir || return 1
    make_sources $dir rep || return 1
    timeout 60 rados -p rep setomapheader many header || return 1
    # SeaStore has a limit of 16 KB for a value
    make_file $dir/value 12
    local i
    for i in $(seq 1 14); do
        timeout 60 rados -p rep setomapval many key$i --input-file $dir/value || return 1
    done
    timeout 60 rados -p rep put target $dir/small || return 1
    timeout 60 rados -p rep setomapval target other value || return 1

    local result=0
    omap_of rep many > $dir/omap
    grep -q key14 $dir/omap || return 1
    copy rep many rep target || result=1
    check_copy $dir many rep target || result=1
    omap_of rep target > $dir/omap.copy
    if ! cmp $dir/omap $dir/omap.copy; then
        echo "WRONG rep/target: not the omap of the source"
        result=1
    fi
    # a source without omap
    copy rep small rep target || result=1
    if [ -n "$(timeout 60 rados -p rep listomapkeys target)" ]; then
        echo "WRONG rep/target: it still has omap"
        result=1
    fi
    copy_fails $dir 95 rep many ec many || result=1
    is_absent ec many || result=1
    scrub_is_clean rep || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# A copy makes a clone of the target if there is a new snapshot. The source
# can be the target at a snapshot.
function TEST_copy_and_snapshots() {
    local dir=$1

    setup_cluster $dir || return 1
    make_file $dir/old 1021
    make_file $dir/new 300
    local result=0
    local pool
    for pool in rep ec; do
        timeout 60 rados -p $pool put obj $dir/old || return 1
        timeout 60 rados -p $pool put new $dir/new || return 1
        timeout 60 rados -p $pool mksnap snap1 || return 1
        # the object is still what it was at the snapshot
        copy $pool obj $pool obj -s snap1 || result=1
        same_data $dir/old $pool obj || result=1
        copy $pool new $pool obj || result=1
        same_data $dir/new $pool obj || result=1
        same_data $dir/old $pool obj snap1 || result=1
        # now there is a clone
        copy $pool obj $pool obj -s snap1 || result=1
        same_data $dir/old $pool obj || result=1
        copy $pool obj $pool obj.snap1 -s snap1 || result=1
        same_data $dir/old $pool obj.snap1 || result=1
        # the source did not exist at the snapshot
        timeout 60 rados -p $pool put later $dir/new || return 1
        copy_fails $dir 2 $pool later $pool later -s snap1 || result=1
        same_data $dir/new $pool later || result=1
        # a request deletes the object and makes a new one
        timeout 60 rados -p $pool mksnap snap2 || return 1
        request $pool new delete writefull:100 || result=1
        changed_data $dir/new writefull:100 > $dir/expected || return 1
        same_data $dir/expected $pool new || result=1
        same_data $dir/new $pool new snap1 || result=1
        same_data $dir/new $pool new snap2 || result=1
    done
    scrub_is_clean rep ec || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# how often the PG of $2/target has trimmed the last of its removed snapshots
function trims_finished() {
    local dir=$1
    local pgid=$(get_pg $2 target)
    cat $dir/osd.*.log | grep "pg\[$pgid[s(]" |
        grep -c 'purged_snaps now .*, snap_trimq now \[\]'
}

# A snapshot is removed or made while the copy reads its source. Nothing would
# trim a clone for a snapshot that has gone, and a new one has the target as
# it was before the copy, also if the request then deletes it and makes a new
# one.
function TEST_copy_while_snapshots_change() {
    local dir=$1
    local OSDS="0 1 2 3"

    setup_source_on_osd_3 $dir || return 1
    make_file $dir/old 1021
    make_file $dir/target 300
    timeout 60 rados -p other put src $dir/old || return 1
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    head -c 100 /dev/zero | tr '\0' w > $dir/w100
    local result=0
    local pool change snap copied client clones before started i
    for pool in rep ec; do
        # replace comes before there are clones: with some, the delete leaves
        # a whiteout, which is still an object
        for change in rmsnap replace mksnap; do
            snap=snap1
            copied=$dir/old
            timeout 60 rados -p $pool put target $dir/target || return 1
            if [ $change = rmsnap ]; then
                timeout 60 rados -p $pool mksnap snap1 || return 1
            fi
            before=$(trims_finished $dir $pool)
            started=$(copies_started $dir)
            kill -STOP $(cat $dir/osd.3.pid) || return 1
            if [ $change = replace ]; then
                snap=snap2
                copied=$dir/w100
                request $pool target copy:src:other delete writefull:100 &
            else
                copy other src $pool target &
            fi
            client=$!
            wait_for_more_than $started copies_started $dir || return 1
            if [ $change = rmsnap ]; then
                timeout 60 rados -p $pool rmsnap snap1 || return 1
            else
                timeout 60 rados -p $pool mksnap $snap || return 1
            fi
            # when this is done, the PG has the new map
            timeout 60 rados -p $pool put third $dir/target || return 1
            if [ $change = rmsnap ]; then
                # there is no clone yet, so nothing removes one after this
                for ((i = 0; i < 60; i++)); do
                    [ $(trims_finished $dir $pool) -gt $before ] && break
                    sleep 1
                done
                if [ $i = 60 ]; then
                    echo "SETUP FAILED: $pool has not trimmed the snapshot"
                    result=1
                fi
            fi
            if ! kill -0 $client; then
                echo "SETUP FAILED: the copy did not wait for osd.3"
                result=1
            fi
            kill -CONT $(cat $dir/osd.3.pid) || return 1
            if ! wait $client; then
                echo "WRONG $pool: the copy failed"
                result=1
            fi
            same_data $copied $pool target || result=1
            clones=$(timeout 60 rados -p $pool listsnaps target | grep -c '^[0-9]')
            if [ $change != rmsnap ]; then
                same_data $dir/target $pool target $snap || result=1
            elif [ $clones != 0 ]; then
                echo "WRONG $pool/target: a clone for a snapshot that has gone"
                result=1
            fi
        done
    done
    scrub_is_clean rep ec || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# request <pool> <object> <op>...: all in one request, see
# src/test/crimson/test_copy_from.cc
function request() {
    timeout 300 ceph_test_crimson_copy_from "$@"
}

# request_fails <dir> <arguments of request>...: with EOPNOTSUPP
function request_fails() {
    local dir=$1
    shift
    if request "$@" 2> $dir/err; then
        echo "WRONG request $*: it did not fail"
        return 1
    elif ! grep '(95) ' $dir/err; then
        cat $dir/err
        echo "WRONG request $*: the error is not 95"
        return 1
    fi
}

# all kinds of changes of the data that librados can send
CHANGES="write:0:100 writesame:0:100 append:100 zero:0:100 truncate:100
    writefull:100 journal:100"

# What $file is after an op of request()
function changed_data() {
    local file=$1
    local op=$2
    local w100=$(printf 'w%.0s' {1..100})
    case $op in
        write:0:100|writesame:0:100) printf $w100; tail -c +101 $file ;;
        append:100|journal:100) cat $file; printf $w100 ;;
        zero:0:100) head -c 100 /dev/zero; tail -c +101 $file ;;
        truncate:100) head -c 100 $file ;;
        writefull:100) printf $w100 ;;
        *) return 1 ;;
    esac
}

# request_makes <dir> <file> <arguments of request>...: it works, and the last
# op makes of the data in $file what it should
function request_makes() {
    local dir=$1
    local file=$2
    shift 2
    local pool=$1
    local oid=$2
    local op=${!#}
    if ! request "$@"; then
        echo "WRONG request $*: it failed"
        return 1
    fi
    changed_data $file $op > $dir/expected || return 1
    if [ $op = journal:100 ]; then
        # how far it rounds the size up depends on the store
        local size=$(timeout 60 rados -p $pool stat $oid | sed 's/.*size //')
        truncate -s ">$size" $dir/expected || return 1
    fi
    same_data $dir/expected $pool $oid
}

# A request can change the target after the copy_from. On an EC pool it cannot
# if the source has more than one chunk: the change needs the rest of the
# stripe for the parity.
function TEST_copy_with_other_ops() {
    local dir=$1

    setup_cluster $dir || return 1
    make_file $dir/large 300
    local result=0
    local pool oid op
    for pool in rep ec; do
        make_sources $dir $pool || return 1
        for oid in small many; do
            for op in $CHANGES; do
                timeout 60 rados -p $pool put target $dir/one || return 1
                if [ $pool = ec ] && [ $oid = many ]; then
                    request_fails $dir $pool target copy:$oid $op || result=1
                    same_data $dir/one $pool target || result=1
                else
                    request_makes $dir $dir/$oid $pool target copy:$oid $op || result=1
                fi
            done
            # the change can come first, the copy replaces it
            request $pool target write:0:100 copy:$oid || result=1
            same_data $dir/$oid $pool target || result=1
            request $pool target copy:$oid delete || result=1
            is_absent $pool target || result=1
        done
        # after these the request has all the data of the target again
        for op in $CHANGES; do
            request_makes $dir $dir/small $pool target \
                copy:many copy:small $op || result=1
        done
        request_makes $dir $dir/empty $pool target \
            copy:many delete write:0:100 || result=1
        # one temp object only
        timeout 60 rados -p $pool put target $dir/one || return 1
        request_fails $dir $pool target copy:many copy:many || result=1
        same_data $dir/one $pool target || result=1
        # the op that fails is left out, and the rest is done
        timeout 60 rados -p $pool put large $dir/large || return 1
        request $pool target copy:many copy:large failok || result=1
        same_data $dir/many $pool target || result=1
        timeout 60 rados -p $pool put target $dir/one || return 1
        request $pool target copy:many write:0:100 failok || result=1
        if [ $pool = ec ]; then
            cp $dir/many $dir/expected || return 1
        else
            changed_data $dir/many write:0:100 > $dir/expected || return 1
        fi
        same_data $dir/expected $pool target || result=1
    done
    scrub_is_clean rep ec || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# After a rollback a request can change the target on an EC pool as little as
# after a large copy_from: the data is only in the clone.
function TEST_change_after_rollback() {
    local dir=$1

    setup_cluster $dir || return 1
    local result=0
    local pool op
    for pool in rep ec; do
        make_sources $dir $pool || return 1
        timeout 60 rados -p $pool put target $dir/one || return 1
        timeout 60 rados -p $pool mksnap snap1 || return 1
        for op in $CHANGES; do
            timeout 60 rados -p $pool put target $dir/small || return 1
            if [ $pool = ec ]; then
                request_fails $dir $pool target rollback:snap1 $op || result=1
                same_data $dir/small $pool target || result=1
            else
                request_makes $dir $dir/one $pool target rollback:snap1 $op || result=1
            fi
        done
        request $pool target write:0:100 rollback:snap1 || result=1
        same_data $dir/one $pool target || result=1
        timeout 60 rados -p $pool put target $dir/small || return 1
        request $pool target copy:many rollback:snap1 || result=1
        same_data $dir/one $pool target || result=1
        # after these there is nothing to read
        request_makes $dir $dir/empty $pool target \
            rollback:snap1 delete write:0:100 || result=1
        timeout 60 rados -p $pool put later $dir/one || return 1
        request_makes $dir $dir/empty $pool later \
            rollback:snap1 write:0:100 || result=1
        # the snapshot has the head itself, so there is no rollback
        timeout 60 rados -p $pool put later $dir/one || return 1
        timeout 60 rados -p $pool mksnap snap2 || return 1
        request_makes $dir $dir/one $pool later \
            rollback:snap2 write:0:100 || result=1
        same_data $dir/one $pool later snap2 || result=1
    done
    scrub_is_clean rep ec || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# how many writes to EC pools the OSDs have planned
function writes_planned() {
    cat $1/osd.*.log | grep -c 'get_write_plan plans='
}

# A request with a copy_from and a truncate comes while a write of the target
# is in flight. The target is a new object for the truncate, although the
# extent cache still has the size of the old one.
function TEST_copy_and_write_in_flight() {
    local dir=$1
    local OSD_ARGS="--osd_pool_default_read_lease_ratio=10"

    setup_cluster $dir || return 1
    make_sources $dir ec || return 1
    timeout 60 rados -p ec put target $dir/one || return 1
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    # the parity: the copy can read without it
    local -a acting=($(get_osds ec target))
    local stopped=$(cat $dir/osd.${acting[2]}.pid)
    if [ -z "$stopped" ] || [ $(get_primary ec target) != ${acting[0]} ]; then
        echo "SETUP FAILED: the primary does not have shard 0"
        return 1
    fi
    local before=$(writes_planned $dir)
    kill -STOP $stopped || return 1
    timeout 300 rados -p ec put target $dir/one &
    local first=$!
    wait_for_more_than $before writes_planned $dir || return 1
    request ec target copy:small truncate:100 &
    local second=$!
    if ! wait_for_more_than $((before + 1)) writes_planned $dir; then
        no_osd_crashed $dir
        return 1
    fi
    local result=0
    if [ $(writes_planned $dir) != $((before + 2)) ] ||
            ! kill -0 $first || ! kill -0 $second; then
        echo "SETUP FAILED: the request did not come while a write was in flight"
        result=1
    fi
    kill -CONT $stopped || return 1
    # its client would wait for ever
    no_osd_crashed $dir || return 1
    if ! wait $first || ! wait $second; then
        echo "WRONG: a request failed"
        result=1
    fi
    changed_data $dir/small truncate:100 > $dir/expected || return 1
    same_data $dir/expected ec target || result=1
    scrub_is_clean ec || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# fail_shards <pool> <object> <position in the acting set>...
function fail_shards() {
    local pool=$1
    local oid=$2
    shift 2
    local -a acting=($(get_osds $pool $oid))
    local shard out
    for shard in "$@"; do
        local -a which=($shard)
        [ $pool = ec ] || which=()
        out=$(CEPH_ARGS='' timeout 60 ceph --admin-daemon \
            $(get_asok_path osd.${acting[$shard]}) \
            injectdataerr $pool $oid ${which[@]})
        if [ "$out" != ok ]; then
            echo "SETUP FAILED: injectdataerr for $pool/$oid: '$out'"
            return 1
        fi
    done
}

function TEST_copy_unreadable_source() {
    local dir=$1

    setup_cluster $dir || return 1
    make_file $dir/old 1021
    make_file $dir/target 300
    local result=0
    local pool
    for pool in rep ec; do
        timeout 60 rados -p $pool put obj $dir/old || return 1
        timeout 60 rados -p other put $pool.target $dir/target || return 1
    done
    # every replica, so that a repair does not help
    fail_shards rep obj 0 1 2 || return 1
    fail_shards ec obj 0 1 || return 1
    for pool in rep ec; do
        copy_fails $dir 5 $pool obj other $pool.target || result=1
        same_data $dir/target other $pool.target || result=1
        copy_fails $dir 5 $pool obj $pool copy || result=1
        is_absent $pool copy || result=1
    done
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# The source goes, or changes, while the copy reads it. The copy must fail,
# and must not mix the two.
function TEST_copy_source_changes() {
    local dir=$1
    local OSDS="0 1 2 3"
    # many small chunks, so that most are still to be read when osd.3 stops
    local CHUNK=4096

    setup_source_on_osd_3 $dir || return 1
    make_file $dir/old 8192
    make_file $dir/other 8192
    make_file $dir/target 300
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local result=0
    local pool change error before client changer
    for pool in rep ec; do
        timeout 60 rados -p $pool put target $dir/target || return 1
        for change in rm put; do
            timeout 60 rados -p other put src $dir/old || return 1
            [ $change = rm ] && error=2 || error=34
            before=$(chunks_written $dir)
            copy_fails $dir $error other src $pool target &
            client=$!
            stop_source_of_copy $dir $before $client || return 1
            if [ $change = rm ]; then
                timeout 120 rados -p other rm src &
            else
                timeout 120 rados -p other put src $dir/other &
            fi
            changer=$!
            # Until its request waits for osd.3. Nothing shows when it does: the
            # stopped OSD logs nothing. It may come later too, as long as the
            # copy has chunks left to read.
            sleep 3
            kill -CONT $(cat $dir/osd.3.pid) || return 1
            wait $changer || return 1
            wait $client || result=1
            same_data $dir/target $pool target || result=1
        done
    done
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# readable <file> <pool> <object>: now, and not after what the others wait for
function readable() {
    local file=$1
    local pool=$2
    local oid=$3
    local out=$(mktemp)
    local result=0
    if ! timeout 30 rados -p $pool get $oid $out || ! cmp $file $out; then
        echo "WRONG: cannot read $pool/$oid while others wait"
        result=1
    fi
    rm -f $out
    return $result
}

# While a copy runs, the requests for its target wait. They must not hold up
# the other objects of the PG.
#
# This and the next two tests show that a client request for an object that is
# busy does not wait in a stage of the PG (client_request.cc). They pass without
# the change that lets any operation leave a stage before it waits for the next
# (crimson/common/operation.h). Only unittest-crimson-pipeline tests that.
function TEST_copy_and_other_objects() {
    local dir=$1
    local OSDS="0 1 2 3"

    setup_source_on_osd_3 $dir || return 1
    make_file $dir/old 1021
    make_file $dir/third 20
    timeout 60 rados -p other put src $dir/old || return 1
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local result=0
    local pool client waiting before
    for pool in rep ec; do
        timeout 60 rados -p $pool put target $dir/third || return 1
        timeout 60 rados -p $pool put third $dir/third || return 1
        before=$(copies_started $dir)
        kill -STOP $(cat $dir/osd.3.pid) || return 1
        copy other src $pool target &
        client=$!
        wait_for_more_than $before copies_started $dir || return 1
        before=$(requests_for_target $dir stat)
        timeout 300 rados -p $pool stat target &
        waiting=$!
        wait_for_more_than $before requests_for_target $dir stat || return 1
        readable $dir/third $pool third || result=1
        if ! kill -0 $client || ! kill -0 $waiting; then
            echo "SETUP FAILED: the copy and the stat did not wait for osd.3"
            result=1
        fi
        kill -CONT $(cat $dir/osd.3.pid) || return 1
        if ! wait $client; then
            echo "WRONG $pool: the copy failed"
            result=1
        fi
        if ! wait $waiting; then
            echo "WRONG $pool: the stat failed"
            result=1
        fi
        same_data $dir/old $pool target || result=1
    done
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# How many requests for target that begin with the op $2 have come to the PG.
# They wait there for the requests for target that came before them.
function requests_for_target() {
    cat $1/osd.*.log | grep -c "with_pg_process: .*:target:head \[$2.* start\$"
}

# The source and the target are in one PG. The copy must be able to read the
# source while another request waits for the target.
function TEST_copy_in_one_pg() {
    local dir=$1
    # the copy needs the read lease while an OSD is stopped
    local OSD_ARGS="--osd_pool_default_read_lease_ratio=10"

    setup_cluster $dir || return 1
    # 16 chunks
    make_file $dir/old 1021
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local result=0
    local pool stopped before client waiting
    for pool in rep ec; do
        timeout 60 rados -p $pool put src $dir/old || return 1
        # All OSDs of the PG write a chunk before the copy reads the next one.
        # So with one of them stopped, most of the source is still to be read
        # when the stat comes.
        stopped=$(cat $dir/osd.$(get_not_primary $pool target).pid) || return 1
        before=$(requests_for_target $dir copy-from)
        kill -STOP $stopped || return 1
        copy $pool src $pool target &
        client=$!
        wait_for_more_than $before requests_for_target $dir copy-from || return 1
        before=$(requests_for_target $dir stat)
        timeout 300 rados -p $pool stat target &
        waiting=$!
        wait_for_more_than $before requests_for_target $dir stat || return 1
        if ! kill -0 $client || ! kill -0 $waiting; then
            echo "SETUP FAILED: the stat did not come while the copy ran"
            result=1
        fi
        kill -CONT $stopped || return 1
        if ! wait $waiting; then
            echo "WRONG $pool: the stat failed"
            result=1
        fi
        if ! wait $client; then
            echo "WRONG $pool: the copy failed"
            result=1
        fi
        same_data $dir/old $pool target || result=1
    done
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# Two copies that each read the target of the other wait for each other for
# ever, on the classic OSD too. The other objects of the PG must not.
function TEST_copies_that_wait_for_each_other() {
    local dir=$1
    local CHUNK=4096

    setup_cluster $dir || return 1
    make_file $dir/old 8192
    make_file $dir/third 20
    local result=0
    local pool there back
    for pool in rep ec; do
        timeout 60 rados -p $pool put one $dir/old || return 1
        timeout 60 rados -p $pool put two $dir/old || return 1
        timeout 60 rados -p $pool put third $dir/third || return 1
        # not with copy(), to kill what we start
        timeout 300 rados -p $pool cp one two &
        there=$!
        timeout 300 rados -p $pool cp two one &
        back=$!
        sleep 10
        if ! kill -0 $there || ! kill -0 $back; then
            echo "SETUP FAILED: the copies do not wait for each other"
            result=1
        fi
        readable $dir/third $pool third || result=1
        kill $there $back
        wait $there $back
    done
    # the copies still wait: do not look for temp objects
    no_osd_crashed $dir || result=1
    return $result
}

# The client sends the copy again after a restart. What the first try has
# written must go.
function osd_restart_test() {
    local dir=$1
    local pool=$2
    local OSDS="0 1 2 3"
    local CHUNK=4096

    setup_source_on_osd_3 $dir || return 1
    save_command_lines $dir
    make_file $dir/old 8192
    timeout 60 rados -p other put src $dir/old || return 1
    copy other src $pool target &
    local client=$!
    stop_source_of_copy $dir 0 $client || return 1
    kill_daemons $dir KILL osd || return 1
    local found=
    local id
    for id in $OSDS; do
        list_store $dir $id || return 1
        grep -q temp_copyfrom $dir/list.$id && found=yes
    done
    if [ -z "$found" ]; then
        echo "SETUP FAILED: there is no temp object to remove"
        return 1
    fi
    start_osds $OSDS || return 1
    wait_for_clean || return 1
    local result=0
    if ! wait $client; then
        echo "WRONG: the copy failed after the restart"
        result=1
    fi
    same_data $dir/old $pool target || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

function TEST_copy_osd_restart_replicated() {
    osd_restart_test $1 rep
}

function TEST_copy_osd_restart_ec() {
    osd_restart_test $1 ec
}

# An OSD that starts looks for temp objects in each of its PGs. It must not
# list all the other objects for that: there can be millions.
function TEST_start_lists_no_other_objects() {
    local dir=$1
    # each store logs when it lists objects
    local OSD_ARGS="--debug-alienstore=20 --debug-seastore=20"

    setup_cluster $dir || return 1
    save_command_lines $dir
    timeout 300 rados -p rep bench 60 write -b 4096 -t 16 \
        --max-objects 3000 --no-cleanup > /dev/null || return 1
    kill_daemons $dir KILL osd || return 1
    local -A lines
    local id
    for id in $OSDS; do
        lines[$id]=$(wc -l < $dir/osd.$id.log)
    done
    start_osds $OSDS || return 1

    # 30 objects at a time (osd_target_transaction_size)
    local result=0
    local listings
    for id in $OSDS; do
        listings=$(tail -n +$((lines[$id] + 1)) $dir/osd.$id.log |
            grep -c 'list_objects$\|list_objects: got .* next=')
        echo "osd.$id listed objects $listings times when it started"
        if [ $listings = 0 ]; then
            echo "SETUP FAILED: the store does not log it"
            return 1
        elif [ $listings -gt 50 ]; then
            echo "WRONG osd.$id: it lists the whole PG"
            result=1
        fi
    done
    wait_for_clean || return 1
    no_osd_crashed $dir || result=1
    return $result
}

# A scrub must wait for a copy_from that has started, or it can see the target
# before it on one OSD and after it on another.
function TEST_scrub_waits_for_copy() {
    local dir=$1
    local OSDS="0 1 2 3"

    setup_source_on_osd_3 $dir || return 1
    make_file $dir/old 1021
    make_file $dir/target 1021
    local pgid=$(get_pg rep target)
    timeout 60 rados -p rep put target $dir/target || return 1
    timeout 60 rados -p other put src $dir/old || return 1
    pg_deep_scrub $pgid || return 1

    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local before=$(copies_started $dir)
    kill -STOP $(cat $dir/osd.3.pid) || return 1
    copy other src rep target &
    local client=$!
    wait_for_more_than $before copies_started $dir || return 1
    before=$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)
    ceph pg deep-scrub $pgid || return 1
    local result=0
    local i
    for ((i = 0; i < 60; i++)); do
        grep -q 'wait_for_running: copies in ' $dir/osd.*.log && break
        if [ "$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)" != "$before" ]; then
            break
        fi
        sleep 1
    done
    # the statistics take a while
    sleep 10
    if [ "$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)" != "$before" ]; then
        echo "WRONG: the scrub did not wait for the copy"
        result=1
    elif [ $i = 60 ]; then
        echo "SETUP FAILED: the scrub did not start"
        result=1
    fi
    if ! kill -0 $client; then
        echo "SETUP FAILED: the copy did not wait for osd.3"
        result=1
    fi

    kill -CONT $(cat $dir/osd.3.pid) || return 1
    # until it has heard from the others again
    sleep 5
    ceph osd unset nodown || return 1
    if ! wait $client; then
        echo "WRONG: the copy failed"
        result=1
    fi
    [ $result = 0 ] || return 1
    if ! wait_for_scrub $pgid "$before" last_deep_scrub_stamp; then
        echo "WRONG: the scrub does not end"
        result=1
    fi
    same_data $dir/old rep target || result=1
    if ceph pg ls-by-pool rep | grep inconsistent; then
        echo "WRONG: the target is inconsistent"
        result=1
    fi
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

# stress <dir> <pool> [<option>...]
#
# Copies between other operations, snapshots included. The program compares
# all objects with what they should be. Of two reactors, the source and the
# target can be on different ones.
function stress() {
    local dir=$1
    local pool=$2
    shift 2
    local PG_NUM=8
    local OSD_ARGS=--crimson_cpu_num=2

    setup_cluster $dir || return 1
    local result=0
    timeout 900 ceph_test_rados --pool $pool --max-ops 4000 --max-seconds 300 \
        --objects 50 --max-in-flight 16 --size 400000 \
        --min-stride-size 40000 --max-stride-size 80000 \
        --max-attr-len 8192 "$@" \
        --op read 100 --op write 50 --op write_excl 50 --op append 25 \
        --op append_excl 25 --op delete 50 --op setattr 25 --op rmattr 25 \
        --op snap_create 50 --op snap_remove 50 --op copy_from 100 \
        > $dir/stress.log 2>&1
    local rc=$?
    if [ $rc != 0 ]; then
        tail -n 50 $dir/stress.log
        echo "WRONG: ceph_test_rados returned $rc"
        result=1
    fi
    if ! grep -q 'finishing copy_from to' $dir/stress.log ||
            [ $(chunks_written $dir) = 0 ]; then
        echo "SETUP FAILED: no copies"
        result=1
    fi
    no_osd_crashed $dir || return 1
    scrub_is_clean $pool || result=1
    no_osd_crashed $dir || result=1
    no_temp_objects $dir || result=1
    return $result
}

function TEST_stress_replicated() {
    stress $1 rep
}

function TEST_stress_ec() {
    # an EC pool of crimson OSDs has no omap
    stress $1 ec --no-omap
}

main copy-from "$@"
