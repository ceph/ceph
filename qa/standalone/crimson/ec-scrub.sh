#!/usr/bin/env bash
# The shards of an erasure coded object differ: in their data, often in
# their size, and in their object info if the last write did not touch all
# of them. A scrub must take that as clean, and must still find a shard that
# is lost, has the wrong data or missed a write.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-scrub.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7230" # git grep '\<7230\>' : there must be only one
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
OSDS="0 1 2"

# Three crimson OSDs on object store $2 and a k=2 m=1 pool with one PG. Sets
# STORE, PG and ACTING. Shard n is on osd.${ACTING[n]}: shards 0 and 1 have
# the data and shard 2 the parity. Only shard 1 can not be the primary.
function setup_cluster() {
    local dir=$1
    STORE=$2

    local -a store_args=(--osd-objectstore=$STORE)
    if [ $STORE = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    # the monitors take overwrites on BlueStore only
    run_mon $dir a --osd_pool_default_crimson=true \
        --mon-debug-no-require-bluestore-for-ec-overwrites=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${store_args[@]}" \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    # a plugin and technique for which a deep scrub can check the parity
    ceph osd erasure-code-profile set ecprofile \
        plugin=isa technique=reed_sol_van k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    PG=$(get_pg $POOL obj)
    ACTING=($(get_osds $POOL obj))
    [ ${#ACTING[@]} = 3 ] || return 1
    [ ${ACTING[0]} = $(get_primary $POOL obj) ] || return 1
    save_command_lines $dir
    ceph osd set noout || return 1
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

function stop_osd() {
    local dir=$1
    local id=$2
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
}

function start_osd() {
    local id=$1
    eval "${OSD_CMDLINE[$id]}" '&'
    wait_for_osd up $id || return 1
}

# with_shard_stopped <dir> <shard> <function>
#
# Run the function while the OSD with this shard is stopped.
function with_shard_stopped() {
    local dir=$1
    local shard=$2
    local func=$3
    local id=${ACTING[$shard]}

    # let the OSD finish what it does after the last write
    sleep 5
    stop_osd $dir $id || return 1
    $func $dir $shard || return 1
    start_osd $id || return 1
    wait_for_clean || return 1
}

# store_tool <dir> <shard> <object> <command>...
function store_tool() {
    local dir=$1
    local shard=$2
    shift 2
    local tool=ceph-objectstore-tool
    [ $STORE = seastore ] && tool=crimson-objectstore-tool
    # --force: removing an object looks for its snapset, but shard 1 has none
    $tool --type $STORE --data-path $dir/${ACTING[$shard]} --force "$@"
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

function scrub_errors() {
    ceph --format json pg dump pgs 2>/dev/null | \
        jq ".pg_stats[] | select(.pgid == \"$PG\") | .stat_sum.num_scrub_errors"
}

# Lists the objects that the last scrub found, and keeps what is wrong with
# them in $dir/inconsistent.
function inconsistent_objects() {
    local dir=$1
    rados list-inconsistent-obj $PG --format=json > $dir/inconsistent || return 1
    jq -r '.inconsistents[].object.name' $dir/inconsistent | sort | xargs
}

# scrub_is_clean <dir> <pg_scrub or pg_deep_scrub>
function scrub_is_clean() {
    local dir=$1
    local how=$2
    if ! $how $PG; then
        echo "WRONG $how: the PG was not scrubbed"
        return 1
    fi
    local errors=$(scrub_errors)
    local objects=$(inconsistent_objects $dir)
    if [ "$errors" != 0 -o -n "$objects" ]; then
        echo "WRONG $how: $errors errors, inconsistent: $objects"
        jq . $dir/inconsistent
        return 1
    fi
}

# Writes that touch one data shard only, the end of an object, or no data.
# The chunks are 16 KiB: 64 KiB is two stripes.
function make_objects() {
    local dir=$1
    make_file $dir/data.64 64
    make_file $dir/data.4 4
    head -c 100 $dir/data.4 > $dir/data.tiny

    local name
    for name in first second both twice full append unaligned shrink cut grow \
                attrs removed snapped snapped_part snapped_removed; do
        rados -p $POOL put $name $dir/data.64 || return 1
    done
    rados -p $POOL put tiny $dir/data.tiny || return 1
    rados -p $POOL create empty || return 1
    # begins with a hole in both data shards
    rados -p $POOL put hole $dir/data.4 --offset 40960 || return 1

    # in the first or the second data shard, or in both
    rados -p $POOL put first $dir/data.4 --offset 8192 || return 1
    rados -p $POOL put second $dir/data.4 --offset 20480 || return 1
    rados -p $POOL put both $dir/data.4 --offset 14336 || return 1
    rados -p $POOL put twice $dir/data.4 --offset 20480 || return 1
    rados -p $POOL put twice $dir/data.4 --offset 4096 || return 1
    rados -p $POOL put twice $dir/data.4 --offset 32768 || return 1
    rados -p $POOL put unaligned $dir/data.tiny --offset 12345 || return 1
    rados -p $POOL put full $dir/data.4 || return 1
    rados -p $POOL append append $dir/data.tiny || return 1
    rados -p $POOL append append $dir/data.64 || return 1
    # to the middle of a page of the first shard, and of the second one
    rados -p $POOL truncate shrink 5000 || return 1
    rados -p $POOL truncate cut 21000 || return 1
    rados -p $POOL truncate grow 100000 || return 1
    rados -p $POOL setxattr attrs colour green || return 1
    rados -p $POOL rm removed || return 1

    rados -p $POOL mksnap snap1 || return 1
    rados -p $POOL put snapped $dir/data.4 || return 1
    rados -p $POOL put snapped_part $dir/data.4 --offset 8192 || return 1
    rados -p $POOL rm snapped_removed || return 1
    rados -p $POOL mksnap snap2 || return 1
    rados -p $POOL put snapped_part $dir/data.4 --offset 20480 || return 1
    rados -p $POOL append snapped $dir/data.64 || return 1
}

function clean_test() {
    local dir=$1
    setup_cluster $dir $2 || return 1
    make_objects $dir || return 1
    local result=0
    scrub_is_clean $dir pg_scrub || result=1
    scrub_is_clean $dir pg_deep_scrub || result=1

    # with shards that were recovered
    stop_osd $dir ${ACTING[1]} || return 1
    wait_for_peered || return 1
    local name
    for name in first second full snapped; do
        rados -p $POOL put $name $dir/data.4 --offset 4096 || return 1
    done
    rados -p $POOL put recovered $dir/data.64 || return 1
    start_osd ${ACTING[1]} || return 1
    wait_for_clean || return 1
    scrub_is_clean $dir pg_scrub || result=1
    scrub_is_clean $dir pg_deep_scrub || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_clean_bluestore() {
    clean_test $1 bluestore
}

function TEST_clean_seastore() {
    clean_test $1 seastore
}

# A scrub must wait for the writes that are on their way to some shards.
function scrub_during_writes_test() {
    local dir=$1
    setup_cluster $dir $2 || return 1
    make_file $dir/data.64 64
    make_file $dir/data.4 4
    local name
    for name in 0 1 2 3 4 5 6 7; do
        rados -p $POOL put busy$name $dir/data.64 || return 1
    done

    local -a writers=()
    for name in 0 1 2 3 4 5 6 7; do
        (
            while [ ! -e $dir/stop ]; do
                timeout 120 rados -p $POOL put busy$name $dir/data.4 \
                    --offset $(((RANDOM % 16) * 4096)) || exit 1
            done
        ) &
        writers+=($!)
    done
    local result=0
    local i
    for ((i = 0; i < 5; i++)); do
        scrub_is_clean $dir pg_scrub || result=1
        scrub_is_clean $dir pg_deep_scrub || result=1
    done
    touch $dir/stop
    for i in ${writers[@]}; do
        wait $i || result=1
    done
    scrub_is_clean $dir pg_deep_scrub || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_scrub_during_writes_bluestore() {
    scrub_during_writes_test $1 bluestore
}

function TEST_scrub_during_writes_seastore() {
    scrub_during_writes_test $1 seastore
}

# The number in the name of these objects is the damaged shard.
LOST="lost0 lost1 lost2"        # the shard is gone
NOINFO="noinfo1 noinfo2"        # it has no object info
STALE="stale1 stale2"           # it has the object info of an earlier write
BAD="bad0 bad1 bad2"            # it has the wrong data

function save_info() {
    local dir=$1
    local shard=$2
    store_tool $dir $shard stale$shard get-attr _ > $dir/info.$shard || return 1
    [ -s $dir/info.$shard ] || return 1
}

function damage() {
    local dir=$1
    local shard=$2

    store_tool $dir $shard lost$shard remove || return 1
    store_tool $dir $shard bad$shard get-bytes $dir/bytes.$shard || return 1
    [ -s $dir/bytes.$shard ] || return 1
    dd if=/dev/urandom of=$dir/bytes.$shard bs=16 count=1 seek=10 \
        conv=notrunc 2>/dev/null || return 1
    store_tool $dir $shard bad$shard set-bytes $dir/bytes.$shard || return 1
    # not on the primary: it leaves a copy of its own without info alone
    [ $shard = 0 ] && return 0
    store_tool $dir $shard noinfo$shard rm-attr _ || return 1
    store_tool $dir $shard stale$shard set-attr _ $dir/info.$shard || return 1
}

# expect_shard_error <dir> <object> <shard> <error>
function expect_shard_error() {
    local found=$(jq -r ".inconsistents[]
        | select(.object.name == \"$2\") | .shards[]
        | select(.errors | length > 0)
        | \"\(.shard) \(.errors | join(\",\"))\"" $1/inconsistent | xargs)
    if [ "$found" != "$3 $4" ]; then
        echo "WRONG $2: shard errors are '$found', not '$3 $4'"
        return 1
    fi
}

# expect_object_error <dir> <object> <error>
function expect_object_error() {
    local found=$(jq -r ".inconsistents[]
        | select(.object.name == \"$2\") | .errors | join(\",\")" $1/inconsistent)
    if [ "$found" != "$3" ]; then
        echo "WRONG $2: object errors are '$found', not '$3'"
        return 1
    fi
}

# expect_objects <dir> <object>...
function expect_objects() {
    local dir=$1
    shift
    local expected=$(printf '%s\n' "$@" | sort | xargs)
    local found=$(inconsistent_objects $dir)
    if [ "$found" != "$expected" ]; then
        echo "WRONG: inconsistent are '$found', not '$expected'"
        return 1
    fi
}

# what a scrub finds without reading the data
function expect_shallow_errors() {
    local dir=$1
    local result=0
    local shard
    for shard in 0 1 2; do
        expect_shard_error $dir lost$shard $shard missing || result=1
    done
    for shard in 1 2; do
        expect_shard_error $dir noinfo$shard $shard info_missing || result=1
        expect_object_error $dir stale$shard object_info_inconsistency || result=1
        # the errors of the object do not say which shard it is
        if ! grep -q "shard ${ACTING[$shard]}($shard) soid .*stale$shard.*object info inconsistent" \
                $dir/osd.${ACTING[0]}.log; then
            echo "WRONG stale$shard: the log does not name the shard"
            result=1
        fi
    done
    return $result
}

function damage_test() {
    local dir=$1
    setup_cluster $dir $2 || return 1

    local name
    for name in $LOST $NOINFO $STALE $BAD good; do
        make_file $dir/$name 64
        rados -p $POOL put $name $dir/$name || return 1
        rados -p $POOL setxattr $name colour green || return 1
    done
    with_shard_stopped $dir 1 save_info || return 1
    with_shard_stopped $dir 2 save_info || return 1
    # in the second data shard, so that it takes part
    make_file $dir/data.4 4
    for name in $STALE; do
        rados -p $POOL put $name $dir/data.4 --offset 20480 || return 1
        dd if=$dir/data.4 of=$dir/$name bs=1024 seek=20 conv=notrunc \
            2>/dev/null || return 1
    done
    scrub_is_clean $dir pg_deep_scrub || return 1

    local shard
    for shard in 0 1 2; do
        with_shard_stopped $dir $shard damage || return 1
    done

    local result=0
    pg_scrub $PG || return 1
    expect_objects $dir $LOST $NOINFO $STALE || result=1
    expect_shallow_errors $dir || result=1

    pg_deep_scrub $PG || return 1
    expect_objects $dir $LOST $NOINFO $STALE $BAD || result=1
    expect_shallow_errors $dir || result=1
    for name in $BAD; do
        expect_object_error $dir $name data_digest_mismatch || result=1
    done
    ceph pg dump pgs 2>/dev/null | grep "^$PG .*inconsistent" || result=1
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    # Repair rebuilds the shards that are known to be bad, and then scrubs
    # the PG again. Which shard has the wrong data is not known.
    ceph pg repair $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        sleep 5
        expect_objects $dir $BAD > /dev/null && break
    done
    wait_for_clean || return 1
    expect_objects $dir $BAD || return 1

    for name in $BAD; do
        rados -p $POOL put $name $dir/$name || return 1
    done
    scrub_is_clean $dir pg_deep_scrub || result=1

    # read every repaired shard
    for shard in 0 1 2; do
        echo "without shard $shard"
        stop_osd $dir ${ACTING[$shard]} || return 1
        wait_for_peered || return 1
        for name in $LOST $NOINFO $STALE $BAD good; do
            rm -f $dir/out
            if ! timeout 60 rados -p $POOL get $name $dir/out ||
                    ! cmp $dir/$name $dir/out; then
                echo "WRONG $name: not the data that was written"
                result=1
            fi
            if [ "$(timeout 60 rados -p $POOL getxattr $name colour)" != green ]; then
                echo "WRONG $name: the xattr is lost"
                result=1
            fi
        done
        start_osd ${ACTING[$shard]} || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_damage_bluestore() {
    damage_test $1 bluestore
}

function TEST_damage_seastore() {
    damage_test $1 seastore
}

# A scrub of a PG that is not clean can not run, and the operator is told.
function TEST_refused_request() {
    local dir=$1
    setup_cluster $dir bluestore || return 1
    make_file $dir/data.64 64
    rados -p $POOL put obj $dir/data.64 || return 1
    stop_osd $dir ${ACTING[2]} || return 1
    wait_for_peered || return 1

    if timeout 60 ceph tell $PG scrub > $dir/out 2>&1; then
        echo "WRONG: the scrub was accepted"
        cat $dir/out
        return 1
    fi
    grep 'was not clean' $dir/out || return 1

    ceph pg deep-scrub $PG || return 1
    local i
    for ((i = 0; i < 30; i++)); do
        ceph log last 100 info cluster | \
            grep "pg $PG.*: deep-scrub request refused: .*was not clean" && break
        sleep 1
    done
    if [ $i = 30 ]; then
        echo "WRONG: nothing in the cluster log"
        return 1
    fi

    start_osd ${ACTING[2]} || return 1
    wait_for_clean || return 1
    ceph tell $PG scrub || return 1
    scrub_is_clean $dir pg_deep_scrub || return 1
    no_osd_crashed $dir || return 1
}

main ec-scrub "$@"
