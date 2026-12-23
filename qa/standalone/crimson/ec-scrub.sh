#!/usr/bin/env bash
# The shards of an erasure coded object differ: in their data, often in
# their size, and in their object info if the last write did not touch all
# of them. A scrub must take that as clean, and must still find a shard that
# is lost, is damaged on the disk, has the wrong data or missed a write.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-scrub.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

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
# a test can have its own values of these: one OSD for each shard
OSDS="0 1 2"
EC_PROFILE="k=2 m=1"
PG_NUM=1
OSD_ARGS=

# Crimson OSDs $OSDS on object store $2 and an EC pool. Sets STORE and PGS,
# and for the PG of the object obj PG and ACTING. Shard n is on
# osd.${ACTING[n]}: shards 0 and 1 have the data and the others the parity.
# Only shard 1 can not be the primary.
function setup_cluster() {
    local dir=$1
    STORE=$2

    local -a store_args=(--osd-objectstore=$STORE)
    if [ $STORE = seastore ]; then
        store_args+=(--seastore-device-size=16G)
    fi
    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_crimson_osd $dir $id "${store_args[@]}" $OSD_ARGS \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    # a plugin and technique for which a deep scrub can check the parity
    ceph osd erasure-code-profile set ecprofile \
        plugin=isa technique=reed_sol_van stripe_unit=16K $EC_PROFILE \
        crush-failure-domain=osd || return 1
    create_pool $POOL $PG_NUM $PG_NUM erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    PGS=$(ceph --format json pg ls-by-pool $POOL | \
        jq -r '.pg_stats[].pgid' | xargs)
    [ $(wc -w <<< $PGS) = $PG_NUM ] || return 1
    PG=$(get_pg $POOL obj)
    ACTING=($(get_osds $POOL obj))
    [ ${#ACTING[@]} = $(wc -w <<< $OSDS) ] || return 1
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

# After mark_log <dir>, new_log_lines <dir> has what the primary logs from then
# on. An earlier scrub logs the same lines.
function mark_log() {
    LOG_LINES=$(wc -l < $1/osd.${ACTING[0]}.log)
}

function new_log_lines() {
    tail -n +$((LOG_LINES + 1)) $1/osd.${ACTING[0]}.log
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
    timeout 120 rados list-inconsistent-obj $PG --format=json > $dir/inconsistent || return 1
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
    local objects
    if ! objects=$(inconsistent_objects $dir); then
        echo "WRONG $how: cannot list what it found"
        return 1
    fi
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
        timeout 120 rados -p $POOL put $name $dir/data.64 || return 1
    done
    timeout 120 rados -p $POOL put tiny $dir/data.tiny || return 1
    timeout 120 rados -p $POOL create empty || return 1
    # begins with a hole in both data shards
    timeout 120 rados -p $POOL put hole $dir/data.4 --offset 40960 || return 1

    # in the first or the second data shard, or in both
    timeout 120 rados -p $POOL put first $dir/data.4 --offset 8192 || return 1
    timeout 120 rados -p $POOL put second $dir/data.4 --offset 20480 || return 1
    timeout 120 rados -p $POOL put both $dir/data.4 --offset 14336 || return 1
    timeout 120 rados -p $POOL put twice $dir/data.4 --offset 20480 || return 1
    timeout 120 rados -p $POOL put twice $dir/data.4 --offset 4096 || return 1
    timeout 120 rados -p $POOL put twice $dir/data.4 --offset 32768 || return 1
    timeout 120 rados -p $POOL put unaligned $dir/data.tiny --offset 12345 || return 1
    timeout 120 rados -p $POOL put full $dir/data.4 || return 1
    timeout 120 rados -p $POOL append append $dir/data.tiny || return 1
    timeout 120 rados -p $POOL append append $dir/data.64 || return 1
    # to the middle of a page of the first shard, and of the second one
    timeout 120 rados -p $POOL truncate shrink 5000 || return 1
    timeout 120 rados -p $POOL truncate cut 21000 || return 1
    timeout 120 rados -p $POOL truncate grow 100000 || return 1
    timeout 120 rados -p $POOL setxattr attrs colour green || return 1
    timeout 120 rados -p $POOL rm removed || return 1

    timeout 120 rados -p $POOL mksnap snap1 || return 1
    timeout 120 rados -p $POOL put snapped $dir/data.4 || return 1
    timeout 120 rados -p $POOL put snapped_part $dir/data.4 --offset 8192 || return 1
    timeout 120 rados -p $POOL rm snapped_removed || return 1
    timeout 120 rados -p $POOL mksnap snap2 || return 1
    timeout 120 rados -p $POOL put snapped_part $dir/data.4 --offset 20480 || return 1
    timeout 120 rados -p $POOL append snapped $dir/data.64 || return 1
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
        timeout 120 rados -p $POOL put $name $dir/data.4 --offset 4096 || return 1
    done
    timeout 120 rados -p $POOL put recovered $dir/data.64 || return 1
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
        timeout 120 rados -p $POOL put busy$name $dir/data.64 || return 1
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
    # wait_for_scrub changes i
    local round i
    for ((round = 0; round < ${ROUNDS:-5}; round++)); do
        for PG in $PGS; do
            scrub_is_clean $dir pg_scrub || result=1
            scrub_is_clean $dir pg_deep_scrub || result=1
        done
    done
    touch $dir/stop
    for i in ${writers[@]}; do
        wait $i || result=1
    done
    for PG in $PGS; do
        scrub_is_clean $dir pg_deep_scrub || result=1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_scrub_during_writes_bluestore() {
    scrub_during_writes_test $1 bluestore
}

function TEST_scrub_during_writes_seastore() {
    scrub_during_writes_test $1 seastore
}

# With several PGs, some are not on the reactor that gets the messages.
function TEST_scrub_during_writes_two_reactors() {
    local OSD_ARGS=--crimson_cpu_num=2
    local PG_NUM=4
    # each scrub makes more than 300 MB of logs
    local ROUNDS=2
    scrub_during_writes_test $1 seastore
}

# The number in the name of these objects is the damaged shard.
LOST="lost0 lost1 lost2"         # the shard is gone
NOINFO="noinfo0 noinfo1 noinfo2" # it has no object info
STALE="stale1 stale2"            # it has the object info of an earlier write
BAD="bad0 bad1 bad2"             # it has the wrong data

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
    store_tool $dir $shard noinfo$shard rm-attr _ || return 1
    [ $shard = 0 ] && return 0
    store_tool $dir $shard stale$shard set-attr _ $dir/info.$shard || return 1
}

# expect_shard_errors <dir> <object> [<shard> <error>]...
function expect_shard_errors() {
    local dir=$1
    local name=$2
    shift 2
    local found=$(jq -r ".inconsistents[]
        | select(.object.name == \"$name\") | .shards[]
        | select(.errors | length > 0)
        | \"\(.shard) \(.errors | join(\",\"))\"" $dir/inconsistent | \
        sort -n | xargs)
    if [ "$found" != "$*" ]; then
        echo "WRONG $name: shard errors are '$found', not '$*'"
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
    local found
    if ! found=$(inconsistent_objects $dir); then
        echo "WRONG: cannot list the inconsistent objects"
        return 1
    fi
    if [ "$found" != "$expected" ]; then
        echo "WRONG: inconsistent are '$found', not '$expected'"
        return 1
    fi
}

# What a scrub finds without reading the data. Needs mark_log before the scrub.
function expect_shallow_errors() {
    local dir=$1
    local result=0
    local shard
    for shard in 0 1 2; do
        expect_shard_errors $dir lost$shard $shard missing || result=1
        expect_shard_errors $dir noinfo$shard $shard info_missing || result=1
        # the PG without the shard of the primary, as the classic OSD has it
        if ! new_log_lines $dir | grep \
                "$PG shard ${ACTING[$shard]}($shard) soid .*noinfo$shard.*had a missing info key"; then
            echo "WRONG noinfo$shard: it is not in the log"
            result=1
        fi
    done
    for shard in 1 2; do
        expect_object_error $dir stale$shard object_info_inconsistency || result=1
        # the errors of the object do not say which shard it is
        if ! new_log_lines $dir | grep \
                "shard ${ACTING[$shard]}($shard) soid .*stale$shard.*object info inconsistent"; then
            echo "WRONG stale$shard: the log does not name the shard"
            result=1
        fi
    done
    return $result
}

# read_without_each_shard <dir> <object>...
#
# Read the objects with each OSD down in turn, so that every shard is used.
# Their data is in $dir/<object>.
function read_without_each_shard() {
    local dir=$1
    shift
    local result=0
    local shard
    for shard in ${!ACTING[@]}; do
        echo "without shard $shard"
        stop_osd $dir ${ACTING[$shard]} || return 1
        wait_for_peered || return 1
        local name
        for name in "$@"; do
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
    return $result
}

# in_cluster_log <pattern> [<level>]
#
# The OSD sends what it logs to the cluster log once a second.
function in_cluster_log() {
    local i
    for ((i = 0; i < 30; i++)); do
        timeout 60 ceph log last 1000 ${2:-error} cluster | grep -q "$1" && return 0
        sleep 1
    done
    echo "WRONG cluster log: it does not have '$1'"
    return 1
}

function damage_test() {
    local dir=$1
    setup_cluster $dir $2 || return 1

    local name
    for name in $LOST $NOINFO $STALE $BAD good; do
        make_file $dir/$name 64
        timeout 120 rados -p $POOL put $name $dir/$name || return 1
        timeout 120 rados -p $POOL setxattr $name colour green || return 1
    done
    with_shard_stopped $dir 1 save_info || return 1
    with_shard_stopped $dir 2 save_info || return 1
    # in the second data shard, so that it takes part
    make_file $dir/data.4 4
    for name in $STALE; do
        timeout 120 rados -p $POOL put $name $dir/data.4 --offset 20480 || return 1
        dd if=$dir/data.4 of=$dir/$name bs=1024 seek=20 conv=notrunc \
            2>/dev/null || return 1
    done
    scrub_is_clean $dir pg_deep_scrub || return 1

    local shard
    for shard in 0 1 2; do
        with_shard_stopped $dir $shard damage || return 1
    done

    local result=0
    mark_log $dir
    pg_scrub $PG || return 1
    expect_objects $dir $LOST $NOINFO $STALE || result=1
    expect_shallow_errors $dir || result=1
    in_cluster_log "$PG scrub [0-9]* errors" || result=1

    mark_log $dir
    pg_deep_scrub $PG || return 1
    expect_objects $dir $LOST $NOINFO $STALE $BAD || result=1
    expect_shallow_errors $dir || result=1
    for name in $BAD; do
        expect_object_error $dir $name data_digest_mismatch || result=1
    done
    in_cluster_log "$PG deep-scrub [0-9]* errors" || result=1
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
        timeout 120 rados -p $POOL put $name $dir/$name || return 1
    done
    scrub_is_clean $dir pg_deep_scrub || result=1

    read_without_each_shard $dir $LOST $NOINFO $STALE $BAD good || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_damage_bluestore() {
    damage_test $1 bluestore
}

function TEST_damage_seastore() {
    damage_test $1 seastore
}

# damage_named <dir> <shard>
#
# Damage this shard of the objects $DAMAGED as their names say. These are made
# of parts such as lost3, joined by _: how it is damaged, and which shard.
function damage_named() {
    local dir=$1
    local shard=$2
    local name part
    for name in $DAMAGED; do
        for part in ${name//_/ }; do
            case $part in
                lost$shard)
                    store_tool $dir $shard $name remove || return 1
                    ;;
                noinfo$shard)
                    store_tool $dir $shard $name rm-attr _ || return 1
                    ;;
                badinfo$shard)
                    # not the encoding of an object info
                    echo garbage > $dir/garbage
                    store_tool $dir $shard $name set-attr _ $dir/garbage || return 1
                    ;;
                noattr$shard)
                    store_tool $dir $shard $name rm-attr _colour || return 1
                    ;;
                bad$shard)
                    rm -f $dir/$name.good
                    store_tool $dir $shard $name get-bytes $dir/$name.good || return 1
                    [ -s $dir/$name.good ] || return 1
                    cp $dir/$name.good $dir/$name.bad || return 1
                    dd if=/dev/urandom of=$dir/$name.bad bs=16 count=1 seek=10 \
                        conv=notrunc 2>/dev/null || return 1
                    store_tool $dir $shard $name set-bytes $dir/$name.bad || return 1
                    ;;
                rot$shard)
                    # the classic tool does not write to a file that exists
                    rm -f $dir/$name.shard
                    store_tool $dir $shard $name get-bytes $dir/$name.shard || return 1
                    damage_device $dir ${ACTING[$shard]} $dir/$name.shard || return 1
                    ;;
            esac
        done
    done
}

# undo what damage_named did to the data
function restore_bad() {
    local dir=$1
    local shard=$2
    local name
    for name in $DAMAGED; do
        case _${name}_ in
            *_bad${shard}_*)
                store_tool $dir $shard $name set-bytes $dir/$name.good || return 1
                ;;
        esac
    done
}

function expect_named_errors() {
    local dir=$1
    local result=0
    local name part
    for name in $DAMAGED; do
        local -a expected=()
        for part in ${name//_/ }; do
            case $part in
                lost?) expected+=(${part: -1} missing) ;;
                noinfo?) expected+=(${part: -1} info_missing) ;;
                badinfo?) expected+=(${part: -1} info_corrupted) ;;
                rot?) expected+=(${part: -1} read_error) ;;
            esac
        done
        expect_shard_errors $dir $name "${expected[@]}" || result=1
    done
    return $result
}

# READABLE: the objects that a client can read before the repair
READABLE=

# repair_test <dir> <object store> <object>...
#
# Damage the objects $DAMAGED and repair the PG. The repair must leave the
# given objects alone, and rebuild the others. A test can have another function
# than repair for that in REPAIR.
function repair_test() {
    local dir=$1
    local start_repair=${REPAIR:-repair}
    setup_cluster $dir $2 || return 1
    shift 2

    local name
    for name in $DAMAGED good; do
        make_file $dir/$name 64
        timeout 120 rados -p $POOL put $name $dir/$name || return 1
        timeout 120 rados -p $POOL setxattr $name colour green || return 1
    done
    scrub_is_clean $dir pg_deep_scrub || return 1
    local shard
    for shard in ${!ACTING[@]}; do
        with_shard_stopped $dir $shard damage_named || return 1
    done

    local result=0
    # The OSDs have just started: this is from the disk. With small reads, as
    # the checksum can be that of more data.
    for name in $READABLE; do
        rm -f $dir/out
        if ! timeout 60 rados -p $POOL -b 4096 get $name $dir/out ||
                ! cmp $dir/$name $dir/out; then
            echo "WRONG $name: not the data that was written, before the repair"
            result=1
        fi
    done
    pg_deep_scrub $PG || return 1
    expect_objects $dir $DAMAGED || result=1
    expect_named_errors $dir || result=1

    mark_log $dir
    $start_repair $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        expect_objects $dir "$@" > /dev/null && break
        sleep 5
    done
    no_osd_crashed $dir || return 1
    wait_for_clean || return 1
    # also if the repair had nothing to do
    pg_deep_scrub $PG || return 1
    expect_objects $dir "$@" || result=1
    for name in "$@"; do
        if ! new_log_lines $dir | grep ":$name:head : can not repair"; then
            echo "WRONG $name: the log does not say that it can not be repaired"
            result=1
        fi
    done

    local -a repaired=(good)
    for name in $DAMAGED; do
        [[ " $* " == *" $name "* ]] || repaired+=($name)
    done
    read_without_each_shard $dir "${repaired[@]}" || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# The primary can not load its own shard, but must rebuild it and another one.
# With one shard left of the two that are needed, or with wrong data in a shard
# that is not known to be bad, nothing can be repaired.
function two_shards_test() {
    local OSDS="0 1 2 3"
    local EC_PROFILE="k=2 m=2"
    local DAMAGED="noinfo0_lost1 noinfo0_lost3 badinfo0_lost3 lost0_noinfo2"
    DAMAGED+=" noinfo0_lost1_lost3 bad1_lost3"
    repair_test $1 $2 noinfo0_lost1_lost3 bad1_lost3
}

function TEST_two_shards_bluestore() {
    two_shards_test $1 bluestore
}

function TEST_two_shards_seastore() {
    two_shards_test $1 seastore
}

# The data of a shard does not match its checksum in the store. Unlike with
# wrong data, it is known which shard is bad: clients get the data from the
# others, and it can be repaired.
function bad_checksum_test() {
    local OSDS="0 1 2 3"
    local EC_PROFILE="k=2 m=2"
    local OSD_ARGS=$WRITE_IN_PLACE
    local READABLE="rot0 rot1 rot2 rot0_rot1 rot1_rot3"
    local DAMAGED="$READABLE rot0_lost2 lost1_rot3"
    repair_test $1 $2
}

function TEST_bad_checksum_bluestore() {
    bad_checksum_test $1 bluestore
}

function TEST_bad_checksum_seastore() {
    bad_checksum_test $1 seastore
}

# The disk goes bad while the OSD has the right data in its cache. Clients
# still get that, but a deep scrub has to look at the disk.
function bad_checksum_cached_test() {
    local dir=$1
    local OSD_ARGS=$WRITE_IN_PLACE
    setup_cluster $dir $2 || return 1
    local shard name
    for shard in 0 1; do
        make_file $dir/cached$shard 64
        timeout 120 rados -p $POOL put cached$shard $dir/cached$shard || return 1
        timeout 120 rados -p $POOL setxattr cached$shard colour green || return 1
    done
    scrub_is_clean $dir pg_deep_scrub || return 1
    # BlueStore keeps the data of a small write in memory until it is on the
    # device and another transaction has come. Until then it does not count as
    # cached data, and a deep scrub gets it too.
    # Not with the data of another object: damage_device would find that too.
    make_file $dir/later 64
    for name in 1 2; do
        sleep 5
        timeout 120 rados -p $POOL put later $dir/later || return 1
    done
    sleep 1
    # BlueStore caches what it reads, not what it writes
    for name in cached0 cached1; do
        timeout 60 rados -p $POOL get $name $dir/out || return 1
        cmp $dir/$name $dir/out || return 1
    done
    # let the OSDs finish what they do after the last write
    sleep 5
    for shard in 0 1; do
        # the first chunk of the shard
        dd if=$dir/cached$shard of=$dir/chunk bs=16K skip=$shard count=1 \
            2>/dev/null || return 1
        damage_device $dir ${ACTING[$shard]} $dir/chunk || return 1
    done

    local result=0
    pg_deep_scrub $PG || return 1
    expect_objects $dir cached0 cached1 || result=1
    expect_shard_errors $dir cached0 0 read_error || result=1
    expect_shard_errors $dir cached1 1 read_error || result=1
    for name in cached0 cached1; do
        timeout 60 rados -p $POOL get $name $dir/out || result=1
        cmp $dir/$name $dir/out || result=1
    done
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    repair $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        expect_objects $dir > /dev/null && break
        sleep 5
    done
    wait_for_clean || return 1
    scrub_is_clean $dir pg_deep_scrub || result=1
    read_without_each_shard $dir cached0 cached1 || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_bad_checksum_cached_bluestore() {
    bad_checksum_cached_test $1 bluestore
}

function TEST_bad_checksum_cached_seastore() {
    bad_checksum_cached_test $1 seastore
}

# as the OSD does it by itself after a periodic deep scrub
function auto_repair() {
    local pgid=$1
    local id
    for id in $OSDS; do
        set_config osd $id osd_scrub_auto_repair true || return 1
    done
    local last_scrub=$(get_last_scrub_stamp $pgid last_scrub_stamp query)
    [ -n "$last_scrub" ] || return 1
    timeout 60 ceph pg $pgid schedule-deep-scrub || return 1
    wait_for_scrub $pgid "$last_scrub"
}

# An automatic repair is as careful as one that an operator asks for.
function auto_repair_test() {
    local OSDS="0 1 2 3"
    local EC_PROFILE="k=2 m=2"
    local REPAIR=auto_repair
    local DAMAGED="lost0 noinfo1 noinfo2_lost3 bad1_lost3"
    repair_test $1 $2 bad1_lost3
}

function TEST_auto_repair_bluestore() {
    auto_repair_test $1 bluestore
}

function TEST_auto_repair_seastore() {
    auto_repair_test $1 seastore
}

# keep what this shard of the object undone has
function save_undone() {
    local dir=$1
    local shard=$2
    store_tool $dir $shard undone get-bytes $dir/undone.bytes$shard || return 1
    store_tool $dir $shard undone get-attr _ > $dir/undone.info$shard || return 1
    [ -s $dir/undone.bytes$shard -a -s $dir/undone.info$shard ] || return 1
}

# as if this shard had missed the writes since save_undone
function go_back_undone() {
    local dir=$1
    local shard=$2
    store_tool $dir $shard undone set-bytes $dir/undone.bytes$shard || return 1
    store_tool $dir $shard undone set-attr _ $dir/undone.info$shard || return 1
}

# The shard has the object info of the last write, but not all of the data.
function cut_undone() {
    local dir=$1
    local shard=$2
    store_tool $dir $shard undone get-bytes $dir/undone.whole || return 1
    head -c 4096 $dir/undone.whole > $dir/undone.cut || return 1
    store_tool $dir $shard undone set-bytes $dir/undone.cut || return 1
}

function lose_undone() {
    store_tool $1 $2 undone remove || return 1
}

# Two shards missed the last write, and are enough to rebuild the others. Of
# those, one is lost and one is damaged. A repair can only go back to the data
# before the last write. That is for an operator to decide.
function auto_repair_would_undo_write_test() {
    local dir=$1
    local OSDS="0 1 2 3"
    local EC_PROFILE="k=2 m=2"
    setup_cluster $dir $2 || return 1

    make_file $dir/before 64
    make_file $dir/undone 64
    timeout 120 rados -p $POOL put undone $dir/before || return 1
    with_shard_stopped $dir 2 save_undone || return 1
    with_shard_stopped $dir 3 save_undone || return 1
    timeout 120 rados -p $POOL put undone $dir/undone || return 1
    scrub_is_clean $dir pg_deep_scrub || return 1
    with_shard_stopped $dir 0 cut_undone || return 1
    with_shard_stopped $dir 1 lose_undone || return 1
    with_shard_stopped $dir 2 go_back_undone || return 1
    with_shard_stopped $dir 3 go_back_undone || return 1

    pg_deep_scrub $PG || return 1
    if ! expect_objects $dir undone; then
        echo "SETUP FAILED: the object is not damaged"
        return 1
    fi
    mark_log $dir
    auto_repair $PG || return 1
    local result=0
    local i
    for ((i = 0; i < 30; i++)); do
        new_log_lines $dir | \
            grep -q ':undone:head : not repaired automatically' && break
        sleep 1
    done
    if [ $i = 30 ]; then
        echo "WRONG undone: the log does not say that it is not repaired"
        result=1
    fi
    if new_log_lines $dir | grep 'Marked object .*:undone:head as missing'; then
        echo "WRONG undone: an automatic repair undoes the last write"
        result=1
    fi
    wait_for_clean || return 1
    expect_objects $dir undone || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_auto_repair_would_undo_write_bluestore() {
    auto_repair_would_undo_write_test $1 bluestore
}

function TEST_auto_repair_would_undo_write_seastore() {
    auto_repair_would_undo_write_test $1 seastore
}

# Shard 2 lacks an xattr and shard 1 has the wrong data, which only the parity
# in shard 2 shows. Rebuilding shard 2 would hide that and lose the data.
function hidden_damage_test() {
    local dir=$1
    local DAMAGED=bad1_noattr2
    repair_test $dir $2 $DAMAGED || return 1

    # with the right data in shard 1, shard 2 can be repaired
    with_shard_stopped $dir 1 restore_bad || return 1
    repair $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        expect_objects $dir > /dev/null && break
        sleep 5
    done
    scrub_is_clean $dir pg_deep_scrub || return 1
    read_without_each_shard $dir $DAMAGED good || return 1
    no_osd_crashed $dir || return 1
}

function TEST_hidden_damage_bluestore() {
    hidden_damage_test $1 bluestore
}

function TEST_hidden_damage_seastore() {
    hidden_damage_test $1 seastore
}

# Generations of rollback objects are versions of the PG: the first is that of
# a write long ago, the second that of a write still to come.
OLD_GENERATION=2
NEW_GENERATION=1000000

function plant_rollback_objects() {
    local dir=$1
    local shard=$2
    local object=$(store_tool $dir $shard --op list obj | grep '"oid"')
    [ $(wc -l <<< "$object") = 1 ] || return 1
    local generation
    for generation in $OLD_GENERATION $NEW_GENERATION; do
        store_tool $dir $shard \
            "$(jq -c ".[1].generation = $generation" <<< "$object")" \
            set-bytes $dir/data.4 || return 1
    done
    expect_generations $dir $shard $OLD_GENERATION $NEW_GENERATION
}

# expect_generations <dir> <shard> <generation>...
#
# Expect the object obj and these rollback objects of it.
function expect_generations() {
    local dir=$1
    local shard=$2
    shift 2
    local found=$(store_tool $dir $shard --op list obj | grep '"oid"' | \
        jq -r '.[1].generation // 0' | sort -n | xargs)
    if [ "$found" != "0 $*" ]; then
        echo "WRONG shard $shard: the generations are '$found', not '0 $*'"
        return 1
    fi
}

function only_new_generation() {
    expect_generations $1 $2 $NEW_GENERATION
}

# A scrub removes the rollback objects that no write needs any more, from all
# shards.
function old_rollback_objects_test() {
    local dir=$1
    setup_cluster $dir $2 || return 1
    make_file $dir/data.4 4
    local name
    for name in 0 1 2 3 4 5 6 7 obj; do
        timeout 120 rados -p $POOL put $name $dir/data.4 || return 1
    done
    local shard
    for shard in 0 1 2; do
        with_shard_stopped $dir $shard plant_rollback_objects || return 1
    done
    # so that every shard has seen a write commit since it started
    timeout 120 rados -p $POOL put last $dir/data.4 || return 1
    sleep 5

    scrub_is_clean $dir pg_scrub || return 1
    local result=0
    for shard in 0 1 2; do
        with_shard_stopped $dir $shard only_new_generation || result=1
    done
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_old_rollback_objects_bluestore() {
    old_rollback_objects_test $1 bluestore
}

function TEST_old_rollback_objects_seastore() {
    old_rollback_objects_test $1 seastore
}

# A monitor stops before it has answered to what an OSD sent for the cluster
# log. The OSD must send it again.
function TEST_cluster_log_and_monitor_stop() {
    local dir=$1
    local OSD_ARGS=--debug-monc=20
    local DAMAGED=lost1
    setup_cluster $dir bluestore || return 1
    make_file $dir/data.64 64
    timeout 120 rados -p $POOL put $DAMAGED $dir/data.64 || return 1
    with_shard_stopped $dir 1 damage_named || return 1

    local message="$PG scrub [0-9]* errors"
    mark_log $dir
    kill -STOP $(cat $dir/mon.a.pid) || return 1
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.${ACTING[0]}) \
        scrub $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        new_log_lines $dir | grep "will send .*$message" && break
        sleep 1
    done
    if [ $i = 60 ]; then
        echo "SETUP FAILED: the OSD has not sent the message"
        return 1
    fi
    kill_daemons $dir KILL mon.a || return 1
    activate_mon $dir a --osd_pool_default_crimson=true || return 1

    in_cluster_log "$message" || return 1
    no_osd_crashed $dir || return 1
}

# There can be more to say than fits into one message to the monitor. The rest
# must follow as soon as the monitor has acknowledged the first message, not
# one message with each tick of the monitor client, which is every 10 seconds.
function TEST_cluster_log_many_messages() {
    local dir=$1
    local OSD_ARGS="--mon_client_max_log_entries_per_message=1 --debug-monc=20"
    local DAMAGED=$(printf 'obj%d_lost1 ' {1..12})
    setup_cluster $dir bluestore || return 1
    make_file $dir/data.64 64
    local name
    for name in $DAMAGED; do
        timeout 120 rados -p $POOL put $name $dir/data.64 || return 1
    done
    with_shard_stopped $dir 1 damage_named || return 1

    # an entry for each object, and then this one
    pg_scrub $PG || return 1
    local errors=$(scrub_errors)
    if [ "$errors" -lt 12 ]; then
        echo "SETUP FAILED: the scrub found $errors errors"
        return 1
    fi
    in_cluster_log "$PG scrub [0-9]* errors" || return 1
    no_osd_crashed $dir || return 1
}

# wait_for_state <pattern>: that the state of the PG matches this
function wait_for_state() {
    local i state
    for ((i = 0; i < 120; i++)); do
        state=$(timeout 30 ceph pg $PG query | jq -r .state) || return 1
        [[ $state == $1 ]] && return 0
        sleep 1
    done
    echo "SETUP FAILED: the PG is $state, not $1"
    return 1
}

# A PG that still misses data can not be scrubbed. The operator is told.
function TEST_refused_request() {
    local dir=$1
    setup_cluster $dir bluestore || return 1
    make_file $dir/data.64 64
    timeout 120 rados -p $POOL put obj $dir/data.64 || return 1
    ceph osd set norecover || return 1
    stop_osd $dir ${ACTING[2]} || return 1
    wait_for_state "active*undersized*" || return 1
    timeout 120 rados -p $POOL put obj $dir/data.64 || return 1
    start_osd ${ACTING[2]} || return 1
    wait_for_state "active+*recover*" || return 1

    if timeout 60 ceph tell $PG scrub > $dir/out 2>&1; then
        echo "WRONG: the scrub was accepted"
        cat $dir/out
        return 1
    fi
    if ! grep 'was not clean' $dir/out; then
        echo "WRONG: the answer does not say why: $(tail -1 $dir/out)"
        return 1
    fi
    ceph pg deep-scrub $PG || return 1
    in_cluster_log "pg $PG.*: deep-scrub request refused: .*was not clean" \
        info || return 1

    ceph osd unset norecover || return 1
    wait_for_clean || return 1
    ceph tell $PG scrub || return 1
    scrub_is_clean $dir pg_deep_scrub || return 1
    no_osd_crashed $dir || return 1
}

# If only an OSD is missing, the scrub has to wait for it. The operator is
# told, and does not have to ask again.
function TEST_waiting_request() {
    local dir=$1
    setup_cluster $dir bluestore || return 1
    make_file $dir/data.64 64
    timeout 120 rados -p $POOL put obj $dir/data.64 || return 1
    stop_osd $dir ${ACTING[2]} || return 1
    wait_for_state "active*undersized*" || return 1
    sleep 5

    if ! timeout 60 ceph tell $PG scrub > $dir/out 2>&1; then
        echo "WRONG: the scrub was refused: $(tail -1 $dir/out)"
        return 1
    fi
    if ! grep 'waiting_because.*is not clean' $dir/out; then
        echo "WRONG: the answer does not say that the scrub has to wait"
        cat $dir/out
        return 1
    fi
    local last_scrub=$(get_last_scrub_stamp $PG last_deep_scrub_stamp)
    ceph pg deep-scrub $PG || return 1
    in_cluster_log "pg $PG.*: deep-scrub request has to wait: .*is not clean" \
        info || return 1

    start_osd ${ACTING[2]} || return 1
    wait_for_clean || return 1
    if ! wait_for_scrub $PG "$last_scrub" last_deep_scrub_stamp; then
        echo "WRONG: the deep scrub did not run"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# An OSD that starts compares the log of each PG with the PG's info, and
# reports a difference in the cluster log. There is none here.
function restart_test() {
    local dir=$1
    setup_cluster $dir $2 || return 1
    make_file $dir/data.64 64
    timeout 120 rados -p $POOL put obj $dir/data.64 || return 1

    local id
    for id in $OSDS; do
        stop_osd $dir $id || return 1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    # the OSD sends its messages with each tick of the monitor client, every
    # mon_client_ping_interval (10 seconds)
    sleep 15
    timeout 60 ceph log last 1000 error cluster > $dir/errors || return 1
    if grep mismatch $dir/errors; then
        echo "WRONG: the PG log and info are fine"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

function TEST_restart_bluestore() {
    restart_test $1 bluestore
}

function TEST_restart_seastore() {
    restart_test $1 seastore
}

main ec-scrub "$@"
