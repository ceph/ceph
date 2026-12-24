#!/usr/bin/env bash
# A write to an EC pool that only some of the shards applied must be undone
# on the shards that did, once the PG has peered again: the PG log says how.
# A write that every shard applied must be kept, and what was kept to undo
# it must go.
#
# To get such a write without any help from the OSDs: stop the shards that
# must miss it with SIGSTOP, send it, wait until the other shards have
# committed it, then kill every OSD with SIGKILL. The stopped ones never get
# to read it from their sockets.
#
# A write that does not touch a data shard completes without it. The shard
# then looks as if it had missed the write, but the write must be kept.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-rollback.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7223" # git grep '\<7223\>' : there must be only one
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
OSD_ARGS=
# The first 16 KiB of an object are on shard 0, the next on shard 1. Where shard
# 1 is stopped, the writes below must not need it.
EC_PROFILE="k=2 m=1 stripe_unit=16K"
# writes that complete while some shards are stopped
KEPT_WRITES=
# Set: only the primary and the shards that missed the writes die, and the
# primary does not come back before the first check.
PRIMARY_LOST=
# Set: an OSD without the PG takes the place of the primary.
PRIMARY_MOVES=

# Crimson OSDs $OSDS on object store $2 and an EC pool with one PG, so that
# all objects have the same primary and one log.
function setup_cluster() {
    local dir=$1
    local store=$2

    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
        store_args+=(--seastore-device-size=8G)
    fi
    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # A stopped shard does not renew the read lease. It must not run out
        # during a test: all requests would wait then.
        run_crimson_osd $dir $id "${store_args[@]}" $OSD_ARGS \
            --crimson-reactor-backend=epoll --debug-osd=20 \
            --osd_pool_default_read_lease_ratio=10 || return 1
    done
    ceph osd erasure-code-profile set ecprofile $EC_PROFILE \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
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

# Wait for each to boot: with nodown set, the map calls it up all along.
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
        echo "an OSD crashed"
        return 1
    fi
}

function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# interrupted_writes <dir> <positions> <function>...
#
# Run each function in the background: each sends one write. The shards at
# the given positions of the acting set ("0" is the primary) apply the
# writes, in this order. The others never see them. No client may get a
# reply: the first write must need a shard that does not apply it.
#
# Before that, run the functions in $KEPT_WRITES. These writes must complete.
#
# Afterwards all OSDs are up, except the one named in $lost, which the caller
# must declare. It is empty unless $PRIMARY_LOST is set.
function interrupted_writes() {
    local dir=$1
    local positions=$2
    shift 2

    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]}
    [ $primary = $(get_primary $POOL obj) ] || return 1
    local -a appliers=() frozen=()
    local i
    for i in ${!acting[@]}; do
        if [[ " $positions " == *" $i "* ]]; then
            appliers+=(${acting[$i]})
        else
            frozen+=(${acting[$i]})
        fi
    done
    echo "acting ${acting[*]}, applied by ${appliers[*]}, not by ${frozen[*]}"

    save_command_lines $dir
    ceph osd set noout || return 1
    # the stopped OSDs miss their heartbeats
    ceph osd set nodown || return 1
    # let the roll-forward of earlier writes finish
    sleep 5

    local id
    for id in ${frozen[@]}; do
        kill -STOP $(cat $dir/osd.$id.pid) || return 1
    done
    local -a clients=()
    local result=0
    local func
    for func in $KEPT_WRITES; do
        # at least the last one is not rolled forward yet when the OSDs die
        sleep 3
        if ! (export -f $func; timeout 60 bash -c "POOL=$POOL; $func $dir"); then
            echo "$func: it needs a shard that is stopped"
            result=1
        fi
    done
    for func in "$@"; do
        local before=$(commits $dir $primary)
        $func $dir &
        clients+=($!)
        for ((i = 0; i < 100; i++)); do
            [ $(commits $dir $primary) -gt $before ] && break
            sleep 0.2
        done
        if [ $i = 100 ]; then
            echo "$func: the primary did not commit it"
            result=1
        fi
    done
    # the other shards that apply the writes: a write can skip a shard, so
    # there is no number to wait for
    sleep 2
    # The stopped OSDs first: a client must not see its write complete, and
    # must not send it again after the restart.
    for id in ${frozen[@]}; do
        kill -KILL $(cat $dir/osd.$id.pid)
    done
    for id in ${clients[@]}; do
        if ! kill -KILL $id; then
            echo "a client got a reply"
            result=1
        fi
    done
    if [ -n "$PRIMARY_LOST" ]; then
        lost=$primary
        kill -KILL $(cat $dir/osd.$lost.pid)
    else
        for id in ${appliers[@]}; do
            kill -KILL $(cat $dir/osd.$id.pid)
        done
    fi
    wait ${clients[@]} 2>/dev/null
    [ $result = 0 ] || return 1

    if [ -n "$lost" ]; then
        start_osds ${frozen[@]} || return 1
        ceph osd unset nodown || return 1
        ceph osd down --definitely-dead $lost || return 1
        wait_for_osd down $lost || return 1
        wait_for_peered || return 1
    elif [ -n "$PRIMARY_MOVES" ]; then
        local spare
        for id in $OSDS; do
            [[ " ${acting[*]} " == *" $id "* ]] || spare=$id
        done
        ceph osd pg-upmap-items $(get_pg $POOL obj) $primary $spare || return 1
        # The old primary first: the PG must see it when it peers for the last
        # time, which is when the other shards are back.
        start_osds ${appliers[@]} || return 1
        start_osds ${frozen[@]} || return 1
        ceph osd unset nodown || return 1
    else
        start_osds $OSDS || return 1
        ceph osd unset nodown || return 1
    fi
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=$2 2>/dev/null
}

# One object for each kind of write. $dir/<object>.old holds what it has
# before the write. 64 KiB is two whole stripes and more on a 16 KiB chunk.
OBJECTS="full part append trunc remove attrs snapped"

function make_objects() {
    local dir=$1
    local name
    for name in $OBJECTS; do
        make_file $dir/$name.old 64
        timeout 120 rados -p $POOL put $name $dir/$name.old || return 1
        timeout 120 rados -p $POOL setxattr $name colour old || return 1
    done
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    # the write to "snapped" makes a clone; the others must not
    for name in full part append trunc remove attrs; do
        make_file $dir/$name.old 64
        timeout 120 rados -p $POOL put $name $dir/$name.old || return 1
    done
    make_file $dir/new.64 64
    make_file $dir/new.4 4
}

function write_full()    { exec rados -p $POOL put full $1/new.64; }
function write_part()    { exec rados -p $POOL put part $1/new.4 --offset 8192; }
function write_append()  { exec rados -p $POOL append append $1/new.64; }
function write_trunc()   { exec rados -p $POOL truncate trunc 5000; }
function write_remove()  { exec rados -p $POOL rm remove; }
function write_attrs()   { exec rados -p $POOL setxattr attrs colour new; }
function write_create()  { exec rados -p $POOL put created $1/new.64; }
function write_snapped() { exec rados -p $POOL put snapped $1/new.64; }
WRITES="write_full write_part write_append write_trunc write_remove write_attrs write_create write_snapped"

# is_gone <object>: another error than ENOENT does not say that
function is_gone() {
    local oid=$1
    local err
    if err=$(timeout 60 rados -p $POOL stat $oid 2>&1 > /dev/null); then
        echo "WRONG $oid: it exists"
        return 1
    fi
    if [[ "$err" != *'(2) No such file or directory'* ]]; then
        echo "WRONG $oid: not ENOENT, but '${err:-a timeout}'"
        return 1
    fi
}

# Every object is as it was before the interrupted writes. Look at all of
# them before failing: which ones are wrong says what is broken.
function check_old() {
    local dir=$1
    local result=0
    local name
    for name in $OBJECTS; do
        rm -f $dir/$name.out
        if ! timeout 60 rados -p $POOL get $name $dir/$name.out; then
            echo "WRONG $name: cannot read it"
            result=1
            # do not wait for the timeout of every other read
            no_osd_crashed $dir || return 1
        elif ! cmp $dir/$name.old $dir/$name.out; then
            echo "WRONG $name: not the old data"
            result=1
        fi
        local colour=$(timeout 60 rados -p $POOL getxattr $name colour)
        if [ "$colour" != old ]; then
            echo "WRONG $name: xattr is '$colour'"
            result=1
        fi
    done
    is_gone created || result=1
    if ! timeout 60 rados -p $POOL listsnaps snapped > $dir/snaps ||
            grep '^[0-9]' $dir/snaps; then
        echo "WRONG snapped: it still has a clone, or cannot be listed"
        result=1
    fi
    if [ -n "$KEPT_WRITES" ]; then
        check_kept $dir || result=1
    fi
    return $result
}

# 4 KiB in the first chunk of a stripe: only that data shard and the parity
# take part. The last one follows another write to the same object.
KEPT_OBJECTS="kept1 kept2 kept3"
function write_kept1() { exec rados -p $POOL put kept1 $1/new.4 --offset 8192; }
function write_kept2() { exec rados -p $POOL put kept2 $1/new.4 --offset 32768; }
function write_kept3() { exec rados -p $POOL put kept3 $1/new.4 --offset 4096; }
function write_kept3_again() { exec rados -p $POOL put kept3 $1/new.4 --offset 40960; }

function make_kept_objects() {
    local dir=$1
    local name
    for name in $KEPT_OBJECTS; do
        make_file $dir/$name.new 64
        timeout 120 rados -p $POOL put $name $dir/$name.new || return 1
    done
    # what they have after the writes
    patch_file $dir/kept1.new $dir/new.4 8 || return 1
    patch_file $dir/kept2.new $dir/new.4 32 || return 1
    patch_file $dir/kept3.new $dir/new.4 4 || return 1
    patch_file $dir/kept3.new $dir/new.4 40 || return 1
}

# patch_file <file> <data> <offset in KiB>
function patch_file() {
    dd if=$2 of=$1 bs=1024 seek=$3 conv=notrunc 2>/dev/null
}

function check_kept() {
    local dir=$1
    local result=0
    local name
    for name in $KEPT_OBJECTS; do
        rm -f $dir/$name.out
        if ! timeout 60 rados -p $POOL get $name $dir/$name.out; then
            echo "WRONG $name: cannot read it"
            result=1
            # do not wait for the timeout of every other read
            no_osd_crashed $dir || return 1
        elif ! cmp $dir/$name.new $dir/$name.out; then
            echo "WRONG $name: a completed write is lost"
            result=1
        fi
    done
    return $result
}

# With each OSD down in turn, so that every shard's data is used
function check_old_on_every_shard() {
    local dir=$1
    local result=0
    check_old $dir || result=1
    ceph osd set noout || return 1
    local id
    for id in $OSDS; do
        echo "without osd.$id"
        kill_daemons $dir KILL osd.$id || return 1
        ceph osd down --definitely-dead $id || return 1
        wait_for_osd down $id || return 1
        wait_for_peered || return 1
        check_old $dir || result=1
        start_osds $id || return 1
        wait_for_clean || return 1
    done
    ceph osd unset noout || return 1
    return $result
}

# Stop the OSDs and look in their stores for objects kept to undo a write.
function no_rollback_objects() {
    local dir=$1
    local store=$2
    local tool=ceph-objectstore-tool
    [ $store = seastore ] && tool=crimson-objectstore-tool

    # let the roll-forward of the last writes finish
    sleep 5
    kill_daemons $dir TERM osd || return 1
    local result=0
    local id
    for id in $OSDS; do
        $tool --type $store --data-path $dir/$id --op list > $dir/list.$id || return 1
        if ! grep -q '"oid"' $dir/list.$id; then
            echo "osd.$id: nothing listed"
            return 1
        fi
        if grep '"generation"' $dir/list.$id; then
            echo "WRONG osd.$id: rollback objects are left"
            result=1
        fi
    done
    return $result
}

function rollback_test() {
    local dir=$1
    local store=$2
    local positions=$3

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about rollback"
        return 1
    fi
    make_objects $dir || return 1
    if [ -n "$KEPT_WRITES" ]; then
        make_kept_objects $dir || return 1
    fi
    local lost=
    interrupted_writes $dir "$positions" $WRITES || return 1
    local result=0
    if [ -n "$lost" ]; then
        echo "without osd.$lost, which was the primary"
        check_old $dir || result=1
        start_osds $lost || return 1
    fi
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    check_old_on_every_shard $dir || result=1
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    # the PG takes the same writes now
    local func
    for func in $WRITES; do
        (export -f $func; timeout 120 bash -c "POOL=$POOL; $func $dir") || return 1
    done
    timeout 120 rados -p $POOL get full $dir/full.out || return 1
    cmp $dir/new.64 $dir/full.out || return 1
    timeout 120 rados -p $POOL get snapped $dir/snapped.out -s snap1 || return 1
    cmp $dir/snapped.old $dir/snapped.out || return 1
    no_osd_crashed $dir || return 1
    no_rollback_objects $dir $store || return 1
}

function TEST_rollback_primary_only_bluestore() {
    rollback_test $1 bluestore "0"
}

function TEST_rollback_primary_only_seastore() {
    rollback_test $1 seastore "0"
}

# with chunks of 4 KiB, so that more of the writes touch both data shards
function no_parity_test() {
    local EC_PROFILE="k=2 m=1 stripe_unit=4K"
    rollback_test $1 $2 "0 1"
}

function TEST_rollback_no_parity_bluestore() {
    no_parity_test $1 bluestore
}

function TEST_rollback_no_parity_seastore() {
    no_parity_test $1 seastore
}

function TEST_rollback_no_shard_1_bluestore() {
    rollback_test $1 bluestore "0 2"
}

function TEST_rollback_no_shard_1_seastore() {
    rollback_test $1 seastore "0 2"
}

# The second data shard misses writes that completed without it, and then
# writes that did not complete: keep the first and undo the others.
function kept_and_rollback_test() {
    # do not read the second data shard to work out the parity
    local OSD_ARGS=--ec-pdw-write-mode=2
    local KEPT_WRITES="write_kept1 write_kept2 write_kept3 write_kept3_again"
    rollback_test $1 $2 "0 2"
}

function TEST_kept_and_rollback_bluestore() {
    kept_and_rollback_test $1 bluestore
}

function TEST_kept_and_rollback_seastore() {
    kept_and_rollback_test $1 seastore
}

# The primary dies and stays down. The other shard that applied the writes
# keeps running, so it has to undo them without a restart, and the PG can
# serve reads again before the old primary is back.
function lost_primary_test() {
    local OSDS="0 1 2 3"
    local EC_PROFILE="k=2 m=2 stripe_unit=16K"
    local PRIMARY_LOST=yes
    rollback_test "$@"
}

# a data shard, which is never the primary
function TEST_rollback_lost_primary_data_bluestore() {
    lost_primary_test $1 bluestore "0 1"
}

function TEST_rollback_lost_primary_data_seastore() {
    lost_primary_test $1 seastore "0 1"
}

# the first parity shard, which becomes the primary
function TEST_rollback_lost_primary_parity_bluestore() {
    lost_primary_test $1 bluestore "0 2"
}

function TEST_rollback_lost_primary_parity_seastore() {
    lost_primary_test $1 seastore "0 2"
}

# many.py write|check <pool> <file> <number of objects>: at once, each object
# has what is in the file
function make_many_client() {
    cat > $1/many.py <<'EOF_CLIENT'
import sys
import rados

action, pool, path, count = sys.argv[1:]
names = [f'many{i}' for i in range(int(count))]
with open(path, 'rb') as f:
    data = f.read()
cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(pool)
if action == 'write':
    writes = [ioctx.aio_write_full(name, data) for name in names]
    for write in writes:
        write.wait_for_complete()
    sys.exit(any(write.get_return_value() for write in writes))

wrong = 0
for name in names:
    try:
        what = '' if ioctx.read(name, 2 * len(data)) == data else 'not the data'
    except rados.Error as e:
        what = str(e)
    if what:
        print(f'WRONG {name}: {what}')
        wrong = 1
sys.exit(wrong)
EOF_CLIENT
}

function write_many() { exec python3 $1/many.py write $POOL $1/new.64 60; }

# The old primary has writes to undo, but does not belong to the PG any more.
# The new one is empty, and the old one is the only OSD that has its shard. So
# it recovers all objects from there, and that must not read what the writes
# made of them: the old primary has a lot to undo, while the other shards have
# nothing and are ready at once.
function stray_source_test() {
    local dir=$1
    local store=$2
    local OSDS="0 1 2 3"
    local PRIMARY_MOVES=yes

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about rollback"
        return 1
    fi
    ceph balancer off || return 1
    make_file $dir/old.64 64
    make_file $dir/new.64 64
    make_many_client $dir
    timeout 120 python3 $dir/many.py write $POOL $dir/old.64 60 || return 1
    local -a before=($(get_osds $POOL obj))

    local lost=
    interrupted_writes $dir "0" write_many || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    local -a after=($(get_osds $POOL obj))
    echo "acting ${before[*]}, then ${after[*]}"
    if [[ " ${after[*]} " == *" ${before[0]} "* ]] ||
            [ "${before[*]:1}" != "${after[*]:1}" ]; then
        echo "SETUP FAILED: the PG did not move as it should"
        return 1
    fi
    if ! grep -q 'handle_rep_read_op: tid=.* to_read={.*:::many' \
            $dir/osd.${before[0]}.log; then
        echo "SETUP FAILED: nothing was recovered from osd.${before[0]}"
        return 1
    fi
    echo "$(grep -c 'waiting until this shard has activated' \
        $dir/osd.${before[0]}.log) sub-reads came before it had undone the writes"

    local result=0
    timeout 120 python3 $dir/many.py check $POOL $dir/old.64 60 || result=1
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    timeout 120 python3 $dir/many.py write $POOL $dir/new.64 60 || return 1
    timeout 120 python3 $dir/many.py check $POOL $dir/new.64 60 || return 1
    no_osd_crashed $dir || return 1
}

function TEST_rollback_stray_source_bluestore() {
    stray_source_test $1 bluestore
}

function TEST_rollback_stray_source_seastore() {
    stray_source_test $1 seastore
}

# Writes that completed stay after every OSD was killed, and leave nothing.
function rollforward_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about rollback"
        return 1
    fi
    make_objects $dir || return 1
    save_command_lines $dir
    ceph osd set noout || return 1
    local func
    for func in $WRITES; do
        (export -f $func; timeout 120 bash -c "POOL=$POOL; $func $dir") || return 1
    done
    local id
    for id in $OSDS; do
        kill -KILL $(cat $dir/osd.$id.pid)
    done
    start_osds $OSDS || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1

    cp $dir/part.old $dir/part.new
    dd if=$dir/new.4 of=$dir/part.new bs=1024 seek=8 conv=notrunc || return 1
    cat $dir/append.old $dir/new.64 > $dir/append.new
    head -c 5000 $dir/trunc.old > $dir/trunc.new
    cp $dir/new.64 $dir/full.new
    cp $dir/new.64 $dir/created.new
    cp $dir/new.64 $dir/snapped.new
    local name
    for name in full part append trunc created snapped; do
        timeout 120 rados -p $POOL get $name $dir/$name.out || return 1
        cmp $dir/$name.new $dir/$name.out || return 1
    done
    [ "$(timeout 120 rados -p $POOL getxattr attrs colour)" = new ] || return 1
    is_gone remove || return 1
    no_osd_crashed $dir || return 1
    no_rollback_objects $dir $store || return 1
}

function TEST_rollforward_bluestore() {
    rollforward_test $1 bluestore
}

function TEST_rollforward_seastore() {
    rollforward_test $1 seastore
}

# The snapshot goes at once. What waits is that the PG trims it. This keeps
# running, as interrupted_writes() expects it.
function write_rmsnap() { rados -p $POOL rmsnap snap1 && exec sleep 600; }

# trimmed <dir>: snap1 is gone from the clones of both objects
function trimmed() {
    local dir=$1
    timeout 60 rados -p $POOL listsnaps deleted > $dir/deleted.snaps || return 1
    timeout 60 rados -p $POOL listsnaps kept > $dir/kept.snaps || return 1
    ! grep -q '^[0-9]' $dir/deleted.snaps &&
        awk '$1 ~ /^[0-9]+$/ {n = split($2, snaps, ",")} END {exit n != 1}' $dir/kept.snaps
}

# The trim of a snapshot removes a clone, and takes the snapshot from a clone
# that has another one, too. If that is undone, the snap mapper must know the
# clones again, or the PG never finds them when it trims the snapshot the next
# time.
function rollback_of_a_trim_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about rollback"
        return 1
    fi
    make_file $dir/old 64
    make_file $dir/new 64
    timeout 120 rados -p $POOL put deleted $dir/old || return 1
    timeout 120 rados -p $POOL put kept $dir/old || return 1
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    timeout 120 rados -p $POOL put deleted $dir/new || return 1
    timeout 120 rados -p $POOL mksnap snap2 || return 1
    timeout 120 rados -p $POOL put kept $dir/new || return 1
    if ! timeout 60 rados -p $POOL listsnaps kept | grep '^[0-9]' | grep -q ,; then
        echo "SETUP FAILED: the clone does not have both snapshots"
        return 1
    fi

    local lost=
    # all but the second data shard
    interrupted_writes $dir "0 2" write_rmsnap || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    local result=0
    local i
    for ((i = 0; i < 60; i++)); do
        no_osd_crashed $dir || return 1
        trimmed $dir && break
        sleep 2
    done
    cat $dir/deleted.snaps $dir/kept.snaps
    if [ $i = 60 ]; then
        echo "WRONG snap1 is not trimmed"
        result=1
    elif [ $(cat $dir/osd.*.log | grep -c ':::deleted:.* \.\.\. deleting') -lt 2 ]; then
        echo "SETUP FAILED: the trim was not undone"
        result=1
    fi
    if ! timeout 120 rados -p $POOL get kept $dir/kept.out -s snap2 ||
            ! cmp $dir/old $dir/kept.out; then
        echo "WRONG kept at snap2: not the right data"
        result=1
    fi
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_rollback_of_a_trim_bluestore() {
    rollback_of_a_trim_test $1 bluestore
}

function TEST_rollback_of_a_trim_seastore() {
    rollback_of_a_trim_test $1 seastore
}

main ec-rollback "$@"
