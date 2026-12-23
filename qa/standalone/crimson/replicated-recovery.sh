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
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7299" # git grep '\<7299\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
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
        run_store_osd $dir $id $OSD_ARGS --debug-osd=20 || return 1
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
    store_op $dir $id --force "$@"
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
# be deleted. The primary has to recover all others before it gives up.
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
    put_objects $dir $(seq -f obj%g 1 20) || return 1
    stop_osd $dir $source || return 1
    store_tool $dir $source lost remove || return 1
    start_osd $source || return 1
    start_osd $p || return 1

    wait_for_pg_state recovery_unfound || return 1
    timeout 60 ceph pg $PG list_unfound | jq -e '.num_unfound == 1' || return 1
    if ! timeout 60 ceph pg $PG list_unfound | jq -e '.num_missing == 1'; then
        echo "WRONG: other objects were not recovered"
        return 1
    fi
    same_data $dir/kept.data kept || return 1
    timeout 120 ceph pg $PG mark_unfound_lost delete || return 1
    wait_for_clean || return 1
    is_gone lost || return 1
    # a new object of the same name
    put_objects $dir lost || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# An OSD misses the write that removes a range of omap keys, and has to remove
# them when it is back.
function TEST_recovery_of_removed_omap_range() {
    local dir=$1

    setup_cluster $dir || return 1
    local key
    for key in a b c d; do
        timeout 120 rados -p $POOL setomapval obj $key value || return 1
    done
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} replica=${acting[1]}
    stop_osd $dir $replica || return 1
    wait_for_peered || return 1
    timeout 120 python3 - $POOL <<'EOF' || return 1
import sys
import rados

cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
with cluster.open_ioctx(sys.argv[1]) as ioctx, rados.WriteOpCtx() as op:
    ioctx.remove_omap_range2(op, 'b', 'd')
    ioctx.operate_write_op(op, 'obj')
cluster.shutdown()
EOF
    start_osd $replica || return 1
    wait_for_clean || return 1

    local result=0
    local id keys
    for id in $p $replica; do
        stop_osd $dir $id || return 1
        wait_for_peered || return 1
        keys=$(timeout 120 rados -p $POOL listomapkeys obj | xargs)
        if [ "$keys" != "a d" ]; then
            echo "WRONG without osd.$id: the omap keys are $keys, not a d"
            result=1
        fi
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || return 1
    return $result
}

# The only OSD that has an object goes down when a part of it has been pulled.
# It is not in the acting set, so the interval goes on, and the primary has to
# end the recovery by itself. It gets the object when the OSD is back.
function TEST_only_source_goes_down_during_pull() {
    local dir=$1

    local OSDS="0 1"
    # 1920 answers for the object below. SeaStore has a limit of 16 MB.
    local OSD_ARGS="--osd-recovery-max-chunk=8192"
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL obj))
    local source=${acting[0]} p=${acting[1]}
    echo "acting ${acting[*]}: only osd.$source gets the object"
    stop_osd $dir $p || return 1
    wait_for_peered || return 1
    make_file $dir/big.data 15360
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

    # no small steps any more: each of them can take a tenth of a second
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$p) \
        config set osd_recovery_max_chunk 8388608 || return 1
    start_osd $source --osd-recovery-max-chunk=8388608 || return 1
    wait_for_clean || return 1
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

# The only OSD that has the objects is marked down while the primary writes what
# it got from it. It is still running, so it comes up again, and is marked down
# again. The primary must neither pull an object again that it has already, nor
# forget the pull that it is still working on.
function TEST_source_marked_down_while_answers_are_applied() {
    local dir=$1

    local OSDS="0 1"
    # Many pulls at a time, and each has one answer. An OSD that is marked down
    # often stops.
    local OSD_ARGS="--osd-recovery-max-single-start=50 --osd-max-markdown-count=1000"
    # or the OSD that has the objects is made the primary
    OSD_ARGS+=" --osd-force-auth-primary-missing-objects=100000"
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL obj))
    local source=${acting[0]} p=${acting[1]}
    echo "acting ${acting[*]}: only osd.$source gets the objects"
    stop_osd $dir $p || return 1
    wait_for_peered || return 1
    timeout 300 rados -p $POOL bench 120 write -b 16384 -t 32 \
        --max-objects 4000 --no-cleanup --run-name many > /dev/null || return 1

    # see TEST_only_source_goes_down_during_pull
    ceph osd pool set $POOL size 1 --yes-i-really-mean-it || return 1
    ceph osd out $source || return 1
    start_osd $p --osd-max-backfills=0 || return 1
    wait_for_pg_state recovery_wait || return 1
    if [ "$(get_osds $POOL obj)" != $p ]; then
        echo "SETUP FAILED: acting is $(get_osds $POOL obj), not $p"
        return 1
    fi
    set_max_backfills 1 || return 1
    local round
    for ((round = 0; round < 40; round++)); do
        ceph osd down $source || return 1
        wait_for_osd up $source || return 1
        no_osd_crashed $dir || return 1
        [[ "$(pg_state)" == *clean* ]] && break
    done
    local hits=$(grep -c 'is down, its answer for .* is being applied' $dir/osd.$p.log)
    echo "$round rounds: osd.$source went down while $hits answers were being applied"
    if ! wait_for_clean; then
        echo "WRONG: the recovery does not end"
        no_osd_crashed $dir
        return 1
    fi
    check_objects $dir || return 1
    # this compares the data
    if ! timeout 300 rados -p $POOL bench 120 seq -t 16 --run-name many > $dir/seq.out; then
        tail -20 $dir/seq.out
        echo "WRONG: an object is not there, or has not the right data"
        return 1
    fi
    no_osd_crashed $dir || return 1
    if [ $hits = 0 ]; then
        echo "SETUP FAILED: no answer was being applied: this test says nothing"
        return 1
    fi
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
    local name i
    for name in $DAMAGED; do
        if timeout 60 rados -p $POOL get $name $dir/out 2> $dir/err ||
                ! grep -q '(5) Input/output error' $dir/err; then
            echo "WRONG $name: the client did not get EIO"
            cat $dir/err
            result=1
        fi
        # nor may a new object take its place
        if timeout 60 rados -p $POOL create $name 2> $dir/err ||
                ! grep -q '(5) Input/output error' $dir/err; then
            echo "WRONG $name: a create did not get EIO"
            cat $dir/err
            result=1
        fi
        for ((i = 0; i < 30; i++)); do
            timeout 60 ceph log last 1000 error cluster |
                grep -q ":$name:head found damaged .* on the primary" && break
            sleep 1
        done
        if [ $i = 30 ]; then
            echo "WRONG $name: the cluster log does not tell of the damage"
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

# The primary misses the objects, and the OSD that it asks first has damaged
# copies of them. That one has to answer nevertheless, and the primary has to ask
# the third one. Clients wait for that.
function TEST_recovery_from_damaged_source() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL obj))
    # the primary asks the OSD with the lowest number
    local p=${acting[0]} source=${acting[1]}
    [ ${acting[2]} -lt $source ] && source=${acting[2]}
    echo "acting ${acting[*]}: osd.$p has no copy, osd.$source the damage"
    stop_osd $dir $p || return 1
    wait_for_peered || return 1
    put_objects $dir $DAMAGED || return 1
    sleep 5
    stop_osd $dir $source || return 1
    damage_copies $dir $source || return 1
    start_osd $source || return 1
    wait_for_peered || return 1

    start_osd $p || return 1
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
    local name
    for name in $DAMAGED; do
        if ! grep -q "does not have .*:$name:head, failing the pull" \
                $dir/osd.$p.log; then
            echo "SETUP FAILED: osd.$p did not pull $name from osd.$source"
            return 1
        fi
    done
    wait_for_clean || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# As before, but the other OSD is a backfill target.
function TEST_backfill_with_damaged_primary() {
    local dir=$1

    local OSDS="0 1 2 3"
    local SIZE=3
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    # the last ones are there to move the log on
    put_objects $dir kept1 kept2 $DAMAGED $(seq -f obj%g 1 10) || return 1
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
    wait_until_moved $POOL $away || return 1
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

# copies_with_errors <dir>: what the last scrub found, one line for each copy
function copies_with_errors() {
    local dir=$1
    timeout 120 rados list-inconsistent-obj $PG --format=json \
        > $dir/inconsistent || return 1
    jq -r '.inconsistents[] | .object.name as $name | .shards[]
        | select(.errors | length > 0)
        | "\($name) osd.\(.osd) \(.errors | join(","))"' $dir/inconsistent | sort
}

# The data of a copy does not match its checksum in the store. Scrub must say
# which copy that is, and a repair must get the data from the other one.
function TEST_bad_checksum() {
    local dir=$1
    local OSD_ARGS=$WRITE_IN_PLACE

    setup_cluster $dir || return 1
    put_objects $dir kept rot0 rot1 || return 1
    local -a acting=($(get_osds $POOL obj))
    local n
    for n in 0 1; do
        sleep 5
        stop_osd $dir ${acting[$n]} || return 1
        damage_device $dir ${acting[$n]} $dir/rot$n.data || return 1
        start_osd ${acting[$n]} || return 1
        wait_for_clean || return 1
    done

    pg_deep_scrub $PG || return 1
    local expected="rot0 osd.${acting[0]} read_error
rot1 osd.${acting[1]} read_error"
    local found=$(copies_with_errors $dir)
    if [ "$found" != "$expected" ]; then
        echo "WRONG: the scrub found '$found', not '$expected'"
        return 1
    fi

    repair $PG || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        sleep 5
        found=$(copies_with_errors $dir) && [ -z "$found" ] && break
    done
    wait_for_clean || return 1
    pg_deep_scrub $PG || return 1
    found=$(copies_with_errors $dir) || return 1
    if [ -n "$found" ]; then
        echo "WRONG: not repaired: '$found'"
        return 1
    fi
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# Balanced reads of the object $1 as long as the file $2 exists
function balanced_reads() {
    while [ -e $2 ]; do
        timeout 120 rados --rados-replica-read-policy=balance \
            -p $POOL get $1 $2.$BASHPID > /dev/null 2>&1
    done
}

# Only the primary knows that the copy of a replica is damaged. The replica
# goes on to serve reads of it, so the repair has to wait for them.
function TEST_repair_of_replica_with_balanced_reads() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    put_objects $dir kept attrs || return 1
    timeout 120 rados -p $POOL setxattr attrs colour green || return 1
    local -a acting=($(get_osds $POOL obj))
    local r=${acting[1]}
    echo "acting ${acting[*]}: osd.$r has the damage"
    sleep 5
    stop_osd $dir $r || return 1
    store_tool $dir $r attrs rm-attr _colour || return 1
    start_osd $r || return 1
    wait_for_clean || return 1

    # Each read has the object locked for some seconds, and another one waits.
    local socket=$(get_asok_path osd.$r)
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $socket \
        config set osd_debug_inject_dispatch_delay_duration 3 || return 1
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $socket \
        config set osd_debug_inject_dispatch_delay_probability 1 || return 1
    touch $dir/reads
    local -a readers=()
    local i
    for i in 1 2 3 4; do
        balanced_reads attrs $dir/reads &
        readers+=($!)
    done
    sleep 5
    local result=0
    ceph pg repair $PG || result=1
    for ((i = 0; i < 120; i++)); do
        grep -q 'waiting for the reads of .*:attrs:head' $dir/osd.$r.log && break
        sleep 1
    done
    rm $dir/reads
    if [ $i = 120 ]; then
        echo "WRONG: the repair of osd.$r did not wait for a read"
        result=1
    fi
    wait ${readers[@]}
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    CEPH_ARGS='' timeout 60 ceph --admin-daemon $socket \
        config set osd_debug_inject_dispatch_delay_probability 0 || return 1
    wait_for_pg_state active+clean || return 1
    stop_osd $dir $r || return 1
    store_tool $dir $r attrs list-attrs > $dir/names || return 1
    if ! grep -q _colour $dir/names; then
        echo "WRONG attrs: the copy of osd.$r was not repaired"
        cat $dir/names
        return 1
    fi
    start_osd $r || return 1
    wait_for_clean || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# put_without_digest <dir> <object> <KiB>: with random data. The last write is of
# a part of the object, which clears the digest in the object info. So only the
# size and the data show whether a read got the right thing.
function put_without_digest() {
    local dir=$1
    local oid=$2
    make_file $dir/$oid.data $3
    timeout 120 rados -p $POOL put $oid $dir/$oid.data || return 1
    make_file $dir/part 1
    timeout 120 rados -p $POOL put $oid $dir/part --offset 4096 || return 1
    dd if=$dir/part of=$dir/$oid.data bs=1024 seek=4 conv=notrunc \
        2>/dev/null || return 1
}

# whole_reads <dir> <object>: balanced reads as long as $dir/reads exists. Each
# of them has to return either $dir/<object>.data or $dir/<object>.old.
function whole_reads() {
    local dir=$1
    local oid=$2
    local out=$dir/read.$BASHPID
    while [ -e $dir/reads ]; do
        if ! timeout 120 rados --rados-replica-read-policy=balance \
                -p $POOL get $oid $out; then
            echo "WRONG $oid: a read failed"
            return 1
        fi
        if ! cmp -s $out $dir/$oid.data && ! cmp -s $out $dir/$oid.old; then
            echo "WRONG $oid: a read got $(stat -c %s $out) bytes," \
                "neither the old nor the new object"
            return 1
        fi
    done
}

# The replica has all of an older version of the object, which is larger. A
# read that is going on when the repair comes must not get the size of one
# version and the data of the other.
function TEST_repair_of_replica_during_reads() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    put_objects $dir kept || return 1
    put_without_digest $dir turned 128 || return 1
    local -a acting=($(get_osds $POOL obj))
    local r=${acting[1]}
    echo "acting ${acting[*]}: osd.$r gets the old version back"
    sleep 5
    stop_osd $dir $r || return 1
    store_tool $dir $r turned get-attr _ > $dir/turned.info || return 1
    start_osd $r || return 1
    wait_for_clean || return 1
    mv $dir/turned.data $dir/turned.old || return 1
    put_without_digest $dir turned 64 || return 1
    sleep 5
    stop_osd $dir $r || return 1
    store_tool $dir $r turned set-bytes $dir/turned.old || return 1
    store_tool $dir $r turned set-attr _ $dir/turned.info || return 1
    start_osd $r || return 1
    wait_for_clean || return 1

    # each read of osd.$r has the object locked, and has its object info, for
    # some seconds before it reads the data
    local socket=$(get_asok_path osd.$r)
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $socket \
        config set osd_debug_inject_dispatch_delay_duration 3 || return 1
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $socket \
        config set osd_debug_inject_dispatch_delay_probability 1 || return 1
    touch $dir/reads
    local -a readers=()
    local i
    for i in 1 2 3 4; do
        whole_reads $dir turned &
        readers+=($!)
    done
    sleep 5
    local result=0
    ceph pg repair $PG || result=1
    for ((i = 0; i < 120; i++)); do
        grep -q 'waiting for the reads of .*:turned:head' $dir/osd.$r.log && break
        sleep 1
    done
    if [ $i = 120 ]; then
        echo "SETUP FAILED: the repair of osd.$r did not wait for a read"
        result=1
    fi
    # those that the repair waits for, and some that wait for the repair
    sleep 8
    rm $dir/reads
    for i in ${readers[@]}; do
        wait $i || result=1
    done
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1

    CEPH_ARGS='' timeout 60 ceph --admin-daemon $socket \
        config set osd_debug_inject_dispatch_delay_probability 0 || return 1
    wait_for_pg_state active+clean || return 1
    # with osd.${acting[0]} down, this reads the copy of osd.$r
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# damage_unnoticed <dir> <osd>: damage its copies of the objects otherattr and
# otherdata so that they have no error of their own, but differ from the other
# copies
function damage_unnoticed() {
    local dir=$1
    local id=$2
    stop_osd $dir $id || return 1
    echo -n red > $dir/red
    store_tool $dir $id otherattr set-attr _colour $dir/red || return 1
    make_file $dir/wrong 64
    store_tool $dir $id otherdata set-bytes $dir/wrong || return 1
    start_osd $id || return 1
    wait_for_clean || return 1
}

function put_unnoticed() {
    local dir=$1
    put_objects $dir kept otherattr otherdata || return 1
    timeout 60 rados -p $POOL setxattr otherattr colour blue || return 1
    # writing a part of the object clears the digest in the object info
    make_file $dir/part 1
    timeout 60 rados -p $POOL put otherdata $dir/part --offset 4096 || return 1
    dd if=$dir/part of=$dir/otherdata.data bs=1024 seek=4 conv=notrunc \
        2>/dev/null || return 1
}

# is_repaired <dir> <osd>: its copies are as those that put_unnoticed() made
function is_repaired() {
    local dir=$1
    local id=$2
    local result=0
    stop_osd $dir $id || return 1
    store_tool $dir $id otherattr get-attr _colour > $dir/colour || return 1
    if [ "$(cat $dir/colour)" != blue ]; then
        echo "WRONG otherattr on osd.$id: colour is $(cat $dir/colour)"
        result=1
    fi
    store_tool $dir $id otherdata get-bytes $dir/bytes || return 1
    if ! cmp $dir/otherdata.data $dir/bytes; then
        echo "WRONG otherdata on osd.$id: not the right data"
        result=1
    fi
    start_osd $id || return 1
    wait_for_clean || return 1
    return $result
}

# Copies differ, but none has an error that shows that it is wrong. As in
# classic, a repair makes them the same as the authoritative one.
function TEST_repair_of_copies_that_differ() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    put_unnoticed $dir || return 1
    local -a acting=($(get_osds $POOL obj))
    damage_unnoticed $dir ${acting[1]} || return 1

    pg_deep_scrub $PG || return 1
    wait_for_pg_state inconsistent || return 1
    repair $PG || return 1
    wait_for_clean || return 1
    is_repaired $dir ${acting[1]} || return 1
    check_objects $dir || return 1

    pg_deep_scrub $PG || return 1
    if [[ "$(pg_state)" == *inconsistent* ]]; then
        echo "WRONG $PG: it is still inconsistent"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# The data of the only copy that is left does not match the digest in its object
# info, and there is nothing to compare it with. A repair must leave it alone and
# say so, and not take the data as good and copy it.
function TEST_repair_of_the_only_copy_left() {
    local dir=$1

    local SIZE=3
    setup_cluster $dir || return 1
    # writing the whole object puts its digest in the object info
    put_objects $dir kept last || return 1
    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: only osd.${acting[0]} keeps a copy, a wrong one"
    make_file $dir/wrong 64
    sleep 5
    local id
    for id in ${acting[*]}; do
        stop_osd $dir $id || return 1
        if [ $id = ${acting[0]} ]; then
            store_tool $dir $id last set-bytes $dir/wrong || return 1
        else
            store_tool $dir $id last remove || return 1
        fi
        start_osd $id || return 1
        wait_for_clean || return 1
    done

    pg_deep_scrub $PG || return 1
    wait_for_pg_state inconsistent || return 1
    ceph pg repair $PG || return 1
    wait_for_pg_state failed_repair || return 1
    local i
    for ((i = 0; i < 30; i++)); do
        timeout 60 ceph log last 1000 error cluster |
            grep -q ':last:head : can not repair, every copy has an error' && break
        sleep 1
    done
    if [ $i = 30 ]; then
        echo "WRONG last: the cluster log does not say that it was not repaired"
        return 1
    fi
    if [ $(count_in_logs $dir 'repairing object info data_digest') != 0 ] ||
            [ $(count_in_logs $dir 'Marked object .* as missing') != 0 ]; then
        echo "WRONG last: the wrong data was taken as good"
        return 1
    fi

    pg_deep_scrub $PG || return 1
    copies_with_errors $dir > $dir/errors || return 1
    cat $dir/errors
    if ! grep -q "last osd.${acting[0]} .*data_digest_mismatch_info" $dir/errors ||
            [ $(grep -c '^last .*missing' $dir/errors) != 2 ]; then
        echo "WRONG last: a scrub does not find the damage any more"
        return 1
    fi
    no_osd_crashed $dir || return 1

    # the right data is found in some other place
    stop_osd $dir ${acting[0]} || return 1
    store_tool $dir ${acting[0]} last set-bytes $dir/last.data || return 1
    start_osd ${acting[0]} || return 1
    wait_for_clean || return 1
    repair $PG || return 1
    wait_for_clean || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# A deep scrub records the digest of an object that has none, which is a write
# with a version of its own. The object must have that version in the store as
# well: a primary that reads it from there recovers the object to a new OSD.
function TEST_recovery_after_digest_update() {
    local dir=$1

    local OSD_ARGS="--osd-deep-scrub-update-digest-min-age=0"
    setup_cluster $dir || return 1
    # otherdata has no digest
    put_unnoticed $dir || return 1
    local -a acting=($(get_osds $POOL obj))
    pg_deep_scrub $PG || return 1
    if [ $(count_in_logs $dir 'digest update complete for .*:otherdata:head') = 0 ]; then
        echo "SETUP FAILED: the scrub did not record the digest of otherdata"
        return 1
    fi

    # after a restart the primary has nothing in its cache
    sleep 5
    stop_osd $dir ${acting[0]} || return 1
    start_osd ${acting[0]} || return 1
    wait_for_clean || return 1
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd out ${acting[1]} || return 1
    if ! wait_until_moved $POOL ${acting[1]}; then
        no_osd_crashed $dir
        return 1
    fi

    # the primary puts up with it, but the store has the old version
    if grep 'without the version of the digest update' $dir/osd.*.log; then
        echo "WRONG otherdata: its object info has the version before the digest update"
        return 1
    fi
    check_every_copy $dir || return 1
    pg_deep_scrub $PG || return 1
    if [[ "$(pg_state)" == *inconsistent* ]]; then
        echo "WRONG $PG: it is inconsistent"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# Older OSDs recorded the digest without storing the version of that write. Then
# the log has a later version of the object than any copy. A primary must still
# be able to push it, and to pull it. "behind" has an older version for no known
# reason. It is recovered as well, but not without an error.
function TEST_recovery_of_objects_with_old_version() {
    local dir=$1

    local OSDS="0 1 2 3"
    local OSD_ARGS="--osd-deep-scrub-update-digest-min-age=0"
    setup_cluster $dir || return 1
    # otherdata has no digest
    put_unnoticed $dir || return 1
    local -a acting=($(get_osds $POOL obj)) spare=()
    local id
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || spare+=($id)
    done
    local a=${acting[0]} b=${acting[1]} c=${spare[0]} d=${spare[1]}
    put_objects $dir behind || return 1
    # Two writes that clear the digest. The second changes nothing else.
    dd if=$dir/part of=$dir/behind.data bs=1024 seek=4 conv=notrunc \
        2>/dev/null || return 1
    timeout 60 rados -p $POOL put behind $dir/part --offset 4096 || return 1
    sleep 5
    stop_osd $dir $b || return 1
    store_tool $dir $b otherdata get-attr _ > $dir/otherdata.info || return 1
    store_tool $dir $b behind get-attr _ > $dir/behind.info || return 1
    start_osd $b || return 1
    wait_for_clean || return 1
    pg_deep_scrub $PG || return 1
    if [ $(count_in_logs $dir 'digest update complete for .*:otherdata:head') = 0 ]; then
        echo "SETUP FAILED: the scrub did not record the digest of otherdata"
        return 1
    fi
    timeout 60 rados -p $POOL put behind $dir/part --offset 4096 || return 1
    sleep 5
    # and nothing is left in the cache of an OSD
    for id in $a $b; do
        stop_osd $dir $id || return 1
        store_tool $dir $id otherdata set-attr _ $dir/otherdata.info || return 1
        store_tool $dir $id behind set-attr _ $dir/behind.info || return 1
        start_osd $id || return 1
        wait_for_clean || return 1
    done

    # osd.$a pushes to osd.$c, and then osd.$d is the primary, and has nothing
    local why='without the version of the digest update'
    ceph osd primary-affinity $c 0 || return 1
    ceph osd out $d || return 1
    echo "acting ${acting[*]}: moving a copy from osd.$b to osd.$c"
    ceph osd out $b || return 1
    if ! wait_until_moved $POOL $b; then
        no_osd_crashed $dir
        return 1
    fi
    if ! grep -q "$why" $dir/osd.$a.log; then
        echo "SETUP FAILED: osd.$a did not push an object with an old version"
        return 1
    fi
    # in this order, or osd.$a pushes the objects to osd.$d first
    echo "moving a copy from osd.$a to osd.$d"
    ceph osd out $a || return 1
    ceph osd in $d || return 1
    if ! wait_until_moved $POOL $a; then
        no_osd_crashed $dir
        return 1
    fi
    if ! grep -q "$why" $dir/osd.$d.log; then
        echo "SETUP FAILED: osd.$d did not pull an object with an old version"
        return 1
    fi

    local result=0
    for id in $a $d; do
        if ! grep -q ':behind:head : osd.* but the last known one is' $dir/osd.$id.log; then
            echo "WRONG behind: osd.$id did not say that it has an old version"
            result=1
        fi
    done
    if grep ':otherdata:head : osd.* but the last known one is' $dir/osd.*.log; then
        echo "WRONG otherdata: there is a known reason for its version"
        result=1
    fi
    check_every_copy $dir || result=1
    pg_deep_scrub $PG || return 1
    if [[ "$(pg_state)" == *inconsistent* ]]; then
        echo "WRONG $PG: it is inconsistent"
        result=1
    fi
    no_osd_crashed $dir || return 1
    return $result
}

# setup_lost_write <dir>: osd.$LOST has the object behind as it was before the
# last write, although its log has that write. osd.$KEEPS has the last version,
# but is down and out. osd.$NEW has nothing, and is the primary now.
# $dir/behind.data is the last version, $dir/behind.old the one before.
function setup_lost_write() {
    local dir=$1
    setup_cluster $dir || return 1
    local -a acting=($(get_osds $POOL obj))
    LOST=${acting[0]} KEEPS=${acting[1]}
    local id
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || NEW=$id
    done
    ceph osd primary-affinity $LOST 0 || return 1
    put_objects $dir kept behind || return 1
    mv $dir/behind.data $dir/behind.old || return 1
    stop_osd $dir $LOST || return 1
    store_tool $dir $LOST behind get-attr _ > $dir/behind.info || return 1
    start_osd $LOST || return 1
    wait_for_clean || return 1
    put_objects $dir behind || return 1

    echo "acting ${acting[*]}: osd.$LOST loses a write, osd.$KEEPS has it"
    # osd.$LOST last, or the PG waits for osd.$KEEPS
    stop_osd $dir $KEEPS || return 1
    wait_for_peered || return 1
    stop_osd $dir $LOST || return 1
    store_tool $dir $LOST behind set-bytes $dir/behind.old || return 1
    store_tool $dir $LOST behind set-attr _ $dir/behind.info || return 1
    ceph osd out $KEEPS || return 1
    start_osd $LOST || return 1

    wait_for_pg_state recovery_unfound || return 1
    if ! grep -q 'behind:head : osd.* but the last known one is' $dir/osd.$NEW.log; then
        echo "SETUP FAILED: osd.$NEW did not see an old version"
        return 1
    fi
}

# is_held_back <dir>: only the object behind is unfound, and nobody gets the
# old data
function is_held_back() {
    local dir=$1
    local result=0
    if ! timeout 60 ceph pg $PG list_unfound |
            jq -e '.num_unfound == 1 and .num_missing == 1'; then
        echo "WRONG: not just one object is missing"
        result=1
    fi
    same_data $dir/kept.data kept || result=1
    if timeout 10 rados -p $POOL get behind $dir/out; then
        echo "WRONG behind: it can be read, but its last version is on osd.$KEEPS"
        cmp $dir/out $dir/behind.old && echo "it is the old data"
        result=1
    fi
    if grep 'behind:head taking version' $dir/osd.*.log; then
        echo "WRONG behind: the old version was taken"
        result=1
    fi
    return $result
}

# old_version_is_taken <dir>: there is nothing better
function old_version_is_taken() {
    local dir=$1
    mv $dir/behind.old $dir/behind.data || return 1
    wait_for_clean || return 1
    if ! grep -q 'behind:head taking version' $dir/osd.$NEW.log; then
        echo "WRONG behind: osd.$NEW did not take the old version"
        return 1
    fi
    if ! ceph log last 1000 error cluster |
            grep 'behind:head : osd.* but the last known one is'; then
        echo "WRONG behind: the cluster log does not say that a write is lost"
        return 1
    fi
    check_every_copy $dir
}

# The only copy that is left has lost a write, but an OSD that is down has it.
# Clients have to wait for that OSD. They must not get the old data, and it
# must not spread.
function TEST_lost_write_is_on_a_down_osd() {
    local dir=$1
    setup_lost_write $dir || return 1
    local result=0
    is_held_back $dir || result=1

    echo "osd.$KEEPS is back"
    start_osd $KEEPS || return 1
    wait_for_clean || return 1
    check_every_copy $dir || result=1
    no_osd_crashed $dir || return 1
    return $result
}

# As before, but that OSD is given up. The old version is better than nothing.
function TEST_lost_write_and_lost_osd() {
    local dir=$1
    setup_lost_write $dir || return 1
    local result=0
    is_held_back $dir || result=1

    echo "osd.$KEEPS is lost"
    ceph osd lost $KEEPS --yes-i-really-mean-it || return 1
    old_version_is_taken $dir || result=1
    no_osd_crashed $dir || return 1
    return $result
}

# As before, but that OSD comes back, and does not have the object any more
function TEST_lost_write_and_lost_object() {
    local dir=$1
    setup_lost_write $dir || return 1
    local result=0
    is_held_back $dir || result=1

    echo "osd.$KEEPS is back without the object"
    store_tool $dir $KEEPS behind remove || return 1
    start_osd $KEEPS || return 1
    old_version_is_taken $dir || result=1
    no_osd_crashed $dir || return 1
    return $result
}

# A deep scrub as the OSD starts it by itself: only such a scrub repairs
# automatically if there are few errors.
function periodic_deep_scrub() {
    # from the primary: what 'ceph pg dump' shows is some seconds old
    local last_scrub=$(get_last_scrub_stamp $PG last_scrub_stamp query)
    [ -n "$last_scrub" ] || return 1
    timeout 60 ceph pg $PG schedule-deep-scrub || return 1
    wait_for_scrub $PG "$last_scrub"
}

# An automatic repair repairs all errors, or nothing if there are more than
# osd_scrub_auto_repair_num_errors: also if a scrub finds them one by one.
function TEST_auto_repair_has_a_limit() {
    local dir=$1

    local SIZE=3
    local OSD_ARGS="--osd-scrub-auto-repair=true --osd-scrub-chunk-max=1"
    OSD_ARGS+=" --osd-scrub-auto-repair-num-errors=2"
    setup_cluster $dir || return 1
    put_objects $dir lost1 lost2 lost3 kept || return 1
    local -a acting=($(get_osds $POOL obj))
    local id=${acting[1]}
    sleep 5
    stop_osd $dir $id || return 1
    local name
    for name in lost1 lost2 lost3; do
        store_tool $dir $id $name remove || return 1
    done
    start_osd $id || return 1
    wait_for_clean || return 1

    periodic_deep_scrub || return 1
    wait_for_pg_state inconsistent || return 1
    if [ $(count_in_logs $dir 'Marked object .* as missing') != 0 ]; then
        echo "WRONG $PG: there was a repair in spite of 3 damaged objects"
        return 1
    fi
    if [ $(count_in_logs $dir 'no automatic repair: 3 damaged') = 0 ]; then
        echo "WRONG $PG: the log does not say why there was no repair"
        return 1
    fi

    for id in $OSDS; do
        set_config osd $id osd_scrub_auto_repair_num_errors 3 || return 1
    done
    periodic_deep_scrub || return 1
    wait_for_clean || return 1
    check_every_copy $dir || return 1
    if [[ "$(pg_state)" == *inconsistent* ]]; then
        echo "WRONG $PG: it is still inconsistent"
        return 1
    fi
    no_osd_crashed $dir || return 1
}

# A shallow scrub finds two damaged objects, with two errors each. That is not
# too much for the limit of two objects, so a deep scrub follows and repairs.
function TEST_auto_repair_after_a_shallow_scrub() {
    local dir=$1

    local SIZE=3
    local OSD_ARGS="--osd-scrub-auto-repair=true"
    OSD_ARGS+=" --osd-scrub-auto-repair-num-errors=2"
    setup_cluster $dir || return 1
    put_objects $dir damaged1 damaged2 kept || return 1
    local -a acting=($(get_osds $POOL obj))
    sleep 5
    local name
    stop_osd $dir ${acting[1]} || return 1
    for name in damaged1 damaged2; do
        store_tool $dir ${acting[1]} $name remove || return 1
    done
    start_osd ${acting[1]} || return 1
    wait_for_clean || return 1
    stop_osd $dir ${acting[2]} || return 1
    for name in damaged1 damaged2; do
        store_tool $dir ${acting[2]} $name rm-attr _ || return 1
    done
    start_osd ${acting[2]} || return 1
    wait_for_clean || return 1

    timeout 60 ceph pg $PG schedule-scrub || return 1
    local i
    for ((i = 0; i < 90; i++)); do
        [ $(count_in_logs $dir 'Marked object .* as missing') = 4 ] && break
        sleep 1
    done
    if [ $i = 90 ]; then
        echo "WRONG $PG: the two objects were not repaired"
        return 1
    fi
    wait_for_clean || return 1
    pg_deep_scrub $PG || return 1
    if [[ "$(pg_state)" == *inconsistent* ]]; then
        echo "WRONG $PG: it is still inconsistent"
        return 1
    fi
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# The object is written again and again after its own scrub, and so also at the
# end of the scrub of the PG, when the repair starts. A copy that a write is on
# its way to must not be marked as missing. So the repair waits for a scrub
# without such writes.
function TEST_auto_repair_of_an_object_in_use() {
    local dir=$1

    local SIZE=3
    local OSD_ARGS="--osd-scrub-auto-repair=true --osd-scrub-chunk-max=1"
    OSD_ARGS+=" --osd-scrub-sleep=1"
    setup_cluster $dir || return 1
    put_unnoticed $dir || return 1
    # by their hashes, 6 of the objects are scrubbed after otherattr
    put_objects $dir $(seq -f obj%g 1 8) || return 1
    local -a acting=($(get_osds $POOL obj))
    local id=${acting[1]}
    sleep 5
    stop_osd $dir $id || return 1
    echo -n red > $dir/red
    store_tool $dir $id otherattr set-attr _colour $dir/red || return 1
    start_osd $id || return 1
    wait_for_clean || return 1

    timeout 60 ceph pg $PG schedule-deep-scrub || return 1
    # there is a second scrub right after the first one
    local i skipped
    for ((i = 0; i < 600; i++)); do
        timeout 60 rados -p $POOL put otherattr $dir/part --offset 4096 || return 1
        skipped=$(count_in_logs $dir 'not repairing .*:otherattr:head')
        [ $skipped -ge 2 ] && break
        sleep 0.2
    done
    if [ $i = 600 ]; then
        echo "WRONG otherattr: $skipped scrubs have left it alone, not 2"
        return 1
    fi
    dd if=$dir/part of=$dir/otherattr.data bs=1024 seek=4 conv=notrunc \
        2>/dev/null || return 1
    no_osd_crashed $dir || return 1

    periodic_deep_scrub || return 1
    wait_for_clean || return 1
    is_repaired $dir $id || return 1
    check_objects $dir || return 1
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

    local OSD_ARGS="$OSD_ARGS $SHORT_PG_LOG --osd-backfill-retry-interval=3"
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

# wait_for_log <dir> <osd> <pattern>
function wait_for_log() {
    local i
    for ((i = 0; i < 90; i++)); do
        grep -q -- "$3" $1/osd.$2.log && return 0
        sleep 1
    done
    echo "osd.$2 does not log '$3'"
    return 1
}

# How many slots of the throttle osd.$2 has given to recovery and backfill,
# and did not get back. Only for an OSD that was not restarted.
function recovery_slots() {
    local log=$1/osd.$2.log
    local taken=$(grep -c 'Waking up a work item at level 1:' $log)
    local released=$(grep -c 'release_throttle: level=1,' $log)
    echo $((taken - released))
}

# A primary that waits for the answer to a backfill scan is not the primary any
# more in the next interval. It must not keep the throttle slot of the scan:
# other PGs need it.
function TEST_backfill_primary_loses_its_role() {
    local dir=$1

    # with a short PG log a new OSD needs a backfill, not only log recovery
    local OSD_ARGS="--osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"
    # Two OSDs are stopped for some time, and must not be reported as failed.
    # The read lease is a part of the grace, and a new primary waits for it.
    OSD_ARGS+=" --osd-heartbeat-grace=120 --osd-pool-default-read-lease-ratio=.1"
    setup_cluster $dir || return 1
    put_objects $dir $(seq -f obj%g 1 20) || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} target id
    for id in $OSDS; do
        [[ " ${acting[*]} " == *" $id "* ]] || target=$id
    done
    echo "acting ${acting[*]}: osd.$p backfills osd.$target"

    # The target has to stop after it has agreed to the backfill and before it
    # gets the scan. So stop the primary while the target agrees.
    set_max_backfills 5 || return 1
    OSDS=$target set_max_backfills 0 || return 1
    ceph osd out ${acting[1]} || return 1
    wait_for_log $dir $p \
        "$PG(.*enter Started/Primary/Active/WaitRemoteBackfillReserved" || return 1
    sleep 1
    kill -STOP $(cat $dir/osd.$p.pid) || return 1
    local result=0
    OSDS=$target set_max_backfills 5 || result=1
    wait_for_log $dir $target \
        "$PG(.*enter Started/ReplicaActive/RepRecovering" || result=1
    sleep 1
    kill -STOP $(cat $dir/osd.$target.pid) || result=1
    kill -CONT $(cat $dir/osd.$p.pid) || result=1
    if [ $result = 0 ]; then
        wait_for_log $dir $p "$PG(.*do_request_replica_scan: target.osd=$target" ||
            result=1
        sleep 1
        if [ $(recovery_slots $dir $p) -lt 1 ]; then
            echo "SETUP FAILED: osd.$p has no slot for the scan"
            result=1
        fi
    fi

    if [ $result = 0 ]; then
        # The new primary waits for an answer of osd.$target as well, so it
        # does not change anything before that goes on.
        ceph osd pg-temp $PG ${acting[1]} $p || result=1
        wait_for_log $dir $p "$PG(.*enter Started/Stray" || result=1
        local i
        for ((i = 0; i < 20; i++)); do
            [ $(recovery_slots $dir $p) = 0 ] && break
            sleep 1
        done
        if [ $i = 20 ]; then
            echo "WRONG: osd.$p still has $(recovery_slots $dir $p) slots"
            result=1
        fi
    fi
    kill -CONT $(cat $dir/osd.$target.pid) || result=1
    [ $result = 0 ] || return 1

    wait_for_clean || return 1
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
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

# set_ratio_for <osd> <KiB>: an OSD that has this much more than osd.$1 now is
# too full for a backfill
function set_ratio_for() {
    local id=$1
    local more=$2
    flush_pg_stats || return 1
    local ratio=$(ceph osd df -f json | jq -r ".nodes[] | \
        select(.id == $id) | (.kb_used + $more) / .kb")
    echo "osd.$id is too full for a backfill at $ratio"
    ceph osd set-backfillfull-ratio $ratio || return 1
    # Any OSD is more than this full, and says so when it has the new map
    ceph osd set-nearfull-ratio 0.0000001 || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        ceph osd dump -f json | jq -e 'all(.osds[].state;
            index("nearfull") or index("backfillfull"))' && return 0
        sleep 1
    done
    echo "the OSDs do not have the new ratios"
    return 1
}

# the PGs $PGS that are in state $1
function pgs_in_state() {
    local id
    for id in $PGS; do
        [[ "$(PG=$id pg_state)" == *$1* ]] && echo $id
    done
}

# Two PGs are backfilled to the same OSD, which has space for one of them only.
# It accepts one, and refuses the other although it is not too full yet.
function TEST_backfill_too_full_for_another() {
    local dir=$1

    # trim the log, so that it is a backfill
    local OSD_ARGS="--osd-backfill-retry-interval=3"
    OSD_ARGS+=" --osd-min-pg-log-entries=5 --osd-max-pg-log-entries=10"
    OSD_ARGS+=" --osd-pg-log-trim-min=1"
    setup_cluster $dir || return 1
    ceph osd out 2 || return 1
    create_pool other 1 1 replicated || return 1
    ceph osd pool set other size 2 || return 1
    ceph osd pool set other min_size 1 || return 1
    wait_for_clean || return 1
    local PGS="$PG $(ceph osd map other obj -f json | jq -r .pgid)"

    # 128 MiB in each of them
    local size=$((128 * 1024))
    local name pool
    for name in $(seq -f obj%g 1 32); do
        make_file $dir/$name.data 4096
        for pool in $POOL other; do
            timeout 120 rados -p $pool put $name $dir/$name.data || return 1
        done
    done
    wait_for_clean || return 1

    # Move a copy of each to osd.2, but not yet
    set_max_backfills 0 || return 1
    ceph osd out 1 || return 1
    ceph osd in 2 || return 1
    local id i
    for id in $PGS; do
        for ((i = 0; i < 60; i++)); do
            timeout 60 ceph pg $id query | jq -e '(.up | index(2)) and
                (.up | index(1) | not) and
                (.state | contains("backfill_wait"))' && break
            sleep 1
        done
        if [ $i = 60 ]; then
            echo "SETUP FAILED: no backfill of $id to osd.2"
            timeout 60 ceph pg ls
            return 1
        fi
    done
    set_ratio_for 2 $((size * 3 / 2)) || return 1
    # The sources can go on. Now osd.2 has to decide about both, before any
    # data comes.
    OSDS="0 1" set_max_backfills 4 || return 1
    local refused
    for ((i = 0; i < 60; i++)); do
        refused=$(pgs_in_state backfill_toofull)
        [ -n "$refused" ] && break
        sleep 1
    done
    if [ $(wc -w <<< $refused) != 1 ]; then
        echo "WRONG: osd.2 should refuse one of $PGS, and not '$refused'"
        return 1
    fi
    grep -q 'too full for this backfill' $dir/osd.2.log || return 1

    # The other one is backfilled. Then osd.2 has the data, and nothing is
    # reserved any more.
    OSDS="2" set_max_backfills 4 || return 1
    for ((i = 0; i < 90; i++)); do
        [ -n "$(pgs_in_state clean)" ] && break
        sleep 1
    done
    if [ $i = 90 ]; then
        echo "osd.2 accepted a backfill, but none of $PGS gets clean"
        timeout 60 ceph pg ls
        return 1
    fi
    for ((i = 0; i < 60; i++)); do
        grep -q 'too full for this backfill.* 0 bytes are reserved for others' \
            $dir/osd.2.log && break
        sleep 1
    done
    if [ $i = 60 ] || [ -n "$(PGS=$refused pgs_in_state clean)" ]; then
        echo "osd.2 should still refuse $refused, with nothing reserved"
        timeout 60 ceph pg ls
        return 1
    fi
    if ceph osd dump -f json | jq -e '.osds[] | select(.osd == 2) |
            .state | index("backfillfull")'; then
        echo "osd.2 got too full"
        return 1
    fi

    ceph osd set-backfillfull-ratio 0.9 || return 1
    ceph osd set-nearfull-ratio 0.85 || return 1
    wait_for_clean || return 1
    check_every_copy $dir || return 1
    POOL=other check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

# The target of a backfill goes down when it has a part of the PG. When it is
# back it knows how much it has, so that only the rest needs space. It begins
# with old copies of half of the objects, and what replaces these does not count.
function TEST_interrupted_backfill_needs_space_for_the_rest() {
    local dir=$1

    # Small steps, and as in SLOW_BACKFILL a limit for their number, here 100 in
    # a second. When osd.2 has 600 of the 2020 objects, there are more than 10
    # seconds left to interrupt it.
    local OSD_ARGS="--osd-backfill-scan-min=4 --osd-backfill-scan-max=8"
    OSD_ARGS+=" --osd-min-pg-log-entries=5 --osd-max-pg-log-entries=10"
    OSD_ARGS+=" --osd-pg-log-trim-min=1"
    OSD_ARGS+=" --osd-op-queue=mclock_scheduler --osd-mclock-profile=custom"
    OSD_ARGS+=" --osd-mclock-scheduler-background-best-effort-lim=1"
    OSD_ARGS+=" --osd-mclock-max-capacity-iops-hdd=100"
    OSD_ARGS+=" --osd-mclock-max-capacity-iops-ssd=100"
    setup_cluster $dir || return 1
    ceph osd out 1 || return 1
    wait_until_moved $POOL 1 || return 1
    local bench="timeout 300 rados -p $POOL bench 60 write -b 65536 -t 16"
    bench+=" --max-objects 1000 --no-cleanup"
    $bench --run-name old > /dev/null || return 1
    put_objects $dir $(seq -f obj%g 1 20) || return 1
    stop_osd $dir 2 || return 1
    wait_for_peered || return 1
    $bench --run-name old --reuse-bench > /dev/null || return 1
    $bench --run-name cold > /dev/null || return 1
    put_objects $dir $(seq -f obj%g 1 20) || return 1

    start_osd 2 || return 1
    # Clients write as well. The primary sends its stats with each write, and
    # osd.2 must not take them for its own.
    local i pushed=0
    for ((i = 0; i < 600; i++)); do
        pushed=$(grep -c 'handle_push: submitting transaction' $dir/osd.2.log)
        [ $pushed -gt 600 ] && break
        sleep 0.1
    done
    put_objects $dir obj$((RANDOM % 20 + 1)) || return 1
    stop_osd $dir 2 || return 1
    pushed=$(grep -c 'handle_push: submitting transaction' $dir/osd.2.log)
    echo "osd.2 went down after $pushed pushes"
    start_osd 2 || return 1
    wait_for_clean || return 1

    # one line for each time that the backfill was accepted
    grep -o '[0-9]* of [0-9]* bytes are here' $dir/osd.2.log > $dir/accepted
    cat $dir/accepted
    local had total
    read had _ total _ <<< $(tail -n 1 $dir/accepted)
    if [ $(wc -l < $dir/accepted) -lt 2 ]; then
        echo "SETUP FAILED: the backfill was not interrupted"
        return 1
    fi
    # All objects have the same size. About half of the pushes were for objects
    # that osd.2 did not have. If all of them count, it has 1020 + $pushed.
    local objects=$((had * 2020 / total))
    if [ $objects -lt $((1020 + pushed / 4)) ] ||
            [ $objects -gt $((1020 + pushed * 3 / 4)) ]; then
        echo "WRONG: osd.2 had about $((1020 + pushed / 2)) objects, not $objects"
        return 1
    fi
    check_every_copy $dir || return 1
    no_osd_crashed $dir || return 1
}

# Clients delete, create and roll back the same few objects all the time while
# a copy is backfilled. The backfill is held back until they run.
function TEST_backfill_with_rollbacks_and_deletes() {
    local dir=$1

    local OSD_ARGS="$PACED_BACKFILL"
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
SLOW_BACKFILL="$SHORT_PG_LOG --osd-backfill-scan-min=1000 --osd-backfill-scan-max=1000 \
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

# Backfill removes objects from its target, and clients create them again at
# once. The target must not do the removal after the write.
function TEST_backfill_with_creates_behind_removals() {
    local dir=$1

    local OSDS="0 1"
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    local names=$(seq -f again%g 1 40)
    put_objects $dir kept1 kept2 kept3 $names || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} target=${acting[1]}
    echo "acting ${acting[*]}: osd.$target misses that objects are deleted"
    stop_osd $dir $target || return 1
    wait_for_peered || return 1
    local name
    for name in $names; do
        timeout 120 rados -p $POOL rm $name || return 1
    done
    ceph osd set nobackfill || return 1
    start_osd $target || return 1
    create_behind_removals $dir $POOL $p $target $names || return 1
    wait_for_clean || return 1
    local result=0
    check_every_copy $dir || result=1
    no_late_removal $dir || result=1
    no_osd_crashed $dir || return 1
    return $result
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
    local round skipped=0 failed=0
    for ((round = 1; round <= 60; round++)); do
        change_objects $dir "$names" rollback || { failed=1; break; }
        skipped=$(count_in_logs $dir 'is rolled back to .* still miss')
        # enough: more writes would only hide what went wrong before
        [ $skipped -ge 12 ] && break
        [[ "$(pg_state)" == *backfilling* ]] || break
        change_objects $dir "$names" append || { failed=1; break; }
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

# These change an object, and the file that says what it should be. Sizes and
# offsets are in KiB.

# replace <dir> <object> <size>
function replace() {
    local dir=$1
    local oid=$2
    make_file $dir/$oid.write $3
    timeout 120 rados -p $POOL put $oid $dir/$oid.write || return 1
    mv $dir/$oid.write $dir/$oid.data
}

# write_at <dir> <object> <offset> <size>
function write_at() {
    local dir=$1
    local oid=$2
    make_file $dir/$oid.write $4
    timeout 120 rados -p $POOL put $oid $dir/$oid.write \
        --offset $(($3 * 1024)) || return 1
    dd if=$dir/$oid.write of=$dir/$oid.data bs=1024 seek=$3 conv=notrunc \
        2>/dev/null || return 1
    rm $dir/$oid.write
}

# cut_to <dir> <object> <size>
function cut_to() {
    timeout 120 rados -p $POOL truncate $2 $(($3 * 1024)) || return 1
    truncate -s $(($3 * 1024)) $1/$2.data
}

# append_to <dir> <object> <size>
function append_to() {
    make_file $1/$2.write $3
    timeout 120 rados -p $POOL append $2 $1/$2.write || return 1
    cat $1/$2.write >> $1/$2.data
    rm $1/$2.write
}

# roll_back <dir> <object> <snapshot>
function roll_back() {
    timeout 120 rados -p $POOL rollback $2 $3 || return 1
    cp $1/$2.at.$3 $1/$2.data
}

CLONED="smaller smaller_hole empty_hole larger middle end appended cut_hole \
removed_hole rolled_smaller rolled_larger rolled_omap rolled_to_omap \
cleared_omap revived"

# One way to change an object that has clones. The second write of those with a
# hole leaves a gap: it reads as zeros, and is not what the clone has there.
function change_cloned_object() {
    local dir=$1
    local oid=$2
    case $oid in
        *_smaller_hole) replace $dir $oid 120 && write_at $dir $oid 180 20;;
        *_rolled_smaller) roll_back $dir $oid one && write_at $dir $oid 180 20;;
        *_rolled_larger) roll_back $dir $oid one && write_at $dir $oid 60 20;;
        *_rolled_omap)
            timeout 120 rados -p $POOL setomapval $oid key value &&
                roll_back $dir $oid one
            ;;
        *_rolled_to_omap) roll_back $dir $oid one;;
        *_revived)
            timeout 120 rados -p $POOL rm $oid && roll_back $dir $oid one
            ;;
        *_cleared_omap)
            timeout 120 rados -p $POOL setomapval $oid key value &&
                timeout 120 rados -p $POOL clearomap $oid
            ;;
        *_smaller) replace $dir $oid 120;;
        *_empty_hole) replace $dir $oid 0 && write_at $dir $oid 100 20;;
        *_larger) replace $dir $oid 240;;
        *_middle) write_at $dir $oid 60 20;;
        *_end) write_at $dir $oid 200 20;;
        *_appended) append_to $dir $oid 20;;
        *_cut_hole) cut_to $dir $oid 120 && write_at $dir $oid 180 20;;
        *_removed_hole)
            timeout 120 rados -p $POOL rm $oid && rm $dir/$oid.data &&
                write_at $dir $oid 100 20
            ;;
        *) return 1;;
    esac
}

# for_each_object "<object>..." <command> <dir> [<argument>...]
#
# Run the command for all of the objects at a time, with the object as its
# second argument.
function for_each_object() {
    local names=$1
    local func=$2
    local dir=$3
    shift 3
    local -a clients=()
    local oid
    for oid in $names; do
        $func $dir $oid "$@" &
        clients+=($!)
    done
    wait_for_clients ${clients[@]}
}

# Recovery copies what an object shares with its clone from the clone. The
# snapset says what that is, and the PG log says what has to be recovered at
# all, so every operation has to keep both right, together with the space that
# the PG uses.
#
# snapshot <dir> <name> <object>...
function snapshot() {
    local dir=$1
    local snap=$2
    shift 2
    timeout 120 rados -p $POOL mksnap $snap || return 1
    local oid
    for oid in "$@"; do
        cp $dir/$oid.data $dir/$oid.at.$snap
    done
}

# put_cloned_objects <dir> <object>...: with the snapshots "one" and "two"
function put_cloned_objects() {
    local dir=$1
    shift
    local names=$*
    local smaller=$(printf '%s\n' "$@" | grep '_rolled_smaller$')
    local larger=$(printf '%s\n' "$@" | grep '_rolled_larger$')
    local omap=$(printf '%s\n' "$@" | grep '_rolled_to_omap$')
    local oid
    for_each_object "$names" replace $dir 200 || return 1
    for_each_object "$smaller" replace $dir 100 || return 1
    for oid in $omap; do
        timeout 120 rados -p $POOL setomapval $oid key value || return 1
    done
    snapshot $dir one "$@" || return 1
    for oid in $omap; do
        timeout 120 rados -p $POOL rm $oid || return 1
    done
    for_each_object "$names" replace $dir 200 || return 1
    # Not 100: the scrub sees only the sum for the PG, and what a rollback to a
    # larger and one to a smaller snapshot count wrong must not cancel out.
    for_each_object "$larger" replace $dir 120 || return 1
    snapshot $dir two "$@" || return 1
}

# The object really shares most of its data with two clones, and one of them
# with the other. Whoever misses all of that has to copy from a clone.
function make_shared_object() {
    local dir=$1
    replace $dir shared 200 || return 1
    snapshot $dir three shared || return 1
    write_at $dir shared 60 20 || return 1
    snapshot $dir four shared || return 1
    write_at $dir shared 100 20 || return 1
}

# After the recovery: this test says something, and all copies are right.
function check_cloned_objects() {
    local dir=$1
    local copied=$(count_in_logs $dir 'submit_push_complete: clone_range')
    echo "$copied ranges were copied from a clone"
    if [ $copied = 0 ]; then
        echo "SETUP FAILED: nothing was copied from a clone"
        return 1
    fi

    local result=0
    pg_deep_scrub $PG || result=1
    local errors=$(ceph --format json pg dump pgs 2>/dev/null | \
        jq ".pg_stats[] | select(.pgid == \"$PG\") | .stat_sum.num_scrub_errors")
    if [ "$errors" != 0 ]; then
        echo "WRONG: the scrub found $errors errors"
        timeout 120 rados list-inconsistent-obj $PG --format=json-pretty
        grep -h '\[ERR\]' $dir/osd.*.log | tail -n 20
        result=1
    fi
    # the scrub corrects these without an error if it finds nothing else
    if grep -h ': stat mismatch, got' $dir/osd.*.log; then
        echo "WRONG: the statistics of the PG"
        result=1
    fi
    check_every_copy $dir || result=1
    no_osd_crashed $dir || result=1
    return $result
}

# recovery_of_cloned_objects <dir> <position of the OSD that is down>
function recovery_of_cloned_objects() {
    local dir=$1
    local position=$2

    setup_cluster $dir || return 1
    # changed before the OSD goes down, and while it is down
    local early=$(printf 'early_%s ' $CLONED)
    local late=$(printf 'late_%s ' $CLONED)
    put_cloned_objects $dir $early $late shared || return 1
    for_each_object "$early" change_cloned_object $dir || return 1
    wait_for_clean || return 1

    local -a acting=($(get_osds $POOL obj))
    local id=${acting[$position]}
    echo "acting ${acting[*]}: osd.$id misses the changes"
    stop_osd $dir $id || return 1
    wait_for_peered || return 1
    for_each_object "$early" write_at $dir 0 4 || return 1
    for_each_object "$late" change_cloned_object $dir || return 1
    make_shared_object $dir || return 1
    start_osd $id || return 1
    wait_for_clean || return 1
    check_cloned_objects $dir || return 1
}

function TEST_recovery_of_cloned_objects_on_primary() {
    recovery_of_cloned_objects $1 0
}

function TEST_recovery_of_cloned_objects_on_replica() {
    recovery_of_cloned_objects $1 1
}

# A backfill pushes whole objects, whatever the PG log says. It copies from the
# clones that are behind it, which the newest one is not when the object itself
# is pushed. So the objects have one more snapshot, and share nearly all with
# the clone before that. The pushes are slow, to have that clone there in time.
function TEST_backfill_of_cloned_objects() {
    local dir=$1

    # a short log, or the new OSD gets the objects by recovery from the log
    local OSD_ARGS="$SLOW_BACKFILL --osd-min-pg-log-entries=1 --osd-max-pg-log-entries=2 --osd-pg-log-trim-min=1"
    setup_cluster $dir || return 1
    local names=$(printf 'moved_%s ' $CLONED)
    put_cloned_objects $dir $names shared || return 1
    for_each_object "$names" write_at $dir 0 4 || return 1
    snapshot $dir between $names || return 1
    for_each_object "$names" change_cloned_object $dir || return 1
    make_shared_object $dir || return 1

    local -a acting=($(get_osds $POOL obj))
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd out ${acting[1]} || return 1
    wait_for_pg_state backfill || return 1
    wait_for_clean || return 1
    check_cloned_objects $dir || return 1
}

function check_located_objects() {
    local dir=$1
    local result=0
    local i
    for i in $(seq 1 10); do
        rm -f $dir/out
        timeout 120 rados -p $POOL --object-locator key$i get located$i $dir/out
        if ! cmp $dir/located$i $dir/out; then
            echo "WRONG located$i: not the right data"
            result=1
        fi
    done
    return $result
}

# backfill_of_located_objects <dir> <store>
#
# Backfill objects with a locator key to a new OSD that has this store. RGW
# uses such a key if the name of an object starts with an underscore. SeaStore
# has no place for it in its index of the objects.
function backfill_of_located_objects() {
    local dir=$1
    local store=$2

    # trim the log, so that it is a backfill
    local OSD_ARGS="--osd-min-pg-log-entries=5 --osd-max-pg-log-entries=10"
    OSD_ARGS+=" --osd-pg-log-trim-min=1"
    local OSDS="0 1"
    setup_cluster $dir || return 1
    local i
    for i in $(seq 1 10); do
        make_file $dir/located$i 64
        timeout 120 rados -p $POOL --object-locator key$i \
            put located$i $dir/located$i || return 1
    done
    put_objects $dir $(seq -f obj%g 1 20) || return 1

    STORE=$store run_store_osd $dir 2 $OSD_ARGS --debug-osd=20 || return 1
    save_cmdline $dir 2 || return 1
    ceph osd out 1 || return 1
    for ((i = 0; i < 90; i++)); do
        case "$(get_osds $POOL obj)" in
            "0 2"|"2 0") break;;
        esac
        sleep 1
    done
    no_osd_crashed $dir || return 1
    if [ $i = 90 ]; then
        echo "osd.2 did not replace osd.1"
        timeout 60 ceph pg ls-by-pool $POOL
        return 1
    fi
    wait_for_clean || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.*.log; then
        echo "there was no backfill: this test says nothing"
        return 1
    fi

    local result=0
    local listed=$(timeout 120 rados -p $POOL ls |
        grep -c $'^located[0-9]*\tkey[0-9]*$')
    if [ "$listed" != 10 ]; then
        echo "WRONG: $listed of 10 objects are listed with their key"
        result=1
    fi
    pg_deep_scrub $PG || return 1
    timeout 120 rados list-inconsistent-obj $PG --format=json \
        > $dir/inconsistent || return 1
    if ! jq -e '.inconsistents == []' $dir/inconsistent; then
        echo "WRONG: the scrub found differences"
        cat $dir/inconsistent
        result=1
    fi
    local id
    for id in 0 2; do
        echo "without osd.$id"
        stop_osd $dir $id || return 1
        wait_for_peered || return 1
        check_located_objects $dir || result=1
        check_objects $dir || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || return 1
    return $result
}

function TEST_backfill_of_located_objects() {
    backfill_of_located_objects $1 $STORE || return 1
}

# The two OSDs have to agree about the name and the place of an object.
function TEST_backfill_of_located_objects_to_another_store() {
    local store=bluestore
    [ $STORE = bluestore ] && store=seastore
    backfill_of_located_objects $1 $store || return 1
}

# The primary cannot read the object info of its copy, so SeaStore lists the
# object without its key. The backfill target has the last good copy, under the
# right name. That is not an object to remove from the target.
function TEST_backfill_with_damaged_located_object_on_primary() {
    local dir=$1

    local OSDS="0 1"
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    make_file $dir/located 64
    timeout 120 rados -p $POOL --object-locator key1 \
        put located1 $dir/located || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} target=${acting[1]}
    echo "acting ${acting[*]}: osd.$p has the damage, osd.$target the backfill"
    sleep 5
    stop_osd $dir $target || return 1
    wait_for_peered || return 1
    # these move the log on
    put_objects $dir $(seq -f obj%g 1 10) || return 1
    sleep 5
    stop_osd $dir $p || return 1
    store_tool $dir $p located1 rm-attr _ || return 1
    start_osd $p || return 1
    wait_for_peered || return 1
    start_osd $target || return 1

    # nobody can give the primary a good copy
    wait_for_pg_state backfill_unfound || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.$p.log; then
        echo "SETUP FAILED: there was no backfill"
        return 1
    fi
    sleep 5
    no_osd_crashed $dir || return 1
    stop_osd $dir $target || return 1
    if ! store_tool $dir $target located1 get-bytes $dir/bytes ||
            ! cmp $dir/located $dir/bytes; then
        echo "WRONG located1: osd.$target has lost the last good copy"
        return 1
    fi
}

# The primary finds out during the backfill that its copy of an object is
# damaged: a clone, which comes first, cannot be pushed without the snap set of
# its head. From then on it misses the head, until it has got that from the third
# OSD. The scan comes to the head in that time, and must not take it for an
# object that is gone, which the target has to remove.
function TEST_backfill_finds_heads_missing() {
    local dir=$1

    local SIZE=3
    # one object in each scan, so that the head is not listed with its clone
    local OSD_ARGS="$SHORT_PG_LOG --osd-backfill-scan-min=1 --osd-backfill-scan-max=1"
    setup_cluster $dir || return 1
    local names=$(seq -f snapped%g 1 15)
    put_objects $dir $names || return 1
    timeout 120 rados -p $POOL mksnap snap || return 1
    local name
    for name in $names; do
        cp $dir/$name.data $dir/$name.at.snap
    done
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} other=${acting[1]} target=${acting[2]}
    echo "acting ${acting[*]}: osd.$p has the damage, osd.$target the backfill"
    # the target has the old objects, and no clones
    stop_osd $dir $target || return 1
    wait_for_peered || return 1
    put_objects $dir $names || return 1
    # these move the log on
    put_objects $dir $(seq -f obj%g 1 10) || return 1
    sleep 5
    stop_osd $dir $p || return 1
    printf '\377\001\377\377\377\377\377' > $dir/garbage
    local head
    for name in $names; do
        # the name alone could be the clone as well
        head=$(store_tool $dir $p --head --op list $name) || return 1
        store_tool $dir $p "$head" set-attr snapset $dir/garbage || return 1
    done
    start_osd $p || return 1
    wait_for_peered || return 1
    start_osd $target || return 1
    wait_for_clean || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.$p.log; then
        echo "SETUP FAILED: there was no backfill"
        return 1
    fi
    no_osd_crashed $dir || return 1

    # what the target has got
    stop_osd $dir $p || return 1
    stop_osd $dir $other || return 1
    wait_for_peered || return 1
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

# The same, but the target is too slow to tell the primary the key: the primary
# has listed the object without it when the answer comes. That answer must not
# make the primary take the copy of the target for one to remove. BlueStore has
# the key in the name of the object, and nothing asks for it.
function TEST_backfill_gets_locator_key_too_late() {
    local dir=$1
    [ $STORE = seastore ] || return 0

    local OSDS="0 1"
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    make_file $dir/located 64
    timeout 120 rados -p $POOL --object-locator key1 \
        put located1 $dir/located || return 1
    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} target=${acting[1]}
    local log=$dir/osd.$p.log
    echo "acting ${acting[*]}: osd.$p has the damage, osd.$target the backfill"
    sleep 5
    stop_osd $dir $target || return 1
    wait_for_peered || return 1
    # these move the log on
    put_objects $dir $(seq -f obj%g 1 10) || return 1
    sleep 5
    stop_osd $dir $p || return 1
    store_tool $dir $p located1 rm-attr _ || return 1
    start_osd $p || return 1
    wait_for_peered || return 1
    ceph osd set nobackfill || return 1
    start_osd $target || return 1
    wait_for_log_lines $log "$PG(.*on hold because of an osdmap flag" 1 || return 1

    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$target.pid) || return 1
    local result=0
    ceph osd unset nobackfill || result=1
    # after 10 seconds
    wait_for_log_lines $log 'nobody knows the locator key of' 1 || result=1
    # also after an error, or it cannot be terminated
    kill -CONT $(cat $dir/osd.$target.pid)
    [ $result = 0 ] || return 1
    # The backfill gets to this after it has told the target what to remove.
    wait_for_log_lines $log "$PG(.*enqueue_push: obj=.*located1" 1 || return 1
    if ! grep "$PG(.*\(handle_scan_digest\|handle_name_lookup_reply\):" $log |
            sed -n 2p | grep -q 'handle_name_lookup_reply:'; then
        echo "SETUP FAILED: the late answer came after the one to the next scan"
        return 1
    fi
    sleep 5
    ceph osd unset nodown || return 1
    no_osd_crashed $dir || return 1
    stop_osd $dir $target || return 1
    if ! store_tool $dir $target located1 get-bytes $dir/bytes ||
            ! cmp $dir/located $dir/bytes; then
        echo "WRONG located1: osd.$target has lost the last good copy"
        return 1
    fi
}

function check_located_versions() {
    local dir=$1
    local result=0
    local version snap
    for version in new old; do
        snap=
        [ $version = old ] && snap="-s snap1"
        rm -f $dir/out
        timeout 120 rados -p $POOL --object-locator key1 $snap \
            get located1 $dir/out
        if ! cmp $dir/located.$version $dir/out; then
            echo "WRONG located1 $snap: not the right data"
            result=1
        fi
    done
    if ! timeout 120 rados -p $POOL ls | grep -q $'^located1\tkey1$'; then
        echo "WRONG located1: it is not listed with its key"
        result=1
    fi
    return $result
}

# The same with a third OSD that has a good copy, so the primary gets one, and
# the backfill has to push that. The object has a clone, whose key is not lost.
# To push the clone, the primary needs the head and has it repaired. From then
# on the head has its key again, whatever the backfill has listed before.
function TEST_backfill_repairs_damaged_located_object() {
    local dir=$1

    local OSDS="0 1 2 3"
    local SIZE=3
    local OSD_ARGS=$SHORT_PG_LOG
    setup_cluster $dir || return 1
    make_file $dir/located.old 64
    timeout 120 rados -p $POOL --object-locator key1 \
        put located1 $dir/located.old || return 1
    timeout 120 rados -p $POOL mksnap snap1 || return 1
    make_file $dir/located.new 64
    timeout 120 rados -p $POOL --object-locator key1 \
        put located1 $dir/located.new || return 1
    # these move the log on
    put_objects $dir $(seq -f obj%g 1 10) || return 1

    local -a acting=($(get_osds $POOL obj))
    local p=${acting[0]} away=${acting[2]}
    echo "acting ${acting[*]}: osd.$p has the damage, osd.$away is left"
    sleep 5
    stop_osd $dir $p || return 1
    local head
    head=$(store_tool $dir $p --head --op list located1) || return 1
    store_tool $dir $p "$head" rm-attr _ || return 1
    start_osd $p || return 1
    wait_for_clean || return 1

    ceph osd out $away || return 1
    if ! wait_until_moved $POOL $away; then
        no_osd_crashed $dir
        echo "WRONG located1: osd.$p cannot backfill it"
        return 1
    fi
    no_osd_crashed $dir || return 1
    if ! grep -q 'enter .*BackfillState::PrimaryScanning' $dir/osd.$p.log; then
        echo "SETUP FAILED: osd.$p did no backfill"
        return 1
    fi
    if [ $STORE = seastore ] &&
            ! grep -q 'is damaged, the name is .*key1' $dir/osd.$p.log; then
        echo "SETUP FAILED: the key was not lost"
        return 1
    fi

    local result=0
    local id
    for id in $(get_osds $POOL obj); do
        echo "without osd.$id"
        stop_osd $dir $id || return 1
        wait_for_peered || return 1
        check_located_versions $dir || result=1
        start_osd $id || return 1
        wait_for_clean || return 1
    done
    no_osd_crashed $dir || return 1
    return $result
}

# The other way round: the backfill target has the damage, and lists its copies
# without their key. So the primary has these removed, and pushes the ones with
# the key. The target has SeaStore, for which the two are the same object, and
# must keep what was pushed.
function TEST_backfill_with_damaged_located_objects_on_target() {
    local dir=$1

    local OSDS="0 1"
    # Few slots, so that a removal has to wait until a push is done. Else it
    # mostly comes first, and does no harm.
    local OSD_ARGS="$SHORT_PG_LOG --crimson-osd-scheduler-concurrency=3"
    setup_cluster $dir || return 1
    local i
    for i in $(seq 1 10); do
        make_file $dir/located$i 64
        timeout 120 rados -p $POOL --object-locator key$i \
            put located$i $dir/located$i || return 1
    done
    STORE=seastore run_store_osd $dir 2 $OSD_ARGS --debug-osd=20 || return 1
    save_cmdline $dir 2 || return 1
    ceph osd out 1 || return 1
    wait_until_moved $POOL 1 || return 1

    stop_osd $dir 2 || return 1
    wait_for_peered || return 1
    # these move the log on
    put_objects $dir $(seq -f obj%g 1 10) || return 1
    for i in $(seq 1 10); do
        STORE=seastore store_tool $dir 2 located$i rm-attr _ || return 1
    done
    local scans=$(count_in_logs $dir 'enter .*BackfillState::PrimaryScanning')
    start_osd 2 || return 1
    wait_for_clean || return 1
    if [ $(count_in_logs $dir 'enter .*BackfillState::PrimaryScanning') = $scans ]; then
        echo "SETUP FAILED: there was no backfill"
        return 1
    fi
    echo "$(count_in_logs $dir 'not removing .*located') removals came after the push"

    echo "without osd.0"
    stop_osd $dir 0 || return 1
    wait_for_peered || return 1
    local result=0
    check_located_objects $dir || result=1
    check_objects $dir || result=1
    start_osd 0 || return 1
    wait_for_clean || return 1
    no_osd_crashed $dir || return 1
    return $result
}

main replicated-recovery "$@"
