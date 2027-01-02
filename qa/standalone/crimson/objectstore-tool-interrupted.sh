#!/usr/bin/env bash
#
# ceph-objectstore-tool marks a PG while it imports or removes it. If it is
# interrupted, the PG is not complete, and keeps the mark. A Crimson OSD must
# then remove the PG when it starts, as a Classic OSD does, and recover it from
# the other OSDs.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/objectstore-tool-interrupted.sh
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7237" # git grep '\<7237\>' : there must be only one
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

PG_NUM=4
NUM_OBJECTS=300   # several removal transactions for each PG

# Two OSDs, each has a copy of every PG. osd_args is also used for the restart.
function create_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=2 --osd_pool_default_min_size=1 || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1; do
        run_crimson_osd $dir $id $osd_args || return 1
    done
    create_pool foo $PG_NUM $PG_NUM || return 1
    wait_for_clean || return 1

    timeout 120 rados -p foo bench 60 write -b 4096 -t 16 \
        --max-objects $NUM_OBJECTS --no-cleanup || return 1
}

function stop_osd() {
    local dir=$1
    # crimson OSDs do not stop on TERM
    kill_daemons $dir KILL osd.0 || return 1
    ceph osd down 0 || return 1
}

# activate_osd() starts a Classic OSD if the store is BlueStore
function start_osd() {
    local dir=$1
    local crimson_osd=ceph-osd-crimson
    [ -x ./bin/crimson-osd ] && crimson_osd=./bin/crimson-osd

    $crimson_osd -i 0 $CEPH_ARGS --osd-data=$dir/0 --run-dir=$dir \
        $osd_args --ms-bind-msgr2=true --ms-bind-msgr1=false --chdir= \
        --admin-socket=$(get_asok_path) --log-file=$dir/\$name.log \
        --pid-file=$dir/\$name.pid &
    wait_for_osd up 0 || return 1
    wait_for_clean || return 1
}

function cot() {
    local dir=$1
    shift
    if [ "$(cat $dir/0/type)" = seastore ]; then
        crimson-objectstore-tool --data-path $dir/0 "$@"
    else
        # --no-superblock: the command does not need the OSD's superblock
        ceph-objectstore-tool --no-mon-config --no-superblock \
            --data-path $dir/0 "$@"
    fi
}

function list_objects() {
    local dir=$1
    local pgid=$2
    # the tool may also print messages to stdout
    cot $dir --op list --pgid $pgid | grep '"oid":"benchmark_data' | \
        jq -r '.[1].oid' | sort
}

# The tool's name for the pgmeta object is an empty string
function mark_pg() {
    local dir=$1
    local pgid=$2
    printf '\001' > $dir/mark
    cot $dir --pgid $pgid '' set-omap _remove $dir/mark || return 1
    cot $dir --pgid $pgid '' list-omap | grep -x _remove || return 1
}

# some of the objects are gone
function interrupt_removal() {
    local dir=$1
    local pgid=$2
    mark_pg $dir $pgid || return 1
    local obj
    for obj in $(head -2 $dir/objects.$pgid); do
        cot $dir --pgid $pgid $obj remove || return 1
    done
}

# the metadata is written at the end of the import: there is no epoch, no info
function interrupt_import() {
    local dir=$1
    local pgid=$2
    mark_pg $dir $pgid || return 1
    local key
    for key in _epoch _info; do
        cot $dir --pgid $pgid '' rm-omap $key || return 1
    done
    ! cot $dir --pgid $pgid '' list-omap | grep -x _epoch || return 1
}

# the PGs that were removed when osd.0 started, from line $2 of its log
function removed_pgs() {
    local dir=$1
    local from=$2
    tail -n +$from $dir/osd.0.log | \
        sed -n 's/.*load_pgs: removing \([0-9a-fs.]*\): .*/\1/p' | sort | xargs
}

function check_interrupted() {
    local dir=$1
    create_cluster $dir || return 1

    local poolid=$(ceph osd dump --format=json | \
        jq '.pools[] | select(.pool_name == "foo") | .pool')
    local pgid
    stop_osd $dir || return 1
    for pgid in $poolid.{0..3}; do
        list_objects $dir $pgid > $dir/objects.$pgid
        # more than osd_target_transaction_size
        test $(wc -l < $dir/objects.$pgid) -gt 30 || return 1
    done

    # PG 3 is not touched
    interrupt_removal $dir $poolid.0 || return 1
    interrupt_removal $dir $poolid.1 || return 1
    interrupt_import $dir $poolid.2 || return 1

    local from=$(($(wc -l < $dir/osd.0.log) + 1))
    start_osd $dir || return 1
    test "$(removed_pgs $dir $from)" = \
        "$poolid.0 $poolid.1 $poolid.2" || return 1

    # all the objects are back, on both OSDs
    for pgid in $poolid.{0..3}; do
        pg_deep_scrub $pgid || return 1
    done
    ! ceph pg dump pgs | grep inconsistent || return 1
    stop_osd $dir || return 1
    for pgid in $poolid.{0..3}; do
        list_objects $dir $pgid > $dir/objects.after
        cmp $dir/objects.$pgid $dir/objects.after || return 1
        ! cot $dir --pgid $pgid '' list-omap | grep -x _remove || return 1
    done

    # the marks are gone: nothing to remove the next time
    from=$(($(wc -l < $dir/osd.0.log) + 1))
    start_osd $dir || return 1
    test -z "$(removed_pgs $dir $from)" || return 1
}

function TEST_interrupted_seastore() {
    local dir=$1
    local osd_args="--osd-objectstore=seastore --crimson-reactor-backend=epoll"
    check_interrupted $dir || return 1
}

# the PGs are divided among the cores
function TEST_interrupted_seastore_sharded() {
    local dir=$1
    local osd_args="--osd-objectstore=seastore --crimson-reactor-backend=epoll"
    osd_args+=" --crimson-cpu-num=3"
    check_interrupted $dir || return 1
}

function TEST_interrupted_bluestore() {
    local dir=$1
    local osd_args="--osd-objectstore=bluestore --crimson-reactor-backend=epoll"
    check_interrupted $dir || return 1
}

main objectstore-tool-interrupted "$@"
