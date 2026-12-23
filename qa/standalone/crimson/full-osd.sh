#!/usr/bin/env bash
# Recovery onto a crimson OSD that is almost out of space. As a classic OSD it
# aborts when it is above osd_failsafe_full_ratio and gets data to recover,
# before the store itself has no space left. With more space, or with a higher
# limit, it recovers.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/full-osd.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7380" # git grep '\<7380\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool
OSDS="0 1 2"

# setup_cluster <dir> <replicated or erasure>: a pool with one PG on all OSDs
function setup_cluster() {
    local dir=$1
    local type=$2

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # As soon as the monitors know that an OSD is full, the recovery of its
        # PGs waits (recovery_toofull). The check that is tested here is for
        # what arrives before that.
        run_store_osd $dir $id --debug-osd=20 \
            --osd-debug-skip-full-check-in-recovery=true || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        create_pool $POOL 1 1 erasure ecprofile || return 1
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
    else
        create_pool $POOL 1 1 replicated || return 1
        ceph osd pool set $POOL size 3 || return 1
    fi
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
}

# put_objects <dir> <KiB> <name>...
function put_objects() {
    local dir=$1
    local size=$2
    shift 2
    local name
    for name in "$@"; do
        dd if=/dev/urandom of=$dir/$name.data bs=1024 count=$size 2>/dev/null
        timeout 120 rados -p $POOL put $name $dir/$name.data || return 1
    done
}

function check_objects() {
    local dir=$1
    local result=0
    local file name
    for file in $dir/*.data; do
        name=$(basename $file .data)
        if ! timeout 120 rados -p $POOL get $name $dir/out; then
            echo "WRONG $name: cannot read it"
            result=1
        elif ! cmp $file $dir/out; then
            echo "WRONG $name: not the right data"
            result=1
        fi
    done
    return $result
}

# set_full_ratios <nearfull> <backfillfull> <full>
function set_full_ratios() {
    ceph osd set-nearfull-ratio $1 || return 1
    ceph osd set-backfillfull-ratio $2 || return 1
    ceph osd set-full-ratio $3 || return 1
}

# recovery_of_full_osd <dir> <replicated or erasure> <0: primary, 1: replica>
#     <what the OSD logs when it aborts>
function recovery_of_full_osd() {
    local dir=$1
    local type=$2
    local position=$3
    local message=$4

    setup_cluster $dir $type || return 1
    # so that the OSDs are not empty
    put_objects $dir 4096 $(seq -f before%g 1 8) || return 1
    flush_pg_stats || return 1

    local -a acting=($(get_osds $POOL before1))
    local id=${acting[$position]}
    local used=$(ceph osd df -f json | jq -r \
        ".nodes[] | select(.id == $id) | .kb_used / .kb")
    echo "acting ${acting[*]}: osd.$id misses writes, $used of it is in use"
    if ! awk "BEGIN { exit !($used > 0) }"; then
        echo "osd.$id does not say how much it uses: this test says nothing"
        return 1
    fi

    local -a cmd
    mapfile -d '' -t cmd < /proc/$(cat $dir/osd.$id.pid)/cmdline
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    wait_for_peered || return 1
    put_objects $dir 256 $(seq -f missed%g 1 4) || return 1

    # The limit is never below the other ratios, so these have to be lower too.
    # The other OSDs keep a high limit: they only are full.
    set_full_ratios $(awk "BEGIN { printf \"%.12f %.12f %.12f\", \
        $used / 16, $used / 8, $used / 4 }") || return 1
    local limit=$(awk "BEGIN { printf \"%.12f\", $used / 4 }")
    # no core of the abort that this test wants: teardown fails if it finds one
    (ulimit -c 0; exec "${cmd[@]}" --osd-failsafe-full-ratio=$limit) &
    local pid=$!
    local i
    for ((i = 0; i < 120; i++)); do
        kill -0 $pid 2>/dev/null || break
        sleep 1
    done
    if [ $i = 120 ]; then
        echo "WRONG: osd.$id is too full, and recovers"
        return 1
    fi
    local line
    for line in 'of the store, or of this shard of it, are in use' "$message"; do
        if ! grep -- "$line" $dir/osd.$id.log; then
            echo "WRONG: osd.$id stopped, but does not log '$line'"
            return 1
        fi
    done
    # what the client has written is still there
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    wait_for_peered || return 1
    check_objects $dir || return 1

    # the way out: a higher limit
    set_full_ratios 0.85 0.90 0.95 || return 1
    "${cmd[@]}" &
    wait_for_osd up $id || return 1
    wait_for_clean || return 1
    without_each_osd $dir "$OSDS" check_objects $dir || return 1
    for i in $OSDS; do
        [ $i = $id ] && continue
        if grep -l 'ceph_assert\|Aborting\|are in use, the limit' \
                $dir/osd.$i.log; then
            echo "WRONG: osd.$i crashed too"
            return 1
        fi
    done
}

function TEST_full_primary() {
    recovery_of_full_osd $1 replicated 0 \
        'Out of space (failsafe) processing pull response'
}

function TEST_full_replica() {
    recovery_of_full_osd $1 replicated 1 \
        'Out of space (failsafe) processing push request'
}

function TEST_full_primary_of_ec_pool() {
    recovery_of_full_osd $1 erasure 0 \
        'Out of space (failsafe) processing push request'
}

function TEST_full_shard_of_ec_pool() {
    recovery_of_full_osd $1 erasure 1 \
        'Out of space (failsafe) processing push request'
}

main full-osd "$@"
