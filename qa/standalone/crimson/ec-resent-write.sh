#!/usr/bin/env bash
# A client sends a request again when it loses its connection. If the request
# is a write that the primary has in its log already, the answer must still
# wait until every shard has the write: until then peering can undo it, and
# the client would have been told that it is safe.
#
# The write is held up by stopping one shard with SIGSTOP. The client loses
# its connection because it is told to drop connections that were idle for two
# seconds, and nothing comes in while it waits for the write.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-resent-write.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7241" # git grep '\<7241\>' : there must be only one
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

# Three crimson OSDs on object store $2, and a k=2 m=1 pool with one PG, so
# that all objects have the same primary
function setup_cluster() {
    local dir=$1
    local store=$2

    local -a store_args=(--osd-objectstore=$store)
    if [ $store = seastore ]; then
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
    ceph osd erasure-code-profile set ecprofile k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool $POOL 1 1 erasure ecprofile || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    ceph osd pool set $POOL min_size 2 || return 1
    wait_for_clean || return 1

    # A stopped OSD misses its heartbeats. No OSD may go down unless the test
    # says so. This stays set until the end.
    ceph osd set noout || return 1
    ceph osd set nodown || return 1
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

# Wait for each to boot: with nodown set, the map can call it up all along.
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
            [ "$(up_from $id)" != ${before[$id]} ] && break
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
        echo "WRONG an OSD crashed"
        return 1
    fi
}

# start_client <dir> <object> <argument of rados>...
#
# $dir/<object>.rc gets the exit code when the client is done. Use an object
# for one client only.
function start_client() {
    local dir=$1
    local name=$2
    shift 2
    (
        timeout 240 rados --ms-connection-idle-timeout=2 -p $POOL "$@" \
            2> $dir/$name.err
        echo $? > $dir/$name.rc.new
        mv $dir/$name.rc.new $dir/$name.rc
    ) &
}

function client_done() {
    [ -e $1/$2.rc ]
}

# wait_for_client <dir> <object> <exit code it must have>
function wait_for_client() {
    local dir=$1
    local name=$2
    local expected=$3
    local i
    for ((i = 0; i < 600; i++)); do
        client_done $dir $name && break
        sleep 0.2
    done
    if [ $i = 600 ]; then
        echo "WRONG $name: the client got no reply in 120 seconds"
        return 1
    fi
    cat $dir/$name.err
    local rc=$(cat $dir/$name.rc)
    if [ $rc != $expected ]; then
        echo "WRONG $name: the client ended with $rc, not $expected"
        return 1
    fi
}

# how many sub-writes osd.$2 has committed
function commits() {
    grep -c 'transaction commited!' $1/osd.$2.log
}

# How often osd.$2 got the request for object $3. A resent request that waits
# keeps the next one from getting further than this.
function received() {
    grep 'waited for active, entering get_obc stage' $1/osd.$2.log | \
        grep -c ":::$3:head"
}

# how often osd.$2 looked for the request for object $3 in its log
function looked_up() {
    grep 'checking already_complete' $1/osd.$2.log | grep -c ":::$3:head"
}

# wait_for_resends <dir> <primary> <object>
#
# Wait until the primary has looked up a resent request in its log, and then
# until the client is done, which it must not be, or has sent its request two
# more times.
function wait_for_resends() {
    local dir=$1
    local primary=$2
    local name=$3
    local i
    for ((i = 0; i < 450; i++)); do
        if [ $(looked_up $dir $primary $name) -ge 2 ]; then
            client_done $dir $name && break
            [ $(received $dir $primary $name) -ge 4 ] && break
        fi
        sleep 0.2
    done
    echo "$name: received $(received $dir $primary $name) times," \
        "looked up $(looked_up $dir $primary $name) times"
    if [ $i = 450 ]; then
        echo "SETUP FAILED: the client did not send its request again in 90 seconds"
        return 1
    fi
}

# not_done_yet <dir> <object>: no reply while one shard is stopped
function not_done_yet() {
    local dir=$1
    local name=$2
    if client_done $dir $name; then
        cat $dir/$name.err
        echo "WRONG $name: the client got a reply, but one shard does not have the write"
        return 1
    fi
}

# check_data <dir> <object> <file>
function check_data() {
    local dir=$1
    local name=$2
    local expected=$3
    if ! timeout 60 rados -p $POOL get $name $dir/$name.out; then
        echo "WRONG $name: cannot read it"
        return 1
    elif ! cmp $expected $dir/$name.out; then
        echo "WRONG $name: wrong data"
        return 1
    fi
}

# With each OSD down in turn, so that every shard's data is used
function check_data_on_every_shard() {
    local dir=$1
    local result=0
    check_data "$@" || result=1
    local id
    for id in $OSDS; do
        echo "without osd.$id"
        kill_daemons $dir KILL osd.$id || return 1
        ceph osd down $id || return 1
        wait_for_osd down $id || return 1
        wait_for_peered || return 1
        check_data "$@" || result=1
        start_osds $id || return 1
        wait_for_clean || return 1
    done
    return $result
}

function make_file() {
    dd if=/dev/urandom of=$1 bs=1024 count=64 2>/dev/null
}

# The stopped shard goes on: only then may the client get its reply.
function resent_write_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    make_file $dir/old
    make_file $dir/new
    timeout 120 rados -p $POOL put obj $dir/old || return 1
    local -a acting=($(get_osds $POOL obj))
    local primary=${acting[0]}
    local frozen=${acting[1]}

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    # not obj: every request for this object must be one of the client below
    local name=resent
    start_client $dir $name put $name $dir/new
    wait_for_resends $dir $primary $name || return 1
    local result=0
    not_done_yet $dir $name || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir $name 0 || result=1
    # an early reply is wrong enough: do not spend minutes on the data
    [ $result = 0 ] || return 1

    wait_for_clean || return 1
    check_data_on_every_shard $dir $name $dir/new || result=1
    check_data $dir obj $dir/old || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_resent_write_bluestore() {
    resent_write_test $1 bluestore
}

function TEST_resent_write_seastore() {
    resent_write_test $1 seastore
}

# The stopped shard dies and never gets the write. Then peering undoes it on
# the others, so a client that already had its reply has lost data. A client
# without a reply sends the write once more, and has it done again.
function lost_write_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    make_file $dir/new
    local name=lost
    local -a acting=($(get_osds $POOL $name))
    local primary=${acting[0]}
    local data=${acting[1]}
    # the parity: the PG takes the log of the shard that has the least
    local frozen=${acting[2]}
    # not $name: every request for that must be one of the client below
    timeout 120 rados -p $POOL put other $dir/new || return 1
    wait_for_clean || return 1

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    local before=$(commits $dir $data)
    start_client $dir $name put $name $dir/new
    wait_for_resends $dir $primary $name || return 1
    if [ $(commits $dir $data) -le $before ]; then
        echo "SETUP FAILED: the second data shard did not commit the write"
        return 1
    fi
    if client_done $dir $name; then
        echo "the client was told that the write is safe"
    fi

    # The stopped OSD first: it must not get to read the write.
    local id
    for id in $frozen $primary $data; do
        kill -KILL $(cat $dir/osd.$id.pid)
    done
    start_osds $OSDS || return 1
    local result=0
    wait_for_client $dir $name 0 || result=1
    wait_for_clean || return 1
    if ! check_data $dir $name $dir/new; then
        echo "WRONG $name: the write was acknowledged, and it is lost"
        result=1
    fi
    no_osd_crashed $dir || result=1
    [ $result = 0 ] || return 1
    check_data_on_every_shard $dir $name $dir/new || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_lost_write_bluestore() {
    lost_write_test $1 bluestore
}

function TEST_lost_write_seastore() {
    lost_write_test $1 seastore
}

# An operation that fails is logged without a write. The shards must have that
# log entry as well before the client gets the error.
function resent_error_test() {
    local dir=$1
    local store=$2

    if ! setup_cluster $dir $store; then
        echo "SETUP FAILED: this says nothing about resent writes"
        return 1
    fi
    make_file $dir/data
    local -a acting=($(get_osds $POOL missing))
    local primary=${acting[0]}
    local frozen=${acting[1]}

    kill -STOP $(cat $dir/osd.$frozen.pid) || return 1
    start_client $dir missing rm missing
    wait_for_resends $dir $primary missing || return 1
    local result=0
    not_done_yet $dir missing || result=1
    kill -CONT $(cat $dir/osd.$frozen.pid) || return 1
    wait_for_client $dir missing 1 || result=1
    if ! grep -q '(2) No such file or directory' $dir/missing.err; then
        echo "WRONG missing: the error is not ENOENT"
        result=1
    fi

    # the PG takes writes to the object after that
    if ! timeout 60 rados -p $POOL put missing $dir/data; then
        echo "WRONG missing: cannot write it"
        return 1
    fi
    check_data $dir missing $dir/data || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_resent_error_bluestore() {
    resent_error_test $1 bluestore
}

function TEST_resent_error_seastore() {
    resent_error_test $1 seastore
}

main ec-resent-write "$@"
