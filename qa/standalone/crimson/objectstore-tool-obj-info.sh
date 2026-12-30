#!/usr/bin/env bash
# The crimson-objectstore-tool commands that modify the object info: they
# must leave the object info, the snapset and the stored data consistent.
# Run from build/:
#   ../qa/run-standalone.sh crimson/objectstore-tool-obj-info.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7233" # git grep '\<7233\>' : there must be only one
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

NO_DIGEST=0xffffffff

# one OSD, and the pool 'test' with one PG and one replica
function start_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    start_osd $dir || return 1
    create_pool test 1 1 || return 1
    wait_for_clean || return 1
}

function start_osd() {
    local dir=$1
    run_crimson_osd $dir 0 --osd-objectstore=seastore \
        --crimson-reactor-backend=epoll || return 1
}

function cot() {
    local dir=$1
    shift
    crimson-objectstore-tool --data-path $dir/0 "$@"
}

# the JSON spec of an object. 'snap' is -2 for the head.
function object_spec() {
    local dir=$1
    local name=$2
    local snap=$3
    cot $dir --op list $name | grep "\"snapid\":$snap[,}]"
}

function expect_eq() {
    local what=$1
    local actual=$2
    local expected=$3
    if [ "$actual" != "$expected" ]; then
        echo "$what: got '$actual', expected '$expected'"
        return 1
    fi
}

# a field of the object info
function info_field() {
    local dir=$1
    local spec=$2
    local field=$3
    cot $dir "$spec" dump | jq -r ".info.$field"
}

function has_digest() {
    local digest=$(info_field "$1" "$2" data_digest)
    [[ "$digest" == 0x* && "$digest" != $NO_DIGEST ]] || {
        echo "no data digest to begin with: '$digest'"
        return 1
    }
}

# the object info and the stored data have this size
function expect_size() {
    local dir=$1
    local spec=$2
    local size=$3
    expect_eq "object info size" "$(info_field $dir "$spec" size)" $size || return 1
    rm -f $dir/bytes
    cot $dir "$spec" get-bytes $dir/bytes || return 1
    expect_eq "stored size" "$(stat -c %s $dir/bytes)" $size || return 1
}

# the size of a clone, as recorded in the snapset of the head
function clone_size() {
    local dir=$1
    local head=$2
    local snap=$3
    cot $dir "$head" get-attr snapset > $dir/snapset || return 1
    # ceph-dencoder rejects the options in CEPH_ARGS
    CEPH_ARGS= ceph-dencoder type SnapSet import $dir/snapset decode dump_json | \
        jq ".clones[] | select(.snap == $snap) | .size"
}

# Restart the OSD, and deep-scrub the PG: no object may be inconsistent.
# The PG itself may be: the tool does not update its stats.
function expect_scrub_finds_no_bad_object() {
    local dir=$1
    local pgid=$2

    start_osd $dir || return 1
    wait_for_clean || return 1
    pg_deep_scrub $pgid || return 1
    rados list-inconsistent-obj $pgid > $dir/objs || return 1
    expect_eq "inconsistent objects" \
        "$(jq '.inconsistents | length' $dir/objs)" 0 || return 1
    rados list-inconsistent-snapset $pgid > $dir/snapsets || return 1
    expect_eq "inconsistent snapsets" \
        "$(jq '.inconsistents | length' $dir/snapsets)" 0 || return 1
}

function TEST_clear_data_digest() {
    local dir=$1

    start_cluster $dir || return 1
    head -c 10000 /dev/urandom > $dir/data
    rados -p test put obj $dir/data || return 1
    local pgid=$(get_pg test obj)
    # crimson OSDs do not stop on TERM
    kill_daemons $dir KILL osd || return 1

    local obj=$(object_spec $dir obj -2)
    has_digest $dir "$obj" || return 1

    cot $dir "$obj" clear-data-digest || return 1
    expect_eq "data digest" \
        "$(info_field $dir "$obj" data_digest)" $NO_DIGEST || return 1
    # nothing else was modified
    expect_size $dir "$obj" 10000 || return 1
    cmp $dir/data $dir/bytes || return 1

    # there is nothing to clear if there is no object info
    cot $dir "$obj" rm-attr _ || return 1
    ! cot $dir "$obj" clear-data-digest || return 1
}

function TEST_set_size() {
    local dir=$1

    start_cluster $dir || return 1
    head -c 10000 /dev/urandom > $dir/data
    local name
    for name in shrink grow same; do
        rados -p test put $name $dir/data || return 1
    done
    local pgid=$(get_pg test shrink)
    kill_daemons $dir KILL osd || return 1

    local obj
    local name_size
    for name_size in shrink:100 grow:20000; do
        local size=${name_size#*:}
        obj=$(object_spec $dir ${name_size%:*} -2)
        has_digest $dir "$obj" || return 1
        cot $dir "$obj" set-size $size || return 1
        expect_size $dir "$obj" $size || return 1
        # the digest of the old data
        expect_eq "data digest" \
            "$(info_field $dir "$obj" data_digest)" $NO_DIGEST || return 1
    done
    # the data is not modified, so the digest is still valid
    obj=$(object_spec $dir same -2)
    cot $dir "$obj" set-size 10000 || return 1
    expect_size $dir "$obj" 10000 || return 1
    has_digest $dir "$obj" || return 1

    expect_scrub_finds_no_bad_object $dir $pgid || return 1
}

function TEST_set_size_of_clone() {
    local dir=$1

    start_cluster $dir || return 1
    head -c 10000 /dev/urandom > $dir/data
    head -c 5000 /dev/urandom > $dir/data2
    rados -p test put obj $dir/data || return 1
    rados -p test mksnap snap1 || return 1
    rados -p test put obj $dir/data2 || return 1
    local pgid=$(get_pg test obj)
    kill_daemons $dir KILL osd || return 1

    local head=$(object_spec $dir obj -2)
    local clone=$(object_spec $dir obj 1)
    expect_eq "clone_size" "$(clone_size $dir "$head" 1)" 10000 || return 1

    cot $dir "$clone" set-size 100 || return 1
    expect_size $dir "$clone" 100 || return 1
    expect_eq "clone_size" "$(clone_size $dir "$head" 1)" 100 || return 1
    # the head keeps its own size
    expect_size $dir "$head" 5000 || return 1

    expect_scrub_finds_no_bad_object $dir $pgid || return 1

    # a clone that is not in the snapset cannot be resized
    kill_daemons $dir KILL osd || return 1
    cot $dir "$head" clear-snapset clone_size || return 1
    ! cot $dir "$clone" set-size 50 || return 1
    expect_size $dir "$clone" 100 || return 1
}

main objectstore-tool-obj-info "$@"
