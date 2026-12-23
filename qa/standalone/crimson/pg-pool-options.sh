#!/usr/bin/env bash
# The options of a pool, such as those for compression, on the PGs that an OSD
# makes while it runs: the children of a split, and a PG that comes from another
# OSD. The store has to know them before the first write, and not only after the
# next change of the pool or the next start of the OSD.
#
# Only BlueStore compresses.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/pg-pool-options.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7394" # git grep '\<7394\>' : there must be only one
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

MIB=$((1024 * 1024))

# put_objects <dir> <number> <prefix>: objects of 1 MiB that compress well
function put_objects() {
    local dir=$1
    local n=$2
    local prefix=$3
    [ -e $dir/text ] || head -c $MIB <(yes 'the same line again and again') > $dir/text
    local i
    for ((i = 0; i < n; i++)); do
        timeout 120 rados -p $POOL put $prefix$i $dir/text || return 1
    done
}

# How many bytes of the pool are compressed, as they were before that
function compressed() {
    timeout 60 ceph df detail -f json |
        jq --arg p $POOL '.pools[] | select(.name == $p) | .stats.compress_under_bytes'
}

# is_compressed <objects>: all of them. The statistics are some seconds old.
function is_compressed() {
    local want=$(($1 * MIB))
    local i n
    for ((i = 0; i < 60; i++)); do
        n=$(compressed)
        [ "${n:-0}" -ge $want ] && return 0
        sleep 1
    done
    echo "$n of $want bytes are compressed"
    return 1
}

# A pool that is compressed, with $2 objects. Its PGs have got the options as
# they were set.
#
# It has one copy of each object: only an OSD that is the primary of a PG says
# how much of the pool is compressed on it.
function setup_compressed_pool() {
    local dir=$1
    local objects=$2
    start_cluster $dir replicated 4 2 || return 1
    ceph config set mon mon_allow_pool_size_one true || return 1
    ceph osd pool set $POOL size 1 --yes-i-really-mean-it || return 1
    ceph osd pool set $POOL compression_algorithm snappy || return 1
    ceph osd pool set $POOL compression_mode force || return 1
    wait_for_clean || return 1
    put_objects $dir $objects before || return 1
    if ! is_compressed $objects; then
        echo "SETUP FAILED: the store does not compress"
        return 1
    fi
}

function TEST_split_child_has_pool_options() {
    local dir=$1

    setup_compressed_pool $dir 8 || return 1
    # The options are set again with every change of the pool, so there must be
    # none after the split. pgp_num stays as it is.
    set_pg_num 8 || return 1
    wait_for_clean || return 1
    put_objects $dir 32 after || return 1
    if ! is_compressed 40; then
        echo "WRONG: a PG that was split off does not compress"
        return 1
    fi
    check_no_crash $dir || return 1
}

function TEST_new_pg_has_pool_options() {
    local dir=$1

    local OSDS="0 1 2 3"
    setup_compressed_pool $dir 8 || return 1
    # another OSD takes the place of this one
    local osd=$(get_pool_primary)
    ceph osd out $osd || return 1
    local i
    for ((i = 0; i < 150; i++)); do
        ceph pg ls-by-pool $POOL -f json |
            jq -e --argjson osd $osd '.pg_stats | length > 0 and
                all(.acting | index($osd) == null)' > /dev/null && break
        sleep 2
    done
    if [ $i = 150 ]; then
        # what is written to it says nothing about a new PG
        ceph pg ls-by-pool $POOL
        echo "SETUP FAILED: osd.$osd still has a PG"
        return 1
    fi
    wait_for_clean || return 1
    put_objects $dir 16 after || return 1
    if ! is_compressed 24; then
        echo "WRONG: a PG does not compress on the OSD that has just got it"
        return 1
    fi
    check_no_crash $dir || return 1
}

main pg-pool-options "$@"
