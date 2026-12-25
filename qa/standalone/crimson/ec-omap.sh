#!/usr/bin/env bash
# Omap on an EC pool of crimson OSDs with EC optimizations. An EC write
# keeps its omap updates in the ECOmapJournal of the primary until the log
# entry is rolled forward, so the reads must merge the journal with the
# store. A recovery reads the omap from one shard that can be the primary,
# and pushes it to the shards that recover.
# Run from build/:
#   ../qa/run-standalone.sh crimson/ec-omap.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7232" # git grep '\<7232\>' : there must be only one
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

# a cluster of three crimson OSDs and an EC pool ecpool of one PG
function setup_ec_pool() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=seastore \
            --crimson-reactor-backend=epoll --debug-osd=20 || return 1
    done
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool ecpool 1 1 erasure ecprofile || return 1
    # the PG stays active with one shard down
    ceph osd pool set ecpool min_size 2 || return 1
    wait_for_clean || return 1
    ceph osd pool ls detail
    test "$(ceph osd pool get ecpool supports_omap --format=json |
            jq -r .supports_omap)" = true || return 1
}

function check_no_crash() {
    local dir=$1
    local id
    for id in 0 1 2; do
        # a fatal signal, a failed assert included, logs "Aborting Got
        # SIG... on shard N - Stopping all shards"
        if grep 'Stopping all shards' $dir/osd.$id.log; then
            echo "osd.$id crashed"
            return 1
        fi
    done
}

# compare the omap of $obj with $dir/expected.$obj: one "key value" per line
function check_omap() {
    local dir=$1
    local obj=$2

    timeout 60 rados -p ecpool listomapkeys $obj > $dir/keys.$obj || return 1
    if ! diff <(cut -d' ' -f1 $dir/expected.$obj) $dir/keys.$obj; then
        echo "the omap keys of $obj differ"
        return 1
    fi
    local key value got
    while read key value; do
        got=$(timeout 60 rados -p ecpool getomapval $obj $key /dev/stdout) ||
            return 1
        if [ "$got" != "$value" ]; then
            echo "$obj $key: '$got' instead of '$value'"
            return 1
        fi
    done < $dir/expected.$obj
}

function TEST_ec_omap_ops() {
    local dir=$1

    setup_ec_pool $dir || return 1
    # whole stripes: a read past the end of an EC object aborts the OSD
    # until https://tracker.ceph.com/issues/84502 is fixed
    head -c $((2 * 32768)) /dev/urandom > $dir/data
    timeout 60 rados -p ecpool put obj $dir/data || return 1

    # each read comes right after the write, while the update can still be
    # in the journal only
    local i
    for i in $(seq -w 1 30); do
        timeout 60 rados -p ecpool setomapval obj key$i value$i || return 1
        test "$(timeout 60 rados -p ecpool getomapval obj key$i /dev/stdout)" \
            = value$i || return 1
    done
    timeout 60 rados -p ecpool setomapval obj key05 changed || return 1
    test "$(timeout 60 rados -p ecpool getomapval obj key05 /dev/stdout)" \
        = changed || return 1
    timeout 60 rados -p ecpool rmomapkey obj key10 || return 1
    ! timeout 60 rados -p ecpool getomapval obj key10 /dev/stdout || return 1

    : > $dir/expected.obj
    for i in $(seq -w 1 30); do
        case $i in
            05) echo "key$i changed" ;;
            10) ;;
            *) echo "key$i value$i" ;;
        esac
    done >> $dir/expected.obj
    check_omap $dir obj || return 1
    test "$(timeout 60 rados -p ecpool listomapvals obj | grep -c '^key')" \
        = 29 || return 1

    timeout 60 rados -p ecpool setomapheader obj header1 || return 1
    test "$(timeout 60 rados -p ecpool getomapheader obj /dev/stdout)" \
        = header1 || return 1

    # a new object with only omap
    timeout 60 rados -p ecpool setomapval omaponly k v || return 1
    test "$(timeout 60 rados -p ecpool getomapval omaponly k /dev/stdout)" \
        = v || return 1

    timeout 60 rados -p ecpool clearomap obj || return 1
    test -z "$(timeout 60 rados -p ecpool listomapkeys obj)" || return 1
    # the data is still there
    timeout 60 rados -p ecpool get obj $dir/got || return 1
    cmp $dir/data $dir/got || return 1

    # a delete, then the same name again: no omap of the old object
    timeout 60 rados -p ecpool setomapval obj2 old 1 || return 1
    timeout 60 rados -p ecpool rm obj2 || return 1
    timeout 60 rados -p ecpool setomapval obj2 new 2 || return 1
    test "$(timeout 60 rados -p ecpool listomapkeys obj2)" = new || return 1

    check_no_crash $dir || return 1
}

function TEST_ec_omap_recovery() {
    local dir=$1

    setup_ec_pool $dir || return 1
    local -a acting
    acting=($(ceph pg map 1.0 --format=json | jq -r '.acting[]'))
    echo "acting: ${acting[@]}"
    # shard 0 and the parity shard 2 can be the primary, shard 1 cannot
    local primary=${acting[0]}
    local other=${acting[2]}
    test "$(get_primary ecpool obj1)" = $primary || return 1

    local i j
    for i in 1 2 3; do
        : > $dir/expected.obj$i
        for j in $(seq -w 1 20); do
            timeout 60 rados -p ecpool setomapval obj$i key$j v$i.$j || return 1
            echo "key$j v$i.$j" >> $dir/expected.obj$i
        done
    done
    timeout 60 rados -p ecpool setomapheader obj1 header1 || return 1

    # osd.$other misses these updates
    ceph osd set noup || return 1
    ceph osd down $other || return 1
    wait_for_osd down $other || return 1
    for i in 1 2; do
        timeout 60 rados -p ecpool setomapval obj$i key99 new$i || return 1
        echo "key99 new$i" >> $dir/expected.obj$i
        timeout 60 rados -p ecpool rmomapkey obj$i key01 || return 1
        sed -i '/^key01 /d' $dir/expected.obj$i
    done
    timeout 60 rados -p ecpool setomapheader obj1 header2 || return 1
    timeout 60 rados -p ecpool setomapval obj4 only new4 || return 1
    echo "only new4" > $dir/expected.obj4
    ceph osd unset noup || return 1
    wait_for_osd up $other || return 1
    wait_for_clean || return 1

    # now osd.$other is the primary, and reads what it recovered
    ceph osd set noup || return 1
    ceph osd down $primary || return 1
    wait_for_osd down $primary || return 1
    local tries
    for tries in $(seq 1 60); do
        test "$(get_primary ecpool obj1)" = $other && break
        sleep 1
    done
    test "$(get_primary ecpool obj1)" = $other || return 1
    for i in 1 2 3 4; do
        check_omap $dir obj$i || return 1
    done
    test "$(timeout 60 rados -p ecpool getomapheader obj1 /dev/stdout)" \
        = header2 || return 1
    ceph osd unset noup || return 1
    wait_for_osd up $primary || return 1
    wait_for_clean || return 1

    check_no_crash $dir || return 1
}

main ec-omap "$@"
