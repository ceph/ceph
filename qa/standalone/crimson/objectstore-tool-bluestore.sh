#!/usr/bin/env bash
#
# ceph-objectstore-tool on a Crimson OSD that uses BlueStore.
#
# A Crimson OSD keeps its superblock and its snap mappers elsewhere than a
# Classic one, also when both use the same type of object store. The tool
# must find out which OSD the store belongs to.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7235" # git grep '\<7235\>' : there must be only one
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

# a cluster of one Crimson OSD, with a pool of one PG:
#   obj1..obj9     the first version is in a clone, for snap1
#   new1..new3     created after the snap
function create_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true \
        --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 --osd-objectstore=bluestore \
        --crimson-reactor-backend=epoll || return 1
    create_pool foo 1 1 || return 1
    wait_for_clean || return 1

    echo "first version" > $dir/v1
    echo "second version" > $dir/v2
    local i
    for i in $(seq 9); do
        timeout 60 rados -p foo put obj$i $dir/v1 || return 1
    done
    timeout 60 rados -p foo setomapval obj1 key1 val1 || return 1
    timeout 60 rados -p foo mksnap snap1 || return 1
    for i in $(seq 9); do
        timeout 60 rados -p foo put obj$i $dir/v2 || return 1
    done
    for i in $(seq 3); do
        timeout 60 rados -p foo put new$i $dir/v2 || return 1
    done
    pgid=$(get_pg foo obj1)
}

function stop_osd() {
    local dir=$1
    # crimson OSDs do not stop on TERM
    kill_daemons $dir KILL osd || return 1
}

# activate_osd() starts a Classic OSD if the store is BlueStore
function restart_osd() {
    local dir=$1
    local crimson_osd=ceph-osd-crimson
    [ -x ./bin/crimson-osd ] && crimson_osd=./bin/crimson-osd

    ceph osd down 0 || return 1
    $crimson_osd -i 0 $CEPH_ARGS --osd-data=$dir/0 --run-dir=$dir \
        --osd-objectstore=bluestore --crimson-reactor-backend=epoll \
        --ms-bind-msgr2=true --ms-bind-msgr1=false --chdir= \
        --admin-socket=$(get_asok_path) --log-file=$dir/\$name.log \
        --pid-file=$dir/\$name.pid &
    wait_for_osd up 0 || return 1
    wait_for_clean || return 1
}

# The tool must not complain of anything, even if it succeeds
function cot() {
    local dir=$1
    shift
    local rc=0
    ceph-objectstore-tool --no-mon-config --data-path $dir/0 "$@" \
        2> $dir/cot.err || rc=$?
    cat $dir/cot.err >&2
    if grep -iE 'error|fail' $dir/cot.err >&2; then
        return 1
    fi
    return $rc
}

# the snap mapper's keys, one in a line. The OSD must be down.
function mapper_keys() {
    local dir=$1
    cot $dir --pgid $pgid --namespace .internal_pg_local \
        snapmapper list-omap || return 1
}

function check_data() {
    local dir=$1
    local i
    for i in $(seq 9); do
        timeout 60 rados -p foo get obj$i $dir/out || return 1
        cmp $dir/out $dir/v2 || return 1
        timeout 60 rados -p foo -s snap1 get obj$i $dir/out || return 1
        cmp $dir/out $dir/v1 || return 1
    done
    for i in $(seq 3); do
        timeout 60 rados -p foo get new$i $dir/out || return 1
        cmp $dir/out $dir/v2 || return 1
    done
    timeout 60 rados -p foo getomapval obj1 key1 $dir/out || return 1
    [ "$(cat $dir/out)" = val1 ] || return 1
}

function TEST_superblock() {
    local dir=$1
    create_cluster $dir || return 1
    local uuid
    uuid=$(ceph osd dump --format json | jq -r '.osds[0].uuid') || return 1
    stop_osd $dir || return 1

    cot $dir --op dump-super --format json > $dir/super1 || return 1
    [ "$(jq -r .osd_fsid $dir/super1)" = "$uuid" ] || return 1
    [ "$(jq -r .whoami $dir/super1)" = 0 ] || return 1

    # writing it back changes nothing, and creates no second superblock
    cot $dir --op get-superblock --file $dir/super.bin || return 1
    cot $dir --op set-superblock --file $dir/super.bin || return 1
    cot $dir --op dump-super --format json > $dir/super2 || return 1
    diff $dir/super1 $dir/super2 || return 1
    cot $dir --op meta-list --format json > $dir/meta || return 1
    [ "$(grep -o osd_superblock $dir/meta | wc -l)" = 1 ] || return 1

    restart_osd $dir || return 1
    check_data $dir || return 1
}

function TEST_export_remove_import() {
    local dir=$1
    create_cluster $dir || return 1
    stop_osd $dir || return 1

    mapper_keys $dir > $dir/keys1 || return 1
    [ "$(grep -c obj $dir/keys1)" -ge 9 ] || return 1
    # the scan of all objects does not trip on the snap mapper
    cot $dir --op list --pgid $pgid > $dir/list1 || return 1

    cot $dir --op export --pgid $pgid --file $dir/pg.export || return 1
    if grep snapmapper $dir/cot.err; then
        echo "the snap mapper was exported"
        return 1
    fi

    cot $dir --op remove --pgid $pgid --force || return 1
    [ -z "$(cot $dir --op list-pgs | grep "^$pgid\$")" ] || return 1

    cot $dir --op import --file $dir/pg.export || return 1
    cot $dir --op list --pgid $pgid > $dir/list2 || return 1
    diff $dir/list1 $dir/list2 || return 1
    # the import has rebuilt the snap mapper
    mapper_keys $dir > $dir/keys2 || return 1
    diff $dir/keys1 $dir/keys2 || return 1

    # Crimson has no snap mapper in the meta collection
    cot $dir --op meta-list > $dir/meta || return 1
    if grep snapmapper $dir/meta; then
        return 1
    fi

    restart_osd $dir || return 1
    check_data $dir || return 1
    pg_deep_scrub $pgid || return 1
    ceph pg dump pgs
    if ceph pg dump pgs | grep ^$pgid | grep -q inconsistent; then
        return 1
    fi

    # the OSD finds the clones through the imported snap mapper
    timeout 60 rados -p foo rmsnap snap1 || return 1
    local i
    for i in $(seq 60); do
        rados -p foo listsnaps obj1 --format json > $dir/snaps || return 1
        [ "$(jq '.clones | length' $dir/snaps)" = 1 ] && return 0
        sleep 1
    done
    echo "the clone of obj1 was not trimmed"
    return 1
}

function TEST_remove_object() {
    local dir=$1
    create_cluster $dir || return 1
    stop_osd $dir || return 1

    mapper_keys $dir > $dir/keys1 || return 1
    grep -q obj1 $dir/keys1 || return 1
    grep -q obj2 $dir/keys1 || return 1

    # the clones are removed from the snap mapper as well
    cot $dir --pgid $pgid --head obj1 removeall || return 1
    mapper_keys $dir > $dir/keys2 || return 1
    grep -v obj1 $dir/keys1 | diff - $dir/keys2 || return 1

    # unless told not to
    cot $dir --pgid $pgid --head --rmtype nosnapmap obj2 removeall || return 1
    mapper_keys $dir > $dir/keys3 || return 1
    diff $dir/keys2 $dir/keys3 || return 1

    cot $dir --op list --pgid $pgid > $dir/list || return 1
    if grep -E '"obj[12]"' $dir/list; then
        return 1
    fi
    grep -q '"obj3"' $dir/list || return 1
}

main objectstore-tool-bluestore "$@"
