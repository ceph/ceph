#!/usr/bin/env bash
#
# osd_client_message_cap must not hold back requests from other OSDs. During a
# pool migration the reads of an object's clones wait on the source until the
# target has copied the head. If they take every slot, and the target's
# copy-get needs one too, neither can finish.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7391" # git grep '\<7391\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# Reads the clones of all the objects, 32 reads at a time, until killed
function read_clones() {
    exec python3 - "$@" <<'EOF'
import sys, threading
import rados
cluster = rados.Rados()
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])
nobj = int(sys.argv[2])
ioctx.set_read(ioctx.lookup_snap('s1').snap_id)
slots = threading.Semaphore(32)
i = 0
while True:
    slots.acquire()
    ioctx.aio_read('obj%d' % (i % nobj), 4096, 0, lambda c, d: slots.release())
    i += 1
EOF
}

function TEST_clone_reads_during_migration() {
    local dir=$1
    local pool=mig
    local nobj=4
    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    # The target handles each copy-from late, so the reads have time to pile up
    run_osd $dir 0 --osd_client_message_cap=8 || return 1
    run_osd $dir 1 --ms_inject_delay_type=osd --ms_inject_delay_probability=1 \
        --ms_inject_delay_max=1 || return 1
    ceph config set global enable_experimental_unrecoverable_data_corrupting_features poolmigration || return 1
    ceph osd set-require-min-compat-client vampire || return 1
    ceph osd pool set noautoscale || return 1
    ceph osd crush rm-device-class osd.0 osd.1 || return 1
    ceph osd crush set-device-class src osd.0 || return 1
    ceph osd crush set-device-class tgt osd.1 || return 1
    ceph osd crush rule create-replicated src-rep default osd src || return 1
    ceph osd crush rule create-replicated tgt-rep default osd tgt || return 1
    ceph config set global mon_allow_pool_size_one true || return 1
    ceph osd pool create $pool 1 1 replicated src-rep || return 1
    ceph osd pool set $pool size 1 --yes-i-really-mean-it || return 1
    wait_for_clean || return 1

    dd if=/dev/urandom of=$dir/data bs=4096 count=4 || return 1
    for i in $(seq 0 $((nobj - 1))) ; do
        rados -p $pool put obj$i $dir/data || return 1
    done
    rados -p $pool mksnap s1 || return 1
    for i in $(seq 0 $((nobj - 1))) ; do
        rados -p $pool put obj$i $dir/data || return 1
    done

    read_clones $pool $nobj &
    local reader=$!
    sleep 2
    ceph osd pool migrate $pool --pool_type replicated --size 1 --rule tgt-rep --yes-i-really-mean-it || return 1

    local migrated=1
    for i in $(seq 1 60) ; do
        if ceph osd dump --format=json | jq -e \
            ".pools[] | select(.pool_name == \"$pool\") | has(\"migration_src\") | not" > /dev/null ; then
            migrated=0
            break
        fi
        sleep 1
    done
    kill $reader
    wait $reader
    return $migrated
}

main osd-client-message-cap "$@"
