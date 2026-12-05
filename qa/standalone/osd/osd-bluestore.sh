#!/usr/bin/env bash

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

[ `uname` = FreeBSD ] && exit 0

function run() {
    local dir=$1
    shift

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function TEST_bluestore_lazy_allocator_file_remove() {
    local dir=$1

    export CEPH_MON="127.0.0.1:7146" # git grep '\<7146\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--bluestore_block_size=2G "
    CEPH_ARGS+="--bluestore_block_db_create=true "
    CEPH_ARGS+="--bluestore_block_db_size=1G "
    CEPH_ARGS+="--bluestore_block_wal_size=1G "
    CEPH_ARGS+="--bluestore_block_wal_create=true "
    CEPH_ARGS+="--bluestore_fsck_on_mount=true "
    CEPH_ARGS+="--log-to-stderr=false " # no need to spam stderr
    CEPH_ARGS+="--bluestore_debug_enforce_settings=ssd " # to make sure file allocator is in use

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)
  
    sleep 5

    ceph osd pool create foo 16 --size 1
    ceph osd pool set foo min_size 1
    sleep 1

    # write some objects
    timeout 10 rados bench -p foo 5 write -b 4096 --no-cleanup

    while kill $osd_pid0; do sleep 1 ; done
    ceph osd down 0

    #aft = allocator_file_timestamp
    aft_kind_terminate=$(ceph-bluestore-tool --path $dir/0 bluefs-files |
      jq '.[] | select(.name=="ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE") | .mtime')

    echo Allocator file timestamp = ${aft_kind_terminated}

    #getting some file from objectstore
    ceph-objectstore-tool --no-mon-config --data-path $dir/0 --op get-superblock --file osd_superblock

    aft_after_ro_operation=$(ceph-bluestore-tool --path $dir/0 bluefs-files |
      jq '.[] | select(.name=="ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE") | .mtime')

    echo Allocator file timestamp after readonly op = ${aft_after_ro_operation}

    if [ x$aft_kind_terminate != x$aft_after_ro_operation ]; then
      echo "ERROR: allocator file changed on read-only operation"
      return 1
    fi

    ceph-objectstore-tool --no-mon-config --data-path $dir/0 --op set-superblock --file osd_superblock

    aft_after_rw_operation=$(ceph-bluestore-tool --path $dir/0 bluefs-files |
      jq '.[] | select(.name=="ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE") | .mtime')

    echo Allocator file timestamp after write op = ${aft_after_rw_operation}

    if [ x$aft_after_ro_operation == x$aft_after_rw_operation ]; then
      echo "ERROR: allocator file not chagned after write operation"
      return 1
    fi

    #saving allocator for later
    ceph-bluestore-tool --path $dir/0 bluefs-export --out-dir export

    activate_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)
    wait_for_clean || return 1

    echo PASSED
    return 0
}

# checks if repeated fsck work the same
# checks if repair fixes problems
# the test focuses on clear errors in allocator storage, but without collision between objects
function TEST_bluestore_allocator_file_idempotent_fsck_repair() {
    local dir=$1

    export CEPH_MON="127.0.0.1:7146" # git grep '\<7146\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--bluestore_block_size=2G "
    CEPH_ARGS+="--bluestore_block_db_create=true "
    CEPH_ARGS+="--bluestore_block_db_size=1G "
    CEPH_ARGS+="--bluestore_block_wal_size=1G "
    CEPH_ARGS+="--bluestore_block_wal_create=true "
    CEPH_ARGS+="--bluestore_fsck_on_mount=true "
    CEPH_ARGS+="--log-to-stderr=false " # no need to spam stderr
    CEPH_ARGS+="--bluestore_debug_enforce_settings=ssd " # to make sure file allocator is in use

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)
  
    sleep 5

    ceph osd pool create foo 16 --size 1
    ceph osd pool set foo min_size 1
    ceph osd pool create bar 16 --size 1
    ceph osd pool set oof min_size 1
    sleep 1

    #creating highly fragmented allocator
    timeout 20 rados bench -p foo 5 write -b 4096 --no-cleanup &
    timeout 20 rados bench -p bar 5 write -b 4096 --no-cleanup &
    wait

    #delete half of files, allocator highly fragmented
    ceph osd pool rm bar bar --yes-i-really-really-mean-it
    sleep 5 # give pg a chance to get deleted

    while kill $osd_pid0; do sleep 1 ; done
    ceph osd down 0

    #saving allocator for later
    ceph-bluestore-tool --path $dir/0 bluefs-export --out-dir export

    activate_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)
    wait_for_clean || return 1

    # write some objects
    timeout 10 rados bench -p foo 2 write -b 4096 --no-cleanup

    while kill $osd_pid0; do sleep 1 ; done
    ceph osd down 0

    #feeding back old allocator file, corrupting allocator - objects sync
    ceph-bluestore-tool --path $dir/0 bluefs-import \
      --input-file export/ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE \
      --dest-file ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE

    #fsck should notice allocator problem
    ceph-bluestore-tool --path $dir/0 fsck
    if [ $? == 0 ] ; then
      echo "fsck passed when it should not"; return 1
    fi
    #fsck cannot mask allocator file error
    ceph-bluestore-tool --path $dir/0 fsck
    if [ $? == 0 ] ; then
      echo "second fsck passed when it should not"; return 1
    fi

    #repairing is silently fixing allocator problems
    ceph-bluestore-tool --path $dir/0 repair
    if [ $? != 0 ] ; then
      echo "repair could not fix problem"; #return 1
    fi

    #now fsck should not detect any problem
    ceph-bluestore-tool --path $dir/0 fsck
    if [ $? != 0 ] ; then
      echo "fsck after repair failed"; return 1
    fi

    echo PASSED
    return 0
}

# tests if fsck is not silently fixing a problem
# tests if repair is able to fix problem
# focuses on:
# "operator()::fsck error:  oid #object, extent 0x0~0 or a subset is already allocated (misreferenced)"
# the test is creating deliberate collisions between objects
# Disabled because repair is faulty and mishandles misrefs
function DISABLED_FAILS_TEST_bluestore_alloc_fsck_repair_misref() {
    local dir=$1

    export CEPH_MON="127.0.0.1:7146" # git grep '\<7146\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--bluestore_block_size=2G "
    CEPH_ARGS+="--bluestore_block_db_create=true "
    CEPH_ARGS+="--bluestore_block_db_size=1G "
    CEPH_ARGS+="--bluestore_block_wal_size=1G "
    CEPH_ARGS+="--bluestore_block_wal_create=true "
    CEPH_ARGS+="--bluestore_fsck_on_mount=false "
    CEPH_ARGS+="--bluestore_allocator=bitmap " #must use this, otherwise rewriting osd_superblock asserts in avl/hybrid
    CEPH_ARGS+="--log-to-stderr=false " # no need to spam stderr
    CEPH_ARGS+="--bluestore_debug_enforce_settings=ssd " # to make sure file allocator is in use

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)

    sleep 5

    ceph osd pool create foo 16 --size 1
    ceph osd pool set foo min_size 1
    ceph osd pool create bar 16 --size 1
    ceph osd pool set bar min_size 1
    sleep 1

    #creating highly fragmented allocator
    timeout 10 rados bench -p foo 5 write -b 4096 --no-cleanup &
    timeout 10 rados bench -p bar 5 write -b 4096 --no-cleanup &
    wait

    #delete half of files, allocator highly fragmented
    ceph osd pool rm bar bar --yes-i-really-really-mean-it
    sleep 5 # give pg a chance to get deleted

    while kill $osd_pid0; do sleep 1 ; done
    ceph osd down 0

    #saving allocator for later, has a lot of 4KB holes
    ceph-bluestore-tool --path $dir/0 bluefs-export --out-dir export

    activate_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)
    wait_for_clean || return 1

    #filling the 4KB holes
    timeout 20 rados bench -p foo 5 write -b 4096 --no-cleanup

    while kill $osd_pid0; do sleep 1 ; done
    ceph osd down 0

    #feeding back old allocator file, introducing again a lot of 4KB holes
    ceph-bluestore-tool --path $dir/0 bluefs-import \
      --input-file export/ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE \
      --dest-file ALLOCATOR_NCB_DIR/ALLOCATOR_NCB_FILE

    activate_osd $dir 0 || return 1
    osd_pid0=$(cat $dir/osd.0.pid)
    wait_for_clean || return 1

    #filling again the 4KB holes
    timeout 20 rados bench -p foo 5 write -b 4096 --no-cleanup

    while kill $osd_pid0; do sleep 1 ; done
    ceph osd down 0

    #fsck should notice allocator problem
    ceph-bluestore-tool --path $dir/0 fsck
    if [ $? == 0 ] ; then
      echo "fsck passed when it should not"; return 1
    fi
    #fsck cannot mask allocator file error
    ceph-bluestore-tool --path $dir/0 fsck
    if [ $? == 0 ] ; then
      echo "second fsck passed when it should not"; return 1
    fi

    #repairing is silently fixing allocator problems
    ceph-bluestore-tool --path $dir/0 repair
    if [ $? != 0 ] ; then
      echo "repair could not fix problem"; return 1
    fi

    #now fsck should not detect any problem
    ceph-bluestore-tool --path $dir/0 fsck
    if [ $? == 0 ] ; then
      echo "fsck passed when it should not"; return 1
    fi

    echo PASSED
    return 0
}

main osd-bluestore "$@"

# Local Variables:
# compile-command: "cd ../.. ; make -j4 && test/osd/osd-bluestore.sh"
# End:
