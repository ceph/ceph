#!/usr/bin/env bash
#
# Copyright (C) 2015 Red Hat <contact@redhat.com>
#
#
# Author: Kefu Chai <kchai@redhat.com>
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Library Public License for more details.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7112" # git grep '\<7112\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--osd_mclock_override_recovery_settings=true "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        run_mon $dir a || return 1
	run_mgr $dir x || return 1
	create_pool rbd 4 || return 1

        # check that erasure code plugins are preloaded
        CEPH_ARGS='' ceph --admin-daemon $(get_asok_path mon.a) log flush || return 1
        grep 'load: jerasure.*lrc' $dir/mon.a.log || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function setup_osds() {
    local count=$1
    shift

    for id in $(seq 0 $(expr $count - 1)) ; do
        run_osd $dir $id || return 1
    done

    # check that erasure code plugins are preloaded
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.0) log flush || return 1
    grep 'load: jerasure.*lrc' $dir/osd.0.log || return 1
}

function get_state() {
    local pgid=$1
    local sname=state
    ceph --format json pg dump pgs 2>/dev/null | \
        jq -r ".pg_stats | .[] | select(.pgid==\"$pgid\") | .$sname"
}

function create_erasure_coded_pool() {
    local poolname=$1
    shift
    local k=$1
    shift
    local m=$1
    shift

    ceph osd erasure-code-profile set myprofile \
        plugin=jerasure \
        k=$k m=$m \
        crush-failure-domain=osd || return 1
    create_pool $poolname 1 1 erasure myprofile \
        || return 1
    wait_for_clean || return 1
}

function delete_erasure_coded_pool() {
    local poolname=$1
    ceph osd pool delete $poolname $poolname --yes-i-really-really-mean-it
    ceph osd erasure-code-profile rm myprofile
}

function rados_put() {
    local dir=$1
    local poolname=$2
    local objname=${3:-SOMETHING}

    for marker in AAA BBB CCCC DDDD ; do
        printf "%*s" 1024 $marker
    done > $dir/ORIGINAL
    #
    # get and put an object, compare they are equal
    #
    rados --pool $poolname put $objname $dir/ORIGINAL || return 1
}

function rados_get() {
    local dir=$1
    local poolname=$2
    local objname=${3:-SOMETHING}
    local expect=${4:-ok}

    #
    # Expect a failure to get object
    #
    if [ $expect = "fail" ];
    then
        ! rados --pool $poolname get $objname $dir/COPY
        return
    fi
    #
    # get an object, compare with $dir/ORIGINAL
    #
    rados --pool $poolname get $objname $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    rm $dir/COPY
}


function inject_remove() {
    local pooltype=$1
    shift
    local which=$1
    shift
    local poolname=$1
    shift
    local objname=$1
    shift
    local dir=$1
    shift
    local shard_id=$1
    shift

    local -a initial_osds=($(get_osds $poolname $objname))
    local osd_id=${initial_osds[$shard_id]}
    objectstore_tool $dir $osd_id $objname remove || return 1
}

# Test with an inject error
function rados_put_get_data() {
    local inject=$1
    shift
    local dir=$1
    shift
    local shard_id=$1
    shift
    local arg=$1

    # inject eio to speificied shard
    #
    local poolname=pool-jerasure
    local objname=obj-$inject-$$-$shard_id
    rados_put $dir $poolname $objname || return 1
    inject_$inject ec data $poolname $objname $dir $shard_id || return 1
    rados_get $dir $poolname $objname || return 1

    if [ "$arg" = "recovery" ];
    then
        #
        # take out the last OSD used to store the object,
        # bring it back, and check for clean PGs which means
        # recovery didn't crash the primary.
        #
        local -a initial_osds=($(get_osds $poolname $objname))
        local last_osd=${initial_osds[-1]}
        # Kill OSD
        kill_daemons $dir TERM osd.${last_osd} >&2 < /dev/null || return 1
        ceph osd out ${last_osd} || return 1
        ! get_osds $poolname $objname | grep '\<'${last_osd}'\>' || return 1
        ceph osd in ${last_osd} || return 1
        activate_osd $dir ${last_osd} || return 1
        wait_for_clean || return 1
        # Won't check for eio on get here -- recovery above might have fixed it
    else
        local another_shard_id=$(expr $shard_id + 1)
        inject_$inject ec data $poolname $objname $dir $another_shard_id || return 1
        if [ $shard_id -eq 1 -a $another_shard_id -eq 2 ];
        then
            # we're reading 4 kb long object while the stripe size is 8 kb.
            # as we do partial reads and this request can be satisfied
            # from the undamaged shard 0, we expect a success.
            rados_get $dir $poolname $objname || return 1
        else
            # both shards 0 and 1 are demaged. there is no way no serve
            # the requests, regardless of partial reads
            rados_get $dir $poolname $objname fail || return 1
        fi
        rm $dir/ORIGINAL
    fi

}

# Change the size of speificied shard
#
function set_size() {
    local objname=$1
    shift
    local dir=$1
    shift
    local shard_id=$1
    shift
    local bytes=$1
    shift
    local mode=${1}

    local poolname=pool-jerasure
    local -a initial_osds=($(get_osds $poolname $objname))
    local osd_id=${initial_osds[$shard_id]}
    ceph osd set noout
    if [ "$mode" = "add" ];
    then
      objectstore_tool $dir $osd_id $objname get-bytes $dir/CORRUPT || return 1
      dd if=/dev/urandom bs=$bytes count=1 >> $dir/CORRUPT
    elif [ "$bytes" = "0" ];
    then
      touch $dir/CORRUPT
    else
      dd if=/dev/urandom bs=$bytes count=1 of=$dir/CORRUPT
    fi
    objectstore_tool $dir $osd_id $objname set-bytes $dir/CORRUPT || return 1
    rm -f $dir/CORRUPT
    ceph osd unset noout
}

function rados_get_data_bad_size() {
    local dir=$1
    shift
    local shard_id=$1
    shift
    local bytes=$1
    shift
    local mode=${1:-set}

    local poolname=pool-jerasure
    local objname=obj-size-$$-$shard_id-$bytes
    rados_put $dir $poolname $objname || return 1

    # Change the size of speificied shard
    #
    set_size $objname $dir $shard_id $bytes $mode || return 1

    rados_get $dir $poolname $objname || return 1

    # Leave objname and modify another shard
    local another_shard_id=$(expr $shard_id + 1)
    set_size $objname $dir $another_shard_id $bytes $mode || return 1
    if [ $shard_id -eq 1 -a $another_shard_id -eq 2 ];
    then
	# we're reading 4 kb long object while the stripe size is 8 kb.
	# as we do partial reads and this request can be satisfied
	# from the undamaged shard 0, we expect a success.
	rados_get $dir $poolname $objname || return 1
    else
	# both shards 0 and 1 are demaged. there is no way no serve
	# the requests, regardless of partial reads
	rados_get $dir $poolname $objname fail || return 1
    fi
    rm $dir/ORIGINAL
}

#
# These two test cases try to validate the following behavior:
#  For object on EC pool, if there is one shard having read error (
#  either primary or replica), client can still read object.
#
# If 2 shards have read errors the client will get an error.
#
function TEST_rados_get_subread_eio_shard_0() {
    local dir=$1
    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # inject eio on primary OSD (0) and replica OSD (1)
    local shard_id=0
    rados_put_get_data eio $dir $shard_id || return 1
    delete_erasure_coded_pool $poolname
}

function TEST_rados_get_subread_eio_shard_1() {
    local dir=$1
    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # inject eio into replicas OSD (1) and OSD (2)
    local shard_id=1
    rados_put_get_data eio $dir $shard_id || return 1
    delete_erasure_coded_pool $poolname
}

# We don't remove the object from the primary because
# that just causes it to appear to be missing

function TEST_rados_get_subread_missing() {
    local dir=$1
    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # inject remove into replicas OSD (1) and OSD (2)
    local shard_id=1
    rados_put_get_data remove $dir $shard_id || return 1
    delete_erasure_coded_pool $poolname
}

#
#
# These two test cases try to validate that following behavior:
#  For object on EC pool, if there is one shard which an incorrect
# size this will cause an internal read error, client can still read object.
#
# If 2 shards have incorrect size the client will get an error.
#
function TEST_rados_get_bad_size_shard_0() {
    local dir=$1
    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # Set incorrect size into primary OSD (0) and replica OSD (1)
    local shard_id=0
    rados_get_data_bad_size $dir $shard_id 10 || return 1
    rados_get_data_bad_size $dir $shard_id 0 || return 1
    rados_get_data_bad_size $dir $shard_id 256 add || return 1
    delete_erasure_coded_pool $poolname
}

function TEST_rados_get_bad_size_shard_1() {
    local dir=$1
    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # Set incorrect size into replicas OSD (1) and OSD (2)
    local shard_id=1
    rados_get_data_bad_size $dir $shard_id 10 || return 1
    rados_get_data_bad_size $dir $shard_id 0 || return 1
    rados_get_data_bad_size $dir $shard_id 256 add || return 1
    delete_erasure_coded_pool $poolname
}

function TEST_rados_get_with_subreadall_eio_shard_0() {
    local dir=$1
    local shard_id=0

    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # inject eio on primary OSD (0)
    rados_put_get_data eio $dir $shard_id recovery || return 1

    delete_erasure_coded_pool $poolname
}

function TEST_rados_get_with_subreadall_eio_shard_1() {
    local dir=$1
    local shard_id=1

    setup_osds 4 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 2 1 || return 1
    # inject eio on replica OSD (1)
    rados_put_get_data eio $dir $shard_id recovery || return 1

    delete_erasure_coded_pool $poolname
}

function TEST_ec_direct_read_eio() {
    local dir=$1
    setup_osds 3 || return 1

    local poolname=pool-jerasure
    local objname=obj-direct-read
    create_erasure_coded_pool $poolname 2 1 || return 1
    ceph osd pool set $poolname allow_ec_optimizations true || return 1
    ceph osd pool ls detail | grep "'$poolname'" | grep -q split_reads || return 1
    wait_for_clean || return 1

    for i in 1 2 3 4 5 ; do
        printf "%*s" 4096 $i
    done > $dir/ORIGINAL
    rados --pool $poolname put $objname $dir/ORIGINAL || return 1

    # A balanced whole-object read is split into direct reads of shards 0
    # and 1; shard 1 is never the primary.
    local -a osds=($(get_osds $poolname $objname))
    inject_eio ec data $poolname $objname $dir 1 || return 1
    rados --rados-replica-read-policy=balance --pool $poolname \
        get $objname $dir/COPY || return 1
    cmp $dir/ORIGINAL $dir/COPY || return 1
    grep -q "not primary or EC direct, failing op with EAGAIN" \
        $dir/osd.${osds[1]}.log || return 1

    rm -f $dir/ORIGINAL $dir/COPY
    delete_erasure_coded_pool $poolname
}

function interval() {
    timeout 60 ceph --format json pg $1 query | jq '.info.history.same_interval_since'
}

# Without this the next partial write finds what it needs in the cache of the
# primary, as the object was just written.
function new_interval() {
    local pg=$1
    local before=$(interval $pg)
    ceph pg repeer $pg || return 1
    local i
    for ((i = 0; i < 60; i++)); do
        [ "$(interval $pg)" -gt "$before" ] && break
        sleep 1
    done
    [ $i -lt 60 ] || return 1
    wait_for_clean || return 1
}

# clones <pool> <object>: how many clones the object has
function clones() {
    timeout 60 rados -p $1 listsnaps $2 --format json |
        jq '[.clones[] | select(.id != "head")] | length'
}

# expect_eio <dir> <what> <command>...
function expect_eio() {
    local dir=$1
    local what=$2
    shift 2
    timeout 60 "$@" 2> $dir/err
    local rc=$?
    cat $dir/err
    if [ $rc = 124 ]; then
        echo "WRONG $what: no reply after 60 seconds"
        return 1
    elif [ $rc = 0 ]; then
        echo "WRONG $what: no error, but too few shards can be read"
        return 1
    elif ! grep -q '(5) Input/output error' $dir/err; then
        echo "WRONG $what: the error is not EIO"
        return 1
    fi
}

# how many requests the OSDs got again after they had failed or were done
function answered_again() {
    cat $1/osd.*.log | grep -c 'do_op_impl dup client'
}

# fail_sockets <osd> <n>: the OSD loses a connection with every nth thing that it
# sends or receives, on average. 0 is never.
function fail_sockets() {
    CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$1) \
        config set ms_inject_socket_failures $2
}

# One PG with k=2 and m=1. The first 16 KiB of an object are on shard 0, the
# next on shard 1.
function create_optimized_pool() {
    local poolname=$1

    ceph osd erasure-code-profile set myprofile \
        plugin=jerasure k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool $poolname 1 1 erasure myprofile || return 1
    ceph osd pool set $poolname allow_ec_overwrites true || return 1
    ceph osd pool set $poolname allow_ec_optimizations true || return 1
    ceph osd pool set $poolname min_size 2 || return 1
    wait_for_clean || return 1
}

# A partial write has to read first, to update the parity. If too many shards
# cannot be read, the client must get EIO, and the PG must go on working.
function TEST_ec_partial_write_eio() {
    local dir=$1
    # connections that fail again and again are tried again soon
    local CEPH_ARGS="$CEPH_ARGS --ms-max-backoff=1 "
    setup_osds 3 || return 1

    local poolname=pool-jerasure
    create_optimized_pool $poolname || return 1

    local name
    for name in good one_bad bad1 bad2; do
        dd if=/dev/urandom of=$dir/$name.in bs=1024 count=64 2>/dev/null
        rados --pool $poolname put $name $dir/$name.in || return 1
    done
    # The new data is on shard 0. The parity needs shard 1 as well, or the old
    # data of shard 0 and the old parity.
    dd if=/dev/urandom of=$dir/patch bs=4096 count=1 2>/dev/null
    for name in good one_bad; do
        cp $dir/$name.in $dir/$name.new
        dd if=$dir/patch of=$dir/$name.new bs=4096 seek=1 conv=notrunc 2>/dev/null
    done
    inject_eio ec data $poolname one_bad $dir 1 || return 1
    for name in bad1 bad2; do
        inject_eio ec data $poolname $name $dir 1 || return 1
        inject_eio ec data $poolname $name $dir 2 || return 1
    done
    new_interval $(get_pg $poolname good) || return 1

    for name in bad1 bad2 bad1; do
        expect_eio $dir "$name, partial write" \
            rados --pool $poolname put $name $dir/patch --offset 4096 || return 1
    done

    # the other objects, and one with a single bad shard
    for name in good one_bad; do
        timeout 60 rados --pool $poolname \
            put $name $dir/patch --offset 4096 || return 1
        rados --pool $poolname get $name $dir/COPY || return 1
        cmp $dir/$name.new $dir/COPY || return 1
    done

    # A request with a class method runs in a coroutine.
    cat > $dir/call.py <<'EOF'
import sys
import rados

cluster = rados.Rados(conffile='')
cluster.conf_parse_env('CEPH_ARGS')
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])
with rados.WriteOpCtx() as op:
    op.execute('hello', 'write_return_data', b'')
    op.write(b'x' * 4096, 4096)
    # that is for an error of the write itself, not of the request
    op.set_flags(rados.LIBRADOS_OP_FLAG_FAILOK)
    try:
        ioctx.operate_write_op(op, sys.argv[2])
    except rados.Error as e:
        sys.exit('(5) Input/output error' if e.errno == 5 else repr(e))
EOF
    expect_eio $dir "bad1, class method and partial write" \
        python3 $dir/call.py $poolname bad1 || return 1
    timeout 60 python3 $dir/call.py $poolname good || return 1

    # The primary loses a connection now and then, and some replies with it.
    # The client sends these requests again, and they must fail again.
    local primary=$(get_primary $poolname bad1)
    local before=$(answered_again $dir)
    local i
    fail_sockets $primary 20 || return 1
    for ((i = 0; i < 200; i++)); do
        expect_eio $dir "bad1, partial write with a bad connection" \
            rados --pool $poolname put bad1 $dir/patch --offset 4096 || return 1
        [ $(answered_again $dir) -gt $before ] && break
    done
    fail_sockets $primary 0 || return 1
    if [ $i = 200 ]; then
        echo "SETUP FAILED: the client sent no request again"
        return 1
    fi

    # A write that fails must not leave the clone that it would have made.
    ceph osd pool mksnap $poolname snap1 || return 1
    expect_eio $dir "bad2, partial write after a snapshot" \
        rados --pool $poolname put bad2 $dir/patch --offset 4096 || return 1
    test "$(clones $poolname bad2)" = 0 || return 1

    # A write of the whole object does not read.
    for name in bad1 bad2; do
        timeout 60 rados --pool $poolname put $name $dir/good.in || return 1
        test "$(clones $poolname $name)" = 1 || return 1
    done

    # The first error stops the PG for a moment, the others do not.
    test $(cat $dir/osd.*.log |
        grep -c 'read_failed needs a new interval') = 1 || return 1

    delete_erasure_coded_pool $poolname
}

# wait_for_line <number> <log> <pattern>: until there are more than that
function wait_for_line() {
    local i
    for ((i = 0; i < 60; i++)); do
        [ $(grep -c "$3" $2) -gt $1 ] && return 0
        sleep 1
    done
    echo "SETUP FAILED: no line in $2: $3"
    return 1
}

# start_held_write <pattern> <command>...: a partial write of myobject that
# cannot go on, as it has to read from $stopped_osd. When it waits, the primary
# has a line with the pattern in its log. Sets $client.
function start_held_write() {
    local pattern=$1
    shift
    local before=$(grep -c "$pattern" $log)
    kill -STOP $(cat $dir/osd.$stopped_osd.pid) || return 1
    "$@" &
    client=$!
    wait_for_line $before $log "$pattern" || return 1
}

# finish_held_write <file>: the write works, and the object is like the file
function finish_held_write() {
    kill -CONT $(cat $dir/osd.$stopped_osd.pid) || return 1
    if ! wait $client; then
        echo "WRONG myobject: the write failed"
        return 1
    fi
    wait_for_clean || return 1
    timeout 60 rados --pool $poolname get myobject $dir/COPY || return 1
    if ! cmp $1 $dir/COPY; then
        echo "WRONG myobject: wrong data"
        return 1
    fi
}

# If a request has a read, an EC pool executes all its ops again when the read
# is done. A class method in it must also get what it reads itself, its output
# must come once, and what it writes must be counted once.
function TEST_ec_class_method_and_read() {
    local dir=$1
    local ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd_class_load_list=* --osd_class_default_list=* '
    setup_osds 3 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_optimized_pool $poolname || return 1
    local pg=$(get_pg $poolname myobject)
    local offset=65536
    local wrong=0

    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    printf answer | dd of=$dir/data conv=notrunc 2>/dev/null
    rados --pool $poolname put myobject $dir/data || return 1
    for read in first last; do
        # writes behind the end of the object
        timeout 200 python3 \
            $CEPH_ROOT/qa/standalone/erasure-code/returnvec.py \
            $poolname myobject $offset $read > $dir/answer || return 1
        echo "read $read: $(cat $dir/answer)"
        if [ "$(cat $dir/answer)" != "0 0 answer answer" ]; then
            echo "WRONG myobject: not what the method and the read return"
            wrong=1
        fi
        offset=$((offset + 4096))
    done
    pg_scrub $pg || return 1
    # "fixing" if only the statistics are wrong
    if grep -hE 'scrub : (fixing )?stat mismatch' $dir/osd.*.log; then
        echo "WRONG $pg: a write was not counted once"
        wrong=1
    fi
    [ $wrong = 0 ] || return 1

    delete_erasure_coded_pool $poolname
}

# A new interval executes a write again that no OSD has logged yet. Here its
# read waits for an OSD that is stopped. The output of a class method must not
# come twice then.
function TEST_ec_class_method_executed_again() {
    local dir=$1
    local ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd_class_load_list=* --osd_class_default_list=* '
    setup_osds 3 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_optimized_pool $poolname || return 1
    local pg=$(get_pg $poolname myobject)
    local -a acting=($(get_osds $poolname myobject))
    local log=$dir/osd.${acting[0]}.log
    local stopped_osd=${acting[1]}
    local client

    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    tr '\0' x < /dev/zero | dd of=$dir/xs bs=4096 count=1 iflag=fullblock 2>/dev/null
    rados --pool $poolname put myobject $dir/data || return 1
    new_interval $pg || return 1
    # a stopped OSD misses its heartbeats
    ceph osd set nodown || return 1

    start_held_write 'issue_repop .*:::myobject:head' timeout 200 python3 \
        $CEPH_ROOT/qa/standalone/erasure-code/returnvec.py \
        $poolname myobject 8192 > $dir/answer || return 1
    ceph pg repeer $pg || return 1
    # the monitor may have sent the new map to the stopped OSD only
    ceph tell osd.${acting[0]} get_latest_osdmap || return 1
    sleep 5
    dd if=$dir/xs of=$dir/data bs=4096 seek=2 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1
    # once with the data, once held, and once in the new interval
    local count=$(cat $dir/osd.*.log | grep -c 'issue_repop .*:::myobject:head')
    if [ $count -lt 3 ]; then
        echo "SETUP FAILED: the write was not executed again ($count)"
        return 1
    fi
    cat $dir/answer
    if [ "$(cat $dir/answer)" != "0 0 answer" ]; then
        echo "WRONG myobject: not the output of one call"
        return 1
    fi

    ceph osd unset nodown || return 1
    delete_erasure_coded_pool $poolname
}

# After a read error, a partial write first checks if it can read what it
# needs. That can take long, and the PG does other things meanwhile.
function TEST_ec_partial_write_check_waits() {
    local dir=$1
    local ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd_class_load_list=* --osd_class_default_list=* '
    CEPH_ARGS+=' --osd_client_watch_timeout=10 --osd_scrub_max_preemptions=0 '
    # A stopped OSD does not renew the read lease, and reads need it.
    CEPH_ARGS+=' --osd_pool_default_read_lease_ratio=10 '
    setup_osds 3 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_optimized_pool $poolname || return 1
    local pg=$(get_pg $poolname myobject)
    local -a acting=($(get_osds $poolname myobject))
    local log=$dir/osd.${acting[0]}.log
    local stopped_osd=${acting[1]}
    local waits='check_reads .*:::myobject:head'
    local client

    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/patch bs=4096 count=1 2>/dev/null
    tr '\0' x < /dev/zero | dd of=$dir/xs bs=4096 count=1 iflag=fullblock 2>/dev/null
    local name
    for name in myobject bad; do
        rados --pool $poolname put $name $dir/data || return 1
    done
    inject_eio ec data $poolname bad $dir 1 || return 1
    inject_eio ec data $poolname bad $dir 2 || return 1
    new_interval $pg || return 1
    expect_eio $dir "bad, partial write" \
        rados --pool $poolname put bad $dir/patch --offset 4096 || return 1
    # The class method works, but not the write that it makes.
    timeout 60 python3 $CEPH_ROOT/qa/standalone/erasure-code/returnvec.py \
        $poolname bad 8192 > $dir/answer
    cat $dir/answer
    if ! grep -q '^-5 ' $dir/answer; then
        echo "WRONG bad: a class method with a write did not fail with EIO"
        return 1
    elif grep -q answer $dir/answer; then
        echo "WRONG bad: the output of the class method came with the error"
        return 1
    fi
    # a scrub would find its errors
    rados --pool $poolname rm bad || return 1
    # a stopped OSD misses its heartbeats
    ceph osd set nodown || return 1

    # an interval change: the write starts again
    start_held_write "$waits" timeout 200 \
        rados --pool $poolname put myobject $dir/patch --offset 4096 || return 1
    ceph pg repeer $pg || return 1
    # the monitor may have sent the new map to the stopped OSD only
    ceph tell osd.${acting[0]} get_latest_osdmap || return 1
    sleep 5
    dd if=$dir/patch of=$dir/data bs=4096 seek=1 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1

    # The same with a class method. Its output must not come twice.
    start_held_write "$waits" timeout 200 python3 \
        $CEPH_ROOT/qa/standalone/erasure-code/returnvec.py \
        $poolname myobject 8192 > $dir/answer || return 1
    ceph pg repeer $pg || return 1
    ceph tell osd.${acting[0]} get_latest_osdmap || return 1
    sleep 5
    dd if=$dir/xs of=$dir/data bs=4096 seek=2 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1
    cat $dir/answer
    if [ "$(cat $dir/answer)" != "0 0 answer" ]; then
        echo "WRONG myobject: not the output of one call"
        return 1
    fi

    # A scrub: the write starts again after it.
    start_held_write "$waits" timeout 200 \
        rados --pool $poolname put myobject $dir/patch --offset 12288 || return 1
    local stamp=$(get_last_scrub_stamp $pg last_deep_scrub_stamp)
    local before=$(grep -c '_request_scrub_map scrubmap from' $log)
    ceph pg deep-scrub $pg || return 1
    wait_for_line $before $log '_request_scrub_map scrubmap from' || return 1
    dd if=$dir/patch of=$dir/data bs=4096 seek=3 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1
    wait_for_scrub $pg "$stamp" last_deep_scrub_stamp || return 1
    if ceph pg ls-by-pool $poolname | grep inconsistent; then
        echo "WRONG myobject: the scrub found an error"
        return 1
    fi
    if ! grep 'execute_ctx: waiting for scrub' $log; then
        echo "SETUP FAILED: the scrub did not block the write"
        return 1
    fi

    # A watch that times out: the write must not bring the watcher back.
    mkfifo $dir/stdin || return 1
    rados --pool $poolname watch myobject <> $dir/stdin &
    local watcher=$!
    local i
    for ((i = 0; i < 60; i++)); do
        rados --pool $poolname listwatchers myobject | grep watcher= && break
        sleep 1
    done
    [ $i -lt 60 ] || return 1
    before=$(grep -c 'handle_watch_timeout watcher' $log)
    kill -KILL $watcher || return 1
    start_held_write "$waits" timeout 200 \
        rados --pool $poolname put myobject $dir/patch --offset 0 || return 1
    test $(grep -c 'handle_watch_timeout watcher' $log) = $before || return 1
    wait_for_line $before $log 'handle_watch_timeout watcher' || return 1
    dd if=$dir/patch of=$dir/data bs=4096 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1
    if rados --pool $poolname listwatchers myobject | grep watcher=; then
        echo "WRONG myobject: the watcher is back"
        return 1
    fi

    # A snapshot: the write makes a clone for it, with the old data.
    cp $dir/data $dir/before
    start_held_write "$waits" timeout 200 \
        rados --pool $poolname put myobject $dir/patch --offset 8192 || return 1
    ceph osd pool mksnap $poolname snap1 || return 1
    # the primary has the map with the snapshot when it answers this
    timeout 60 rados --pool $poolname ls || return 1
    dd if=$dir/patch of=$dir/data bs=4096 seek=2 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1
    if [ "$(clones $poolname myobject)" != 1 ]; then
        echo "WRONG myobject: no clone for the snapshot"
        return 1
    fi
    rados --pool $poolname get myobject $dir/COPY -s snap1 || return 1
    if ! cmp $dir/before $dir/COPY; then
        echo "WRONG myobject: wrong data in the snapshot"
        return 1
    fi

    # A repair that finds a bad copy: the write starts again after the
    # recovery. The bad copy is on the stopped OSD, which has to answer the
    # scrub. Its read error sends the write to the other OSD, which has
    # answered the scrub already and is stopped now.
    local other_osd=${acting[2]}
    local scrubbed="map_from_replica rep_scrubmap(.* from shard $other_osd("
    local repairs='repair_object .*:::myobject:head'
    inject_eio ec data $poolname myobject $dir 1 || return 1
    start_held_write "$waits" timeout 200 \
        rados --pool $poolname put myobject $dir/xs --offset 4096 || return 1
    before=$(grep -c "$scrubbed" $log)
    ceph pg repair $pg || return 1
    wait_for_line $before $log "$scrubbed" || return 1
    kill -STOP $(cat $dir/osd.$other_osd.pid) || return 1
    kill -CONT $(cat $dir/osd.$stopped_osd.pid) || return 1
    wait_for_line 0 $log "$repairs" || return 1
    stopped_osd=$other_osd
    dd if=$dir/xs of=$dir/data bs=4096 seek=1 conv=notrunc 2>/dev/null
    finish_held_write $dir/data || return 1
    if ! sed -n "/$repairs/,\$p" $log |
            grep -E '(issue_repop|finish_recovery_op) .*:::myobject:head' |
            head -n 1 | grep finish_recovery_op; then
        echo "WRONG myobject: the write did not wait for the recovery"
        return 1
    fi

    ceph osd unset nodown || return 1
    delete_erasure_coded_pool $poolname
}

# While a shard is backfilled, there are two copies of it for the objects that
# are done. If the old one cannot be read, the new one is good enough.
function TEST_ec_read_error_during_backfill() {
    local dir=$1
    local ORIG_ARGS=$CEPH_ARGS
    # A log that is shorter than the number of objects: otherwise the new OSD is
    # recovered from the log, without a backfill.
    CEPH_ARGS+=' --osd_min_pg_log_entries=5 --osd_max_pg_log_entries=10 '
    CEPH_ARGS+=' --osd_pg_log_trim_min=1 '
    # one object at a time, slowly. mclock would ignore this.
    CEPH_ARGS+=' --osd_op_queue=wpq --osd_recovery_sleep=1 '
    CEPH_ARGS+=' --osd_recovery_max_active=1 --osd_recovery_max_single_start=1 '
    setup_osds 4 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_optimized_pool $poolname || return 1
    local pg=$(get_pg $poolname obj1)
    ceph balancer off || return 1
    ceph osd pg-upmap $pg 0 1 2 || return 1
    sleep 2
    wait_for_clean || return 1
    test "$(get_osds $poolname obj1)" = "0 1 2" || return 1

    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/patch bs=4096 count=1 2>/dev/null
    local i
    for ((i = 1; i <= 60; i++)); do
        rados --pool $poolname put obj$i $dir/data || return 1
    done
    # the order of the backfill
    local name=$(rados --pool $poolname ls | head -n 1)

    ceph osd pg-upmap $pg 0 3 2 || return 1
    # Wait until it is past the first object, and keep it there. An OSD that has
    # nothing of the PG is at MAX until the primary knows what it has to backfill.
    local done_to
    for ((i = 0; i < 300; i++)); do
        done_to=$(timeout 60 ceph --format json pg $pg query |
            jq -r '.peer_info[] | select(.peer == "3(1)") | .last_backfill')
        case "$done_to" in
            ''|MIN|MAX|*:::$name:*) ;;
            *) break ;;
        esac
        sleep 0.2
    done
    ceph osd set nobackfill || return 1
    echo "backfilled up to $done_to, the first object is $name"
    if [ $i -ge 300 ]; then
        echo "SETUP FAILED: missed the backfill"
        return 1
    fi
    test "$(get_osds $poolname $name)" = "0 1 2" || return 1

    inject_eio ec data $poolname $name $dir 1 || return 1
    inject_eio ec data $poolname $name $dir 2 || return 1
    if ! timeout 60 rados --pool $poolname \
            put $name $dir/patch --offset 4096; then
        echo "WRONG $name: the partial write failed"
        return 1
    fi
    dd if=$dir/patch of=$dir/data bs=4096 seek=1 conv=notrunc 2>/dev/null
    local fast_read
    for fast_read in 0 1; do
        ceph osd pool set $poolname fast_read $fast_read || return 1
        sleep 2
        if ! timeout 60 rados --pool $poolname get $name $dir/COPY; then
            echo "WRONG $name: the read failed with fast_read $fast_read"
            return 1
        fi
        cmp $dir/data $dir/COPY || return 1
    done
    if [ "$(get_osds $poolname $name)" != "0 1 2" ] ||
            ! grep -m 1 "Error -5 reading .*:::$name:head" $dir/osd.1.log; then
        echo "SETUP FAILED: nothing had to be read from the backfill target"
        return 1
    fi
    if cat $dir/osd.*.log | grep 'read_failed needs a new interval'; then
        echo "WRONG $name: the write cost a new interval"
        return 1
    fi

    ceph osd unset nobackfill || return 1
    delete_erasure_coded_pool $poolname
}

# Test recovery the object attr read error
function TEST_ec_object_attr_read_error() {
    local dir=$1
    local objname=myobject

    setup_osds 7 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 3 2 || return 1

    local primary_osd=$(get_primary $poolname $objname)
    # Kill primary OSD
    kill_daemons $dir TERM osd.${primary_osd} >&2 < /dev/null || return 1

    # Write data
    rados_put $dir $poolname $objname || return 1

    # Inject eio, shard 1 is the one read attr
    inject_eio ec mdata $poolname $objname $dir 1 || return 1

    # Restart OSD
    activate_osd $dir ${primary_osd} || return 1

    # Cluster should recover this object
    wait_for_clean || return 1

    rados_get $dir $poolname myobject || return 1

    delete_erasure_coded_pool $poolname
}

# Test recovery the first k copies aren't all available
function TEST_ec_single_recovery_error() {
    local dir=$1
    local objname=myobject

    setup_osds 7 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 3 2 || return 1

    rados_put $dir $poolname $objname || return 1
    inject_eio ec data $poolname $objname $dir 0 || return 1

    local -a initial_osds=($(get_osds $poolname $objname))
    local last_osd=${initial_osds[-1]}
    # Kill OSD
    kill_daemons $dir TERM osd.${last_osd} >&2 < /dev/null || return 1
    ceph osd down ${last_osd} || return 1
    ceph osd out ${last_osd} || return 1

    # Cluster should recover this object
    wait_for_clean || return 1

    rados_get $dir $poolname myobject || return 1

    delete_erasure_coded_pool $poolname
}

# Test recovery when repeated reads are needed due to EIO
function TEST_ec_recovery_multiple_errors() {
    local dir=$1
    local objname=myobject

    setup_osds 9 || return 1

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 4 4 || return 1

    rados_put $dir $poolname $objname || return 1
    inject_eio ec data $poolname $objname $dir 0 || return 1
    # first read will try shards 0,1,2 when 0 gets EIO, shard 3 gets
    # tried as well. Make that fail to test multiple-EIO handling.
    inject_eio ec data $poolname $objname $dir 3 || return 1
    inject_eio ec data $poolname $objname $dir 4 || return 1

    local -a initial_osds=($(get_osds $poolname $objname))
    local last_osd=${initial_osds[-1]}
    # Kill OSD
    kill_daemons $dir TERM osd.${last_osd} >&2 < /dev/null || return 1
    ceph osd down ${last_osd} || return 1
    ceph osd out ${last_osd} || return 1

    # Cluster should recover this object
    wait_for_clean || return 1

    rados_get $dir $poolname myobject || return 1

    delete_erasure_coded_pool $poolname
}

# Test recovery when there's only one shard to recover, but multiple
# objects recovering in one RecoveryOp
function TEST_ec_recovery_multiple_objects() {
    local dir=$1
    local objname=myobject

    ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd-recovery-max-single-start 3 --osd-recovery-max-active 3 '
    setup_osds 7 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 3 2 || return 1

    rados_put $dir $poolname test1
    rados_put $dir $poolname test2
    rados_put $dir $poolname test3

    ceph osd out 0 || return 1

    # Cluster should recover these objects all at once
    wait_for_clean || return 1

    rados_get $dir $poolname test1
    rados_get $dir $poolname test2
    rados_get $dir $poolname test3

    delete_erasure_coded_pool $poolname
}

# test multi-object recovery when the one missing shard gets EIO
function TEST_ec_recovery_multiple_objects_eio() {
    local dir=$1
    local objname=myobject

    ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd-recovery-max-single-start 3 --osd-recovery-max-active 3 '
    setup_osds 7 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 3 2 || return 1

    rados_put $dir $poolname test1
    rados_put $dir $poolname test2
    rados_put $dir $poolname test3

    # can't read from this shard anymore
    inject_eio ec data $poolname $objname $dir 0 || return 1
    ceph osd out 0 || return 1

    # Cluster should recover these objects all at once
    wait_for_clean || return 1

    rados_get $dir $poolname test1
    rados_get $dir $poolname test2
    rados_get $dir $poolname test3

    delete_erasure_coded_pool $poolname
}

# Test backfill with unfound object
function TEST_ec_backfill_unfound() {
    local dir=$1
    local objname=myobject
    local lastobj=300
    # Must be between 1 and $lastobj
    local testobj=obj250

    ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd_min_pg_log_entries=5 --osd_max_pg_log_entries=10'
    setup_osds 5 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 3 2 || return 1

    ceph pg dump pgs

    rados_put $dir $poolname $objname || return 1
    local primary=$(get_primary $poolname $objname)

    local -a initial_osds=($(get_osds $poolname $objname))
    local last_osd=${initial_osds[-1]}
    kill_daemons $dir TERM osd.${last_osd} 2>&2 < /dev/null || return 1
    ceph osd down ${last_osd} || return 1
    ceph osd out ${last_osd} || return 1

    ceph pg dump pgs

    dd if=/dev/urandom of=${dir}/ORIGINAL bs=1024 count=4
    for i in $(seq 1 $lastobj)
    do
      rados --pool $poolname put obj${i} $dir/ORIGINAL || return 1
    done

    inject_eio ec data $poolname $testobj $dir 0 || return 1
    inject_eio ec data $poolname $testobj $dir 1 || return 1

    activate_osd $dir ${last_osd} || return 1
    ceph osd in ${last_osd} || return 1

    sleep 15

    for tmp in $(seq 1 240); do
      state=$(get_state 2.0)
      echo $state | grep backfill_unfound
      if [ "$?" = "0" ]; then
        break
      fi
      echo $state
      sleep 1
    done

    ceph pg dump pgs
    kill_daemons $dir TERM osd.${last_osd} 2>&2 < /dev/null || return 1
    sleep 5

    ceph pg dump pgs
    ceph pg 2.0 list_unfound
    ceph pg 2.0 query

    ceph pg 2.0 list_unfound | grep -q $testobj || return 1

    check=$(ceph pg 2.0 list_unfound | jq ".available_might_have_unfound")
    test "$check" == "true" || return 1

    eval check=$(ceph pg 2.0 list_unfound | jq .might_have_unfound[0].status)
    test "$check" == "osd is down" || return 1

    eval check=$(ceph pg 2.0 list_unfound | jq .might_have_unfound[0].osd)
    test "$check" == "2(4)" || return 1

    activate_osd $dir ${last_osd} || return 1

    # Command should hang because object is unfound
    timeout 5 rados -p $poolname get $testobj $dir/CHECK
    test $? = "124" || return 1

    ceph pg 2.0 mark_unfound_lost delete

    wait_for_clean || return 1

    for i in $(seq 1 $lastobj)
    do
      if [ obj${i} = "$testobj" ]; then
        # Doesn't exist anymore
        ! rados -p $poolname get $testobj $dir/CHECK || return 1
      else
        rados --pool $poolname get obj${i} $dir/CHECK || return 1
        diff -q $dir/ORIGINAL $dir/CHECK || return 1
      fi
    done

    rm -f ${dir}/ORIGINAL ${dir}/CHECK

    delete_erasure_coded_pool $poolname
}

# Test recovery with unfound object
function TEST_ec_recovery_unfound() {
    local dir=$1
    local objname=myobject
    local lastobj=100
    # Must be between 1 and $lastobj
    local testobj=obj75

    ORIG_ARGS=$CEPH_ARGS
    CEPH_ARGS+=' --osd-recovery-max-single-start 3 --osd-recovery-max-active 3 '
    CEPH_ARGS+=' --osd_min_pg_log_entries=5 --osd_max_pg_log_entries=10'
    setup_osds 5 || return 1
    CEPH_ARGS=$ORIG_ARGS

    local poolname=pool-jerasure
    create_erasure_coded_pool $poolname 3 2 || return 1

    ceph pg dump pgs

    rados_put $dir $poolname $objname || return 1

    local -a initial_osds=($(get_osds $poolname $objname))
    local last_osd=${initial_osds[-1]}
    kill_daemons $dir TERM osd.${last_osd} 2>&2 < /dev/null || return 1
    ceph osd down ${last_osd} || return 1
    ceph osd out ${last_osd} || return 1

    ceph pg dump pgs

    dd if=/dev/urandom of=${dir}/ORIGINAL bs=1024 count=4
    for i in $(seq 1 $lastobj)
    do
      rados --pool $poolname put obj${i} $dir/ORIGINAL || return 1
    done

    inject_eio ec data $poolname $testobj $dir 0 || return 1
    inject_eio ec data $poolname $testobj $dir 1 || return 1

    activate_osd $dir ${last_osd} || return 1
    ceph osd in ${last_osd} || return 1

    sleep 15

    for tmp in $(seq 1 100); do
      state=$(get_state 2.0)
      echo $state | grep recovery_unfound
      if [ "$?" = "0" ]; then
        break
      fi
      echo "$state "
      sleep 1
    done

    ceph pg dump pgs
    ceph pg 2.0 list_unfound
    ceph pg 2.0 query

    ceph pg 2.0 list_unfound | grep -q $testobj || return 1

    check=$(ceph pg 2.0 list_unfound | jq ".available_might_have_unfound")
    test "$check" == "true" || return 1

    check=$(ceph pg 2.0 list_unfound | jq ".might_have_unfound |  length")
    test $check == 0 || return 1

    # Command should hang because object is unfound
    timeout 5 rados -p $poolname get $testobj $dir/CHECK
    test $? = "124" || return 1

    ceph pg 2.0 mark_unfound_lost delete

    wait_for_clean || return 1

    for i in $(seq 1 $lastobj)
    do
      if [ obj${i} = "$testobj" ]; then
        # Doesn't exist anymore
        ! rados -p $poolname get $testobj $dir/CHECK || return 1
      else
        rados --pool $poolname get obj${i} $dir/CHECK || return 1
        diff -q $dir/ORIGINAL $dir/CHECK || return 1
      fi
    done

    rm -f ${dir}/ORIGINAL ${dir}/CHECK

    delete_erasure_coded_pool $poolname
}

main test-erasure-eio "$@"

# Local Variables:
# compile-command: "cd ../.. ; make -j4 && test/erasure-code/test-erasure-eio.sh"
# End:
