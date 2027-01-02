#!/usr/bin/env bash
#
# A client resends a write when the connection breaks before the reply gets
# there. The OSD finds such a request in its PG log and answers from there. That
# reply must carry the return value of every op, like the first one did: a
# failed cmpext must not look as if it had matched.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7104" # git grep '\<7104\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# print how many requests osd.0 has answered from its PG log
function resent_replies() {
    local dir=$1
    grep -c 'already completed, sending reply' $dir/osd.0.log
}

function TEST_cmpext_mismatch_in_resent_write() {
    local dir=$1

    # one OSD: only its connections to the clients break
    run_mon $dir a --osd_pool_default_size=1 --osd_pool_default_min_size=1 \
        --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_crimson_osd $dir 0 --crimson_cpu_num=1 --debug_osd=20 || return 1

    # The replies get lost when the OSD side breaks the connection.
    ceph config set osd ms_inject_socket_failures 150 || return 1

    # Each test does 1000 writes with a cmpext that does not match, and checks
    # the return value of the cmpext.  About 1 in 80 of them is resent.
    local round
    for round in 1 2 3 ; do
        timeout 300 ceph_test_rados_api_c_write_operations \
            --gtest_filter=LibRadosCWriteOps.CmpExt || return 1
        timeout 300 ceph_test_neorados_write_operations \
            --gtest_filter=NeoRadosWriteOps.CmpExt || return 1
    done

    # without a resent write that was complete this has tested nothing
    local replies=$(resent_replies $dir)
    echo "replies from the PG log: $replies"
    test "$replies" -gt 0 || return 1
}

main resent-op-returns "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh crimson/resent-op-returns.sh"
# End:
