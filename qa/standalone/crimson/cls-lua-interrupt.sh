#!/usr/bin/env bash
#
# Standalone test: object class (cls_lua) calls that are interrupted by a PG
# interval change on a Crimson OSD.
#
# A Lua handler that issues many nested omap reads and writes on one object is
# called in a loop by several clients. Meanwhile the primary of the PG is
# moved from one OSD to another, again and again. Each move starts a new
# interval, and a call that is in flight at that moment is interrupted in the
# middle of the handler and resent by the client.
#
# The test checks that:
#  - some calls were indeed interrupted inside the handler: the OSD logs show
#    more handlers started than handlers finished;
#  - every call completes successfully in the end;
#  - an interrupted call leaves nothing behind: all the keys that the handler
#    writes hold the value of one and the same call;
#  - the OSDs are still up;
#  - the OSDs exit with status 0 when stopped with SIGTERM.
#
# An interrupted call used to leak its Lua state. An OSD that is built with
# the address/leak sanitizer reports that leak when it exits, and exits with
# an error status. That is what the last check is for: on a regular build it
# only shows that the OSDs shut down cleanly.
#
# Run with:
#   cd build && ../qa/run-standalone.sh crimson/cls-lua-interrupt.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=foo
OBJ=lua_obj
# keys read and written by one call of the handler
KEYS=1000
# clients calling the handler in parallel
CLIENTS=3
# how long the clients and the primary changes run, in seconds
DURATION=40

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7198" # git grep '\<7198\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--crimson_cpu_num=2 "
    # cls_lua is not in the default lists
    CEPH_ARGS+="--osd_class_load_list=* --osd_class_default_list=* "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        echo "-------------- Prepare Test $func -------------------"
        setup $dir || return 1
        echo "-------------- Run Test $func -----------------------"
        $func $dir || { teardown $dir; return 1; }
        echo "-------------- Teardown Test $func ------------------"
        teardown $dir || return 1
        echo "-------------- Complete Test $func ------------------"
    done
}

# The client. 'setup' creates the keys, 'churn' calls the handler until the
# stop file appears, 'check' verifies the keys.
function _write_client() {
    local path=$1

    cat > $path <<'EOF'
import json
import os
import sys

import rados

SCRIPT = """
function setup(input, output)
  for i = 1, NKEYS do
    objclass.map_set_val('k' .. i, input)
  end
end

-- read each key, then overwrite it: a few hundred nested ops in one call.
-- The two log lines let the test count the calls that did not get to the end.
function churn(input, output)
  objclass.log(0, 'churn_handler_start')
  for i = 1, NKEYS do
    objclass.map_get_val('k' .. i)
    objclass.map_set_val('k' .. i, input)
  end
  objclass.log(0, 'churn_handler_end')
end

objclass.register(setup)
objclass.register(churn)
"""


def call(ioctx, obj, handler, nkeys, value):
    cmd = {
        'script': SCRIPT.replace('NKEYS', str(nkeys)),
        'handler': handler,
        'input': value,
    }
    ret, _ = ioctx.execute(obj, 'lua', 'eval_json', json.dumps(cmd).encode())
    return ret


def main():
    mode, pool, obj, nkeys = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
    cluster = rados.Rados(conffile='')
    cluster.conf_parse_env()
    cluster.connect()
    ioctx = cluster.open_ioctx(pool)

    if mode == 'setup':
        ret = call(ioctx, obj, 'setup', nkeys, 'initial')
        if ret < 0:
            print(f'setup failed: {ret}')
            return 1
    elif mode == 'churn':
        tag, stop_file = sys.argv[5], sys.argv[6]
        calls = 0
        while not os.path.exists(stop_file):
            # a value that no other call uses
            ret = call(ioctx, obj, 'churn', nkeys, f'{tag}-{calls}')
            if ret < 0:
                print(f'client {tag}: call {calls} failed: {ret}')
                return 1
            calls += 1
        print(f'client {tag}: {calls} calls')
        if calls == 0:
            return 1
    elif mode == 'check':
        with rados.ReadOpCtx() as op:
            it, _ = ioctx.get_omap_vals(op, '', '', nkeys + 10)
            ioctx.operate_read_op(op, obj)
            vals = dict(it)
        if len(vals) != nkeys:
            print(f'expected {nkeys} keys, found {len(vals)}')
            return 1
        distinct = set(vals.values())
        if len(distinct) != 1:
            print(f'keys hold the values of {len(distinct)} calls: '
                  f'{sorted(distinct)[:5]}')
            return 1
        print(f'all {nkeys} keys hold {distinct.pop()!r}')
    return 0


sys.exit(main())
EOF
}

function TEST_lua_call_interrupted() {
    local dir=$1
    local osds=3

    run_mon $dir a --osd_pool_default_size=$osds \
        --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    for id in $(seq 0 $((osds - 1))) ; do
        run_crimson_osd $dir $id || return 1
    done

    create_pool $POOL 1 1 || return 1
    wait_for_clean || return 1

    local client=$dir/lua_client.py
    local stop_file=$dir/stop_clients
    _write_client $client

    python3 $client setup $POOL $OBJ $KEYS || return 1

    local pgid=$(ceph --format json osd map $POOL $OBJ | jq -r '.pgid')
    local pids=""
    for c in $(seq 1 $CLIENTS) ; do
        python3 $client churn $POOL $OBJ $KEYS c$c $stop_file \
            > $dir/client.$c.out 2>&1 &
        pids+=" $!"
    done

    # Move the primary around the acting set. Each move is a new interval.
    local changes=0
    local deadline=$(( $(date +%s) + DURATION ))
    while [ $(date +%s) -lt $deadline ]; do
        local next=$(( changes % osds ))
        ceph osd primary-temp $pgid $next || return 1
        changes=$(( changes + 1 ))
        sleep 0.5
    done
    ceph osd rm-primary-temp $pgid || return 1
    echo "the primary was set $changes times"

    touch $stop_file
    local failed=0
    for pid in $pids ; do
        wait $pid || failed=1
    done
    cat $dir/client.*.out
    test $failed = 0 || return 1

    # the primary did move: the PG went through many intervals
    local epochs=$(ceph --format json pg $pgid query |
        jq '.info.history.same_primary_since - .info.history.epoch_created')
    echo "primary changes span $epochs epochs"
    test "$epochs" -ge $(( changes / 2 )) || return 1

    # Some of the calls were cut short inside the handler
    local started=$(cat $dir/osd.*.log | grep -c churn_handler_start)
    local finished=$(cat $dir/osd.*.log | grep -c churn_handler_end)
    echo "handlers started: $started, finished: $finished"
    test "$started" -gt "$finished" || return 1

    wait_for_clean || return 1
    python3 $client check $POOL $OBJ $KEYS || return 1

    # no OSD went down under the interrupted calls
    test "$(ceph osd stat --format json | jq '.num_up_osds')" = $osds || return 1
    for id in $(seq 0 $((osds - 1))) ; do
        kill -0 $(cat $dir/osd.$id.pid) || return 1
    done

    # Stop the OSDs with SIGTERM and check their exit status. A sanitizer
    # build checks for leaks when the OSD exits, and the OSD then exits with
    # an error if a Lua state was leaked. teardown() cannot show that: it
    # uses SIGKILL, and a killed OSD does not run the leak check.
    # The OSDs are children of this shell, so 'wait' returns their status.
    local osd_pids=""
    for id in $(seq 0 $((osds - 1))) ; do
        osd_pids+=" $(cat $dir/osd.$id.pid)"
    done
    kill_daemons $dir TERM osd || return 1
    for pid in $osd_pids ; do
        wait $pid
        local status=$?
        if [ $status != 0 ]; then
            echo "the OSD with pid $pid exited with status $status"
            return 1
        fi
    done
}

main cls-lua-interrupt "$@"
