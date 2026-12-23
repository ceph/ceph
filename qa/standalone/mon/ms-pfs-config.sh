#!/usr/bin/env bash

# ms_pfs in the monitors' configuration database: it must reach the
# monitors, and with require clients that have nothing in their local
# configuration must still be able to connect, before and after a restart.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7192" # git grep '\<7192\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --mon-host=[v2:$CEPH_MON] "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function mon_ms_pfs() {
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path mon.a) config get ms_pfs | jq -r .ms_pfs
}

function wait_mon_ms_pfs() {
    local i
    for i in $(seq 20); do
        test "$(mon_ms_pfs)" = "$1" && return 0
        sleep 1
    done
    return 1
}

function refusals() {
    grep -c "refused by ms_pfs = require" $1/mon.a.log
}

# with require in effect: a client connects whatever its own ms_pfs is, and
# one that has no key exchange group in common is refused by the monitor
function check_require() {
    local dir=$1
    local before
    timeout 30 ceph mon stat || return 1
    timeout 30 ceph --ms_pfs prefer mon stat || return 1
    timeout 30 ceph --ms_pfs off mon stat || return 1
    before=$(refusals $dir)
    ! timeout 10 ceph --ms_pfs prefer --ms_pfs_groups mlkem1024 mon stat ||
        return 1
    test $(refusals $dir) -gt $before || return 1
}

function TEST_require_in_config_db() {
    local dir=$1

    if ! openssl list -kem-algorithms | grep -qi SecP384r1MLKEM1024; then
        echo "SKIP: this OpenSSL has no SecP384r1MLKEM1024"
        return 0
    fi

    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' || return 1
    local CEPH_ARGS="$CEPH_ARGS --keyring=$dir/keyring"
    run_mon $dir a || return 1
    timeout 30 ceph --ms_pfs off mon stat || return 1

    # no restart needed
    ceph config set global ms_pfs require || return 1
    wait_mon_ms_pfs require || return 1
    check_require $dir || return 1
    timeout 60 bash -c 'until ceph health detail | grep MS_PFS_NOT_ENFORCED;
                        do sleep 1; done' || return 1

    kill_daemons $dir TERM mon.a || return 1
    activate_mon $dir a || return 1
    wait_mon_ms_pfs require || return 1
    check_require $dir || return 1

    # and back
    ceph config rm global ms_pfs || return 1
    wait_mon_ms_pfs off || return 1
    timeout 30 ceph --ms_pfs off mon stat || return 1
}

# monitors get ms_pfs from the database too: one that has never been in the
# quorum, and one that was down when the option was set, have to join
function TEST_monitor_joins() {
    local dir=$1

    if ! openssl list -kem-algorithms | grep -qi SecP384r1MLKEM1024; then
        echo "SKIP: this OpenSSL has no SecP384r1MLKEM1024"
        return 0
    fi

    local MON_B=127.0.0.1:7193 # git grep '\<7193\>' : there must be only one
    local MON_C=127.0.0.1:7194 # git grep '\<7194\>' : there must be only one
    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' || return 1
    local CEPH_ARGS="$CEPH_ARGS --keyring=$dir/keyring"
    run_mon $dir a || return 1

    ceph config set global ms_pfs require || return 1
    wait_mon_ms_pfs require || return 1
    run_mon $dir b --public-addr v2:$MON_B || return 1
    run_mon $dir c --public-addr v2:$MON_C || return 1
    timeout 60 bash -c 'until test $(ceph mon stat -f json |
                          jq ".quorum | length") = 3; do sleep 1; done' ||
        return 1

    # b misses the change
    ceph config rm global ms_pfs || return 1
    wait_mon_ms_pfs off || return 1
    sleep 2
    kill_daemons $dir TERM mon.b || return 1
    timeout 60 ceph config set global ms_pfs require || return 1
    wait_mon_ms_pfs require || return 1
    activate_mon $dir b --public-addr v2:$MON_B || return 1
    timeout 60 bash -c 'until test $(ceph mon stat -f json |
                          jq ".quorum | length") = 3; do sleep 1; done' ||
        return 1
}

# a client that is not connected while the option is set still has ms_pfs =
# off when it comes back, and has to connect to get the new value
function TEST_client_misses_change() {
    local dir=$1

    if ! openssl list -kem-algorithms | grep -qi SecP384r1MLKEM1024; then
        echo "SKIP: this OpenSSL has no SecP384r1MLKEM1024"
        return 0
    fi

    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' || return 1
    local CEPH_ARGS="$CEPH_ARGS --keyring=$dir/keyring"
    run_mon $dir a || return 1

    cat > $dir/client.py <<'EOF'
import json, os, rados, sys, time
flag = sys.argv[1]
c = rados.Rados(conffile='', name='client.admin')
c.conf_parse_env('CEPH_ARGS')
c.connect(timeout=30)
print('connected, ms_pfs', c.conf_get('ms_pfs'), flush=True)
open(flag + '.connected', 'w').close()
while not os.path.exists(flag + '.go'):
    time.sleep(.1)
r = c.mon_command(json.dumps({'prefix': 'mon stat'}), b'')[0]
for i in range(20):
    if c.conf_get('ms_pfs') == 'require':
        break
    time.sleep(1)
print('mon stat', r, 'ms_pfs', c.conf_get('ms_pfs'), flush=True)
os._exit(0 if r == 0 and c.conf_get('ms_pfs') == 'require' else 1)
EOF
    timeout 90 python3 $dir/client.py $dir/client &
    local waiter=$!
    timeout 30 bash -c "until test -e $dir/client.connected; do
                        sleep .1; done" || return 1
    local client=$(pgrep -P $waiter)

    # the client must not see the monitor again before the option is set
    kill -STOP $client || return 1
    kill_daemons $dir KILL mon.a || return 1
    activate_mon $dir a || return 1
    ceph config set global ms_pfs require || return 1
    wait_mon_ms_pfs require || return 1
    touch $dir/client.go
    kill -CONT $client || return 1
    wait $waiter || return 1
}

main ms-pfs-config "$@"
