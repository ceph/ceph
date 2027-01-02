#!/usr/bin/env bash
#
# A peon whose Paxos lease has lapsed may have been left out of a newer
# quorum, so its auth database may be stale. It must not authenticate new
# sessions or answer quorum_status until it is readable again.
#
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON_A="127.0.0.1:7491" # git grep '\<7491\>' : there must be only one
    export CEPH_MON_B="127.0.0.1:7492" # git grep '\<7492\>' : there must be only one
    export CEPH_MON_C="127.0.0.1:7493" # git grep '\<7493\>' : there must be only one

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function mon_addr() {
    case $1 in
        a) echo $CEPH_MON_A ;;
        b) echo $CEPH_MON_B ;;
        c) echo $CEPH_MON_C ;;
    esac
}

function wait_for_quorum_size() {
    local size=$1
    shift
    for i in $(seq 1 120); do
        local n=$(timeout 20 ceph "$@" quorum_status --format=json 2>/dev/null |
                  jq '.quorum | length')
        [ "$n" = "$size" ] && return 0
        sleep 1
    done
    return 1
}

function TEST_lapsed_peon_refuses_auth() {
    local dir=$1

    ceph-authtool --create-keyring $dir/keyring --gen-key -n mon. \
        --cap mon 'allow *' || return 1
    ceph-authtool $dir/keyring --gen-key -n client.admin \
        --cap mon 'allow *' --cap osd 'allow *' --cap mgr 'allow *' || return 1

    local base="--fsid=$(uuidgen) --mon-host=$CEPH_MON_A,$CEPH_MON_B,$CEPH_MON_C "
    local bar="$base --keyring=$dir/bar.keyring --name=client.bar "
    export CEPH_ARGS="$base --keyring=$dir/keyring "
    run_mon $dir a --public-addr $CEPH_MON_A || return 1
    run_mon $dir b --public-addr $CEPH_MON_B || return 1
    run_mon $dir c --public-addr $CEPH_MON_C || return 1
    wait_for_quorum_size 3 || return 1

    local leader=$(ceph quorum_status --format=json | jq -r .quorum_leader_name)
    local stale others
    for m in c b a; do
        if [ $m != $leader ] && [ -z "$stale" ]; then
            stale=$m
        else
            others+="$(mon_addr $m),"
        fi
    done
    local stale_addr=$(mon_addr $stale)
    local stale_asok=$(get_asok_path mon.$stale)
    local good="--mon-host-override=${others%,}"

    ceph auth get-or-create client.bar mon 'allow command quorum_status' \
        > $dir/bar.keyring || return 1
    CEPH_ARGS=$bar ceph --mon-host-override=$stale_addr quorum_status || return 1

    # Keep the peon a peon long after its lease lapses, then cut it off
    # from the other monitors so that they form a new quorum without it.
    CEPH_ARGS='' ceph --admin-daemon $stale_asok config set \
        mon_lease_ack_timeout_factor 100 || return 1
    sleep 5 # a lease renewal re-arms the peon's lease timeout
    CEPH_ARGS='' ceph --admin-daemon $stale_asok config set \
        ms_blackhole_mon true || return 1
    wait_for_quorum_size 2 $good || return 1
    CEPH_ARGS='' ceph --admin-daemon $stale_asok mon_status | \
        jq -e '.state == "peon"' || return 1

    ceph $good auth del client.bar || return 1
    CEPH_ARGS=$bar ceph $good quorum_status
    [ $? -eq 13 ] || return 1

    # The left-behind peon still has client.bar in its auth database.
    CEPH_ARGS=$bar timeout 60 ceph --mon-host-override=$stale_addr \
        --connect-timeout 15 quorum_status && return 1
    CEPH_ARGS='' ceph --admin-daemon $stale_asok mon_status | \
        jq -e '.state == "peon"' || return 1

    # Its admin can't authenticate there either, and once the peon is
    # back in the quorum everything works again.
    timeout 60 ceph --mon-host-override=$stale_addr --connect-timeout 15 \
        quorum_status && return 1
    kill_daemons $dir TERM mon.$stale || return 1
    activate_mon $dir $stale --public-addr $stale_addr || return 1
    wait_for_quorum_size 3 || return 1
    ceph --mon-host-override=$stale_addr quorum_status || return 1
    CEPH_ARGS=$bar ceph quorum_status
    [ $? -eq 13 ] || return 1
}

main mon-stale-peon-auth "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh mon-stale-peon-auth.sh"
# End:
