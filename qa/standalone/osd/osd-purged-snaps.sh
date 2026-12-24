#!/usr/bin/env bash
#
# The OSD records the purged snaps of all pools in its 'purged_snaps' meta
# object: from the new OSDMaps, and - for the epochs it has not recorded
# (e.g. after 'reset_purged_snaps_last') - from the monitor, while booting.
# Check that no purge is lost on either path.
#
# osd.0 holds no PGs (its crush weight is 0) and only records: all the PGs
# are on osd.1, so that snaps are purged whether osd.0 is up or not.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

POOL=test

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7149" # git grep '\<7149\>' : there must be only one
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

function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    run_osd $dir 1 || return 1
    ceph osd crush reweight osd.0 0 || return 1
    create_pool $POOL 8 8 || return 1
    ceph osd pool application enable $POOL rados || return 1
    wait_for_clean || return 1
}

function pool_id() {
    ceph osd dump -f json | jq ".pools[] | select(.pool_name == \"$POOL\") | .pool"
}

# create a pool snapshot, remove it, and wait for the monitor to mark it
# purged. Outputs the snap id.
function purge_snap() {
    local name=$1

    ceph osd pool mksnap $POOL $name >&2 || return 1
    local snap=$(rados -p $POOL lssnap | awk -v name=$name '$2 == name { print $1 }')
    test -n "$snap" || return 1
    ceph osd pool rmsnap $POOL $name >&2 || return 1
    for ((i=0; i < $TIMEOUT; i++)); do
        if [ "$(ceph osd dump -f json | jq '.removed_snaps_queue | length')" = 0 ]; then
            echo $snap
            return 0
        fi
        sleep 1
    done
    return 1
}

# wait for osd.$id to have the cluster's current OSDMap
function wait_for_osd_epoch() {
    local id=$1

    local epoch=$(ceph osd dump -f json | jq .epoch)
    for ((i=0; i < $TIMEOUT; i++)); do
        if [ "$(ceph tell osd.$id status | jq -r .newest_map)" -ge "$epoch" ]; then
            return 0
        fi
        sleep 1
    done
    return 1
}

function restart_osd() {
    local dir=$1
    local id=$2

    kill_daemons $dir TERM osd.$id >&2 || return 1
    activate_osd $dir $id >&2 || return 1
    wait_for_osd up $id >&2 || return 1
}

# fail unless osd.$id has a purged_snaps row (of the pool) containing each
# of the snaps. Restarts the OSD.
function check_purged() {
    local dir=$1
    local id=$2
    shift 2

    local poolid=$(pool_id)
    kill_daemons $dir TERM osd.$id >&2 || return 1
    # each row's value: the pool (int64), and the interval [begin, end)
    # of purged snaps (two snapid_t), all little-endian
    local rows=$(
        for key in $(_objectstore_tool_nodown $dir $id --pgid meta \
                       purged_snaps list-omap | grep "^PSN__${poolid}_"); do
            _objectstore_tool_nodown $dir $id --pgid meta \
              purged_snaps get-omap $key | od -An -t u8 -j 8 -N 16
        done)
    echo "osd.$id purged_snaps rows of pool $poolid: $rows" >&2
    activate_osd $dir $id >&2 || return 1
    wait_for_osd up $id >&2 || return 1

    local snap
    for snap in "$@"; do
        echo "$rows" | awk -v snap=$snap '
            NF == 2 && $1 <= snap && snap < $2 { found = 1 }
            END { exit !found }' || {
            echo "osd.$id did not record purged snap $snap" >&2
            return 1
        }
    done
}

# the purged snaps are recorded from the OSDMaps
function TEST_purged_snaps_from_osdmaps() {
    local dir=$1

    setup_cluster $dir || return 1
    local snap1=$(purge_snap s1)
    test -n "$snap1" || return 1
    wait_for_osd_epoch 0 || return 1
    check_purged $dir 0 $snap1 || return 1
}

# after fetching the purged snaps from the monitor (when booting), the OSD
# goes on recording them from the OSDMaps
function TEST_purged_snaps_after_sync() {
    local dir=$1

    setup_cluster $dir || return 1
    local snap1=$(purge_snap s1)
    test -n "$snap1" || return 1
    wait_for_osd_epoch 0 || return 1

    ceph tell osd.0 reset_purged_snaps_last || return 1
    restart_osd $dir 0 || return 1
    local snap2=$(purge_snap s2)
    test -n "$snap2" || return 1
    wait_for_osd_epoch 0 || return 1
    check_purged $dir 0 $snap1 $snap2 || return 1
}

# snaps purged while the OSD is down (in epochs newer than its OSDMap) are
# recorded once it is back
function TEST_purged_snaps_while_down() {
    local dir=$1

    setup_cluster $dir || return 1
    ceph tell osd.0 reset_purged_snaps_last || return 1
    kill_daemons $dir TERM osd.0 >&2 || return 1
    ceph osd down 0
    local snap1=$(purge_snap s1)
    test -n "$snap1" || return 1

    activate_osd $dir 0 >&2 || return 1
    wait_for_osd up 0 || return 1
    wait_for_osd_epoch 0 || return 1
    check_purged $dir 0 $snap1 || return 1

    # and the next ones, from the OSDMaps
    local snap2=$(purge_snap s2)
    test -n "$snap2" || return 1
    wait_for_osd_epoch 0 || return 1
    check_purged $dir 0 $snap1 $snap2 || return 1
}

# wait (up to $4 seconds) for the pattern ($3) to show up in osd.$2's log
function wait_for_osd_log() {
    local dir=$1
    local id=$2
    local pattern=$3
    local timeout=$4
    local i

    for ((i=0; i < $timeout; i++)); do
        grep -q -- "$pattern" $dir/osd.$id.log && return 0
        sleep 1
    done
    echo "osd.$id did not log '$pattern' in ${timeout}s" >&2
    return 1
}

# a cluster in which osd.0's purged_snaps scrub takes (at least) 10 minutes.
# The scrub is due as soon as osd.0 is active: it never ran.
function setup_cluster_long_scrub() {
    local dir=$1
    shift

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 --debug_osd=10 --osd_debug_purged_snaps_scrub_delay=600 "$@" || return 1
    run_osd $dir 1 || return 1
    create_pool $POOL 8 8 || return 1
    wait_for_clean || return 1
    wait_for_osd_log $dir 0 "scrub_purged_snaps delaying" 60 || return 1
}

# https://tracker.ceph.com/issues/83692: an OSD marked down while its
# purged_snaps scrub is running is back up without waiting for the scrub
function TEST_markdown_during_purged_snaps_scrub() {
    local dir=$1
    local i

    setup_cluster_long_scrub $dir || return 1
    ceph osd down 0 || return 1
    wait_for_osd_log $dir 0 "wrongly marked me down" 30 || return 1
    for ((i=0; i < 30; i++)); do
        ceph osd dump -f json | jq -e '.osds[] | select(.osd == 0) | .up == 1' \
          > /dev/null && break
        sleep 1
    done
    ceph osd dump -f json | jq -e '.osds[] | select(.osd == 0) | .up == 1' \
      > /dev/null || {
        echo "osd.0 is not back up after 30s" >&2
        return 1
    }
    # the scrub is still running
    ! grep -q "purged_snaps scrub ok" $dir/osd.0.log || return 1
    ceph tell osd.0 scrub_purged_snaps 2>&1 | grep -q "already running" || return 1
}

# a (non-fast) shutdown does not wait for the purged_snaps scrub
function TEST_shutdown_during_purged_snaps_scrub() {
    local dir=$1

    setup_cluster_long_scrub $dir --osd_fast_shutdown=false || return 1
    local start=$(date +%s)
    kill_daemons $dir TERM osd.0 >&2 || return 1
    local took=$(( $(date +%s) - start ))
    echo "osd.0 shut down in ${took}s" >&2
    test $took -lt 60 || return 1
    grep -q "scrub_purged_snaps aborted" $dir/osd.0.log || return 1
}

# how many purged_snaps scrubs has osd.$2 completed
function count_scrubs_done() {
    local dir=$1
    local id=$2

    grep -c "scrub_purged_snaps done$" $dir/osd.$id.log
}

# the 'scrub_purged_snaps' command runs a scrub, and succeeds
function TEST_scrub_purged_snaps_command() {
    local dir=$1
    local i

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 --debug_osd=10 || return 1
    create_pool $POOL 8 8 || return 1
    wait_for_clean || return 1
    # the first scrub is started by the OSD itself, once it is active. Wait
    # for it: the command is refused while that one is running.
    wait_for_osd_log $dir 0 "scrub_purged_snaps done$" 60 || return 1
    test "$(count_scrubs_done $dir 0)" = 1 || return 1

    # CEPH_CLI_TEST_DUP_COMMAND (set in teuthology) would send the command
    # twice, running two purged_snaps scrubs
    (unset CEPH_CLI_TEST_DUP_COMMAND; ceph tell osd.0 scrub_purged_snaps) || return 1
    # the command waits for its scrub. Its last log line may still be on
    # its way to the log file, though.
    for ((i=0; i < 10; i++)); do
        test "$(count_scrubs_done $dir 0)" = 2 && break
        sleep 1
    done
    test "$(count_scrubs_done $dir 0)" = 2 || return 1
}

# the 'scrub_purged_snaps' command fails if the OSD shuts down before the
# scrub is done
function TEST_scrub_purged_snaps_command_shutdown() {
    local dir=$1
    local out=$dir/scrub_command.out

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 --debug_osd=10 --osd_fast_shutdown=false || return 1
    create_pool $POOL 8 8 || return 1
    wait_for_clean || return 1
    # the scrub started by the OSD itself must be done: the command is
    # refused while that one is running
    wait_for_osd_log $dir 0 "scrub_purged_snaps done$" 60 || return 1

    # only the scrub of the command is a long one
    ceph tell osd.0 config set osd_debug_purged_snaps_scrub_delay 600 || return 1
    # via the admin socket: the reply to a 'tell' may be lost when the OSD
    # closes its connections. Note that the admin socket does not pass the
    # return code. It is only part of the output.
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.0) \
      scrub_purged_snaps > $out 2>&1 &
    local pid=$!
    wait_for_osd_log $dir 0 "scrub_purged_snaps delaying" 60 || return 1

    kill_daemons $dir TERM osd.0 >&2 || return 1
    wait $pid
    cat $out >&2
    grep -q "scrub_purged_snaps aborted" $dir/osd.0.log || return 1
    grep -q "ERROR: (108)" $out || return 1
    grep -q "scrub did not complete" $out || return 1
}

main osd-purged-snaps "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && \
#    ../qa/run-standalone.sh osd-purged-snaps.sh"
# End:
