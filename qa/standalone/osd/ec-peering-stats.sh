#!/usr/bin/env bash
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

    export CEPH_MON="127.0.0.1:7157" # git grep '\<7157\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

function get_pg_stat() {
    local pgid=$1
    local field=$2
    ceph pg $pgid query -f json | jq ".info.stats.$field"
}

function show_pg_stats() {
    local pgid=$1
    local label=$2
    local query=$(ceph pg $pgid query -f json)
    echo "$label: state=$(echo "$query" | jq -r .state)"
    echo "$query" | jq -c '.info | {last_update, log_tail, stats_invalid: .stats.stats_invalid, stats_version: .stats.version, num_read: .stats.stat_sum.num_read, num_write: .stats.stat_sum.num_write, num_scrub_errors: .stats.stat_sum.num_scrub_errors, num_deep_scrub_errors: .stats.stat_sum.num_deep_scrub_errors}'
    echo "$query" | jq -c '.peer_info[] | {peer, last_update, log_tail, stats_version: .stats.version, num_write: .stats.stat_sum.num_write, num_scrub_errors: .stats.stat_sum.num_scrub_errors}'
}

# Wait until the jq expression is true for the pg query output
function wait_for_pg_query() {
    local pgid=$1
    local expr=$2

    for ((i=0; i < $TIMEOUT; i++)); do
        ceph pg $pgid query -f json | jq -e "$expr" > /dev/null && return 0
        sleep 1
    done
    ceph pg $pgid query -f json | jq -c '{state, info: .info.history, stats_invalid: .info.stats.stats_invalid}'
    return 1
}

# On a pool with allow_ec_optimizations, partial writes skip the
# nonprimary shards they do not change, so these shards have neither the
# latest stats nor the latest log trim. At the next peering the primary
# takes the log of such a shard (it has the longest tail) and with it the
# whole pg_stat_t of that shard. The cumulative counters and the scrub
# errors must not be taken from it.
# https://tracker.ceph.com/issues/83693
function ec_peering_keeps_primary_stats() {
    local dir=$1
    local scrub_invalid_stats=$2
    local poolname=ecpool
    local OSDS=3
    local objects=10

    run_mon $dir a || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    # set in the mon config db, so that the OSD restarted by
    # objectstore_tool keeps them
    ceph config set osd osd_scrub_invalid_stats $scrub_invalid_stats || return 1
    ceph config set osd osd_deep_scrub_update_digest_min_age 0 || return 1
    # trim the log after a few writes
    ceph config set osd osd_min_pg_log_entries 5 || return 1
    ceph config set osd osd_max_pg_log_entries 10 || return 1
    ceph config set osd osd_pg_log_trim_min 1 || return 1
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0"
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    ceph osd erasure-code-profile set ecprofile k=2 m=1 crush-failure-domain=osd || return 1
    create_pool $poolname 1 1 erasure ecprofile || return 1
    ceph osd pool set $poolname pg_autoscale_mode off || return 1
    ceph osd pool set $poolname allow_ec_overwrites true || return 1
    ceph osd pool set $poolname allow_ec_optimizations true || return 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')
    local pgid=${poolid}.0

    local -a acting=($(ceph pg map $pgid -f json | jq -r '.acting[]'))
    local primary=${acting[0]}
    local shard1=${acting[1]}
    local shard2=${acting[2]}
    echo "acting: primary osd.$primary, nonprimary shard 1 osd.$shard1, parity shard 2 osd.$shard2"

    dd if=/dev/urandom of=$dir/DATA bs=64k count=1 2>/dev/null
    for i in $(seq 1 $objects)
    do
        rados -p $poolname put obj${i} $dir/DATA || return 1
        rados -p $poolname get obj${i} $dir/OUT || return 1
    done

    # record the data digests, then damage obj1 on the parity shard
    # without changing its size, so that only a deep scrub can see it
    pg_deep_scrub $pgid || return 1
    objectstore_tool $dir $shard2 obj1 get-bytes $dir/SHARD || return 1
    printf '\xff\xfe\xfd\xfc' | dd of=$dir/SHARD bs=1 seek=100 conv=notrunc 2>/dev/null
    objectstore_tool $dir $shard2 obj1 set-bytes $dir/SHARD || return 1

    # The first write in an interval goes to all shards. Do it before the
    # deep scrub, so that shard 1 never gets the stats with the errors.
    echo "partial write 0" > $dir/SMALL
    rados -p $poolname put obj4 $dir/SMALL --offset 100 || return 1

    pg_deep_scrub $pgid || return 1
    test "$(get_pg_stat $pgid stat_sum.num_deep_scrub_errors)" -gt 0 || return 1
    ceph pg $pgid query -f json | jq -r .state | grep -q inconsistent || return 1

    # partial writes inside the first data chunk: they skip shard 1, and
    # the primary trims its log past the tail of shard 1
    for i in $(seq 1 20)
    do
        echo "partial write $i" > $dir/SMALL
        rados -p $poolname put obj$(( (i % 5) + 4 )) $dir/SMALL --offset 100 || return 1
    done
    for i in $(seq 4 8)
    do
        rados -p $poolname get obj${i} $dir/OUT || return 1
    done
    rm -f $dir/DATA $dir/OUT $dir/SHARD $dir/SMALL
    flush_pg_stats || return 1

    show_pg_stats $pgid "before peering"
    local rd_before=$(get_pg_stat $pgid stat_sum.num_read)
    local wr_before=$(get_pg_stat $pgid stat_sum.num_write)
    local errors_before=$(get_pg_stat $pgid stat_sum.num_scrub_errors)
    local deep_errors_before=$(get_pg_stat $pgid stat_sum.num_deep_scrub_errors)
    local log_lines=$(wc -l < $dir/osd.$primary.log)

    # peer again, the primary and the acting set stay the same
    local interval=$(ceph pg $pgid query -f json | jq .info.history.same_interval_since)
    ceph pg repeer $pgid || return 1
    wait_for_pg_query $pgid ".info.history.same_interval_since > $interval" || return 1
    wait_for_clean || return 1
    if test $scrub_invalid_stats = true ; then
        # wait for the scrub forced by the invalid stats
        wait_for_pg_query $pgid '.info.stats.stats_invalid == false' || return 1
    else
        test "$(get_pg_stat $pgid stats_invalid)" = true || return 1
    fi
    flush_pg_stats || return 1

    show_pg_stats $pgid "after peering"
    tail -n +$log_lines $dir/osd.$primary.log | \
        grep -E "proc_master_log for osd|merge_log extending tail|invalidating stats for|keeping own"
    # make sure that the primary took the log of shard 1 and invalidated
    # the stats
    tail -n +$log_lines $dir/osd.$primary.log | \
        grep -q "proc_master_log for osd.${shard1}(1)" || return 1
    tail -n +$log_lines $dir/osd.$primary.log | \
        grep -q "invalidating stats for" || return 1

    local rd_after=$(get_pg_stat $pgid stat_sum.num_read)
    local wr_after=$(get_pg_stat $pgid stat_sum.num_write)
    local errors_after=$(get_pg_stat $pgid stat_sum.num_scrub_errors)
    local deep_errors_after=$(get_pg_stat $pgid stat_sum.num_deep_scrub_errors)
    local state_after=$(ceph pg $pgid query -f json | jq -r .state)
    echo "num_read $rd_before -> $rd_after, num_write $wr_before -> $wr_after," \
         "num_scrub_errors $errors_before -> $errors_after," \
         "num_deep_scrub_errors $deep_errors_before -> $deep_errors_after, state $state_after"

    test $rd_after -ge $rd_before || return 1
    test $wr_after -ge $wr_before || return 1
    test $errors_after = $errors_before || return 1
    test $deep_errors_after = $deep_errors_before || return 1
    echo $state_after | grep -q inconsistent || return 1
}

# With the default osd_scrub_invalid_stats, the scrub forced by the invalid
# stats must keep these members as well
function TEST_ec_peering_keeps_primary_stats() {
    local dir=$1
    ec_peering_keeps_primary_stats $dir true
}

# Without the forced scrub, check the stats right after peering
function TEST_ec_peering_keeps_primary_stats_no_scrub() {
    local dir=$1
    ec_peering_keeps_primary_stats $dir false
}

main ec-peering-stats "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh ec-peering-stats.sh"
# End:
