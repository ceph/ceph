#!/usr/bin/env bash
#
# Copyright (C) 2018 Red Hat <contact@redhat.com>
#
# Author: David Zafman <dzafman@redhat.com>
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
source $CEPH_ROOT/qa/standalone/scrub/scrub-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7138" # git grep '\<7138\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        echo "-------------- Prepare Test $func -------------------"
        setup $dir || return 1
        echo "-------------- Run Test $func -----------------------"
        $func $dir || return 1
        echo "-------------- Teardown Test $func ------------------"
        teardown $dir || return 1
        echo "-------------- Complete Test $func ------------------"
    done
}

function perf_counters() {
    local dir=$1
    local OSDS=$2
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      ceph tell osd.$osd counter dump | jq 'with_entries(select(.key | startswith("osd_scrub")))'
    done
}

function TEST_scrub_test() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=15

    run_mon $dir a --osd_pool_default_size=3 || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 --osd_stats_update_period_not_scrubbing=3 "
    ceph_osd_args+="--osd_stats_update_period_scrubbing=2"
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    local testdata_file=$(file_with_random_data 1032)
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $testdata_file || return 1
    done
    rm -f $testdata_file

    local primary=$(get_primary $poolname obj1)
    local otherosd=$(get_not_primary $poolname obj1)
    if [ "$otherosd" = "2" ];
    then
      local anotherosd="0"
    else
      local anotherosd="2"
    fi

    # Corrupt the object with a SAME-SIZE replacement so the size matches but
    # the data digest (CRC) will differ. This means:
    #   - shallow scrub: sizes agree -> no SIZE_MISMATCH -> no shallow error
    #   - deep scrub:    CRC disagrees -> DATA_DIGEST_MISMATCH -> deep error
    local corrupt_data_file=$(file_with_random_data 1032)
    objectstore_tool $dir $anotherosd obj1 set-bytes $corrupt_data_file || return 1
    rm -f $corrupt_data_file

    local pgid="${poolid}.0"

    #
    # Part A: shallow scrub - same-size corruption is NOT detectable by shallow scrub.
    #         No inconsistency expected. last_scrub_duration is written;
    #         last_deep_scrub_duration stays 0.
    #
    pg_scrub "$pgid" || return 1

    # same-size corruption: shallow scrub cannot detect it
    ceph pg dump pgs | grep ^${pgid} | grep -vq -- +inconsistent || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_shallow_scrub_errors')" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_deep_scrub_errors')" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "0" || return 1
    # last_scrub_duration must be non-zero; last_deep_scrub_duration must stay 0
    test "$(ceph pg $pgid query | jq '.info.stats.last_scrub_duration')" != "0" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.last_deep_scrub_duration')" = "0" || return 1

    #
    # Part B: deep scrub detects the DATA_DIGEST_MISMATCH (deep error).
    #         num_deep_scrub_errors becomes non-zero; last_deep_scrub_duration
    #         is written; last_scrub_duration is NOT updated by the deep scrub.
    #
    local last_scrub_dur="$(ceph pg $pgid query | jq '.info.stats.last_scrub_duration')"
    pg_deep_scrub "$pgid" || return 1

    ceph pg dump pgs | grep ^${pgid} | grep -q -- +inconsistent || return 1
    # deep scrub: DATA_DIGEST_MISMATCH -> shallow_errors=0, deep_errors=2
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_shallow_scrub_errors')" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_deep_scrub_errors')" = "2" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "2" || return 1
    # last_deep_scrub_duration must now be non-zero
    test "$(ceph pg $pgid query | jq '.info.stats.last_deep_scrub_duration')" != "0" || return 1
    # last_scrub_duration must be unchanged from before the deep scrub
    test "$(ceph pg $pgid query | jq '.info.stats.last_scrub_duration')" = "$last_scrub_dur" || return 1

    #
    # Part C: error persistence when primary OSD is temporarily brought down.
    #
    ceph osd out $primary
    wait_for_clean || return 1

    pg_deep_scrub "$pgid" || return 1

    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "2" || return 1
    test "$(ceph pg $pgid query | jq '.peer_info[0].stats.stat_sum.num_scrub_errors')" = "2" || return 1
    ceph pg dump pgs | grep ^${pgid} | grep -q -- +inconsistent || return 1

    ceph osd in $primary
    wait_for_clean || return 1

    #
    # Part D: repair clears errors. Verify both shallow and deep error counters
    #         are cleared, and that a subsequent shallow scrub still shows clean.
    #
    repair "$pgid" || return 1
    wait_for_clean || return 1

    # This sets up the test after we've repaired with previous primary has old value
    test "$(ceph pg $pgid query | jq '.peer_info[0].stats.stat_sum.num_scrub_errors')" = "2" || return 1
    ceph pg dump pgs | grep ^${pgid} | grep -vq -- +inconsistent || return 1

    ceph osd out $primary
    wait_for_clean || return 1

    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.peer_info[0].stats.stat_sum.num_scrub_errors')" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.peer_info[1].stats.stat_sum.num_scrub_errors')" = "0" || return 1
    ceph pg dump pgs | grep ^${pgid} | grep -vq -- +inconsistent || return 1

    # shallow scrub after repair must also show no errors, and must update
    # last_scrub_duration without touching last_deep_scrub_duration
    ceph osd in $primary
    wait_for_clean || return 1
    local last_deep_dur="$(ceph pg $pgid query | jq '.info.stats.last_deep_scrub_duration')"
    pg_scrub "$pgid" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.last_scrub_duration')" != "0" || return 1
    # last_deep_scrub_duration must be unchanged after a shallow scrub
    test "$(ceph pg $pgid query | jq '.info.stats.last_deep_scrub_duration')" = "$last_deep_dur" || return 1

    perf_counters $dir $OSDS
}

NSEC_PER_SEC=1000000000

# Format a nanoseconds-since-the-epoch value as a seconds.fraction string.
function nsec_to_sec_str() {
    printf '%d.%09d' $(($1 / NSEC_PER_SEC)) $(($1 % NSEC_PER_SEC))
}

# Format a nanoseconds-since-the-epoch value as an ISO 8601 date and time.
function nsec_to_iso() {
    date -d @$(nsec_to_sec_str $1) -Is
}

# Report the PG's last-scrub stamp as nanoseconds since the epoch.
#
# The stamp is taken from the PG's history, as reported by the primary OSD:
# the same anchor the OSD schedules scrubs from. It is retried briefly, in
# case the PG is not yet known to its primary, or the stamp is still unset.
# Note that comparing two epoch values - rather than two formatted dates - is
# immune to the times compared falling on opposite sides of midnight.
#
# $1: the PG id
# $2: max number of attempts (1s apart)
function get_scrub_stamp_nsec() {
    local pgid=$1
    local retries=${2:-10}
    local i stamp stamp_nsec

    for i in $(seq 1 $retries); do
        stamp=$(get_last_scrub_stamp $pgid last_scrub_stamp query)
        # note: 'date -d' fails an unset ("0.000000") stamp
        if [ -n "$stamp" ] && \
           stamp_nsec=$(date -d "$stamp" +%s%N 2>/dev/null); then
            echo $stamp_nsec
            return 0
        fi
        sleep 1
    done
    echo "$pgid: no last_scrub_stamp (last seen: '$stamp')" >&2
    return 1
}

# Verify the scrub time scheduled for the PG.
#
# The expected time is derived from the PG's last-scrub stamp - the same anchor
# the OSD uses - and not from the wall-clock time at the moment of the check.
# The interval randomization is disabled by the caller, so that the scheduled
# time is expected to match to the microsecond. Still, a small tolerance is
# allowed, as the exactness of the match is not what this test is about.
#
# Configuration changes take effect asynchronously. The schedule is thus
# polled until it matches, and only the last mismatch is reported.
#
# $1: the primary OSD id
# $2: the PG's last-scrub stamp, in nsecs since the epoch
# $3: the expected interval (in seconds) between the stamp and the scrub
# $4: max number of attempts (1s apart; default: 1)
function check_dump_scrubs() {
    local primary=$1
    local stamp_nsec=$2
    local expected_interval=$3
    local retries=${4:-1}
    local tolerance_nsec=$((5 * NSEC_PER_SEC))
    local expected_nsec=$((stamp_nsec + expected_interval * NSEC_PER_SEC))
    local i dump sched_time sched_nsec delta err

    for i in $(seq 1 $retries); do
        if [ $i -gt 1 ]; then
            sleep 1
        fi
        if ! dump=$(CEPH_ARGS='' ceph --admin-daemon \
                $(get_asok_path osd.${primary}) dump_scrubs); then
            err="osd.$primary: dump_scrubs failed"
            continue
        fi
        if ! sched_time=$(echo "$dump" | jq -r '.[0].sched_time // empty') || \
           [ -z "$sched_time" ]; then
            err="osd.$primary: no scheduled scrub in dump_scrubs: $dump"
            continue
        fi
        if ! sched_nsec=$(date -d "$sched_time" +%s%N 2>/dev/null); then
            err="osd.$primary: bad scheduled scrub time '$sched_time'"
            continue
        fi

        delta=$((sched_nsec - expected_nsec))
        if [ $delta -lt 0 ]; then
            delta=$((-delta))
        fi
        if [ $delta -le $tolerance_nsec ]; then
            return 0
        fi
        err="scheduled scrub time $sched_time is $(nsec_to_sec_str $delta)s"
        err+=" off the expected $(nsec_to_iso $expected_nsec)"
    done
    echo "$err" >&2
    return 1
}

function TEST_interval_changes() {
    local poolname=test
    local OSDS=2
    local objects=10
    # Don't assume how internal defaults are set
    local day="$(expr 24 \* 60 \* 60)"
    local week="$(expr $day \* 7)"
    local min_interval=$day
    local max_interval=$week
    local WAIT_FOR_UPDATE=15

    TESTDATA="testdata.$$"

    # This min scrub interval results in 30 seconds backoff time
    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd --osd_scrub_min_interval=$min_interval --osd_scrub_max_interval=$max_interval --osd_scrub_interval_randomize_ratio=0 || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    local primary=$(get_primary $poolname obj1)

    # the anchor all the scheduled times below are computed from. The stamp is
    # the PG's creation time, and is fetched just once: no scrub is performed
    # by this test (the intervals are set to a day and up), so it never changes.
    local stamp_nsec
    stamp_nsec=$(get_scrub_stamp_nsec ${poolid}.0) || return 1

    # Check initial settings from above (min 1 day, min 1 week)
    check_dump_scrubs $primary $stamp_nsec $day || return 1

    # Change global osd_scrub_min_interval to 2 days
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${primary}) config set osd_scrub_min_interval $((day * 2))
    check_dump_scrubs $primary $stamp_nsec $((day * 2)) $WAIT_FOR_UPDATE || return 1

    # Change global osd_scrub_max_interval to 2 weeks. The max interval is not
    # reflected in dump_scrubs, and the expected schedule is unchanged: polling
    # would succeed at once. Wait instead, then verify the schedule held.
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${primary}) config set osd_scrub_max_interval $((week * 2))
    sleep $WAIT_FOR_UPDATE
    check_dump_scrubs $primary $stamp_nsec $((day * 2)) || return 1

    # Change pool osd_scrub_min_interval to 3 days
    ceph osd pool set $poolname scrub_min_interval $((day * 3))
    check_dump_scrubs $primary $stamp_nsec $((day * 3)) $WAIT_FOR_UPDATE || return 1

    # Change pool osd_scrub_max_interval to 3 weeks (see above re waiting)
    ceph osd pool set $poolname scrub_max_interval $((week * 3))
    sleep $WAIT_FOR_UPDATE
    check_dump_scrubs $primary $stamp_nsec $((day * 3)) || return 1
    perf_counters $dir $OSDS
}

# RRR 6aug24: this test cannot work as expected, following the changes in the
#   scrub type to overrides matrix. Disabled for now.
function NO_scrub_extended_sleep() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=15

    TESTDATA="testdata.$$"

    DAY=$(date +%w)
    # Handle wrap
    if [ "$DAY" -ge "4" ];
    then
      DAY="0"
    fi
    # Start after 2 days in case we are near midnight
    DAY_START=$(expr $DAY + 2)
    DAY_END=$(expr $DAY + 3)

    run_mon $dir a --osd_pool_default_size=3 || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 --osd_stats_update_period_not_scrubbing=3 "
    ceph_osd_args+="--osd_stats_update_period_scrubbing=2 --osd_scrub_sleep=0 "
    ceph_osd_args+="--osd_scrub_extended_sleep=20 --osd_scrub_begin_week_day=$DAY_START "
    ceph_osd_args+="--osd_op_queue=wpq --osd_scrub_end_week_day=$DAY_END "
    ceph_osd_args+="--bluestore_cache_autotune=false" # why needed?

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1

    # Trigger a periodic scrub on a PG (no 'extended sleep' for h.p. scrubs)
    local pgid=$(get_pg $poolname SOMETHING)
    local primary=$(get_primary $poolname SOMETHING)
    local last_scrub=$(get_last_scrub_stamp $pgid)
    ceph tell $pgid schedule-scrub || return 1

    # Allow scrub to start extended sleep
    PASSED="false"
    for ((i=0; i < 15; i++)); do
      if grep -q "scrub state.*, sleeping" $dir/osd.${primary}.log
      then
	PASSED="true"
        break
      fi
      sleep 1
    done

    # Check that extended sleep was triggered
    if [ $PASSED = "false" ];
    then
      return 1
    fi

    # release scrub to run after extended sleep finishes
    ceph tell osd.$primary config set osd_scrub_begin_week_day 0
    ceph tell osd.$primary config set osd_scrub_end_week_day 0

    # Due to extended sleep, the scrub should not be done within 20 seconds
    # but test up to 10 seconds and make sure it happens by 25 seconds.
    count=0
    PASSED="false"
    for ((i=0; i < 25; i++)); do
	count=$(expr $count + 1)
        if test "$(get_last_scrub_stamp $pgid)" '>' "$last_scrub" ; then
	    # Did scrub run too soon?
	    if [ $count -lt "10" ];
	    then
              return 1
            fi
	    PASSED="true"
	    break
        fi
        sleep 1
    done

    # Make sure scrub eventually ran
    if [ $PASSED = "false" ];
    then
      return 1
    fi
}

function _scrub_abort() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=1000
    local type=$2

    TESTDATA="testdata.$$"
    if test $type = "scrub";
    then
      stopscrub="noscrub"
      check="noscrub"
    else
      stopscrub="nodeep-scrub"
      check="nodeep_scrub"
    fi

    run_mon $dir a --osd_pool_default_size=3 || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        # Set scheduler to "wpq" until there's a reliable way to query scrub
        # states with "--osd-scrub-sleep" set to 0. The "mclock_scheduler"
        # overrides the scrub sleep to 0 and as a result the checks in the
        # test fail.
        run_osd $dir $osd --osd_pool_default_pg_autoscale_mode=off \
            --osd_deep_scrub_randomize_ratio=0.0 \
            --osd_scrub_sleep=5.0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_op_queue=wpq || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    local primary=$(get_primary $poolname obj1)
    local pgid="${poolid}.0"

    ceph tell $pgid schedule-$type || return 1

    # Wait for scrubbing to start
    set -o pipefail
    found="no"
    for i in $(seq 0 200)
    do
      flush_pg_stats
      if ceph pg dump pgs | grep  ^$pgid| grep -q "scrubbing"
      then
        found="yes"
        #ceph pg dump pgs
        break
      fi
    done
    set +o pipefail

    if test $found = "no";
    then
      echo "Scrubbing never started"
      return 1
    fi

    ceph osd set $stopscrub
    if [ "$type" = "deep-scrub" ];
    then
      ceph osd set noscrub
    fi

    # Wait for scrubbing to end
    set -o pipefail
    for i in $(seq 0 200)
    do
      flush_pg_stats
      if ceph pg dump pgs | grep ^$pgid | grep -q "scrubbing"
      then
        continue
      fi
      #ceph pg dump pgs
      break
    done
    set +o pipefail

    sleep 5

    if ! grep "$check set, aborting" $dir/osd.${primary}.log
    then
      echo "Abort not seen in log"
      return 1
    fi

    local last_scrub=$(get_last_scrub_stamp $pgid)
    ceph config set osd "osd_scrub_sleep" "0.1"

    ceph osd unset $stopscrub
    if [ "$type" = "deep-scrub" ];
    then
      ceph osd unset noscrub
    fi
    TIMEOUT=$(($objects / 2))
    wait_for_scrub $pgid "$last_scrub" || return 1
    perf_counters $dir $OSDS
}

function TEST_scrub_abort() {
    local dir=$1
    _scrub_abort $dir scrub
}

function TEST_deep_scrub_abort() {
    local dir=$1
    _scrub_abort $dir deep-scrub
}

function TEST_scrub_permit_time() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=15

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=3 || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local scrub_begin_hour=$(date -d '2 hour ago' +"%H" | sed 's/^0//')
    local scrub_end_hour=$(date -d '1 hour ago' +"%H" | sed 's/^0//')
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd --bluestore_cache_autotune=false \
	                --osd_deep_scrub_randomize_ratio=0.0 \
	                --osd_scrub_interval_randomize_ratio=0 \
                        --osd_scrub_begin_hour=$scrub_begin_hour \
                        --osd_scrub_end_hour=$scrub_end_hour || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1

    # Trigger a scrub on a PG
    local pgid=$(get_pg $poolname SOMETHING)
    local primary=$(get_primary $poolname SOMETHING)
    local last_scrub=$(get_last_scrub_stamp $pgid)
    # If we don't specify an amount of time to subtract from
    # current time to set last_scrub_stamp, it sets the deadline
    # back by osd_max_interval which would cause the time permit checking
    # to be skipped.  Set back 1 day, the default scrub_min_interval.
    ceph tell $pgid schedule-scrub $(( 24 * 60 * 60 )) || return 1

    # Scrub should not run
    for ((i=0; i < 30; i++)); do
        if test "$(get_last_scrub_stamp $pgid)" '>' "$last_scrub" ; then
            return 1
        fi
        sleep 1
    done
    perf_counters $dir $OSDS
}

#  a test to recreate the problem described in bug #52901 - setting 'noscrub'
#  without explicitly preventing deep scrubs made the PG 'unscrubable'.
#  Fixed by PR#43521
function TEST_just_deep_scrubs() {
    local dir=$1
    local -A cluster_conf=(
        ['osds_num']="3" 
        ['pgs_in_pool']="4"
        ['pool_name']="test"
    )

    standard_scrub_cluster $dir cluster_conf
    local poolid=${cluster_conf['pool_id']}
    local poolname=${cluster_conf['pool_name']}
    echo "Pool: $poolname : $poolid"

    TESTDATA="testdata.$$"
    local objects=90
    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    # set both 'no scrub' & 'no deep-scrub', then request a deep-scrub.
    # we do not expect to see the scrub scheduled.

    ceph tell osd.* config set osd_scrub_retry_after_noscrub 2
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1
    sleep 6 # the 'noscrub' command takes a long time to reach the OSDs
    local now_is=`date -I"ns"`
    declare -A sched_data
    local pgid="${poolid}.2"

    # turn on the publishing of test data in the 'scrubber' section of 'pg query' output
    set_query_debug $pgid

    extract_published_sch $pgid $now_is $now_is sched_data
    local saved_last_stamp=${sched_data['query_last_stamp']}
    local dbg_counter_at_start=${sched_data['query_scrub_seq']}
    echo "test counter @ start: $dbg_counter_at_start"

    ceph tell $pgid schedule-deep-scrub

    sleep 5 # 5s is the 'pg dump' interval

    ceph pg dump pgs --format=json-pretty | jq -r '.pg_stats[] | "\(.pgid) \(.stat_sum.num_objects)"'
    echo "Objects # in pg $pgid: " $(ceph pg $pgid query --format=json-pretty | jq -r '.info.stats.stat_sum.num_objects')

    declare -A sc_data_2
    extract_published_sch $pgid $now_is $now_is sc_data_2
    echo "test counter @ should show no change: " ${sc_data_2['query_scrub_seq']}
    (( ${sc_data_2['dmp_last_duration']} == 0)) || return 1
    (( ${sc_data_2['query_scrub_seq']} == $dbg_counter_at_start)) || return 1

    # unset the 'no deep-scrub'. Deep scrubbing should start now.
    ceph osd unset nodeep-scrub || return 1
    sleep 8
    declare -A expct_qry_duration=( ['query_last_deep_duration']="0" ['query_last_deep_duration_neg']="not0" )
    sc_data_2=()
    extract_published_sch $pgid $now_is $now_is sc_data_2
    echo "test counter @ should be higher than before the unset: " ${sc_data_2['query_scrub_seq']}

    declare -A expct_qry_duration=( ['query_last_deep_duration']="0" ['query_last_deep_duration_neg']="not0" )
    sc_data_2=()
    wait_any_cond $pgid 10 $saved_last_stamp expct_qry_duration "WaitingAfterScrub " sc_data_2 || return 1
    perf_counters $dir ${cluster_conf['osds_num']}
}

# TEST_dump_scrub_schedule()
#
# Tests scheduling state publishing for shallow scrubs, and verifies the
# correct behavior of last_scrub_duration and last_deep_scrub_duration:
#
#   step 1: run a deep scrub first.
#           - last_deep_scrub_duration becomes non-zero
#           - last_scrub_duration must stay 0 (deep must NOT write it)
#
#   step 2: set noscrub, request schedule-scrub (shallow).
#           - verify the shallow scrub is scheduled but blocked
#
#   step 3: unset noscrub, let the shallow scrub run.
#           - last_scrub_duration becomes non-zero
#           - last_deep_scrub_duration must be preserved (deep must NOT be overwritten)
#           - verify scheduling state transitions (active ΓåÆ idle)
#           - verify both via 'pg query' and 'pg dump'
#
function TEST_dump_scrub_schedule() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=90

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    # Set scheduler to "wpq" until there's a reliable way to query scrub states
    # with "--osd-scrub-sleep" set to 0. The "mclock_scheduler" overrides the
    # scrub sleep to 0 and as a result the checks in the test fail.
    local ceph_osd_args="--osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_op_queue=wpq \
            --osd_stats_update_period_not_scrubbing=1 \
            --osd_stats_update_period_scrubbing=1 \
            --osd_scrub_retry_after_noscrub=1 \
            --osd_scrub_retry_pg_state=2 \
            --osd_scrub_retry_delay=2 \
            --osd_scrub_sleep=0.2"

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    local pgid="${poolid}.0"
    #local now_is=`date -I"ns"` # note: uses a comma for the ns part
    local now_is=`date +'%Y-%m-%dT%H:%M:%S.%N%:z'`

    # before the scrubbing starts - both duration fields must be 0.
    # The scheduling data should show a time in the future:
    # e.g. 'periodic scrub scheduled @ 2021-10-12T20:32:43.645168+0000'

    declare -A expct_starting=( ['query_active']="false" ['query_is_future']="true" ['query_schedule']="scrub scheduled" )
    declare -A sched_data
    extract_published_sch $pgid $now_is "2019-10-12T20:32:43.645168+0000" sched_data
    schedule_against_expected sched_data expct_starting "initial"
    (( ${sched_data['dmp_last_duration']} == 0)) || return 1
    (( ${sched_data['dmp_last_deep_duration']} == 0)) || return 1
    echo "last-scrub  --- " ${sched_data['query_last_scrub']}

    #
    # step 1: deep-scrub once (mainly to ensure there is no urgency to scrub,
    #         and to set last_deep_scrub_duration while leaving last_scrub_duration=0).
    #

    saved_last_stamp=${sched_data['query_last_stamp']}
    ceph tell osd.* config set osd_scrub_sleep "0"
    ceph tell $pgid deep-scrub

    # wait for last_deep_scrub_duration to become non-zero.
    # last_scrub_duration must remain 0 (deep scrub must NOT write it).
    sleep 5
    sched_data=()
    declare -A expct_qry_duration=( ['query_last_deep_duration']="0" ['query_last_deep_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_qry_duration "WaitingAfterDeepScrub " sched_data || return 1
    # last_scrub_duration must still be 0 - deep scrub must not update it
    (( ${sched_data['query_last_duration']} == 0)) || return 1
    # verify that 'pg dump' also shows the change in last_deep_scrub_duration
    sched_data=()
    declare -A expct_dmp_duration=( ['dmp_last_deep_duration']="0" ['dmp_last_deep_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_dmp_duration "WaitingAfterDeepScrub_dmp " sched_data || return 1
    # last_scrub_duration must still be 0 in pg dump too
    (( ${sched_data['dmp_last_duration']} == 0)) || return 1

    # save last_deep_scrub_duration so we can prove shallow scrub does not overwrite it
    local last_deep_dur=${sched_data['dmp_last_deep_duration']}

    #
    # step 2: set noscrub and request a "periodic scrub" (shallow).
    #         Watch for the change in the 'is the scrub scheduled for the future' value.
    #

    ceph osd set noscrub || return 1
    sleep 2
    ceph tell osd.* config set osd_shallow_scrub_chunk_max "3" || return 1
    ceph tell osd.* config set osd_scrub_sleep "2.0" || return 1
    sleep 8
    saved_last_stamp=${sched_data['query_last_stamp']}

    ceph tell $pgid schedule-scrub
    sleep 1
    sched_data=()
    declare -A expct_scrub_peri_sched=( ['query_is_future']="false" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_scrub_peri_sched "waitingBeingScheduled" sched_data || return 1

    # note: the induced change in 'last_scrub_stamp' that we've caused above, is by itself not a publish-stats
    # trigger. Thus it might happen that the information in 'pg dump' will not get updated here. Do not expect
    # 'dmp_is_future' to follow 'query_is_future' without a good reason
    ## declare -A expct_scrub_peri_sched_dmp=( ['dmp_is_future']="false" )
    ## wait_any_cond $pgid 15 $saved_last_stamp expct_scrub_peri_sched_dmp "waitingBeingScheduled" sched_data || echo "must be fixed"

    #
    # step 3: allow scrubs. Watch for the conditions during the scrubbing,
    #         then verify last_scrub_duration is set and last_deep_scrub_duration
    #         is preserved.
    #

    saved_last_stamp=${sched_data['query_last_stamp']}
    ceph osd unset noscrub

    declare -A cond_active=( ['query_active']="true" )
    sched_data=()
    wait_any_cond $pgid 10 $saved_last_stamp cond_active "WaitingActive " sched_data || return 1

    # check for pg-dump to show being active. But if we see 'query_active' being reset - we've just
    # missed it.
    declare -A cond_active_dmp=( ['dmp_state_has_scrubbing']="true" ['query_active']="false" )
    sched_data=()
    wait_any_cond $pgid 10 $saved_last_stamp cond_active_dmp "WaitingActive " sched_data
    sleep 4

    # after the shallow scrub: last_scrub_duration must be non-zero
    sched_data=()
    declare -A expct_qry_shallow=( ['query_last_duration']="0" ['query_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_qry_shallow "WaitingAfterShallowScrub " sched_data || return 1
    # last_deep_scrub_duration must be preserved - shallow scrub must not overwrite it
    (( ${sched_data['query_last_deep_duration']} == $last_deep_dur)) || return 1
    # verify via pg dump too
    sched_data=()
    declare -A expct_dmp_shallow=( ['dmp_last_duration']="0" ['dmp_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_dmp_shallow "WaitingAfterShallowScrub_dmp " sched_data || return 1
    # last_deep_scrub_duration must be preserved in pg dump too
    (( ${sched_data['dmp_last_deep_duration']} == $last_deep_dur)) || return 1

    perf_counters $dir $OSDS
}

# TEST_dump_deep_scrub_schedule()
#
# A mirror of TEST_dump_scrub_schedule() but exercising the deep-scrub scheduling
# path and the new last_deep_scrub_duration / deep_scrub_duration fields.
#
# Test structure:
#   step 1: run a shallow scrub first.
#           - last_scrub_duration    becomes non-zero
#           - last_deep_scrub_duration must stay 0  (shallow must NOT write it)
#
#   step 2: set nodeep-scrub, request schedule-deep-scrub.
#           - verify the deep scrub is blocked (scrub seq counter unchanged)
#
#   step 3: unset nodeep-scrub, let the deep scrub run.
#           - last_deep_scrub_duration becomes non-zero
#           - last_scrub_duration must be unchanged (deep must NOT write it)
#           - verify both via 'pg query' and 'pg dump'
#
#   step 4: run another shallow scrub.
#           - last_scrub_duration    updates to a new non-zero value
#           - last_deep_scrub_duration must be preserved (unchanged from step 3)
#
function TEST_dump_deep_scrub_schedule() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=90

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    local ceph_osd_args="--osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_op_queue=wpq \
            --osd_stats_update_period_not_scrubbing=1 \
            --osd_stats_update_period_scrubbing=1 \
            --osd_scrub_retry_after_noscrub=1 \
            --osd_scrub_retry_pg_state=2 \
            --osd_scrub_retry_delay=2 \
            --osd_scrub_sleep=0.2"

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    local pgid="${poolid}.0"
    local now_is=`date +'%Y-%m-%dT%H:%M:%S.%N%:z'`

    # turn on the publishing of test data in the 'scrubber' section of 'pg query' output
    set_query_debug $pgid

    # Verify initial state: both duration fields are 0
    declare -A expct_starting=( ['query_active']="false" ['query_is_future']="true" ['query_schedule']="scrub scheduled" )
    declare -A sched_data
    extract_published_sch $pgid $now_is "2019-10-12T20:32:43.645168+0000" sched_data
    schedule_against_expected sched_data expct_starting "initial"
    (( ${sched_data['dmp_last_duration']} == 0)) || return 1
    (( ${sched_data['dmp_last_deep_duration']} == 0)) || return 1
    echo "last-scrub --- " ${sched_data['query_last_scrub']}

    #
    # step 1: run a shallow scrub first.
    #         last_scrub_duration must become non-zero.
    #         last_deep_scrub_duration must remain 0.
    #

    saved_last_stamp=${sched_data['query_last_stamp']}
    ceph tell osd.* config set osd_scrub_sleep "0"
    ceph tell $pgid scrub

    # wait for last_scrub_duration to become non-zero via query
    sleep 5
    sched_data=()
    declare -A expct_shallow_qry=( ['query_last_duration']="0" ['query_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_shallow_qry "WaitingAfterShallowScrub " sched_data || return 1
    # last_deep_scrub_duration must still be 0 - shallow scrub must not write it
    (( ${sched_data['query_last_deep_duration']} == 0)) || return 1
    # verify via pg dump too
    sched_data=()
    declare -A expct_shallow_dmp=( ['dmp_last_duration']="0" ['dmp_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_shallow_dmp "WaitingAfterShallowScrub_dmp " sched_data || return 1
    (( ${sched_data['dmp_last_deep_duration']} == 0)) || return 1

    # save last_scrub_duration so we can prove deep scrub does not overwrite it
    local last_shallow_dur=${sched_data['dmp_last_duration']}

    #
    # step 2: block deep scrubs with nodeep-scrub, then request schedule-deep-scrub.
    #         Verify the deep scrub is queued but does not run.
    #

    ceph osd set nodeep-scrub || return 1
    sleep 2
    ceph tell osd.* config set osd_scrub_chunk_max "3" || return 1
    ceph tell osd.* config set osd_scrub_sleep "2.0" || return 1
    sleep 5
    saved_last_stamp=${sched_data['query_last_stamp']}

    extract_published_sch $pgid $now_is $now_is sched_data
    local dbg_counter_before=${sched_data['query_scrub_seq']}
    echo "test counter before schedule-deep-scrub: $dbg_counter_before"

    ceph tell $pgid schedule-deep-scrub
    sleep 1
    sched_data=()
    declare -A expct_deep_peri_sched=( ['query_is_future']="false" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_deep_peri_sched "waitingDeepBeingScheduled" sched_data || return 1

    # nodeep-scrub is active: deep scrub must not have run
    (( ${sched_data['dmp_last_deep_duration']} == 0)) || return 1
    (( ${sched_data['query_last_deep_duration']} == 0)) || return 1
    echo "test counter after schedule-deep-scrub (should be unchanged): " ${sched_data['query_scrub_seq']}
    (( ${sched_data['query_scrub_seq']} == $dbg_counter_before)) || return 1

    #
    # step 3: unset nodeep-scrub - the queued deep scrub must now run.
    #         last_deep_scrub_duration must become non-zero.
    #         last_scrub_duration must be preserved (equal to $last_shallow_dur).
    #

    saved_last_stamp=${sched_data['query_last_stamp']}
    ceph tell osd.* config set osd_scrub_sleep "0"
    ceph osd unset nodeep-scrub

    declare -A cond_deep_active=( ['query_active']="true" )
    sched_data=()
    wait_any_cond $pgid 10 $saved_last_stamp cond_deep_active "WaitingDeepActive " sched_data || return 1

    # check pg-dump shows scrubbing active (or we missed it)
    declare -A cond_deep_active_dmp=( ['dmp_state_has_scrubbing']="true" ['query_active']="false" )
    sched_data=()
    wait_any_cond $pgid 10 $saved_last_stamp cond_deep_active_dmp "WaitingDeepActive_dmp " sched_data

    # wait for last_deep_scrub_duration to become non-zero via query
    sleep 5
    sched_data=()
    declare -A expct_deep_qry=( ['query_last_deep_duration']="0" ['query_last_deep_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_deep_qry "WaitingAfterDeepScrub " sched_data || return 1
    # last_scrub_duration must be preserved - deep scrub must not overwrite it
    (( ${sched_data['query_last_duration']} == $last_shallow_dur)) || return 1
    # verify via pg dump too
    sched_data=()
    declare -A expct_deep_dmp=( ['dmp_last_deep_duration']="0" ['dmp_last_deep_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_deep_dmp "WaitingAfterDeepScrub_dmp " sched_data || return 1
    # last_scrub_duration must be preserved in pg dump too
    (( ${sched_data['dmp_last_duration']} == $last_shallow_dur)) || return 1

    # save last_deep_scrub_duration so we can prove shallow scrub does not overwrite it
    local last_deep_dur=${sched_data['dmp_last_deep_duration']}

    #
    # step 4: run another shallow scrub.
    #         last_scrub_duration must update.
    #         last_deep_scrub_duration must be preserved (unchanged from step 3).
    #

    ceph osd set noscrub || return 1
    sleep 2
    ceph tell osd.* config set osd_shallow_scrub_chunk_max "3" || return 1
    ceph tell osd.* config set osd_scrub_sleep "2.0" || return 1
    sleep 5
    saved_last_stamp=${sched_data['query_last_stamp']}

    ceph tell $pgid schedule-scrub
    sleep 1
    sched_data=()
    declare -A expct_shallow2_sched=( ['query_is_future']="false" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_shallow2_sched "waitingShallow2BeingScheduled" sched_data || return 1

    saved_last_stamp=${sched_data['query_last_stamp']}
    ceph osd unset noscrub

    declare -A cond_shallow2_active=( ['query_active']="true" )
    sched_data=()
    wait_any_cond $pgid 10 $saved_last_stamp cond_shallow2_active "WaitingShallow2Active " sched_data || return 1

    declare -A cond_shallow2_active_dmp=( ['dmp_state_has_scrubbing']="true" ['query_active']="false" )
    sched_data=()
    wait_any_cond $pgid 10 $saved_last_stamp cond_shallow2_active_dmp "WaitingShallow2Active_dmp " sched_data

    # wait for last_scrub_duration to update
    sleep 5
    sched_data=()
    declare -A expct_shallow2_qry=( ['query_last_duration']="0" ['query_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_shallow2_qry "WaitingAfterShallowScrub2 " sched_data || return 1
    # last_deep_scrub_duration must be preserved - shallow scrub must not overwrite it
    (( ${sched_data['query_last_deep_duration']} == $last_deep_dur)) || return 1
    # verify via pg dump too
    sched_data=()
    declare -A expct_shallow2_dmp=( ['dmp_last_duration']="0" ['dmp_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_shallow2_dmp "WaitingAfterShallowScrub2_dmp " sched_data || return 1
    # last_deep_scrub_duration must be preserved in pg dump too
    (( ${sched_data['dmp_last_deep_duration']} == $last_deep_dur)) || return 1

    perf_counters $dir $OSDS
}

function TEST_pg_dump_objects_scrubbed() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=15
    local timeout=10

    TESTDATA="testdata.$$"

    setup $dir || return 1
    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    local pgid="${poolid}.0"
    #Trigger a scrub on a PG
    pg_scrub $pgid || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.objects_scrubbed')" '=' $objects || return 1
    perf_counters $dir $OSDS

    teardown $dir || return 1
}

# Verify that 'dump_scrubs' lists a PG that is being scrubbed.
#
# A scrub target is removed from the OSD's scrub queue when selected for
# scrubbing (and so is the PG's other target). Those two targets are only
# requeued when the scrub session ends. The active target is still expected
# to be listed in the 'dump_scrubs' output, marked as 'active'.
#
# The test:
# - a (slow) operator-requested deep scrub is initiated;
# - while the PG is being scrubbed: 'dump_scrubs' should list one - active,
#   not queued - target for that PG, and no other target;
# - once the scrub is done: the PG should be listed as two queued targets.
function TEST_dump_scrubs_active() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=30

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        # using "wpq", as the "mclock_scheduler" overrides the scrub sleep
        # (which is used here to slow the scrub down)
        run_osd $dir $osd --osd_pool_default_pg_autoscale_mode=off \
            --osd_scrub_min_interval=7200 \
            --osd_deep_scrub_interval=14400 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_deep_scrub_randomize_ratio=0.0 \
            --osd_scrub_sleep=3.0 \
            --osd_scrub_chunk_max=3 \
            --osd_shallow_scrub_chunk_max=3 \
            --osd_op_queue=wpq || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    local primary=$(get_primary $poolname obj1)
    local pgid="${poolid}.0"
    local asok=$(get_asok_path osd.${primary})
    local dump

    # all the entries for our PG, as a JSON array
    local for_pg="map(select(.pgid == \"$pgid\"))"

    # before the scrub: both targets are queued, none is active
    dump=$(CEPH_ARGS='' ceph --admin-daemon $asok dump_scrubs) || return 1
    echo "dump_scrubs (before): $dump"
    test "$(echo "$dump" | jq "$for_pg | map(select(.queued and (.active | not))) | length")" = "2" || return 1
    test "$(echo "$dump" | jq "$for_pg | length")" = "2" || return 1

    local last_scrub=$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)
    ceph tell $pgid deep-scrub || return 1

    # wait for the PG to be listed as actively scrubbing
    local found="no"
    for i in $(seq 1 60)
    do
        dump=$(CEPH_ARGS='' ceph --admin-daemon $asok dump_scrubs) || return 1
        if [ "$(echo "$dump" | jq "$for_pg | map(select(.active)) | length")" = "1" ]; then
            found="yes"
            break
        fi
        sleep 0.5
    done
    if [ "$found" = "no" ]; then
        echo "PG $pgid never listed as active in dump_scrubs: $dump"
        return 1
    fi

    # the scrub is a slow one, and should still be active. Sample again, so
    # that the PG is not caught just as its scrub session starts.
    sleep 1
    dump=$(CEPH_ARGS='' ceph --admin-daemon $asok dump_scrubs) || return 1
    echo "dump_scrubs (scrubbing): $dump"
    # exactly one entry for the PG...
    test "$(echo "$dump" | jq "$for_pg | length")" = "1" || return 1
    # ... which is the active, operator-requested, deep-scrub target
    local expected='.active and (.queued | not) and .forced and .level == "deep"'
    test "$(echo "$dump" | jq "$for_pg | map(select($expected)) | length")" = "1" || return 1
    # 'active' entries follow all the queued ones
    test "$(echo "$dump" | jq '[.[].active] | index(true) as $first | if $first == null then false else (.[$first:] | all) end')" = "true" || return 1

    # let the scrub complete
    ceph tell osd.* config set osd_scrub_sleep 0 || return 1
    TIMEOUT=120
    wait_for_scrub $pgid "$last_scrub" last_deep_scrub_stamp || return 1

    # the PG should (soon) be back in the queue: two queued targets, none active
    found="no"
    for i in $(seq 1 20)
    do
        dump=$(CEPH_ARGS='' ceph --admin-daemon $asok dump_scrubs) || return 1
        if [ "$(echo "$dump" | jq "$for_pg | map(select(.queued and (.active | not))) | length")" = "2" ] &&
           [ "$(echo "$dump" | jq "$for_pg | length")" = "2" ]; then
            found="yes"
            break
        fi
        sleep 0.5
    done
    echo "dump_scrubs (after): $dump"
    if [ "$found" = "no" ]; then
        echo "PG $pgid not requeued after the scrub"
        return 1
    fi
    perf_counters $dir $OSDS
}

function wait_initial_scrubs() {
    local -n pg_to_prim_dict=$1
    local extr_dbg=1 # note: 3 and above leave some temp files around

    # set a long schedule for the periodic scrubs. Wait for the
    # initial 'no previous scrub is known' scrubs to finish for all PGs.
    ceph tell osd.* config set osd_scrub_min_interval 7200
    ceph tell osd.* config set osd_deep_scrub_interval 14400
    ceph tell osd.* config set osd_max_scrubs 32
    ceph tell osd.* config set osd_scrub_sleep 1
    ceph tell osd.* config set osd_shallow_scrub_chunk_max 10
    ceph tell osd.* config set osd_scrub_chunk_max 10

    for pg in "${!pg_to_prim_dict[@]}"; do
      (( extr_dbg >= 1 )) && echo "Scheduling initial scrub for $pg"
      ceph tell $pg scrub || return 1
    done

    sleep 1
    (( extr_dbg >= 1 )) && ceph pg dump pgs --format=json-pretty | \
      jq '.pg_stats | map(select(.last_scrub_duration == 0)) | map({pgid: .pgid, last_scrub_duration: .last_scrub_duration})'

    tout=20
    while [ $tout -gt 0 ] ; do
      sleep 1
      (( extr_dbg >= 1 )) && ceph pg dump pgs --format=json-pretty | \
        jq '.pg_stats | map(select(.last_scrub_duration == 0)) | map({pgid: .pgid, last_scrub_duration: .last_scrub_duration})'
      not_done=$(ceph pg dump pgs --format=json-pretty | \
        jq '.pg_stats | map(select(.last_scrub_duration == 0)) | map({pgid: .pgid, last_scrub_duration: .last_scrub_duration})' | wc -l )
      # note that we should ignore a header line
      if [ "$not_done" -le 1 ]; then
        break
      fi
      not_done=$(( (not_done - 2) / 4 ))
      echo "Still waiting for $not_done PGs to finish initial scrubs (timeout $tout)"
      tout=$((tout - 1))
    done
    ceph pg dump pgs --format=json-pretty | \
      jq '.pg_stats | map(select(.last_scrub_duration == 0)) | map({pgid: .pgid, last_scrub_duration: .last_scrub_duration})'
    (( tout == 0 )) && return 1
    return 0
}


# Whenever a PG is being scrubbed at a regular, periodic, urgency, and is queued
# for its replicas:
# if the operator is requesting a scrub of the same PG, the operator's request
# should trigger an abort of the ongoing scrub.
#
# The test process:
# - a periodic scrub is initiated of a PG. That scrub is set to be a very slow one.
# - a second PG, which shares some of its replicas, is intrcuted to be scrubbed. That one
#   should be stuck in replica reservation. We will verify that.
# - now - the operator is requesting that second PG to be scrubbed. The original (pending)
#   scrub should be aborted. We would check for:
#   - the new, operator's scrub to be scheduled
#   - the replicas' reservers to be released
function TEST_abort_periodic_for_operator() {
    local dir=$1
    local -A cluster_conf=(
        ['osds_num']="5"
        ['pgs_in_pool']="16"
        ['pool_name']="test"
    )
    local extr_dbg=1 # note: 3 and above leave some temp files around

    standard_scrub_wpq_cluster "$dir" cluster_conf 2 || return 1
    local poolid=${cluster_conf['pool_id']}
    local poolname=${cluster_conf['pool_name']}
    echo "Pool: $poolname : $poolid"

    #turn off '-x' (but remember previous state)
    local saved_echo_flag=${-//[^x]/}
    set +x

    # fill the pool with some data
    TESTDATA="testdata.$$"
    dd if=/dev/urandom of=$TESTDATA bs=320 count=1
    for i in $( seq 1 256 )
    do
        rados -p "$poolname" put "obj${i}" $TESTDATA 2>/dev/null 1>/dev/null
    done
    rm -f $TESTDATA
    if [[ -n "$saved_echo_flag" ]]; then set -x; fi

    # create the dictionary of the PGs in the pool
    declare -A pg_pr
    declare -A pg_ac
    declare -A pg_po
    build_pg_dicts "$dir" pg_pr pg_ac pg_po "-"
    (( extr_dbg >= 2 )) && echo "PGs table:"
    for pg in "${!pg_pr[@]}"; do
      (( extr_dbg >= 2 )) && echo "Got: $pg: ${pg_pr[$pg]} ( ${pg_ac[$pg]} ) ${pg_po[$pg]}"
    done

    wait_initial_scrubs pg_pr || return 1

    # limit all OSDs to one scrub at a time
    ceph tell osd.* config set osd_max_scrubs 1
    ceph tell osd.* config set osd_stats_update_period_not_scrubbing 1

    # configure for slow scrubs
    ceph tell osd.* config set osd_scrub_sleep 3
    ceph tell osd.* config set osd_shallow_scrub_chunk_max 2
    ceph tell osd.* config set osd_scrub_chunk_max 2
    (( extr_dbg >= 2 )) && ceph tell osd.2 dump_scrub_reservations --format=json-pretty

    # the first PG to work with:
    local pg2=""
    for pg1 in "${!pg_pr[@]}"; do
      for pg in "${!pg_pr[@]}"; do
        if [[ "$pg" == "$pg1" ]]; then
          continue
        fi
        if [[ "${pg_pr[$pg]}" == "${pg_pr[$pg1]}" ]]; then
          local -i common=$(count_common_active $pg $pg1 pg_ac)
          if [[ $common -gt 1 ]]; then
            pg2=$pg
            break 2
          fi
        fi
      done
    done

    if [[ -z "$pg2" ]]; then
      echo "No PG found with the same primary as $pg1"
      return 0 # not an error
    fi

    # the common primary is allowed two concurrent scrubs
    ceph tell osd."${pg_pr[$pg1]}" config set osd_max_scrubs 2
    echo "The two PGs to manipulate are $pg1 and $pg2"

    set_query_debug "$pg1"
    # wait till the information published by pg1 is updated to show it as
    # not being scrubbed
    local is_act
    for i in $( seq 1 3 )
    do
      is_act=$(ceph pg "$pg1" query | jq '.scrubber.active')
      if [[ "$is_act" = "false" ]]; then
          break
      fi
      echo "Still waiting for pg $pg1 to finish scrubbing"
      sleep 0.7
    done
    ceph pg dump pgs
    if [[ "$is_act" != "false" ]]; then
      ceph pg "$pg1" query
      echo "PG $pg1 appears to be still scrubbing"
      return 1
    fi
    sleep 0.5

    echo "Initiating a periodic scrub of $pg1"
    (( extr_dbg >= 2 )) && ceph pg "$pg1" query -f json-pretty | jq '.scrubber'
    ceph tell $pg1 schedule-deep-scrub || return 1
    sleep 1
    (( extr_dbg >= 2 )) && ceph pg "$pg1" query -f json-pretty | jq '.scrubber'

    for i in $( seq 1 14 )
    do
      sleep 0.5
      stt=$(ceph pg "$pg1" query | jq '.scrubber')
      is_active=$(echo $stt | jq '.active')
      is_reserving_replicas=$(echo $stt | jq '.is_reserving_replicas')
      if [[ "$is_active" = "true" && "$is_reserving_replicas" = "false" ]]; then
          break
      fi
      echo "Still waiting for pg $pg1 to start scrubbing: $stt"
    done
    if [[ "$is_active" != "true" || "$is_reserving_replicas" != "false" ]]; then
      ceph pg "$pg1" query -f json-pretty | jq '.scrubber'
      echo "The scrub is not active or is reserving replicas"
      return 1
    fi
    (( extr_dbg >= 2 )) && ceph pg "$pg1" query -f json-pretty | jq '.scrubber'


    # PG 1 is scrubbing, and has reserved the replicas - soem of which are shared
    # by PG 2. As the max-scrubs was set to 1, that should prevent PG 2 from
    # reserving its replicas.

    (( extr_dbg >= 1 )) && ceph tell osd.* dump_scrub_reservations --format=json-pretty

    # now - the 2'nd scrub - which should be blocked on reserving
    set_query_debug "$pg2"
    ceph tell "$pg2" schedule-deep-scrub
    sleep 0.5
    (( extr_dbg >= 2 )) && echo "===================================================================================="
    (( extr_dbg >= 2 )) && ceph pg "$pg2" query -f json-pretty | jq '.scrubber'
    (( extr_dbg >= 2 )) && ceph pg "$pg1" query -f json-pretty | jq '.scrubber'
    sleep 1
    (( extr_dbg >= 2 )) && echo "===================================================================================="
    (( extr_dbg >= 2 )) && ceph pg "$pg2" query -f json-pretty | jq '.scrubber'
    (( extr_dbg >= 2 )) && ceph pg "$pg1" query -f json-pretty | jq '.scrubber'

    # make sure pg2 scrub is stuck in the reserving state
    local stt2=$(ceph pg "$pg2" query | jq '.scrubber')
    local pg2_is_reserving
    pg2_is_reserving=$(echo $stt2 | jq '.is_reserving_replicas')
    if [[ "$pg2_is_reserving" != "true" ]]; then
      echo "The scheduled scrub for $pg2 should have been stuck"
      ceph pg dump pgs
      return 1
    fi

    # now - issue an operator-initiated scrub on pg2.
    # The periodic scrub should be aborted, and the operator-initiated scrub should start.
    echo "Instructing $pg2 to perform a high-priority scrub"
    ceph tell "$pg2" scrub
    for i in $( seq 1 10 )
    do
      sleep 0.5
      stt2=$(ceph pg "$pg2" query | jq '.scrubber')
      pg2_is_active=$(echo $stt2 | jq '.active')
      pg2_is_reserving=$(echo $stt2 | jq '.is_reserving_replicas')
      if [[ "$pg2_is_active" = "true" && "$pg2_is_reserving" != "true" ]]; then
            break
      fi
      echo "Still waiting: $stt2"
    done

    if [[ "$pg2_is_active" != "true" || "$pg2_is_reserving" = "true" ]]; then
      echo "The high-priority scrub for $pg2 is not active or is reserving replicas"
      return 1
    fi
    echo "Done"
}

function get_pg_stat() {
    local pgid=$1
    local field=$2
    ceph pg $pgid query -f json | jq ".info.stats.$field"
}

# Split the single PG of a pool into two. The stats of both resulting PGs
# are invalid until they are scrubbed.
function split_pool_pg() {
    local poolname=$1

    ceph osd pool set $poolname pg_num 2 || return 1
    for ((i=0; i < $TIMEOUT; i++)); do
        if test "$(ceph osd pool get $poolname pgp_num -f json | jq .pgp_num)" = 2 ; then
            break
        fi
        sleep 1
    done
    test "$(ceph osd pool get $poolname pgp_num -f json | jq .pgp_num)" = 2 || return 1
    wait_for_clean || return 1
}

# When a scrub fixes the stats of a PG whose stats are invalid (here:
# after a split), it must only replace the stats it computes. The
# cumulative I/O counters must not go backwards, and a shallow scrub must
# keep the stats only a deep scrub computes (e.g. the omap stats).
# https://tracker.ceph.com/issues/83304
function TEST_scrub_invalid_stats_keeps_counters() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=40

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    # do not scrub automatically because of the invalid stats: we want
    # to see them before scrubbing
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 --osd_scrub_invalid_stats=false"
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    ceph osd pool set $poolname pg_autoscale_mode off || return 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    local testdata_file=$(file_with_random_data 1032)
    for i in $(seq 1 $objects)
    do
        rados -p $poolname put obj${i} $testdata_file || return 1
        rados -p $poolname setomapval obj${i} key${i} val${i} || return 1
        rados -p $poolname get obj${i} $dir/obj.out || return 1
    done
    rm -f $testdata_file $dir/obj.out

    # a deep scrub computes the omap stats
    pg_deep_scrub ${poolid}.0 || return 1
    test "$(get_pg_stat ${poolid}.0 stat_sum.num_omap_keys)" = $objects || return 1

    split_pool_pg $poolname || return 1

    # The omap stats are only known to the primary that did the deep scrub,
    # so a PG whose primary changed with the split may not have them.
    local pgs_with_omap_stats=0
    for pgid in ${poolid}.0 ${poolid}.1
    do
        test "$(get_pg_stat $pgid stats_invalid)" = true || return 1
        local rd_before=$(get_pg_stat $pgid stat_sum.num_read)
        local wr_before=$(get_pg_stat $pgid stat_sum.num_write)
        local omap_keys_before=$(get_pg_stat $pgid stat_sum.num_omap_keys)
        echo "$pgid before scrub: num_read=$rd_before num_write=$wr_before num_omap_keys=$omap_keys_before"
        test $rd_before -gt 0 || return 1
        test $wr_before -gt 0 || return 1
        if test $omap_keys_before -gt 0 ; then
            pgs_with_omap_stats=$((pgs_with_omap_stats + 1))
        fi

        pg_scrub $pgid || return 1

        test "$(get_pg_stat $pgid stats_invalid)" = false || return 1
        local rd_after=$(get_pg_stat $pgid stat_sum.num_read)
        local wr_after=$(get_pg_stat $pgid stat_sum.num_write)
        local omap_keys_after=$(get_pg_stat $pgid stat_sum.num_omap_keys)
        echo "$pgid after scrub: num_read=$rd_after num_write=$wr_after num_omap_keys=$omap_keys_after"
        test $rd_after -ge $rd_before || return 1
        test $wr_after -ge $wr_before || return 1
        test $omap_keys_after = $omap_keys_before || return 1
    done
    test $pgs_with_omap_stats -gt 0 || return 1
}

# A shallow scrub that fixes the invalid stats of a PG must not drop the
# errors found by an earlier deep scrub: the PG has to stay inconsistent
# until a deep scrub (or a repair) shows that the damage is gone.
# https://tracker.ceph.com/issues/83304
function TEST_scrub_invalid_stats_keeps_deep_errors() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=10

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    # set in the mon config db, so that the OSD restarted by
    # objectstore_tool keeps them
    ceph config set osd osd_scrub_invalid_stats false || return 1
    ceph config set osd osd_deep_scrub_update_digest_min_age 0 || return 1
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0"
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_osd $dir $osd $ceph_osd_args || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    ceph osd pool set $poolname pg_autoscale_mode off || return 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')
    local pgid=${poolid}.0

    echo ABCDEF > $dir/ORIG
    for i in $(seq 1 $objects)
    do
        rados -p $poolname put obj${i} $dir/ORIG || return 1
    done

    # record the data digests, then corrupt the data of obj1 on a replica
    # without changing its size, so that only a deep scrub can see it
    pg_deep_scrub $pgid || return 1
    local replica=$(get_not_primary $poolname obj1)
    echo UVWXYZ > $dir/CORRUPT
    objectstore_tool $dir $replica obj1 set-bytes $dir/CORRUPT || return 1
    rm -f $dir/ORIG $dir/CORRUPT

    pg_deep_scrub $pgid || return 1
    test "$(get_pg_stat $pgid stat_sum.num_deep_scrub_errors)" -gt 0 || return 1
    ceph pg $pgid query -f json | jq -r .state | grep -q inconsistent || return 1

    split_pool_pg $poolname || return 1

    # The scrub errors are only known to the primary that did the deep
    # scrub, so a PG whose primary changed with the split may not have them.
    local pgs_with_deep_errors=0
    for pgid in ${poolid}.0 ${poolid}.1
    do
        test "$(get_pg_stat $pgid stats_invalid)" = true || return 1
        local deep_errors_before=$(get_pg_stat $pgid stat_sum.num_deep_scrub_errors)
        local state_before=$(ceph pg $pgid query -f json | jq -r .state)
        echo "$pgid before scrub: num_deep_scrub_errors=$deep_errors_before state=$state_before"
        if test $deep_errors_before -eq 0 ; then
            continue
        fi
        pgs_with_deep_errors=$((pgs_with_deep_errors + 1))
        echo $state_before | grep -q inconsistent || return 1
        local last_deep_scrub=$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)

        pg_scrub $pgid || return 1

        # make sure that it was a shallow scrub
        test "$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)" = "$last_deep_scrub" || return 1
        test "$(get_pg_stat $pgid stats_invalid)" = false || return 1
        local deep_errors_after=$(get_pg_stat $pgid stat_sum.num_deep_scrub_errors)
        local scrub_errors_after=$(get_pg_stat $pgid stat_sum.num_scrub_errors)
        local state_after=$(ceph pg $pgid query -f json | jq -r .state)
        echo "$pgid after scrub: num_deep_scrub_errors=$deep_errors_after num_scrub_errors=$scrub_errors_after state=$state_after"
        test $deep_errors_after = $deep_errors_before || return 1
        test $scrub_errors_after -ge $deep_errors_before || return 1
        echo $state_after | grep -q inconsistent || return 1
    done
    test $pgs_with_deep_errors -gt 0 || return 1

    flush_pg_stats || return 1
    for ((i=0; i < 30; i++)); do
        ceph health detail | grep -q OSD_SCRUB_ERRORS && return 0
        sleep 1
    done
    ceph health detail
    return 1
}


main osd-scrub-test "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh osd-scrub-test.sh"
# End:
