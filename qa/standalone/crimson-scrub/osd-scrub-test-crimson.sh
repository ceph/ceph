#!/usr/bin/env bash
#
# Copyright (C) 2018 Red Hat <contact@redhat.com>
# Copyright (C) 2024 Red Hat <contact@redhat.com> - Crimson adaptation
#
# Crimson adaptation: Based on osd-scrub-test.sh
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

    # Parse --debug and --noremove flags (may appear anywhere in the argument list).
    # --debug:    append --debug to CRIMSON_EXTRA_OPTS so only run_crimson_osd
    #             picks it up.  Must NOT go into EXTRA_OPTS because run_mon,
    #             run_mgr, etc. pass EXTRA_OPTS to ceph-mon/ceph-mgr which do
    #             not accept a bare --debug flag (they require --debug-<subsystem>).
    # --noremove: set NOREMOVE=1 so teardown() in ceph-helpers.sh skips "rm -fr $dir".
    local new_args=()
    for arg in "$@"; do
        case "$arg" in
            --debug)    CRIMSON_EXTRA_OPTS+=" --debug" ;;
            --noremove) NOREMOVE=1 ;;
            *)          new_args+=("$arg") ;;
        esac
    done
    set -- "${new_args[@]}"

    export CEPH_MON="127.0.0.1:7138" # git grep '\<7138\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # Crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    # Critical: Mark pools as crimson-compatible by default
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    # Disable PG autoscale for crimson (not supported yet)
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}

    local passed=()
    local failed=()
    for func in $funcs ; do
        echo "-------------- Prepare Test $func -------------------"
        if ! setup $dir ; then
            echo "SETUP FAILED for $func — skipping"
            failed+=("$func (setup failed)")
            continue
        fi
        echo "-------------- Run Test $func -----------------------"
        if $func $dir ; then
            passed+=("$func")
        else
            echo "FAILED: $func"
            failed+=("$func")
        fi
        echo "-------------- Teardown Test $func ------------------"
        teardown $dir || true
        echo "-------------- Complete Test $func ------------------"
    done

    echo ""
    echo "======== TEST RESULTS ========"
    echo "PASSED (${#passed[@]}):"
    for f in "${passed[@]}"; do echo "  [PASS] $f"; done
    echo "FAILED (${#failed[@]}):"
    for f in "${failed[@]}"; do echo "  [FAIL] $f"; done
    echo "=============================="

    if [ ${#failed[@]} -ne 0 ]; then
        return 1
    fi
}

function dump_scrub_metrics() {
    local dir=$1
    local poolname=$2
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')
    local pgid="${poolid}.0"

    echo "=========================================="
    echo "Dumping scrub metrics for PG $pgid"
    echo "=========================================="
    ceph pg $pgid scrub_metrics || echo "Failed to dump scrub metrics for $pgid"
}

function apply_crimson_config() {
    # Apply critical configurations that vstart.sh sets via config assimilate-conf
    # These are needed for proper Crimson operation and peering
    ceph config set mon mon_osd_reporter_subtree_level osd || return 1
    ceph config set mon mon_data_avail_warn 2 || return 1
    ceph config set mon mon_data_avail_crit 1 || return 1
    ceph config set mon mon_allow_pool_delete true || return 1
    ceph config set mon mon_allow_pool_size_one true || return 1
    ceph config set osd osd_scrub_load_threshold 2000 || return 1
    ceph config set osd osd_debug_op_order true || return 1
    ceph config set osd osd_debug_misdirected_ops true || return 1
}

function TEST_scrub_test() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=15

    run_mon $dir a --osd_pool_default_size=3 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    # Crimson-specific OSD arguments
    local ceph_osd_args="--osd_objectstore=seastore "
    ceph_osd_args+="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 --osd_stats_update_period_not_scrubbing=3 "
    ceph_osd_args+="--osd_stats_update_period_scrubbing=2"

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd $ceph_osd_args || return 1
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

    local corrupt_data_file=$(file_with_random_data 512)
    objectstore_tool $dir $anotherosd obj1 set-bytes $corrupt_data_file || return 1
    rm -f $corrupt_data_file

    local pgid="${poolid}.0"
    pg_deep_scrub "$pgid" || return 1

    ceph pg dump pgs | grep ^${pgid} | grep -q -- +inconsistent || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "2" || return 1

    ceph osd out $primary
    wait_for_clean || return 1

    pg_deep_scrub "$pgid" || return 1

    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "2" || return 1
    test "$(ceph pg $pgid query | jq '.peer_info[0].stats.stat_sum.num_scrub_errors')" = "2" || return 1
    ceph pg dump pgs | grep ^${pgid} | grep -q -- +inconsistent || return 1

    ceph osd in $primary
    wait_for_clean || return 1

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
    dump_scrub_metrics $dir $poolname
}

# Grab year-month-day
DATESED="s/\([0-9]*-[0-9]*-[0-9]*\).*/\1/"
DATEFORMAT="%Y-%m-%d"

function check_dump_scrubs() {
    local primary=$1
    local sched_time_check="$2"

    DS="$(CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${primary}) dump_scrubs)"
    # use eval to drop double-quotes
    eval SCHED_TIME=$(echo $DS | jq '.[0].sched_time')
    test $(echo $SCHED_TIME | sed $DATESED) = $(date +${DATEFORMAT} -d "now + $sched_time_check") || return 1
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
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd --osd_objectstore=seastore --osd_scrub_min_interval=$min_interval --osd_scrub_max_interval=$max_interval --osd_scrub_interval_randomize_ratio=0 || return 1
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

    # Check initial settings from above (min 1 day, min 1 week)
    check_dump_scrubs $primary "1 day" || return 1

    # Change global osd_scrub_min_interval to 2 days
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${primary}) config set osd_scrub_min_interval $(expr $day \* 2)
    sleep $WAIT_FOR_UPDATE
    check_dump_scrubs $primary "2 days" || return 1

    # Change global osd_scrub_max_interval to 2 weeks
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${primary}) config set osd_scrub_max_interval $(expr $week \* 2)
    sleep $WAIT_FOR_UPDATE
    check_dump_scrubs $primary "2 days" || return 1

    # Change pool osd_scrub_min_interval to 3 days
    ceph osd pool set $poolname scrub_min_interval $(expr $day \* 3)
    sleep $WAIT_FOR_UPDATE
    check_dump_scrubs $primary "3 days" || return 1

    # Change pool osd_scrub_max_interval to 3 weeks
    ceph osd pool set $poolname scrub_max_interval $(expr $week \* 3)
    sleep $WAIT_FOR_UPDATE
    check_dump_scrubs $primary "3 days" || return 1
    dump_scrub_metrics $dir $poolname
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
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        run_crimson_osd $dir $osd --osd_objectstore=seastore \
            --osd_pool_default_pg_autoscale_mode=off \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_op_queue=wpq \
            --osd_scrub_retry_after_noscrub=1 \
            --osd_scrub_retry_pg_state=2 \
            --osd_scrub_retry_delay=2 \
            --osd_scrub_sleep=0.2 || return 1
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

    # Trigger scrub using schedule command (test-only command that creates periodic scrub)
    # This is needed to test abort functionality since operator-requested scrubs ignore noscrub flags
    if [ "$type" = "scrub" ]; then
        ceph pg $pgid schedule-scrub || return 1
    else
        ceph pg $pgid schedule-deep-scrub || return 1
    fi

    # Wait for scrubbing to start
    # Query the OSD directly via admin socket instead of monitor
    # to avoid stat propagation delays
    set -o pipefail
    found="no"
    for i in $(seq 0 200)
    do
      # Query the primary OSD directly for PG state
      if ceph tell osd.$primary pg $pgid query | jq -r '.state' | grep -q "scrubbing"
      then
        found="yes"
        break
      fi
      sleep 0.1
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

    # Crimson now supports automatic retry of blocked scrubs (like classic OSD)
    # The scrub will automatically retry after osd_scrub_retry_after_noscrub seconds
    # No need to manually trigger a new scrub

    TIMEOUT=$(($objects / 2))
    wait_for_scrub $pgid "$last_scrub" || return 1
    dump_scrub_metrics $dir $poolname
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
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local scrub_begin_hour=$(date -d '2 hour ago' +"%H" | sed 's/^0//')
    local scrub_end_hour=$(date -d '1 hour ago' +"%H" | sed 's/^0//')
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd --osd_objectstore=seastore \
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
    # Note: Crimson uses 'ceph pg' command instead of 'ceph tell' for scrub scheduling
    ceph pg $pgid schedule-scrub $(( 24 * 60 * 60 )) || return 1

    # Scrub should not run
    for ((i=0; i < 30; i++)); do
        if test "$(get_last_scrub_stamp $pgid)" '>' "$last_scrub" ; then
            return 1
        fi
        sleep 1
    done
    dump_scrub_metrics $dir $poolname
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
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd --osd_objectstore=seastore || return 1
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
    dump_scrub_metrics $dir $poolname

    teardown $dir || return 1
}
# A PG that holds more entries than one object-store listing batch
# (osd_objectstore_ideal_list_max, 64 by default), on BlueStore.
# The scrub must scan every head and every clone. When the store capped the
# listing regardless of the limit it was asked for, each scrub chunk lost the
# entries past the cap: 'objects_scrubbed' came out short and, when the cut
# fell between a clone and its head, the clone was reported as unexpected.
function TEST_scrub_large_pg_bluestore() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=150
    local clones=0

    TESTDATA="testdata.$$"

    setup $dir || return 1
    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd --osd_objectstore=bluestore || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA || return 1
    done

    # clone two out of every three objects, so that the entries of the PG
    # are a mix of lone heads and of clone+head pairs
    rados -p $poolname mksnap snap1 || return 1
    for i in `seq 1 $objects`
    do
        if [ $(expr $i % 3) -ne 0 ]; then
            rados -p $poolname put obj${i} $TESTDATA || return 1
            clones=$(expr $clones + 1)
        fi
    done
    rm -f $TESTDATA
    local expected=$(expr $objects + $clones)

    local pgid="${poolid}.0"
    pg_scrub $pgid || return 1
    local scrubbed=$(ceph pg $pgid query | jq '.info.stats.objects_scrubbed')
    echo "shallow scrub: objects_scrubbed $scrubbed (expected $expected)"
    test "$scrubbed" '=' $expected || return 1
    ceph pg $pgid query | jq -r '.state' | grep -q inconsistent && return 1

    pg_deep_scrub $pgid || return 1
    scrubbed=$(ceph pg $pgid query | jq '.info.stats.objects_scrubbed')
    echo "deep scrub: objects_scrubbed $scrubbed (expected $expected)"
    test "$scrubbed" '=' $expected || return 1
    ceph pg $pgid query | jq -r '.state' | grep -q inconsistent && return 1
    dump_scrub_metrics $dir $poolname

    # the same listing interface serves the clients' object listing: with
    # the listing batch limited by the OSD, the client must still get
    # every object
    ceph tell osd.* config set osd_max_pgls 20 || return 1
    local listed=$(rados -p $poolname ls | sort -u | wc -l)
    echo "rados ls: $listed objects (expected $objects)"
    test "$listed" '=' $objects || return 1

    teardown $dir || return 1
}

# Test that deep scrubs can be scheduled even when noscrub is set
# but nodeep-scrub is not set. This verifies that the scrubber
# correctly distinguishes between regular scrubs and deep scrubs.
# Fixed by PR#43521
function TEST_just_deep_scrubs() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local pg_num=4
    local objects=90

    TESTDATA="testdata.$$"

    # Setup cluster
    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    # Start Crimson OSDs with scrub configuration
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        run_crimson_osd $dir $osd --osd_objectstore=seastore \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_pg_stat_report_interval_max_seconds=1 \
            --osd_pg_stat_report_interval_max_epochs=1 \
            --osd_stats_update_period_not_scrubbing=3 \
            --osd_stats_update_period_scrubbing=1 \
            --osd_scrub_retry_after_noscrub=2 \
            --osd_scrub_retry_pg_state=5 \
            --osd_scrub_retry_delay=3 || return 1
    done

    # Create pool and populate with objects
    create_pool $poolname $pg_num $pg_num || return 1
    wait_for_clean || return 1

    local poolid=$(ceph osd dump | awk '/^pool.*'$poolname'/ { gsub(/'"'"'/," ",$3); print $2}')
    echo "Pool: $poolname : $poolid"

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA
    done
    rm -f $TESTDATA

    # Set both 'no scrub' & 'no deep-scrub', then request a deep-scrub.
    # We do not expect to see the scrub scheduled.
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1
    sleep 6 # the 'noscrub' command takes a long time to reach the OSDs

    local now_is=`date -I"ns"`
    declare -A sched_data
    local pgid="${poolid}.2"

    # Turn on the publishing of test data in the 'scrubber' section of 'pg query' output
    set_query_debug $pgid

    extract_published_sch $pgid $now_is $now_is sched_data
    local saved_last_stamp=${sched_data['query_last_stamp']}
    local dbg_counter_at_start=${sched_data['query_scrub_seq']}
    echo "test counter @ start: $dbg_counter_at_start"

    # Schedule a deep scrub using the pg command format for Crimson
    ceph pg $pgid schedule-deep-scrub

    sleep 5 # 5s is the 'pg dump' interval

    ceph pg dump pgs --format=json-pretty | jq -r '.pg_stats[] | "\(.pgid) \(.stat_sum.num_objects)"'
    echo "Objects # in pg $pgid: " $(ceph pg $pgid query --format=json-pretty | jq -r '.info.stats.stat_sum.num_objects')

    declare -A sc_data_2
    extract_published_sch $pgid $now_is $now_is sc_data_2
    echo "test counter @ should show no change: " ${sc_data_2['query_scrub_seq']}
    (( ${sc_data_2['dmp_last_duration']} == 0)) || return 1
    (( ${sc_data_2['query_scrub_seq']} == $dbg_counter_at_start)) || return 1

    # Unset the 'no deep-scrub'. Deep scrubbing should start now.
    ceph osd unset nodeep-scrub || return 1
    sleep 8

    declare -A expct_qry_duration=( ['query_last_duration']="0" ['query_last_duration_neg']="not0" )
    sc_data_2=()
    extract_published_sch $pgid $now_is $now_is sc_data_2
    echo "test counter @ should be higher than before the unset: " ${sc_data_2['query_scrub_seq']}

    sc_data_2=()
    wait_any_cond $pgid 10 $saved_last_stamp expct_qry_duration "WaitingAfterScrub " sc_data_2 || return 1

    dump_scrub_metrics $dir $poolname
}

function TEST_dump_scrub_schedule() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=90

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    # Crimson-specific OSD arguments
    # Include scrub time settings directly in OSD args to avoid config change before ShardServices init
    local ceph_osd_args="--osd_objectstore=seastore \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_op_queue=wpq \
            --osd_stats_update_period_not_scrubbing=1 \
            --osd_stats_update_period_scrubbing=1 \
            --osd_scrub_retry_after_noscrub=1 \
            --osd_scrub_retry_pg_state=2 \
            --osd_scrub_retry_delay=2 \
            --osd_scrub_sleep=2.0 \
            --osd_scrub_begin_hour=0 \
            --osd_scrub_end_hour=23"

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd $ceph_osd_args || return 1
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

    # before the scrubbing starts

    # last scrub duration should be 0. The scheduling data should show
    # a time in the future:
    # e.g. 'periodic scrub scheduled @ 2021-10-12T20:32:43.645168+0000'

    declare -A expct_starting=( ['query_active']="false" ['query_is_future']="true" ['query_schedule']="scrub scheduled" )
    declare -A sched_data
    extract_published_sch $pgid $now_is "2019-10-12T20:32:43.645168+0000" sched_data
    schedule_against_expected sched_data expct_starting "initial"
    (( ${sched_data['dmp_last_duration']} == 0)) || return 1
    echo "last-scrub  --- " ${sched_data['query_last_scrub']}

    #
    # step 1: scrub once (mainly to ensure there is no urgency to scrub)
    #

    saved_last_stamp=${sched_data['query_last_stamp']}
    ceph config set osd osd_scrub_sleep "0"
    ceph pg deep-scrub $pgid

    # wait for the 'last duration' entries to change. Note that the 'dump' one will need
    # up to 5 seconds to sync

    sleep 5
    sched_data=()
    declare -A expct_qry_duration=( ['query_last_duration']="0" ['query_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_qry_duration "WaitingAfterScrub " sched_data || return 1
    # verify that 'pg dump' also shows the change in last_scrub_duration
    sched_data=()
    declare -A expct_dmp_duration=( ['dmp_last_duration']="0" ['dmp_last_duration_neg']="not0" )
    wait_any_cond $pgid 10 $saved_last_stamp expct_dmp_duration "WaitingAfterScrub_dmp " sched_data || return 1

    #
    # step 2: set noscrub and request a "periodic scrub". Watch for the change in the 'is the scrub
    #         scheduled for the future' value
    #

    ceph osd set noscrub || return 1
    sleep 2
    ceph config set osd osd_shallow_scrub_chunk_max "3" || return 1
    ceph config set osd osd_scrub_sleep "2.0" || return 1
    sleep 8
    saved_last_stamp=${sched_data['query_last_stamp']}

    # note: 'ceph pg scrub' must not be used here. An operator-requested scrub
    # ignores the 'noscrub' flag: it starts immediately, and might be over
    # before step 3 looks for it.
    ceph pg $pgid schedule-scrub || return 1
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
    # step 3: allow scrubs. Watch for the conditions during the scrubbing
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
    dump_scrub_metrics $dir $poolname
}


# Crimson-specific version of standard_scrub_wpq_cluster
# Creates a cluster with Crimson OSDs for scrub testing
function crimson_standard_scrub_wpq_cluster() {
    local dir=$1
    local -n conf=$2
    local osd_sleep=$3

    local OSDS=${conf['osds_num']}
    local pg_num=${conf['pgs_in_pool']}
    local poolname=${conf['pool_name']}
    local pool_default_size=${conf['pool_size']:-3}
    local extra_pars=${conf['extras']:-""}

    run_mon $dir a --osd_pool_default_size=$pool_default_size || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    local ceph_osd_args="--osd_objectstore=seastore \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_pool_default_pg_autoscale_mode=off \
            --osd_pg_stat_report_interval_max_seconds=1 \
            --osd_pg_stat_report_interval_max_epochs=1 \
            --osd_stats_update_period_not_scrubbing=3 \
            --osd_stats_update_period_scrubbing=1 \
            --osd_scrub_retry_after_noscrub=5 \
            --osd_scrub_retry_pg_state=5 \
            --osd_scrub_retry_delay=3 \
            --osd_pool_default_size=$pool_default_size \
            --osd_op_queue=wpq \
            --osd_scrub_sleep=$osd_sleep \
            --osd_scrub_begin_hour=0 \
            --osd_scrub_end_hour=0 \
            $extra_pars"

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
      run_crimson_osd $dir $osd $ceph_osd_args || return 1
    done

    if [[ "$poolname" != "nopool" ]]; then
        create_pool $poolname $pg_num $pg_num --autoscale_mode=off || return 1
        wait_for_clean || return 1
    fi

    # update the in/out 'args' with the ID of the new pool
    sleep 1
    if [[ "$poolname" != "nopool" ]]; then
        name_n_id=`ceph osd dump | awk '/^pool.*'$poolname'/ { gsub(/'"'"'/," ",$3); print $3," ", $2}'`
        echo "crimson_standard_scrub_wpq_cluster: test pool is $name_n_id"
        conf['pool_id']="${name_n_id##* }"
    fi
    conf['osd_args']=$ceph_osd_args
}

function wait_initial_scrubs() {
    local -n pg_to_prim_dict=$1
    local extr_dbg=1 # note: 3 and above leave some temp files around

    # set a long schedule for the periodic scrubs. Wait for the
    # initial 'no previous scrub is known' scrubs to finish for all PGs.
    ceph config set osd osd_scrub_min_interval 7200
    ceph config set osd osd_deep_scrub_interval 14400
    ceph config set osd osd_max_scrubs 32
    ceph config set osd osd_scrub_sleep 0
    ceph config set osd osd_shallow_scrub_chunk_max 10
    ceph config set osd osd_scrub_chunk_max 10

    for pg in "${!pg_to_prim_dict[@]}"; do
      (( extr_dbg >= 1 )) && echo "Scheduling initial scrub for $pg"
      ceph pg $pg scrub || return 1
    done

    # Give scrubs time to start and complete - Crimson scrubs may be slower
    sleep 5

    # For Crimson, use multiple methods to verify scrub completion
    # Method 1: Check successful_cnt from scrub metrics (most reliable)
    # Method 2: Check scrub_duration from PG stats (fallback)
    tout=120
    while [ $tout -gt 0 ] ; do
      sleep 1
      not_done=0
      for pg in "${!pg_to_prim_dict[@]}"; do
        local osd_id=${pg_to_prim_dict[$pg]}

        # Check if PG is currently scrubbing
        local state=$(ceph pg $pg query 2>/dev/null | \
          jq -r '.state // empty' 2>/dev/null || echo "")

        if echo "$state" | grep -q "scrubbing"; then
          (( not_done++ ))
          (( extr_dbg >= 1 )) && echo "PG $pg: state=$state (still scrubbing)"
          continue
        fi

        # Method 1: Try to get successful_cnt from scrub metrics
        local successful_cnt=$(ceph pg $pg scrub_metrics 2>/dev/null | \
          jq -r '.scrubber.scrub_metrics.session_metrics.successful_cnt // 0' 2>/dev/null || echo "0")

        if [ "$successful_cnt" != "0" ] && [ -n "$successful_cnt" ]; then
          (( extr_dbg >= 1 )) && echo "PG $pg: successful_cnt=$successful_cnt (done via metrics)"
          continue
        fi

        # Method 2: Fallback to checking scrub_duration from PG stats
        local duration_ms=$(ceph tell osd.$osd_id pg $pg query 2>/dev/null | \
          jq -r '.info.stats.scrub_duration // 0' 2>/dev/null || echo "0")

        if [ "$duration_ms" != "0" ] && [ "$duration_ms" != "0.0" ] && [ -n "$duration_ms" ]; then
          (( extr_dbg >= 1 )) && echo "PG $pg: scrub_duration=$duration_ms ms (done via stats)"
          continue
        fi

        # Neither method confirmed completion
        (( not_done++ ))
        (( extr_dbg >= 1 )) && echo "PG $pg: successful_cnt=$successful_cnt, scrub_duration=$duration_ms ms (not completed)"
      done

      if [ "$not_done" -eq 0 ]; then
        echo "All PGs have completed initial scrubs"
        break
      fi
      echo "Still waiting for $not_done PGs to finish initial scrubs (timeout $tout)"
      tout=$((tout - 1))
    done

    if [ $tout -eq 0 ]; then
      echo "Timeout waiting for scrubs to complete"
      # Show final status
      for pg in "${!pg_to_prim_dict[@]}"; do
        local osd_id=${pg_to_prim_dict[$pg]}
        local state=$(ceph pg $pg query 2>/dev/null | \
          jq -r '.state // empty' 2>/dev/null || echo "")
        local successful_cnt=$(ceph pg $pg scrub_metrics 2>/dev/null | \
          jq -r '.scrubber.scrub_metrics.session_metrics.successful_cnt // 0' 2>/dev/null || echo "0")
        local duration_ms=$(ceph tell osd.$osd_id pg $pg query 2>/dev/null | \
          jq -r '.info.stats.scrub_duration // 0' 2>/dev/null || echo "0")
        echo "Final: PG $pg: state=$state, successful_cnt=$successful_cnt, scrub_duration=$duration_ms ms"
      done
      return 1
    fi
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

    crimson_standard_scrub_wpq_cluster "$dir" cluster_conf 2 || return 1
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
    ceph config set osd osd_max_scrubs 1
    ceph config set osd osd_stats_update_period_not_scrubbing 1
    # configure for slow scrubs
    ceph config set osd osd_scrub_sleep 3
    ceph config set osd osd_shallow_scrub_chunk_max 2
    ceph config set osd osd_scrub_chunk_max 2

    # Use admin-daemon for dump_scrub_reservations (not available via ceph tell for Crimson)
    if (( extr_dbg >= 2 )); then
        for osd_id in $(seq 0 $((${cluster_conf['osds_num']} - 1))); do
            echo "=== OSD.$osd_id scrub reservations ==="
            CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${osd_id}) dump_scrub_reservations --format=json-pretty
        done
    fi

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
    ceph config set osd.${pg_pr[$pg1]} osd_max_scrubs 2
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
    ceph pg $pg1 schedule-deep-scrub || return 1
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

    # Use admin-daemon for dump_scrub_reservations (not available via ceph tell for Crimson)
    if (( extr_dbg >= 1 )); then
        for osd_id in $(seq 0 $((${cluster_conf['osds_num']} - 1))); do
            echo "=== OSD.$osd_id scrub reservations ==="
            CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.${osd_id}) dump_scrub_reservations --format=json-pretty
        done
    fi

    # now - the 2'nd scrub - which should be blocked on reserving
    set_query_debug "$pg2"
    ceph pg "$pg2" schedule-deep-scrub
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
    ceph pg "$pg2" scrub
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

# Fetch one of the scrub session counters published in the 'scrubber'
# section of the 'pg query' output
function scrub_session_metric() {
    local pgid=$1
    local name=$2
    ceph pg $pgid query -f json 2>/dev/null | \
        jq -r ".scrubber.scrub_metrics.session_metrics.$name // 0"
}

# Keep overwriting the test objects, until the 'stop' file is created.
# The data written alternates between two payloads ($datafile and
# $datafile.alt): two copies of an object that are one write apart differ
# in their contents, not only in their versions.
# Fails if any of the writes failed.
function overwrite_objects_until_stopped() {
    local poolname=$1
    local objects=$2
    local datafile=$3
    local stopfile=$4
    local round=0

    while [ ! -e $stopfile ]; do
        local data=$datafile
        (( round % 2 == 0 )) && data=${datafile}.alt
        for i in $(seq 1 $objects); do
            [ -e $stopfile ] && break
            rados -p $poolname put obj${i} $data || return 1
        done
        round=$((round + 1))
    done
    return 0
}

# Deep-scrub the PG while its objects are being overwritten.
# Fails if the scrub did not complete, if a write failed, or if the scrub
# reported any error.
function deep_scrub_under_writes() {
    local dir=$1
    local poolname=$2
    local pgid=$3
    local objects=$4
    local datafile=$5
    local stopfile=$dir/stop_writes

    rm -f $stopfile
    overwrite_objects_until_stopped $poolname $objects $datafile $stopfile &
    local writer=$!

    pg_deep_scrub $pgid
    local scrub_rc=$?

    touch $stopfile
    if ! wait $writer ; then
        echo "A client write failed during the scrub"
        return 1
    fi
    if [ $scrub_rc -ne 0 ]; then
        echo "The deep scrub of $pgid did not complete"
        return 1
    fi

    # a write preempting (or blocked by) the scrub must never cause the
    # scrub to compare object copies of different versions
    rados list-inconsistent-obj $pgid > $dir/json || return 1
    test "$(jq '.inconsistents | length' $dir/json)" = "0" || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_scrub_errors')" = "0" || return 1
    return 0
}

# Client writes should preempt the chunk being scrubbed - but only up to
# osd_scrub_max_preemptions times per chunk. Once that 'budget' is exhausted
# (here: set to 0), writes are blocked until the chunk is done.
function TEST_scrub_preemption() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=60

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        # osd_debug_deep_scrub_sleep slows down the deep scrub (a delay is
        # injected before each of its reads), making sure the writes
        # performed below hit the chunk being scrubbed.
        run_crimson_osd $dir $osd --osd_objectstore=seastore \
            --osd_pool_default_pg_autoscale_mode=off \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_debug_deep_scrub_sleep=0.05 || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    dd if=/dev/urandom of=$TESTDATA.alt bs=1032 count=1
    for i in `seq 1 $objects`
    do
        rados -p $poolname put obj${i} $TESTDATA || return 1
    done

    local primary=$(get_primary $poolname obj1)
    local pgid="${poolid}.0"

    # Part 1: with the default configuration, writes preempt the scrub

    local preempted_before=$(scrub_session_metric $pgid preempted_cnt)
    local intersects_before=$(scrub_session_metric $pgid write_intersects)

    deep_scrub_under_writes $dir $poolname $pgid $objects $TESTDATA || return 1

    local preempted_after=$(scrub_session_metric $pgid preempted_cnt)
    local intersects_after=$(scrub_session_metric $pgid write_intersects)
    echo "Preemptions allowed: preempted_cnt $preempted_before -> $preempted_after," \
         "write_intersects $intersects_before -> $intersects_after"
    (( preempted_after > preempted_before )) || return 1
    (( intersects_after > intersects_before )) || return 1
    if ! grep -q "write_blocked_by_scrub.* preempted" $dir/osd.${primary}.log
    then
        echo "No preemption seen in the log of osd.$primary"
        return 1
    fi

    # Part 2: no preemptions allowed. Writes must wait for the chunk

    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        ceph tell osd.$osd config set osd_scrub_max_preemptions 0 || return 1
    done

    preempted_before=$(scrub_session_metric $pgid preempted_cnt)
    local blocked_before=$(scrub_session_metric $pgid write_blocked)

    deep_scrub_under_writes $dir $poolname $pgid $objects $TESTDATA || return 1

    preempted_after=$(scrub_session_metric $pgid preempted_cnt)
    local blocked_after=$(scrub_session_metric $pgid write_blocked)
    echo "No preemptions allowed: preempted_cnt $preempted_before -> $preempted_after," \
         "write_blocked $blocked_before -> $blocked_after"
    (( preempted_after == preempted_before )) || return 1
    (( blocked_after > blocked_before )) || return 1

    rm -f $TESTDATA $TESTDATA.alt
    dump_scrub_metrics $dir $poolname
}

# The state of the PG, as known to its primary (i.e. not delayed by the
# reporting to the mgr)
function pg_state_at_primary() {
    local pgid=$1
    local primary=$2
    ceph tell osd.$primary pg $pgid query 2>/dev/null | jq -r '.state'
}

# Create a clone of each of the test objects, held by snapshot 'snap'
function create_clones() {
    local poolname=$1
    local objects=$2
    local datafile=$3
    local snap=$4

    rados -p $poolname mksnap $snap || return 1
    for i in $(seq 1 $objects); do
        rados -p $poolname put obj${i} $datafile || return 1
    done
}

# Remove a snapshot while the PG is being deep-scrubbed. Verify that the
# trimming is deferred, that the PG is never both scrubbing and trimming,
# and that the trimming is resumed once the scrub is over.
# how: 'complete' - let the scrub run to its end
#      'abort'    - abort the scrub, by setting 'nodeep-scrub'
function rmsnap_during_deep_scrub() {
    local dir=$1
    local poolname=$2
    local pgid=$3
    local primary=$4
    local snap=$5
    local how=$6
    local log=$dir/osd.${primary}.log
    local deferred_msg="scrubbing, deferring snap trim"
    local resumed_msg="scrub ended, retriggering snap trim"
    local state

    local deferred_before=$(grep -c "$deferred_msg" $log)
    local resumed_before=$(grep -c "$resumed_msg" $log)

    if [ "$how" = "abort" ]; then
        # an operator-requested scrub would have ignored 'nodeep-scrub'
        ceph pg $pgid schedule-deep-scrub || return 1
    else
        ceph pg deep-scrub $pgid || return 1
    fi

    local scrubbing="no"
    for i in $(seq 1 300); do
        if [[ "$(pg_state_at_primary $pgid $primary)" == *scrubbing* ]]; then
            scrubbing="yes"
            break
        fi
        sleep 0.1
    done
    if [ $scrubbing = "no" ]; then
        echo "The deep scrub of $pgid never started"
        return 1
    fi

    rados -p $poolname rmsnap $snap || return 1

    for i in $(seq 1 100); do
        (( $(grep -c "$deferred_msg" $log) > deferred_before )) && break
        sleep 0.1
    done
    if (( $(grep -c "$deferred_msg" $log) == deferred_before )); then
        echo "The trimming of $snap was not deferred"
        return 1
    fi

    if [ "$how" = "abort" ]; then
        ceph osd set nodeep-scrub || return 1
    fi

    # wait for all the clones to be trimmed
    local clones=-1
    for i in $(seq 1 300); do
        state=$(pg_state_at_primary $pgid $primary)
        if [[ "$state" == *scrubbing* && "$state" == *snaptrim* ]]; then
            echo "$pgid is both scrubbing and trimming: $state"
            return 1
        fi
        clones=$(ceph tell osd.$primary pg $pgid query | \
            jq '.info.stats.stat_sum.num_object_clones')
        [ "$clones" = "0" ] && break
        sleep 0.2
    done
    if [ "$clones" != "0" ]; then
        echo "$snap was not trimmed after the scrub: $clones clones left. State: $state"
        return 1
    fi
    if (( $(grep -c "$resumed_msg" $log) == resumed_before )); then
        echo "The trimming of $snap was not resumed by the end of the scrub"
        return 1
    fi
    if [ "$how" = "abort" ] && ! grep -q "nodeep_scrub set, aborting" $log; then
        echo "The scrub was not aborted"
        return 1
    fi
    return 0
}

# Snap trimming must wait for an ongoing scrub of the PG, and must be
# resumed when that scrub ends - whether completed or aborted.
# See https://tracker.ceph.com/issues/76428
function TEST_snaptrim_deferred_by_scrub() {
    local dir=$1
    local poolname=test
    local OSDS=3
    local objects=40

    TESTDATA="testdata.$$"

    run_mon $dir a --osd_pool_default_size=$OSDS || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in $(seq 0 $(expr $OSDS - 1))
    do
        # osd_debug_deep_scrub_sleep slows down the deep scrub, making sure
        # the snapshots are removed while the PG is being scrubbed.
        run_crimson_osd $dir $osd --osd_objectstore=seastore \
            --osd_pool_default_pg_autoscale_mode=off \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd_scrub_interval_randomize_ratio=0 \
            --osd_scrub_backoff_ratio=0.0 \
            --osd_debug_deep_scrub_sleep=0.05 || return 1
    done

    # Create a pool with a single pg
    create_pool $poolname 1 1
    wait_for_clean || return 1
    local poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')
    local pgid="${poolid}.0"

    dd if=/dev/urandom of=$TESTDATA bs=1032 count=1
    for i in $(seq 1 $objects); do
        rados -p $poolname put obj${i} $TESTDATA || return 1
    done
    local primary=$(get_primary $poolname obj1)

    create_clones $poolname $objects $TESTDATA snap1 || return 1
    rmsnap_during_deep_scrub $dir $poolname $pgid $primary snap1 complete || return 1

    create_clones $poolname $objects $TESTDATA snap2 || return 1
    rmsnap_during_deep_scrub $dir $poolname $pgid $primary snap2 abort || return 1

    rm -f $TESTDATA
}

# Note: Some tests from the original osd-scrub-test.sh may not be fully compatible
# with Crimson yet. Tests that rely on features not yet implemented in Crimson
# have been omitted or will need adaptation.

main osd-scrub-test-crimson "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh osd-scrub-test-crimson.sh"
# End: