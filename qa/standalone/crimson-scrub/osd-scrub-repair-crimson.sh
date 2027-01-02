#!/usr/bin/env bash
#
# Copyright (C) 2014 Red Hat <contact@redhat.com>
# Copyright (C) 2024 Red Hat <contact@redhat.com> - Crimson adaptation
#
# Crimson adaptation: Based on osd-scrub-repair.sh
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
set -x
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/scrub/scrub-helpers.sh

if [ `uname` = FreeBSD ]; then
    # erasure coding overwrites are only tested on Bluestore
    # erasure coding on filestore is unsafe
    # http://docs.ceph.com/en/latest/rados/operations/erasure-code/#erasure-coding-with-overwrites
    use_ec_overwrite=false
else
    use_ec_overwrite=true
fi

# Test development and debugging
# Set to "yes" in order to ignore diff errors and save results to update test
getjson="no"

# Filter out mtime and local_mtime dates, version, prior_version and last_reqid (client) from any object_info.
jqfilter='def walk(f):
  . as $in
  | if type == "object" then
      reduce keys[] as $key
        ( {}; . + { ($key):  ($in[$key] | walk(f)) } ) | f
    elif type == "array" then map( walk(f) ) | f
    else f
    end;
walk(if type == "object" then del(.mtime) else . end)
| walk(if type == "object" then del(.local_mtime) else . end)
| walk(if type == "object" then del(.last_reqid) else . end)
| walk(if type == "object" then del(.version) else . end)
| walk(if type == "object" then del(.prior_version) else . end)'

sortkeys='import json; import sys ; JSON=sys.stdin.read() ; ud = json.loads(JSON) ; normalize = lambda value: sorted((normalize(item) for item in value), key=lambda item: json.dumps(item, sort_keys=True)) if isinstance(value, list) else {key: normalize(item) for key, item in value.items()} if isinstance(value, dict) else value ; print(json.dumps(normalize(ud), sort_keys=True, indent=2))'

function run() {
    local dir=$1
    shift

    # Handle --list, --help, --debug, and --noremove before touching the cluster
    local all_funcs
    all_funcs=$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')

    # Parse --debug and --noremove flags (may appear anywhere in the argument list).
    # --debug:    append --debug to CRIMSON_EXTRA_OPTS so only run_crimson_osd
    #             picks it up.  Must NOT go into EXTRA_OPTS because run_mon,
    #             run_mgr, etc. pass EXTRA_OPTS to ceph-mon/ceph-mgr which do
    #             not accept a bare --debug flag (they require --debug-<subsystem>).
    # --noremove: set NOREMOVE=1 so teardown() skips "rm -fr $dir".
    local new_args=()
    for arg in "$@"; do
        case "$arg" in
            --debug)
                CRIMSON_EXTRA_OPTS+=" --debug"
                ;;
            --noremove)
                NOREMOVE=1
                ;;
            *)
                new_args+=("$arg")
                ;;
        esac
    done
    set -- "${new_args[@]}"

    case "${1:-}" in
        --list)
            echo "Available test cases:"
            for f in $all_funcs; do echo "  $f"; done
            return 0
            ;;
        --help|-h)
            echo "Usage: $0 [TEST_name [TEST_name ...]]"
            echo "       $0 --list       list all available test cases"
            echo "       $0 --help       show this help"
            echo "       $0 --debug      enable crimson-osd debug output"
            echo "       $0 --noremove   keep OSD log directory after each test"
            echo ""
            echo "Run a single test:  $0 TEST_corrupt_and_repair_replicated"
            echo "Run all tests:      $0"
            echo "Run with debug:     $0 --debug [TEST_name]"
            echo "Preserve logs:      $0 --noremove [TEST_name]"
            return 0
            ;;
    esac

    export CEPH_MON="127.0.0.1:7147" # git grep '\<7147\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    CEPH_ARGS+="--osd-skip-data-digest=false "
    # Crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    # Critical: Mark pools as crimson-compatible by default
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    # Disable PG autoscale for crimson (not supported yet)
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$all_funcs}

    # Validate any explicitly requested test names
    if [ $# -gt 0 ]; then
        for func in $funcs; do
            if ! declare -f "$func" > /dev/null 2>&1; then
                echo "ERROR: unknown test '$func'"
                echo "Run '$0 --list' to see available tests."
                return 1
            fi
        done
    fi

    local passed=()
    local failed=()
    for func in $funcs ; do
        if ! setup $dir ; then
            echo "SETUP FAILED for $func — skipping"
            failed+=("$func (setup failed)")
            continue
        fi
        if $func $dir ; then
            passed+=("$func")
        else
            echo "FAILED: $func"
            failed+=("$func")
        fi
        teardown $dir || true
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

function add_something() {
    local dir=$1
    local poolname=$2
    local obj=${3:-SOMETHING}
    local scrub=${4:-noscrub}

    if [ "$scrub" = "noscrub" ];
    then
        ceph osd set noscrub || return 1
        ceph osd set nodeep-scrub || return 1
    else
        ceph osd unset noscrub || return 1
        ceph osd unset nodeep-scrub || return 1
    fi

    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    rados --pool $poolname put $obj $dir/ORIGINAL || return 1
}

# Poll until the output of a command matches a regular expression
#
# @param regex an extended regular expression
# @param the command to run, and its arguments
# @return 0 on a match, 1 if there is none within $TIMEOUT seconds
#
function wait_for_output() {
    local regex=$1
    shift
    local -i deadline=$((SECONDS + TIMEOUT))
    local out

    while true ; do
        out=$("$@")
        if [[ "$out" =~ $regex ]] ; then
            return 0
        fi
        if (( SECONDS >= deadline )) ; then
            echo "Timeout waiting for '$*' to match '$regex'. Last output: '$out'"
            return 1
        fi
        sleep 0.5
    done
}

# Query the PG directly (i.e. not via the mgr)
#
# @param pgid
# @param jq_filter the part of the query output to print
#
function query_pg() {
    ceph pg $1 query -f json 2>/dev/null | jq -r "$2"
}

# Wait for a specific number of repaired objects to be reported by the PG
function wait_for_objects_repaired() {
    local pgid=$1
    local count=$2
    wait_for_output "^${count}$" query_pg $pgid '.info.stats.stat_sum.num_objects_repaired'
}

# The number of objects known to be inconsistent
# (no output if the list is not available)
function count_inconsistent() {
    rados list-inconsistent-obj $1 2>/dev/null | jq '.inconsistents | length'
}

# Note the order: see wait_for_repair_confirmed()
function get_repair_status() {
    local pgid=$1
    local errors_n_state=$(query_pg $pgid '"\(.info.stats.stat_sum.num_scrub_errors) \(.state)"')
    echo "$errors_n_state $(count_inconsistent $pgid)"
}

# To be called after a scrub that has found errors, and that was to be followed
# by a repair: wait for the repair to be completed, and to be confirmed by
# another scrub (initiated by the OSD).
#
# The errors count is zeroed by the repairing scrub, but that scrub still lists
# the objects as inconsistent. The list is only cleared by the next scrub. Thus -
# a PG that is clean and has no errors, and which *then* has an empty list, has
# at least started that next scrub.
function wait_for_repair_confirmed() {
    local pgid=$1
    wait_for_output "^0 active[+]clean([+][a-z+]+)? 0$" get_repair_status $pgid || return 1
    wait_for_output "^0 active[+]clean([+]wait)? 0$" get_repair_status $pgid
}

# objectstore_tool() restarts the OSD, and waits for the cluster to be clean, for
# each command. When there are multiple commands for the same OSD - use:
#
#    stop_osd_for_tool $dir $id || return 1
#    _objectstore_tool_nodown $dir $id ... || return 1
#    _objectstore_tool_nodown $dir $id ... || return 1
#    restart_osd_after_tool $dir $id || return 1
#
# Note: the restarted OSD loses the configuration changes made via its
# admin socket.
function stop_osd_for_tool() {
    local dir=$1
    local id=$2
    # Crimson OSDs need KILL signal instead of TERM
    kill_daemons $dir KILL osd.$id >&2 < /dev/null
}

function get_osd_up_from() {
    ceph osd dump --format=json 2>/dev/null | jq ".osds[] | select(.osd == $1) | .up_from"
}

function restart_osd_after_tool() {
    local dir=$1
    local id=$2
    local prev_up_from=$(get_osd_up_from $id)

    activate_osd $dir $id ${CRIMSON_OSD_ARGS[$id]} $CRIMSON_EXTRA_OPTS >&2 || return 1

    # The monitor might still consider the previous incarnation of the OSD to
    # be 'up'. Wait for the new one.
    local -i deadline=$((SECONDS + TIMEOUT))
    until test "$(get_osd_up_from $id)" -gt "$prev_up_from" ; do
        (( SECONDS < deadline )) || return 1
        sleep 0.5
    done
    wait_for_clean >&2
}

#
# Corrupt one copy of a replicated pool
#
function TEST_corrupt_and_repair_replicated() {
    local dir=$1
    local poolname=rbd

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    run_crimson_osd $dir 0 --osd_objectstore=seastore || return 1
    run_crimson_osd $dir 1 --osd_objectstore=seastore || return 1
    create_rbd_pool || return 1
    wait_for_clean || return 1

    add_something $dir $poolname || return 1
    corrupt_and_repair_one $dir $poolname $(get_not_primary $poolname SOMETHING) || return 1
    # Reproduces http://tracker.ceph.com/issues/8914
    corrupt_and_repair_one $dir $poolname $(get_primary $poolname SOMETHING) || return 1
}

#
# Allow operator-initiated scrubs to be scheduled even when some recovering is still
# undergoing on the same OSD
#
function TEST_allow_oper_initiated_scrub_during_recovery() {
    local dir=$1
    local poolname=rbd

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1

    local ceph_osd_args="--osd_objectstore=seastore \
        --osd_scrub_during_recovery=false \
        --osd_debug_pretend_recovery_active=true"

    run_crimson_osd $dir 0 $ceph_osd_args || return 1
    run_crimson_osd $dir 1 $ceph_osd_args || return 1

    create_rbd_pool || return 1
    wait_for_clean || return 1

    add_something $dir $poolname || return 1
    oper_scrub_and_schedule $dir $poolname $(get_not_primary $poolname SOMETHING) || return 1
}

#
# Allow repair to be scheduled when some recovering is still undergoing on the same OSD
#
function TEST_allow_repair_during_recovery() {
    local dir=$1
    local poolname=rbd

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    run_crimson_osd $dir 0 --osd_objectstore=seastore \
                   --osd_scrub_during_recovery=false \
                   --osd_debug_pretend_recovery_active=true || return 1
    run_crimson_osd $dir 1 --osd_objectstore=seastore \
                   --osd_scrub_during_recovery=false \
                   --osd_debug_pretend_recovery_active=true || return 1
    create_rbd_pool || return 1
    wait_for_clean || return 1

    add_something $dir $poolname || return 1
    corrupt_and_repair_one $dir $poolname $(get_not_primary $poolname SOMETHING) || return 1
}

#
# Skip non-repair scrub correctly during recovery
#
# Note: forgoing the automatic creation of a pool in standard_scrub_cluster as
#       the test requires a specific RBD pool.
function TEST_skip_non_repair_during_recovery() {
    local dir=$1
    local -A cluster_conf=(
        ['osds_num']="2"
        ['pgs_in_pool']="4"
        ['pool_name']="nopool"
        ['pool_default_size']="2"
        ['extras']="--osd_scrub_during_recovery=false --osd_debug_pretend_recovery_active=true"
    )

    crimson_standard_scrub_cluster $dir cluster_conf
    local poolname=rbd
    create_rbd_pool || return 1
    wait_for_clean || return 1

    add_something $dir $poolname || return 1
    scrub_and_not_schedule $dir $poolname $(get_not_primary $poolname SOMETHING) || return 1
}


function oper_scrub_and_schedule() {
    local dir=$1
    local poolname=$2
    local osd=$3

    #
    # 1) start an operator-initiated scrub
    #
    local pg=$(get_pg $poolname SOMETHING)
    local last_scrub=$(get_last_scrub_stamp $pg)
    ceph pg $pg scrub

    #
    # 2) Assure the scrub was executed
    #
    wait_for_scrub $pg "$last_scrub" || return 1

    #
    # 3) Access to the file must OK
    #
    rados --pool $poolname get SOMETHING $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    stop_osd_for_tool $dir $osd || return 1
    _objectstore_tool_nodown $dir $osd SOMETHING list-attrs || return 1
}

function scrub_and_not_schedule() {
    local dir=$1
    local poolname=$2
    local osd=$3

    #
    # 1) start a non-repair scrub
    #
    local pg=$(get_pg $poolname SOMETHING)
    local last_scrub=$(get_last_scrub_stamp $pg)
    ceph pg $pg schedule-scrub

    #
    # 2) Assure the scrub is not scheduled
    #
    sleep 3
    for ((i=0; i < 3; i++)); do
        if test "$(get_last_scrub_stamp $pg)" '>' "$last_scrub" ; then
            return 1
        fi
        sleep 1
    done

    #
    # 3) Access to the file must OK
    #
    rados --pool $poolname get SOMETHING $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    stop_osd_for_tool $dir $osd || return 1
    _objectstore_tool_nodown $dir $osd SOMETHING list-attrs || return 1
}

function corrupt_and_repair_two() {
    local dir=$1
    local poolname=$2
    local first=$3
    local second=$4

    #
    # 1) remove the corresponding file from the OSDs
    #
    pids=""
    run_in_background pids objectstore_tool $dir $first SOMETHING remove
    run_in_background pids objectstore_tool $dir $second SOMETHING remove
    wait_background pids
    return_code=$?
    if [ $return_code -ne 0 ]; then return $return_code; fi

    #
    # 2) repair the PG
    #
    local pg=$(get_pg $poolname SOMETHING)
    repair $pg
    #
    # 3) The files must be back
    #
    pids=""
    run_in_background pids objectstore_tool $dir $first SOMETHING list-attrs
    run_in_background pids objectstore_tool $dir $second SOMETHING list-attrs
    wait_background pids
    return_code=$?
    if [ $return_code -ne 0 ]; then return $return_code; fi

    rados --pool $poolname get SOMETHING $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
}

#
# 1) add an object
# 2) remove the corresponding object from a designated OSD
# 3) repair the PG
# 4) check that the object has been restored in the designated OSD
#
function corrupt_and_repair_one() {
    local dir=$1
    local poolname=$2
    local osd=$3

    #
    # 1) remove the corresponding file from the OSD
    #
    objectstore_tool $dir $osd SOMETHING remove || return 1
    #
    # 2) repair the PG
    #
    local pg=$(get_pg $poolname SOMETHING)
    repair $pg
    #
    # 2.5) wait for recovery to complete (Crimson needs this)
    #
    wait_for_clean || return 1
    #
    # 3) The file must be back
    #
    objectstore_tool $dir $osd SOMETHING list-attrs || return 1
    rados --pool $poolname get SOMETHING $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
}

# initiate a scrub, then check for the (expected) 'scrubbing' and the
# (not expected until an error was identified) 'repair'
# Arguments: osd#, pg, sleep time
function initiate_and_fetch_state() {
    local the_osd="osd.$1"
    local pgid=$2
    local last_scrub=$(get_last_scrub_stamp $pgid)

    set_config "osd" "$1" "osd_scrub_sleep"  "$3"
    set_config "osd" "$1" "osd_scrub_auto_repair" "true"

    flush_pg_stats
    date  --rfc-3339=ns

    # note: must initiate a "regular" (periodic) deep scrub - not an operator-initiated one
    env CEPH_ARGS= ceph --format json daemon $(get_asok_path $the_osd) schedule-deep-scrub "$pgid"

    # wait for 'scrubbing' to appear
    for ((i=0; i < 80; i++)); do

        st=`ceph pg $pgid query --format json | jq '.state' `
        echo $i ") state now: " $st

        case "$st" in
            *scrubbing*repair* ) echo "found scrub+repair"; return 1;; # PR #41258 should have prevented this
            *scrubbing* ) echo "found scrub"; return 0;;
            *inconsistent* ) echo "Got here too late. Scrub has already finished"; return 1;;
            *recovery* ) echo "Got here too late. Scrub has already finished."; return 1;;
            * ) echo $st;;
        esac

        if [ $((i % 10)) == 4 ]; then
            echo "loop --------> " $i
        fi
    sleep 0.3
    done

    echo "Timeout waiting for deep-scrub of " $pgid " on " $the_osd " to start"
    return 1
}

function wait_end_of_scrub() { # osd# pg
    local the_osd="osd.$1"
    local pgid=$2

    for ((i=0; i < 40; i++)); do
        st=`ceph pg $pgid query --format json | jq '.state' `
        echo "wait-scrub-end state now: " $st
        [[ $st =~ (.*scrubbing.*) ]] || break
        if [ $((i % 5)) == 4 ] ; then
            flush_pg_stats
        fi
        sleep 0.3
    done

    if [[ $st =~ (.*scrubbing.*) ]]
    then
        # a timeout
        return 1
    fi
    return 0
}


function TEST_auto_repair_seastore_basic() {
    local dir=$1
    local -A cluster_conf=(
        ['osds_num']="3"
        ['pgs_in_pool']="1"
        ['pool_name']="testpool"
        ['extras']=" --osd_scrub_auto_repair=true"
    )
    crimson_standard_scrub_cluster $dir cluster_conf || return 1
    local poolid=${cluster_conf['pool_id']}
    local poolname=${cluster_conf['pool_name']}

    ceph osd pool set $poolname size 2
    wait_for_clean || return 1

    # Put an object
    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    rados --pool $poolname put SOMETHING $dir/ORIGINAL || return 1

    # Remove the object from one shard physically
    # Restarted osd get $ceph_osd_args passed
    objectstore_tool $dir $(get_not_primary $poolname SOMETHING) SOMETHING remove || return 1
    # Crimson does not support 'ceph tell osd.* config set'
    ceph config set osd osd_scrub_auto_repair true

    local pgid=$(get_pg $poolname SOMETHING)
    local primary=$(get_primary $poolname SOMETHING)
    local last_scrub_stamp="$(get_last_scrub_stamp $pgid)"
    # note: the scrub initiated must be a "regular" (periodic) deep scrub - not an
    # operator-initiated one (as there's no 'auto-repair' for the latter)
    # Crimson does not support 'ceph tell <pgid>'
    ceph pg $pgid schedule-deep-scrub

    # Wait for auto repair
    wait_for_scrub $pgid "$last_scrub_stamp" || return 1
    wait_for_repair_confirmed $pgid || return 1
    wait_for_clean || return 1
    ceph pg dump pgs
    # Verify - the file should be back
    local replica=$(get_not_primary $poolname SOMETHING)
    stop_osd_for_tool $dir $replica || return 1
    _objectstore_tool_nodown $dir $replica SOMETHING list-attrs || return 1
    _objectstore_tool_nodown $dir $replica SOMETHING get-bytes $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    grep scrub_finish $dir/osd.${primary}.log
}

function TEST_auto_repair_seastore_tag() {
    local dir=$1
    local poolname=testpool

    # Launch a cluster with 3 seconds scrub interval
    run_mon $dir a || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    # Set scheduler to "wpq" until there's a reliable way to query scrub states
    # with "--osd-scrub-sleep" set to 0. The "mclock_scheduler" overrides the
    # scrub sleep to 0 and as a result the checks in the test fail.
    local ceph_osd_args="--osd_objectstore=seastore \
            --osd-scrub-auto-repair=true \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd-scrub-interval-randomize-ratio=0 \
            --osd-op-queue=wpq"
    for id in $(seq 0 2) ; do
        run_crimson_osd $dir $id $ceph_osd_args || return 1
    done

    create_pool $poolname 1 1 || return 1
    ceph osd pool set $poolname size 2
    wait_for_clean || return 1

    # Put an object
    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    rados --pool $poolname put SOMETHING $dir/ORIGINAL || return 1

    # Remove the object from one shard physically
    # Restarted osd get $ceph_osd_args passed
    objectstore_tool $dir $(get_not_primary $poolname SOMETHING) SOMETHING remove || return 1

    local pgid=$(get_pg $poolname SOMETHING)
    local primary=$(get_primary $poolname SOMETHING)
    echo "Affected PG " $pgid " w/ primary " $primary
    local last_scrub_stamp="$(get_last_scrub_stamp $pgid)"
    initiate_and_fetch_state $primary $pgid "3.0"
    r=$?
    echo "initiate_and_fetch_state ret: " $r
    set_config "osd"  "$primary"  "osd_scrub_sleep"  "0"
    if [ $r -ne 0 ]; then
        return 1
    fi

    wait_end_of_scrub "$primary" "$pgid" || return 1
    wait_for_repair_confirmed $pgid || return 1
    wait_for_clean || return 1
    ceph pg dump pgs

    # Verify - the file should be back
    local replica=$(get_not_primary $poolname SOMETHING)
    stop_osd_for_tool $dir $replica || return 1
    _objectstore_tool_nodown $dir $replica SOMETHING list-attrs || return 1
    _objectstore_tool_nodown $dir $replica SOMETHING get-bytes $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    grep scrub_finish $dir/osd.${primary}.log
}
# wait for the state of a PG to match a regular expression
function wait_for_state() {
    local pgid=$1
    local expected=$2
    local st

    for ((i=0; i < 120; i++)); do
        st=$(ceph pg $pgid query | jq -r '.state')
        [[ $st =~ $expected ]] && return 0
        sleep 0.5
    done
    echo "PG $pgid: the state is $st. Expected: $expected"
    return 1
}

# The user-visible 'repair' state of a PG:
# - an operator-requested repair is shown as such right from the start;
# - a deep scrub that is allowed to auto-repair is not shown as a repair, unless
#   there is something to repair;
# - in both cases, the state is on until the recovery is done, but no longer. It
#   should not wait for the deep scrub that follows the repair, as that one might
#   be delayed (here - by the hours in which scrubbing is allowed).
#
# Arguments: the test directory, and the type of scrub - 'operator' or 'auto'
function check_repair_state() {
    local dir=$1
    local scrub_type=$2
    local repairing='(^|\+)repair(\+|$)'
    local -A cluster_conf=(
        ['osds_num']="3"
        ['pgs_in_pool']="1"
        ['pool_name']="testpool"
        ['extras']=" --osd_op_queue=wpq"
    )
    crimson_standard_scrub_cluster $dir cluster_conf || return 1
    local poolname=${cluster_conf['pool_name']}

    echo ABCDEF > $dir/ORIGINAL
    rados --pool $poolname put SOMETHING $dir/ORIGINAL || return 1
    objectstore_tool $dir $(get_not_primary $poolname SOMETHING) SOMETHING remove || return 1
    wait_for_clean || return 1
    local pgid=$(get_pg $poolname SOMETHING)
    local primary=$(get_primary $poolname SOMETHING)

    # do not let the recovery start
    ceph config set osd osd_mclock_override_recovery_settings true || return 1
    ceph config set osd osd_max_backfills 0 || return 1

    if [ $scrub_type = auto ]; then
        # fails if 'repair' is seen while scrubbing
        initiate_and_fetch_state $primary $pgid "3.0" || return 1
        set_config "osd" $primary "osd_scrub_sleep" "0"
    else
        ceph pg repair $pgid || return 1
    fi

    # the scrub is done, and there is an object to recover
    wait_for_state $pgid 'recovery_wait' || return 1
    [[ $(ceph pg $pgid query | jq -r '.state') =~ $repairing ]] || return 1

    # delay the deep scrub that follows the repair, then recover
    local hour=$(date +%-H)
    ceph config set osd osd_scrub_begin_hour $(( (hour + 3) % 24 )) || return 1
    ceph config set osd osd_scrub_end_hour $(( (hour + 4) % 24 )) || return 1
    ceph config rm osd osd_max_backfills || return 1
    wait_for_state $pgid '^active\+clean' || return 1
    sleep 2
    local st=$(ceph pg $pgid query | jq -r '.state')
    echo "state after the recovery: $st"
    [[ $st =~ $repairing ]] && return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')" = "1" || return 1

    # allow the deep scrub that verifies the repair
    local last_scrub=$(get_last_scrub_stamp $pgid)
    ceph config rm osd osd_scrub_begin_hour || return 1
    ceph config rm osd osd_scrub_end_hour || return 1
    wait_for_scrub $pgid "$last_scrub" || return 1
    wait_for_state $pgid '^active\+clean$' || return 1
    rados --pool $poolname get SOMETHING $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
}

function TEST_repair_state_operator() {
    check_repair_state $1 operator
}

function TEST_repair_state_auto_repair() {
    check_repair_state $1 auto
}

function TEST_auto_repair_seastore_scrub() {
    local dir=$1
    local poolname=testpool

    # Launch a cluster with 5 seconds scrub interval
    run_mon $dir a || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd_objectstore=seastore \
            --osd-scrub-auto-repair=true \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd-scrub-interval-randomize-ratio=0 \
            --osd-scrub-backoff-ratio=0"
    for id in $(seq 0 2) ; do
        run_crimson_osd $dir $id $ceph_osd_args || return 1
    done

    create_pool $poolname 1 1 || return 1
    ceph osd pool set $poolname size 2
    wait_for_clean || return 1

    # Put an object
    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    rados --pool $poolname put SOMETHING $dir/ORIGINAL || return 1

    # Remove the object from one shard physically
    # Restarted osd get $ceph_osd_args passed
    objectstore_tool $dir $(get_not_primary $poolname SOMETHING) SOMETHING remove || return 1

    local pgid=$(get_pg $poolname SOMETHING)
    local primary=$(get_primary $poolname SOMETHING)
    local last_scrub_stamp="$(get_last_scrub_stamp $pgid)"
    ceph pg $pgid schedule-scrub

    # Wait for scrub -> auto repair
    wait_for_scrub $pgid "$last_scrub_stamp" || return 1
    # Actually this causes 2 scrubs: the repair is performed by the second one
    wait_for_objects_repaired $pgid 1 || return 1
    wait_for_clean || return 1
    ceph pg dump pgs
    # Verify - the file should be back
    rados --pool $poolname get SOMETHING $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    grep scrub_finish $dir/osd.${primary}.log

    # This should have caused 1 object to be repaired
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1

    # The replica should have its copy back
    local replica=$(get_not_primary $poolname SOMETHING)
    stop_osd_for_tool $dir $replica || return 1
    _objectstore_tool_nodown $dir $replica SOMETHING list-attrs || return 1
}
function TEST_auto_repair_seastore_failed() {
    local dir=$1
    local poolname=testpool

    # Launch a cluster with 5 seconds scrub interval
    run_mon $dir a || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd_objectstore=seastore \
            --osd-scrub-auto-repair=true \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd-scrub-interval-randomize-ratio=0 \
            --osd-scrub-begin-hour=0 \
            --osd-scrub-end-hour=0 \
            --osd-scrub-backoff-ratio=0.0"
    for id in $(seq 0 2) ; do
        run_crimson_osd $dir $id $ceph_osd_args || return 1
    done

    create_pool $poolname 1 1 || return 1
    ceph osd pool set $poolname size 2
    wait_for_clean || return 1

    # Put an object
    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    for i in $(seq 1 10)
    do
      rados --pool $poolname put obj$i $dir/ORIGINAL || return 1
    done

    # note: all the objects are in the same (and only) PG
    local pgid=$(get_pg $poolname obj1)
    local primary=$(get_primary $poolname obj1)
    local replica=$(get_not_primary $poolname obj1)

    # Remove the object from one shard physically
    stop_osd_for_tool $dir $replica || return 1
    _objectstore_tool_nodown $dir $replica obj1 remove || return 1
    # obj2 can't be repaired
    _objectstore_tool_nodown $dir $replica obj2 remove || return 1
    restart_osd_after_tool $dir $replica || return 1
    objectstore_tool $dir $primary obj2 rm-attr _ || return 1

    local last_scrub_stamp="$(get_last_scrub_stamp $pgid)"
    ceph pg $pgid schedule-deep-scrub

    # Wait for auto repair
    wait_for_scrub $pgid "$last_scrub_stamp" || return 1
    # The failure is only determined by the scrub that follows the repair
    wait_for_output "[+]failed_repair" query_pg $pgid .state || return 1
    wait_for_clean || return 1
    flush_pg_stats
    grep scrub_finish $dir/osd.${primary}.log
    grep -q "scrub_finish.*still present after re-scrub" $dir/osd.${primary}.log || return 1
    ceph pg dump pgs
    ceph pg dump pgs | grep -q "^${pgid}.*+failed_repair" || return 1

    # Verify - obj1 should be back
    objectstore_tool $dir $replica obj1 list-attrs || return 1
    rados --pool $poolname get obj1 $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    grep scrub_finish $dir/osd.${primary}.log

    # Make it repairable
    objectstore_tool $dir $primary obj2 remove || return 1
    repair $pgid || return 1
    wait_for_output "^active[+]clean([+]wait)?$" query_pg $pgid .state || return 1
    ceph pg dump pgs
    grep scrub_finish $dir/osd.${primary}.log
}

function TEST_auto_repair_seastore_failed_norecov() {
    local dir=$1
    local poolname=testpool

    # Launch a cluster with 5 seconds scrub interval
    run_mon $dir a || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd_objectstore=seastore \
            --osd-scrub-auto-repair=true \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd-scrub-interval-randomize-ratio=0 \
            --osd-scrub-begin-hour=0 \
            --osd-scrub-end-hour=0 \
            --osd-scrub-backoff-ratio=0.0"
    for id in $(seq 0 2) ; do
        run_crimson_osd $dir $id $ceph_osd_args || return 1
    done

    create_pool $poolname 1 1 || return 1
    ceph osd pool set $poolname size 2
    wait_for_clean || return 1

    # Put an object
    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    for i in $(seq 1 10)
    do
      rados --pool $poolname put obj$i $dir/ORIGINAL || return 1
    done

    # note: all the objects are in the same (and only) PG
    local pgid=$(get_pg $poolname obj1)
    local primary=$(get_primary $poolname obj1)
    local replica=$(get_not_primary $poolname obj1)

    # Neither obj1 nor obj2 can be repaired: remove the objects from one
    # shard, and damage the other copy
    stop_osd_for_tool $dir $replica || return 1
    _objectstore_tool_nodown $dir $replica obj1 remove || return 1
    _objectstore_tool_nodown $dir $replica obj2 remove || return 1
    restart_osd_after_tool $dir $replica || return 1

    stop_osd_for_tool $dir $primary || return 1
    _objectstore_tool_nodown $dir $primary obj1 rm-attr _ || return 1
    _objectstore_tool_nodown $dir $primary obj2 rm-attr _ || return 1
    restart_osd_after_tool $dir $primary || return 1
    ceph config set osd osd_scrub_auto_repair true

    local last_scrub_stamp="$(get_last_scrub_stamp $pgid)"
    ceph pg $pgid schedule-deep-scrub

    # Wait for auto repair
    wait_for_scrub $pgid "$last_scrub_stamp" || return 1
    wait_for_output "[+]failed_repair" query_pg $pgid .state || return 1
    wait_for_clean || return 1
    flush_pg_stats
    grep -q "scrub_finish.*present with no repair possible" $dir/osd.${primary}.log || return 1
    ceph pg dump pgs
    ceph pg dump pgs | grep -q "^${pgid}.*+failed_repair" || return 1
}

# The number of repaired shards, as known to the mgr
function total_shards_repaired() {
    ceph pg dump --format=json 2>/dev/null | jq '.pg_map.osd_stats_sum.num_shards_repaired'
}

function TEST_repair_stats() {
    local dir=$1
    local poolname=testpool
    local OSDS=2
    local OBJS=30
    # This need to be an even number
    local REPAIRS=20

    # Launch a cluster with 5 seconds scrub interval
    run_mon $dir a || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd_objectstore=seastore \
            --osd_deep_scrub_randomize_ratio=0 \
            --osd-scrub-interval-randomize-ratio=0"
    for id in $(seq 0 $(expr $OSDS - 1)) ; do
        run_crimson_osd $dir $id $ceph_osd_args || return 1
    done

    create_pool $poolname 1 1 || return 1
    ceph osd pool set $poolname size 2
    wait_for_clean || return 1

    # Put an object
    local payload=ABCDEF
    echo $payload > $dir/ORIGINAL
    for i in $(seq 1 $OBJS)
    do
      rados --pool $poolname put obj$i $dir/ORIGINAL || return 1
    done

    # Remove the object from one shard physically
    # Restarted osd get $ceph_osd_args passed
    local other=$(get_not_primary $poolname obj1)
    local pgid=$(get_pg $poolname obj1)
    local primary=$(get_primary $poolname obj1)

    # Crimson OSDs (Seastar-based) need KILL signal instead of TERM
    kill_daemons $dir KILL osd.$other >&2 < /dev/null || return 1
    kill_daemons $dir KILL osd.$primary >&2 < /dev/null || return 1
    for i in $(seq 1 $REPAIRS)
    do
      # Remove from both osd.0 and osd.1
      OSD=$(expr $i % 2)
      _objectstore_tool_nodown $dir $OSD obj$i remove || return 1
    done
    activate_osd $dir $primary $ceph_osd_args || return 1
    activate_osd $dir $other $ceph_osd_args || return 1
    wait_for_clean || return 1

    repair $pgid || return 1
    wait_for_objects_repaired $pgid $REPAIRS || return 1
    wait_for_clean || return 1
    # the OSDs' statistics are updated periodically
    wait_for_output "^${REPAIRS}$" total_shards_repaired || return 1
    ceph pg dump pgs
    flush_pg_stats

    # This should have caused 1 object to be repaired
    ceph pg $pgid query | jq '.info.stats.stat_sum'
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "$REPAIRS" || return 1

    ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats[] | select(.osd == $primary )"
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats[] | select(.osd == $primary ).num_shards_repaired")
    test "$COUNT" = "$(expr $REPAIRS / 2)" || return 1

    ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats[] | select(.osd == $other )"
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats[] | select(.osd == $other ).num_shards_repaired")
    test "$COUNT" = "$(expr $REPAIRS / 2)" || return 1

    ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum"
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum.num_shards_repaired")
    test "$COUNT" = "$REPAIRS" || return 1
}

# Damage the copies of ROBJ1 to ROBJ18, for TEST_corrupt_scrub_replicated() and
# TEST_dual_store_replicated_cluster(). The pool has a single PG, and two copies
# (on osd.0 and osd.1) of each object.
#
# For most objects only one copy is damaged: that of osd.1 for the odd-numbered
# objects, or that of osd.0 for the even-numbered ones.
#
# Not handled here:
# - ROBJ10 must be handled after digests are re-computed by a deep scrub
# - ROBJ11 must be handled with config change before deep scrub
# - ROBJ12 must be handled with config change before scrubs
# - ROBJ13 must be handled before scrubs
# - ROBJ19: the tests set osd-max-object-size to less than its size
#
# On return: $dir holds robj9-oi, new.ROBJ17 and new.ROBJ18
#
function corrupt_replicated_objects() {
    local dir=$1
    local poolname=$2
    local tool

    # To have an old object info for ROBJ9: save it before modifying the object
    objectstore_tool $dir 1 ROBJ9 get-attr _ > $dir/robj9-oi || return 1

    # The modifications made by clients. Note that the tests expect specific
    # user versions, i.e. the order matters
    rados --pool $poolname setxattr ROBJ8 key1-ROBJ8 val1-ROBJ8 || return 1
    rados --pool $poolname setxattr ROBJ8 key2-ROBJ8 val2-ROBJ8 || return 1
    echo -n D > $dir/change
    rados --pool $poolname put ROBJ9 $dir/change || return 1
    rm $dir/change

    echo UVWXYZZZ > $dir/CORRUPT-size
    echo UVWXYZ > $dir/CORRUPT
    echo extra > $dir/extra-val
    echo -n newheader > $dir/hdr
    echo -n bad-val > $dir/bad-val
    echo -n val3-ROBJ8 > $dir/newval
    echo ROBJ17 > $dir/new.ROBJ17
    echo ROBJ18 > $dir/new.ROBJ18

    #
    # The copies on osd.0
    #
    stop_osd_for_tool $dir 0 || return 1
    tool="_objectstore_tool_nodown $dir 0"
    # digest (deep scrub only)
    $tool ROBJ2 set-bytes $dir/CORRUPT || return 1
    # Modify omap value (deep scrub only)
    $tool ROBJ4 set-omap key-ROBJ4 $dir/CORRUPT || return 1
    # Add extra omap key (deep scrub only)
    $tool ROBJ6 set-omap key2-ROBJ6 $dir/extra-val || return 1
    # Break xattrs
    $tool ROBJ8 set-attr _key1-ROBJ8 $dir/bad-val || return 1
    $tool ROBJ8 rm-attr _key2-ROBJ8 || return 1
    $tool ROBJ8 set-attr _key3-ROBJ8 $dir/newval || return 1
    # Both copies of ROBJ14 and of ROBJ16 are damaged, each in a different way
    $tool ROBJ14 set-attr _ $dir/bad-val || return 1
    $tool ROBJ16 rm-attr snapset || return 1
    # Deep-scrub only (all replicas are different than the object info)
    $tool ROBJ17 set-bytes $dir/new.ROBJ17 || return 1
    $tool ROBJ18 set-bytes $dir/new.ROBJ18 || return 1
    # Make one replica have a different object info, so a full repair must happen too
    $tool ROBJ18 corrupt-info || return 1
    restart_osd_after_tool $dir 0 || return 1

    #
    # The copies on osd.1
    #
    stop_osd_for_tool $dir 1 || return 1
    tool="_objectstore_tool_nodown $dir 1"
    # Size (deep scrub data_digest too)
    $tool ROBJ1 set-bytes $dir/CORRUPT-size || return 1
    # missing
    $tool ROBJ3 remove || return 1
    # Delete omap key (deep scrub only)
    $tool ROBJ5 rm-omap key-ROBJ5 || return 1
    # Modify omap header (deep scrub only)
    $tool ROBJ7 set-omaphdr $dir/hdr || return 1
    # An old object info
    $tool ROBJ9 set-attr _ $dir/robj9-oi || return 1
    $tool ROBJ14 rm-attr _ || return 1
    $tool ROBJ15 rm-attr _ || return 1
    $tool ROBJ16 set-attr snapset $dir/bad-val || return 1
    $tool ROBJ17 set-bytes $dir/new.ROBJ17 || return 1
    $tool ROBJ18 set-bytes $dir/new.ROBJ18 || return 1
    restart_osd_after_tool $dir 1 || return 1

    rm $dir/CORRUPT-size $dir/CORRUPT $dir/extra-val $dir/hdr $dir/bad-val $dir/newval
}

# Test corrupt scrub replicated - Crimson adaptation
# Copied from classic test with Crimson-specific OSD startup
#
function TEST_corrupt_scrub_replicated() {
    local dir=$1
    local poolname=csr_pool
    local total_objs=19

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    run_crimson_osd $dir 0 --osd_objectstore=seastore || return 1
    run_crimson_osd $dir 1 --osd_objectstore=seastore || return 1
    create_rbd_pool || return 1
    wait_for_clean || return 1

    create_pool foo 1 || return 1
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1
    for i in $(seq 1 $total_objs) ; do
        objname=ROBJ${i}
        add_something $dir $poolname $objname || return 1

        rados --pool $poolname setomapheader $objname hdr-$objname || return 1
        rados --pool $poolname setomapval $objname key-$objname val-$objname || return 1
    done

    # Increase file 1 MB + 1KB
    dd if=/dev/zero of=$dir/new.ROBJ19 bs=1024 count=1025
    rados --pool $poolname put $objname $dir/new.ROBJ19 || return 1
    rm -f $dir/new.ROBJ19

    local pg=$(get_pg $poolname ROBJ0)
    local primary=$(get_primary $poolname ROBJ0)

    # Compute an old omap digest and save oi
    CEPH_ARGS='' ceph daemon $(get_asok_path osd.0) \
        config set osd_deep_scrub_update_digest_min_age 0
    CEPH_ARGS='' ceph daemon $(get_asok_path osd.1) \
        config set osd_deep_scrub_update_digest_min_age 0
    pg_deep_scrub $pg

    corrupt_replicated_objects $dir $poolname || return 1

    local pg=$(get_pg $poolname ROBJ0)

    ceph tell osd.\* injectargs -- --osd-max-object-size=1048576

    inject_eio rep data $poolname ROBJ11 $dir 0 || return 1 # shard 0 of [1, 0], osd.1
    inject_eio rep mdata $poolname ROBJ12 $dir 1 || return 1 # shard 1 of [1, 0], osd.0
    inject_eio rep mdata $poolname ROBJ13 $dir 1 || return 1 # shard 1 of [1, 0], osd.0
    inject_eio rep data $poolname ROBJ13 $dir 0 || return 1 # shard 0 of [1, 0], osd.1

    pg_scrub $pg

    ERRORS=0
    declare -a err_strings
    err_strings=()
    err_strings[0]=".*[0-9]*[.]0 shard 1 soid 3:30259878:::ROBJ15:head : candidate had a missing info key"
    err_strings[1]=".*[0-9]*[.]0 shard 0 soid 3:33aca486:::ROBJ18:head : object info inconsistent "
    err_strings[2]=".*[0-9]*[.]0 shard 1 soid 3:5c7b2c47:::ROBJ16:head : candidate had a corrupt snapset"
    err_strings[3]=".*[0-9]*[.]0 shard 0 soid 3:5c7b2c47:::ROBJ16:head : candidate had a missing snapset key"
    err_strings[4]=".*[0-9]*[.]0 soid 3:5c7b2c47:::ROBJ16:head : failed to pick suitable auth object"
    err_strings[5]=".*[0-9]*[.]0 soid 3:86586531:::ROBJ8:head : attr value mismatch '_key1-ROBJ8', attr name mismatch '_key2-ROBJ8', attr name mismatch '_key3-ROBJ8'"
    err_strings[6]=".*[0-9]*[.]0 shard 0 soid 3:bc819597:::ROBJ12:head : candidate had a stat error"
    err_strings[7]=".*[0-9]*[.]0 shard 1 soid 3:c0c86b1d:::ROBJ14:head : candidate had a missing info key"
    err_strings[8]=".*[0-9]*[.]0 shard 0 soid 3:c0c86b1d:::ROBJ14:head : candidate had a corrupt info"
    err_strings[9]=".*[0-9]*[.]0 soid 3:c0c86b1d:::ROBJ14:head : failed to pick suitable object info"
    err_strings[10]=".*[0-9]*[.]0 shard 1 soid 3:ce3f1d6a:::ROBJ1:head : candidate size 9 info size 7 mismatch"
    err_strings[11]=".*[0-9]*[.]0 shard 1 soid 3:ce3f1d6a:::ROBJ1:head : size 9 != size 7 from auth oi 3:ce3f1d6a:::ROBJ1:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 3 dd 2ddbf8f5 od f5fba2c6 alloc_hint [[]0 0 0[]][)], size 9 != size 7 from shard 0"
    err_strings[12]=".*[0-9]*[.]0 shard 0 soid 3:d60617f9:::ROBJ13:head : candidate had a stat error"
    err_strings[13]=".*[0-9]*[.]0 shard 1 3:f2a5b2a4:::ROBJ3:head : missing"
    err_strings[14]=".*[0-9]*[.]0 shard 1 soid 3:ffdb2004:::ROBJ9:head : candidate size 1 info size 7 mismatch"
    err_strings[15]=".*[0-9]*[.]0 shard 1 soid 3:ffdb2004:::ROBJ9:head : object info inconsistent "
    err_strings[16]=".*scrub [0-9]*[.]0 3:c0c86b1d:::ROBJ14:head : no '_' attr"
    err_strings[17]=".*scrub [0-9]*[.]0 3:5c7b2c47:::ROBJ16:head : can't decode 'snapset' attr .* v=3 cannot decode .* Malformed input"
    err_strings[18]=".*[0-9]*[.]0 scrub : stat mismatch, got 19/19 objects, 0/0 clones, 18/19 dirty, 18/19 omap, 0/0 pinned, 0/0 hit_set_archive, 0/0 whiteouts, 1049713/1049720 bytes, 0/0 manifest objects, 0/0 hit_set_archive bytes."
    err_strings[19]=".*[0-9]*[.]0 scrub 1 missing, 8 inconsistent objects"
    err_strings[20]=".*[0-9]*[.]0 scrub 18 errors"
    err_strings[21]=".*[0-9]*[.]0 soid 3:123a5f55:::ROBJ19:head : size 1049600 > 1048576 is too large"

    for err_string in "${err_strings[@]}"
    do
        if ! grep -q "$err_string" $dir/osd.${primary}.log
        then
            echo "Missing log message '$err_string'"
            ERRORS=$(expr $ERRORS + 1)
        fi
    done

    rados list-inconsistent-pg $poolname > $dir/json || return 1
    # Check pg count
    test $(jq '. | length' $dir/json) = "1" || return 1
    # Check pgid
    test $(jq -r '.[0]' $dir/json) = $pg || return 1

    rados list-inconsistent-obj $pg > $dir/json || return 1
    # Get epoch for repair-get requests
    epoch=$(jq .epoch $dir/json)

    jq "$jqfilter" << EOF | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/checkcsjson
{
  "epoch": 181,
  "inconsistents": [
    {
      "object": {
        "name": "ROBJ1",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 3
      },
      "errors": [
        "size_mismatch"
      ],
      "union_shard_errors": [
        "size_mismatch_info",
        "obj_size_info_mismatch"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ1",
          "key": "",
          "snapid": -2,
          "hash": 1454963827,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'71",
        "prior_version": "26'3",
        "last_reqid": "osd.1.0:71",
        "user_version": 3,
        "size": 7,
        "mtime": "2025-04-28T11:21:52.097147-0500",
        "local_mtime": "2025-04-28T11:21:52.098703-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xf5fba2c6",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "size_mismatch_info",
            "obj_size_info_mismatch"
          ],
          "size": 9,
          "object_info": {
            "oid": {
              "oid": "ROBJ1",
              "key": "",
              "snapid": -2,
              "hash": 1454963827,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'71",
            "prior_version": "26'3",
            "last_reqid": "osd.1.0:71",
            "user_version": 3,
            "size": 7,
            "mtime": "2025-04-28T11:21:52.097147-0500",
            "local_mtime": "2025-04-28T11:21:52.098703-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0xf5fba2c6",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ12",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 36
      },
      "errors": [],
      "union_shard_errors": [
        "stat_error"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ12",
          "key": "",
          "snapid": -2,
          "hash": 3920199997,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'69",
        "prior_version": "48'36",
        "last_reqid": "osd.1.0:69",
        "user_version": 36,
        "size": 7,
        "mtime": "2025-04-28T11:22:03.003600-0500",
        "local_mtime": "2025-04-28T11:22:03.004994-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x067f306a",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "stat_error"
          ]
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ13",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 39
      },
      "errors": [],
      "union_shard_errors": [
        "stat_error"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ13",
          "key": "",
          "snapid": -2,
          "hash": 2682806379,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'72",
        "prior_version": "50'39",
        "last_reqid": "osd.1.0:72",
        "user_version": 39,
        "size": 7,
        "mtime": "2025-04-28T11:22:04.016695-0500",
        "local_mtime": "2025-04-28T11:22:04.018373-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x6441854d",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "stat_error"
          ]
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ14",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 0
      },
      "errors": [],
      "union_shard_errors": [
        "info_missing",
        "info_corrupted"
      ],
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "info_corrupted"
          ],
          "size": 7,
          "object_info": "bad-val"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "info_missing"
          ],
          "size": 7
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ15",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 45
      },
      "errors": [],
      "union_shard_errors": [
        "info_missing"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ15",
          "key": "",
          "snapid": -2,
          "hash": 504996876,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'60",
        "prior_version": "54'45",
        "last_reqid": "osd.1.0:60",
        "user_version": 45,
        "size": 7,
        "mtime": "2025-04-28T11:22:06.013439-0500",
        "local_mtime": "2025-04-28T11:22:06.015089-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x2d2a4d6e",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "object_info": {
            "oid": {
              "oid": "ROBJ15",
              "key": "",
              "snapid": -2,
              "hash": 504996876,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'60",
            "prior_version": "54'45",
            "last_reqid": "osd.1.0:60",
            "user_version": 45,
            "size": 7,
            "mtime": "2025-04-28T11:22:06.013439-0500",
            "local_mtime": "2025-04-28T11:22:06.015089-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0x2d2a4d6e",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "info_missing"
          ],
          "size": 7
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ16",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 0
      },
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ16",
          "key": "",
          "snapid": -2,
          "hash": 3795115578,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "user_version": 48,
        "size": 7,
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x8b699207",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "errors": [],
      "union_shard_errors": [
        "snapset_missing",
        "snapset_corrupted"
      ],
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "snapset_missing"
          ],
          "size": 7
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "snapset_corrupted"
          ],
          "size": 7,
          "snapset": "bad-val"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ18",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 54
      },
      "errors": [
        "object_info_inconsistency"
      ],
      "union_shard_errors": [],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ18",
          "key": "",
          "snapid": -2,
          "hash": 1629828556,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'61",
        "prior_version": "60'54",
        "last_reqid": "osd.1.0:61",
        "user_version": 54,
        "size": 7,
        "mtime": "2025-04-28T11:22:09.040482-0500",
        "local_mtime": "2025-04-28T11:22:09.042104-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xddc3680f",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "object_info": {
            "oid": {
              "oid": "ROBJ18",
              "key": "",
              "snapid": -2,
              "hash": 1629828556,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'61",
            "prior_version": "60'54",
            "last_reqid": "osd.1.0:61",
            "user_version": 54,
            "size": 7,
            "mtime": "2025-04-28T11:22:09.040482-0500",
            "local_mtime": "2025-04-28T11:22:09.042104-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0xddc3680f",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 255,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "object_info": {
            "oid": {
              "oid": "ROBJ18",
              "key": "",
              "snapid": -2,
              "hash": 1629828556,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'61",
            "prior_version": "60'54",
            "last_reqid": "osd.1.0:61",
            "user_version": 54,
            "size": 7,
            "mtime": "2025-04-28T11:22:09.040482-0500",
            "local_mtime": "2025-04-28T11:22:09.042104-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0xddc3680f",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ19",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 58
      },
      "errors": [
        "size_too_large"
      ],
      "union_shard_errors": [],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ19",
          "key": "",
          "snapid": -2,
          "hash": 2868534344,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'59",
        "prior_version": "62'58",
        "last_reqid": "osd.1.0:59",
        "user_version": 58,
        "size": 1049600,
        "mtime": "2025-04-28T11:22:10.100849-0500",
        "local_mtime": "2025-04-28T11:22:10.105095-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x3dde0ef3",
        "omap_digest": "0xbffddd28",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 1049600
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 1049600
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ3",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 9
      },
      "errors": [],
      "union_shard_errors": [
        "missing"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ3",
          "key": "",
          "snapid": -2,
          "hash": 625845583,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'74",
        "prior_version": "30'9",
        "last_reqid": "osd.1.0:74",
        "user_version": 9,
        "size": 7,
        "mtime": "2025-04-28T11:21:54.118266-0500",
        "local_mtime": "2025-04-28T11:21:54.119905-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x00b35dfd",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "missing"
          ]
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ8",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 79
      },
      "errors": [
        "attr_value_mismatch",
        "attr_name_mismatch"
      ],
      "union_shard_errors": [],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ8",
          "key": "",
          "snapid": -2,
          "hash": 2359695969,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "101'79",
        "prior_version": "101'78",
        "last_reqid": "client.4653.0:1",
        "user_version": 79,
        "size": 7,
        "mtime": "2025-04-28T11:23:07.031027-0500",
        "local_mtime": "2025-04-28T11:23:07.032484-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xd6be81dc",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "attrs": [
            {
              "name": "key1-ROBJ8",
              "value": "bad-val",
              "Base64": false
            },
            {
              "name": "key3-ROBJ8",
              "value": "val3-ROBJ8",
              "Base64": false
            }
          ]
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "attrs": [
            {
              "name": "key1-ROBJ8",
              "value": "val1-ROBJ8",
              "Base64": false
            },
            {
              "name": "key2-ROBJ8",
              "value": "val2-ROBJ8",
              "Base64": false
            }
          ]
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ9",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 80
      },
      "errors": [
        "object_info_inconsistency"
      ],
      "union_shard_errors": [
        "obj_size_info_mismatch"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ9",
          "key": "",
          "snapid": -2,
          "hash": 537189375,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "123'80",
        "prior_version": "62'77",
        "last_reqid": "client.4766.0:1",
        "user_version": 80,
        "size": 1,
        "mtime": "2025-04-28T11:23:36.079391-0500",
        "local_mtime": "2025-04-28T11:23:36.081189-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2b63260d",
        "omap_digest": "0x2eecc539",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 1,
          "object_info": {
            "oid": {
              "oid": "ROBJ9",
              "key": "",
              "snapid": -2,
              "hash": 537189375,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "123'80",
            "prior_version": "62'77",
            "last_reqid": "client.4766.0:1",
            "user_version": 80,
            "size": 1,
            "mtime": "2025-04-28T11:23:36.079391-0500",
            "local_mtime": "2025-04-28T11:23:36.081189-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2b63260d",
            "omap_digest": "0x2eecc539",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "obj_size_info_mismatch"
          ],
          "size": 1,
          "object_info": {
            "oid": {
              "oid": "ROBJ9",
              "key": "",
              "snapid": -2,
              "hash": 537189375,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'77",
            "prior_version": "42'27",
            "last_reqid": "osd.1.0:77",
            "user_version": 27,
            "size": 7,
            "mtime": "2025-04-28T11:22:00.142317-0500",
            "local_mtime": "2025-04-28T11:22:00.143807-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0x2eecc539",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        }
      ]
    }
  ]
}

EOF

    jq "$jqfilter" $dir/json | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/csjson
    multidiff $dir/checkcsjson $dir/csjson || test $getjson = "yes" || return 1
    if test $getjson = "yes"
    then
        jq '.' $dir/json > save1.json
    fi

    if test "$LOCALRUN" = "yes" && which jsonschema > /dev/null;
    then
      jsonschema -i $dir/json $CEPH_ROOT/doc/rados/command/list-inconsistent-obj.json || return 1
    fi
    # ROBJ9: change data and size again because digest was recomputed
    echo -n ZZZ > $dir/change
    rados --pool $poolname put ROBJ9 $dir/change || return 1
    rm $dir/change

    # ROBJ10: both copies will have an old object info
    objectstore_tool $dir 1 ROBJ10 get-attr _ > $dir/oi || return 1
    rados --pool $poolname setomapval ROBJ10 key2-ROBJ10 val2-ROBJ10 || return 1

    stop_osd_for_tool $dir 0 || return 1
    # Set one copy of ROBJ9 to an even older value
    _objectstore_tool_nodown $dir 0 ROBJ9 set-attr _ $dir/robj9-oi || return 1
    _objectstore_tool_nodown $dir 0 ROBJ10 set-attr _ $dir/oi || return 1
    restart_osd_after_tool $dir 0 || return 1
    objectstore_tool $dir 1 ROBJ10 set-attr _ $dir/oi || return 1
    rm $dir/oi

    inject_eio rep data $poolname ROBJ11 $dir 0 || return 1 # shard 0 of [1, 0], osd.1
    inject_eio rep mdata $poolname ROBJ12 $dir 1 || return 1 # shard 1 of [1, 0], osd.0
    inject_eio rep mdata $poolname ROBJ13 $dir 1 || return 1 # shard 1 of [1, 0], osd.0
    inject_eio rep data $poolname ROBJ13 $dir 0 || return 1 # shard 0 of [1, 0], osd.1

    # ROBJ19 won't error this time
    ceph tell osd.\* injectargs -- --osd-max-object-size=134217728

    pg_deep_scrub $pg

    err_strings=()
    err_strings[0]=".*[0-9]*[.]0 shard 1 soid 3:30259878:::ROBJ15:head : candidate had a missing info key"
    err_strings[1]=".*[0-9]*[.]0 shard 0 soid 3:33aca486:::ROBJ18:head : data_digest 0xbd89c912 != data_digest 0x2ddbf8f5 from auth oi 3:33aca486:::ROBJ18:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 54 dd 2ddbf8f5 od ddc3680f alloc_hint [[]0 0 0[]][)], object info inconsistent "
    err_strings[2]=".*[0-9]*[.]0 shard 1 soid 3:33aca486:::ROBJ18:head : data_digest 0xbd89c912 != data_digest 0x2ddbf8f5 from auth oi 3:33aca486:::ROBJ18:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 54 dd 2ddbf8f5 od ddc3680f alloc_hint [[]0 0 0[]][)]"
    err_strings[3]=".*[0-9]*[.]0 soid 3:33aca486:::ROBJ18:head : failed to pick suitable auth object"
    err_strings[4]=".*[0-9]*[.]0 shard 1 soid 3:5c7b2c47:::ROBJ16:head : candidate had a corrupt snapset"
    err_strings[5]=".*[0-9]*[.]0 shard 0 soid 3:5c7b2c47:::ROBJ16:head : candidate had a missing snapset key"
    err_strings[6]=".*[0-9]*[.]0 soid 3:5c7b2c47:::ROBJ16:head : failed to pick suitable auth object"
    err_strings[7]=".*[0-9]*[.]0 soid 3:86586531:::ROBJ8:head : attr value mismatch '_key1-ROBJ8', attr name mismatch '_key2-ROBJ8', attr name mismatch '_key3-ROBJ8'"
    err_strings[8]=".*[0-9]*[.]0 shard 1 soid 3:87abbf36:::ROBJ11:head : candidate had a read error"
    err_strings[9]=".*[0-9]*[.]0 shard 0 soid 3:8aa5320e:::ROBJ17:head : data_digest 0x5af0c3ef != data_digest 0x2ddbf8f5 from auth oi 3:8aa5320e:::ROBJ17:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 51 dd 2ddbf8f5 od e9572720 alloc_hint [[]0 0 0[]][)]"
    err_strings[10]=".*[0-9]*[.]0 shard 1 soid 3:8aa5320e:::ROBJ17:head : data_digest 0x5af0c3ef != data_digest 0x2ddbf8f5 from auth oi 3:8aa5320e:::ROBJ17:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 51 dd 2ddbf8f5 od e9572720 alloc_hint [[]0 0 0[]][)]"
    err_strings[11]=".*[0-9]*[.]0 soid 3:8aa5320e:::ROBJ17:head : failed to pick suitable auth object"
    err_strings[13]=".*[0-9]*[.]0 shard 1 soid 3:8b55fa4b:::ROBJ7:head : omap_digest 0x6a73cc07 != omap_digest 0xefced57a from shard 0, omap_digest 0x6a73cc07 != omap_digest 0xefced57a from auth oi 3:8b55fa4b:::ROBJ7:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 21 dd 2ddbf8f5 od efced57a alloc_hint [[]0 0 0[]][)]"
    err_strings[14]=".*[0-9]*[.]0 shard 0 soid 3:a53c12e8:::ROBJ6:head : omap_digest 0x689ee887 != omap_digest 0x179c919f from shard 1, omap_digest 0x689ee887 != omap_digest 0x179c919f from auth oi 3:a53c12e8:::ROBJ6:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 18 dd 2ddbf8f5 od 179c919f alloc_hint [[]0 0 0[]][)]"
    err_strings[15]=".*[0-9]*[.]0 shard 0 soid 3:b1f19cbd:::ROBJ10:head : omap_digest 0xa8dd5adc != omap_digest 0xc2025a24 from auth oi 3:b1f19cbd:::ROBJ10:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 30 dd 2ddbf8f5 od c2025a24 alloc_hint [[]0 0 0[]][)]"
    err_strings[16]=".*[0-9]*[.]0 shard 1 soid 3:b1f19cbd:::ROBJ10:head : omap_digest 0xa8dd5adc != omap_digest 0xc2025a24 from auth oi 3:b1f19cbd:::ROBJ10:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 30 dd 2ddbf8f5 od c2025a24 alloc_hint [[]0 0 0[]][)]"
    err_strings[17]=".*[0-9]*[.]0 soid 3:b1f19cbd:::ROBJ10:head : failed to pick suitable auth object"
    err_strings[18]=".*[0-9]*[.]0 shard 0 soid 3:bc819597:::ROBJ12:head : candidate had a stat error"
    err_strings[19]=".*[0-9]*[.]0 shard 1 soid 3:c0c86b1d:::ROBJ14:head : candidate had a missing info key"
    err_strings[20]=".*[0-9]*[.]0 shard 0 soid 3:c0c86b1d:::ROBJ14:head : candidate had a corrupt info"
    err_strings[21]=".*[0-9]*[.]0 soid 3:c0c86b1d:::ROBJ14:head : failed to pick suitable object info"
    err_strings[22]=".*[0-9]*[.]0 shard 1 soid 3:ce3f1d6a:::ROBJ1:head : candidate size 9 info size 7 mismatch"
    err_strings[23]=".*[0-9]*[.]0 shard 1 soid 3:ce3f1d6a:::ROBJ1:head : data_digest 0x2d4a11c2 != data_digest 0x2ddbf8f5 from shard 0, data_digest 0x2d4a11c2 != data_digest 0x2ddbf8f5 from auth oi 3:ce3f1d6a:::ROBJ1:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 3 dd 2ddbf8f5 od f5fba2c6 alloc_hint [[]0 0 0[]][)], size 9 != size 7 from auth oi 3:ce3f1d6a:::ROBJ1:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 3 dd 2ddbf8f5 od f5fba2c6 alloc_hint [[]0 0 0[]][)], size 9 != size 7 from shard 0"
    err_strings[24]=".*[0-9]*[.]0 shard 1 soid 3:d60617f9:::ROBJ13:head : candidate had a read error"
    err_strings[25]=".*[0-9]*[.]0 shard 0 soid 3:d60617f9:::ROBJ13:head : candidate had a stat error"
    err_strings[26]=".*[0-9]*[.]0 soid 3:d60617f9:::ROBJ13:head : failed to pick suitable object info"
    err_strings[27]=".*[0-9]*[.]0 shard 0 soid 3:e97ce31e:::ROBJ2:head : data_digest 0x578a4830 != data_digest 0x2ddbf8f5 from shard 1, data_digest 0x578a4830 != data_digest 0x2ddbf8f5 from auth oi 3:e97ce31e:::ROBJ2:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 6 dd 2ddbf8f5 od f8e11918 alloc_hint [[]0 0 0[]][)]"
    err_strings[28]=".*[0-9]*[.]0 shard 1 3:f2a5b2a4:::ROBJ3:head : missing"
    err_strings[29]=".*[0-9]*[.]0 shard 0 soid 3:f4981d31:::ROBJ4:head : omap_digest 0xd7178dfe != omap_digest 0xe2d46ea4 from shard 1, omap_digest 0xd7178dfe != omap_digest 0xe2d46ea4 from auth oi 3:f4981d31:::ROBJ4:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 12 dd 2ddbf8f5 od e2d46ea4 alloc_hint [[]0 0 0[]][)]"
    err_strings[31]=".*[0-9]*[.]0 shard 1 soid 3:f4bfd4d1:::ROBJ5:head : omap_digest 0x6cac8f6 != omap_digest 0x1a862a41 from shard 0, omap_digest 0x6cac8f6 != omap_digest 0x1a862a41 from auth oi 3:f4bfd4d1:::ROBJ5:head[(][0-9]*'[0-9]* osd.1.0:[0-9]* dirty|omap|data_digest|omap_digest s 7 uv 15 dd 2ddbf8f5 od 1a862a41 alloc_hint [[]0 0 0[]][)]"
    err_strings[32]=".*[0-9]*[.]0 shard 0 soid 3:ffdb2004:::ROBJ9:head : candidate size 3 info size 7 mismatch"
    err_strings[33]=".*[0-9]*[.]0 shard 0 soid 3:ffdb2004:::ROBJ9:head : object info inconsistent "
    err_strings[34]=".*deep-scrub [0-9]*[.]0 3:c0c86b1d:::ROBJ14:head : no '_' attr"
    err_strings[35]=".*deep-scrub [0-9]*[.]0 3:5c7b2c47:::ROBJ16:head : can't decode 'snapset' attr .* v=3 cannot decode .* Malformed input"
    err_strings[36]=".*[0-9]*[.]0 deep-scrub : stat mismatch, got 19/19 objects, 0/0 clones, 18/19 dirty, 18/19 omap, 0/0 pinned, 0/0 hit_set_archive, 0/0 whiteouts, 1049715/1049716 bytes, 0/0 manifest objects, 0/0 hit_set_archive bytes."
    err_strings[37]=".*[0-9]*[.]0 deep-scrub 1 missing, 11 inconsistent objects"
    err_strings[38]=".*[0-9]*[.]0 deep-scrub 35 errors"

    for err_string in "${err_strings[@]}"
    do
        if ! grep -q "$err_string" $dir/osd.${primary}.log
        then
            echo "Missing log message '$err_string'"
            ERRORS=$(expr $ERRORS + 1)
        fi
    done

    rados list-inconsistent-pg $poolname > $dir/json || return 1
    # Check pg count
    test $(jq '. | length' $dir/json) = "1" || return 1
    # Check pgid
    test $(jq -r '.[0]' $dir/json) = $pg || return 1

    rados list-inconsistent-obj $pg > $dir/json || return 1
    # Get epoch for repair-get requests
    epoch=$(jq .epoch $dir/json)

    jq "$jqfilter" << EOF | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/checkcsjson
{
  "epoch": 203,
  "inconsistents": [
    {
      "object": {
        "name": "ROBJ1",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 3
      },
      "errors": [
        "data_digest_mismatch",
        "size_mismatch"
      ],
      "union_shard_errors": [
        "data_digest_mismatch_info",
        "size_mismatch_info",
        "obj_size_info_mismatch"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ1",
          "key": "",
          "snapid": -2,
          "hash": 1454963827,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'71",
        "prior_version": "26'3",
        "last_reqid": "osd.1.0:71",
        "user_version": 3,
        "size": 7,
        "mtime": "2025-04-28T11:21:52.097147-0500",
        "local_mtime": "2025-04-28T11:21:52.098703-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xf5fba2c6",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0xf5fba2c6",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "data_digest_mismatch_info",
            "size_mismatch_info",
            "obj_size_info_mismatch"
          ],
          "size": 9,
          "omap_digest": "0xf5fba2c6",
          "data_digest": "0x2d4a11c2",
          "object_info": {
            "oid": {
              "oid": "ROBJ1",
              "key": "",
              "snapid": -2,
              "hash": 1454963827,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'71",
            "prior_version": "26'3",
            "last_reqid": "osd.1.0:71",
            "user_version": 3,
            "size": 7,
            "mtime": "2025-04-28T11:21:52.097147-0500",
            "local_mtime": "2025-04-28T11:21:52.098703-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0xf5fba2c6",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ10",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 30
      },
      "errors": [],
      "union_shard_errors": [
        "omap_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ10",
          "key": "",
          "snapid": -2,
          "hash": 3174666125,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'68",
        "prior_version": "44'30",
        "last_reqid": "osd.1.0:68",
        "user_version": 30,
        "size": 7,
        "mtime": "2025-04-28T11:22:01.109390-0500",
        "local_mtime": "2025-04-28T11:22:01.110932-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xc2025a24",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "omap_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xa8dd5adc",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "omap_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xa8dd5adc",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ11",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 33
      },
      "errors": [],
      "union_shard_errors": [
        "read_error"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ11",
          "key": "",
          "snapid": -2,
          "hash": 1828574689,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'64",
        "prior_version": "46'33",
        "last_reqid": "osd.1.0:64",
        "user_version": 33,
        "size": 7,
        "mtime": "2025-04-28T11:22:02.079779-0500",
        "local_mtime": "2025-04-28T11:22:02.081442-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xa03cef03",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0xa03cef03",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "read_error"
          ],
          "size": 7
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ12",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 36
      },
      "errors": [],
      "union_shard_errors": [
        "stat_error"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ12",
          "key": "",
          "snapid": -2,
          "hash": 3920199997,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'69",
        "prior_version": "48'36",
        "last_reqid": "osd.1.0:69",
        "user_version": 36,
        "size": 7,
        "mtime": "2025-04-28T11:22:03.003600-0500",
        "local_mtime": "2025-04-28T11:22:03.004994-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x067f306a",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "stat_error"
          ]
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "omap_digest": "0x067f306a",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ13",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 0
      },
      "errors": [],
      "union_shard_errors": [
        "stat_error",
        "read_error"
      ],
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "stat_error"
          ]
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "read_error"
          ],
          "size": 7
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ14",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 0
      },
      "errors": [],
      "union_shard_errors": [
        "info_missing",
        "info_corrupted"
      ],
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "info_corrupted"
          ],
          "size": 7,
          "omap_digest": "0x4f14f849",
          "data_digest": "0x2ddbf8f5",
          "object_info": "bad-val"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "info_missing"
          ],
          "size": 7,
          "omap_digest": "0x4f14f849",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ15",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 45
      },
      "errors": [],
      "union_shard_errors": [
        "info_missing"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ15",
          "key": "",
          "snapid": -2,
          "hash": 504996876,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'60",
        "prior_version": "54'45",
        "last_reqid": "osd.1.0:60",
        "user_version": 45,
        "size": 7,
        "mtime": "2025-04-28T11:22:06.013439-0500",
        "local_mtime": "2025-04-28T11:22:06.015089-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x2d2a4d6e",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0x2d2a4d6e",
          "data_digest": "0x2ddbf8f5",
          "object_info": {
            "oid": {
              "oid": "ROBJ15",
              "key": "",
              "snapid": -2,
              "hash": 504996876,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'60",
            "prior_version": "54'45",
            "last_reqid": "osd.1.0:60",
            "user_version": 45,
            "size": 7,
            "mtime": "2025-04-28T11:22:06.013439-0500",
            "local_mtime": "2025-04-28T11:22:06.015089-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0x2d2a4d6e",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "info_missing"
          ],
          "size": 7,
          "omap_digest": "0x2d2a4d6e",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ16",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 0
      },
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ16",
          "key": "",
          "snapid": -2,
          "hash": 3795115578,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "user_version": 48,
        "size": 7,
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x8b699207",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "errors": [],
      "union_shard_errors": [
        "snapset_missing",
        "snapset_corrupted"
      ],
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "snapset_missing"
          ],
          "size": 7,
          "omap_digest": "0x8b699207",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "snapset_corrupted"
          ],
          "size": 7,
          "omap_digest": "0x8b699207",
          "data_digest": "0x2ddbf8f5",
          "snapset": "bad-val"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ17",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 51
      },
      "errors": [],
      "union_shard_errors": [
        "data_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ17",
          "key": "",
          "snapid": -2,
          "hash": 1884071249,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'65",
        "prior_version": "58'51",
        "last_reqid": "osd.1.0:65",
        "user_version": 51,
        "size": 7,
        "mtime": "2025-04-28T11:22:08.037672-0500",
        "local_mtime": "2025-04-28T11:22:08.039267-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xe9572720",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "data_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xe9572720",
          "data_digest": "0x5af0c3ef"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "data_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xe9572720",
          "data_digest": "0x5af0c3ef"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ18",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 54
      },
      "errors": [
        "object_info_inconsistency"
      ],
      "union_shard_errors": [
        "data_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ18",
          "key": "",
          "snapid": -2,
          "hash": 1629828556,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'61",
        "prior_version": "60'54",
        "last_reqid": "osd.1.0:61",
        "user_version": 54,
        "size": 7,
        "mtime": "2025-04-28T11:22:09.040482-0500",
        "local_mtime": "2025-04-28T11:22:09.042104-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xddc3680f",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "data_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xddc3680f",
          "data_digest": "0xbd89c912",
          "object_info": {
            "oid": {
              "oid": "ROBJ18",
              "key": "",
              "snapid": -2,
              "hash": 1629828556,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'61",
            "prior_version": "60'54",
            "last_reqid": "osd.1.0:61",
            "user_version": 54,
            "size": 7,
            "mtime": "2025-04-28T11:22:09.040482-0500",
            "local_mtime": "2025-04-28T11:22:09.042104-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0xddc3680f",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 255,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "data_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xddc3680f",
          "data_digest": "0xbd89c912",
          "object_info": {
            "oid": {
              "oid": "ROBJ18",
              "key": "",
              "snapid": -2,
              "hash": 1629828556,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'61",
            "prior_version": "60'54",
            "last_reqid": "osd.1.0:61",
            "user_version": 54,
            "size": 7,
            "mtime": "2025-04-28T11:22:09.040482-0500",
            "local_mtime": "2025-04-28T11:22:09.042104-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0xddc3680f",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ2",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 6
      },
      "errors": [
        "data_digest_mismatch"
      ],
      "union_shard_errors": [
        "data_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ2",
          "key": "",
          "snapid": -2,
          "hash": 2026323607,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'73",
        "prior_version": "28'6",
        "last_reqid": "osd.1.0:73",
        "user_version": 6,
        "size": 7,
        "mtime": "2025-04-28T11:21:53.103855-0500",
        "local_mtime": "2025-04-28T11:21:53.105331-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xf8e11918",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "data_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xf8e11918",
          "data_digest": "0x578a4830"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "omap_digest": "0xf8e11918",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ3",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 9
      },
      "errors": [],
      "union_shard_errors": [
        "missing"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ3",
          "key": "",
          "snapid": -2,
          "hash": 625845583,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'74",
        "prior_version": "30'9",
        "last_reqid": "osd.1.0:74",
        "user_version": 9,
        "size": 7,
        "mtime": "2025-04-28T11:21:54.118266-0500",
        "local_mtime": "2025-04-28T11:21:54.119905-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x00b35dfd",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0x00b35dfd",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "missing"
          ]
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ4",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 12
      },
      "errors": [
        "omap_digest_mismatch"
      ],
      "union_shard_errors": [
        "omap_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ4",
          "key": "",
          "snapid": -2,
          "hash": 2360875311,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'75",
        "prior_version": "32'12",
        "last_reqid": "osd.1.0:75",
        "user_version": 12,
        "size": 7,
        "mtime": "2025-04-28T11:21:55.129051-0500",
        "local_mtime": "2025-04-28T11:21:55.130403-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xe2d46ea4",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "omap_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0xd7178dfe",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "omap_digest": "0xe2d46ea4",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ5",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 15
      },
      "errors": [
        "omap_digest_mismatch"
      ],
      "union_shard_errors": [
        "omap_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ5",
          "key": "",
          "snapid": -2,
          "hash": 2334915887,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'76",
        "prior_version": "34'15",
        "last_reqid": "osd.1.0:76",
        "user_version": 15,
        "size": 7,
        "mtime": "2025-04-28T11:21:56.144860-0500",
        "local_mtime": "2025-04-28T11:21:56.146359-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x1a862a41",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0x1a862a41",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "omap_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0x06cac8f6",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ6",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 18
      },
      "errors": [
        "omap_digest_mismatch"
      ],
      "union_shard_errors": [
        "omap_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ6",
          "key": "",
          "snapid": -2,
          "hash": 390610085,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'67",
        "prior_version": "36'18",
        "last_reqid": "osd.1.0:67",
        "user_version": 18,
        "size": 7,
        "mtime": "2025-04-28T11:21:57.145050-0500",
        "local_mtime": "2025-04-28T11:21:57.146554-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0x179c919f",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "omap_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0x689ee887",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "omap_digest": "0x179c919f",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ7",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 21
      },
      "errors": [
        "omap_digest_mismatch"
      ],
      "union_shard_errors": [
        "omap_digest_mismatch_info"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ7",
          "key": "",
          "snapid": -2,
          "hash": 3529485009,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "62'66",
        "prior_version": "38'21",
        "last_reqid": "osd.1.0:66",
        "user_version": 21,
        "size": 7,
        "mtime": "2025-04-28T11:21:58.114118-0500",
        "local_mtime": "2025-04-28T11:21:58.115639-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xefced57a",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0xefced57a",
          "data_digest": "0x2ddbf8f5"
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [
            "omap_digest_mismatch_info"
          ],
          "size": 7,
          "omap_digest": "0x6a73cc07",
          "data_digest": "0x2ddbf8f5"
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ8",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 79
      },
      "errors": [
        "attr_value_mismatch",
        "attr_name_mismatch"
      ],
      "union_shard_errors": [],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ8",
          "key": "",
          "snapid": -2,
          "hash": 2359695969,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "101'79",
        "prior_version": "101'78",
        "last_reqid": "client.4653.0:1",
        "user_version": 79,
        "size": 7,
        "mtime": "2025-04-28T11:23:07.031027-0500",
        "local_mtime": "2025-04-28T11:23:07.032484-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x2ddbf8f5",
        "omap_digest": "0xd6be81dc",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 7,
          "omap_digest": "0xd6be81dc",
          "data_digest": "0x2ddbf8f5",
          "attrs": [
            {
              "name": "key1-ROBJ8",
              "value": "bad-val",
              "Base64": false
            },
            {
              "name": "key3-ROBJ8",
              "value": "val3-ROBJ8",
              "Base64": false
            }
          ]
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 7,
          "omap_digest": "0xd6be81dc",
          "data_digest": "0x2ddbf8f5",
          "attrs": [
            {
              "name": "key1-ROBJ8",
              "value": "val1-ROBJ8",
              "Base64": false
            },
            {
              "name": "key2-ROBJ8",
              "value": "val2-ROBJ8",
              "Base64": false
            }
          ]
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ9",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 81
      },
      "errors": [
        "object_info_inconsistency"
      ],
      "union_shard_errors": [
        "obj_size_info_mismatch"
      ],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ9",
          "key": "",
          "snapid": -2,
          "hash": 537189375,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "version": "183'81",
        "prior_version": "62'77",
        "last_reqid": "client.5112.0:1",
        "user_version": 81,
        "size": 3,
        "mtime": "2025-04-28T11:25:06.229749-0500",
        "local_mtime": "2025-04-28T11:25:06.231242-0500",
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest",
          "omap_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x1f26fb26",
        "omap_digest": "0x2eecc539",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [
            "obj_size_info_mismatch"
          ],
          "size": 3,
          "omap_digest": "0x2eecc539",
          "data_digest": "0x1f26fb26",
          "object_info": {
            "oid": {
              "oid": "ROBJ9",
              "key": "",
              "snapid": -2,
              "hash": 537189375,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "62'77",
            "prior_version": "42'27",
            "last_reqid": "osd.1.0:77",
            "user_version": 27,
            "size": 7,
            "mtime": "2025-04-28T11:22:00.142317-0500",
            "local_mtime": "2025-04-28T11:22:00.143807-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x2ddbf8f5",
            "omap_digest": "0x2eecc539",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 3,
          "omap_digest": "0x2eecc539",
          "data_digest": "0x1f26fb26",
          "object_info": {
            "oid": {
              "oid": "ROBJ9",
              "key": "",
              "snapid": -2,
              "hash": 537189375,
              "max": 0,
              "pool": 3,
              "namespace": ""
            },
            "version": "183'81",
            "prior_version": "62'77",
            "last_reqid": "client.5112.0:1",
            "user_version": 81,
            "size": 3,
            "mtime": "2025-04-28T11:25:06.229749-0500",
            "local_mtime": "2025-04-28T11:25:06.231242-0500",
            "lost": 0,
            "flags": [
              "dirty",
              "omap",
              "data_digest",
              "omap_digest"
            ],
            "truncate_seq": 0,
            "truncate_size": 0,
            "data_digest": "0x1f26fb26",
            "omap_digest": "0x2eecc539",
            "expected_object_size": 0,
            "expected_write_size": 0,
            "alloc_hint_flags": 0,
            "manifest": {
              "type": 0
            },
            "watchers": {},
            "shard_versions": []
          }
        }
      ]
    }
  ]
}

EOF

    jq "$jqfilter" $dir/json | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/csjson
    multidiff $dir/checkcsjson $dir/csjson || test $getjson = "yes" || return 1
    if test $getjson = "yes"
    then
        jq '.' $dir/json > save2.json
    fi

    if test "$LOCALRUN" = "yes" && which jsonschema > /dev/null;
    then
      jsonschema -i $dir/json $CEPH_ROOT/doc/rados/command/list-inconsistent-obj.json || return 1
    fi

    repair $pg
    wait_for_clean

    # This hangs if the repair doesn't work
    timeout 30 rados -p $poolname get ROBJ17 $dir/robj17.out || return 1
    timeout 30 rados -p $poolname get ROBJ18 $dir/robj18.out || return 1
    # Even though we couldn't repair all of the introduced errors, we can fix ROBJ17
    diff -q $dir/new.ROBJ17 $dir/robj17.out || return 1
    rm -f $dir/new.ROBJ17 $dir/robj17.out || return 1
    diff -q $dir/new.ROBJ18 $dir/robj18.out || return 1
    rm -f $dir/new.ROBJ18 $dir/robj18.out || return 1

    if [ $ERRORS != "0" ];
    then
        echo "TEST FAILED WITH $ERRORS ERRORS"
        return 1
    fi

    ceph osd pool rm $poolname $poolname --yes-i-really-really-mean-it
}

# The objects used by the 'outvoted' tests. The name is that of the modified part.
vote_objects="VOBJ-xattr VOBJ-omap VOBJ-data VOBJ-replica"

#
# Create a cluster of 3 OSDs, and a pool with a single PG and 3 copies of each
# of the $vote_objects. The digests are recorded in the objects' metadata.
#
function create_vote_objects() {
    local dir=$1
    local poolname=$2
    local osd
    local objname

    run_mon $dir a --osd_pool_default_size=3 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in 0 1 2 ; do
        run_crimson_osd $dir $osd --osd_objectstore=seastore || return 1
    done
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    for objname in $vote_objects ; do
        echo "data-$objname" > $dir/$objname
        rados --pool $poolname put $objname $dir/$objname || return 1
        rados --pool $poolname setxattr $objname key1 val1-$objname || return 1
        rados --pool $poolname setomapval $objname okey oval-$objname || return 1
    done

    # have the digests recorded in the objects' metadata
    ceph config set osd osd_deep_scrub_update_digest_min_age 0 || return 1
    pg_deep_scrub $(get_pg $poolname VOBJ-xattr) || return 1
}

#
# Damage the Primary's copies of three of the objects, and a replica's copy of
# the fourth one. For each object, the two other copies are intact.
#
function damage_vote_objects() {
    local dir=$1
    local poolname=$2
    local primary=$(get_primary $poolname VOBJ-xattr)
    local replica=$(get_not_primary $poolname VOBJ-xattr)

    echo -n bad-val > $dir/bad-val
    stop_osd_for_tool $dir $primary || return 1
    _objectstore_tool_nodown $dir $primary VOBJ-xattr set-attr _key1 $dir/bad-val || return 1
    _objectstore_tool_nodown $dir $primary VOBJ-omap set-omap okey $dir/bad-val || return 1
    _objectstore_tool_nodown $dir $primary VOBJ-data set-bytes $dir/bad-val || return 1
    restart_osd_after_tool $dir $primary || return 1
    objectstore_tool $dir $replica VOBJ-replica set-attr _key1 $dir/bad-val || return 1

    # the damage is there: the Primary serves the bad value
    test "$(rados --pool $poolname getxattr VOBJ-xattr key1)" = "bad-val" || return 1
}

#
# Verify that the original content is read. Reads are served by the Primary.
#
function verify_vote_objects() {
    local dir=$1
    local poolname=$2
    local objname

    for objname in $vote_objects ; do
        test "$(rados --pool $poolname getxattr $objname key1)" = "val1-$objname" || return 1
        rados --pool $poolname getomapval $objname okey $dir/oval || return 1
        test "$(cat $dir/oval)" = "oval-$objname" || return 1
        rados --pool $poolname get $objname $dir/readback || return 1
        cmp $dir/$objname $dir/readback || return 1
    done
}

# The names of the objects known to be inconsistent
function list_inconsistent_names() {
    rados list-inconsistent-obj $1 2>/dev/null | \
        jq -r '[.inconsistents[].object.name] | sort | join(" ")'
}

#
# The Primary's copies of some of the objects are damaged, while the copies on
# the two replicas are intact (and identical). The Primary's copies should be
# outvoted, and then repaired from one of the replicas.
# One object is damaged on a replica, for comparison.
#
function TEST_repair_outvoted_primary() {
    local dir=$1
    local poolname=vote_pool

    create_vote_objects $dir $poolname || return 1
    local pg=$(get_pg $poolname VOBJ-xattr)
    local primary=$(get_primary $poolname VOBJ-xattr)
    damage_vote_objects $dir $poolname || return 1

    pg_deep_scrub $pg || return 1
    test "$(list_inconsistent_names $pg)" = "VOBJ-data VOBJ-omap VOBJ-replica VOBJ-xattr" || return 1
    rados list-inconsistent-obj $pg > $dir/json || return 1
    # The copies that differ from the recorded digests are those on the Primary
    test "$(jq -r '[.inconsistents[].shards[] | select(.errors | length > 0) | .osd] | unique | join(" ")' \
        $dir/json)" = "$primary" || return 1

    repair $pg || return 1
    wait_for_objects_repaired $pg 4 || return 1
    wait_for_clean || return 1
    verify_vote_objects $dir $poolname || return 1

    pg_deep_scrub $pg || return 1
    test "$(count_inconsistent $pg)" = "0" || return 1
    ! ceph pg $pg query | jq -r .state | grep -q inconsistent || return 1
}

#
# As above, but with the repair performed automatically by a periodic scrub:
# - once by a deep scrub, and
# - once following a shallow scrub. That one can only detect the damaged
#   xattrs, and should be followed by a deep scrub, which repairs all objects.
#
# The repair is confirmed by another scrub, that is initiated by the OSD. The
# test does not request any.
#
function TEST_auto_repair_outvoted_primary() {
    local dir=$1
    local poolname=vote_pool

    create_vote_objects $dir $poolname || return 1
    local pg=$(get_pg $poolname VOBJ-xattr)
    local primary=$(get_primary $poolname VOBJ-xattr)

    local cmd
    for cmd in schedule-deep-scrub schedule-scrub ; do
        # no scrub should find only some of the damages
        ceph config set osd osd_scrub_auto_repair false || return 1
        damage_vote_objects $dir $poolname || return 1
        ceph config set osd osd_scrub_auto_repair true || return 1
        wait_for_output "^true$" get_config osd $primary osd_scrub_auto_repair || return 1

        local last_scrub=$(get_last_scrub_stamp $pg)
        local repaired=$(query_pg $pg '.info.stats.stat_sum.num_objects_repaired')
        ceph pg $pg $cmd || return 1
        wait_for_scrub $pg "$last_scrub" || return 1
        wait_for_repair_confirmed $pg || return 1
        wait_for_objects_repaired $pg $((repaired + 4)) || return 1
        verify_vote_objects $dir $poolname || return 1
    done
}

# Is there no way to read the object? (reading a damaged object fails. It
# should not hang)
function verify_unreadable() {
    local dir=$1
    local poolname=$2
    local objname=$3
    local rc=0

    timeout 60 rados --pool $poolname get $objname $dir/readback || rc=$?
    if test $rc = 0 || test $rc = 124 ; then
        echo "reading $poolname/$objname: unexpected result $rc"
        return 1
    fi
}

# The errors listed for the copy of an object on a specific OSD
function get_shard_errors() {
    local pg=$1
    local objname=$2
    local osd=$3
    rados list-inconsistent-obj $pg | \
        jq -r ".inconsistents[] | select(.object.name == \"$objname\") |
               .shards[] | select(.osd == $osd) | .errors | sort | join(\" \")"
}

#
# The data of the only remaining copy of an object does not match the digest
# recorded for it. There is no way to tell which of the two is wrong:
# - the copy should not be used to 'repair' the other ones, and
# - the recorded digest should not be modified to match the data.
#
# On the other hand - two copies that agree with each other are considered
# correct, even if not matching the digest.
#
function TEST_no_repair_from_sole_copy() {
    local dir=$1
    local poolname=sole_pool
    local poolname1=size1_pool
    local osd

    run_mon $dir a --osd_pool_default_size=3 --mon_allow_pool_size_one=true || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in 0 1 2 ; do
        run_crimson_osd $dir $osd --osd_objectstore=seastore || return 1
    done
    create_pool $poolname 1 1 || return 1
    create_pool $poolname1 1 1 || return 1
    ceph osd pool set $poolname1 size 1 --yes-i-really-mean-it || return 1
    wait_for_clean || return 1

    # the original and the 'bad' data are of the same size
    echo original > $dir/ORIGINAL
    echo modified > $dir/MODIFIED
    rados --pool $poolname put OBJ-sole $dir/ORIGINAL || return 1
    rados --pool $poolname put OBJ-two $dir/ORIGINAL || return 1
    rados --pool $poolname1 put OBJ-size1 $dir/ORIGINAL || return 1

    # have the digests recorded in the objects' metadata
    ceph config set osd osd_deep_scrub_update_digest_min_age 0 || return 1
    local pg=$(get_pg $poolname OBJ-sole)
    local pg1=$(get_pg $poolname1 OBJ-size1)
    pg_deep_scrub $pg || return 1
    pg_deep_scrub $pg1 || return 1

    local -a osds=($(get_osds $poolname OBJ-sole))
    local primary=$(get_primary $poolname OBJ-sole)
    local primary1=$(get_primary $poolname1 OBJ-size1)
    # the first replica has a 'modified' OBJ-two. The second one - no OBJ-two
    local replica1=$(get_not_primary $poolname OBJ-sole)
    local replica2
    for osd in ${osds[@]} ; do
        if test $osd != $primary && test $osd != $replica1 ; then
            replica2=$osd
        fi
    done

    for osd in 0 1 2 ; do
        stop_osd_for_tool $dir $osd || return 1
        case $osd in
        $primary)
            _objectstore_tool_nodown $dir $osd OBJ-sole set-bytes $dir/MODIFIED || return 1
            _objectstore_tool_nodown $dir $osd OBJ-two set-bytes $dir/MODIFIED || return 1
            ;;
        $replica1)
            _objectstore_tool_nodown $dir $osd OBJ-sole remove || return 1
            _objectstore_tool_nodown $dir $osd OBJ-two set-bytes $dir/MODIFIED || return 1
            ;;
        $replica2)
            _objectstore_tool_nodown $dir $osd OBJ-sole remove || return 1
            _objectstore_tool_nodown $dir $osd OBJ-two remove || return 1
            ;;
        esac
        if test $osd = $primary1 ; then
            _objectstore_tool_nodown $dir $osd OBJ-size1 set-bytes $dir/MODIFIED || return 1
        fi
        restart_osd_after_tool $dir $osd || return 1
    done
    verify_unreadable $dir $poolname OBJ-sole || return 1
    verify_unreadable $dir $poolname1 OBJ-size1 || return 1

    # Try to repair: once by request, then by a periodic scrub
    local mode
    for mode in request periodic ; do
        if test $mode = request ; then
            repair $pg || return 1
        else
            ceph config set osd osd_scrub_auto_repair true || return 1
            wait_for_output "^true$" get_config osd $primary osd_scrub_auto_repair || return 1
            local last_scrub=$(get_last_scrub_stamp $pg)
            ceph pg $pg schedule-deep-scrub || return 1
            wait_for_scrub $pg "$last_scrub" || return 1
        fi
        wait_for_output "^active[+]clean[+]inconsistent[+]failed_repair$" query_pg $pg .state || return 1

        test "$(list_inconsistent_names $pg)" = "OBJ-sole" || return 1
        test "$(get_shard_errors $pg OBJ-sole $primary)" = "data_digest_mismatch_info" || return 1
        test "$(get_shard_errors $pg OBJ-sole $replica1)" = "missing" || return 1
        test "$(get_shard_errors $pg OBJ-sole $replica2)" = "missing" || return 1
        verify_unreadable $dir $poolname OBJ-sole || return 1

        # OBJ-two was repaired
        rados --pool $poolname get OBJ-two $dir/readback || return 1
        cmp $dir/MODIFIED $dir/readback || return 1
    done

    # The single-copy pool. The damaged object is not listed as inconsistent, as
    # there are no other copies to compare it to. But it should not be 'fixed'.
    repair $pg1 || return 1
    verify_unreadable $dir $poolname1 OBJ-size1 || return 1

    # Verify directly that the sole copy was not duplicated (OBJ-two should
    # be there)
    for osd in $replica1 $replica2 ; do
        stop_osd_for_tool $dir $osd || return 1
        _objectstore_tool_nodown $dir $osd OBJ-two list-attrs || return 1
        ! _objectstore_tool_nodown $dir $osd OBJ-sole list-attrs || return 1
    done
}

# Print the full (JSON) name of the clone of an object, as listed by a specific
# (stopped) OSD. Fails if there is no such clone.
function get_clone_json() {
    local dir=$1
    local osd=$2
    local objname=$3
    _objectstore_tool_nodown $dir $osd --op list $objname | grep '"snapid":1,'
}

#
# The object-info or the snapset of the Primary's copy of an object is damaged.
# The Primary cannot load that copy. As a result, it cannot push the object to
# the replicas, and cannot recover the clones of the object. For such objects:
# - no copy, and no clone, should be 'repaired', and
# - the errors should be reported, and the PG flagged as 'failed_repair'. It
#   should not be stuck in 'recovering'.
# Other objects in the same PG should be repaired.
#
function TEST_no_repair_if_primary_unloadable() {
    local dir=$1
    local poolname=unloadable_pool
    local osd
    local objname

    run_mon $dir a --osd_pool_default_size=3 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    for osd in 0 1 2 ; do
        run_crimson_osd $dir $osd --osd_objectstore=seastore || return 1
    done
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    # The 'CL-' objects have a clone. The damaged part of the head is that
    # appearing in the name of the object.
    echo before-snap > $dir/BEFORE
    echo after-the-snap > $dir/AFTER
    for objname in CL-oi CL-snapset ; do
        rados --pool $poolname put $objname $dir/BEFORE || return 1
    done
    rados --pool $poolname mksnap snap1 || return 1
    for objname in CL-oi CL-snapset OBJ-oi OBJ-snapset OBJ-good ; do
        rados --pool $poolname put $objname $dir/AFTER || return 1
        rados --pool $poolname setxattr $objname key1 val1 || return 1
    done
    local pg=$(get_pg $poolname OBJ-oi)
    local primary=$(get_primary $poolname OBJ-oi)
    local replica=$(get_not_primary $poolname OBJ-oi)
    pg_deep_scrub $pg || return 1
    test "$(count_inconsistent $pg)" = "0" || return 1

    # A replica: three damaged copies, and a missing clone
    echo -n bad-val > $dir/bad-val
    local clone
    stop_osd_for_tool $dir $replica || return 1
    for objname in OBJ-oi OBJ-snapset OBJ-good ; do
        _objectstore_tool_nodown $dir $replica $objname set-attr _key1 $dir/bad-val || return 1
    done
    clone=$(get_clone_json $dir $replica CL-snapset) || return 1
    _objectstore_tool_nodown $dir $replica "$clone" remove || return 1
    restart_osd_after_tool $dir $replica || return 1

    # The Primary: four heads that cannot be loaded, and a missing clone
    stop_osd_for_tool $dir $primary || return 1
    clone=$(get_clone_json $dir $primary CL-oi) || return 1
    _objectstore_tool_nodown $dir $primary "$clone" remove || return 1
    for objname in CL-oi OBJ-oi ; do
        _objectstore_tool_nodown $dir $primary --head $objname rm-attr _ || return 1
    done
    for objname in CL-snapset OBJ-snapset ; do
        _objectstore_tool_nodown $dir $primary --head $objname set-attr snapset $dir/bad-val || return 1
    done
    restart_osd_after_tool $dir $primary || return 1
    local up_from=$(get_osd_up_from $primary)

    repair $pg || return 1
    # OBJ-good is repaired, which is followed by a confirming scrub
    wait_for_output "^active[+]clean[+]inconsistent[+]failed_repair$" query_pg $pg .state || return 1
    wait_for_objects_repaired $pg 1 || return 1
    # (each of the CL- objects is listed twice: the head and the clone)
    test "$(list_inconsistent_names $pg)" = \
        "CL-oi CL-oi CL-snapset CL-snapset OBJ-oi OBJ-snapset" || return 1
    test "$(get_shard_errors $pg OBJ-oi $primary)" = "info_missing" || return 1
    test "$(get_shard_errors $pg OBJ-snapset $primary)" = "snapset_corrupted" || return 1
    # the Primary was not restarted
    test "$(get_osd_up_from $primary)" = "$up_from" || return 1

    # Verify directly that nothing was modified, except for OBJ-good
    stop_osd_for_tool $dir $replica || return 1
    for objname in OBJ-oi OBJ-snapset ; do
        test "$(_objectstore_tool_nodown $dir $replica $objname get-attr _key1)" = "bad-val" || return 1
    done
    test "$(_objectstore_tool_nodown $dir $replica OBJ-good get-attr _key1)" = "val1" || return 1
    ! get_clone_json $dir $replica CL-snapset || return 1
    get_clone_json $dir $replica CL-oi || return 1
    stop_osd_for_tool $dir $primary || return 1
    ! get_clone_json $dir $primary CL-oi || return 1
    get_clone_json $dir $primary CL-snapset || return 1
}

#
# Test periodic scrub with deep-scrub errors
# Adapted from osd-scrub-repair.sh for Crimson
#
function TEST_periodic_scrub_replicated() {
    local dir=$1
    local poolname=psr_pool
    local objname=POBJ

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0"
    run_crimson_osd $dir 0 $ceph_osd_args --osd_objectstore=seastore || return 1
    run_crimson_osd $dir 1 $ceph_osd_args --osd_objectstore=seastore || return 1
    create_rbd_pool || return 1
    wait_for_clean || return 1

    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    local osd=0
    add_something $dir $poolname $objname scrub || return 1
    local primary=$(get_primary $poolname $objname)
    local pg=$(get_pg $poolname $objname)

    # Add deep-scrub only error
    local payload=UVWXYZ
    echo $payload > $dir/CORRUPT
    # Uses $ceph_osd_args for osd restart
    objectstore_tool $dir $osd $objname set-bytes $dir/CORRUPT || return 1

    # No scrub information available, so expect failure
    set -o pipefail
    !  rados list-inconsistent-obj $pg | jq '.' || return 1
    set +o pipefail

    pg_deep_scrub $pg || return 1

    # Make sure bad object found
    rados list-inconsistent-obj $pg | jq '.' | grep -q $objname || return 1

    flush_pg_stats
    local last_scrub=$(get_last_scrub_stamp $pg)
    # Fake a scheduled deep scrub
    ceph pg $pg schedule-scrub || return 1
    # Wait for schedule regular scrub
    wait_for_scrub $pg "$last_scrub"

    # It needed to be upgraded
    # update 2024: the "upgrade" functionality has been removed
    grep -q "Deep scrub errors, upgrading scrub to deep-scrub" $dir/osd.${primary}.log || return 1

    # Bad object still known
    rados list-inconsistent-obj $pg | jq '.' | grep -q $objname || return 1

    # Can't upgrade with this set
    ceph osd set nodeep-scrub
    # Let the map change propagate to the Primary: the command only returns
    # after all of the OSD's PGs have advanced to the latest map
    ceph tell osd.$primary get_latest_osdmap || return 1

    # Fake a schedule scrub
    ceph pg $pg schedule-scrub || return 1
    # Wait for schedule regular scrub
    # to notice scrub and skip it
    TIMEOUT=30 wait_for_output "Regular scrub skipped" \
        grep -m1 "Regular scrub skipped due to deep-scrub errors and nodeep-scrub set" \
            $dir/osd.${primary}.log || return 1

    # Bad object still known
    rados list-inconsistent-obj $pg | jq '.' | grep -q $objname || return 1

    flush_pg_stats
    # Request a regular scrub and it will be done
    pg_scrub $pg
    grep -q "Regular scrub request, deep-scrub details will be lost" $dir/osd.${primary}.log || return 1

    # deep-scrub error is no longer present
    rados list-inconsistent-obj $pg | jq '.' | grep -qv $objname || return 1
}

function count_health_details() {
    ceph health detail | grep -c "$1"
}

function TEST_scrub_warning() {
    local dir=$1
    local poolname=psr_pool
    local objname=POBJ
    local scrubs=5
    local deep_scrubs=5
    local i1_day=86400
    local i7_days=$(calc $i1_day \* 7)
    local i14_days=$(calc $i1_day \* 14)
    local overdue=0.5
    local conf_overdue_seconds=$(calc $i7_days + $i1_day + \( $i7_days \* $overdue \) )
    local pool_overdue_seconds=$(calc $i14_days + $i1_day + \( $i14_days \* $overdue \) )

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 --mon_warn_pg_not_scrubbed_ratio=${overdue} --mon_warn_pg_not_deep_scrubbed_ratio=${overdue} || return 1
    run_crimson_osd $dir 0 --osd_objectstore=seastore --osd_scrub_backoff_ratio=0 || return 1

    for i in $(seq 1 $(expr $scrubs + $deep_scrubs))
    do
      create_pool $poolname-$i 1 1 --autoscale_mode=off || return 1
      if [ $i = "1" ];
      then
        ceph osd pool set $poolname-$i scrub_max_interval $i14_days || return 1
      fi
      if [ $i = $(expr $scrubs + 1) ];
      then
        ceph osd pool set $poolname-$i deep_scrub_interval $i14_days || return 1
      fi
    done
    wait_for_clean || return 1

    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1
    ceph config set global osd_scrub_interval_randomize_ratio 0 || return 1
    ceph config set global osd_deep_scrub_randomize_ratio 0 || return 1
    ceph config set global osd_scrub_max_interval ${i7_days} || return 1
    ceph config set global osd_deep_scrub_interval ${i7_days} || return 1

    for i in $(seq 1 $scrubs)
    do
      if [ $i = "1" ];
      then
        overdue_seconds=$pool_overdue_seconds
      else
        overdue_seconds=$conf_overdue_seconds
      fi
      ceph pg ${i}.0 schedule-scrub ${overdue_seconds} || return 1
    done

    for i in $(seq $(expr $scrubs + 1) $(expr $scrubs + $deep_scrubs))
    do
      if [ $i = "$(expr $scrubs + 1)" ];
      then
        overdue_seconds=$pool_overdue_seconds
      else
        overdue_seconds=$conf_overdue_seconds
      fi
      ceph pg ${i}.0 schedule-deep-scrub ${overdue_seconds} || return 1
    done
    flush_pg_stats
    # the last PGs to be modified are the deep-scrub ones
    wait_for_output "^${deep_scrubs}$" count_health_details "not deep-scrubbed since" || return 1

    ceph health
    ceph health detail
    ceph health | grep -q " pgs not deep-scrubbed in time" || return 1
    ceph health | grep -q " pgs not scrubbed in time" || return 1

    COUNT=$(ceph health detail | grep "not scrubbed since" | wc -l)

    if (( $COUNT != $scrubs && $COUNT != $(expr $scrubs+$deep_scrubs) )); then
      ceph health detail | grep "not scrubbed since"
      return 1
    fi
    COUNT=$(ceph health detail | grep "not deep-scrubbed since" | wc -l)
    if [ "$COUNT" != $deep_scrubs ]; then
      ceph health detail | grep "not deep-scrubbed since"
      return 1
    fi
}

# The number of PGs whose scrubbing was put off as 'noscrub' is set
function count_noscrub_delayed() {
    local osd=$1
    CEPH_ARGS='' ceph --format json daemon $(get_asok_path osd.$osd) dump_scrubs 2>/dev/null | \
        jq '[.. | objects | select(.level? == "shallow" and .last_issue? == "noscrub" and
             .eligible? == false)] | length'
}

#
# A scrub requested by the operator should run before the periodic ones
#
function TEST_request_scrub_priority() {
    local dir=$1
    local poolname=psr_pool
    local objname=POBJ
    local OBJECTS=64
    local PGS=8

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 "
    # The PGs that are not allowed to scrub due to the 'noscrub' are only
    # retried after this delay. Must be long enough for the requested scrub to
    # be the first one to start.
    ceph_osd_args+="--osd_scrub_retry_after_noscrub=20"
    run_crimson_osd $dir 0 $ceph_osd_args --osd_objectstore=seastore || return 1

    create_pool $poolname $PGS $PGS || return 1
    wait_for_clean || return 1

    local osd=0
    add_something $dir $poolname $objname noscrub || return 1
    local primary=$(get_primary $poolname $objname)
    local pg=$(get_pg $poolname $objname)
    poolid=$(ceph osd dump | grep "^pool.*[']${poolname}[']" | awk '{ print $2 }')

    local otherpgs
    local -A other_last_scrub
    for i in $(seq 0 $(expr $PGS - 1))
    do
        opg="${poolid}.${i}"
        if [ "$opg" = "$pg" ]; then
          continue
        fi
        otherpgs="${otherpgs}${opg} "
        other_last_scrub[$opg]=$(get_last_scrub_stamp $opg)
        # Fake a schedule scrub
        ceph pg $opg schedule-scrub || return 1
    done

    # Wait for all these PGs to be considered for scrubbing, and be delayed
    wait_for_output "^$(expr $PGS - 1)$" count_noscrub_delayed $osd || return 1

    # Force a shallow scrub and it will be done
    local last_scrub=$(get_last_scrub_stamp $pg)
    ceph pg $pg scrub || return 1

    ceph osd unset noscrub || return 1
    ceph osd unset nodeep-scrub || return 1

    wait_for_scrub $pg "$last_scrub" || return 1

    for opg in $otherpgs
    do
        wait_for_scrub $opg "${other_last_scrub[$opg]}" || return 1
    done

    # Verify that the requested scrub ran first
    # Crimson uses different log format: "PGScrubber::emit_scrub_result: scrub_finish"
    grep "PGScrubber::emit_scrub_result: scrub_finish" $dir/osd.${primary}.log | head -1 | grep -qF " pg[$pg(" || return 1
}

#
# TEST_corrupt_snapset_scrub_rep - Crimson adaptation
# Test corruption of snapset and scrub repair for replicated pools
#
function TEST_corrupt_snapset_scrub_rep() {
    local dir=$1
    local poolname=csr_pool
    local total_objs=2

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    run_crimson_osd $dir 0 --osd_objectstore=seastore || return 1
    run_crimson_osd $dir 1 --osd_objectstore=seastore || return 1
    create_rbd_pool || return 1
    wait_for_clean || return 1

    create_pool foo 1 || return 1
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    for i in $(seq 1 $total_objs) ; do
        objname=ROBJ${i}
        add_something $dir $poolname $objname || return 1

        rados --pool $poolname setomapheader $objname hdr-$objname || return 1
        rados --pool $poolname setomapval $objname key-$objname val-$objname || return 1
    done

    local pg=$(get_pg $poolname ROBJ1)
    local primary=$(get_primary $poolname ROBJ1)

    rados -p $poolname mksnap snap1
    echo -n head_of_snapshot_data > $dir/change

    for i in $(seq 1 $total_objs) ; do
        objname=ROBJ${i}

        # Alternate corruption between osd.0 and osd.1
        local osd=$(expr $i % 2)

        case $i in
        1)
          rados --pool $poolname put $objname $dir/change
          objectstore_tool $dir $osd --pgid $pg --head $objname clear-snapset corrupt || return 1
          ;;

        2)
          rados --pool $poolname put $objname $dir/change
          objectstore_tool $dir $osd --pgid $pg --head $objname clear-snapset corrupt || return 1
          ;;

        esac
    done
    rm $dir/change

    pg_scrub $pg

    rados list-inconsistent-pg $poolname > $dir/json || return 1
    # Check pg count
    test $(jq '. | length' $dir/json) = "1" || return 1
    # Check pgid
    test $(jq -r '.[0]' $dir/json) = $pg || return 1

    rados list-inconsistent-obj $pg > $dir/json || return 1

    jq "$jqfilter" << EOF | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/checkcsjson
{
  "epoch": 39,
  "inconsistents": [
    {
      "object": {
        "name": "ROBJ1",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 8
      },
      "errors": [
        "snapset_inconsistency"
      ],
      "union_shard_errors": [],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ1",
          "key": "",
          "snapid": -2,
          "hash": 1454963827,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "user_version": 8,
        "size": 21,
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x53acb008",
        "omap_digest": "0xffffffff",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 21,
          "snapset": {
            "seq": 1,
            "clones": [
              {
                "snap": 1,
                "size": 7,
                "overlap": "[]",
                "snaps": [
                  1
                ]
              }
            ]
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 21,
          "snapset": {
            "seq": 0,
            "clones": []
          }
        }
      ]
    },
    {
      "object": {
        "name": "ROBJ2",
        "nspace": "",
        "locator": "",
        "snap": "head",
        "version": 10
      },
      "errors": [
        "snapset_inconsistency"
      ],
      "union_shard_errors": [],
      "selected_object_info": {
        "oid": {
          "oid": "ROBJ2",
          "key": "",
          "snapid": -2,
          "hash": 2026323607,
          "max": 0,
          "pool": 3,
          "namespace": ""
        },
        "user_version": 10,
        "size": 21,
        "lost": 0,
        "flags": [
          "dirty",
          "omap",
          "data_digest"
        ],
        "truncate_seq": 0,
        "truncate_size": 0,
        "data_digest": "0x53acb008",
        "omap_digest": "0xffffffff",
        "expected_object_size": 0,
        "expected_write_size": 0,
        "alloc_hint_flags": 0,
        "manifest": {
          "type": 0
        },
        "watchers": {},
        "shard_versions": []
      },
      "shards": [
        {
          "osd": 0,
          "primary": false,
          "errors": [],
          "size": 21,
          "snapset": {
            "seq": 0,
            "clones": []
          }
        },
        {
          "osd": 1,
          "primary": true,
          "errors": [],
          "size": 21,
          "snapset": {
            "seq": 1,
            "clones": [
              {
                "snap": 1,
                "size": 7,
                "overlap": "[]",
                "snaps": [
                  1
                ]
              }
            ]
          }
        }
      ]
    }
  ]
}

EOF

    jq "$jqfilter" $dir/json | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/csjson
    multidiff $dir/checkcsjson $dir/csjson || test $getjson = "yes" || return 1
    if test $getjson = "yes"
    then
        jq '.' $dir/json > save6.json
    fi

    if test "$LOCALRUN" = "yes" && which jsonschema > /dev/null;
    then
      jsonschema -i $dir/json $CEPH_ROOT/doc/rados/command/list-inconsistent-obj.json || return 1
    fi

    ERRORS=0
    declare -a err_strings
    err_strings=()
    # Crimson uses ERRORDPP format instead of log_channel format
    err_strings[0]="ERROR.*PGScrubber::log_object_errors: 3.0 soid [0-9]*:.*:::ROBJ1:head : snapset inconsistent"
    err_strings[1]="ERROR.*PGScrubber::log_object_errors: 3.0 soid [0-9]*:.*:::ROBJ2:head : snapset inconsistent"
    err_strings[2]="ERROR.*PGScrubber::log_snapset_errors: scrub 3.0 [0-9]*:.*:::ROBJ1:1 : is an unexpected clone"
    err_strings[3]="ERROR.*PGScrubber::emit_scrub_result: 3.0 scrub : stat mismatch, got 3/4 objects, 1/2 clones, 3/4 dirty, 3/4 omap, 0/0 pinned, 0/0 hit_set_archive, 0/0 whiteouts, 49/56 bytes, 0/0 manifest objects, 0/0 hit_set_archive bytes."
    err_strings[4]="ERROR.*PGScrubber::emit_scrub_result: 3.0 scrub 0 missing, 2 inconsistent objects"
    err_strings[5]="ERROR.*PGScrubber::emit_scrub_result: 3.0 scrub 4 errors"

    for err_string in "${err_strings[@]}"
    do
        if ! grep -q "$err_string" $dir/osd.${primary}.log
        then
            echo "Missing log message '$err_string'"
            ERRORS=$(expr $ERRORS + 1)
        fi
    done

    if [ $ERRORS != "0" ];
    then
        echo "TEST FAILED WITH $ERRORS ERRORS"
        return 1
    fi

    ceph osd pool rm $poolname $poolname --yes-i-really-really-mean-it
}
#
# TEST_dual_store_replicated_cluster - Crimson adaptation
# Copied from osd-scrub-repair.sh with Crimson-specific modifications
#
function TEST_dual_store_replicated_cluster() {
    local dir=$1
    local poolname=csr_pool
    local total_objs=19
    local extr_dbg=1 # note: 3 and above leave some temp files around

    run_mon $dir a --osd_pool_default_size=2 || return 1
    apply_crimson_config || return 1
    run_mgr $dir x --mgr_stats_period=1 || return 1
    local ceph_osd_args="--osd-scrub-interval-randomize-ratio=0 --osd-deep-scrub-randomize-ratio=0 "
    ceph_osd_args+="--osd_scrub_backoff_ratio=0 --osd_stats_update_period_not_scrubbing=3 "
    ceph_osd_args+="--osd_stats_update_period_scrubbing=2 --osd_op_queue=wpq --osd_scrub_auto_repair=0 "
    for osd in $(seq 0 1)
    do
      run_crimson_osd $dir $osd $ceph_osd_args --osd_objectstore=seastore || return 1
    done

    create_rbd_pool || return 1
    wait_for_clean || return 1

    create_pool foo 1 || return 1
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    ceph osd pool set $poolname noscrub 1
    ceph osd pool set $poolname nodeep-scrub 1

    for i in $(seq 1 $total_objs) ; do
        objname=ROBJ${i}
        add_something $dir $poolname $objname || return 1

        rados --pool $poolname setomapheader $objname hdr-$objname || return 1
        rados --pool $poolname setomapval $objname key-$objname val-$objname || return 1
    done

    # Increase file 1 MB + 1KB
    dd if=/dev/zero of=$dir/new.ROBJ19 bs=1024 count=1025
    rados --pool $poolname put $objname $dir/new.ROBJ19 || return 1
    rm -f $dir/new.ROBJ19

    local pg=$(get_pg $poolname ROBJ0)
    local primary=$(get_primary $poolname ROBJ0)

    # Compute an old omap digest and save oi
    CEPH_ARGS='' ceph daemon $(get_asok_path osd.0) \
        config set osd_deep_scrub_update_digest_min_age 0
    CEPH_ARGS='' ceph daemon $(get_asok_path osd.1) \
        config set osd_deep_scrub_update_digest_min_age 0
    pg_deep_scrub $pg

    corrupt_replicated_objects $dir $poolname || return 1

    local pg=$(get_pg $poolname ROBJ0)

    ceph tell osd.\* injectargs -- --osd-max-object-size=1048576

    inject_eio rep data $poolname ROBJ11 $dir 0 || return 1 # shard 0 of [1, 0], osd.1
    inject_eio rep mdata $poolname ROBJ12 $dir 1 || return 1 # shard 1 of [1, 0], osd.0
    inject_eio rep data $poolname ROBJ13 $dir 0 || return 1 # shard 0 of [1, 0], osd.1

    # first sequence: the final shallow scrub should not override any of the deep errors
    pg_scrub $pg
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | python3 -c "$sortkeys" | jq '.'  > /tmp/WQR_1.json
    pg_scrub $pg
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | python3 -c "$sortkeys" | jq '.'  > /tmp/WQR_1b.json
    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/sh1_results.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > /tmp/WQR_1b_s.json

    pg_deep_scrub $pg
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | python3 -c "$sortkeys" | jq '.'  > /tmp/WQR_2.json
    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/dp_results.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > /tmp/WQR_2s.json

    pg_scrub $pg
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | python3 -c "$sortkeys" | jq '.'  > /tmp/WQR_3.json
    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | python3 -c "$sortkeys" > $dir/sh2_results.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > /tmp/WQR_3s.json

    diff -u $dir/dp_results.json $dir/sh2_results.json || return 1

    # inject a read error, which is a special case: the scrub encountering the read error
    # would override the previously collected shard info.
    inject_eio rep mdata $poolname ROBJ13 $dir 1 || return 1 # shard 1 of [1, 0], osd.0

    pg_deep_scrub $pg

    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | python3 -c "$sortkeys" | jq '.'  > /tmp/WQR_4.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > /tmp/WQR_4s_w13.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | \
        jq 'del(.inconsistents[] | select(.object.name == "ROBJ13"))' | \
        jq '.inconsistents' | python3 -c "$sortkeys" > /tmp/WQR_4s_wo13.json

    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > $dir/dpPart2_w13_results.json
    # Remove the entry with "name":"ROBJ13" from the $dir/d*_results.json
    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq 'del(.inconsistents[] | select(.object.name == "ROBJ13"))' | \
        jq '.inconsistents' | python3 -c "$sortkeys" > $dir/dpPart2_wo13_results.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > /tmp/WQR_4s.json

    pg_scrub $pg

    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | python3 -c "$sortkeys" | jq '.'  > /tmp/WQR_5.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | \
        python3 -c "$sortkeys" > /tmp/WQR_5s_w13.json
    (( extr_dbg >= 3 )) && rados list-inconsistent-obj $pg | jq "$jqfilter" | \
        jq 'del(.inconsistents[] | select(.object.name == "ROBJ13"))' |\
        jq '.inconsistents' | python3 -c "$sortkeys" > /tmp/WQR_5s_wo13.json

    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq '.inconsistents' | python3 -c "$sortkeys" > \
        $dir/sh2Part2_w13_results.json
    rados list-inconsistent-obj $pg | jq "$jqfilter" | jq 'del(.inconsistents[] | select(.object.name == "ROBJ13"))' |\
        jq '.inconsistents' | python3 -c "$sortkeys" > $dir/shPart2_wo13_results.json

    # the shallow scrub results should differ from the results of the deep
    # scrub preceding it, but the difference should be limited to ROBJ13
    diff -u $dir/dpPart2_w13_results.json $dir/sh2Part2_w13_results.json && return 1
    diff -u $dir/dpPart2_wo13_results.json $dir/shPart2_wo13_results.json || return 1

    ceph osd pool rm $poolname $poolname --yes-i-really-really-mean-it
    return 0
}

main osd-scrub-repair-crimson "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh osd-scrub-repair-crimson.sh"
# End: