#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# A replicated PG may have its last good copy beyond last_backfill.
# https://tracker.ceph.com/issues/74435

source "$CEPH_ROOT/qa/standalone/ceph-helpers.sh"

function run() {
    local dir=$1
    shift
    export CEPH_MON="127.0.0.1:7256"

    if [ "$#" -eq 0 ]; then
        set -- TEST_probe TEST_retry TEST_revert TEST_delete TEST_recovery_wait
    fi
    local test rc
    for test in "$@"; do
        export CEPH_ARGS
        CEPH_ARGS="--fsid=$(uuidgen) --mon-host=$CEPH_MON"
        CEPH_ARGS+=" --auth_cluster_required=none --auth_service_required=none --auth_client_required=none"
        CEPH_ARGS+=" --osd_min_pg_log_entries=5 --osd_max_pg_log_entries=10 --osd_pg_log_trim_min=1"
        setup "$dir" || return 1
        rc=0
        "$test" "$dir" || rc=$?
        teardown "$dir" || return 1
        [ "$rc" -eq 0 ] || return 1
    done
}

# PG queries can fail while the primary changes. Don't mistake an inactive
# PG or a stale mgr snapshot for completion of a peering interval.
function wait_for_layout() {
    local pg=$1 filter=$2 query
    local deadline=$((SECONDS + WAIT_FOR_CLEAN_TIMEOUT))
    while (( SECONDS < deadline )); do
        if query=$(timeout 10 ceph pg "$pg" query 2>/dev/null) &&
            jq -e "(.state | split(\"+\") | index(\"active\") != null) and ($filter)" \
                <<<"$query" >/dev/null; then
            return 0
        fi
        sleep 1
    done
    echo "Timed out waiting for $pg: $filter" >&2
    echo "$query" >&2
    ceph -s
    return 1
}

function stop_peer() {
    # main's ceph-osd can hang in prepare_to_stop; give TERM a short window
    # and fall back to KILL so the test does not wait ~6 minutes.
    kill_daemons "$1" TERM "osd.$2" "0.1 0.2 1 2 5 10" || \
        kill_daemons "$1" KILL "osd.$2" "0.1 0.2 1 2 5" || return 1
    ceph osd down "$2" || return 1
}

# Advance the log past the stopped peer's last_update. The layout checks
# below require actual backfill targets, not just a count of writes.
function advance_log() {
    local pool=$1 prefix=$2 file=$3 i
    for i in {1..32}; do
        timeout 30 rados -p "$pool" put "$prefix-$i" "$file" || return 1
    done
}

function check_probe() {
    local dir=$1 mode=$2 pool=probe pg a b c osd oid
    local missing='.info.stats.stat_sum.num_objects_missing_on_primary'
    local targets='(.backfill_targets // [] | map(tonumber) | sort)'

    run_mon "$dir" a || return 1
    run_mgr "$dir" x || return 1
    for osd in 0 1 2; do
        run_osd "$dir" "$osd" || return 1
    done
    ceph osd pool create "$pool" 1 1 replicated --autoscale-mode=off || return 1
    ceph osd pool set "$pool" size 3 || return 1
    ceph osd pool set "$pool" min_size 1 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
    pg=$(get_pg "$pool" updated) || return 1
    read -r a b c <<<"$(get_osds "$pool" updated)"
    test -n "$c" || return 1
    [[ $pg =~ ^[0-9]+[.]0$ ]] || return 1
    wait_for_layout "$pg" ".acting == [$a,$b,$c] and (.acting | sort) == [0,1,2]" || return 1

    echo old > "$dir/v1"
    echo new > "$dir/v2"
    timeout 30 rados -p "$pool" put updated "$dir/v1" || return 1
    ceph osd set nobackfill || return 1

    if [ "$mode" = probe ]; then
        # Both B and C receive V2 while A is down.
        stop_peer "$dir" "$a" || return 1
        wait_for_layout "$pg" ".acting == [$b,$c]" || return 1
    else
        # Make C a backfill target first. Later writes to C advance its
        # log but leave 'updated' at V1 and 'created' absent.
        stop_peer "$dir" "$c" || return 1
        wait_for_layout "$pg" ".acting == [$a,$b]" || return 1
        advance_log "$pool" first "$dir/v1" || return 1
        activate_osd "$dir" "$c" || return 1
        wait_for_layout "$pg" ".acting == [$a,$b] and $targets == [$c]" || return 1
        stop_peer "$dir" "$a" || return 1
        wait_for_layout "$pg" ".acting == [$b] and $targets == [$c]" || return 1
    fi

    for oid in updated created; do
        timeout 30 rados -p "$pool" put "$oid" "$dir/v2" || return 1
    done
    ceph osd set norecover || return 1
    activate_osd "$dir" "$a" || return 1
    wait_for_layout "$pg" ".acting[0] == $a and (.up | length) == 3 and $missing == 2" || return 1

    if [ "$mode" = probe ]; then
        stop_peer "$dir" "$c" || return 1
        wait_for_layout "$pg" ".acting == [$a,$b]" || return 1
        advance_log "$pool" first "$dir/v1" || return 1
        activate_osd "$dir" "$c" || return 1
    fi
    wait_for_layout "$pg" ".acting == [$a,$b] and $targets == [$c] and $missing == 2" || return 1

    # A can still write with min_size=1. Trim past B as well.
    stop_peer "$dir" "$b" || return 1
    wait_for_layout "$pg" ".acting == [$a] and $targets == [$c]" || return 1
    advance_log "$pool" second "$dir/v1" || return 1
    if [ "$mode" = revert ] || [ "$mode" = delete ]; then
        # Remove only the last V2 of 'updated' on stopped B. 'created'
        # must still recover from B in the very same PG.
        _objectstore_tool_nodown "$dir" "$b" --pgid "$pg" updated remove || return 1
    fi
    if [ "$mode" = recovery_wait ]; then
        # Raise the admission threshold above the maximum normal recovery
        # priority (253) before the primary requests its local reservation.
        set_config osd "$a" osd_min_recovery_priority 255 || return 1
    fi
    activate_osd "$dir" "$b" || return 1
    wait_for_layout "$pg" ".acting == [$a] and .up == [$a,$b,$c] and
        $targets == ([$b,$c] | sort) and $missing == 2 and
        ([.peer_info[] | select(.last_backfill == \"MIN\")] | length) == 2" || return 1

    # Force the stale/absent peer first so the retry path is deterministic.
    set_config osd "$a" osd_debug_feed_pullee "$c" || return 1
    ceph osd unset norecover || return 1
    if [ "$mode" = recovery_wait ]; then
        local action reply rc
        wait_for_layout "$pg" '(.state | split("+")) as $s |
            ($s | index("recovery_wait") != null) and
            ($s | index("recovering") == null)' || return 1
        timeout 30 ceph pg "$pg" list_unfound > "$dir/unfound" || return 1
        jq -e '.num_unfound == 2' "$dir/unfound" || return 1
        for action in delete revert; do
            # Exercise Objecter too. A timeout or an unrelated error
            # (e.g. outstanding missing queries) must not pass this check.
            rc=0
            reply=$(timeout 10 ceph pg "$pg" mark_unfound_lost "$action" 2>&1) || rc=$?
            if [[ $rc == 0 || $rc == 124 ||
                  $reply != *"Error EBUSY: backfill source probe pending for "* ]]; then
                echo "Expected EBUSY for $action, got $rc: $reply" >&2
                return 1
            fi
        done
        set_config osd "$a" osd_min_recovery_priority 0 || return 1
    fi
    if [ "$mode" = revert ] || [ "$mode" = delete ]; then
        wait_for_layout "$pg" "(.state | split(\"+\") | index(\"recovery_unfound\") != null)
            and $missing == 1" || return 1
        timeout 30 ceph pg "$pg" list_unfound > "$dir/unfound" || return 1
        jq -e --arg zero "0'0" '
            .num_unfound == 1 and .objects[0].oid.oid == "updated" and
            (.objects[0] | .locations == [] and .have and .need and
                .have != $zero and .need != .have)' "$dir/unfound" || return 1
        timeout 30 ceph pg "$pg" mark_unfound_lost "$mode" || return 1
    fi
    wait_for_layout "$pg" ".acting == [$a] and $missing == 0" || return 1
    timeout 30 ceph pg "$pg" list_unfound > "$dir/unfound" || return 1
    jq -e '.num_unfound == 0' "$dir/unfound" || return 1
    if [ "$mode" = retry ]; then
        # V2 alone would also pass if we accidentally picked B first.
        for oid in updated created; do
            grep -Eq "rejected backfill probe .*:${oid}:head .* from osd[.]$c([[:space:]]|$)" \
                "$dir/osd.$a.log" || return 1
        done
    fi

    # Require the original primary to survive lost handling and finish backfill.
    ceph osd unset nobackfill || return 1
    ceph osd unset noout || return 1
    wait_for_layout "$pg" ".acting == [$a,$b,$c] and
        (.state | split(\"+\") | index(\"clean\") != null)" || return 1
    timeout 30 rados -p "$pool" get created "$dir/read" || return 1
    cmp "$dir/v2" "$dir/read" || return 1
    if [ "$mode" = delete ]; then
        timeout 30 rados -p "$pool" ls > "$dir/objects" || return 1
        grep -Fxq created "$dir/objects" || return 1
        ! grep -Fxq updated "$dir/objects" || return 1
    else
        timeout 30 rados -p "$pool" get updated "$dir/read" || return 1
        if [ "$mode" = revert ]; then
            cmp "$dir/v1" "$dir/read" || return 1
        else
            cmp "$dir/v2" "$dir/read" || return 1
        fi
    fi
}

function TEST_probe()  { check_probe "$1" probe; }
function TEST_retry()  { check_probe "$1" retry; }
function TEST_revert() { check_probe "$1" revert; }
function TEST_delete() { check_probe "$1" delete; }
function TEST_recovery_wait() { check_probe "$1" recovery_wait; }

main osd-backfill-unfound.sh "$@"
