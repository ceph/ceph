#!/usr/bin/env bash
#
# Copyright (C) 2026 IBM
#
# Author: Nitzan Mordechai <nmordech@ibm.com>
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

    export CEPH_MON="127.0.0.1:7188" # git grep '\<7188\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        run_mon $dir a || return 1
        # the period is checked every 5 ticks
        ceph config set mgr mgr_tick_period 1 || return 1
        run_mgr $dir x || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# the period that the mgr uses
function get_period() {
    ceph tell mgr.x config get mgr_stats_period | jq -r '.mgr_stats_period'
}

# the runtime override, or "null"
function get_override() {
    ceph tell mgr.x config diff | jq -r '.diff.mgr_stats_period.override'
}

function wait_for_value() {
    local getter=$1
    local expected=$2

    for ((i=0; i < 60; i++)); do
        test "$($getter)" = "$expected" && return 0
        sleep 1
    done
    return 1
}

# The queue length is always above -1, so no load is needed.
function wait_for_tuned() {
    local configured=$1
    local period

    ceph config set mgr mgr_stats_period_autotune_queue_threshold -1 || return 1
    for ((i=0; i < 60; i++)); do
        period=$(get_period)
        test -n "$period" && test "$period" -gt "$configured" && return 0
        sleep 1
    done
    return 1
}

function stop_load() {
    ceph config rm mgr mgr_stats_period_autotune_queue_threshold
}

function TEST_disable_while_tuned() {
    ceph config set mgr mgr_stats_period 7 || return 1
    wait_for_value get_period 7 || return 1
    wait_for_tuned 7 || return 1

    ceph config set mgr mgr_stats_period_autotune false || return 1
    wait_for_value get_override null || return 1
    wait_for_value get_period 7 || return 1

    ceph config set mgr mgr_stats_period 8 || return 1
    wait_for_value get_period 8 || return 1
}

function TEST_config_set_after_recovery() {
    wait_for_tuned 5 || return 1
    stop_load || return 1
    wait_for_value get_override null || return 1
    wait_for_value get_period 5 || return 1

    # autotune is still enabled
    ceph config set mgr mgr_stats_period 8 || return 1
    wait_for_value get_period 8 || return 1
}

function TEST_config_set_to_tuned_value() {
    wait_for_tuned 5 || return 1
    stop_load || return 1
    local tuned=$(get_period)
    ceph config set mgr mgr_stats_period $tuned || return 1

    wait_for_value get_override null || return 1
    wait_for_value get_period $tuned || return 1
}

function TEST_disable_keeps_operator_override() {
    wait_for_value get_period 5 || return 1
    ceph tell mgr.x config set mgr_stats_period 13 || return 1
    ceph config set mgr mgr_stats_period_autotune false || return 1
    # nothing should change, so there is no value to wait for
    sleep 5
    test "$(get_override)" = 13 || return 1
    test "$(get_period)" = 13 || return 1
}

main stats-period-autotune "$@"

# Local Variables:
# compile-command: "make -j4 && ../qa/run-standalone.sh stats-period-autotune.sh"
# End:
