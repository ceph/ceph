#!/usr/bin/env bash

source "$CEPH_ROOT/qa/standalone/ceph-helpers.sh"

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7102"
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

function wait_pool_pg_num() {
    local pool=$1
    local expected=$2
    local i

    for i in $(seq 1 300); do
        local actual
        actual=$(ceph osd pool get "$pool" pg_num -f json |
            jq -r '.pg_num')
        if test "$actual" -eq "$expected"; then
            return 0
        fi
        sleep 1
    done
    return 1
}

function wait_pool_pg_target() {
    local pool=$1
    local expected=$2
    local i

    for i in $(seq 1 300); do
        local actual
        actual=$(ceph osd pool autoscale-status -f json |
            jq -r --arg pool "$pool" '.[] |
                select(.pool_name == $pool) | .pg_num_final')
        if test "$actual" -eq "$expected"; then
            return 0
        fi
        sleep 1
    done
    return 1
}

function create_hysteresis_pool() {
    local pool=$1

    ceph osd pool create "$pool" replicated || return 1
    ceph osd pool application enable "$pool" rados || return 1
    ceph osd pool set "$pool" size 3 || return 1
    ceph osd pool set "$pool" pg_autoscale_mode on || return 1
    ceph osd pool set "$pool" target_size_ratio 0.25 || return 1
    ceph osd pool set "$pool" pg_num_min 16 || return 1
    ceph osd pool set "$pool" pg_num_max 512 || return 1
}

function TEST_historical_asymmetry_converges() {
    local dir=$1
    local i
    local pool

    setup $dir || return 1
    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for i in $(seq 0 5); do
        run_osd $dir "$i" || return 1
    done

    ceph config set global mon_target_pg_per_osd 512 || return 1
    ceph config set mgr mgr/pg_autoscaler/sleep_interval 5 || return 1
    ceph mgr module enable pg_autoscaler || return 1

    create_hysteresis_pool fair_eq_rep_1 || return 1
    wait_pool_pg_num fair_eq_rep_1 512 || return 1
    wait_pool_pg_target fair_eq_rep_1 512 || return 1

    for i in 2 3 4; do
        pool=fair_eq_rep_$i
        create_hysteresis_pool "$pool" || return 1
        sleep 5
    done

    for i in 1 2 3 4; do
        pool=fair_eq_rep_$i
        wait_pool_pg_num "$pool" 256 || return 1
    done

    ceph osd pool autoscale-status -f json |
        tee "$dir/autoscale-status.json"

    for i in 1 2 3 4; do
        pool=fair_eq_rep_$i
        test "$(jq -r --arg pool "$pool" '.[] |
            select(.pool_name == $pool) | .pg_num' \
            "$dir/autoscale-status.json")" -eq 256 || return 1
    done

    teardown $dir || return 1
    echo "PASS: identical sequential pools converge to 256 PGs"
}

main pg-autoscaler-hysteresis "$@"
