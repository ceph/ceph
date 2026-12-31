#!/usr/bin/env bash

source "$CEPH_ROOT/qa/standalone/ceph-helpers.sh"

function run() {
    local dir=$1
    shift
    export CEPH_MON_A="127.0.0.1:7580"
    export CEPH_MON_B="127.0.0.1:7581"
    export CEPH_MON_C="127.0.0.1:7582"
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON_A,$CEPH_MON_B,$CEPH_MON_C "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        setup "$dir" || return 1
        "$func" "$dir" || return 1
        teardown "$dir" || return 1
    done
}

function TEST_stretch_ok_to_stop_and_upgrade() {
    local dir=$1
    local pool=stretch-stop
    local pgid acting result

    run_mon "$dir" a --public-addr "$CEPH_MON_A" || return 1
    run_mon "$dir" b --public-addr "$CEPH_MON_B" || return 1
    run_mon "$dir" c --public-addr "$CEPH_MON_C" || return 1
    wait_for_quorum 300 3 || return 1
    ceph mon set election_strategy connectivity || return 1
    ceph mon add disallowed_leader c || return 1
    run_mgr "$dir" x || return 1
    for osd in 0 1 2 3; do
        run_osd "$dir" "$osd" --osd-mclock-skip-benchmark=true || return 1
    done

    for zone in iris pze; do
        ceph osd crush add-bucket "$zone" zone || return 1
        ceph osd crush move "$zone" root=default || return 1
        ceph osd crush add-bucket "rack-$zone" rack || return 1
        ceph osd crush move "rack-$zone" zone="$zone" || return 1
    done
    for osd in 0 1 2 3; do
        local zone=iris
        [ "$osd" -lt 2 ] || zone=pze
        ceph osd crush add-bucket "node-$osd" host || return 1
        ceph osd crush move "node-$osd" rack="rack-$zone" || return 1
        ceph osd crush move "osd.$osd" host="node-$osd" || return 1
    done
    ceph osd crush remove "$(hostname -s)" || return 1
    ceph mon set_location a zone=iris host=node-0 || return 1
    ceph mon set_location b zone=pze host=node-2 || return 1
    ceph mon set_location c zone=arbiter host=arbiter || return 1

    ceph osd getcrushmap -o "$dir/crushmap" || return 1
    crushtool --decompile "$dir/crushmap" -o "$dir/crushmap.txt" || return 1
    sed '/^# end crush map$/d' "$dir/crushmap.txt" > "$dir/crushmap-new.txt" || return 1
    cat >> "$dir/crushmap-new.txt" <<EOF
rule stretch_rule {
        id 1
        type replicated
        step take iris
        step chooseleaf firstn 2 type host
        step emit
        step take pze
        step chooseleaf firstn 2 type host
        step emit
}

# end crush map
EOF
    crushtool --compile "$dir/crushmap-new.txt" -o "$dir/crushmap.bin" || return 1
    ceph osd setcrushmap -i "$dir/crushmap.bin" || return 1
    ceph osd pool create "$pool" 1 1 stretch_rule || return 1
    ceph osd pool set "$pool" size 4 || return 1
    ceph osd pool set "$pool" min_size 2 || return 1
    ceph osd pool application enable "$pool" rados || return 1
    rados -p "$pool" put object "$dir/crushmap.bin" || return 1
    wait_for_clean || return 1
    pgid=$(get_pg "$pool" object) || return 1
    acting=$(get_osds "$pool" object) || return 1
    wait_for_pg_acting "$pgid" "$acting" clean || return 1

    result=$(ceph osd ok-to-stop 0 1 --format=json) || return 1
    echo "$result" | jq -e '.ok_to_stop == true' >/dev/null || return 1

    ceph mon enable_stretch_mode c stretch_rule zone || return 1
    wait_for_clean || return 1
    acting=$(get_osds "$pool" object) || return 1
    wait_for_pg_acting "$pgid" "$acting" clean || return 1
    ceph osd pool ls detail --format=json |
        jq -e --arg pool "$pool" '.[] | select(.pool_name == $pool) |
            .size == 4 and .min_size == 2 and .peering_crush_bucket_count == 2' \
        >/dev/null || return 1

    if ceph osd ok-to-stop 0 1 --format=json > "$dir/stop.json" 2> "$dir/stop.err"; then
        echo "both OSDs in iris were incorrectly considered safe" >&2
        return 1
    fi
    grep -F 'unsafe to stop' "$dir/stop.err" || return 1
    result=$(ceph osd ok-to-stop 0 --max 20 --format=json) || return 1
    echo "$result" | jq -e '.ok_to_stop == true and .osds == [0]' >/dev/null || return 1
    result=$(ceph osd ok-to-upgrade rack-iris 01.2.3-1234-g1234deed 20 --format=json) || return 1
    echo "$result" | jq -e '.ok_to_upgrade == true and
        (.osds_ok_to_upgrade | length) == 1' >/dev/null || return 1

    kill_daemons "$dir" KILL mon.b || return 1
    kill_daemons "$dir" KILL osd.2 || return 1
    kill_daemons "$dir" KILL osd.3 || return 1
    ceph osd down osd.2 osd.3 || return 1
    local ready=false
    for attempt in $(seq 1 120); do
        if ceph osd dump -f json |
            jq -e '.stretch_mode.degraded_stretch_mode == 1' >/dev/null &&
            ceph --format json pg dump pgs 2>/dev/null |
            jq -e --arg pgid "$pgid" '.pg_stats[] | select(.pgid == $pgid) |
                (.state | contains("active")) and
                (.avail_no_missing | sort) == ["0", "1"]' >/dev/null; then
            ready=true
            break
        fi
        sleep 2
    done
    [ "$ready" = true ] || { echo "degraded stretch PG did not become ready" >&2; return 1; }
    result=$(ceph osd ok-to-stop 0 --format=json) || return 1
    echo "$result" | jq -e '.ok_to_stop == true' >/dev/null || return 1
    if ceph osd ok-to-stop 0 1 > "$dir/degraded-stop.out" 2> "$dir/degraded-stop.err"; then
        echo "both remaining OSDs were incorrectly considered safe" >&2
        return 1
    fi
    grep -F 'unsafe to stop' "$dir/degraded-stop.err" || return 1
}

main mon-stretch-ok-to-stop "$@"
