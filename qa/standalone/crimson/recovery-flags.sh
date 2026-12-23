#!/usr/bin/env bash
# What an operator can do about the recovery of crimson OSDs: stop it with the
# osdmap flags norecover, nobackfill and norebalance, let it go on, and choose
# the PGs that come first with force-recovery and force-backfill.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/recovery-flags.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7374" # git grep '\<7374\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool
# One more than a PG has, so that there is one to move a copy to
OSDS="0 1 2 3"
# a test can have its own values of these
PG_NUM=1
OSD_ARGS=

# Crimson OSDs $OSDS and a pool with $PG_NUM PGs on three OSDs each. The type
# is replicated or erasure. Sets PG, to the one that has all objects if there
# is only one.
function setup_cluster() {
    local dir=$1
    local type=$2

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        run_store_osd $dir $id --debug-osd=20 $OSD_ARGS || return 1
    done
    if [ $type = erasure ]; then
        ceph osd erasure-code-profile set ecprofile k=2 m=1 \
            crush-failure-domain=osd || return 1
        create_pool $POOL $PG_NUM $PG_NUM erasure ecprofile || return 1
        ceph osd pool set $POOL allow_ec_overwrites true || return 1
    else
        create_pool $POOL $PG_NUM $PG_NUM replicated || return 1
        ceph osd pool set $POOL size 3 || return 1
    fi
    ceph osd pool set $POOL min_size 2 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
    PG=$(ceph osd map $POOL kept -f json | jq -r .pgid)
    for id in $OSDS; do
        mapfile -d '' -t "CMD_$id" < /proc/$(cat $dir/osd.$id.pid)/cmdline
    done
}

function start_osd() {
    local id=$1
    local -n cmd=CMD_$id
    "${cmd[@]}" &
    wait_for_osd up $id || return 1
}

function stop_osd() {
    local dir=$1
    local id=$2
    kill_daemons $dir KILL osd.$id || return 1
    ceph osd down $id || return 1
    wait_for_osd down $id || return 1
    wait_for_peered || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

# The data of the object <name> is in $dir/<name>.data.
function put_objects() {
    local dir=$1
    shift
    local name
    for name in "$@"; do
        dd if=/dev/urandom of=$dir/$name.data bs=1024 count=64 2>/dev/null
        if ! timeout 120 rados -p $POOL put $name $dir/$name.data; then
            echo "WRONG: cannot write $name"
            return 1
        fi
    done
}

function check_objects() {
    local dir=$1
    local result=0
    local file name
    for file in $dir/*.data; do
        name=$(basename $file .data)
        rm -f $dir/read
        if ! timeout 120 rados -p $POOL get $name $dir/read; then
            echo "WRONG $name: cannot read it"
            result=1
        elif ! cmp $file $dir/read; then
            echo "WRONG $name: not the right data"
            result=1
        fi
    done
    return $result
}

# write_many <number>: small objects, so that recovery has something to do
function write_many() {
    timeout 300 rados -p $POOL bench 240 write -b 4096 -t 32 \
        --max-objects $1 --no-cleanup --run-name many > /dev/null || return 1
}

# The state as the primary has it now. What 'ceph pg ls' shows is some
# seconds old.
function pg_state() {
    timeout 60 ceph pg $PG query 2>/dev/null | jq -r .state
}

# wait_for_pg_state <part of the state>
function wait_for_pg_state() {
    local i
    for ((i = 0; i < 60; i++)); do
        [[ "$(pg_state)" == *$1* ]] && return 0
        sleep 1
    done
    echo "WRONG: $PG is $(pg_state), and does not become $1"
    return 1
}

# osd_flag <set or unset> <flag>: until the primary of $PG knows it. The client
# has the new osdmap, and the OSD waits for that before it answers.
function osd_flag() {
    ceph osd $1 $2 || return 1
    timeout 60 rados -p $POOL stat kept > /dev/null || return 1
}

# how many objects of $PG have been recovered or backfilled
function recovered() {
    cat $1/osd.*.log |
        grep -c "\[$PG\(s[0-9]*\)\?(.*PGRecovery::on_global_recover: "
}

# stays_on_hold <dir> <part of the state>: nothing is recovered although the PG
# is in this state
function stays_on_hold() {
    local dir=$1
    local state=$2
    if ! wait_for_pg_state $state; then
        echo "WRONG: the flag does not stop it, or it never began"
        return 1
    fi
    # what was started before the flag came is finished
    sleep 5
    local before=$(recovered $dir)
    sleep 10
    local after=$(recovered $dir)
    echo "$before objects recovered, and $after ten seconds later"
    if [ $after != $before ]; then
        echo "WRONG: the flag does not stop it"
        return 1
    fi
    if [[ "$(pg_state)" != *$state* ]]; then
        echo "WRONG: the flag does not stop it, $PG is $(pg_state)"
        return 1
    fi
}

# go_on_for_a_moment <dir> <flag>: so that the flag comes in the middle of it
function go_on_for_a_moment() {
    local dir=$1
    local flag=$2
    local before=$(recovered $dir)
    osd_flag unset $flag || return 1
    osd_flag set $flag || return 1
    if [ $(recovered $dir) = $before ]; then
        echo "WRONG: $PG did not go on without $flag"
        return 1
    fi
    if [[ "$(pg_state)" == *clean* ]]; then
        echo "SETUP FAILED: all was done before the flag came"
        return 1
    fi
}

# norecover_test <dir> <pool type> <position of the OSD that misses writes>
function norecover_test() {
    local dir=$1
    local type=$2
    local position=$3

    # With so much to recover, the OSD would be left out of the acting set, or
    # not be the primary. No client would have to wait for it then.
    local OSD_ARGS="--osd-async-recovery-min-cost=100000000"
    OSD_ARGS+=" --osd-force-auth-primary-missing-objects=100000"
    setup_cluster $dir $type || return 1
    put_objects $dir kept || return 1
    # these two are not about recovery from the log
    ceph osd set nobackfill || return 1
    ceph osd set norebalance || return 1
    ceph osd set norecover || return 1
    local -a acting=($(get_osds $POOL kept))
    local id=${acting[$position]}
    echo "acting ${acting[*]}: osd.$id misses writes"
    stop_osd $dir $id || return 1
    write_many 4000 || return 1
    put_objects $dir missed1 missed2 missed3 || return 1
    start_osd $id || return 1
    stays_on_hold $dir recovering || return 1

    # A client does not have to wait. A write needs the object on all OSDs.
    local before=$(recovered $dir)
    check_objects $dir || return 1
    put_objects $dir missed1 || return 1
    if [ $(recovered $dir) = $before ]; then
        echo "SETUP FAILED: osd.$id did not miss missed1"
        return 1
    fi

    go_on_for_a_moment $dir norecover || return 1
    stays_on_hold $dir recovering || return 1
    osd_flag unset norecover || return 1
    wait_for_clean || return 1

    ceph osd unset nobackfill || return 1
    ceph osd unset norebalance || return 1
    without_each_osd $dir "${acting[*]}" check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_norecover_replicated() {
    norecover_test $1 replicated 1
}

function TEST_norecover_erasure() {
    norecover_test $1 erasure 1
}

# the primary recovers its own copies
function TEST_norecover_primary() {
    norecover_test $1 replicated 0
}

# backfill_test <dir> <pool type> <flag>: a copy moves to another OSD
function backfill_test() {
    local dir=$1
    local type=$2
    local flag=$3

    # small steps, so that there is time for the flag
    local OSD_ARGS="$SHORT_PG_LOG --osd-backfill-scan-min=4 --osd-backfill-scan-max=8"
    setup_cluster $dir $type || return 1
    write_many 8000 || return 1
    put_objects $dir kept $(seq -f obj%g 1 10) || return 1
    local -a acting=($(get_osds $POOL kept))
    echo "acting ${acting[*]}: moving a copy away from osd.${acting[1]}"
    ceph osd set $flag || return 1
    ceph osd out ${acting[1]} || return 1
    stays_on_hold $dir backfilling || return 1
    go_on_for_a_moment $dir $flag || return 1
    stays_on_hold $dir backfilling || return 1
    # on both sides of the place where it has stopped
    put_objects $dir $(seq -f obj%g 1 5) $(seq -f new%g 1 5) || return 1
    osd_flag unset $flag || return 1
    wait_until_moved $POOL ${acting[1]} || return 1
    without_each_osd $dir "$(get_osds $POOL kept)" check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_nobackfill_replicated() {
    backfill_test $1 replicated nobackfill
}

function TEST_nobackfill_erasure() {
    backfill_test $1 erasure nobackfill
}

function TEST_norebalance() {
    backfill_test $1 replicated norebalance
}

function TEST_norecover_stops_backfill() {
    backfill_test $1 erasure norecover
}

# norebalance is only for copies that move. One that is lost is replaced.
function TEST_norebalance_degraded() {
    local dir=$1

    local OSD_ARGS="$SHORT_PG_LOG"
    setup_cluster $dir erasure || return 1
    write_many 200 || return 1
    put_objects $dir kept $(seq -f obj%g 1 10) || return 1
    local -a acting=($(get_osds $POOL kept))
    echo "acting ${acting[*]}: osd.${acting[1]} is lost"
    ceph osd set norebalance || return 1
    stop_osd $dir ${acting[1]} || return 1
    ceph osd out ${acting[1]} || return 1
    if ! wait_until_moved $POOL ${acting[1]}; then
        echo "WRONG: norebalance stops the backfill of a degraded PG"
        return 1
    fi
    if [ $(recovered $dir) -lt 200 ]; then
        echo "SETUP FAILED: there was no backfill"
        return 1
    fi
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

# The flag comes and goes at any point of a backfill while clients write. The PG
# log is so short that they trim it past the start of each scan. Backfill has to
# get on nevertheless, but must not be done before the flag comes the last time.
function toggle_test() {
    local dir=$1
    local type=$2

    local OSD_ARGS="$SHORT_PG_LOG --osd-backfill-scan-min=4 --osd-backfill-scan-max=8"
    # so few slots that backfill has to wait for one
    OSD_ARGS+=" --crimson-osd-scheduler-concurrency=3"
    setup_cluster $dir $type || return 1
    write_many 12000 || return 1
    put_objects $dir kept $(seq -f obj%g 1 10) || return 1
    local -a acting=($(get_osds $POOL kept))
    ceph osd set nobackfill || return 1
    ceph osd out ${acting[1]} || return 1
    stays_on_hold $dir backfilling || return 1
    local before=$(recovered $dir)
    timeout 120 rados -p $POOL bench 30 write -b 4096 -t 4 --no-cleanup \
        --run-name more > /dev/null &
    local writer=$!
    local i
    for ((i = 0; i < 20; i++)); do
        osd_flag unset nobackfill || return 1
        osd_flag set nobackfill || return 1
        put_objects $dir obj$((i % 10 + 1)) || return 1
        if [[ "$(pg_state)" == *clean* ]]; then
            echo "SETUP FAILED: all was done when the flag came for the" \
                "$((i + 1)). time, this needs more objects"
            return 1
        fi
    done
    if ! wait $writer; then
        echo "WRONG: the clients could not write"
        return 1
    fi
    if [ $(recovered $dir) = $before ]; then
        echo "WRONG: $PG never went on without nobackfill"
        return 1
    fi
    stays_on_hold $dir backfilling || return 1
    osd_flag unset nobackfill || return 1
    wait_until_moved $POOL ${acting[1]} || return 1
    without_each_osd $dir "$(get_osds $POOL kept)" check_objects $dir || return 1
    # All OSDs must also have what the clients have created in the meantime.
    pg_deep_scrub $PG || return 1
    if ceph pg ls-by-pool $POOL | grep inconsistent; then
        echo "WRONG: the copies are not the same"
        rados list-inconsistent-obj $PG
        return 1
    fi
    no_osd_crashed $dir || return 1
}

function TEST_toggle_nobackfill_replicated() {
    toggle_test $1 replicated
}

function TEST_toggle_nobackfill_erasure() {
    toggle_test $1 erasure
}

# log_since <log> <size>: what an OSD has logged since its log had this size
function log_since() {
    tail -c +$(($2 + 1)) $1
}

# Backfill is stopped while the target scans its objects, and asks again when it
# goes on. Both answers are the same. The first one shows that the target has
# everything, so the PG is clean when the second one comes. The target is stopped
# in the middle of the first scan: when it goes on, the other scan is behind by
# what the first one had done.
function TEST_second_scan_answer_after_backfill() {
    local dir=$1

    # one scan is enough for the PG, and takes a while
    local OSD_ARGS="$SHORT_PG_LOG --osd-backfill-scan-min=20000 --osd-backfill-scan-max=20000"
    setup_cluster $dir replicated || return 1
    write_many 10000 || return 1
    put_objects $dir kept || return 1
    local -a acting=($(get_osds $POOL kept))
    local primary=${acting[0]} target=${acting[1]}
    echo "acting ${acting[*]}: osd.$target misses log entries, but no object"
    stop_osd $dir $target || return 1
    local i
    for ((i = 0; i < 10; i++)); do
        timeout 120 rados -p $POOL put gone $dir/kept.data || return 1
        timeout 120 rados -p $POOL rm gone || return 1
    done
    # the stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    osd_flag set nobackfill || return 1
    start_osd $target || return 1
    wait_for_pg_state backfilling || return 1

    local target_log=$dir/osd.$target.log primary_log=$dir/osd.$primary.log
    local target_size=$(stat -c %s $target_log)
    local primary_size=$(stat -c %s $primary_log)
    local target_pid=$(cat $dir/osd.$target.pid) mon_pid=$(cat $dir/mon.a.pid)
    osd_flag unset nobackfill &
    local unset=$!
    for ((i = 0; i < 1500; i++)); do
        grep -q "\[$PG(.*scan_for_backfill_replica: querying obj" \
            <(log_since $target_log $target_size) && break
        sleep 0.02
    done
    kill -STOP $target_pid || return 1

    local result=0
    if [ $i = 1500 ]; then
        echo "SETUP FAILED: osd.$target was not asked for its objects"
        result=1
    elif log_since $target_log $target_size |
            grep "\[$PG(.*ReplicaBackfillInterval filled, leaving" > /dev/null; then
        echo "SETUP FAILED: the first scan was over too soon"
        result=1
    fi
    wait $unset || result=1
    if [ $result = 0 ]; then
        { osd_flag set nobackfill && osd_flag unset nobackfill; } || result=1
        for ((i = 0; i < 150; i++)); do
            [ $(log_since $primary_log $primary_size |
                grep -c "\[$PG(.*do_request_replica_scan: target.osd=") -ge 2 ] && break
            sleep 0.2
        done
        if [ $i = 150 ]; then
            echo "SETUP FAILED: osd.$target was not asked a second time"
            result=1
        fi
    fi
    # When the PG is clean, the monitor gives it another acting set. The second
    # answer would be from before that, and be ignored for this reason.
    kill -STOP $mon_pid
    kill -CONT $target_pid
    if [ $result = 0 ]; then
        for ((i = 0; i < 120; i++)); do
            no_osd_crashed $dir > /dev/null || break
            [ $(log_since $primary_log $primary_size |
                grep -c "\[$PG(.*handle_scan_digest: ") -ge 2 ] && break
            sleep 0.5
        done
        sleep 3
    fi
    kill -CONT $mon_pid
    if ! no_osd_crashed $dir; then
        echo "WRONG: osd.$primary crashed at the answer to a backfill that has ended"
        return 1
    fi
    [ $result = 0 ] || return 1
    if ! log_since $primary_log $primary_size | awk '
            /enter Started\/Primary\/Active\/Clean/ && index($0, "['$PG'(") { clean = 1 }
            /handle_scan_digest: / && index($0, "['$PG'(") && ++answers == 2 {
                found = clean
            }
            END { exit !found }'; then
        echo "SETUP FAILED: the second answer did not come after the backfill"
        return 1
    fi
    ceph osd unset nodown || return 1
    wait_for_clean || return 1
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

# two_pgs_of_a_primary <state> <state>: a PG in each of them, and with the same
# primary
function two_pgs_of_a_primary() {
    local last= found= i
    for ((i = 0; i < 60; i++)); do
        found=$(timeout 60 ceph pg ls-by-pool $POOL -f json 2>/dev/null |
            jq -r --arg one $1 --arg two $2 '
                [.pg_stats[] | {pgid, primary: .acting_primary,
                                state: (.state | split("+"))}] as $pgs |
                first($pgs[] | select(.state | index($one)) as $a |
                      $pgs[] | select(.primary == $a.primary and
                                      (.state | index($two))) |
                      "\($a.pgid) \(.pgid)")')
        # the PGs do not report all at the same time
        if [ -n "$found" ] && [ "$found" = "$last" ]; then
            echo $found
            return 0
        fi
        last=$found
        sleep 3
    done
    return 1
}

# force_test <dir> <pool type> <recovery or backfill>
#
# An OSD recovers one PG at a time, and a flag stops that one. So all others of
# the same primary wait until one of them is forced.
function force_test() {
    local dir=$1
    local type=$2
    local what=$3

    local PG_NUM=32
    local OSD_ARGS="--osd-max-backfills=1"
    local running waiting flag
    if [ $what = recovery ]; then
        running=recovering waiting=recovery_wait flag=norecover
    else
        running=backfilling waiting=backfill_wait flag=nobackfill
        OSD_ARGS+=" $SHORT_PG_LOG"
    fi
    setup_cluster $dir $type || return 1
    put_objects $dir kept $(seq -f obj%g 1 10) || return 1
    ceph osd set $flag || return 1
    if [ $what = recovery ]; then
        stop_osd $dir 3 || return 1
        write_many 1000 || return 1
        start_osd 3 || return 1
    else
        write_many 1000 || return 1
        ceph osd out 3 || return 1
    fi

    local first second
    if ! read first second <<< "$(two_pgs_of_a_primary $running $waiting)" ||
            [ -z "$second" ]; then
        echo "SETUP FAILED: no PG is $waiting behind one that is $running"
        timeout 60 ceph pg ls-by-pool $POOL
        return 1
    fi
    echo "$first is $running, and $second has to wait for it"
    ceph pg force-$what $second || return 1
    PG=$second wait_for_pg_state forced_$what || return 1
    PG=$second wait_for_pg_state $running || return 1
    PG=$first wait_for_pg_state $waiting || return 1

    # The mgr does nothing as long as it does not know that the PG is forced.
    local i
    for ((i = 0; i < 60; i++)); do
        ceph pg cancel-force-$what $second || return 1
        sleep 1
        [[ "$(PG=$second pg_state)" == *forced_$what* ]] || break
    done
    if [ $i = 60 ]; then
        echo "WRONG: $second is still forced"
        return 1
    fi

    ceph osd pool force-$what $POOL || return 1
    PG=$first wait_for_pg_state forced_$what || return 1

    ceph osd unset $flag || return 1
    if [ $what = recovery ]; then
        wait_for_clean || return 1
    else
        wait_until_moved $POOL 3 || return 1
    fi
    if ceph pg ls-by-pool $POOL | grep forced_; then
        echo "WRONG: a PG that is clean is still forced"
        return 1
    fi
    check_objects $dir || return 1
    no_osd_crashed $dir || return 1
}

function TEST_force_recovery_replicated() {
    force_test $1 replicated recovery
}

function TEST_force_recovery_erasure() {
    force_test $1 erasure recovery
}

function TEST_force_backfill_replicated() {
    force_test $1 replicated backfill
}

function TEST_force_backfill_erasure() {
    force_test $1 erasure backfill
}

main recovery-flags "$@"
