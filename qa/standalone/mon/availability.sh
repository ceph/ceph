#!/usr/bin/env bash
#
# Copyright (C) 2024 IBM <contact@ibm.com>
#
# Author: Shraddha Agrawal <shraddhaag@ibm.com> 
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

    export CEPH_MON="127.0.0.1:7124" # git grep '\<7124\>' : there must be only one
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

function TEST_availablity_score() {
    local dir=$1

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    run_osd $dir 1 || return 1
    run_osd $dir 2 || return 1
    
    ceph config set osd osd_recovery_delay_start 10000
    ceph config get osd.* osd_recovery_delay_start
    ceph osd pool create foo 64
    ceph osd pool set foo size 2 --yes-i-really-mean-it 

    WAIT_FOR_CLEAN_TIMEOUT=60 wait_for_clean
    ceph osd pool stats

    ceph -s 
    ceph health | grep HEALTH_OK || return 1
    # enable feature
    ceph config set mon enable_availability_tracking true

    # Retry up to 5 times for the pool to show up in availability-status
    AVAILABILITY_STATUS="$(wait_for_pool_availability_status foo 5 1)" || {
      echo "Failed: availability status not reported for pool foo after enabling (5 retries)"
      return 1
    }
    SCORE=$(echo "$AVAILABILITY_STATUS" | awk '{print $7}')
    IS_AVAILABLE=$(echo "$AVAILABILITY_STATUS" | awk '{print $8}')
    UPTIME_DURATION=$(echo "$AVAILABILITY_STATUS" | awk '{print $2}')
    UPTIME_SECONDS=$(( ${UPTIME_DURATION%[sm]} * (${UPTIME_DURATION: -1} == "m" ? 60 : 1) ))
    if [ $IS_AVAILABLE -ne 1 ]; then
      echo "Failed: Pool is not available in availabilty status"
      return 1
    fi

    # unset config option enable_availability_tracking to disable feature 
    ceph config set mon enable_availability_tracking false 
    AVAILABILITY_STATUS=$(ceph osd pool availability-status | grep -w "foo")
    if [ "$AVAILABILITY_STATUS" != "" ]; then
      echo "Failed: feature not disabled successfully."
      return 1
    fi
    sleep 120

    # try clearing availability score: should fail as feature is disabled 
    CLEAR_SCORE_RESPONSE=$(ceph osd pool clear-availability-status foo)
    if [ "$CLEAR_SCORE_RESPONSE" != "" ]; then
      echo "Failed: score clear attempted when feature is disabled"
      return 1
    fi

    # enable feature and check is score updated when it was off
    ceph config set mon enable_availability_tracking true 
    # Retry up to 5 times for the pool to show up in availability-status
    AVAILABILITY_STATUS="$(wait_for_pool_availability_status foo 5 1)" || {
      echo "Failed: availability status not reported for pool foo after enabling (5 retries)"
      return 1
    }
    UPTIME_DURATION=$(echo "$AVAILABILITY_STATUS" | awk '{print $2}')
    NEW_UPTIME_SECONDS=$(( ${UPTIME_DURATION%[sm]} * (${UPTIME_DURATION: -1} == "m" ? 60 : 1) ))
    if [ "$NEW_UPTIME_SECONDS" -gt $((UPTIME_SECONDS + 120)) ]; then
      echo "Failed: score is updated even when feature is disabled"
      return 1
    fi

    # write some objects
    for i in $(seq 1 10); do
      rados --pool foo put object_id$i /etc/group;
    done

    # kill OSD 0 
    kill_daemons $dir TERM osd.0 >&2 < /dev/null || return 1
    sleep 10
    ceph -s
    ceph osd pool availability-status

    #write more objects 
    for i in $(seq 1 20); do
      rados --pool foo put object_id$i /etc/group;
    done

    # bring osd 0 back up 
    activate_osd $dir 0 || return 1
    ceph -s
    ceph osd pool availability-status

    # kill osd 1
    kill_daemons $dir TERM osd.1 >&2 < /dev/null || return 1
    ceph -s
    ceph osd pool availability-status

    # wait for the availability score to be refreshed:
    # poll until the pool is unavailable and the score dropped
    sleep 10
    ceph -s
    for _ in {1..30}; do
      AVAILABILITY_STATUS=$(ceph osd pool availability-status | grep -w "foo")
      echo "$AVAILABILITY_STATUS"
      IS_AVAILABLE=$(echo "$AVAILABILITY_STATUS" | awk '{print $8}')
      NEW_SCORE=$(echo "$AVAILABILITY_STATUS" | awk '{print $7}')
      if [ $IS_AVAILABLE -eq 0 ] && (( $(echo "$NEW_SCORE < $SCORE" | bc -l) )); then
        break
      fi
      sleep 1
    done
    if [ $IS_AVAILABLE -ne 0 ]; then
      echo "Failed: Pool is available in availabilty status when unfound objects present"
      return 1
    fi
    if (( $(echo "$NEW_SCORE >= $SCORE" | bc -l) )); then
      echo "Failed: Availability score for the pool did not drop"
      return 1
    fi
    UPTIME_DURATION=$(echo "$AVAILABILITY_STATUS" | awk '{print $2}')
    UPTIME_SECONDS=$(( ${UPTIME_DURATION%[sm]} * (${UPTIME_DURATION: -1} == "m" ? 60 : 1) ))

    # reset availability score for pool foo 
    ceph osd pool clear-availability-status foo
    # the status shows the committed state, so the reset is visible only
    # after the next mgrstat commit: poll until the uptime is lower
    NEW_UPTIME_SECONDS=$UPTIME_SECONDS
    for _ in {1..30}; do
      AVAILABILITY_STATUS=$(ceph osd pool availability-status | grep -w "foo")
      echo "$AVAILABILITY_STATUS"
      NEW_UPTIME_DURATION=$(echo "$AVAILABILITY_STATUS" | awk '{print $2}')
      if [ -n "$NEW_UPTIME_DURATION" ]; then
        NEW_UPTIME_SECONDS=$(( ${NEW_UPTIME_DURATION%[sm]} * (${NEW_UPTIME_DURATION: -1} == "m" ? 60 : 1) ))
        if [ "$NEW_UPTIME_SECONDS" -lt "$UPTIME_SECONDS" ]; then
          break
        fi
      fi
      sleep 1
    done
    if [ "$NEW_UPTIME_SECONDS" -ge "$UPTIME_SECONDS" ]; then
      echo "Failed: Availability score for the pool did not drop after clearing"
      return 1
    fi
  
    echo "TEST PASSED"
    return 0
}

# The status must never go back in time. Each tick forces two Paxos commits
# of another service a few milliseconds apart: the first one comes more than
# pool_availability_update_interval after the last calculation, so its
# refresh also calculates; the second one only reloads the committed state.
# The status read after the second commit must not be older than the status
# read after the first one.
function TEST_availability_status_consistent() {
    local dir=$1

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 || return 1
    run_osd $dir 1 || return 1
    run_osd $dir 2 || return 1

    ceph config set osd osd_recovery_delay_start 10000
    ceph osd pool create foo 64
    ceph osd pool set foo size 2 --yes-i-really-mean-it

    WAIT_FOR_CLEAN_TIMEOUT=60 wait_for_clean
    ceph health | grep HEALTH_OK || return 1
    ceph config set mon enable_availability_tracking true
    wait_for_pool_availability_status foo || {
      echo "Failed: availability status not reported for pool foo after enabling"
      return 1
    }

    # make pool foo unavailable: write objects while osd.0 is down, so that
    # they are unfound after osd.1 is killed
    for i in $(seq 1 10); do
      rados --pool foo put object_id$i /etc/group;
    done
    kill_daemons $dir TERM osd.0 >&2 < /dev/null || return 1
    sleep 10
    for i in $(seq 1 20); do
      rados --pool foo put object_id$i /etc/group;
    done
    activate_osd $dir 0 || return 1
    kill_daemons $dir TERM osd.1 >&2 < /dev/null || return 1

    # use one client connection, so that the two commits of a tick are
    # only milliseconds apart
    python3 - <<'EOF'
import json, os, sys, time
import rados

c = rados.Rados(conffile='/dev/null',
                conf={'mon_host': os.environ['CEPH_MON'],
                      'auth_cluster_required': 'none',
                      'auth_service_required': 'none',
                      'auth_client_required': 'none'})
c.connect(timeout=30)

def cmd(d):
    ret, out, err = c.mon_command(json.dumps(d), b'')
    if ret != 0:
        print(f'Error: {d} ret={ret} {err}', flush=True)
        sys.exit(2)
    return out

def status():
    for p in json.loads(cmd({'prefix': 'osd pool availability-status',
                              'format': 'json'})):
        if p['pool'] == 'foo':
            return p
    print('Error: no status for pool foo', flush=True)
    sys.exit(2)

def short(p):
    return (f"available={p['available']} uptime={p['uptime']} "
            f"downtime={p['downtime']} num_failures={p['num_failures']}")

end = time.time() + 40
tick = 0
while time.time() < end:
    # more than pool_availability_update_interval (1s) since the last tick
    time.sleep(1.2)
    tick += 1
    cmd({'prefix': 'config-key set', 'key': 'availability-test/tick', 'val': str(tick)})
    x = status()
    cmd({'prefix': 'config-key set', 'key': 'availability-test/tick', 'val': str(tick)})
    y = status()
    print(f'tick {tick}: X: {short(x)} | Y: {short(y)}', flush=True)
    bad = []
    if x['available'] is False and y['available'] is True:
        bad.append('available went back from false to true')
    for k in ('uptime', 'downtime', 'num_failures'):
        if y[k] < x[k]:
            bad.append(f'{k} went back from {x[k]} to {y[k]}')
    if bad:
        print(f'Failed: availability status went back (tick {tick}): '
              + '; '.join(bad), flush=True)
        sys.exit(1)
c.shutdown()
EOF
    if [ $? -ne 0 ]; then
      return 1
    fi

    echo "TEST PASSED"
    return 0
}

function wait_for_pool_availability_status() {
    local pool="$1"

    for _ in {1..5}; do
        ceph osd pool availability-status | grep -w "$pool" && return 0
        sleep 1
    done
    return 1
}

main availability "$@"
