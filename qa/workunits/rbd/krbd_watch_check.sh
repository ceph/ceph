#!/usr/bin/env bash
#
# The watches of mapped krbd images while the cluster changes under them: for
# the krbd thrash suite, with any thrasher that marks OSDs down, moves
# primaries, or splits and merges PGs.  The images carry no I/O, so the
# kernel client only keeps its watches (linger requests) alive: it has to
# send each one again when its PG's interval changes and ping it every
# osdkeepalive (5 s).  No krbd job looked at a watch between map and unmap
# except through an exclusive lock.
#
# Each round:
#  (1) every image is resized by the rbd CLI, and its block device must show
#      the new size within KRBD_WATCH_NOTIFY_SECS (120): the header-update
#      notify reached the kernel through its watch, or the kernel registered
#      the watch again and reread the header.  A watch that is linked to the
#      wrong PG or OSD gets no notify;
#  (2) within KRBD_WATCH_SETTLE_SECS (300) there must be a moment when every
#      image has a watch in the kernel's list (LINGER REQUESTS in debugfs)
#      that is registered with no error, linked to an OSD, in the image's
#      pool, on the OSD that "ceph osd map" names as the acting primary of
#      the header object and, where the kernel prints it, had a ping
#      answered in the last KRBD_WATCH_PING_MS (30000).
#
# At the end no watch may have timed out on its OSD (rbd "encountered watch
# error: -110"): the OSD had the watch and the client had not connected it
# again after an interval change.  Other watch errors are counted and
# printed: -107 follows when a PG stays down longer than the watch's
# timeout, and rbd registers the watch again.
#
# krbd workunit (sudo); runs for KRBD_WATCH_TIME_LIMIT (1200) seconds with
# KRBD_WATCH_IMAGES (8) images in KRBD_WATCH_POOL (rbd).

set -e
set -o pipefail

POOL=${KRBD_WATCH_POOL:-rbd}
NIMG=${KRBD_WATCH_IMAGES:-8}
LIMIT=${KRBD_WATCH_TIME_LIMIT:-1200}
NOTIFY_SECS=${KRBD_WATCH_NOTIFY_SECS:-120}
SETTLE_SECS=${KRBD_WATCH_SETTLE_SECS:-300}
PING_MS=${KRBD_WATCH_PING_MS:-30000}
IMG=krbd-watch-$$
declare -a DEVS HDRS

osdc() { sudo sh -c 'cat /sys/kernel/debug/ceph/*/osdc'; }

# The kernel's watches, from osdc on stdin, one per line:
#   <object> <osd, -1 for none> <pool id> <state> <ms since a ping was answered, or ->
# A linger request's line is tab-separated: its id, osdN, the PG, ..., the
# object, ..., and last W or N (watch or notify), C when committed, and the
# last error.  Kernels with the two timing fields print 13 fields, the
# second-last being the time since a ping was answered.
watch_lines() {
    awk -F'\t' '
        /^LINGER REQUESTS/ { f = 1; next }
        /^[A-Z][A-Z_ ]*$/ { f = 0 }
        f && $NF ~ /^W/ {
            obj = "-"
            for (i = 4; i < NF; i++)
                if ($i ~ /^rbd_header\./) { obj = $i; break }
            split($3, pg, ".")
            print obj, substr($2, 4), pg[1], $NF, (NF >= 13 ? $(NF - 1) : "-")
        }'
}

pool_id() {
    ceph osd pool ls detail -f json | python3 -c '
import json, sys
print([p["pool_id"] for p in json.load(sys.stdin) if p["pool_name"] == sys.argv[1]][0])' "$1"
}

acting_primary() {  # <object>
    ceph osd map "$POOL" "$1" -f json | python3 -c '
import json, sys
print(json.load(sys.stdin)["acting_primary"])'
}

watch_errors() { sudo dmesg | grep -c "encountered watch error: $1" || true; }

# What is wrong with the watches in <snapshot of watch_lines>; nothing if
# every image's watch is as it should be.
watches_wrong() {
    local snap=$1 i line obj osd pool state age prim
    for i in $(seq "$NIMG"); do
        line=$(grep "^${HDRS[$i]} " <<< "$snap" || true)
        if [ -z "$line" ]; then echo "$IMG-$i: no watch on ${HDRS[$i]}"; continue; fi
        if [ "$(wc -l <<< "$line")" -ne 1 ]; then echo "$IMG-$i: more than one watch on ${HDRS[$i]}"; continue; fi
        read -r obj osd pool state age <<< "$line"
        if [ "$state" != WC/0 ]; then echo "$IMG-$i: watch is $state, not WC/0"; continue; fi
        if [ "$osd" = -1 ]; then echo "$IMG-$i: watch is linked to no OSD"; continue; fi
        if [ "$pool" != "$POOL_ID" ]; then echo "$IMG-$i: watch is in pool $pool, the image in pool $POOL_ID"; continue; fi
        if [ "$age" != - ] && [ "$age" -gt "$PING_MS" ]; then
            echo "$IMG-$i: no ping answered for $age ms (osd.$osd)"
            continue
        fi
        prim=$(acting_primary "$obj")
        [ "$prim" = "$osd" ] || echo "$IMG-$i: watch is linked to osd.$osd, the acting primary of $obj is osd.$prim"
    done
}

wait_watches() {    # <round>
    local t0=$SECONDS wrong
    while :; do
        wrong=$(watches_wrong "$(osdc | watch_lines)")
        [ -z "$wrong" ] && { echo "round $1: $NIMG watches right after $((SECONDS - t0)) s"; return 0; }
        [ $((SECONDS - t0)) -ge "$SETTLE_SECS" ] && break
        sleep 3
    done
    echo "FAIL: round $1: the watches were never all right in $SETTLE_SECS s:"
    echo "$wrong"
    osdc | sed -n '/^LINGER REQUESTS/,/^BACKOFFS/p'
    ceph osd dump | grep -E "^epoch|^pool $POOL_ID |^osd\."
    return 1
}

wait_sizes() {      # <round> <MiB>
    local t0=$SECONDS want=$(($2 * 1024 * 1024)) i behind
    while :; do
        behind=
        for i in $(seq "$NIMG"); do
            [ "$(sudo blockdev --getsize64 "${DEVS[$i]}")" = "$want" ] || behind="$behind $IMG-$i"
        done
        [ -z "$behind" ] && { echo "round $1: $NIMG devices at $2 MiB after $((SECONDS - t0)) s"; return 0; }
        [ $((SECONDS - t0)) -ge "$NOTIFY_SECS" ] && break
        sleep 1
    done
    echo "FAIL: round $1: no new size in $NOTIFY_SECS s for:$behind (notify lost and watch not registered again?)"
    osdc | sed -n '/^LINGER REQUESTS/,/^BACKOFFS/p'
    return 1
}

cleanup() {
    local i
    set +e
    for i in $(seq "$NIMG"); do
        [ -n "${DEVS[$i]:-}" ] && sudo rbd device unmap "${DEVS[$i]}"
        rbd rm --no-progress "$POOL/$IMG-$i" > /dev/null 2>&1
    done
}

main() {
    local i round=0 mb end base110 n110 e
    POOL_ID=$(pool_id "$POOL")
    base110=$(watch_errors -110)
    trap cleanup EXIT
    for i in $(seq "$NIMG"); do
        rbd create --size 64M --image-feature layering "$POOL/$IMG-$i"
        DEVS[$i]=$(sudo rbd device map "$POOL/$IMG-$i")
        HDRS[$i]=rbd_header.$(rbd info --format json "$POOL/$IMG-$i" |
            python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])')
    done
    echo "$NIMG images mapped in pool $POOL (id $POOL_ID); watches:"
    osdc | watch_lines
    wait_watches 0

    end=$((SECONDS + LIMIT))
    while [ $SECONDS -lt $end ]; do
        round=$((round + 1))
        mb=$((64 + round * 4))
        for i in $(seq "$NIMG"); do
            rbd resize --no-progress --size "${mb}M" "$POOL/$IMG-$i"
        done
        wait_sizes $round $mb
        wait_watches $round
        sleep 10
    done

    for e in -107 -110; do echo "watch errors $e: $(watch_errors $e)"; done
    sudo dmesg | grep 'encountered watch error' | grep -v -e ': -107$' -e ': -110$' | sort | uniq -c || true
    n110=$(($(watch_errors -110) - base110))
    if [ "$n110" -gt 0 ]; then
        echo "FAIL: $n110 watches timed out on their OSD (watch error -110)"
        sudo dmesg | grep -B5 'encountered watch error: -110' | tail -40
        exit 1
    fi
    echo "OK: $round rounds"
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
    main "$@"
fi
