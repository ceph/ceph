#!/usr/bin/env bash
#
# Kernel client: a sparse read must not come back as a hole when another read
# on the same OSD is cancelled.
#
# The kernel client receives sparse read replies through a sparse-read state
# per OSD session.  finish_request() used to reset that state for whichever
# request finished, from whatever context.  A read cancelled from its own
# task (an O_DIRECT reader killed while it waits) reset it under the reply
# that the OSD connection was receiving for another reader, which then
# completed with no extents: the whole read returned as zeros, without an
# error.
#
# Several readers read the same files with O_DIRECT, so that their requests
# go to the same OSDs and their replies queue on the same connections, while
# one reader after another is killed.  Every read that completes must match
# the file.  Needs a kernel client mount with "sparseread", so that every
# read is a sparse read.
#
# DURATION seconds of reading (default 240), READERS readers (default 8) of
# NFILES files (default 2) of SIZE bytes (default 4 MiB, one object each),
# KILL_INTERVAL seconds between kills (default 0.03).

set -e

DURATION=${DURATION:-240}
READERS=${READERS:-8}
NFILES=${NFILES:-2}
SIZE=${SIZE:-4194304}
KILL_INTERVAL=${KILL_INTERVAL:-0.03}

mnt=$(stat -c %m .)
grep " $mnt ceph " /proc/mounts | grep -q sparseread ||
    { echo "$mnt is not a kernel client mount with sparseread"; exit 1; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
dmesg_start=$(sudo dmesg | wc -l)

for f in $(seq 0 $((NFILES - 1))); do
    dd if=/dev/urandom of="$work/orig.$f" bs="$SIZE" count=1 status=none
    dd if="$work/orig.$f" of="file.$f" bs="$SIZE" count=1 oflag=direct status=none
done
sync

reader() {
    local r=$1 f=$(( $1 % NFILES )) end=$(( SECONDS + DURATION ))
    local reads=0 killed=0 errors=0 bad=0 zeros=0 rc
    while [ $SECONDS -lt $end ]; do
        dd if="file.$f" of="$work/read.$r" bs="$SIZE" count=1 iflag=direct status=none &
        echo $! > "$work/pid.$r"
        rc=0
        wait $! || rc=$?
        rm -f "$work/pid.$r"
        if [ $rc -gt 128 ]; then
            killed=$((killed + 1))
            continue
        fi
        reads=$((reads + 1))
        if [ $rc != 0 ]; then
            errors=$((errors + 1))
        elif ! cmp -s "$work/read.$r" "$work/orig.$f"; then
            bad=$((bad + 1))
            cmp -s -n "$SIZE" "$work/read.$r" /dev/zero && zeros=$((zeros + 1))
        fi
    done
    echo "$reads $killed $errors $bad $zeros" > "$work/result.$r"
}

killer() {
    local end=$(( SECONDS + DURATION )) pid
    while [ $SECONDS -lt $end ]; do
        sleep "$KILL_INTERVAL"
        pid=$(cat "$work/pid.$(( RANDOM % READERS ))" 2>/dev/null) || continue
        kill -9 "$pid" 2>/dev/null || true
    done
}

pids=
for r in $(seq 0 $((READERS - 1))); do
    reader "$r" &
    pids="$pids $!"
done
killer &
wait $pids
wait

reads=0 killed=0 errors=0 bad=0 zeros=0
for r in $(seq 0 $((READERS - 1))); do
    read -r n k e b z < "$work/result.$r"
    reads=$((reads + n)) killed=$((killed + k)) errors=$((errors + e))
    bad=$((bad + b)) zeros=$((zeros + z))
done
echo "reads $reads killed $killed errors $errors wrong $bad (all zeros $zeros)"

report=$(sudo dmesg | tail -n +"$((dmesg_start + 1))" | grep -E 'BUG:|KASAN|WARNING:' | head -20 || true)
if [ -n "$report" ]; then
    echo "kernel report:"
    echo "$report"
    exit 1
fi
[ "$reads" -gt 0 ] || { echo "no read completed"; exit 1; }
[ "$errors" = 0 ] || { echo "reads failed"; exit 1; }
[ "$bad" = 0 ] || { echo "reads returned wrong data"; exit 1; }
rm -f file.*
echo OK
