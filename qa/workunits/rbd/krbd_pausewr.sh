#!/usr/bin/env bash
#
# A krbd write held by "ceph osd set pause" must stay held until the pause
# is lifted, whatever else happens meanwhile: here OSDs are thrashed, so PGs
# go inactive, their OSDs back this client off (osd backoff on peering) and
# lift the backoffs again while the pause is on.
#
# Writers and readers do O_DIRECT I/O on a mapped image in the background.
# Every PERIOD seconds the pause is set (reads and writes); once the client's
# own osdmap shows it (debugfs), PROBES more writes are issued, each to a
# block of its own, and the pause stays on for HOLD seconds.  None of these
# may end before the pause is lifted: the kernel holds them unsent.  (The
# background I/O is not checked: a request sent before the client saw the
# pause may end during it, an OSD had it already.)  Requests in flight when
# the pause starts, to PGs that go inactive, are what the OSDs back off; when
# such a backoff is lifted, every request of the client in its range is
# resent, and a held one must not be.

set -e
set -o pipefail

POOL=${POOL:-rbd}
IMAGE=${IMAGE:-krbd-pausewr-$$}
SIZE_MB=${SIZE_MB:-1024}
WRITERS=${WRITERS:-2}
PROBES=${PROBES:-32}
READERS=${READERS:-4}
DURATION=${DURATION:-1200}
PERIOD=${PERIOD:-30}
HOLD=${HOLD:-90}
LOG=$(mktemp -d)
PIDS=()

cleanup() {
    set +e
    ceph osd unset pause
    for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
    wait
    [ -n "${DEV:-}" ] && sudo rbd device unmap "$DEV"
    rm -rf "$LOG"
}
trap cleanup EXIT

now() { date +%s.%N; }

# true once every libceph client on this host has pausewr (0x8) in its osdmap
client_paused() {
    local f flags
    flags=$(sudo sh -c 'head -qn1 /sys/kernel/debug/ceph/*/osdmap' |
                sed -n 's/.*flags \(0x[0-9a-f]*\).*/\1/p')
    [ -n "$flags" ] || return 1
    for f in $flags; do
        (( f & 0x8 )) || return 1
    done
}

write_block() {   # <block> <tag>
    printf '%s block %d at %s\n' "$2" "$1" "$(now)" |
        dd of="$DEV" bs=4096 seek="$1" count=1 conv=sync oflag=direct status=none
}

writer() {
    while :; do
        write_block $(( (RANDOM << 15 | RANDOM) % (SIZE_MB * 256) )) writer
    done
}

probe() {   # <log> <block>: one line: <issued> <ended> <block> <rc>
    local t0 rc=0
    t0=$(now)
    write_block "$2" probe || rc=$?
    echo "$t0 $(now) $2 $rc" >> "$1"
}

reader() {
    while :; do
        dd if="$DEV" of=/dev/null bs=4096 skip=$(( (RANDOM << 15 | RANDOM) % (SIZE_MB * 256) )) \
            count=1 iflag=direct status=none
    done
}

mountpoint -q /sys/kernel/debug || sudo mount -t debugfs none /sys/kernel/debug

rbd create --size "${SIZE_MB}M" "$POOL/$IMAGE"
DEV=$(sudo rbd device map "$POOL/$IMAGE")
sudo chmod 666 "$DEV"
for n in $(seq "$WRITERS"); do writer "$n" & PIDS+=($!); done
for n in $(seq "$READERS"); do reader & PIDS+=($!); done

pauses=0 held=0 bad=0
end=$((SECONDS + DURATION))
while (( SECONDS < end )); do
    sleep "$PERIOD"
    ceph osd set pause
    for _ in $(seq 120); do client_paused && break; sleep 1; done
    client_paused || { echo "the client's osdmap does not show the pause"; exit 1; }
    pauses=$((pauses + 1))
    plog=$LOG/probes.$pauses
    : > "$plog"
    p=$(now)
    for n in $(seq "$PROBES"); do
        probe "$plog" $(( (RANDOM << 15 | RANDOM) % (SIZE_MB * 256) )) &
    done
    sleep "$HOLD"
    u=$(now)
    ceph osd unset pause
    wait_end=$((SECONDS + 300))
    while [ "$(wc -l < "$plog")" -lt "$PROBES" ] && (( SECONDS < wait_end )); do
        sleep 1
    done
    if [ "$(wc -l < "$plog")" -lt "$PROBES" ]; then
        echo "pause $pauses: only $(wc -l < "$plog") of $PROBES writes issued while paused ended in the 300 s after it"
        bad=$((bad + 1))
    fi
    if awk -v u="$u" '$2 < u || $4 != 0 { print; f = 1 } END { exit !f }' "$plog"; then
        echo "pause $pauses ($p .. $u): writes issued while paused ended before the pause was lifted, or failed (above)"
        bad=$((bad + 1))
    fi
    held=$((held + $(wc -l < "$plog")))
done

echo "$pauses pauses, $held writes issued while paused, $bad pauses with a write that was not held"
[ "$pauses" -gt 0 ]
[ "$bad" = 0 ]
echo OK
