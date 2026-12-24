#!/usr/bin/env bash
#
# Check the msgr2 key update: secure connections of userspace clients and
# daemons replace their stream keys after ms_key_update_bytes, both ends
# keep decrypting across the updates, and data goes through intact.
#
# The cluster must allow both secure modes (ms_service_mode and
# ms_mon_service_mode contain "secure-aes256 secure crc", likewise the
# cluster modes) and run its daemons with ms_key_update_bytes = 1M.

set -ex

POOL=msgr2_key_update
TMP=$(mktemp -d)
trap 'rm -rf $TMP' EXIT

ceph osd pool create $POOL 8
ceph osd pool application enable $POOL rados

dd if=/dev/urandom of=$TMP/obj bs=1M count=64

# Prints one line per READY msgr2 connection of the process behind the
# admin socket $1, for all of its messengers:
# "<peer type> <con_mode> <key_update> <rx key period> <tx key period>".
# The periods are -1 for connections without encryption.
function dump_periods() {
    local asok=$1
    local msgr
    for msgr in $($2 ceph --admin-daemon $asok messenger dump |
                  jq -r '.messengers[]'); do
        $2 ceph --admin-daemon $asok messenger dump "$msgr" |
            jq -r '.. | objects | select(has("peer") and has("protocol")) |
                   select(.protocol.v2.state == "READY") |
                   "\(.peer.type) \(.protocol.v2.con_mode)" +
                   " \(.protocol.v2.crypto.key_update)" +
                   " \(.protocol.v2.crypto.rx_key_period // -1)" +
                   " \(.protocol.v2.crypto.tx_key_period // -1)"'
    done
}

# client_periods <ms_client_mode> <ms_key_update_bytes>
#                <ms_key_update_interval> <bench args...>
# Runs "rados bench" with the given client settings and prints the key
# periods of its osd connections, taken while the bench runs.
function client_periods() {
    local mode=$1 bytes=$2 interval=$3
    shift 3
    local asok=$TMP/client.$$.$RANDOM.asok
    rados -p $POOL --admin-socket $asok --ms_client_mode="$mode" \
        --ms_mon_client_mode="$mode" --ms_key_update_bytes="$bytes" \
        --ms_key_update_interval="$interval" \
        bench "$@" > $TMP/bench.log 2>&1 &
    local pid=$!
    local out="" cur
    # let the bench run to its end (a killed write bench leaves no
    # metadata for a later read bench) and keep the last dump taken
    for _ in $(seq 1 300); do
        sleep 0.2
        kill -0 $pid 2>/dev/null || break
        [ -S $asok ] || continue
        cur=$(dump_periods $asok | grep '^osd ' || true)
        [ -z "$cur" ] || out=$cur
    done
    kill $pid 2>/dev/null || true
    wait $pid || true
    echo "$out"
}

for mode in secure-aes256 secure; do
    # data round trip across many key updates in both directions
    args=(--ms_client_mode="$mode" --ms_mon_client_mode="$mode"
          --ms_key_update_bytes=65536)
    rados -p $POOL "${args[@]}" put obj.$mode $TMP/obj
    rados -p $POOL "${args[@]}" get obj.$mode $TMP/obj.out
    cmp $TMP/obj $TMP/obj.out

    # writes: the client's tx key moves on
    conns=$(client_periods $mode 65536 3600 10 write -b 65536 -t 4 --max-objects 4096 --no-cleanup)
    echo "$mode write: $conns"
    test -n "$conns"
    echo "$conns" | while read -r _ m ku rx tx; do
        test "$m" = "$mode"
        test "$ku" = true
        test "$tx" -gt 0
    done

    # reads: the osds' tx key, i.e. the client's rx key, moves on (the
    # daemons run with ms_key_update_bytes = 1M).  A rand bench reads for
    # the whole 10 seconds, so each osd sends well over 1M even when the
    # write bench above only got a few MiB onto a slow disk.
    conns=$(client_periods $mode 65536 3600 10 rand -t 4)
    echo "$mode read: $conns"
    test -n "$conns"
    echo "$conns" | while read -r _ m ku rx tx; do
        test "$ku" = true
        test "$rx" -gt 0
    done
    # drop each write bench's objects once they are not needed: a full
    # pool blocks even the deletes.  The write benches stop at 10 seconds
    # or 256M (--max-objects 4096), whichever comes first.
    rados -p $POOL cleanup

    # ms_key_update_bytes = 0 and no time limit: the client keeps its key
    conns=$(client_periods $mode 0 0 10 write -b 65536 -t 4 --max-objects 4096 --no-cleanup)
    echo "$mode no update: $conns"
    test -n "$conns"
    echo "$conns" | while read -r _ m ku rx tx; do
        test "$tx" = 0
    done
    rados -p $POOL cleanup
done

# crc connections never update a key
conns=$(client_periods crc 65536 3600 10 write -b 65536 -t 4 --max-objects 4096 --no-cleanup)
echo "crc: $conns"
echo "$conns" | while read -r _ m ku rx tx; do
    test "$m" = crc
    test "$rx" = -1
    test "$tx" = -1
done
rados -p $POOL cleanup

# the daemons' own secure connections (osd <-> osd replication, osd ->
# mon) have moved on as well
for osd in $(ceph osd ls); do
    asok=$(ceph-conf --name osd.$osd --show-config-value admin_socket)
    sudo=""
    [ -w "$asok" ] || sudo=sudo
    conns=$(dump_periods "$asok" $sudo | grep -E '^osd ' || true)
    echo "osd.$osd: $conns"
done
updated=0
for osd in $(ceph osd ls); do
    asok=$(ceph-conf --name osd.$osd --show-config-value admin_socket)
    sudo=""
    [ -w "$asok" ] || sudo=sudo
    n=$(dump_periods "$asok" $sudo |
        awk '$1 == "osd" && $2 ~ /^secure/ && $3 == "true" &&
             ($4 > 0 || $5 > 0)' | wc -l)
    updated=$((updated + n))
done
test $updated -gt 0

rados -p $POOL cleanup || true
ceph osd pool rm $POOL $POOL --yes-i-really-really-mean-it

echo OK
