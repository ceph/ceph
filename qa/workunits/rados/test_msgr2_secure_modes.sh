#!/usr/bin/env bash
#
# Check the msgr2 connection modes negotiated by userspace clients, and
# that data goes through intact in each of them.
#
# The cluster must allow secure-aes256 (ms_service_mode and
# ms_mon_service_mode contain "secure-aes256 secure crc").

set -ex

POOL=msgr2_secure_modes
TMP=$(mktemp -d)
trap 'rm -rf $TMP' EXIT

ceph osd pool create $POOL 8
ceph osd pool application enable $POOL rados

dd if=/dev/urandom of=$TMP/obj bs=1M count=4

# Prints one line per msgr2 connection of the client behind $1:
# "<con_mode> <rx cipher> <tx cipher>".
function dump_conns() {
    local asok=$1
    local msgr
    msgr=$(ceph --admin-daemon $asok messenger dump | jq -r '.messengers[0]')
    ceph --admin-daemon $asok messenger dump "$msgr" |
        jq -r '.. | objects | select(has("con_mode") and has("crypto")) |
               select(.state == "READY") |
               "\(.con_mode) \(.crypto.rx) \(.crypto.tx)"'
}

# check <ms_client_mode> <expected con_mode> <expected cipher>
function check() {
    local mode=$1 want_mode=$2 want_cipher=$3
    local asok=$TMP/client.$$.$RANDOM.asok
    local args=(--admin-socket $asok --ms_client_mode="$mode"
                --ms_mon_client_mode="$mode")

    # data round trip in this mode
    rados -p $POOL "${args[@]}" put obj $TMP/obj
    rados -p $POOL "${args[@]}" get obj $TMP/obj.out
    cmp $TMP/obj $TMP/obj.out

    # keep a client running and look at its connections
    rados -p $POOL "${args[@]}" bench 30 write -b 65536 -t 4 \
        --no-cleanup > $TMP/bench.log 2>&1 &
    local pid=$!
    local conns=""
    for i in $(seq 1 60); do
        if [ -S $asok ]; then
            conns=$(dump_conns $asok || true)
            # a mon and at least one osd connection
            [ "$(echo "$conns" | grep -c .)" -ge 2 ] && break
        fi
        sleep 0.5
    done
    kill $pid || true
    wait $pid || true

    echo "client mode '$mode':"
    echo "$conns"
    test "$(echo "$conns" | grep -c .)" -ge 2
    echo "$conns" | while read -r m rx tx; do
        test "$m" = "$want_mode"
        test "$rx" = "$want_cipher"
        test "$tx" = "$want_cipher"
    done
}

check secure-aes256              secure-aes256 AES-256-GCM
check "secure-aes256 secure crc" secure-aes256 AES-256-GCM
check "secure secure-aes256"     secure        AES-128-GCM
check secure                     secure        AES-128-GCM
check crc                        crc           PLAIN

ceph osd pool rm $POOL $POOL --yes-i-really-really-mean-it
echo OK
