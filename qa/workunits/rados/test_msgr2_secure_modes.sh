#!/usr/bin/env bash
#
# Check the msgr2 connection modes and forward secrecy negotiated by
# userspace clients, and that data goes through intact in each of them.
#
# The cluster must allow secure-aes256 (ms_service_mode and
# ms_mon_service_mode contain "secure-aes256 secure crc") and run with
# ms_pfs = prefer or require and
# ms_pfs_groups =
# "xwing mlkem1024 secp384r1mlkem1024 secp256r1mlkem768 x25519".

set -ex

POOL=msgr2_secure_modes
TMP=$(mktemp -d)
trap 'rm -rf $TMP' EXIT

ceph osd pool create $POOL 8
ceph osd pool application enable $POOL rados

dd if=/dev/urandom of=$TMP/obj bs=1M count=4

# Prints one line per msgr2 connection of the client behind $1:
# "<con_mode> <rx cipher> <tx cipher> <key exchange>".
function dump_conns() {
    local asok=$1
    local msgr
    msgr=$(ceph --admin-daemon $asok messenger dump | jq -r '.messengers[0]')
    ceph --admin-daemon $asok messenger dump "$msgr" |
        jq -r '.. | objects | select(has("con_mode") and has("crypto")) |
               select(.state == "READY") |
               "\(.con_mode) \(.crypto.rx) \(.crypto.tx) \(.crypto.key_exchange)"'
}

# The post-quantum groups need ML-KEM from OpenSSL 3.5 or later.
function have_mlkem() {
    local v
    v=$(openssl version | awk '{print $2}')
    [ "$(printf '%s\n' 3.5.0 "$v" | sort -V | head -1)" = 3.5.0 ]
}

# check <ms_client_mode> <ms_pfs> <ms_pfs_groups> <expected con_mode>
#       <expected cipher> <expected key exchange>
function check() {
    local mode=$1 pfs=$2 groups=$3 want_mode=$4 want_cipher=$5 want_kex=$6
    local asok=$TMP/client.$$.$RANDOM.asok
    local args=(--admin-socket $asok --ms_client_mode="$mode"
                --ms_mon_client_mode="$mode" --ms_pfs=$pfs
                --ms_pfs_groups="$groups")

    # data round trip in this mode
    rados -p $POOL "${args[@]}" put obj.$RANDOM.$pfs $TMP/obj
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

    echo "client mode '$mode' pfs $pfs groups '$groups':"
    echo "$conns"
    test "$(echo "$conns" | grep -c .)" -ge 2
    echo "$conns" | while read -r m rx tx kex; do
        test "$m" = "$want_mode"
        test "$rx" = "$want_cipher"
        test "$tx" = "$want_cipher"
        test "$kex" = "$want_kex"
    done
}

DEF="xwing x25519"
if have_mlkem; then
    PQ_KEX=X-Wing
else
    PQ_KEX=X25519
fi

check secure-aes256 require "$DEF"  secure-aes256 AES-256-GCM $PQ_KEX
check secure-aes256 require x25519  secure-aes256 AES-256-GCM X25519
check secure-aes256 off     "$DEF"  secure-aes256 AES-256-GCM none
check "secure-aes256 secure crc" prefer "$DEF" secure-aes256 AES-256-GCM $PQ_KEX
check secure        prefer  "$DEF"  secure        AES-128-GCM $PQ_KEX
check secure        prefer  x25519  secure        AES-128-GCM X25519
check secure        off     "$DEF"  secure        AES-128-GCM none
if have_mlkem; then
    # the server picks the first group of its own list that the client
    # offered
    check secure-aes256 require xwing secure-aes256 AES-256-GCM X-Wing
    check secure-aes256 require secp256r1mlkem768 \
          secure-aes256 AES-256-GCM SecP256r1MLKEM768
    check secure-aes256 prefer "x25519 secp256r1mlkem768" \
          secure-aes256 AES-256-GCM SecP256r1MLKEM768
    check secure        prefer "secp256r1mlkem768 xwing" \
          secure        AES-128-GCM X-Wing
    check secure-aes256 require mlkem1024 \
          secure-aes256 AES-256-GCM ML-KEM-1024
    check secure-aes256 require secp384r1mlkem1024 \
          secure-aes256 AES-256-GCM SecP384r1MLKEM1024
    check secure-aes256 require "secp384r1mlkem1024 mlkem1024" \
          secure-aes256 AES-256-GCM ML-KEM-1024
    check secure        prefer  "mlkem1024 x25519" \
          secure        AES-128-GCM ML-KEM-1024
fi
# crc connections are never encrypted, ms_pfs = require does not apply
check crc           require "$DEF"  crc           PLAIN       none

ceph osd pool rm $POOL $POOL --yes-i-really-really-mean-it
echo OK
