#!/usr/bin/env bash
#
# Check the full-length cephx challenge response: with
# cephx_require_version or cephx_service_require_version = 3 the monitors
# send 128-bit challenges, accept clients that send the full HMAC (aes256k
# keys) and refuse those that send only the 64-bit response, which
# entities with a legacy "aes" key do; cephx_cluster_require_version = 3
# leaves clients alone.  Set for the OSDs as well, the version makes them
# send 128-bit authorizer challenges too.  The suite then restarts
# daemons at version 3.
#
# The workunit allows the legacy "aes" cipher for its own test entity and
# restores the monitors' allowed ciphers at the end.

set -ex

POOL=cephx_require_version
TMP=$(mktemp -d)
CIPHERS=$(ceph mon dump --format=json |
          jq -r '[.auth_allowed_ciphers[].name] | join(",")')

function cleanup() {
    local who
    for who in mon global; do
        ceph config rm $who cephx_require_version || true
        ceph config rm $who cephx_service_require_version || true
        ceph config rm $who cephx_cluster_require_version || true
    done
    ceph auth rm client.cephx_full || true
    ceph auth rm client.cephx_legacy || true
    if [ -n "$CIPHERS" ]; then
        ceph mon set auth_allowed_ciphers "$CIPHERS" || true
    fi
    rm -rf $TMP
}
trap cleanup EXIT

ceph osd pool create $POOL 8
ceph osd pool application enable $POOL rados
dd if=/dev/urandom of=$TMP/obj bs=1M count=1

case ",$CIPHERS," in
    *,aes,*) ;;
    *) ceph mon set auth_allowed_ciphers "$CIPHERS,aes" ;;
esac

caps=(mon 'allow r' osd "allow rw pool=$POOL")
ceph auth get-or-create client.cephx_full "${caps[@]}" \
    --key-type aes256k > $TMP/full.keyring
ceph auth get-or-create client.cephx_legacy "${caps[@]}" \
    --key-type aes > $TMP/legacy.keyring
cat $TMP/full.keyring $TMP/legacy.keyring

# ok <entity>: the entity authenticates and moves data
function ok() {
    local name=client.cephx_$1
    timeout 120 ceph -n $name --keyring $TMP/$1.keyring \
        --connect-timeout 30 osd pool ls | grep -qx $POOL
    timeout 120 rados -n $name --keyring $TMP/$1.keyring -p $POOL \
        put obj.$1 $TMP/obj
    timeout 120 rados -n $name --keyring $TMP/$1.keyring -p $POOL \
        get obj.$1 $TMP/obj.out
    cmp $TMP/obj $TMP/obj.out
}

# refused <entity>: the monitors refuse the entity
function refused() {
    local name=client.cephx_$1
    if timeout 120 ceph -n $name --keyring $TMP/$1.keyring \
            --connect-timeout 15 osd pool ls; then
        echo "$name was not refused"
        return 1
    fi
}

# wait until all monitors run with the value just set
function settle() {
    local opt=$1 val=$2
    for _ in $(seq 1 30); do
        local n=0 m
        for m in $(ceph mon dump --format=json | jq -r '.mons[].name'); do
            [ "$(ceph config show mon.$m $opt)" = "$val" ] || n=$((n + 1))
        done
        [ $n = 0 ] && return 0
        sleep 1
    done
    return 1
}

# challenge_ext: the 64-bit extensions of the server challenges that
# client.cephx_full got, one per line (0 when the challenge has 64 bits)
function challenge_ext() {
    local log=$TMP/auth.log
    rm -f $log
    timeout 120 ceph -n client.cephx_full --keyring $TMP/full.keyring \
        --debug_auth=10 --log-file=$log osd pool ls > /dev/null
    grep -ao 'got initial server challenge [0-9a-f]* [0-9a-f]*' $log |
        awk '{print $NF}'
}

# wait until all OSDs run with the value just set
function settle_osds() {
    local opt=$1 val=$2
    for _ in $(seq 1 30); do
        local n=0 o
        for o in $(ceph osd ls); do
            [ "$(ceph config show osd.$o $opt)" = "$val" ] || n=$((n + 1))
        done
        [ $n = 0 ] && return 0
        sleep 1
    done
    return 1
}

# authorizer_ext: the 64-bit extensions of the authorizer challenges that
# the OSDs sent to client.cephx_full, one per line (0 when the challenge
# has 64 bits)
function authorizer_ext() {
    local log=$TMP/authorizer.log
    rm -f $log
    timeout 120 rados -n client.cephx_full --keyring $TMP/full.keyring \
        -p $POOL --debug_auth=10 --log-file=$log \
        get obj.full $TMP/obj.out > /dev/null
    cmp $TMP/obj $TMP/obj.out
    grep -ao 'got authorizer challenge [0-9a-f]* [0-9a-f]*' $log |
        awk '{print $NF}'
}

# default (2): both, with 64-bit challenges
ok full
ok legacy
[ -n "$(challenge_ext)" ]
[ -z "$(challenge_ext | grep -vx 0)" ]
[ -n "$(authorizer_ext)" ]
[ -z "$(authorizer_ext | grep -vx 0)" ]

# cephx_require_version = 3: only the full-length response
ceph config set mon cephx_require_version 3
settle cephx_require_version 3
ok full
refused legacy
# 128-bit challenges
[ -n "$(challenge_ext)" ]
[ -z "$(challenge_ext | grep -x 0)" ]
ceph config rm mon cephx_require_version
settle cephx_require_version 2
ok legacy

# cephx_service_require_version = 3 covers clients
ceph config set mon cephx_service_require_version 3
settle cephx_service_require_version 3
ok full
refused legacy
ceph config rm mon cephx_service_require_version
settle cephx_service_require_version 2

# cephx_cluster_require_version = 3 covers daemons only
ceph config set mon cephx_cluster_require_version 3
settle cephx_cluster_require_version 3
ok full
ok legacy
ceph config rm mon cephx_cluster_require_version
settle cephx_cluster_require_version 2

# the version set for the OSDs too: 128-bit authorizer challenges
ceph config set global cephx_require_version 3
settle cephx_require_version 3
settle_osds cephx_require_version 3
ok full
refused legacy
[ -n "$(authorizer_ext)" ]
[ -z "$(authorizer_ext | grep -x 0)" ]
ceph config rm global cephx_require_version
settle cephx_require_version 2
settle_osds cephx_require_version 2
[ -z "$(authorizer_ext | grep -vx 0)" ]

# cephx_service_require_version covers clients at the OSDs as well
ceph config set global cephx_service_require_version 3
settle_osds cephx_service_require_version 3
[ -n "$(authorizer_ext)" ]
[ -z "$(authorizer_ext | grep -x 0)" ]
ceph config rm global cephx_service_require_version
settle_osds cephx_service_require_version 2

# and cephx_cluster_require_version leaves them alone there too
ceph config set global cephx_cluster_require_version 3
settle_osds cephx_cluster_require_version 3
ok full
ok legacy
[ -z "$(authorizer_ext | grep -vx 0)" ]
ceph config rm global cephx_cluster_require_version
settle_osds cephx_cluster_require_version 2
settle cephx_cluster_require_version 2

ceph osd pool rm $POOL $POOL --yes-i-really-really-mean-it

echo OK
