#!/usr/bin/env bash
#
# Connect to another cluster that is not set up by a configuration file, but
# only by its Monitor addresses and a key, when it allows only secure-aes256:
# the bootstrap of RBD and CephFS mirroring, and the RBD migration from another
# cluster. The connection must use the connection modes of the local client.
#
# One cluster is enough: it stands in for the other one, too. All of its
# connection modes must be secure-aes256 only, and it needs a file system.

set -ex

SRC=msgr2_peer_src
DST=msgr2_peer_dst
FS=msgr2_peer_fs
TMP=$(mktemp -d)
trap 'rm -rf $TMP' EXIT

# expect_error <string> <command...>: the command fails with this message
function expect_error() {
    local want=$1
    shift
    if "$@" > $TMP/out 2>&1; then
        cat $TMP/out
        return 1
    fi
    cat $TMP/out
    grep -q "$want" $TMP/out
}

# The defaults of a client are refused, else this test proves nothing.
expect_error "" timeout 60 ceph --ms_mon_client_mode="secure crc" \
    --ms_client_mode="crc secure" --client_mount_timeout=20 -s
ceph -s

for pool in $SRC $DST; do
    ceph osd pool create $pool 8
    rbd pool init $pool
done
rbd create --size 8M $SRC/img
rbd bench --io-type write --io-total 4M $SRC/img
rbd snap create $SRC/img@snap

# RBD mirroring: it connects, and then finds that this is the same cluster
rbd mirror pool enable $SRC pool
rbd mirror pool peer bootstrap create $SRC > $TMP/token
expect_error "cannot import token for local cluster" \
    rbd mirror pool peer bootstrap import $SRC $TMP/token
rbd mirror pool disable $SRC

# RBD migration
mon_host=$(ceph config generate-minimal-conf | sed -n 's/.*mon_host = //p')
key=$(ceph auth get-or-create-key client.msgr2_peer mon 'profile rbd' \
          osd 'profile rbd')
cat > $TMP/spec.json <<EOF
{"type": "native", "mon_host": "$mon_host", "client_name": "client.msgr2_peer",
 "key": "$key", "pool_name": "$SRC", "image_name": "img", "snap_name": "snap"}
EOF
rbd migration prepare --import-only --source-spec-path $TMP/spec.json $DST/img
rbd migration execute $DST/img
rbd migration commit $DST/img
rbd export $SRC/img@snap $TMP/src
rbd export $DST/img $TMP/dst
cmp $TMP/src $TMP/dst

# CephFS mirroring, from the first file system to a new one
fs=$(ceph fs ls -f json | jq -r '.[0].name')
ceph fs volume create $FS
ceph mgr module enable mirroring
for i in $(seq 60); do
    ceph fs snapshot mirror enable $fs && break
    sleep 2
done
ceph fs authorize $FS client.msgr2_peer_fs / rwps
for i in $(seq 60); do
    ceph fs status $FS -f json | jq -e '[.mdsmap[] | select(.state == "active")] | length > 0' && break
    sleep 2
done
token=$(ceph fs snapshot mirror peer_bootstrap create $FS client.msgr2_peer_fs \
            site-remote -f json | jq -r .token)
ceph fs snapshot mirror peer_bootstrap import $fs "$token"
ceph fs snapshot mirror peer_list $fs -f json |
    jq -e --arg fs $FS '[.[] | select(.fs_name == $fs)] | length == 1'

# clean up
uuid=$(ceph fs snapshot mirror peer_list $fs -f json | jq -r 'keys[0]')
ceph fs snapshot mirror peer_remove $fs $uuid
ceph fs snapshot mirror disable $fs
ceph config set mon mon_allow_pool_delete true
ceph fs volume rm $FS --yes-i-really-mean-it
for pool in $SRC $DST; do
    ceph osd pool rm $pool $pool --yes-i-really-really-mean-it
done
ceph config rm mon mon_allow_pool_delete
ceph auth rm client.msgr2_peer
ceph auth rm client.msgr2_peer_fs

echo OK
