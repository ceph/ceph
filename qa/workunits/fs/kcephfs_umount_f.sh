#!/usr/bin/env bash
#
# Forced unmounts of a kernel cephfs mount while its readers are in the
# middle of EC direct and split reads, OSDs thrashed underneath.  "umount -f"
# aborts the client's OSD requests; a read whose replies are arriving at
# the same time either completes or fails with the abort's error, and the
# kernel reports nothing (no BUG, WARNING, KASAN, hung task) and frees what
# the read held.
#
# Runs in the suite's kernel mount (cwd), which keeps going: it writes the
# files to read, in a directory whose layout points at the EC pool, and
# checks them again at the end.  Each round mounts the fs a second time,
# starts READERS O_DIRECT readers there, waits a random 1-5 s and forces
# the unmount.  A kernel that counts EC direct reads exposes them in debugfs;
# then each forced mount's counts are added up just before its unmount, and
# at least one split read is required, so the run cannot pass without
# exercising the path.

set -e
set -o pipefail

EC_POOL=${EC_POOL:-cephfs_ec_data}
DIR=${DIR:-umountf-$$}
FILES=${FILES:-16}
FILE_MB=${FILE_MB:-16}
READERS=${READERS:-8}
DURATION=${DURATION:-900}
MNTOPTS=${MNTOPTS:-ms_mode=crc,read_from_replica=balance,noshare}
MNT=$(mktemp -d)
DATA=$(mktemp -d)
PIDS=()

cleanup() {
    set +e
    for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
    mountpoint -q "$MNT" && sudo umount -f "$MNT"
    mountpoint -q "$MNT" && sudo umount -l "$MNT"
    rmdir "$MNT"
    rm -rf "$DIR" "$DATA"
}
trap cleanup EXIT

reader() {   # <dir>: read the files in turn, O_DIRECT, until a read fails
    local f
    while :; do
        for f in "$1"/f.*; do
            dd if="$f" of=/dev/null bs=1M iflag=direct status=none || return 0
        done
    done
}

report() {   # kernel reports since dmesg line $1
    sudo dmesg | tail -n +"$1" |
        grep -E 'BUG:|WARNING:|KASAN:|Oops|INFO: task .* blocked|list_(add|del) corruption|refcount_t:' || true
}

forced_client_counters() {   # of the client that is not in $DBG0
    local d
    for d in $(sudo sh -c 'ls -d /sys/kernel/debug/ceph/*/' 2>/dev/null); do
        case " $DBG0 " in *" $d "*) continue ;; esac
        sudo cat "$d/osdc" 2>/dev/null | grep -m1 '^EC_DIRECT_READS' || true
        return
    done
}

mountpoint -q /sys/kernel/debug || sudo mount -t debugfs none /sys/kernel/debug 2>/dev/null || true
mkdir -p "$DIR"
setfattr -n ceph.dir.layout.pool -v "$EC_POOL" "$DIR"
for i in $(seq "$FILES"); do
    head -c $((FILE_MB << 20)) /dev/urandom > "$DATA/f.$i"
    cp "$DATA/f.$i" "$DIR/f.$i"
done
sync
path=$(stat -c %m "$DIR")
sub=${PWD#"$path"}/$DIR
start=$(($(sudo dmesg | wc -l) + 1))

DBG0=$(echo $(sudo sh -c 'ls -d /sys/kernel/debug/ceph/*/' 2>/dev/null))
rounds=0 ok_umounts=0 counted=0 direct=0 split=0 fallback=0
end=$((SECONDS + DURATION))
while (( SECONDS < end )); do
    rounds=$((rounds + 1))
    sudo mount -t ceph ":${sub:-/}" "$MNT" -o "name=${CEPH_ID:-0},$MNTOPTS"
    PIDS=()
    for _ in $(seq "$READERS"); do reader "$MNT" & PIDS+=($!); done
    sleep $((1 + RANDOM % 5))
    c=$(forced_client_counters)
    if [ -n "$c" ]; then
        read -r _ d _ _ _ s _ f <<< "$c"
        counted=1 direct=$((direct + d)) split=$((split + s)) fallback=$((fallback + f))
    fi
    sudo umount -f "$MNT" || true   # busy: it still aborts the requests
    for p in "${PIDS[@]}"; do
        timeout 300 tail --pid="$p" -f /dev/null ||
            { echo "round $rounds: a reader did not end within 300 s of umount -f"; exit 1; }
    done
    timeout 300 sudo umount "$MNT" ||
        { echo "round $rounds: the forced mount did not unmount within 300 s"; exit 1; }
    ok_umounts=$((ok_umounts + 1))
    r=$(report "$start")
    [ -z "$r" ] || { echo "round $rounds: kernel report:"; echo "$r"; exit 1; }
done

for i in $(seq "$FILES"); do
    cmp "$DATA/f.$i" "$DIR/f.$i"
done
r=$(report "$start")
[ -z "$r" ] || { echo "kernel report:"; echo "$r"; exit 1; }
echo "$rounds rounds, $ok_umounts forced unmounts, files intact"
if [ "$counted" = 1 ]; then
    echo "in the forced mounts: $direct EC direct reads, $split split, $fallback fallbacks"
    ((split > 0)) || { echo "no split reads in the forced mounts"; exit 1; }
else
    echo "no EC direct read counters"
fi
echo OK
