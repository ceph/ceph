#!/usr/bin/env bash
set -e

# The suite's ceph-fuse runs in the foreground. Mount a separate daemon
# to check that libfuse cannot reuse the standard descriptors for pipes.
tmpdir=$(mktemp -d)
mnt="$tmpdir/mnt"
cleanup() {
    if mountpoint -q "$mnt"; then
        sudo umount "$mnt"
    fi
    rm -f "$tmpdir/pid"
    rmdir "$mnt" "$tmpdir"
}
trap cleanup EXIT
mkdir "$mnt"

sudo ceph-fuse --id "${CEPH_ID:-admin}" --daemonize=true \
    --pid-file "$tmpdir/pid" --admin-socket= "$mnt"
pid=$(cat "$tmpdir/pid")

# The parent can exit before the child finishes FUSE_INIT.
sudo stat "$mnt" > /dev/null
for fd in 0 1 2; do
    target=$(sudo readlink "/proc/$pid/fd/$fd" || echo closed)
    if [[ $target != /dev/null ]]; then
        echo "ceph-fuse[$pid] fd $fd points to $target, expected /dev/null" >&2
        exit 1
    fi
done
