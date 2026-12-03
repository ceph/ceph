#!/usr/bin/env bash
#
# kernel_untar_build.sh for an NFS mount whose ganesha is being restarted.
#
# A remove in flight when ganesha stops can be retried by the NFS client
# after the restart and fail with ENOENT, as the reply cache does not
# survive, so the strict rm -r of kernel_untar_build.sh fails with nothing
# left behind. rm -f ignores only that error: any other failure, or
# anything still there afterwards, fails the workunit.

set -ex

# the workunit task makes a local directory if the mount is missing
findmnt -n -t nfs,nfs4 -T .

wget -O linux.tar.xz https://download.ceph.com/qa/linux-6.19.6.tar.xz

mkdir t
cd t
tar xJf ../linux.tar.xz
cd linux*
make defconfig
make -j$(grep -c processor /proc/cpuinfo)
cd ..
if ! rm -rf linux* || [ -n "$(ls -A)" ]; then
    echo "rm -rf failed, it left behind:"
    find .
    exit 1
fi
cd ..
rm -rf t linux.tar.xz
