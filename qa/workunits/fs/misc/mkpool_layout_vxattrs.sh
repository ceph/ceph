#!/usr/bin/env bash

#do check to see if cwd has fscrypt configured
getfattr -n ceph.fscrypt.auth . > /dev/null 2>&1
rval=$?

if [ $rval == "0" ] ; then
    echo This directory has fscrypt enabled and layout changing is not supported, skipping!
    exit 0
fi

set -e

touch foo.$$

# An EC metadata pool only allows EC data pools (ceph fs add_data_pool rejects
# replicated ones), so create an EC pool when the metadata pool is EC.
metapool=$(ceph fs ls --format=json | python3 -c \
  "import json,sys; print(next(f['metadata_pool'] for f in json.load(sys.stdin) if f['name'] == 'cephfs'))")
ec_profile=$(ceph osd pool get $metapool erasure_code_profile 2>/dev/null | awk '{print $2}') || true

if [ -n "$ec_profile" ]; then
    ceph osd pool create foo.$$ 8 8 erasure $ec_profile
    ceph osd pool set foo.$$ allow_ec_overwrites true
else
    ceph osd pool create foo.$$ 8
fi
ceph fs add_data_pool cephfs foo.$$
setfattr -n ceph.file.layout.pool -v foo.$$ foo.$$

# cleanup
rm foo.$$

echo OK
