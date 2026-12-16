#!/usr/bin/env bash
set -ex

# assume working ceph environment (radosgw-admin in path); the test finds rgw
# through rgw_endpoints() in common.py, see README.md

mydir=`dirname $0`

python3 -m venv $mydir
source $mydir/bin/activate
pip install pip --upgrade
pip install boto3

## run test
$mydir/bin/python3 $mydir/test_rgw_swift_copy_source.py

deactivate
echo OK.
