#!/bin/bash
#
# To run this test script with a cluster created via vstart.sh:
# $PATH needs to be set for radosgw-admin executables.
# $AWS_ENDPOINT_URL needs to be set to the endpoint of the RGW
#
# Example when ceph source is cloned into $HOME and a vstart cluster is already running with a radosgw:
# $ PATH=~/ceph/build/bin/:$PATH AWS_ENDPOINT_URL=http://localhost:8000 ~/ceph/qa/workunits/rgw/test_account_migration.sh
#

set -ex

mydir=$(dirname "$0")
# shellcheck source=rgw_endpoint.sh
. "${mydir}/rgw_endpoint.sh"

# AWS_ENDPOINT_URL -> RGW_HOST -> ${TESTDIR}/url_file (see rgw_endpoint.sh / README.md)
if [ -z "${AWS_ENDPOINT_URL:-}" ]; then
	if ! AWS_ENDPOINT_URL=$(rgw_resolve_endpoint); then
		echo "ERROR: could not resolve radosgw endpoint (set AWS_ENDPOINT_URL or RGW_HOST, or provide \${TESTDIR}/url_file)"
		exit 1
	fi
	export AWS_ENDPOINT_URL
fi

# install awscli with pip
python3 -m venv account-migration-virtualenv
source account-migration-virtualenv/bin/activate
pip install --upgrade pip awscli

# create a test user
userinfo=$(radosgw-admin user create --uid test-account-migration \
	--display-name "MigratedUser" \
	--email accountmigration@example.com)
export AWS_ACCESS_KEY_ID=$(echo $userinfo | jq -r .keys[0].access_key)
export AWS_SECRET_ACCESS_KEY=$(echo $userinfo | jq -r .keys[0].secret_key)

# create a bucket and upload an object
aws s3 mb s3://testmigrate
aws s3api put-object --bucket testmigrate --key obj

# put bucket and object acls before migration
aws s3api put-bucket-acl --bucket testmigrate --acl private
aws s3api put-object-acl --bucket testmigrate --key obj --acl private

# create an account and migrate the user as account root
accountid=$(radosgw-admin account create | jq -r .id)
radosgw-admin user modify --uid test-account-migration --account-root --account-id=$accountid

# verify the migrated user still has access
aws s3api head-object --bucket testmigrate --key obj

# verify get/put acl backward compatibility after migration.
# the bucket/object acl owner is still the old user id, but the
# requester now authenticates as the account id. both should work.
aws s3api get-bucket-acl --bucket testmigrate
aws s3api get-object-acl --bucket testmigrate --key obj
aws s3api put-bucket-acl --bucket testmigrate --acl private
aws s3api put-object-acl --bucket testmigrate --key obj --acl private

# replace account-root flag with managed policy
aws iam attach-user-policy --region us-east-1 --user-name MigratedUser \
	--policy-arn arn:aws:iam::aws:policy/AmazonS3FullAccess
radosgw-admin user modify --uid test-account-migration --account-root=0

# verify the migrated user still has access
aws s3api head-object --bucket testmigrate --key obj

# clean up
radosgw-admin bucket rm --bucket testmigrate --purge-objects
radosgw-admin user rm --uid test-account-migration
radosgw-admin account rm --account-id=$accountid
deactivate
rm -rf account-migration-virtualenv

exit 0
