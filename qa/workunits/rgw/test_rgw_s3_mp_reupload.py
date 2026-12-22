import boto3
import botocore.exceptions
import sys
import os
import subprocess

#boto3.set_stream_logger(name='botocore')

# handles four optional system arguments:
#   <bucket-name> : default is "bkt134"
#   <0 or 1>      : 0 -> upload aborted, 1 -> completed; default is completed
#   <0 or 1>      : 1 -> versioned bucket; default is not versioned
#   <sizes>       : comma-separated sizes in bytes: upload only part 1, once
#                   per size in this order, instead of the two 5 MiB parts
#                   and the re-uploads of part 1

if len(sys.argv) >= 2:
    bucket_name = sys.argv[1]
else:
    bucket_name = "bkt314738362229"
print("bucket nams is %s" % bucket_name)

complete_mpu = True
if len(sys.argv) >= 3:
    complete_mpu = int(sys.argv[2]) > 0

versioned_bucket = False
if len(sys.argv) >= 4:
    versioned_bucket = int(sys.argv[3]) > 0

part_sizes = None
if len(sys.argv) >= 5:
    part_sizes = [int(size) for size in sys.argv[4].split(',')]

rgw_host = os.environ['RGW_HOST']
access_key = os.environ['RGW_ACCESS_KEY']
secret_key = os.environ['RGW_SECRET_KEY']

try:
    endpoint='http://%s:%d' % (rgw_host, 80)
    client = boto3.client('s3',
                          endpoint_url=endpoint,
                          aws_access_key_id=access_key,
                          aws_secret_access_key=secret_key)
    res = client.create_bucket(Bucket=bucket_name)
except botocore.exceptions.EndpointConnectionError:
    try:
        endpoint='https://%s:%d' % (rgw_host, 443)
        client = boto3.client('s3',
                              endpoint_url=endpoint,
                              verify=False,
                              aws_access_key_id=access_key,
                              aws_secret_access_key=secret_key)
        res = client.create_bucket(Bucket=bucket_name)
    except botocore.exceptions.EndpointConnectionError:
        endpoint='http://%s:%d' % (rgw_host, 8000)
        client = boto3.client('s3',
                              endpoint_url=endpoint,
                              aws_access_key_id=access_key,
                              aws_secret_access_key=secret_key)
        res = client.create_bucket(Bucket=bucket_name)

print("endpoint is %s" % endpoint)

if versioned_bucket:
    res = client.put_bucket_versioning(
        Bucket=bucket_name,
        VersioningConfiguration={
        'MFADelete': 'Disabled',
        'Status': 'Enabled'}
        )

key = "mpu_test4"

if part_sizes is not None:
    res = client.create_multipart_upload(Bucket=bucket_name, Key=key)
    mpu_id = res["UploadId"]
    print("start UploadId=%s" % (mpu_id))
    for size in part_sizes:
        res = client.upload_part(Body=os.urandom(size), Bucket=bucket_name,
                                 Key=key, UploadId=mpu_id, PartNumber=1)
        print("uploaded part 1, size %d, ETag %s" % (size, res['ETag']))
    if complete_mpu:
        print("completing multipart upload")
        client.complete_multipart_upload(
            Bucket=bucket_name, Key=key, UploadId=mpu_id,
            MultipartUpload={'Parts': [{'ETag': res['ETag'], 'PartNumber': 1}]})
    else:
        print("aborting multipart upload")
        client.abort_multipart_upload(
            Bucket=bucket_name, Key=key, UploadId=mpu_id)
    sys.exit(0)

nparts = 2
ndups = 11
do_reupload = True

part_path = "/tmp/mp_part_5m"
subprocess.run(["dd", "if=/dev/urandom", "of=" + part_path, "bs=1M", "count=5"], check=True)

f = open(part_path, 'rb')

res = client.create_multipart_upload(Bucket=bucket_name, Key=key)
mpu_id = res["UploadId"]

print("start UploadId=%s" % (mpu_id))

parts = []
parts2 = []

for ix in range(0,nparts):
    part_num = ix + 1
    f.seek(0)
    res = client.upload_part(Body=f, Bucket=bucket_name, Key=key,
                             UploadId=mpu_id, PartNumber=part_num)
    # save
    etag = res['ETag']
    part = {'ETag': etag, 'PartNumber': part_num}
    print("phase 1 uploaded part %s" % part)
    parts.append(part)

if do_reupload:
    # just re-upload part 1
    part_num = 1
    for ix in range(0,ndups):
        f.seek(0)
        res = client.upload_part(Body=f, Bucket=bucket_name, Key=key,
                                UploadId=mpu_id, PartNumber=part_num)
        etag = res['ETag']
        part = {'ETag': etag, 'PartNumber': part_num}
        print ("phase 2 uploaded part %s" % part)

        # save
        etag = res['ETag']
        part = {'ETag': etag, 'PartNumber': part_num}
        parts2.append(part)

if complete_mpu:
    print("completing multipart upload, parts=%s" % parts)
    res = client.complete_multipart_upload(
        Bucket=bucket_name, Key=key, UploadId=mpu_id,
        MultipartUpload={'Parts': parts})
else:
    print("aborting multipart upload, parts=%s" % parts)
    res = client.abort_multipart_upload(
        Bucket=bucket_name, Key=key, UploadId=mpu_id)

# clean up
subprocess.run(["rm", "-f", part_path], check=True)
