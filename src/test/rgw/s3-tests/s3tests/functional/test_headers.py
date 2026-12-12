import boto3
import pytest
import botocore.config
import requests

from botocore.auth import S3SigV4Auth
from botocore.auth import S3SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from email.utils import formatdate
import time
from urllib.parse import urlencode
from urllib.parse import urlsplit
from botocore.auth import HmacV1Auth
from botocore.auth import HmacV1QueryAuth

from .utils import assert_raises
from .utils import _get_status_and_error_code
from .utils import _get_status

from . import (
    configfile,
    setup_teardown,
    get_client,
    get_config_endpoint,
    get_main_api_name,
    get_main_aws_access_key,
    get_main_aws_secret_key,
    get_new_bucket,
    get_new_bucket_name,
    get_v2_client,
    get_config_ssl_verify
    )

def _add_header_create_object(headers, client=None):
    """ Create a new bucket, add an object w/header customizations
    """
    bucket_name = get_new_bucket()
    if client == None:
        client = get_client()
    key_name = 'foo'

    # pass in custom headers before PutObject call
    add_headers = (lambda **kwargs: kwargs['params']['headers'].update(headers))
    client.meta.events.register('before-call.s3.PutObject', add_headers)
    client.put_object(Bucket=bucket_name, Key=key_name)

    return bucket_name, key_name


def _add_header_create_bad_object(headers, client=None):
    """ Create a new bucket, add an object with a header. This should cause a failure
    """
    bucket_name = get_new_bucket()
    if client == None:
        client = get_client()
    key_name = 'foo'

    # pass in custom headers before PutObject call
    add_headers = (lambda **kwargs: kwargs['params']['headers'].update(headers))
    client.meta.events.register('before-call.s3.PutObject', add_headers)
    e = assert_raises(ClientError, client.put_object, Bucket=bucket_name, Key=key_name, Body='bar')

    return e


def _remove_header_create_object(remove, client=None):
    """ Create a new bucket, add an object without a header
    """
    bucket_name = get_new_bucket()
    if client == None:
        client = get_client()
    key_name = 'foo'

    # remove custom headers before PutObject call
    def remove_header(**kwargs):
        if (remove in kwargs['params']['headers']):
            del kwargs['params']['headers'][remove]

    client.meta.events.register('before-call.s3.PutObject', remove_header)
    client.put_object(Bucket=bucket_name, Key=key_name)

    return bucket_name, key_name

def _remove_header_create_bad_object(remove, client=None):
    """ Create a new bucket, add an object without a header. This should cause a failure
    """
    bucket_name = get_new_bucket()
    if client == None:
        client = get_client()
    key_name = 'foo'

    # remove custom headers before PutObject call
    def remove_header(**kwargs):
        if (remove in kwargs['params']['headers']):
            del kwargs['params']['headers'][remove]

    client.meta.events.register('before-call.s3.PutObject', remove_header)
    e = assert_raises(ClientError, client.put_object, Bucket=bucket_name, Key=key_name, Body='bar')

    return e


def _add_header_create_bucket(headers, client=None):
    """ Create a new bucket, w/header customizations
    """
    bucket_name = get_new_bucket_name()
    if client == None:
        client = get_client()

    # pass in custom headers before PutObject call
    add_headers = (lambda **kwargs: kwargs['params']['headers'].update(headers))
    client.meta.events.register('before-call.s3.CreateBucket', add_headers)
    client.create_bucket(Bucket=bucket_name)

    return bucket_name


def _add_header_create_bad_bucket(headers=None, client=None):
    """ Create a new bucket, w/header customizations that should cause a failure
    """
    bucket_name = get_new_bucket_name()
    if client == None:
        client = get_client()

    # pass in custom headers before PutObject call
    add_headers = (lambda **kwargs: kwargs['params']['headers'].update(headers))
    client.meta.events.register('before-call.s3.CreateBucket', add_headers)
    e = assert_raises(ClientError, client.create_bucket, Bucket=bucket_name)

    return e


def _remove_header_create_bucket(remove, client=None):
    """ Create a new bucket, without a header
    """
    bucket_name = get_new_bucket_name()
    if client == None:
        client = get_client()

    # remove custom headers before PutObject call
    def remove_header(**kwargs):
        if (remove in kwargs['params']['headers']):
            del kwargs['params']['headers'][remove]

    client.meta.events.register('before-call.s3.CreateBucket', remove_header)
    client.create_bucket(Bucket=bucket_name)

    return bucket_name

def _remove_header_create_bad_bucket(remove, client=None):
    """ Create a new bucket, without a header. This should cause a failure
    """
    bucket_name = get_new_bucket_name()
    if client == None:
        client = get_client()

    # remove custom headers before PutObject call
    def remove_header(**kwargs):
        if (remove in kwargs['params']['headers']):
            del kwargs['params']['headers'][remove]

    client.meta.events.register('before-call.s3.CreateBucket', remove_header)
    e = assert_raises(ClientError, client.create_bucket, Bucket=bucket_name)

    return e

def _get_s3sigv4_signer():
    """ Return a Signer object based on default user/secret/region.
    """
    creds = Credentials(
        access_key=get_main_aws_access_key(),
        secret_key=get_main_aws_secret_key(),
    )
    return S3SigV4Auth(credentials=creds, service_name="s3", region_name=get_main_api_name())

def _get_s3sigv4_query_signer():
    """ Return a query-string (presigning) Signer based on default user/secret/region.
    """
    creds = Credentials(
        access_key=get_main_aws_access_key(),
        secret_key=get_main_aws_secret_key(),
    )
    return S3SigV4QueryAuth(credentials=creds, service_name="s3",
                            region_name=get_main_api_name(), expires=100000)

#
# common tests
#

@pytest.mark.auth_common
def test_object_create_bad_md5_invalid_short():
    e = _add_header_create_bad_object({'Content-MD5':'YWJyYWNhZGFicmE='})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_common
def test_object_create_bad_md5_bad():
    e = _add_header_create_bad_object({'Content-MD5':'rL0Y20xC+Fzt72VPzMSk2A=='})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'BadDigest'

@pytest.mark.auth_common
def test_object_create_bad_md5_trailing_data():
    # the Content-MD5 of 'bar' with more characters after its '==' padding
    e = _add_header_create_bad_object({'Content-MD5':'N7UdGUp1E+RbVvZSTy1R8g==AAAA'})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_common
def test_object_create_bad_md5_noncanonical_bits():
    # the Content-MD5 of 'bar' with non-zero unused bits in the last character;
    # it decodes to the same 16 bytes but is not the canonical base64 encoding
    e = _add_header_create_bad_object({'Content-MD5':'N7UdGUp1E+RbVvZSTy1R8h=='})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_common
def test_object_create_bad_md5_urlsafe_alphabet():
    # the Content-MD5 of 'bar' in the URL-safe alphabet; added after signing, as
    # the SigV4 signature check already refuses '-' in a signed Content-MD5
    bucket_name = get_new_bucket()
    client = get_client()
    def add_unsigned_md5(request, **kwargs):
        request.headers['Content-MD5'] = 'N7UdGUp1E-RbVvZSTy1R8g=='
    client.meta.events.register('before-send.s3.PutObject', add_unsigned_md5)
    e = assert_raises(ClientError, client.put_object, Bucket=bucket_name, Key='foo', Body='bar')
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_common
def test_object_create_bad_md5_empty():
    e = _add_header_create_bad_object({'Content-MD5':''})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_common
def test_object_create_bad_md5_none():
    bucket_name, key_name = _remove_header_create_object('Content-MD5')
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_common
def test_object_create_bad_expect_mismatch():
    bucket_name, key_name = _add_header_create_object({'Expect': 200})
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_common
def test_object_create_bad_expect_empty():
    bucket_name, key_name = _add_header_create_object({'Expect': ''})
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_common
def test_object_create_bad_expect_none():
    bucket_name, key_name = _remove_header_create_object('Expect')
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the content-length header
@pytest.mark.fails_on_rgw
def test_object_create_bad_contentlength_empty():
    e = _add_header_create_bad_object({'Content-Length':''})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400

@pytest.mark.auth_common
@pytest.mark.fails_on_mod_proxy_fcgi
def test_object_create_bad_contentlength_negative():
    # to test Content-Length=-1, we have to prevent the checksum calculation
    # from switching to STREAMING-UNSIGNED-PAYLOAD-TRAILER
    config = botocore.config.Config(request_checksum_calculation = 'when_required')
    client = get_client(config)
    bucket_name = get_new_bucket()
    key_name = 'foo'
    e = assert_raises(ClientError, client.put_object, Bucket=bucket_name, Key=key_name, ContentLength=-1)
    status = _get_status(e.response)
    assert status == 400

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the content-length header
@pytest.mark.fails_on_rgw
def test_object_create_bad_contentlength_none():
    remove = 'Content-Length'
    e = _remove_header_create_bad_object('Content-Length')
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 411
    assert error_code == 'MissingContentLength'

@pytest.mark.auth_common
def test_object_create_bad_contenttype_invalid():
    bucket_name, key_name = _add_header_create_object({'Content-Type': 'text/plain'})
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_common
def test_object_create_bad_contenttype_empty():
    client = get_client()
    key_name = 'foo'
    bucket_name = get_new_bucket()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar', ContentType='')

@pytest.mark.auth_common
def test_object_create_bad_contenttype_none():
    bucket_name = get_new_bucket()
    key_name = 'foo'
    client = get_client()
    # as long as ContentType isn't specified in put_object it isn't going into the request
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')


@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the authorization header
@pytest.mark.fails_on_rgw
def test_object_create_bad_authorization_empty():
    e = _add_header_create_bad_object({'Authorization': ''})
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to pass both the 'Date' and 'X-Amz-Date' header during signing and not 'X-Amz-Date' before
@pytest.mark.fails_on_rgw
def test_object_create_date_and_amz_date():
    date = formatdate(usegmt=True)
    bucket_name, key_name = _add_header_create_object({'Date': date, 'X-Amz-Date': date})
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to pass both the 'Date' and 'X-Amz-Date' header during signing and not 'X-Amz-Date' before
@pytest.mark.fails_on_rgw
def test_object_create_amz_date_and_no_date():
    date = formatdate(usegmt=True)
    bucket_name, key_name = _add_header_create_object({'Date': '', 'X-Amz-Date': date})
    client = get_client()
    client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

# the teardown is really messed up here. check it out
@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the authorization header
@pytest.mark.fails_on_rgw
def test_object_create_bad_authorization_none():
    e = _remove_header_create_bad_object('Authorization')
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the content-length header
@pytest.mark.fails_on_rgw
def test_bucket_create_contentlength_none():
    remove = 'Content-Length'
    _remove_header_create_bucket(remove)

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the content-length header
@pytest.mark.fails_on_rgw
def test_object_acl_create_contentlength_none():
    bucket_name = get_new_bucket()
    client = get_client()
    client.put_object(Bucket=bucket_name, Key='foo', Body='bar')

    remove = 'Content-Length'
    def remove_header(**kwargs):
        if (remove in kwargs['params']['headers']):
            del kwargs['params']['headers'][remove]

    client.meta.events.register('before-call.s3.PutObjectAcl', remove_header)
    client.put_object_acl(Bucket=bucket_name, Key='foo', ACL='public-read')

@pytest.mark.auth_common
def test_bucket_put_bad_canned_acl():
    bucket_name = get_new_bucket()
    client = get_client()

    headers = {'x-amz-acl': 'public-ready'}
    add_headers = (lambda **kwargs: kwargs['params']['headers'].update(headers))
    client.meta.events.register('before-call.s3.PutBucketAcl', add_headers)

    e = assert_raises(ClientError, client.put_bucket_acl, Bucket=bucket_name, ACL='public-read')
    status = _get_status(e.response)
    assert status == 400

@pytest.mark.auth_common
def test_bucket_create_bad_expect_mismatch():
    bucket_name = get_new_bucket_name()
    client = get_client()

    headers = {'Expect': 200}
    add_headers = (lambda **kwargs: kwargs['params']['headers'].update(headers))
    client.meta.events.register('before-call.s3.CreateBucket', add_headers)
    client.create_bucket(Bucket=bucket_name)

@pytest.mark.auth_common
def test_bucket_create_bad_expect_empty():
    headers = {'Expect': ''}
    _add_header_create_bucket(headers)

@pytest.mark.auth_common
# TODO: The request isn't even making it to the RGW past the frontend
# This test had 'fails_on_rgw' before the move to boto3
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_contentlength_empty():
    headers = {'Content-Length': ''}
    e = _add_header_create_bad_bucket(headers)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400

@pytest.mark.auth_common
@pytest.mark.fails_on_mod_proxy_fcgi
def test_bucket_create_bad_contentlength_negative():
    headers = {'Content-Length': '-1'}
    e = _add_header_create_bad_bucket(headers)
    status = _get_status(e.response)
    assert status == 400

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the content-length header
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_contentlength_none():
    remove = 'Content-Length'
    _remove_header_create_bucket(remove)

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to manipulate the authorization header
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_authorization_empty():
    headers = {'Authorization': ''}
    e = _add_header_create_bad_bucket(headers)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_common
# TODO: remove 'fails_on_rgw' and once we have learned how to manipulate the authorization header
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_authorization_none():
    e = _remove_header_create_bad_bucket('Authorization')
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
def test_object_create_bad_md5_invalid_garbage_aws2():
    v2_client = get_v2_client()
    headers = {'Content-MD5': 'AWS HAHAHA'}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_aws2
# TODO: remove 'fails_on_rgw' and once we have learned how to manipulate the Content-Length header
@pytest.mark.fails_on_rgw
def test_object_create_bad_contentlength_mismatch_below_aws2():
    v2_client = get_v2_client()
    content = 'bar'
    length = len(content) - 1
    headers = {'Content-Length': str(length)}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'BadDigest'

@pytest.mark.auth_aws2
# TODO: remove 'fails_on_rgw' and once we have learned how to manipulate the authorization header
@pytest.mark.fails_on_rgw
def test_object_create_bad_authorization_incorrect_aws2():
    v2_client = get_v2_client()
    headers = {'Authorization': 'AWS AKIAIGR7ZNNBHC5BKSUB:FWeDfwojDSdS2Ztmpfeubhd9isU='}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'InvalidDigest'

@pytest.mark.auth_aws2
# TODO: remove 'fails_on_rgw' and once we have learned how to manipulate the authorization header
@pytest.mark.fails_on_rgw
def test_object_create_bad_authorization_invalid_aws2():
    v2_client = get_v2_client()
    headers = {'Authorization': 'AWS HAHAHA'}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidArgument'

@pytest.mark.auth_aws2
def test_object_create_bad_ua_empty_aws2():
    v2_client = get_v2_client()
    headers = {'User-Agent': ''}
    bucket_name, key_name = _add_header_create_object(headers, v2_client)
    v2_client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_aws2
def test_object_create_bad_ua_none_aws2():
    v2_client = get_v2_client()
    remove = 'User-Agent'
    bucket_name, key_name = _remove_header_create_object(remove, v2_client)
    v2_client.put_object(Bucket=bucket_name, Key=key_name, Body='bar')

@pytest.mark.auth_aws2
def test_object_create_bad_date_invalid_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Bad Date'}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
def test_object_create_bad_date_empty_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': ''}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the date header
@pytest.mark.fails_on_rgw
def test_object_create_bad_date_none_aws2():
    v2_client = get_v2_client()
    remove = 'x-amz-date'
    e = _remove_header_create_bad_object(remove, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
def test_object_create_bad_date_before_today_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Tue, 07 Jul 2010 21:53:04 GMT'}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'RequestTimeTooSkewed'

@pytest.mark.auth_aws2
def test_object_create_bad_date_before_epoch_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Tue, 07 Jul 1950 21:53:04 GMT'}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
def test_object_create_bad_date_after_end_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Tue, 07 Jul 9999 21:53:04 GMT'}
    e = _add_header_create_bad_object(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'RequestTimeTooSkewed'

@pytest.mark.auth_aws2
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the date header
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_authorization_invalid_aws2():
    v2_client = get_v2_client()
    headers = {'Authorization': 'AWS HAHAHA'}
    e = _add_header_create_bad_bucket(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 400
    assert error_code == 'InvalidArgument'

@pytest.mark.auth_aws2
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_ua_empty_aws2():
    v2_client = get_v2_client()
    headers = {'User-Agent': ''}
    _add_header_create_bucket(headers, v2_client)

@pytest.mark.auth_aws2
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_ua_none_aws2():
    v2_client = get_v2_client()
    remove = 'User-Agent'
    _remove_header_create_bucket(remove, v2_client)

@pytest.mark.auth_aws2
def test_bucket_create_bad_date_invalid_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Bad Date'}
    e = _add_header_create_bad_bucket(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
def test_bucket_create_bad_date_empty_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': ''}
    e = _add_header_create_bad_bucket(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
# TODO: remove 'fails_on_rgw' and once we have learned how to remove the date header
@pytest.mark.fails_on_rgw
def test_bucket_create_bad_date_none_aws2():
    v2_client = get_v2_client()
    remove = 'x-amz-date'
    e = _remove_header_create_bad_bucket(remove, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws2
def test_bucket_create_bad_date_before_today_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Tue, 07 Jul 2010 21:53:04 GMT'}
    e = _add_header_create_bad_bucket(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'RequestTimeTooSkewed'

@pytest.mark.auth_aws2
def test_bucket_create_bad_date_after_today_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Tue, 07 Jul 2030 21:53:04 GMT'}
    e = _add_header_create_bad_bucket(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'RequestTimeTooSkewed'

@pytest.mark.auth_aws2
def test_bucket_create_bad_date_before_epoch_aws2():
    v2_client = get_v2_client()
    headers = {'x-amz-date': 'Tue, 07 Jul 1950 21:53:04 GMT'}
    e = _add_header_create_bad_bucket(headers, v2_client)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.auth_aws4
def test_sigv4_host_good():
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
    )
    signer.add_auth(req)
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_host_bad():
    # This passes even without the check in `get_v4_canonical_headers`
    # since the signatures don't match.
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
    )
    signer.add_auth(req)
    authorization = req.headers['Authorization']
    authorization = authorization.replace("SignedHeaders=host;", "SignedHeaders=")
    del req.headers['Authorization']
    req.headers['Authorization'] = authorization
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 403)

@pytest.mark.auth_aws4
def test_sigv4_xamz_good():
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
        headers={"x-amz-benevolent": "good-header"},
    )
    signer.add_auth(req)
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_xamz_bad():
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
        headers={"x-amz-benevolent": "good-header"},
    )
    signer.add_auth(req)
    req.headers['x-amz-malevolent'] = 'evil-header'
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 403)

@pytest.mark.auth_aws4
def test_sigv4_contenttype_good():
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
        headers={"content-type": "application/octet-stream"},
    )
    signer.add_auth(req)
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_contenttype_unsigned():
    # An unsigned Content-Type must be ACCEPTED: AWS documents it as optional
    # in the signature, and real S3 accepts it. See the rationale in
    # get_v4_canonical_headers() (src/rgw/rgw_auth_s3.cc).
    # test_sigv4_xamz_bad still pins the CVE-2026-54330 behaviour.
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
    )
    signer.add_auth(req)
    req.headers["content-type"] = "application/octet-stream"
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_missing_header():
    # This passes even without the check in `get_v4_canonical_headers`
    # since the signatures don't match.
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
        headers={"x-amz-problematic": "dubious-header"},
    )
    signer.add_auth(req)
    del req.headers['x-amz-problematic']
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 403)

@pytest.mark.auth_aws4
def test_sigv4_with_signed_content_sha256():
    signer = _get_s3sigv4_signer()
    req = AWSRequest(method="GET", url=get_config_endpoint() + "/")
    signer.add_auth(req)
    assert req.url is not None
    assert 'x-amz-content-sha256' in req.headers
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_without_signed_content_sha256():
    # custom signer that excludes x-amz-content-sha256 from signed-headers
    class CustomAuth(S3SigV4Auth):
        def headers_to_sign(self, request):
            saved = request.headers['x-amz-content-sha256']
            del request.headers['x-amz-content-sha256']
            result = super().headers_to_sign(request)
            request.headers['x-amz-content-sha256'] = saved
            return result

    creds = Credentials(access_key=get_main_aws_access_key(),
                        secret_key=get_main_aws_secret_key())
    signer = CustomAuth(credentials=creds, service_name="s3",
                        region_name=get_main_api_name())
    req = AWSRequest(method="GET", url=get_config_endpoint() + "/")
    signer.add_auth(req)
    assert req.url is not None
    assert 'x-amz-content-sha256' in req.headers
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_xgoog_signed():
    signer = _get_s3sigv4_signer()
    req = AWSRequest(
        method="GET",
        url=get_config_endpoint() + "/",
        headers={"x-goog-benevolent": "good-header"},
    )
    signer.add_auth(req)
    assert req.url is not None
    resp = requests.get(req.url, headers=dict(req.headers), verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_presigned_xamz_bad():
    signer = _get_s3sigv4_query_signer()
    req = AWSRequest(method="GET", url=get_config_endpoint() + "/")
    signer.add_auth(req)
    resp = requests.get(req.url, headers={'x-amz-malevolent': 'evil-header'})
    assert(resp.status_code == 403)

@pytest.mark.auth_aws4
def test_sigv4_presigned_contenttype_unsigned():
    # A presigned URL only signs `host`, so any uploader that sends its own
    # content-type sends it unsigned. Of course every browser does this, so
    # thats the most common S3 upload shape in the wild and it has to work.
    signer = _get_s3sigv4_query_signer()
    req = AWSRequest(method="GET", url=get_config_endpoint() + "/")
    signer.add_auth(req)
    resp = requests.get(req.url, headers={'content-type': 'application/octet-stream'},
                        verify=get_config_ssl_verify())
    assert(resp.status_code == 200)

@pytest.mark.auth_aws4
def test_sigv4_presigned_contenttype_plus_xamz_bad():
    # ...but an unsigned x-amz- header sitting alongside an unsigned
    # content-type still has to be rejected. Thats the combination a careless
    # relaxation of the header checks would let slip through.
    signer = _get_s3sigv4_query_signer()
    req = AWSRequest(method="GET", url=get_config_endpoint() + "/")
    signer.add_auth(req)
    resp = requests.get(req.url, headers={'content-type': 'application/octet-stream',
                                          'x-amz-malevolent': 'evil-header'},
                        verify=get_config_ssl_verify())
    assert(resp.status_code == 403)

@pytest.mark.auth_aws4
def test_sigv4_presigned_good():
    signer = _get_s3sigv4_query_signer()
    req = AWSRequest(method="GET", url=get_config_endpoint() + "/")
    signer.add_auth(req)
    resp = requests.get(req.url)
    assert(resp.status_code == 200)


@pytest.mark.auth_aws2
def test_sigv2_presigned_meta_lines_packed_into_one_query_value():
    # The SigV2 string to sign writes each query x-amz-meta-* line as
    # name:value and a newline, unescaped, after url-decoding it, so one
    # parameter whose value holds %0A signs as the several lines it spells:
    # x-amz-meta-a=1%0Ax-amz-meta-b:2 signs as the two lines a presigned PUT
    # with both names signs, yet stores one attr. It has to be refused.
    bucket = get_new_bucket()
    client = get_client()
    creds = Credentials(access_key=get_main_aws_access_key(), secret_key=get_main_aws_secret_key())
    req = AWSRequest(method='PUT', url=get_config_endpoint() + '/' + bucket + '/key',
                     headers={'X-Amz-Meta-A': '1', 'X-Amz-Meta-B': '2'})
    HmacV1QueryAuth(credentials=creds, expires=3600).add_auth(req)
    parts = urlsplit(req.url)
    params = parts.query.split('&')
    assert('x-amz-meta-a=1' in params and 'x-amz-meta-b=2' in params)
    packed = ['x-amz-meta-a=1%0Ax-amz-meta-b%3A2' if p == 'x-amz-meta-a=1' else p
              for p in params if p != 'x-amz-meta-b=2']
    resp = requests.put(parts._replace(query='&'.join(packed)).geturl(), data=b'packed',
                        verify=get_config_ssl_verify())
    assert(resp.status_code == 403)
    e = assert_raises(ClientError, client.head_object, Bucket=bucket, Key='key')
    assert(_get_status(e.response) == 404)

    # the URL as signed stores both attrs
    resp = requests.put(req.url, data=b'signed', verify=get_config_ssl_verify())
    assert(resp.status_code == 200)
    assert(client.head_object(Bucket=bucket, Key='key')['Metadata'] == {'a': '1', 'b': '2'})


@pytest.mark.auth_aws2
def test_sigv2_presigned_meta_name_with_colon():
    # A query x-amz-meta-* line is name:value, so a colon in the name moves
    # the boundary: the name x-amz-meta-a:x with the value y signs as
    # x-amz-meta-a with the value x:y, yet names another attr. No header name
    # holds a colon. It has to be refused.
    bucket = get_new_bucket()
    client = get_client()
    creds = Credentials(access_key=get_main_aws_access_key(), secret_key=get_main_aws_secret_key())
    req = AWSRequest(method='PUT', url=get_config_endpoint() + '/' + bucket + '/key',
                     headers={'X-Amz-Meta-A': 'x:y'})
    HmacV1QueryAuth(credentials=creds, expires=3600).add_auth(req)
    parts = urlsplit(req.url)
    params = parts.query.split('&')
    assert('x-amz-meta-a=x%3Ay' in params)
    moved = ['x-amz-meta-a%3Ax=y' if p == 'x-amz-meta-a=x%3Ay' else p for p in params]
    resp = requests.put(parts._replace(query='&'.join(moved)).geturl(), data=b'moved',
                        verify=get_config_ssl_verify())
    assert(resp.status_code == 403)
    e = assert_raises(ClientError, client.head_object, Bucket=bucket, Key='key')
    assert(_get_status(e.response) == 404)

    # the URL as signed stores the value with its colon
    resp = requests.put(req.url, data=b'signed', verify=get_config_ssl_verify())
    assert(resp.status_code == 200)
    assert(client.head_object(Bucket=bucket, Key='key')['Metadata'] == {'a': 'x:y'})


@pytest.mark.auth_aws2
def test_sigv2_presigned_copy_source_moved_to_expires():
    # A presigned URL's Expires is the SigV2 date line, written as sent, and
    # its expiry is read with atoll, which stops at the first non-digit. So a
    # signed X-Amz-Copy-Source line resent inside Expires, after %0A, keeps
    # the signature and drops the copy, turning the CopyObject into a
    # PutObject of the request's body. It has to be refused.
    bucket = get_new_bucket()
    client = get_client()
    client.put_object(Bucket=bucket, Key='src', Body=b'source')
    signer = HmacV1Auth(credentials=Credentials(access_key=get_main_aws_access_key(),
                                                secret_key=get_main_aws_secret_key()))
    expires = str(int(time.time()) + 3600)
    signature = signer.sign_string('PUT\n\n\n' + expires + '\nx-amz-copy-source:' + bucket + '/src\n/' + bucket + '/dst')
    url = get_config_endpoint() + '/' + bucket + '/dst?AWSAccessKeyId=' + get_main_aws_access_key()
    sig = '&' + urlencode({'Signature': signature})
    resp = requests.put(url + '&Expires=' + expires + '%0Ax-amz-copy-source%3A' + bucket + '%2Fsrc' + sig,
                        verify=get_config_ssl_verify())
    assert(resp.status_code == 403)
    e = assert_raises(ClientError, client.head_object, Bucket=bucket, Key='dst')
    assert(_get_status(e.response) == 404)

    # the same signature with the header as signed copies the source
    resp = requests.put(url + '&Expires=' + expires + sig, headers={'X-Amz-Copy-Source': bucket + '/src'},
                        verify=get_config_ssl_verify())
    assert(resp.status_code == 200)
    assert(client.get_object(Bucket=bucket, Key='dst')['Body'].read() == b'source')


@pytest.mark.auth_aws2
def test_sigv2_presigned_get_with_version_id_packed_into_content_disposition():
    # The SigV2 canonical resource joins the signed sub-resources with '&'
    # and writes each url-decoded value unescaped, so the one parameter
    # response-content-disposition=attachment%26versionId%3DV signs as
    # response-content-disposition=attachment&versionId=V, yet names no
    # version, and the GET would serve the current one. It has to be refused.
    bucket = get_new_bucket()
    client = get_client()
    client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    version_id = client.put_object(Bucket=bucket, Key='key', Body=b'version 1')['VersionId']
    client.put_object(Bucket=bucket, Key='key', Body=b'version 2')
    creds = Credentials(access_key=get_main_aws_access_key(), secret_key=get_main_aws_secret_key())
    pair = urlencode({'response-content-disposition': 'attachment', 'versionId': version_id})
    req = AWSRequest(method='GET', url=get_config_endpoint() + '/' + bucket + '/key?' + pair)
    HmacV1QueryAuth(credentials=creds, expires=3600).add_auth(req)
    parts = urlsplit(req.url)
    assert(parts.query.startswith(pair + '&'))
    packed = (urlencode({'response-content-disposition': 'attachment&versionId=' + version_id}) +
              parts.query[len(pair):])
    resp = requests.get(parts._replace(query=packed).geturl(), verify=get_config_ssl_verify())
    assert(resp.status_code == 403)

    # the URL as signed serves the signed version
    resp = requests.get(req.url, verify=get_config_ssl_verify())
    assert(resp.status_code == 200)
    assert(resp.content == b'version 1')
