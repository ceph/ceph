# -*- coding: utf-8 -*-
import logging
from typing import Any, Dict, Optional, Union

from ..exceptions import DashboardException
from ..rest_client import RequestException
from ..tools import json_str_to_object
from .rgw_client import RgwClient
from .rgw_iam import RgwAccounts
from .service import RgwServiceManager

logger = logging.getLogger('rgw_object')


class RgwObjects:
    """Object level operations of an RGW bucket (S3 API)."""

    MAX_KEYS_LIMIT = 1000

    @staticmethod
    def get_s3_bucket_name(bucket_name: str, tenant: Optional[str] = None) -> str:
        """
        >>> RgwObjects.get_s3_bucket_name('bucket-name', 'tenant')
        'tenant:bucket-name'
        >>> RgwObjects.get_s3_bucket_name('tenant/bucket-name', 'tenant')
        'tenant:bucket-name'
        >>> RgwObjects.get_s3_bucket_name('bucket-name')
        'bucket-name'
        """
        bucket_name = bucket_name[bucket_name.find('/') + 1:]
        if tenant:
            bucket_name = '{}:{}'.format(tenant, bucket_name)
        return bucket_name

    @classmethod
    def _get_bucket_info(cls, bucket: str, daemon_name: Optional[str]) -> Dict[str, Any]:
        try:
            instance = RgwClient.admin_instance(daemon_name=daemon_name)
            result = instance.proxy('GET', 'bucket', {'bucket': bucket}, None)
            return json_str_to_object(result)
        except (DashboardException, RequestException) as e:
            # the status of the RGW response, else the one of the exception itself
            status = (getattr(getattr(e, 'response', None), 'status_code', None)
                      or getattr(e, 'status_code', None)
                      or getattr(e, 'status', None)
                      or 500)
            raise DashboardException(e, http_status_code=status, component='rgw')

    @staticmethod
    def _get_owner(owner: str, daemon_name: Optional[str]) -> str:
        # Buckets owned by an account can't be accessed with the account id as
        # an S3 user, the dashboard user is used for them instead.
        accounts = RgwAccounts.get_accounts(daemon_name)
        return owner if owner not in accounts else RgwServiceManager.user

    @staticmethod
    def _get_num_objects(bucket_info: Dict[str, Any]) -> int:
        """
        >>> RgwObjects._get_num_objects({'usage': {'rgw.main': {'num_objects': 7}}})
        7
        >>> RgwObjects._get_num_objects({'usage': {}})
        0
        >>> RgwObjects._get_num_objects({})
        0
        """
        usage = bucket_info.get('usage') or {}
        return (usage.get('rgw.main') or {}).get('num_objects') or 0

    @classmethod
    def _validate_max_keys(cls, max_keys: Union[int, str]) -> int:
        try:
            value = int(max_keys)
        except (TypeError, ValueError):
            raise DashboardException(msg='max_keys must be an integer',
                                     http_status_code=400, component='rgw')
        if not 1 <= value <= cls.MAX_KEYS_LIMIT:
            raise DashboardException(
                msg='max_keys must be between 1 and {}'.format(cls.MAX_KEYS_LIMIT),
                http_status_code=400, component='rgw')
        return value

    @classmethod
    def list_objects(cls, bucket: str, prefix: Optional[str] = None,
                     delimiter: Optional[str] = None,
                     max_keys: Union[int, str] = MAX_KEYS_LIMIT,
                     continuation_token: Optional[str] = None,
                     daemon_name: Optional[str] = None) -> Dict[str, Any]:
        """
        List one page of the objects of a bucket. The result also contains
        'bucket_num_objects', the number of objects of the whole bucket as
        reported by the bucket statistics. S3 can't tell the total of a
        listing, this lets clients size a paginator without listing everything.
        :param bucket: Bucket name, [<tenant>/]<bucket>.
        :param prefix: Only return keys starting with this prefix.
        :param delimiter: Group keys sharing the prefix up to the delimiter.
        :param max_keys: Page size (1-1000).
        :param continuation_token: Token returned by the previous page.
        :param daemon_name: Name of the RGW daemon to use.
        """
        max_keys = cls._validate_max_keys(max_keys)
        bucket_info = cls._get_bucket_info(bucket, daemon_name)
        s3_bucket_name = cls.get_s3_bucket_name(bucket_info['bucket'], bucket_info['tenant'])
        owner = cls._get_owner(bucket_info['owner'], daemon_name)
        rgw_client = RgwClient.instance(owner, daemon_name)
        result = rgw_client.list_objects(s3_bucket_name, prefix=prefix, delimiter=delimiter,
                                         max_keys=max_keys,
                                         continuation_token=continuation_token)
        return {**result, 'bucket_num_objects': cls._get_num_objects(bucket_info)}
