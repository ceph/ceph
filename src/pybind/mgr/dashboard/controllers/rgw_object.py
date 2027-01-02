# -*- coding: utf-8 -*-

from typing import Optional, Union

from ..security import Scope
from ..services.rgw_object import RgwObjects
from . import APIDoc, APIRouter, EndpointDoc
from .rgw import RgwRESTController

OBJECT_LIST_SCHEMA = {
    'objects': ([{
        'key': (str, 'Object key'),
        'size': (int, 'Object size in bytes'),
        'last_modified': (str, 'Last modification time (ISO 8601)'),
        'etag': (str, 'Object ETag'),
        'storage_class': (str, 'Storage class'),
    }], 'Objects matching the request'),
    'common_prefixes': ([str], 'Keys grouped by the delimiter ("folders")'),
    'is_truncated': (bool, 'True if more results are available'),
    'key_count': (int, 'Number of entries (objects and common prefixes) returned'),
    'prefix': (str, 'Prefix used for the request'),
    'next_continuation_token': (str, 'Token to pass as continuation_token to get the next page'),
    'bucket_num_objects': (int, 'Number of objects of the whole bucket (bucket statistics, '
                                'independent of prefix and delimiter)'),
}


@APIRouter('/rgw/bucket/{bucket}/object', Scope.RGW)
@APIDoc("RGW Object Management API", "RgwObject")
class RgwObjectController(RgwRESTController):
    @EndpointDoc("List the objects of a bucket",
                 parameters={
                     'bucket': (str, 'Bucket name, [<tenant>/]<bucket>'),
                     'prefix': (str, 'Only return keys starting with this prefix'),
                     'delimiter': (str, 'Group keys sharing the prefix up to this '
                                        'delimiter into common prefixes'),
                     'max_keys': (int, 'Maximum number of entries per page (1-1000)'),
                     'continuation_token': (str, 'Token returned by the previous page'),
                     'daemon_name': (str, 'Name of the daemon'),
                 },
                 responses={200: OBJECT_LIST_SCHEMA})
    def list(self, bucket: str, prefix: Optional[str] = None,
             delimiter: Optional[str] = None,
             max_keys: Union[int, str] = RgwObjects.MAX_KEYS_LIMIT,
             continuation_token: Optional[str] = None, daemon_name: Optional[str] = None):
        """
        List objects using S3 ListObjectsV2 pagination. Keys are always
        returned in ascending lexicographic order: S3 has no server-side
        sorting, so any other ordering has to be applied by the client.
        """
        return RgwObjects.list_objects(bucket, prefix=prefix, delimiter=delimiter,
                                       max_keys=max_keys,
                                       continuation_token=continuation_token,
                                       daemon_name=daemon_name)
