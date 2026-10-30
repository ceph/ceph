from errno import EINVAL
from uuid import uuid4, UUID
from os.path import join
from logging import getLogger

from .exception import VolumeException, InvalidUuidError


log = getLogger(__name__)


def gen_uuid():
    return str(uuid4())


def verify_uuid(uuid):
    '''
    If UUID is invaid, raise InvalidUuidError.
    '''
    assert type(uuid) in (bytes, str), \
        f'invalid type. type(uuid) = {type(uuid)} uuid = {uuid}'

    try:
        UUID(to_str(uuid), version=4)
    except Exception as e:
        raise InvalidUuidError(EINVAL,
                               f'invalid uuid. uuid = {uuid}. exception that '
                               f'was raised by uuid module: {e}')


def to_bytes(val):
    '''
    Convert val to UTF-8 encoded bytes. Valid types: str and bytes.
    '''
    if type(val) is bytes:
        return val
    elif type(val) is str:
        return val.encode('utf-8')
    else:
        raise VolumeException(EINVAL,
                              f'invalid type. type(val) = {type(val)} '
                              f'val = {val}')


def to_str(*args):
    '''
    Convert all of args to str. Valid types: str, bytes, int, float and bool.

    :rtype: str or list of str
    '''
    retval = []
    for val in args:
        val_type = type(val)
        if val_type is str:
            retval.append(val)
        elif val_type is bytes:
            retval.append(val.decode('utf-8'))
        elif val_type in (int, float, bool):
            retval.append(str(val))
        else:
            raise VolumeException(EINVAL,
                                  f'invalid type. val_type = {val_type} '
                                  f'val = {val} args = {args}')

    return retval if len(retval) > 1 else retval[0]


def safe_join(*args) -> bytes:
    '''
    Convert members of args to bytes, pass them to os.path.join(), and return
    its return value.

    Acceptable types: str and bytes.
    '''
    assert args
    join_args = [to_bytes(val) for val in args]

    for val in join_args[1:]:
        if val.startswith(b'/'):
            raise VolumeException(EINVAL,
                                  'safe_join() received non-first arg starting '
                                  f'with "/", args = {args}')

    return join(*join_args)
