import os
from os.path import dirname, basename

from .group import Group
from ..utils import to_str


def splitall(path):
    if path == "/":
        return ["/"]
    s = os.path.split(path)
    return splitall(s[0]) + [s[1]]


def resolve_group_and_subvolume_name(vol_spec, sv_path):
    '''
    :returns: (group name, subvol name)
    '''
    sv_path = to_str(sv_path)
    if basename(sv_path) == 'mnt':
        sv_base_path = dirname(dirname(dirname(sv_path)))
    else:
        sv_base_path = sv_path

    vol_base_dir_name = dirname(dirname(sv_base_path))
    if vol_base_dir_name != vol_spec.VOL_BASE_PATH:
        assert False
    sv_name = basename(sv_base_path)
    svg_name = basename(dirname(sv_base_path))

    # deal with default group name
    svg_name = None if svg_name == Group.NO_GROUP_NAME else svg_name
    return svg_name, sv_name


def resolve_trash(vol_spec, path):
    parts = splitall(path)
    if len(parts) != 6 or \
       os.path.join(parts[0], parts[1]) != vol_spec.VOL_BASE_PATH or \
       parts[4] != '.trash':
        return None
    groupname = None if parts[2] == Group.NO_GROUP_NAME else parts[2]
    subvolname = parts[3]
    return (groupname, subvolname)
