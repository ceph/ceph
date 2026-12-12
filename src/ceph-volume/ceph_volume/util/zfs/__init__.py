"""
Helpers shared by the FreeBSD ZFS backend and its ceph-volume plugin.

They live here rather than in the plugin because
ceph_volume.objectstore.zfs needs them too, and core must not import
from a plugin.
"""

# A GEOM transform stacks its own suffix onto the provider it sits on,
# and they nest: a journalled, encrypted partition is da4p3.eli.journal.
GEOM_SUFFIXES = ('.eli', '.journal', '.nop')


def strip_dev_prefix(name: str) -> str:
    """
    '/dev/da0' -> 'da0'; a name that is already bare is returned as it
    is.

    Anchored on purpose.  A plain replace('/dev/', '') also cuts the
    string out of the middle of a name, which is a real risk for the
    nested paths ZFS hands around: a dataset called 'dev' turns
    '/dev/zvol/tank/dev/block' into 'zvol/tankblock'.

    This is what the commands that write to a device use.  They must
    act on the device that was named and no other, so the GEOM suffix
    stays on.
    """
    return name[len('/dev/'):] if name.startswith('/dev/') else name


def normalize_diskname(name: str) -> str:
    """
    Reduces a device name to the bare name GEOM knows it by, dropping
    everything that can be dropped:

      '/dev/da0'              -> 'da0'
      '/dev/da4p3.eli'        -> 'da4p3'
      'da4p3.eli.journal'     -> 'da4p3'

    For looking a device up, for comparing two names that may be
    written differently, and for spotting that a name is a transform
    of something else (bare != given).

    NOT for deciding what to write to: stripping .eli turns the
    encrypted provider into the disk underneath it, and acting on that
    would write straight through the GELI layer -- destroying the
    container the caller meant to use.  Use strip_dev_prefix() there.

    It resolves no labels either.  '/dev/gpt/zfs0' and
    '/dev/gptid/<uuid>' come back with only the prefix gone, because
    turning those into a provider name takes a glabel lookup, which
    gpart.resolve_device() does.
    """
    name = strip_dev_prefix(name)
    stripped = True
    while stripped:
        stripped = False
        for suffix in GEOM_SUFFIXES:
            if name.endswith(suffix):
                name = name[:-len(suffix)]
                stripped = True
    return name


def dev_path(name: str) -> str:
    """
    The other direction: 'da0' -> '/dev/da0', and '/dev/da0' is left
    alone rather than becoming '/dev//dev/da0'.

    Keeps any GEOM suffix, since this builds a path to use or to show
    and da4p3.eli is a different device from da4p3.
    """
    return '/dev/' + strip_dev_prefix(name)
