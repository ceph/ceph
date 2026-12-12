# vim: expandtab shiftwidth=4 softtabstop=4

import argparse
from textwrap import dedent
from typing import List
from ceph_volume import terminal

# Imported for their side effect: each module registers its
# subcommand, and `self.mapper` is built from that registration.  They
# look unused to flake8 and removing them would leave `ceph-volume zfs`
# with no subcommands at all.
from . import inventory  # noqa: F401
from . import prepare  # noqa: F401
from . import zap  # noqa: F401


class ZFSDEV(object):

    help = 'Use ZFS to deploy OSDs'

    _help = dedent("""
        Use ZFS to deploy OSDs

        {sub_help}
    """)

    def __init__(self, argv: List[str]) -> None:
        self.argv = argv

    def print_help(self, sub_help: str) -> str:
        return self._help.format(sub_help=sub_help)

    def main(self) -> None:
        terminal.dispatch(self.mapper, self.argv)  # type: ignore[attr-defined]
        sub_help = terminal.subhelp(self.mapper)  # type: ignore[attr-defined]
        parser = argparse.ArgumentParser(
            prog='ceph-volume zfs',
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description=self.print_help(sub_help),
        )
        parser.parse_args(self.argv)
        if len(self.argv) <= 1:
            return parser.print_help()
