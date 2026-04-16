# -*- coding: utf-8 -*-

import argparse

from ceph_volume import terminal
from ceph_volume.objectstore.lvm import Lvm as LVMActivate
from ceph_volume.objectstore.raw import Raw as RAWActivate
from ceph_volume.objectstore.raw import RawSeastore as RAWSeastoreActivate
from ceph_volume.devices.simple.activate import Activate as SimpleActivate
from ceph_volume.util.lvm_osd_mappers import OsdLvmMappers

class Activate(object):

    help = "Activate an OSD"

    def __init__(self, argv):
        self.argv = argv

    def main(self):
        parser = argparse.ArgumentParser(
            prog='ceph-volume activate',
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description=self.help,
        )
        parser.add_argument(
            '--osd-id',
            help='OSD ID to activate'
        )
        parser.add_argument(
            '--osd-uuid',
            help='OSD UUID to activate',
            dest='osd_fsid'
        )
        parser.add_argument(
            '--no-systemd',
            dest='no_systemd',
            action='store_true',
            help='Skip creating and enabling systemd units and starting OSD services'
        )
        parser.add_argument(
            '--no-tmpfs',
            action='store_true',
            help='Do not use a tmpfs mount for OSD data dir'
        )
        self.args = parser.parse_args(self.argv)

        # Close the LVM mappers to force a 'refresh'
        # Avoid that raw activates a LVM osd that is already activated
        # Only do this when both filters are available, because the mapper
        # lookup builds LVM tag strings and will fail if osd_fsid is None.
        # That lookup already lists the LVs for this id and fsid.
        mappers = None
        if self.args.osd_id is not None and self.args.osd_fsid is not None:
            mappers = OsdLvmMappers(self.args.osd_id, self.args.osd_fsid)
            mappers.close()

        # LVM activation needs the block LV. A db or wal LV alone must
        # still go through the raw scan.
        lvm_osd = mappers is not None and mappers.block_volume is not None
        if not lvm_osd:
            # first try raw bluestore
            try:
                raw_activate = RAWActivate(self.args)
                raw_activate.activate()
                return
            except Exception as e:
                terminal.info(f'Failed to activate via raw bluestore: {e}')
            # then try raw seastore
            try:
                raw_seastore_activate = RAWSeastoreActivate(self.args)
                raw_seastore_activate.activate()
                return
            except Exception as e:
                terminal.info(f'Failed to activate via raw seastore: {e}')

        # then try lvm
        try:
            lvm_activate = LVMActivate(argparse.Namespace(
                no_tmpfs=self.args.no_tmpfs,
                no_systemd=self.args.no_systemd,
                osd_fsid=self.args.osd_fsid))
            lvm_activate.activate(None,
                                  self.args.osd_id,
                                  self.args.osd_fsid)
            return
        except Exception as e:
            if lvm_osd:
                raise
            terminal.info(f'Failed to activate via LVM: {e}')

        # then try simple
        try:
            SimpleActivate([]).activate(
                argparse.Namespace(
                    osd_id=self.args.osd_id,
                    osd_fsid=self.args.osd_fsid,
                    no_systemd=self.args.no_systemd,
                )
            )
            return
        except Exception as e:
            terminal.info(f'Failed to activate via simple: {e}')

        terminal.error('Failed to activate any OSD(s)')
