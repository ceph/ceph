from __future__ import print_function
from typing import Any, Dict, Optional, Tuple, List as _List
import os
import argparse
import json
import logging
from textwrap import dedent
from ceph_volume import decorators, process
from ceph_volume.util import disk
from ceph_volume.api import lvm

logger = logging.getLogger(__name__)


def direct_report(devices: Optional[_List[str]] = None) -> Dict[str, Any]:
    """
    Other non-cli consumers of listing information will want to consume the
    report without the need to parse arguments or other flags. This helper
    bypasses the need to deal with the class interface which is meant for cli
    handling.
    """
    _list = List([])
    return _list.generate(devices)

def _show_label(devices: _List[str]) -> Tuple[Optional[Dict[str, Any]], int]:
    """
    Run ``ceph-bluestore-tool show-label`` on ``devices`` and return the
    parsed JSON (``None`` when it could not be obtained) and the return code.
    """
    command: _List[str] = ['ceph-bluestore-tool',
                           'show-label', '--bdev_aio_poll_ms=1']
    for device in devices:
        command.extend(['--dev', device])
    out, err, rc = process.call(command, verbose_on_failure=False)
    if rc:
        logger.debug(f"ceph-bluestore-tool couldn't detect any BlueStore device.\n{out}\n{err}")
        return None, rc
    try:
        return json.loads(''.join(out)), rc
    except ValueError as e:
        logger.warning(f'unable to parse ceph-bluestore-tool output for {devices}: {e}\n{out}')
        return None, rc


def _parse_bluestore_labels(devices: _List[str], oj: Dict[str, Any]) -> Dict[str, Any]:
    result: Dict[str, Any] = {}
    for device in devices:
        if device not in oj:
            # should be impossible, so warn
            logger.warning(f'skipping device {device} because it is not reported in ceph-bluestore-tool output: {oj}')
        if oj.get(device):
            try:
                osd_uuid = oj[device]['osd_uuid']
                result.setdefault(osd_uuid, {}).update(disk.bluestore_info(device, oj))
            except KeyError as e:
                # this will appear for devices that have a bluestore header but aren't valid OSDs
                # for example, due to incomplete rollback of OSDs: https://tracker.ceph.com/issues/51869
                logger.error(f'device {device} does not have all BlueStore data needed to be a valid OSD: {oj}\n{e}')
    return result


def _get_bluestore_info(devices: _List[str]) -> Dict[str, Any]:
    oj, rc = _show_label(devices)
    if oj is not None:
        return _parse_bluestore_labels(devices, oj)
    if rc == 1:
        # ceph-bluestore-tool exits with 1 when none of the devices has a label
        return {}

    # The tool crashed or produced unusable output. Don't let one bad device
    # hide every OSD: inspect the devices one at a time.
    # See https://tracker.ceph.com/issues/77968
    logger.warning(f'ceph-bluestore-tool show-label failed with rc={rc} on {devices}')
    if len(devices) < 2:
        return {}
    result: Dict[str, Any] = {}
    for device in devices:
        oj, _ = _show_label([device])
        if oj is not None:
            for osd_uuid, info in _parse_bluestore_labels([device], oj).items():
                result.setdefault(osd_uuid, {}).update(info)
    return result


class List(object):

    help = 'list BlueStore OSDs on raw devices'

    def __init__(self, argv: _List[str]) -> None:
        self.argv = argv
        self.info_devices: _List[Dict[str, str]] = []
        self.devices_to_scan: _List[str] = []
        self._lvs_by_realpath: Dict[str, _List[Any]] = {}

    def exclude_invalid_devices(self, devices: _List[Dict[str, str]]) -> _List[Dict[str, str]]:
        return [
            dev
            for dev in devices
            if (dev_name := dev["NAME"]) and os.path.exists(dev_name)
        ]

    def exclude_atari_partitions(self) -> None:
        result: _List[str] = []
        for info_device in self.info_devices:
            path = info_device['NAME']
            parent_device = info_device.get('PKNAME')
            if parent_device:
                try:
                    if disk.has_bluestore_label(parent_device):
                        logger.warning(('ignoring child device {} whose parent {} is a BlueStore OSD.'.format(path, parent_device),
                                        'device is likely a phantom Atari partition. device info: {}'.format(info_device)))
                        continue
                except OSError as e:
                    logger.error(('ignoring child device {} to avoid reporting invalid BlueStore data from phantom Atari partitions.'.format(path),
                                'failed to determine if parent device {} is BlueStore. err: {}'.format(parent_device, e)))
                    continue
            result.append(path)
        self.devices_to_scan = result

    def exclude_lvm_osd_devices(self) -> None:
        lvm_mappers = disk.get_lvm_mappers()
        self._lvs_by_realpath = self._build_lvs_by_realpath()
        self.devices_to_scan = [
            device
            for device in self.devices_to_scan
            if self.filter_lvm_osd_devices(device, lvm_mappers) is not None
        ]

    def _build_lvs_by_realpath(self) -> Dict[str, _List[Any]]:
        result: Dict[str, _List[Any]] = {}
        try:
            for lv in lvm.get_lvs():
                try:
                    rp = os.path.realpath(lv.lv_path)
                    result.setdefault(rp, []).append(lv)
                except OSError as e:
                    logger.debug("Skipping LV %s: %s", lv.lv_path, e)
        except RuntimeError as e:
            logger.warning("Failed to list LVs while building LV-to-realpath map for raw device list: %s", e)
        return result

    def filter_lvm_osd_devices(self, device: str, lvm_mappers: _List[str]) -> Optional[str]:
        real_path = os.path.realpath(device)

        # If it's not an LV, it can't be a Ceph LVM device
        if real_path not in lvm_mappers:
            return device

        lvs = self._lvs_by_realpath.get(real_path, [])
        if lvs:
            # Check if any LV has ceph.osd_id tag (making it a Ceph device)
            for lv in lvs:
                if lvm.is_ceph_device(lv):
                    # This is a Ceph LVM device, filter it out
                    return None

        return device

    def generate(self, devices: Optional[_List[str]] = None) -> Dict[str, Any]:
        logger.debug('Listing block devices via lsblk...')
        if not devices or not any(devices):
            # If no devs are given initially, we want to list ALL devices including children and
            # parents. Parent disks with child partitions may be the appropriate device to return if
            # the parent disk has a bluestore header, but children may be the most appropriate
            # devices to return if the parent disk does not have a bluestore header.
            self.info_devices = disk.lsblk_all(abspath=True)
            self.info_devices = self.exclude_invalid_devices(self.info_devices)
            
            # Linux kernels built with CONFIG_ATARI_PARTITION enabled can falsely interpret
            # bluestore's on-disk format as an Atari partition table. These false Atari partitions
            # can be interpreted as real OSDs if a bluestore OSD was previously created on the false
            # partition. See https://tracker.ceph.com/issues/52060 for more info. If a device has a
            # parent, it is a child. If the parent is a valid bluestore OSD, the child will only
            # exist if it is a phantom Atari partition, and the child should be ignored. If the
            # parent isn't bluestore, then the child could be a valid bluestore OSD. If we fail to
            # determine whether a parent is bluestore, we should err on the side of not reporting
            # the child so as not to give a false negative.
            self.exclude_atari_partitions()
            self.exclude_lvm_osd_devices()

        else:
            self.devices_to_scan = devices

        result: Dict[str, Any] = {}
        logger.debug('inspecting devices: {}'.format(self.devices_to_scan))
        result = _get_bluestore_info(self.devices_to_scan)

        return result

    @decorators.needs_root
    def list(self, args: argparse.Namespace) -> None:
        report = self.generate(args.device)
        if args.format == 'json':
            print(json.dumps(report, indent=4, sort_keys=True))
        else:
            if not report:
                raise SystemExit('No valid Ceph devices found')
            raise RuntimeError('not implemented yet')

    def main(self) -> None:
        sub_command_help = dedent("""
        List OSDs on raw devices with raw device labels (usually the first
        block of the device).

        Full listing of all identifiable (currently, BlueStore) OSDs
        on raw devices:

            ceph-volume raw list

        List a particular device, reporting all metadata about it::

            ceph-volume raw list /dev/sda1

        """)
        parser = argparse.ArgumentParser(
            prog='ceph-volume raw list',
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description=sub_command_help,
        )

        parser.add_argument(
            'device',
            metavar='DEVICE',
            nargs='*',
            help='Path to a device like /dev/sda1'
        )

        parser.add_argument(
            '--format',
            help='output format, defaults to "pretty"',
            default='json',
            choices=['json', 'pretty'],
        )

        args = parser.parse_args(self.argv)
        self.list(args)
