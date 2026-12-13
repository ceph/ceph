import logging
import json
import os
from .baseobjectstore import BaseObjectStore
from ceph_volume import terminal, decorators, conf, exceptions, process
from ceph_volume.util import system, disk
from ceph_volume.util import prepare as prepare_utils
from ceph_volume.util import encryption as encryption_utils
from ceph_volume.util import nvme as nvme_utils
from ceph_volume.util.raw_osd_crypt_mappers import RawOsdCryptMappers
from ceph_volume.api import lvm as lvm_api
from ceph_volume.devices.lvm.common import rollback_osd
from ceph_volume.devices.raw.list import direct_report
from typing import Any, Dict, List, Optional, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    import argparse

logger = logging.getLogger(__name__)
mlogger = terminal.MultiLogger(__name__)


class Raw(BaseObjectStore):
    def __init__(self, args: "argparse.Namespace") -> None:
        super().__init__(args)
        self.method = 'raw'
        self.devices: List[str] = getattr(args, 'devices', [])
        self.osd_id = getattr(self.args, 'osd_id', '')
        self.osd_fsid = getattr(self.args, 'osd_fsid', '')
        self.block_device_path = getattr(self.args, 'data', '')
        self.db_device_path = getattr(self.args, 'block_db', '')
        self.wal_device_path = getattr(self.args, 'block_wal', '')

    def prepare_dmcrypt(self) -> None:
        """
        Helper for devices that are encrypted. The operations needed for
        block, db, wal, devices are all the same
        """

        for device, device_type in [(self.block_device_path, 'block'),
                                    (self.db_device_path, 'db'),
                                    (self.wal_device_path, 'wal')]:

            if device:
                kname = disk.lsblk(device)['KNAME']
                mapping = 'ceph-{}-{}-{}-dmcrypt'.format(self.osd_fsid,
                                                         kname,
                                                         device_type)
                # format data device
                encryption_utils.luks_format(
                    self.dmcrypt_key,
                    device
                )
                if self.with_tpm:
                    self.enroll_tpm2(device)
                encryption_utils.luks_open(
                    self.dmcrypt_key,
                    device,
                    mapping,
                    self.with_tpm
                )
                self.__dict__[f'{device_type}_device_path'] = \
                    '/dev/mapper/{}'.format(mapping)  # TODO(guits): need to preserve path or find a way to get the parent device from the mapper ?

    def safe_prepare(self,
                     args: Optional["argparse.Namespace"] = None) -> None:
        """
        An intermediate step between `main()` and `prepare()` so that we can
        capture the `self.osd_id` in case we need to rollback

        :param args: Injected args, usually from `raw create` which compounds
                     both `prepare` and `create`
        """
        if args is not None:
            self.args = args  # This should be moved (to __init__ ?)
        try:
            self.prepare()
        except exceptions.SuperUserError:
            # nothing was done yet, so there is nothing to roll back
            raise
        except Exception:
            logger.exception('raw prepare was unable to complete')
            logger.info('will rollback OSD ID creation')
            rollback_osd(self.osd_id)
            raise
        dmcrypt_log = 'dmcrypt' if hasattr(args, 'dmcrypt') else 'clear'
        terminal.success("ceph-volume raw {} prepare "
                         "successful for: {}".format(dmcrypt_log,
                                                     self.args.data))

    @decorators.needs_root
    def prepare(self) -> None:
        # self.osd_id must stay empty until create_id() registers the OSD,
        # otherwise a failure rolls back (purges and zaps) an existing one
        # that has not booted yet
        requested_osd_id, self.osd_id = self.osd_id, ''
        self.osd_fsid = self.osd_fsid or system.generate_uuid()
        crush_device_class = self.args.crush_device_class
        if self.encrypted and not self.with_tpm:
            self.dmcrypt_key = os.getenv('CEPH_VOLUME_DMCRYPT_SECRET', '')
            if getattr(self.args, 'no_mon_dmcrypt_key', False):
                # the mon requires dmcrypt_key and cephx_lockbox_secret together
                self.secrets.pop('cephx_lockbox_secret', None)
            else:
                self.secrets['dmcrypt_key'] = self.dmcrypt_key
        if crush_device_class:
            self.secrets['crush_device_class'] = crush_device_class

        tmpfs = not self.args.no_tmpfs

        # reuse a given ID if it exists, otherwise create a new ID
        self.osd_id = prepare_utils.create_id(
            self.osd_fsid, json.dumps(self.secrets), requested_osd_id)

        if self.precondition_block_device():
            self.skip_mkfs_discard = True

        if self.encrypted:
            self.prepare_dmcrypt()

        self.prepare_osd_req(tmpfs=tmpfs)

        # prepare the osd filesystem
        self.osd_mkfs()

    def precondition_block_device(self) -> bool:
        """
        Run a fast NVMe format on the main block device when applicable.
        Returns True if the block device was formatted, False otherwise.
        """
        if not self.block_device_path:
            return False
        return nvme_utils.preformat(self.block_device_path)

    def _activate(self) -> None:
        mappers: Optional[RawOsdCryptMappers] = None
        if RawOsdCryptMappers.backing_device_path(self.block_device_path):
            mappers = RawOsdCryptMappers(
                self.osd_id,
                self.osd_fsid,
                self.block_device_path,
                self.db_device_path,
                self.wal_device_path,
                cluster_name=conf.cluster,
                dmcrypt_secret=os.getenv('CEPH_VOLUME_DMCRYPT_SECRET') or None,
                with_tpm=bool(self.with_tpm),
            )
        if mappers is not None and mappers.applies():
            try:
                mappers.refresh()
            except RuntimeError as e:
                mlogger.warning(
                    'Failed to refresh dmcrypt mappers for osd.%s uuid %s, using them as they are: %s',
                    self.osd_id,
                    self.osd_fsid,
                    e,
                )
            given = (self.block_device_path,
                     self.db_device_path,
                     self.wal_device_path)
            # a device may be open under a name other than ours: keep using it
            (
                self.block_device_path,
                self.db_device_path,
                self.wal_device_path,
            ) = tuple(
                old if (old.startswith('/dev/mapper/') and os.path.exists(old)
                        and not os.path.exists(new)) else new
                for old, new in zip(given, mappers.mapper_paths())
            )
            self._check_mappers_open()

        # mount on tmpfs the osd directory
        self.osd_path = '/var/lib/ceph/osd/%s-%s' % (conf.cluster, self.osd_id)
        if not system.path_is_mounted(self.osd_path):
            # mkdir -p and mount as tmpfs
            prepare_utils.create_osd_path(self.osd_id, tmpfs=not self.args.no_tmpfs)

        # XXX This needs to be removed once ceph-bluestore-tool can deal with
        # symlinks that exist in the osd dir

        self.unlink_bs_symlinks()

        # Once symlinks are removed, the osd dir can be 'primed again. chown
        # first, regardless of what currently exists so that ``prime-osd-dir``
        # can succeed even if permissions are somehow messed up
        system.chown(self.osd_path)
        prime_command = [
            'ceph-bluestore-tool',
            'prime-osd-dir',
            '--path', self.osd_path,
            '--no-mon-config',
            '--dev', self.block_device_path,
        ]
        process.run(prime_command)

        # always re-do the symlink regardless if it exists, so that the block,
        # block.wal, and block.db devices that may have changed can be mapped
        # correctly every time
        prepare_utils.link_block(self.block_device_path, self.osd_id)

        if self.db_device_path:
            prepare_utils.link_db(self.db_device_path, self.osd_id, self.osd_fsid)

        if self.wal_device_path:
            prepare_utils.link_wal(self.wal_device_path, self.osd_id, self.osd_fsid)

        system.chown(self.osd_path)
        terminal.success("ceph-volume raw activate "
                         "successful for osd ID: %s" % self.osd_id)

    def _check_mappers_open(self) -> None:
        for path in (self.block_device_path,
                     self.db_device_path,
                     self.wal_device_path):
            if path and not os.path.exists(path):
                hint = '' if self.with_tpm else ', check CEPH_VOLUME_DMCRYPT_SECRET'
                raise RuntimeError(f'{path} is not open{hint}')

    @decorators.needs_root
    def activate(self) -> None:
        """Activate Ceph OSDs on the system.

        This function activates Ceph Object Storage Daemons (OSDs) on the system.
        It iterates over all block devices, checking if they have a LUKS2 signature and
        are encrypted for Ceph. LVs tagged by ``ceph-volume lvm prepare`` / ``lvm batch``
        (``ceph.type`` in block/db/wal) are skipped so raw activation does not consume
        LVM-backed OSDs. If a device's OSD fsid matches and it is enrolled with TPM2,
        the function pre-activates it. After collecting the relevant devices, it attempts to
        activate any OSDs found.

        Raises:
            RuntimeError: If no matching OSDs are found to activate.
        """
        assert self.devices or self.osd_id or self.osd_fsid

        activated_any: bool = False
        lvm_prepare_lv_paths = lvm_api.ceph_volume_lvm_prepare_lv_paths()

        luks_devices: Dict[str, List[Tuple[str, str]]] = {}
        for d in disk.lsblk_all(abspath=True):
            device: str = d.get('NAME', '')
            if lvm_api.is_ceph_volume_lvm_prepared(device, lvm_prepare_lv_paths):
                continue
            luks2 = encryption_utils.CephLuks2(device)
            if luks2.is_ceph_encrypted:
                luks_devices.setdefault(luks2.osd_fsid, []).append(
                    (device, luks2.get_uuid()))
                if luks2.is_tpm2_enrolled and self.osd_fsid == luks2.osd_fsid:
                    self.pre_activate_tpm2(device)
        found = direct_report(self.devices)

        filter_osd_id = self.osd_id
        filter_osd_fsid = self.osd_fsid

        closed: List[str] = []
        for osd_uuid, meta in found.items():
            if 'device' not in meta:
                mlogger.warning('Skipping osd uuid %s, its block device was not found (is it open?)',
                                osd_uuid)
                continue
            realpath_device = os.path.realpath(meta['device'])
            if lvm_api.is_ceph_volume_lvm_prepared(realpath_device,
                                                   lvm_prepare_lv_paths):
                continue
            osd_id = meta['osd_id']
            if filter_osd_id is not None and str(osd_id) != str(filter_osd_id):
                continue
            if filter_osd_fsid is not None and osd_uuid != filter_osd_fsid:
                continue
            # BlueStore labels do not say which DB and WAL devices an OSD has,
            # but ``raw prepare`` puts the OSD fsid on each LUKS device
            # one LUKS device can have several nodes, such as the two paths
            # of a disk, and is open if any of them has a holder
            nodes = luks_devices.get(osd_uuid, [])
            open_uuids = {uuid for device, uuid in nodes if disk.has_holders(device)}
            not_open = [f'{device} belongs to osd.{osd_id} but is not open'
                        for device, uuid in nodes if uuid not in open_uuids]
            if not_open:
                closed += not_open
                continue
            self.osd_id = str(osd_id)
            self.osd_fsid = str(osd_uuid)
            self.block_device_path = meta.get('device')
            self.db_device_path = meta.get('device_db', '')
            self.wal_device_path = meta.get('device_wal', '')
            logger.info(f'Activating osd.{osd_id} uuid {osd_uuid} cluster {meta["ceph_fsid"]}')
            self._activate()
            activated_any = True

        if closed:
            raise RuntimeError(', '.join(closed))
        if not activated_any:
            raise RuntimeError('did not find any matching OSD to activate')

    def pre_activate_tpm2(self, device: str) -> None:
        """Pre-activate a TPM2-encrypted device for Ceph.

        This function pre-activates a TPM2-encrypted device for Ceph by opening the
        LUKS encryption, checking the BlueStore header, and renaming the device
        mapper according to the BlueStore mapping type.

        Args:
            device (str): The path to the device to be pre-activated.

        Raises:
            RuntimeError: If the device does not have a BlueStore signature.
        """
        bs_mapping_type: Dict[str, str] = {'bluefs db': 'db',
                                           'bluefs wal': 'wal',
                                           'main': 'block'}
        self.with_tpm = 1
        self.temp_mapper: str = f'activating-{os.path.basename(device)}'
        self.temp_mapper_path: str = f'/dev/mapper/{self.temp_mapper}'
        if not disk.BlockSysFs(device).has_active_dmcrypt_mapper:
            encryption_utils.luks_open(
                '',
                device,
                self.temp_mapper,
                self.with_tpm
            )
            bluestore_header: Dict[str, Any] = disk.get_bluestore_header(self.temp_mapper_path)
            if not bluestore_header:
                raise RuntimeError(f"{device} doesn't have BlueStore signature.")

            kname: str = disk.get_parent_device_from_mapper(self.temp_mapper_path, abspath=False)
            device_type = bs_mapping_type[bluestore_header[self.temp_mapper_path]['description']]
            new_mapper: str = f'ceph-{self.osd_fsid}-{kname}-{device_type}-dmcrypt'
            self.block_device_path = f'/dev/mapper/{new_mapper}'
            self.devices.append(self.block_device_path)
            # An option could be to simply rename the mapper but the uuid remains unchanged in sysfs
            encryption_utils.luks_close(self.temp_mapper)
            encryption_utils.luks_open('', device, new_mapper, self.with_tpm)
