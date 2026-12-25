import argparse
import shlex
import logging
import os
from textwrap import dedent
from typing import Any, Dict, List, Tuple

from ceph_volume import conf, process, terminal
from ceph_volume.util.zfs import (
    normalize_diskname,
    strip_dev_prefix,
)
from ceph_volume.util.zfs.gpart import Partition, get_gpart_info, part_index
from ceph_volume.util.zfs.mount import get_mount_info, get_swap_info
from ceph_volume.util.zfs.zpool import (
    get_zpool_ceph_properties,
    get_zpool_membership,
    osd_metadata_pools,
    pool_osd_users,
    zpool_is_ceph_managed,
)
from ceph_volume.util.zfs.zvol import admin_socket_path, asok_is_live

logger = logging.getLogger(__name__)


class Zap(object):

    help = 'Zap a device'

    # Declared, not assigned: main() parses the arguments and sets this
    # before any method runs.  A None placeholder would need either a
    # suppression here or a narrowing check at every use, and reaching
    # a method before main() has run is a bug that should raise rather
    # than carry a None along.
    args: argparse.Namespace

    def __init__(self, argv: List[str]) -> None:
        self.argv = argv

    def build_commands(
            self, diskname: str,
            gpart: Dict[str, Any]) -> Tuple[List[List[str]], List[List[str]]]:
        """
        Returns two lists:
          - labelclear_commands: best-effort. A failure here (e.g.
            "nothing to clear" because a previous zap attempt already
            cleared it, or there was never a label to begin with) is
            logged and does NOT stop the zap -- it can't leave the
            disk in a worse state either way.
          - destroy_commands: strict. Deletes each partition
            individually by index, THEN destroys the now-empty
            scheme. If any step fails, the caller stops immediately.

            Deleting partitions one at a time before destroying the
            scheme is required here: `gpart destroy -F` on a scheme
            that still has partition entries reliably fails with
            "Device busy" on this system, even with -F, regardless of
            whether anything is actually mounted/imported/active on
            them. Destroying an already-empty scheme does not hit
            this.

        labelclear targets the whole device first (catches whole-disk
        pools and tail labels that survive repartitioning), then each
        freebsd-zfs partition individually.
        """
        zfs_partitions = [p for p in gpart.get('partitions', []) if p.get('type') == 'freebsd-zfs']
        # Whole device first, then individual partitions.
        labelclear_targets = ['/dev/{}'.format(diskname)]
        labelclear_targets += ['/dev/{}'.format(p['name']) for p in zfs_partitions]

        labelclear_commands = [
            ['/sbin/zpool', 'labelclear', '-f', target] for target in labelclear_targets
        ]

        # Partitions are grouped by the geom whose table they sit in.
        # An MBR slice can carry a BSD label of its own, and
        # "da0s1a" is index 1 of the table on "da0s1" -- not of the
        # one on "da0". get_partitions() marks those with 'parent'.
        # The nested tables go first: a slice whose own table still
        # has entries cannot be deleted from the disk.
        by_geom: Dict[str, List[Partition]] = {}
        for part in gpart.get('partitions', []):
            by_geom.setdefault(part.get('parent') or diskname, []).append(part)

        destroy_commands = []
        for geom in sorted((g for g in by_geom if g != diskname), reverse=True):
            destroy_commands += self._delete_commands(by_geom[geom], geom)
            destroy_commands.append(['/sbin/gpart', 'destroy', '-F', geom])
        destroy_commands += self._delete_commands(
            by_geom.get(diskname, []), diskname)
        if not gpart.get('empty'):
            # Only a disk that carries a scheme can have one destroyed.
            # "gpart destroy" on a schemeless disk fails, and this list
            # is strict: one failure stops the zap.
            destroy_commands.append(['/sbin/gpart', 'destroy', '-F', diskname])
        # dd removed: whole-device labelclear handles begin + tail labels
        return labelclear_commands, destroy_commands

    def _osd_path(self, osd_id: str) -> str:
        return '/var/lib/ceph/osd/{}-{}'.format(conf.cluster, osd_id)

    def remove_osd_path(self, osd_id: str) -> None:
        """
        Unmounts and removes /var/lib/ceph/osd/<cluster>-<id>, left
        behind after the OSD's pool is destroyed. It's a tmpfs, so it
        would vanish on reboot anyway -- but until then it sits there
        with a `block` symlink pointing at a zvol that no longer
        exists, which is confusing at best.

        Best-effort: failures here are warned about, not fatal. The
        pool is already gone by this point, so aborting would leave
        things in a worse state than continuing.
        """
        path = self._osd_path(osd_id)
        if not os.path.exists(path):
            return
        if os.path.ismount(path):
            logger.debug('Unmounting %s', path)
            out, err, rc = process.call(['/sbin/umount', path])
            if rc != 0:
                terminal.warning(
                    'Could not unmount {} (rc={}); leaving it in place.'.format(path, rc)
                )
                return
        try:
            os.rmdir(path)
            terminal.success('Removed {}'.format(path))
        except OSError as error:
            terminal.warning('Could not remove {}: {}'.format(path, error))

    @staticmethod
    def _delete_commands(partitions: List[Partition],
                         geom: str) -> List[List[str]]:
        """
        One "gpart delete -i <index> <geom>" per partition, lowest
        index first. A partition whose index could not be determined
        is left alone: guessing one would delete another partition,
        and "gpart destroy" afterwards fails loudly while this one is
        still there.
        """
        commands: List[List[str]] = []
        for part in sorted(partitions, key=part_index):
            index = part_index(part)
            if not index:
                continue
            commands.append(
                ['/sbin/gpart', 'delete', '-i', str(index), geom])
        return commands

    @staticmethod
    def _metadata_pool_lines(pool_name: str) -> List[str]:
        """
        What to say about an OSD's separate db/wal pools, or [] when it
        has none.

        zap takes a device, so it acts on the device it was given and
        on no other: destroying a pool on a disk the person did not
        name is the mistake the rollback in prepare was fixed for.  But
        going quiet about them is not an option either -- the db pool
        carries ceph:osd_id, so after this zap `ceph-volume zfs list`
        reports an OSD whose block device no longer exists.  So they
        are named, with the command that finishes the job.

        Which command that is depends on what else lives in that pool.
        Zapping the device destroys the whole pool, so that is only
        safe advice when the pool holds nothing but this OSD's zvol.
        When it holds more, the device is named only to say what NOT
        to do to it, and the dataset is what gets removed.
        """
        lines: List[str] = []
        for sibling in osd_metadata_pools(pool_name):
            lines.append(
                '  this OSD also has a {} pool "{}" ({})'.format(
                    sibling['type'], sibling['pool'], sibling['zvol']))
            if sibling['shared']:
                lines.append(
                    '    it is NOT destroyed by zapping this disk, and it '
                    'must not be: that pool also holds')
                for dataset in sibling['shared']:
                    lines.append('      {}'.format(dataset))
                lines.append(
                    '    so do NOT zap {} -- that destroys the whole pool. '
                    'To remove only this OSD\'s part:'.format(
                        shlex.join(sibling['devices']) or 'its device'))
                lines.append('      ' + shlex.join(
                    ['zfs', 'destroy', sibling['dataset']]))
            elif sibling['devices']:
                lines.append(
                    '    it is NOT destroyed by zapping this disk. It holds '
                    'nothing but this OSD, so to remove it too:')
                command = ['ceph-volume', 'zfs', 'zap', '--destroy',
                           '--force'] + sibling['devices']
                lines.append('      ' + shlex.join(command))
            else:
                lines.append(
                    '    it is not imported, so what else it holds cannot be '
                    'checked here; import it first.')
        return lines

    @staticmethod
    def _metadata_pool_is_in_use(pool_name: str,
                                 cluster_name: str) -> List[str]:
        """
        Why this db or wal pool may not be destroyed, or [] when there
        is no reason found.

        Pointed at the block disk, zap destroys the OSD's own pool and
        _metadata_pool_lines() says what is left over.  Pointed at a
        dedicated db or wal disk it used to do neither: that pool
        holds no zvol of type 'block', so the sibling lookup found
        nothing and the pool was destroyed without a word -- taking
        the db out from under an OSD that was otherwise untouched, and
        out from under every other OSD with a zvol in the same pool.

        Two independent signals, because either one alone has a hole.
        The block pool being imported is the direct evidence that the
        OSD still exists; it is missing when that pool is exported.
        The admin socket answers per OSD whatever the pools are doing,
        but says nothing about an OSD that is simply down.
        """
        reasons: List[str] = []
        for user in pool_osd_users(pool_name):
            osd = 'osd.{}'.format(user['osd_id'] or '?')
            if user['block_pool']:
                devices = shlex.join(user['block_devices'])
                reasons.append(
                    '  it holds the {} of {}, whose block pool "{}" ({}) '
                    'still exists'.format(
                        user['type'], osd, user['block_pool'],
                        devices or 'no imported vdev'))
                continue
            asok = admin_socket_path(cluster_name, user['osd_id'])
            if user['osd_id'] and asok_is_live(asok):
                reasons.append(
                    '  it holds the {} of {}, whose daemon is running '
                    '({})'.format(user['type'], osd, asok))
                continue
            terminal.warning(
                'zpool "{}" holds the {} of {}, whose block pool is not '
                'imported and whose daemon is not running here'.format(
                    pool_name, user['type'], osd))
            terminal.warning(
                '  that is not proof the OSD is gone -- continuing because '
                'nothing here says otherwise')
        return reasons

    def zap_device(self, diskname: str) -> bool:
        """
        diskname: bare device name, e.g. 'ada0' (no /dev/ prefix)
        """
        # A GEOM transform stacks itself on top of another provider:
        # da5.eli is the plaintext view of encrypted da5, da5.journal
        # the journalled view of da5.  Zapping the transform writes
        # through it, and zapping what it sits on destroys the
        # transform's own metadata -- neither is something to do
        # because a name happened to be typed with a suffix.  This
        # comes before the state report below, which would describe a
        # device that is not the one asked about.
        bare = normalize_diskname(diskname)
        if bare != diskname:
            terminal.error(
                'Refusing to zap /dev/{}: that is a GEOM transform of '
                '/dev/{}, not a disk'.format(diskname, bare))
            terminal.error(
                '  detach the transform first, then zap /dev/{} if '
                'that is what you meant'.format(bare))
            return False

        gpart = get_gpart_info(diskname)
        zpool = get_zpool_membership(diskname)
        mount = get_mount_info(diskname, partitions=gpart.get('partitions'))
        swap = get_swap_info(diskname, partitions=gpart.get('partitions'))
        destroyed_pool = False

        # Always show current state first, regardless of whether we
        # go on to refuse -- a refusal without this is a black box:
        # the user has no way to see what's actually on the disk that
        # triggered it.
        terminal.info('/dev/{}: current state:'.format(diskname))
        if gpart.get('empty'):
            terminal.info('  no partition table')
        else:
            if gpart.get('scheme'):
                terminal.info('  partition scheme: {}'.format(gpart.get('scheme')))
            for part in gpart.get('partitions', []):
                terminal.info('  {}  {}  {}'.format(part['name'], part['type'], part['size_human']))
        if zpool.get('in_pool'):
            terminal.info('  zpool membership: "{}"'.format(zpool.get('pool_name')))
            for line in self._metadata_pool_lines(zpool.get('pool_name') or ''):
                terminal.info(line)
        if mount.get('mounted'):
            terminal.info('  mounted at: {}'.format(', '.join(mount.get('mountpoints', []))))
        if swap.get('active'):
            terminal.info('  active swap: {}'.format(', '.join(swap.get('devices', []))))

        # Hard refusals -- no --force override for any of these.
        # zap's job is to blank a disk, not to fight through an
        # actively-used one.
        if mount.get('mounted'):
            terminal.error(
                'Refusing to zap /dev/{}: has mounted filesystem(s) at {}'.format(
                    diskname, ', '.join(mount.get('mountpoints', []))
                )
            )
            return False

        if swap.get('active'):
            terminal.error(
                'Refusing to zap /dev/{}: has active swap on {}'.format(
                    diskname, ', '.join(swap.get('devices', []))
                )
            )
            return False

        if zpool.get('in_pool'):
            # get_zpool_membership() reports the name alongside the
            # membership, so this is only ever empty if the two
            # disagree; '' then flows into the messages below as
            # visibly wrong rather than as None.
            pool_name = zpool.get('pool_name') or ''
            if not self.args.destroy:
                terminal.error(
                    'Refusing to zap /dev/{}: already a member of imported '
                    'zpool "{}". If this is an OSD created by "ceph-volume '
                    'zfs prepare", use --destroy to remove it.'.format(
                        diskname, pool_name
                    )
                )
                return False

            # --destroy only applies to pools THIS PLUGIN created,
            # identified by the ceph:managed_by property prepare sets.
            # Any other pool -- zroot, a user's data pool -- has no
            # such marker and is never destroyed, no matter what flags
            # are passed.
            if not zpool_is_ceph_managed(pool_name):
                terminal.error(
                    'Refusing to destroy zpool "{}": it is not marked as '
                    'created by ceph-volume-zfs (no '
                    'ceph:managed_by=ceph-volume-zfs property). --destroy '
                    'only removes pools this plugin made.'.format(pool_name)
                )
                return False

            props = get_zpool_ceph_properties(pool_name)
            # A db or wal pool is not this OSD's to throw away: the
            # OSD lives in its block pool, which this zap was not
            # pointed at.
            if props.get('type') in ('db', 'wal'):
                reasons = self._metadata_pool_is_in_use(
                    pool_name, props.get('cluster_name') or '')
                if reasons:
                    terminal.error(
                        'Refusing to destroy zpool "{}":'.format(pool_name))
                    for reason in reasons:
                        terminal.error(reason)
                    terminal.error(
                        '  zap that OSD\'s block disk first, or remove only '
                        'the zvol this pool holds for it:')
                    for user in pool_osd_users(pool_name):
                        terminal.error('    ' + shlex.join(
                            ['zfs', 'destroy', user['dataset']]))
                    return False
            terminal.warning(
                '--destroy: zpool "{}" is a ceph-volume-zfs OSD '
                '(osd_id={}, osd_fsid={}) and will be DESTROYED.'.format(
                    pool_name,
                    props.get('osd_id', 'unknown'),
                    props.get('osd_fsid', 'unknown'),
                )
            )
            terminal.warning(
                '  note: this removes local storage only -- it does not '
                'purge the OSD from the cluster ("ceph osd purge" is a '
                'separate, deliberate step).'
            )
            destroy_cmd = ['/sbin/zpool', 'destroy', pool_name]
            terminal.warning('  ' + shlex.join(destroy_cmd))
            # Read before the pool is gone: afterwards the block zvol
            # that records them does not exist any more.  Not printed
            # here -- the state report above has just said it, and a
            # dry run would then say it twice.
            metadata_lines = self._metadata_pool_lines(pool_name)
            osd_id_plan = props.get('osd_id')
            if osd_id_plan:
                terminal.warning('  ' + shlex.join(
                    ['/sbin/umount', self._osd_path(osd_id_plan)]) + '  (if mounted)')
                terminal.warning('  ' + shlex.join(
                    ['rmdir', self._osd_path(osd_id_plan)]))
            if not self.args.force:
                terminal.info(
                    '/dev/{}: dry run only -- pass --force to actually '
                    'execute the above.'.format(diskname)
                )
                return True
            out, err, rc = process.call(destroy_cmd)
            if rc != 0:
                terminal.error(
                    'Failed to destroy zpool "{}" (rc={}), stopping.'.format(pool_name, rc)
                )
                return False
            terminal.success('Destroyed zpool "{}"'.format(pool_name))
            if metadata_lines:
                # Said again, last, so it is the line still on screen
                # when the command finishes.
                terminal.warning(
                    'zpool "{}" is gone, but this OSD is not:'.format(pool_name))
                for line in metadata_lines:
                    terminal.warning(line)
            destroyed_pool = True
            osd_id = props.get('osd_id')
            if osd_id:
                self.remove_osd_path(osd_id)
            # Re-read disk state: with the pool gone, the disk may now
            # be blank, or may still carry a partition table to clear
            # in the normal zap path below.
            gpart = get_gpart_info(diskname)

        if gpart.get('empty'):
            # No partition table does not mean there is nothing to do.
            # A whole-disk pool -- which is how "ceph-volume zfs
            # prepare" lays out an OSD -- leaves a ZFS label behind and
            # no scheme at all, and an exported pool is invisible to
            # the membership check above. That label still has to go,
            # or the next "zpool create" on this disk refuses it.
            if destroyed_pool:
                terminal.info(
                    '/dev/{}: pool destroyed, no partition table '
                    'remained.'.format(diskname)
                )
            else:
                terminal.info(
                    '/dev/{}: clearing any whole-disk ZFS label.'.format(
                        diskname)
                )

        commands_labelclear, commands_destroy = self.build_commands(diskname, gpart)
        all_commands = commands_labelclear + commands_destroy

        terminal.warning('/dev/{}: commands to run:'.format(diskname))
        for cmd in all_commands:
            terminal.warning('  ' + shlex.join(cmd))

        if not self.args.force:
            terminal.info(
                '/dev/{}: dry run only -- pass --force to actually '
                'execute the above.'.format(diskname)
            )
            return True

        # labelclear is best-effort: a target with no actual ZFS label
        # to clear -- because it was already cleared by a previous zap
        # attempt, or never had one -- exits non-zero and says "failed
        # to clear label" on stderr. That is the expected outcome here,
        # not a reason to stop, and not something to report either: a
        # warning about it would only suggest something went wrong when
        # nothing did. It goes to the log instead. Any other failure is
        # still shown, with the stderr that came with it.
        for cmd in commands_labelclear:
            out, err, rc = process.call(cmd, verbose_on_failure=False)
            if rc == 0:
                continue
            if any('failed to clear label' in line for line in err):
                logger.debug(
                    'labelclear on %s found nothing to clear (rc=%s)', cmd[-1], rc)
            else:
                terminal.warning(
                    '/dev/{}: labelclear on {} failed (rc={}), continuing: {}'.format(
                        diskname, cmd[-1], rc, ' '.join(err).strip()
                    )
                )

        # gpart destroy is strict: it can leave the disk in a
        # half-modified state if it fails, so a failure here
        # stops the zap immediately.
        for cmd in commands_destroy:
            out, err, rc = process.call(cmd)
            if rc != 0:
                terminal.error(
                    '/dev/{}: command failed (rc={}), stopping -- '
                    'remaining commands were NOT run: {}'.format(
                        diskname, rc, shlex.join(cmd)
                    )
                )
                return False

        terminal.success('Zapped /dev/{} -- disk is now pristine (no GPT).'.format(diskname))
        return True

    def main(self) -> None:
        sub_command_help = dedent("""
        Zap one or more devices: wipes any existing partition table
        and ZFS labels, leaving a pristine disk with no GPT.

        Without --force, this only PRINTS the commands that would be
        run -- nothing is changed. Pass --force to actually execute
        them.

        Devices with a mounted filesystem, or that are members of a
        currently-imported zpool, are always refused -- there is no
        override for either.

        The one exception is --destroy: if the device holds a zpool
        that THIS PLUGIN created (marked with
        ceph:managed_by=ceph-volume-zfs by "ceph-volume zfs prepare"),
        --destroy will remove that pool before zapping. Pools without
        that marker -- zroot, your own data pools -- are still refused.
        --destroy removes local storage only; purging the OSD from the
        cluster ("ceph osd purge") remains a separate step.

        Examples:
          ceph-volume zfs zap /dev/ada0                      # dry run, prints commands
          ceph-volume zfs zap --force /dev/ada0              # actually zaps it
          ceph-volume zfs zap --destroy --force /dev/ada0    # destroys our OSD pool, then zaps
        """)
        parser = argparse.ArgumentParser(
            prog='ceph-volume zfs zap',
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description=sub_command_help,
        )
        parser.add_argument(
            'devices',
            metavar='DEVICES',
            nargs='*',
            default=[],
            help='Path to one or more devices, e.g. /dev/ada0',
        )
        parser.add_argument(
            '--destroy',
            action='store_true',
            default=False,
            help=(
                'Destroy the zpool on this device first, but ONLY if it was '
                'created by "ceph-volume zfs prepare" (identified by its '
                'ceph:managed_by property). Any other pool is refused. '
                'Removes local storage only -- does not purge the OSD from '
                'the cluster.'
            ),
        )
        parser.add_argument(
            '--force',
            action='store_true',
            default=False,
            help='Actually execute the zap. Without this, commands are only printed.',
        )
        self.args = parser.parse_args(self.argv)

        if not self.args.devices:
            parser.print_help()
            return

        for device in self.args.devices:
            diskname = strip_dev_prefix(device)
            self.zap_device(diskname)
