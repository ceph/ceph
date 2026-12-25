"""
Integration test for the cephadm 'orch host maintenance enter/exit'
commands.
"""

import logging
import time
import unittest
from io import StringIO
from typing import Any, List

from teuthology import misc as teuthology

from tasks.cephadm_cases.base import CommandResult

from .host_management_test_case import HostManagementTestCase

log = logging.getLogger(__name__)

# time to wait before attempting to reconnect after issuing a reboot
REBOOT_SETTLE_SEC = 60
# timeout for reconnecting to all hosts after a reboot
RECONNECT_TIMEOUT_SEC = 480


class TestMaintenanceEnterExit(HostManagementTestCase):
    # ------------------------------------------------------------------
    # cluster inspection
    # ------------------------------------------------------------------
    def _host_status(self, hostname: str) -> str:
        for h in self.ceph_json('orch', 'host', 'ls'):
            if h['hostname'] == hostname:
                return h.get('status') or ''
        raise AssertionError(f'no such host: {hostname}')

    def _host_osd_ids(self, hostname: str) -> List[int]:
        """Ids of the OSDs cephadm runs on the given host."""
        daemons = self.orch_ps(hostname=hostname, daemon_type='osd')
        return sorted(int(d['daemon_id']) for d in daemons)

    def _osd_has_noout(self, osd_id: int) -> bool:
        """
        The noout flag is set on the OSD itself: maintenance flags the
        host's OSDs (osd.N) individually, not their CRUSH bucket.
        """
        for osd in self.ceph_json('osd', 'dump')['osds']:
            if osd['osd'] == osd_id:
                return 'noout' in osd.get('state', [])
        raise AssertionError(f'no such osd: osd.{osd_id}')

    def _host_has_noout(self, hostname: str) -> bool:
        """Every OSD cephadm runs on the host carries the noout flag."""
        osd_ids = self._host_osd_ids(hostname)
        return bool(osd_ids) and all(self._osd_has_noout(i) for i in osd_ids)

    def _osd_crush_host_bucket(self, osd_id: int) -> str:
        """Return the host-type CRUSH bucket containing this OSD."""
        loc = self.ceph_json('osd', 'find', f'osd.{osd_id}')['crush_location']
        bucket = loc.get('host')
        self.assertTrue(
            bucket, f'no host bucket in the crush location of osd.{osd_id}'
        )
        return bucket

    def _daemons_in_state(self, hostname: str, state: str) -> bool:
        daemons = self.orch_ps(hostname=hostname)
        return bool(daemons) and all(
            d['status_desc'] == state for d in daemons
        )

    def _assert_redeploy_not_started(self, hostname: str) -> None:
        """
        Redeploying a daemon on a host in maintenance must not start
        it. This is checked on the host itself, through the time the
        daemon's systemd unit last became active: the mgr does not
        refresh a host in maintenance, so orch ps cannot tell whether
        the daemon was started.
        """
        crash = self.orch_ps(hostname=hostname, daemon_type='crash')
        self.assertTrue(crash, f'no crash daemon on {hostname}')
        daemon_name = crash[0]['daemon_name']
        remote = self.remote_for(hostname)
        fsid = self.ceph('fsid').out.strip()
        unit = f'ceph-{fsid}@{daemon_name}.service'

        def active_since() -> str:
            res = self._systemd(
                remote,
                ['systemctl', 'show', '-p', 'ActiveEnterTimestamp', '--value', unit],
            )
            self.assertEqual(res.rc, 0, f'{res!r}')
            return res.out.strip()

        before = active_since()
        self.ceph('orch', 'daemon', 'redeploy', daemon_name)
        self.hold(
            f'{unit} not started on {hostname} after redeploy',
            lambda: active_since() == before,
        )

    def _assert_zap_refused(self, hostname: str) -> None:
        """
        Zapping a device on a host in maintenance is refused with
        EINVAL. The maintenance check runs before the device lookup,
        so a path that does not exist is enough to prove it, and the
        test can never zap a real OSD device should the check regress.
        """
        self.assert_fails(
            ['orch', 'device', 'zap', hostname, '/dev/does-not-exist', '--force'],
            'EINVAL',
            f"Host '{hostname}' is in maintenance mode",
        )

    # ------------------------------------------------------------------
    # crush map
    # ------------------------------------------------------------------
    def _move_osds_to_new_bucket(self, osd_ids: List[int]) -> None:
        """
        Move the OSDs into a new CRUSH bucket that is not named after
        their host, so a test does not rely on the hostname matching
        the bucket name.
        """
        self.addCleanup(self.poll, 'all PGs active+clean', self.all_pgs_active_clean)
        self.ceph(
            'config', 'set', 'osd', 'osd_crush_update_on_start', 'false',
        )
        # 'rm' rather than 'set true': this runs as a cleanup, after
        # tearDown's 'config reset', so leave no explicit entry behind
        self.addCleanup(
            self.ceph, 'config', 'rm', 'osd', 'osd_crush_update_on_start',
        )

        bucket = self._osd_crush_host_bucket(osd_ids[0])
        new_bucket = f'{bucket}-new'
        self.ceph('osd', 'crush', 'add-bucket', new_bucket, 'host')
        self.addCleanup(
            self.ceph, 'osd', 'crush', 'remove', new_bucket,
        )
        self.ceph('osd', 'crush', 'move', new_bucket, 'root=default')
        for osd_id in osd_ids:
            self.ceph(
                'osd', 'crush', 'move', f'osd.{osd_id}',
                f'host={new_bucket}',
            )
            self.addCleanup(
                self.ceph, 'osd', 'crush', 'move', f'osd.{osd_id}',
                f'host={bucket}',
            )

    # ------------------------------------------------------------------
    # maintenance mode
    # ------------------------------------------------------------------
    def _enter_maintenance(self, hostname: str) -> None:
        """
        Place the host in maintenance mode and wait until it is
        flagged with maintenance in orch host ls and
        HOST_IN_MAINTENANCE is raised for it.
        """
        self.ceph('orch', 'host', 'maintenance', 'enter', hostname)

        # the host is flagged with maintenance in orch host ls
        self.poll(
            f'{hostname} in maintenance',
            lambda: self._host_status(hostname) == 'maintenance',
        )

        # HOST_IN_MAINTENANCE is raised for the host
        self.wait_health(
            'HOST_IN_MAINTENANCE',
            detail=f'{hostname} is in maintenance',
        )

    def _exit_maintenance(self, hostname: str) -> None:
        """
        Take the host out of maintenance and wait until it is back in
        service: no longer flagged with maintenance in orch host ls,
        the systemd units of all its daemons active on the host, all
        PGs active+clean, and HOST_IN_MAINTENANCE cleared.

        The daemons are checked on the host itself: the mgr does not
        refresh a host in maintenance, so right after exit orch ps
        still reports the daemons as running from before maintenance.
        An active unit only means the daemon process started, so the
        PGs are awaited as well, e.g. for the host's OSDs to rejoin.

        Does nothing if the host is not in maintenance, so it can be
        registered as a cleanup before entering maintenance: it then
        also runs when entering fails half way or the test fails,
        before the next test starts.
        """
        if self._host_status(hostname) != 'maintenance':
            return
        res = self.ceph(
            'orch', 'host', 'maintenance', 'exit', hostname, check=False,
        )
        self.assertEqual(res.rc, 0, f'maintenance exit failed: {res!r}')
        self.poll(
            f'{hostname} out of maintenance',
            lambda: self._host_status(hostname) != 'maintenance',
        )
        self.poll(
            f'daemon units on {hostname} active',
            lambda: self._daemon_units_active(hostname),
        )
        self.poll('all PGs active+clean', self.all_pgs_active_clean)
        self.wait_health('HOST_IN_MAINTENANCE', present=False)

    # ------------------------------------------------------------------
    # systemd state on the host itself
    # ------------------------------------------------------------------
    def _systemd(self, remote: Any, args: List[str]) -> CommandResult:
        out = StringIO()
        err = StringIO()
        proc = remote.run(
            args=list(args), stdout=out, stderr=err, check_status=False
        )
        res = CommandResult(
            args, proc.exitstatus, out.getvalue(), err.getvalue()
        )
        log.debug('%r', res)
        return res

    def _daemon_units_active(self, hostname: str) -> bool:
        """
        Every daemon cephadm runs on the host has an active systemd
        unit. The units are named explicitly rather than listed with a
        glob, so a unit that never started is caught as well.
        """
        fsid = self.ceph('fsid').out.strip()
        units = [
            f"ceph-{fsid}@{d['daemon_name']}.service"
            for d in self.orch_ps(hostname=hostname)
        ]
        res = self._systemd(
            self.remote_for(hostname), ['systemctl', 'is-active', *units],
        )
        return bool(units) and res.rc == 0

    def _assert_systemd_state(self, hostname: str, maintained: bool) -> None:
        """
        On the host itself: while it is in maintenance the cluster's
        systemd target is disabled and stopped and no ceph units of
        this cluster are running; after maintenance exit it is enabled
        and active again.
        """
        remote = self.remote_for(hostname)
        fsid = self.ceph('fsid').out.strip()
        target = f'ceph-{fsid}.target'
        enabled = self._systemd(remote, ['systemctl', 'is-enabled', target])
        active = self._systemd(remote, ['systemctl', 'is-active', target])
        if maintained:
            self.assertNotEqual(enabled.rc, 0, f'{enabled!r}')
            self.assertNotEqual(active.rc, 0, f'{active!r}')
            units = self._systemd(
                remote,
                [
                    'systemctl',
                    'list-units',
                    f'ceph-{fsid}@*',
                    '--state=active',
                    '--no-legend',
                ],
            )
            self.assertEqual(units.out.strip(), '', f'{units!r}')
        else:
            self.assertEqual(enabled.rc, 0, f'{enabled!r}')
            self.assertEqual(active.rc, 0, f'{active!r}')

    def _reboot_host(self, hostname: str) -> None:
        """
        Reboot the host and wait until it is reachable again.

        Uses the teuthology.orchestra.remote.Remote to execute
        the reboot command on the host.

        Uses teuthology.misc to loop until all hosts are reachable.
        """
        remote = self.remote_for(hostname)
        log.info('rebooting %s', hostname)
        remote.run(
            args=['sudo', 'reboot'], wait=False, check_status=False
        )
        # avoid an immediate reconnect attempt while the host is still
        # going down
        time.sleep(REBOOT_SETTLE_SEC)
        assert self.ctx is not None
        teuthology.reconnect(self.ctx, RECONNECT_TIMEOUT_SEC)
        log.info('%s is back up', hostname)

    # ------------------------------------------------------------------
    # tests
    # ------------------------------------------------------------------
    def test_maintenance_enter_active_mgr_refused(self) -> None:
        # maintenance enter on the active mgr host is refused with
        # EBUSY
        active_mgr_host = self.active_mgr_host()
        self.assert_fails(
            ['orch', 'host', 'maintenance', 'enter', active_mgr_host],
            'EBUSY',
            'Cannot stop active Mgr daemon',
        )

    def test_maintenance_exit_not_in_maintenance_refused(self) -> None:
        # exiting maintenance on a host that is not in maintenance is
        # refused with EINVAL
        host_without_mgr = self.host_without_mgr()
        self.assertNotEqual(
            self._host_status(host_without_mgr),
            'maintenance',
            f'{host_without_mgr} is unexpectedly in maintenance',
        )
        self.assert_fails(
            ['orch', 'host', 'maintenance', 'exit', host_without_mgr],
            'EINVAL',
            f'Host {host_without_mgr} is not in maintenance mode',
        )

    def test_maintenance_enter_already_in_maintenance_refused(self) -> None:
        standby_mgr_host = self.standby_mgr_host()
        self.addCleanup(self._exit_maintenance, standby_mgr_host)
        self._enter_maintenance(standby_mgr_host)

        # entering maintenance on a host that is already in
        # maintenance is refused with EALREADY
        self.assert_fails(
            ['orch', 'host', 'maintenance', 'enter', standby_mgr_host],
            'EALREADY',
        )

    def test_maintenance_enter_exit_daemons_status(self) -> None:
        standby_mgr_host = self.standby_mgr_host()
        self.addCleanup(self._exit_maintenance, standby_mgr_host)
        self._enter_maintenance(standby_mgr_host)

        # wait until all daemons on the host are marked stopped by the mgr in inventory
        self.poll(
            f'daemons on {standby_mgr_host} stopped',
            lambda: self._daemons_in_state(standby_mgr_host, 'stopped'),
        )

        # the systemd target is disabled and stopped on the host,
        # and no ceph units of this cluster are running on it
        self._assert_systemd_state(standby_mgr_host, maintained=True)

        # zapping a device on the host is refused
        self._assert_zap_refused(standby_mgr_host)

        # reboot the host while it is in maintenance and verify
        # that it stays in maintenance across the reboot
        self._reboot_host(standby_mgr_host)

        # the host is still flagged with maintenance after the reboot
        self.poll(
            f'{standby_mgr_host} in maintenance after reboot',
            lambda: self._host_status(standby_mgr_host) == 'maintenance',
        )

        # all daemons on the host are still stopped
        self.poll(
            f'daemons on {standby_mgr_host} stopped after reboot',
            lambda: self._daemons_in_state(standby_mgr_host, 'stopped'),
        )

        # the systemd target is still disabled and stopped on the
        # host, and no ceph units of this cluster are running on it
        self._assert_systemd_state(standby_mgr_host, maintained=True)

        # leave maintenance and wait until the host and its daemons
        # are back (the cleanup is then a no-op)
        self._exit_maintenance(standby_mgr_host)

        # the systemd target is enabled and active on the host again
        self._assert_systemd_state(standby_mgr_host, maintained=False)

        # the cluster is healthy again after leaving maintenance
        self.poll('cluster HEALTH_OK', self.health_ok)

    @unittest.expectedFailure  # open: https://tracker.ceph.com/issues/84411
    def test_maintenance_daemon_redeploy_not_started(self) -> None:
        standby_mgr_host = self.standby_mgr_host()
        # the expected failure occurs in _assert_redeploy_not_started
        self.addCleanup(self._exit_maintenance, standby_mgr_host)
        self._enter_maintenance(standby_mgr_host)
        self._assert_redeploy_not_started(standby_mgr_host)

    def test_maintenance_noout_set_per_osd(self) -> None:
        # maintenance sets noout on each OSD of the host (osd.N)
        # individually, and exit removes exactly the flags that
        # maintenance has set: a noout set by an administrator is
        # left alone.
        # The host's OSDs are moved into a CRUSH bucket not named
        # after the hostname to ensure the test does not rely on the
        # hostname matching the bucket name.
        host = self.standby_mgr_host()
        osd_ids = self._host_osd_ids(host)
        self.assertTrue(osd_ids, f'no OSDs on {host}')

        self._move_osds_to_new_bucket(osd_ids)
        self.poll('all PGs active+clean', self.all_pgs_active_clean)

        # one of the OSDs gets its noout flag from an administrator:
        # maintenance must not remove that flag on exit
        admin_osd = osd_ids[0]
        self.ceph('osd', 'set-group', 'noout', f'osd.{admin_osd}')
        # remove the administrator's flag again if the test fails
        # before it does so itself
        self.addCleanup(
            self.ceph, 'osd', 'unset-group', 'noout', f'osd.{admin_osd}',
            check=False,
        )

        # registered last, so it runs first: the host leaves maintenance
        # before the noout flag and the CRUSH map are restored
        self.addCleanup(self._exit_maintenance, host)
        self._enter_maintenance(host)

        # noout is set on each of the host's OSDs
        self.poll(
            f'noout set on {host}',
            lambda: self._host_has_noout(host),
        )

        # leave maintenance and wait until the host and its daemons
        # are back (the cleanup is then a no-op)
        self._exit_maintenance(host)

        # the administrator's flag survived the maintenance cycle
        self.assertTrue(
            self._osd_has_noout(admin_osd),
            'maintenance exit removed the noout flag an '
            f'administrator had set on osd.{admin_osd}',
        )

        # exit removed the flag from exactly the OSDs maintenance had
        # set it on
        maint_osds = [i for i in osd_ids if i != admin_osd]
        self.poll('maintenance noout cleared',
                  lambda: not any(self._osd_has_noout(i) for i in maint_osds))

        # remove the administrator's flag: while it is set the cluster
        # reports OSD_FLAGS and never gets to HEALTH_OK (the cleanup is
        # then a no-op)
        self.ceph('osd', 'unset-group', 'noout', f'osd.{admin_osd}')

        self.poll('cluster HEALTH_OK', self.health_ok)
