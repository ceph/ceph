import base64
import errno
import json
import logging
import os
import pickle
import re
import stat
import threading
import time
import uuid
from typing import Dict, Any

import cephfs
import rados

from mgr_util import RTimer, CephfsClient, open_filesystem,\
    CephfsConnectionException
from mgr_module import NotifyType
from .blocklist import blocklist
from .notify import Notifier, InstanceWatcher
from .utils import INSTANCE_ID_PREFIX, MIRROR_OBJECT_NAME, Finisher, \
    AsyncOpTracker, get_metadata_pool, norm_path, connect_to_filesystem, \
    disconnect_from_filesystem, connect_to_cluster, disconnect_from_cluster, \
    AuthMode, Credential, PEER_KEY_PREFIX, PER_SHARE_FEATURE
from .metrics.cache import (
    COMPLETE_CACHE_MAX, lru_cache_timeout, PARTIAL_CACHE_MAX,
    metrics_for_dir_and_peers, try_get_from_complete)
from .metrics import load as metrics_load
from .exception import MirrorException
from .dir_map.create import create_mirror_object
from .dir_map.load import load_dir_map, load_instances, load_shares
from .dir_map.update import UpdateDirMapRequest, UpdateInstanceRequest
from .dir_map.policy import Policy
from .dir_map.state_transition import ActionType, State
from .checkpoint import (
    Checkpoint,
    checkpoint_from_snap,
    is_checkpointed,
)

log = logging.getLogger(__name__)

CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL = 1

class FSPolicy:
    class InstanceListener(InstanceWatcher.Listener):
        def __init__(self, fspolicy):
            self.fspolicy = fspolicy

        def handle_instances(self, added, removed):
            self.fspolicy.update_instances(added, removed)

    def __init__(self, mgr, ioctx):
        self.mgr = mgr
        self.ioctx = ioctx
        self.pending = []
        # dir_path -> per-share peer uuid; directories not in here go to the
        # legacy peer
        self.dir_to_peer: Dict[str, str] = {}
        self.policy = Policy(requires_per_share=lambda dir_path: dir_path in self.dir_to_peer)
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.dir_paths = []
        self.async_requests = {}
        self.finisher = Finisher()
        self.op_tracker = AsyncOpTracker()
        self.notifier = Notifier(ioctx)
        self.instance_listener = FSPolicy.InstanceListener(self)
        self.instance_watcher = None
        self.stopping = threading.Event()
        self.timer_task = RTimer(CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL,
                                 self.process_updates)
        self.timer_task.start()
        # Deferred rebalance deadline checked by timer_task / process_updates().
        # None means no retry is pending. Clearing this does NOT abort in-flight
        # directory SHUFFLING — it only drops a future policy.rebalance() retry.
        self.rebalance_at = None

    def schedule_action(self, dir_paths):
        self.dir_paths.extend(dir_paths)

    def _clear_rebalance_at(self):
        """Drop a pending deferred rebalance retry only.

        Active directory SHUFFLING transitions continue unaffected.
        """
        self.rebalance_at = None

    def _schedule_rebalance_at(self, delay):
        """Request a deferred rebalance after delay seconds via timer_task."""
        if self.stopping.is_set():
            return
        # Clamp so we never schedule a non-positive wait.
        delay = max(float(delay), float(CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL))
        self.rebalance_at = time.time() + delay
        log.info(f'scheduling deferred rebalance in {delay:.1f}s')

    def _maybe_schedule_rebalance(self, just_shuffled=False):
        """Arm deferred rebalance if the map is still uneven.

        Re-arm rules (avoid infinite / tight loops):
        - Balanced (max-min <= 1): clear any pending deadline.
        - Still throttled: wait throttle_remaining() so we align with mapped_time.
        - Just scheduled SHUFFLING dirs: counts stay uneven until UNMAP; recheck
          shortly so we can stop once transitions finish.
        - Idle, unthrottled, shuffle picked nothing: do NOT spin every 1s —
          wait for the next instance add/remove.
        """
        if self.stopping.is_set() or not self.policy.needs_rebalance():
            self._clear_rebalance_at()
            return
        remaining = self.policy.throttle_remaining()
        if remaining > 0:
            self._schedule_rebalance_at(remaining)
        elif just_shuffled:
            # In-flight shuffle; poll soon, then stop once needs_rebalance is false.
            self._schedule_rebalance_at(CEPHFS_IMAGE_POLICY_UPDATE_THROTTLE_INTERVAL)
        else:
            self._clear_rebalance_at()
            log.warning('directory map still uneven but no shuffle candidates '
                        'and throttle elapsed; waiting for instance change')

    def _handle_rebalance(self):
        """Deferred retry of directory shuffle after throttle allows.

        Caller must hold self.lock (invoked from process_updates upkeep).
        """
        if self.stopping.is_set():
            return
        if not self.policy.needs_rebalance():
            log.debug('deferred rebalance: already balanced')
            return
        schedules = self.policy.rebalance()
        if schedules:
            log.info(f'deferred rebalance remapping: {schedules}')
            self.schedule_action(schedules)
        self._maybe_schedule_rebalance(just_shuffled=bool(schedules))

    def get_live_instance_ids(self):
        watcher = self.instance_watcher
        if watcher is None:
            return None
        with watcher.lock:
            return frozenset(str(instance_id) for instance_id in watcher.instances)

    def init(self, dir_mapping, instances, dir_to_peer):
        with self.lock:
            self.dir_to_peer = dir_to_peer
            self.policy.init(dir_mapping)
            # we'll schedule action for all directories, so don't bother capturing
            # directory names here.
            self.policy.add_instances(list(instances.keys()), initial_update=True,
                                      per_share=FSPolicy.per_share_instances(instances))
            self.instance_watcher = InstanceWatcher(self.ioctx, instances,
                                                    self.instance_listener)
            self.schedule_action(list(dir_mapping.keys()))

    def shutdown(self):
        with self.lock:
            log.debug('FSPolicy.shutdown')
            self.stopping.set()
            self._clear_rebalance_at()
            log.debug('canceling update timer task')
            self.timer_task.cancel()
            log.debug('update timer task canceled')
        if self.instance_watcher:
            log.debug('stopping instance watcher')
            self.instance_watcher.wait_and_stop()
            log.debug('stopping instance watcher')
        self.op_tracker.wait_for_ops()
        log.debug('FSPolicy.shutdown done')

    def handle_update_mapping(self, updates, removals, request_id, callback, r):
        log.info(f'handle_update_mapping: {updates} {removals} {request_id} {callback} {r}')
        with self.lock:
            try:
                self.async_requests.pop(request_id)
                if callback:
                    callback(updates, removals, r)
            finally:
                self.op_tracker.finish_async_op()

    @staticmethod
    def per_share_instances(instances):
        """instance ids, of the given instance records, whose mirror daemon
        routes directories by peer"""
        return [instance_id for instance_id, data in instances.items()
                if PER_SHARE_FEATURE in data.get('features', [])]

    def handle_update_instances(self, instances_added, per_share_added, instances_removed,
                                request_id, r):
        log.info(f'handle_update_instances: {instances_added} {instances_removed} {request_id} {r}')
        with self.lock:
            try:
                self.async_requests.pop(request_id)
                if self.stopping.is_set():
                    log.debug(f'handle_update_instances: policy shutting down')
                    return
                # Instance set changed: drop any stale deferred retry. This does
                # not cancel in-flight SHUFFLING; remove_instances/add_instances
                # below continue to own those transitions.
                self._clear_rebalance_at()

                schedules = []
                if instances_removed:
                    # Forced failover shuffle for dirs on the dead instance.
                    schedules.extend(self.policy.remove_instances(instances_removed))
                if instances_added:
                    # Least-load shuffle; may be empty if dirs are still throttled
                    # after a recent failover remap.
                    schedules.extend(self.policy.add_instances(instances_added,
                                                               per_share=per_share_added))
                self.schedule_action(schedules)

                # If still uneven (typical: daemon rejoins within the throttle
                # window after failover), schedule a retry aligned to
                # mapped_time rather than leaving a permanent imbalance.
                # timer_task / process_updates() picks this up when due.
                self._maybe_schedule_rebalance(just_shuffled=bool(schedules))
            finally:
                self.op_tracker.finish_async_op()

    def update_mapping(self, update_map, removals, callback=None, share_updates=None):
        log.info(f'updating directory map: {len(update_map)}+{len(removals)} updates')
        request_id = str(uuid.uuid4())
        def async_callback(r):
            self.finisher.queue(self.handle_update_mapping,
                                [list(update_map.keys()), removals, request_id, callback, r])
        request = UpdateDirMapRequest(self.ioctx, update_map.copy(), removals.copy(), async_callback,
                                      share_updates)
        self.async_requests[request_id] = request
        self.op_tracker.start_async_op()
        log.debug(f'async request_id: {request_id}')
        request.send()

    def update_instances(self, added, removed):
        logging.debug(f'update_instances: added={added}, removed={removed}')
        for instance_id, addr in removed.items():
            log.info(f'blocklisting instance_id: {instance_id} addr: {addr}')
            blocklist(self.mgr, addr)
        with self.lock:
            per_share_added = FSPolicy.per_share_instances(added)
            instances_added = {}
            instances_removed = []
            for instance_id, data in added.items():
                instances_added[instance_id] = {'version': 1, **data}
            instances_removed = list(removed.keys())
            request_id = str(uuid.uuid4())
            def async_callback(r):
                self.finisher.queue(self.handle_update_instances,
                                    [list(instances_added.keys()), per_share_added,
                                     instances_removed, request_id, r])
            # blacklisted instances can be removed at this point. remapping directories
            # mapped to blacklisted instances on module startup is handled in policy
            # add_instances().
            request = UpdateInstanceRequest(self.ioctx, instances_added.copy(),
                                            instances_removed.copy(), async_callback)
            self.async_requests[request_id] = request
            log.debug(f'async request_id: {request_id}')
            self.op_tracker.start_async_op()
            request.send()

    def continue_action(self, updates, removals, r):
        log.debug(f'continuing action: {updates}+{removals} r={r}')
        if self.stopping.is_set():
            log.debug('continue_action: policy shutting down')
            return
        schedules = []
        for dir_path in updates:
            schedule = self.policy.finish_action(dir_path, r)
            if schedule:
                schedules.append(dir_path)
        for dir_path in removals:
            if r == 0:
                # its share_ key went with its dir_map_ key
                self.dir_to_peer.pop(dir_path, None)
            schedule = self.policy.finish_action(dir_path, r)
            if schedule:
                schedules.append(dir_path)
        self.schedule_action(schedules)

    def handle_peer_ack(self, dir_path, r):
        log.info(f'handle_peer_ack: {dir_path} r={r}')
        with self.lock:
            try:
                if self.stopping.is_set():
                    log.debug(f'handle_peer_ack: policy shutting down')
                    return
                self.continue_action([dir_path], [], r)
            finally:
                self.op_tracker.finish_async_op()

    def handle_checkpoint_acquire_ack(self, dir_path, r):
        """Ack for checkpoint refresh acquire; does not advance the policy state machine."""
        log.debug(f'handle_checkpoint_acquire_ack: {dir_path} r={r}')
        with self.lock:
            try:
                if self.stopping.is_set():
                    log.debug('handle_checkpoint_acquire_ack: policy shutting down')
                    return
            finally:
                self.op_tracker.finish_async_op()

    def acquire_message(self, dir_path, instance_id):
        """acquire message for a directory, in the version the receiving
        instance understands. call with self.lock held"""
        if self.policy.is_per_share_instance(instance_id):
            return self.acquire_message_v2(dir_path)
        return json.dumps({'dir_path': dir_path,
                           'mode': 'acquire'
                           })

    def acquire_message_v2(self, dir_path):
        """version 2: names the per-share peer of a mapped directory and lists
        the directories whose snapshots are to be synced"""
        msg = {'version': 2,
               'dir_path': dir_path,
               'mode': 'acquire',
               # a subvolume can keep snapshots in several directories; only
               # the directory itself is listed for now
               'snap_dirs': [dir_path]}
        peer_uuid = self.dir_to_peer.get(dir_path)
        if peer_uuid:
            msg['peer_uuid'] = peer_uuid
        return json.dumps(msg)

    def process_updates(self):
        def release_message(dir_path, purging=False):
            msg = {'dir_path': dir_path,
                   'mode': 'release'}
            if purging:
                msg['purging'] = True
            return json.dumps(msg)
        with self.lock:
            if self.stopping.is_set():
                return
            # Upkeep: deferred instance-level rebalance when throttle allows.
            if (self.rebalance_at is not None
                    and time.time() >= self.rebalance_at):
                self.rebalance_at = None
                self._handle_rebalance()
            if not self.dir_paths:
                return
            update_map = {}
            removals = []
            notifies = {}
            instance_purges = []
            for dir_path in self.dir_paths:
                action_type = self.policy.start_action(dir_path)
                lookup_info = self.policy.lookup(dir_path)
                log.debug(f'processing action: dir_path: {dir_path}, lookup_info: {lookup_info}, action_type: {action_type}')
                if action_type == ActionType.NONE:
                    continue
                elif action_type == ActionType.MAP_UPDATE:
                    # take care to not overwrite purge status
                    update_map[dir_path] = {'version': 1,
                                            'instance_id': lookup_info['instance_id'],
                                            'last_shuffled': lookup_info['mapped_time']
                    }
                    if lookup_info['purging']:
                        update_map[dir_path]['purging'] = 1
                elif action_type == ActionType.MAP_REMOVE:
                    removals.append(dir_path)
                elif action_type == ActionType.ACQUIRE:
                    notifies[dir_path] = (lookup_info['instance_id'],
                                          self.acquire_message(dir_path, lookup_info['instance_id']))
                elif action_type == ActionType.RELEASE:
                    notifies[dir_path] = (lookup_info['instance_id'],
                                          release_message(dir_path,
                                                          lookup_info['purging']))
            if update_map or removals:
                self.update_mapping(update_map, removals, callback=self.continue_action)
            for dir_path, message in notifies.items():
                self.op_tracker.start_async_op()
                self.notifier.notify(dir_path, message, self.handle_peer_ack)
            self.dir_paths.clear()

    def add_dir(self, dir_path, peer_uuid=None):
        with self.lock:
            lookup_info = self.policy.lookup(dir_path)
            if lookup_info:
                if lookup_info['purging']:
                    raise MirrorException(-errno.EAGAIN, f'remove in-progress for {dir_path}')
                else:
                    raise MirrorException(-errno.EEXIST, f'directory {dir_path} is already tracked')
            schedule = self.policy.add_dir(dir_path)
            if not schedule:
                return
            update_map = {dir_path: {'version': 1, 'instance_id': '', 'last_shuffled': 0.0}}
            # the share mapping is stored in the same write as the directory,
            # after the checks above and before the directory is scheduled
            share_updates = {dir_path: peer_uuid} if peer_uuid else None
            if peer_uuid:
                self.dir_to_peer[dir_path] = peer_uuid
            updated = False
            def update_safe(updates, removals, r):
                nonlocal updated
                updated = True
                self.cond.notifyAll()
            self.update_mapping(update_map, [], callback=update_safe, share_updates=share_updates)
            self.cond.wait_for(lambda: updated)
            self.schedule_action([dir_path])

    def remove_dir(self, dir_path):
        with self.lock:
            lookup_info = self.policy.lookup(dir_path)
            if not lookup_info:
                raise MirrorException(-errno.ENOENT, f'directory {dir_path} id not tracked')
            if lookup_info['purging']:
                raise MirrorException(-errno.EINVAL, f'directory {dir_path} is under removal')
            update_map = {dir_path: {'version': 1,
                                     'instance_id': lookup_info['instance_id'],
                                     'last_shuffled': lookup_info['mapped_time'],
                                     'purging': 1}}
            updated = False
            sync_lock = threading.Lock()
            sync_cond = threading.Condition(sync_lock)
            def update_safe(r):
                with sync_lock:
                    nonlocal updated
                    updated = True
                    sync_cond.notifyAll()
            request = UpdateDirMapRequest(self.ioctx, update_map.copy(), [], update_safe)
            request.send()
            with sync_lock:
                sync_cond.wait_for(lambda: updated)
            schedule = self.policy.remove_dir(dir_path)
            if schedule:
                self.schedule_action([dir_path])

    def status(self, dir_path):
        with self.lock:
            res = self.policy.dir_status(dir_path)
            peer_uuid = self.dir_to_peer.get(dir_path)
            if peer_uuid:
                res['peer_uuid'] = peer_uuid
            return 0, json.dumps(res, indent=4, sort_keys=True), ''

    def summary(self):
        with self.lock:
            res = self.policy.instance_summary()
            return 0, json.dumps(res, indent=4, sort_keys=True), ''

class FSSnapshotMirror:
    PEER_CONFIG_KEY_PREFIX = "cephfs/mirror/peer"
    SUPER_KEY_PREFIX = "client.mirror_peer."
    # no mirror daemon fetches per-share keys yet, so a super-key peer could
    # not sync; its import code is kept for when ceph-csi mints those keys
    SUPER_KEY_IMPORT = False

    def __init__(self, mgr):
        self.mgr = mgr
        self.rados = mgr.rados
        self.pool_policy = {}
        self.fs_map = self.mgr.get('fs_map')
        self.lock = threading.Lock()
        self.refresh_pool_policy()
        self.local_fs = CephfsClient(mgr)
        self.checkpoint = Checkpoint(self._client_snapdir)

    def notify(self, notify_type: NotifyType):
        log.debug(f'got notify type {notify_type}')
        if notify_type == NotifyType.fs_map:
            with self.lock:
                self.fs_map = self.mgr.get('fs_map')
                self.refresh_pool_policy_locked()

    @staticmethod
    def make_spec(client_name, cluster_name):
        return f'{client_name}@{cluster_name}'

    @staticmethod
    def split_spec(spec):
        try:
            client_id, cluster_name = spec.split('@')
            _, client_name = client_id.split('.', 1)
            return client_name, cluster_name
        except ValueError:
            raise MirrorException(-errno.EINVAL, f'invalid cluster spec {spec}')

    @staticmethod
    def get_filesystem_id(filesystem, fs_map):
        for fs in fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == filesystem:
                return fs['id']
        return None

    @staticmethod
    def peer_config_key(filesystem, peer_uuid):
        return f'{FSSnapshotMirror.PEER_CONFIG_KEY_PREFIX}/{filesystem}/{peer_uuid}'

    @staticmethod
    def peer_uuid_from_super_key(client_name):
        """peer uuid from a super-key name (client.mirror_peer.<peer_uuid>)"""
        prefix = FSSnapshotMirror.SUPER_KEY_PREFIX
        if not client_name.startswith(prefix):
            raise MirrorException(-errno.EINVAL,
                                  f'super-key must be named {prefix}<peer_uuid>')
        peer_uuid = client_name[len(prefix):]
        try:
            # accept only the canonical form so the name round-trips
            if str(uuid.UUID(peer_uuid)) != peer_uuid:
                raise ValueError
        except ValueError:
            raise MirrorException(-errno.EINVAL,
                                  f'invalid peer uuid in super-key name {client_name}')
        return peer_uuid

    @staticmethod
    def get_omap_peers(ioctx):
        """per-share peers stored in the mirror object, keyed by peer uuid"""
        try:
            with rados.ReadOpCtx() as read_op:
                it, _ = ioctx.get_omap_vals(read_op, "", PEER_KEY_PREFIX, 256)
                ioctx.operate_read_op(read_op, MIRROR_OBJECT_NAME)
                return {k[len(PEER_KEY_PREFIX):]: json.loads(v) for k, v in it}
        except rados.Error as e:
            log.error(f'failed to fetch peers from mirror object: {e}')
            raise Exception(-e.errno)

    @staticmethod
    def set_omap_peer(ioctx, peer_uuid, record):
        try:
            with rados.WriteOpCtx() as write_op:
                ioctx.set_omap(write_op, (f'{PEER_KEY_PREFIX}{peer_uuid}',),
                               (json.dumps(record).encode('utf-8'),))
                ioctx.operate_write_op(write_op, MIRROR_OBJECT_NAME)
        except rados.Error as e:
            log.error(f'failed to store peer {peer_uuid} in mirror object: {e}')
            raise Exception(-e.errno)

    @staticmethod
    def remove_omap_peer(ioctx, peer_uuid):
        try:
            with rados.WriteOpCtx() as write_op:
                ioctx.remove_omap_keys(write_op, (f'{PEER_KEY_PREFIX}{peer_uuid}',))
                ioctx.operate_write_op(write_op, MIRROR_OBJECT_NAME)
        except rados.Error as e:
            log.error(f'failed to remove peer {peer_uuid} from mirror object: {e}')
            raise Exception(-e.errno)

    @staticmethod
    def notify_peers_changed(ioctx):
        # a hint only: mirror daemons re-read the peers from the mirror object
        def cbk(_, r, acks, timeouts):
            log.debug(f'peers changed notify: r={r} acks={acks} timeouts={timeouts}')
        try:
            ioctx.aio_notify(MIRROR_OBJECT_NAME, cbk,
                             msg=json.dumps({'type': 'peers_changed'}))
        except rados.Error as e:
            log.warning(f'failed to notify peer change: {e}')

    @staticmethod
    def omap_peer_entry(record):
        """an omap peer record in the shape of an fs map peer entry"""
        return {'remote': {'client_name': record['client_name'],
                           'cluster_name': record['site_name'],
                           'fs_name': record['remote_fs_name']},
                'auth_mode': record['auth_mode']}

    def get_all_peers(self, filesystem, ioctx):
        """legacy peers from the fs map and per-share peers from the mirror object"""
        peers = dict(self.get_filesystem_peers(filesystem))
        for peer_uuid, record in FSSnapshotMirror.get_omap_peers(ioctx).items():
            peers[peer_uuid] = FSSnapshotMirror.omap_peer_entry(record)
        return peers

    def remove_per_share_peer(self, filesystem, ioctx, peer_uuid):
        # the record first, then the secret it points at. peer_remove releases
        # a fs_key peer's claim on the remote before this; disable leaves it,
        # as it does for a legacy peer
        FSSnapshotMirror.remove_omap_peer(ioctx, peer_uuid)
        self.config_set(FSSnapshotMirror.peer_config_key(filesystem, peer_uuid))
        FSSnapshotMirror.notify_peers_changed(ioctx)

    def config_set(self, key, val=None):
        """set or remove a key from mon config store"""
        if val:
            cmd = {'prefix': 'config-key set',
                   'key': key, 'val': val}
        else:
            cmd = {'prefix': 'config-key rm',
                   'key': key}
        r, outs, err = self.mgr.mon_command(cmd)
        if r < 0:
            log.error(f'mon command to set/remove config-key {key} failed: {err}')
            raise Exception(-errno.EINVAL)

    def config_get(self, key):
        """fetch a config key value from mon config store"""
        cmd = {'prefix': 'config-key get', 'key': key}
        r, outs, err = self.mgr.mon_command(cmd)
        if r < 0 and not r == -errno.ENOENT:
            log.error(f'mon command to get config-key {key} failed: {err}')
            raise Exception(-errno.EINVAL)
        val = {}
        if r == 0:
            val = json.loads(outs)
        return val

    def filesystem_exist(self, filesystem):
        for fs in self.fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == filesystem:
                return True
        return False

    def get_mirrored_filesystems(self):
        return [fs['mdsmap']['fs_name'] for fs in self.fs_map['filesystems'] if fs.get('mirror_info', None)]

    def get_filesystem_peers(self, filesystem):
        """To be used when mirroring in enabled for the filesystem"""
        for fs in self.fs_map['filesystems']:
            if fs['mdsmap']['fs_name'] == filesystem:
                return fs['mirror_info']['peers']
        return None

    def peer_exists(self, filesystem, remote_cluster_spec, remote_fs_name):
        peers = self.get_filesystem_peers(filesystem)
        for _, rem in peers.items():
            remote = rem['remote']
            spec = FSSnapshotMirror.make_spec(remote['client_name'], remote['cluster_name'])
            if spec == remote_cluster_spec and remote['fs_name'] == remote_fs_name:
                return True
        return False

    @staticmethod
    def get_mirror_info(fs):
        try:
            val = fs.getxattr('/', 'ceph.mirror.info')
            match = re.search(r'^cluster_id=([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}) fs_id=(\d+)$',
                              val.decode('utf-8'))
            if match and len(match.groups()) == 2:
                return {'cluster_id': match.group(1),
                        'fs_id': int(match.group(2))
                        }
            raise MirrorException(-errno.EINVAL, 'invalid ceph.mirror.info value format')
        except cephfs.Error as e:
            raise MirrorException(-e.errno, 'error fetching ceph.mirror.info xattr')

    @staticmethod
    def set_mirror_info(local_cluster_id, local_fsid, remote_fs):
        """claim the remote file system; True if this call set the claim,
        False if this file system already held it"""
        log.info(f'setting {local_cluster_id}::{local_fsid} on remote')
        try:
            remote_fs.setxattr('/', 'ceph.mirror.info',
                               f'cluster_id={local_cluster_id} fs_id={local_fsid}'.encode('utf-8'), os.XATTR_CREATE)
            return True
        except cephfs.Error as e:
            if e.errno == errno.EEXIST:
                try:
                    mi = FSSnapshotMirror.get_mirror_info(remote_fs)
                    cluster_id = mi['cluster_id']
                    fs_id = mi['fs_id']
                    if not (cluster_id == local_cluster_id and fs_id == local_fsid):
                        raise MirrorException(-errno.EEXIST, f'peer mirrorred by: (cluster_id: {cluster_id}, fs_id: {fs_id})')
                except MirrorException:
                    # if mirror info cannot be fetched for some reason, let's just
                    # fail.
                    raise MirrorException(-errno.EEXIST, f'already an active peer')
                return False
            else:
                log.error(f'error setting mirrored fsid: {e}')
                raise Exception(-e.errno)

    def resolve_peer(self, fs_name, peer_uuid):
        peers = self.get_filesystem_peers(fs_name)
        for peer, rem in peers.items():
            if peer == peer_uuid:
                return rem['remote']
        return None

    @staticmethod
    def remove_mirror_info(client_id, cluster_name, remote_fs_name, remote_conf):
        """drop this file system's claim (ceph.mirror.info) on a remote file system"""
        _, client_name = client_id.split('.', 1)
        remote_cluster, remote_fs = connect_to_filesystem(client_name, cluster_name, remote_fs_name,
                                                          'remote', conf_dct=remote_conf)
        try:
            remote_fs.removexattr('/', 'ceph.mirror.info')
        except cephfs.Error as e:
            # the MDS answers ENODATA when the claim is already gone
            if e.errno not in (errno.ENOENT, errno.ENODATA):
                log.error('error removing mirror info')
                raise Exception(-e.errno)
        finally:
            disconnect_from_filesystem(cluster_name, remote_fs_name, remote_cluster, remote_fs)

    def purge_mirror_info(self, local_fs_name, peer_uuid):
        log.debug(f'local fs={local_fs_name} peer_uuid={peer_uuid}')
        # resolve the peer to its spec
        rem = self.resolve_peer(local_fs_name, peer_uuid)
        if not rem:
            return
        log.debug(f'peer_uuid={peer_uuid} resolved to {rem}')

        # fetch auth details from config store
        remote_conf = self.config_get(FSSnapshotMirror.peer_config_key(local_fs_name, peer_uuid))
        FSSnapshotMirror.remove_mirror_info(rem['client_name'], rem['cluster_name'], rem['fs_name'],
                                            remote_conf)

    def verify_and_set_mirror_info(self, local_fs_name, remote_cluster_spec, remote_fs_name, remote_conf={}):
        log.debug(f'local fs={local_fs_name} remote={remote_cluster_spec}/{remote_fs_name}')

        client_name, cluster_name = FSSnapshotMirror.split_spec(remote_cluster_spec)
        remote_cluster, remote_fs = connect_to_filesystem(client_name, cluster_name, remote_fs_name,
                                                          'remote', conf_dct=remote_conf)
        try:
            local_cluster_id = self.rados.get_fsid()
            remote_cluster_id = remote_cluster.get_fsid()
            log.debug(f'local_cluster_id={local_cluster_id} remote_cluster_id={remote_cluster_id}')
            if 'fsid' in remote_conf:
                if not remote_cluster_id == remote_conf['fsid']:
                    raise MirrorException(-errno.EINVAL, 'FSID mismatch between bootstrap token and remote cluster')

            local_fscid = remote_fscid = None
            with open_filesystem(self.local_fs, local_fs_name) as local_fsh:
                local_fscid = local_fsh.get_fscid()
                remote_fscid = remote_fs.get_fscid()
                log.debug(f'local_fscid={local_fscid} remote_fscid={remote_fscid}')
                mi = None
                try:
                    mi = FSSnapshotMirror.get_mirror_info(local_fsh)
                except MirrorException as me:
                    if me.args[0] != -errno.ENODATA:
                        raise Exception(-errno.EINVAL)
                if mi and mi['cluster_id'] == remote_cluster_id and mi['fs_id'] == remote_fscid:
                    raise MirrorException(-errno.EINVAL, f'file system is an active peer for file system: {remote_fs_name}')

            if local_cluster_id == remote_cluster_id and local_fscid == remote_fscid:
                raise MirrorException(-errno.EINVAL, "'Source and destination cluster fsid and "\
                                      "file-system name can't be the same")
            return FSSnapshotMirror.set_mirror_info(local_cluster_id, local_fscid, remote_fs)
        finally:
            disconnect_from_filesystem(cluster_name, remote_fs_name, remote_cluster, remote_fs)

    def verify_per_share_peer(self, local_fs_name, client_id, cluster_name, remote_fs_name, remote_conf):
        # the super-key has only mon caps: check the remote cluster through
        # its monitors, without mounting the remote file system
        log.debug(f'local fs={local_fs_name} remote={client_id}@{cluster_name}/{remote_fs_name}')

        _, client_name = client_id.split('.', 1)
        remote_cluster = connect_to_cluster(client_name, cluster_name, remote_conf, 'remote')
        try:
            if remote_cluster.get_fsid() != remote_conf['fsid']:
                raise MirrorException(-errno.EINVAL, 'FSID mismatch between bootstrap token and remote cluster')
            r, outbuf, outs = remote_cluster.mon_command(
                json.dumps({'prefix': 'fs dump', 'format': 'json'}), b'')
            if r < 0:
                log.error(f'failed to fetch remote fs map: {outs}')
                raise MirrorException(r, 'failed to fetch remote fs map')
            remote_fscid = FSSnapshotMirror.get_filesystem_id(remote_fs_name, json.loads(outbuf))
            if remote_fscid is None:
                raise MirrorException(-errno.ENOENT, f'remote filesystem {remote_fs_name} does not exist')
            local_fscid = FSSnapshotMirror.get_filesystem_id(local_fs_name, self.fs_map)
            if self.rados.get_fsid() == remote_conf['fsid'] and local_fscid == remote_fscid:
                raise MirrorException(-errno.EINVAL, "Source and destination cluster fsid and "\
                                      "file-system name can't be the same")
        finally:
            disconnect_from_cluster(cluster_name, remote_cluster)

    def init_pool_policy(self, filesystem):
        metadata_pool_id = get_metadata_pool(filesystem, self.fs_map)
        if not metadata_pool_id:
            log.error(f'cannot find metadata pool-id for filesystem {filesystem}')
            raise Exception(-errno.EINVAL)
        try:
            ioctx = self.rados.open_ioctx2(metadata_pool_id)
            # TODO: make async if required
            dir_mapping = load_dir_map(ioctx)
            instances = load_instances(ioctx)
            dir_to_peer = load_shares(ioctx)
            # init policy
            fspolicy = FSPolicy(self.mgr, ioctx)
            log.debug(f'init policy for filesystem {filesystem}: pool-id {metadata_pool_id}')
            fspolicy.init(dir_mapping, instances, dir_to_peer)
            self.pool_policy[filesystem] = fspolicy
        except rados.Error as e:
            log.error(f'failed to access pool-id {metadata_pool_id} for filesystem {filesystem}: {e}')
            raise Exception(-e.errno)

    def refresh_pool_policy_locked(self):
        filesystems = self.get_mirrored_filesystems()
        log.debug(f'refreshing policy for {filesystems}')
        for filesystem in list(self.pool_policy):
            if not filesystem in filesystems:
                log.info(f'shutdown pool policy for {filesystem}')
                fspolicy = self.pool_policy.pop(filesystem)
                fspolicy.shutdown()
        for filesystem in filesystems:
            if not filesystem in self.pool_policy:
                log.info(f'init pool policy for {filesystem}')
                self.init_pool_policy(filesystem)

    def refresh_pool_policy(self):
        with self.lock:
            self.refresh_pool_policy_locked()

    def enable_mirror(self, filesystem):
        log.info(f'enabling mirror for filesystem {filesystem}')
        with self.lock:
            try:
                metadata_pool_id = get_metadata_pool(filesystem, self.fs_map)
                if not metadata_pool_id:
                    log.error(f'cannot find metadata pool-id for filesystem {filesystem}')
                    raise Exception(-errno.EINVAL)
                create_mirror_object(self.rados, metadata_pool_id)
                cmd = {'prefix': 'fs mirror enable', 'fs_name': filesystem}
                r, outs, err = self.mgr.mon_command(cmd)
                if r < 0:
                    log.error(f'mon command to enable mirror failed: {err}')
                    raise Exception(-errno.EINVAL)
                return 0, json.dumps({}), ''
            except MirrorException as me:
                return me.args[0], '', me.args[1]
            except Exception as me:
                return me.args[0], '', 'failed to enable mirroring'

    def disable_mirror(self, filesystem):
        log.info(f'disabling mirror for filesystem {filesystem}')
        try:
            with self.lock:
                # the fs map drops legacy peers on disable; drop per-share
                # peers too so that they do not return on the next enable
                fspolicy = self.pool_policy.get(filesystem, None)
                if fspolicy:
                    for peer_uuid in FSSnapshotMirror.get_omap_peers(fspolicy.ioctx):
                        self.remove_per_share_peer(filesystem, fspolicy.ioctx, peer_uuid)
                cmd = {'prefix': 'fs mirror disable', 'fs_name': filesystem}
                r, outs, err = self.mgr.mon_command(cmd)
                if r < 0:
                    log.error(f'mon command to disable mirror failed: {err}')
                    raise Exception(-errno.EINVAL)
                return 0, json.dumps({}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to disable mirroring'

    def peer_list(self, filesystem, format='json'):
        try:
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                peers = self.get_all_peers(filesystem, fspolicy.ioctx)
                peer_res = {}
                for peer_uuid, rem in peers.items():
                    remote = rem['remote']
                    peer_res[peer_uuid] = {'client_name': remote['client_name'],
                                           'site_name': remote['cluster_name'],
                                           'fs_name': remote['fs_name'],
                                           'auth_mode': rem.get('auth_mode', AuthMode.legacy.value)
                                           }
                if format == 'json-pretty':
                    return 0, json.dumps(peer_res, indent=2), ''
                else:
                    return 0, json.dumps(peer_res), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to list peers'

    def peer_add(self, filesystem, remote_cluster_spec, remote_fs_name, remote_conf):
        try:
            if remote_fs_name == None:
                remote_fs_name = filesystem
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                ### peer updates for key, site-name are not yet supported
                if self.peer_exists(filesystem, remote_cluster_spec, remote_fs_name):
                    return 0, json.dumps({}), ''
                # _own_ the peer
                self.verify_and_set_mirror_info(filesystem, remote_cluster_spec, remote_fs_name, remote_conf)
                # unique peer uuid
                peer_uuid = str(uuid.uuid4())
                config_key = FSSnapshotMirror.peer_config_key(filesystem, peer_uuid)
                if remote_conf.get('mon_host') and remote_conf.get('key'):
                    self.config_set(config_key, json.dumps(remote_conf))
                cmd = {'prefix': 'fs mirror peer_add',
                       'fs_name': filesystem,
                       'uuid': peer_uuid,
                       'remote_cluster_spec': remote_cluster_spec,
                       'remote_fs_name': remote_fs_name}
                r, outs, err = self.mgr.mon_command(cmd)
                if r < 0:
                    log.error(f'mon command to add peer failed: {err}')
                    try:
                        log.debug(f'cleaning up config-key for {peer_uuid}')
                        self.config_set(config_key)
                    except:
                        pass
                    raise Exception(-errno.EINVAL)
                return 0, json.dumps({}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to add peer'

    def peer_add_per_share(self, filesystem, token_dct):
        try:
            client_id = token_dct['user']
            site_name = token_dct['site_name']
            remote_fs_name = token_dct['filesystem']
            remote_conf = {k: token_dct[k] for k in ('fsid', 'mon_host', 'key')}
            credential = Credential(token_dct['credential'])
        except KeyError as ke:
            return -errno.EINVAL, '', f'token is missing {ke}'
        except ValueError:
            return -errno.EINVAL, '', 'invalid credential in token'
        if credential == Credential.super_key and not FSSnapshotMirror.SUPER_KEY_IMPORT:
            return -errno.EOPNOTSUPP, '', 'super-key peers are not supported yet: ' \
                'no mirror daemon fetches per-share keys'
        try:
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                omap_peers = FSSnapshotMirror.get_omap_peers(fspolicy.ioctx)
                if credential == Credential.super_key:
                    peer_uuid = FSSnapshotMirror.peer_uuid_from_super_key(client_id)
                    if token_dct.get('peer_uuid') != peer_uuid:
                        raise MirrorException(-errno.EINVAL, 'peer uuid in token does not match the super-key name')
                    ### peer updates for key, site-name are not yet supported
                    if peer_uuid in omap_peers:
                        return 0, json.dumps({}), ''
                else:
                    peer_uuid = str(uuid.uuid4())
                # a share picks its remote by picking the peer, so one per-share
                # peer per remote file system
                for other_uuid, other in omap_peers.items():
                    if other.get('remote_fsid') == remote_conf['fsid'] and \
                       other['remote_fs_name'] == remote_fs_name:
                        ### peer updates for key, site-name are not yet supported
                        if (other['client_name'], other['site_name']) == (client_id, site_name):
                            return 0, json.dumps({}), ''
                        raise MirrorException(-errno.EEXIST,
                                              f'peer {other_uuid} already mirrors to {remote_fs_name} '
                                              f'on cluster {remote_conf["fsid"]}')
                claimed = False
                if credential == Credential.super_key:
                    self.verify_per_share_peer(filesystem, client_id, site_name, remote_fs_name, remote_conf)
                else:
                    # the key reaches the whole remote file system: own it, as a
                    # legacy peer does
                    claimed = self.verify_and_set_mirror_info(
                        filesystem, FSSnapshotMirror.make_spec(client_id, site_name),
                        remote_fs_name, remote_conf)
                config_key = FSSnapshotMirror.peer_config_key(filesystem, peer_uuid)
                record = {'version': 1,
                          'client_name': client_id,
                          'site_name': site_name,
                          'remote_fsid': remote_conf['fsid'],
                          'remote_fs_name': remote_fs_name,
                          'auth_mode': AuthMode.per_share.value,
                          'credential': credential.value}
                try:
                    # secret first, then the record that points at it
                    self.config_set(config_key, json.dumps(remote_conf))
                    FSSnapshotMirror.set_omap_peer(fspolicy.ioctx, peer_uuid, record)
                except Exception:
                    try:
                        log.debug(f'cleaning up config-key for {peer_uuid}')
                        self.config_set(config_key)
                    except:
                        pass
                    # a claim this file system already held belongs to another peer
                    if claimed:
                        try:
                            FSSnapshotMirror.remove_mirror_info(client_id, site_name,
                                                                remote_fs_name, remote_conf)
                        except Exception as e:
                            log.warning(f'failed to release the claim on {remote_fs_name}: {e}')
                    raise
                FSSnapshotMirror.notify_peers_changed(fspolicy.ioctx)
                return 0, json.dumps({}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to add peer'

    def peer_remove(self, filesystem, peer_uuid):
        try:
            with self.lock:
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                record = FSSnapshotMirror.get_omap_peers(fspolicy.ioctx).get(peer_uuid)
                if record:
                    # refuse rather than drop the share_ records: a directory without one is
                    # unmapped, and unmapped directories sync to the legacy peer, a remote
                    # the operator never chose for them
                    with fspolicy.lock:
                        busy = peer_uuid in fspolicy.dir_to_peer.values()
                    if busy:
                        raise MirrorException(-errno.EBUSY,
                                              f'directories are mapped to peer {peer_uuid}; '
                                              'remove them first')
                    if record.get('credential') == Credential.fs_key.value:
                        # release the claim while the key to reach the remote is still stored
                        remote_conf = self.config_get(FSSnapshotMirror.peer_config_key(filesystem, peer_uuid))
                        FSSnapshotMirror.remove_mirror_info(record['client_name'], record['site_name'],
                                                            record['remote_fs_name'], remote_conf)
                    self.remove_per_share_peer(filesystem, fspolicy.ioctx, peer_uuid)
                    return 0, json.dumps({}), ''
                # ok, this is being a bit lazy. remove mirror info from peer followed
                # by purging the peer from fsmap. if the mirror daemon fs map updates
                # are laggy, they happily continue to synchronize. ideally, we should
                # purge the peer from fsmap here and purge mirror info on fsmap update
                # (in notify()). but thats not straightforward -- before purging mirror
                # info, we would need to wait for all mirror daemons to catch up with
                # fsmap updates. this involves mirror daemons sending the fsmap epoch
                # they have seen in reply to a notify request. TODO: fix this.
                self.purge_mirror_info(filesystem, peer_uuid)
                cmd = {'prefix': 'fs mirror peer_remove',
                       'fs_name': filesystem,
                       'uuid': peer_uuid}
                r, outs, err = self.mgr.mon_command(cmd)
                if r < 0:
                    log.error(f'mon command to remove peer failed: {err}')
                    raise Exception(-errno.EINVAL)
                self.config_set(FSSnapshotMirror.peer_config_key(filesystem, peer_uuid))
                return 0, json.dumps({}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to remove peer'

    def peer_bootstrap_create(self, fs_name, client_name, site_name,
                              auth_mode=AuthMode.legacy):
        """create a bootstrap token for this peer filesystem"""
        try:
            with self.lock:
                peer_uuid = None
                if auth_mode == AuthMode.per_share and \
                   client_name.startswith(FSSnapshotMirror.SUPER_KEY_PREFIX):
                    # dormant until an orchestrator mints per-share keys: the
                    # super-key is created by the orchestrator or the
                    # administrator, not here; only fetch and package it.
                    peer_uuid = FSSnapshotMirror.peer_uuid_from_super_key(client_name)
                else:
                    cmd = {'prefix': 'fs authorize',
                           'filesystem': fs_name,
                           'entity': client_name,
                           'caps': ['/', 'rwps']}
                    r, outs, err = self.mgr.mon_command(cmd)
                    if r < 0:
                        log.error(f'mon command to create peer user failed: {err}')
                        raise Exception(-errno.EINVAL)
                cmd = {'prefix': 'auth get',
                       'entity': client_name,
                       'format': 'json'}
                r, outs, err = self.mgr.mon_command(cmd)
                if r < 0:
                    if peer_uuid and r == -errno.ENOENT:
                        raise MirrorException(r, f'super-key {client_name} does not exist')
                    log.error(f'mon command to fetch keyring failed: {err}')
                    raise Exception(-errno.EINVAL)
                outs = json.loads(outs)
                outs0 = outs[0]
                if peer_uuid:
                    caps = outs0.get('caps', {})
                    if 'mds' in caps or 'osd' in caps:
                        raise MirrorException(-errno.EINVAL,
                                              f'super-key {client_name} must not have mds or osd caps')
                token_dct = {'fsid': self.mgr.rados.get_fsid(),
                             'filesystem': fs_name,
                             'user': outs0['entity'],
                             'site_name': site_name,
                             'key': outs0['key'],
                             'mon_host': self.mgr.rados.conf_get('mon_host')}
                if auth_mode == AuthMode.per_share:
                    token_dct['auth_mode'] = auth_mode.value
                    # a fs_key peer's uuid is made at import, as a legacy peer's
                    token_dct['credential'] = (Credential.super_key if peer_uuid
                                               else Credential.fs_key).value
                    if peer_uuid:
                        token_dct['peer_uuid'] = peer_uuid
                token_str = json.dumps(token_dct).encode('utf-8')
                encoded_token = base64.b64encode(token_str)
                return 0, json.dumps({'token': encoded_token.decode('utf-8')}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to bootstrap peer'

    def peer_bootstrap_import(self, filesystem, token):
        try:
            token_str = base64.b64decode(token)
            token_dct = json.loads(token_str.decode('utf-8'))
        except:
            return -errno.EINVAL, '', 'failed to parse token'
        try:
            auth_mode = AuthMode(token_dct.get('auth_mode', AuthMode.legacy.value))
        except ValueError:
            return -errno.EINVAL, '', 'invalid auth_mode in token'
        if auth_mode == AuthMode.per_share:
            return self.peer_add_per_share(filesystem, token_dct)
        client_name = token_dct.pop('user')
        cluster_name = token_dct.pop('site_name')
        remote_fs_name = token_dct.pop('filesystem')
        remote_cluster_spec = f'{client_name}@{cluster_name}'
        return self.peer_add(filesystem, remote_cluster_spec, remote_fs_name, token_dct)

    def resolve_dir_peer(self, filesystem, ioctx, peer_uuid):
        """the per-share peer a new directory maps to, or None to leave it
        unmapped (it then goes to the legacy peer, or waits for one); call
        with self.lock held"""
        legacy_peers = self.get_filesystem_peers(filesystem)
        per_share_peers = FSSnapshotMirror.get_omap_peers(ioctx)
        if peer_uuid:
            if peer_uuid in legacy_peers:
                raise MirrorException(-errno.EINVAL, f'peer_uuid {peer_uuid} is a legacy peer; directories added without --peer_uuid already go to it')
            if peer_uuid not in per_share_peers:
                raise MirrorException(-errno.ENOENT, f'peer_uuid {peer_uuid} is not a valid per-share remote peer')
            return peer_uuid
        if legacy_peers or not per_share_peers:
            return None
        if len(per_share_peers) > 1:
            raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} has several per-share peers; pass --peer_uuid')
        return next(iter(per_share_peers))

    def add_dir(self, filesystem, dir_path, peer_uuid):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                peer_uuid = self.resolve_dir_peer(filesystem, fspolicy.ioctx, peer_uuid)
                dir_path = norm_path(dir_path)
                log.debug(f'path normalized to {dir_path}')
                fspolicy.add_dir(dir_path, peer_uuid)
                return 0, json.dumps({}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to add directory'

    def remove_dir(self, filesystem, dir_path):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                dir_path = norm_path(dir_path)
                fspolicy.remove_dir(dir_path)
                return 0, json.dumps({}), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to remove directory'

    def list_dirs(self, filesystem):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                return 0, json.dumps(list(fspolicy.policy.dir_states.keys()), indent=4, sort_keys=True), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            return e.args[0], '', 'failed to list directories'

    def status(self,filesystem, dir_path):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                dir_path = norm_path(dir_path)
                return fspolicy.status(dir_path)
        except MirrorException as me:
            return me.args[0], '', me.args[1]

    def show_distribution(self, filesystem):
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT, f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL, f'filesystem {filesystem} is not mirrored')
                return fspolicy.summary()
        except MirrorException as me:
            return me.args[0], '', me.args[1]

    def _metrics_cache_enabled(self):
        return self.mgr.get_module_option('snapshot_mirror_metrics_cache_enabled')

    @lru_cache_timeout(
        lambda self, *_args, **_kwargs: self.mgr.get_module_option(
            'snapshot_mirror_metrics_cache_ttl'),
        COMPLETE_CACHE_MAX)
    def sync_stat_complete_cache(self, filesystem):
        """Load all directories and all peers for a filesystem from omap.

        Cache key: (time_token, filesystem). Each entry stores the full omap
        snapshot for that filesystem (all dirs, all peers). A hit means every
        directory is present, so full-scan queries can be served safely.
        Used for 'status <fs>' and 'status <fs> --peer_uuid=<uuid>'; peer
        filtering is applied when serving.
        """
        log.debug('sync stat metrics for filesystem %s loaded from omap (complete)',
                  filesystem)
        fspolicy = self.pool_policy[filesystem]
        ioctx = metrics_load.open_metadata_ioctx(
            self.rados, self.fs_map, filesystem)
        return metrics_load.load_sync_stat_metrics(
            ioctx, filesystem, None, fspolicy.policy,
            fspolicy.get_live_instance_ids(),
            self.get_all_peers(filesystem, fspolicy.ioctx))

    @lru_cache_timeout(
        lambda self, *_args, **_kwargs: self.mgr.get_module_option(
            'snapshot_mirror_metrics_cache_ttl'),
        PARTIAL_CACHE_MAX)
    def sync_stat_partial_cache(self, filesystem, dir_path, peer_ids):
        """Load sync-stat omap keys for one directory and a peer set.

        Cache key: (time_token, filesystem, dir_path, peer_ids). Used as a
        fallback for 'status <fs> <dir>' when the complete cache is cold or
        does not contain the requested directory.
        """
        peer_scope = (next(iter(peer_ids)) if len(peer_ids) == 1 else '*')
        log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                  'loaded from omap',
                  filesystem, dir_path, peer_scope)
        peers = {peer_id: None for peer_id in peer_ids}
        fspolicy = self.pool_policy[filesystem]
        ioctx = metrics_load.open_metadata_ioctx(
            self.rados, self.fs_map, filesystem)
        metrics, _, _ = metrics_load.fetch_sync_stat_metrics(
            ioctx, filesystem, peers, dir_path, None,
            fspolicy.policy, fspolicy.get_live_instance_ids())
        return metrics

    def _load_sync_stat_metrics_from_omap(self, filesystem, mirrored_dir_path,
                                          peer_uuid, peers, fspolicy):
        ioctx = metrics_load.open_metadata_ioctx(
            self.rados, self.fs_map, filesystem)
        if mirrored_dir_path:
            dir_path = norm_path(mirrored_dir_path)
            metrics, _, _ = metrics_load.fetch_sync_stat_metrics(
                ioctx, filesystem, peers, mirrored_dir_path, peer_uuid,
                fspolicy.policy, fspolicy.get_live_instance_ids())
            return metrics_for_dir_and_peers(metrics, dir_path, peers)
        complete_metrics = metrics_load.load_sync_stat_metrics(
            ioctx, filesystem, None, fspolicy.policy,
            fspolicy.get_live_instance_ids(), peers)
        return try_get_from_complete(
            complete_metrics, mirrored_dir_path, peer_uuid, peers)

    def metrics_status(self, filesystem, mirrored_dir_path, peer_uuid):
        """Return persisted mirror directory snapshot metrics as JSON.

        Uses two caches (see metrics/cache.py): complete for full-scan queries
        where a hit proves all dirs are present; partial for single-dir
        queries when the complete cache is cold or lacks that directory.
        """
        try:
            with self.lock:
                if not self.filesystem_exist(filesystem):
                    raise MirrorException(-errno.ENOENT,
                                          f'filesystem {filesystem} does not exist')
                fspolicy = self.pool_policy.get(filesystem, None)
                if not fspolicy:
                    raise MirrorException(-errno.EINVAL,
                                          f'filesystem {filesystem} is not mirrored')
                if mirrored_dir_path:
                    dir_path = norm_path(mirrored_dir_path)
                    if not fspolicy.policy.lookup(dir_path):
                        raise MirrorException(-errno.ENOENT,
                                              f'directory {dir_path} is not mirrored')
                all_peers = self.get_all_peers(filesystem, fspolicy.ioctx)
                if not all_peers:
                    return 0, json.dumps({'metrics': {}}, indent=4), ''

                if peer_uuid:
                    if peer_uuid not in all_peers:
                        raise MirrorException(-errno.ENOENT,
                                              f'peer {peer_uuid} not found for '
                                              f'filesystem {filesystem}')
                    requested_peers = {peer_uuid: all_peers[peer_uuid]}
                else:
                    requested_peers = all_peers

                if not self._metrics_cache_enabled():
                    log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                              'cache disabled; loading from omap',
                              filesystem, mirrored_dir_path or '*',
                              peer_uuid or '*')
                    metrics = self._load_sync_stat_metrics_from_omap(
                        filesystem, mirrored_dir_path, peer_uuid,
                        requested_peers, fspolicy)
                    return 0, json.dumps({'metrics': metrics}, indent=4), ''

                if mirrored_dir_path:
                    dir_path = norm_path(mirrored_dir_path)
                    # Single-dir query: peek complete cache (key: filesystem
                    # only); on miss fall back to partial cache (key:
                    # filesystem, dir_path, peer_ids).
                    complete_metrics = self.sync_stat_complete_cache.cache_peek(
                        filesystem)
                    if complete_metrics is not None:
                        metrics = try_get_from_complete(
                            complete_metrics, mirrored_dir_path, peer_uuid,
                            requested_peers)
                        if metrics is not None:
                            log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                                      'served from complete cache',
                                      filesystem, dir_path, peer_uuid or '*')
                            return 0, json.dumps({'metrics': metrics}, indent=4), ''

                    partial_info_before = self.sync_stat_partial_cache.cache_info()
                    raw_metrics = self.sync_stat_partial_cache(
                        filesystem, dir_path, frozenset(requested_peers))
                    if (self.sync_stat_partial_cache.cache_info().hits >
                            partial_info_before.hits):
                        log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                                  'served from partial cache',
                                  filesystem, dir_path, peer_uuid or '*')
                    else:
                        log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                                  'loaded from omap',
                                  filesystem, dir_path, peer_uuid or '*')
                    metrics = metrics_for_dir_and_peers(
                        raw_metrics, dir_path, requested_peers)
                    return 0, json.dumps({'metrics': metrics}, indent=4), ''

                # Full-scan query: load complete cache on miss (key: filesystem
                # only); peer filtering is applied when serving.
                complete_info_before = self.sync_stat_complete_cache.cache_info()
                complete_metrics = self.sync_stat_complete_cache(filesystem)
                complete_hit = (self.sync_stat_complete_cache.cache_info().hits >
                                complete_info_before.hits)
                metrics = try_get_from_complete(
                    complete_metrics, mirrored_dir_path, peer_uuid, requested_peers)
                if complete_hit:
                    log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                              'served from complete cache',
                              filesystem, mirrored_dir_path or '*',
                              peer_uuid or '*')
                else:
                    log.debug('sync stat metrics for filesystem %s (dir=%s, peer=%s) '
                              'loaded from omap',
                              filesystem, mirrored_dir_path or '*',
                              peer_uuid or '*')
                return 0, json.dumps({'metrics': metrics}, indent=4), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except Exception as e:
            log.error(f'failed to get snapshot mirror metrics: {e}')
            return -errno.EINVAL, '', 'failed to get snapshot mirror metrics'

    def daemon_status(self, format='json'):
        try:
            with self.lock:
                daemons = []
                sm = self.mgr.get('service_map')
                daemon_entry = sm['services'].get('cephfs-mirror', None)
                log.debug(f'daemon_entry: {daemon_entry}')
                if daemon_entry is not None:
                    for daemon_key in daemon_entry.get('daemons', []):
                        try:
                            daemon_id = int(daemon_key)
                        except ValueError:
                            continue
                        daemon = {
                            'daemon_id'   : daemon_id,
                            'filesystems' : []
                        } # type: Dict[str, Any]
                        daemon_status = self.mgr.get_daemon_status('cephfs-mirror', daemon_key)
                        if not daemon_status:
                            log.debug(f'daemon status not yet available for cephfs-mirror daemon: {daemon_key}')
                            continue
                        status = json.loads(daemon_status['status_json'])
                        for fs_id, fs_desc in status.items():
                            fs = {'filesystem_id'   : int(fs_id),
                                'name'            : fs_desc['name'],
                                'directory_count' : fs_desc.get('directory_count', 0),
                                'peers'           : []
                            } # type: Dict[str, Any]
                            for peer_uuid, peer_desc in fs_desc['peers'].items():
                                # Get basic peer info from daemon status (FSMap data)
                                remote = peer_desc['remote'].copy()  # Don't modify original

                                # Fetch mon_host and fsid from config database
                                config_key = FSSnapshotMirror.peer_config_key(fs_desc['name'], peer_uuid)
                                try:
                                    remote_config = self.config_get(config_key)
                                    if remote_config:
                                        if 'mon_host' in remote_config:
                                            remote['mon_host'] = remote_config['mon_host']
                                        if 'fsid' in remote_config:
                                            remote['fsid'] = remote_config['fsid']
                                except Exception as e:
                                    log.warning(f'failed to fetch config for fs={fs_desc["name"]}, peer={peer_uuid}: {e}')
                                peer = {
                                    'uuid'   : peer_uuid,
                                    'remote' : remote,
                                    'stats'  : peer_desc['stats']
                                }
                                fs['peers'].append(peer)
                            daemon['filesystems'].append(fs)
                        daemons.append(daemon)
                if format == 'json-pretty':
                    return 0, json.dumps(daemons, indent=2), ''
                else:
                    return 0, json.dumps(daemons), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]

    def _validate_checkpoint_dir(self, fs_name, dir_path):
        """Validate filesystem and mirrored directory; return normalized dir path."""
        if not self.filesystem_exist(fs_name):
            raise MirrorException(-errno.ENOENT, f'filesystem {fs_name} does not exist')

        fspolicy = self.pool_policy.get(fs_name, None)
        if not fspolicy:
            raise MirrorException(-errno.EINVAL, f'filesystem {fs_name} is not mirrored')

        dir_path = norm_path(dir_path)
        if not dir_path:
            raise MirrorException(-errno.EINVAL, 'directory path is required')

        lookup_info = fspolicy.policy.lookup(dir_path)
        if not lookup_info:
            raise MirrorException(-errno.ENOENT, f'directory {dir_path} is not tracked')

        if lookup_info['purging']:
            raise MirrorException(-errno.EINVAL, f'directory {dir_path} is under removal')

        return dir_path

    def _client_snapdir(self):
        return self.mgr.get_foreign_ceph_option('client', 'client_snapdir')

    def _send_acquire_notification(self, fs_name, dir_path):
        """Send acquire notification directly to daemon for a directory."""
        try:
            with self.lock:
                fspolicy = self.pool_policy.get(fs_name, None)
                if not fspolicy:
                    log.warning(f'filesystem {fs_name} is not mirrored')
                    return

                with fspolicy.lock:
                    lookup_info = fspolicy.policy.lookup(dir_path)
                    if not lookup_info:
                        log.warning(f'directory {dir_path} not found in policy map')
                        return

                    if lookup_info.get('state') != State.ASSOCIATED:
                        log.debug(f'directory {dir_path} is not associated yet '
                                  f'(state={lookup_info.get("state")}), skipping acquire notification')
                        return

                    instance_id = lookup_info['instance_id']
                    if not instance_id:
                        log.warning(f'directory {dir_path} not mapped to any instance yet')
                        return

                    acquire_msg = fspolicy.acquire_message(dir_path, instance_id)

                    log.debug(f'sending acquire notification for {dir_path} to instance {instance_id}')
                    fspolicy.op_tracker.start_async_op()
                    fspolicy.notifier.notify(dir_path, (instance_id, acquire_msg),
                                               fspolicy.handle_checkpoint_acquire_ack)
        except Exception as e:
            log.error(f'failed to send acquire notification for {dir_path}: {e}')

    def checkpoint_add(self, fs_name, dir_path, snap_name):
        """Add a checkpoint for a snapshot via snapshot metadata on the primary filesystem."""
        try:
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            with open_filesystem(self.local_fs, fs_name) as fsh:
                info = self.checkpoint.snap_info(fsh, dir_path, snap_name)
                self.checkpoint.write_metadata(fsh, dir_path, snap_name, info)

            # Send acquire notification to trigger checkpoint state initialization
            self._send_acquire_notification(fs_name, dir_path)

            result = {
                'status': 'success',
                'message': f'checkpoint added for snapshot {snap_name}',
                'dir_root': dir_path,
                'snap_id': info['id'],
                'snap_name': snap_name,
                'checkpoint_status': 'created',
            }
            return 0, json.dumps(result), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except cephfs.Error as e:
            return -e.errno, '', f'failed to add checkpoint: {e}'
        except Exception as e:
            log.error(f'failed to add checkpoint: {e}')
            return -errno.EINVAL, '', f'failed to add checkpoint: {str(e)}'

    def checkpoint_remove(self, fs_name, dir_path, snap_name):
        """Remove a checkpoint from a snapshot via snapshot metadata on the primary filesystem."""
        try:
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            with open_filesystem(self.local_fs, fs_name) as fsh:
                info = self.checkpoint.snap_info(fsh, dir_path, snap_name)
                self.checkpoint.remove_metadata(fsh, dir_path, snap_name, info)

            result = {
                'status': 'success',
                'message': f'checkpoint removed for snapshot {snap_name}',
                'dir_root': dir_path,
                'snap_name': snap_name,
            }
            return 0, json.dumps(result), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except cephfs.Error as e:
            return -e.errno, '', f'failed to remove checkpoint: {e}'
        except Exception as e:
            log.error(f'failed to remove checkpoint: {e}')
            return -errno.EINVAL, '', f'failed to remove checkpoint: {str(e)}'

    def checkpoint_ls(self, fs_name, dir_path, format='json'):
        """List all checkpoints for a directory from snapshot metadata on the primary filesystem."""
        try:
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            checkpoints = []
            with open_filesystem(self.local_fs, fs_name) as fsh:
                for snap_name in self.checkpoint.list_directory_snapshots(fsh, dir_path):
                    try:
                        info = self.checkpoint.snap_info(fsh, dir_path, snap_name)
                    except MirrorException as me:
                        log.warning(
                            f'failed to get snapshot info for {snap_name!r} '
                            f'under {dir_path}: {me.args[1]}')
                        continue
                    md = info.get('metadata', {})
                    if is_checkpointed(md):
                        checkpoints.append(
                            checkpoint_from_snap(info['id'], snap_name, md))

            checkpoints.sort(key=lambda cp: cp['snap_id'])
            result = {'dir_root': dir_path, 'checkpoints': checkpoints}

            if format == 'json-pretty':
                return 0, json.dumps(result, indent=2), ''
            return 0, json.dumps(result), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except cephfs.Error as e:
            return -e.errno, '', f'failed to list checkpoints: {e}'
        except Exception as e:
            log.error(f'failed to list checkpoints: {e}')
            return -errno.EINVAL, '', f'failed to list checkpoints: {str(e)}'

    def checkpoint_now(self, fs_name, dir_path):
        """Create a checkpoint on the latest snapshot via snapshot metadata."""
        try:
            with self.lock:
                dir_path = self._validate_checkpoint_dir(fs_name, dir_path)

            with open_filesystem(self.local_fs, fs_name) as fsh:
                snap_name, info = self.checkpoint.get_latest_snap(fsh, dir_path)
                self.checkpoint.write_metadata(fsh, dir_path, snap_name, info)

            # Send acquire notification to trigger checkpoint state initialization
            self._send_acquire_notification(fs_name, dir_path)

            result = {
                'status': 'success',
                'message': 'checkpoint created on latest snapshot',
                'dir_root': dir_path,
                'snap_id': info['id'],
                'snap_name': snap_name,
                'checkpoint_status': 'created',
            }
            return 0, json.dumps(result), ''
        except MirrorException as me:
            return me.args[0], '', me.args[1]
        except cephfs.Error as e:
            return -e.errno, '', f'failed to create checkpoint: {e}'
        except Exception as e:
            log.error(f'failed to create checkpoint: {e}')
            return -errno.EINVAL, '', f'failed to create checkpoint: {str(e)}'
