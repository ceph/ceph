from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    cast,
)

import dataclasses
import functools
import logging
import operator

from ceph.fs.earmarking import EarmarkTopScope

from . import config_store, external, resources, rgw, utils
from .enums import (
    AuthMode,
    CaseInsensitiveCheckPolicy,
    ConfigNS,
    Intent,
    JoinSourceType,
    PersistentHandlesDurability,
    SMBClustering,
    SourceReferenceType,
    State,
    UserGroupSourceType,
)
from .fs import CephFSSubvolumeResolutionError
from .internal import (
    ClusterEntry,
    JoinAuthEntry,
    ResourceEntry,
    RGWCredentialEntry,
    ShareEntry,
    TLSCredentialEntry,
    UsersAndGroupsEntry,
    resource_entry,
    resource_key,
)
from .proto import (
    ConfigStore,
    EarmarkResolver,
    EntryKey,
    PathCaseSensitivityResolver,
    PathResolver,
    WarningRecorder,
)
from .resources import SMBResource
from .results import ErrorResult, ResourceResult, ResultGroup
from .utils import checked

log = logging.getLogger(__name__)


class Staging:
    """A virtual store used to compile pending changes before saving them in
    the destination store.
    """

    def __init__(self, store: ConfigStore, tool_exec: rgw.ToolExecer) -> None:
        self.destination_store = store
        self._tool_execer = tool_exec
        self.incoming: Dict[EntryKey, SMBResource] = {}
        self.deleted: Dict[EntryKey, SMBResource] = {}
        self._store_keycache: Set[EntryKey] = set()
        self._virt_keycache: Set[EntryKey] = set()

    def stage(self, resource: SMBResource) -> None:
        self._virt_keycache = set()
        ekey = resource_key(resource)
        if resource.intent == Intent.REMOVED:
            self.deleted[ekey] = resource
        else:
            self.deleted.pop(ekey, None)
            self.incoming[ekey] = resource

    def _virtual_keys(self) -> Collection[EntryKey]:
        if self._virt_keycache:
            return self._virt_keycache
        self._virt_keycache = set(self._store_keys()) - set(
            self.deleted
        ) | set(self.incoming)
        return self._virt_keycache

    def _store_keys(self) -> Collection[EntryKey]:
        if not self._store_keycache:
            self._store_keycache = set(self.destination_store)
        return self._store_keycache

    def __iter__(self) -> Iterator[EntryKey]:
        return iter(self._virtual_keys())

    def namespaces(self) -> Collection[str]:
        return {k[0] for k in self}

    def contents(self, ns: str) -> Collection[str]:
        return {kname for kns, kname in self if kns == ns}

    def is_new(self, resource: SMBResource) -> bool:
        ekey = resource_key(resource)
        return ekey not in self._store_keys()

    def get_cluster(self, cluster_id: str) -> resources.Cluster:
        ekey = (str(ClusterEntry.namespace), cluster_id)
        if ekey in self.incoming:
            res = self.incoming[ekey]
            assert isinstance(res, resources.Cluster)
            return res
        return ClusterEntry.from_store(
            self.destination_store, cluster_id
        ).get_cluster()

    def get_join_auth(self, auth_id: str) -> resources.JoinAuth:
        ekey = (str(JoinAuthEntry.namespace), auth_id)
        if ekey in self.incoming:
            res = self.incoming[ekey]
            assert isinstance(res, resources.JoinAuth)
            return res
        return JoinAuthEntry.from_store(
            self.destination_store, auth_id
        ).get_join_auth()

    def get_users_and_groups(self, ug_id: str) -> resources.UsersAndGroups:
        ekey = (str(UsersAndGroupsEntry.namespace), ug_id)
        if ekey in self.incoming:
            res = self.incoming[ekey]
            assert isinstance(res, resources.UsersAndGroups)
            return res
        return UsersAndGroupsEntry.from_store(
            self.destination_store, ug_id
        ).get_users_and_groups()

    def get_tls_credential(
        self, tls_credential_id: str
    ) -> resources.TLSCredential:
        ekey = (str(TLSCredentialEntry.namespace), tls_credential_id)
        # A credential removed in this batch is gone once the batch is
        # saved, even though the destination store still holds it.
        if ekey in self.deleted:
            raise KeyError(ekey)
        if ekey in self.incoming:
            res = self.incoming[ekey]
            assert isinstance(res, resources.TLSCredential)
            return res
        return TLSCredentialEntry.from_store(
            self.destination_store, tls_credential_id
        ).get_tls_credential()

    def get_rgw_credential(
        self, rgw_credential_id: str
    ) -> resources.RGWCredential:
        ekey = (str(RGWCredentialEntry.namespace), rgw_credential_id)
        if ekey in self.incoming:
            res = self.incoming[ekey]
            assert isinstance(res, resources.RGWCredential)
            return res
        return RGWCredentialEntry.from_store(
            self.destination_store, rgw_credential_id
        ).get_rgw_credential()

    def check_availability_transitions(
        self, public_store: ConfigStore
    ) -> List[ErrorResult]:
        """Validate transitions against the full batch after resource checks.
        Return an error for every resource that is rejected.
        """
        affected: Dict[str, List[SMBResource]] = {}
        for resource in self.incoming.values():
            if isinstance(resource, (resources.Cluster, resources.Share)):
                affected.setdefault(resource.cluster_id, []).append(resource)
        errors: List[ErrorResult] = []
        for cluster_id, batch in affected.items():
            errors.extend(
                self._check_cluster_availability(
                    cluster_id, batch, public_store
                )
            )
        return errors

    def _check_cluster_availability(
        self,
        cluster_id: str,
        batch: List[SMBResource],
        public_store: ConfigStore,
    ) -> List[ErrorResult]:
        previous = self._previous_orchestrated_cluster(
            cluster_id, public_store
        )
        if previous is None:
            return []
        cluster = self.get_cluster(cluster_id)
        # Database backup behavior is fixed when smbd opens its databases.
        durability = (
            cluster.persistent_handles_durability
            or PersistentHandlesDurability.FULL_OUTAGE
        )
        prev_durability = (
            previous.persistent_handles_durability
            or PersistentHandlesDurability.FULL_OUTAGE
        )
        if durability != prev_durability:
            return [
                ErrorResult(
                    cluster,
                    'persistent_handles_durability value may not be changed '
                    'after orchestration has started or when its history is unknown',
                    status={
                        'existing_values': [
                            {'persistent_handles_durability': prev_durability}
                        ]
                    },
                )
            ]
        before, after = self._persistent_handles_transition(previous, cluster)
        if before or not after:
            return []
        # Only the batch can introduce the requirement.
        enablers = [
            resource
            for resource in batch
            if (
                isinstance(resource, resources.Cluster)
                and resource.default_persistent_handles
            )
            or (
                isinstance(resource, resources.Share)
                and resource.persistent_handles_override
            )
        ]
        return [
            ErrorResult(
                resource,
                'persistent handles cannot be enabled after orchestration '
                'has started or when its history is unknown',
                status={
                    'cluster_id': cluster_id,
                    'hint': {
                        'note': 'To enable persistent handles, remove and '
                        'recreate the SMB cluster with them enabled before '
                        'first orchestration. This interrupts SMB service.',
                    },
                },
            )
            for resource in enablers or batch[:1]
        ]

    def _previous_orchestrated_cluster(
        self, cluster_id: str, public_store: ConfigStore
    ) -> Optional[resources.Cluster]:
        """Return the stored cluster if startup-sensitive checks apply."""
        ckey = (str(ClusterEntry.namespace), cluster_id)
        if ckey in self.deleted or ckey not in self._store_keys():
            return None
        if not external.cluster_orchestration_submitted(
            public_store, cluster_id
        ):
            return None
        return ClusterEntry.from_store(
            self.destination_store, cluster_id
        ).get_cluster()

    def _persistent_handles_transition(
        self, previous: resources.Cluster, cluster: resources.Cluster
    ) -> Tuple[bool, bool]:
        """Return global support requirements before and after the full batch."""
        shares = ShareEntry.get_cluster_shares(
            self.destination_store, cluster.cluster_id
        )
        before = resources.requires_persistent_handles(
            previous, shares.values()
        )
        for key in self.deleted:
            shares.pop(key, None)
        for key, resource in self.incoming.items():
            if (
                isinstance(resource, resources.Share)
                and resource.cluster_id == cluster.cluster_id
            ):
                shares[key] = resource
        after = resources.requires_persistent_handles(
            cluster, shares.values()
        )
        return before, after

    def warn_availability_transitions(
        self, public_store: ConfigStore, results: ResultGroup
    ) -> None:
        """Warn once per cluster when disabling support becomes irreversible."""
        affected: Dict[str, ResourceResult] = {}
        for result in results.resources():
            if isinstance(
                result.src,
                (resources.Cluster, resources.Share, resources.RemovedShare),
            ):
                affected.setdefault(result.src.cluster_id, result)
        for cluster_id, recorder in affected.items():
            previous = self._previous_orchestrated_cluster(
                cluster_id, public_store
            )
            if previous is None:
                continue
            before, after = self._persistent_handles_transition(
                previous, self.get_cluster(cluster_id)
            )
            if before and not after:
                recorder.record_warning(
                    f'Persistent handles disabled for cluster "{cluster_id}"; '
                    'cannot be re-enabled.'
                )

    def save(self) -> ResultGroup:
        results = ResultGroup()
        for res in self.deleted.values():
            results.append(self._save(res))
        for res in self.incoming.values():
            results.append(self._save(res))
        return results

    def _save(self, resource: SMBResource) -> ResourceResult:
        entry = resource_entry(self.destination_store, resource)
        if resource.intent == Intent.REMOVED:
            removed = entry.remove()
            state = State.REMOVED if removed else State.NOT_PRESENT
        else:
            state = entry.create_or_update(resource)
        log.debug(
            'saved resource: %r; state: %s',
            resource.convert(resources.HIDE_SECRETS),
            state,
        )
        result = ResourceResult.processed(resource, state)
        return result

    def _prune(
        self,
        cids: Collection[str],
        ecls: Type[ResourceEntry],
        rcls: Type[SMBResource],
    ) -> None:
        for _id in ecls.ids(self):
            assert isinstance(_id, str)
            rentry = ecls.from_store_by_key(self.destination_store, _id)
            resource = rentry.get_resource_type(rcls)
            _linked_to_cluster = getattr(resource, 'linked_to_cluster', None)
            if not _linked_to_cluster:
                continue
            if _linked_to_cluster not in cids:
                rentry.remove()

    def prune_linked_entries(self) -> None:
        cids = set(ClusterEntry.ids(self))
        self._prune(cids, JoinAuthEntry, resources.JoinAuth)
        self._prune(cids, UsersAndGroupsEntry, resources.UsersAndGroups)
        self._prune(cids, TLSCredentialEntry, resources.TLSCredential)
        self._prune(cids, RGWCredentialEntry, resources.RGWCredential)


def auth_refs(cluster: resources.Cluster) -> Collection[str]:
    """Return all IDs for join_auth resources referenced by the supplied
    cluster.
    """
    if cluster.auth_mode != AuthMode.ACTIVE_DIRECTORY:
        return set()
    return {
        j.ref
        for j in checked(cluster.domain_settings).join_sources
        if j.source_type == JoinSourceType.RESOURCE and j.ref
    }


def ug_refs(cluster: resources.Cluster) -> Collection[str]:
    """Return all IDs for users_and_groups resources referenced by the supplied
    cluster.
    """
    if (
        cluster.auth_mode != AuthMode.USER
        or cluster.user_group_settings is None
    ):
        return set()
    return {
        ug.ref
        for ug in cluster.user_group_settings
        if ug.source_type == UserGroupSourceType.RESOURCE and ug.ref
    }


def _get_or_create_rgw_credential(
    staging: Staging,
    share: resources.Share,
    user_id: str,
    access_key: str,
    secret_key: str,
) -> str:
    """Get or create RGW credential with in-place key updates.

    Uses hash-based credential IDs (cluster_id, user_id) to enable credential
    reuse and seamless key rotation. Credentials are mutable: if user_id matches
    but keys differ, the credential is updated in-place.

    Credentials are isolated per cluster to prevent cross-cluster reuse.

    Args:
        staging: Staging store for credential lookup/creation
        share: Share resource being configured
        user_id: RGW user ID
        access_key: RGW access key ID
        secret_key: RGW secret access key

    Returns:
        Credential ID (hash-based or random on collision) to link to the share
    """
    # Step 1: Compute hash-based credential ID (cluster + user only)
    # No access_key in hash - enables in-place updates on key rotation
    candidate_credential_id = utils.compute_credential_hash(
        share.cluster_id, user_id
    )

    # Step 2: Try to load existing credential by hash ID
    existing_cred = None
    try:
        existing_cred = staging.get_rgw_credential(candidate_credential_id)
    except KeyError:
        # Credential doesn't exist - will create it
        log.debug(
            'Creating new credential %s for user %s',
            candidate_credential_id,
            user_id,
        )

    # Step 3: If credential exists, validate user_id match and update keys if needed
    if existing_cred is not None:
        # Cluster isolation is guaranteed by hash (different clusters produce
        # different hashes), so cluster linkage check is not needed here.

        # Check if user_id matches (should always be true for hash match)
        if existing_cred.user_id != user_id:
            # Hash collision detected - fall back to random ID
            log.warning(
                'Hash collision on %s for user %s: credential is for different user. '
                'Creating new credential with random ID.',
                candidate_credential_id,
                user_id,
            )
            credential_id = utils.rand_name(share.cluster_id)
            new_cred = resources.RGWCredential(
                rgw_credential_id=credential_id,
                user_id=user_id,
                access_key_id=access_key,
                secret_access_key=secret_key,
                linked_to_cluster=share.cluster_id,
            )
            staging.stage(new_cred)
            return credential_id

        # Check if keys need updating
        if (
            existing_cred.access_key_id != access_key
            or existing_cred.secret_access_key != secret_key
        ):
            # Keys changed - update credential in-place
            log.info(
                'Updating credentials for user %s in credential %s '
                '(key rotation detected)',
                user_id,
                candidate_credential_id,
            )
            # Update credential with new keys
            updated_cred = resources.RGWCredential(
                rgw_credential_id=candidate_credential_id,
                user_id=user_id,
                access_key_id=access_key,
                secret_access_key=secret_key,
                linked_to_cluster=existing_cred.linked_to_cluster,
            )
            staging.stage(updated_cred)
        else:
            # Keys match - reuse credential as-is
            log.debug(
                'Reusing existing credential %s for user %s',
                candidate_credential_id,
                user_id,
            )

        return candidate_credential_id

    # Step 4: Credential doesn't exist - create it
    new_cred = resources.RGWCredential(
        rgw_credential_id=candidate_credential_id,
        user_id=user_id,
        access_key_id=access_key,
        secret_access_key=secret_key,
        linked_to_cluster=share.cluster_id,
    )
    staging.stage(new_cred)

    return candidate_credential_id


@dataclasses.dataclass
class CrossCheckToolbox:
    """Batch interface for common utility types needed by cross_check_resource
    implementations. Allows for extensibility across layers.
    """

    path_resolver: PathResolver
    earmark_resolver: EarmarkResolver
    recorder: WarningRecorder


@functools.singledispatch
def cross_check_resource(
    resource: SMBResource, staging: Staging, *, toolbox: CrossCheckToolbox
) -> None:
    """Check a given resource for consistency across the set of other resources
    in the virtual transaction represented by the staging store and
    resolver-helpers.

    The cross-check is only for things outside the scope of a single resource.
    """
    raise TypeError(f'not a valid smb resource: {type(resource)}')


@cross_check_resource.register
def _check_removed_cluster_resource(
    cluster: resources.RemovedCluster, staging: Staging, **_: Any
) -> None:
    assert cluster.intent == Intent.REMOVED
    share_ids = ShareEntry.ids(staging)
    clusters_used = {cid for cid, _ in share_ids}
    if cluster.cluster_id in clusters_used:
        raise ErrorResult(
            cluster,
            msg="cluster in use by shares",
            status={
                'shares': [
                    shid
                    for cid, shid in share_ids
                    if cid == cluster.cluster_id
                ]
            },
        )


@cross_check_resource.register
def _check_cluster_resource(
    cluster: resources.Cluster, staging: Staging, **_: Any
) -> None:
    assert cluster.intent == Intent.PRESENT
    cluster.validate()
    if not staging.is_new(cluster):
        _check_cluster_modifications(cluster, staging)
    for auth_ref in auth_refs(cluster):
        auth = staging.get_join_auth(auth_ref)
        if (
            auth.linked_to_cluster
            and auth.linked_to_cluster != cluster.cluster_id
        ):
            raise ErrorResult(
                cluster,
                msg="join auth linked to different cluster",
                status={
                    'other_cluster_id': auth.linked_to_cluster,
                },
            )
    for ug_ref in ug_refs(cluster):
        ug = staging.get_users_and_groups(ug_ref)
        if (
            ug.linked_to_cluster
            and ug.linked_to_cluster != cluster.cluster_id
        ):
            raise ErrorResult(
                cluster,
                msg="users and groups linked to different cluster",
                status={
                    'other_cluster_id': ug.linked_to_cluster,
                },
            )
    # The TLS credentials are only read when the cluster's configuration is
    # synced, after the resources are saved. Catch a bad reference here, so
    # that it is reported as an error result instead of a traceback.
    for tls_ref in sorted(tls_refs(cluster)):
        try:
            tls_cred = staging.get_tls_credential(tls_ref)
        except KeyError as err:
            raise ErrorResult(
                cluster,
                msg=f"TLS credential '{tls_ref}' not found",
                status={'unknown_id': tls_ref},
            ) from err
        if (
            tls_cred.linked_to_cluster
            and tls_cred.linked_to_cluster != cluster.cluster_id
        ):
            raise ErrorResult(
                cluster,
                msg=f"TLS credential '{tls_ref}' linked to different cluster",
                status={
                    'other_cluster_id': tls_cred.linked_to_cluster,
                },
            )
    _check_cluster_keybridge(cluster)


def _check_cluster_modifications(
    cluster: resources.Cluster, staging: Staging
) -> None:
    """cluster has some fields we do not permit changing after the cluster has
    been created.
    """
    prev = ClusterEntry.from_store(
        staging.destination_store, cluster.cluster_id
    ).get_cluster()
    if cluster.auth_mode != prev.auth_mode:
        raise ErrorResult(
            cluster,
            'auth_mode value may not be changed',
            status={'existing_auth_mode': prev.auth_mode},
        )
    if cluster.auth_mode == AuthMode.ACTIVE_DIRECTORY:
        assert prev.domain_settings
        if not cluster.domain_settings:
            # should not occur
            raise ErrorResult(cluster, "domain settings missing from cluster")
        if cluster.domain_settings.realm != prev.domain_settings.realm:
            raise ErrorResult(
                cluster,
                'domain/realm value may not be changed',
                status={'existing_domain_realm': prev.domain_settings.realm},
            )
    if cluster.is_clustered() != prev.is_clustered():
        prev_clustering = prev.is_clustered()
        cterms = {True: 'enabled', False: 'disabled'}
        msg = (
            f'a cluster resource with clustering {cterms[prev_clustering]}'
            f' may not be changed to clustering {cterms[not prev_clustering]}'
        )
        opt_terms = {
            True: SMBClustering.ALWAYS.value,
            False: SMBClustering.NEVER.value,
        }
        hint = {
            'note': (
                'Set "clustering" to an explicit value that matches the'
                ' current clustering behavior'
            ),
            'value': opt_terms[prev_clustering],
        }
        raise ErrorResult(cluster, msg, status={'hint': hint})
    acl_support = prev_acl_support = None
    if cluster.share_defaults and cluster.share_defaults.acl_support:
        acl_support = cluster.share_defaults.acl_support
    if prev.share_defaults and prev.share_defaults.acl_support:
        prev_acl_support = prev.share_defaults.acl_support
    if acl_support != prev_acl_support:
        # Toggling acl support can really mess up perms on your system. Block
        # changing this setting. If you know what you are doing you can point
        # two shares at the same place instead.
        existing_values = [{'acl_support': prev_acl_support}]
        raise ErrorResult(
            cluster,
            (
                'the cluster\'s share_defaults'
                ' acl_support value may not be changed'
            ),
            status={'existing_values': existing_values},
        )


def _check_cluster_keybridge(cluster: resources.Cluster) -> None:
    if cluster.keybridge is None:
        return
    cluster.keybridge.validate()
    names: Set[str] = set()
    for kb_scope in checked(cluster.keybridge.scopes):
        kbsi = kb_scope.scope_identity()
        if str(kbsi) in names:
            raise ErrorResult(
                cluster,
                f"scope name {kb_scope.name} already in use",
            )
        names.add(str(kbsi))


@cross_check_resource.register
def _check_removed_share_resource(
    share: resources.RemovedShare, staging: Staging, **_: Any
) -> None:
    assert share.intent == Intent.REMOVED


@cross_check_resource.register
def _check_share_resource(
    share: resources.Share,
    staging: Staging,
    toolbox: CrossCheckToolbox,
) -> None:
    """Check that the share resource can be updated."""
    assert share.intent == Intent.PRESENT
    assert isinstance(share, resources.Share)
    share.validate()
    if share.cluster_id not in ClusterEntry.ids(staging):
        raise ErrorResult(
            share,
            msg="no matching cluster id",
            status={"cluster_id": share.cluster_id},
        )

    if not staging.is_new(share):
        _check_share_modifications(share, staging)
    # Handle RGW shares
    if share.rgw is not None:
        _check_share_rgw(share, staging, toolbox)
        return
    # Handle CephFS shares
    if share.cephfs is not None:
        _check_share_cephfs(share, staging, toolbox)
        return
    raise ValueError(f"invalid share: missing rgw and cephfs config: {share}")


def warn_availability(
    resource: SMBResource,
    staging: Staging,
    recorder: WarningRecorder,
) -> None:
    """Warn about enabled handles once the whole batch passes checks."""
    if isinstance(resource, resources.Cluster):
        if not resource.default_persistent_handles:
            return
        message = (
            'Persistent handles are enabled by default for CephFS shares in '
            f'cluster "{resource.cluster_id}"; shares can opt out with '
            'availability.persistent_handles: false.'
        )
    elif isinstance(resource, resources.Share):
        cluster = staging.get_cluster(resource.cluster_id)
        if not resource.persistent_handles_enabled(cluster):
            return
        name = f'{resource.cluster_id}.{resource.share_id}'
        if resource.persistent_handles_override:
            message = (
                f'Persistent handles are enabled for CephFS share "{name}".'
            )
        else:
            message = (
                f'CephFS share "{name}" inherits persistent handles from '
                f'cluster "{cluster.cluster_id}".'
            )
    else:
        return  # not a cluster or share
    recorder.record_warning(
        f'{message} Persistent-handle state management can significantly '
        'impact performance.'
    )


def _check_share_rgw(
    share: resources.Share, staging: Staging, toolbox: CrossCheckToolbox
) -> None:
    assert share.rgw  # appease mypy
    if not share.readonly:
        toolbox.recorder.record_warning(
            'SMB shares on RGW have significant limitations when used for'
            ' writing. Consider using read-only shares with the RGW backend.'
            ' Consult the Ceph documentation for the limitations writing to'
            ' RGW backed shares.'
        )
    # Check if cluster uses external Ceph cluster
    cluster = staging.get_cluster(share.cluster_id)
    is_external_cluster = bool(
        cluster.external_ceph_cluster is not None
        and cluster.external_ceph_cluster.ref
    )

    # Variable to store the valid user_id for bucket validation
    valid_user_id = ''

    # If credential_ref is not provided, auto-create credential
    if not share.rgw.credential_ref:
        # For external clusters, require explicit credential_ref
        if is_external_cluster:
            raise ErrorResult(
                share,
                msg=(
                    "RGW shares with external clusters require explicit 'credential_ref'. "
                    "Create an RGWCredential resource and reference it in the share."
                ),
            )

        # Fetch credentials from RGW (LOCAL cluster only)
        try:
            (
                fetched_user_id,
                access_key,
                secret_key,
            ) = rgw.fetch_rgw_credentials(
                staging._tool_execer,
                share.rgw.bucket,
                share.rgw.user_id or '',
            )
            # Store the fetched user_id for bucket validation
            valid_user_id = fetched_user_id
        except ValueError as e:
            raise ErrorResult(
                share,
                msg=f"Failed to fetch RGW credentials: {str(e)}",
            )

        credential_id = _get_or_create_rgw_credential(
            staging,
            share,
            fetched_user_id,
            access_key,
            secret_key,
        )

        # Update share to use credential_ref
        share.rgw = resources.RGWStorage(
            bucket=share.rgw.bucket,
            credential_ref=credential_id,
        )
    else:
        # Validate existing credential_ref
        try:
            cred = staging.get_rgw_credential(share.rgw.credential_ref)
            # Get user_id from the credential for bucket validation
            valid_user_id = cred.user_id
        except KeyError:
            raise ErrorResult(
                share,
                msg=f"RGW credential '{share.rgw.credential_ref}' not found",
                status={"credential_ref": share.rgw.credential_ref},
            )

        if (
            cred.linked_to_cluster
            and cred.linked_to_cluster != share.cluster_id
        ):
            raise ErrorResult(
                share,
                msg='RGW credential is linked to a different cluster',
                status={
                    'credential_ref': share.rgw.credential_ref,
                    'other_cluster_id': cred.linked_to_cluster,
                },
            )

        # Always validate credentials against RGW when a share is staged,
        # even if the credential resource itself is not being updated in this
        # transaction. This ensures a stale or invalid pre-existing credential
        # cannot be used to create a new share.
        if not is_external_cluster:
            try:
                rgw.validate_rgw_credentials(
                    staging._tool_execer,
                    cred.user_id,
                    cred.access_key_id,
                    cred.secret_access_key,
                )
            except ValueError as e:
                raise ErrorResult(
                    share,
                    msg=f"RGW credentials in '{share.rgw.credential_ref}' are not usable: {e}",
                    status={
                        "credential_ref": share.rgw.credential_ref,
                    },
                )

    # Validate bucket exists (skip for external clusters)
    if not is_external_cluster:
        try:
            rgw.validate_rgw_bucket(
                staging._tool_execer,
                share.rgw.bucket,
                valid_user_id,
            )
        except ValueError as e:
            raise ErrorResult(
                share,
                msg=f"RGW bucket '{share.rgw.bucket}' is not usable: {e}",
            )
    # For external clusters, skip bucket validation
    # User must ensure bucket exists on external cluster

    name_used_by = _share_name_in_use(staging, share)
    if name_used_by:
        raise ErrorResult(
            share,
            msg="share name already in use",
            status={"conflicting_share_id": name_used_by},
        )


def _subvolume_error(
    share: resources.Share, err: CephFSSubvolumeResolutionError
) -> ErrorResult:
    return ErrorResult(
        share, msg=f"unable to resolve subvolume: {err.reason}"
    )


def _is_unchanged_share(share: resources.Share, staging: Staging) -> bool:
    """Return true if the share already exists and is identical to the
    version being checked.
    """
    if staging.is_new(share):
        return False
    prev = ShareEntry.from_store(
        staging.destination_store, share.cluster_id, share.share_id
    ).get_share()
    return prev.to_simplified() == share.to_simplified()


def _check_share_cephfs(
    share: resources.Share,
    staging: Staging,
    toolbox: CrossCheckToolbox,
) -> None:
    assert share.cephfs is not None
    path_resolver = toolbox.path_resolver
    earmark_resolver = toolbox.earmark_resolver
    try:
        volpath = path_resolver.resolve_exists(
            share.cephfs.volume,
            share.cephfs.subvolumegroup,
            share.cephfs.subvolume,
            share.cephfs.path,
        )
    except (FileNotFoundError, NotADirectoryError):
        raise ErrorResult(
            share, msg="path is not a valid directory in volume"
        )
    except CephFSSubvolumeResolutionError as err:
        if err.is_missing and _is_unchanged_share(share, staging):
            # Re-applying an existing share that is not being modified (for
            # example a full spec containing a share whose subvolume was
            # removed) must not fail. The share is reported as stale when
            # the cluster is synced.
            log.debug('unchanged share %r has a missing subvolume', share)
            return
        raise _subvolume_error(share, err)
    try:
        _check_case_sensitivity_settings(share, toolbox)
    except CephFSSubvolumeResolutionError as err:
        # the subvolume can vanish between the checks
        raise _subvolume_error(share, err)
    if earmark_resolver:
        earmark = earmark_resolver.get_earmark(
            volpath,
            share.cephfs.volume,
        )
        if not earmark:
            smb_earmark = (
                f"{EarmarkTopScope.SMB.value}.cluster.{share.cluster_id}"
            )
            earmark_resolver.set_earmark(
                volpath,
                share.cephfs.volume,
                smb_earmark,
            )
        else:
            parsed_earmark = _parse_earmark(earmark)

            # Check if the top-level scope is not SMB
            if not earmark_resolver.check_earmark(
                earmark, EarmarkTopScope.SMB
            ):
                raise ErrorResult(
                    share,
                    msg=f"earmark has already been set by {parsed_earmark['scope']}",
                )

            # Check if the earmark is set by a different cluster
            if (
                parsed_earmark['cluster_id']
                and parsed_earmark['cluster_id'] != share.cluster_id
            ):
                raise ErrorResult(
                    share,
                    msg="earmark has already been set by smb cluster "
                    f"{parsed_earmark['cluster_id']}",
                )

    name_used_by = _share_name_in_use(staging, share)
    if name_used_by:
        raise ErrorResult(
            share,
            msg="share name already in use",
            status={"conflicting_share_id": name_used_by},
        )
    _check_fscrypt_scopes(share, staging)


def _share_name_in_use(
    staging: Staging, share: resources.Share
) -> Optional[str]:
    """Returns the share_id value if the share's name is already in
    use by a different share in the cluster. Returns None if no other
    shares are using the name.
    """
    share_ids = (share.cluster_id, share.share_id)
    share_ns = str(ConfigNS.SHARES)
    # look for any duplicate names in the staging area.
    # these items are already in memory
    for ekey, res in staging.incoming.items():
        if ekey[0] != share_ns:
            continue  # not a share
        assert isinstance(res, resources.Share)
        if (res.cluster_id, res.share_id) == share_ids:
            continue  # this share
        if (res.cluster_id, res.name) == (share.cluster_id, share.name):
            return res.share_id
    # look for any duplicate names in the underyling store
    found = config_store.find_in_store(
        staging.destination_store,
        share_ns,
        {'cluster_id': share.cluster_id, 'name': share.name},
    )
    # remove any shares that are deleted in staging
    found_curr = [
        entry for entry in found if entry.full_key not in staging.deleted
    ]
    # remove self-share from list
    id_pair = operator.itemgetter('cluster_id', 'share_id')
    found_curr = [
        entry for entry in found_curr if id_pair(entry.get()) != share_ids
    ]
    if not found_curr:
        return None
    if len(found_curr) != 1:
        # this should not normally happen
        log.warning(
            'multiple shares with one name in cluster: %s',
            ' '.join(s.get()['share_id'] for s in found_curr),
        )
    return found_curr[0].get()['share_id']


def _check_fscrypt_scopes(share: resources.Share, staging: Staging) -> None:
    """Validate that the share refers to a valid keybridge scope defined
    on the cluster the share belongs to.
    """
    if not share.checked_cephfs.fscrypt_key:
        return
    kbsi = share.checked_cephfs.fscrypt_key.scope_identity()
    cluster = staging.get_cluster(share.cluster_id)
    known = _keybridge_ids(cluster)
    if str(kbsi) not in known:
        raise ErrorResult(
            share,
            msg="scope name not known",
            status={
                'invalid_scope': str(kbsi),
                'known_scopes': list(known),
                'cluster_id': share.cluster_id,
            },
        )


def _check_case_sensitivity_settings(
    share: resources.Share, toolbox: CrossCheckToolbox
) -> None:
    assert share.cephfs
    policy = share.cephfs.case_insensitive or CaseInsensitiveCheckPolicy.WARN
    if policy is CaseInsensitiveCheckPolicy.IGNORE:
        log.debug('check case sensitivity: %r policy is ignore', share)
        return
    checked = found = False
    sensitive = True  # cephfs is case sensitive by default
    if not hasattr(toolbox.path_resolver, 'resolve_case_sensitivity'):
        log.warning('Path resolver lacks resolve_case_sensitivity method')
    else:
        checked = True
        cspr = cast(PathCaseSensitivityResolver, toolbox.path_resolver)
        found, sensitive = cspr.resolve_case_sensitivity(
            share.cephfs.volume,
            share.cephfs.subvolumegroup,
            share.cephfs.subvolume,
            share.cephfs.path,
        )
    log.debug(
        'subvolume%s %s:%s:%s:%s %s case sensitive',
        '' if checked else '[UNCHECKED]',
        share.cephfs.volume,
        share.cephfs.subvolumegroup,
        share.cephfs.subvolume,
        share.cephfs.path,
        'is' if sensitive else 'is not',
    )
    if not sensitive:
        return

    desc = {
        (False, False): 'cannot be checked for case sensitivity',
        # (False, True) impossible state - will raise a KeyError
        (True, False): 'is case sensitive',
        (True, True): 'is configured to be case sensitive',
    }[checked, found]
    prefix = f'CephFS subvolume {desc}'
    if policy is CaseInsensitiveCheckPolicy.WARN:
        log.debug('warning share %r: wrong subvol case setting', share)
        toolbox.recorder.record_warning(
            f'{prefix}; case insensitive mode is recommended'
        )
        return
    log.debug('rejecting share %r: invalid subvol case setting', share)
    raise ErrorResult(
        share,
        msg=f'CephFS subvolume {desc}; case insensitive mode is required',
    )


def _check_share_modifications(
    share: resources.Share, staging: Staging
) -> None:
    """share has some fields we do not permit changing after it has
    been created.
    """
    prev = ShareEntry.from_store(
        staging.destination_store, share.cluster_id, share.share_id
    ).get_share()
    acl_support = prev_acl_support = None
    if share.acl_support:
        acl_support = share.acl_support
    if prev.acl_support:
        prev_acl_support = prev.acl_support
    if acl_support != prev_acl_support:
        # Toggling acl support can really mess up perms on your system. Block
        # changing this setting. If you know what you are doing you can point
        # two shares at the same place instead.
        existing_values = [{'acl_support': prev_acl_support}]
        raise ErrorResult(
            share,
            'the share\'s acl_support value may not be changed',
            status={'existing_values': existing_values},
        )


def _check_linked_cluster_exists(
    resource: SMBResource,
    staging: Staging,
    linked_to_cluster: Optional[str],
) -> None:
    """Raise an ErrorResult if a resource is linked to a cluster id that
    does not exist (in the staged view of the store).
    """
    if not linked_to_cluster:
        return
    if linked_to_cluster not in ClusterEntry.ids(staging):
        raise ErrorResult(
            resource,
            msg='linked_to_cluster id not valid',
            status={
                'unknown_id': linked_to_cluster,
            },
        )


def _check_not_in_use_by_clusters(
    resource: SMBResource,
    staging: Staging,
    resource_id: str,
    ref_fn: Callable[[resources.Cluster], Collection[str]],
    msg: str,
) -> None:
    """Raise an ErrorResult if any (staged) cluster references resource_id
    via the references returned by ref_fn.
    """
    clusters = [
        cluster_id
        for cluster_id in ClusterEntry.ids(staging)
        if resource_id in ref_fn(staging.get_cluster(cluster_id))
    ]
    log.debug('clusters referencing %r: %r', resource_id, clusters)
    if clusters:
        raise ErrorResult(
            resource,
            msg=msg,
            status={
                'clusters': clusters,
            },
        )


@cross_check_resource.register
def _check_join_auth_resource(
    join_auth: resources.JoinAuth, staging: Staging, **_: Any
) -> None:
    """Check that the JoinAuth resource can be updated."""
    if join_auth.intent == Intent.PRESENT:
        _check_linked_cluster_exists(
            join_auth, staging, join_auth.linked_to_cluster
        )
        return
    _check_not_in_use_by_clusters(
        join_auth,
        staging,
        join_auth.auth_id,
        auth_refs,
        'join auth resource in use by clusters',
    )


@cross_check_resource.register
def _check_users_and_groups_resource(
    users_and_groups: resources.UsersAndGroups, staging: Staging, **_: Any
) -> None:
    """Check that the UsersAndGroups resource can be updated."""
    if users_and_groups.intent == Intent.PRESENT:
        _check_linked_cluster_exists(
            users_and_groups, staging, users_and_groups.linked_to_cluster
        )
        return
    _check_not_in_use_by_clusters(
        users_and_groups,
        staging,
        users_and_groups.users_groups_id,
        ug_refs,
        'users and groups resource in use by clusters',
    )


@cross_check_resource.register
def _check_tls_credential_resource(
    resource: resources.TLSCredential, staging: Staging, **_kw: Any
) -> None:
    """Check that the tls credential resource can be updated."""
    if resource.intent == Intent.PRESENT:
        _check_linked_cluster_exists(
            resource, staging, resource.linked_to_cluster
        )
        return
    _check_not_in_use_by_clusters(
        resource,
        staging,
        resource.tls_credential_id,
        tls_refs,
        'tls credential resource in use by clusters',
    )


@cross_check_resource.register
def _check_rgw_credential_resource(
    resource: resources.RGWCredential, staging: Staging, **_kw: Any
) -> None:
    """Check that the RGW credential resource can be updated."""
    if resource.intent == Intent.PRESENT:
        return _check_rgw_credential_present(resource, staging)
    return _check_rgw_credential_removed(resource, staging)


def _check_rgw_credential_removed(
    rgw_cred: resources.RGWCredential, staging: Staging
) -> None:
    refs_in_use: Dict[str, List[str]] = {}
    for cid, sid in ShareEntry.ids(staging):
        try:
            share = ShareEntry.from_store(
                staging.destination_store, cid, sid
            ).get_share()
        except KeyError:
            continue
        if (
            share.rgw
            and share.rgw.credential_ref == rgw_cred.rgw_credential_id
        ):
            refs_in_use.setdefault(rgw_cred.rgw_credential_id, []).append(
                f'{cid}.{sid}'
            )
    if rgw_cred.rgw_credential_id in refs_in_use:
        raise ErrorResult(
            rgw_cred,
            msg='RGW credential resource in use by shares',
            status={
                'shares': refs_in_use[rgw_cred.rgw_credential_id],
            },
        )


def _is_external_cluster(cluster_id: str, staging: Staging) -> bool:
    """Return True if the cluster uses an external Ceph cluster."""
    cluster = staging.get_cluster(cluster_id)
    return bool(
        cluster.external_ceph_cluster is not None
        and cluster.external_ceph_cluster.ref
    )


def _local_shares_using_rgw_credential(
    rgw_cred: resources.RGWCredential, staging: Staging
) -> List[resources.Share]:
    """Return the shares on local (non-external) clusters that reference
    the given RGW credential, preferring staged versions of the shares.
    """
    found: List[resources.Share] = []
    for cid, sid in ShareEntry.ids(staging):
        ekey = (str(ShareEntry.namespace), f'{cid}.{sid}')
        incoming = staging.incoming.get(ekey)
        if incoming is not None:
            if (
                not isinstance(incoming, resources.Share)
                or incoming.intent != Intent.PRESENT
            ):
                continue
            share = incoming
        else:
            try:
                share = ShareEntry.from_store(
                    staging.destination_store, cid, sid
                ).get_share()
            except KeyError:
                continue
        if (
            share.rgw
            and share.rgw.credential_ref == rgw_cred.rgw_credential_id
            and not _is_external_cluster(share.cluster_id, staging)
        ):
            found.append(share)
    return found


def _rgw_credential_user_changed(
    rgw_cred: resources.RGWCredential, staging: Staging
) -> bool:
    """Return True if a stored credential with this id names a different user.

    A new credential, or one whose keys are being rotated for the same user,
    returns False.
    """
    try:
        stored = RGWCredentialEntry.from_store(
            staging.destination_store, rgw_cred.rgw_credential_id
        ).get_rgw_credential()
    except KeyError:
        return False
    return stored.user_id != rgw_cred.user_id


def _check_rgw_credential_present(
    rgw_cred: resources.RGWCredential, staging: Staging
) -> None:
    if rgw_cred.linked_to_cluster:
        _check_linked_cluster_exists(
            rgw_cred, staging, rgw_cred.linked_to_cluster
        )
        # Credentials linked to an external cluster must not be validated
        # against the local RGW, as radosgw-admin has no visibility into the
        # remote cluster.
        if _is_external_cluster(rgw_cred.linked_to_cluster, staging):
            return

    # Without linked_to_cluster, only validate if a share on a local
    # (non-external) cluster references this credential.
    shares: Optional[List[resources.Share]] = None
    if not rgw_cred.linked_to_cluster:
        shares = _local_shares_using_rgw_credential(rgw_cred, staging)
        if not shares:
            return

    try:
        rgw.validate_rgw_credentials(
            staging._tool_execer,
            rgw_cred.user_id,
            rgw_cred.access_key_id,
            rgw_cred.secret_access_key,
        )
    except ValueError as e:
        raise ErrorResult(
            rgw_cred,
            msg=f"RGW credentials in '{rgw_cred.rgw_credential_id}' are not usable: {e}",
        )

    # If the credential now names a different user than the one stored, check
    # that the new user owns the bucket of each share using it. Rotating keys
    # for the same user must not depend on the current state of the buckets.
    if not _rgw_credential_user_changed(rgw_cred, staging):
        return
    if shares is None:
        shares = _local_shares_using_rgw_credential(rgw_cred, staging)
    for share in shares:
        assert share.rgw  # appease mypy
        try:
            rgw.validate_rgw_bucket(
                staging._tool_execer, share.rgw.bucket, rgw_cred.user_id
            )
        except ValueError as e:
            raise ErrorResult(
                rgw_cred,
                msg=(
                    f"RGW credential '{rgw_cred.rgw_credential_id}' cannot be "
                    f"used by share '{share.cluster_id}.{share.share_id}': "
                    f"bucket '{share.rgw.bucket}' is not usable: {e}"
                ),
            )


@cross_check_resource.register
def _check_external_ceph_cluster_resource(
    ext_cluster: resources.ExternalCephCluster, staging: Staging, **_: Any
) -> None:
    """Check that the external ceph cluster resource is valid."""
    if ext_cluster.intent == Intent.PRESENT:
        return
    _check_not_in_use_by_clusters(
        ext_cluster,
        staging,
        ext_cluster.external_ceph_cluster_id,
        ext_cluster_refs,
        'external ceph cluster resource in use by clusters',
    )


def _tls_ref(src: Optional[resources.TLSSource]) -> str:
    if src and src.source_type == UserGroupSourceType.RESOURCE and src.ref:
        return src.ref
    return ''


def _keybridge_tls_refs(cluster: resources.Cluster) -> Set[str]:
    if not cluster.keybridge or not cluster.keybridge.scopes:
        return set()
    maybe_refs: Set[Optional[str]] = set()
    for scope in cluster.keybridge.scopes:
        maybe_refs.update(
            _tls_ref(s)
            for s in (
                scope.kmip_cert,
                scope.kmip_key,
                scope.kmip_ca_cert,
            )
        )
    return {ref for ref in maybe_refs if ref}


def _remotectl_tls_refs(cluster: resources.Cluster) -> Set[str]:
    if not cluster.remote_control:
        return set()
    refs = (
        _tls_ref(s)
        for s in (
            cluster.remote_control.cert,
            cluster.remote_control.key,
            cluster.remote_control.ca_cert,
        )
    )
    return {ref for ref in refs if ref}


def ext_cluster_refs(cluster: resources.Cluster) -> Collection[str]:
    if (
        cluster.external_ceph_cluster
        and cluster.external_ceph_cluster.source_type
        == SourceReferenceType.RESOURCE
        and cluster.external_ceph_cluster.ref
    ):
        return [cluster.external_ceph_cluster.ref]
    return []


def tls_refs(cluster: resources.Cluster) -> Collection[str]:
    return _remotectl_tls_refs(cluster) | _keybridge_tls_refs(cluster)


def rgw_credential_refs(
    shares: List[resources.Share],
) -> Collection[str]:
    """Return all credential_ref IDs used by RGW-backed shares."""
    return {
        share.rgw.credential_ref
        for share in shares
        if share.rgw is not None and share.rgw.credential_ref
    }


def _keybridge_ids(
    cluster: resources.Cluster,
) -> Dict[str, resources.KeyBridgeScopeIdentity]:
    if not cluster.keybridge or not cluster.keybridge.scopes:
        return {}
    kbsids = (s.scope_identity() for s in cluster.keybridge.scopes)
    return {str(kbsi): kbsi for kbsi in kbsids}


def _parse_earmark(earmark: str) -> dict:
    parts = earmark.split('.')

    # If it only has one part (e.g., 'smb'), return None for cluster_id
    if len(parts) == 1:
        return {'scope': parts[0], 'cluster_id': None}

    return {
        'scope': parts[0],
        'cluster_id': parts[2] if len(parts) > 2 else None,
    }
