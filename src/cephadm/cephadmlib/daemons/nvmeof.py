import logging
import os

from typing import Dict, List, Optional, Tuple, Union
from pathlib import Path

from ..container_daemon_form import ContainerDaemonForm, daemon_to_container
from ..container_types import CephContainer
from ..context_getters import fetch_configs, get_config_and_keyring
from ..daemon_form import register as register_daemon_form
from ..daemon_identity import DaemonIdentity
from ceph.cephadm.images import DefaultImages
from ..context import CephadmContext
from ..data_utils import dict_get, is_fsid
from ..deployment_utils import to_deployment_container
from ..exceptions import Error
from ..file_utils import makedirs, populate_files, write_new
from ..call_wrappers import call
from ..tls_policy import normalize_tls_policy, openssl_wrapper_script
from ceph.cephadm.constants import (
    NVMEOF_ENCRYPTION_KEY_CONTAINER_PATH,
    NVMEOF_ENCRYPTION_KEY_PATH_FILE,
)


logger = logging.getLogger()


@register_daemon_form
class CephNvmeof(ContainerDaemonForm):
    """Defines a Ceph-Nvmeof container"""

    daemon_type = 'nvmeof'
    required_files = ['ceph-nvmeof.conf']
    default_image = DefaultImages.NVMEOF.image_ref
    entrypoint_script_name = 'nvmeof-entrypoint.sh'
    tls_entrypoint = '/usr/local/scripts/nvmeof-entrypoint.sh'

    @classmethod
    def for_daemon_type(cls, daemon_type: str) -> bool:
        return cls.daemon_type == daemon_type

    def __init__(
        self,
        ctx: CephadmContext,
        fsid: str,
        daemon_id: Union[int, str],
        config_json: Dict,
        image: str = DefaultImages.NVMEOF.image_ref,
    ) -> None:
        self.ctx = ctx
        self.fsid = fsid
        self.daemon_id = daemon_id
        self.image = image

        # config-json options
        self.files = dict_get(config_json, 'files', {})
        self.tls_policy = normalize_tls_policy(
            dict_get(config_json, 'tls_policy', None)
        )

        # validate the supplied args
        self.validate()

    @classmethod
    def init(
        cls, ctx: CephadmContext, fsid: str, daemon_id: Union[int, str]
    ) -> 'CephNvmeof':
        return cls(ctx, fsid, daemon_id, fetch_configs(ctx), ctx.image)

    @classmethod
    def create(
        cls, ctx: CephadmContext, ident: DaemonIdentity
    ) -> 'CephNvmeof':
        return cls.init(ctx, ident.fsid, ident.daemon_id)

    @property
    def identity(self) -> DaemonIdentity:
        return DaemonIdentity(self.fsid, self.daemon_type, self.daemon_id)

    @staticmethod
    def _get_container_mounts(
        data_dir: str, log_dir: str, mtls_dir: Optional[str] = None
    ) -> Dict[str, str]:
        mounts = dict()
        mounts[os.path.join(data_dir, 'config')] = '/etc/ceph/ceph.conf:z'
        mounts[os.path.join(data_dir, 'keyring')] = '/etc/ceph/keyring:z'
        mounts[
            os.path.join(data_dir, 'ceph-nvmeof.conf')
        ] = '/src/ceph-nvmeof.conf:z'
        mounts[os.path.join(data_dir, 'configfs')] = '/sys/kernel/config'
        mounts[log_dir] = '/var/log/ceph:z'
        if mtls_dir:
            mounts[mtls_dir] = '/src/mtls:z'
        if Path('/etc/kmip').is_dir():
            mounts['/etc/kmip'] = '/src/certs/kmip:z'
        return mounts

    def _get_huge_pages_mounts(self, files: Dict[str, str]) -> Dict[str, str]:
        mounts = dict()
        if 'spdk_mem_size' not in files:
            mounts['/dev/hugepages'] = '/dev/hugepages'
            mounts['/dev/vfio/vfio'] = '/dev/vfio/vfio'
        return mounts

    def _get_dsa_mounts(self, files: Dict[str, str]) -> Dict[str, str]:
        mounts = dict()
        if 'enable_dsa_acceleration' in files:
            mounts['/dev/dsa'] = '/dev/dsa'
            mounts['/dev/char'] = '/dev/char'
        return mounts

    def _get_tls_cert_key_mounts(
        self, data_dir: str, files: Dict[str, str]
    ) -> Dict[str, str]:
        mounts = dict()
        for fn in [
            'server_cert',
            'server_key',
            'client_cert',
            'client_key',
            'root_ca_cert',
        ]:
            if fn in files:
                mounts[
                    os.path.join(data_dir, fn)
                ] = f'/certs/mtls/{fn.replace("_", ".")}'
        if 'encryption_key' in files:
            mounts[
                os.path.join(data_dir, 'encryption_key')
            ] = '/encryption.key'
        return mounts

    def customize_container_mounts(
        self, ctx: CephadmContext, mounts: Dict[str, str]
    ) -> None:
        data_dir = self.identity.data_dir(ctx.data_dir)
        log_dir = os.path.join(ctx.log_dir, self.identity.fsid)
        mtls_dir = os.path.join(ctx.data_dir, self.identity.fsid, 'mtls')
        if os.path.exists(mtls_dir):
            mounts.update(
                self._get_container_mounts(
                    data_dir, log_dir, mtls_dir=mtls_dir
                )
            )
        else:
            mounts.update(self._get_container_mounts(data_dir, log_dir))
        mounts.update(self._get_huge_pages_mounts(self.files))
        mounts.update(self._get_dsa_mounts(self.files))
        mounts.update(self._get_tls_cert_key_mounts(data_dir, self.files))
        mounts.update(self._get_external_encryption_key_mounts(self.files))
        if self.tls_policy:
            mounts[
                os.path.join(data_dir, self.entrypoint_script_name)
            ] = f'{self.tls_entrypoint}:z'

    def customize_container_binds(
        self, ctx: CephadmContext, binds: List[List[str]]
    ) -> None:
        lib_modules = [
            'type=bind',
            'source=/lib/modules',
            'destination=/lib/modules',
            'ro=true',
        ]
        binds.append(lib_modules)

    @staticmethod
    def get_version(ctx: CephadmContext, container_id: str) -> Optional[str]:
        out, err, ret = call(
            ctx,
            [
                ctx.container_engine.path,
                'inspect',
                '--format',
                '{{index .Config.Labels "io.ceph.version"}}',
                container_id,
            ],
        )
        version = None
        if ret == 0:
            version = out.strip()
        return version

    def validate(self):
        # type: () -> None
        if not is_fsid(self.fsid):
            raise Error('not an fsid: %s' % self.fsid)
        if not self.daemon_id:
            raise Error('invalid daemon_id: %s' % self.daemon_id)
        if not self.image:
            raise Error('invalid image: %s' % self.image)

        # check for the required files
        if self.required_files:
            for fname in self.required_files:
                if fname not in self.files:
                    raise Error(
                        'required file missing from config-json: %s' % fname
                    )

    def get_daemon_name(self):
        # type: () -> str
        return '%s.%s' % (self.daemon_type, self.daemon_id)

    def get_container_name(self, desc=None):
        # type: (Optional[str]) -> str
        cname = '%s-%s' % (self.fsid, self.get_daemon_name())
        if desc:
            cname = '%s-%s' % (cname, desc)
        return cname

    def create_daemon_dirs(self, data_dir, uid, gid):
        # type: (str, int, int) -> None
        """Create files under the container data dir"""
        if not os.path.isdir(data_dir):
            raise OSError('data_dir is not a directory: %s' % (data_dir))

        logger.info('Creating ceph-nvmeof config...')
        configfs_dir = os.path.join(data_dir, 'configfs')
        makedirs(configfs_dir, uid, gid, 0o755)

        if 'encryption_key' not in self.files:
            (Path(data_dir) / 'encryption_key').unlink(missing_ok=True)

        # populate files from the config-json
        populate_files(data_dir, self.files, uid, gid)

        entrypoint_path = Path(data_dir) / self.entrypoint_script_name
        if self.tls_policy:
            with write_new(str(entrypoint_path), owner=(uid, gid)) as f:
                f.write(
                    openssl_wrapper_script(
                        self.tls_policy,
                        ['python3', '-m', 'control'],
                        default_args=['-c', '/src/ceph-nvmeof.conf'],
                    )
                )
            os.chmod(str(entrypoint_path), 0o700)
        else:
            entrypoint_path.unlink(missing_ok=True)

        # create /dev/dsa if DSA acceleration is enabled and the device doesn't exist
        if (
            'enable_dsa_acceleration' in self.files
            and self.files['enable_dsa_acceleration'] == 'True'
        ):
            if not os.path.exists('/dev/dsa'):
                try:
                    # create a /dev/dsa as a directory to avoid podman start failure
                    os.mkdir('/dev/dsa', mode=0o755)
                    logger.info(
                        'Created /dev/dsa directory, device file was not found'
                    )
                except Exception:
                    logger.exception('Failed to create /dev/dsa')

    @staticmethod
    def configfs_mount_umount(data_dir, mount=True):
        # type: (str, bool) -> List[str]
        mount_path = os.path.join(data_dir, 'configfs')
        if mount:
            cmd = (
                'if ! grep -qs {0} /proc/mounts; then '
                'mount -t configfs none {0}; fi'.format(mount_path)
            )
        else:
            cmd = (
                'if grep -qs {0} /proc/mounts; then '
                'umount {0}; fi'.format(mount_path)
            )
        return cmd.split()

    def get_sysctl_settings(self) -> List[str]:
        if 'spdk_mem_size' in self.files:
            return []

        if 'spdk_huge_pages' in self.files:
            try:
                val = self.files['spdk_huge_pages']
                huge_pages_value = int(val)
                logger.debug(
                    f'Found SPDK huge pages value {huge_pages_value}'
                )
                return [
                    f'vm.nr_hugepages = {huge_pages_value}',
                ]
            except KeyError:
                logger.exception('Failure getting SPDK huge pages value')
            except ValueError:
                logger.error(
                    f'Invalid SPDK huge pages value {self.files[val]}'
                )

        return [
            'vm.nr_hugepages = 4096',
        ]

    def container(self, ctx: CephadmContext) -> CephContainer:
        ctr = daemon_to_container(ctx, self)
        return to_deployment_container(ctx, ctr)

    def uid_gid(self, ctx: CephadmContext) -> Tuple[int, int]:
        return 167, 167  # TODO: need to get properly the uid/gid

    def config_and_keyring(
        self, ctx: CephadmContext
    ) -> Tuple[Optional[str], Optional[str]]:
        return get_config_and_keyring(ctx)

    def customize_container_args(
        self, ctx: CephadmContext, args: List[str]
    ) -> None:
        args.append(ctx.container_engine.unlimited_pids_option)
        args.extend(['--ulimit', 'memlock=-1:-1'])
        args.extend(['--ulimit', 'nofile=10240'])
        args.extend(['--cap-add=CAP_SYS_NICE'])
        # idxd/dsa
        if 'enable_dsa_acceleration' in self.files:
            args.extend(['--privileged'])
            args.extend(['--cap-add=SYS_RAWIO'])
        if 'spdk_mem_size' not in self.files:
            args.extend(['--cap-add=SYS_ADMIN'])
            if 'spdk_huge_pages' in self.files:
                try:
                    huge_pages_value = int(self.files['spdk_huge_pages'])
                    args.extend(['-e', f'HUGEPAGES={huge_pages_value}'])
                except KeyError:
                    pass
                except ValueError:
                    pass

    def default_entrypoint(self) -> str:
        return self.tls_entrypoint if self.tls_policy else ''

    def _get_external_encryption_key_mounts(
        self, files: Dict[str, str]
    ) -> Dict[str, str]:
        host_path = files.get(NVMEOF_ENCRYPTION_KEY_PATH_FILE)
        if not host_path:
            return {}

        if not os.path.isfile(host_path):
            raise Error(
                f'NVMe-oF encryption key file does not exist on host: {host_path}'
            )

        return {host_path: f'{NVMEOF_ENCRYPTION_KEY_CONTAINER_PATH}:ro'}
