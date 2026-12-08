from unittest import mock
import json

import pytest

from tests.fixtures import with_cephadm_ctx, cephadm_fs, import_cephadm

_cephadm = import_cephadm()


SAMPLE_UUID = "2d018a3f-8a8f-4cb9-a7cf-48bebb2cbaae"


def good_nfs_json():
    return nfs_json(
        pool=True,
        files=True,
    )


def nfs_json(**kwargs):
    result = {}
    if kwargs.get("pool"):
        result["pool"] = "party"
    if kwargs.get("files"):
        result["files"] = {
            "ganesha.conf": "",
            "idmap.conf": "",
        }
    if kwargs.get("rgw_content"):
        result["rgw"] = dict(kwargs["rgw_content"])
    elif kwargs.get("rgw"):
        result["rgw"] = {
            "keyring": "foobar",
            "user": "jsmith",
        }
    if kwargs.get("enable_cephfs_client_log"):
        result["enable_cephfs_client_log"] = True
    if kwargs.get("cephfs_client_log_dir"):
        result["cephfs_client_log_dir"] = kwargs["cephfs_client_log_dir"]
    if kwargs.get("log_to_file"):
        result["log_to_file"] = True
    return result


@pytest.mark.parametrize(
    "args,kwargs",
    # args: <fsid>, <daemon_id>, <config_json>; kwargs: <image>
    [
        # fail due to: invalid fsid
        (["foobar", "fred", good_nfs_json()], {}),
        # fail due to: invalid daemon_id
        ([SAMPLE_UUID, "", good_nfs_json()], {}),
        # fail due to: invalid image
        (
            [SAMPLE_UUID, "fred", good_nfs_json()],
            {"image": ""},
        ),
        # fail due to: bad rgw content
        (
            [
                SAMPLE_UUID,
                "fred",
                nfs_json(pool=True, files=True, rgw_content={"foo": True}),
            ],
            {},
        ),
        # fail due to: rgw keyring given but no user
        (
            [
                SAMPLE_UUID,
                "fred",
                nfs_json(
                    pool=True, files=True, rgw_content={"keyring": "foo"}
                ),
            ],
            {},
        ),
    ],
)
def test_nfsganesha_validation_errors(args, kwargs):
    with pytest.raises(_cephadm.Error):
        with with_cephadm_ctx([]) as ctx:
            _cephadm.NFSGanesha(ctx, *args, **kwargs)


@pytest.mark.parametrize(
    "config_json,match",
    [
        # no config-json at all (e.g. cephadm shell)
        ({}, "pool missing"),
        # fail due to: no files in config_json
        (nfs_json(pool=True), "required file missing"),
        # fail due to: no pool in config_json
        (nfs_json(files=True), "pool missing"),
    ],
)
@mock.patch("cephadm.logger")
def test_nfsganesha_deploy_requires_config(
    _logger, cephadm_fs, config_json, match
):
    with with_cephadm_ctx([]) as ctx:
        # constructing the object without deployment config is allowed so
        # that `cephadm shell --name nfs.<id>` can compute container mounts
        nfsg = _cephadm.NFSGanesha(ctx, SAMPLE_UUID, "fred", config_json)
        with pytest.raises(_cephadm.Error, match=match):
            nfsg.validate_deployment_config()
        # ... but deploying it must still fail
        with pytest.raises(_cephadm.Error, match=match):
            nfsg.container(ctx)


@pytest.mark.parametrize(
    "deployment_type",
    [
        _cephadm.DeploymentType.DEFAULT,
        _cephadm.DeploymentType.REDEPLOY,
        _cephadm.DeploymentType.RECONFIG,
    ],
)
@mock.patch("cephadm.logger")
def test_nfsganesha_bad_config_rejected_before_writes(
    _logger, cephadm_fs, deployment_type
):
    # an incomplete config-json must be refused before deploy_daemon()
    # overwrites the daemon's config/keyring
    data_dir = f"/var/lib/ceph/{SAMPLE_UUID}/nfs.fred"
    cephadm_fs.create_file(f"{data_dir}/config", contents="old-config")
    cephadm_fs.create_file(f"{data_dir}/keyring", contents="old-keyring")
    with with_cephadm_ctx([]) as ctx:
        ctx.image = "test_image"
        ctx.config_blobs = {
            "config": "new-config",
            "keyring": "new-keyring",
            "files": {"ganesha.conf": "", "idmap.conf": ""},
        }
        ident = _cephadm.DaemonIdentity(SAMPLE_UUID, "nfs", "fred")
        with mock.patch("cephadm.deploy_daemon") as _deploy:
            with pytest.raises(_cephadm.Error, match="pool missing"):
                _cephadm._deploy_daemon_container(
                    ctx, ident, [], deployment_type
                )
            _deploy.assert_not_called()
    with open(f"{data_dir}/config") as f:
        assert f.read() == "old-config"
    with open(f"{data_dir}/keyring") as f:
        assert f.read() == "old-keyring"


def test_nfsganesha_shell_container_mounts_without_config():
    with with_cephadm_ctx([]) as ctx:
        ctx.image = "test_image"
        ident = _cephadm.DaemonIdentity(SAMPLE_UUID, "nfs", "fred")
        mounts = _cephadm.get_container_mounts(ctx, ident)
    data_dir = f"/var/lib/ceph/{SAMPLE_UUID}/nfs.fred"
    assert mounts[f"{data_dir}/config"] == "/etc/ceph/ceph.conf:z"
    assert mounts[f"{data_dir}/etc/ganesha"] == "/etc/ganesha:z"


def test_nfsganesha_init():
    with with_cephadm_ctx([]) as ctx:
        ctx.config_json = json.dumps(good_nfs_json())
        ctx.image = "test_image"
        nfsg = _cephadm.NFSGanesha.init(
            ctx,
            SAMPLE_UUID,
            "fred",
        )
    assert nfsg.fsid == SAMPLE_UUID
    assert nfsg.daemon_id == "fred"
    assert nfsg.pool == "party"


def test_nfsganesha_container_mounts():
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )
        cmounts = nfsg._get_container_mounts("/var/tmp")
        assert len(cmounts) == 4
        assert cmounts["/var/tmp/config"] == "/etc/ceph/ceph.conf:z"
        assert cmounts["/var/tmp/keyring"] == "/etc/ceph/keyring:z"
        assert cmounts["/var/tmp/etc/ganesha"] == "/etc/ganesha:z"
        assert (
            cmounts["/var/tmp/ganesha-entrypoint.sh"]
            == "/usr/local/scripts/ganesha-entrypoint.sh"
        )

    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(pool=True, files=True, rgw=True),
        )
        cmounts = nfsg._get_container_mounts("/var/tmp")
        assert len(cmounts) == 5
        assert cmounts["/var/tmp/config"] == "/etc/ceph/ceph.conf:z"
        assert cmounts["/var/tmp/keyring"] == "/etc/ceph/keyring:z"
        assert cmounts["/var/tmp/etc/ganesha"] == "/etc/ganesha:z"
        assert (
            cmounts["/var/tmp/keyring.rgw"]
            == "/var/lib/ceph/radosgw/ceph-jsmith/keyring:z"
        )


def test_nfsganesha_container_mounts_log_to_file():
    with with_cephadm_ctx([]) as ctx:
        ctx.log_dir = "/var/log/ceph"
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(pool=True, files=True, log_to_file=True),
        )
        mounts = {}
        nfsg.customize_container_mounts(ctx, mounts)
        expected_log_dir = f"/var/log/ceph/{SAMPLE_UUID}/nfs.fred"
        assert mounts[expected_log_dir] == "/var/log/ceph:z"


def test_nfsganesha_container_mounts_cephfs_client_log():
    with with_cephadm_ctx([]) as ctx:
        ctx.log_dir = "/var/log/ceph"
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(pool=True, files=True, enable_cephfs_client_log=True),
        )
        cmounts = nfsg._get_container_mounts("/var/tmp")
        assert len(cmounts) == 4

        mounts = {}
        nfsg.customize_container_mounts(ctx, mounts)
        assert mounts[f"/var/log/ceph/{SAMPLE_UUID}"] == "/var/log/ceph:z"

    with with_cephadm_ctx([]) as ctx:
        ctx.log_dir = "/var/log/ceph"
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(
                pool=True,
                files=True,
                enable_cephfs_client_log=True,
                cephfs_client_log_dir="/custom/log/dir",
            ),
        )
        mounts = {}
        nfsg.customize_container_mounts(ctx, mounts)
        assert mounts["/custom/log/dir"] == "/var/log/ceph:z"


def test_nfsganesha_cephfs_client_log_dir_symlink_to_root(cephadm_fs):
    # a lexically fine path can still alias '/' through a symlink on the host
    cephadm_fs.create_symlink("/var/log/ceph-link", "/")
    with with_cephadm_ctx([]) as ctx:
        ctx.log_dir = "/var/log/ceph"
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(
                pool=True,
                files=True,
                enable_cephfs_client_log=True,
                cephfs_client_log_dir="/var/log/ceph-link",
            ),
        )
        with pytest.raises(_cephadm.Error, match="cephfs_client_log_dir"):
            nfsg.customize_container_mounts(ctx, {})


def test_nfsganesha_cephfs_client_log_dir_not_a_directory(cephadm_fs):
    log_dir = "/var/log/ceph-file"
    cephadm_fs.create_file(log_dir, contents="")
    with with_cephadm_ctx([]) as ctx:
        ctx.log_dir = "/var/log/ceph"
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(
                pool=True,
                files=True,
                enable_cephfs_client_log=True,
                cephfs_client_log_dir=log_dir,
            ),
        )
        with pytest.raises(_cephadm.Error, match="not a directory"):
            nfsg.customize_container_mounts(ctx, {})


def test_nfsganesha_container_envs():
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )
        envs = nfsg.get_container_envs()
        assert len(envs) == 1
        assert envs[0] == "CEPH_CONF=/etc/ceph/ceph.conf"


def test_nfsganesha_get_version():
    from cephadmlib.daemons import nfs

    with with_cephadm_ctx([]) as ctx:
        nfsg = nfs.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )

        with mock.patch("cephadmlib.daemons.nfs.call") as _call:
            _call.return_value = ("NFS-Ganesha Release = V100", "", 0)
            ver = nfsg.get_version(ctx, "fake_version")
            _call.assert_called()
        assert ver == "100"


def test_nfsganesha_get_daemon_name():
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )
        assert nfsg.get_daemon_name() == "nfs.fred"


def test_nfsganesha_get_container_name():
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )
        name1 = nfsg.get_container_name()
        assert name1 == "ceph-2d018a3f-8a8f-4cb9-a7cf-48bebb2cbaae-nfs.fred"
        name2 = nfsg.get_container_name(desc="extra")
        assert (
            name2 == "ceph-2d018a3f-8a8f-4cb9-a7cf-48bebb2cbaae-nfs.fred-extra"
        )


def test_nfsganesha_get_daemon_args():
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )
        args = nfsg.get_daemon_args()
        assert args == ["-F", "-L", "STDERR"]


def test_nfsganesha_get_daemon_args_log_to_file():
    config = good_nfs_json()
    config['log_to_file'] = True
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            config,
        )
        args = nfsg.get_daemon_args()
        assert args == ["-F", "-L", "/var/log/ceph/ganesha.log"]


@pytest.mark.parametrize(
    'conf,expected',
    [
        ('Protocols = 3, 4;', True),
        ('Protocols = 4, 3;', True),
        ('Protocols = 4;', False),
        ('Protocols = 4, nfsrdma, rpcrdma;', False),
        ('', True),
    ],
)
def test_nfsv3_enabled_in_ganesha_conf(conf, expected):
    assert _cephadm.NFSGanesha.nfsv3_enabled_in_ganesha_conf(conf) is expected


def test_nfsganesha_entrypoint_script_nfsv3():
    script = _cephadm.NFSGanesha.ganesha_entrypoint_script(nfsv3=True)
    assert 'rpcbind' in script
    assert 'exec /usr/bin/ganesha.nfsd "$@"' in script


def test_nfsganesha_entrypoint_script_v4_only():
    script = _cephadm.NFSGanesha.ganesha_entrypoint_script(nfsv3=False)
    assert 'rpcbind' not in script
    assert 'exec /usr/bin/ganesha.nfsd "$@"' in script


def test_nfsganesha_entrypoint_script_from_conf():
    conf_v3 = '\n'.join(
        [
            'NFS_CORE_PARAM {',
            '        Protocols = 3, 4;',
            '}',
        ]
    )
    script = _cephadm.NFSGanesha.ganesha_entrypoint_script(
        nfsv3=_cephadm.NFSGanesha.nfsv3_enabled_in_ganesha_conf(conf_v3),
    )
    assert 'rpcbind' in script

    conf_v4 = 'NFS_CORE_PARAM { Protocols = 4; }'
    script = _cephadm.NFSGanesha.ganesha_entrypoint_script(
        nfsv3=_cephadm.NFSGanesha.nfsv3_enabled_in_ganesha_conf(conf_v4),
    )
    assert 'rpcbind' not in script


@mock.patch("cephadm.logger")
def test_nfsganesha_create_daemon_dirs(_logger, cephadm_fs):
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            good_nfs_json(),
        )
        with pytest.raises(OSError):
            nfsg.create_daemon_dirs("/var/tmp", 45, 54)
        cephadm_fs.create_dir("/var/tmp")
        nfsg.create_daemon_dirs("/var/tmp", 45, 54)
        with open("/var/tmp/ganesha-entrypoint.sh") as f:
            assert 'rpcbind' in f.read()

        nfsg_v4 = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            {
                'pool': 'party',
                'files': {
                    'ganesha.conf': 'NFS_CORE_PARAM { Protocols = 4; }',
                    'idmap.conf': '',
                },
            },
        )
        nfsg_v4.create_daemon_dirs("/var/tmp", 45, 54)
        with open("/var/tmp/ganesha-entrypoint.sh") as f:
            assert 'rpcbind' not in f.read()


@mock.patch("cephadm.logger")
def test_nfsganesha_create_daemon_dirs_rgw(_logger, cephadm_fs):
    with with_cephadm_ctx([]) as ctx:
        nfsg = _cephadm.NFSGanesha(
            ctx,
            SAMPLE_UUID,
            "fred",
            nfs_json(pool=True, files=True, rgw=True),
        )
        cephadm_fs.create_dir("/var/tmp")
        nfsg.create_daemon_dirs("/var/tmp", 45, 54)
        # TODO: make assertions about the dirs created


@mock.patch("cephadm.logger")
def test_nfsganesha_tls_policy_entrypoint_overlay(_logger, cephadm_fs):
    with with_cephadm_ctx([]) as ctx:
        cephadm_fs.create_dir("/var/tmp")
        cfg = good_nfs_json()
        cfg['tls_policy'] = {
            'min_version': 'TLSv1.3',
            'groups': 'MLKEM1024',
            'ciphersuites': 'TLS_AES_256_GCM_SHA384',
            'sigalgs': 'mldsa87',
        }
        nfsg = _cephadm.NFSGanesha(ctx, SAMPLE_UUID, "fred", cfg)
        nfsg.create_daemon_dirs("/var/tmp", 45, 54)
        with open("/var/tmp/ganesha-entrypoint.sh") as f:
            script = f.read()
        assert 'CEPH_TLS_POLICY=' in script
        assert 'MLKEM1024' in script
        assert 'export OPENSSL_CONF=/tmp/ceph-openssl.cnf' in script
        assert 'exec /usr/bin/ganesha.nfsd "$@"' in script

        # Empty tls_policy leaves entrypoint script free of overlay logic
        nfsg_plain = _cephadm.NFSGanesha(ctx, SAMPLE_UUID, "fred", good_nfs_json())
        nfsg_plain.create_daemon_dirs("/var/tmp", 45, 54)
        with open("/var/tmp/ganesha-entrypoint.sh") as f:
            plain = f.read()
        assert 'CEPH_TLS_POLICY' not in plain
        assert 'OPENSSL_CONF' not in plain

        # Control characters in policy values are rejected
        bad_cfg = good_nfs_json()
        bad_cfg['tls_policy'] = {'groups': 'secp384r1\n[evil]'}
        with pytest.raises(_cephadm.Error, match='invalid control characters'):
            _cephadm.NFSGanesha(ctx, SAMPLE_UUID, "fred", bad_cfg)


def test_nfsganesha_tls_policy_overlay_runtime_execution(tmp_path):
    """Execute the generated overlay snippet against real OpenSSL."""
    import subprocess
    from cephadmlib.tls_policy import openssl_conf_overlay_shell_block

    out_cnf = tmp_path / 'ceph-openssl.cnf'
    good_block = openssl_conf_overlay_shell_block(
        {
            'min_version': 'TLSv1.3',
            'groups': 'secp384r1:prime256v1',
            'ciphersuites': 'TLS_AES_256_GCM_SHA384',
            'sigalgs': 'ecdsa_secp384r1_sha384:rsa_pss_rsae_sha384',
        },
        out_path=str(out_cnf),
    )
    probe_cmd = (
        good_block
        + 'python3 -c "import ssl; ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); '
        + 'assert ctx.minimum_version == ssl.TLSVersion.TLSv1_3; '
        + 'c=[x[\'name\'] for x in ctx.get_ciphers() if x[\'name\'].startswith(\'TLS_\')]; '
        + 'assert c == [\'TLS_AES_256_GCM_SHA384\'], c"\n'
    )
    res = subprocess.run(['sh', '-e', '-c', probe_cmd], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
    assert out_cnf.is_file()

    # Invalid group must fail closed before daemon exec
    bad_cnf = tmp_path / 'bad-openssl.cnf'
    bad_block = openssl_conf_overlay_shell_block(
        {'groups': 'NONEXISTENT_GROUP_XYZ'},
        out_path=str(bad_cnf),
    )
    res_bad = subprocess.run(['sh', '-e', '-c', bad_block], capture_output=True, text=True)
    assert res_bad.returncode != 0
    assert 'rejected Groups' in res_bad.stderr
    assert not bad_cnf.exists()
