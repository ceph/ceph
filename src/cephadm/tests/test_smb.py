from cephadmlib.daemons.smb import _truncated_vhostname, _MAX_HOSTNAME_LEN


class TestSafeVhostname:
    def test_short_name_unchanged(self):
        assert (
            _truncated_vhostname('smb1', 'short-host') == 'smb1-short-host'
        )

    def test_empty_hname_unchanged(self):
        assert _truncated_vhostname('smb1', '') == 'smb1-'

    def test_one_over_limit_is_shortened(self):
        hname = (
            'example-host-with-a-very-long-descriptive-hostname'
            '-number-01'
        )
        assert len(f'smb1-{hname}') == 65
        fixed = _truncated_vhostname('smb1', hname)
        assert len(fixed) == _MAX_HOSTNAME_LEN
        assert fixed.startswith('smb1-')
        assert fixed.endswith(hname[-20:])

    def test_similar_long_names_do_not_collide(self):
        a = 'z' * 100 + 'AAAA.tail.example.com'
        b = 'z' * 100 + 'BBBB.tail.example.com'
        fixed_a = _truncated_vhostname('smb1', a)
        fixed_b = _truncated_vhostname('smb1', b)
        assert fixed_a != fixed_b
        assert fixed_a.endswith('.tail.example.com')
        assert fixed_b.endswith('.tail.example.com')

    def test_long_instance_id_still_fits(self):
        instance_id = 'x' * 56
        hname = 'abcde12345'
        fixed = _truncated_vhostname(instance_id, hname)
        assert len(fixed) <= _MAX_HOSTNAME_LEN


def test_smb_keybridge_tls_policy_entrypoint(tmp_path):
    from unittest import mock
    from tests.fixtures import with_cephadm_ctx
    from cephadmlib.daemons.smb import SMB
    from cephadmlib.daemon_identity import DaemonIdentity

    ident = DaemonIdentity(
        '2d018a3f-8a8f-4cb9-a7cf-48bebb2cbaae', 'smb', 'golf.host1.aaa'
    )
    cfg_json = {
        'cluster_id': 'golf',
        'config_uri': 'rados://.smb/golf/config.smb',
        'features': ['keybridge'],
        'files': {
            'keybridge.ssl.crt': 'CERT',
            'keybridge.ssl.key': 'KEY',
            'keybridge.ca.crt': 'CA',
        },
        'tls_policy': {
            'min_version': 'TLSv1.3',
            'groups': 'MLKEM1024',
            'ciphersuites': 'TLS_AES_256_GCM_SHA384',
            'sigalgs': 'mldsa87',
        },
    }
    with with_cephadm_ctx([]) as ctx:
        with mock.patch('cephadmlib.context_getters.fetch_configs', return_value=cfg_json), \
             mock.patch('cephadmlib.context_getters.get_config_and_keyring', return_value=('conf', 'key')):
            daemon = SMB(ctx, ident)
            daemon.prepare_data_dir(str(tmp_path), 0, 0)
            script_path = tmp_path / 'keybridge-entrypoint.sh'
            assert script_path.is_file()
            script = script_path.read_text()
            assert 'MLKEM1024' in script
            assert 'export OPENSSL_CONF=/tmp/ceph-openssl.cnf' in script
            assert 'exec samba-satellite "$@"' in script

            mounts = {}
            daemon.customize_container_mounts(ctx, mounts)
            assert '/usr/local/scripts/keybridge-entrypoint.sh:z' in mounts.values()

            kb_sidecars = [
                c for c in daemon._layout().supplemental if c.name() == 'keybridge'
            ]
            assert len(kb_sidecars) == 1
            assert '--entrypoint=/usr/local/scripts/keybridge-entrypoint.sh' in kb_sidecars[0].container_args()
