from unittest.mock import MagicMock, patch

import pytest

from mgr_module import MgrModule, MgrDBNotReady


@pytest.fixture
def module():
    m = MgrModule.__new__(MgrModule)
    m.module_name = 'test'
    m._rados = None
    m.get_context = MagicMock()
    m._ceph_register_client = MagicMock(side_effect=RuntimeError('timed out'))
    m._ceph_unregister_client = MagicMock()
    return m


@patch('mgr_module.rados.Rados')
def test_rados_cleans_up_failed_registration(Rados, module):
    client = Rados.return_value
    client.get_addrs.return_value = '10.0.0.1:0/1'
    with pytest.raises(RuntimeError):
        module.rados
    client.shutdown.assert_called_once_with()
    module._ceph_unregister_client.assert_called_once_with(None, '10.0.0.1:0/1')
    assert module._rados is None


@patch('mgr_module.sqlite3.connect')
def test_open_db_closes_db_on_failed_registration(connect, module):
    module.pool_exists = MagicMock(return_value=True)
    module.get_ceph_option = MagicMock(return_value=None)
    module.configure_db = MagicMock()
    db = connect.return_value
    db.execute.return_value.fetchone.return_value = ('10.0.0.1:0/1',)
    with pytest.raises(MgrDBNotReady):
        module.open_db()
    db.close.assert_called_once_with()
    module.configure_db.assert_not_called()
