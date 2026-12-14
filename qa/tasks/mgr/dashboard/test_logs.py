# -*- coding: utf-8 -*-
from __future__ import absolute_import

from .helper import DashboardTestCase, JAny, JList, JObj, addrvec_schema


class LogsTest(DashboardTestCase):
    CEPHFS = True

    def test_logs(self):
        data = self._get("/api/logs/all")
        self.assertStatus(200)
        self.assertSchema(data, JObj({
            'audit_log': JList(JAny(none=False)),
            'clog': JList(JAny(none=False))
        }))
        log_entry = {
            'addrs': JObj({
                'addrvec': addrvec_schema
            }),
            'channel': str,
            'message': str,
            'name': str,
            'priority': str,
            'rank': str,
            'seq': int,
            'stamp': str
        }
        # Some entries (e.g. the audit entries of mon write commands) also
        # have a payload. Pick the schema per entry: a JUnion of the two
        # would hide a mismatch, since assertSchema only fails on errors.
        log_entry_schema = JObj(log_entry)
        log_entry_with_payload_schema = JObj(dict(log_entry, payload=JObj({
            'type': str,
            'data': JObj({}, allow_unknown=True)
        })))
        for entry in data['audit_log'] + data['clog']:
            if 'payload' in entry:
                self.assertSchema(entry, log_entry_with_payload_schema)
            else:
                self.assertSchema(entry, log_entry_schema)

    @DashboardTestCase.RunAs('test', 'test', ['pool-manager'])
    def test_log_perms(self):
        self._get("/api/logs/all")
        self.assertStatus(403)
