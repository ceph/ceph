#!/usr/bin/env python3
#
# Copyright (C) 2022 Binero
#
# Author: Tobias Urdin <tobias.urdin@binero.com>
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Library Public License for more details.

from datetime import datetime, timedelta
import logging
import json
from urllib.parse import quote
from http.server import BaseHTTPRequestHandler, HTTPServer


DEFAULT_DOMAIN = {
    'id': 'default',
    'name': 'Default',
}


PROJECTS = {
    'admin': {
        'domain': DEFAULT_DOMAIN,
        'id': 'a6944d763bf64ee6a275f1263fae0352',
        'name': 'admin',
    },
    'deadbeef': {
        'domain': DEFAULT_DOMAIN,
        'id': 'b4221c214dd64ee6a464g2153fae3813',
        'name': 'deadbeef',
    },
}


USERS = {
    'admin': {
        'domain': DEFAULT_DOMAIN,
        'id': '51cc68287d524c759f47c811e6463340',
        'name': 'admin',
    },
    'deadbeef': {
        'domain': DEFAULT_DOMAIN,
        'id': '99gg485738df758349jf8d848g774392',
        'name': 'deadbeef',
    },
}


USERROLES = {
    'admin': [
        {
            'id': '51cc68287d524c759f47c811e6463340',
            'name': 'admin',
        }
    ],
    'deadbeef': [
        {
            'id': '98bd32184f854f393a72b932g5334124',
            'name': 'Member',
        }
    ],
}


SERVICE_CATALOG = [
    {
        'id': '4c609e8c4f684861bdafc117133805aa',
        'name': 'swift',
        'type': 'object-store',
        'endpoints': [],
    },
]


TOKENS = {
    'admin-token-1': {
        'username': 'admin',
        'project': 'admin',
        'expired': False,
    },
    'user-token-1': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
    },
    'user-token-2': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': True,
    },
    # Application credential token with access rules restricting to GET on
    # /v1/AUTH_*/** (read-only access to all containers for any account).
    'appcred-token-readonly': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'application_credential': {
            'id': 'appcred-readonly-id',
            'name': 'readonly',
            'restricted': True,
            'access_rules': [
                {
                    'service': 'object-store',
                    'method': 'GET',
                    'path': '/v1/AUTH_**',
                },
                {
                    'service': 'object-store',
                    'method': 'HEAD',
                    'path': '/v1/AUTH_**',
                },
            ],
        },
    },
    # Application credential token with no access rules (unrestricted app cred).
    'appcred-token-unrestricted': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'application_credential': {
            'id': 'appcred-unrestricted-id',
            'name': 'unrestricted',
            'restricted': False,
        },
    },
    # App cred with restricted=true and no access_rules (the default
    # produced by `openstack application credential create`). Permits.
    'appcred-token-restricted-no-rules': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'application_credential': {
            'id': 'appcred-restricted-no-rules-id',
            'name': 'restricted-no-rules',
            'restricted': True,
        },
    },
    # App cred with access_rules: [] (deliberate empty whitelist). Denies.
    'appcred-token-empty-rules': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'application_credential': {
            'id': 'appcred-empty-rules-id',
            'name': 'empty-rules',
            'restricted': True,
            'access_rules': [],
        },
    },
    # App cred whose rule targets a different OpenStack service. Denies Swift.
    'appcred-token-wrong-service': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'application_credential': {
            'id': 'appcred-wrong-service-id',
            'name': 'wrong-service',
            'restricted': True,
            'access_rules': [
                {
                    'service': 'compute',
                    'method': 'GET',
                    'path': '/v1/AUTH_**',
                },
            ],
        },
    },
    # Matching object-store rule, but object-store is absent from this token's
    # catalog. Upstream middleware rejects the request before rule matching.
    'appcred-token-missing-catalog-service': {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'catalog': [
            {
                'id': '1af98d45f67e4c20b7779328a1d4b03d',
                'name': 'nova',
                'type': 'compute',
                'endpoints': [],
            },
        ],
        'application_credential': {
            'id': 'appcred-missing-catalog-service-id',
            'name': 'missing-catalog-service',
            'restricted': True,
            'access_rules': [
                {
                    'service': 'object-store',
                    'method': 'GET',
                    'path': '/v1/AUTH_**',
                },
            ],
        },
    },
}


# Exact encoded paths distinguish an object from a literal-percent name.
ENCODED_OBJECT_NAMES = {
    'space': 'public file',
    'question': 'public?secret',
    'utf8': 'é',
    'percent': 'a%2Fb',
}
for suffix, object_name in ENCODED_OBJECT_NAMES.items():
    token_data = {
        'username': 'deadbeef',
        'project': 'deadbeef',
        'expired': False,
        'application_credential': {
            'id': 'appcred-encoded-' + suffix,
            'name': 'encoded-' + suffix,
            'restricted': True,
            'access_rules': [{
                'service': 'object-store',
                'method': 'GET',
                'path': '/v1/AUTH_%s/test-access-rules/%s' % (
                    PROJECTS['deadbeef']['id'], quote(object_name, safe='')),
            }],
        },
    }
    TOKENS['appcred-token-encoded-' + suffix] = token_data

# A separate user token exercises the service-token bypass on a cold cache.
TOKENS['appcred-token-readonly-cold'] = {
    **TOKENS['appcred-token-readonly'],
}


def _generate_token_result(username, project, expired=False,
                           application_credential=None, catalog=None):
    userdata = USERS[username]
    projectdata = PROJECTS[project]
    userroles = USERROLES[username]

    if expired:
        then = datetime.now() - timedelta(hours=2)
        issued_at = then.strftime('%Y-%m-%dT%H:%M:%SZ')
        expires_at = (then + timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
    else:
        now = datetime.now()
        issued_at = now.strftime('%Y-%m-%dT%H:%M:%SZ')
        expires_at = (now + timedelta(seconds=10)).strftime('%Y-%m-%dT%H:%M:%SZ')

    result = {
        'token': {
            'audit_ids': ['3T2dc1CGQxyJsHdDu1xkcw'],
            'catalog': SERVICE_CATALOG if catalog is None else catalog,
            'expires_at': expires_at,
            'is_domain': False,
            'issued_at': issued_at,
            'methods': ['password'],
            'project': projectdata,
            'roles': userroles,
            'user': userdata,
        }
    }

    if application_credential is not None:
        result['token']['application_credential'] = application_credential

    return result


COUNTERS = {
    'get_total': 0,
    'post_total': 0,
}


def _supports_access_rules(headers):
    value = headers.get('OpenStack-Identity-Access-Rules')
    if value is None:
        return False
    try:
        return float(value) >= 1.0
    except ValueError:
        return False


class HTTPRequestHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        # This is not part of the Keystone API
        if self.path == '/stats':
            self._handle_stats()
            return

        if str(self.path).startswith('/v3/auth/tokens'):
            self._handle_get_auth()
        else:
            self.send_response(403)
            self.end_headers()

    def do_POST(self):
        if self.path == '/v3/auth/tokens':
            self._handle_post_auth()
        else:
            self.send_response(400)
            self.end_headers()

    def _get_data(self):
        length = int(self.headers.get('content-length'))
        data = self.rfile.read(length).decode('utf8')
        return json.loads(data)

    def _set_data(self, data):
        jdata = json.dumps(data)
        self.wfile.write(jdata.encode('utf8'))

    def _handle_stats(self):
        self.send_response(200)
        self.end_headers()
        self._set_data(COUNTERS)

    def _handle_get_auth(self):
        logging.info('Increasing get_total counter from %d -> %d' % (COUNTERS['get_total'], COUNTERS['get_total']+1))
        COUNTERS['get_total'] += 1
        auth_token = self.headers.get('X-Subject-Token', None)
        if auth_token and auth_token in TOKENS:
            tokendata = TOKENS[auth_token]
            application_credential = tokendata.get('application_credential')
            if tokendata['expired'] and 'allow_expired=1' not in self.path:
                self.send_response(404)
                self.end_headers()
            elif (application_credential is not None and
                  application_credential.get('access_rules') is not None and
                  not _supports_access_rules(self.headers)):
                self.send_response(404)
                self.end_headers()
            else:
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                result = _generate_token_result(
                    tokendata['username'],
                    tokendata['project'],
                    tokendata['expired'],
                    application_credential,
                    tokendata.get('catalog'),
                )
                self._set_data(result)
        else:
            self.send_response(404)
            self.end_headers()

    def _handle_post_auth(self):
        logging.info('Increasing post_total counter from %d -> %d' % (COUNTERS['post_total'], COUNTERS['post_total']+1))
        COUNTERS['post_total'] += 1
        data = self._get_data()
        user = data['auth']['identity']['password']['user']
        if user['name'] == 'admin' and user['password'] == 'ADMIN':
            self.send_response(201)
            self.send_header('Content-Type', 'application/json')
            self.send_header('X-Subject-Token', 'admin-token-1')
            self.end_headers()
            tokendata = TOKENS['admin-token-1']
            result = _generate_token_result(tokendata['username'], tokendata['project'], tokendata['expired'])
            self._set_data(result)
        else:
            self.send_response(401)
            self.end_headers()


def main():
    logging.basicConfig(level=logging.DEBUG)
    logging.info('Starting keystone-fake-server')
    server = HTTPServer(('localhost', 5000), HTTPRequestHandler)
    server.serve_forever()


if __name__ == '__main__':
    main()
