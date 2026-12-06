#!/usr/bin/env python3
# Test Swift SLO ?multipart-manifest=get responses.

import hashlib
import json
import os
import sys
import time

import requests


RGW_HOST = os.environ.get('RGW_HOST', 'localhost')
RGW_PORT = os.environ.get('RGW_PORT', '80')
AUTH_URL = f'http://{RGW_HOST}:{RGW_PORT}/auth/1.0'
ST_USER = 'test:tester'
ST_KEY = 'testing'

CONTAINER = 'slo-test-container'
SEGMENT_PREFIX = 'slo-segment-'
SLO_NAME = 'slo-manifest-obj'
DLO_NAME = 'dlo-manifest-obj'
PLAIN_NAME = 'plain-obj'
EXPIRING_SLO_NAME = 'expiring-slo-manifest-obj'
MANIFEST_PUT_CONTENT_TYPE = 'application/x-slo-manifest+json'
PLAIN_GET_CONTENT_TYPE = 'application/json; charset=utf-8'


def md5(data):
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def swift_auth():
    response = requests.get(AUTH_URL, headers={
        'X-Auth-User': ST_USER,
        'X-Auth-Key': ST_KEY,
    })
    assert response.status_code in (200, 204), \
        f'Auth returned {response.status_code}'
    session = requests.Session()
    session.headers['X-Auth-Token'] = response.headers['X-Auth-Token']
    return response.headers['X-Storage-Url'], session


def cleanup(storage_url, session):
    session.delete(
        f'{storage_url}/{CONTAINER}/{SLO_NAME}?multipart-manifest=delete')
    session.delete(f'{storage_url}/{CONTAINER}/{DLO_NAME}')
    session.delete(f'{storage_url}/{CONTAINER}/{PLAIN_NAME}')
    session.delete(
        f'{storage_url}/{CONTAINER}/{EXPIRING_SLO_NAME}?multipart-manifest=delete')
    session.delete(f'{storage_url}/{CONTAINER}')


def wait_for_not_found(session, url, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = session.get(url)
        if response.status_code == 404:
            return
        assert response.status_code == 200, \
            f'Expired SLO GET returned {response.status_code}'
        time.sleep(0.2)
    raise AssertionError(f'Expired SLO GET did not return 404 within {timeout}s')


def test_slo_manifest_get():
    storage_url, session = swift_auth()
    container_url = f'{storage_url}/{CONTAINER}'
    slo_url = f'{container_url}/{SLO_NAME}'
    dlo_url = f'{container_url}/{DLO_NAME}'
    plain_url = f'{container_url}/{PLAIN_NAME}'
    expiring_slo_url = f'{container_url}/{EXPIRING_SLO_NAME}'

    cleanup(storage_url, session)
    try:
        response = session.put(container_url)
        assert response.status_code in (201, 202, 204), \
            f'Create container failed: {response.status_code}'

        segments = []
        for index, data in enumerate((b'A' * 512, b'B' * 1024)):
            name = f'{SEGMENT_PREFIX}{index:03d}'
            response = session.put(
                f'{container_url}/{name}',
                headers={'Content-Type': 'application/octet-stream'}, data=data)
            assert response.status_code == 201, \
                f'Upload segment {index} failed: {response.status_code}'
            segments.append({'name': name, 'data': data, 'etag': md5(data)})

        raw_manifest = [
            {
                'path': f'{CONTAINER}/{segments[0]["name"]}',
                'etag': segments[0]['etag'],
                'size_bytes': len(segments[0]['data']),
            },
            {
                'path': f'/{CONTAINER}/{segments[1]["name"]}',
                'etag': segments[1]['etag'],
                'size_bytes': len(segments[1]['data']),
            },
        ]
        response = session.put(
            f'{slo_url}?multipart-manifest=put',
            headers={'Content-Type': MANIFEST_PUT_CONTENT_TYPE},
            data=json.dumps(raw_manifest))
        assert response.status_code == 201, \
            f'Upload SLO manifest failed: {response.status_code} {response.text}'

        expected_raw_manifest = [
            {**entry, 'path': f'/{entry["path"].lstrip("/")}' }
            for entry in raw_manifest
        ]
        expected_user_manifest = [
            {
                'name': entry['path'],
                'hash': entry['etag'],
                'bytes': entry['size_bytes'],
            }
            for entry in expected_raw_manifest
        ]

        response = session.get(f'{slo_url}?multipart-manifest=get')
        assert response.status_code == 200, \
            f'Manifest GET failed: {response.status_code}'
        assert response.headers.get('Content-Type') == PLAIN_GET_CONTENT_TYPE
        assert response.headers.get('X-Static-Large-Object', '').lower() == 'true'
        assert response.json() == expected_user_manifest
        manifest_body = response.content

        response = session.head(f'{slo_url}?multipart-manifest=get')
        assert response.status_code == 200, \
            f'Manifest HEAD failed: {response.status_code}'
        assert response.headers.get('Content-Type') == PLAIN_GET_CONTENT_TYPE
        assert int(response.headers['Content-Length']) == len(manifest_body)
        assert not response.content

        response = session.get(f'{slo_url}?multipart-manifest=get&format=raw')
        assert response.status_code == 200, \
            f'Raw manifest GET failed: {response.status_code}'
        assert response.headers.get('Content-Type') == MANIFEST_PUT_CONTENT_TYPE
        assert response.headers.get('ETag', '').strip('"') == md5(response.content)
        assert response.json() == expected_raw_manifest

        response = session.get(
            f'{slo_url}?multipart-manifest=get', headers={'Range': 'bytes=0-9'})
        assert response.status_code == 206, \
            f'Range GET expected 206, got {response.status_code}'
        assert response.headers.get('Content-Range') == \
            f'bytes 0-9/{len(manifest_body)}'
        assert response.content == manifest_body[:10]

        response = session.get(
            f'{slo_url}?multipart-manifest=get', headers={'Range': 'bytes=99999999-'})
        assert response.status_code == 416, \
            f'Unsatisfiable range GET expected 416, got {response.status_code}'

        response = session.get(slo_url)
        assert response.status_code == 200, f'Normal SLO GET failed: {response.status_code}'
        assert response.content == b''.join(segment['data'] for segment in segments)

        plain_data = b'plain object data'
        response = session.put(plain_url, data=plain_data)
        assert response.status_code == 201, \
            f'Upload plain object failed: {response.status_code}'
        response = session.get(f'{plain_url}?multipart-manifest=get')
        assert response.status_code == 200, \
            f'Plain manifest GET failed: {response.status_code}'
        assert response.content == plain_data

        response = session.put(
            dlo_url, headers={'X-Object-Manifest': f'{CONTAINER}/{SEGMENT_PREFIX}'})
        assert response.status_code == 201, \
            f'Upload DLO manifest failed: {response.status_code}'
        response = session.get(f'{dlo_url}?multipart-manifest=get')
        assert response.status_code == 200, \
            f'DLO manifest GET failed: {response.status_code}'
        assert response.content == b''.join(segment['data'] for segment in segments)

        response = session.put(
            f'{expiring_slo_url}?multipart-manifest=put',
            headers={
                'Content-Type': MANIFEST_PUT_CONTENT_TYPE,
                'X-Delete-After': '1',
            },
            data=json.dumps(raw_manifest))
        assert response.status_code == 201, \
            f'Upload expiring SLO failed: {response.status_code}'
        wait_for_not_found(session, f'{expiring_slo_url}?multipart-manifest=get')
    finally:
        cleanup(storage_url, session)


if __name__ == '__main__':
    try:
        test_slo_manifest_get()
    except AssertionError as error:
        print(f'FAILED: {error}')
        sys.exit(1)
    except Exception as error:
        print(f'ERROR: {type(error).__name__}: {error}')
        sys.exit(1)
    print('PASSED: SLO manifest GET')
