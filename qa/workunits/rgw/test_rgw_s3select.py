#!/usr/bin/env python3

import io
import json
import logging as log

import pyarrow
import pyarrow.parquet
from botocore.config import Config
from common import exec_cmd, create_user, boto_connect

"""
Tests S3 Select on object data that ends with an empty buffer.

In messenger v2 secure mode the data of a message is padded to 16 bytes. After
the padding was removed, an empty buffer is left at the end if the length is not
a multiple of 16. S3 Select sees it if the data is not read together with the
head object, so inline data must be off for the placement target.
"""
# The test cases in this file have been annotated for inventory.
# To extract the inventory (in csv format) use the command:
#
#   grep '^ *# TESTCASE' | sed 's/^ *# TESTCASE //'
#
#

""" Constants """
USER = 's3select-tester'
DISPLAY_NAME = 'S3 Select Testing'
ACCESS_KEY = 'S3SELECTTESTACCESSKE'
SECRET_KEY = 's3selecttestsecretkeys3selecttestsecretk'
BUCKET_NAME = 's3select-bucket'
KEY = 'obj'

def check_setup():
    """ The test proves nothing without these two settings. """
    mode = exec_cmd('radosgw-admin --show-config-value ms_client_mode').decode().split()
    assert mode and mode[0].startswith('secure'), f'ms_client_mode is {mode}'
    zone = json.loads(exec_cmd('radosgw-admin zone get'))
    for target in zone['placement_pools']:
        for name, storage_class in target['val']['storage_classes'].items():
            log.info('%s/%s: %s', target['key'], name, storage_class)
        assert not target['val']['inline_data'], \
            f'inline data is on for {target["key"]}'

def select_count(client, body, input_serialization, table):
    """ Upload body and return what count() gives for it. """
    client.put_object(Bucket=BUCKET_NAME, Key=KEY, Body=body)
    r = client.select_object_content(
        Bucket=BUCKET_NAME, Key=KEY, ExpressionType='SQL',
        Expression=f'select count(0) from {table};',
        InputSerialization={**input_serialization, 'CompressionType': 'NONE'},
        OutputSerialization={'CSV': {}})
    out = b''.join(e['Records']['Payload'] for e in r['Payload'] if 'Records' in e)
    return int(out.decode().strip().strip(',\n'))

def json_body(rows, remainder):
    """ A document with this many rows, and size % 16 == remainder. """
    def make(pad):
        return json.dumps({'root': [{'c1': i} for i in range(rows)],
                           'pad': 'x' * pad}).encode()
    return make((remainder - len(make(0))) % 16)

def csv_body(rows, remainder):
    body = b'1,2\n' * (rows - 1)
    return body + b'1,' + b'2' * ((remainder - len(body) - 3) % 16) + b'\n'

def parquet_body(rows):
    out = io.BytesIO()
    pyarrow.parquet.write_table(
        pyarrow.table({'c1': [str(i) for i in range(rows)]}), out)
    return out.getvalue()

def main():
    check_setup()
    create_user(USER, DISPLAY_NAME, ACCESS_KEY, SECRET_KEY)
    # no retries: they would hide that radosgw has crashed and was restarted
    connection = boto_connect(ACCESS_KEY, SECRET_KEY,
                              Config(retries={'total_max_attempts': 1}))
    client = connection.meta.client
    client.create_bucket(Bucket=BUCKET_NAME)

    failed = []
    def check(what, body, rows, *args):
        got = select_count(client, body, *args)
        log.info('%s: size %d (%% 16 = %d), rows %d, got %d',
                 what, len(body), len(body) % 16, rows, got)
        if got != rows:
            failed.append(what)

    # the larger objects are read in more than one part
    for rows in (10, 60000, 400000):
        for remainder in (0, 1, 15):
            # TESTCASE 's3select-json','object','select','json, sizes % 16','correct count'
            check('json', json_body(rows, remainder), rows,
                  {'JSON': {'Type': 'DOCUMENT'}}, 's3object[*].root')
            # TESTCASE 's3select-csv','object','select','csv, sizes % 16','correct count'
            check('csv', csv_body(rows, remainder), rows, {'CSV': {}}, 's3object')

    # the ranges that are read depend on the file, so vary the number of rows
    for rows in (10, 11, 12, 13, 60000, 200001):
        # TESTCASE 's3select-parquet','object','select','parquet','correct count'
        check('parquet', parquet_body(rows), rows, {'Parquet': {}}, 's3object')

    client.delete_object(Bucket=BUCKET_NAME, Key=KEY)
    client.delete_bucket(Bucket=BUCKET_NAME)
    assert not failed, f'wrong results: {failed}'

main()
log.info("Completed S3 Select tests")
