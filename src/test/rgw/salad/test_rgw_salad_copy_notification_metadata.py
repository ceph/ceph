#!/usr/bin/env python3
"""Exercise CopyObject metadata filters with ignored request metadata."""

import base64
import hashlib
import json
import os
import queue
import urllib.request
import xml.etree.ElementTree as xml

import boto3
from botocore.awsrequest import AWSRequest
from botocore.client import Config

import test_rgw_salad_copy_object as copy
from rgw_salad_notification_test_support import canonical_notification, notification_sink


def set_metadata_filter(s3, topic, value):
    # The SDK notification model does not expose Ceph's S3Metadata extension.
    configuration = xml.Element('NotificationConfiguration',
                                xmlns='http://s3.amazonaws.com/doc/2006-03-01/')
    entry = xml.SubElement(configuration, 'TopicConfiguration')
    xml.SubElement(entry, 'Id').text = 'copy-metadata-filter'
    xml.SubElement(entry, 'Topic').text = topic
    xml.SubElement(entry, 'Event').text = 's3:ObjectCreated:Copy'
    rules = xml.SubElement(xml.SubElement(entry, 'Filter'), 'S3Metadata')
    rule = xml.SubElement(rules, 'FilterRule')
    xml.SubElement(rule, 'Name').text = 'x-amz-meta-original'
    xml.SubElement(rule, 'Value').text = value
    body = xml.tostring(configuration, encoding='utf-8')
    request = AWSRequest(method='PUT',
                         url=s3.meta.endpoint_url + '/' + copy.BUCKET + '?notification',
                         data=body,
                         headers={'Content-Type': 'application/xml',
                                  'Content-MD5': base64.b64encode(hashlib.md5(body).digest()).decode()})
    s3._request_signer.sign('PutBucketNotificationConfiguration', request)
    prepared = request.prepare()
    with urllib.request.urlopen(urllib.request.Request(
            prepared.url, data=prepared.body, headers=dict(prepared.headers),
            method='PUT'), timeout=10) as response:
        assert response.status == 200
        response.read()


def filter_case(s3, native, value):
    copy.set_route(native)
    label = ('native' if native else 'sal') + '-' + value
    source, destination = label + '-source', label + '-destination'
    s3.put_object(Bucket=copy.BUCKET, Key=source, Body=b'metadata filter',
                  Metadata={'original': 'source'})
    sns = boto3.client('sns', endpoint_url=copy.ENDPOINT,
                       aws_access_key_id=copy.ACCESS_KEY,
                       aws_secret_access_key=copy.SECRET_KEY,
                       region_name=os.environ.get('RGW_SALAD_ZONEGROUP', 'default'),
                       config=Config(retries={'max_attempts': 1, 'mode': 'standard'}))
    with notification_sink() as (events, endpoint):
        topic = sns.create_topic(Name=f'salad-filter-{label}-{os.getpid()}',
                                 Attributes={'push-endpoint': endpoint})['TopicArn']
        try:
            set_metadata_filter(s3, topic, value)
            s3.copy_object(Bucket=copy.BUCKET, Key=destination,
                           CopySource={'Bucket': copy.BUCKET, 'Key': source},
                           MetadataDirective='COPY',
                           Metadata={'original': 'ignored', 'extra': 'ignored'})
            head = s3.head_object(Bucket=copy.BUCKET, Key=destination)
            assert head['Metadata'] == {'original': 'source'}
            expected = value == ('source' if native else 'ignored')
            if expected:
                event = canonical_notification(events.get(timeout=10))
                assert event['object']['key'] == destination
                if native:
                    assert event['object']['metadata'] == [
                        {'key': 'x-amz-meta-original', 'val': 'source'}]
            else:
                try:
                    event = events.get(timeout=1)
                except queue.Empty:
                    pass
                else:
                    raise AssertionError(event)
            return {'filter': value, 'event': expected,
                    'destination_metadata': head['Metadata']}
        finally:
            s3.put_bucket_notification_configuration(Bucket=copy.BUCKET,
                                                     NotificationConfiguration={})
            sns.delete_topic(TopicArn=topic)


def main():
    s3 = copy.client()
    try:
        s3.create_bucket(Bucket=copy.BUCKET)
        results = {label: [filter_case(s3, native, value)
                           for value in ('source', 'ignored')]
                   for label, native in [('sal', False), ('native', True)]}
        print(json.dumps({'status': 'passed', 'results': results}), flush=True)
    finally:
        copy.cleanup(s3)


if __name__ == '__main__':
    main()
