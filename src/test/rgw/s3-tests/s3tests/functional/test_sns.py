import json
import pytest
from botocore.exceptions import ClientError
from . import (
    configfile,
    get_iam_path_prefix,
    get_iam_root_client,
    get_iam_alt_root_client,
    get_new_bucket_name,
    get_prefix,
    make_iam_name,
    nuke_prefixed_buckets,
)
from .iam import iam_root, iam_alt_root
from .utils import assert_raises, _get_status_and_error_code

def get_new_topic_name():
    return get_new_bucket_name()

def nuke_topics(client, prefix):
    p = client.get_paginator('list_topics')
    for response in p.paginate():
        for topic in response['Topics']:
            arn = topic['TopicArn']
            if prefix not in arn:
                pass
            try:
                client.delete_topic(TopicArn=arn)
            except:
                pass

@pytest.fixture
def sns(iam_root):
    client = get_iam_root_client(service_name='sns')
    yield client
    nuke_topics(client, get_prefix())

@pytest.fixture
def sns_alt(iam_alt_root):
    client = get_iam_alt_root_client(service_name='sns')
    yield client
    nuke_topics(client, get_prefix())

@pytest.fixture
def s3(iam_root):
    # clear region_name to work around Invalid region: region was not a valid DNS name.
    client = get_iam_root_client(service_name='s3', region_name=None)
    yield client
    nuke_prefixed_buckets(get_prefix(), client)

@pytest.fixture
def s3_alt(iam_alt_root):
    # clear region_name to work around Invalid region: region was not a valid DNS name.
    client = get_iam_alt_root_client(service_name='s3', region_name=None)
    yield client
    nuke_prefixed_buckets(get_prefix(), client)


@pytest.mark.iam_account
@pytest.mark.sns
def test_account_topic(sns):
    name = get_new_topic_name()

    response = sns.create_topic(Name=name)
    arn = response['TopicArn']
    assert arn.startswith('arn:aws:sns:')
    assert arn.endswith(f':{name}')

    response = sns.list_topics()
    assert arn in [p['TopicArn'] for p in response['Topics']]

    sns.set_topic_attributes(TopicArn=arn, AttributeName='Policy', AttributeValue='')

    response = sns.get_topic_attributes(TopicArn=arn)
    assert 'Attributes' in response

    sns.delete_topic(TopicArn=arn)

    response = sns.list_topics()
    assert arn not in [p['TopicArn'] for p in response['Topics']]

    with pytest.raises(sns.exceptions.NotFoundException):
        sns.get_topic_attributes(TopicArn=arn)
    sns.delete_topic(TopicArn=arn)

@pytest.mark.iam_account
@pytest.mark.sns
def test_cross_account_topic(sns, sns_alt):
    name = get_new_topic_name()
    arn = sns.create_topic(Name=name)['TopicArn']

    # not authorized to any alt user apis
    with pytest.raises(sns.exceptions.AuthorizationErrorException):
        sns_alt.get_topic_attributes(TopicArn=arn)
    with pytest.raises(sns.exceptions.AuthorizationErrorException):
        sns_alt.set_topic_attributes(TopicArn=arn, AttributeName='Policy', AttributeValue='')
    with pytest.raises(sns.exceptions.AuthorizationErrorException):
        sns_alt.delete_topic(TopicArn=arn)

    # delete returns success
    sns.delete_topic(TopicArn=arn)

    response = sns_alt.list_topics()
    assert arn not in [p['TopicArn'] for p in response['Topics']]

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_user_policy_list_topics(iam_root):
    path = get_iam_path_prefix()
    user_name = make_iam_name('User')

    user = iam_root.create_user(UserName=user_name, Path=path)['User']
    user_arn = user['Arn']
    key = iam_root.create_access_key(UserName=user_name)['AccessKey']

    sns = get_iam_root_client(service_name='sns',
                              aws_access_key_id=key['AccessKeyId'],
                              aws_secret_access_key=key['SecretAccessKey'])

    # expect AccessDenied for lack of identity policy
    e = assert_raises(ClientError, sns.list_topics)

    iam_root.attach_user_policy(UserName=user_name, PolicyArn='arn:aws:iam::aws:policy/AmazonSNSReadOnlyAccess')

    sns.list_topics()

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_topic_publish(sns, s3):
    name = get_new_topic_name()

    response = sns.create_topic(Name=name)
    topic_arn = response['TopicArn']

    bucket = get_new_bucket_name()
    s3.create_bucket(Bucket=bucket)

    config = {'TopicConfigurations': [{
        'Id': 'id',
        'TopicArn': topic_arn,
        'Events': [ 's3:ObjectCreated:*' ],
        }]}
    s3.put_bucket_notification_configuration(
            Bucket=bucket, NotificationConfiguration=config)

@pytest.mark.iam_account
@pytest.mark.iam_cross_account
@pytest.mark.sns
def test_cross_account_topic_publish(sns, s3_alt, iam_alt_root):
    name = get_new_topic_name()

    response = sns.create_topic(Name=name)
    topic_arn = response['TopicArn']

    bucket = get_new_bucket_name()
    s3_alt.create_bucket(Bucket=bucket)

    config = {'TopicConfigurations': [{
        'Id': 'id',
        'TopicArn': topic_arn,
        'Events': [ 's3:ObjectCreated:*' ],
        }]}

    # expect AccessDenies because no resource policy allows cross-account access
    e = assert_raises(ClientError, s3_alt.put_bucket_notification_configuration,
                      Bucket=bucket, NotificationConfiguration=config)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

    # add topic policy to allow the alt user
    alt_principal = iam_alt_root.get_user()['User']['Arn']
    policy = json.dumps({
        'Version': '2012-10-17',
        'Statement': [{
            'Effect': 'Allow',
            'Principal': {'AWS': alt_principal},
            'Action': 'sns:Publish',
            'Resource': topic_arn
            }]
        })
    sns.set_topic_attributes(TopicArn=topic_arn, AttributeName='Policy',
                             AttributeValue=policy)

    s3_alt.put_bucket_notification_configuration(
            Bucket=bucket, NotificationConfiguration=config)

def topic_arn_with(arn, partition=None, service=None, region=None):
    """the same topic's ARN with other partition, service or region fields"""
    fields = arn.split(':', 5)
    if partition:
        fields[1] = partition
    if service:
        fields[2] = service
    if region:
        fields[3] = region
    return ':'.join(fields)

OTHER_ARN_FIELDS = [
    pytest.param({'partition': 'aws-cn'}, id='partition'),
    pytest.param({'service': 's3'}, id='service'),
    pytest.param({'region': 'other'}, id='region'),
    pytest.param({'partition': 'aws-cn', 'service': 's3', 'region': 'other'}, id='all'),
]

TOPIC_ACTIONS = ['sns:GetTopicAttributes', 'sns:SetTopicAttributes',
                 'sns:DeleteTopic', 'sns:Publish']

def create_user_clients(iam_root, policy):
    path = get_iam_path_prefix()
    user_name = make_iam_name('User')
    user = iam_root.create_user(UserName=user_name, Path=path)['User']
    key = iam_root.create_access_key(UserName=user_name)['AccessKey']
    iam_root.put_user_policy(UserName=user_name, PolicyName='Policy',
                             PolicyDocument=json.dumps(policy))
    kwargs = {'aws_access_key_id': key['AccessKeyId'],
              'aws_secret_access_key': key['SecretAccessKey']}
    user_sns = get_iam_root_client(service_name='sns', **kwargs)
    user_s3 = get_iam_root_client(service_name='s3', region_name=None, **kwargs)
    return user['Arn'], user_sns, user_s3

def assert_topic_actions_denied(user_sns, user_s3, bucket, arn):
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.get_topic_attributes(TopicArn=arn)
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.set_topic_attributes(TopicArn=arn, AttributeName='OpaqueData',
                                      AttributeValue='changed')
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.delete_topic(TopicArn=arn)
    config = {'TopicConfigurations': [{
        'Id': 'id',
        'TopicArn': arn,
        'Events': [ 's3:ObjectCreated:*' ],
        }]}
    e = assert_raises(ClientError, user_s3.put_bucket_notification_configuration,
                      Bucket=bucket, NotificationConfiguration=config)
    status, error_code = _get_status_and_error_code(e.response)
    assert status == 403
    assert error_code == 'AccessDenied'

@pytest.mark.iam_account
@pytest.mark.sns
@pytest.mark.parametrize('fields', OTHER_ARN_FIELDS)
def test_account_user_policy_deny_topic_with_other_arn_fields(iam_root, sns, s3, fields):
    arn = sns.create_topic(Name=get_new_topic_name())['TopicArn']
    bucket = get_new_bucket_name()
    s3.create_bucket(Bucket=bucket)

    _, user_sns, user_s3 = create_user_clients(iam_root, {
        'Version': '2012-10-17',
        'Statement': [
            {'Effect': 'Allow', 'Action': ['sns:*', 's3:*'], 'Resource': '*'},
            {'Effect': 'Deny', 'Action': TOPIC_ACTIONS, 'Resource': arn}]})

    # the Deny names the topic, whatever partition, service or region the
    # TopicArn of the request spells
    assert_topic_actions_denied(user_sns, user_s3, bucket, arn)
    assert_topic_actions_denied(user_sns, user_s3, bucket, topic_arn_with(arn, **fields))

    response = sns.get_topic_attributes(TopicArn=arn)
    assert response['Attributes']['TopicArn'] == arn

@pytest.mark.iam_account
@pytest.mark.sns
@pytest.mark.parametrize('fields', OTHER_ARN_FIELDS)
def test_account_topic_policy_deny_with_other_arn_fields(iam_root, sns, s3, fields):
    arn = sns.create_topic(Name=get_new_topic_name())['TopicArn']
    bucket = get_new_bucket_name()
    s3.create_bucket(Bucket=bucket)

    user_arn, user_sns, user_s3 = create_user_clients(iam_root, {
        'Version': '2012-10-17',
        'Statement': [
            {'Effect': 'Allow', 'Action': ['sns:*', 's3:*'], 'Resource': '*'}]})
    policy = json.dumps({
        'Version': '2012-10-17',
        'Statement': [{
            'Effect': 'Deny',
            'Principal': {'AWS': user_arn},
            'Action': TOPIC_ACTIONS,
            'Resource': arn
            }]
        })
    sns.set_topic_attributes(TopicArn=arn, AttributeName='Policy', AttributeValue=policy)

    assert_topic_actions_denied(user_sns, user_s3, bucket, arn)
    assert_topic_actions_denied(user_sns, user_s3, bucket, topic_arn_with(arn, **fields))

@pytest.mark.iam_account
@pytest.mark.sns
@pytest.mark.parametrize('fields', OTHER_ARN_FIELDS)
def test_account_topic_with_other_arn_fields(sns, fields):
    arn = sns.create_topic(Name=get_new_topic_name())['TopicArn']
    other = topic_arn_with(arn, **fields)

    # the topic keeps the ARN that CreateTopic returned
    response = sns.get_topic_attributes(TopicArn=other)
    assert response['Attributes']['TopicArn'] == arn

    sns.set_topic_attributes(TopicArn=other, AttributeName='OpaqueData',
                             AttributeValue='changed')
    response = sns.get_topic_attributes(TopicArn=arn)
    assert response['Attributes']['TopicArn'] == arn
    assert response['Attributes']['OpaqueData'] == 'changed'
    response = sns.list_topics()
    assert arn in [p['TopicArn'] for p in response['Topics']]

    sns.delete_topic(TopicArn=other)
    with pytest.raises(sns.exceptions.NotFoundException):
        sns.get_topic_attributes(TopicArn=arn)
