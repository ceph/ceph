import json
import pytest
import xml.etree.ElementTree as ET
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

def create_topic_with_attributes(sns):
    # no notification is ever sent to the endpoint
    attributes = {'push-endpoint': 'http://localhost:10900',
                  'OpaqueData': 'opaque-data'}
    return sns.create_topic(Name=get_new_topic_name(), Attributes=attributes)['TopicArn']

def create_account_user_sns(iam_root, policy):
    user_name = make_iam_name('User')
    user = iam_root.create_user(UserName=user_name, Path=get_iam_path_prefix())['User']
    key = iam_root.create_access_key(UserName=user_name)['AccessKey']
    iam_root.put_user_policy(UserName=user_name, PolicyName='Policy',
                             PolicyDocument=json.dumps(policy))
    sns = get_iam_root_client(service_name='sns',
                              aws_access_key_id=key['AccessKeyId'],
                              aws_secret_access_key=key['SecretAccessKey'])
    return user['Arn'], sns

def list_topic_members(sns):
    """the elements of each member of a ListTopics response by TopicArn: boto3
    returns the TopicArn of each member alone"""
    bodies = []
    def keep_body(http_response, **kwargs):
        bodies.append(http_response.content)
    sns.meta.events.register('after-call.sns.ListTopics', keep_body)
    try:
        sns.list_topics()
    finally:
        sns.meta.events.unregister('after-call.sns.ListTopics', keep_body)
    members = {}
    for element in ET.fromstring(bodies[0]).iter():
        if element.tag.split('}')[-1] == 'member':
            fields = {e.tag.split('}')[-1]: e for e in element}
            members[fields['TopicArn'].text] = fields
    return members

def assert_listed_with_attributes(members, arn):
    assert set(members[arn]) > {'TopicArn'}
    assert members[arn]['OpaqueData'].text == 'opaque-data'
    endpoint = members[arn]['EndPoint'].find('{*}EndpointAddress')
    assert endpoint.text == 'http://localhost:10900'

def assert_listed_by_arn_alone(members, arn):
    assert set(members[arn]) == {'TopicArn'}

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_user_list_topics_without_get_topic_attributes(iam_root, sns):
    arn1 = create_topic_with_attributes(sns)
    arn2 = create_topic_with_attributes(sns)

    _, user_sns = create_account_user_sns(iam_root, {
        'Version': '2012-10-17',
        'Statement': [
            {'Effect': 'Allow', 'Action': 'sns:ListTopics', 'Resource': '*'}]})

    # every topic of the account is listed, by its TopicArn alone
    members = list_topic_members(user_sns)
    assert_listed_by_arn_alone(members, arn1)
    assert_listed_by_arn_alone(members, arn2)
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.get_topic_attributes(TopicArn=arn1)

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_user_list_topics_with_get_topic_attributes_on_one(iam_root, sns):
    arn1 = create_topic_with_attributes(sns)
    arn2 = create_topic_with_attributes(sns)

    _, user_sns = create_account_user_sns(iam_root, {
        'Version': '2012-10-17',
        'Statement': [
            {'Effect': 'Allow', 'Action': 'sns:ListTopics', 'Resource': '*'},
            {'Effect': 'Allow', 'Action': 'sns:GetTopicAttributes', 'Resource': arn1}]})

    # the attributes of a topic are listed where GetTopicAttributes gives them
    members = list_topic_members(user_sns)
    assert_listed_with_attributes(members, arn1)
    assert_listed_by_arn_alone(members, arn2)
    response = user_sns.get_topic_attributes(TopicArn=arn1)
    assert response['Attributes']['OpaqueData'] == 'opaque-data'
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.get_topic_attributes(TopicArn=arn2)

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_user_list_topics_with_get_topic_attributes_denied(iam_root, sns):
    arn1 = create_topic_with_attributes(sns)
    arn2 = create_topic_with_attributes(sns)

    _, user_sns = create_account_user_sns(iam_root, {
        'Version': '2012-10-17',
        'Statement': [
            {'Effect': 'Allow', 'Action': 'sns:*', 'Resource': '*'},
            {'Effect': 'Deny', 'Action': 'sns:GetTopicAttributes', 'Resource': arn2}]})

    members = list_topic_members(user_sns)
    assert_listed_with_attributes(members, arn1)
    assert_listed_by_arn_alone(members, arn2)
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.get_topic_attributes(TopicArn=arn2)

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_user_list_topics_with_topic_policy_deny(iam_root, sns):
    arn1 = create_topic_with_attributes(sns)
    arn2 = create_topic_with_attributes(sns)

    user_arn, user_sns = create_account_user_sns(iam_root, {
        'Version': '2012-10-17',
        'Statement': [
            {'Effect': 'Allow', 'Action': 'sns:*', 'Resource': '*'}]})
    policy = json.dumps({
        'Version': '2012-10-17',
        'Statement': [{
            'Effect': 'Deny',
            'Principal': {'AWS': user_arn},
            'Action': 'sns:GetTopicAttributes',
            'Resource': arn2
            }]
        })
    sns.set_topic_attributes(TopicArn=arn2, AttributeName='Policy', AttributeValue=policy)

    members = list_topic_members(user_sns)
    assert_listed_with_attributes(members, arn1)
    assert_listed_by_arn_alone(members, arn2)
    with pytest.raises(user_sns.exceptions.AuthorizationErrorException):
        user_sns.get_topic_attributes(TopicArn=arn2)

@pytest.mark.iam_account
@pytest.mark.sns
def test_account_root_list_topics_with_attributes(sns):
    arn1 = create_topic_with_attributes(sns)
    arn2 = create_topic_with_attributes(sns)

    members = list_topic_members(sns)
    assert_listed_with_attributes(members, arn1)
    assert_listed_with_attributes(members, arn2)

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
