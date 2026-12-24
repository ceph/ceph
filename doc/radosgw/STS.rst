=============
 STS in Ceph
=============

Secure Token Service is a web service in AWS that returns a set of temporary security credentials for authenticating federated users.
The link to official AWS documentation can be found here: https://docs.aws.amazon.com/STS/latest/APIReference/Welcome.html.

Ceph Object Gateway implements a subset of STS APIs that provide temporary credentials for identity and access management.
These temporary credentials can be used to make subsequent S3 calls which will be authenticated by the STS engine in Ceph Object Gateway.
Permissions of the temporary credentials can be further restricted via an IAM policy passed as a parameter to the STS APIs.

.. toctree::
   :maxdepth: 1

   Role <role>
   OpenID Connect Provider <oidc>
   Keycloak <keycloak>
   Session Tags <session-tags>
   STS Lite <STSLite>

STS REST APIs
=============

The following STS REST APIs have been implemented in Ceph Object Gateway:

#. AssumeRole: Returns a set of temporary credentials that can be used for 
   cross-account access. The temporary credentials will have permissions that are
   allowed by both - permission policies attached with the Role and policy attached
   with the AssumeRole API.

   Parameters:
    **RoleArn** (String/ Required): ARN of the Role to Assume.

    **RoleSessionName** (String/ Required): An Identifier for the assumed role
    session.

    **Policy** (String/ Optional): An IAM Policy in JSON format.

    **DurationSeconds** (Integer/ Optional): The duration in seconds of the session.
    Its default value is 3600.

    **ExternalId** (String/ Optional): A unique ID that might be used when a role is
    assumed in another account.

    **SerialNumber** (String/ Optional): The ID number of the MFA device associated
    with the user making the AssumeRole call.

    **TokenCode** (String/ Optional): The value provided by the MFA device, if the
    trust policy of the role being assumed requires MFA.

#. AssumeRoleWithWebIdentity: Returns a set of temporary credentials for users that
   have been authenticated by a web/mobile app by an OpenID Connect/OAuth 2.0 Identity Provider.
   Currently Keycloak has been tested and integrated with RGW.

   Parameters:
    **RoleArn** (String/ Required): ARN of the Role to Assume.

    **RoleSessionName** (String/ Required): An Identifier for the assumed role
    session.

    **Policy** (String/ Optional): An IAM Policy in JSON format.

    **DurationSeconds** (Integer/ Optional): The duration in seconds of the session.
    Its default value is 3600.

    **ProviderId** (String/ Optional): Fully qualified host component of the domain name
    of the IDP. Valid only for OAuth 2.0 tokens (not for OpenID Connect tokens).

    **WebIdentityToken** (String/ Required): The OpenID Connect/OAuth 2.0 token, which the
    application gets in return after authenticating its user with an IDP.

#. GetCallerIdentity: Returns details about the IAM user or role whose credentials are used to call the operation.

   Response:
    **Account** The account ID that owns or contains the calling entity.

    **Arn** The ARN associated with the calling entity.

    **UserId** The unique identifier of the calling entity (user or assumed role).

.. note:: No permissions are required to perform GetCallerIdentity.

Before invoking AssumeRoleWithWebIdentity, an OpenID Connect Provider entity (which the web application
authenticates with), needs to be created in RGW.

To check the signature of a token, RGW fetches the discovery document of the token's issuer
(``<URL of IDP>/.well-known/openid-configuration``) and then the key set at the document's ``jwks_uri``.
RGW reads at most 256 KiB of each document, and waits at most 5 seconds for the connection and 10 seconds
for the whole fetch; a longer or slower document makes AssumeRoleWithWebIdentity fail.

The trust between the IDP and the role is created by adding a condition to the role's trust policy, which
allows access only to applications which satisfy the given condition.
All claims of the JWT are supported in the condition of the role's trust policy.
An example of a policy that uses the 'aud' claim in the condition is of the form::

    '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":["arn:aws:iam:::oidc-provider/<URL of IDP>"]},"Action":["sts:AssumeRoleWithWebIdentity"],"Condition":{"StringEquals":{"<URL of IDP>:app_id":"<aud>"}}}]}'''

The ``app_id`` in the condition above must match the 'aud' claim of the incoming token.

An example of a policy that uses the 'sub' claim in the condition is of the form::

    "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Federated\":[\"arn:aws:iam:::oidc-provider/<URL of IDP>\"]},\"Action\":[\"sts:AssumeRoleWithWebIdentity\"],\"Condition\":{\"StringEquals\":{\"<URL of IDP> :sub\":\"<sub>\"\}\}\}\]\}"

Similarly, an example of a policy that uses 'azp' claim in the condition is of the form::

    "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Federated\":[\"arn:aws:iam:::oidc-provider/<URL of IDP>\"]},\"Action\":[\"sts:AssumeRoleWithWebIdentity\"],\"Condition\":{\"StringEquals\":{\"<URL of IDP> :azp\":\"<azp>\"\}\}\}\]\}"

A shadow user is created corresponding to every federated user. The user ID is derived from the ``sub`` field of the incoming web token.
The user is created in a separate namespace ``oidc`` such that the user ID doesn't clash with any other user IDs in RGW. The format of the user ID
is ``<tenant>$<user-namespace>$<sub>`` where ``user-namespace`` is ``oidc`` for users that authenticate with OIDC providers.

.. note:: For roles in :ref:`User Accounts <radosgw-account>`, resources created under the assumed role are owned by that account. No shadow users are created, and IAM policy does not match user principals in that shadow user format.

RGW now supports Session tags that can be passed in the web token to AssumeRoleWithWebIdentity call. More information related to Session Tags can be found here
:doc:`session-tags`.

STS Configuration
=================

The following configurable options have to be added for STS integration:

.. confval:: rgw_sts_key
.. confval:: rgw_s3_auth_use_sts

.. note:: The STS and S3 APIs co-exist in the same namespace, and both S3
   and STS APIs can be accessed via the same endpoint.

.. _rgw-sts-key:

Migrating the STS key
---------------------

Upgrading Ceph does not change an ``rgw_sts_key`` that is already configured.
The length of the key selects the encryption used for session tokens:

* A key of 16 characters uses AES-128-CBC.
* A key of 32 characters uses AES-256 with HMAC-SHA384 authentication.

To see the keys that are configured:

.. prompt:: bash #

   ceph config dump | grep rgw_sts_key

To migrate, generate a key of exactly 32 characters. For example:

.. prompt:: bash #

   openssl rand -base64 24

Set the new key on all gateways in all zones of the realm:

.. prompt:: bash #

   ceph config set client.rgw rgw_sts_key {key}

Gateways pick up the new key without a restart.

Session tokens issued with the old key stop working when the key changes.
Clients must request new temporary credentials.

Examples
========

#. In order to get the example to work, make sure that the user ``TESTER`` has
   the ``roles`` and ``oidc-provider`` capabilities assigned:

   .. prompt:: bash #

    radosgw-admin caps add --uid="TESTER" --caps="roles=*;oidc-provider=*"

#. The following is an example of the AssumeRole API call, which shows steps to create a role, assign a policy to it
   (that allows access to S3 resources), assuming a role to get temporary credentials and accessing S3 resources using
   those credentials. In this example, ``TESTER1`` assumes a role created by ``TESTER``, to access S3 resources owned by ``TESTER``,
   according to the permission policy attached to the role.

   .. code-block:: python

    import boto3

    iam_client = boto3.client('iam',
    aws_access_key_id=<access_key of TESTER>,
    aws_secret_access_key=<secret_key of TESTER>,
    endpoint_url=<IAM URL>,
    region_name=''
    )

    policy_document = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["arn:aws:iam:::user/TESTER1"]},"Action":["sts:AssumeRole"]}]}'''

    role_response = iam_client.create_role(
    AssumeRolePolicyDocument=policy_document,
    Path='/',
    RoleName='S3Access',
    )

    role_policy = '''{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::*"}}'''

    response = iam_client.put_role_policy(
    RoleName='S3Access',
    PolicyName='Policy1',
    PolicyDocument=role_policy
    )

    sts_client = boto3.client('sts',
    aws_access_key_id=<access_key of TESTER1>,
    aws_secret_access_key=<secret_key of TESTER1>,
    endpoint_url=<STS URL>,
    region_name='',
    )

    response = sts_client.assume_role(
    RoleArn=role_response['Role']['Arn'],
    RoleSessionName='Bob',
    DurationSeconds=3600
    )

    s3client = boto3.client('s3',
    aws_access_key_id = response['Credentials']['AccessKeyId'],
    aws_secret_access_key = response['Credentials']['SecretAccessKey'],
    aws_session_token = response['Credentials']['SessionToken'],
    endpoint_url=<S3 URL>,
    region_name='',)

    bucket_name = 'my-bucket'
    s3bucket = s3client.create_bucket(Bucket=bucket_name)
    resp = s3client.list_buckets()

#. The following is an example of AssumeRoleWithWebIdentity API call, where an external app that has users authenticated with
   an OpenID Connect/OAuth 2.0 IDP (Keycloak in this example), assumes a role to get back temporary credentials and access S3 resources
   according to permission policy of the role.

   .. code-block:: python

    import boto3

    iam_client = boto3.client('iam',
    aws_access_key_id=<access_key of TESTER>,
    aws_secret_access_key=<secret_key of TESTER>,
    endpoint_url=<IAM URL>,
    region_name=''
    )

    oidc_response = iam_client.create_open_id_connect_provider(
        Url=<URL of the OpenID Connect Provider>,
        ClientIDList=[
            <Client id registered with the IDP>
        ],
        ThumbprintList=[
            <Thumbprint of the IDP>
     ]
    )

    policy_document = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":["arn:aws:iam:::oidc-provider/localhost:8080/auth/realms/demo"]},"Action":["sts:AssumeRoleWithWebIdentity"],"Condition":{"StringEquals":{"localhost:8080/auth/realms/demo:app_id":"customer-portal"}}}]}'''
    role_response = iam_client.create_role(
    AssumeRolePolicyDocument=policy_document,
    Path='/',
    RoleName='S3Access',
    )

    role_policy = '''{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::*"}}'''

    response = iam_client.put_role_policy(
        RoleName='S3Access',
        PolicyName='Policy1',
        PolicyDocument=role_policy
    )

    sts_client = boto3.client('sts',
    aws_access_key_id=<access_key of TESTER1>,
    aws_secret_access_key=<secret_key of TESTER1>,
    endpoint_url=<STS URL>,
    region_name='',
    )

    response = sts_client.assume_role_with_web_identity(
    RoleArn=role_response['Role']['Arn'],
    RoleSessionName='Bob',
    DurationSeconds=3600,
    WebIdentityToken=<Web Token>
    )

    s3client = boto3.client('s3',
    aws_access_key_id = response['Credentials']['AccessKeyId'],
    aws_secret_access_key = response['Credentials']['SecretAccessKey'],
    aws_session_token = response['Credentials']['SessionToken'],
    endpoint_url=<S3 URL>,
    region_name='',)

    bucket_name = 'my-bucket'
    s3bucket = s3client.create_bucket(Bucket=bucket_name)
    resp = s3client.list_buckets()


#. The following is an example of GetCallerIdentity API call assuming a role, which shows steps to create a role, 
   assuming a role to get temporary credentials and getting caller identity using those credentials.

   .. code-block:: python

    import boto3
    import json

    USER_ID = 'tester'
    ACCESS_KEY = 'TESTER'
    SECRET_KEY = 'test123'
    ENDPOINT_URL = 'http://localhost:8000'
    REGION = 'us-east-1'

    ROLE_NAME = 'S3Access'
    ROLE_SESSION_NAME = 'Bob'
    DURATION_SECONDS = 3600

    iam_client = boto3.client('iam',
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        endpoint_url=ENDPOINT_URL,
        region_name=REGION
    )

    trust_policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": { "AWS": [f"arn:aws:iam:::user/{USER_ID}"] },
            "Action": ["sts:AssumeRole"]
        }]
    })

    role_response = iam_client.create_role(
        RoleName=ROLE_NAME,
        Path='/xxx/policy/',
        AssumeRolePolicyDocument=trust_policy
    )

    sts_client = boto3.client('sts',
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        endpoint_url=ENDPOINT_URL,
        region_name=REGION
    )

    response = sts_client.assume_role(
        RoleArn=role_response['Role']['Arn'],
        RoleSessionName=ROLE_SESSION_NAME,
        DurationSeconds=DURATION_SECONDS
    )
    creds = response['Credentials']

    session_sts = boto3.client('sts',
        aws_access_key_id=creds['AccessKeyId'],
        aws_secret_access_key=creds['SecretAccessKey'],
        aws_session_token=creds['SessionToken'],
        endpoint_url=ENDPOINT_URL,
        region_name=REGION
    )
    identity = session_sts.get_caller_identity()

#. The following is an example of GetCallerIdentity API call with user credentials

  .. code-block:: python

    import boto3

    sts = boto3.client('sts',
        aws_access_key_id=<access_key>,
        aws_secret_access_key=<secret_key>,
        endpoint_url='http://localhost:8000',
        region_name='us-east-1'
    )

    identity = sts.get_caller_identity()

How to obtain thumbprint of an OpenID Connect Provider IDP
==========================================================

#. Take the OpenID connect provider's URL and add ``/.well-known/openid-configuration``
   to it to get the URL to get the IDP's configuration document. For example, if the URL
   of the IDP is http://localhost:8000/auth/realms/quickstart, then the URL to get the
   document from is http://localhost:8000/auth/realms/quickstart/.well-known/openid-configuration

#. Use the following curl command to get the configuration document from the URL described
   in step 1:

   .. prompt:: bash $

      curl -k -v \
        -X GET \
        -H "Content-Type: application/x-www-form-urlencoded" \
        "http://localhost:8000/auth/realms/quickstart/.well-known/openid-configuration" \
      | jq .

#. From the response of step 2, use the value of "jwks_uri" to get the certificate of the IDP,
   using the following code:

   .. prompt:: bash $

      curl -k -v \
       -X GET \
       -H "Content-Type: application/x-www-form-urlencoded" \
       "http://$KC_SERVER/$KC_CONTEXT/realms/$KC_REALM/protocol/openid-connect/certs" \
      | jq .

#. Copy the result of ``x5c`` in the response above, in a file ``certificate.crt``, and add
   ``-----BEGIN CERTIFICATE-----`` at the beginning and ``-----END CERTIFICATE-----``
   at the end.

#. Use the following OpenSSL command to get the certificate thumbprint:

   .. prompt:: bash $

      openssl x509 -in certificate.crt -fingerprint -noout

#. The result of the above command in step 5, will be a SHA1 fingerprint, like the following::

    SHA1 Fingerprint=F7:D7:B3:51:5D:D0:D3:19:DD:21:9A:43:A9:EA:72:7A:D6:06:52:87

#. Remove the colons from the result above to get the final thumbprint which can be as input
   while creating the OpenID Connect Provider entity in IAM::

    F7D7B3515DD0D319DD219A43A9EA727AD6065287

Roles in RGW
============

More information for role manipulation can be found here
:doc:`role`.

OpenID Connect Provider in RGW
==============================

More information for OpenID Connect Provider entity manipulation
can be found here
:doc:`oidc`.

Keycloak integration with RGW
=============================

Steps for integrating RGW with Keycloak can be found here
:doc:`keycloak`.

STSLite
=======
STSLite has been built on STS, and documentation for the same can be found here
:doc:`STSLite`.