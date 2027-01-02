===============
Bucket Policies
===============

.. meta::
   :description: The subset of the S3 bucket policy language that the Ceph Object Gateway (RGW) supports: setting a policy with s3cmd, how policies and ACLs combine, the size limit, and the condition keys.
   :ceph-page-type: reference

The Ceph Object Gateway supports a subset of the Amazon S3 policy
language applied to buckets.


Creation and Removal
====================

Bucket policies are managed through standard S3 operations rather than
``radosgw-admin``.

For example, one may use ``s3cmd`` to set or delete a policy thus::

  $ cat > examplepol
  {
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"AWS": ["arn:aws:iam::usfolks:user/fred:subuser"]},
      "Action": "s3:PutObjectAcl",
      "Resource": [
        "arn:aws:s3:::happybucket/*"
      ]
    }]
  }

  $ s3cmd setpolicy examplepol s3://happybucket
  $ s3cmd delpolicy s3://happybucket


Bucket Policies and ACLs
========================

The Ceph Object Gateway evaluates a request against the bucket policy and any
identity policies before it checks ACLs. An explicit ``Deny`` in a policy
refuses the request, and an ``Allow`` grants it, whatever the ACLs say. Only
when no policy statement applies to the request does the gateway fall back to
the bucket and object ACLs. See :doc:`s3/authentication` for the ACL
permissions.

Users in an account work differently. Within one account, ACLs are not
consulted, and a policy must allow the request. A request from another
account must be allowed both by the requester's identity policies and by the
bucket policy or ACLs. See :ref:`radosgw-account-principals`.


.. _radosgw-platform-bucket-policy:

Platform Bucket Policy
======================

A storage operator can attach a second policy document to a bucket, the
*platform policy*. It works as a guardrail that the bucket owner cannot see
or change:

- It is managed only with ``radosgw-admin``. The S3 ``GetBucketPolicy``,
  ``PutBucketPolicy`` and ``DeleteBucketPolicy`` operations read and write
  only the user's bucket policy and never return or remove the platform
  policy.
- It may contain only ``Deny`` statements. ``radosgw-admin`` rejects a
  document that has an ``Allow`` statement or no statements.
- The gateway evaluates the platform policy **before** the user's bucket
  policy, identity policies, session policies and (when needed) ACLs. A
  matching platform ``Deny`` refuses the request even when a later policy
  layer would allow it. The platform policy never grants access.

For example, to stop the users of a bucket from changing who pays for
requests, and from deleting objects::

  $ cat > platform.json
  {
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:PutBucketRequestPayment",
      "Resource": "arn:aws:s3:::happybucket"
    }, {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:DeleteObject",
      "Resource": "arn:aws:s3:::happybucket/*"
    }]
  }

  $ radosgw-admin bucket platform-policy set --bucket=happybucket --infile=platform.json
  $ radosgw-admin bucket platform-policy get --bucket=happybucket
  $ radosgw-admin bucket platform-policy rm --bucket=happybucket

The policy document may also be passed inline with ``--policy-doc``. Use
``--tenant`` for a bucket that belongs to a tenant.

Notes:

- Requests from users with the ``admin`` flag and internal multisite/system
  requests skip the platform policy check so operators can repair buckets and
  metadata sync can proceed.
- The platform policy is stored with the bucket instance metadata
  (attribute ``user.rgw.platform-iam-policy``). In a multisite
  configuration, set it on the metadata master zone so that it replicates
  to the other zones.
- Lua scripts that read ``Request.Policy`` see only the user's bucket policy,
  not the platform policy.
- Server access logging grants access from the user bucket policy, then
  applies the platform policy. A platform ``Deny`` on ``s3:PutObject`` can
  block the logging service from writing log objects even when the user
  policy allows it.
- Operations that rely on ACL checks without calling the IAM policy
  evaluation path are not restricted by the platform policy.


Limitations
===========

See :ref:`Principals <radosgw-account-principals>` regarding
the interactions between policy Principals and User Accounts.

Bucket policies do not yet support string interpolation.

A bucket policy can be as large as ``rgw_max_put_param_size``, 1 MiB by
default. The gateway does not enforce Amazon S3's 20 KB limit.

For all requests, condition keys we support are:

- aws:CurrentTime
- aws:EpochTime
- aws:PrincipalType
- aws:Referer
- aws:SecureTransport
- aws:SourceIp
- aws:UserAgent
- aws:username

Request that authenticate with Keystone also include:

- keystone:role
- keystone:userid

We support certain S3 condition keys for bucket and object requests.

*Support for the following bucket-related operations was added in the Mimic
release of Ceph.*

Bucket Related Operations
~~~~~~~~~~~~~~~~~~~~~~~~~~

+-----------------------+----------------------+----------------+
| Permission            | Condition Keys       | Comments       |
+-----------------------+----------------------+----------------+
|                       | s3:x-amz-acl         |                |
|                       | s3:x-amz-grant-<perm>|                |
|s3:CreateBucket        | where perm is one of |                |
|                       | read/write/read-acp  |                |
|                       | write-acp/           |                |
|                       | full-control         |                |
+-----------------------+----------------------+----------------+
|                       | s3:prefix            |                |
|                       +----------------------+----------------+
| s3:ListBucket &       | s3:delimiter         |                |
|                       +----------------------+----------------+
| s3:ListBucketVersions | s3:max-keys          |                |
+-----------------------+----------------------+----------------+
| s3:PutBucketAcl       | s3:x-amz-acl         |                |
|                       | s3:x-amz-grant-<perm>|                |
+-----------------------+----------------------+----------------+

.. _tag_policy:

Object Related Operations
~~~~~~~~~~~~~~~~~~~~~~~~~~

+-----------------------------+---------------------------------------------------+-------------------+
|Permission                   |Condition Keys                                     | Comments          |
|                             |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|                             |s3:x-amz-acl & s3:x-amz-grant-<perm>               |                   |
|                             |                                                   |                   |
|                             +---------------------------------------------------+-------------------+
|                             |s3:x-amz-copy-source                               |                   |
|                             |                                                   |                   |
|                             +---------------------------------------------------+-------------------+
|                             |s3:x-amz-server-side-encryption                    |                   |
|                             |                                                   |                   |
|                             +---------------------------------------------------+-------------------+
|s3:PutObject                 |s3:x-amz-server-side-encryption-aws-kms-key-id     |                   |
|                             |                                                   |                   |
|                             +---------------------------------------------------+-------------------+
|                             |s3:x-amz-server-side-encryption-customer-algorithm |                   |
|                             |                                                   |                   |
|                             +---------------------------------------------------+-------------------+
|                             |s3:x-amz-metadata-directive                        |PUT & COPY to      |
|                             |                                                   |overwrite/preserve |
|                             |                                                   |metadata in COPY   |
|                             |                                                   |requests           |
|                             +---------------------------------------------------+-------------------+
|                             |s3:RequestObjectTag/<tag-key>                      |                   |
|                             |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|s3:PutObjectAcl              |s3:x-amz-acl & s3:x-amz-grant-<perm>               |                   |
|s3:PutObjectVersionAcl       |                                                   |                   |
|                             +---------------------------------------------------+-------------------+
|                             |s3:ExistingObjectTag/<tag-key>                     |                   |
|                             |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|                             |s3:RequestObjectTag/<tag-key>                      |                   |
|s3:PutObjectTagging &        +---------------------------------------------------+-------------------+
|s3:PutObjectVersionTagging   |s3:ExistingObjectTag/<tag-key>                     |                   |
|                             |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|s3:GetObject &               |s3:ExistingObjectTag/<tag-key>                     |                   |
|s3:GetObjectVersion          |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|s3:GetObjectAcl &            |s3:ExistingObjectTag/<tag-key>                     |                   |
|s3:GetObjectVersionAcl       |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|s3:GetObjectTagging &        |s3:ExistingObjectTag/<tag-key>                     |                   |
|s3:GetObjectVersionTagging   |                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+
|s3:DeleteObjectTagging &     |s3:ExistingObjectTag/<tag-key>                     |                   |
|s3:DeleteObjectVersionTagging|                                                   |                   |
+-----------------------------+---------------------------------------------------+-------------------+


Swift
=====

There is no way to set bucket policies under Swift, but bucket
policies that have been set govern Swift as well as S3 operations.

Swift credentials are matched against Principals specified in a policy
in a way specific to whatever backend is being used.
