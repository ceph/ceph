.. _quick-rgw:

==============================================
 Storing Objects with the Ceph Object Gateway
==============================================

.. meta::
   :description: Deploy a Ceph Object Gateway with cephadm, create an S3 user, and store and retrieve an object with the AWS CLI.
   :ceph-page-type: procedure

This procedure deploys a :term:`Ceph Object Gateway` (RGW), creates an
:term:`S3` user, and stores and retrieves an object with the AWS CLI. Use it
to try object storage on a new cluster. For day-to-day gateway management, see
:ref:`object-gateway`.

Prerequisites
=============

- A running Ceph cluster that is managed by cephadm and that reports
  ``HEALTH_OK``. :ref:`quick-start-cephadm` creates one.
- A client host that has version 2 of the `AWS CLI`_ installed and that can
  reach the cluster hosts over the network. The client can be a host of the
  Ceph cluster.

Procedure
=========

#. On a cluster host, inside ``cephadm shell``, deploy one gateway daemon.
   This example uses the service name ``rgw1701`` and port 8000:

   .. prompt:: bash #

      ceph orch apply rgw rgw1701 --placement=1 --port=8000

   The command prints ``Scheduled rgw.rgw1701 update...``.

#. Check that the daemon is running, and note the host that it runs on:

   .. prompt:: bash #

      ceph orch ps --daemon-type rgw

   When the daemon is ready, the ``STATUS`` column shows ``running`` and the
   ``PORTS`` column shows ``*:8000``. The ``HOST`` column shows the gateway
   host. The daemon can take a minute or two to start.

#. Create an S3 user. This example uses the user ID ``user1701``:

   .. prompt:: bash #

      radosgw-admin user create --uid=user1701 --display-name="User 1701"

   The command prints the user as JSON. Note the ``access_key`` and
   ``secret_key`` values in the ``keys`` list.

#. On the client host, outside ``cephadm shell`` (which does not have the AWS
   CLI), check that the gateway answers, replacing ``<host>`` with the name or
   the IP address of the gateway host:

   .. prompt:: bash $

      curl http://<host>:8000

   The gateway returns an XML ``ListAllMyBucketsResult`` document for the
   ``anonymous`` user.

#. Give the AWS CLI the keys of the user and a region:

   .. prompt:: bash $

      export AWS_ACCESS_KEY_ID=<access_key>
      export AWS_SECRET_ACCESS_KEY=<secret_key>
      export AWS_REGION=us-east-1

   With ``us-east-1``, the AWS CLI does not name a location when it creates a
   bucket. With another region, or with none, it names one, and the gateway
   refuses a location that it does not know.

#. Create a :term:`bucket<Bucket>`. This example uses the bucket name
   ``bucket1701``:

   .. prompt:: bash $

      aws --endpoint-url http://<host>:8000 s3 mb s3://bucket1701

   The command prints ``make_bucket: bucket1701``.

#. Create a small file and upload it to the bucket:

   .. prompt:: bash $

      echo "Hello, Ceph" > hello.txt
      aws --endpoint-url http://<host>:8000 s3 cp hello.txt s3://bucket1701/

   The second command prints ``upload: ./hello.txt to
   s3://bucket1701/hello.txt``.

#. Download the object to a new file:

   .. prompt:: bash $

      aws --endpoint-url http://<host>:8000 s3 cp s3://bucket1701/hello.txt hello-copy.txt

   The command prints ``download: s3://bucket1701/hello.txt to
   ./hello-copy.txt``.

Verification
============

- List the objects in the bucket:

  .. prompt:: bash $

     aws --endpoint-url http://<host>:8000 s3 ls s3://bucket1701

  The output shows ``hello.txt`` with a size of 12 bytes.

- Compare the downloaded file with the original:

  .. prompt:: bash $

     cmp hello.txt hello-copy.txt

  The command prints nothing when the files are the same.

Troubleshooting
===============

- If ``ceph orch ps --daemon-type rgw`` prints ``No daemons reported``, or
  the daemon is not ``running`` after a few minutes, run ``ceph health
  detail`` to see why. If the output says that the port is already in use,
  run the ``ceph orch apply rgw`` command again with another ``--port``. See
  also :doc:`cephadm troubleshooting </cephadm/troubleshooting>`.
- If ``curl`` cannot connect, or ``aws`` reports ``Could not connect to the
  endpoint URL``, check the host and the port in the output of ``ceph orch ps
  --daemon-type rgw``. Then check that no firewall between the client and the
  gateway host blocks the port.
- If ``aws s3 mb`` reports ``IllegalLocationConstraintException`` or
  ``InvalidLocationConstraint``, the AWS CLI is not using the region
  ``us-east-1``. Run ``export AWS_REGION=us-east-1`` in the shell that runs
  ``aws``, then create the bucket again.
- If ``aws`` reports ``InvalidAccessKeyId`` or ``SignatureDoesNotMatch``, the
  keys in ``AWS_ACCESS_KEY_ID`` and ``AWS_SECRET_ACCESS_KEY`` are not the keys
  of the user. Inside ``cephadm shell``, run ``radosgw-admin user info
  --uid=user1701`` to print them again.

Next Steps
==========

- Run more than one gateway, and put a load balancer in front of them. See
  :ref:`cephadm-deploy-rgw` and :ref:`orchestrator-haproxy-service-spec`.
- Manage users, keys, and quotas. See :ref:`radosgw-admin-guide`.
- Use the S3 API from an application. See :ref:`radosgw s3`.

Additional Resources
====================

- :ref:`object-gateway`
- :ref:`cephadm-deploy-rgw`
- :ref:`radosgw-admin-guide`

.. _AWS CLI: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html
