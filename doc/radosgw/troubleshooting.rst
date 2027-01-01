=================
 Troubleshooting
=================

.. meta::
   :description: Diagnose a Ceph Object Gateway (RGW) that will not start, HTTP request errors, a crashed radosgw process, blocked requests, Java S3 API errors, and numerous objects in the default.rgw.meta pool.
   :ceph-page-type: procedure


The Gateway Won't Start
=======================

``radosgw`` embeds its HTTP frontend (Beast by default; see
:ref:`rgw_frontends`). It does not run behind a separate Apache or NGINX
process.

If the gateway will not start (no running ``radosgw`` process), check:

* The daemon log under ``/var/log/ceph`` for frontend bind failures (for
  example a port already in use) or authentication/keyring errors.
* That ``rgw_frontends`` is set to a supported frontend such as
  ``beast port=8080``. The old FastCGI frontend is no longer available.
* For a leftover admin socket (``.asok``) under ``/var/run/ceph`` from a
  previous run as a different user. If the socket file exists and there is
  no process holding it, remove the stale ``.asok`` and start the daemon
  again.

On systemd-based deployments, inspect the unit status for more detail::

  systemctl status ceph-radosgw@rgw.`hostname -s`
  journalctl -u ceph-radosgw@rgw.`hostname -s`

.. _rgw_troubleshooting_http_errors:

HTTP Request Errors
===================

Start with the ``radosgw`` daemon log under ``/var/log/ceph`` (for example
``ceph-client.rgw.*.log``). If you terminate TLS or HTTP in front of the
daemon (for example NGINX or HAProxy), check both the proxy access/error logs
and the gateway logs.

A 5xx response usually means the embedded frontend accepted the HTTP request
but the gateway failed while handling it, or that no healthy ``radosgw``
process is listening on the configured endpoint. Confirm the gateway service
is running (see :ref:`rados-operating-daemons`) and that clients are connecting
to the Beast port configured in ``rgw_frontends``. While the daemon is up,
``ceph --admin-daemon <socket> help`` lists in-process diagnostics (see below).

When ops logging is enabled, compare the RGW ops log ``error_code`` and
``error_ret`` fields with the ``radosgw`` daemon line ``op status=`` for the
same ``trans_id``. See :doc:`ops-log` for field meanings and RGW-specific error
codes (e.g. ``ConnectionReset`` vs ``UnknownError`` behind a proxy 502).

Crashed ``radosgw`` process
===========================

If the ``radosgw`` process dies, clients typically see connection
failures or HTTP 5xx responses from the gateway itself. Restart the gateway
service (see :ref:`rados-operating-daemons`) to restore availability.

To diagnose the crash, check the log in ``/var/log/ceph`` and/or the core
file (if one was generated). The daemon admin socket (see below) is only
available while the process is running.


Blocked ``radosgw`` Requests
============================

If some (or all) radosgw requests appear to be blocked, you can get
some insight into the internal state of the ``radosgw`` daemon via
its admin socket.  By default, there will be a socket configured to
reside in ``/var/run/ceph``, with a file name that includes the daemon
name, process ID and context ID, and the daemon can be queried with::

 ceph daemon /var/run/ceph/ceph-client.rgw.{name}.{pid}.{cctid}.asok help
 
 help                list available commands
 objecter_requests   show in-progress osd requests
 perfcounters_dump   dump perfcounters value
 perfcounters_schema dump perfcounters schema
 version             get protocol version

Of particular interest::

 ceph daemon /var/run/ceph/ceph-client.rgw.{name}.{pid}.{cctid}.asok objecter_requests
 ...

will dump information about current in-progress requests with the
RADOS cluster.  This allows one to identify if any requests are blocked
by a non-responsive OSD.  For example, one might see::

  { "ops": [
        { "tid": 1858,
          "pg": "2.d2041a48",
          "osd": 1,
          "last_sent": "2012-03-08 14:56:37.949872",
          "attempts": 1,
          "object_id": "fatty_25647_object1857",
          "object_locator": "@2",
          "snapid": "head",
          "snap_context": "0=[]",
          "mtime": "2012-03-08 14:56:37.949813",
          "osd_ops": [
                "write 0~4096"]},
        { "tid": 1873,
          "pg": "2.695e9f8e",
          "osd": 1,
          "last_sent": "2012-03-08 14:56:37.970615",
          "attempts": 1,
          "object_id": "fatty_25647_object1872",
          "object_locator": "@2",
          "snapid": "head",
          "snap_context": "0=[]",
          "mtime": "2012-03-08 14:56:37.970555",
          "osd_ops": [
                "write 0~4096"]}],
  "linger_ops": [],
  "pool_ops": [],
  "pool_stat_ops": [],
  "statfs_ops": []}

In this dump, two requests are in progress.  The ``last_sent`` field is
the time the RADOS request was sent.  If this is a while ago, it suggests
that the OSD is not responding.  For example, for request 1858, you could
check the OSD status with::

 ceph pg map 2.d2041a48
 
 osdmap e9 pg 2.d2041a48 (2.0) -> up [1,0] acting [1,0]

This tells us to look at ``osd.1``, the primary copy for this PG::

 ceph daemon osd.1 ops
 { "num_ops": 651,
  "ops": [
        { "description": "osd_op(client.4124.0:1858 fatty_25647_object1857 [write 0~4096] 2.d2041a48)",
          "received_at": "1331247573.344650",
          "age": "25.606449",
          "flag_point": "waiting for sub ops",
          "client_info": { "client": "client.4124",
              "tid": 1858}},
 ...

The ``flag_point`` field indicates that the OSD is currently waiting
for replicas to respond, in this case ``osd.0``.


Java S3 API Troubleshooting
===========================


Peer Not Authenticated
----------------------

You may receive an error that looks like this:: 

     [java] INFO: Unable to execute HTTP request: peer not authenticated

The Java SDK for S3 requires a valid certificate from a recognized certificate
authority, because it uses HTTPS by default. If you are just testing the Ceph
Object Storage services, you can resolve this problem in a few ways:  

#. Prepend the IP address or hostname with ``http://``. For example, change this::

	conn.setEndpoint("myserver");

   To:: 

	conn.setEndpoint("http://myserver")

#. After setting your credentials, add a client configuration and set the 
   protocol to ``Protocol.HTTP``. :: 

			AWSCredentials credentials = new BasicAWSCredentials(accessKey, secretKey);
			
			ClientConfiguration clientConfig = new ClientConfiguration();
			clientConfig.setProtocol(Protocol.HTTP);
			
			AmazonS3 conn = new AmazonS3Client(credentials, clientConfig);



405 MethodNotAllowed
--------------------

If you receive a 405 error, check to see if you have the S3 subdomain set up correctly.
You must have a wildcard in your DNS record for subdomain functionality
to work properly.

Also, check to ensure that the default site is disabled. ::

     [java] Exception in thread "main" Status Code: 405, AWS Service: Amazon S3, AWS Request ID: null, AWS Error Code: MethodNotAllowed, AWS Error Message: null, S3 Extended Request ID: null
  
  
  
Numerous objects in default.rgw.meta pool
=========================================

Clusters created prior to *jewel* have a metadata archival feature enabled by default, using the ``default.rgw.meta`` pool.
This archive keeps all old versions of user and bucket metadata, resulting in large numbers of objects in the ``default.rgw.meta`` pool.

Disabling the Metadata Heap
---------------------------

Users who want to disable this feature going forward should set the ``metadata_heap`` field to an empty string ``""``::

  $ radosgw-admin zone get --rgw-zone=default > zone.json
  [edit zone.json, setting "metadata_heap": ""]
  $ radosgw-admin zone set --rgw-zone=default --infile=zone.json
  $ radosgw-admin period update --commit

This will stop new metadata from being written to the ``default.rgw.meta`` pool, but does not remove any existing objects or pool.

Cleaning the Metadata Heap Pool
-------------------------------

Clusters created prior to *jewel* normally use ``default.rgw.meta`` only for the metadata archival feature.

However, from *luminous* onwards, radosgw uses :ref:`Pool Namespaces <radosgw-pool-namespaces>` within ``default.rgw.meta`` for an entirely different purpose, that is, to store ``user_keys`` and other critical metadata.

Users should check zone configuration before proceeding any cleanup procedures::

  $ radosgw-admin zone get --rgw-zone=default | grep default.rgw.meta
  [should not match any strings]

Having confirmed that the pool is not used for any purpose, users may safely delete all objects in the ``default.rgw.meta`` pool, or optionally, delete the entire pool itself.
