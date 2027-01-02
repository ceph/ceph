.. _radosgw-notifications:

====================
Bucket Notifications
====================

.. versionchanged:: Squid
   A new "v2" format for Topic and Notification metadata can be enabled with
   the :ref:`feature_notification_v2` zone feature.
   Enabling this feature after an upgrade from an older version will trigger
   migration of the existing Topic and Notification metadata.
   In a greenfield deployment, the new format will be used.
   The new format allows for the data to be synced between zones in the zonegroup.

.. contents::

Bucket notifications provide a mechanism for sending information out of radosgw
when certain events happen on the bucket. Notifications can be sent to HTTP
endpoints, AMQP0.9.1 endpoints, and Kafka endpoints.

A user can create topics. A topic entity is defined by its name and is "per
tenant". A user can associate its topics (via notification configuration) only
with buckets it owns.

A notification entity must be created in order to send event notifications for
a specific bucket. A notification entity can be created either for a subset
of event types or for all "Removed" and "Created" event types (which is the default). The
notification may also filter out events based on matches of the prefixes and
suffixes of (1) the keys, (2) the metadata attributes attached to the object,
or (3) the object tags. Regular expression matching can also be used on these
to create filters. Notifications and topics have a many-to-many relationship.
A topic can receive multiple notifications and a notification could be delivered
to multiple topics.

REST API has been defined so as to provide configuration and control interfaces
for the bucket notification mechanism.

.. toctree::
   :maxdepth: 1

   S3 Bucket Notification Compatibility <s3-notification-compatibility>

.. note:: To enable bucket notifications API, :confval:`rgw_enable_apis`
   should contain ``notifications``.

Notification Reliability
------------------------

Notifications can be sent synchronously or asynchronously. This section
describes the latency and reliability that you should expect for synchronous
and asynchronous notifications.

Synchronous Notifications
~~~~~~~~~~~~~~~~~~~~~~~~~

Notifications can be sent synchronously, as part of the operation that
triggered them. In this mode, the operation is acknowledged (acked) only after
the notification is sent to the topic's configured endpoint. This means that
the round trip time of the notification (the time it takes to send the
notification to the topic's endpoint plus the time it takes to receive the
acknowledgement) is added to the latency of the operation itself.

.. note:: The original triggering operation is considered successful even if
   the notification fails with an error, cannot be delivered, or times out.

Asynchronous Notifications
~~~~~~~~~~~~~~~~~~~~~~~~~~

Notifications can be sent asynchronously. They are committed into persistent
storage and then asynchronously sent to the topic's configured endpoint.
The notification will be committed to persistent storage only if the triggering
operation was successful.
In this case, the only latency added to the original operation is the latency
added when the notification is committed to persistent storage.
If the endpoint of the topic to which the notification is sent is not available for a long
period of time, the persistent storage allocated for this topic will eventually fill up.
When this happens the triggering operations will fail with ``503 Service Unavailable``,
which tells the client that it may retry later.

.. note:: If the notification fails with an error, cannot be delivered, or
   times out, it is retried until it is successfully acknowledged.
   Control retry and retention with the topic attributes ``time_to_live``,
   ``max_retries``, and ``retry_sleep_duration`` (see `Create a Topic`_).
   Those attributes default to these global settings (``0`` means indefinite
   retention / retries / no delay between retries):

   .. confval:: rgw_topic_persistency_time_to_live
   .. confval:: rgw_topic_persistency_max_retries
   .. confval:: rgw_topic_persistency_sleep_duration

.. tip:: To minimize the latency added by asynchronous notification, we
   recommend placing the "log" pool on fast media. To move only the
   notification queues to a pool on fast media, see
   :ref:`radosgw-notif-pool-move`.

.. _Persistent bucket notifications:

Persistent bucket notifications are managed by the following central configuration options:

.. confval:: rgw_bucket_persistent_notif_num_shards
.. confval:: rgw_topic_ownership_update_period

.. note:: When a topic is created during a Ceph upgrade, per-key reordering of notifications may
   happen on any bucket mapped to that topic.
   
.. note:: Persistent topics that were created on a radosgw that does not support sharding will be treated as single-shard topics.

.. tip:: It is also recommended that you avoid modifying or deleting topics created during 
   upgrades, as this might result in orphan RADOS objects that will not be deleted when the topic is deleted.


.. _radosgw-notif-pool-move:

Moving the Persistent Notification Queues to Another Pool
---------------------------------------------------------

The queues of persistent topics are stored in the zone's ``notif_pool``. By
default, this is the ``notif`` namespace of the zone's log pool, for example
``default.rgw.log:notif``. To move the queues to another pool, for example a
pool on faster media, copy the objects in this namespace to the new pool and
then set ``notif_pool`` to the new pool.

Every RGW in the zone must be stopped for the whole move, so the zone serves no
S3 requests until the move is done:

- An RGW opens ``notif_pool`` when it starts and, if the zone is part of a
  realm, again when a period commit makes it reload its configuration. A
  running RGW therefore keeps using the old pool until it restarts or, in a
  realm, switches to the new pool at the next period commit, whether or not
  the queues have been copied.
- A running RGW changes the queue objects whenever an S3 request triggers a
  notification, and also when it sends queued notifications, even if no client
  sends requests. A change made while the objects are being copied is lost, so
  notifications can be lost or sent twice.

Notifications that are already in the queues when the RGWs stop are copied
with the queues and are sent after the RGWs start.

The new pool must be a replicated pool, because the list of queues is stored in
omap, which erasure-coded pools do not support.

The following example moves the queues of the zone ``default`` from
``default.rgw.log:notif`` to the ``notif`` namespace of the pool ``mypool``:

#. Create ``mypool`` as a replicated pool if it does not already exist, and
   enable the ``rgw`` application on it:

   .. prompt:: bash #

      ceph osd pool create mypool
      ceph osd pool application enable mypool rgw

#. Stop every RGW in the zone. If cephadm manages the RGWs, stop each RGW
   service of the zone:

   .. prompt:: bash #

      ceph orch stop <service-name>

   ``ceph orch ls rgw`` lists the RGW service names, for example
   ``rgw.myzone``. Run ``ceph orch ps --daemon-type rgw`` and make sure that
   every RGW in the zone is stopped.

#. List the objects in the old namespace, and copy each of them to the new
   pool:

   .. code-block:: bash

      rados -p default.rgw.log -N notif ls | sort > notif-objects.txt
      while IFS= read -r obj; do
          rados -p default.rgw.log -N notif cp "$obj" \
              --target-pool mypool --target-nspace notif || echo "FAILED: $obj"
      done < notif-objects.txt

   ``rados cp`` copies each object's data, extended attributes, and omap. Do
   not use ``rados export`` and ``rados import`` for this: ``rados export``
   ignores ``-N`` and exports every namespace in the pool.

#. Verify the copy. The ``diff`` command prints nothing if every object was
   copied, and the two lists of queues must be the same:

   .. prompt:: bash #

      rados -p mypool -N notif ls | sort | diff notif-objects.txt -
      rados -p default.rgw.log -N notif listomapkeys queues_list_object
      rados -p mypool -N notif listomapkeys queues_list_object

#. Set ``notif_pool`` to the new pool. ``radosgw-admin zone modify`` has no
   option for it, so get the zone's configuration:

   .. prompt:: bash #

      radosgw-admin zone get --rgw-zone=default > zone.json

   In ``zone.json``, change ``"notif_pool": "default.rgw.log:notif"`` to
   ``"notif_pool": "mypool:notif"``, and then load the file:

   .. prompt:: bash #

      radosgw-admin zone set --rgw-zone=default --infile=zone.json

   If the zone is part of a realm, also commit the change to the period:

   .. prompt:: bash #

      radosgw-admin period update --commit

#. Start the RGWs. If cephadm manages them, start each RGW service of the
   zone:

   .. prompt:: bash #

      ceph orch start <service-name>

#. For each persistent topic (``radosgw-admin topic list`` lists the topics),
   make sure that ``radosgw-admin topic stats`` reports its queue, and that new
   notifications reach the topic's endpoint:

   .. prompt:: bash #

      radosgw-admin topic stats --topic={topic-name} [--tenant={tenant}]

#. When the RGWs are using the new pool, remove the old copies:

   .. code-block:: bash

      while IFS= read -r obj; do
          rados -p default.rgw.log -N notif rm "$obj"
      done < notif-objects.txt


Topic Management via CLI
------------------------

Fetch the configuration of all topics associated with tenants by running the
following command:

.. prompt:: bash #

   radosgw-admin topic list [--tenant={tenant}] [--uid={user}]


Fetch the configuration of a specific topic by running the following command:

.. prompt:: bash #

   radosgw-admin topic get --topic={topic-name} [--tenant={tenant}]


Remove a topic by running the following command:

.. prompt:: bash #

   radosgw-admin topic rm --topic={topic-name} [--tenant={tenant}]

Fetch persistent topic stats (i.e. reservations, entries and size) by running
the following command:

.. prompt:: bash #

   radosgw-admin topic stats --topic={topic-name} [--tenant={tenant}]

The command also reports, for each queue shard of the topic, the radosgw that
currently owns it and the time at which that ownership expires. A shard that is
not owned by any radosgw is reported without an owner.

Dump (in JSON format) the pending bucket notifications of a persistent topic
by running the following command:

.. prompt:: bash #

   radosgw-admin topic dump --topic={topic-name} [--tenant={tenant}] [--max-entries={max-entries}] [--marker={marker}]

At most ``max-entries`` notifications are returned. If more are pending, the
result has ``truncated`` set to ``true`` and holds the ``marker`` from which the
next command should continue. The ``marker`` is the one reported by the previous
dump, and is rejected if it does not refer to a position in the queue. If
``max-entries`` is not given, all pending notifications are dumped.


Notification Performance Statistics
-----------------------------------

- ``persistent_topic_size``: Queue size in bytes
- ``persistent_topic_len``: Shows how many notifications are currently waiting
  in the queue
- ``pubsub_push_ok``: A running counter, for all notifications, of events
  successfully pushed to their endpoints
- ``pubsub_push_fail``: A running counter, for all notifications, of events
  that failed to be pushed to their endpoints
- ``pubsub_push_pending``: The gauge value of events pushed to an endpoint but
  not acked or nacked yet: this does not include the notifications waiting in
  the persistent queue. Only the notifications that are in flight in both
  persistent and non-persistent cases are counted.

.. note::

    ``pubsub_event_lost`` is incremented per event on each notification, but
    ``pubsub_push_ok`` and ``pubsub_push_fail`` are incremented per push action
    on each notification.

Configuration Options
---------------------

The following are the main global settings for bucket notifications
(Kafka, HTTP, and persistent delivery). Persistency retry defaults are
documented in the note above. Queue sharding and ownership refresh are
listed under `Persistent bucket notifications`_
(:confval:`rgw_bucket_persistent_notif_num_shards`,
:confval:`rgw_topic_ownership_update_period`).

HTTP
~~~~

.. confval:: rgw_http_notif_message_timeout
.. confval:: rgw_http_notif_connection_timeout
.. confval:: rgw_http_notif_max_inflight

Kafka
~~~~~

Supported broker versions: Kafka 3.9 and Kafka 4.x. Both Zookeeper-based
(3.x) and KRaft (4.x) brokers are supported.

After recovering from a broker failure, a persistent topic will try
to resend all notifications in batches. If the topic is configured on
the broker with a segment size smaller than our default (1MB), sending
the messages would fail. If we know that we have such segment size
configuration, we should send smaller batches using:

.. confval:: rgw_kafka_max_batch_size

Default Kerberos service name to be used for Kafka SASL/GSSAPI:

.. confval:: rgw_kafka_sasl_kerberos_service_name

The following options set how long RGW tries to deliver each message, when it
closes an idle connection to a broker, and how long it waits for replies from
brokers:

.. confval:: rgw_kafka_message_timeout
.. confval:: rgw_kafka_connection_idle
.. confval:: rgw_kafka_sleep_timeout

Security
~~~~~~~~

When a notification endpoint requires secrets (for example a password) over
plain HTTP, topic creation is rejected unless this option is enabled. Prefer
HTTPS, or use this only on a trusted private network:

.. confval:: rgw_allow_notification_secrets_in_cleartext

Topic naming and publish-policy options used by the REST API are documented
under `Create a Topic`_.

Bucket Notification REST API
----------------------------

Topics
~~~~~~

.. note::

    In all topic actions, the parameters are URL-encoded and sent in the
    message body using this content type:
    ``application/x-www-form-urlencoded``.


.. _Create a Topic:

Create a Topic
``````````````

This creates a new topic. Provide the topic with push endpoint parameters,
which will be used later when a notification is created. A response is
generated. A successful response includes the topic's `ARN`_
(the "Amazon Resource Name", a unique identifier used to reference the topic).
To update a topic, use the same command that you used to create it (but when
updating, use the name of an existing topic and different endpoint values).
The update replaces all of the topic's attributes, including its policy, with
the values in the request, and makes the user who sends it the owner of the
topic (for a user of an account, the owner is the account). Another user can
update the topic this way when the topic's policy allows that
user ``sns:CreateTopic``, or when that user has the admin flag. If the update
changes the owner, the bucket notifications that were configured with the topic
stop delivering to it until they are configured again. To change an attribute
and keep the owner, use ``SetTopicAttributes``. A user
allowed ``sns:CreateTopic`` or ``sns:SetTopicAttributes`` on a topic can change
its endpoint and its policy.
Topic names must contain only alphanumeric characters, hyphens, and underscores,
and must be between 1 and 256 characters long. To relax these requirements, use:

.. confval:: rgw_relaxed_topic_names

.. tip:: Any notification already associated with the topic must be re-created
   in order for the topic to update.

::

   POST

   Action=CreateTopic
   &Name=<topic-name>
   [&Attributes.entry.1.key=amqp-exchange&Attributes.entry.1.value=<exchange>]
   [&Attributes.entry.2.key=amqp-ack-level&Attributes.entry.2.value=none|broker|routable]
   [&Attributes.entry.3.key=verify-ssl&Attributes.entry.3.value=true|false]
   [&Attributes.entry.4.key=kafka-ack-level&Attributes.entry.4.value=none|broker]
   [&Attributes.entry.5.key=use-ssl&Attributes.entry.5.value=true|false]
   [&Attributes.entry.6.key=ca-location&Attributes.entry.6.value=<file path>]
   [&Attributes.entry.7.key=OpaqueData&Attributes.entry.7.value=<opaque data>]
   [&Attributes.entry.8.key=push-endpoint&Attributes.entry.8.value=<endpoint>]
   [&Attributes.entry.9.key=persistent&Attributes.entry.9.value=true|false]
   [&Attributes.entry.10.key=cloudevents&Attributes.entry.10.value=true|false]
   [&Attributes.entry.11.key=mechanism&Attributes.entry.11.value=<mechanism>]
   [&Attributes.entry.12.key=time_to_live&Attributes.entry.12.value=<seconds to live>]
   [&Attributes.entry.13.key=max_retries&Attributes.entry.13.value=<retries number>]
   [&Attributes.entry.14.key=retry_sleep_duration&Attributes.entry.14.value=<sleep seconds>]
   [&Attributes.entry.15.key=Policy&Attributes.entry.15.value=<policy-JSON-string>]
   [&Attributes.entry.16.key=user-name&Attributes.entry.16.value=<user-name-string>]
   [&Attributes.entry.17.key=password&Attributes.entry.17.value=<password-string>]
   [&Attributes.entry.18.key=kafka-brokers&Attributes.entry.18.value=<kafka-broker-list>]
   [&Attributes.entry.19.key=ssl-certificate-location&Attributes.entry.19.value=<file path>]
   [&Attributes.entry.20.key=ssl-key-location&Attributes.entry.20.value=<file path>]
   [&Attributes.entry.21.key=ssl-key-password&Attributes.entry.21.value=<password-string>]
   [&Attributes.entry.22.key=sasl-kerberos-service-name&Attributes.entry.22.value=<kerberos-service-name>]
   [&Attributes.entry.23.key=sasl-kerberos-principal&Attributes.entry.23.value=<kerberos-principal>]
   [&Attributes.entry.24.key=sasl-kerberos-keytab&Attributes.entry.24.value=<kerberos-keytab-path>]
   [&Attributes.entry.25.key=ca-cert&Attributes.entry.25.value=<PEM encoded CA certificate>]

Request parameters:

- ``push-endpoint``: This is the URI of an endpoint to send push notifications to.
- ``OpaqueData``: Opaque data is set in the topic configuration and added to all
  notifications that are triggered by the topic.
- ``persistent``: This indicates whether notifications to this endpoint are
  persistent (=asynchronous) or not persistent. (This is "false" by default.)
- ``time_to_live``: This will limit the time (in seconds) to retain the notifications.
  Default value is taken from :confval:`rgw_topic_persistency_time_to_live`.
  Providing a value overrides the global value.
  Zero value means infinite time to live.
- ``max_retries``: This will limit the max retries before expiring notifications.
  Default value is taken from :confval:`rgw_topic_persistency_max_retries`.
  Providing a value overrides the global value.
  Zero value means infinite retries.
- ``retry_sleep_duration``: This will control the frequency of retrying the notifications.
  Default value is taken from :confval:`rgw_topic_persistency_sleep_duration`.
  Providing a value overrides the global value.
  Zero value mean there is no delay between retries.
- ``Policy``: This will control who can access the topic in addition to the owner of the topic.
  The policy passed needs to be a JSON string similar to bucket policy.
  For example, one can send a policy string as follows::

    {
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Principal": {"AWS": ["arn:aws:iam::usfolks:user/fred:subuser"]},
        "Action": ["sns:GetTopicAttributes","sns:Publish"],
        "Resource": ["arn:aws:sns:default::mytopic"]
      }]
    }

  Currently, we support only the following actions:

  - ``sns:GetTopicAttributes``:  To list or get existing topics
  - ``sns:SetTopicAttributes``:  To set attributes for the existing topic
  - ``sns:DeleteTopic``:         To delete the existing topic
  - ``sns:Publish``:             To be able to create/subscribe notification on existing topic
  - ``sns:CreateTopic``:         To update the existing topic with CreateTopic

  For backward compatibility, if a topic has no policy, then users other than
  its owner can still create notifications that publish to it, unless they are
  :ref:`account users <radosgw-account>`. To require that ``sns:Publish`` be
  granted to them by a policy, enable:

  .. confval:: rgw_topic_require_publish_policy

- HTTP endpoint

 - URI: ``http[s]://<fqdn>[:<port]``
 - ``port``: This defaults to 80 for HTTP and 443 for HTTPS.
 - ``verify-ssl``: This indicates whether the server certificate is validated by
   the client. (This is "true" by default.)
 - ``cloudevents``: This indicates whether the HTTP header should contain
   attributes according to the `S3 CloudEvents Spec`_. (This is "false" by
   default.)

- AMQP0.9.1 endpoint

 - URI: ``amqp[s]://[<user>:<password>@]<fqdn>[:<port>][/<vhost>]``
 - ``user``/``password``: This defaults to "guest/guest".

   This must be provided only over HTTPS. Topic creation
   requests will otherwise be rejected.
 - ``port``: This defaults to 5672 for unencrypted connections and 5671 for
   SSL-encrypted connections.
 - ``vhost``: This defaults to "/".
 - ``verify-ssl``: This indicates whether the server certificate is validated by
   the client. (This is "true" by default.)
 - If ``ca-location`` is provided and a secure connection is used, the
   specified CA will be used to authenticate the broker. The default CA will
   not be used.
 - ``amqp-exchange``: The exchanges must exist and must be able to route messages
   based on topics. This parameter is mandatory.
 - ``amqp-ack-level``: No end2end acking is required. Messages may persist in the
   broker before being delivered to their final destinations. Three ack methods
   exist:

  - ``none``: The message is considered "delivered" if it is sent to the broker.
  - ``broker``: The message is considered "delivered" if it is acked by the broker (default).
  - ``routable``: The message is considered "delivered" if the broker can route to a consumer.

.. tip:: The topic-name (see :ref:`Create a Topic`) is used for the
   AMQP topic ("routing key" for a topic exchange).

.. tip:: For Kafka, the same topic name is used as the message key sent to the
   broker (similar to the AMQP routing key).

- Kafka endpoint

 - URI: ``kafka://[<user>:<password>@]<fqdn>[:<port]``
 - ``use-ssl``: If this is set to "true", a secure connection is used to
   connect to the broker. (This is "false" by default.)
 - ``ca-location``: If this is provided and a secure connection is used, the
   specified CA will be used instead of the default CA to authenticate the
   broker.
 - ``ca-cert``: PEM-encoded CA certificate content passed directly as a string.
   When provided, this takes precedence over ``ca-location`` and avoids the
   need for a CA file on the RGW host — useful in Rook/Kubernetes deployments
   where the CA is available as a Secret. Requires ``use-ssl=true``.
 - ``user``/``password``: This should be provided over HTTPS. If not,
   :confval:`rgw_allow_notification_secrets_in_cleartext` must be enabled in
   order to create topics.

   This should be provided together with ``use-ssl``. If not, the broker
   credentials will be sent over insecure transport.
 - ``user-name``: User name to use when connecting to the Kafka broker: if
   both this parameter and URI ``user`` are provided then this parameter
   overrides the URI ``user``.

   The same security considerations are in place for this parameter as are
   for ``user``/``password``.
 - ``password``: Password to use when connecting to the Kafka broker: if
   both this parameter and URI ``password`` are provided then this parameter
   overrides the URI ``password``.

   The same security considerations are in place for this parameter as are
   for ``user``/``password``.
 - ``mechanism``: May be provided together with ``user``/``password``
   (default: ``PLAIN``). The supported SASL mechanisms are:

  - PLAIN
  - SCRAM-SHA-256
  - SCRAM-SHA-512
  - GSSAPI
  - OAUTHBEARER

 - ``port``: This defaults to 9092.
 - ``kafka-ack-level``: No end2end acking is required. Messages may persist in the
   broker before being delivered to their final destinations. Two ack methods
   exist:

  - ``none``: Messages are considered "delivered" if sent to the broker.
  - ``broker``: Messages are considered "delivered" if acked by the broker. (This
    is the default.)

 - ``kafka-brokers``: A comma-separated list of ``host:port`` of Kafka brokers:
   these brokers (may contain a broker which is defined in Kafka URI) will be
   added to Kafka URI to support sending notifications to a Kafka cluster.
 - ``ssl-certificate-location``: The path to a PEM-encoded client certificate
   file to present to the Kafka broker for mutual TLS (mTLS) authentication.
   This enables certificate-based client identity and must be used together
   with ``ssl-key-location`` and ``use-ssl=true``. Specifying only one of
   ``ssl-certificate-location`` or ``ssl-key-location`` will cause the
   connection to fail.
 - ``ssl-key-location``: The path to a PEM-encoded private key file
   corresponding to the client certificate specified in
   ``ssl-certificate-location``.
 - ``ssl-key-password``: The password for the client private key, if the key
   file is encrypted. This is optional and only required when the private key
   is password-protected.

   The same security considerations in place for this parameter as
   for ``user``/``password``: it should be provided over HTTPS or
   :confval:`rgw_allow_notification_secrets_in_cleartext` must be enabled.

 - ``sasl-kerberos-service-name``: Kerberos service name used with
   ``GSSAPI`` (per-topic override). If not provided, the global setting
   :confval:`rgw_kafka_sasl_kerberos_service_name` is used.
 - ``sasl-kerberos-principal``: Kerberos principal for the RGW client when
   using ``GSSAPI``. Optional if a valid ticket is available in the cache.
 - ``sasl-kerberos-keytab``: Path to the keytab to use with ``GSSAPI``.
   Optional if a valid ticket is available in the cache.

.. note::

    - The key-value pair of a specific parameter need not reside in the same
      line as the parameter, and need not appear in any specific order, but it
      must use the same index.
    - Attribute indexing need not be sequential and need not start from any
      specific value.
    - `AWS Create Topic`_ provides a detailed explanation of the endpoint
      attributes format. In our case, however, different keys and values are
      used.

The response has the following format:

::

    <CreateTopicResponse xmlns="https://sns.amazonaws.com/doc/2010-03-31/">
        <CreateTopicResult>
            <TopicArn></TopicArn>
        </CreateTopicResult>
        <ResponseMetadata>
            <RequestId></RequestId>
        </ResponseMetadata>
    </CreateTopicResponse>

The topic `ARN`_ in the response has the following format:

::

   arn:aws:sns:<zone-group>:<tenant>:<topic>

Get Topic Attributes
````````````````````

This returns information about a specific topic. This includes push-endpoint
information, if provided.

::

   POST

   Action=GetTopicAttributes
   &TopicArn=<topic-arn>

The response has the following format:

::

    <GetTopicAttributesResponse>
        <GetTopicAttributesResult>
            <Attributes>
                <entry>
                    <key>User</key>
                    <value></value>
                </entry>
                <entry>
                    <key>Name</key>
                    <value></value>
                </entry>
                <entry>
                    <key>EndPoint</key>
                    <value></value>
                </entry>
                <entry>
                    <key>TopicArn</key>
                    <value></value>
                </entry>
                <entry>
                    <key>OpaqueData</key>
                    <value></value>
                </entry>
            </Attributes>
        </GetTopicAttributesResult>
        <ResponseMetadata>
            <RequestId></RequestId>
        </ResponseMetadata>
    </GetTopicAttributesResponse>

- ``User``: The name of the user that created the topic
- ``Name``: The name of the topic
- ``EndPoint``: The JSON-formatted endpoint parameters, including:

   - ``EndpointAddress``: The push-endpoint URL
   - ``EndpointArgs``: The push-endpoint arguments
   - ``EndpointTopic``: The topic name to be sent to the endpoint (can be different
     than the above topic name)
   - ``HasStoredSecret``: This is "true" if the endpoint URL contains ``user``/``password``
     information. In this case, the request must be made over HTTPS. The "topic
     get" request will otherwise be rejected.
   - ``Persistent``: This is "true" if the topic is persistent.
   - ``TimeToLive``: This will limit the time (in seconds) to retain the notifications.
   - ``MaxRetries``: This will limit the max retries before expiring notifications.
   - ``RetrySleepDuration``: This will control the frequency of retrying the notifications.

- ``TopicArn``: Topic `ARN`_
- ``OpaqueData``: The opaque data set on the topic
- ``Policy``: Any access permission set on the topic

Get Topic Information
`````````````````````

This returns information about a specific topic. This includes push-endpoint
information, if provided.  Note that this API is now deprecated in favor of the
AWS compliant ``GetTopicAttributes`` API.

::

   POST

   Action=GetTopic
   &TopicArn=<topic-arn>

The response has the following format:

::

    <GetTopicResponse>
        <GetTopicResult>
            <Topic>
                <User></User>
                <Name></Name>
                <EndPoint>
                    <EndpointAddress></EndpointAddress>
                    <EndpointArgs></EndpointArgs>
                    <EndpointTopic></EndpointTopic>
                    <HasStoredSecret></HasStoredSecret>
                    <Persistent></Persistent>
                </EndPoint>
                <TopicArn></TopicArn>
                <OpaqueData></OpaqueData>
            </Topic>
        </GetTopicResult>
        <ResponseMetadata>
            <RequestId></RequestId>
        </ResponseMetadata>
    </GetTopicResponse>

- ``User``: The name of the user that created the topic
- ``Name``: The name of the topic
- ``EndpointAddress``: The push-endpoint URL
- ``EndpointArgs``: The push-endpoint arguments
- ``EndpointTopic``: The topic name to be sent to the endpoint (which can be
  different than the above topic name)
- ``HasStoredSecret``: This is "true" if the endpoint URL contains user/password
  information. In this case, the request must be made over HTTPS. The "topic
  get" request will otherwise be rejected.
- ``Persistent``: "true" if topic is persistent
- ``TopicArn``: Topic `ARN`_
- ``OpaqueData``: The opaque data set on the topic
- ``Policy``: Any access permission set on the topic

Delete Topic
````````````

::

   POST

   Action=DeleteTopic
   &TopicArn=<topic-arn>

This deletes the specified topic.

.. note::

    - Deleting an unknown notification (for example, double delete) is not
      considered an error.
    - Deleting a topic does not automatically delete all notifications associated
      with it.
    - If the owner of the deleted topic creates it again, the notifications that
      were configured with the deleted topic deliver to the new one. The owner
      of a topic of an account is the account, so this is also the case when
      another user of the account, or its root user, creates it again. If
      another user creates a topic of the same name, those notifications do not
      deliver to it until they are configured again. This does not apply to
      notifications created while the ``notification_v2`` zone feature was not
      enabled: to enable the check, configure them again once it is enabled.

The response has the following format:

::

    <DeleteTopicResponse xmlns="https://sns.amazonaws.com/doc/2010-03-31/">
        <ResponseMetadata>
            <RequestId></RequestId>
        </ResponseMetadata>
    </DeleteTopicResponse>

List Topics
```````````

List all topics associated with a tenant.

::

   POST

   Action=ListTopics

The response has the following format:

::

    <ListTopicsResponse xmlns="https://sns.amazonaws.com/doc/2010-03-31/">
        <ListTopicsResult>
            <Topics>
                <member>
                    <User></User>
                    <Name></Name>
                    <EndPoint>
                        <EndpointAddress></EndpointAddress>
                        <EndpointArgs></EndpointArgs>
                        <EndpointTopic></EndpointTopic>
                    </EndPoint>
                    <TopicArn></TopicArn>
                    <OpaqueData></OpaqueData>
                </member>
            </Topics>
        </ListTopicsResult>
        <ResponseMetadata>
            <RequestId></RequestId>
        </ResponseMetadata>
    </ListTopicsResponse>

- If the endpoint URL contains user/password information in any part of the
  topic, the request must be made over HTTPS. The "topic list" request will
  otherwise be rejected.

Set Topic Attributes
````````````````````

::

   POST

   Action=SetTopicAttributes
   &TopicArn=<topic-arn>&AttributeName=<attribute-name>&AttributeValue=<attribute-value>

This allows to set/modify existing attributes on the specified topic.

.. note::

    - The ``AttributeName`` passed will either be updated or created (if not
      exist) with ``AttributeValue`` passed.
    - Any unsupported ``AttributeName`` passed will result in error 400.

The response has the following format:

::

    <SetTopicAttributesResponse xmlns="https://sns.amazonaws.com/doc/2010-03-31/">
        <ResponseMetadata>
            <RequestId></RequestId>
        </ResponseMetadata>
    </SetTopicAttributesResponse>

Valid ``AttributeName`` that can be passed:

- ``push-endpoint``: This is the URI of an endpoint to send push notifications to.
- ``OpaqueData``: Opaque data is set in the topic configuration and added to all
  notifications that are triggered by the topic.
- ``persistent``: This indicates whether notifications to this endpoint are
  persistent (=asynchronous) or not persistent. (This is "false" by default.)
- ``time_to_live``: This will limit the time (in seconds) to retain the notifications.
- ``max_retries``: This will limit the max retries before expiring notifications.
- ``retry_sleep_duration``: This will control the frequency of retrying the notifications.
- ``Policy``: This will control who can access the topic other than owner of the topic.
- ``verify-ssl``: This indicates whether the server certificates must be validated by
  the client. This is "true" by default.
- ``use-ssl``: If this is set to "true", a secure connection is used to
  connect to the broker. This is "false" by default.
- ``cloudevents``: This indicates whether the HTTP header should contain
  attributes according to the `S3 CloudEvents Spec`_.
- ``amqp-exchange``: The exchanges must exist and must be able to route messages
  based on topics.
- ``amqp-ack-level``: No end2end acknowledgement is required. Messages may persist in the
  broker before being delivered to their final destinations.
- ``ca-location``: If this is provided and a secure connection is used, the
  specified CA will be used instead of the default CA to authenticate the
  broker.
- ``ca-cert``: PEM-encoded CA certificate content passed directly as a string.
  Takes precedence over ``ca-location`` when both are set. Requires ``use-ssl=true``.
- ``mechanism``: May be provided together with ``user``/``password`` (default: ``PLAIN``)
- ``kafka-ack-level``: No end2end acknowledgement is required. Messages may persist in the
  broker before being delivered to their final destinations.
- ``user-name``: User name to use when connecting to the Kafka broker.
- ``password``: Password to use when connecting to the Kafka broker.
- ``ssl-certificate-location``: Path to a PEM-encoded client certificate for mTLS
  authentication to the Kafka broker. Must be provided together with
  ``ssl-key-location``; specifying only one will cause the connection to fail.
- ``ssl-key-location``: Path to a PEM-encoded private key corresponding to the
  client certificate. Must be provided together with ``ssl-certificate-location``.
- ``ssl-key-password``: Password for an encrypted private key (optional).
- ``sasl-kerberos-service-name``: Kerberos service name for Kafka SASL/GSSAPI.
- ``sasl-kerberos-principal``: Kerberos principal for the RGW client when using ``GSSAPI``.
- ``sasl-kerberos-keytab``: Path to the keytab to use with ``GSSAPI``.

Notifications
~~~~~~~~~~~~~

Detailed under: :ref:`radosgw-bucketops`.

.. note::

    - "Abort Multipart Upload" request does not emit a notification.
    - Both "Initiate Multipart Upload" and "POST Object" requests will emit
      an ``s3:ObjectCreated:Post`` notification.

Events
~~~~~~

Events are in JSON format (regardless of the actual endpoint), and are S3-compatible.
For example:

::

   {"Records":[
       {
           "eventVersion":"2.1",
           "eventSource":"ceph:s3",
           "awsRegion":"zonegroup1",
           "eventTime":"2019-11-22T13:47:35.124724Z",
           "eventName":"ObjectCreated:Put",
           "userIdentity":{
               "principalId":"tester"
           },
           "requestParameters":{
               "sourceIPAddress":""
           },
           "responseElements":{
               "x-amz-request-id":"503a4c37-85eb-47cd-8681-2817e80b4281.5330.903595",
               "x-amz-id-2":"14d2-zone1-zonegroup1"
           },
           "s3":{
               "s3SchemaVersion":"1.0",
               "configurationId":"mynotif1",
               "bucket":{
                   "name":"mybucket1",
                   "ownerIdentity":{
                       "principalId":"tester"
                   },
                   "arn":"arn:aws:s3:zonegroup1::mybucket1",
                   "id":"503a4c37-85eb-47cd-8681-2817e80b4281.5332.38"
               },
               "object":{
                   "key":"myimage1.jpg",
                   "size":"1024",
                   "eTag":"37b51d194a7513e45b56f6524f2d51f2",
                   "versionId":"",
                   "sequencer": "F7E6D75DC742D108",
                   "metadata":[],
                   "tags":[]
               }
           },
           "eventId":"",
           "opaqueData":"me@example.com"
       }
   ]}

- ``awsRegion``: The zonegroup
- ``eventTime``: The timestamp, indicating when the event was triggered
- ``eventName``: For a list of supported events, see: :ref:`radosgw-s3-notification-compatibility`.
  Note that ``eventName`` values do not start with the ``s3:`` prefix.
- ``userIdentity.principalId``: The user that triggered the change
- ``requestParameters.sourceIPAddress``: The IP address the request came from, as
  determined by ``rgw_remote_addr_param``. Empty for events not triggered by a
  client request (e.g. lifecycle)
- ``responseElements.x-amz-request-id``: The request ID of the original change
- ``responseElements.x_amz_id_2``: The RGW on which the change was made
- ``s3.configurationId``: The notification ID that created the event
- ``s3.bucket.name``: The name of the bucket
- ``s3.bucket.ownerIdentity.principalId``: The owner of the bucket
- ``s3.bucket.arn``: The ARN of the bucket
- ``s3.bucket.id``: The ID of the bucket (This is an extension to the S3
  notification API.)
- ``s3.object.key``: The object key
- ``s3.object.size``: The object size
- ``s3.object.eTag``: The object etag
- ``s3.object.versionId``: This contains the object version, if the bucket is
  versioned. When a copy is made, it includes the version of the target object.
  When a delete marker is created, it includes the version of the delete marker.
- ``s3.object.sequencer``: The monotonically-increasing identifier of the "change
  per object" (hexadecimal format)
- ``s3.object.metadata``: Any metadata set on the object that is sent as
  ``x-amz-meta-`` (that is, any metadata set on the object that is sent as an
  extension to the S3 notification API).
- ``s3.object.tags``: Any tags set on the object (This is an extension to the S3
  notification API.)
- ``s3.eventId``: The unique ID of the event, which could be used for acking (This
  is an extension to the S3 notification API.)
- ``s3.opaqueData``: This means that "opaque data" is set in the topic configuration
  and is added to all notifications triggered by the topic. (This is an
  extension to the S3 notification API.)

.. _ARN: https://docs.aws.amazon.com/general/latest/gr/aws-arns-and-namespaces.html
.. _AWS Create Topic: https://docs.aws.amazon.com/sns/latest/api/API_CreateTopic.html
.. _S3 CloudEvents Spec: https://github.com/cloudevents/spec/blob/main/cloudevents/adapters/aws-s3.md
