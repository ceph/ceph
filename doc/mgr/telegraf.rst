===============
Telegraf Module 
===============

.. meta::
   :description: Send Ceph statistics to a Telegraf agent with the Manager telegraf module: enable it, set its address and interval, and configure the Telegraf socket listener.
   :ceph-page-type: procedure

The Telegraf module collects and sends statistics series to a Telegraf agent.

The Telegraf agent can buffer, aggregate, parse and process the data before
sending it to an output which can be InfluxDB, ElasticSearch and many more.

Currently the only way to send statistics to Telegraf from this module is to
use the socket listener. The module can send statistics over UDP, TCP or
a UNIX socket.

--------
Enabling 
--------

To enable the module, use the following command:

.. prompt:: bash #

   ceph mgr module enable telegraf

If you wish to subsequently disable the module, you can use the corresponding
``disable`` command:

.. prompt:: bash #

   ceph mgr module disable telegraf

-------------
Configuration 
-------------

For the telegraf module to send statistics to a Telegraf agent it is
required to configure the address to send the statistics to.

Set configuration values using the following command:

.. prompt:: bash #

   ceph telegraf config-set <key> <value>


The most important settings are ``address`` and ``interval``.

For example, a typical configuration might look like this:

.. prompt:: bash #

   ceph telegraf config-set address udp://telegraf.example.com:8094
   ceph telegraf config-set interval 10
    
The default values for these configuration keys are:

- ``address``: ``unixgram:///tmp/telegraf.sock``
- ``interval``: ``15``

----------------
Socket Listener
----------------
The module only supports sending data to Telegraf through the socket listener
of the Telegraf module using the Influx data format.

A typical Telegraf configuration might be

::

    [[inputs.socket_listener]]
    # service_address = "tcp://:8094"
    # service_address = "tcp://127.0.0.1:http"
    # service_address = "tcp4://:8094"
    # service_address = "tcp6://:8094"
    # service_address = "tcp6://[2001:db8::1]:8094"
    service_address = "udp://:8094"
    # service_address = "udp4://:8094"
    # service_address = "udp6://:8094"
    # service_address = "unix:///tmp/telegraf.sock"
    # service_address = "unixgram:///tmp/telegraf.sock"
    data_format = "influx"

In this case, set the ``address`` option of the module to the host and port
where Telegraf listens, for example ``udp://telegraf.example.com:8094``. A UDP
or TCP address must include a host name or an IP address.
``ceph telegraf config-set`` accepts ``udp://:8094``, but the module then
fails the next time it sends data, and the cluster reports
``MGR_MODULE_ERROR``.


See the `Telegraf socket_listener input plugin
<https://github.com/influxdata/telegraf/blob/master/plugins/inputs/socket_listener/README.md>`_
for more configuration options.

-----------
Value Types
-----------
The module sends every value as an integer, written with the ``i`` suffix of
the Influx line protocol (for example ``value=42i``).

Releases that ran the Manager on Python 2, as most releases before Octopus
did, sent the ``value`` field of the ``ceph_pool_stats`` and
``ceph_daemon_stats`` measurements as a float. InfluxDB fixes the type of a
field when the field is first written and rejects later points of a different
type, so after an upgrade from such a release, or when an older and a newer
cluster write to the same database, Telegraf logs errors like the following and
drops these points::

    partial write: field type conflict: input field "value" on measurement
    "ceph_daemon_stats" is type integer, already exists as type float

To keep writing these measurements to an existing database that stores them as
floats, convert the field in Telegraf with the ``converter`` processor:

::

    [[processors.converter]]
      namepass = ["ceph_daemon_stats", "ceph_pool_stats"]
      [processors.converter.fields]
        float = ["value"]

The ``ceph_cluster_stats`` measurement has always been sent as integers and
needs no conversion.
