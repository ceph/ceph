.. _msgr2:

Messenger v2
============

.. meta::
   :description: What the msgr2 on-wire protocol is: its address formats, connection and compression modes and their options, and how to enable v2 on the Monitors and update mon_host.
   :ceph-page-type: concept

What is it
----------

The messenger v2 protocol, or msgr2, is the second major revision of
Ceph's on-wire protocol.  It brings with it several key features:

* A *secure* mode that encrypts all data passing over the network
* Improved encapsulation of authentication payloads, enabling future
  integration of new authentication modes like Kerberos
* Improved earlier feature advertisement and negotiation, enabling
  future protocol revisions

Ceph daemons can now bind to multiple ports, allowing both legacy Ceph
clients and new v2-capable clients to connect to the same cluster.

By default, monitors now bind to the new IANA-assigned port ``3300``
(ce4h or 0xce4) for the new v2 protocol, while also binding to the
old default port ``6789`` for the legacy v1 protocol.

.. _address_formats:

Address formats
---------------

Prior to Nautilus, all network addresses were rendered like
``1.2.3.4:567/89012`` where there was an IP address, a port, and a
nonce to uniquely identify a client or daemon on the network.
Starting with Nautilus, we now have three different address types:

* **v2**: ``v2:1.2.3.4:578/89012`` identifies a daemon binding to a
  port speaking the new v2 protocol
* **v1**: ``v1:1.2.3.4:578/89012`` identifies a daemon binding to a
  port speaking the legacy v1 protocol.
* **TYPE_ANY**: ``1.2.3.4:0/123456`` identifies a client that can speak
  either version of the protocol. Prior to Nautilus, clients would appear as
  ``1.2.3.4:0/123456``, where the port of 0 indicates they are clients
  and do not accept incoming connections.  Starting with Nautilus,
  these clients are now internally represented by a **TYPE_ANY**
  address, and still shown with no prefix, because they may
  connect to daemons using the v2 or v1 protocol, depending on what
  protocol(s) the daemons are using.

Because daemons now bind to multiple ports, they are now described by
a vector of addresses instead of a single address.  For example, the
Monitor lines of ``ceph mon dump`` look like this::

  0: [v2:10.0.0.10:3300/0,v1:10.0.0.10:6789/0] mon.foo
  1: [v2:10.0.0.11:3300/0,v1:10.0.0.11:6789/0] mon.bar
  2: [v2:10.0.0.12:3300/0,v1:10.0.0.12:6789/0] mon.baz

The bracketed list or vector of addresses means that the same daemon can be
reached on multiple ports (and protocols).  Any client or other daemon
connecting to that daemon will use the v2 protocol (listed first) if
possible; otherwise it will fall back to the legacy v1 protocol.  Legacy
clients will only see the v1 addresses and will continue to connect as
they did before, with the v1 protocol.

The ``mon_host`` configuration option and the ``-m <mon-host>`` command
line option accept the same bracketed lists of addresses.


Bind configuration options
^^^^^^^^^^^^^^^^^^^^^^^^^^

Two new configuration options control whether the v1 and/or v2
protocol is used:

.. confval:: ms_bind_msgr1
.. confval:: ms_bind_msgr2

Similarly, two options control whether IPv4 and IPv6 addresses are used:

* :confval:`ms_bind_ipv4` [default: true] controls whether a daemon binds
  to an IPv4 address
* :confval:`ms_bind_ipv6` [default: false] controls whether a daemon binds
  to an IPv6 address

Connection modes
----------------

The v2 protocol supports three connection modes:

* *crc* mode provides:

  - a strong initial authentication when the connection is established
    (with CephX, mutual authentication of both parties with protection
    from a man-in-the-middle or eavesdropper), and
  - a crc32c integrity check to protect against bit flips due to flaky
    hardware or cosmic rays

  *crc* mode does *not* provide:

  - secrecy (an eavesdropper on the network can see all
    post-authentication traffic as it goes by) or
  - protection from a malicious man-in-the-middle (who can deliberate
    modify traffic as it goes by, as long as they are careful to
    adjust the crc32c values to match)

* *secure* mode provides:

  - a strong initial authentication when the connection is established
    (with CephX, mutual authentication of both parties with protection
    from a man-in-the-middle or eavesdropper), and
  - full encryption of all post-authentication traffic, including a
    cryptographic integrity check.

  Secure mode uses `AES-128-GCM
  <https://en.wikipedia.org/wiki/Galois/Counter_Mode>`_,
  which is generally very fast on modern processors (e.g., faster than
  a SHA-256 cryptographic hash).

* *secure-aes256* mode is *secure* mode with AES-256-GCM instead of
  AES-128-GCM.  The frame format is the same; only the key is longer.
  Use it where policy requires 256-bit keys for data in transit.
  Unlike *secure* mode it also gives each direction its own key, so that
  no AES-GCM nonce can be used twice under one key.

  The stream key is sent to the peer encrypted with the CephX session
  key, so for 256-bit strength end to end the CephX keys of the
  entities involved must be ``aes256k`` keys as well (see
  ``auth_allowed_ciphers``).  With legacy ``aes`` CephX keys the
  effective strength stays at 128 bits.

  Daemons that predate *secure-aes256* skip it in a mode list, so a
  client configured with ``secure-aes256 secure crc`` still connects to
  them with *secure* or *crc*.  Do not configure *secure-aes256* as the
  only allowed mode until every daemon and client has been upgraded.

  A new Monitor or client that has only a minimal ``ceph.conf``, such as
  the ones that cephadm creates, offers the default modes until it has
  read the Monitors' configuration database.  If ``ms_mon_cluster_mode``
  or ``ms_mon_service_mode`` in the database is ``secure-aes256`` alone,
  the Monitors refuse it.  Either add ``secure`` to these two options, or
  set the ``ms_mon_*_mode`` options in the ``ceph.conf`` of every host as
  well.

Connection mode configuration options
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For most connections, there are options that control which modes are used:

.. confval:: ms_cluster_mode
.. confval:: ms_service_mode
.. confval:: ms_client_mode

There are a parallel set of options that apply specifically to
monitors, allowing administrators to set different (usually more
secure) requirements on communication with the monitors.

.. confval:: ms_mon_cluster_mode
.. confval:: ms_mon_service_mode
.. confval:: ms_mon_client_mode

Forward secrecy
^^^^^^^^^^^^^^^

In *secure* and *secure-aes256* modes the stream key is derived from a
connection secret that is sent encrypted with the CephX session key, and
the session keys are in turn protected by the CephX keys of the
entities.  Somebody who records the traffic and later obtains a CephX
key can therefore decrypt the recorded traffic.

With forward secrecy enabled, every secure connection additionally runs
an ephemeral key exchange, and the stream key is derived from both the
connection secret and the shared secret of that exchange.  The ephemeral
keys are discarded as soon as the connection is established, so a later
compromise of the CephX keys no longer reveals past traffic.  CephX
still authenticates both ends; the key shares are covered by the msgr2
pre-auth signature, so a man-in-the-middle cannot replace them.

.. confval:: ms_pfs

``prefer`` uses the key exchange with every peer that supports it and
has a group in common, and falls back to the plain secure modes
otherwise; ``require`` refuses secure connections without it.  *crc*
connections are not affected.  Kernel clients use the ``ms_pfs`` mount
and map option with the same values.

The option can be set in ``ceph.conf`` or (preferably) in the central
configuration database.  A change applies to new connections; established
ones stay as they are until they reconnect.  On connections to a Monitor,
clients and daemons do the key exchange if the Monitor asks for it, even if
their own setting is ``off``: it may be out of date, since the current one comes
from the Monitors.  With ``require``, clients of older releases and
clients whose OpenSSL has no key exchange group can no longer connect in
the secure modes, and clients with ``ms_pfs = off`` in their own
configuration reach only the Monitors.  Crimson OSDs do
not implement the key exchange, so they cannot connect either.  A refused
peer keeps trying to connect; the end that refuses logs ``refused by
ms_pfs = require``.

With ``require``, also leave ``crc`` out of the ``ms_*_mode`` options and
set :confval:`ms_bind_msgr1` to ``false``: the health warning
``MS_PFS_NOT_ENFORCED`` lists what still allows unencrypted connections.

Only ``require`` guarantees forward secrecy: with ``prefer`` or ``off``
a connection can still run on the CephX secret alone, like a TLS 1.3
pre-shared key without an ephemeral exchange (``psk_ke``).  Guidelines
that accept that mode only for a limited time, such as BSI TR-02102-2,
therefore need ``require``.  The default is ``off``; ``prefer`` adds the
key exchange while older clients and daemons can still connect.

Forward secrecy protects recorded traffic only.  Somebody who holds a
CephX key can still impersonate that entity on new connections.

.. confval:: ms_pfs_groups

The key exchange groups are:

* ``secp384r1mlkem1024`` (the default): the P-384 + ML-KEM-1024 hybrid
  that TLS 1.3 also uses under the same name, built from FIPS-approved
  algorithms only.
* ``mlkem1024``: ML-KEM-1024 alone, the key establishment algorithm that
  CNSA 2.0 names, for deployments that must not use a hybrid.
* ``secp256r1mlkem768``: the P-256 + ML-KEM-768 hybrid of TLS 1.3, also
  built from FIPS-approved algorithms only, for deployments that ask for
  it by name; it costs less CPU than ``secp384r1mlkem1024`` but does not
  meet CNSA 2.0.

A hybrid stays secure as long as either of its halves does, so all
groups also protect recorded traffic against a future quantum computer.
All need OpenSSL 3.5 or later; groups that are not available are
skipped, and with no group left ``prefer`` connects without a key
exchange while ``require`` refuses secure connections.  Each group is
checked once per process with a full key exchange, so a group that the
OpenSSL configuration does not offer is skipped as well.
The shared secret is combined with the CephX connection secret by
CatKDF, the hybrid key combiner of ETSI TS 103 744 that BSI TR-02102-1
recommends, with HKDF-SHA384 for ``secp384r1mlkem1024`` and HKDF-SHA256
for ``secp256r1mlkem768``, as in their ETSI parameter sets, and for
``mlkem1024`` HKDF-SHA384 in ``secure-aes256`` mode and HKDF-SHA256 in
``secure`` mode.

A client offers a key share of every group in its list, and a server
picks the first group of its own list that the client offered, so the
choice never costs an extra round trip.  The default,
``secp384r1mlkem1024``, also suits FIPS deployments.  For CNSA 2.0, use
``secure-aes256`` with ``mlkem1024`` (or ``secp384r1mlkem1024``, if a
hybrid is accepted) and set :confval:`ms_pfs` to ``require``; note that
the ``AUTH_SIGNATURE`` exchange that binds the handshake to the CephX
session key still uses HMAC-SHA256.  BSI TR-02102-1 recommends ML-KEM
only in a hybrid, and TR-02102-2 intends to recommend SecP256r1MLKEM768
and SecP384r1MLKEM1024 for TLS 1.3 once their RFC is published; to follow
them, use ``secure-aes256`` with ``secp384r1mlkem1024`` (or
``secp256r1mlkem768``, but not ``mlkem1024``), set :confval:`ms_pfs` to
``require``, and use only ``aes256k`` CephX keys.  New clusters allow
only ``aes256k``, but clusters upgraded from older releases still allow
the legacy ``aes`` cipher and use it for service tickets; remove it as
described in :ref:`cephx-upgrade`.  Kernel clients support only
``secp384r1mlkem1024``; the daemons must have it in their list to do
the key exchange with them.

Key update
----------

In the secure modes a connection replaces its stream key from time to
time, if both ends support it: after it has encrypted
``ms_key_update_bytes`` bytes with a key, or when the key is older than
``ms_key_update_interval``.  Each direction is updated on its own, without
a new handshake.  The new key is derived from the old one and a random
salt with HKDF, as in the key update scheme of BSI TR-02102-1, and the old
key is wiped, so traffic sent before a key update stays protected if a
later key leaks, and the amount of data under one key stays bounded.
Peers that do not support it (older releases, crimson OSDs, kernel
clients without this feature) keep one key per connection.

.. confval:: ms_key_update_bytes
.. confval:: ms_key_update_interval


Compression modes
-----------------

The v2 protocol supports two compression modes:

* *force* mode compresses messages of at least ``ms_osd_compress_min_size``
  bytes on connections between OSDs. It reduces that traffic at the cost of
  CPU time, which helps where the network between OSDs is slow or costly, for
  example between availability zones in a public cloud.

* *none* mode provides:

  - messages are transmitted without compression. 


Compression mode configuration options
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For all connections, there is an option that controls compression usage in secure mode

.. confval:: ms_compress_secure

There is a parallel set of options that apply specifically to OSDs, 
allowing administrators to set different requirements on communication between OSDs.

.. confval:: ms_osd_compress_mode
.. confval:: ms_osd_compress_min_size
.. confval:: ms_osd_compression_algorithm

Transitioning from v1-only to v2-plus-v1
----------------------------------------

If ``ceph health`` reports ``MON_MSGR2_NOT_ENABLED``, one or more Monitors
have only a v1 address in the monitor map.

For most users, the monitors are binding to the default legacy port ``6789``
for the v1 protocol.  When this is the case, enabling v2 is as simple as:

.. prompt:: bash $

   ceph mon enable-msgr2

This adds a v2 address on port ``3300`` to each Monitor whose only address is
a v1 address on port ``6789``.

If the monitors are bound to non-standard ports, you will need to
specify an additional port for v2 explicitly.  For example, if your
monitor ``mon.a`` binds to ``1.2.3.4:1111``, and you want to add v2 on
port ``1112``:

.. prompt:: bash $

   ceph mon set-addrs a '[v2:1.2.3.4:1112,v1:1.2.3.4:1111]'


.. _msgr2_ceph_conf:

Updating ceph.conf and mon_host
-------------------------------

A CLI user or daemon normally discovers the Monitors via the ``mon_host``
option in ``/etc/ceph/ceph.conf``, which accepts bracketed lists of addresses.
For example, a line that lists only v1 addresses, like::

  mon_host = 10.0.0.1:6789,10.0.0.2:6789,10.0.0.3:6789

Can be changed to::

  mon_host = [v2:10.0.0.1:3300/0,v1:10.0.0.1:6789/0],[v2:10.0.0.2:3300/0,v1:10.0.0.2:6789/0],[v2:10.0.0.3:3300/0,v1:10.0.0.3:6789/0]

However, when default ports are used (``3300`` and ``6789``), they can
be omitted::

  mon_host = 10.0.0.1,10.0.0.2,10.0.0.3

Once v2 has been enabled on the Monitors, ``ceph.conf`` may need to be
updated to either specify no ports (this is usually simplest), or
explicitly specify both the v2 and v1 addresses.

When you are updating ``ceph.conf``, note the new ``ceph config
generate-minimal-conf`` command (which generates a barebones config
file with just enough information to reach the Monitors) and the
``ceph config assimilate-conf`` (which moves config file options into
the Monitors' configuration database) may be helpful.  For example:

.. prompt:: bash #

   ceph config assimilate-conf -i /etc/ceph/ceph.conf -o /etc/ceph/ceph.conf.unassimilated
   ceph config generate-minimal-conf > /etc/ceph/ceph.conf.new
   cat /etc/ceph/ceph.conf.new

::

  # minimal ceph.conf for 0e5a806b-0ce5-4bc6-b949-aa6f68f5c2a3
  [global]
          fsid = 0e5a806b-0ce5-4bc6-b949-aa6f68f5c2a3
          mon_host = [v2:10.0.0.1:3300/0,v1:10.0.0.1:6789/0]

Before you replace the file, read ``/etc/ceph/ceph.conf.unassimilated``: it
lists the options that were not imported into the Monitor configuration
database. The old file's ``fsid`` and ``mon_host`` lines always appear in it,
because the Monitors do not store these options, and the new file already has
both. Add to the new file any other options that the host still needs.

.. prompt:: bash #

   mv /etc/ceph/ceph.conf.new /etc/ceph/ceph.conf

Protocol
--------

For a detailed description of the v2 wire protocol, see :ref:`msgr2-protocol`.
