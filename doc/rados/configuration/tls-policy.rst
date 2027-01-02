=================
Security Profiles
=================

Ceph provides a unified cluster-wide :confval:`security_profile` option, along
with protocol-specific override options under ``custom``. Operators can
configure cryptographic posture once for the entire cluster across TLS-enabled
daemons and gateways, cephadm SSH connections, and SMB, or override it per
service or daemon via Ceph's standard configuration hierarchy.

TLS Policy Mapping
==================

Set :confval:`security_profile` to select a built-in profile or unlock
individual algorithm controls via ``custom``:

.. list-table::
   :header-rows: 1

   * - Profile
     - Minimum Protocol
     - Key-Exchange Groups
     - TLS 1.3 Ciphersuites
     - TLS 1.2 Ciphers
     - Signature Algorithms
   * - ``default`` (or empty)
     - Host OpenSSL default
     - Host OpenSSL default
     - Host OpenSSL default
     - Host OpenSSL default
     - Host OpenSSL default
   * - ``pq-hybrid``
     - Host OpenSSL default
     - ``X25519MLKEM768:SecP384r1MLKEM1024:X25519:secp384r1``
     - Host OpenSSL default
     - Host OpenSSL default
     - Host OpenSSL default
   * - ``fips-140-3``
     - ``TLSv1.2``
     - ``secp384r1:prime256v1``
     - ``TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256``
     - ``ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256``
     - ``ecdsa_secp384r1_sha384:ecdsa_secp256r1_sha256:rsa_pss_rsae_sha384:rsa_pss_rsae_sha256``
   * - ``cnsa-2.0-transitional``
     - ``TLSv1.3``
     - ``MLKEM1024:SecP384r1MLKEM1024``
     - ``TLS_AES_256_GCM_SHA384``
     - *(TLS 1.3 only)*
     - ``mldsa87:ecdsa_secp384r1_sha384:rsa_pss_rsae_sha384:rsa_pkcs1_sha384``
   * - ``cnsa-2.0``
     - ``TLSv1.3``
     - ``MLKEM1024``
     - ``TLS_AES_256_GCM_SHA384``
     - *(TLS 1.3 only)*
     - ``mldsa87``
   * - ``custom``
     - :confval:`tls_min_version`
     - :confval:`tls_groups`
     - :confval:`tls_ciphersuites`
     - :confval:`tls_ciphers`
     - :confval:`tls_sigalgs`

.. note::

   Under the named profiles ``default``, ``pq-hybrid``, ``fips-140-3``,
   ``cnsa-2.0-transitional``, and ``cnsa-2.0``, individual ``tls_*`` options
   are ignored and a warning is logged if any are set. Set
   ``security_profile`` to ``custom`` when explicit algorithm tuning is
   required, for example as a crypto-agility escape hatch.

.. note::

   ``pq-hybrid`` negotiates post-quantum hybrid key exchange
   (``X25519MLKEM768`` or ``SecP384r1MLKEM1024``) with TLS 1.3 clients that
   support it and falls back to classical ``X25519`` or ``secp384r1`` for
   older clients (excluding P-256 curves), while leaving minimum protocol
   version, ciphers, and signature algorithms at host OpenSSL defaults. Like
   the ``cnsa-2.0*`` profiles, it requires OpenSSL 3.5 or newer and fails
   closed on older OpenSSL versions rather than silently serving
   classical-only key exchange.

.. note::

   ``fips-140-3`` enforces FIPS-approved TLS protocol versions and algorithms
   but does not substitute for enabling a FIPS 140-3 validated OpenSSL provider
   on the host operating system.

.. note::

   ``cnsa-2.0`` and ``cnsa-2.0-transitional`` require OpenSSL 3.5 or newer for
   ML-KEM and ML-DSA support. Strict ``cnsa-2.0`` additionally requires
   ``mldsa87`` certificates on all TLS endpoints.

Verifying the Negotiated Group
==============================

With OpenSSL 3.5 or newer, operators can verify which TLS 1.3 key-exchange
group an endpoint negotiates using ``openssl s_client`` and inspecting the
``Negotiated TLS1.3 group`` line:

.. prompt:: bash $

   openssl s_client -connect <host>:<port> -groups X25519MLKEM768 </dev/null 2>/dev/null \
     | grep "Negotiated TLS1.3 group"

For ``pq-hybrid``, a modern client reports ``Negotiated TLS1.3 group:
X25519MLKEM768`` (or ``SecP384r1MLKEM1024`` if offered first), while a
classical client offering ``X25519:secp384r1`` negotiates ``x25519`` or
``secp384r1``.

Configuration Reference
=======================

.. confval:: security_profile
.. confval:: tls_min_version
.. confval:: tls_groups
.. confval:: tls_ciphersuites
.. confval:: tls_ciphers
.. confval:: tls_sigalgs
