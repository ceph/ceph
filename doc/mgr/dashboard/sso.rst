.. _dashboard-sso:

=====================
Set Up Single Sign-On
=====================

.. meta::
   :description: Let people sign in to the Ceph Dashboard with an identity provider through SAML 2.0 or OAuth2.
   :ceph-page-type: procedure

With single sign-on (SSO), people use the account that they already have at your
organization. The Dashboard supports two protocols:

* **OAuth2** (Tentacle and later) works through the ``mgmt-gateway`` and
  ``oauth2-proxy`` services, so it needs cephadm. Roles come from your identity
  provider.
* **SAML 2.0** works with any deployment. You create the users and their roles in
  the Dashboard.

.. tip::

   If you lock yourself out, run ``ceph dashboard sso disable`` and sign in with
   a Dashboard user.

.. _dashboard-oauth2-sso-support:

Enabling OAuth2 Single Sign-On (SSO)
------------------------------------

The Ceph Dashboard supports external authentication of users via the
`OAuth <https://en.wikipedia.org/wiki/OAuth>`_ protocol. You need to
have :ref:`cephadm` enabled as your orchestrator with an active
:ref:`deploy-cephadm-mgmt-gateway` and :ref:`deploy-cephadm-oauth2-proxy` services.

From the IDP of choice, Keycloak is the current recommendation and tested solution,
configure the IDP's client used in the ``oauth2-proxy`` service configuration to validate the following redirect URLs
for login_url: ``https://<host_name-or-IP>[:<port>]/oauth2/callback`` and
the following logout_url: ``https://<host_name-or-IP>[:<port>]/oauth2/sign_out``.
Here ``<host_name>`` or ``<IP_address>`` and ``<port>`` are those of the
``mgmt-gateway`` service.

In the IdP, give each user a role whose name matches a dashboard system
role, for example ``administrator`` (or ``admin``) for full access. By
default the dashboard reads the roles from the ``resource_access`` and
``realm_access`` claims of the token, the format that Keycloak uses, or from
a ``roles`` claim. To read the roles from another claim, give a JMESPath
expression when you enable SSO:
``ceph dashboard sso enable oauth2 <roles_path>``.

Make certain that the ``enable_auth`` flag has been included in the ``ceph orch
apply mgmt-gateway`` command and that it has been set to ``true`` by running a
command of the following form:

.. prompt:: bash $

   ceph orch apply mgmt-gateway --enable_auth=true --placement=<ceph-node-02>

To disable SSO:

.. prompt:: bash $

   ceph dashboard sso disable

To check if SSO is enabled:

.. prompt:: bash $

   ceph dashboard sso status

To enable SSO:

.. prompt:: bash $

   ceph dashboard sso enable oauth2

Automatic SSO Disable on Service Failure
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

OAuth2 SSO depends on the ``oauth2-proxy`` service. When cephadm removes an
``oauth2-proxy`` daemon, or fails to deploy one, and no other
``oauth2-proxy`` daemon is running, it automatically disables OAuth2 SSO in
the Dashboard. Cephadm records this in the ``cephadm`` cluster log channel:

.. code-block:: text

   Last oauth2-proxy daemon removed, disabling Dashboard OAuth2 SSO

The Dashboard module writes this warning to the Ceph Manager log:

.. code-block:: text

   OAuth2 SSO has been automatically disabled because oauth2-proxy is no longer running.

Up to Tentacle 20.2.4, the Dashboard neither disables OAuth2 SSO
automatically nor blocks enabling it when ``oauth2-proxy`` is not running.

Once the required services are back up and running, SSO must be **re-enabled manually**:

.. prompt:: bash $

   ceph dashboard sso enable oauth2

.. note::

   Enabling OAuth2 SSO is blocked if cephadm detects that ``oauth2-proxy`` is not currently running. Deploy and start this service before
   attempting to enable SSO.

.. _dashboard-saml2-sso-support:

Enabling SAML2 Single Sign-On (SSO)
-----------------------------------

The Ceph Dashboard supports external authentication of users via the
`SAML 2.0 <https://en.wikipedia.org/wiki/SAML_2.0>`_ protocol. You need to
first create user accounts and associate them with desired roles, as
authorization is performed by the Dashboard. However, the authentication
process can be performed by an existing Identity Provider (IdP).

.. note::

  Ceph Dashboard SSO support relies on OneLogin's
  `python3-saml <https://pypi.org/project/python3-saml/>`_ library. Please
  ensure that this library is installed on your system, either by using your
  distribution's package management or via Python's ``pip`` installer.

To configure SSO on Ceph Dashboard, you should use the following command:

.. prompt:: bash #

   ceph dashboard sso setup saml2 <ceph_dashboard_base_url> <idp_metadata> {<idp_username_attribute>} {<idp_entity_id>} {<sp_x_509_cert>} {<sp_private_key>}

Parameters:

* **<ceph_dashboard_base_url>**: Base URL where Ceph Dashboard is accessible (e.g., ``https://cephdashboard.local``)
* **<idp_metadata>**: URL to remote (``http://``, ``https://``) or local (``file://``) path or content of the IdP metadata XML (e.g., ``https://myidp/metadata``, ``file:///home/myuser/metadata.xml``).
* **<idp_username_attribute>** *(optional)*: Attribute that should be used to get the username from the authentication response. Defaults to ``uid``.
* **<idp_entity_id>** *(optional)*: Use this when more than one entity id exists on the IdP metadata.
* **<sp_x_509_cert> / <sp_private_key>** *(optional)*: File path of the certificate that should be used by Ceph Dashboard (Service Provider) for signing and encryption (these file paths should be accessible from the active ceph-mgr instance).

.. note::

  The issuer value of SAML requests follows this pattern:
  **<ceph_dashboard_base_url>**/auth/saml2/metadata. If
  ``mgr/dashboard/url_prefix`` is set, the prefix comes before ``/auth``:
  **<ceph_dashboard_base_url>**/**<url_prefix>**/auth/saml2/metadata.

To display the current SAML 2.0 configuration, use the following command:

.. prompt:: bash #

   ceph dashboard sso show saml2

.. note::

  For more information about ``onelogin_settings``, please check the `python3-saml documentation <https://github.com/SAML-Toolkits/python3-saml>`_.

To disable SSO:

.. prompt:: bash #

   ceph dashboard sso disable

To check if SSO is enabled:

.. prompt:: bash #

   ceph dashboard sso status

To enable SSO:

.. prompt:: bash #

   ceph dashboard sso enable saml2
