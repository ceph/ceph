.. _install-upgrading-ceph:

==========================
 Upgrading Ceph (overview)
==========================

.. meta::
   :description: Where to find current Ceph upgrade instructions and per-release upgrade steps.

The old ``install/upgrading-ceph`` chapter described version-to-version upgrades
for pre-cephadm clusters. That content is no longer maintained as a single
page. Use the guides below instead.

**cephadm clusters**

  Follow :doc:`/cephadm/upgrade` for upgrading a cluster that cephadm manages.

**Release-specific requirements**

  Each stable release documents mandatory ordering, daemon flags, and special
  cases in its release notes. See the `Ceph release notes index
  <https://docs.ceph.com/en/latest/releases/>`_ and open the notes for your
  target release before you upgrade.

**Manual (non-cephadm) clusters**

  Manual upgrade steps vary by release and deployment tool. Start from
  :ref:`install-manual` and the release notes for the version you are moving to.