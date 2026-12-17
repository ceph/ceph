.. _ceph-releases-index:
.. _ceph-releases-general:

=====================
Ceph Releases
=====================

.. _active-releases:

Active Releases
---------------

The following Ceph releases are actively maintained and receive periodic backports and
security fixes.

.. ceph_releases:: releases.yml current

.. toctree::
   :maxdepth: 1
   :hidden:

   Umbrella (v21.2.*) <umbrella>
   Tentacle (v20.2.*) <tentacle>
   Squid (v19.2.*) <squid>

.. ceph_timeline_gantt:: releases.yml umbrella tentacle squid


Understanding the release cycle
-------------------------------

Ceph has an annual major release cycle, officially targeting the month of
March. Each major release series receives a name (e.g., 'Vampire') and a major
release number (e.g., 22 for Vampire because 'V' is the 22nd letter of the
English alphabet).

Releases are generally named after a species of cephalopod or related term.

Ceph follows a flavor of semantic versioning. Version numbers have three components, ``X.Y.Z``.  ``X`` identifies the release
cycle (e.g., 22 for Vampire).  ``Y`` identifies the release type:

* ``X.0.Z`` - development checkpoint tag in preparation for release ``X`` (both before or after branching off of the ``main`` branch).
* ``X.1.Z`` - release candidates for ``X`` (for community testing on ephemeral clusters that are not critical)
* ``X.2.Z`` - stable/bugfix releases (for production clusters)
* ``X.3.0`` - development checkpoint tag on ``main`` after branching release X in preparation for release X+1.

Generally, clusters will always run a ``X.2.Z`` release.

.. note::

   The scheme above applies up to Vampire (22). Starting with Whiplash (23),
   Ceph plans to use `Semantic Versioning 2.0 <https://semver.org>`_ with an
   explicit ``VERSION`` file. The planned GA release is ``X.1.0``, and the
   planned pre-release versions are ``X.0.Z-dev``, ``X.0.Z-rc.N`` and
   ``X.0.Z-stream``. Upgrades from the two previous major releases stay
   supported. See :ref:`dev-release-versioning` and
   `tracker issue 78900 <https://tracker.ceph.com/issues/78900>`_.

Release candidates
^^^^^^^^^^^^^^^^^^

There is a feature freeze roughly two months prior to the planned
initial stable release, after which focus shifts to stabilization and
bug fixes only. Release candidates are published every 1-2 weeks and are
intended for final testing and validation of the upcoming stable release.

Stable releases
^^^^^^^^^^^^^^^

Once the initial stable release (``X.2.0``) is published, there are semi-regular
point releases containing bug fixes and (very occasionally) feature
backports.  Bug fixes are accumulated and included in the next point release.

* Stable point releases occur approximately every 8 weeks.
* Intended for production deployments
* Bug fix backports for 2 full release cycles (2 years).
* Online, rolling upgrade support and testing from the last two
  stable releases.
* Online, rolling upgrade support and testing from prior stable point
  releases

Lifetime of stable releases
^^^^^^^^^^^^^^^^^^^^^^^^^^^

The lifetime of a stable release series is approximately 24 months
(i.e., two 12 month release cycles) after the initial stable release
(``X.2.0``). For example, the Tentacle series (``20.2.z``) will reach end-of-life
(EOL) shortly after Vampire (``22.2.0``) is released. The lifetime of a release
varies depending on how quickly stable releases are published.

.. ceph_releases_gantt:: releases.yml

Release History
---------------

The release history of the currently maintained release branches follows.

.. ceph_timeline:: releases.yml umbrella tentacle squid

Archived Releases
-----------------

The following older Ceph releases are no longer maintained; they will not
receive bug fixes or backports.

.. ceph_releases:: releases.yml eol

.. toctree::
   :maxdepth: 1
   :hidden:

   Reef (v18.2.*) <reef>
   Quincy (v17.2.*) <quincy>
   Pacific (v16.2.*) <pacific>
   Octopus (v15.2.*) <octopus>
   Nautilus (v14.2.*) <nautilus>
   Mimic (v13.2.*) <mimic>
   Luminous (v12.2.*) <luminous>
   Kraken (v11.2.*) <kraken>
   Jewel (v10.2.*) <jewel>
   Infernalis (v9.2.*) <infernalis>
   Hammer (v0.94.*) <hammer>
   Giant (v0.87.*) <giant>
   Firefly (v0.80.*) <firefly>
   Emperor (v0.72.*) <emperor>
   Dumpling (v0.67.*) <dumpling>
   Cuttlefish (v0.61.*) <cuttlefish>
   Bobtail (v0.56.*) <bobtail>
   Argonaut (v0.48.*) <argonaut>


.. _Umbrella: umbrella
.. _21.2.1: umbrella#v21-2-1-umbrella
.. _21.2.0: umbrella#v21-2-0-umbrella

.. _Tentacle: tentacle
.. _20.2.0: tentacle#v20-2-0-tentacle
.. _20.2.1: tentacle#v20-2-1-tentacle
.. _20.2.2: tentacle#v20-2-2-tentacle
.. _20.2.3: tentacle#v20-2-3-tentacle
.. _20.2.4: tentacle#v20-2-4-tentacle
.. _20.2.5: tentacle#v20-2-5-tentacle

.. _Squid: squid
.. _19.2.0: squid#v19-2-0-squid
.. _19.2.1: squid#v19-2-1-squid
.. _19.2.2: squid#v19-2-2-squid
.. _19.2.3: squid#v19-2-3-squid
.. _19.2.4: squid#v19-2-4-squid
.. _19.2.5: squid#v19-2-5-squid
.. _19.2.6: squid#v19-2-6-squid
.. _19.2.7: squid#v19-2-7-squid

.. _Reef: reef
.. _18.2.0: reef#v18-2-0-reef
.. _18.2.1: reef#v18-2-1-reef
.. _18.2.2: reef#v18-2-2-reef
.. _18.2.4: reef#v18-2-4-reef
.. _18.2.5: reef#v18-2-5-reef
.. _18.2.6: reef#v18-2-6-reef
.. _18.2.7: reef#v18-2-7-reef
.. _18.2.8: reef#v18-2-8-reef

.. _Quincy: quincy
.. _17.2.0: quincy#v17-2-0-quincy
.. _17.2.1: quincy#v17-2-1-quincy
.. _17.2.2: quincy#v17-2-2-quincy
.. _17.2.3: quincy#v17-2-3-quincy
.. _17.2.4: quincy#v17-2-4-quincy
.. _17.2.5: quincy#v17-2-5-quincy
.. _17.2.6: quincy#v17-2-6-quincy
.. _17.2.7: quincy#v17-2-7-quincy
.. _17.2.8: quincy#v17-2-8-quincy
.. _17.2.9: quincy#v17-2-9-quincy

.. _Pacific: pacific
.. _16.2.15: pacific#v16-2-15-pacific
.. _16.2.14: pacific#v16-2-14-pacific
.. _16.2.13: pacific#v16-2-13-pacific
.. _16.2.12: pacific#v16-2-12-pacific
.. _16.2.11: pacific#v16-2-11-pacific
.. _16.2.10: pacific#v16-2-10-pacific
.. _16.2.9: pacific#v16-2-9-pacific
.. _16.2.8: pacific#v16-2-8-pacific
.. _16.2.7: pacific#v16-2-7-pacific
.. _16.2.6: pacific#v16-2-6-pacific
.. _16.2.5: pacific#v16-2-5-pacific
.. _16.2.4: pacific#v16-2-4-pacific
.. _16.2.3: pacific#v16-2-3-pacific
.. _16.2.2: pacific#v16-2-2-pacific
.. _16.2.1: pacific#v16-2-1-pacific
.. _16.2.0: pacific#v16-2-0-pacific

.. _Octopus: octopus
.. _15.2.17: octopus#v15-2-17-octopus
.. _15.2.16: octopus#v15-2-16-octopus
.. _15.2.15: octopus#v15-2-15-octopus
.. _15.2.14: octopus#v15-2-14-octopus
.. _15.2.13: octopus#v15-2-13-octopus
.. _15.2.12: octopus#v15-2-12-octopus
.. _15.2.11: octopus#v15-2-11-octopus
.. _15.2.10: octopus#v15-2-10-octopus
.. _15.2.9: octopus#v15-2-9-octopus
.. _15.2.8: octopus#v15-2-8-octopus
.. _15.2.7: octopus#v15-2-7-octopus
.. _15.2.6: octopus#v15-2-6-octopus
.. _15.2.5: octopus#v15-2-5-octopus
.. _15.2.4: octopus#v15-2-4-octopus
.. _15.2.3: octopus#v15-2-3-octopus
.. _15.2.2: octopus#v15-2-2-octopus
.. _15.2.1: octopus#v15-2-1-octopus
.. _15.2.0: octopus#v15-2-0-octopus

.. _Nautilus: nautilus
.. _14.2.22: nautilus#v14-2-22-nautilus
.. _14.2.21: nautilus#v14-2-21-nautilus
.. _14.2.20: nautilus#v14-2-20-nautilus
.. _14.2.19: nautilus#v14-2-19-nautilus
.. _14.2.18: nautilus#v14-2-18-nautilus
.. _14.2.17: nautilus#v14-2-17-nautilus
.. _14.2.16: nautilus#v14-2-16-nautilus
.. _14.2.15: nautilus#v14-2-15-nautilus
.. _14.2.14: nautilus#v14-2-14-nautilus
.. _14.2.13: nautilus#v14-2-13-nautilus
.. _14.2.12: nautilus#v14-2-12-nautilus
.. _14.2.11: nautilus#v14-2-11-nautilus
.. _14.2.10: nautilus#v14-2-10-nautilus
.. _14.2.9: nautilus#v14-2-9-nautilus
.. _14.2.8: nautilus#v14-2-8-nautilus
.. _14.2.7: nautilus#v14-2-7-nautilus
.. _14.2.6: nautilus#v14-2-6-nautilus
.. _14.2.5: nautilus#v14-2-5-nautilus
.. _14.2.4: nautilus#v14-2-4-nautilus
.. _14.2.3: nautilus#v14-2-3-nautilus
.. _14.2.2: nautilus#v14-2-2-nautilus
.. _14.2.1: nautilus#v14-2-1-nautilus
.. _14.2.0: nautilus#v14-2-0-nautilus

.. _Mimic: mimic
.. _13.2.10: mimic#v13-2-10-mimic
.. _13.2.9: mimic#v13-2-9-mimic
.. _13.2.8: mimic#v13-2-8-mimic
.. _13.2.7: mimic#v13-2-7-mimic
.. _13.2.6: mimic#v13-2-6-mimic
.. _13.2.5: mimic#v13-2-5-mimic
.. _13.2.4: mimic#v13-2-4-mimic
.. _13.2.3: mimic#v13-2-3-mimic
.. _13.2.2: mimic#v13-2-2-mimic
.. _13.2.1: mimic#v13-2-1-mimic
.. _13.2.0: mimic#v13-2-0-mimic

.. _Luminous: luminous
.. _12.2.13: luminous#v12-2-13-luminous
.. _12.2.12: luminous#v12-2-12-luminous
.. _12.2.11: luminous#v12-2-11-luminous
.. _12.2.10: luminous#v12-2-10-luminous
.. _12.2.9: luminous#v12-2-9-luminous
.. _12.2.8: luminous#v12-2-8-luminous
.. _12.2.7: luminous#v12-2-7-luminous
.. _12.2.6: luminous#v12-2-6-luminous
.. _12.2.5: luminous#v12-2-5-luminous
.. _12.2.4: luminous#v12-2-4-luminous
.. _12.2.3: luminous#v12-2-3-luminous
.. _12.2.2: luminous#v12-2-2-luminous
.. _12.2.1: luminous#v12-2-1-luminous
.. _12.2.0: luminous#v12-2-0-luminous

.. _Kraken: kraken
.. _11.2.1: kraken#v11-2-1-kraken
.. _11.2.0: kraken#v11-2-0-kraken
.. _11.0.2: kraken#v11-0-2-kraken

.. _Jewel: jewel
.. _10.2.11: jewel#v10-2-11-jewel
.. _10.2.10: jewel#v10-2-10-jewel
.. _10.2.9: jewel#v10-2-9-jewel
.. _10.2.8: jewel#v10-2-8-jewel
.. _10.2.7: jewel#v10-2-7-jewel
.. _10.2.6: jewel#v10-2-6-jewel
.. _10.2.5: jewel#v10-2-5-jewel
.. _10.2.4: jewel#v10-2-4-jewel
.. _10.2.3: jewel#v10-2-3-jewel
.. _10.2.2: jewel#v10-2-2-jewel
.. _10.2.1: jewel#v10-2-1-jewel
.. _10.2.0: jewel#v10-2-0-jewel

.. _10.1.2: jewel#v10-1-2-jewel-release-candidate
.. _10.1.1: jewel#v10-1-1-jewel-release-candidate
.. _10.1.0: jewel#v10-1-0-jewel-release-candidate
.. _10.0.5: jewel#v10-0-5
.. _10.0.3: jewel#v10-0-3
.. _10.0.2: jewel#v10-0-2
.. _10.0.1: jewel#v10-0-1
.. _10.0.0: jewel#v10-0-0

.. _Infernalis: infernalis
.. _9.2.1: infernalis#v9-2-1-infernalis
.. _9.2.0: infernalis#v9-2-0-infernalis

.. _9.1.0: infernalis#v9-1-0
.. _9.0.3: infernalis#v9-0-3
.. _9.0.2: infernalis#v9-0-2
.. _9.0.1: infernalis#v9-0-1
.. _9.0.0: infernalis#v9-0-0

.. _0.94.10: hammer#v0-94-10-hammer
.. _0.94.9: hammer#v0-94-9-hammer
.. _0.94.8: hammer#v0-94-8-hammer
.. _0.94.7: hammer#v0-94-7-hammer
.. _0.94.6: hammer#v0-94-6-hammer
.. _0.94.5: hammer#v0-94-5-hammer
.. _0.94.4: hammer#v0-94-4-hammer
.. _0.94.3: hammer#v0-94-3-hammer
.. _0.94.2: hammer#v0-94-2-hammer
.. _0.94.1: hammer#v0-94-1-hammer
.. _0.94: hammer#v0-94-hammer
.. _Hammer: hammer

.. _0.93: hammer#v0-93
.. _0.92: hammer#v0-92
.. _0.91: hammer#v0-91
.. _0.90: hammer#v0-90
.. _0.89: hammer#v0-89
.. _0.88: hammer#v0-88

.. _0.87.2: giant#v0-87-2-giant
.. _0.87.1: giant#v0-87-1-giant
.. _0.87: giant#v0-87-giant
.. _Giant: giant

.. _0.86: giant#v0-86
.. _0.85: giant#v0-85
.. _0.84: giant#v0-84
.. _0.83: giant#v0-83
.. _0.82: giant#v0-82
.. _0.81: giant#v0-81

.. _0.80.11: firefly#v0-80-11-firefly
.. _0.80.10: firefly#v0-80-10-firefly
.. _0.80.9: firefly#v0-80-9-firefly
.. _0.80.8: firefly#v0-80-8-firefly
.. _0.80.7: firefly#v0-80-7-firefly
.. _0.80.6: firefly#v0-80-6-firefly
.. _0.80.5: firefly#v0-80-5-firefly
.. _0.80.4: firefly#v0-80-4-firefly
.. _0.80.3: firefly#v0-80-3-firefly
.. _0.80.2: firefly#v0-80-2-firefly
.. _0.80.1: firefly#v0-80-1-firefly
.. _0.80: firefly#v0-80-firefly
.. _Firefly: firefly

.. _0.79: firefly#v0-79
.. _0.78: firefly#v0-78
.. _0.77: firefly#v0-77
.. _0.76: firefly#v0-76
.. _0.75: firefly#v0-75
.. _0.74: firefly#v0-74
.. _0.73: firefly#v0-73

.. _0.72.2: emperor#v0-72-2-emperor
.. _0.72.1: emperor#v0-72-1-emperor
.. _0.72: emperor#v0-72-emperor
.. _Emperor: emperor

.. _0.71: dumpling#v0-71
.. _0.70: dumpling#v0-70
.. _0.69: dumpling#v0-69
.. _0.68: dumpling#v0-68

.. _0.67.11: dumpling#v0-67-11-dumpling
.. _0.67.10: dumpling#v0-67-10-dumpling
.. _0.67.9: dumpling#v0-67-9-dumpling
.. _0.67.8: dumpling#v0-67-8-dumpling
.. _0.67.7: dumpling#v0-67-7-dumpling
.. _0.67.6: dumpling#v0-67-6-dumpling
.. _0.67.5: dumpling#v0-67-5-dumpling
.. _0.67.4: dumpling#v0-67-4-dumpling
.. _0.67.3: dumpling#v0-67-3-dumpling
.. _0.67.2: dumpling#v0-67-2-dumpling
.. _0.67.1: dumpling#v0-67-1-dumpling
.. _0.67: dumpling#v0-67-dumpling
.. _Dumpling:  dumpling

