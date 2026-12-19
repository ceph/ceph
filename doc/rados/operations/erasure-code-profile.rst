.. _erasure-code-profiles:

=====================
Erasure code profiles
=====================

.. meta::
   :description: The ceph osd erasure-code-profile commands that set, get, list, and remove erasure code profiles, their parameters and defaults, and how profiles are created and deleted with pools.
   :ceph-page-type: reference

Erasure code is defined by a **profile** and is used when creating an
erasure coded pool and the associated CRUSH rule.

The **default** erasure code profile (which is created when the Ceph
cluster is initialized) will split the data into 2 equal-sized chunks,
and have 2 parity chunks of the same size. It will take as much space
in the cluster as a 2-replica pool but can sustain the data loss of 2
chunks out of 4. It is described as a profile with **k=2** and **m=2**,
meaning the information is spread over four OSD (k+m == 4) and two of
them can be lost.

To improve redundancy without increasing raw storage requirements, a
new profile can be created. For instance, a profile with **k=10** and
**m=4** can sustain the loss of four (**m=4**) OSDs by distributing an
object on fourteen (k+m=14) OSDs. The object is first divided in
**10** chunks (if the object is 10MB, each chunk is 1MB) and **4**
coding chunks are computed, for recovery (each coding chunk has the
same size as the data chunk, i.e. 1MB). The raw space overhead is only
40% and the object will not be lost even if four OSDs break at the
same time.

.. warning:: In the Umbrella release, the SHEC and CLAY plugins are deprecated.
   All Jerasure techniques, other than the default ``reed_sol_van`` technique,
   are also deprecated. In the Vampire release, the LRC plugin is deprecated.
   Support for these deprecated plugins and techniques will be removed in the
   Whiplash release.

.. _list of available plugins:

.. toctree::
	:maxdepth: 1

	erasure-code-jerasure
	erasure-code-isa
	erasure-code-lrc
	erasure-code-shec
	erasure-code-clay

.. _erasure-code-profile-lifecycle:

Profile lifecycle
=================

An erasure code profile is deleted with the last pool that uses it.

A profile is created in one of two ways:

* explicitly, with ``ceph osd erasure-code-profile set`` (see below), before
  creating the pool that uses it, or
* automatically, when an erasure-coded pool is created without a profile name
  (or with ``default``). The pool gets a profile of its own, named
  ``{pool-name}-k{k}-m{m}``: a copy of the ``default`` profile with the
  ``k``, ``m`` and CRUSH options given on the command line. For example, the
  following command creates a profile named ``ecpool-k4-m2`` and a pool that
  uses it:

  .. prompt:: bash $

     ceph osd pool create ecpool erasure --k 4 --m 2

  If a profile of that name already exists with the same contents, it is used.
  If it exists with other contents, the command fails: remove that profile, or
  name it with ``--erasure_code_profile``.

The ``default`` profile is a template that no pool uses. It holds what a pool
gets when it names no profile, including its placement: ``crush-root``,
``crush-zone-failure-domain``, ``crush-failure-domain`` and
``crush-device-class`` (empty for no class). The profile always has these
four: a key it lacks is filled in from :confval:`osd_pool_default_root`,
:confval:`osd_pool_default_zone_failure_domain`,
:confval:`osd_pool_default_osd_failure_domain` or
:confval:`osd_pool_default_class` when the profile is created or set again.
``ceph osd pool default set --k {k} --m {m}``
changes its ``k`` and ``m`` and keeps its other keys. While the default pool
type is ``erasure``, ``ceph osd pool default set`` writes ``--root``,
``--zone_failure_domain``, ``--osd_failure_domain``, ``--class`` and
``--no-class`` into it, instead of into the options. It refuses ``--k`` and
``--m`` while the default pool type is ``replicated``, unless it is also given
``--pool_type erasure``, which makes every later pool that names no type an
erasure-coded pool.
``ceph osd erasure-code-profile set default ...`` replaces the whole profile:
with ``osd_pool_default_erasure_code_profile`` and the keys given, or with only
the keys given if they name another plugin. Pools created before the change
keep their own copies.

When the last pool that uses a profile is deleted, the profile is deleted as
well, however it was created. The ``default`` profile is never deleted in this
way. Every erasure-coded pool gets a CRUSH rule of its own, named after the
pool, unless it is given one; a CRUSH rule is likewise deleted when the last
pool that uses it is deleted.

To create another pool with a profile whose last pool has been deleted, set the
profile again first.

osd erasure-code-profile set
============================

To create a new erasure code profile::

	ceph osd erasure-code-profile set {name} \
             [{directory=directory}] \
             [{plugin=plugin}] \
             [{stripe_unit=stripe_unit}] \
             [{key=value} ...] \
             [--force] \
             [--yes-i-really-mean-it]

Where:

``{directory=directory}``

:Description: Set the **directory** name from which the erasure code
              plugin is loaded.

:Type: String
:Required: No.
:Default: /usr/lib/ceph/erasure-code

``{plugin=plugin}``

:Description: Use the erasure code **plugin** to compute coding chunks
              and recover missing chunks. See the `list of available
              plugins`_ for more information.

:Type: String
:Required: No.
:Default: isa

``{stripe_unit=stripe_unit}``

:Description: The amount of data in a data chunk, per stripe. For
              example, a profile with 2 data chunks and stripe_unit=4K
              would put the range 0-4K in chunk 0, 4K-8K in chunk 1,
              then 8K-12K in chunk 0 again. This should be a multiple
              of 4K for best performance. The default value is taken
              from the monitor config option
              ``osd_pool_erasure_code_stripe_unit`` when a pool is
              created.  The stripe_width of a pool using this profile
              will be the number of data chunks multiplied by this
              stripe_unit. See :ref:`rados_ops_erasure_coding_optimizations`
              for more information. ``ceph osd pool create`` refuses a
              profile whose stripe_unit is not a multiple of 4K unless
              ``--yes-i-really-mean-it`` is given, and always for a pool
              over zones.


:Type: String
:Required: No.

``{key=value}``

:Description: The semantic of the remaining key/value pairs is defined
              by the erasure code plugin.

:Type: String
:Required: No.

``--force``

:Description: Allow setting a non-4K-aligned stripe_unit. With
              ``--yes-i-really-mean-it``, also allow a ``blaum_roth``
              profile whose ``w+1`` is not prime.

:Type: Boolean
:Required: No.

``--yes-i-really-mean-it``

:Description: Override a profile that a pool uses. OSDs read a pool's
              profile whenever they load its PGs, so changing the ``k``,
              ``m`` or plugin of a profile that a pool uses corrupts the
              pool's data. A profile that no pool uses, such as
              ``default``, can be changed without it.

:Type: Boolean
:Required: No.

osd erasure-code-profile rm
============================

To remove an erasure code profile::

	ceph osd erasure-code-profile rm {name}

If the profile is referenced by a pool, the deletion will fail.

It is rarely necessary to remove a profile, because a profile is deleted
automatically with the last pool that uses it (see
:ref:`erasure-code-profile-lifecycle`). Removing a profile that does not exist
succeeds and reports that the profile does not exist.

.. warning:: Removing an erasure code profile using ``osd erasure-code-profile rm`` does not delete a CRUSH rule created from it. A rule that a pool used is deleted with the last pool that uses it. To remove a rule that no pool has used, run ``ceph osd crush rule rm {rule-name}``.

osd erasure-code-profile get
============================

To display an erasure code profile::

	ceph osd erasure-code-profile get {name}

osd erasure-code-profile ls
===========================

To list the names of all erasure code profiles::

	ceph osd erasure-code-profile ls

