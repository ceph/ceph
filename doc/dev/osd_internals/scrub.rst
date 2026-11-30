
Scrub internals and diagnostics
===============================

Scrubbing Behavior Table
------------------------

+-------------------------------------------------+----------+-----------+---------------+----------------------+
|                                          Flags  | none     | noscrub   | nodeep_scrub  | noscrub/nodeep_scrub |
+=================================================+==========+===========+===============+======================+
| Periodic tick                                   |   S      |    X      |     S         |         X            |
+-------------------------------------------------+----------+-----------+---------------+----------------------+
| Periodic tick after osd_deep_scrub_interval     |   D      |    D      |     S         |         X            |
+-------------------------------------------------+----------+-----------+---------------+----------------------+
| Initiated scrub                                 |   S      |    S      |     S         |         S            |
+-------------------------------------------------+----------+-----------+---------------+----------------------+
| Initiated scrub after osd_deep_scrub_interval   |   D      |    D      |     S         |         S            |
+-------------------------------------------------+----------+-----------+---------------+----------------------+
| Initiated deep scrub                            |   D      |    D      |     D         |         D            |
+-------------------------------------------------+----------+-----------+---------------+----------------------+

- X = Do nothing
- S = Do regular scrub
- D = Do deep scrub

State variables
---------------

- Periodic tick state is ``!must_scrub && !must_deep_scrub && !time_for_deep``
- Periodic tick after ``osd_deep_scrub_interval state is !must_scrub && !must_deep_scrub && time_for_deep``
- Initiated scrub state is ``must_scrub && !must_deep_scrub && !time_for_deep``
- Initiated scrub after ``osd_deep_scrub_interval`` state is ``must_scrub && !must_deep_scrub && time_for_deep``
- Initiated deep scrub state is ``must_scrub && must_deep_scrub``

Scrub Reservations
------------------

An OSD daemon command dumps total local and remote reservations::

  ceph daemon osd.<id> dump_scrub_reservations


Selecting the authoritative version of an object
------------------------------------------------

Once the scrub maps of a chunk are collected from all the shards of the
acting set, the Primary handles the objects of the chunk one by one
(``ScrubBackend::scrub_object()``). For each RADOS object, the versions of the
object held by the shards are compared, and one of them is selected as the
*authoritative* one. All other versions are compared against it, and the shards
found to differ (or on which the object is missing) are the ones to be
repaired.

The selection is performed in three steps:

#. Each shard's version of the object is evaluated on its own
   (``ScrubBackend::shard_sanity()``), and the problems found are graded:

   - a shard that cannot be read (a read or a stat error, an EC hash or size
     error), or one for which the object info is missing or cannot be decoded,
     is never a candidate;
   - other problems only show that the shard's version of the object is not
     self-consistent: an object size that does not match the object info, a
     missing or a corrupt snapset or EC hash info, or (replicated pools) a data
     or omap digest that does not match the digest recorded in the object
     info.

   The non-primary shards of an erasure-coded pool with EC optimizations
   enabled are never candidates, as their metadata is not updated on every
   write.

#. The candidates are the shards with no problem detected. Only if there are
   none, the least damaged of the readable shards are the candidates.

#. The object's attributes are examined one after the other, in this order:
   the object version, the object info, the snapset, the data digest and the
   omap digest (replicated pools only), the user attributes, and the EC hash
   info. For each attribute, the *mode* (the most common value among the
   remaining candidates) is selected, and the candidates not holding that
   value are dropped. If there is no single most common value (always the case
   when only two candidates remain, and the two disagree):

   - for the object version: the newest of the tied versions is selected;
   - for all other attributes: the value held by the Primary is selected, if
     the Primary is one of the tied candidates.

   All attributes but the version and the digests are compared using CRCs that
   are computed once per shard (``ScrubBackend::compute_vote_keys()``).

Of the remaining candidates, the Primary (if one of them) is the one selected.

Note that a version of the object for which any problem was detected is never
used as the source for a repair, even if it was selected (in step 2) as the
authoritative one. Selecting such a version only affects what is reported for
the object.

Snapsets
~~~~~~~~

The checks involving a snapset (``ScrubBackend::scrub_snapshot_metadata()``)
require the head object and all of its clones. As a snapset might be split
between two chunks, the objects of a set that is not yet complete are kept, to
be handled once a following chunk completes the set
(``ScrubBackend::clean_meta_map()``).
