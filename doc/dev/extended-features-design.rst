===========================================
 Extended Features: Feature Bits beyond 64
===========================================

Ceph should stop adding connection feature bits. Instead, every new
compatibility contract gets its own number in an append-only registry. The
numbers are exchanged in the msgr2 banner and recorded for every daemon in the
cluster maps. Code then gates on features, never on release names, so a build
can carry a backported feature and say exactly what it carries. Kernels take
part with a small msgr2 patch. Peers on msgr1 stop at W's release marker: they
keep working, but without the features that need the extended set.

Why
===

Ceph has run out of connection feature bits just as it needs many more. All 64
have been used, only three are free, and each new use of an old bit risks being
misread by an older peer. Features also do not always arrive a whole release at
a time: a stable release can take a backport, and a kernel implements some of a
release's features but not others. So each feature needs its own number, and a
peer can then say exactly what it supports.

msgr1 has no room for more bits, and msgr2 does. So new features have to depend
on msgr2, and clusters still on msgr1 have to move. msgr2 has been available
since Nautilus, but some clusters never enabled it and kernel clients still
default to msgr1. Dropping msgr1 outright in W would break them, so the move is
staged, with a reason to upgrade and a deadline.

**The carrot: what msgr2 brings.**

- **New features.** From W, features that use the new numbers work only over
  msgr2.
- **Better security.** Security work planned for W goes into msgr2 only:
  AES-256 encryption, post-quantum forward secrecy and key rotation (`#74488
  <https://github.com/ceph/ceph/pull/74488>`__), and TLS (in design). msgr1
  will not get any of it.

**The stick: msgr1 between daemons ends after W.**

.. list-table::
   :header-rows: 1

   * - Release
     - Daemons on msgr1
     - Clients on msgr1
   * - Umbrella
     - Work. The Vampire health error may be backported
     - Work
   * - Vampire
     - Work, but the cluster reports a health error until every daemon has a
       msgr2 address
     - Work, with no error
   * - W
     - Work, for the last time. They get W's release marker, but no feature
       that needs msgr2
     - Work, without the new features. Refused only once such a feature is in
       use
   * - After W
     - Not supported. The upgrade is refused until every daemon uses msgr2
     - Still accepted, at W's feature level

The error starts in Vampire because a cluster can upgrade from Vampire straight
to the release after W, so it may never run W. For most clusters the fix is one
command, ``ceph mon enable-msgr2``. Clients are treated more gently because a
kernel is often upgraded on a different schedule from the cluster; `Kernel
client`_ covers how they move. Removing msgr1 altogether is likely to be
considered in about five years (around 2031), or sooner if security
requirements demand it.

In brief
========

The design builds on an earlier one for extended features in msgr2 (`#73604
<https://github.com/ceph/ceph/pull/73604>`__), which it replaces, and adds a
registry, recorded daemon sets and release gates. Part of it exists as code:
see `Draft implementation`_.

- **One number per contract.** An append-only registry gives each new
  compatibility contract its own extended feature number. A number is never
  reused and never stands for more than one thing. There are no incarnations,
  and W's release marker bit is the last.
- **Merge the number, then ship.** A number becomes official when it merges to
  main, normally with its feature. A one-line reservation is needed only if a
  build or a kernel will use it sooner. A backport changes *when* a feature
  arrives, never *what* it is.
- **Carried in the msgr2 banner.** One msgr2 banner bit lets a peer append its
  extended set to the banner. The banner is sent before authentication, so the
  mon can turn away a client cleanly at authentication. A peer that does not
  set the bit sees no change.
- **Recorded for every daemon.** The mons record each OSD's set in the OSDMap,
  and each mon's set at election, so "every OSD has feature X" can be checked.
  This is what tells apart two builds of one release, for example during an
  upgrade between point releases.
- **Gated by feature, not by release.** Code tests features. Release names live
  only in one release-gate table, which has a hook for backporting a feature to
  an earlier release.
- **Required by release, or on first use.** Requiring a feature of OSDs, or of
  clients, is one-way. OSD features are required with their release. A client
  feature is required by the first command that needs it, which checks
  connected and recently seen clients first. After W, requiring a release
  requires every feature that the registry places in that release. Up to W, a
  release can be required without msgr2, and OSD features that need msgr2 are
  added once every OSD uses it.
- **Kernels take part through msgr2.** A kernel advertises the features it
  implements, one by one, with a small patch to ``prepare_banner()``. Required
  OSD features are mirrored into the client part of the OSDMap, so a kernel
  learns them without decoding OSD state.
- **The last legacy bits are kept for msgr1, up to W.** One of the three free
  connection bits (51, 55, 63) becomes ``SERVER_W``, the last release marker.
  The other two are kept for features that a kernel must advertise over msgr1.

Draft implementation
====================

Part of this design exists as draft pull requests. They show that the wire
format and the clean refusal work, and they are open for comment, but the
design comes first: the code will follow whatever is agreed here.

.. list-table::
   :header-rows: 1

   * - Pull request
     - What it has
   * - `#75673 <https://github.com/ceph/ceph/pull/75673>`__
     - The registry: the list, the backport hook, vendor blocks, the CI check,
       a developer page and the reservation of msgr2 banner bits 2 to 5. It
       changes nothing on the wire
   * - `#73605 <https://github.com/ceph/ceph/pull/73605>`__
     - The extended set in the msgr2 banner, the refusal at authentication and
       ``ceph features extended``. It is stacked on `#75673
       <https://github.com/ceph/ceph/pull/75673>`__ and `#73638
       <https://github.com/ceph/ceph/pull/73638>`__
   * - `#73638 <https://github.com/ceph/ceph/pull/73638>`__
     - A MonClient fix that a clean refusal needs: ``authenticate()`` could
       report success after the mon refused the session
   * - `#75670 <https://github.com/ceph/ceph/pull/75670>`__
     - A first step with today's bits: pool migration is gated on feature bit
       54 rather than on the Vampire release

**Where the draft differs from this design.** The design is what is proposed;
the draft will be changed to match.

- **Client requirements.** The draft has ``ceph osd require-client-features``
  and ``ceph osd unrequire-client-features``, which name features, and it keeps
  the requirement in the mon store. In the design there is no such command: the
  first command that needs a client feature requires it, and the requirement is
  kept in the OSDMap.
- **Reserving numbers.** The draft's developer page asks for a reservation pull
  request for every number. In the design a number normally merges with its
  feature.
- **CI.** The draft's check does not yet catch a skipped number, or a new row
  that names a release other than the one main is building.

**Not in the draft yet.** No real feature uses an extended number: the only two
rows are for tests. Recorded daemon sets, required OSD features, the client
history, the check of extended features by OSDs, ``features_t`` for encoders,
the release-gate table, the new health checks and the kernel patches are still
to be written or published.

Adding a feature: the developer's view
======================================

A developer adds one line to a list and tests the feature by name. There is no
free bit to hunt for, no old bit to audit and no release constant to edit.

#. **Add a row** at the end of the list in ``src/include/ceph_features_ext.h``,
   with the next number, in the same pull request as the feature:

   .. code-block:: cpp

      X(2, EXAMPLE_A, "example_a", CLIENT | OSD, w)  /* PR NNNNN: what a peer that has it can do */

#. **Test it by name** wherever the code depends on what a peer understands:

   .. code-block:: cpp

      if (HAVE_FEATURE_EXT(con->get_features_ext(), EXAMPLE_A)) {
        // use the new encoding or operation
      }

#. **If it needs clients to have it**, have the command that turns it on
   require it. One shared helper checks connected and remembered clients, words
   the refusal and updates the map.

The rest follows from the row: advertising the feature, showing its name in
``ceph features``, and including it when its release is required.

**Two pull requests that pick the same number.** A number becomes official when
its pull request merges. Until then it is provisional, and nobody has to ask
for it. Every new row goes at the end of the list, so when one pull request
merges, the other gets a merge conflict and cannot merge by accident. Its
author rebases and takes the next number. Nothing else in the code changes,
because the code uses the name.

Test builds of two unmerged pull requests may use one number for different
things. Do not mix them in one cluster, or keep a cluster that ran one of them.

**When to reserve a number early.** Most features never need to. A one-line
pull request that adds the row as ``UNRELEASED`` is needed only when something
will use the number before the feature merges to main, such as a kernel patch
or a build that ships the feature first.

.. list-table::
   :header-rows: 1

   * - Mistake
     - What catches it
   * - Two pull requests take one number
     - A merge conflict; a duplicate also fails to compile
   * - A number is skipped, or a row is changed or removed
     - CI
   * - A slow pull request still names the release that main was building when
       it started
     - CI
   * - A feature ships without one it depends on
     - The build fails
   * - A backport uses a number that is not on main
     - CI on the stable branch

**Backporting** adds one line to the backport hook, and the feature's code does
not change.

Problem
=======

Main has three free connection feature bits (51, 55 and 63). Each release adds
several features that need one. Vampire alone has four, on two bits: pool
migration, pools over zones and internal versions v2 share bit 54, and the EC
sub-write watermark is keyed on ``SERVER_VAMPIRE``.

- **The bits are gone.** Every bit of the 64-bit ``CEPH_FEATURE_*`` word has
  been allocated at least once, and every bit since 2018 is a reused retired
  bit. Since 2017 Ceph has used about two bits a release, half of them
  ``SERVER_<release>`` markers. An audit found at most 10 more bits that could
  be freed (bit 60, eight daemon-only bits and ``SERVER_PACIFIC``). Each is
  reusable only three or four releases after it is deprecated.

- **Reuse is fragile.** A reused bit is safe only when paired with a marker
  that no older peer sends. Luminous to Nautilus clients still send the old
  meanings of bits 38, 50, 52 and 53, so on main they pass ``HAVE_FEATURE`` for
  ``CRUSH_MSR``, ``SERVER_TENTACLE``, ``SERVER_UMBRELLA`` and
  ``SERVER_VAMPIRE``; Octopus and Pacific clients pass it for ``SERVER_REEF``
  (bit 31). This was confirmed against a live cluster, and Pacific OSDs also
  looked like Reef (the v18.2.8 known issue). These clients are outside the two
  releases of userspace clients that are supported, so little breaks today, but
  every reuse needs this audit, and the next one may catch a supported client
  or a kernel.

- **A release marker claims a whole release.** Code tests ``SERVER_VAMPIRE`` or
  ``require_osd_release >= vampire``. An Umbrella build with a backported
  Vampire feature can neither send the marker (it claims too much) nor leave it
  out (it loses what it carries). The fix today is to patch release constants
  as part of the backport. For pool migration alone that is five places:

  - ``POOL_MIGRATION_MIN_COMPAT_CLIENT`` in ``src/osd/OSDMap.h``
  - ``NUM_ZONES_RELEASE`` in ``src/mon/OSDMonitor.h``
  - the ``require_osd_release < vampire`` check in ``src/mon/OSDMonitor.cc``
  - the Vampire row of ``ceph_release_features()`` in
    ``src/common/ceph_strings.cc``
  - the ECSubWrite v6 encoding, keyed on ``SERVER_VAMPIRE`` in
    ``src/osd/ECMsgTypes.cc``

- **Labels drift.** After those patches, a cluster with
  ``require_min_compat_client umbrella`` reports its clients as Vampire.

- **Scarcity puts several features on one bit.** Bit 54 means
  ``OSD_STRETCH_ZONES``, ``POOL_MIGRATION`` and ``INTERNAL_VERSIONS_V2``. A
  build that carries only pools over zones advertises bit 54, so it also claims
  pool migration, which it does not have. With one number per feature, a build
  claims exactly what it carries.

- **Builds of one release cannot be told apart.** During an upgrade to a point
  release that adds a backported feature, two builds of the same release carry
  different features. Gates based on the release see them as equal.

- **A kernel must audit a whole release to claim one feature.** Mainline
  kernels advertise markers up to Nautilus only, because each marker implies
  everything in its release. So the mons see them as an old release, and
  raising ``require_min_compat_client`` to Squid or later is refused while they
  are connected, unless forced. The pool migration port also had to claim
  ``SERVER_OCTOPUS``, because bit 54 is defined with that marker.

- **Separate copies of a number space drift.** The kernel's CephFS feature list
  has defined ``CEPHFS_FEATURE_SUBVOLUME_METRICS`` as 22 since Linux 7.1.
  Userspace has defined ``CEPHFS_FEATURE_CHARMAP`` as 22 since 19.2.3. So the
  MDS takes 7.1 and later kernels as supporting charmap, and lets them create
  names in case-insensitive directories without folding them. This has been
  reproduced on a cluster and filed as `tracker 84954
  <https://tracker.ceph.com/issues/84954>`__.

Requirements and scope
======================

The extension must keep everything a connection bit gives today (R1 to R6, from
`#73604 <https://github.com/ceph/ceph/pull/73604>`__). It must also fix the
problems above (R7 to R11).

.. list-table::
   :header-rows: 1

   * - ID
     - Requirement
     - Met by
   * - R1
     - Negotiate at connect, on every msgr2 connection, client or daemon
     - Extended set in the msgr2 banner
   * - R2
     - Enforce at connect
     - Messenger ``Policy`` requires extended features; mons refuse clients at
       authentication, OSDs at identification
   * - R3
     - Show who has what
     - ``ceph features``, the mon session dump, recorded daemon sets
   * - R4
     - Choose encodings by feature
     - ``features_t`` passed to the encoders that opt in
   * - R5
     - Reject cleanly, with a reason
     - Refusal at authentication, from `#73605
       <https://github.com/ceph/ceph/pull/73605>`__ and `#73638
       <https://github.com/ceph/ceph/pull/73638>`__
   * - R6
     - Change nothing for peers that do not opt in
     - Banner bit; receivers ignore unknown bits and bytes
   * - R7
     - One number per contract, never reused, no practical limit
     - Append-only registry, 4,096 numbers per release with room to grow
   * - R8
     - Tell apart builds of one release
     - Each daemon's set recorded in the maps
   * - R9
     - Gate by feature, not release
     - Release names only in one release-gate table, with a backport hook
   * - R10
     - Kernels claim features one by one, with a small change
     - A fixed bitmap sent from ``prepare_banner()``
   * - R11
     - Numbers stay valid when a feature is backported
     - The number merges to main before any build ships it

**Out of scope.**

- Retiring or renumbering legacy bits. They stay on the wire for good.
- Removing msgr1 for clients. The design ends msgr1 between daemons after W,
  and only starts its deprecation for clients. Removal is likely to be
  considered around 2031, or sooner if security requirements demand it.
- CephFS's own feature bitset and ``mon_feature_t``. They keep their own spaces
  for now (see the open questions).
- crimson. It can opt in later, at an estimated 60 to 90 lines.
- OSD-side refusal of operations on one pool, for example during a pool
  migration.
- Access control. Feature checks are compatibility gates; cephx caps remain the
  access control.

**Success criteria.**

- Backporting a feature patches no release constant. It adds one line to the
  release-gate hook.
- ``ceph features`` names every daemon's and client's extended features.
- A client that lacks a required feature fails in under a second, with the
  reason. The prototype measured 0.26 to 0.8 s.
- Unpatched kernels and older releases work unchanged while nothing is required
  of them.
- Apart from ``SERVER_W``, no new legacy bit is allocated for a feature that no
  kernel needs over msgr1.

How it fits together
====================

How features travel, and where they are checked:

.. code-block:: none

      Clients                 OSDs                    Mons
   (msgr2 banner)        (msgr2 banner)          (msgr2 banner,
         |                     |                  MMonElection)
         v                     v                       v
   +---------------------------------------------------------------+
   | Mon quorum                                                    |
   |   records each OSD's set, the quorum's set and the features   |
   |   that clients were last seen with                            |
   +---------------------------------------------------------------+
         |
         |  require-osd-release R, set-require-min-compat-client R,
         |  or the first command that needs a client feature
         v
   +---------------------------------------------------------------+
   | OSDMap requirements, one-way, readable by kernels             |
   |   require_osd_features_ext      require_client_features_ext   |
   +---------------------------------------------------------------+
         |                     |                       |
         v                     v                       v
   Mon, at client        Mon, at OSD boot:       OSDs, at client
   authentication:       refuses an OSD that     identification:
   refuses a client      lacks a required        refuse a client
   that lacks a          feature                 that lacks a
   required feature                              required feature

Every peer advertises its set in its msgr2 banner. The mons record each
daemon's set. Requiring a release, or using a feature for the first time, turns
features into one-way requirements in the OSDMap, and the mons and OSDs enforce
them. Separately, a sender chooses message encodings from the set its peer sent
on that connection.

Feature registry
================

One header, ``src/include/ceph_features_ext.h``, lists every extended feature
as a row of an X-macro list. Each row also says which peers the feature
concerns and the release that ships it. `#75673
<https://github.com/ceph/ceph/pull/75673>`__ has the list, with two test-only
rows.

.. code-block:: cpp

   // number  NAME       "name"      peers          release      contract
   X(  2,     EXAMPLE_A, "example_a", CLIENT | OSD, w)           // tracker NNNNN
   X(  3,     EXAMPLE_B, "example_b", OSD,          UNRELEASED)  // reserved, PR NNNNN

**The release column does three jobs.**

#. **It decides what a build advertises.** A build advertises a row when the
   row's release is not later than the build's own release, ``CEPH_RELEASE``. A
   reserved row is ``UNRELEASED``, so nobody advertises it. The pull request
   that implements the feature on main sets the release to the one main is
   building.
#. **It decides what a release requirement means.** After W, ``ceph osd
   require-osd-release R`` requires every OSD-scope row whose release is R or
   earlier, and ``set-require-min-compat-client R`` does the same for
   client-scope rows. Up to W the release marker is enough, because msgr1 is
   still allowed (see `Recording and requiring features`_).
#. **It labels peers.** ``ceph features`` derives a peer's release from the
   rows it advertises.

A build that backports a feature changes only that row's release, in a local
hook (see `Checking features in code`_). The number, the name and the contract
never change.

**Rules.**

- **Allocate in order, from 0.** This keeps the bitmap short. The top bit of
  every 64-bit word (63, 127, ...) is never given to a feature. Tests set these
  bits at random to check that peers ignore bits they do not know (a technique
  called GREASE, from TLS). Duplicate numbers fail to compile.
- **Never reuse, renumber or redefine a row.** A feature that is no longer
  needed keeps its row, marked retired.
- **An incompatible change takes a new number**, for example ``EXAMPLE_A_V2``.
  There are no incarnations.
- **A row states one contract.** Its comment says what a peer that advertises
  it promises to understand or do, and links the tracker or pull request.
- **Dependencies are checked at build time.** A row may list the rows it
  depends on. A build that would advertise a feature without its dependencies
  fails to compile.
- **The cap is 4,096 numbers a release.** Receivers keep at most 64 words and
  ignore the rest. A later release can raise the cap without a wire change.

**Reservation.** A number normally merges with its feature (see `Adding a
feature: the developer's view`_). If a build or a kernel will use it sooner, a
one-line pull request to main reserves it by adding the row as ``UNRELEASED``.
It must merge before any build that carries the number ships. A registry
steward, a role like the one that owns connection bits today, reviews these
within days. A reservation costs one bit in every banner, which is nothing
until the set needs another word.

**Vendor blocks.** Some builds carry features that are not in the main tree.
One row can delegate a block of 64 numbers to whoever maintains such a build,
so that its numbers never clash with the registry's. Other peers show those
bits as unknown and never require them.

**Mechanical checks.**

- A CI script compares the registry with the merge base. Rows may be added,
  with the next free number, and with either the release that main is building
  or UNRELEASED. Number, name, string and peers never change, and the release
  changes only from ``UNRELEASED``, once.
- The build generates a plain C header from the list, for the kernel to copy. A
  check script compares the kernel's copy with it. The CephFS bit-22 clash
  shows why: the same check should cover ``CEPHFS_FEATURE_*``.

Negotiation in msgr2
====================

The wire format is `#73605 <https://github.com/ceph/ceph/pull/73605>`__'s,
unchanged. One msgr2 banner bit, ``EXTENDED_FEATURES``, lets a peer append its
64-bit feature word and its extended set to the banner it already sends:

.. code-block:: none

   "ceph v2\n"  __le16 payload_len
   __le64 msgr2_supported    EXTENDED_FEATURES set here, never in required
   __le64 msgr2_required
   -- only if EXTENDED_FEATURES is set --
   __le64 features           the CEPH_FEATURE_* word, as sent in CLIENT_IDENT or SERVER_IDENT
   __le32 ext_len            bytes, a multiple of 8
   __le64 ext[ext_len / 8]   extended feature n = bit n % 64 of word n / 64
   ...                       later fields; receivers ignore what they don't know

**Why the banner.** It arrives before authentication, so the mon knows a
client's set when it authenticates it. It can refuse the client there, which
every client already treats as final. A set sent after authentication, in new
frames or in the identification frames, caused a reconnect storm of about 300
connections a second in the prototype. It also needs about 60 lines of kernel
code rather than 12. Every msgr2 connection exchanges a banner, so daemons
learn each other's sets the same way.

**What a peer sees.** ``Connection::get_features_ext()`` returns the peer's
set. It is empty for msgr1 connections and for peers that do not set the bit.
The feature word in the identification frame must equal the one in the banner,
or the connection is dropped. The cost is 20 bytes more each way, with no extra
frame or round trip.

**Session reconnects.** A msgr2 session can move to a new TCP connection, which
sends its own banner. The extended set must be carried over with
``connection_features``, as ``ProtocolV2`` does for the 64-bit word, and must
equal the old set. A peer whose set changed starts a new session.

**Banner bits are reserved first.** Three pieces of work each need a new msgr2
banner bit, and two of them first claimed bit 2. `#75673
<https://github.com/ceph/ceph/pull/75673>`__ records which bit each takes, in
``src/include/msgr.h``, and should merge before any of them:

.. list-table::
   :header-rows: 1

   * - Bit
     - Name
     - Work
   * - 2
     - ``KEY_SHARE``
     - Forward secrecy, `#74488 <https://github.com/ceph/ceph/pull/74488>`__
   * - 3
     - ``KEY_UPDATE``
     - Key rotation, `#74488 <https://github.com/ceph/ceph/pull/74488>`__
   * - 4
     - ``EXTENDED_FEATURES``
     - This design, `#73605 <https://github.com/ceph/ceph/pull/73605>`__
   * - 5
     - ``TLS``
     - msgr2 TLS (in design)

The rule for feature numbers, that a number is on main before anything ships
it, applies to msgr2 bits too.

Recording and requiring features
================================

Features are checked at three levels. `#73605
<https://github.com/ceph/ceph/pull/73605>`__ covers the first and the client
half of the third. Recording daemon sets, the second level, is new.

.. list-table::
   :header-rows: 1

   * - Level
     - Question
     - Where the set comes from
     - Enforced by
   * - Connection
     - May I send this encoding or operation to this peer?
     - The peer's banner
     - The sender, per message
   * - Daemons
     - Does every OSD have X, and can an OSD without X join?
     - Each daemon's set, recorded in the maps
     - The mon, at OSD boot
   * - Clients
     - May a client without X connect?
     - The client's banner
     - The mon at authentication; OSDs at identification

**Recording daemon sets.**

- **OSDs.** When the mon handles an OSD's boot, it takes the set from the
  banner of that OSD's connection; ``MOSDBoot`` does not change. It stores the
  set in a new ``osd_xinfo_t`` field, next to the 64-bit ``features``. While
  the set fits in one word that costs about 12 bytes per OSD, in the OSD-only
  part of the map. ``OSDMap::get_up_osd_features_ext()`` returns what every up
  OSD has, like ``get_up_osd_features()``.
- **Mons.** Each mon sends its set in ``MMonElection``, and the quorum keeps
  their intersection, like ``quorum_con_features``. A requirement takes effect
  only when every mon supports extended features, so an older mon cannot admit
  what a newer one refuses.
- **MDS and mgr.** ``MDSMap`` and ``MgrMap`` get the same field in a later
  step. ``ceph features`` already counts mgr sessions.

**Requiring features.** The OSDMap gets two one-way sets,
``require_osd_features_ext`` and ``require_client_features_ext``. Both go in
the client part of the map, which kernels decode. Kernels skip fields they
don't know there.

- **OSD features.** ``ceph osd require-osd-release R`` also requires every
  OSD-scope row whose release is R or earlier. Up to W, if any OSD is on msgr1,
  the command requires the release alone and names the features it left out;
  running it again once every OSD is on msgr2 adds them. It first checks that
  every up OSD has the features, as it checks markers today. Once a feature is
  required, the mon refuses to boot an OSD that lacks it, in
  ``why_osd_cannot_join()``.
- **Point releases.** A point release can bring new features without changing
  the release. Running ``require-osd-release`` with the same release again then
  picks them up. cephadm runs it at the end of an upgrade, but only when the
  release changes (``src/pybind/mgr/cephadm/upgrade.py``). It must also run it
  after an upgrade within a release; Rook likewise.
- **Client features, on first use.** The command that first needs a client
  feature requires it. Starting the first pool migration, for example, checks
  that every client can follow one, and then requires that feature in the same
  map change. If a client lacks it, the command is refused and lists those
  clients, unless forced. Operators never handle feature names.
- **Client features, by release.** ``ceph osd set-require-min-compat-client R``
  still works. Up to W it checks the release marker only, so a msgr1 client
  that advertises the marker passes. After W it requires the extended set and
  every client-scope row whose release is R or earlier. Requirements gate new
  connections only, so the moment a requirement starts is when clients must be
  checked (`#73604 <https://github.com/ceph/ceph/pull/73604>`__, "Turning a
  requirement on").

There is no command to require one feature by name. With many features it would
become hard to use. One for client features may be needed later, for a feature
that no command turns on.

**Remembering clients.** Today the mons know only the clients that are
connected. A feature can be enabled while an old client is switched off, and
that client then fails when it returns. So the mons will keep a client history:

- **What is kept.** For each cephx user, each distinct set of features it has
  connected with: the 64-bit word, the extended set, msgr1 or msgr2, the last
  address, and when it was last seen. An entry expires after 90 days
  (configurable) without being seen.
- **How it is used.** Every client check covers connected clients and
  remembered ones. The refusal lists them separately, with the date each was
  last seen. An operator who knows that a remembered client has been upgraded
  or retired can force the command.
- **What it cannot tell.** Clients that share a cephx user look alike, so an
  upgraded client's old entry stays until it expires. A client that was away
  for longer than the window is missed.
- **Cost.** An entry is written when it is new, and then at most once a day.
  Only authenticated clients are recorded, the number of entries per user is
  capped, and deleting a user deletes its entries.
- **Start early.** The history is only as long as the time it has been
  recording, and a check says how far back it goes. Recording the 64-bit word
  needs no wire change, so it can start in Vampire and be useful by W.

**Enforcement.** ``OSDMap::get_features_ext(entity_type)`` sets
``Policy::features_ext_required`` beside today's ``get_features()``. The mon
refuses clients at authentication, with the reason. OSDs refuse them at
identification. Required OSD features also reach kernels through the client
part of the map. A kernel then knows every OSD has X without checking each
connection.

Checking features in code
=========================

Code tests a feature by name and never names a release. That is what lets a
backport move a feature to another release without touching the code that uses
it.

**Tests.** ``HAVE_FEATURE_EXT(set, NAME)`` tests one feature, as
``HAVE_FEATURE`` does for the 64-bit word. Connections, sessions and the
recorded daemon sets each return a set.

**Encodings.** About 200 encoders take ``uint64_t features`` today. A new type,
``features_t``, holds the 64-bit word and the extended set, and converts to
``uint64_t``. So every existing encoder keeps compiling and behaves as before.
An encoder that needs an extended feature changes its parameter to ``const
features_t&``, one at a time, and ``Message::encode()`` passes the connection's
``features_t``.

- **Messages may choose an encoding per connection.** The EC sub-write
  watermark, for example, would key on its own extended feature rather than
  ``SERVER_VAMPIRE``. A build with the feature backported then encodes it for
  every peer that has it, with no patch.
- **Maps and on-disk data** choose an encoding from what the cluster requires,
  never from one peer's set. Some encodings are cached by the 64-bit word, the
  OSDMonitor's encoded maps for example. Under this rule those caches stay
  correct. An encoding change in W that must also work over msgr1 keys on
  ``SERVER_W``; anything else keys on its extended feature.

**One release-gate table.** A few checks are about releases, not features. One
example is the boot check that keeps OSD releases within three of each other.
They move into one X-macro table, ``src/include/ceph_release_gates.h``. Gates
that are really features, such as ``NUM_ZONES_RELEASE`` and
``POOL_MIGRATION_MIN_COMPAT_CLIENT``, become required features instead.

**The backport hook.** One header is empty on main. A backport fills it to move
a feature or a gate to an earlier release:

.. code-block:: cpp

   // src/include/ceph_release_local.h in an Umbrella backport
   #define CEPH_FEATURES_EXT_LOCAL_RELEASES(X) \
     X(EXAMPLE_A, umbrella)  // backported to Umbrella

   // proposed with the release-gate table
   CEPH_RELEASE_GATE(EXAMPLE_GATE, umbrella)

**Checks.**

- A CI lint flags new ``ceph_release_t::<name>`` literals and ``SERVER_<name>``
  tests outside the two tables. Existing uses are allowlisted and shrink over
  time.
- A ``static_assert`` checks that legacy aliases on one bit share a release.
  Bit 54's three names are the case in point.

**Before the extended set lands.** Existing code can move the same way now. It
keys behaviour on a feature bit rather than a release marker, keeps state in a
one-way OSDMap flag, and takes any release threshold from the table. `#75670
<https://github.com/ceph/ceph/pull/75670>`__ starts this for pool migration: it
gates on bit 54, and so does the ECSubWrite v6 encoding, rather than on the
Vampire release.

Kernel client
=============

The kernel can take part with a small patch: about 12 lines in
``prepare_banner()`` in ``net/ceph/messenger_v2.c``. It then advertises exactly
the features it implements, one by one, and needs no release marker after W's.
The hard part is msgr1: the kernel's own default is still ``ms_mode=legacy``,
and msgr1 cannot carry the extended set.

**What the kernel does today.**

- **One fixed word.** It sends ``CEPH_FEATURES_SUPPORTED_DEFAULT``, a
  compile-time constant, on every connection, and requires nothing. Mainline
  claims markers up to Nautilus only. The pool migration series sent on
  2026-12-09 adds ``SERVER_OCTOPUS`` and bit 54.
- **msgr2 since 5.11.** RHEL 8 has a backport.
- **msgr1 by default.** Since Quincy the ``mount.ceph`` helper uses
  ``ms_mode=prefer-crc`` for new-syntax mounts that take their mon addresses
  from ``ceph.conf``, and retries over msgr1 if that fails. Since Tentacle
  ``rbd device map`` adds ``ms_mode=prefer-crc`` unless one is given, with no
  retry (``src/krbd.cc``). Old-syntax mounts, mounts that give ``mon_addr=``,
  and anything that calls ``mount(2)`` directly still use msgr1. So do
  ceph-csi's CephFS kernel mounts, which pass ``mon_addr=``, unless the storage
  class adds ``ms_mode``; its RBD maps run ``rbd map`` and follow its default.
- **One protocol for the whole client, with no fallback.** Every ``ms_mode``
  value except ``legacy`` is msgr2 only: ``prefer-crc`` and ``prefer-secure``
  choose between crc and secure, not between msgr2 and msgr1. The choice covers
  every mon and OSD connection (``ceph_msgr2()``). In msgr2 mode a mon address
  without a port still gets 6789, msgr1's port, and a mon or OSD with no msgr2
  address fails the map decode ("no match of type 2 in addrvec").
- **It tolerates a longer banner.** It accepts a banner payload of 16 bytes or
  more and ignores the rest. Kernels 6.12 and 7.3 were tested against the
  prototype over msgr2, and 5.11 onwards parse the banner the same way.

**What is hard, and the answer.**

.. list-table::
   :header-rows: 1

   * - Challenge
     - Effect
     - Answer
   * - msgr1 is the kernel default
     - A kernel on msgr1 has no extended features, so it is refused once one is
       required
     - The helpers move to msgr2 with a fallback, the kernel gets
       ``ms_mode=auto``, and then ``auto`` becomes its default (below). The
       refusal says to remount with ``ms_mode=auto``, or ``ms_mode=prefer-crc``
       on kernels without it
   * - Kernels older than 5.11, without a backport
     - No msgr2 at all
     - They are refused, cleanly, only when an extended feature is required,
       like any old client
   * - A feature a kernel must signal over msgr1
     - Extended numbers cannot reach the cluster
     - The three free legacy bits are kept for this, allocated only with the
       kernel maintainers
   * - The kernel does not decode the OSD part of the map
     - It cannot see which OSD features are guaranteed
     - Required OSD features are mirrored into the client part. Otherwise try
       the operation and fall back on ``-EOPNOTSUPP``
   * - Refusals after authentication
     - Reconnect storms of about 215 to 300 connections a second
     - Refuse at authentication, before ``AUTH_DONE``, where the kernel's
       hunting backoff applies
   * - The kernel copy of feature numbers drifts
     - Old meanings of bits 31, 38, 50, 52, 53 and 54 remain in its header; the
       CephFS bit-22 clash
     - Copy a header generated from the registry, and check it mechanically
   * - A released kernel is frozen
     - A wrong claim lives forever
     - A kernel patch claims a number only after the contract is final on main
   * - Release markers imply a whole release
     - A kernel that claims a marker must carry every client behaviour it gates
     - A kernel series brings the markers up to Umbrella, then Vampire, and
       later W, each with the behaviours it gates: for example, an OSD skips
       its EC shard correction for a client with ``SERVER_TENTACLE``. With the
       stale-marker fix the masks also need the incarnation markers,
       ``SERVER_OCTOPUS``, and ``SERVER_QUINCY`` for ``SERVER_REEF``. The
       markers stop at W; after W, a client release requirement means the
       extended set and its client-scope features

**Moving kernels to msgr2.** Making today's ``prefer-crc`` the kernel default
would break every mount that gives mons by IP without a port or with ``:6789``,
and every cluster whose mons have no msgr2 address (one upgraded from before
Nautilus without ``ceph mon enable-msgr2``). The default can only change to a
mode that falls back, so the move takes four steps:

#. **The helpers fall back, for kernels from 5.11.** Old-syntax and
   ``mon_addr=`` mounts get the msgr2-then-msgr1 retry that new-syntax mounts
   have, using the msgr2 addresses from the monmap. ``rbd device map`` gets the
   same retry in place of its "possible ms_mode mismatch" error. No kernel
   change is needed, and everyone who mounts through the helpers moves.
#. ``ms_mode=auto`` **in the kernel.** It means msgr2 where the cluster offers
   it and msgr1 where it does not, with crc unless the cluster asks for secure.
   A mon given without a port is tried at 3300 over msgr2, then at 6789 over
   msgr1; an explicit port picks the protocol. An OSD is reached at its msgr2
   address if it has one. The work is in ``libceph``, which picks the protocol
   once per client today: the choice moves to each connection, and address
   vectors keep both addresses.
#. **The helpers pass** ``auto`` to kernels that accept it, instead of choosing
   ``prefer-crc`` themselves.
#. ``auto`` **becomes the kernel default** a release or two after it lands. It
   cannot break a mount that works today, so the change is safe. The kernel
   maintainers decide when.

**msgr1 freezes at W.** Clients on msgr1 keep working, in W and in later
releases. What changes is that Ceph refuses to enable any feature that needs a
later client while a msgr1 client is connected or was seen recently, unless
forced. A kernel series brings the kernel's legacy markers up to Umbrella, then
Vampire, and ``SERVER_W`` follows once W's client behaviour is settled. That is
where msgr1 freezes: there is no legacy marker after W, so nothing on msgr1 can
claim a later release. ``set-require-min-compat-client W`` accepts a msgr1
client that advertises ``SERVER_W``. Requiring an extended feature, or a client
release after W, is refused while any client is on msgr1, unless forced. Once
it is set, the mon refuses msgr1 clients at authentication.

**When kernels are turned away.** Today ``require_min_compat_client`` is not
checked when a client connects. It guards setting it, and turning on the map
features that need it; the messenger refuses a client that lacks what the map
uses (``OSDMap::get_features()``, through ``update_msgr_features()``). Kernels
5.14, 6.12 and 7.3 send the same word and look like Luminous, so a client
release above Luminous cannot be set while they are mounted, unless forced.
Under this design a kernel on msgr1 is judged by its legacy word up to W. It is
refused once an extended feature or a client release after W is required. The
refusal lists the clients on msgr1 and says to remount with ``ms_mode=auto``.

**Userspace clients can start on msgr1 too.** Userspace has used msgr2 by
default since Nautilus, but a current client can still reach the mons over
msgr1. Once an extended feature is required it is then refused like a kernel,
in two cases:

- **Its** ``mon_host`` **gives only msgr1 addresses**, with a ``v1:`` prefix or
  port 6789, as old ``ceph.conf`` files do. Today such a client authenticates
  over msgr1, gets the monmap, and reconnects over msgr2 by itself. The mon
  sends the monmap only after authentication succeeds, so a client refused at
  authentication never learns the msgr2 addresses. A connected client has
  already moved to msgr2, so a check of connected clients alone would miss it,
  and it would fail the next time it starts. The client history lists it,
  because it records the msgr1 connection too. The fix is to add the msgr2
  addresses to ``mon_host``, or to leave out the port.
- **The mons have no msgr2 address**, because the cluster predates Nautilus and
  ``ceph mon enable-msgr2`` was never run. The health warning
  ``MON_MSGR2_NOT_ENABLED`` shows this. Requiring an extended feature should be
  refused while any mon lacks a msgr2 address.

The refusal should tell a userspace client on msgr1 to check its ``mon_host``.
Whether the mon should send the monmap before it refuses, so that the client
can move to msgr2 by itself, is open.

**Kernel series, after the userspace side merges.**

#. ``libceph``: set ``EXTENDED_FEATURES`` and append the word and the set in
   ``prepare_banner()``. The set is a constant bitmap from the generated
   header.
#. ``libceph``: print the mon's refusal reason, capped in length and filtered
   to printable characters. Two small patches are already drafted.
#. ``libceph``: decode the required feature sets from the client part of the
   OSDMap, guarded by the map's version. Only needed once a kernel feature
   depends on OSD support.
#. From then on, each kernel feature is one patch that implements it and sets
   its number.

Each step needs a kernel job in teuthology.

Rules for sharing numbers
=========================

The registry keeps peers compatible only if every team follows a few rules. The
rules apply to every number space that peers share, not only to feature
numbers.

#. **Merge the number before shipping anything that uses it.** That covers:

   - extended feature numbers;
   - msgr2 banner bits;
   - OSDMap and pool flag bits;
   - message types and OSD op codes;
   - CephFS feature bits;
   - encoding versions of shared structures.

   The number merges to main with its feature or, if a build will ship it
   sooner, in a one-line reservation first.

#. **A backport changes when a feature arrives, never what it is.** The
   backport hook moves the release. It never edits a row, an encoding or a
   contract.

#. **Advertise a number only with the whole contract.** A build advertises a
   feature only when it carries everything that the row promises. The hook line
   goes in the same commit as the last piece of the backport. Bit 54 shows what
   happens otherwise: a build that carried pools over zones also claimed pool
   migration.

#. **A contract that changes after it shipped takes a new number.** If a format
   has to change after a build has shipped it, the changed contract gets a new
   number. The shipped number keeps its meaning. A later release either still
   supports it, so that the older build can upgrade, or never advertises it.

#. **Formats are frozen before they ship.** An encoding version, once shipped
   anywhere, means one layout for good.

#. **Finish every upgrade with the release requirement.** After a point release
   upgrade, orchestrators run ``require-osd-release`` again, which picks up
   backported OSD features. ``OSD_UPGRADE_FINISHED`` warns when they do not.

#. **Features outside the main tree stay in a vendor block.** They are never
   required of other peers.

#. **Exercise backports in CI.** One CI build moves a feature to the previous
   release through the hook, as a backport would (see `Testing`_).

Legacy feature bits from now on
===============================

The 64-bit word stays on the wire for good, and every existing bit keeps its
meaning. From now on it is kept for W's release marker and for features that a
kernel must signal over msgr1, and it stops at W.

- **Freeze new bits.** Of the free bits 51, 55 and 63, one becomes
  ``SERVER_W``. The other two are a reserve, allocated only for a feature that
  a kernel must advertise over msgr1 by W, and only with the kernel
  maintainers. Bit 51 is free, but its "available" comment was dropped from
  ``ceph_features.h`` by mistake and should be restored.
- ``SERVER_W`` **is the last release marker.** Daemons may still use msgr1 in
  W, so W needs a marker that msgr1 can carry. It takes an incarnation that no
  peer sending the bit's old meaning matches. After W, the step in
  ``doc/dev/release-checklists.rst`` that defines ``SERVER_<release>`` becomes:
  set the release column of that release's registry rows. Later daemons all use
  msgr2 and are recognised by their extended set.
- **Never alias again.** Bit 54's three names stay, but no new feature shares a
  bit or a number with another.
- **Fix the stale markers on main.** ``CRUSH_MSR``, ``SERVER_TENTACLE``,
  ``SERVER_UMBRELLA`` and ``SERVER_VAMPIRE`` move to incarnation 4
  (``SERVER_OCTOPUS``), as bit 54 did, and ``SERVER_REEF`` to a new incarnation
  5 that adds ``SERVER_QUINCY``. A fix and its test are written. Only
  unsupported clients are affected, so it needs no backport.
- **Keep retiring bits.** Follow the audit: retire bit 60 now, and deprecate
  the eight daemon-only bits and ``SERVER_PACIFIC`` in Vampire. They become
  reusable three or four releases later and refill the kernel reserve. Nine
  more could follow if cephx v2 becomes mandatory for clients.

Commands, cluster log and health checks
=======================================

No command is new; four change. A command that turns on a client feature, such
as starting a pool migration, also gains the client check. All requirements are
one-way, as ``require-osd-release`` is today.

.. list-table::
   :header-rows: 1

   * - Command
     - Change
   * - ``ceph osd require-osd-release <release>``
     - Also requires every OSD-scope feature of that release or earlier; up to
       W, only if every OSD is on msgr2. Can be run again with the same
       release, to pick up backported features
   * - ``ceph osd set-require-min-compat-client <release>``
     - Up to W, checks the release marker only. After W, also requires every
       client-scope feature of that release or earlier. Checks remembered
       clients as well as connected ones
   * - ``ceph features``
     - Lists extended features by name for each peer type, counts peers that
       cannot exchange them, and lists remembered clients with the date each
       was last seen
   * - ``ceph osd dump``
     - Shows the required extended sets by name, and each OSD's set in JSON
       output

A mon admin socket command suspends client requirements. It is the escape for
an operator whose own CLI is refused. Its name is still to be decided.

**Cluster log.**

- "turned away N connection attempt(s) from clients lacking required features
  (latest at <addr>): <reason>", at most once a minute. Each attempt is logged
  only at ``debug_mon`` 10.
- A refused OSD boot names the features the OSD lacks, as it does for legacy
  bits today.

**Health checks.**

- ``OSD_UPGRADE_FINISHED`` (existing, warning) also fires when every OSD has
  features that are not yet required. It names them and the command to run.
- A new warning names clients refused for missing features in the last few
  minutes, with counts and addresses only. It never shows a string that a peer
  chose.
- A new error, from Vampire, names every mon, mgr, OSD and MDS that has no
  msgr2 address, and says how to fix it. Today's ``MON_MSGR2_NOT_ENABLED`` is
  not enough: it is a warning, checks only mons, and is silent when
  ``ms_bind_msgr2`` is off. Clients on msgr1 do not raise the error; an
  optional warning can list them.

**What can go wrong.**

.. list-table::
   :header-rows: 1

   * - Failure
     - What the user sees
     - What to do
   * - A client lacks a required feature
     - Fails in under a second: "Permission denied" or ``EPROTONOSUPPORT``;
       newer clients show the reason
     - Upgrade the client, or mount with ``ms_mode=prefer-crc``
   * - An OSD lacks a required feature
     - The OSD does not boot; the cluster log says why
     - Upgrade that OSD
   * - A requirement is forced while old clients are connected
     - They are blocklisted and fail at once
     - Restart them on a newer client
   * - The operator's own CLI is too old
     - "Permission denied"
     - Use the CLI from the cluster's image, or the mon admin socket escape

The Python bindings, the Dashboard REST API and Grafana need no change. Modules
that read ``ceph features`` JSON see one new field.

Upgrade and compatibility
=========================

Nothing changes for a peer that does not set the banner bit, and nothing is
required until a release is required or a feature is first used. The prototype
was tested against released clients and mons from Nautilus 14.2.22 to Umbrella
21.2.0, and kernels 5.4, 6.12 and 7.3.

.. list-table::
   :header-rows: 1

   * - Peer
     - What it sees
     - What it must do
   * - Kernels today, msgr2
     - A longer banner, which they ignore
     - Nothing, unless an extended feature is required; then they are refused
       at once
   * - Kernels on msgr1
     - No banner, so no extended features
     - Nothing, unless an extended feature or a client release after W is
       required; then they are refused. The refusal says to remount with
       ``ms_mode=auto``
   * - Older userspace releases
     - A longer banner, which they ignore
     - Nothing, unless an extended feature is required
   * - New peers against an older cluster
     - Older mons and OSDs ignore the bit and send none
     - Nothing; the connection runs as today
   * - A mixed-version mon quorum
     - Nothing new
     - Requirements wait until every mon supports extended features
   * - OSDs part-way through an upgrade
     - Older OSDs are recorded with an empty set
     - Nothing is required until the operator or orchestrator runs
       ``require-osd-release``
   * - crimson
     - Its own msgr2 mask, without the bit
     - Counts as having no extended features until it opts in
   * - A build with a backported feature, among other builds of the same
       release
     - The other builds ignore the feature
     - The feature cannot be required until every daemon has it
   * - An upgrade from that build to the next release
     - The same number, with the same meaning
     - Nothing. This is why a number is on main before anything ships it

**Downgrades.** Requirements are one-way, so a daemon that lacks a required
feature cannot rejoin. This is the same as ``require_osd_release`` today.

**msgr1.** W is the last release in which daemons may use msgr1. A W cluster on
msgr1 completes its upgrade with ``SERVER_W``, but cannot use features that
need the extended set. The next release refuses to start its upgrade until
every daemon has a msgr2 address. msgr1 stays for clients, because every kernel
still defaults to it. These steps move both:

- make the mon honour ``ms_bind_msgr1`` (`tracker 70457
  <https://tracker.ceph.com/issues/70457>`__ is open);
- raise the health error for daemons on msgr1 from Vampire, and optionally warn
  about msgr1 client sessions;
- create new cephadm clusters without msgr1, as Rook 1.21 already does;
- give the helpers their msgr1 fallback and the kernel ``ms_mode=auto``, then
  ask the kernel maintainers to make ``auto`` the default (see `Kernel
  client`_).

Security
========

The extended set is sent before authentication, so anyone who can connect can
send one. Everything such a peer can send is bounded, and the bounds are no
wider than main's today. The points that matter most:

- **A bounded parser.** The banner is at most 64 KiB (an existing 16-bit
  length). The decoder keeps at most 64 words (512 bytes), whatever length the
  peer claims, and faults on a malformed length. It is about 15 lines long and
  has a fuzz test.
- **The negotiation is authenticated with cephx.** Every byte before
  ``AUTH_DONE``, the banner included, is signed. A set inflated in flight is
  detected and the connection dropped, so a client that lacks a feature is
  never silently admitted. A stripped set only gets the client refused. With
  auth ``none`` nothing is protected, as today.
- **TLS must keep that property.** The msgr2 TLS design starts TLS after the
  banner. It must still authenticate the banner, either by keeping cephx's
  signature over the bytes before authentication or by binding both banners
  into the TLS handshake. Otherwise a man in the middle could inflate a
  client's set and admit a client that cannot follow, for example, a pool
  migration.
- **Daemon sets come from authenticated daemons.** The mon records an OSD's set
  from that OSD's own cephx-authenticated connection, so a client cannot plant
  a set for a daemon.
- **Refusals cannot be abused into admission.** A forged refusal is a denial of
  service, as a forged ``EACCES`` already is. Admission still needs the key.
- **One rogue mon should not end a hunt.** Only quorum mons refuse. A client
  treats a refusal as final only once every mon it tried in that round has
  refused or failed.
- **No new log or health amplification.** The cluster-log line is rate-limited
  to once a minute. Health checks never show a string that a peer chose.
  Clients cap the reason text at 512 printable characters, and the kernel patch
  must do the same.
- **Some information is visible.** The banner is readable before
  authentication, even in secure mode. It reveals which features, and so
  roughly which build, a client runs. Bits in a vendor block are visible too,
  but without a name.
- **Not access control.** Feature requirements are compatibility gates; cephx
  caps remain the access control.

**Packaging.** No third-party components, packages or containers are added, and
no cryptography changes.

Alternatives considered
=======================

Only a variable-length set in msgr2, sent before authentication, meets every
requirement. Each other option either runs out, cannot tell servers what a
client has, or refuses clients too late.

.. list-table::
   :header-rows: 1

   * - Option
     - Verdict
     - Why
   * - Keep reusing retired legacy bits
     - Rejected
     - Three are free and at most ten more can be freed, each years later.
       Reuse already fails in the field, and one bit still bundles features
   * - A second fixed 64-bit word
     - Rejected
     - The same work as a variable set, and it runs out again
   * - msgr2 banner bits as features
     - Rejected
     - Never reusable, so they run out too. They mix protocol and RADOS
       features
   * - New frames after authentication
     - Rejected
     - Refusing after authentication caused a reconnect storm of about 300
       connections a second. About 114 lines of kernel code
   * - New fields at the end of the identification frames
     - Rejected
     - Also after authentication, with the same gap for mounted kernels. About
       60 lines of kernel code
   * - Feature names as strings on the wire
     - Rejected
     - Larger, with more parsing before authentication. A misspelt name becomes
       a silent mismatch
   * - A release number on the wire, and gates by release
     - Rejected
     - A build with a backport carries part of a later release, and a release
       number cannot say which part
   * - A session hello to every OSD, as CephFS does
     - Rejected
     - A new handshake with every OSD, and an old OSD faults the connection on
       the unknown message
   * - OSDMap or pool flags only
     - Half of the answer
     - They say what the cluster requires, but servers still cannot learn what
       a client has. The design keeps them for requirements
   * - ``mon_feature_t`` or daemon metadata
     - Rejected
     - Daemons only, with no signal from clients. Metadata is free text, not
       checked at connect
   * - Extend msgr1
     - Rejected
     - msgr1's connect message has one 64-bit word and no room to grow
   * - Each vendor picks its own numbers
     - Rejected
     - Numbers collide, and upgrades between builds break. Vendor blocks give
       the same freedom without collisions
   * - A list of 16-bit numbers instead of a bitmap
     - Rejected
     - Larger while numbers are dense. The bitmap matches CephFS's
       ``feature_bitset_t`` encoding

Phasing
=======

Phase 0 needs no wire change and can start now. The extended set itself is
targeted at W; whether to bring it forward is an open question. The
extended-set wire format is itself a contract. It must be frozen before it is
backported.

#. **Phase 0, now, for Vampire. No wire change.**

   - Reserve msgr2 banner bits 2 to 5 in ``msgr.h`` and ``msgr2.rst``.
   - Merge the registry, its reservation process and its CI check. Teams can
     reserve numbers before anything sends them.
   - Add the release-gate table and the backport hook. Move the five pool
     migration release constants into them, and key the ECSubWrite v6 encoding
     on bit 54.
   - Merge the MonClient fix `#73638
     <https://github.com/ceph/ceph/pull/73638>`__ and backport it to every
     supported release.
   - File and fix the stale release markers.
   - Write down the legacy-bit freeze. Retire bit 60, and deprecate the eight
     daemon-only bits and ``SERVER_PACIFIC``.
   - Raise a health error while any daemon has no msgr2 address, and consider
     backporting it to Umbrella.
   - A kernel series brings the kernel's legacy markers up to Umbrella, then
     Vampire.
   - Start recording the client history, with the 64-bit word only, and use it
     in ``set-require-min-compat-client``.

#. **Phase 1, W. Userspace.**

   - The extended set in the banner, refusal at authentication, the refusal of
     older clients on their second attempt (once they have proved who they are)
     and GREASE, from `#73605 <https://github.com/ceph/ceph/pull/73605>`__.
   - Recorded OSD and mon sets, extended sets in the client history, client
     features required on first use, the changed commands, and the health
     checks.
   - ``features_t`` for encoders, with the first users.
   - ``SERVER_W``, the last release marker. It lets daemons and clients on
     msgr1 reach W, without the features that need msgr2.
   - The msgr1 fallback in ``mount.ceph`` for every mount syntax, and in ``rbd
     device map``.
   - Requiring an extended feature refuses msgr1 clients; requiring client
     release W does not.

#. **Phase 2, after Phase 1 merges.**

   - The kernel series.
   - ``MDSMap`` and ``MgrMap`` sets, and crimson.
   - ``ms_mode=auto`` in the kernel, the first msgr1 deprecation step for
     clients. ``auto`` becomes the kernel default once distribution kernels
     have it.

#. **Phase 3, from the release after W.** Daemons no longer support msgr1
   between themselves, and the release checklist defines no marker. New
   client-facing features take extended numbers only. Legacy bits are retired
   as the audit allows. msgr1 stays for clients until it is removed, likely
   around 2031 or sooner if security requirements demand it.

Testing
=======

The prototype behind `#73605 <https://github.com/ceph/ceph/pull/73605>`__ has
already been tested for the wire format and clean rejection. The new tests
cover recorded sets, requirements and backported features.

**Already shown by the prototype.**

- Every client was refused in 0.26 to 0.8 s. Before, kernels took 124.6 s and
  userspace clients took 220 s, ending in a false success.
- The handshake grew by exactly 20 bytes each way.
- Every released client and kernel tested ignored the longer banner.
- ``ceph_test_msgr`` passed 41 of 41 with GREASE on and the set checked on
  every connection.
- The decoder took 100,000 random inputs and 17 crafted banners without a
  crash.
- cephx detected every change a man in the middle made to the banner.
- Two rolling upgrades under writes and a fault-injection soak finished with no
  errors.

**New tests.**

.. list-table::
   :header-rows: 1

   * - Test
     - Checks
   * - Registry checks in CI
     - Rows only added; numbers unique; no GREASE numbers; dependencies
       advertised together; the kernel header matches
   * - Standalone: OSD requirements
     - ``require-osd-release`` refuses while an OSD lacks a feature of that
       release; a lacking OSD cannot boot afterwards
   * - Standalone: re-running ``require-osd-release``
     - Running it again with the same release picks up a newly advertised
       feature; ``OSD_UPGRADE_FINISHED`` fires until then
   * - Backport CI build
     - A build whose hook moves one feature to the previous release. Upgrade
       from the previous release, through that build, to the next one; gating
       follows the feature and labels stay right
   * - Teuthology upgrade suites
     - Mixed builds of one release, with and without a feature, during a
       rolling upgrade under load
   * - Teuthology kernel jobs
     - krbd and kcephfs, patched and unpatched, over msgr1 and msgr2:
       everything works while nothing is required, and is refused in under a
       second when something is
   * - Encoder tests
     - An encoder that uses ``features_t`` produces each version for peers with
       and without the feature; ``ceph-dencoder`` covers both

The kernel jobs gate the kernel series.

Risks
=====

The largest risks are in process, not code: numbers that ship before they are
on main, and backports that advertise more than they carry.

.. list-table::
   :header-rows: 1

   * - Risk
     - Likelihood / impact
     - Mitigation
   * - A build ships a number that is not on main
     - Medium / High
     - Merge or reserve the number first. CI on a stable branch rejects any row
       that is missing from main's registry
   * - Two pieces of work ship the same msgr2 banner bit
     - High until reserved / High
     - Reserve bits 2 to 5 in Phase 0
   * - A partial backport advertises a feature it does not fully carry
     - Medium / High: clients could misroute I/O
     - The hook line goes with the last piece; dependency checks at build time;
       a review checklist for backports
   * - A contract changes after a build shipped it
     - Medium / Medium
     - The changed contract takes a new number
   * - Orchestrators do not re-run ``require-osd-release`` after point release
       upgrades
     - High at first / Low: features stay unrequired
     - cephadm and Rook changes; ``OSD_UPGRADE_FINISHED`` warns
   * - The kernel default stays msgr1
     - Medium / Medium: kernels on msgr1 miss the new features, and are refused
       where one is required
     - Helpers fall back to msgr1; ``ms_mode=auto``, then an ``auto`` default,
       in the kernel; msgr1 frozen at W; the refusal says what to do
   * - The TLS design stops authenticating the banner
     - Medium / High
     - A stated requirement on the TLS design
   * - The registry steward becomes a bottleneck
     - Medium / Medium
     - One-line reservations, several stewards, vendor blocks
   * - Another msgr2 implementation rejects longer banners
     - Low / Medium
     - Write "ignore trailing bytes" into ``msgr2.rst``; GREASE in tests;
       crimson tested
   * - Encoder plumbing spreads
     - Low / Medium
     - ``features_t`` converts to ``uint64_t``; encoders opt in one at a time;
       maps choose by requirement

Open questions
==============

#. **Timing.** Should the extended set come forward from W to Vampire? The wire
   format must be frozen first.
#. **Banner bits.** Do the authors of `#74488
   <https://github.com/ceph/ceph/pull/74488>`__ and of the TLS design agree to
   the bits proposed in `Negotiation in msgr2`_?
#. **Vendor blocks.** Are they needed, or should every number be reserved in
   the registry?
#. **Stewards.** Which roles review reservations, and how fast must they
   respond?
#. **Finishing a point release upgrade.** Is re-running ``require-osd-release``
   the right step, or should there be a separate command? The cephadm and Rook
   owners need to agree.
#. **Release identity.** Should a W peer also send its release number, for
   display only, or is deriving it from the registry enough?
#. **Other number spaces.** Should CephFS feature bits and ``mon_feature_t``
   move into the registry, or only share its checks?
#. **Lifting client requirements.** Are they strictly one-way? `#73605
   <https://github.com/ceph/ceph/pull/73605>`__ has an ``unrequire`` stand-in.
#. **Names.** What are the names of the refused-clients health check and the
   mon escape command?
#. **The CephFS bit-22 clash** (`tracker 84954
   <https://tracker.ceph.com/issues/84954>`__). It reached mainline in Linux
   7.1. The kernel fix is written and boot-tested, and needs stable backports
   to 7.3.y and 7.4 (7.1 and 7.2 are end of life). Should the MDS also stop
   trusting bit 22 from kernels that predate the fix?
#. **Kernel msgr2 default.** Will the kernel maintainers take ``ms_mode=auto``,
   and make it the default once distribution kernels have it?
#. **Vampire's msgr1 error.** Should it be backported to Umbrella, and as an
   error or a warning?
#. **Removing msgr1.** The working assumption is about five years from now.
   Which security requirements could bring that forward, and how much notice do
   msgr1 clients need?
#. **Client history.** Is 90 days the right default, and is the cephx user a
   good enough identity, or should entries also be kept per host?
#. **Requiring one client feature.** Will any client feature have no command
   that turns it on, and so need a command to require it by name?

Debugging, limits and documentation
===================================

- **Debugging.** ``ceph features`` and ``ceph osd dump`` show who has what and
  what is required. The cluster log names refused clients and OSDs. Each
  banner's set is logged at ``debug_ms`` 10. No new performance counters are
  needed.
- **Limits and options.** Receivers keep at most 64 words (4,096 numbers) of a
  set. ``ms_v2_ext_features_grease`` (from `#73605
  <https://github.com/ceph/ceph/pull/73605>`__, default off, on in tests) sends
  a random GREASE bit.
- **Documentation.** ``doc/dev/msgr2.rst`` gets the banner trailer and the rule
  that receivers ignore unknown trailing bytes.
  ``doc/dev/feature-registry.rst``, from `#75673
  <https://github.com/ceph/ceph/pull/75673>`__, describes the registry and the
  reservation process. The operations guide covers the new commands and the
  health checks.

References
==========

- `#73604 <https://github.com/ceph/ceph/pull/73604>`__: the earlier design for
  extended features and clean rejection of clients, replaced by this one
- `#73605 <https://github.com/ceph/ceph/pull/73605>`__, `#75673
  <https://github.com/ceph/ceph/pull/75673>`__, `#73638
  <https://github.com/ceph/ceph/pull/73638>`__ and `#75670
  <https://github.com/ceph/ceph/pull/75670>`__: the draft implementation
- `#74488 <https://github.com/ceph/ceph/pull/74488>`__: msgr2 forward secrecy
  and key rotation
- `#72643 <https://github.com/ceph/ceph/pull/72643>`__, `#69112
  <https://github.com/ceph/ceph/pull/69112>`__ and `#73794
  <https://github.com/ceph/ceph/pull/73794>`__: EC stretch clusters, pool
  migration, and bit 54 gating pool migration
- `#22097 <https://github.com/ceph/ceph/pull/22097>`__: the 2018 proposal for a
  second feature set in msgr2
- `tracker 82890 <https://tracker.ceph.com/issues/82890>`__: MonClient reports
  success after the mon refused the session
- `tracker 70457 <https://tracker.ceph.com/issues/70457>`__: the mon ignores
  ``ms_bind_msgr1``
- `tracker 84954 <https://tracker.ceph.com/issues/84954>`__: CephFS feature bit
  22 has two meanings
