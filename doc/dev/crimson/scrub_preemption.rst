.. _crimson_scrub_preemption:

.. The Mermaid diagrams in this page all start with an 'init' line that
   selects Mermaid's default (light) theme. Without it, a browser that asks
   for a dark color scheme gets the diagrams drawn with light lines and text,
   on the light background of the page.

===========================
Scrub Preemption in Crimson
===========================

A scrub works its way through a PG in *chunks*: a chunk is a range of a few
objects, which is scanned on all the shards of the PG. The scan results (the
*scrub maps*) are then compared. A client write to an object in the chunk
being scrubbed cannot simply go ahead, as the shards might then be scanned on
either side of that write, and the comparison would report an inconsistency
that is not there.

One way out is to have the write wait for the chunk. *Scrub preemption* is the
other way: the write goes ahead at once, and it is the chunk that pays. Its
scrub maps are discarded, and the chunk is scrubbed again, starting at the
same object but covering fewer objects. To guarantee that the scrub makes
progress, the number of times a chunk may be preempted is limited
(``osd_scrub_max_preemptions``, 5 by default). Once that *budget* is spent,
writes to the chunk do wait.

The classic OSD has always scrubbed this way. This document describes how
the same behavior is implemented in Crimson. The implementation follows the
classic one wherever possible, down to the names of functions, states and
message fields. The places where it does not are the places where Crimson
itself is different, and most of this document is about them.

The code is in ``src/crimson/osd/scrub/`` (``pg_scrubber.{h,cc}``,
``scrub_machine.{h,cc}``, ``scrub_preemption.h``) and in
``src/crimson/osd/osd_operations/scrub_events.{h,cc}``.

Background
----------

The classic OSD
~~~~~~~~~~~~~~~

These are the elements of the classic implementation that Crimson mirrors:

* ``PgScrubber::write_blocked_by_scrub()`` is called for each write-ordered
  client op. If the object is in the chunk being scrubbed, and the chunk may
  be preempted, the chunk is marked as preempted and the op goes ahead.
  Otherwise the op is queued until the chunk is done. Reads are never checked.
* ``preemption_data_t`` holds the preemption state of the chunk and its
  budget. The budget is *per chunk*: it is reloaded each time a chunk is
  completed. Each preemption costs one unit, and doubles the divisor that is
  applied to the size of the chunk.
* The primary allows preemption from the moment the chunk is selected until
  the scrub maps of all the shards have arrived (``disable_and_test()``).
* A replica is told whether its scan may be preempted
  (``MOSDRepScrub::allow_preemption``). A replicated write to the range being
  scanned stops the scan, and the reply says so
  (``MOSDRepScrubMap::preempted``).
* A primary that was preempted waits for all the scans it has requested
  before trying the chunk again (the ``DrainReplMaps`` state).

What is different in Crimson
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Five properties of Crimson shape the design.

#. **There is no PG lock.** The operations of a PG run on one core, and
   interleave only at the points where one of them waits for something. In
   the classic OSD, "the write checked the scrub range" and "the write was
   added to the PG log" are a single step, as both happen under the PG lock.
   In Crimson they are far apart, and a scrub can reserve its range in
   between. See `Closing the gate-to-log window`_.
#. **Scrub operations are fire-and-forget.** A scan is one asynchronous
   operation (``ScrubScan``), and the scrubber keeps no handle to it. A
   running scan cannot be stopped from the outside. It can only be left a
   flag to find. See `The scan`_.
#. **Scan results carry no chunk identity.** A scrub map that arrives late
   would be taken for a map of the next attempt. So, as in the classic OSD,
   a preempted chunk must collect the results of all its scans before it is
   tried again.
#. **A lock is shared with snap trimming.** ``PG::background_process_lock``
   is held from the moment the range is reserved until the chunk is done
   with. A preempted chunk frees its range for client writes at once, but
   keeps the lock until its scans are all in.
#. **A scan request can overtake a write.** On a replica, ``MOSDRepScrub``
   and ``MOSDRepOp`` travel through different pipelines. The request to scan
   "as of version V" may be handled before the write that created version V.
   See `Why the version is compared`_.

Overview
--------

The main actors, all on the primary unless noted otherwise:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Actor
     - What it is
   * - The gate
     - ``PGScrubber::wait_scrub()``, which every client op passes early in
       ``ClientRequest::process_op()``, and
       ``PGScrubber::write_blocked_by_scrub()``, which makes the decision.
   * - The tracker
     - ``crimson::osd::scrub::preemption_data_t``, owned by ``PGScrubber``.
       The state machine reaches it through ``ScrubContext::get_preemptor()``.
   * - The machine
     - The scrub state machine (``scrub_machine.h``).
   * - The reserve op
     - ``ScrubReserveRange``. Reserves the range of the chunk, and finds the
       version the chunk is to be scrubbed at.
   * - The scan
     - ``ScrubScan``. One per shard: the primary runs one for its own
       objects, and each replica runs one when asked to.

The following is the common case: a write arrives while the chunk is being
scanned.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant W as Client write
       participant G as Gate
       participant M as Machine
       participant L as Local scan
       participant R as Replica

       Note over M: ScanRange. The chunk is preemptable.
       M->>L: scan the chunk
       M->>R: MOSDRepScrub, allow_preemption set
       Note over L: suspended, waiting for an object-store read
       W->>G: wait_scrub, object is in the range
       G->>G: do_preempt, free the range
       G-->>W: admitted, write registered
       Note over W: the write goes on to lock, execute, log and replicate
       L->>L: resumes, polls the flag, stops
       L->>M: scan result, marked preempted
       Note over M: scans still outstanding, go to DrainReplMaps
       W->>R: MOSDRepOp for the object
       R->>R: scan covers the object, stop scanning
       R->>M: MOSDRepScrubMap, preempted set
       Note over M: nothing outstanding, go to PendingTimer
       Note over M: leaving ChunkState releases the lock
       M->>M: GetRange, with budget minus one and chunk size halved
       Note over M: retry from the same first object

Two things to note here. The write is never delayed: it is admitted in the
same step that marks the chunk as preempted. And nobody stops the scans: each
of them notices the flag by itself, some time later.

The sections that follow look at each of the parts in turn.

The write gate
--------------

Every client op on a primary passes ``PGScrubber::wait_scrub()`` before it
locks its object. The gate used to make every op, reads included, wait for
the chunk being scrubbed. It is now the place where a write preempts the
chunk.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart TD
       A["Client op reaches<br/>the scrub gate"] --> B{"Write-ordered op?"}
       B -->|"no, a read"| R["Proceed: reads<br/>are not checked"]
       B -->|"yes"| C{"Object inside a<br/>reserved range?"}
       C -->|"no"| ADMIT["Admit the write:<br/>register it,<br/>go on to lock<br/>the object"]
       C -->|"yes"| E{"Chunk already<br/>preempted?"}
       E -->|"yes"| ADMIT
       E -->|"no"| F{"Chunk preemptable?<br/>Budget left, and<br/>maps not all in"}
       F -->|"yes"| G["Preempt the chunk:<br/>set the flag,<br/>free the range,<br/>wake reserve op"]
       G --> ADMIT
       F -->|"no"| H["Wait until the<br/>chunk is finished"]
       H -->|"woken, check again"| C

* **The write starts the preemption.** The gate runs in the context of the
  client op. It sets the flag and lets the write go on. It does not wait for
  the scrub to react.
* **Write-ordered** means ``op_info.rwordered()``: the op may write, may
  cache, or has forced read-write ordering. This is the test the classic OSD
  applies.
* **Reads are not checked.** A read conflicts with nothing the scrub does
  while the chunk is in progress. See `The writes scrub itself makes`_.
* **A woken waiter checks again**, as a new chunk may have reserved the range
  in the meantime.
* **Check and admission are one step.** There is no suspension point between
  deciding to admit a write and registering it with the scrubber.
  `Closing the gate-to-log window`_ explains what the registration is for.
* **Counters.** ``write_intersects`` counts the writes that find their object
  in the reserved range. ``write_blocked`` counts those that have to wait.

The lifetime of the reserved range
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The reserved range is ``PGScrubber::blocked`` (a ``blocked_range_t``), which
holds the promise that waiting writes wait on. Preempting the chunk frees the
range for client writes, but does not end the chunk: the chunk still has
scans outstanding, and it still holds ``PG::background_process_lock``, which
keeps snap trimming out.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart LR
       U["Unreserved:<br/>writes pass"] -->|"range reserved"| RS["Reserved: writes<br/>preempt or wait"]
       RS -->|"write preempts"| FR["Freed:<br/>writes pass,<br/>lock still held"]
       RS -->|"chunk state exits"| U
       FR -->|"chunk state exits"| U

.. list-table::
   :header-rows: 1
   :widths: 16 24 20 20 20

   * - State
     - ``blocked``
     - Writes in the range
     - ``background_process_lock``
     - The promise
   * - Unreserved
     - not set
     - pass
     - not held by scrub
     - none
   * - Reserved
     - set
     - preempt, or wait
     - held
     - unresolved
   * - Freed
     - set, ``freed`` is true
     - pass
     - held
     - resolved

``blocked`` stays set after a preemption, and only ``freed`` changes. When
the machine leaves ``ChunkState``, ``release_range()`` unlocks, clears
``blocked``, and resolves the promise unless the range was already freed.

The preemption budget and the chunk size
----------------------------------------

``crimson::osd::scrub::preemption_data_t`` (``scrub_preemption.h``) is a port
of the classic class of that name, less its mutex: all accesses are made from
the core the PG is assigned to. The classic class itself could not be used, as
it is nested in the classic ``PgScrubber``, which Crimson does not build.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart LR
       CL["Closed:<br/>writes in range<br/>wait"] -->|"new attempt,<br/>budget left"| OP["Open: the next<br/>write preempts"]
       OP -->|"write arrives"| PR["Preempted:<br/>chunk is doomed,<br/>writes pass"]
       OP -->|"all maps in"| CL
       PR -->|"retry,<br/>budget left"| OP
       PR -->|"retry,<br/>budget spent"| CL

.. list-table::
   :header-rows: 1
   :widths: 16 22 22 40

   * - State
     - ``is_preemptable()``
     - ``was_preempted()``
     - Meaning
   * - Closed
     - false
     - false
     - Writes to the range wait.
   * - Open
     - true
     - false
     - The next write to the range preempts the chunk.
   * - Preempted
     - true
     - true
     - The chunk is doomed. Writes pass.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Arrow
     - Call
   * - new attempt, budget left
     - ``adjust_parameters()`` at the start of an attempt, with budget left
   * - write arrives
     - ``do_preempt()``, from the gate
   * - all maps in
     - ``disable_and_test()``, which returns false
   * - retry, budget left
     - ``adjust_parameters()``: one unit of budget is spent, the size
       divisor is doubled, and there is budget left
   * - retry, budget spent
     - ``adjust_parameters()``: the last unit of budget is spent, and the
       size divisor is doubled

Not drawn: ``reset()`` returns to Closed from any state, reloads the budget
and sets the divisor back to 1. ``replica_preempted()`` sets the preempted
flag unconditionally, and ``force_preemptability()`` is used by replicas
(see `The replica side`_).

The tracker is driven from the same points as in the classic OSD:

.. list-table::
   :header-rows: 1
   :widths: 24 38 38

   * - Call
     - Classic
     - Crimson
   * - ``reset()``
     - ``on_init()``, ``on_digest_updates()``, ``reset_internal_state()``
     - ``notify_scrub_start()``, chunk completion in ``WaitDigestUpdate``,
       ``reset_internal_state()``
   * - ``adjust_parameters()``
     - ``NewChunk`` constructor
     - ``GetRange`` constructor
   * - ``do_preempt()``
     - ``write_blocked_by_scrub()``
     - ``write_blocked_by_scrub()``
   * - ``disable_and_test()``
     - ``WaitReplicas``, all maps in
     - ``ScanRange``, all maps in

As the budget is reloaded after every completed chunk,
``osd_scrub_max_preemptions`` limits the number of times *one chunk* is
retried. It does not limit the number of preemptions in a scrub session.
Setting it to 0 disables preemption.

Chunk size
~~~~~~~~~~

The number of objects requested for an attempt at a chunk
(``ScrubFindRange``) is that of the classic OSD::

  N = max( max(3, chunk_min), chunk_max / divisor )

The limits are ``osd_scrub_chunk_min`` and ``osd_scrub_chunk_max`` (5 and 15
by default) for a deep scrub, and ``osd_shallow_scrub_chunk_min`` and
``osd_shallow_scrub_chunk_max`` (50 and 100) for a shallow one. With the
default settings, a chunk that is preempted again and again goes through
these attempts:

.. list-table::
   :header-rows: 1
   :widths: 14 16 14 18 19 19

   * - Attempt
     - Budget left
     - Divisor
     - Preemptable
     - Deep chunk size
     - Shallow chunk size
   * - 1
     - 5
     - 1
     - yes
     - 15
     - 100
   * - 2
     - 4
     - 2
     - yes
     - 7
     - 50
   * - 3
     - 3
     - 4
     - yes
     - 5
     - 50
   * - 4
     - 2
     - 8
     - yes
     - 5
     - 50
   * - 5
     - 1
     - 16
     - yes
     - 5
     - 50
   * - 6
     - 0
     - 32
     - **no**
     - 5
     - 50

Attempts 1 to 5 can each be preempted. Attempt 6 cannot: writes to the range
wait until it is completed. The next chunk starts again at attempt 1.

The primary's state machine
---------------------------

One state was added to the Crimson scrub machine: ``DrainReplMaps``, named
after the classic state that does the same job. No event was added. The rest
is a check of the preemption flag in reactions that existed before.

In the diagram, dashed arrows are the paths taken by a preempted chunk. All
of them lead to ``PendingTimer`` without advancing the scrub position, so the
chunk is tried again from the same first object. Any arrow leaving the
``ChunkState`` box releases the range and the lock.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart TD
       PT["PendingTimer"]
       subgraph CS["ChunkState"]
           GR["GetRange"]
           WU["WaitUpdate"]
           SR["ScanRange"]
           DR["DrainReplMaps<br/>(new)"]
           WD["WaitDigestUpdate"]
           GR -->|"range selected"| WU
           WU -->|"range reserved,<br/>updates durable"| SR
           SR -->|"all maps in,<br/>not preempted"| WD
           SR -.->|"preempted, scans<br/>still outstanding"| DR
       end
       PT -->|"sleep done"| GR
       WU -.->|"preempted"| PT
       SR -.->|"all maps in,<br/>preempted"| PT
       DR -.->|"last outstanding<br/>scan reported"| PT
       WD -->|"chunk done,<br/>more objects"| PT
       WD -->|"last chunk"| FIN["Scrub finished"]

.. list-table::
   :header-rows: 1
   :widths: 22 78

   * - State
     - What it does about preemption
   * - ``GetRange``
     - ``adjust_parameters()``: pays for the previous preemption, if there
       was one, and opens or closes the window. The range is then selected,
       with the reduced size.
   * - ``WaitUpdate``
     - Checks the flag when the range is reserved, and again when the
       updates it waits for are durable. If the flag is set, the preemption
       is counted, and the chunk goes to ``PendingTimer``. No scan was
       requested, so there is nothing to drain.
   * - ``ScanRange``
     - For each scan result: if the chunk is preempted and scans are still
       outstanding, go to ``DrainReplMaps``. When the last result arrives:
       ``disable_and_test()``. If preempted, go to ``PendingTimer``.
       Otherwise compare the maps.
   * - ``DrainReplMaps``
     - Discards the scan results until none is outstanding, then goes to
       ``PendingTimer``.
   * - ``WaitDigestUpdate``
     - The window is closed. On completion, the budget is reloaded for the
       next chunk.

Why a preempted chunk must drain
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A scan result does not say which attempt it belongs to. If the primary went
on to the next attempt while a replica was still scanning for the previous
one, the late result of that replica would be counted as a result of the new
attempt. So a chunk never leaves ``ScanRange`` or ``DrainReplMaps`` for
another attempt while any scan is outstanding. The classic OSD has the same
rule, and the same state for it.

Unlike the classic state, Crimson's ``DrainReplMaps`` may also be waiting for
the *local* scan. Crimson runs the local scan as one of the shards, next to
the scans of the replicas. The classic OSD builds the local map step by step,
in ``BuildMap``.

Comparison with the classic state machine
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The chunk states of the classic machine (``src/osd/scrubber/scrub_machine.h``):

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart TD
       PT["PendingTimer"] -->|"InternalSchedScrub"| NC["NewChunk"]
       NC -->|"SelectedChunkFree"| WP["WaitPushes"]
       NC -->|"ChunkIsBusy"| RB["RangeBlocked"]
       RB -->|"Unblocked"| PT
       WP -->|"ActivePushesUpd"| WL["WaitLastUpdate"]
       WL -->|"InternalAllUpdates"| BM["BuildMap"]
       BM -->|"InternalSchedScrub<br/>(next step)"| BM
       BM -->|"IntLocalMapDone"| WR["WaitReplicas"]
       BM -.->|"IntBmPreempted"| DR["DrainReplMaps"]
       DR -.->|"GotReplicas,<br/>all in"| PT
       WR -->|"GotReplicas,<br/>not preempted"| WD["WaitDigestUpdate"]
       WR -.->|"GotReplicas,<br/>preempted"| PT
       WD -->|"NextChunk"| PT

.. list-table::
   :header-rows: 1
   :widths: 26 22 52

   * - Classic
     - Crimson
     - Notes
   * - ``PendingTimer``
     - ``PendingTimer``
     - Same role.
   * - ``NewChunk``
     - ``GetRange``
     - Both call ``adjust_parameters()`` here.
   * - ``RangeBlocked``
     - none
     - Crimson waits for ``background_process_lock`` in the reserve op.
   * - ``WaitPushes``
     - none
     - Crimson has no wait for active recovery pushes.
   * - ``WaitLastUpdate``
     - ``WaitUpdate``
     - The Crimson state also reserves the range.
   * - ``BuildMap`` and ``WaitReplicas``
     - ``ScanRange``
     - Crimson waits for the local scan and for the replicas' scans in one
       state.
   * - ``DrainReplMaps``
     - ``DrainReplMaps``
     - Added to Crimson for preemption.
   * - ``WaitDigestUpdate``
     - ``WaitDigestUpdate``
     - Same role. In Crimson it first waits for the snap-mapper repairs, and
       only then starts the digest updates.

One difference in mechanism remains. The classic machine re-enters
``BuildMap`` for each step of the backend, so the machine itself checks the
flag between steps. The Crimson scan is a single asynchronous operation. It
polls the flag in its own loop, and reports once.

Two more scenarios
~~~~~~~~~~~~~~~~~~

**The budget is spent, and the write waits.**

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant W as Client write
       participant G as Gate
       participant M as Machine
       participant L as Local scan
       participant R as Replica

       Note over M: sixth attempt at this chunk. Not preemptable.
       M->>L: scan the chunk
       M->>R: MOSDRepScrub, allow_preemption clear
       W->>G: wait_scrub, object is in the range
       G->>G: write_blocked counter incremented
       Note over W: waits on the range promise
       L->>M: scan result
       R->>M: MOSDRepScrubMap
       Note over M: all maps in, compare, go to WaitDigestUpdate
       Note over M: chunk done, leaving ChunkState releases the range
       G-->>W: woken, checks the gate again, admitted
       M->>M: budget reloaded for the next chunk

By the time this happens, the chunk is down to its minimum size.

**A write preempts before the scans have started.** The window opens as soon
as the range is reserved, which is before the scans are requested. The chunk
may be parked in ``WaitUpdate``, waiting for an earlier write to become
durable.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant W as Client write
       participant G as Gate
       participant M as Machine

       Note over M: WaitUpdate. Range reserved, waiting for an earlier update.
       W->>G: wait_scrub, object is in the range
       G->>G: do_preempt, free the range
       G-->>W: admitted, write registered
       Note over M: stays in WaitUpdate
       M->>M: the awaited update is durable
       Note over M: flag is set, count the preemption, go to PendingTimer
       M->>M: GetRange, with budget minus one and chunk size halved

The machine does not react at the moment of the preemption. It acts when the
event it was already waiting for arrives.

The scan
--------

The same operation, ``ScrubScan``, scans the primary's objects and, on a
replica, the replica's. In both cases something else sets the preempted flag
(the gate on the primary, the rep-op handler on a replica), and the scan has
to notice.

**The scan is a coroutine.** It walks the objects of the chunk, and every
call it makes to the object store is asynchronous: list the objects, stat an
object, get its attributes, read a stride of its data, read its omap. At each
call the scan is suspended, and it resumes when the store answers.

**The work of a PG is not interleaved arbitrarily.** A piece of code runs
until it suspends itself, and nothing interrupts it. While the scan is
running, a client op or a replicated write for the same PG cannot be handled.
It is handled when the scan is suspended. That is why the sequence diagrams
in this document show the write arriving while the scan is "waiting for an
object-store read": there is no other moment at which it could arrive.

Three things follow:

#. **The scan cannot be stopped from the outside.** It is not running at
   that moment, and nobody holds a handle to it. All that can be done is to
   leave a flag for the scan to find.
#. **The store call in flight is not cancelled.** It completes, the scan
   resumes, and it sees the flag at its next check.
#. **It does not matter what the interrupted read saw.** The object may have
   been read before or after the write was applied. The map is discarded
   either way.

Where the scan checks the flag
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Rounded boxes are calls to the object store, during which the scan is
suspended.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart TD
       LS(["List objects<br/>in the range"]) --> P1{"Preempted?"}
       P1 -->|"yes"| STOP["Stop: result is<br/>marked preempted"]
       P1 -->|"no, next object"| ST(["Stat object,<br/>get attributes"])
       P1 -->|"no objects left"| DONE["Report<br/>the full map"]
       ST --> DP{"Deep scrub?"}
       DP -->|"no"| P1
       DP -->|"yes"| P2{"Preempted?"}
       P2 -->|"yes"| STOP
       P2 -->|"no"| STEP(["One deep-scan step"])
       STEP -->|"more steps"| P2
       STEP -->|"object done"| P1

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Box
     - Detail
   * - List objects in the range
     - One store call, at the start of the scan.
   * - Stat object, get attributes
     - Two store calls per object. In a shallow scrub, this is all that is
       done for an object.
   * - One deep-scan step
     - One store call: read one stride of object data
       (``osd_deep_scrub_stride`` bytes), or read the omap header, or iterate
       over all the omap keys.
   * - Stop: result is marked preempted
     - The scan ends early. Its result is still delivered, and is discarded
       by the primary's state machine.

The time a preempted scan goes on running is therefore limited to one store
call, plus the walk to the next check. There is one exception: iterating over
the omap keys of an object is a single store call, however many keys there
are. An object with a very large omap delays the scan noticing.

None of this delays the write. Only the next attempt at the chunk waits for
the scans to notice.

The scan latches the outcome in a local variable before it reports. On a
replica, reporting makes the state machine leave the chunk and clear the
shared flag, so the reply must not be built from that flag afterwards.

Closing the gate-to-log window
------------------------------

Before a chunk is scanned, the scrub must know the last write to the objects
of the chunk, and must wait until that write is applied on every shard.
Crimson finds that write by searching the projected log of the PG, and then
its log (``ScrubReserveRange::run()``). That finds only the writes that were
already logged.

A client write passes the scrub gate early in
``ClientRequest::process_op()``. Its log entry is added to the projected log
much later, in the submit path, after the object context was loaded and
locked and the op was executed. Each of these steps can suspend, and a scrub
can reserve the range in between:

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant W as Client write to object X
       participant S as Scrub on the primary
       participant R as Replica

       W->>W: passes the gate, range not reserved
       Note over W: loading and locking the object
       S->>S: reserve a range that contains X
       S->>S: search the logs, the write is not there yet
       Note over S: chunk version is older than the write
       S->>R: MOSDRepScrub, wait only for the older version
       S->>S: scan X, old contents
       W->>W: logged and applied locally
       W->>R: MOSDRepOp
       R->>R: write applied
       R->>R: scan X, new contents
       R->>S: MOSDRepScrubMap
       Note over S: X differs between shards, false inconsistency

The classic OSD has no such window, as the check and the log append both
happen in ``do_op()`` under the PG lock. In Crimson the window has always
been there. Preemption makes it matter far more: a preempting write is, by
definition, past the gate and not yet logged. And with ``osd_scrub_sleep``
at its default of 0, the next attempt reserves the range almost at once.

Registering admitted writes
~~~~~~~~~~~~~~~~~~~~~~~~~~~

A write that is admitted at the gate is registered with the scrubber
(``write_admission_t``, owned by the client request). The registration is
dropped once the log entry of the write is in the projected log, or when the
op is abandoned. The reserve op waits until no registered write is in its
range, and only then searches the logs.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant W as Client write to object X
       participant S as Scrub on the primary
       participant R as Replica

       W->>S: passes the gate, registers a write to X
       Note over W: loading and locking the object
       S->>S: reserve a range that contains X
       Note over S: a registered write is in the range, so wait
       W->>W: log entry added to the projected log
       W->>S: registration dropped
       S->>S: search the logs, finds the write
       Note over S: chunk version is the write's version
       S->>S: wait until that version is durable locally
       S->>S: scan X, new contents
       S->>R: MOSDRepScrub, wait for the write's version
       R->>R: write applied, then scan X, new contents
       R->>S: MOSDRepScrubMap
       Note over S: shards agree

While the reserve op waits, the range is already reserved. A new write to the
range therefore goes through the usual gate decision: it waits, or it
preempts.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant W1 as Earlier write, registered
       participant W2 as New write
       participant G as Gate
       participant S as Reserve op
       participant M as Machine

       S->>S: range reserved, waiting for the earlier write
       W2->>G: wait_scrub, object is in the range
       G->>G: do_preempt, free the range
       G->>S: wake up
       G-->>W2: admitted, write registered
       S->>M: reserve complete
       Note over M: flag is set, count the preemption, go to PendingTimer
       Note over M: retry, with budget minus one
       W1->>S: registration dropped, some time later

The properties this relies on:

* **The wait is bounded.** Each preemption costs budget. Once the budget is
  spent, new writes to the range wait at the gate, no new registration can
  appear in the range, and the existing ones are dropped as their writes are
  logged.
* **A waiting write is not registered.** Only an admitted write is. The
  reserve op never waits for a write that is itself waiting for the scrub.
* **Admission and registration are one step**, with no suspension point
  between them.
* **The registration lives in the coroutine frame of the op.** If the op is
  interrupted, by an interval change for instance, the registration goes
  with the frame.
* **The reserve op holds no throttle slot while it waits.**

This mechanism is a fix in its own right. It does not depend on preemption.

The replica side
----------------

A replica does not decide on preemption. The gate on the primary does. The
part of the replica is to stop a scan that has become useless, and to say so,
which shortens the time the primary spends in ``DrainReplMaps``.

The wire fields are those of the classic OSD:
``MOSDRepScrub::allow_preemption`` and ``MOSDRepScrubMap::preempted``. No
message was changed.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant P as Primary
       participant H as Replica rep-op handler
       participant C as Replica scrubber
       participant N as Replica scan

       P->>C: MOSDRepScrub, range, version, allow_preemption set
       C->>C: record range, version and preemptability
       C->>C: wait until the version is applied
       C->>N: start the scan
       Note over N: suspended, waiting for an object-store read
       P->>H: MOSDRepOp, object in range, newer version
       H->>C: maybe_preempt_replica_scrub(object, version)
       C->>C: set the preempted flag
       Note over H: the write is applied as usual, never delayed
       N->>N: resumes, polls the flag, stops, latches preempted
       N->>P: MOSDRepScrubMap, preempted set
       N->>C: scan finished
       C->>C: clear range and flag, back to idle

* The primary sets ``allow_preemption`` for as long as its own window is
  open (``is_preemptable()``).
* ``ReplicaChunkState`` records the range, the version and the preemptability
  when the request arrives, which may be before the scan starts. It clears
  them when it exits.
* ``PGScrubber::maybe_preempt_replica_scrub()`` is called for each
  replicated write, from ``PG::handle_rep_op()`` and, for erasure-coded
  pools, from ``PG::handle_rep_write_op()``. It only ever sets a flag.
* The reply still carries an encoded map, as the classic reply does. The
  primary discards it.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart TD
       A["A rep-op arrives:<br/>object, version"] --> B{"Is a chunk scan<br/>recorded here?"}
       B -->|"no"| X["No effect"]
       B -->|"yes"| D{"Object inside<br/>the scan range?"}
       D -->|"no"| X
       D -->|"yes"| E{"Version newer<br/>than the scan<br/>version?"}
       E -->|"no: a write the<br/>scan waits for"| X
       E -->|"yes"| C{"Did the primary<br/>allow preemption?"}
       C -->|"no"| X
       C -->|"yes"| F["Set the<br/>preempted flag"]

Why the version is compared
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The primary requests the scans once the last write to the chunk is durable
*locally*. The same write may still be on its way to the replica. On the
replica, scan requests and rep-ops travel through different pipelines, so the
request can be handled first.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant P as Primary
       participant H as Replica rep-op handler
       participant C as Replica scrubber

       P->>H: MOSDRepOp, version V, object in the chunk
       Note over H: queued behind other rep-ops
       P->>C: MOSDRepScrub, scan as of version V
       C->>C: record range and version V
       C->>C: wait until V is applied
       H->>C: maybe_preempt_replica_scrub(object, V)
       Note over C: V is not newer than the scan version, so no preemption
       H->>C: V applied
       C->>C: start the scan

Without the comparison, the replica would be preempted by the very write it
was told to wait for. That is most likely to happen in the attempt that
follows a preemption, and one client write would then cost two units of
budget. The classic OSD has no such check, and does not need one.

On the primary
~~~~~~~~~~~~~~

A reply that is marked as preempted sets the primary's preempted flag
unconditionally (``replica_preempted()``). The chunk then follows the path of
a preemption that was detected locally. The range is not freed on a replica's
report: if the chunk was preemptable, writes pass the gate anyway once the
flag is set.

A replica reports a preemption only if the primary allowed it, and the
primary allows it only while its own window is open. Setting the flag
unconditionally is a guard: a truncated map must never reach the comparison.

Replicated writes are never delayed on a replica, with or without
preemption. Holding writes back is the job of the primary. The gate there
guarantees that no write reaches a range that a replica is scanning
non-preemptably.

The writes scrub itself makes
-----------------------------

Scrub is mostly a reader, but it writes in three ways while a chunk is in
progress. In the classic OSD, one thing keeps all three from racing with
client ops: the PG lock. Crimson has no PG lock, and each of these writes
needs a protection of its own.

.. list-table::
   :header-rows: 1
   :widths: 20 32 48

   * - Scrub write
     - What it changes
     - Protection in Crimson
   * - Digest update (``ScrubDigestUpdate``)
     - The data and omap digests kept in the object info. One replicated
       transaction per object.
     - Takes the write lock of the object. A read takes its read lock. Runs
       in ``WaitDigestUpdate``, when the window is closed and client writes
       to the range wait. Started only when the snap-mapper repairs of the
       chunk are done.
   * - Repair marking
     - Marks a bad copy of an object as missing, so that recovery rewrites
       it. Scrub does not rewrite object data.
     - Done in one step, when the chunk result is processed. A client op
       checks for a missing object before it reaches the scrub gate, and
       waits for recovery.
   * - Snap-mapper repair (``ScrubSnapMapperRepair``)
     - An entry of the snap mapper, the OSD-local index from snapshots to
       clones.
     - Performed after the window is closed, and waited for before the chunk
       is released. See below.

Reads conflict with none of the three, which is why reads no longer wait for
the scrub.

Every scrub write is made after the preemption window is closed. A chunk that
is preempted makes no scrub write at all.

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   flowchart LR
       subgraph OPEN["Window open"]
           WU["WaitUpdate:<br/>no scrub writes"] --> SC["ScanRange:<br/>scans read only"]
       end
       subgraph CLOSED["Window closed"]
           CMP["Compare maps,<br/>mark for repair"] --> MR["Snap-mapper<br/>repairs"]
           MR -->|"all done"| DU["Digest updates"]
       end
       SC -->|"all maps in,<br/>not preempted"| CMP
       SC -.->|"preempted:<br/>no scrub writes"| RT["Retry the chunk"]
       DU -->|"all done"| REL["Release range<br/>and lock"]

Snap-mapper repair
~~~~~~~~~~~~~~~~~~

For each clone it has scanned, the scrub reads the snap-mapper entry of the
clone, compares it with the snapshots listed for that clone in the snap set
of the head object, and rewrites the entry if the two differ. Read, compare
and write are separate steps, and another writer of the mapper could run
between them. Two other writers change the entry of an existing clone: snap
trimming, and the scrub's own digest update. The digest update of a clone is
logged as a modification of that clone, and the entry of the clone is
rewritten as the log entry is applied.

Crimson used to start these repairs at the end of every scan, and did not
wait for them. A scrub could finish, and snap trimming could resume, while a
repair was between its read and its write. The repair is now performed where
the classic OSD performs it, and is waited for:

.. mermaid::

   %%{init: {"theme": "default", "darkMode": false}}%%
   sequenceDiagram
       participant P as Replica scan
       participant S as Scrub machine on the primary
       participant R as Primary repair ops
       participant T as Snap trim

       P->>P: scan complete, not cut short
       P->>P: run the mapper repairs and wait for them
       P->>S: MOSDRepScrubMap
       Note over S: all maps in, chunk not preempted
       S->>R: start mapper repairs from the primary map
       Note over S: WaitDigestUpdate, range and lock still held
       R->>S: repairs finished
       S->>S: start digest updates
       S->>S: digest updates finished
       Note over S: chunk released, and later the scrub finishes
       S->>T: trimming may resume

* **Primary.** ``ScanRange`` starts the repairs (``scan_snaps()``) from the
  primary's own map, once all the maps are in and the chunk is not preempted.
  ``WaitDigestUpdate`` waits for them. The digest updates of the chunk are
  started only when the last repair is done, and are waited for in turn: a
  digest update never runs while an entry is being checked. The chunk keeps
  the range and ``background_process_lock`` until all are done, so no client
  write and no snap trim can interleave. (The classic OSD needs no such
  ordering: there, the digest updates are submitted, and the mapper is
  checked and repaired, in one sequence under the PG lock.)
* **Replica.** The scan runs its repairs, and waits for them, before it
  builds the reply. A scan that was cut short by a preemption skips them.
  The repairs run as part of the scan, using the throttle slot the scan
  already holds: waiting for separately throttled operations while holding a
  slot could deadlock when slots are scarce.

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Scrub write
     - Classic
     - Crimson
   * - Snap-mapper repair, primary
     - When the maps are compared. Waited for.
     - When the maps are compared. Waited for.
   * - Snap-mapper repair, replica
     - When the map is built. Waited for.
     - At the end of the scan. Waited for before the reply.
   * - Digest update
     - When the maps are compared, before the mapper is checked. Waited for.
     - After the snap-mapper repairs. Waited for.
   * - Repair marking
     - When the maps are compared.
     - When the maps are compared.

Classic and Crimson side by side
--------------------------------

.. list-table::
   :header-rows: 1
   :widths: 26 37 37

   * -
     - Classic
     - Crimson
   * - The gate
     - ``write_blocked_by_scrub()``, in ``do_op()``
     - ``wait_scrub()`` and ``write_blocked_by_scrub()``, in
       ``process_op()``
   * - Reads
     - not checked
     - not checked
   * - Freeing the range
     - ``m_end = m_start``
     - the promise is resolved, ``freed`` is set
   * - A write that cannot preempt
     - queued on ``waiting_for_scrub``
     - waits on the promise of the range
   * - Release of the waiting writes
     - ``requeue_waiting()``
     - ``release_range()``
   * - Gate and log append
     - one step, under the PG lock
     - separate. Admitted writes are registered, and the reserve op waits
       for them.
   * - Noticing the preemption
     - the machine, between the steps of ``BuildMap``
     - the scan, polling in its own loop
   * - Draining
     - ``DrainReplMaps``: the replicas' maps
     - ``DrainReplMaps``: the replicas' maps, and the local scan
   * - Replica preemption
     - any rep-op to the range
     - a rep-op to the range that is newer than the scan version
   * - Budget, chunk size
     - ``preemption_data_t``
     - a port of the same class. Same configuration options, same formula.

Observing preemption
--------------------

Log messages
~~~~~~~~~~~~

The messages follow those of the classic OSD. The two that mark a preemption
are issued at the ``info`` level, and the rest at ``debug``.

.. list-table::
   :header-rows: 1
   :widths: 12 10 78

   * - Where
     - Level
     - Message
   * - Primary
     - info
     - ``write_blocked_by_scrub: <object> preempted (chunk: <range>,
       <tracker state>)``. One line per preemption, issued for the write that
       preempted the chunk.
   * - Primary
     - debug
     - ``write_blocked_by_scrub: <object> can preempt? <bool> already
       preempted? <bool>``. Each write that finds its object in the reserved
       range.
   * - Primary
     - debug
     - ``write_blocked_by_scrub: <object> blocked, waiting for scrub``. A
       write that has to wait.
   * - Both
     - debug
     - ``preempted!!! (<n> of the <m> objects in <range> were scanned)``.
       The scan has noticed.
   * - Primary
     - debug
     - ``the scan by <shard> was preempted, setting flag``, and
       ``preempted!!!`` from ``ScanRange`` on its way to ``DrainReplMaps``.
   * - Primary
     - debug
     - ``Still draining incoming maps: <n> to go`` and ``got the last map``,
       from ``DrainReplMaps``.
   * - Primary
     - debug
     - ``PREEMPTED!``, when the chunk is abandoned in ``WaitUpdate``, or in
       ``ScanRange`` when the last map arrives.
   * - Primary
     - debug
     - ``preemption data: preemptable:<bool> preempted:<bool> left:<n>
       divisor:<n>`` and ``select_range: Min: <n> Max: <n> Div: <n>``, at the
       start of each attempt.
   * - Primary
     - debug
     - ``waiting for in-flight writes to <range>``, from the reserve op.
   * - Replica
     - info
     - ``maybe_preempt_replica_scrub: <object> (<version>) preempted the
       replica scrub of <range>``.
   * - Replica
     - debug
     - ``replica scrub job preempted``, when the reply is sent.

Counters
~~~~~~~~

The scrubber keeps three counters, on the primary: ``preempted_cnt`` (the
chunk attempts that were abandoned), ``write_intersects`` and
``write_blocked``. They are part of the scrubber's metrics, and are shown in
the ``scrubber`` section of the PG query:

.. prompt:: bash $

   ceph pg 1.0 query | jq .scrubber.scrub_metrics.session_metrics

Configuration
~~~~~~~~~~~~~

No option was added. Crimson now honors these existing ones:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Option
     - Use
   * - ``osd_scrub_max_preemptions``
     - The number of times one chunk may be preempted. 0 disables
       preemption.
   * - ``osd_scrub_chunk_min``, ``osd_shallow_scrub_chunk_min``
     - The lower limit on the size of a chunk.
   * - ``osd_debug_deep_scrub_sleep``
     - A test aid: a delay injected before each step of a deep scan. It
       makes a deep scrub last long enough for client writes to reach the
       chunk being scrubbed.

Testing
-------

* **Unit tests** (``unittest-crimson-scrub``): the ``TestScrubPreemption``
  cases in ``src/test/crimson/test_crimson_scrub.cc`` cover the tracker: the
  budget, the divisor, closing the window, and the replica calls.
* **Standalone test**: ``TEST_scrub_preemption`` in
  ``qa/standalone/crimson-scrub/osd-scrub-test-crimson.sh`` deep-scrubs a PG
  while its objects are being overwritten. With the default configuration it
  expects ``preempted_cnt`` to grow. With ``osd_scrub_max_preemptions`` set
  to 0 it expects no preemption, and ``write_blocked`` to grow. In both
  cases the scrub must complete, all the writes must succeed, and no scrub
  error may be reported.

Limitations and possible follow-ups
-----------------------------------

* **Internal client requests.** Writes that the OSD generates for itself
  (``InternalClientRequest``, used for watch timeouts for instance) do not
  pass the gate. The classic OSD defers them while a scrub holds the range.
  This was so before preemption, and has not changed.
* **Large omaps.** The iteration over the omap keys of an object is not
  interruptible. See `Where the scan checks the flag`_.
* **A write that overtakes the scan request.** A rep-op that is newer than
  the scan version can reach the replica before the scan request does. The
  replica then scans the chunk in full, instead of stopping early. The
  primary discards the chunk in any case, so only time is lost.
* **Scrub request priority.** The ``priority`` and ``high_priority`` fields
  of ``MOSDRepScrub`` are fixed. The classic OSD raises them when client ops
  are blocked by the scrub.
* **No version check in the digest update.** The update stores the digest
  that the scan has computed, without verifying that the object is still at
  the version that was scanned. `Closing the gate-to-log window`_ removes
  the way in which a write could get in between. A version check would be a
  second line of defense.
* **Snap-mapper repair on a replica.** A replicated write can reach a
  replica after its scan loop has ended, while its mapper repairs are
  running. A client write is expected to add mapper entries only for clones
  that the scan did not see, so the two should not touch the same entry.
  Whether the snap mapper tolerates the interleaving has not been verified.
* **Unit tests of the state machine.** The preemption paths of the machine
  are covered by the standalone test only. ``FakeScrubContext`` cannot drive
  the chunk states at present.
* **Existing hazards that preemption does not widen.** A replica that never
  answers stalls the chunk until the next interval change.
