.. _dev-release-notes:

=============
Release Notes
=============

Each change that users or operators see needs a release note. Each change
puts its notes in one YAML file, the note file, in the directory
``ReleaseNotes/next/``. At release time, the release manager compiles the
note files into one release document.

Earlier, all of the notes were in the file ``PendingReleaseNotes``. Backports
of a note to that file often caused merge conflicts. Now each change adds its
own note file. A cherry-pick of the change brings the note file with it, and
the note file causes no merge conflict.

The script ``ReleaseNotes/generate-release-doc.py`` checks and compiles the
note files. The script needs Python 3.9 or later, PyYAML, docutils and
markdown-it-py. The file ``ReleaseNotes/requirements.txt`` gives these
modules, pytest and Sphinx, with the versions that CI uses. The tests of the
Sphinx extension need Sphinx. These versions need Python 3.10 or later.
Install them with this command:

.. code-block:: bash

   pip install -r ReleaseNotes/requirements.txt

.. _dev-release-notes-good-note:

What Makes a Good Release Note
==============================

The Ceph community reads the release notes: operators, users, packagers and
the developers of applications that use Ceph. They read the notes to decide
when and how to upgrade. Most readers do not know the Ceph code.

These rules apply to each author of a note: a person or an AI coding
assistant.

Do This
-------

- **Say what changes for a cluster or a client.** Do not say how the code
  changes.
- **Write one note for each concern.** A change can add a feature and also
  change a default value, need a step during the upgrade, or correct a
  vulnerability. Write a separate note for each of these, and put all of
  them in the note file of the change. The reader must understand each note
  without the others. Do not repeat the same words in two notes. See
  `Examples`_.
- **Use the section of the component,** for example ``rgw`` or ``cephfs``.
  ``ReleaseNotes/sections.yaml`` has the list. Put a step that the operator
  must do for the upgrade in the section ``upgrade`` (Upgrading). Put the
  note of a corrected vulnerability in the section ``security``. Do not
  start the text with the name of the component: the title of the section
  gives it.
- **Give exact names and values.** Name each configuration option
  (``osd_memory_target``), each command and flag, each health check
  (``MDS_TRIM``), each metric, each API header and each CVE identifier. For
  a changed default, give the old value and the new value. Put each of
  these in a code span.
- **For a bug fix, give the symptom and the condition.** Say what failed
  and when: for example a daemon that stops at an assertion, an OSD suicide
  timeout, a ``500`` response of RGW, or placement groups that stay in
  ``peering``.
- **If the operator must act, say so first.** Give the exact command, and
  say if the step comes before or after the upgrade.
- **Add a link when the reader needs more than the note.** Link to a page
  of ``https://docs.ceph.com/``, to the tracker issue, or to a different
  page that helps the reader, for example the CVE record at
  ``https://www.cve.org/CVERecord?id=CVE-YYYY-NNNNN``. Do not link to
  source code or to a commit. Prefer the tracker issue to the pull request.
- **Keep the note short:** one or two sentences, 35 words or fewer. A note
  can be longer when it must give a command or the steps of a migration.
- **Add no note for a change that users and operators do not see.** Such
  changes are a refactor, a change of ``qa/`` or of a teuthology suite, a
  change of the build, a compiler warning and a routine update of a
  dependency. These changes need a note only if they change the behavior at
  run time, the supported platforms or the exposure to a vulnerability.
- **Mark few notes as highlights or as elevated.** See `Mark a Prominent
  Note`_.

Do Not Do This
--------------

- **Do not hide an important change in a different note.** A change that
  breaks compatibility, a changed default, a constraint on the order of an
  upgrade, or the details of a CVE must not be a clause of a feature note or
  of a bug fix note. Each gets its own note.
- **Do not use filler or marketing words.** Do not start with "This PR
  introduces", "To improve performance" or "We are excited to". Do not use
  "seamless", "robust", "streamlined", "enhanced" or "powerful".
- **Do not name internal symbols or files.** A reader does not know a
  private C++ class, a method, a lock (``Locker``, ``MDCache``,
  ``PrimaryLogPG``) or a ``.cc`` or ``.h`` file. You can name a symbol of a
  public API: ``librados``, ``librbd`` or ``libcephfs``.
- **Do not add claims.** Do not state a gain of throughput or latency, or a
  guarantee of durability, that the change and its description do not
  state.

Examples
--------

This note does not help the reader. It names a class, it has filler and
marketing words, and it does not say what the operator must do:

.. code-block:: text

   This PR introduces a powerful enhancement to RGWPutObj_BlockEncrypt
   that seamlessly improves the security of Server-Side Encryption.

This note gives the option, the old value and the new value, the effect and
the necessary step:

.. code-block:: text

   The default value of `rgw_crypt_sse_algorithm` changed from
   `aes-256-cbc` to `aes-256-gcm`. Gateways older than Tentacle 20.2.5
   cannot decrypt objects that are written with the new default. Before
   the upgrade, set the option to `aes-256-cbc`. Remove the setting when
   all gateways are upgraded.

This note file, ``cephfs-mds-journal-new-format.yaml``, has the two notes of
one change. The first note tells what the feature does. The second note
tells the operator the order of the steps of the upgrade:

.. code-block:: yaml

   release-notes:
     section:
       cephfs:
         notes:
           - |
             The MDS can write its journal in a new format. An MDS replays
             the new format faster after a failover. Set the new option
             `mds_new_thing` to `true` to enable the format. The default is
             `false`.
       upgrade:
         notes:
           - |
             Upgrade all MDS daemons before you set `mds_new_thing` to
             `true`. An MDS of an earlier release cannot replay a journal in
             the new format, so it cannot take over a file system.

The feature and the step of the upgrade are two concerns, thus the change
has two notes. The step is in the section ``upgrade``, so that the operator
finds it with the other steps of the upgrade.

For Developers
==============

When a Change Needs a Note
--------------------------

Add a note file when the change does one of these:

- Adds a feature that users or operators see.
- Changes a command, an option or the output of a command.
- Changes a default value.
- Needs a step during the upgrade.
- Deprecates or removes a feature.

`What Makes a Good Release Note`_ tells which changes need no note, and how
to write the note.

Add the Note File
-----------------

#. Add one new file to ``ReleaseNotes/next/``. Start the name with the
   section key and give the subject, for example
   ``cephfs-mds-damaged-messages.yaml``. See `Name the Note File`_.
#. Write the note. Use this example:

   .. code-block:: yaml

      release-notes:
        section:
          cephfs:
            notes:
              - |
                The MDS now logs expanded error messages when it enters a
                damaged state. See
                [issue 71270](https://tracker.ceph.com/issues/71270).

   The section key, for example ``cephfs``, gives the component. See `The
   Format of a Note File`_ and `Write the Text of a Note`_.

#. Check the note files before you push the change:

   .. code-block:: bash

      ReleaseNotes/generate-release-doc.py check

#. Add the note file to the commit of the change.

The Format of a Note File
-------------------------

A note file has these keys:

``release-notes``
   Required. The only key at the top level.

``section``
   Required. A mapping of section keys. A section key is one component, for
   example ``cephfs`` or ``rgw``, or one topic, for example ``upgrade`` or
   ``security``. Use a key of the section list
   ``ReleaseNotes/sections.yaml``. The compiled document shows the title
   that the list gives for the key.

``notes``
   Required. One note, or a list of notes. The compiled document shows each
   note as one bullet in its section.

A note is a string, or a mapping with these keys:

``text``
   Required. The text of the note, in Markdown.

``highlight``
   Optional. ``true`` or ``false``. The default is ``false``. See `Mark a
   Prominent Note`_.

``elevate``
   Optional. ``true`` or ``false``. The default is ``false``. See `Mark a
   Prominent Note`_.

The note file of a change cannot have the keys ``prelude`` and
``standard-sentence``. The release manager writes the prelude of a release.
See `Write the Prelude`_.

This example has one note of each form. Both notes are for the same
change, so they are in one file, ``cephfs-mds-new-thing.yaml``:

.. code-block:: yaml

   release-notes:
     section:
       cephfs:
         notes:
           - highlight: true
             text: |
               The MDS can now do a new important thing. Set `mds_new_thing` to
               `true` to enable it.
           - |
             The new option `mds_new_thing_max` limits the new thing. The
             default is `10`.

Obey these rules:

- Give the file a name as `Name the Note File`_ tells.
- End the file name in ``.yaml``. The script also accepts ``.yml``.
- Put the file directly in ``ReleaseNotes/next/``. Do not use a
  subdirectory.
- Make the note file a regular file. Do not use a symbolic link.
- Use one section key for each component. Do not give a ``name``: the
  section list gives the title of each section.
- Do not give a key two times in the same mapping.
- Write each text that has more than one line as a YAML block scalar: a
  line ``- |`` or ``text: |``, then the indented lines of the text.

Name the Note File
------------------

Add one note file for each change, that is, for each pull request. Obey
these rules:

- Put all of the notes of the change in its one file. If the change needs
  notes in more than one section, put all of these sections in the file.
- Do not add a note to the file of a different change. Add a new file.
- Start the name with the section key of the first note, then give the
  subject of the change. Use lowercase letters, digits and ``-``. For
  example: ``rgw-sse-default-aes-256-gcm.yaml`` or
  ``cephadm-maintenance-noout-per-osd.yaml``.
- Give a name that no other file in ``ReleaseNotes/next/`` has.

The script reads the note files in the sort order of their file names.
Thus, in each section of the compiled document, the notes are in the sort
order of the names of their files, then in the order of the notes in each
file. The elevated notes come before the other notes of the section, and
each of the two groups keeps this order. The section "Highlights" has its
notes in the order of the sections, then in the same order. See `Mark a
Prominent Note`_ and `Add a Section`_. The sort compares the characters of
the names: ``-`` comes before ``.``, and a digit comes before a letter.

Write the Text of a Note
------------------------

Write the text of a note in Markdown (CommonMark). The script converts the
text to reStructuredText for the docs, to HTML, and to plain text for the
e-mail announcement. Thus, the script accepts only a small set of Markdown,
because each of these formats must show the note correctly.

You can use these constructs:

- Paragraphs. Put an empty line between two paragraphs.
- Bullet lists (``-``, ``*`` or ``+``) and ordered lists (``1.``), also
  nested.
- Code blocks: a line ```````, the lines of the code, and a line ```````.
  You can also indent each line of the code by four spaces.
- Code spans, for example ```ceph fs ls```. Double backquotes,
  ````text````, are also correct. Put each command, each option and each
  placeholder such as ``<pool>`` in a code span. Markdown reads ``<pool>``
  outside a code span as HTML.
- Emphasis, ``*text*``, and strong emphasis, ``**text**``.
- Links of the form ``[text](https://example.com/)``. This is the only
  link form. The URL must start with ``http://``, ``https://`` or
  ``mailto:``. Write each URL as a link. Do not write a URL in plain text
  or in angle brackets.

Obey these rules:

- Start the note with a paragraph.
- Do not put a construct in a different construct. For example, do not put
  a code span in a link, or emphasis in strong emphasis.
- Do not start all lines of a code block with spaces.
- Use spaces, not tabs. The ``check`` command refuses a tab and the other
  control characters.
- Do not use headings, HTML, block quotes, tables, images, horizontal lines
  or link reference definitions.
- Do not use reStructuredText in a note. A Sphinx role such as ``:ref:``
  has no meaning in an e-mail. Link to ``https://docs.ceph.com/`` instead.

The ``check`` command refuses each construct that these rules do not
permit. Its message names the note file and the line.

Frequent Errors in the Text
---------------------------

Text in angle brackets is HTML
   Markdown reads ``<pool>`` as HTML, and the script refuses HTML. Put such
   text in a code span: ```ceph osd pool set <pool> size 3```.

reStructuredText
   The script refuses the reStructuredText habits of the Ceph
   documentation. Change them to Markdown:

   ============================== ==============================
   reStructuredText               Markdown
   ============================== ==============================
   ```text <URL>`_``              ``[text](URL)``
   ```text <URL>`__``             ``[text](URL)``
   ``:ref:`label```               a link to the documentation
   ``.. note::``                  a paragraph
   ``Example::``                  ``Example:`` and a code block
   ============================== ==============================

A URL in plain text
   Markdown does not make a link from ``See https://example.com/ for
   details``, and the script refuses it. Write
   ``[text](https://example.com/)``.

A URL in angle brackets
   The script refuses an autolink, ``<https://example.com/>``, and an
   e-mail address in angle brackets, ``<dev@ceph.io>``. Write
   ``[text](https://example.com/)`` or ``[dev@ceph.io](mailto:dev@ceph.io)``.

Reference links
   Do not write ``[text][label]`` and ``[label]: URL``. All of the notes
   of a release share one Markdown document, thus a label can conflict with
   the label of a different note. Write the URL in the link:
   ``[text](URL)``.

A link that does not work
   If the URL of a link has a space, Markdown does not read the link. The
   script then finds ``](`` in the text and gives an error. Remove the
   space, or write ``%20``.

Line ends with spaces
   Two spaces at the end of a line make a hard line break. The script
   refuses it. Remove the spaces. The script also refuses a line that ends
   with ``\`` and then a space.

A tab
   The script refuses a tab, also in a code block. Use spaces.

A table
   CommonMark has no tables, and the script refuses a line such as
   ``|---|---|``. Write a list.

Mark a Prominent Note
---------------------

Some notes are more important than others: a major feature, a major bug
fix, or a change that needs an action from each operator. Mark such a note
with ``highlight: true``:

.. code-block:: yaml

   release-notes:
     section:
       cephfs:
         notes:
           - highlight: true
             text: |
               The MDS can now do a new important thing. Set
               `mds_new_thing` to `true` to enable it.

The compiled document starts with the section "Highlights". That section
holds each marked note. The bullet of a marked note starts with the title of
its component, for example ``CephFS:``. A marked note is not repeated in the
section of its component.

Use ``highlight`` for few notes. If each note is a highlight, then no note
is prominent. The component lead and the release manager can change the
mark during the review.

To put a note first in its own section, mark it with ``elevate: true``:

.. code-block:: yaml

   release-notes:
     section:
       cephfs:
         notes:
           - elevate: true
             text: |
               The default value of `mds_new_thing_max` changed from `10`
               to `100`. An MDS now uses more memory for the new thing.

Each section shows its elevated notes first, then its other notes. The
compiled document shows no mark on an elevated note.

The two keys have different effects:

- ``highlight`` moves the note to the section "Highlights" at the top of
  the document. Use it for a change that each reader of the release must
  see.
- ``elevate`` keeps the note in the section of its component, and puts it
  first in that section. Use it for an important note that does not need a
  highlight, for example a changed default value.

A note can have both keys. Then the note is only in "Highlights", before
the other highlights of its section.

Add a Section
-------------

The section list ``ReleaseNotes/sections.yaml`` gives each section key and
its title, for example ``cephfs: CephFS``. The ``check`` command refuses a
section key that is not in the list. Thus a typing error in a key cannot
make a new section.

A section can also have a priority, an integer. The compiled document shows
"Highlights" first, then the sections. A section with a higher priority
comes first. The default priority is 0. A negative priority puts a section
after the sections with priority 0. The sections with the same priority are
in the sort order of their keys. The section ``upgrade`` (Upgrading) has
priority 20, and the section ``security`` (Security) has priority 10. Thus
these two sections come first.

To add a section:

#. Add one item to ``ReleaseNotes/sections.yaml``, in the sort order of the
   keys. The order of the items in the file does not change the order of
   the sections. Use the short form ``key: Title``. Use the long form only
   when the section needs a priority that is not 0:

   .. code-block:: yaml

      upgrade:
        title: Upgrading
        priority: 20

   Obey these rules:

   - Use lowercase letters, digits, ``_`` and ``-`` in the key. Do not use
     the key ``highlights``.
   - Write the title as plain text on one line. Do not use the titles
     ``Highlights``, ``Links`` and ``Changelog``.
   - Give each section a different title.
   - In the long form, give only the keys ``title`` and ``priority``. Write
     the priority as an integer, for example ``10`` or ``-5``.

#. Run ``ReleaseNotes/generate-release-doc.py check``. The command also
   checks the section list.
#. Put the change in the pull request of the first note of the section.
#. Make sure that the change also goes to each release branch that needs the
   section. A backport of a note with the new key must also add the line to
   the section list of the release branch. Otherwise ``check`` fails on that
   branch.

To change a title or a priority, change it in
``ReleaseNotes/sections.yaml``. The merged note files of earlier releases
keep their titles and their priorities.

Automatic Checks
----------------

The workflow ``.github/workflows/release-notes-compiler.yml`` on ``main``
runs the ``check`` command. It runs for each pull request to a branch in
the list of the workflow. The list is ``branches`` of the
``pull_request_target`` trigger in the workflow file. It has ``main`` and
the release branches. A release branch does not need its own copy of the
workflow. A pull request to an older branch that is not in the list gets
no check.

``Check release notes`` is a required commit status check, so the workflow
must report a status for each pull request. The workflow updates the
``Check release notes`` commit status on the head commit of the pull
request, separate from the workflow jobs. Adding an unrelated label skips
the workflow jobs and leaves the ``Check release notes`` status unchanged.
The workflow has no ``paths`` filter. Its first step lists the files that
the pull request changes. If none of them is in ``ReleaseNotes/``,
``PendingReleaseNotes`` or ``doc/_ext/ceph_release_notes.py``, the job runs
no check and reports success. A renamed file counts for its old path too. A
pull request of 3000 or more files, more than the GitHub API lists, is
always checked.

The workflow uses the script and ``ReleaseNotes/requirements.txt`` of the
base branch. It runs the ``check`` command once on the merge of the pull
request into its base branch. The command checks the section list, the
note files in ``ReleaseNotes/next/``, the merged note files in
``ReleaseNotes/release/`` and the changelog files in
``ReleaseNotes/changelog/``. Each directory has its own rules. For
example, a changelog file in ``ReleaseNotes/release/`` is an error. A
branch without ``ReleaseNotes/release/`` or ``ReleaseNotes/changelog/``
passes. The workflow does not run a file of
the pull request. GitHub makes the merge commit only for a pull request
without a merge conflict. If a pull request that changes a release note
file has a merge conflict, the check fails. Rebase the pull request, and
the check runs at the next push.

To run the check again without a push, add the label
``retest-release-notes`` to the pull request. For example, do this after a
change of the base branch. Only a user with the triage permission or more
can add a label. The workflow removes the label after the check, so that you
can add it again later. The label starts the check only for a pull request
that the workflow checks at a push.

The Jenkins ``make check`` job runs the ctest ``run-tox-release-notes``.
The test runs ``ReleaseNotes/generate-release-doc.py check`` and
``pytest ReleaseNotes/`` with the files of the pull request. These are the
unit tests of the script and of the Sphinx extension. The build registers
the test only when ``WITH_TESTS`` is ``ON`` and the Python of the build is
3.10 or later. The test gets the modules of
``ReleaseNotes/requirements.txt`` from PyPI.

If your pull request changes ``ReleaseNotes/generate-release-doc.py``, its
tests, ``ReleaseNotes/requirements.txt`` or
``doc/_ext/ceph_release_notes.py``, run the test before you push. Use one of
these commands. Run the first command in a build directory, and the second
command at the top of the repository:

.. code-block:: bash

   ctest -R release-notes --output-on-failure
   tox -c ReleaseNotes/tox/tox.ini

You can also run the unit tests directly:

.. code-block:: bash

   pip install -r ReleaseNotes/requirements.txt
   python -m pytest ReleaseNotes/

The workflow checks the note files with the script of the base branch, not
with the script of your pull request. If a note needs a change of the script, put
the note in a later pull request. Open it after the change of the script
merges.

A release branch without ``ReleaseNotes/generate-release-doc.py`` still
uses ``PendingReleaseNotes``. For a pull request to that branch, the
workflow does not run the ``check`` command, and it does not refuse
``PendingReleaseNotes``. If your pull request adds the script to that
branch, run ``tox -c ReleaseNotes/tox/tox.ini`` before you push. Jenkins
``make check`` runs the same test only if the branch then has
``ReleaseNotes/CMakeLists.txt`` and builds with Python 3.10 or later. On a
branch with the note files, the workflow fails if a pull request adds the
file ``PendingReleaseNotes`` again.

The build of the ``ceph-news(7)`` man page also fails for a note file that
is not valid.

The ``check`` command validates the YAML structure and the Markdown of each
note file. It also compiles all of the note files into one document, and
makes sure that the document shows the text of each note. Without a path,
the command also checks ``ReleaseNotes/release/`` and
``ReleaseNotes/changelog/``. Thus ``make check`` checks the same files as
the workflow.

Two pull requests that are each valid can conflict after both merge. For
example, one pull request removes a key from the section list, and the
other adds a note file with that key. Then ``check`` fails in each later
pull request that changes a release note file, and names the note file. If
``check`` reports a note file that your pull request did not change, do not
change that file in your pull request. Correct the note file in a separate
pull request, or tell its author.

An open pull request that changes ``PendingReleaseNotes`` gets a merge
conflict, because that file no longer exists. Move the note to a new note
file in ``ReleaseNotes/next/``.

Backports
---------

A backport cherry-picks the commits of the change. The note file is part of
a commit, so the backport brings the note file to the release branch. Do not
add a different note file to the backport.

An older release branch can have no ``ReleaseNotes/`` directory. That branch
still uses the file ``PendingReleaseNotes``. For a backport to that branch:

#. Add the text of the note to ``PendingReleaseNotes`` of the branch.
#. Do not add the note file.

CI fails a pull request to a branch in the list of the workflow, if the
pull request adds a note file and the branch still uses
``PendingReleaseNotes``. See `Automatic Checks`_ for the list.

For the Release Manager
=======================

The release manager uses the script ``ReleaseNotes/generate-release-doc.py``.
The script compiles the notes that the developers wrote, and the prelude of
the release. Its ``changelog`` command makes the changelog, the list of the
merged pull requests of a release, from git and the GitHub API. The
changelog file is
``ReleaseNotes/changelog/vX.Y.Z.yaml``. The documentation and each format
of ``generate`` show the changelog as the last section. See `Make the
Changelog`_.

Compile the Notes
-----------------

The ``generate`` command compiles the note files in ``ReleaseNotes/next/``.
With a path, it compiles one note file or one directory, for example the
merged note file of a release, ``ReleaseNotes/release/vX.Y.Z.yaml``.
The command writes to the standard output. Use ``-o FILE`` to write a file.
You can also send the output to a pipe, for example to ``pastebinit``.

For a merged note file ``ReleaseNotes/release/vX.Y.Z.yaml``, the command
also reads the changelog file ``ReleaseNotes/changelog/vX.Y.Z.yaml``, if it
exists. The section "Changelog" is then the last section of the document,
after all of the notes. Use ``--changelog FILE`` to give a different
changelog file, and ``--no-changelog`` to leave out the changelog.

Use the format for the purpose:

``-f text``
   Plain text for the e-mail announcement on the mailing list. The text
   keeps the single backquotes of each code span, for example
   ```ceph fs ls```. Each link shows its text and a number, for example
   ``the docs [1]``. The section ``Links`` at the end gives the URL of each
   number. A link whose text is its URL or its e-mail address shows only
   the text. The section ``Changelog`` comes after ``Links``. Its links
   show only their text, for example ``pr#75125``, with no number.

``-f html``
   An HTML fragment, for example for a web page.

``-f md``
   Markdown, for example for the blog post on ceph.io. Each note keeps its
   text as the author wrote it.

``-f rst``
   reStructuredText. This is the default format. The documentation does not
   need this format: the directive ``ceph-release-notes`` compiles the notes
   when Sphinx builds the documentation. See `Show the Notes in the
   Documentation`_.

For example:

.. code-block:: bash

   ReleaseNotes/generate-release-doc.py generate -f text
   ReleaseNotes/generate-release-doc.py generate -f html -o notes.html
   ReleaseNotes/generate-release-doc.py generate -f rst | pastebinit

Write the Prelude
-----------------

The prelude is the text at the start of the notes of a release. Each
format shows the prelude first, before "Highlights", with no heading.

The ``release`` command starts the prelude with a standard sentence. The
sentence comes from the version and from the release name on the second
line of ``src/ceph_release``:

- ``vX.2.0``: "This is the first stable release of Ceph Umbrella."
- ``vX.2.Z``, with ``Z`` of 1 or more: "This is the <ordinal> backport
  release in the Umbrella series. We recommend that all users update to
  this release." The ordinal is a word from "first" to "tenth", then a
  number, for example "11th", "12th", "21st" or "22nd".
- A development release ``vX.0.Z`` or a release candidate ``vX.1.Z``: the
  command writes no merged note file, thus no sentence. See `Record the
  Notes of a Release`_.

``Umbrella`` is the release name with its first letter in upper case. The
type of the release comes from the version, not from the third line of
``src/ceph_release``. Thus a type ``dev`` at the tag does not change the
sentence. If ``src/ceph_release`` is missing, if its first line is not the
major version ``X``, or if its second line is not a name in lowercase
letters, the command writes a warning and adds no sentence.

The prelude needs no work: without a prelude file, it is only the standard
sentence. The release manager can write more text in the file
``ReleaseNotes/next/prelude.yaml``. This text follows the standard sentence
as a new paragraph. Use it for one short paragraph that the reader must see
first, for example:

- the main topics of a first stable release;
- a step that each user must do before the upgrade;
- a problem of the last release that this release fixes.

Do not repeat a note in the prelude. Give "Highlights" and the sections
the details. Add the file before the release job starts:

#. Write the file ``ReleaseNotes/next/prelude.yaml``. The file has the key
   ``prelude`` below ``release-notes``. Do not write the standard sentence
   in the file:

   .. code-block:: yaml

      release-notes:
        prelude: |
          This release adds the new ceph-news(7) man page. Before you upgrade
          from Tentacle, read "Upgrading" below: the monitors must be upgraded
          first.

#. Run ``ReleaseNotes/generate-release-doc.py check``.
#. Open a pull request against the release branch with only this file.
#. The release branch is frozen. Thus the Ceph Release Manager (CRM) merges
   the pull request before the release job starts.

For a security release, do not open a public pull request. Commit the
prelude file on the release branch in ``ceph-private``. See "Security
Release Process Deviation" in :doc:`release-process`.

Write the text in Markdown, as `Write the Text of a Note`_ tells.

A hotfix release does not use the standard sentence. Give
``standard-sentence: false`` in ``prelude.yaml``, and write the full
prelude. Replace ``Umbrella`` with the name of the release series:

.. code-block:: yaml

   release-notes:
     prelude: |
       This is a hotfix release in the Umbrella series. It fixes <problem>.
       We recommend that all users update to this release.
     standard-sentence: false

The value of ``standard-sentence`` is ``true`` or ``false``. The default is
``true``. Only ``prelude.yaml`` can have the key. The merged note file does
not keep it.

The ``release`` command copies the prelude to the merged note file, and
deletes ``prelude.yaml`` with the note files. Thus each release needs a new
prelude file. ``generate`` of ``ReleaseNotes/next/`` does not show the
standard sentence: only the ``release`` command adds it. A release can have
a prelude and no note file, for example a hotfix release. A release
``vX.2.Z`` with no note file and no ``prelude.yaml`` has a prelude with only
the standard sentence.

Record the Notes of a Release
-----------------------------

The ``release`` command records the notes of one stable release
``vX.2.Z``. It does these steps:

#. It validates the note files and the prelude file in
   ``ReleaseNotes/next/``.
#. It writes ``ReleaseNotes/release/vX.Y.Z.yaml``. This file is the merged
   note file: the version, the prelude with the standard sentence, the
   title and the priority of each section, and all of the notes of the
   release in their source format.
#. It deletes the note files and the prelude file in ``ReleaseNotes/next/``.

The command writes no other file. Git keeps no compiled document of the
notes. Each format comes from the merged note file. The merged note file
does not need the section list.

The command asks no question and does not start ``git``. If there is no
note file, no prelude file and no standard sentence, the command writes
nothing and its exit status is 0. If there is no note file and no prelude
file, but the merged note file exists, the command also writes nothing and
its exit status is 0. Thus, a pipeline can run the step again after a
complete run of the command. After an incomplete run, see below.

If the merged note file exists and there are note files, the command stops
and changes nothing.

If the write fails, or if you interrupt the command, the command removes
the file that it wrote and keeps the note files. Correct the cause and run
the command again. If the command cannot delete a note file, the merged
note file is complete, and the message names the note files that remain.
Delete these note files. Do not run the command again.

If the pipeline job is aborted or killed while the command runs, the
merged note file can exist while some note files remain. Then the command
refuses to run again, because the merged note file exists. Restore
``ReleaseNotes/`` with ``git checkout -- ReleaseNotes && git clean -fd
ReleaseNotes``, or use a new checkout. Then run the command again.

Run the command in the step that makes the release tag commit, so that the
tag commit holds the result. The Jenkins pipeline that makes the tag commit
is the place for this step:

.. code-block:: bash

   ReleaseNotes/generate-release-doc.py release vX.Y.Z
   git add -A ReleaseNotes/

The job can run the step for each release that it tags, with no condition.
For a development release ``vX.0.Z`` or a release candidate ``vX.1.Z``, the
``release`` command validates the note files, but it writes no file and
deletes no note file. The notes stay in ``ReleaseNotes/next/``. Thus the
tag shows them as a preview of the stable release, and ``ceph-news(7)``
shows them as "Unreleased Changes". The first stable release ``vX.2.0``
gets all of the notes.

Add the Notes of a Release to main
----------------------------------

The tag commit of a stable release has the merged note file
``ReleaseNotes/release/vX.Y.Z.yaml``, but ``main`` does not have it. The
release pages in ``doc/releases/`` are on ``main``. Copy the merged note
file to ``main``, and add the changelog of the release in the same pull
request.

The ``import`` and ``changelog`` commands need the tag ``vX.Y.Z``. During
the build of a release, the tag is only in the private ``ceph-releases``
repository. The "push ceph release tag" stage of the release pipeline
pushes it to ``ceph/ceph``. Do these steps after that stage. Before that
stage, fetch the tag from ``ceph-releases`` instead of ``ceph/ceph``.

#. Fetch ``main`` and the tags:

   .. code-block:: bash

      git fetch <remote> main --tags

   ``<remote>`` is the remote of ``ceph/ceph``. In a clone of a fork,
   ``origin`` is the fork, not ``ceph/ceph``. The ``changelog`` command
   needs the tag ``vX.Y.Z`` and the tag of the previous release.
#. Make a branch from ``main``:

   .. code-block:: bash

      git switch -c wip-release-notes-vX.Y.Z <remote>/main

#. Copy the merged note file from the tag:

   .. code-block:: bash

      ReleaseNotes/generate-release-doc.py import vX.Y.Z

   The command reads ``ReleaseNotes/release/vX.Y.Z.yaml`` from the tag with
   ``git``, checks it, and writes it to ``ReleaseNotes/release/``. If the tag
   also has the changelog file ``ReleaseNotes/changelog/vX.Y.Z.yaml``, the
   command copies it to ``ReleaseNotes/changelog/`` in the same way. It does
   not change ``ReleaseNotes/next/``. If a file exists with the same
   content, the command does nothing. Do not change ``ReleaseNotes/next/``
   of ``main`` in this branch.

   If the command cannot write the changelog file, the merged note file
   stays, and the command fails. Correct the cause, for example a full
   disk, and run the command again. The second run writes only the
   changelog file. Then add both files to git.
#. If the command says that the tag has no changelog file, make the
   changelog file from git and the GitHub API. Give a GitHub token with
   read access:

   .. code-block:: bash

      export GITHUB_TOKEN=<token>
      ReleaseNotes/generate-release-doc.py changelog vX.Y.Z

   See `Make the Changelog`_.
#. Add the directive ``.. ceph-release-notes:: vX.Y.Z`` to the release page
   ``doc/releases/<name>.rst``. See `Show the Notes in the Documentation`_.
#. Commit the three files:

   .. code-block:: bash

      git add ReleaseNotes/release/vX.Y.Z.yaml ReleaseNotes/changelog/vX.Y.Z.yaml doc/releases/<name>.rst
      git commit

#. Open a pull request to ``main``.

Make the Changelog
------------------

The changelog is the list of the pull requests of a release. The
``changelog`` command makes the changelog file
``ReleaseNotes/changelog/vX.Y.Z.yaml`` from the merges in git. For a merge
without the metadata trailers of ``ptl-tool``, it reads the pull request
from the GitHub API. Run the command in a clone that has the tag
``vX.Y.Z`` and the tag of the previous release, for example in the branch
of `Add the Notes of a Release to main`_. The clone must have the full
history. The command refuses a shallow clone, because a shallow clone does
not have all of the merges. Run ``git fetch --unshallow`` to get the full
history.

The command reads the merges of ``PREVIOUS..vX.Y.Z``. Without ``--since``,
``PREVIOUS`` is one of these tags:

- For a first stable release ``vX.2.0``: the tag ``v(X-1).2.0``, the first
  stable release of the previous major version. For ``v21.2.0``, this is
  ``v20.2.0``. Thus the changelog has each change since the previous first
  stable release, as the changelogs in ``doc/releases/`` do. The tag must
  exist, but it need not be an ancestor of ``vX.2.0``. If it does not
  exist, the command stops with an error.
- For each other version: the tag ``vA.B.C`` with the highest version below
  ``vX.Y.Z`` that is an ancestor of ``vX.Y.Z``. For ``v21.2.3``, this is
  usually ``v21.2.2``. If the clone does not have that tag, the command
  uses an earlier tag, and the changelog has too many entries.

The output of the command and the first line of the file give the range.
Make sure that the range is correct. Use ``--since REV`` to give the start
of the range, for example a tag or a commit:

.. code-block:: bash

   ReleaseNotes/generate-release-doc.py changelog v21.2.3 --since v21.2.2

Each merge on the first-parent line of ``vX.Y.Z`` whose subject starts
with ``Merge pull request #N`` or ``Merge PR #N`` gives one entry. The
merge button of GitHub writes the first form, and
``src/script/ptl-tool.py`` writes the second form. The command writes each
other commit on that line to the standard error, for example the version
commit. It also skips a second merge of the same pull request. The entries
are in the order of the merges, the oldest merge first.

The command gets the data of each entry from one of these sources, in this
order:

#. The trailers of the merge. ``ptl-tool`` adds the trailers ``PR-Title``,
   ``PR-URL``, ``PR-Author``, ``Fixes`` and ``Fixes-Backport`` to each
   merge. The command uses the trailers only if the merge has both
   ``PR-Title`` and a ``PR-URL`` that ends in ``/pull/N``, with the number
   ``N`` of the subject of the merge. Such a merge needs no request to
   GitHub. The title comes from ``PR-Title``, the issues from ``Fixes`` and
   ``Fixes-Backport``, and the authors from ``PR-Author``. The command uses
   ``.mailmap`` for the names of the authors. Older merges of ``ptl-tool``
   do not have the trailers.
#. The GitHub API, for each other merge. The title is the title of the
   pull request. The issues are the tracker numbers in the ``Fixes:`` lines
   of the commits and of the merge, and in the ``Fixes:``, ``parent
   tracker:`` and ``backport tracker:`` lines of the description of the
   pull request. The authors are the authors of the commits of the pull
   request, the oldest commit first, with ``.mailmap`` for their names.
#. Git only, with the option ``--git-only``. The command then uses no
   network. The title of a GitHub merge is the first line of its body. The
   title of a ``ptl-tool`` merge without trailers is the subject of the
   oldest commit of the pull request. This title is wrong for some pull
   requests with more than one commit. The issues and the authors come from
   git as for the GitHub API, without the description.

The title loses the prefix ``<release name>:``, for example ``umbrella:``.
The release name is the second line of ``src/ceph_release`` at the tag
``vX.Y.Z``. If the title is not valid, for example if it is empty, the
command uses the subject of the merge.

The requests to the GitHub API need the network. A token is not
necessary, but GitHub permits only 60 requests an hour without a token. A
release often has more pull requests than that. Give a GitHub token in
the environment variable ``GITHUB_TOKEN`` or ``GITHUB_ACCESS_TOKEN``, or
with the option ``--token``. Use the environment variable: other users of
the host can see the arguments of a command. The token needs only read
access to public repositories. A classic token with no scopes is
sufficient. The command never shows the token.

.. code-block:: bash

   export GITHUB_TOKEN=<token>
   ReleaseNotes/generate-release-doc.py changelog v21.2.1

Without a token, the command writes a warning. The command sends up to 4
requests at the same time. It tries a request again 3 times after a
server error or a network error. If GitHub asks the command to wait (the
secondary rate limit), the command waits and tries again, at most 5 times
for each request. Each wait is at most 2 minutes. It stops with an error and writes no file
if the token is not valid, if the rate limit of GitHub is exhausted, if a
pull request is not found, or if the retries fail. The message of the rate
limit gives the time when the limit resets. The output and the second line
of the file give the count of the entries of each source.

If the changelog file exists, the command stops and changes nothing.

Git and the GitHub API do not have all of the data of a release. Thus the
command cannot do these things:

- It cannot find the original issue of a backport issue that is not in a
  ``parent tracker:`` line. The entry has the issues of the ``Fixes:``
  lines.
- It cannot add a component prefix, for example ``mds:``, from the labels
  of the pull request. The title keeps the prefix that its author wrote.

A changelog file has one line for each pull request. ``title`` is plain
text, not Markdown: each format escapes it. ``issues`` and ``authors`` are
optional. For example:

.. code-block:: yaml

   changelog:
     version: v21.2.1
     entries:
     - {"title": "debian: fix ceph-common upgrades from radosgw 21.x", "pr": 75125, "issues": [83564], "authors": ["Kefu Chai"]}

The changelog is the last section of the notes, "Changelog", after all of
the other sections. It is never in "Highlights". In the ``text`` format,
its links have no numbers.

If you must correct a merged note file or a changelog file by hand, run
``check`` on it:

.. code-block:: bash

   ReleaseNotes/generate-release-doc.py check ReleaseNotes/release/vX.Y.Z.yaml
   ReleaseNotes/generate-release-doc.py check ReleaseNotes/changelog/vX.Y.Z.yaml

Write the Announcement
----------------------

After the ``release`` command, the note files in ``ReleaseNotes/next/`` are
gone. Make the announcement from the merged note file and the changelog
file, in the branch of `Add the Notes of a Release to main`_. The output
gives the same notes as the note files gave. The output starts with the
prelude, if the release has one. Do not write the prelude again in the
announcement.

#. Write the text and the Markdown documents:

   .. code-block:: bash

      ReleaseNotes/generate-release-doc.py generate ReleaseNotes/release/vX.Y.Z.yaml -f text -o notes.txt
      ReleaseNotes/generate-release-doc.py generate ReleaseNotes/release/vX.Y.Z.yaml -f md -o notes.md

   The documents show the changelog as the last section. Use ``notes.txt``
   for the e-mail announcement and ``notes.md`` for the blog post. Do not
   commit the two files.

Show the Notes in the Documentation
-----------------------------------

The Sphinx extension ``doc/_ext/ceph_release_notes.py`` adds the directive
``ceph-release-notes``. The directive shows the notes of one release from
its merged note file, and the changelog of the release from
``ReleaseNotes/changelog/vX.Y.Z.yaml``, if that file exists. Its argument
is the version. Put the directive in the release page, below the title of
the release, as the last element of that section. For example:

.. code-block:: rst

   v22.2.0 Vampire
   ===============

   .. ceph-release-notes:: v22.2.0

The prelude of the release comes first in the section that holds the
directive. Do not write the prelude again in the release page. The section
"Highlights", each component section and the section "Changelog" become
subsections of the section that holds the directive, here "v22.2.0
Vampire". Do not write a section "Changelog" in the release page. Text that
follows the directive in the same section goes after these subsections. On
a page with no section title above the directive, the notes become
top-level sections.

The flag ``:no-changelog:`` leaves out the changelog:

.. code-block:: rst

   .. ceph-release-notes:: v22.2.0
      :no-changelog:

The documentation build fails if the merged note file is missing or not
valid, if the changelog file is not valid, or if the version is not valid.
The error gives the line of the directive. A new changelog file shows in
the next build, also in a build that is not complete.

The argument ``next`` shows the notes of the next release before its tag
exists, for example in the page of the release in development on ``main``.
The directive compiles the note files in ``ReleaseNotes/next/`` in the
layout of a release, and fails the build if a note file is not valid:

.. code-block:: rst

   .. ceph-release-notes:: next

The ceph-news Man Page
----------------------

The man page ``ceph-news(7)`` shows the release notes to the users of a
package. The page shows these parts:

#. "Unreleased Changes": the note files in ``ReleaseNotes/next/``. A package
   built from the tag commit of a stable release has no such note file, and
   thus no such part. A package of a development release or of a release
   candidate shows its notes in this part, as a preview of the stable
   release.
#. The notes of each merged note file in ``ReleaseNotes/release/``, the
   newest release first.

The prelude of a release comes directly below the title of its part. The
page shows no changelog.

The source of the page is ``doc/man/7/ceph-news.rst``. It uses the
directive ``ceph-release-news`` of the same Sphinx extension. Each build of
the man pages thus needs the Python module ``markdown-it-py``. The package
build dependencies of ``ceph.spec.in`` and ``debian/control`` include it.

Start a Release Branch
----------------------

A new release branch starts from ``main``. Then both branches have the same
note files. These notes belong to the release of the new branch.

#. Create the release branch.
#. In the same step, delete the note files on ``main``:

   .. code-block:: bash

      git rm --ignore-unmatch 'ReleaseNotes/next/*.yaml' 'ReleaseNotes/next/*.yml'

   The command keeps the file ``ReleaseNotes/next/.gitignore``. It also
   deletes ``prelude.yaml``, if it exists.
#. Commit the change on ``main``.

If you do not delete the note files, the next major release repeats them.

Do not use this command after more changes merge to ``main``. The command
also deletes the notes of those changes, and these notes belong to the next
release. For a late deletion, delete only the note files of the branch
point. Run the command from the top of the tree. Replace ``<remote>`` with
the remote of ``ceph/ceph``, and ``<release>`` with the name of the release
branch. First fetch the two branches with ``git fetch <remote> main
<release>``:

.. code-block:: bash

   git ls-tree -r --name-only $(git merge-base <remote>/main <remote>/<release>) -- ReleaseNotes/next/ \
     | grep -E '\.ya?ml$' | xargs -r git rm --ignore-unmatch

Notes of Backported Changes
---------------------------

A note of a change on ``main`` that a backport also brings to a release
branch is in ``ReleaseNotes/next/`` of both branches. A release of the
earlier major version publishes the note first. The first release of the
next major version then shows the note again. This repetition is accepted:
do not remove the note from ``ReleaseNotes/next/``.

Command Reference
=================

The script ``ReleaseNotes/generate-release-doc.py`` has five commands. The
``check`` command has two forms: with directories and with paths.
Without a path, each command uses the files and the directories in
``ReleaseNotes/`` next to the script. Thus, you can run the script from
each directory. Use ``-h`` to show the options of a command.

``check [--source-dir DIR] [--release-dir DIR] [--changelog-dir DIR] [--sections FILE]``
   Check the section list and the three directories. The source directory
   holds only note files and the prelude file. The release directory holds
   only the merged note files ``vX.Y.Z.yaml``. The changelog directory
   holds only the changelog files ``vX.Y.Z.yaml``. The version in each of
   these files must agree with its name. Each other entry is an error. A
   release directory or a changelog directory that does not exist is not an
   error. The command checks each note file alone, and then the document
   compiled from all of the note files of the source directory.

``check [--sections FILE] PATH ...``
   Check the section list and each path. A path is a note file, the prelude
   file ``prelude.yaml``, a merged note file of a release, a changelog file,
   or a directory of note files. Give a note file to check only that file.
   A directory of note files must not hold a merged note file or a
   changelog file. Do not use a path with the directory options.

``generate [-o FILE] [-f FORMAT] [--changelog FILE | --no-changelog] [--sections FILE] [SOURCE]``
   Check the note files and write the compiled document. The source is a
   directory of note files, one note file, or one merged note file. The
   default source is ``ReleaseNotes/next/``. The document starts with the
   prelude of a directory or of a merged note file. The changelog comes
   after the notes. The format is ``rst`` (the default), ``md``, ``html`` or
   ``text``. See `Compile the Notes`_.

``release [--source-dir DIR] [--release-dir DIR] [--ceph-release FILE] [--sections FILE] VERSION``
   For a stable release ``vX.2.Z``, write the merged note file
   ``VERSION.yaml`` in the release directory, then delete the note files
   and the prelude file. Start the prelude with the standard sentence. The
   release name comes from the second line of the ``--ceph-release`` file.
   For a development release ``vX.0.Z`` or a release candidate ``vX.1.Z``,
   only check the note files: write no file and delete no note file. See
   `Write the Prelude`_ and `Record the Notes of a Release`_.

``import [--repository DIR] [--release-dir DIR] [--changelog-dir DIR] VERSION``
   Copy ``ReleaseNotes/release/VERSION.yaml`` from the git tag ``VERSION``
   to the release directory. If the tag has
   ``ReleaseNotes/changelog/VERSION.yaml``, also copy it to the changelog
   directory. ``--repository`` gives the git repository with the tag. See
   `Add the Notes of a Release to main`_.

``changelog [--since REV] [--repository DIR] [--changelog-dir DIR] [--token TOKEN] [--git-only] VERSION``
   Write the changelog file ``VERSION.yaml`` in the changelog directory from
   the merges of pull requests in ``REV..VERSION`` in git, the oldest merge
   first. The tag ``VERSION`` must exist. ``--repository`` gives the git
   repository with the tags. For a merge without the trailers of
   ``ptl-tool``, the command reads the pull request from the GitHub API
   with the token of ``--token``, ``GITHUB_TOKEN`` or
   ``GITHUB_ACCESS_TOKEN``. ``--git-only`` uses no network. The file must
   not exist. See `Make the Changelog`_.

The options have these defaults:

``--sections FILE``
   ``ReleaseNotes/sections.yaml``.

``--source-dir DIR``
   ``ReleaseNotes/next/``.

``--release-dir DIR``
   ``ReleaseNotes/release/``.

``--changelog-dir DIR``
   ``ReleaseNotes/changelog/``.

``--repository DIR``
   The repository that holds the script.

``--since REV``
   For ``vX.2.0``, the tag ``v(X-1).2.0``. For each other version, the tag
   ``vA.B.C`` with the highest version below ``VERSION`` that is an
   ancestor of ``VERSION``.

``--ceph-release FILE``
   ``src/ceph_release`` of the repository that holds the script.

``-o FILE``
   The standard output.

A version has the form ``vX.Y.Z``, for example ``v21.2.0``.

The exit status is 0 when the command succeeds. The exit status is 1 when a
check fails, when the command fails, or when a Python module is missing.
The exit status is 2 when the command line is not correct, for example
when a version does not have the form ``vX.Y.Z``.
