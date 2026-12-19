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
   example ``cephfs`` or ``rgw``. Use a key of the section list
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
file. The section "Highlights" has its notes in the sort order of the
section keys, then in the same order. The sort compares the characters of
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

Add a Section
-------------

The section list ``ReleaseNotes/sections.yaml`` gives each section key and
its title, for example ``cephfs: CephFS``. The ``check`` command refuses a
section key that is not in the list. Thus a typing error in a key cannot
make a new section.

To add a section:

#. Add one line ``key: Title`` to ``ReleaseNotes/sections.yaml``, in the
   sort order of the keys. Obey these rules:

   - Use lowercase letters, digits, ``_`` and ``-`` in the key. Do not use
     the key ``highlights``.
   - Write the title as plain text on one line. Do not use the titles
     ``Highlights`` and ``Links``.
   - Give each section a different title.

#. Run ``ReleaseNotes/generate-release-doc.py check``. The command also
   checks the section list.
#. Put the change in the pull request of the first note of the section.
#. Make sure that the change also goes to each release branch that needs the
   section. A backport of a note with the new key must also add the line to
   the section list of the release branch. Otherwise ``check`` fails on that
   branch.

To change a title, change it in ``ReleaseNotes/sections.yaml``. The merged
note files of earlier releases keep their titles.

Automatic Checks
----------------

The workflow ``.github/workflows/release-notes-compiler.yml`` on ``main``
runs the ``check`` command. It runs for each pull request to a branch in
the list of the workflow that changes ``ReleaseNotes/``,
``PendingReleaseNotes`` or ``doc/_ext/ceph_release_notes.py``. The list is
``branches`` of the ``pull_request_target`` trigger in the workflow file.
It has ``main`` and the release branches. A release branch does not need
its own copy of the workflow. A pull request to an older branch that is
not in the list gets no check.

The workflow uses the script and ``ReleaseNotes/requirements.txt`` of the
base branch. It checks the section list and the note files of the merge of
the pull request into its base branch. The workflow does not run a file of
the pull request. GitHub makes the merge commit only for a pull request
without a merge conflict. If the pull request has a merge conflict, the
check fails. Rebase the pull request, and the check runs at the next push.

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
makes sure that the document shows the text of each note.

Two pull requests that are each valid can conflict after both merge. For
example, one pull request removes a key from the section list, and the
other adds a note file with that key. Then ``check`` fails in each later
pull request, and names the note file. If ``check`` reports a
note file that your pull request did not change, do not change that file in
your pull request. Correct the note file in a separate pull request, or
tell its author.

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

The release manager uses two scripts:

- ``ReleaseNotes/generate-release-doc.py`` compiles the notes that the
  developers wrote. These notes go into "Notable Changes".
- ``src/script/ceph-release-notes`` makes the changelog, the list of the
  merged pull requests, from ``git log`` and GitHub. Use this script as
  before.

Compile the Notes
-----------------

The ``generate`` command compiles the note files in ``ReleaseNotes/next/``.
With a path, it compiles one note file or one directory, for example the
merged note file of a release, ``ReleaseNotes/release/vX.Y.Z.yaml``.
The command writes to the standard output. Use ``-o FILE`` to write a file.
You can also send the output to a pipe, for example to ``pastebinit``.

Use the format for the purpose:

``-f text``
   Plain text for the e-mail announcement on the mailing list. The text
   keeps the single backquotes of each code span, for example
   ```ceph fs ls```. Each link shows its text and a number, for example
   ``the docs [1]``. The section ``Links`` at the end gives the URL of each
   number. A link whose text is its URL or its e-mail address shows only
   the text.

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

Record the Notes of a Release
-----------------------------

The ``release`` command records the notes of one release. It does these
steps:

#. It validates the note files in ``ReleaseNotes/next/``.
#. It writes ``ReleaseNotes/release/vX.Y.Z.yaml``. This file is the merged
   note file: the version, the title of each section and all of the notes
   of the release in their source format.
#. It deletes the note files in ``ReleaseNotes/next/``.

The command writes no other file. Git keeps no compiled document of the
notes. Each format comes from the merged note file. The merged note file
does not need the section list.

The command asks no question and does not start ``git``. If there is no
note file, the command writes nothing and its exit status is 0. Thus, a
pipeline can run the step again after a complete run of the command. After
an incomplete run, see below.

If the merged note file exists, the command stops and changes nothing.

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

Write the Announcement
----------------------

After the ``release`` command, the note files in ``ReleaseNotes/next/`` are
gone. Make the announcement from the merged note file. It gives the same
output as the note files gave.

#. Write the text and the Markdown documents:

   .. code-block:: bash

      ReleaseNotes/generate-release-doc.py generate ReleaseNotes/release/vX.Y.Z.yaml -f text -o notes.txt
      ReleaseNotes/generate-release-doc.py generate ReleaseNotes/release/vX.Y.Z.yaml -f md -o notes.md

   Use ``notes.txt`` for the e-mail announcement and ``notes.md`` for the
   blog post. Do not commit the two files.
#. Make the changelog with ``src/script/ceph-release-notes``, as before.
#. Add the notes to ``main``. See `Add the Notes of a Release to main`_.

If you must correct a merged note file by hand, run ``check`` on it:

.. code-block:: bash

   ReleaseNotes/generate-release-doc.py check ReleaseNotes/release/vX.Y.Z.yaml

Add the Notes of a Release to main
----------------------------------

The release tag commit has the merged note file
``ReleaseNotes/release/vX.Y.Z.yaml``, but ``main`` does not have it. The
release pages in ``doc/releases/`` are on ``main``. After the release tag
exists, copy the merged note file to ``main``:

#. Fetch ``main`` and the release tag:

   .. code-block:: bash

      git fetch <remote> main tag vX.Y.Z

   ``<remote>`` is the remote of ``ceph/ceph``. In a clone of a fork,
   ``origin`` is the fork, not ``ceph/ceph``.
#. Make a branch from ``main``:

   .. code-block:: bash

      git switch -c wip-release-notes-vX.Y.Z <remote>/main

#. Copy the merged note file from the tag:

   .. code-block:: bash

      ReleaseNotes/generate-release-doc.py import vX.Y.Z

   The command reads ``ReleaseNotes/release/vX.Y.Z.yaml`` from the tag with
   ``git``, checks it, and writes it to ``ReleaseNotes/release/``. It does
   not change ``ReleaseNotes/next/``. If the file exists with the same
   content, the command does nothing. Do not change ``ReleaseNotes/next/``
   of ``main`` in this branch.
#. Add the directive ``.. ceph-release-notes:: vX.Y.Z`` to the release page
   ``doc/releases/<name>.rst``. See `Show the Notes in the Documentation`_.
#. Commit the two files:

   .. code-block:: bash

      git add ReleaseNotes/release/vX.Y.Z.yaml doc/releases/<name>.rst
      git commit

#. Open a pull request to ``main``.

Show the Notes in the Documentation
-----------------------------------

The Sphinx extension ``doc/_ext/ceph_release_notes.py`` adds the directive
``ceph-release-notes``. The directive shows the notes of one release from
its merged note file. Its argument is the version. Put the directive in the
release page, below a section title, as the last element of that section.
For example:

.. code-block:: rst

   v22.2.0 Vampire
   ===============

   This is the first stable release of Vampire.

   Notable Changes
   ---------------

   .. ceph-release-notes:: v22.2.0

   Changelog
   ---------

The section "Highlights" and each component section become subsections of
the section that holds the directive, here "Notable Changes". Text that
follows the directive in the same section goes after these subsections. On
a page with no section title above the directive, the notes become
top-level sections.

The documentation build fails if the merged note file is missing or not
valid, or if the version is not valid. The error gives the line of the
directive.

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
   built from a release tag commit has no such note file, and thus no such
   part.
#. The notes of each merged note file in ``ReleaseNotes/release/``, the
   newest release first.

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

   The command keeps the file ``ReleaseNotes/next/.gitignore``.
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

The script ``ReleaseNotes/generate-release-doc.py`` has four commands.
Without a path, each command uses the files and the directories in
``ReleaseNotes/`` next to the script. Thus, you can run the script from
each directory. Use ``-h`` to show the options of a command.

``check [--sections FILE] [PATH ...]``
   Check the section list and the note files. Without a path, the command
   checks ``ReleaseNotes/next/``. A path is a note file, a merged note file
   of a release, or a directory of note files. Give a note file to check
   only that file. The command checks the section list, each note file
   alone, and then the document compiled from all of the note files.

``generate [-o FILE] [-f FORMAT] [--sections FILE] [SOURCE]``
   Check the note files and write the compiled document. The source is a
   directory of note files, one note file, or one merged note file. The
   default source is ``ReleaseNotes/next/``. The format is ``rst`` (the
   default), ``md``, ``html`` or ``text``. See `Compile the Notes`_.

``release [--source-dir DIR] [--release-dir DIR] [--sections FILE] VERSION``
   Write the merged note file ``VERSION.yaml`` in the release directory,
   then delete the note files. See `Record the Notes of a Release`_.

``import [--repository DIR] [--release-dir DIR] VERSION``
   Copy ``ReleaseNotes/release/VERSION.yaml`` from the git tag ``VERSION``
   to the release directory. ``--repository`` gives the git repository
   with the tag. See `Add the Notes of a Release to main`_.

The options have these defaults:

``--sections FILE``
   ``ReleaseNotes/sections.yaml``.

``--source-dir DIR``
   ``ReleaseNotes/next/``.

``--release-dir DIR``
   ``ReleaseNotes/release/``.

``--repository DIR``
   The repository that holds the script.

``-o FILE``
   The standard output.

A version has the form ``vX.Y.Z``, for example ``v21.2.0``.

The exit status is 0 when the command succeeds. The exit status is 1 when a
check fails, when the command fails, or when a Python module is missing.
The exit status is 2 when the command line is not correct, for example
when a version does not have the form ``vX.Y.Z``.
