# Release notes

This directory holds the release notes of Ceph.

- `next/`: the note files of the next release. Each change adds one new
  note file. The release manager can add `prelude.yaml`, the text at the
  start of the notes of the release.
- `release/`: the merged note file of each stable release, `<version>.yaml`.
  A development release or a release candidate has no merged note file:
  its notes stay in `next/`.
- `changelog/`: the changelog of a release, `<version>.yaml`: the list of its pull requests.
- `sections.yaml`: the section list. It gives each section key, its title
  and its priority.
- `generate-release-doc.py`: the script that checks the note files and
  compiles them into one document.
- `requirements.txt`: the Python modules that the checks and the tests of this directory need.
- `tox/` and `CMakeLists.txt`: the test `run-tox-release-notes` of
  `make check`. It runs `generate-release-doc.py check` and the tests of
  this directory.

## Add a note file

Add one new file to `next/` for each change (pull request) that users or
operators see. Do not add a note to the file of a different change. A
change with more than one note puts all of its notes in its one file,
also notes of more than one section.

Start the file name with the section key, then give the subject, in
lowercase letters with `-`. End the name in `.yaml`, for example
`cephfs-mds-damaged-messages.yaml`. In a section, the notes are in the
sort order of the file names, but a note with `elevate: true` comes first.
Copy this example:

```yaml
release-notes:
  section:
    cephfs:
      notes:
        - |
          The MDS now logs expanded error messages when it enters a damaged
          state. See [issue 71270](https://tracker.ceph.com/issues/71270).
```

Check the note files before you push the change:

```bash
pip install -r ReleaseNotes/requirements.txt
ReleaseNotes/generate-release-doc.py check
```

In CI, the required check "Check release notes" runs for each pull request.
It checks the note files only if the pull request changes a file in this
directory, `PendingReleaseNotes` or `doc/_ext/ceph_release_notes.py`.

## More information

The page [Release Notes](https://docs.ceph.com/en/latest/dev/release-notes/)
gives the format of a note file, the rules for the text, the section list,
the commands and the procedures of the release manager. The source of the
page is [`doc/dev/release-notes.rst`](../doc/dev/release-notes.rst).
