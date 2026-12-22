#
# Copyright 2026 IBM, Inc.
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This file was generated with the assistance of an AI language model.
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.

"""Show the release notes of Ceph in the documentation.

The extension compiles the release notes with the functions of
ReleaseNotes/generate-release-doc.py. It adds these directives:

``.. ceph-release-notes:: vX.Y.Z``
    Show the notes of one release: the merged note file
    ``<notes dir>/release/vX.Y.Z.yaml``. If the changelog file
    ``<notes dir>/changelog/vX.Y.Z.yaml`` exists, the section "Changelog"
    comes after the notes. The flag ``:no-changelog:`` leaves it out.

``.. ceph-release-notes:: next``
    Show the notes of the next release, before its tag exists: the note
    files in ``<notes dir>/next``, in the layout of a release. Without a
    note file, the directive shows one short paragraph. The next release
    has no changelog, and the flag ``:no-changelog:`` has no effect.

``.. ceph-release-news::``
    Show the notes of the next release (the note files in
    ``<notes dir>/next``) and the notes of all releases, the newest
    release first. It shows no changelog.

The blocks of the prelude of a release, if it has one, come first in the
section that holds the directive. The component sections of the notes
become subsections of that section. In ``ceph-release-news``, the prelude
of a release comes below the title of its part. A problem of
``ceph-release-notes`` is an error at the line of the directive, so a
build with ``-W`` fails. A problem of ``ceph-release-news`` stops the
build with an ExtensionError, because the man page build has no ``-W``:
a man page without the notes must not be made.

The configuration value ``ceph_release_notes_dir`` gives the notes
directory. A relative path starts at the directory of conf.py. The
default is the directory ReleaseNotes of the repository.
The script always comes from the directory ReleaseNotes of the repository.
"""

import importlib
import importlib.util
import os
from pathlib import Path

from docutils.parsers.rst import directives
from docutils.statemachine import StringList
from docutils import nodes
from sphinx.errors import ExtensionError
from sphinx.util.docutils import SphinxDirective
from sphinx.util.nodes import nested_parse_with_titles

EXTENSION_VERSION = '1.0'
SECTIONS_NAME = 'sections.yaml'
CHANGELOG_DIR_NAME = 'changelog'
# The argument of ceph-release-notes for the notes of the next release.
NEXT_ARGUMENT = 'next'
DEFAULT_NOTES_DIR = Path(__file__).resolve().parents[2] / 'ReleaseNotes'
SCRIPT_PATH = DEFAULT_NOTES_DIR / 'generate-release-doc.py'

# The Python modules that the script needs: (import name, package name).
REQUIRED_MODULES = (
    ('yaml', 'PyYAML'),
    ('docutils', 'docutils'),
    ('markdown_it', 'markdown-it-py'),
)

# The script, loaded by setup().
script = None


def load_script(path):
    """Load the script as a module. The file name has hyphens."""
    spec = importlib.util.spec_from_file_location('ceph_generate_release_doc', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ReleaseNotesDirective(SphinxDirective):
    """The common part of the directives."""

    has_content = False
    optional_arguments = 0
    option_spec = {}

    def error(self, message):
        return [self.state.document.reporter.error(message, line=self.lineno)]

    def notes_dir(self):
        self.env.note_dependency(str(SCRIPT_PATH))
        return Path(self.config.ceph_release_notes_dir)

    def parse(self, text, source):
        """Parse the rst text. Its sections become subsections of the current
        section. The blocks before its first section, the prelude, stay in
        the current section.
        """
        content = StringList(text.splitlines(), source=source)
        node = nodes.section()
        node.document = self.state.document
        nested_parse_with_titles(self.state, content, node)
        return node.children

    def compile_error(self, what, errors):
        lines = '\n'.join(errors.messages) or 'unknown error'
        return self.error(f'{self.name}: cannot compile {what}:\n{lines}')

    def note_directories(self, directory, *parents):
        """Read the document again in each build, and make the section list
        and each file of the directories "parents" dependencies.
        """
        # A new note file or release file does not change a known
        # dependency. Thus read the document again in each build.
        self.env.note_reread()
        self.env.note_dependency(str(directory / SECTIONS_NAME))
        for parent in parents:
            try:
                for entry in sorted(parent.iterdir()):
                    if entry.is_file():
                        self.env.note_dependency(str(entry))
            except OSError:
                # The function of the script reports the problem.
                pass


class CephReleaseNotes(ReleaseNotesDirective):
    """``.. ceph-release-notes:: vX.Y.Z`` shows the notes of one release.
    ``.. ceph-release-notes:: next`` shows the notes of the next release.
    """

    required_arguments = 1
    option_spec = {'no-changelog': directives.flag}

    def run(self):
        directory = self.notes_dir()
        version = self.arguments[0]
        if version == NEXT_ARGUMENT:
            return self.run_next(directory)
        if not script.VERSION_RE.fullmatch(version):
            return self.error(f'{self.name}: invalid version {version!r}:'
                              ' use the format vX.Y.Z, for example v20.2.0,'
                              f' or {NEXT_ARGUMENT!r}')
        path = directory / 'release' / f'{version}.yaml'
        self.env.note_dependency(str(path))
        errors = script.Errors(quiet=True)
        changelog = None
        if 'no-changelog' not in self.options:
            changelog_path = directory / CHANGELOG_DIR_NAME / f'{version}.yaml'
            # Sphinx reads the document again in each build while the
            # dependency is missing. Thus a new changelog file shows.
            self.env.note_dependency(str(changelog_path))
            if os.path.lexists(changelog_path):
                changelog = script.read_changelog(changelog_path, errors, version)
                if changelog is None:
                    return self.compile_error(f'the changelog of {version}', errors)
        text = script.compile_release(path, errors, version, changelog)
        if text is None:
            return self.compile_error(f'the release notes of {version}', errors)
        return self.parse(text, str(path))

    def run_next(self, directory):
        next_dir = directory / 'next'
        self.note_directories(directory, next_dir)
        errors = script.Errors(quiet=True)
        text = script.compile_next(errors, next_dir, directory / SECTIONS_NAME)
        if text is None:
            return self.compile_error('the notes of the next release', errors)
        return self.parse(text, str(next_dir))


class CephReleaseNews(ReleaseNotesDirective):
    """``.. ceph-release-news::`` shows the notes of all releases."""

    required_arguments = 0

    def run(self):
        directory = self.notes_dir()
        next_dir = directory / 'next'
        release_dir = directory / 'release'
        sections_path = directory / SECTIONS_NAME
        self.note_directories(directory, next_dir, release_dir)
        errors = script.Errors(quiet=True)
        text = script.compile_news(errors, next_dir, release_dir, sections_path)
        if text is None:
            # The package build makes the man page ceph-news(7) without -W.
            # An error node would give a man page without the notes and
            # exit status 0. Thus stop the build.
            source, line = self.state_machine.get_source_and_line(self.lineno)
            lines = '\n'.join(errors.messages) or 'unknown error'
            raise ExtensionError(f'{source}:{line}: {self.name}: cannot compile the'
                                 f' release notes:\n{lines}')
        return self.parse(text, str(release_dir))


def resolve_notes_dir(app, config):
    """Make the notes directory absolute. A relative path starts at the
    directory of conf.py.
    """
    path = Path(app.confdir, config.ceph_release_notes_dir).resolve()
    config.ceph_release_notes_dir = str(path)


def setup(app):
    missing = []
    for module, package in REQUIRED_MODULES:
        try:
            importlib.import_module(module)
        except ImportError:
            missing.append(package)
    if missing:
        raise ExtensionError(
            'ceph_release_notes: missing Python modules: ' + ', '.join(missing) + '.'
            ' The release notes need PyYAML, docutils and markdown-it-py.'
            ' Install the modules of admin/doc-requirements.txt, for example:'
            ' pip install -r admin/doc-requirements.txt')
    global script
    if script is None:
        try:
            script = load_script(SCRIPT_PATH)
        except (OSError, ImportError, SyntaxError) as e:
            raise ExtensionError(
                f'ceph_release_notes: cannot load the script {SCRIPT_PATH}: {e}') from e
    app.add_config_value('ceph_release_notes_dir', str(DEFAULT_NOTES_DIR), 'env')
    app.connect('config-inited', resolve_notes_dir)
    app.add_directive('ceph-release-notes', CephReleaseNotes)
    app.add_directive('ceph-release-news', CephReleaseNews)
    return {
        'version': EXTENSION_VERSION,
        'parallel_read_safe': True,
        'parallel_write_safe': True,
    }
