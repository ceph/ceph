#
# Copyright 2026 IBM, Inc.
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This file was generated with the assistance of an AI language model.
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.

"""Tests for the Sphinx extension doc/_ext/ceph_release_notes.py.

Each test writes a notes directory and a small Sphinx project in a
temporary directory, and builds the project in this process. The tests
never use the real directories "next", "release" and "changelog".

Install the modules, then run the tests from the top of the repository:

    pip install -r ReleaseNotes/requirements.txt
    python -m pytest ReleaseNotes/test_ceph_release_notes_ext.py
"""

import importlib.util
import os
import sys
import xml.etree.ElementTree as ElementTree
from pathlib import Path

import pytest

yaml = pytest.importorskip('yaml')
pytest.importorskip('docutils')
pytest.importorskip('markdown_it')
pytest.importorskip('sphinx')

from sphinx.cmd.build import build_main  # noqa: E402
from sphinx.errors import ExtensionError  # noqa: E402

REPOSITORY = Path(__file__).resolve().parent.parent
EXTENSION_DIR = REPOSITORY / 'doc' / '_ext'
EXTENSION_PATH = EXTENSION_DIR / 'ceph_release_notes.py'
SCRIPT_PATH = Path(__file__).resolve().parent / 'generate-release-doc.py'

SECTIONS = {'cephfs': 'CephFS Title', 'rbd': 'RBD Title'}
LINK_URL = 'https://example.com/docs/'

CONF = '''\
import sys
sys.path.insert(0, {extension_dir!r})
extensions = ['ceph_release_notes']
ceph_release_notes_dir = {notes_dir!r}
project = 'Test'
man_pages = [('index', 'test', 'Test', [], 7)]
man_show_urls = True
'''


def write_yaml(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=1000),
                    encoding='utf-8')
    return path


def write_release(notes_dir, version, sections, file_version=None):
    """Write the merged note file of a release. Each value of "sections" is a
    mapping with 'name' and 'notes'.
    """
    data = {'release-notes': {'version': file_version or version, 'section': sections}}
    return write_yaml(notes_dir / 'release' / f'{version}.yaml', data)


def release_sections():
    return {
        'cephfs': {'name': 'CephFS Title', 'notes': [
            'The CephFS note.\n',
            {'highlight': True, 'text': 'The important CephFS note.\n'},
        ]},
        'rbd': {'name': 'RBD Title', 'notes': [
            f'The RBD note. Read [the documentation]({LINK_URL}).\n',
        ]},
    }


@pytest.fixture
def notes_dir(tmp_path):
    """Return an empty notes directory with its section list."""
    directory = tmp_path / 'notes'
    write_yaml(directory / 'sections.yaml', {'sections': SECTIONS})
    (directory / 'next').mkdir()
    (directory / 'release').mkdir()
    return directory


class Project:
    """A small Sphinx project with one page, index.rst."""

    def __init__(self, root, notes_dir):
        self.root = root
        self.source = root / 'source'
        self.source.mkdir(parents=True)
        (self.source / 'conf.py').write_text(CONF.format(
            extension_dir=str(EXTENSION_DIR), notes_dir=str(notes_dir)), encoding='utf-8')
        self.warnings = root / 'warnings.txt'

    def build(self, body, builder='xml', fail_on_warning=True, options=(), fresh=True):
        """Write index.rst with the body and build it. Return the exit status.

        Each item of "options" is a "-D" option, for example "name=value".
        With fresh=False, Sphinx keeps the environment of the last build.
        """
        index = self.source / 'index.rst'
        if not index.exists() or index.read_text(encoding='utf-8') != body:
            index.write_text(body, encoding='utf-8')
        out = self.root / f'out-{builder}'
        argv = ['-b', builder, '-q', '-N', '-w', str(self.warnings),
                '-d', str(self.root / 'doctrees'), str(self.source), str(out)]
        if fresh:
            argv[:0] = ['-E']
        for option in options:
            argv[:0] = ['-D', option]
        if fail_on_warning:
            # Without --keep-going, Sphinx before version 8.1 stops at the
            # first warning and does not write it to the warning file.
            # Sphinx 8.1 and later always keep going and accept the option.
            argv[:0] = ['-W', '--keep-going']
        status = build_main(argv)
        self.out = out
        return status

    def warning_text(self):
        return self.warnings.read_text(encoding='utf-8') if self.warnings.exists() else ''

    def output(self, name):
        return (self.out / name).read_text(encoding='utf-8')

    def tree(self):
        return ElementTree.fromstring(self.output('index.xml'))


@pytest.fixture
def project(tmp_path, notes_dir):
    return Project(tmp_path / 'project', notes_dir)


def page(directive, title='Release v1.2.3'):
    """Return index.rst with the directive in the section "title"."""
    return (f'Test\n====\n\n{title}\n{"-" * len(title)}\n\n'
            f'Text before the notes.\n\n{directive}\n')


# The line of the directive in page().
DIRECTIVE_LINE = 9


def section_tree(element):
    """Return the section titles of the XML element as nested tuples (title, children)."""
    result = []
    for child in element:
        if child.tag == 'section':
            result.append((child.find('title').text, section_tree(child)))
    return result


def section_text(element, title):
    """Return the text of the first section with the title."""
    for section in element.iter('section'):
        if section.find('title').text == title:
            return ' '.join(''.join(section.itertext()).split())
    raise KeyError(title)


def test_release_notes_nest_below_enclosing_section(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    assert project.build(page('.. ceph-release-notes:: v1.2.3')) == 0, project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [
        ('Test', [('Release v1.2.3', [
            ('Highlights', []), ('CephFS Title', []), ('RBD Title', [])])])]
    assert 'The CephFS note.' in section_text(tree, 'CephFS Title')
    assert 'The important CephFS note.' not in section_text(tree, 'CephFS Title')
    assert 'The RBD note.' in section_text(tree, 'RBD Title')
    # The text before the directive stays in the enclosing section.
    assert 'Text before the notes.' in section_text(tree, 'Release v1.2.3')


def test_relative_notes_dir(tmp_path, notes_dir):
    # A relative notes directory starts at the directory of conf.py.
    project = Project(tmp_path / 'project', Path('..', '..', notes_dir.name))
    write_release(notes_dir, 'v1.2.3', release_sections())
    assert project.build(page('.. ceph-release-notes:: v1.2.3')) == 0, project.warning_text()
    assert 'The RBD note.' in section_text(project.tree(), 'RBD Title')


def test_release_notes_highlights(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    assert project.build(page('.. ceph-release-notes:: v1.2.3')) == 0, project.warning_text()
    highlights = section_text(project.tree(), 'Highlights')
    assert 'CephFS Title: The important CephFS note.' in highlights
    assert 'The CephFS note.' not in highlights


def test_release_notes_html(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    status = project.build(page('.. ceph-release-notes:: v1.2.3'), builder='html')
    assert status == 0, project.warning_text()
    html = project.output('index.html')
    for text in ('The CephFS note.', 'The important CephFS note.', 'The RBD note.',
                 'CephFS Title', 'RBD Title', 'Highlights', f'href="{LINK_URL}"'):
        assert text in html


def assert_build_fails(project, body, *texts):
    """Build with -W and check that the build fails with an error at the
    directive line, and that the warnings have each text.
    """
    assert project.build(body) != 0
    warnings = project.warning_text()
    assert f'index.rst:{DIRECTIVE_LINE}:' in warnings, warnings
    for text in texts:
        assert text in warnings, warnings


def test_missing_release_file_fails(project, notes_dir):
    path = notes_dir / 'release' / 'v1.2.3.yaml'
    assert_build_fails(project, page('.. ceph-release-notes:: v1.2.3'), str(path))


def test_missing_release_file_gives_error_node(project, notes_dir):
    # Without -W the build succeeds. With keep_warnings, Sphinx keeps the
    # error node of the directive in the page.
    status = project.build(page('.. ceph-release-notes:: v1.2.3'), fail_on_warning=False,
                           options=['keep_warnings=1'])
    assert status == 0
    messages = [element for element in project.tree().iter('system_message')]
    assert len(messages) == 1
    assert messages[0].get('type') == 'ERROR'
    assert messages[0].get('line') == str(DIRECTIVE_LINE)


@pytest.mark.parametrize('content', [
    'release-notes: [',
    'release-notes:\n  section:\n    cephfs:\n      name: CephFS\n      notes: [a]\n',
    'release-notes:\n  version: v1.2.3\n  section:\n    cephfs:\n      name: CephFS\n'
    '      notes: ["<https://example.com>"]\n',
], ids=['yaml', 'no-version', 'markdown'])
def test_invalid_release_file_fails(project, notes_dir, content):
    path = notes_dir / 'release' / 'v1.2.3.yaml'
    path.write_text(content, encoding='utf-8')
    assert_build_fails(project, page('.. ceph-release-notes:: v1.2.3'), str(path))


def test_release_file_with_other_version_fails(project, notes_dir):
    path = write_release(notes_dir, 'v1.2.3', release_sections(), file_version='v1.2.4')
    assert_build_fails(project, page('.. ceph-release-notes:: v1.2.3'), str(path), 'v1.2.4')


@pytest.mark.parametrize('version', ['1.2.3', 'v1.2', 'v1.2.3.4', 'v1.2.x', '../v1.2.3',
                                     'Next', 'next/'])
def test_invalid_version_argument_fails(project, notes_dir, version):
    write_release(notes_dir, 'v1.2.3', release_sections())
    assert_build_fails(project, page(f'.. ceph-release-notes:: {version}'),
                       'invalid version', repr(version))


def test_missing_version_argument_fails(project, notes_dir):
    assert project.build(page('.. ceph-release-notes::')) != 0
    assert f'index.rst:{DIRECTIVE_LINE}:' in project.warning_text()


def write_next_notes(notes_dir):
    write_yaml(notes_dir / 'next' / 'a.yaml', {'release-notes': {'section': {
        'rbd': {'notes': ['The next RBD note.\n']}}}})
    write_yaml(notes_dir / 'next' / 'b.yaml', {'release-notes': {'section': {
        'cephfs': {'notes': [
            'The next CephFS note.\n',
            {'highlight': True, 'text': 'The important next CephFS note.\n'},
        ]}}}})


def test_next_release_notes(project, notes_dir):
    write_next_notes(notes_dir)
    # The notes of a release do not go into the notes of the next release.
    write_release(notes_dir, 'v1.2.3', release_sections())
    assert project.build(page('.. ceph-release-notes:: next', title='Next Release')) == 0, \
        project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [
        ('Test', [('Next Release', [
            ('Highlights', []), ('CephFS Title', []), ('RBD Title', [])])])]
    highlights = section_text(tree, 'Highlights')
    assert 'CephFS Title: The important next CephFS note.' in highlights
    assert 'The next CephFS note.' not in highlights
    assert 'The next CephFS note.' in section_text(tree, 'CephFS Title')
    assert 'The next RBD note.' in section_text(tree, 'RBD Title')
    assert 'The RBD note.' not in section_text(tree, 'Next Release')


def test_next_release_notes_new_file_without_fresh_build(project, notes_dir):
    # A new note file is not a known dependency. The directive makes Sphinx
    # read the page again in each build.
    body = page('.. ceph-release-notes:: next', title='Next Release')
    write_yaml(notes_dir / 'next' / 'a.yaml', {'release-notes': {'section': {
        'rbd': {'notes': ['The next RBD note.\n']}}}})
    assert project.build(body) == 0, project.warning_text()
    write_yaml(notes_dir / 'next' / 'b.yaml', {'release-notes': {'section': {
        'cephfs': {'notes': ['The next CephFS note.\n']}}}})
    assert project.build(body, fresh=False) == 0, project.warning_text()
    assert 'The next CephFS note.' in section_text(project.tree(), 'CephFS Title')


def test_next_release_notes_without_files(project, notes_dir):
    (notes_dir / 'next' / '.gitignore').write_text('', encoding='utf-8')
    status = project.build(page('.. ceph-release-notes:: next', title='Next Release'))
    assert status == 0, project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [('Test', [('Next Release', [])])]
    assert 'No release notes exist yet for the next release.' in \
        section_text(tree, 'Next Release')


def test_next_release_notes_with_invalid_note_file_fails(project, notes_dir):
    write_next_notes(notes_dir)
    path = write_yaml(notes_dir / 'next' / 'c.yaml', {'release-notes': {'section': {
        'unknown': {'notes': ['A note.\n']}}}})
    assert_build_fails(project, page('.. ceph-release-notes:: next'), str(path), 'unknown')


def test_next_release_notes_with_merged_file_fails(project, notes_dir):
    path = write_release(notes_dir, 'v1.2.3', release_sections())
    path = path.rename(notes_dir / 'next' / path.name)
    assert_build_fails(project, page('.. ceph-release-notes:: next'), str(path))


def test_next_release_notes_without_directory_fails(project, notes_dir):
    (notes_dir / 'next').rmdir()
    assert_build_fails(project, page('.. ceph-release-notes:: next'),
                       str(notes_dir / 'next'))


def test_news(project, notes_dir):
    write_yaml(notes_dir / 'next' / 'a.yaml', {'release-notes': {'section': {
        'rbd': {'notes': ['The next RBD note.\n']}}}})
    write_release(notes_dir, 'v1.2.3', release_sections())
    write_release(notes_dir, 'v1.10.0', {
        'cephfs': {'name': 'CephFS Title', 'notes': ['The v1.10.0 note.\n']}})
    assert project.build(page('.. ceph-release-news::', title='News')) == 0, \
        project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [('Test', [('News', [
        ('Unreleased Changes', [('RBD Title', [])]),
        ('Changes in v1.10.0', [('CephFS Title', [])]),
        ('Changes in v1.2.3', [('Highlights', []), ('CephFS Title', []), ('RBD Title', [])]),
    ])])]
    assert 'The next RBD note.' in section_text(tree, 'Unreleased Changes')
    assert 'The v1.10.0 note.' in section_text(tree, 'Changes in v1.10.0')


def test_news_without_files(project):
    assert project.build(page('.. ceph-release-news::', title='News')) == 0, \
        project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [('Test', [('News', [])])]
    assert 'No release notes exist yet.' in section_text(tree, 'News')


def assert_news_build_stops(project, capsys, builder, *texts):
    """Build the news page without -W, and check that the build stops with
    an error that has the directive line and each text.
    """
    capsys.readouterr()
    status = project.build(page('.. ceph-release-news::', title='News'), builder=builder,
                           fail_on_warning=False)
    assert status != 0
    err = capsys.readouterr().err
    assert f'index.rst:{DIRECTIVE_LINE}: ceph-release-news: cannot compile' in err, err
    for text in texts:
        assert text in err, err


# The package build makes the man page without -W. An error of the news
# must stop each build, so that no man page without the notes is made.
NEWS_BUILDERS = ['man', 'html', 'xml']


@pytest.mark.parametrize('builder', NEWS_BUILDERS)
def test_news_with_invalid_entry_stops_build(project, notes_dir, capsys, builder):
    path = notes_dir / 'release' / 'notes.txt'
    path.write_text('x\n', encoding='utf-8')
    assert_news_build_stops(project, capsys, builder, str(path))


@pytest.mark.parametrize('builder', NEWS_BUILDERS)
def test_news_with_invalid_note_file_stops_build(project, notes_dir, capsys, builder):
    path = write_yaml(notes_dir / 'next' / 'a.yaml', {'release-notes': {'section': {
        'unknown': {'notes': ['A note.\n']}}}})
    assert_news_build_stops(project, capsys, builder, str(path))


@pytest.mark.parametrize('builder', NEWS_BUILDERS)
def test_news_with_wrong_release_version_stops_build(project, notes_dir, capsys, builder):
    # A copy of the file of an earlier release with a new name.
    write_release(notes_dir, 'v1.2.3', release_sections())
    path = write_release(notes_dir, 'v1.2.4', release_sections(), file_version='v1.2.3')
    assert_news_build_stops(project, capsys, builder, str(path), "'v1.2.3'", "'v1.2.4'")
    if builder == 'man':
        assert not (project.out / 'test.7').exists()


def test_news_directive_takes_no_argument(project):
    assert project.build(page('.. ceph-release-news:: v1.2.3', title='News')) != 0
    assert f'index.rst:{DIRECTIVE_LINE}:' in project.warning_text()


def test_news_man_page_shows_url(project, notes_dir):
    # The project sets man_show_urls = True. Old versions of Sphinx show the
    # URL of a link only with this value. The man page writer of docutils
    # 0.22 shows the URL also without it.
    write_release(notes_dir, 'v1.2.3', release_sections())
    status = project.build(page('.. ceph-release-news::', title='News'), builder='man')
    assert status == 0, project.warning_text()
    # The man page writer puts the break point "\\:" in a URL.
    man = project.output('test.7').replace('\\:', '')
    assert 'Changes in v1.2.3' in man
    assert 'The RBD note.' in man
    assert LINK_URL in man


# A prelude with a link, a list and a code block. The directives parse the
# blocks at column 0, before the first section.
PRELUDE = ('The first paragraph of the prelude. Read'
           f' [the prelude docs]({LINK_URL}prelude/).\n\n'
           '- The first item.\n- The second item.\n\n'
           '```\nceph versions\n```\n')

# The children of the section that holds the directive in page(): the
# title, the text before the directive, the blocks of PRELUDE, and the
# component sections.
PRELUDE_CHILDREN = ['title', 'paragraph', 'paragraph', 'bullet_list', 'literal_block',
                    'section', 'section', 'section']


def child_tags(element, title):
    """Return the tags of the children of the first section with the title."""
    for section in element.iter('section'):
        if section.find('title').text == title:
            return [child.tag for child in section]
    raise KeyError(title)


def check_prelude(tree, title):
    """Check the blocks of PRELUDE in the section with the title."""
    for section in tree.iter('section'):
        if section.find('title').text == title:
            break
    paragraph = section.findall('paragraph')[-1]
    assert ' '.join(''.join(paragraph.itertext()).split()) == \
        'The first paragraph of the prelude. Read the prelude docs.'
    assert paragraph.find('reference').get('refuri') == f'{LINK_URL}prelude/'
    items = [' '.join(''.join(item.itertext()).split())
             for item in section.find('bullet_list')]
    assert items == ['The first item.', 'The second item.']
    assert section.find('literal_block').text == 'ceph versions'


def test_release_notes_with_prelude(project, notes_dir):
    path = write_release(notes_dir, 'v1.2.3', release_sections())
    data = yaml.safe_load(path.read_text(encoding='utf-8'))
    data['release-notes'] = {'version': 'v1.2.3', 'prelude': PRELUDE,
                             'section': data['release-notes']['section']}
    write_yaml(path, data)
    assert project.build(page('.. ceph-release-notes:: v1.2.3')) == 0, project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [
        ('Test', [('Release v1.2.3', [
            ('Highlights', []), ('CephFS Title', []), ('RBD Title', [])])])]
    assert child_tags(tree, 'Release v1.2.3') == PRELUDE_CHILDREN
    check_prelude(tree, 'Release v1.2.3')


def test_next_release_notes_with_prelude(project, notes_dir):
    write_yaml(notes_dir / 'next' / 'prelude.yaml', {'release-notes': {'prelude': PRELUDE}})
    body = page('.. ceph-release-notes:: next', title='Next Release')
    assert project.build(body) == 0, project.warning_text()
    tree = project.tree()
    # A prelude alone shows without the sentence for no notes.
    assert child_tags(tree, 'Next Release') == PRELUDE_CHILDREN[:5]
    assert 'No release notes exist yet' not in section_text(tree, 'Next Release')
    check_prelude(tree, 'Next Release')
    write_next_notes(notes_dir)
    assert project.build(body) == 0, project.warning_text()
    tree = project.tree()
    assert child_tags(tree, 'Next Release') == PRELUDE_CHILDREN
    check_prelude(tree, 'Next Release')


def test_news_with_prelude(project, notes_dir):
    write_yaml(notes_dir / 'next' / 'prelude.yaml', {'release-notes': {'prelude': PRELUDE}})
    write_yaml(notes_dir / 'next' / 'a.yaml', {'release-notes': {'section': {
        'rbd': {'notes': ['The next RBD note.\n']}}}})
    write_yaml(notes_dir / 'release' / 'v1.2.3.yaml', {'release-notes': {
        'version': 'v1.2.3', 'prelude': 'The prelude of v1.2.3.\n',
        'section': release_sections()}})
    write_yaml(notes_dir / 'release' / 'v1.2.4.yaml', {'release-notes': {
        'version': 'v1.2.4', 'prelude': 'A hotfix release.\n'}})
    assert project.build(page('.. ceph-release-news::', title='News')) == 0, \
        project.warning_text()
    tree = project.tree()
    assert section_tree(tree) == [('Test', [('News', [
        ('Unreleased Changes', [('RBD Title', [])]),
        ('Changes in v1.2.4', []),
        ('Changes in v1.2.3', [('Highlights', []), ('CephFS Title', []), ('RBD Title', [])]),
    ])])]
    # The prelude of a part comes directly below the title of the part.
    assert child_tags(tree, 'Unreleased Changes') == [
        'title', 'paragraph', 'bullet_list', 'literal_block', 'section']
    check_prelude(tree, 'Unreleased Changes')
    assert child_tags(tree, 'Changes in v1.2.4') == ['title', 'paragraph']
    assert section_text(tree, 'Changes in v1.2.4') == 'Changes in v1.2.4 A hotfix release.'
    assert child_tags(tree, 'Changes in v1.2.3') == [
        'title', 'paragraph', 'section', 'section', 'section']
    assert section_text(tree, 'Changes in v1.2.3').startswith(
        'Changes in v1.2.3 The prelude of v1.2.3. Highlights')
    # The man page has the prelude of each part between the part title and
    # the first section of the part.
    status = project.build(page('.. ceph-release-news::', title='News'), builder='man')
    assert status == 0, project.warning_text()
    man = project.output('test.7')
    positions = [man.index(text) for text in (
        'Unreleased Changes', 'The first paragraph of the prelude.', 'The second item.',
        'ceph versions', 'RBD Title', 'Changes in v1.2.4', 'A hotfix release.',
        'Changes in v1.2.3', 'The prelude of v1.2.3.', 'Highlights')]
    assert positions == sorted(positions)


# The changelog of v1.2.3. An entry title is plain text: the directive
# escapes it.
CHANGELOG_ENTRIES = [
    {'title': 'cephfs: fix the `ticket_` *renewal*', 'pr': 72127,
     'authors': ['Dan van der Ster', 'Matthew Heler']},
    {'title': 'rbd: fix an upgrade', 'pr': 75125, 'issues': [83564], 'authors': ['Kefu Chai']},
]
CHANGELOG_ITEMS = [
    'cephfs: fix the `ticket_` *renewal* (pr#72127, Dan van der Ster, Matthew Heler)',
    'rbd: fix an upgrade (issue#83564, pr#75125, Kefu Chai)',
]
CHANGELOG_URLS = ['https://github.com/ceph/ceph/pull/72127',
                  'https://tracker.ceph.com/issues/83564',
                  'https://github.com/ceph/ceph/pull/75125']


def write_changelog(notes_dir, version, entries=CHANGELOG_ENTRIES):
    return write_yaml(notes_dir / 'changelog' / f'{version}.yaml',
                      {'changelog': {'version': version, 'entries': entries}})


def changelog_items(tree):
    """Return the text of each item and the URLs of the section "Changelog"."""
    for section in tree.iter('section'):
        if section.find('title').text == 'Changelog':
            items = [' '.join(''.join(item.itertext()).split())
                     for item in section.find('bullet_list')]
            urls = [ref.get('refuri') for ref in section.iter('reference')]
            return items, urls
    return None


def test_release_notes_with_changelog(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    write_changelog(notes_dir, 'v1.2.3')
    assert project.build(page('.. ceph-release-notes:: v1.2.3')) == 0, project.warning_text()
    tree = project.tree()
    # The section "Changelog" comes after the sections of the notes.
    assert section_tree(tree) == [
        ('Test', [('Release v1.2.3', [
            ('Highlights', []), ('CephFS Title', []), ('RBD Title', []), ('Changelog', [])])])]
    assert changelog_items(tree) == (CHANGELOG_ITEMS, CHANGELOG_URLS)
    status = project.build(page('.. ceph-release-notes:: v1.2.3'), builder='html')
    assert status == 0, project.warning_text()
    html = project.output('index.html')
    for url in CHANGELOG_URLS:
        assert f'href="{url}"' in html


def test_release_notes_without_changelog(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    write_changelog(notes_dir, 'v1.2.4')
    assert project.build(page('.. ceph-release-notes:: v1.2.3')) == 0, project.warning_text()
    assert changelog_items(project.tree()) is None


def test_release_notes_no_changelog_flag(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    write_changelog(notes_dir, 'v1.2.3')
    body = page('.. ceph-release-notes:: v1.2.3\n   :no-changelog:')
    assert project.build(body) == 0, project.warning_text()
    tree = project.tree()
    assert changelog_items(tree) is None
    assert section_tree(tree) == [
        ('Test', [('Release v1.2.3', [
            ('Highlights', []), ('CephFS Title', []), ('RBD Title', [])])])]


@pytest.mark.parametrize('content', [
    'changelog: [',
    'changelog:\n  version: v1.2.4\n  entries:\n  - {title: x, pr: 1}\n',
    'changelog:\n  version: v1.2.3\n  entries:\n  - {title: x, pr: 0}\n',
], ids=['yaml', 'version', 'pr'])
def test_release_notes_changelog_not_valid_fails(project, notes_dir, content):
    write_release(notes_dir, 'v1.2.3', release_sections())
    path = notes_dir / 'changelog' / 'v1.2.3.yaml'
    path.parent.mkdir()
    path.write_text(content, encoding='utf-8')
    assert_build_fails(project, page('.. ceph-release-notes:: v1.2.3'), str(path),
                       'cannot compile the changelog of v1.2.3')
    # The flag leaves out the file.
    body = page('.. ceph-release-notes:: v1.2.3\n   :no-changelog:')
    assert project.build(body) == 0, project.warning_text()


def test_release_notes_changelog_without_fresh_build(project, notes_dir):
    # A missing changelog file is a dependency: Sphinx reads the page again
    # in each build, so a new changelog file shows. A changed file is a
    # dependency too.
    write_release(notes_dir, 'v1.2.3', release_sections())
    body = page('.. ceph-release-notes:: v1.2.3')
    assert project.build(body) == 0, project.warning_text()
    assert changelog_items(project.tree()) is None
    path = write_changelog(notes_dir, 'v1.2.3')
    assert project.build(body, fresh=False) == 0, project.warning_text()
    assert changelog_items(project.tree()) == (CHANGELOG_ITEMS, CHANGELOG_URLS)
    write_changelog(notes_dir, 'v1.2.3', CHANGELOG_ENTRIES[1:])
    # The modification time must be newer than the time of the last build.
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10 ** 9))
    assert project.build(body, fresh=False) == 0, project.warning_text()
    assert changelog_items(project.tree()) == (CHANGELOG_ITEMS[1:], CHANGELOG_URLS[1:])


def test_two_releases_with_changelogs_on_one_page(project, notes_dir):
    # Two changelogs on one page can have the same issue. The links are
    # anonymous, so they make no duplicate target name.
    write_release(notes_dir, 'v1.2.3', release_sections())
    write_release(notes_dir, 'v1.2.4', release_sections())
    write_changelog(notes_dir, 'v1.2.3')
    write_changelog(notes_dir, 'v1.2.4', [
        {'title': 'rbd: fix the upgrade again', 'pr': 75200, 'issues': [83564]}])
    body = (page('.. ceph-release-notes:: v1.2.4', title='Release v1.2.4')
            + '\nRelease v1.2.3\n--------------\n\n.. ceph-release-notes:: v1.2.3\n'
            + '\nOld Changelog\n-------------\n\n'
            '* old (`issue#83564 <http://tracker.ceph.com/issues/83564>`_, Author)\n')
    assert project.build(body) == 0, project.warning_text()
    assert project.warning_text() == ''


def test_next_release_notes_no_changelog_flag(project, notes_dir):
    write_next_notes(notes_dir)
    write_changelog(notes_dir, 'v1.2.3')
    for flag in ('', '\n   :no-changelog:'):
        body = page(f'.. ceph-release-notes:: next{flag}', title='Next Release')
        assert project.build(body) == 0, project.warning_text()
        assert changelog_items(project.tree()) is None


def test_news_shows_no_changelog(project, notes_dir):
    write_release(notes_dir, 'v1.2.3', release_sections())
    status = project.build(page('.. ceph-release-news::', title='News'), builder='man')
    assert status == 0, project.warning_text()
    before = project.output('test.7')
    write_changelog(notes_dir, 'v1.2.3')
    (notes_dir / 'changelog' / 'v1.2.4.yaml').write_text('changelog: [', encoding='utf-8')
    status = project.build(page('.. ceph-release-news::', title='News'), builder='man')
    assert status == 0, project.warning_text()
    assert project.output('test.7') == before
    assert 'pr#72127' not in before
    assert project.build(page('.. ceph-release-news::', title='News')) == 0, \
        project.warning_text()
    assert changelog_items(project.tree()) is None


def load_extension():
    """Load a separate copy of the extension module."""
    spec = importlib.util.spec_from_file_location('ceph_release_notes_copy', EXTENSION_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_missing_module_fails_setup(monkeypatch):
    extension = load_extension()
    # A value of None in sys.modules makes the import fail.
    monkeypatch.setitem(sys.modules, 'markdown_it', None)
    with pytest.raises(ExtensionError) as info:
        extension.setup(None)
    message = str(info.value)
    assert 'markdown-it-py' in message
    assert 'admin/doc-requirements.txt' in message


def test_default_notes_dir():
    extension = load_extension()
    assert extension.DEFAULT_NOTES_DIR == SCRIPT_PATH.parent
    assert extension.SCRIPT_PATH == SCRIPT_PATH
