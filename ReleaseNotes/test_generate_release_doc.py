#
# Copyright 2025 IBM, Inc.
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This file was generated with the assistance of an AI language model.
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.

"""Unit tests for generate-release-doc.py.

The tests come from the rules for the note file format and for the commands.
The tests call main() of the script, the functions compile_release(),
compile_next() and compile_news() and the class Errors, or run the script in
a subprocess.
Each test writes its note files and its section list in a temporary
directory, and never uses the real directories "next" and "release".

Install the modules, then run the tests from the top of the repository:

    pip install -r ReleaseNotes/requirements.txt
    python -m pytest ReleaseNotes/test_generate_release_doc.py
"""

import errno
import http.client
import importlib.util
import io
import json
import os
import re
import shutil
import string
import subprocess
import sys
import threading
import time
import urllib.error
from html.parser import HTMLParser
from pathlib import Path

import pytest

yaml = pytest.importorskip('yaml')
docutils_core = pytest.importorskip('docutils.core')
docutils_nodes = pytest.importorskip('docutils.nodes')
markdown_it = pytest.importorskip('markdown_it')

SCRIPT_PATH = Path(__file__).resolve().parent / 'generate-release-doc.py'
FORMATS = ('rst', 'html', 'text', 'md')


def load_script(path=SCRIPT_PATH, name='generate_release_doc'):
    """Load the script as a module. The file name has hyphens."""
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SCRIPT = load_script()


@pytest.fixture(autouse=True)
def no_ceph_release(tmp_path_factory, monkeypatch):
    """Make the default of "release --ceph-release" a file that does not
    exist. Thus "release" adds no standard sentence, and the result does not
    depend on src/ceph_release of the tree. A test of the sentence gives
    the option.
    """
    missing = tmp_path_factory.getbasetemp() / 'missing' / 'ceph_release'
    monkeypatch.setattr(SCRIPT, 'DEFAULT_CEPH_RELEASE_FILE', missing)
    return missing


def _no_network(*args, **kwargs):
    raise AssertionError('the test sent a request to the network')


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Make each request of the script to the GitHub API and each wait a
    failure, and remove the GitHub tokens of the environment. A test that
    expects requests installs a fake with the fixture "github".
    """
    monkeypatch.setattr(SCRIPT, '_urlopen', _no_network)
    monkeypatch.setattr(SCRIPT, '_sleep', _no_network)
    for name in ('GITHUB_TOKEN', 'GITHUB_ACCESS_TOKEN'):
        monkeypatch.delenv(name, raising=False)


# The section list of the tests. Each title is different from its key, so a
# test sees that the title comes from the list.
TEST_SECTIONS = {
    '123': 'Section 123',
    '9p_fs-x': '9P FS',
    'a': 'A',
    'bluestore': 'BlueStore',
    'cephfs': 'CephFS',
    'cephfs-mirror': 'CephFS Mirror',
    'cephfs_top': 'cephfs-top',
    'cephfs_top-tool': 'cephfs-top tool',
    'mds': 'MDS',
    'rgw': 'RGW',
}

# The commands that read the section list.
SECTIONS_COMMANDS = ('check', 'generate', 'release')


def write_sections(path, titles):
    """Write a section list with the mapping of section keys to titles."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump({'sections': titles}, sort_keys=False, allow_unicode=True,
                                   width=1000), encoding='utf-8')
    return path


@pytest.fixture
def sections_file(tmp_path_factory):
    """Write TEST_SECTIONS to a section list outside tmp_path. A test can
    write a different list to the same path.
    """
    return write_sections(tmp_path_factory.mktemp('sections') / 'sections.yaml', TEST_SECTIONS)


def make_runner(module, capsys, sections=None):
    """Return a function that runs main() and gives (status, stdout, stderr).

    With "sections", the function gives the option "--sections" to each
    command that reads the section list, if the arguments do not have it.
    """
    def _run(*argv):
        argv = [str(arg) for arg in argv]
        if (sections is not None and argv and argv[0] in SECTIONS_COMMANDS
                and '--sections' not in argv):
            argv[1:1] = ['--sections', str(sections)]
        status = module.main(argv)
        captured = capsys.readouterr()
        return status, captured.out, captured.err
    return _run


@pytest.fixture
def run(capsys, sections_file):
    """Return a function that runs main() of the script with the section list
    of the test.
    """
    return make_runner(SCRIPT, capsys, sections_file)


def symlink_or_skip(link, target):
    """Make a symbolic link, or skip the test when the system cannot."""
    try:
        os.symlink(target, link)
    except (OSError, NotImplementedError, AttributeError) as error:
        pytest.skip(f'cannot make a symbolic link: {error}')


def script_env(**extra):
    """Return an environment for a subprocess without locale settings."""
    removed = ('LANG', 'LANGUAGE', 'PYTHONIOENCODING', 'PYTHONUTF8', 'PYTHONCOERCECLOCALE')
    env = {key: value for key, value in os.environ.items()
           if key not in removed and not key.startswith('LC_')}
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    env.update(extra)
    return env


def write_note(directory, name, text):
    """Write a note file and return its path."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(text, encoding='utf-8')
    return path


def note(body):
    """Return a note file with one section 'mds' and the YAML value BODY of 'notes'."""
    return f'release-notes:\n  section:\n    mds:\n      notes: {body}\n'


def note_file(sections):
    """Return a note file with the sections. Each value is a mapping with
    'notes'. A note is a string or a mapping.
    """
    return yaml.safe_dump({'release-notes': {'section': sections}}, sort_keys=False,
                          allow_unicode=True, width=1000)


def md_note(text, key='mds'):
    """Return a note file with one section KEY and one note, or a list of notes."""
    return note_file({key: {'notes': text}})


def merged_file(sections, version='v1.0.0'):
    """Return a merged note file with the version and the sections. Each value
    is a mapping with 'name' and 'notes'.
    """
    return yaml.safe_dump({'release-notes': {'version': version, 'section': sections}},
                          sort_keys=False, allow_unicode=True, width=1000)


def words(text):
    """Return the text with each sequence of white space replaced by one space."""
    return ' '.join(text.split())


def titles(document):
    """Return the section titles of an rst or text document: each line that has
    a line of '-' below it.
    """
    lines = document.split('\n')
    return [line for line, below in zip(lines, lines[1:])
            if line and not line.startswith(' ') and below and set(below) == {'-'}]


class _HtmlElements(HTMLParser):
    """Collect each element of an HTML fragment with its attributes and its text."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.elements = []
        self.text = []

    def handle_starttag(self, tag, attrs):
        element = {'tag': tag, 'attrs': dict(attrs), 'text': [],
                   'parents': [e['tag'] for e in self.stack]}
        self.stack.append(element)
        self.elements.append(element)

    def handle_endtag(self, tag):
        while self.stack:
            if self.stack.pop()['tag'] == tag:
                break

    def handle_data(self, data):
        self.text.append(data)
        for element in self.stack:
            element['text'].append(data)


class Html:
    """A parsed HTML fragment."""

    def __init__(self, fragment):
        parser = _HtmlElements()
        parser.feed(fragment)
        parser.close()
        self.elements = parser.elements
        self.raw = {id(e): ''.join(e['text']) for e in self.elements}
        for element in self.elements:
            element['text'] = words(''.join(element['text']))
        self.text = words(''.join(parser.text))

    def tags(self, *names):
        return [e for e in self.elements if e['tag'] in names]

    def inline(self):
        """Return (kind, text) for each emphasis, strong emphasis and code span."""
        result = []
        for e in self.elements:
            classes = e['attrs'].get('class', '') or ''
            if e['tag'] == 'em':
                result.append(('em', e['text']))
            elif e['tag'] == 'strong':
                result.append(('strong', e['text']))
            elif (e['tag'] == 'code' and 'pre' not in e['parents']) or \
                    (e['tag'] == 'span' and 'literal' in classes.split()):
                result.append(('code', e['text']))
        return result

    def links(self):
        return [(e['attrs'].get('href'), e['text']) for e in self.tags('a')]

    def headings(self):
        return [e['text'] for e in self.tags('h1', 'h2', 'h3', 'h4', 'h5', 'h6')]

    def code_blocks(self):
        return [self.raw[id(e)] for e in self.tags('pre')]


def generate(run, source, fmt='rst', *options):
    """Run "generate", check that it succeeds, and return the document."""
    status, out, err = run('generate', source, '-f', fmt, *options)
    assert status == 0, err
    return out


def render_md(document):
    """Render a Markdown document with markdown-it-py as HTML."""
    return Html(markdown_it.MarkdownIt('commonmark').render(document))


# --------------------------------------------------------------------------
# Note file format
# --------------------------------------------------------------------------

SCHEMA_ERRORS = {
    'yaml-syntax': 'release-notes: [\n',
    'empty-file': '',
    'top-level-list': '- release-notes:\n    section:\n      mds:\n        notes: x\n',
    'top-level-scalar': 'release-notes\n',
    'second-top-level-key': note('x') + 'other: y\n',
    'release-notes-not-mapping': 'release-notes: text\n',
    'unknown-release-notes-key': note('x') + '  extra: y\n',
    'header-is-unknown': note('x') + '  header: ".. _t: https://ceph.io"\n',
    'footer-is-unknown': note('x') + '  footer: "Footer text."\n',
    'unknown-section-key': note('x') + '      owner: y\n',
    'no-section': 'release-notes:\n  other: x\n',
    'release-notes-empty-mapping': 'release-notes: {}\n',
    'release-notes-null': 'release-notes:\n',
    'empty-section-mapping': 'release-notes:\n  section: {}\n',
    'section-not-mapping': 'release-notes:\n  section: [mds]\n',
    'section-value-not-mapping': 'release-notes:\n  section:\n    mds: text\n',
    'section-key-uppercase': 'release-notes:\n  section:\n    MDS:\n      notes: x\n',
    'section-key-leading-dash': 'release-notes:\n  section:\n    "-mds":\n      notes: x\n',
    'section-key-leading-underscore':
        'release-notes:\n  section:\n    "_mds":\n      notes: x\n',
    'section-key-space': 'release-notes:\n  section:\n    "m ds":\n      notes: x\n',
    'section-key-dot': 'release-notes:\n  section:\n    "m.ds":\n      notes: x\n',
    'notes-missing': 'release-notes:\n  section:\n    mds: {}\n',
    'notes-empty-list': note('[]'),
    'notes-null': note('null'),
    'notes-not-string': note('42'),
    'note-only-white-space': note('["  \\n "]'),
    'note-string-only-white-space': note('"   "'),
    'note-empty-string': note('""'),
    'note-not-string': note('[42]'),
    'note-null': note('[null]'),
    'note-list-in-list': note('[[x]]'),
    'note-mapping-without-text': note('[{highlight: true}]'),
    'note-mapping-text-not-string': note('[{text: 5}]'),
    'note-mapping-text-list': note('[{text: [a, b]}]'),
    'note-mapping-text-empty': note('[{text: "  "}]'),
    'note-mapping-unknown-key': note('[{text: x, owner: y}]'),
    'note-mapping-key-highlights': note('[{text: x, highlights: true}]'),
    'note-mapping-key-header': note('[{text: x, header: y}]'),
    'notes-mapping-without-text': note('{highlight: true}'),
    'highlight-string-yes': note('[{text: x, highlight: "yes"}]'),
    'highlight-string-true': note('[{text: x, highlight: "true"}]'),
    'highlight-number': note('[{text: x, highlight: 1}]'),
    'highlight-null': note('[{text: x, highlight: null}]'),
    'highlight-list': note('[{text: x, highlight: [true]}]'),
    'name-in-note-file': note('x') + '      name: MDS\n',
    'name-only': 'release-notes:\n  section:\n    mds:\n      name: MDS\n',
    'section-key-not-in-list': 'release-notes:\n  section:\n    osd:\n      notes: x\n',
    'section-key-not-in-list-second':
        'release-notes:\n  section:\n    mds:\n      notes: x\n    osd:\n      notes: y\n',
    'duplicate-section-key':
        'release-notes:\n  section:\n    mds:\n      notes: a\n    mds:\n      notes: b\n',
    'duplicate-top-level-key': note('a') + note('b'),
    'duplicate-notes-key': note('a') + '      notes: b\n',
    'duplicate-text-key': note('[{text: a, text: b}]'),
}


@pytest.mark.parametrize('text', SCHEMA_ERRORS.values(), ids=SCHEMA_ERRORS.keys())
def test_check_schema_error(run, tmp_path, text):
    path = write_note(tmp_path, 'bad.yaml', text)
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err


def test_check_schema_error_in_directory(run, tmp_path):
    write_note(tmp_path, 'good.yaml', note('x'))
    bad = write_note(tmp_path, 'bad.yaml', SCHEMA_ERRORS['notes-missing'])
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(bad) in err


def test_check_section_key_is_number(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', 'release-notes:\n  section:\n    123:\n      notes: x\n')
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'string' in err


def test_check_section_key_highlights_is_reserved(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', md_note('A note.', key='highlights'))
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'highlights' in err


VALID_NOTES = {
    'notes-string': note('A note.'),
    'notes-list': note('["A note.", "Another note."]'),
    'notes-mapping': note('{text: A note.}'),
    'notes-mapping-highlight': note('{text: A note., highlight: true}'),
    'notes-list-of-mappings':
        note('[{text: One., highlight: false}, {highlight: true, text: Two.}]'),
    'notes-list-mixed': note('["One.", {text: Two., highlight: true}, Three.]'),
    'section-key-characters':
        'release-notes:\n  section:\n    9p_fs-x:\n      notes: x\n    a:\n      notes: y\n',
    'section-key-digit-string': 'release-notes:\n  section:\n    "123":\n      notes: x\n',
}


@pytest.mark.parametrize('text', VALID_NOTES.values(), ids=VALID_NOTES.keys())
@pytest.mark.parametrize('name', ['note.yaml', 'note.yml'])
def test_check_valid_note(run, tmp_path, text, name):
    path = write_note(tmp_path, name, text)
    status, _, err = run('check', path)
    assert status == 0, err
    status, _, err = run('check', tmp_path)
    assert status == 0, err


def test_note_as_string_and_as_mapping_are_equal(run, tmp_path):
    write_note(tmp_path / 'a', 'a.yaml', note('[One., Two.]'))
    write_note(tmp_path / 'b', 'b.yaml',
               note('[{text: One.}, {text: Two., highlight: false}]'))
    for fmt in FORMATS:
        assert generate(run, tmp_path / 'a', fmt) == generate(run, tmp_path / 'b', fmt)


def test_note_text_white_space_removed(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('["  \\n  One.  \\n\\n", {text: "\\n  Two.\\n\\n"}]'))
    assert generate(run, tmp_path) == 'MDS\n---\n\n* One.\n\n* Two.\n'
    assert generate(run, tmp_path, 'md') == '## MDS\n\n* One.\n\n* Two.\n'


def test_check_release_notes_without_section(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', SCHEMA_ERRORS['release-notes-empty-mapping'])
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'section' in err


def test_check_name_is_not_permitted(run, tmp_path, sections_file):
    path = write_note(tmp_path, 'a.yaml', note('A note.') + '      name: MDS\n')
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'mds' in err
    assert 'name' in err
    assert str(sections_file) in err
    assert 'title' in err


@pytest.mark.parametrize('text', [
    'release-notes:\n  section:\n    osd:\n      notes: x\n',
    'release-notes:\n  section:\n    mds:\n      notes: x\n    osd:\n      notes: y\n',
    'release-notes:\n  section:\n    osd:\n      notes: [{text: x, highlight: true}]\n',
], ids=['one-section', 'second-section', 'highlight'])
def test_check_section_key_not_in_list(run, tmp_path, sections_file, text):
    path = write_note(tmp_path, 'a.yaml', text)
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert "'osd'" in err
    assert str(sections_file) in err
    assert 'add the section' in err


def test_section_list_gives_the_title(run, tmp_path, sections_file):
    write_note(tmp_path, 'a.yaml', note('One.'))
    write_sections(sections_file, {'mds': 'Metadata Server'})
    assert generate(run, tmp_path) == 'Metadata Server\n---------------\n\n* One.\n'
    assert generate(run, tmp_path, 'md') == '## Metadata Server\n\n* One.\n'


def test_section_order_is_the_order_of_the_keys(run, tmp_path, sections_file):
    # The titles have the opposite order. The list has a third order.
    write_sections(sections_file, {'b': 'Alpha', 'c': 'Beta', 'a': 'Zeta'})
    write_note(tmp_path, 'a.yaml', note_file({'c': {'notes': 'C.'}, 'a': {'notes': 'A.'}}))
    write_note(tmp_path, 'b.yaml', note_file({'b': {'notes': 'B.'}}))
    assert titles(generate(run, tmp_path)) == ['Zeta', 'Alpha', 'Beta']


# Control characters. Each value is a YAML escape in a double-quoted string.
CONTROL_CHARACTERS = {
    'tab': ('\\t', 0x09),
    'nul': ('\\0', 0x00),
    'u0001': ('\\x01', 0x01),
    'escape': ('\\e', 0x1b),
    'vertical-tab': ('\\v', 0x0b),
    'form-feed': ('\\f', 0x0c),
    'u001f': ('\\x1f', 0x1f),
    'delete': ('\\x7f', 0x7f),
    'next-line': ('\\N', 0x85),
    'line-separator': ('\\L', 0x2028),
    'paragraph-separator': ('\\P', 0x2029),
}


def _control_note(escape, where):
    if where == 'text':
        return note(f'"Text with {escape} in it."')
    if where == 'text-second-line':
        return note(f'"First line.\\nSecond {escape} line."')
    if where == 'highlighted-text':
        return note(f'[{{text: "Text {escape}.", highlight: true}}]')
    return note(f'"Text.\\n\\n```\\ncode{escape}more\\n```"')


@pytest.mark.parametrize('where', ['text', 'text-second-line', 'highlighted-text',
                                   'code-block'])
@pytest.mark.parametrize('escape,code', CONTROL_CHARACTERS.values(),
                         ids=CONTROL_CHARACTERS.keys())
def test_check_control_character(run, tmp_path, escape, code, where):
    path = write_note(tmp_path, 'a.yaml', _control_note(escape, where))
    status, _, err = run('check', path)
    assert status == 1
    assert 'Traceback' not in err
    assert str(path) in err
    assert 'mds' in err
    assert f'U+{code:04X}' in err
    if code == 0x09:
        assert 'spaces' in err


@pytest.mark.parametrize('escape,code', CONTROL_CHARACTERS.values(),
                         ids=CONTROL_CHARACTERS.keys())
def test_check_title_control_character(run, tmp_path, sections_file, escape, code):
    sections_file.write_text(f'sections:\n  mds: "MDS{escape}Daemon"\n', encoding='utf-8')
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert 'Traceback' not in err
    assert str(sections_file) in err
    assert 'mds' in err
    assert f'U+{code:04X}' in err
    if code == 0x09:
        assert 'spaces' in err


def block_note_text(text):
    """Return a note file with one note TEXT in a literal block scalar."""
    lines = ''.join(f'          {line}\n' if line else '\n' for line in text.split('\n'))
    return 'release-notes:\n  section:\n    mds:\n      notes:\n        - |\n' + lines


def test_check_tab_in_block_scalar(run, tmp_path):
    # A tab in a literal block scalar is text of the note, not YAML indentation.
    path = write_note(tmp_path, 'a.yaml', block_note_text('Text.\n\n```\n\tindented\n```'))
    status, _, err = run('check', path)
    assert status == 1
    assert 'U+0009' in err
    assert 'spaces' in err


def test_crlf_is_a_line_end(run, tmp_path):
    write_note(tmp_path / 'a', 'a.yaml', note('"Line one.\\r\\nLine two.\\r\\n\\r\\nNext."'))
    assert generate(run, tmp_path / 'a') == 'MDS\n---\n\n* Line one.\n  Line two.\n\n  Next.\n'
    path = tmp_path / 'b' / 'b.yaml'
    path.parent.mkdir()
    path.write_bytes(block_note_text('Line one.\nLine two.').replace('\n', '\r\n').encode())
    status, _, err = run('check', path)
    assert status == 0, err
    assert generate(run, path) == 'MDS\n---\n\n* Line one.\n  Line two.\n'


def test_line_with_only_spaces_is_empty(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('"First.\\n   \\nSecond.\\n\\n```\\na\\n    \\nb\\n```"'))
    assert generate(run, tmp_path) == (
        'MDS\n---\n\n* First.\n\n  Second.\n\n  ::\n\n      a\n\n      b\n')
    assert generate(run, tmp_path, 'md') == (
        '## MDS\n\n* First.\n\n  Second.\n\n  ```\n  a\n\n  b\n  ```\n')
    html = Html(generate(run, tmp_path, 'html'))
    assert html.code_blocks() == ['a\n\nb']


@pytest.mark.parametrize('fmt', FORMATS)
def test_no_white_space_at_line_end(run, tmp_path, fmt):
    # A line of the text that ends with one space, and a line in a list item.
    write_note(tmp_path, 'a.yaml', note('"Line one. \\nLine two.\\n\\n- item \\n  more "'))
    out = generate(run, tmp_path, fmt)
    assert all(line == line.rstrip() for line in out.split('\n')), out
    assert 'Line one.' in out


# YAML values that the YAML library cannot make.
YAML_VALUE_ERRORS = {
    'date-of-note': note('2025-02-30'),
    'date-in-note-list': note('[2025-02-30]'),
    'date-of-name': note('x') + '      name: 2025-13-01\n',
    'bool-tag': note('!!bool maybe'),
    'timestamp-tag': note('!!timestamp 2001'),
    'int-tag': note('!!int x'),
    'float-tag': note('!!float x'),
    'long-integer-note': note('1' * 5000),
    'long-integer-name': note('x') + '      name: ' + '1' * 5000 + '\n',
    'long-integer-key': 'release-notes:\n  section:\n    ' + '1' * 5000 + ':\n      notes: x\n',
    'long-hex-highlight': note('[{text: x, highlight: 0x' + 'f' * 5000 + '}]'),
    'long-hex-key': 'release-notes:\n  section:\n    0x' + 'f' * 5000 + ':\n      notes: x\n',
}


@pytest.mark.parametrize('text', YAML_VALUE_ERRORS.values(), ids=YAML_VALUE_ERRORS.keys())
def test_check_yaml_value_error(run, tmp_path, text):
    write_note(tmp_path, 'a.yaml', note('Good.'))
    path = write_note(tmp_path, 'b.yaml', text)
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err
    assert len(err) < 2000


@pytest.mark.parametrize('text', YAML_VALUE_ERRORS.values(), ids=YAML_VALUE_ERRORS.keys())
def test_check_yaml_value_error_subprocess(tmp_path, sections_file, text):
    path = write_note(tmp_path, 'a.yaml', text)
    result = subprocess.run([sys.executable, str(SCRIPT_PATH), 'check', '--sections',
                             str(sections_file), str(path)],
                            capture_output=True, text=True, env=script_env(), check=False)
    assert result.returncode == 1
    assert str(path) in result.stderr
    assert 'Traceback' not in result.stderr


# Strings that UTF-8 cannot encode

SURROGATE_NOTES = {
    'note': note('"Bad \\ud800 text."'),
    'note-mapping': note('[{text: "Bad \\ud800 text.", highlight: true}]'),
}


@pytest.mark.parametrize('text', SURROGATE_NOTES.values(), ids=SURROGATE_NOTES.keys())
def test_check_surrogate(run, tmp_path, text):
    path = write_note(tmp_path, 'a.yaml', text)
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err


@pytest.mark.parametrize('text', SURROGATE_NOTES.values(), ids=SURROGATE_NOTES.keys())
def test_generate_surrogate_keeps_file(run, tmp_path, text):
    write_note(tmp_path / 'next', 'a.yaml', text)
    output = tmp_path / 'out.rst'
    output.write_text('old content\n')
    status, out, _ = run('generate', tmp_path / 'next', '-o', output)
    assert status == 1
    assert out == ''
    assert output.read_text() == 'old content\n'


@pytest.mark.parametrize('text', SURROGATE_NOTES.values(), ids=SURROGATE_NOTES.keys())
def test_release_surrogate(run, tmp_path, text):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('Good note.'))
    write_note(source, 'b.yaml', text)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 1
    assert err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'b.yaml']


# --------------------------------------------------------------------------
# Text of a note: permitted Markdown
# --------------------------------------------------------------------------

VALID_MARKDOWN = {
    'paragraph': 'One paragraph.',
    'two-paragraphs': 'First paragraph.\n\nSecond paragraph.',
    'soft-line-break': 'First line\nsecond line.',
    'bullet-list-dash': 'Text.\n\n- one\n- two',
    'bullet-list-star': 'Text.\n\n* one\n* two',
    'bullet-list-plus': 'Text.\n\n+ one\n+ two',
    'ordered-list-dot': 'Text.\n\n1. one\n2. two',
    'ordered-list-paren': 'Text.\n\n1) one\n2) two',
    'ordered-list-start': 'Text.\n\n7. seven\n8. eight',
    'nested-lists': 'Text.\n\n- one\n  1. inner\n     - deeper\n- two',
    'list-item-two-paragraphs': 'Text.\n\n- one\n\n  more of one\n- two',
    'list-item-code-block': 'Text.\n\n- one\n\n  ```\n  code\n  ```',
    'fenced-code-block': 'Text.\n\n```\nceph fs ls\n```',
    'fenced-code-block-language': 'Text.\n\n```sh\nceph fs ls\n  --format json\n```',
    'fenced-code-block-tilde': 'Text.\n\n~~~\nceph fs ls\n~~~',
    'indented-code-block': 'Text.\n\n    ceph fs ls\n      --format json',
    'code-span': 'Run `ceph fs ls` now.',
    'code-span-double-backquotes': 'Run ``ceph fs ls`` now.',
    'code-span-with-backquote': 'The ``a`b`` text.',
    'emphasis-star': 'An *important* change.',
    'emphasis-underscore': 'An _important_ change.',
    'strong-emphasis-star': 'An **important** change.',
    'strong-emphasis-underscore': 'An __important__ change.',
    'inline-link': 'See [the documentation](https://docs.ceph.com/en/latest/).',
    'inline-link-http': 'See [the site](http://ceph.io).',
    'inline-link-mailto': 'Write to [the list](mailto:dev@ceph.io).',
    'url-in-code-span': 'Run `curl https://a.example/x` now.',
    'url-in-code-block': 'Run:\n\n```\ncurl https://a.example/x\n```',
    'url-in-link-text': 'See [https://a.example/x](https://a.example/x) and [see http://a.example](http://a.example).',
    'e-mail-address-in-text': 'Write to dev@ceph.io for help.',
    'pipe-in-sentence': 'Use a | b to pipe, or a|b.',
    'dashes-and-pipe': 'Use a -- b | c.',
    'colon-before-code-span': 'Set the option: `mds_cache_memory_limit`.',
    'code-span-before-text': 'The `x` option, then `y`.',
    'two-colons-inside': 'Use a::b in the text.',
    'all-constructs':
        'A *b* **c** `d` [e](https://a.example/e) [f](mailto:f@a.example)\ng.\n\n'
        '- h\n  1. i\n\n```\nj\n```\n\n    k',
}


@pytest.mark.parametrize('text', VALID_MARKDOWN.values(), ids=VALID_MARKDOWN.keys())
def test_check_valid_markdown(run, tmp_path, text):
    path = write_note(tmp_path, 'a.yaml', md_note(text))
    status, _, err = run('check', path)
    assert status == 0, err
    for fmt in FORMATS:
        assert generate(run, path, fmt)


def test_check_valid_markdown_in_highlighted_note(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml',
                      md_note([{'text': VALID_MARKDOWN['all-constructs'], 'highlight': True}]))
    status, _, err = run('check', path)
    assert status == 0, err


# --------------------------------------------------------------------------
# Text of a note: errors
# --------------------------------------------------------------------------

# Each item: (Markdown text, pattern that names the construct, line in the
# text of the note or None).
MARKDOWN_ERRORS = {
    'first-block-code': ('```\ncode\n```\n\nText.', 'paragraph', None),
    'first-block-list': ('- item\n\nText.', 'paragraph', None),
    'first-block-heading': ('# Title\n\nText.', 'heading|paragraph', None),
    'heading-atx': ('Text.\n\n## Title', 'heading', 3),
    'heading-setext': ('Text.\n\nTitle\n=====', 'heading', 3),
    'thematic-break-stars': ('Text.\n\n***', 'thematic break', 3),
    'thematic-break-dashes': ('Text.\n\nMore.\n\n---', 'thematic break', 5),
    'block-quote': ('Text.\n\n> quote', 'block quote', 3),
    'html-block': ('Text.\n\n<div>\nx\n</div>', 'code span', 3),
    'inline-html': ('First line.\nUse <pool> here.', 'code span', 2),
    'inline-html-element': ('Use <b>bold</b> here.', 'code span', 1),
    'image': ('Text.\n\nSee ![a diagram](https://a.example/d.png).', 'image', 3),
    'hard-break-spaces': ('Line one.  \nLine two.', 'hard line break', 1),
    'hard-break-backslash': ('Text.\nLine one.\\\nLine two.', 'hard line break', 2),
    'code-span-in-link': ('See [the `x` option](https://a.example).', 'code span', 1),
    'strong-in-emphasis': ('A *b **c** d* e.', 'strong emphasis', 1),
    'emphasis-in-strong': ('A **b *c* d** e.', 'emphasis', 1),
    'emphasis-in-link': ('See [*this*](https://a.example).', 'emphasis', 1),
    'link-in-emphasis': ('See *[this](https://a.example)*.', 'link', 1),
    'reference-definition': ('See [x].\n\n[x]: https://a.example', 'reference definition', 3),
    'reference-definition-full': ('See [text][x].\n\n[x]: https://a.example',
                                  'reference definition', 3),
    'reference-definition-unused': ('Text.\n\n[x]: https://a.example',
                                    'reference definition', 3),
    'link-title': ('See [x](https://a.example "Title").', 'title', 1),
    # The message of the URL rule names the permitted schemes.
    'link-relative-url': ('See [x](docs/index.html).', 'mailto', 1),
    'link-anchor-url': ('See [x](#top).', 'mailto', 1),
    'link-empty-url': ('See [x]().', 'mailto', 1),
    'link-ftp-url': ('See [x](ftp://a.example/x).', 'mailto', 1),
    'link-tel-url': ('See [x](tel:123).', 'mailto', 1),
    # [text](URL) is the only link form.
    'autolink': ('See <https://tracker.ceph.com/issues/71198>.', r'autolink.*\[text\]\(URL\)', 1),
    'autolink-http': ('Text\nsee <http://a.example/x>.', r'autolink.*\[text\]\(URL\)', 2),
    'autolink-mailto': ('Write to <mailto:dev@ceph.io>.', r'autolink.*\[text\]\(URL\)', 1),
    'autolink-e-mail': ('Write to <dev@ceph.io>.', r'autolink.*\[text\]\(URL\)', 1),
    'autolink-ftp-url': ('Text.\nSee <ftp://a.example/x>.', r'autolink.*\[text\]\(URL\)', 2),
    'autolink-in-list-item': ('Text.\n\n- see <https://a.example/x>', r'autolink', 3),
    'autolink-in-emphasis': ('See *<https://a.example/x>*.', r'autolink.*\[text\]\(URL\)', 1),
    'autolink-in-link-text': ('Text\nsee [<https://a/x>](https://b/).',
                              r'autolink.*\[text\]\(URL\)', 2),
    # The parser does not make a link from a javascript: URL. The text then
    # has "](".
    'link-javascript-url': ('See [x](javascript:alert(1)).', r'\]\(', 1),
    'link-no-text': ('See [](https://a.example).', 'no text', 1),
    'url-in-text': ('Text\nsee https://example.com/ for details.',
                    r'plain text.*\[text\]\(URL\)', 2),
    'url-in-text-http': ('See http://example.com/.', r'plain text.*\[text\]\(URL\)', 1),
    'url-in-emphasis': ('See *https://example.com/*.', r'plain text.*\[text\]\(URL\)', 1),
    'url-in-strong': ('See **http://example.com/**.', r'plain text.*\[text\]\(URL\)', 1),
    'url-in-list-item': ('Text.\n\n- see https://example.com/', r'plain text.*\[text\]\(URL\)', 3),
    'table': ('| a | b |\n|---|---|\n| c | d |', 'table', 2),
    'table-without-outer-pipes': ('Text:\na | b\n--- | ---\nc | d', 'table', 3),
    'table-with-colons': ('a | b\n|:--|--:|', 'table', 2),
    # Two or more spaces at the end of a line are a hard line break. These
    # cases have one space, so only the rule for "\\" applies.
    'backslash-space-at-line-end': ('Line one.\\ \nLine two.', r'\\.*white space', 1),
    'backslash-space-in-list-item': ('Text.\n\n- item\\ \n  more', r'\\.*white space', 3),
    'empty-list-item': ('Text.\n\n- a\n-\n- c', 'list item', 4),
    'empty-ordered-list-item': ('Text.\n\n1. a\n2.\n3. c', 'list item', 4),
    'code-span-leading-space': ('Use ` a` here.', 'code span', 1),
    'code-span-trailing-space': ('Use `a ` here.', 'code span', 1),
    'code-span-leading-backquote': ('Use `` `a `` here.', 'code span', 1),
    'code-span-trailing-backquote': ('Use `` a` `` here.', 'code span', 1),
    'code-block-all-lines-indented': ('Text.\n\n```\n  a\n    b\n```', 'code block', None),
    'indented-code-block-all-lines-indented':
        ('Text.\n\n      a\n        b', 'code block', None),
    'code-block-empty': ('Text.\n\n```\n```', 'code block', None),
    'code-block-only-white-space': ('Text.\n\n```\n\n   \n```', 'code block', None),
    'rst-role': ('See :ref:`label` for more.', 'role', 1),
    'rst-role-second-line': ('Text\nsee :doc:`install`.', 'role', 2),
    'rst-role-with-domain': ('Text :py:func:`f`.', 'role', 1),
    'rst-hyperlink-reference': ('See `text <https://a.example>`_ for more.',
                                'reStructuredText', 1),
    'rst-anonymous-reference': ('See `text <https://a.example>`__ for more.',
                                'reStructuredText', 1),
    'rst-directive-first': ('.. note:: Text.', 'reStructuredText', 1),
    'rst-comment-second-paragraph': ('Text.\n\n.. a comment', 'reStructuredText', 3),
    'rst-literal-marker': ('Example::', '::', 1),
    'rst-literal-marker-before-code': ('Text.\n\nExample::\n\n```\ncode\n```', '::', 3),
    'rst-literal-marker-in-list': ('Text.\n\n- Example::', '::', 3),
    'link-url-with-space': ('See [the docs](https://a.example/a b).', r'\]\(', 1),
}


def _error_note(tmp_path, text):
    return write_note(tmp_path, 'z-note.yaml', md_note(text, key='cephfs-mirror'))


@pytest.mark.parametrize('text,construct,line', MARKDOWN_ERRORS.values(),
                         ids=MARKDOWN_ERRORS.keys())
def test_check_markdown_error(run, tmp_path, text, construct, line):
    path = _error_note(tmp_path, text)
    status, _, err = run('check', path)
    assert status == 1
    assert 'Traceback' not in err
    assert str(path) in err
    assert 'cephfs-mirror' in err
    assert re.search(construct, err, re.IGNORECASE), err
    if line is not None:
        assert re.search(rf'\bline {line}\b', err), err


@pytest.mark.parametrize('text', ['Text.\n\n<div>\nx\n</div>', 'Use <pool> here.'])
def test_check_html_message_names_code_span(run, tmp_path, text):
    path = _error_note(tmp_path, text)
    status, _, err = run('check', path)
    assert status == 1
    assert '<pool>' in err
    assert 'code span' in err


@pytest.mark.parametrize('text', ['See https://example.com/ for details.',
                                  'See <https://example.com/> for details.',
                                  'Write to <dev@ceph.io>.'],
                         ids=['url-in-text', 'autolink', 'e-mail-autolink'])
def test_check_link_message_names_only_inline_link(run, tmp_path, text):
    path = _error_note(tmp_path, text)
    status, _, err = run('check', path)
    assert status == 1
    assert 'Write a link as [text](URL).' in err
    assert not re.search(r'Write[^.]*<URL>', err), err


def test_check_markdown_error_in_highlighted_note(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', md_note(
        ['Good note.', {'highlight': True, 'text': 'Text.\n\n# Heading'}], key='rgw'))
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'rgw' in err
    assert re.search('heading', err, re.IGNORECASE)


def test_check_markdown_first_error_of_a_file(run, tmp_path):
    path = _error_note(tmp_path, 'Text.\n\n# Heading\n\nSee ![x](https://a.example/x.png).')
    status, _, err = run('check', path)
    assert status == 1
    assert re.search('heading', err, re.IGNORECASE)
    assert not re.search('image', err, re.IGNORECASE)


def test_check_markdown_error_in_each_file(run, tmp_path):
    a = write_note(tmp_path, 'a.yaml', md_note('Text.\n\n# Heading'))
    b = write_note(tmp_path, 'b.yaml', md_note('See ![x](https://a.example/x.png).'))
    write_note(tmp_path, 'c.yaml', md_note('Good note.'))
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(a) in err
    assert str(b) in err


def test_notes_do_not_change_each_other(run, tmp_path):
    # A note that ends inside an open construct cannot change the next note.
    write_note(tmp_path, 'a.yaml', md_note(['Text with *one star.', 'Text with ``.',
                                            'A *real* emphasis.']))
    out = generate(run, tmp_path, 'html')
    html = Html(out)
    assert html.inline() == [('em', 'real')]
    assert 'Text with *one star.' in html.text
    assert 'Text with ``.' in html.text
    text = generate(run, tmp_path, 'text')
    assert 'Text with *one star.' in words(text)


# --------------------------------------------------------------------------
# Compiled document: rst
# --------------------------------------------------------------------------

# The note files of the exact rst document. The document has each row of the
# conversion table, the section Highlights, two files and a title with "-".
RST_NOTE_A = '''\
release-notes:
  section:
    rgw:
      notes:
        - |
          RGW note with a line end
          in the paragraph.

          Second paragraph with *emphasis*, **strong emphasis** and `a code span`.

              radosgw-admin bucket list
                --uid alice
        - highlight: true
          text: |
            A highlighted RGW note with a [link](https://docs.ceph.com/en/latest/).
    mds:
      notes:
        - |
          Link [issue 71198](https://tracker.ceph.com/issues/71198) and
          [https://ceph.io](https://ceph.io) as text.

          - bullet one
          - bullet two
            1. nested
        - |
          Ordered list:

          3. three
          4. four

          ```python

          ceph fs ls
            --format json

          ```
'''

RST_NOTE_B = '''\
release-notes:
  section:
    mds:
      notes:
        - highlight: true
          text: A highlighted MDS note.
        - A second MDS note in b.
    cephfs_top-tool:
      notes: A note in a section with a hyphen in its title.
'''

EXPECTED_RST = '''\
Highlights
----------

* **MDS:** A highlighted MDS note.

* **RGW:** A highlighted RGW note with a `link <https://docs.ceph.com/en/latest/>`__.

cephfs-top tool
---------------

* A note in a section with a hyphen in its title.

MDS
---

* Link `issue 71198 <https://tracker.ceph.com/issues/71198>`__ and
  `https://ceph.io <https://ceph.io>`__ as text.

  - bullet one

  - bullet two

    1. nested

* Ordered list:

  3. three

  4. four

  ::

      ceph fs ls
        --format json

* A second MDS note in b.

RGW
---

* RGW note with a line end
  in the paragraph.

  Second paragraph with *emphasis*, **strong emphasis** and ``a code span``.

  ::

      radosgw-admin bucket list
        --uid alice
'''


@pytest.fixture
def note_set(tmp_path):
    """Write RST_NOTE_A and RST_NOTE_B in a directory and return the directory."""
    source = tmp_path / 'next'
    write_note(source, 'b-note.yml', RST_NOTE_B)
    write_note(source, 'a-note.yaml', RST_NOTE_A)
    write_note(source, '.gitignore', '')
    return source


def test_compiled_document(run, note_set):
    status, out, err = run('check', note_set)
    assert status == 0, err
    assert generate(run, note_set) == EXPECTED_RST


@pytest.mark.parametrize('fmt', FORMATS)
def test_compiled_document_format_rules(run, note_set, fmt):
    out = generate(run, note_set, fmt)
    assert all(line == line.rstrip() for line in out.split('\n')), out
    assert out.endswith('\n') and not out.endswith('\n\n')


@pytest.mark.parametrize('fmt', ['rst', 'md'])
def test_code_line_keeps_white_space_at_end(run, tmp_path, fmt):
    write_note(tmp_path, 'a.yaml', md_note('Text.\n\n```\ncode   \nmore\n```'))
    out = generate(run, tmp_path, fmt)
    ending = [line for line in out.split('\n') if line != line.rstrip()]
    assert ending == [line for line in out.split('\n') if 'code' in line]
    assert len(ending) == 1


def test_compiled_document_file_order(run, tmp_path):
    write_note(tmp_path, 'b.yaml', note('[B1., B2.]'))
    write_note(tmp_path, 'a.yml', note('[A1., A2.]'))
    write_note(tmp_path, 'c.yaml', note('C1.'))
    assert generate(run, tmp_path) == \
        'MDS\n---\n\n* A1.\n\n* A2.\n\n* B1.\n\n* B2.\n\n* C1.\n'


# Note files with names in the form "<section key>-<subject>.yaml". The list
# has the order of the writes, which is not the sort order of the names. The
# file "mds-b.yaml" also has a note of the section "rgw". "-" sorts before
# ".", so "rgw-a-b.yaml" comes before "rgw-a.yaml".
ORDER_FILES = [
    ('rgw-m.yaml', {'rgw': {'notes': ['RGW m1.', 'RGW m2.']}}),
    ('rgw-a.yaml', {'rgw': {'notes': 'RGW a.'}}),
    ('rgw-z.yaml', {'rgw': {'notes': [{'highlight': True, 'text': 'RGW z highlight.'},
                                      'RGW z.']}}),
    ('mds-b.yaml', {'mds': {'notes': [{'highlight': True, 'text': 'MDS b highlight.'},
                                      'MDS b.']},
                    'rgw': {'notes': 'RGW from mds-b.'}}),
    ('rgw-a-b.yaml', {'rgw': {'notes': 'RGW a-b.'}}),
    ('mds-a.yaml', {'mds': {'notes': 'MDS a.'}}),
]

ORDER_EXPECTED_RST = '''\
Highlights
----------

* **MDS:** MDS b highlight.

* **RGW:** RGW z highlight.

MDS
---

* MDS a.

* MDS b.

RGW
---

* RGW from mds-b.

* RGW a-b.

* RGW a.

* RGW m1.

* RGW m2.

* RGW z.
'''


@pytest.fixture
def order_set(tmp_path):
    """Write ORDER_FILES in the order of the list and return the directory."""
    source = tmp_path / 'next'
    for name, sections in ORDER_FILES:
        write_note(source, name, note_file(sections))
    return source


def test_section_notes_in_file_name_order(run, order_set):
    # In a section, the notes are in the sort order of the file names, then
    # in the order of the notes in each file. The order of the writes has
    # no effect.
    assert sorted(p.name for p in order_set.iterdir()) != [n for n, _ in ORDER_FILES]
    status, _, err = run('check', order_set)
    assert status == 0, err
    assert generate(run, order_set) == ORDER_EXPECTED_RST


def test_release_merged_file_in_file_name_order(run, order_set, tmp_path):
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.3', '--source-dir', order_set,
                         '--release-dir', release_dir)
    assert status == 0, err
    merged = release_dir / 'v1.2.3.yaml'
    data = yaml.safe_load(merged.read_text(encoding='utf-8'))
    assert data['release-notes']['section'] == {
        'mds': {'name': 'MDS', 'notes': [
            'MDS a.\n',
            {'highlight': True, 'text': 'MDS b highlight.\n'},
            'MDS b.\n']},
        'rgw': {'name': 'RGW', 'notes': [
            'RGW from mds-b.\n',
            'RGW a-b.\n',
            'RGW a.\n',
            'RGW m1.\n',
            'RGW m2.\n',
            {'highlight': True, 'text': 'RGW z highlight.\n'},
            'RGW z.\n']},
    }
    assert generate(run, merged) == ORDER_EXPECTED_RST


def test_bullet_list_marker_in_rst(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note('Text.\n\n+ one\n+ two'))
    out = generate(run, tmp_path)
    items = [line.strip() for line in out.split('\n') if line.strip().endswith(('one', 'two'))]
    assert len(items) == 2
    assert all(item[:2] == '+ ' for item in items), out
    assert words(generate(run, tmp_path, 'text')) == words('MDS --- * Text. * one * two')


def test_check_note_that_the_script_cannot_convert(run, tmp_path):
    # A code span with two backquotes and a space in it has no
    # reStructuredText form. The structure check must refuse the note.
    path = write_note(tmp_path, 'a.yaml', md_note('Use ```a`` b``` here.'))
    status, out, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'mds' in err
    assert 'cannot convert' in err


def test_derived_title_is_gone(run, tmp_path, sections_file):
    # The script does not make a title from a key that is not in the list.
    write_sections(sections_file, {'mds': 'MDS'})
    path = write_note(tmp_path, 'a.yaml', md_note('One.', key='cephfs_top-tool'))
    status, out, err = run('generate', path)
    assert status == 1
    assert out == ''
    assert 'cephfs_top-tool' in err
    assert str(sections_file) in err


WIDE_NOTE = '''\
release-notes:
  section:
    aa:
      notes: One.
    bb:
      notes: Two.
'''

WIDE_TITLES = {'aa': '日本', 'bb': '日本語のタイトル'}


@pytest.fixture
def wide_note(tmp_path, sections_file):
    write_sections(sections_file, WIDE_TITLES)
    return write_note(tmp_path, 'a.yaml', WIDE_NOTE)


def test_wide_title_rst(run, tmp_path, wide_note):
    status, _, err = run('check', wide_note)
    assert status == 0, err
    assert generate(run, tmp_path) == ('日本\n----\n\n* One.\n\n'
                                       '日本語のタイトル\n' + '-' * 16 + '\n\n* Two.\n')


def test_wide_title_html(run, tmp_path, wide_note):
    assert Html(generate(run, tmp_path, 'html')).headings() == ['日本', '日本語のタイトル']


def test_wide_title_text(run, tmp_path, wide_note):
    lines = generate(run, tmp_path, 'text').split('\n')
    for title, width in (('日本', 4), ('日本語のタイトル', 16)):
        index = lines.index(title)
        assert lines[index + 1] == '-' * width


# --------------------------------------------------------------------------
# Escapes: the reader sees the characters of the author
# --------------------------------------------------------------------------

# Each item: (Markdown text, text that a reader sees, the emphasis, strong
# emphasis and code spans that a reader sees).
ESCAPE_CASES = {
    'asterisk': ('Use a * b, and a\\*b\\* here.', 'Use a * b, and a*b* here.', []),
    'backquote': ('A lone ` backquote.', 'A lone ` backquote.', []),
    'pipe': ('Use |pipe| and a|b.', 'Use |pipe| and a|b.', []),
    'backslash': ('The path C:\\dir\\file and C:\\', 'The path C:\\dir\\file and C:\\', []),
    'underscore-at-word-end': ('Call foo_ and bar__ and baz_qux_.',
                               'Call foo_ and bar__ and baz_qux_.', []),
    'two-colons-inside': ('Use a::b and c:: d in the text.',
                          'Use a::b and c:: d in the text.', []),
    'two-colons-at-line-end': ('First line::\nsecond line.', 'First line:: second line.', []),
    'emphasis-next-to-letters': ('foo*bar*baz', 'foobarbaz', [('em', 'bar')]),
    'strong-next-to-digits': ('1**2**3', '123', [('strong', '2')]),
    'code-next-to-letters': ('x`code`y', 'xcodey', [('code', 'code')]),
    'emphasis-before-punctuation': ('*a*_b and **c**|d.', 'a_b and c|d.',
                                    [('em', 'a'), ('strong', 'c')]),
    'markup-in-brackets': ('(*a*) [**b**] {`c`} "*d*"', '(a) [b] {c} "d"',
                           [('em', 'a'), ('strong', 'b'), ('code', 'c'), ('em', 'd')]),
    'markup-next-to-markup': ('*a*`b`**c**', 'abc',
                              [('em', 'a'), ('code', 'b'), ('strong', 'c')]),
    'emphasis-with-special-characters': ('*a|b\\`c\\\\d*', 'a|b`c\\d', [('em', 'a|b`c\\d')]),
    'code-span-special-characters': ('`*a* |b| \\c x_`', '*a* |b| \\c x_',
                                     [('code', '*a* |b| \\c x_')]),
    'code-span-double-backquotes': ('The ``a`b`` text.', 'The a`b text.', [('code', 'a`b')]),
    'start-dash': ('\\- not a list', '- not a list', []),
    'start-plus': ('\\+ not a list', '+ not a list', []),
    'start-number': ('1\\. not a list', '1. not a list', []),
    'start-number-paren': ('1\\) not a list', '1) not a list', []),
    'start-letter-enumerator': ('A. Letter at the start.', 'A. Letter at the start.', []),
    'start-roman-enumerator': ('iv. Roman at the start.', 'iv. Roman at the start.', []),
    'start-field-list': (':name: value', ':name: value', []),
    'start-option': ('-v is verbose.', '-v is verbose.', []),
    'start-dots-not-paragraph-start': ('Text\n.. not a comment.', 'Text .. not a comment.', []),
    'start-doctest': ('\\>>> x', '>>> x', []),
    'continuation-number': ('Version\n2. is new.', 'Version 2. is new.', []),
    'continuation-dash': ('Text\n\\- dash', 'Text - dash', []),
    'continuation-plus': ('Text\n\\+ plus', 'Text + plus', []),
    'second-paragraph-start-dash': ('First.\n\n\\- second', 'First. - second', []),
    'punctuation-line-below-text': ('A line of text\n^^^^^^^^^^^^^^',
                                    'A line of text ^^^^^^^^^^^^^^', []),
    'equals-line-below-text': ('A line of text\n\\=============',
                               'A line of text =============', []),
    'dash-line-below-text': ('A line of text\n\\-------------',
                             'A line of text -------------', []),
    'short-punctuation-line': ('Text\n\\===', 'Text ===', []),
    'simple-table-line': ('Text\n\\=== ===', 'Text === ===', []),
    'substitution': ('A |sub| and a [ref]_ and a ref__.', 'A |sub| and a [ref]_ and a ref__.',
                     []),
    'footnote-text': ('Text [#]_ and [1]_.', 'Text [#]_ and [1]_.', []),
    'code-span-multi-line': ('Run `ceph fs\nls` now.', 'Run ceph fs ls now.',
                             [('code', 'ceph fs ls')]),
    'code-span-line-of-punctuation': ('Text `a\n===` b.', 'Text a === b.', [('code', 'a ===')]),
}


@pytest.fixture
def escape_note(run, tmp_path):
    """Write one note with the text, check it, and return the directory."""
    def _write(text, key='mds'):
        path = write_note(tmp_path, 'a.yaml', md_note(text, key=key))
        status, _, err = run('check', path)
        assert status == 0, err
        return tmp_path
    return _write


# The "text" output keeps the single backquotes of a code span. Each item is
# a case of ESCAPE_CASES or MARKUP_AT_LINE_EDGES with a code span, and the
# text of the "text" output.
TEXT_WITH_CODE_SPANS = {
    'code-next-to-letters': 'x`code`y',
    'markup-in-brackets': '(a) [b] {`c`} "d"',
    'markup-next-to-markup': 'a`b`c',
    'code-span-special-characters': '`*a* |b| \\c x_`',
    'code-span-double-backquotes': 'The `a`b` text.',
    'code-span-multi-line': 'Run `ceph fs ls` now.',
    'code-span-line-of-punctuation': 'Text `a ===` b.',
    'continuation-code-span': 'Drain the cache `before` the upgrade.',
    'strong-after-code-span': 'Use `a`b now.',
}


def test_text_with_code_spans_has_each_case():
    cases = dict(ESCAPE_CASES, **MARKUP_AT_LINE_EDGES)
    with_code = {key for key, (_, _, markup) in cases.items()
                 if any(kind == 'code' for kind, _ in markup)}
    assert with_code == set(TEXT_WITH_CODE_SPANS)


@pytest.mark.parametrize('case', ESCAPE_CASES)
def test_escape_text_output(run, escape_note, case):
    text, visible, _ = ESCAPE_CASES[case]
    source = escape_note(text)
    out = generate(run, source, 'text')
    assert words(out) == 'MDS --- * ' + TEXT_WITH_CODE_SPANS.get(case, visible)


@pytest.mark.parametrize('text,visible,markup', ESCAPE_CASES.values(),
                         ids=ESCAPE_CASES.keys())
def test_escape_html_output(run, escape_note, text, visible, markup):
    source = escape_note(text)
    html = Html(generate(run, source, 'html'))
    assert html.headings() == ['MDS']
    items = html.tags('li')
    assert len(items) == 1
    assert items[0]['text'] == visible
    assert html.inline() == markup
    assert len(html.tags('ul')) == 1
    for tag in ('ol', 'pre', 'dl', 'table', 'blockquote', 'h3', 'hr'):
        assert not html.tags(tag), tag


ESCAPED_TITLES = [
    'C++ *client*', '`x` |y| a_ b\\c', '- dash', '+ plus', '1. One', 'iv. Four', '.. comment',
    '>>> x', '=====', ':field: x', 'word_', 'a::', '[ref]_ |sub|', '#hash', '**', '_x_',
]


@pytest.mark.parametrize('title', ESCAPED_TITLES)
def test_escape_title(run, tmp_path, sections_file, title):
    write_sections(sections_file, {'mds': title})
    path = write_note(tmp_path, 'a.yaml',
                      md_note(['Note.', {'text': 'High.', 'highlight': True}]))
    status, _, err = run('check', path)
    assert status == 0, err
    lines = generate(run, tmp_path, 'text').split('\n')
    assert titles('\n'.join(lines)) == ['Highlights', title]
    assert lines[lines.index(title) + 1] == '-' * len(title)
    assert '* ' + title + ': High.' in lines
    html = Html(generate(run, tmp_path, 'html'))
    assert html.headings() == ['Highlights', title]
    assert ('strong', title + ':') in html.inline()
    rendered = render_md(generate(run, tmp_path, 'md'))
    assert rendered.headings() == ['Highlights', title]
    assert ('strong', title + ':') in rendered.inline()


# Inline markup at the start or at the end of a line of a paragraph. Each
# item: (Markdown text, text of the "text" output, inline markup in "html").
MARKUP_AT_LINE_EDGES = {
    'continuation-strong': ('Drain the cache\n**before** the upgrade.',
                            'Drain the cache before the upgrade.', [('strong', 'before')]),
    'continuation-emphasis': ('Drain the cache\n*before* the upgrade.',
                              'Drain the cache before the upgrade.', [('em', 'before')]),
    'continuation-link': ('Drain the cache\n[before](https://a.example/b) the upgrade.',
                          'Drain the cache before [1] the upgrade. '
                          'Links ----- [1] https://a.example/b', []),
    'continuation-code-span': ('Drain the cache\n`before` the upgrade.',
                               'Drain the cache before the upgrade.', [('code', 'before')]),
    'strong-at-paragraph-start': ('**Bold** start.', 'Bold start.', [('strong', 'Bold')]),
    'strong-at-paragraph-end': ('An end in **bold**', 'An end in bold', [('strong', 'bold')]),
    'strong-underscores-at-start': ('__Bold__ start.', 'Bold start.', [('strong', 'Bold')]),
    'strong-at-line-end': ('A **bold**\nline end.', 'A bold line end.', [('strong', 'bold')]),
    'strong-after-code-span': ('Use `a`**b** now.', 'Use ab now.',
                               [('code', 'a'), ('strong', 'b')]),
    'link-next-to-letters': ('x[link](https://a.example/l)y',
                             'xlink [1]y Links ----- [1] https://a.example/l', []),
}


@pytest.mark.parametrize('case', MARKUP_AT_LINE_EDGES)
def test_markup_at_line_edges(run, escape_note, case):
    text, visible, markup = MARKUP_AT_LINE_EDGES[case]
    source = escape_note(text)
    assert words(generate(run, source, 'text')) == \
        'MDS --- * ' + TEXT_WITH_CODE_SPANS.get(case, visible)
    assert Html(generate(run, source, 'html')).inline() == markup


# --------------------------------------------------------------------------
# Compiled document: md
# --------------------------------------------------------------------------

MD_NOTE_A = '''\
release-notes:
  section:
    mds:
      notes:
        - |
          First line of a note,
          second line with `code`.

          ```sh
          ceph fs ls
              four spaces
          ```
        - highlight: true
          text: "  Highlighted *note*.  "
    rgw:
      notes: A [link](https://ceph.io) note.
'''

MD_NOTE_B = '''\
release-notes:
  section:
    mds:
      notes:
        - |
          Note of b.

              indented code
'''

EXPECTED_MD = '''\
## Highlights

* **MDS \\*beta\\*:** Highlighted *note*.

## MDS \\*beta\\*

* First line of a note,
  second line with `code`.

  ```sh
  ceph fs ls
      four spaces
  ```

* Note of b.

      indented code

## RGW

* A [link](https://ceph.io) note.
'''


@pytest.fixture
def md_set(tmp_path, sections_file):
    write_sections(sections_file, {'mds': 'MDS *beta*', 'rgw': 'RGW'})
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', MD_NOTE_A)
    write_note(source, 'b.yaml', MD_NOTE_B)
    return source


def test_md_document(run, md_set):
    status, _, err = run('check', md_set)
    assert status == 0, err
    assert generate(run, md_set, 'md') == EXPECTED_MD


def test_md_document_renders(run, md_set):
    html = render_md(generate(run, md_set, 'md'))
    assert html.headings() == ['Highlights', 'MDS *beta*', 'RGW']
    assert html.code_blocks() == ['ceph fs ls\n    four spaces\n', 'indented code\n']
    assert html.links() == [('https://ceph.io', 'link')]


# --------------------------------------------------------------------------
# Compiled document: html and text
# --------------------------------------------------------------------------

LINK_NOTE = (
    'See [the docs](https://docs.ceph.com/en/latest/) and\n'
    '[https://tracker.ceph.com/issues/71198](https://tracker.ceph.com/issues/71198) and\n'
    '[https://ceph.io/](https://ceph.io/) and\n'
    '[the list](mailto:dev@ceph.io) and [dev@ceph.io](mailto:dev@ceph.io) here.')


def test_text_links(run, tmp_path):
    # A link whose text is its URL, or its e-mail address, gets no number.
    write_note(tmp_path, 'a.yaml', md_note(LINK_NOTE))
    assert generate(run, tmp_path, 'text') == (
        'MDS\n'
        '---\n'
        '\n'
        '* See the docs [1] and\n'
        '  https://tracker.ceph.com/issues/71198 and\n'
        '  https://ceph.io/ and\n'
        '  the list [2] and dev@ceph.io here.\n'
        '\n'
        'Links\n'
        '-----\n'
        '\n'
        '[1] https://docs.ceph.com/en/latest/\n'
        '[2] mailto:dev@ceph.io\n')


def links_section(document):
    """Return the lines of the section "Links" at the end of a text document,
    or None if the document has no such section.
    """
    lines = document.split('\n')
    if 'Links' not in lines:
        return None
    start = lines.index('Links')
    assert lines[start - 1:start + 3] == ['', 'Links', '-----', ''], document
    assert lines[-1] == '', document
    return lines[start + 3:-1]


# Notes with links in two sections and in the section Highlights. The
# document gives the section Highlights first, then "MDS", then "RGW".
NUMBERED_LINKS = {
    'rgw': {'notes': [
        'RGW [first rgw](https://a.example/rgw1) and [again](https://a.example/mds1).',
        {'highlight': True,
         'text': 'Highlight [high](https://a.example/high) and [mds](https://a.example/mds1).'},
    ]},
    'mds': {'notes': [
        'MDS [mds one](https://a.example/mds1) and [high again](https://a.example/high).',
        'MDS [mds two](https://a.example/mds2).',
    ]},
}


def test_text_link_numbers(run, tmp_path):
    # The numbers follow the first use of each URL in the document. The
    # section Highlights comes first. A URL keeps its number at each use.
    path = write_note(tmp_path, 'a.yaml', note_file(NUMBERED_LINKS))
    status, _, err = run('check', path)
    assert status == 0, err
    out = generate(run, tmp_path, 'text')
    assert words(out) == (
        'Highlights ---------- '
        '* RGW: Highlight high [1] and mds [2]. '
        'MDS --- '
        '* MDS mds one [2] and high again [1]. '
        '* MDS mds two [3]. '
        'RGW --- '
        '* RGW first rgw [4] and again [2]. '
        'Links ----- '
        '[1] https://a.example/high [2] https://a.example/mds1 '
        '[3] https://a.example/mds2 [4] https://a.example/rgw1')
    assert links_section(out) == [
        '[1] https://a.example/high', '[2] https://a.example/mds1',
        '[3] https://a.example/mds2', '[4] https://a.example/rgw1']


def test_text_link_numbers_start_at_one(run, tmp_path):
    # Each document numbers its links from 1.
    write_note(tmp_path, 'a.yaml', md_note('See [b](https://a.example/b).'))
    first = generate(run, tmp_path, 'text')
    assert generate(run, tmp_path, 'text') == first
    assert 'See b [1].' in first
    assert links_section(first) == ['[1] https://a.example/b']


def test_text_same_text_different_urls(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(
        'See [docs](https://a.example/one) and [docs](https://a.example/two)\n'
        'and [docs](https://a.example/one).'))
    out = generate(run, tmp_path, 'text')
    assert 'See docs [1] and docs [2] and docs [1].' in words(out)
    assert links_section(out) == ['[1] https://a.example/one', '[2] https://a.example/two']


def test_text_without_links(run, tmp_path):
    # A document without a link has no section "Links".
    write_note(tmp_path, 'a.yaml', md_note('A note without a link.'))
    assert generate(run, tmp_path, 'text') == 'MDS\n---\n\n* A note without a link.\n'


def test_text_only_url_links(run, tmp_path):
    # A link whose text is its URL or its e-mail address gets no number, so
    # the document has no section "Links".
    url = 'https://a.example/u'
    write_note(tmp_path, 'a.yaml', md_note(
        f'See [{url}]({url}) and [dev@ceph.io](mailto:dev@ceph.io).'))
    assert generate(run, tmp_path, 'text') == \
        f'MDS\n---\n\n* See {url} and dev@ceph.io.\n'


def test_text_links_in_lists(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(
        'Lists:\n'
        '\n'
        '- item [one](https://a.example/1)\n'
        '  - nested [two](https://a.example/2)\n'
        '    1. deep [three](https://a.example/3) and [one](https://a.example/1)'))
    out = generate(run, tmp_path, 'text')
    assert out == (
        'MDS\n'
        '---\n'
        '\n'
        '* Lists:\n'
        '\n'
        '  * item one [1]\n'
        '\n'
        '    * nested two [2]\n'
        '\n'
        '      1. deep three [3] and one [1]\n'
        '\n'
        'Links\n'
        '-----\n'
        '\n'
        '[1] https://a.example/1\n'
        '[2] https://a.example/2\n'
        '[3] https://a.example/3\n')


def test_text_link_text_with_line_break(run, tmp_path):
    # The number follows the last word of the text. The lines stay as the
    # author wrote them.
    write_note(tmp_path, 'a.yaml', md_note(
        'Read [the upgrade\nnotes](https://a.example/up) first.'))
    assert generate(run, tmp_path, 'text') == (
        'MDS\n'
        '---\n'
        '\n'
        '* Read the upgrade\n'
        '  notes [1] first.\n'
        '\n'
        'Links\n'
        '-----\n'
        '\n'
        '[1] https://a.example/up\n')


def test_html_links(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(LINK_NOTE))
    html = Html(generate(run, tmp_path, 'html'))
    assert html.links() == [
        ('https://docs.ceph.com/en/latest/', 'the docs'),
        ('https://tracker.ceph.com/issues/71198', 'https://tracker.ceph.com/issues/71198'),
        ('https://ceph.io/', 'https://ceph.io/'),
        ('mailto:dev@ceph.io', 'the list'),
        ('mailto:dev@ceph.io', 'dev@ceph.io'),
    ]


def test_link_url_with_special_characters(run, tmp_path):
    urls = ['https://a.example/x_', 'https://a.example/a_b*c', 'https://a.example/q?a=1&b=2',
            'https://a.example/p(1)', 'https://a.example/x%20y']
    text = ' and '.join(f'[link {i}]({url})' for i, url in enumerate(urls)) + \
        ' and [https://a.example/auto_](https://a.example/auto_).'
    path = write_note(tmp_path, 'a.yaml', md_note(text))
    status, _, err = run('check', path)
    assert status == 0, err
    html = Html(generate(run, tmp_path, 'html'))
    assert [href for href, _ in html.links()] == urls + ['https://a.example/auto_']
    out = generate(run, tmp_path, 'text')
    for i in range(len(urls)):
        assert f'link {i} [{i + 1}]' in words(out)
    assert links_section(out) == [f'[{i}] {url}' for i, url in enumerate(urls, 1)]


def test_url_link_after_double_colon(run, tmp_path):
    # docutils can find a different URL in a text, so the script never writes
    # a URL alone.
    url = 'https://tracker.ceph.com/issues/71198'
    write_note(tmp_path, 'a.yaml', md_note(
        f'The type std::string is used.\nSee [{url}]({url}).'))
    status, _, err = run('check', tmp_path)
    assert status == 0, err
    assert Html(generate(run, tmp_path, 'html')).links() == [(url, url)]
    assert words(generate(run, tmp_path, 'text')) == \
        f'MDS --- * The type std::string is used. See {url}.'


# Each kind of link, and the URL and the text that a reader sees.
LINK_KINDS = {
    'inline': ('[the docs](https://a.example/docs)', 'https://a.example/docs', 'the docs'),
    'text-is-url': ('[https://a.example/y](https://a.example/y)', 'https://a.example/y',
                    'https://a.example/y'),
    'text-is-other-url': ('[https://a.example/shown](https://a.example/real)',
                          'https://a.example/real', 'https://a.example/shown'),
    'mailto-link': ('[mail](mailto:dev@ceph.io)', 'mailto:dev@ceph.io', 'mail'),
    'mailto-text-is-address': ('[dev@ceph.io](mailto:dev@ceph.io)', 'mailto:dev@ceph.io',
                               'dev@ceph.io'),
    'http': ('[site](http://a.example)', 'http://a.example', 'site'),
    'url-with-underscore-end': ('[x](https://a.example/x_)', 'https://a.example/x_', 'x'),
    'url-with-star': ('[x](https://a.example/a*b*c)', 'https://a.example/a*b*c', 'x'),
    'url-with-parentheses': ('[x](https://a.example/p(1))', 'https://a.example/p(1)', 'x'),
    'url-with-query': ('[x](https://a.example/q?a=1&b=2)', 'https://a.example/q?a=1&b=2',
                       'x'),
    'url-with-encoded-space': ('[x](https://a.example/a%20b)', 'https://a.example/a%20b', 'x'),
    'url-with-angle-in-text': ('[a \\<b\\>](https://a.example/w)', 'https://a.example/w',
                               'a <b>'),
    'link-before-text': ('[https://a.example/t](https://a.example/t)text',
                         'https://a.example/t', 'https://a.example/t'),
    'link-after-text': ('text[https://a.example/u](https://a.example/u)',
                        'https://a.example/u', 'https://a.example/u'),
}


@pytest.mark.parametrize('markdown,url,text', LINK_KINDS.values(), ids=LINK_KINDS.keys())
def test_link_kinds(run, tmp_path, markdown, url, text):
    path = write_note(tmp_path, 'a.yaml', md_note(f'Before {markdown} after.'))
    status, _, err = run('check', path)
    assert status == 0, err
    html = Html(generate(run, tmp_path, 'html'))
    assert html.links() == [(url, text)]
    out = generate(run, tmp_path, 'text')
    if url in (text, 'mailto:' + text):
        assert text in words(out)
        assert links_section(out) is None
    else:
        assert f'{text} [1]' in words(out)
        assert links_section(out) == [f'[1] {url}']
    # Each link is an embedded URI with an anonymous reference.
    assert generate(run, tmp_path).count('>`__') == 1


def test_code_span_keeps_line_end_in_rst(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note('Run `ceph fs\nls` now.'))
    assert generate(run, tmp_path) == 'MDS\n---\n\n* Run ``ceph fs\n  ls`` now.\n'


def test_url_link_followed_by_letter(run, tmp_path):
    write_note(tmp_path, 'a.yaml',
               md_note('See [https://a.example/x](https://a.example/x)y and more.'))
    html = Html(generate(run, tmp_path, 'html'))
    assert html.links() == [('https://a.example/x', 'https://a.example/x')]
    assert html.tags('li')[0]['text'] == 'See https://a.example/xy and more.'


CODE_NOTE = '''\
First paragraph.

```
ceph osd dump
  --format json

ceph osd tree
```

- item with code:

      indented code in an item'''


def test_text_code_blocks(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(CODE_NOTE))
    out = generate(run, tmp_path, 'text')
    lines = out.split('\n')
    start = lines.index('      ceph osd dump')
    assert lines[start:start + 4] == ['      ceph osd dump', '        --format json', '',
                                      '      ceph osd tree']
    # Two spaces for the note, two for the list item, four for the code block.
    assert '        indented code in an item' in lines
    assert '`' not in out and '::' not in out


def test_html_code_blocks(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(CODE_NOTE))
    html = Html(generate(run, tmp_path, 'html'))
    assert html.code_blocks() == ['ceph osd dump\n  --format json\n\nceph osd tree',
                                  'indented code in an item']


LIST_NOTE = '''\
Lists:

- one
- two
  - two a
    1. deep
- three

5. five
6. six

1) first
2) second'''


def test_text_lists(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(LIST_NOTE))
    lines = [line for line in generate(run, tmp_path, 'text').split('\n') if line]
    assert lines == ['MDS', '---', '* Lists:', '  * one', '  * two', '    * two a',
                     '      1. deep', '  * three', '  5. five', '  6. six',
                     '  1. first', '  2. second']


def test_html_lists(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(LIST_NOTE))
    html = Html(generate(run, tmp_path, 'html'))
    ordered = html.tags('ol')
    assert [e['attrs'].get('start', '1') for e in ordered] == ['1', '5', '1']
    assert [e['parents'].count('ul') for e in ordered] == [3, 1, 1]
    assert [e['text'] for e in ordered] == ['deep', 'five six', 'first second']
    assert [(e['text'], e['parents'].count('ul')) for e in html.tags('ul')] == [
        ('Lists: one two two a deep three five six first second', 0),
        ('one two two a deep three', 1),
        ('two a deep', 2)]
    assert [e['text'] for e in html.tags('li')] == [
        'Lists: one two two a deep three five six first second', 'one', 'two two a deep',
        'two a deep', 'deep', 'three', 'five', 'six', 'first', 'second']


def test_text_markup(run, note_set):
    # A code span keeps its single backquotes. No other markup stays.
    out = generate(run, note_set, 'text')
    assert out.count('`') == 2
    assert '**' not in out
    assert '*emphasis*' not in out
    assert '::' not in out
    assert 'emphasis, strong emphasis and `a code span`.' in words(out)
    assert 'MDS: A highlighted MDS note.' in words(out)


def test_text_code_span_with_backquotes(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note('Run `ceph osd pool set` and ``a`b`` now.'))
    assert generate(run, tmp_path, 'text') == \
        'MDS\n---\n\n* Run `ceph osd pool set` and `a`b` now.\n'


def test_text_titles(run, note_set):
    out = generate(run, note_set, 'text')
    assert titles(out) == ['Highlights', 'cephfs-top tool', 'MDS', 'RGW', 'Links']


def test_text_bullet_indentation(run, note_set):
    out = generate(run, note_set, 'text')
    notes = out[:out.index('\nLinks\n')]
    headings = set(titles(notes))
    for line in notes.split('\n'):
        if line and line not in headings and set(line) != {'-'}:
            assert line.startswith(('* ', '  ')), line
    assert links_section(out) == ['[1] https://docs.ceph.com/en/latest/',
                                  '[2] https://tracker.ceph.com/issues/71198']


def test_html_fragment(run, note_set):
    out = generate(run, note_set, 'html')
    for element in ('<html', '<head', '<body', '<!DOCTYPE'):
        assert element not in out
    html = Html(out)
    assert html.headings() == ['Highlights', 'cephfs-top tool', 'MDS', 'RGW']
    assert html.inline() == [('strong', 'MDS:'), ('strong', 'RGW:'), ('em', 'emphasis'),
                             ('strong', 'strong emphasis'), ('code', 'a code span')]


# --------------------------------------------------------------------------
# Highlights
# --------------------------------------------------------------------------

HIGHLIGHT_A = '''\
release-notes:
  section:
    rgw:
      notes:
        - {text: H-rgw-a, highlight: true}
        - Normal rgw.
    mds:
      notes:
        - {text: H-mds-a1, highlight: true}
        - Normal mds a.
        - {text: H-mds-a2, highlight: true}
'''

HIGHLIGHT_B = '''\
release-notes:
  section:
    mds:
      notes:
        - {text: H-mds-b, highlight: true}
        - {text: Normal mds b., highlight: false}
    cephfs:
      notes:
        - {text: H-cephfs-b, highlight: true}
'''


@pytest.fixture
def highlight_set(tmp_path):
    write_note(tmp_path, 'b.yaml', HIGHLIGHT_B)
    write_note(tmp_path, 'a.yaml', HIGHLIGHT_A)
    return tmp_path


def test_highlights_rst(run, highlight_set):
    assert generate(run, highlight_set) == '''\
Highlights
----------

* **CephFS:** H-cephfs-b

* **MDS:** H-mds-a1

* **MDS:** H-mds-a2

* **MDS:** H-mds-b

* **RGW:** H-rgw-a

MDS
---

* Normal mds a.

* Normal mds b.

RGW
---

* Normal rgw.
'''


def test_highlights_text(run, highlight_set):
    out = generate(run, highlight_set, 'text')
    assert titles(out) == ['Highlights', 'MDS', 'RGW']
    assert [line for line in out.split('\n') if line.startswith('* ')] == [
        '* CephFS: H-cephfs-b', '* MDS: H-mds-a1', '* MDS: H-mds-a2', '* MDS: H-mds-b',
        '* RGW: H-rgw-a', '* Normal mds a.', '* Normal mds b.', '* Normal rgw.']


def test_highlights_md(run, highlight_set):
    out = generate(run, highlight_set, 'md')
    assert [line for line in out.split('\n') if line.startswith('## ')] == [
        '## Highlights', '## MDS', '## RGW']
    assert out.count('H-mds-b') == 1
    assert '* **CephFS:** H-cephfs-b' in out.split('\n')


def test_highlights_html(run, highlight_set):
    html = Html(generate(run, highlight_set, 'html'))
    assert html.headings() == ['Highlights', 'MDS', 'RGW']
    assert [e['text'] for e in html.tags('li')][:2] == ['CephFS: H-cephfs-b', 'MDS: H-mds-a1']


def test_no_highlights_section_without_highlight(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('[{text: One., highlight: false}, Two.]'))
    for fmt in ('rst', 'text'):
        assert 'Highlights' not in generate(run, tmp_path, fmt)


def test_highlight_with_blocks(run, tmp_path):
    write_note(tmp_path, 'a.yaml', md_note(
        [{'text': 'Highlighted with a list:\n\n- one\n- two', 'highlight': True}]))
    out = generate(run, tmp_path, 'text')
    assert [line for line in out.split('\n') if line] == [
        'Highlights', '----------', '* MDS: Highlighted with a list:', '  * one', '  * two']


# --------------------------------------------------------------------------
# Validation of directories and sets
# --------------------------------------------------------------------------

def test_check_directory_with_merged_note_file(run, tmp_path):
    # A directory of note files must not hold a merged note file. The same
    # file is valid as a path.
    write_note(tmp_path / 'next', 'a.yaml', note('One.'))
    merged = write_note(tmp_path / 'next', 'v1.0.0.yaml', merged_file(
        {'mds': {'name': 'MDS', 'notes': ['Two.']}}))
    status, _, err = run('check', tmp_path / 'next')
    assert status == 1
    assert str(merged) in err
    assert 'merged' in err
    status, _, err = run('check', merged)
    assert status == 0, err
    status, _, err = run('check', merged, tmp_path / 'next' / 'a.yaml')
    assert status == 0, err
    # A file in a directory is a note file, also when it is a path too.
    status, _, err = run('check', merged, tmp_path / 'next')
    assert status == 1
    assert str(merged) in err


def test_check_note_file_with_version_in_directory(run, tmp_path):
    # A file with the key "version" is a merged note file.
    path = write_note(tmp_path, 'a.yaml', 'release-notes:\n  version: v1.0.0\n'
                      '  section:\n    mds:\n      notes: x\n')
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(path) in err
    assert 'merged' in err


def test_check_directory_with_txt_file(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    bad = write_note(tmp_path, 'b.txt', note('Two.'))
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(bad) in err


def test_check_directory_with_subdirectory(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    write_note(tmp_path / 'sub', 'b.yaml', note('Two.'))
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(tmp_path / 'sub') in err


def test_check_directory_with_note_name(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    (tmp_path / 'x.yaml').mkdir()
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(tmp_path / 'x.yaml') in err


def test_check_directory_with_gitignore(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    write_note(tmp_path, '.gitignore', '')
    status, _, err = run('check', tmp_path)
    assert status == 0, err


def test_check_missing_path(run, tmp_path):
    missing = tmp_path / 'missing.yaml'
    status, _, err = run('check', missing)
    assert status == 1
    assert str(missing) in err


@pytest.mark.parametrize('name', ['note.txt', 'note.rst', 'note', 'note.yaml.orig', 'note.md'])
def test_check_file_with_wrong_extension(run, tmp_path, name):
    path = write_note(tmp_path, name, note('One.'))
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err


# Symbolic links

def test_check_symlink_to_note_in_directory(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    link = tmp_path / 'b.yaml'
    symlink_or_skip(link, 'a.yaml')
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(link) in err


def test_check_symlink_to_outside_file(run, tmp_path):
    outside = write_note(tmp_path / 'outside', 'x.yaml', note('Outside.'))
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    link = source / 'b.yaml'
    symlink_or_skip(link, outside)
    status, _, err = run('check', source)
    assert status == 1
    assert str(link) in err


def test_check_path_is_symlink_to_file(run, tmp_path):
    target = write_note(tmp_path, 'a.yaml', note('One.'))
    link = tmp_path / 'link.yaml'
    symlink_or_skip(link, target)
    status, _, err = run('check', link)
    assert status == 1
    assert str(link) in err


def test_check_path_is_symlink_to_directory(run, tmp_path):
    write_note(tmp_path / 'next', 'a.yaml', note('One.'))
    link = tmp_path / 'link'
    symlink_or_skip(link, tmp_path / 'next')
    status, _, err = run('check', link)
    assert status == 0, err


# --------------------------------------------------------------------------
# check
# --------------------------------------------------------------------------

def test_check_paths_are_one_set(run, tmp_path):
    a = write_note(tmp_path / 'one', 'a.yaml', note('One.'))
    b = write_note(tmp_path / 'two', 'b.yaml', md_note('Text.\n\n# Heading'))
    c = write_note(tmp_path / 'three', 'c.yml', note('Three.'))
    for args in ([a], [a, c], [tmp_path / 'one', tmp_path / 'three']):
        status, out, err = run('check', *args)
        assert status == 0, err
        assert f'{len(args)} note file' in out
    for args in ([b], [a, b], [tmp_path / 'one', b], [a, tmp_path / 'two', c]):
        status, _, err = run('check', *args)
        assert status == 1
        assert str(b) in err


def test_check_empty_directory(run, tmp_path):
    status, _, err = run('check', tmp_path)
    assert status == 0, err


def test_check_only_gitignore(run, tmp_path):
    write_note(tmp_path, '.gitignore', '')
    status, _, err = run('check', tmp_path)
    assert status == 0, err


def test_check_errors_go_to_stderr(run, tmp_path):
    bad = write_note(tmp_path, 'bad.yaml', SCHEMA_ERRORS['notes-missing'])
    status, out, err = run('check', bad)
    assert status == 1
    assert str(bad) in err
    assert str(bad) not in out


def test_check_same_path_two_times(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    bad = write_note(tmp_path, 'b.txt', note('Two.'))
    status, _, err = run('check', tmp_path, tmp_path)
    assert status == 1
    assert err.count(str(bad)) == 1, err


def test_check_same_file_two_times(run, tmp_path):
    bad = _error_note(tmp_path, 'Text.\n\n# Heading')
    status, _, err = run('check', bad, bad)
    assert status == 1
    assert err.count(str(bad)) == 1, err


@pytest.mark.parametrize('kind', ['wrong-extension', 'missing', 'symlink-to-file',
                                  'not-a-file'])
def test_check_same_bad_path_two_times(run, tmp_path, kind):
    # Each of these paths is an error by itself. The command must report the
    # error one time, also when the path is given two times.
    good = write_note(tmp_path, 'good.yaml', note('One.'))
    if kind == 'wrong-extension':
        bad = write_note(tmp_path, 'b.txt', note('Two.'))
    elif kind == 'missing':
        bad = tmp_path / 'missing.yaml'
    elif kind == 'symlink-to-file':
        bad = tmp_path / 'link.yaml'
        symlink_or_skip(bad, good)
    else:
        fifo = getattr(os, 'mkfifo', None)
        if fifo is None:
            pytest.skip('no mkfifo')
        bad = tmp_path / 'fifo.yaml'
        fifo(bad)
    status, _, err = run('check', bad, good, bad)
    assert status == 1
    assert err.count(str(bad)) == 1, err


@pytest.fixture
def script_copy(tmp_path, capsys, monkeypatch):
    """Copy the script to a temporary directory with its own "next" and
    "release" directories, and change to a different current directory.
    The current directory also has "next" and "release" directories.
    """
    tool = tmp_path / 'tool'
    (tool / 'release').mkdir(parents=True)
    write_note(tool / 'next', '.gitignore', '')
    write_note(tool / 'next', 'a.yaml', note('Note in the tool directory.'))
    write_sections(tool / 'sections.yaml', {'mds': 'MDS'})
    shutil.copy(SCRIPT_PATH, tool / 'generate-release-doc.py')
    module = load_script(tool / 'generate-release-doc.py', 'generate_release_doc_copy')
    cwd = tmp_path / 'cwd'
    (cwd / 'release').mkdir(parents=True)
    write_note(cwd / 'next', 'bad.yaml', SCHEMA_ERRORS['notes-missing'])
    write_sections(cwd / 'sections.yaml', {'mds': 'Title in the current directory'})
    monkeypatch.chdir(cwd)
    return tool, cwd, make_runner(module, capsys)


def test_check_default_directory(script_copy):
    tool, _, run_copy = script_copy
    status, out, err = run_copy('check')
    assert status == 0, err
    assert 'bad.yaml' not in out + err
    (tool / 'next' / 'b.txt').write_text('not a note\n')
    status, _, err = run_copy('check')
    assert status == 1
    assert str(tool / 'next' / 'b.txt') in err


def test_check_default_section_list(script_copy):
    tool, _, run_copy = script_copy
    (tool / 'sections.yaml').unlink()
    status, _, err = run_copy('check')
    assert status == 1
    assert str(tool / 'sections.yaml') in err


def test_generate_default_directory(script_copy):
    _, _, run_copy = script_copy
    status, out, err = run_copy('generate')
    assert status == 0, err
    assert out == 'MDS\n---\n\n* Note in the tool directory.\n'


def test_release_default_directories(script_copy):
    tool, cwd, run_copy = script_copy
    status, _, err = run_copy('release', 'v1.2.3')
    assert status == 0, err
    release_dir = tool / 'release'
    assert sorted(p.name for p in release_dir.iterdir()) == ['v1.2.3.yaml']
    status, out, err = run_copy('generate', release_dir / 'v1.2.3.yaml')
    assert status == 0, err
    assert out == 'MDS\n---\n\n* Note in the tool directory.\n'
    assert sorted(p.name for p in (tool / 'next').iterdir()) == ['.gitignore']
    assert list((cwd / 'release').iterdir()) == []
    assert (cwd / 'next' / 'bad.yaml').exists()


# --------------------------------------------------------------------------
# generate
# --------------------------------------------------------------------------

@pytest.mark.parametrize('args', [[], ['-f', 'rst'], ['--format', 'rst']])
def test_generate_rst_to_stdout(run, note_set, args):
    status, out, err = run('generate', note_set, *args)
    assert status == 0, err
    assert out == EXPECTED_RST


@pytest.mark.parametrize('option', ['-o', '--output'])
def test_generate_to_file(run, note_set, tmp_path, option):
    output = tmp_path / 'out.rst'
    status, out, err = run('generate', note_set, option, output)
    assert status == 0, err
    assert output.read_text(encoding='utf-8') == EXPECTED_RST
    assert out == ''


@pytest.mark.parametrize('fmt', FORMATS)
def test_generate_to_file_same_as_stdout(run, note_set, tmp_path, fmt):
    output = tmp_path / 'out'
    out = generate(run, note_set, fmt)
    status, _, err = run('generate', note_set, '-f', fmt, '-o', output)
    assert status == 0, err
    assert output.read_bytes() == out.encode('utf-8')


def test_generate_one_file(run, tmp_path):
    a = write_note(tmp_path, 'a.yaml', note('One.'))
    write_note(tmp_path, 'b.yaml', note('Two.'))
    for fmt in FORMATS:
        out = generate(run, a, fmt)
        assert 'One.' in out
        assert 'Two.' not in out
    assert generate(run, a) == 'MDS\n---\n\n* One.\n'


@pytest.mark.parametrize('name', ['note.txt', 'note'])
def test_generate_one_file_wrong_extension(run, tmp_path, name):
    path = write_note(tmp_path, name, note('One.'))
    output = tmp_path / 'out'
    status, out, err = run('generate', path, '-o', output)
    assert status == 1
    assert out == ''
    assert str(path) in err
    assert not output.exists()


def test_generate_one_file_symlink(run, tmp_path):
    target = write_note(tmp_path, 'a.yaml', note('One.'))
    link = tmp_path / 'link.yaml'
    symlink_or_skip(link, target)
    status, out, err = run('generate', link)
    assert status == 1
    assert out == ''
    assert str(link) in err


INVALID_SOURCES = {
    'schema-error': SCHEMA_ERRORS['notes-missing'],
    'markdown-error': md_note('Text.\n\n# Heading'),
}


@pytest.mark.parametrize('fmt', FORMATS)
@pytest.mark.parametrize('text', INVALID_SOURCES.values(), ids=INVALID_SOURCES.keys())
@pytest.mark.parametrize('as_file', [False, True], ids=['directory', 'file'])
def test_generate_invalid_source_creates_no_file(run, tmp_path, fmt, text, as_file):
    source = tmp_path / 'next'
    path = write_note(source, 'bad.yaml', text)
    if as_file:
        source = path
    output = tmp_path / 'out'
    status, out, err = run('generate', source, '-f', fmt, '-o', output)
    assert status == 1
    assert str(path) in err
    assert out == ''
    assert not output.exists()
    status, out, err = run('generate', source, '-f', fmt)
    assert status == 1
    assert out == ''


@pytest.mark.parametrize('as_file', [False, True], ids=['directory', 'file'])
def test_generate_invalid_source_keeps_existing_file(run, tmp_path, as_file):
    source = tmp_path / 'next'
    path = write_note(source, 'a.yaml', md_note('See ![x](https://a.example/x.png).'))
    if as_file:
        source = path
    output = tmp_path / 'out.rst'
    output.write_text('old content\n')
    status, _, err = run('generate', source, '--output', output)
    assert status == 1
    assert err
    assert output.read_text() == 'old content\n'


def test_generate_section_key_not_in_list_keeps_existing_file(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    write_note(source, 'b.yaml', md_note('Two.', key='osd'))
    output = tmp_path / 'out.rst'
    output.write_text('old content\n')
    status, _, err = run('generate', source, '--output', output)
    assert status == 1
    assert err
    assert output.read_text() == 'old content\n'


@pytest.mark.parametrize('fmt', FORMATS)
def test_generate_no_note(run, tmp_path, fmt):
    write_note(tmp_path, '.gitignore', '')
    status, out, err = run('generate', tmp_path, '-f', fmt)
    assert status == 0, err
    assert out == ''
    output = tmp_path / 'out'
    status, _, err = run('generate', tmp_path, '-f', fmt, '-o', output)
    assert status == 0, err
    assert output.read_bytes() == b''


def test_generate_missing_source(run, tmp_path):
    status, out, err = run('generate', tmp_path / 'missing')
    assert status == 1
    assert out == ''
    assert str(tmp_path / 'missing') in err


@pytest.mark.parametrize('fmt', ['pdf', 'RST', 'markdown', 'MD'])
def test_generate_unknown_format(run, note_set, fmt):
    with pytest.raises(SystemExit) as info:
        run('generate', note_set, '-f', fmt)
    assert info.value.code == 2


# --------------------------------------------------------------------------
# release
# --------------------------------------------------------------------------

def test_release(run, note_set, tmp_path):
    expected = generate(run, note_set)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v22.2.0', '--source-dir', note_set,
                           '--release-dir', release_dir)
    assert status == 0, err
    merged = release_dir / 'v22.2.0.yaml'
    assert generate(run, merged) == expected
    assert str(merged) in out
    assert f'Deleted 2 note files from {note_set}.' in out
    assert 'git' in out
    assert sorted(p.name for p in note_set.iterdir()) == ['.gitignore']
    # The command writes only the merged note file.
    assert sorted(p.name for p in release_dir.iterdir()) == ['v22.2.0.yaml']


def test_release_keeps_other_files(run, note_set, tmp_path):
    release_dir = tmp_path / 'release'
    write_note(release_dir, '.gitignore', '')
    old = write_note(release_dir, 'v21.2.0.rst', 'old release\n')
    old_yaml = write_note(release_dir, 'v21.2.0.yaml', 'old yaml\n')
    status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                         '--release-dir', release_dir)
    assert status == 0, err
    assert old.read_text() == 'old release\n'
    assert old_yaml.read_text() == 'old yaml\n'
    assert (release_dir / '.gitignore').exists()
    assert (note_set / '.gitignore').exists()
    assert generate(run, release_dir / 'v22.2.0.yaml') == EXPECTED_RST


def test_release_existing_file(run, note_set, tmp_path):
    existing = 'v22.2.0.yaml'
    release_dir = tmp_path / 'release'
    path = write_note(release_dir, existing, 'existing\n')
    before = sorted(p.name for p in note_set.iterdir())
    status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                         '--release-dir', release_dir)
    assert status == 1
    assert err
    assert path.read_text() == 'existing\n'
    assert [p.name for p in release_dir.iterdir()] == [existing]
    assert sorted(p.name for p in note_set.iterdir()) == before


def test_release_invalid_set(run, note_set, tmp_path):
    write_note(note_set, 'z-bad.yaml', md_note('Text.\n\n> quote'))
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    before = sorted(p.name for p in note_set.iterdir())
    status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                         '--release-dir', release_dir)
    assert status == 1
    assert err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in note_set.iterdir()) == before


def test_release_directory_not_valid(run, note_set, tmp_path):
    write_note(note_set, 'README', 'not a note\n')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    before = sorted(p.name for p in note_set.iterdir())
    status, _, _ = run('release', 'v22.2.0', '--source-dir', note_set,
                       '--release-dir', release_dir)
    assert status == 1
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in note_set.iterdir()) == before


def test_release_symlink_in_source_dir(run, tmp_path):
    target = write_note(tmp_path / 'outside', 'x.yaml', note('Outside.'))
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    symlink_or_skip(source / 'b.yaml', target)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 1
    assert err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'b.yaml']
    assert target.read_text() == note('Outside.')


def test_release_no_note(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, '.gitignore', '')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v22.2.0', '--source-dir', source,
                           '--release-dir', release_dir)
    assert status == 0, err
    assert out + err
    assert list(release_dir.iterdir()) == []
    assert (source / '.gitignore').exists()


@pytest.mark.parametrize('version', ['22.2.0', 'v22.2', 'v22.2.0-rc1', 'vX.Y.Z', 'v22.2.0.1',
                                     'V22.2.0', '', 'v22.2.0\n', 'v22..0'])
def test_release_bad_version(run, note_set, tmp_path, version):
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    with pytest.raises(SystemExit) as info:
        run('release', version, '--source-dir', note_set, '--release-dir', release_dir)
    assert info.value.code == 2
    assert list(release_dir.iterdir()) == []
    assert len(list(note_set.iterdir())) == 3


def test_release_missing_release_dir(run, note_set, tmp_path):
    release_dir = tmp_path / 'release'
    status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                         '--release-dir', release_dir)
    assert status == 1
    assert err
    assert not release_dir.exists()
    assert len(list(note_set.iterdir())) == 3


def test_release_missing_source_dir(run, tmp_path):
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v22.2.0', '--source-dir', tmp_path / 'missing',
                         '--release-dir', release_dir)
    assert status == 1
    assert err
    assert not (tmp_path / 'missing').exists()
    assert list(release_dir.iterdir()) == []


RELEASE_WRAPPER = '''\
import resource
import runpy
import sys

limit = int(sys.argv[1])
resource.setrlimit(resource.RLIMIT_FSIZE, (limit, resource.getrlimit(resource.RLIMIT_FSIZE)[1]))
sys.argv = sys.argv[2:]
runpy.run_path(sys.argv[0], run_name='__main__')
'''

def test_release_write_fails(run, tmp_path, sections_file):
    # Limit the file size, so the write of the release file fails after the
    # script created the file. Python ignores the signal SIGXFSZ.
    resource = pytest.importorskip('resource')
    if not hasattr(resource, 'RLIMIT_FSIZE'):
        pytest.skip('no RLIMIT_FSIZE')
    text = note('"' + 'Long note text. ' * 100 + '"')
    # Find the size of the file with a release in a different directory.
    probe_source = tmp_path / 'probe-next'
    write_note(probe_source, 'a.yaml', text)
    probe_release = tmp_path / 'probe-release'
    probe_release.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', probe_source,
                         '--release-dir', probe_release)
    assert status == 0, err
    limit = (probe_release / 'v1.2.0.yaml').stat().st_size // 2

    source = tmp_path / 'next'
    write_note(source, 'a.yaml', text)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    result = subprocess.run([sys.executable, '-c', RELEASE_WRAPPER, str(limit), str(SCRIPT_PATH),
                             'release', 'v1.2.0', '--source-dir', str(source), '--release-dir',
                             str(release_dir), '--sections', str(sections_file)],
                            capture_output=True, text=True, env=script_env(), check=False)
    assert result.returncode == 1, result.stderr
    assert 'Traceback' not in result.stderr
    assert list(release_dir.iterdir()) == []
    assert (source / 'a.yaml').read_text() == text


def test_release_second_run(run, note_set, tmp_path):
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                         '--release-dir', release_dir)
    assert status == 0, err
    files = {p.name: p.read_bytes() for p in release_dir.iterdir()}
    assert sorted(files) == ['v22.2.0.yaml']
    status, out, err = run('release', 'v22.2.0', '--source-dir', note_set,
                           '--release-dir', release_dir)
    assert status == 0, err
    assert out + err
    assert {p.name: p.read_bytes() for p in release_dir.iterdir()} == files


@pytest.mark.parametrize('existing', [['v22.2.0.yaml'], ['v21.2.0.yaml', 'v22.2.0.yaml']])
def test_release_no_note_with_existing_files(run, tmp_path, existing):
    source = tmp_path / 'next'
    write_note(source, '.gitignore', '')
    release_dir = tmp_path / 'release'
    for name in existing:
        write_note(release_dir, name, 'existing\n')
    status, _, err = run('release', 'v22.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 0, err
    assert sorted(p.name for p in release_dir.iterdir()) == existing
    assert all((release_dir / name).read_text() == 'existing\n' for name in existing)


INTERRUPT_WRAPPER = '''\
import builtins
import functools
import io
import os
import runpy
import sys

real_open = io.open
point, name, release_dir = sys.argv[1:4]
error = getattr(builtins, name)
count = [0]


class Writer:
    """A file that stops in its first write, after it wrote a part of the data."""

    def __init__(self, f):
        self.f = f

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return self.f.__exit__(*args)

    def write(self, data):
        self.f.write(data[:10])
        self.f.flush()
        raise error('interrupted by the test')

    def __getattr__(self, attr):
        return getattr(self.f, attr)


def fake_open(file, mode='r', *args, **kwargs):
    writes = any(c in mode for c in 'wxa+')
    if writes and os.path.dirname(os.path.abspath(file)) == release_dir:
        count[0] += 1
        if point == f'open-{count[0]}':
            raise error('interrupted by the test')
        if point == f'write-{count[0]}':
            return Writer(real_open(file, mode, *args, **kwargs))
    return real_open(file, mode, *args, **kwargs)


# Python 3.10 pathlib keeps io.open as a class attribute of its accessor,
# when the script imports pathlib. A plain function there becomes a method,
# and gets the Path object as its first argument. A partial object does not
# become a method.
builtins.open = io.open = functools.partial(fake_open)
sys.argv = sys.argv[4:]
runpy.run_path(sys.argv[0], run_name='__main__')
'''


@pytest.mark.parametrize('point', ['open-1', 'write-1'])
@pytest.mark.parametrize('error', ['KeyboardInterrupt', 'MemoryError', 'SystemExit'])
def test_release_interrupted(tmp_path, note_set, sections_file, point, error):
    release_dir = tmp_path / 'release'
    write_note(release_dir, '.gitignore', '')
    before = {p.name: p.read_bytes() for p in note_set.iterdir()}
    result = subprocess.run([sys.executable, '-c', INTERRUPT_WRAPPER, point, error,
                             str(release_dir.resolve()), str(SCRIPT_PATH), 'release',
                             'v22.2.0', '--source-dir', str(note_set), '--release-dir',
                             str(release_dir), '--sections', str(sections_file)],
                            capture_output=True, text=True, env=script_env(), check=False)
    assert result.returncode != 0
    assert 'interrupted by the test' in result.stderr
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']
    assert {p.name: p.read_bytes() for p in note_set.iterdir()} == before


def test_release_deletion_fails(run, note_set, tmp_path):
    if hasattr(os, 'geteuid') and os.geteuid() == 0:
        pytest.skip('root can delete each file')
    expected = generate(run, note_set)
    notes = sorted(p for p in note_set.iterdir() if p.name != '.gitignore')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    note_set.chmod(0o555)
    try:
        status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                             '--release-dir', release_dir)
        assert status == 1
        for path in notes:
            assert path.exists()
            assert str(path) in err
        assert 'Traceback' not in err
        # The release file is complete.
        merged = release_dir / 'v22.2.0.yaml'
        data = merged.read_bytes()
        status, out, err = run('generate', merged)
        assert status == 0, err
        assert out == expected
        # A second run finds the notes and the release file.
        status, _, err = run('release', 'v22.2.0', '--source-dir', note_set,
                             '--release-dir', release_dir)
        assert status == 1
        assert merged.read_bytes() == data
        assert [p.name for p in release_dir.iterdir()] == ['v22.2.0.yaml']
    finally:
        note_set.chmod(0o755)


# --------------------------------------------------------------------------
# Merged note file
# --------------------------------------------------------------------------

MERGED_A = '''\
release-notes:
  section:
    rgw:
      notes:
        - "  RGW note with white space around it.  "
        - |+
          RGW note with empty lines at its end.


    mds:
      notes:
        - |
          First MDS note.

          ```
          ceph fs ls
          ```
        - highlight: true
          text: |
            Highlighted MDS note with a [link](https://ceph.io).
        - text: Explicit false.
          highlight: false
'''

MERGED_B = '''\
release-notes:
  section:
    mds:
      notes:
        - Second MDS note from b.
    cephfs_top:
      notes:
        highlight: true
        text: "\\n\\nOnly highlighted, with code:\\n\\n```\\ntrailing   \\n```\\n"
    bluestore:
      notes: Single line, 日本.
'''

MERGED_EXPECTED = {
    'bluestore': {'name': 'BlueStore', 'notes': ['Single line, 日本.\n']},
    'cephfs_top': {'name': 'cephfs-top', 'notes': [
        {'highlight': True,
         'text': 'Only highlighted, with code:\n\n```\ntrailing   \n```\n'}]},
    'mds': {'name': 'MDS', 'notes': [
        'First MDS note.\n\n```\nceph fs ls\n```\n',
        {'highlight': True, 'text': 'Highlighted MDS note with a [link](https://ceph.io).\n'},
        'Explicit false.\n',
        'Second MDS note from b.\n']},
    'rgw': {'name': 'RGW', 'notes': ['RGW note with white space around it.\n',
                      'RGW note with empty lines at its end.\n']},
}


@pytest.fixture
def released(run, tmp_path):
    """Release MERGED_A and MERGED_B. Return the merged note file and the
    documents that "generate" gave before the release, one for each format.
    """
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', MERGED_A)
    write_note(source, 'b.yml', MERGED_B)
    write_note(source, '.gitignore', '')
    before = {fmt: generate(run, source, fmt) for fmt in FORMATS}
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v20.2.1', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 0, err
    return release_dir / 'v20.2.1.yaml', before


def test_merged_note_file_is_valid(run, released):
    merged, _ = released
    status, _, err = run('check', merged)
    assert status == 0, err


def test_merged_note_file_content(released):
    merged, _ = released
    data = yaml.safe_load(merged.read_text(encoding='utf-8'))
    assert data == {'release-notes': {'version': 'v20.2.1', 'section': MERGED_EXPECTED}}
    assert list(data['release-notes']) == ['version', 'section']
    assert list(data['release-notes']['section']) == sorted(MERGED_EXPECTED)


def test_merged_note_file_block_scalars(released):
    merged, _ = released
    root = yaml.compose(merged.read_text(encoding='utf-8'))
    content = dict((k.value, v) for k, v in root.value[0][1].value)
    styles = {}
    for _, section in content['section'].value:
        for name_node, value in section.value:
            if name_node.value != 'notes':
                continue
            for item in value.value:
                if isinstance(item, yaml.MappingNode):
                    item = dict((k.value, v) for k, v in item.value)['text']
                styles[item.value] = item.style
    trailing = 'Only highlighted, with code:\n\n```\ntrailing   \n```\n'
    assert styles.pop(trailing) != '|'
    assert styles and all(style == '|' for style in styles.values()), styles


def test_merged_note_file_comment(released):
    merged, _ = released
    lines = merged.read_text(encoding='utf-8').split('\n')
    assert lines[0].startswith('#')
    assert 'generate-release-doc.py release v20.2.1' in lines[0]


@pytest.mark.parametrize('fmt', FORMATS)
def test_merged_note_file_generate_same_bytes(run, released, tmp_path, fmt):
    merged, before = released
    output = tmp_path / 'after'
    status, _, err = run('generate', merged, '-f', fmt, '-o', output)
    assert status == 0, err
    assert output.read_bytes() == before[fmt].encode('utf-8')


def test_merged_note_file_needs_no_section_list(run, released, tmp_path, sections_file):
    # A change of the section list does not change a release.
    merged, before = released
    write_sections(sections_file, {'osd': 'OSD'})
    for fmt in FORMATS:
        assert generate(run, merged, fmt) == before[fmt]
    for fmt in FORMATS:
        assert generate(run, merged, fmt, '--sections', tmp_path / 'missing.yaml') == before[fmt]
    status, _, err = run('check', merged)
    assert status == 0, err


def test_merged_note_file_only_file_of_release(released):
    merged, _ = released
    assert [p.name for p in merged.parent.iterdir()] == ['v20.2.1.yaml']


# Merged note files that a user wrote or changed.

MERGED_VALID = {
    'key-not-in-list': {'osd': {'name': 'OSD', 'notes': ['One.']}},
    'title-different-from-list': {'mds': {'name': 'Metadata Server', 'notes': 'One.'}},
    'highlight': {'mds': {'name': 'MDS', 'notes': [{'text': 'One.', 'highlight': True}]}},
    'title-white-space': {'mds': {'name': '  MDS  ', 'notes': ['One.']}},
}


@pytest.mark.parametrize('sections', MERGED_VALID.values(), ids=MERGED_VALID.keys())
def test_check_merged_note_file_valid(run, tmp_path, sections):
    path = write_note(tmp_path, 'v1.0.0.yaml', merged_file(sections))
    status, _, err = run('check', path)
    assert status == 0, err


def test_merged_note_file_title_from_name(run, tmp_path):
    path = write_note(tmp_path, 'v1.0.0.yaml', merged_file(
        {'osd': {'name': 'Object Storage Daemon', 'notes': ['One.']},
         'mds': {'name': '  Metadata  Server ', 'notes': ['Two.']}}))
    assert generate(run, path) == ('Metadata  Server\n----------------\n\n* Two.\n\n'
                                   'Object Storage Daemon\n---------------------\n\n* One.\n')


MERGED_ERRORS = {
    'name-missing': merged_file({'mds': {'notes': ['One.']}}),
    'name-empty': merged_file({'mds': {'name': '', 'notes': ['One.']}}),
    'name-two-lines': merged_file({'mds': {'name': 'MDS\nDaemon', 'notes': ['One.']}}),
    'name-not-string': merged_file({'mds': {'name': ['MDS'], 'notes': ['One.']}}),
    'name-highlights': merged_file({'mds': {'name': 'highlights', 'notes': ['One.']}}),
    'name-control-character': merged_file({'mds': {'name': 'M\tDS', 'notes': ['One.']}}),
    'unknown-section-key': merged_file({'mds': {'name': 'MDS', 'notes': 'x', 'owner': 'y'}}),
    'section-key-highlights': merged_file({'highlights': {'name': 'X', 'notes': ['One.']}}),
    'section-key-number': 'release-notes:\n  version: v1.0.0\n  section:\n'
                          '    123:\n      name: X\n      notes: x\n',
    'notes-missing': merged_file({'mds': {'name': 'MDS'}}),
    'markdown-error': merged_file({'mds': {'name': 'MDS', 'notes': ['Text.\n\n# Heading']}}),
    'autolink': merged_file({'mds': {'name': 'MDS', 'notes': ['See <https://ceph.io>.']}}),
    'version-short': merged_file({'mds': {'name': 'MDS', 'notes': 'x'}}, version='v1.0'),
    'version-without-v': merged_file({'mds': {'name': 'MDS', 'notes': 'x'}}, version='1.0.0'),
    'version-upper-case': merged_file({'mds': {'name': 'MDS', 'notes': 'x'}}, version='V1.0.0'),
    'version-rc': merged_file({'mds': {'name': 'MDS', 'notes': 'x'}}, version='v1.0.0-rc1'),
    'version-number': 'release-notes:\n  version: 1.0\n  section:\n'
                      '    mds:\n      name: MDS\n      notes: x\n',
    'version-null': 'release-notes:\n  version:\n  section:\n'
                    '    mds:\n      name: MDS\n      notes: x\n',
    'section-missing': 'release-notes:\n  version: v1.0.0\n',
    'unknown-key': 'release-notes:\n  version: v1.0.0\n  owner: x\n  section:\n'
                   '    mds:\n      name: MDS\n      notes: x\n',
}


@pytest.mark.parametrize('text', MERGED_ERRORS.values(), ids=MERGED_ERRORS.keys())
def test_check_merged_note_file_error(run, tmp_path, text):
    path = write_note(tmp_path, 'v1.0.0.yaml', text)
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err
    output = tmp_path / 'out'
    status, out, _ = run('generate', path, '-o', output)
    assert status == 1
    assert out == ''
    assert not output.exists()


def test_check_merged_note_file_name_missing_message(run, tmp_path):
    path = write_note(tmp_path, 'v1.0.0.yaml', MERGED_ERRORS['name-missing'])
    status, _, err = run('check', path)
    assert status == 1
    assert 'name' in err
    assert 'mds' in err


def test_check_merged_note_file_version_from_name(run, tmp_path):
    # A merged note file with the name vX.Y.Z.yaml must have the version
    # vX.Y.Z, for example after a copy of the file of an earlier release.
    text = merged_file({'mds': {'name': 'MDS', 'notes': 'x'}}, version='v1.0.0')
    path = write_note(tmp_path, 'v1.0.1.yaml', text)
    for command in (('check', path), ('generate', path)):
        status, out, err = run(*command)
        assert status == 1
        assert out == ''
        assert str(path) in err
        assert "'v1.0.0'" in err and "'v1.0.1'" in err


@pytest.mark.parametrize('name', ['notes.yaml', 'v1.0.yaml', 'v1.0.1.yml', 'V1.0.1.yaml'])
def test_check_merged_note_file_other_name_has_no_version(run, tmp_path, name):
    path = write_note(tmp_path, name, merged_file({'mds': {'name': 'MDS', 'notes': 'x'}},
                                                  version='v1.0.0'))
    status, _, err = run('check', path)
    assert status == 0, err


def test_check_note_file_name_is_free(run, tmp_path):
    # The rule is only for a merged note file.
    path = write_note(tmp_path, 'v1.0.1.yaml', note('One.'))
    status, _, err = run('check', path)
    assert status == 0, err


def test_release_source_dir_with_merged_note_file(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    merged = write_note(source, 'v1.0.0.yaml', merged_file({'mds': {'name': 'MDS',
                                                                    'notes': 'Two.'}}))
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v2.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 1
    assert str(merged) in err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'v1.0.0.yaml']


# --------------------------------------------------------------------------
# Section list
# --------------------------------------------------------------------------

SECTIONS_ERRORS = {
    'yaml-syntax': 'sections: [\n',
    'empty-file': '',
    'top-level-list': '- sections:\n    mds: MDS\n',
    'top-level-scalar': 'sections\n',
    'second-top-level-key': 'sections:\n  mds: MDS\nother: x\n',
    'other-top-level-key': 'section:\n  mds: MDS\n',
    'sections-null': 'sections:\n',
    'sections-empty': 'sections: {}\n',
    'sections-list': 'sections: [mds]\n',
    'key-upper-case': 'sections:\n  MDS: MDS\n',
    'key-leading-dash': 'sections:\n  "-mds": MDS\n',
    'key-space': 'sections:\n  "m ds": MDS\n',
    'key-number': 'sections:\n  123: Section 123\n',
    'key-highlights': 'sections:\n  highlights: Notable\n',
    'duplicate-key': 'sections:\n  mds: MDS\n  mds: Metadata Server\n',
    'duplicate-top-level-key': 'sections:\n  mds: MDS\nsections:\n  rgw: RGW\n',
    'duplicate-title': 'sections:\n  mds: MDS\n  cephfs: MDS\n',
    'duplicate-title-letter-case': 'sections:\n  mds: MDS\n  cephfs: mds\n',
    'duplicate-title-white-space': 'sections:\n  mds: MDS\n  cephfs: " MDS "\n',
    'title-empty': 'sections:\n  mds: ""\n',
    'title-null': 'sections:\n  mds:\n',
    'title-white-space': 'sections:\n  mds: "   "\n',
    'title-two-lines': 'sections:\n  mds: "MDS\\nDaemon"\n',
    'title-list': 'sections:\n  mds: [MDS]\n',
    'title-mapping': 'sections:\n  mds: {name: MDS}\n',
    'title-number': 'sections:\n  mds: 5\n',
    'title-boolean': 'sections:\n  mds: yes\n',
    'title-highlights': 'sections:\n  mds: Highlights\n',
    'title-highlights-lower-case': 'sections:\n  mds: highlights\n',
    'title-highlights-upper-case': 'sections:\n  mds: HIGHLIGHTS\n',
    'title-highlights-white-space': 'sections:\n  mds: "  hIGHLIGHTS "\n',
    'title-links': 'sections:\n  mds: Links\n',
    'title-links-upper-case': 'sections:\n  mds: " LINKS"\n',
    'title-surrogate': 'sections:\n  mds: "MDS \\ud800"\n',
    'title-date': 'sections:\n  mds: 2025-02-30\n',
    'title-long-integer': 'sections:\n  mds: ' + '1' * 5000 + '\n',
    'nested-too-deep': 'sections: ' + '[' * 3000 + '\n',
}


@pytest.mark.parametrize('text', SECTIONS_ERRORS.values(), ids=SECTIONS_ERRORS.keys())
def test_check_section_list_error(run, tmp_path, sections_file, text):
    sections_file.write_text(text, encoding='utf-8')
    write_note(tmp_path, '.gitignore', '')
    # "check" validates the section list also when there is no note file.
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(sections_file) in err
    assert 'Traceback' not in err
    assert len(err) < 2000


def test_check_section_list_not_utf8(run, tmp_path, sections_file):
    sections_file.write_bytes(b'sections:\n  mds: \xff\n')
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert str(sections_file) in err


def test_check_section_list_duplicate_title_message(run, tmp_path, sections_file):
    sections_file.write_text('sections:\n  mds: MDS\n  cephfs: mds\n', encoding='utf-8')
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert 'sections.cephfs' in err
    assert "'mds'" in err


def test_check_section_list_missing(run, tmp_path):
    missing = tmp_path / 'missing.yaml'
    status, _, err = run('check', '--sections', missing, tmp_path)
    assert status == 1
    assert str(missing) in err


VALID_TITLES = ['Metadata Server', '*MDS* `x` |y| _z_', 'Highlights of MDS', 'My Highlights',
                'cephx', 'CephFS (MDS)', '日本']


@pytest.mark.parametrize('title', VALID_TITLES)
def test_section_list_valid_title(run, tmp_path, sections_file, title):
    write_sections(sections_file, {'mds': title, 'rgw': 'RGW'})
    write_note(tmp_path, 'a.yaml', note('One.'))
    status, _, err = run('check', tmp_path)
    assert status == 0, err
    assert titles(generate(run, tmp_path, 'text')) == [title]
    assert Html(generate(run, tmp_path, 'html')).headings() == [title]
    assert render_md(generate(run, tmp_path, 'md')).headings() == [title]


def test_section_list_title_white_space_removed(run, tmp_path, sections_file):
    write_sections(sections_file, {'mds': '  Metadata  Server  '})
    write_note(tmp_path, 'a.yaml', note('One.'))
    assert generate(run, tmp_path) == 'Metadata  Server\n----------------\n\n* One.\n'


def test_section_list_unused_sections(run, tmp_path):
    # A section of the list without a note is not in the document.
    write_note(tmp_path, 'a.yaml', note('One.'))
    assert titles(generate(run, tmp_path)) == ['MDS']


@pytest.mark.parametrize('problem', ['missing', 'not-valid'])
def test_section_list_error_with_note_files(run, tmp_path, sections_file, problem):
    if problem == 'missing':
        sections_file.unlink()
    else:
        sections_file.write_text('sections: {}\n', encoding='utf-8')
    source = tmp_path / 'next'
    note_path = write_note(source, 'a.yaml', note('One.'))
    status, _, err = run('check', source)
    assert status == 1
    assert str(sections_file) in err
    output = tmp_path / 'out'
    status, out, err = run('generate', source, '-o', output)
    assert status == 1
    assert out == ''
    assert str(sections_file) in err
    assert not output.exists()
    status, out, err = run('generate', note_path)
    assert status == 1
    assert out == ''
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 1
    assert str(sections_file) in err
    assert list(release_dir.iterdir()) == []
    assert note_path.exists()


def test_section_list_read_only_for_note_files(run, tmp_path, sections_file):
    # "generate" and "release" need the section list only for a note file.
    sections_file.unlink()
    source = tmp_path / 'next'
    write_note(source, '.gitignore', '')
    status, out, err = run('generate', source)
    assert status == 0, err
    assert out == ''
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 0, err
    assert list(release_dir.iterdir()) == []


def test_real_section_list_is_valid(run, tmp_path):
    real = SCRIPT_PATH.parent / 'sections.yaml'
    status, _, err = run('check', '--sections', real, tmp_path)
    assert status == 0, err
    lines = real.read_text(encoding='utf-8').split('\n')
    # The file starts with a comment that tells how to add a section.
    assert lines[0].startswith('#')
    assert 'add a section' in ' '.join(line for line in lines if line.startswith('#'))


def test_real_section_list_priorities():
    # "Upgrading" and "Security" come first after "Highlights". The other
    # sections have the default priority.
    data = yaml.safe_load((SCRIPT_PATH.parent / 'sections.yaml').read_text(encoding='utf-8'))
    entries = SCRIPT.parse_sections(data)
    assert entries['upgrade'] == ('Upgrading', 20)
    assert entries['security'] == ('Security', 10)
    assert {key: priority for key, (_, priority) in entries.items() if priority} == {
        'upgrade': 20, 'security': 10}


# --------------------------------------------------------------------------
# Elevated notes
# --------------------------------------------------------------------------

def elevated(text, highlight=False):
    """Return a note with "elevate: true"."""
    data = {'highlight': True} if highlight else {}
    data.update({'elevate': True, 'text': text})
    return data


def test_elevate_comes_first(run, tmp_path):
    # In a section, the notes with "elevate: true" come first, then the
    # other notes. Each group keeps the sort order of the file names, then
    # the order of the notes in each file.
    write_note(tmp_path, 'a.yaml', note('[A1., A2.]'))
    write_note(tmp_path, 'b.yaml', md_note(['B1.', elevated('B2.'), elevated('B3.')]))
    write_note(tmp_path, 'c.yaml', md_note(elevated('C1.')))
    status, _, err = run('check', tmp_path)
    assert status == 0, err
    assert generate(run, tmp_path) == \
        'MDS\n---\n\n* B2.\n\n* B3.\n\n* C1.\n\n* A1.\n\n* A2.\n\n* B1.\n'


def test_elevate_orders_only_its_section(run, tmp_path):
    # "elevate" does not move a note to a different section, and it does
    # not change the order of the sections.
    write_note(tmp_path, 'a.yaml', note_file({'mds': {'notes': 'MDS.'},
                                              'rgw': {'notes': 'RGW a.'}}))
    write_note(tmp_path, 'b.yaml', md_note(elevated('RGW b.'), key='rgw'))
    assert generate(run, tmp_path) == \
        'MDS\n---\n\n* MDS.\n\nRGW\n---\n\n* RGW b.\n\n* RGW a.\n'


@pytest.mark.parametrize('fmt', FORMATS)
def test_elevate_false_is_the_default(run, tmp_path, fmt):
    without = tmp_path / 'without'
    explicit = tmp_path / 'explicit'
    write_note(without, 'a.yaml', note('[One., Two.]'))
    write_note(without, 'b.yaml', note('Three.'))
    write_note(explicit, 'a.yaml', md_note([{'text': 'One.', 'elevate': False}, 'Two.']))
    write_note(explicit, 'b.yaml', md_note({'text': 'Three.', 'elevate': False,
                                            'highlight': False}))
    assert generate(run, explicit, fmt) == generate(run, without, fmt)


def test_elevate_and_highlight(run, tmp_path):
    # A note with both keys is only in Highlights. It comes before the other
    # highlights of its section, also before a highlight of an earlier file.
    write_note(tmp_path, 'a.yaml', md_note([{'highlight': True, 'text': 'Plain highlight.'},
                                            'Plain.']))
    write_note(tmp_path, 'b.yaml', md_note(elevated('Elevated highlight.', highlight=True)))
    status, _, err = run('check', tmp_path)
    assert status == 0, err
    assert generate(run, tmp_path) == (
        'Highlights\n----------\n\n'
        '* **MDS:** Elevated highlight.\n\n'
        '* **MDS:** Plain highlight.\n\n'
        'MDS\n---\n\n* Plain.\n')


@pytest.mark.parametrize('fmt', FORMATS)
def test_elevate_has_no_mark(run, tmp_path, fmt):
    # An elevated note looks like a plain note in the same position.
    elevated_dir = tmp_path / 'elevated'
    plain_dir = tmp_path / 'plain'
    first = 'First with [a link](https://a.example/1).'
    second = 'Second with `code` and *emphasis*.'
    write_note(elevated_dir, 'a.yaml', md_note([first, {'highlight': True, 'text': 'High.'}]))
    write_note(elevated_dir, 'b.yaml', md_note([elevated(second),
                                                elevated('Higher.', highlight=True)]))
    write_note(plain_dir, 'a.yaml', md_note([second, {'highlight': True, 'text': 'Higher.'}]))
    write_note(plain_dir, 'b.yaml', md_note([first, {'highlight': True, 'text': 'High.'}]))
    assert generate(run, elevated_dir, fmt) == generate(run, plain_dir, fmt)


ELEVATE_ERRORS = {
    'string-yes': ('[{text: x, elevate: "yes"}]', "'yes'"),
    'string-true': ('[{text: x, elevate: "true"}]', "'true'"),
    'number': ('[{text: x, elevate: 1}]', '1'),
    'null': ('[{text: x, elevate: null}]', 'None'),
    'list': ('[{text: x, elevate: [true]}]', '[True]'),
}


@pytest.mark.parametrize('body, value', ELEVATE_ERRORS.values(), ids=ELEVATE_ERRORS.keys())
def test_check_elevate_not_bool(run, tmp_path, body, value):
    path = write_note(tmp_path, 'a.yaml', note(body))
    status, _, err = run('check', path)
    assert status == 1
    assert (f'{path}: error: release-notes.section.mds.notes, note 1: elevate must be true'
            f' or false, not {value}\n') in err


def test_check_unknown_note_key_names_elevate(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', note('[{text: x, elevated: true}]'))
    status, _, err = run('check', path)
    assert status == 1
    assert ("release-notes.section.mds.notes, note 1: unknown key 'elevated'; the permitted"
            " keys are 'text', 'highlight', 'elevate'") in err


def test_check_note_type_message_names_elevate(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', note('[42]'))
    status, _, err = run('check', path)
    assert status == 1
    assert ("release-notes.section.mds.notes, note 1: must be a string, or a mapping with the"
            " keys 'text', 'highlight' and 'elevate'") in err


# --------------------------------------------------------------------------
# Section priority
# --------------------------------------------------------------------------

# A section list with the two forms. The key "aa" has the title "Zeta": the
# sections with the same priority are in the sort order of the keys, not of
# the titles.
PRIORITY_SECTIONS = {
    'aa': {'title': 'Zeta'},
    'mds': 'MDS',
    'rgw': 'RGW',
    'security': {'title': 'Security', 'priority': 10},
    'upgrade': {'title': 'Upgrading', 'priority': 20},
    'zz-late': {'title': 'Late', 'priority': -1},
}

PRIORITY_NOTES = {
    'mds': {'notes': ['MDS.', {'highlight': True, 'text': 'MDS highlight.'}]},
    'zz-late': {'notes': 'Late.'},
    'rgw': {'notes': 'RGW.'},
    'security': {'notes': ['Security.', {'highlight': True, 'text': 'Security highlight.'}]},
    'aa': {'notes': 'Zeta.'},
    'upgrade': {'notes': [{'highlight': True, 'text': 'Upgrade highlight.'}, 'Upgrade.']},
}

PRIORITY_EXPECTED_RST = '''\
Highlights
----------

* **Upgrading:** Upgrade highlight.

* **Security:** Security highlight.

* **MDS:** MDS highlight.

Upgrading
---------

* Upgrade.

Security
--------

* Security.

Zeta
----

* Zeta.

MDS
---

* MDS.

RGW
---

* RGW.

Late
----

* Late.
'''

PRIORITY_TITLES = ['Highlights', 'Upgrading', 'Security', 'Zeta', 'MDS', 'RGW', 'Late']


@pytest.fixture
def priority_set(tmp_path, sections_file):
    """Write PRIORITY_SECTIONS to the section list and PRIORITY_NOTES to a
    note directory. Return the directory.
    """
    write_sections(sections_file, PRIORITY_SECTIONS)
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note_file(PRIORITY_NOTES))
    return source


def test_section_priority_order(run, priority_set):
    # "Highlights" first, then the higher priority first. The sections with
    # the same priority are in the sort order of the keys. A negative
    # priority puts a section after the sections with the default priority.
    status, _, err = run('check', priority_set)
    assert status == 0, err
    assert generate(run, priority_set) == PRIORITY_EXPECTED_RST
    assert titles(generate(run, priority_set, 'text')) == PRIORITY_TITLES
    assert Html(generate(run, priority_set, 'html')).headings() == PRIORITY_TITLES
    assert render_md(generate(run, priority_set, 'md')).headings() == PRIORITY_TITLES


def test_section_priority_orders_highlights(run, priority_set):
    # The bullets of Highlights follow the order of the sections.
    text = generate(run, priority_set, 'md')
    positions = [text.index(f'**{title}:**') for title in ('Upgrading', 'Security', 'MDS')]
    assert positions == sorted(positions)


@pytest.mark.parametrize('fmt', FORMATS)
def test_section_list_long_form_without_priority(run, tmp_path, sections_file, fmt):
    # The long form without "priority" is equal to the short form.
    write_note(tmp_path, 'a.yaml', note_file({'rgw': {'notes': 'RGW.'},
                                              'mds': {'notes': 'MDS.'}}))
    write_sections(sections_file, {'mds': 'MDS', 'rgw': 'RGW'})
    short = generate(run, tmp_path, fmt)
    write_sections(sections_file, {'mds': {'title': 'MDS'}, 'rgw': {'title': ' RGW ',
                                                                    'priority': 0}})
    assert generate(run, tmp_path, fmt) == short


def test_section_list_negative_priority(run, tmp_path, sections_file):
    write_sections(sections_file, {'aa': {'title': 'First key', 'priority': -5},
                                   'mds': 'MDS', 'zz': {'title': 'Last key', 'priority': 1}})
    write_note(tmp_path, 'a.yaml', note_file({'aa': {'notes': 'A.'}, 'mds': {'notes': 'M.'},
                                              'zz': {'notes': 'Z.'}}))
    assert titles(generate(run, tmp_path)) == ['Last key', 'MDS', 'First key']


def test_section_priority_from_first_file(tmp_path):
    # In a set of files, the title and the priority of a section key come
    # from the first file that has the key.
    first = SCRIPT.NoteFile('a.yaml', {'mds': SCRIPT.Section('MDS', [], 5)})
    second = SCRIPT.NoteFile('b.yaml', {'mds': SCRIPT.Section('Other', [], -5),
                                        'rgw': SCRIPT.Section('RGW', [], 1)})
    assert SCRIPT.section_order([first, second]) == [('mds', 'MDS', 5), ('rgw', 'RGW', 1)]
    assert SCRIPT.section_order([second, first]) == [('rgw', 'RGW', 1), ('mds', 'Other', -5)]


def test_release_writes_priority_and_elevate(run, priority_set, tmp_path):
    # "release" writes "priority" only when it is not 0, and "elevate"
    # only when it is true. The sections are in the order of the document.
    # The notes keep their source order.
    write_note(priority_set, 'b.yaml', note_file({
        'mds': {'notes': [elevated('MDS elevated.'), {'text': 'MDS not elevated.',
                                                      'elevate': False}]},
        'upgrade': {'notes': elevated('Upgrade elevated highlight.', highlight=True)}}))
    before = {fmt: generate(run, priority_set, fmt) for fmt in FORMATS}
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', priority_set,
                         '--release-dir', release_dir)
    assert status == 0, err
    merged = release_dir / 'v1.2.0.yaml'
    data = yaml.safe_load(merged.read_text(encoding='utf-8'))
    sections = data['release-notes']['section']
    assert list(sections) == ['upgrade', 'security', 'aa', 'mds', 'rgw', 'zz-late']
    assert sections == {
        'upgrade': {'name': 'Upgrading', 'priority': 20, 'notes': [
            {'highlight': True, 'text': 'Upgrade highlight.\n'},
            'Upgrade.\n',
            {'highlight': True, 'elevate': True, 'text': 'Upgrade elevated highlight.\n'}]},
        'security': {'name': 'Security', 'priority': 10, 'notes': [
            'Security.\n', {'highlight': True, 'text': 'Security highlight.\n'}]},
        'aa': {'name': 'Zeta', 'notes': ['Zeta.\n']},
        'mds': {'name': 'MDS', 'notes': [
            'MDS.\n', {'highlight': True, 'text': 'MDS highlight.\n'},
            {'elevate': True, 'text': 'MDS elevated.\n'}, 'MDS not elevated.\n']},
        'rgw': {'name': 'RGW', 'notes': ['RGW.\n']},
        'zz-late': {'name': 'Late', 'priority': -1, 'notes': ['Late.\n']},
    }
    text = merged.read_text(encoding='utf-8')
    assert '      - highlight: true\n        elevate: true\n        text: |\n' in text
    assert 'elevate: false' not in text and 'priority: 0' not in text
    for fmt in FORMATS:
        assert generate(run, merged, fmt) == before[fmt]
    assert '* **Upgrading:** Upgrade elevated highlight.\n\n* **Upgrading:** Upgrade' \
        ' highlight.\n' in before['rst']
    assert '* MDS elevated.\n\n* MDS.\n\n* MDS not elevated.\n' in before['rst']


# The merged note file that the script wrote before the section priority
# and "elevate" existed, for OLD_FORMAT_NOTE with the section list
# {'mds': 'MDS', 'rgw': 'RGW'}.
OLD_FORMAT_NOTE = note_file({'rgw': {'notes': 'RGW one.'},
                             'mds': {'notes': ['MDS one.',
                                               {'highlight': True, 'text': 'MDS highlight.'}]}})

OLD_FORMAT_MERGED = '''\
# generate-release-doc.py release v1.2.0 made this file.
# It has the release notes of v1.2.0 in their source format.
release-notes:
  version: v1.2.0
  section:
    mds:
      name: MDS
      notes:
      - |
        MDS one.
      - highlight: true
        text: |
          MDS highlight.
    rgw:
      name: RGW
      notes:
      - |
        RGW one.
'''


def test_release_old_format_bytes(run, tmp_path, sections_file):
    # Without a priority, "elevate" and a prelude, "release" writes the same
    # bytes as before, and "generate" gives the same document.
    write_sections(sections_file, {'mds': 'MDS', 'rgw': 'RGW'})
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', OLD_FORMAT_NOTE)
    before = {fmt: generate(run, source, fmt) for fmt in FORMATS}
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 0, err
    assert (release_dir / 'v1.2.0.yaml').read_text(encoding='utf-8') == OLD_FORMAT_MERGED
    old = write_note(tmp_path / 'old', 'v1.2.0.yaml', OLD_FORMAT_MERGED)
    for fmt in FORMATS:
        assert generate(run, old, fmt) == before[fmt]
    assert generate(run, old) == ('Highlights\n----------\n\n* **MDS:** MDS highlight.\n\n'
                                  'MDS\n---\n\n* MDS one.\n\nRGW\n---\n\n* RGW one.\n')


@pytest.fixture
def priority_release(run, priority_set, tmp_path):
    """Release priority_set. Return the merged note file and the documents
    that "generate" gave before the release.
    """
    before = {fmt: generate(run, priority_set, fmt) for fmt in FORMATS}
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', priority_set,
                         '--release-dir', release_dir)
    assert status == 0, err
    return release_dir / 'v1.2.0.yaml', before


def test_merged_priority_does_not_need_section_list(run, priority_release, tmp_path,
                                                    sections_file):
    # D6: a later change of the section list cannot reorder a release.
    merged, before = priority_release
    write_sections(sections_file, {key: f'Title {key}' for key in PRIORITY_SECTIONS})
    for fmt in FORMATS:
        assert generate(run, merged, fmt) == before[fmt]
        assert generate(run, merged, fmt, '--sections', tmp_path / 'missing.yaml') == \
            before[fmt]


def test_merged_section_mapping_order_has_no_effect(run, priority_release, tmp_path):
    # The reader uses "priority", not the order of the section keys in the file.
    merged, before = priority_release
    data = yaml.safe_load(merged.read_text(encoding='utf-8'))
    sections = data['release-notes']['section']
    data['release-notes']['section'] = dict(reversed(list(sections.items())))
    other = write_note(tmp_path / 'other', 'v1.2.0.yaml', yaml.safe_dump(
        data, sort_keys=False, allow_unicode=True, width=1000))
    assert list(yaml.safe_load(other.read_text(encoding='utf-8'))
                ['release-notes']['section'])[0] == 'zz-late'
    for fmt in FORMATS:
        assert generate(run, other, fmt) == before[fmt]


def test_merged_priority_and_elevate(run, tmp_path):
    # A merged note file that a user wrote: "priority" and "elevate" order
    # the document as in a note directory.
    path = write_note(tmp_path, 'v1.0.0.yaml', merged_file({
        'aa': {'name': 'A', 'notes': ['A1.', {'text': 'A2.', 'elevate': True}]},
        'zz': {'name': 'Z', 'priority': 3, 'notes': 'Note of Z.'}}))
    status, _, err = run('check', path)
    assert status == 0, err
    assert generate(run, path) == 'Z\n-\n\n* Note of Z.\n\nA\n-\n\n* A2.\n\n* A1.\n'


def test_compile_next_and_news_section_order(run, priority_set, news_dirs, sections_file):
    # The Sphinx extension and the man page use these functions. They give
    # the order of "generate".
    _, release_dir, _ = news_dirs
    write_note(priority_set, 'b.yaml', md_note(elevated('MDS elevated.')))
    expected = generate(run, priority_set)
    assert '* MDS elevated.\n\n* MDS.\n' in expected
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.compile_next(errors, priority_set, sections_file) == expected
    write_note(release_dir, 'v1.0.0.yaml', merged_file({
        'mds': {'name': 'MDS', 'notes': 'Released MDS.'},
        'upgrade': {'name': 'Upgrading', 'priority': 20, 'notes': 'Released upgrade.'}}))
    document = SCRIPT.compile_news(errors, priority_set, release_dir, sections_file)
    assert errors.messages == []
    assert document.startswith('Unreleased Changes\n==================\n\n' + expected)
    assert news_parts(document) == [('Unreleased Changes', PRIORITY_TITLES),
                                    ('Changes in v1.0.0', ['Upgrading', 'MDS'])]


SECTION_ITEM_MESSAGE = "must be a title, or a mapping with the keys 'title' and 'priority'"

SECTION_ITEM_ERRORS = {
    'item-list': ('mds: [MDS]', f'sections.mds: {SECTION_ITEM_MESSAGE}'),
    'item-number': ('mds: 5', f'sections.mds: {SECTION_ITEM_MESSAGE}'),
    'item-null': ('mds:', f'sections.mds: {SECTION_ITEM_MESSAGE}'),
    'item-boolean': ('mds: true', f'sections.mds: {SECTION_ITEM_MESSAGE}'),
    'long-without-title': ('mds: {priority: 5}', "sections.mds: the key 'title' is missing"),
    'long-unknown-key': ('mds: {name: MDS}', "sections.mds: unknown key 'name'; the permitted"
                         " keys are 'title', 'priority'"),
    'long-unknown-key-with-title': ('mds: {title: MDS, order: 1}',
                                    "sections.mds: unknown key 'order'"),
    'priority-true': ('mds: {title: MDS, priority: true}',
                      'sections.mds: priority must be an integer, not True'),
    'priority-false': ('mds: {title: MDS, priority: false}',
                       'sections.mds: priority must be an integer, not False'),
    'priority-float': ('mds: {title: MDS, priority: 1.5}',
                       'sections.mds: priority must be an integer, not 1.5'),
    'priority-float-integral': ('mds: {title: MDS, priority: 1.0}',
                                'sections.mds: priority must be an integer, not 1.0'),
    'priority-string': ('mds: {title: MDS, priority: "10"}',
                        "sections.mds: priority must be an integer, not '10'"),
    'priority-null': ('mds: {title: MDS, priority: null}',
                      'sections.mds: priority must be an integer, not None'),
    'long-title-highlights': ('mds: {title: highlights, priority: 1}',
                              "sections.mds.title: the title 'highlights' is reserved"),
    'long-title-links': ('mds: {title: Links}', "sections.mds.title: the title 'Links' is"
                         ' reserved'),
    'long-title-empty': ('mds: {title: ""}', 'sections.mds.title: the title must be a string'
                         ' that is not empty'),
    'long-title-null': ('mds: {title: null}', 'sections.mds.title: the title must be a string'
                        ' that is not empty'),
    'long-title-list': ('mds: {title: [MDS]}', 'sections.mds.title: the title must be a'
                        ' string that is not empty'),
    'long-title-two-lines': ('mds: {title: "M\\nDS"}', 'sections.mds.title: the title must be'
                             ' one line'),
    'long-duplicate-of-short': ('mds: MDS\n  rgw: {title: mds, priority: 1}',
                                "sections.rgw: the title 'mds' is also the title of the section"
                                " key 'mds'"),
    'short-duplicate-of-long': ('mds: {title: MDS, priority: 1}\n  rgw: " mds"',
                                "sections.rgw: the title 'mds' is also the title of the section"
                                " key 'mds'"),
}


@pytest.mark.parametrize('item, message', SECTION_ITEM_ERRORS.values(),
                         ids=SECTION_ITEM_ERRORS.keys())
def test_check_section_list_item_error(run, tmp_path, sections_file, item, message):
    sections_file.write_text(f'sections:\n  {item}\n', encoding='utf-8')
    status, _, err = run('check', tmp_path)
    assert status == 1
    assert f'{sections_file}: error: section list: {message}' in err
    assert 'Traceback' not in err


MERGED_PRIORITY_ERRORS = {
    'true': ('true', 'True'),
    'false': ('false', 'False'),
    'float': ('1.5', '1.5'),
    'float-integral': ('1.0', '1.0'),
    'string': ('"10"', "'10'"),
    'null': ('null', 'None'),
    'list': ('[1]', '[1]'),
}


@pytest.mark.parametrize('value, shown', MERGED_PRIORITY_ERRORS.values(),
                         ids=MERGED_PRIORITY_ERRORS.keys())
def test_check_merged_priority_error(run, tmp_path, value, shown):
    path = write_note(tmp_path, 'v1.0.0.yaml', 'release-notes:\n  version: v1.0.0\n'
                      '  section:\n    mds:\n      name: MDS\n'
                      f'      priority: {value}\n      notes: x\n')
    status, _, err = run('check', path)
    assert status == 1
    assert (f'{path}: error: release-notes.section.mds: priority must be an integer,'
            f' not {shown}\n') in err


def test_check_priority_in_note_file(run, tmp_path):
    # The section list gives the priority. A note file cannot.
    path = write_note(tmp_path, 'a.yaml', note('x') + '      priority: 5\n')
    status, _, err = run('check', path)
    assert status == 1
    assert ("release-notes.section.mds: unknown key 'priority'; the permitted keys are"
            " 'notes'") in err


def _parsed_notes(text, section_list):
    """Return a list with the NoteFile of the note file text."""
    return [SCRIPT.parse_note(Path('a.yaml'), yaml.safe_load(text), section_list)]


def test_merged_note_file_read_back_compares_elevate(monkeypatch):
    notes = _parsed_notes(md_note(elevated('One.')), {'mds': ('MDS', 0)})
    assert 'elevate: true' in SCRIPT.merged_note_file(notes, 'v1.0.0')
    # A writer that loses "elevate" makes the read-back fail.
    monkeypatch.setattr(SCRIPT, '_merged_note', lambda item: item.text + '\n')
    with pytest.raises(SCRIPT.NoteError, match='does not give the same notes again'):
        SCRIPT.merged_note_file(notes, 'v1.0.0')


def test_merged_note_file_read_back_compares_priority(monkeypatch):
    notes = _parsed_notes(md_note('One.'), {'mds': ('MDS', 20)})
    assert 'priority: 20' in SCRIPT.merged_note_file(notes, 'v1.0.0')
    # A reader that gets a different priority makes the read-back fail.
    monkeypatch.setattr(SCRIPT, 'check_priority', lambda value, where: 0)
    with pytest.raises(SCRIPT.NoteError, match='does not give the same notes again'):
        SCRIPT.merged_note_file(notes, 'v1.0.0')


# --------------------------------------------------------------------------
# Prelude
# --------------------------------------------------------------------------

PRELUDE = '''\
This is the first backport release in the Umbrella series. Read
[the upgrade notes](https://a.example/upgrade) first.

We recommend that all users update:

- Upgrade the *monitors* first.
- Then upgrade the `ceph-osd` daemons.

```
ceph versions
```
'''

PRELUDE_NOTE = md_note(['MDS note with [a link](https://a.example/mds).',
                        {'highlight': True, 'text': 'MDS highlight.'}])

PRELUDE_EXPECTED = {
    'rst': '''\
This is the first backport release in the Umbrella series. Read
`the upgrade notes <https://a.example/upgrade>`__ first.

We recommend that all users update:

- Upgrade the *monitors* first.

- Then upgrade the ``ceph-osd`` daemons.

::

    ceph versions

Highlights
----------

* **MDS:** MDS highlight.

MDS
---

* MDS note with `a link <https://a.example/mds>`__.
''',
    'text': '''\
This is the first backport release in the Umbrella series. Read
the upgrade notes [1] first.

We recommend that all users update:

* Upgrade the monitors first.
* Then upgrade the `ceph-osd` daemons.

    ceph versions

Highlights
----------

* MDS: MDS highlight.

MDS
---

* MDS note with a link [2].

Links
-----

[1] https://a.example/upgrade
[2] https://a.example/mds
''',
    'md': PRELUDE + '''
## Highlights

* **MDS:** MDS highlight.

## MDS

* MDS note with [a link](https://a.example/mds).
''',
}


def prelude_file(text=PRELUDE):
    """Return the prelude file with the text."""
    return yaml.safe_dump({'release-notes': {'prelude': text}}, sort_keys=False,
                          allow_unicode=True, width=1000)


@pytest.fixture
def prelude_set(tmp_path):
    """Write the prelude file and one note file. Return the directory."""
    source = tmp_path / 'next'
    write_note(source, 'prelude.yaml', prelude_file())
    write_note(source, 'a.yaml', PRELUDE_NOTE)
    return source


@pytest.mark.parametrize('fmt', ['rst', 'text', 'md'])
def test_prelude(run, prelude_set, fmt):
    # The prelude comes first, with no heading. In "text", its links get
    # the first numbers.
    status, out, err = run('check', prelude_set)
    assert status == 0, err
    assert out == 'OK: 2 note files valid.\n'
    assert generate(run, prelude_set, fmt) == PRELUDE_EXPECTED[fmt]


def test_prelude_html(run, prelude_set):
    out = generate(run, prelude_set, 'html')
    assert out.startswith('<p>This is the first backport release')
    assert out.index('</pre>') < out.index('<section')
    html = Html(out)
    assert html.headings() == ['Highlights', 'MDS']
    assert html.links() == [('https://a.example/upgrade', 'the upgrade notes'),
                            ('https://a.example/mds', 'a link')]
    assert html.code_blocks() == ['ceph versions']
    assert [e['text'] for e in html.tags('li')][:2] == [
        'Upgrade the monitors first.', 'Then upgrade the ceph-osd daemons.']
    assert ('em', 'monitors') in html.inline()


def test_prelude_md_renders(run, prelude_set):
    html = render_md(generate(run, prelude_set, 'md'))
    assert html.headings() == ['Highlights', 'MDS']
    assert html.elements[0]['tag'] == 'p'
    assert html.code_blocks() == ['ceph versions\n']


def test_prelude_alone(run, tmp_path):
    # A directory with only the prelude file gives a document.
    write_note(tmp_path, 'prelude.yaml', prelude_file('A prelude.\n\nTwo paragraphs.'))
    for fmt, expected in (('rst', 'A prelude.\n\nTwo paragraphs.\n'),
                          ('md', 'A prelude.\n\nTwo paragraphs.\n'),
                          ('text', 'A prelude.\n\nTwo paragraphs.\n')):
        assert generate(run, tmp_path, fmt) == expected
    assert generate(run, tmp_path, 'html') == '<p>A prelude.</p>\n<p>Two paragraphs.</p>\n'


def test_prelude_white_space(run, tmp_path):
    # The prelude has the rules of the text of a note.
    write_note(tmp_path, 'prelude.yaml', prelude_file('\n\n  \nA prelude.  \n   \nMore.\n\n'))
    assert generate(run, tmp_path) == 'A prelude.\n\nMore.\n'


def test_prelude_the_script_cannot_convert(run, tmp_path):
    path = write_note(tmp_path, 'prelude.yaml', prelude_file('Use ```a`` b``` here.'))
    status, _, err = run('check', path)
    assert status == 1
    assert f'{path}: error: prelude' in err
    assert 'cannot convert' in err


def test_release_with_prelude(run, prelude_set, tmp_path):
    before = {fmt: generate(run, prelude_set, fmt) for fmt in FORMATS}
    write_note(prelude_set, '.gitignore', '')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v1.2.0', '--source-dir', prelude_set,
                           '--release-dir', release_dir)
    assert status == 0, err
    assert f'Deleted 1 note file and the prelude file from {prelude_set}.' in out
    assert [p.name for p in prelude_set.iterdir()] == ['.gitignore']
    merged = release_dir / 'v1.2.0.yaml'
    text = merged.read_text(encoding='utf-8')
    data = yaml.safe_load(text)
    assert list(data['release-notes']) == ['version', 'prelude', 'section']
    assert data['release-notes']['prelude'] == PRELUDE
    assert '  prelude: |\n    This is the first backport release' in text
    status, _, err = run('check', merged)
    assert status == 0, err
    for fmt in FORMATS:
        assert generate(run, merged, fmt) == before[fmt]


def test_release_with_only_prelude(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'prelude.yaml', prelude_file('A hotfix release.'))
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v1.2.1', '--source-dir', source,
                           '--release-dir', release_dir)
    assert status == 0, err
    assert f'Deleted the prelude file from {source}.' in out
    assert list(source.iterdir()) == []
    merged = release_dir / 'v1.2.1.yaml'
    assert merged.read_text(encoding='utf-8').endswith(
        'release-notes:\n  version: v1.2.1\n  prelude: |\n    A hotfix release.\n')
    assert generate(run, merged) == 'A hotfix release.\n'


def test_merged_note_file_read_back_compares_prelude(monkeypatch):
    notes = [SCRIPT.parse_note(Path('prelude.yaml'), yaml.safe_load(prelude_file('One.')))]
    assert 'prelude: |\n    One.\n' in SCRIPT.merged_note_file(notes, 'v1.0.0')
    parse = SCRIPT._parse_prelude
    monkeypatch.setattr(SCRIPT, '_parse_prelude', lambda value: parse(value + '\nTwo.'))
    with pytest.raises(SCRIPT.NoteError, match='does not give the same notes again'):
        SCRIPT.merged_note_file(notes, 'v1.0.0')


MERGED_PRELUDE_VALID = {
    'prelude-and-section': 'release-notes:\n  version: v1.0.0\n  prelude: A prelude.\n'
                           '  section:\n    mds:\n      name: MDS\n      notes: x\n',
    'only-prelude': 'release-notes:\n  version: v1.0.0\n  prelude: A prelude.\n',
    'prelude-after-section': 'release-notes:\n  version: v1.0.0\n'
                             '  section:\n    mds:\n      name: MDS\n      notes: x\n'
                             '  prelude: A prelude.\n',
}


@pytest.mark.parametrize('text', MERGED_PRELUDE_VALID.values(),
                         ids=MERGED_PRELUDE_VALID.keys())
def test_check_merged_note_file_with_prelude(run, tmp_path, text):
    path = write_note(tmp_path, 'v1.0.0.yaml', text)
    status, _, err = run('check', path)
    assert status == 0, err
    assert generate(run, path).startswith('A prelude.\n')


def test_check_two_merged_files_with_prelude(run, tmp_path):
    first = write_note(tmp_path, 'v1.0.0.yaml', MERGED_PRELUDE_VALID['prelude-and-section'])
    second = write_note(tmp_path, 'v1.1.0.yaml', MERGED_PRELUDE_VALID['only-prelude']
                        .replace('v1.0.0', 'v1.1.0'))
    status, out, err = run('check', second, first)
    assert status == 0, err
    assert out == 'OK: 2 note files valid.\n'


PRELUDE_MISPLACED = "release-notes: the key 'prelude' is permitted only in the file" \
    ' prelude.yaml and in a merged note file. Move the text to prelude.yaml in the directory' \
    ' of the note files.'
PRELUDE_ONLY_KEY = "release-notes: the file prelude.yaml must have only the key 'prelude'." \
    ' Put each note in the note file of its change.'
PRELUDE_NOT_STRING = "release-notes.prelude: must be a string. A prelude has no keys such as" \
    " 'highlight'."
PRELUDE_EMPTY = 'release-notes.prelude: must not be empty'

PRELUDE_ERRORS = {
    'note-file-with-prelude': ('rados-x.yaml', note('x') + '  prelude: Text.\n',
                               PRELUDE_MISPLACED),
    'note-file-only-prelude': ('rados-x.yaml', prelude_file('Text.'), PRELUDE_MISPLACED),
    'prelude-yml': ('prelude.yml', prelude_file('Text.'), PRELUDE_MISPLACED),
    'prelude-upper-case': ('Prelude.yaml', prelude_file('Text.'), PRELUDE_MISPLACED),
    'prelude-file-with-section': ('prelude.yaml', note('x') + '  prelude: Text.\n',
                                  PRELUDE_ONLY_KEY),
    'prelude-file-only-section': ('prelude.yaml', note('x'), PRELUDE_ONLY_KEY),
    'prelude-file-without-prelude': ('prelude.yaml', 'release-notes: {}\n',
                                     "release-notes: the key 'prelude' is missing"),
    'prelude-file-unknown-key': ('prelude.yaml', 'release-notes:\n  prelude: Text.\n'
                                 '  owner: x\n', "release-notes: unknown key 'owner'; the"
                                 " permitted keys are 'prelude', 'standard-sentence'"),
    'mapping': ('prelude.yaml', 'release-notes:\n  prelude:\n    text: Text.\n'
                '    highlight: true\n', PRELUDE_NOT_STRING),
    'list': ('prelude.yaml', 'release-notes:\n  prelude: [Text.]\n', PRELUDE_NOT_STRING),
    'null': ('prelude.yaml', 'release-notes:\n  prelude:\n', PRELUDE_NOT_STRING),
    'number': ('prelude.yaml', 'release-notes:\n  prelude: 5\n', PRELUDE_NOT_STRING),
    'empty': ('prelude.yaml', 'release-notes:\n  prelude: ""\n', PRELUDE_EMPTY),
    'white-space': ('prelude.yaml', 'release-notes:\n  prelude: "  \\n  "\n', PRELUDE_EMPTY),
    'control-character': ('prelude.yaml', 'release-notes:\n  prelude: "Text\\tmore."\n',
                          'release-notes.prelude, line 1: the text has the control character'
                          ' U+0009. Use spaces.'),
    'heading': ('prelude.yaml', prelude_file('Text.\n\n# Heading\n'),
                'release-notes.prelude, line 3: a heading is not permitted.'),
    'autolink': ('prelude.yaml', prelude_file('Text.\n\nSee <https://ceph.io>.\n'),
                 'release-notes.prelude, line 3: an autolink'),
    'first-block-list': ('prelude.yaml', prelude_file('- item\n'),
                         'release-notes.prelude, line 1: the first block of a prelude must be'
                         ' a paragraph.'),
    'merged-without-section-and-prelude': ('v1.0.0.yaml', 'release-notes:\n  version: v1.0.0\n',
                                           "release-notes: must have the key 'section' or the"
                                           " key 'prelude'"),
    'merged-empty-section-with-prelude': ('v1.0.0.yaml', 'release-notes:\n  version: v1.0.0\n'
                                          '  prelude: Text.\n  section: {}\n',
                                          'release-notes.section: must be a mapping with one or'
                                          ' more section keys'),
    'merged-prelude-mapping': ('v1.0.0.yaml', 'release-notes:\n  version: v1.0.0\n'
                               '  prelude: {text: Text.}\n', PRELUDE_NOT_STRING),
    'merged-prelude-empty': ('v1.0.0.yaml', 'release-notes:\n  version: v1.0.0\n'
                             '  prelude: " "\n  section:\n    mds:\n      name: MDS\n'
                             '      notes: x\n', PRELUDE_EMPTY),
}


@pytest.mark.parametrize('name, text, message', PRELUDE_ERRORS.values(),
                         ids=PRELUDE_ERRORS.keys())
def test_check_prelude_error(run, tmp_path, name, text, message):
    path = write_note(tmp_path / 'next', name, text)
    # A directory of note files cannot have a merged note file. Thus give a
    # merged note file as a path.
    sources = [path] if name.startswith('v') else [path, path.parent]
    for source in sources:
        status, _, err = run('check', source)
        assert status == 1
        assert f'{path}: error: {message}' in err, err
        assert 'Traceback' not in err
        status, out, _ = run('generate', source)
        assert status == 1
        assert out == ''


def test_release_with_prelude_error_changes_nothing(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    write_note(source, 'prelude.yaml', prelude_file('Text.\n\n# Heading'))
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 1
    assert 'prelude' in err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'prelude.yaml']


def test_news_with_prelude(news_dirs):
    # The prelude of a part comes directly below the title of the part,
    # before its sections. A release with only a prelude is a part without
    # sections.
    next_dir, release_dir, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    write_note(next_dir, 'prelude.yaml', prelude_file('The next prelude.'))
    write_note(release_dir, 'v1.2.0.yaml', 'release-notes:\n  version: v1.2.0\n'
               '  prelude: |\n    The prelude of 1.2.0.\n\n    - One.\n    - Two.\n'
               '  section:\n    mds:\n      name: MDS\n      notes: Note of 1.2.0.\n')
    write_note(release_dir, 'v1.2.1.yaml', 'release-notes:\n  version: v1.2.1\n'
               '  prelude: A hotfix.\n')
    document, messages = news()
    assert messages == []
    assert document == (
        'Unreleased Changes\n==================\n\n'
        'The next prelude.\n\n'
        'MDS\n---\n\n* Unreleased note.\n\n'
        'Changes in v1.2.1\n=================\n\n'
        'A hotfix.\n\n'
        'Changes in v1.2.0\n=================\n\n'
        'The prelude of 1.2.0.\n\n- One.\n\n- Two.\n\n'
        'MDS\n---\n\n* Note of 1.2.0.\n')
    assert news_parts(document) == [('Unreleased Changes', ['MDS']),
                                    ('Changes in v1.2.1', []),
                                    ('Changes in v1.2.0', ['MDS'])]


def test_next_with_prelude(next_dir, run):
    directory, compile_next = next_dir
    write_note(directory, 'prelude.yaml', prelude_file())
    document, messages = compile_next()
    assert messages == []
    assert document == PRELUDE_EXPECTED['rst'].split('\nHighlights\n')[0]
    write_note(directory, 'a.yaml', PRELUDE_NOTE)
    document, messages = compile_next()
    assert messages == []
    assert document == PRELUDE_EXPECTED['rst'] == generate(run, directory)


def test_compile_release_with_prelude(tmp_path):
    path = write_note(tmp_path, 'v1.0.0.yaml', 'release-notes:\n  version: v1.0.0\n'
                      '  prelude: A prelude.\n')
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.compile_release(path, errors, 'v1.0.0') == 'A prelude.\n'
    assert errors.messages == []


# --------------------------------------------------------------------------
# Standard sentence of the prelude
# --------------------------------------------------------------------------

FIRST_STABLE = 'This is the first stable release of Ceph Umbrella.'


def backport(ordinal):
    """Return the standard sentence of a backport release of Umbrella."""
    return (f'This is the {ordinal} backport release in the Umbrella series. We recommend'
            ' that all users update to this release.')


def write_ceph_release(directory, text='21\numbrella\ndev\n'):
    """Write a file in the format of src/ceph_release and return its path."""
    return write_note(directory, 'ceph_release', text)


def release_prelude(run, tmp_path, version, ceph_release, source=None):
    """Run "release" with the option --ceph-release. Return (merged note
    file, its prelude or None, stderr).
    """
    if source is None:
        source = tmp_path / 'next'
        write_note(source, 'a.yaml', note('One.'))
    release_dir = tmp_path / 'release'
    release_dir.mkdir(exist_ok=True)
    status, _, err = run('release', version, '--source-dir', source, '--release-dir',
                         release_dir, '--ceph-release', ceph_release)
    assert status == 0, err
    merged = release_dir / f'{version}.yaml'
    status, _, check_err = run('check', merged)
    assert status == 0, check_err
    data = yaml.safe_load(merged.read_text(encoding='utf-8'))['release-notes']
    assert 'standard-sentence' not in data
    return merged, data.get('prelude'), err


@pytest.mark.parametrize('version, sentence', [
    ('v21.2.0', FIRST_STABLE),
    ('v21.2.1', backport('first')),
    ('v21.2.2', backport('second')),
    ('v21.2.10', backport('tenth')),
    ('v21.2.11', backport('11th')),
])
def test_release_standard_sentence(run, tmp_path, version, sentence):
    # The sentence is the prelude when the release has no prelude file.
    ceph_release = write_ceph_release(tmp_path)
    merged, prelude, err = release_prelude(run, tmp_path, version, ceph_release)
    assert err == ''
    assert prelude == sentence + '\n'
    for fmt, heading in (('rst', 'MDS\n'), ('text', 'MDS\n'), ('md', '## MDS\n')):
        assert generate(run, merged, fmt).startswith(f'{sentence}\n\n{heading}')
    assert generate(run, merged, 'html').startswith(f'<p>{sentence}</p>\n<section')


@pytest.mark.parametrize('number, expected', [
    (1, 'first'), (2, 'second'), (3, 'third'), (4, 'fourth'), (5, 'fifth'), (6, 'sixth'),
    (7, 'seventh'), (8, 'eighth'), (9, 'ninth'), (10, 'tenth'), (11, '11th'), (12, '12th'),
    (13, '13th'), (14, '14th'), (20, '20th'), (21, '21st'), (22, '22nd'), (23, '23rd'),
    (101, '101st'), (102, '102nd'), (103, '103rd'), (111, '111th'), (112, '112th'),
    (113, '113th'), (121, '121st'),
])
def test_ordinal(number, expected):
    assert SCRIPT.ordinal(number) == expected


PREVIEW_VERSIONS = ['v22.0.0', 'v21.0.5', 'v21.1.0', 'v22.1.3', 'v21.3.0', 'v21.12.0']


def preview_notice(version, source):
    major = version[1:].split('.')[0]
    return (f'{version} is a development release or a release candidate. Its release notes'
            f' are a preview of the stable release v{major}.2.0. Wrote no release file. The'
            f' note files stay in {source}.\n')


@pytest.mark.parametrize('version', PREVIEW_VERSIONS)
def test_release_preview_keeps_notes(run, prelude_set, tmp_path, version):
    # Only a stable release vX.2.Z writes a merged note file. For each other
    # version the notes stay in the source directory as a preview.
    write_note(prelude_set, '.gitignore', '')
    write_note(prelude_set, 'b.yaml', note('Two.'))
    files = {p.name: p.read_bytes() for p in prelude_set.iterdir()}
    ceph_release = write_ceph_release(tmp_path)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', version, '--source-dir', prelude_set, '--release-dir',
                           release_dir, '--ceph-release', ceph_release)
    assert status == 0, err
    assert err == ''
    assert out == preview_notice(version, prelude_set)
    assert list(release_dir.iterdir()) == []
    assert {p.name: p.read_bytes() for p in prelude_set.iterdir()} == files
    # A second run gives the same result. The tag of each release candidate
    # can run the step.
    assert run('release', version, '--source-dir', prelude_set, '--release-dir',
               release_dir, '--ceph-release', ceph_release) == (status, out, err)
    assert list(release_dir.iterdir()) == []


@pytest.mark.parametrize('version', ['v22.0.0', 'v22.1.3'])
def test_release_preview_without_note(run, tmp_path, version):
    source = tmp_path / 'next'
    write_note(source, '.gitignore', '')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', version, '--source-dir', source,
                           '--release-dir', release_dir)
    assert status == 0, err
    assert err == ''
    assert out == preview_notice(version, source)
    assert list(release_dir.iterdir()) == []
    assert [p.name for p in source.iterdir()] == ['.gitignore']


@pytest.mark.parametrize('version', ['v22.0.0', 'v22.1.3'])
def test_release_preview_validates_notes(run, tmp_path, version):
    # A preview validates the note files as a stable release does.
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    write_note(source, 'b.yaml', 'release-notes:\n  section:\n    unknown-key:\n'
               '      notes: Two.\n')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', version, '--source-dir', source,
                           '--release-dir', release_dir)
    assert status == 1
    assert 'unknown-key' in err
    assert 'preview' not in out
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'b.yaml']


def test_release_preview_missing_source_dir(run, tmp_path):
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v22.1.0', '--source-dir', tmp_path / 'missing',
                           '--release-dir', release_dir)
    assert status == 1
    assert 'no such directory' in err
    assert out == ''
    assert list(release_dir.iterdir()) == []


def test_release_stable_after_preview(run, note_set, tmp_path):
    # The first stable release gets all of the notes, also the notes that
    # the release candidates showed as a preview.
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    before = generate(run, note_set)
    for version in ('v22.0.0', 'v22.1.0', 'v22.1.1'):
        status, _, err = run('release', version, '--source-dir', note_set,
                             '--release-dir', release_dir)
        assert status == 0, err
    assert list(release_dir.iterdir()) == []
    status, out, err = run('release', 'v22.2.0', '--source-dir', note_set,
                           '--release-dir', release_dir)
    assert status == 0, err
    assert f'Wrote the merged note file {release_dir / "v22.2.0.yaml"}.' in out
    assert [p.name for p in release_dir.iterdir()] == ['v22.2.0.yaml']
    assert [p.name for p in note_set.iterdir()] == ['.gitignore']
    assert generate(run, release_dir / 'v22.2.0.yaml') == before


@pytest.mark.parametrize('text', [
    '21\numbrella\nstable\n',
    '21\numbrella\n',
    '21\numbrella',
    '21\r\numbrella\r\ndev\r\n',
])
def test_release_standard_sentence_file_forms(run, tmp_path, text):
    # The type on the third line does not change the sentence.
    ceph_release = write_ceph_release(tmp_path, text)
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.0', ceph_release)
    assert err == ''
    assert prelude == FIRST_STABLE + '\n'


CEPH_RELEASE_PROBLEMS = {
    'wrong-major': ('22\nvampire\ndev\n', "the first line is '22', not the major version 21"),
    'empty-first-line': ('\numbrella\n', "the first line is '', not the major version 21"),
    'one-line': ('21\n', 'the file has fewer than 2 lines'),
    'empty': ('', 'the file has fewer than 2 lines'),
    'upper-case': ('21\nUmbrella\n', "the second line 'Umbrella' is not a release name"),
    'two-words': ('21\nbig umbrella\n', "the second line 'big umbrella' is not a release"),
    'markup': ('21\n*umbrella*\n', "the second line '*umbrella*' is not a release name"),
    'digits': ('21\numbrella2\n', "the second line 'umbrella2' is not a release name"),
    'empty-name': ('21\n\ndev\n', "the second line '' is not a release name"),
}


@pytest.mark.parametrize('text, problem', CEPH_RELEASE_PROBLEMS.values(),
                         ids=CEPH_RELEASE_PROBLEMS.keys())
def test_release_standard_sentence_bad_file(run, tmp_path, text, problem):
    ceph_release = write_ceph_release(tmp_path, text)
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.1', ceph_release)
    assert prelude is None
    assert err.startswith(f'warning: {ceph_release}: {problem}')
    assert err.count('\n') == 1
    assert err.endswith('. The prelude of v21.2.1 has no standard sentence.\n')


def test_release_standard_sentence_missing_file(run, tmp_path):
    missing = tmp_path / 'missing' / 'ceph_release'
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.1', missing)
    assert prelude is None
    assert err.startswith(f'warning: {missing}: cannot read the file: ')
    assert err.count('\n') == 1


def test_release_standard_sentence_not_utf8(run, tmp_path):
    ceph_release = tmp_path / 'ceph_release'
    ceph_release.write_bytes(b'21\n\xffumbrella\n')
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.1', ceph_release)
    assert prelude is None
    assert f'warning: {ceph_release}: cannot read the file' in err


def test_release_standard_sentence_directory(run, tmp_path):
    ceph_release = tmp_path / 'ceph_release'
    ceph_release.mkdir()
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.1', ceph_release)
    assert prelude is None
    assert f'warning: {ceph_release}: cannot read the file' in err


def test_release_standard_sentence_default_file(run, tmp_path, no_ceph_release):
    # Without the option, the command reads the default file.
    write_ceph_release(no_ceph_release.parent)
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v21.2.0', '--source-dir', source,
                         '--release-dir', release_dir)
    assert status == 0, err
    data = yaml.safe_load((release_dir / 'v21.2.0.yaml').read_text(encoding='utf-8'))
    assert data['release-notes']['prelude'] == FIRST_STABLE + '\n'


def test_default_ceph_release_file():
    script = load_script(name='generate_release_doc_default')
    assert script.DEFAULT_CEPH_RELEASE_FILE == SCRIPT_PATH.parent.parent / 'src' / 'ceph_release'


def test_release_standard_sentence_before_prelude(run, prelude_set, tmp_path):
    # The text of the prelude file follows the sentence as a new paragraph.
    before = {fmt: generate(run, prelude_set, fmt) for fmt in FORMATS}
    ceph_release = write_ceph_release(tmp_path)
    merged, prelude, err = release_prelude(run, tmp_path, 'v21.2.3', ceph_release,
                                           prelude_set)
    assert err == ''
    assert prelude == backport('third') + '\n\n' + PRELUDE
    for fmt in ('rst', 'text', 'md'):
        assert generate(run, merged, fmt) == backport('third') + '\n\n' + before[fmt]
    html = generate(run, merged, 'html')
    assert html == f'<p>{backport("third")}</p>\n' + before['html']


def test_release_standard_sentence_disabled(run, tmp_path):
    # A hotfix release can leave out the sentence.
    source = tmp_path / 'next'
    write_note(source, 'prelude.yaml', 'release-notes:\n  prelude: A hotfix release.\n'
               '  standard-sentence: false\n')
    write_note(source, 'a.yaml', note('One.'))
    status, out, err = run('check', source)
    assert status == 0, err
    assert out == 'OK: 2 note files valid.\n'
    assert generate(run, source).startswith('A hotfix release.\n\nMDS\n')
    ceph_release = write_ceph_release(tmp_path)
    merged, prelude, err = release_prelude(run, tmp_path, 'v21.2.4', ceph_release, source)
    assert err == ''
    assert prelude == 'A hotfix release.\n'
    assert 'standard-sentence' not in merged.read_text(encoding='utf-8')
    assert list(source.iterdir()) == []


@pytest.mark.parametrize('value', ['true', 'True', 'yes'])
def test_release_standard_sentence_enabled(run, tmp_path, value):
    # YAML 1.1 reads "yes" as true.
    source = tmp_path / 'next'
    write_note(source, 'prelude.yaml', 'release-notes:\n  prelude: More text.\n'
               f'  standard-sentence: {value}\n')
    ceph_release = write_ceph_release(tmp_path)
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.0', ceph_release, source)
    assert err == ''
    assert prelude == FIRST_STABLE + '\n\nMore text.\n'


def test_release_standard_sentence_disabled_reads_no_file(run, tmp_path):
    # With "standard-sentence: false", a missing file gives no warning.
    source = tmp_path / 'next'
    write_note(source, 'prelude.yaml', 'release-notes:\n  prelude: Text.\n'
               '  standard-sentence: false\n')
    _, prelude, err = release_prelude(run, tmp_path, 'v21.2.1', tmp_path / 'missing', source)
    assert err == ''
    assert prelude == 'Text.\n'


def test_release_only_standard_sentence(run, tmp_path):
    # A release without note files and without a prelude file gives a merged
    # note file with only the sentence. A second run changes nothing.
    source = tmp_path / 'next'
    write_note(source, '.gitignore', '')
    ceph_release = write_ceph_release(tmp_path)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v21.2.3', '--source-dir', source, '--release-dir',
                           release_dir, '--ceph-release', ceph_release)
    assert status == 0, err
    assert err == ''
    merged = release_dir / 'v21.2.3.yaml'
    assert f'Wrote the merged note file {merged}.' in out
    assert f'No note files in {source}. The prelude has only the standard sentence.' in out
    assert 'Deleted' not in out
    text = merged.read_text(encoding='utf-8')
    assert text.endswith('release-notes:\n  version: v21.2.3\n  prelude: |\n'
                         f'    {backport("third")}\n')
    status, out, err = run('check', merged)
    assert status == 0, err
    assert out == 'OK: 1 note file valid.\n'
    for fmt in ('rst', 'text', 'md'):
        assert generate(run, merged, fmt) == backport('third') + '\n'
    assert generate(run, merged, 'html') == f'<p>{backport("third")}</p>\n'
    assert [p.name for p in source.iterdir()] == ['.gitignore']

    status, out, err = run('release', 'v21.2.3', '--source-dir', source, '--release-dir',
                           release_dir, '--ceph-release', ceph_release)
    assert status == 0, err
    assert out == (f'No note files in {source}, and the release file {merged} exists.'
                   ' Wrote no release file.\n')
    assert merged.read_text(encoding='utf-8') == text
    assert [p.name for p in release_dir.iterdir()] == ['v21.2.3.yaml']


def test_release_no_note_and_no_sentence(run, tmp_path):
    # Without note files and without a sentence, the command writes nothing.
    # The file src/ceph_release has the wrong major version, so the stable
    # release has no sentence.
    source = tmp_path / 'next'
    write_note(source, '.gitignore', '')
    ceph_release = write_ceph_release(tmp_path)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, out, err = run('release', 'v22.2.0', '--source-dir', source, '--release-dir',
                           release_dir, '--ceph-release', ceph_release)
    assert status == 0, err
    assert err.endswith('. The prelude of v22.2.0 has no standard sentence.\n')
    assert out == f'No note files in {source}. Wrote no release file.\n'
    assert list(release_dir.iterdir()) == []


def test_generate_next_has_no_standard_sentence(run, prelude_set, next_dir, tmp_path,
                                                no_ceph_release):
    # Only "release" adds the sentence. "generate" of the note files and
    # compile_next() do not read src/ceph_release.
    write_ceph_release(no_ceph_release.parent)
    for fmt in ('rst', 'text', 'md'):
        assert generate(run, prelude_set, fmt) == PRELUDE_EXPECTED[fmt]
    assert generate(run, prelude_set, 'html').startswith('<p>This is the first backport')
    _, compile_next = next_dir
    other = tmp_path / 'other'
    write_note(other, 'prelude.yaml', prelude_file('Text.'))
    assert compile_next(other) == ('Text.\n', [])


STANDARD_SENTENCE_MISPLACED = "release-notes: the key 'standard-sentence' is permitted only" \
    " in the file prelude.yaml. Remove the line with 'standard-sentence'."

STANDARD_SENTENCE_ERRORS = {
    'note-file': ('rados-x.yaml', note('x') + '  standard-sentence: false\n',
                  STANDARD_SENTENCE_MISPLACED),
    'note-file-true': ('rados-x.yaml', note('x') + '  standard-sentence: true\n',
                       STANDARD_SENTENCE_MISPLACED),
    'merged': ('v21.2.1.yaml', 'release-notes:\n  version: v21.2.1\n  prelude: Text.\n'
               '  standard-sentence: false\n', STANDARD_SENTENCE_MISPLACED),
    'merged-with-section': ('v21.2.1.yaml', 'release-notes:\n  version: v21.2.1\n'
                            '  standard-sentence: true\n  section:\n    mds:\n'
                            '      name: MDS\n      notes: x\n', STANDARD_SENTENCE_MISPLACED),
    'string': ('prelude.yaml', 'release-notes:\n  prelude: Text.\n'
               '  standard-sentence: "false"\n',
               "release-notes: standard-sentence must be true or false, not 'false'"),
    'number': ('prelude.yaml', 'release-notes:\n  prelude: Text.\n  standard-sentence: 0\n',
               'release-notes: standard-sentence must be true or false, not 0'),
    'null': ('prelude.yaml', 'release-notes:\n  prelude: Text.\n  standard-sentence:\n',
             'release-notes: standard-sentence must be true or false, not None'),
    'without-prelude': ('prelude.yaml', 'release-notes:\n  standard-sentence: false\n',
                        "release-notes: the key 'prelude' is missing"),
}


@pytest.mark.parametrize('name, text, message', STANDARD_SENTENCE_ERRORS.values(),
                         ids=STANDARD_SENTENCE_ERRORS.keys())
def test_check_standard_sentence_error(run, tmp_path, name, text, message):
    path = write_note(tmp_path / 'next', name, text)
    sources = [path] if name.startswith('v') else [path, path.parent]
    for source in sources:
        status, _, err = run('check', source)
        assert status == 1
        assert f'{path}: error: {message}' in err, err
        assert 'Traceback' not in err


def test_release_standard_sentence_error_changes_nothing(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('One.'))
    write_note(source, 'prelude.yaml', 'release-notes:\n  prelude: Text.\n'
               '  standard-sentence: "no"\n')
    ceph_release = write_ceph_release(tmp_path)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v21.2.1', '--source-dir', source, '--release-dir',
                         release_dir, '--ceph-release', ceph_release)
    assert status == 1
    assert 'standard-sentence must be true or false' in err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'prelude.yaml']


def test_merged_note_file_read_back_with_sentence(monkeypatch):
    notes = [SCRIPT.parse_note(Path('prelude.yaml'), yaml.safe_load(prelude_file('One.')))]
    text = SCRIPT.merged_note_file(notes, 'v21.2.0', FIRST_STABLE)
    assert f'prelude: |\n    {FIRST_STABLE}\n\n    One.\n' in text
    parse = SCRIPT._parse_prelude
    monkeypatch.setattr(SCRIPT, '_parse_prelude', lambda value: parse(value.split('\n\n')[-1]))
    with pytest.raises(SCRIPT.NoteError, match='does not give the same notes again'):
        SCRIPT.merged_note_file(notes, 'v21.2.0', FIRST_STABLE)


# --------------------------------------------------------------------------
# Functions for other programs: Errors, compile_release(), compile_next() and
# compile_news()
# --------------------------------------------------------------------------

def test_errors_quiet(capsys):
    errors = SCRIPT.Errors(quiet=True)
    errors.add('a.yaml', 'first')
    errors.add('a.yaml', 'first')
    errors.add(Path('b.yaml'), 'second')
    assert errors.messages == ['a.yaml: error: first', 'b.yaml: error: second']
    assert errors.count == 2
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


def test_errors_not_quiet(capsys):
    errors = SCRIPT.Errors()
    errors.add('a.yaml', 'first')
    errors.add('a.yaml', 'first')
    assert errors.messages == ['a.yaml: error: first']
    assert capsys.readouterr().err == 'a.yaml: error: first\n'


def test_compile_release(released, capsys):
    merged, before = released
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.compile_release(merged, errors) == before['rst']
    assert SCRIPT.compile_release(str(merged), errors, version='v20.2.1') == before['rst']
    assert errors.messages == []
    assert SCRIPT.compile_release(merged, errors, version='v20.2.2') is None
    assert len(errors.messages) == 1
    assert str(merged) in errors.messages[0]
    assert 'v20.2.2' in errors.messages[0]
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


COMPILE_RELEASE_ERRORS = {
    'note-file': note('One.'),
    'markdown-error': MERGED_ERRORS['markdown-error'],
    'name-missing': MERGED_ERRORS['name-missing'],
    'yaml-syntax': 'release-notes: [\n',
}


@pytest.mark.parametrize('text', COMPILE_RELEASE_ERRORS.values(),
                         ids=COMPILE_RELEASE_ERRORS.keys())
def test_compile_release_error(tmp_path, capsys, text):
    path = write_note(tmp_path, 'v1.0.0.yaml', text)
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.compile_release(path, errors) is None
    assert errors.messages
    assert all(str(path) in message for message in errors.messages)
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


def test_compile_release_missing_file(tmp_path):
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.compile_release(tmp_path / 'v1.0.0.yaml', errors) is None
    assert errors.count == 1


NEWS_RELEASES = {
    'v1.2.0': merged_file({'mds': {'name': 'MDS', 'notes': ['Note of 1.2.0.']}}, 'v1.2.0'),
    'v1.10.0': merged_file({'rgw': {'name': 'RGW', 'notes': [
        {'text': 'Highlight of 1.10.0.', 'highlight': True}, 'Note of `1.10.0`.']}}, 'v1.10.0'),
    'v1.9.3': merged_file({'osd': {'name': 'OSD', 'notes': 'Note of 1.9.3.'}}, 'v1.9.3'),
}

EXPECTED_NEWS = '''\
Unreleased Changes
==================

MDS
---

* Unreleased note.

Changes in v1.10.0
==================

Highlights
----------

* **RGW:** Highlight of 1.10.0.

RGW
---

* Note of ``1.10.0``.

Changes in v1.9.3
=================

OSD
---

* Note of 1.9.3.

Changes in v1.2.0
=================

MDS
---

* Note of 1.2.0.
'''


@pytest.fixture
def news_dirs(tmp_path, sections_file):
    """Make an empty note directory and an empty release directory. Return a
    function that runs compile_news() and gives (document, messages).
    """
    next_dir = tmp_path / 'next'
    release_dir = tmp_path / 'release'
    write_note(next_dir, '.gitignore', '')
    write_note(release_dir, '.gitignore', '')

    def _news(next_dir=next_dir):
        errors = SCRIPT.Errors(quiet=True)
        document = SCRIPT.compile_news(errors, next_dir, release_dir, sections_file)
        return document, errors.messages

    return next_dir, release_dir, _news


def news_parts(document):
    """Return the parts of a news document and the section titles of each part."""
    doctree = docutils_core.publish_doctree(document, settings_overrides={
        '_disable_config': True, 'doctitle_xform': False, 'report_level': 5})
    return [(part[0].astext(), [child[0].astext() for child in part.children
                                if child.tagname == 'section'])
            for part in doctree.children if part.tagname == 'section']


def test_news_empty(news_dirs):
    _, _, news = news_dirs
    assert news() == ('No release notes exist yet.\n', [])


def test_news(news_dirs, capsys):
    next_dir, release_dir, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    for version, text in NEWS_RELEASES.items():
        write_note(release_dir, f'{version}.yaml', text)
    document, messages = news()
    assert messages == []
    assert document == EXPECTED_NEWS
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


def test_news_levels(news_dirs):
    next_dir, release_dir, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    for version, text in NEWS_RELEASES.items():
        write_note(release_dir, f'{version}.yaml', text)
    document, _ = news()
    assert news_parts(document) == [
        ('Unreleased Changes', ['MDS']),
        ('Changes in v1.10.0', ['Highlights', 'RGW']),
        ('Changes in v1.9.3', ['OSD']),
        ('Changes in v1.2.0', ['MDS'])]


def test_news_version_order(news_dirs):
    _, release_dir, news = news_dirs
    versions = ['v9.9.9', 'v10.0.0', 'v10.0.10', 'v10.0.9', 'v2.10.0', 'v0.0.1']
    for version in versions:
        write_note(release_dir, f'{version}.yaml', merged_file(
            {'mds': {'name': 'MDS', 'notes': f'Note of {version}.'}}, version))
    document, messages = news()
    assert messages == []
    assert [title for title, _ in news_parts(document)] == [
        'Changes in v10.0.10', 'Changes in v10.0.9', 'Changes in v10.0.0',
        'Changes in v9.9.9', 'Changes in v2.10.0', 'Changes in v0.0.1']


def test_news_only_unreleased(news_dirs):
    next_dir, _, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    document, messages = news()
    assert messages == []
    assert document == 'Unreleased Changes\n==================\n\nMDS\n---\n\n* Unreleased note.\n'


def test_news_without_next_dir(news_dirs):
    next_dir, release_dir, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    write_note(release_dir, 'v1.2.0.yaml', NEWS_RELEASES['v1.2.0'])
    document, messages = news(None)
    assert messages == []
    assert [title for title, _ in news_parts(document)] == ['Changes in v1.2.0']


def test_news_release_files_need_no_section_list(news_dirs, sections_file):
    _, release_dir, news = news_dirs
    sections_file.unlink()
    write_note(release_dir, 'v1.9.3.yaml', NEWS_RELEASES['v1.9.3'])
    document, messages = news(None)
    assert messages == []
    assert 'OSD' in document


NEWS_BAD_NAMES = ['v1.0.yaml', 'v1.0.0.yml', 'V1.0.0.yaml', 'v1.0.0.rst', 'notes.yaml',
                  'v1.0.0-rc1.yaml', 'README']


@pytest.mark.parametrize('name', NEWS_BAD_NAMES)
def test_news_release_file_name_error(news_dirs, name):
    _, release_dir, news = news_dirs
    write_note(release_dir, 'v1.2.0.yaml', NEWS_RELEASES['v1.2.0'])
    path = write_note(release_dir, name, NEWS_RELEASES['v1.2.0'])
    document, messages = news()
    assert document is None
    assert any(str(path) in message for message in messages), messages


def test_news_release_entry_not_a_file(news_dirs, tmp_path):
    _, release_dir, news = news_dirs
    (release_dir / 'v1.0.0.yaml').mkdir()
    document, messages = news()
    assert document is None
    assert messages
    outside = write_note(tmp_path, 'v2.0.0.yaml', NEWS_RELEASES['v1.2.0'])
    (release_dir / 'v1.0.0.yaml').rmdir()
    symlink_or_skip(release_dir / 'v1.2.0.yaml', outside)
    document, messages = news()
    assert document is None
    assert any(str(release_dir / 'v1.2.0.yaml') in message for message in messages)


NEWS_BAD_FILES = {
    'note-file': note('One.'),
    'version-mismatch': NEWS_RELEASES['v1.9.3'],
    'yaml-syntax': 'release-notes: [\n',
    'markdown-error': MERGED_ERRORS['markdown-error'].replace('v1.0.0', 'v1.2.0'),
    'name-missing': MERGED_ERRORS['name-missing'].replace('v1.0.0', 'v1.2.0'),
}


@pytest.mark.parametrize('text', NEWS_BAD_FILES.values(), ids=NEWS_BAD_FILES.keys())
def test_news_release_file_error(news_dirs, capsys, text):
    _, release_dir, news = news_dirs
    path = write_note(release_dir, 'v1.2.0.yaml', text)
    write_note(release_dir, 'v1.9.3.yaml', NEWS_RELEASES['v1.9.3'])
    document, messages = news()
    assert document is None
    assert messages
    assert all(str(path) in message for message in messages), messages
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


def test_news_note_error(news_dirs):
    next_dir, release_dir, news = news_dirs
    path = write_note(next_dir, 'a.yaml', md_note('Text.\n\n# Heading'))
    write_note(release_dir, 'v1.2.0.yaml', NEWS_RELEASES['v1.2.0'])
    document, messages = news()
    assert document is None
    assert any(str(path) in message for message in messages)


def test_news_merged_file_in_next_dir(news_dirs):
    next_dir, _, news = news_dirs
    path = write_note(next_dir, 'v1.2.0.yaml', NEWS_RELEASES['v1.2.0'])
    document, messages = news()
    assert document is None
    assert any(str(path) in message for message in messages)


def test_news_missing_directories(tmp_path, sections_file):
    for next_dir, release_dir in ((tmp_path / 'missing', tmp_path),
                                  (tmp_path, tmp_path / 'missing')):
        errors = SCRIPT.Errors(quiet=True)
        assert SCRIPT.compile_news(errors, next_dir, release_dir, sections_file) is None
        assert any(str(tmp_path / 'missing') in message for message in errors.messages)


def test_news_section_list_error(news_dirs, sections_file):
    next_dir, _, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    sections_file.write_text('sections: {}\n', encoding='utf-8')
    document, messages = news()
    assert document is None
    assert any(str(sections_file) in message for message in messages)


def test_news_errors_object_used_again(news_dirs, tmp_path):
    # A program, for example a Sphinx build, can use one Errors object for
    # more calls. Each call must still find its own errors.
    _, release_dir, _ = news_dirs
    write_note(release_dir, 'v1.9.3.yaml', NEWS_RELEASES['v1.9.3'])
    bad = write_note(release_dir, 'v1.2.0.yaml', NEWS_RELEASES['v1.9.3'])
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.compile_release(bad, errors, version='v1.2.0') is None
    count = errors.count
    assert count >= 1
    for _ in range(2):
        assert SCRIPT.compile_news(errors, None, release_dir) is None
    assert any(str(bad) in message for message in errors.messages)
    # The same error of a different call is not added again.
    assert errors.count == count
    # A directory without error gives the document with the same object.
    bad.unlink()
    assert SCRIPT.compile_news(errors, None, release_dir).startswith('Changes in v1.9.3\n')


def test_compile_release_errors_object_used_again(tmp_path):
    bad = write_note(tmp_path, 'v1.0.0.yaml', MERGED_ERRORS['markdown-error'])
    errors = SCRIPT.Errors(quiet=True)
    for _ in range(2):
        assert SCRIPT.compile_release(bad, errors) is None
    assert errors.count == 1


def test_news_default_directories(script_copy):
    tool, _, _ = script_copy
    module = load_script(tool / 'generate-release-doc.py', 'generate_release_doc_news')
    write_note(tool / 'release', 'v1.2.0.yaml', NEWS_RELEASES['v1.2.0'])
    errors = module.Errors(quiet=True)
    document = module.compile_news(errors)
    assert errors.messages == []
    assert [title for title, _ in news_parts(document)] == [
        'Unreleased Changes', 'Changes in v1.2.0']
    assert 'Note in the tool directory.' in document


@pytest.fixture
def next_dir(tmp_path, sections_file):
    """Make an empty note directory. Return it and a function that runs
    compile_next() and gives (document, messages).
    """
    directory = tmp_path / 'next'
    write_note(directory, '.gitignore', '')

    def _next(path=directory):
        errors = SCRIPT.Errors(quiet=True)
        document = SCRIPT.compile_next(errors, path, sections_file)
        return document, errors.messages

    return directory, _next


def test_next_empty(next_dir, capsys):
    _, compile_next = next_dir
    assert compile_next() == ('No release notes exist yet for the next release.\n', [])
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


def test_next(next_dir, capsys):
    directory, compile_next = next_dir
    write_note(directory, 'b.yaml', note_file({'rgw': {'notes': [
        'Note of RGW.', {'text': 'Highlight of RGW.', 'highlight': True}]}}))
    write_note(directory, 'a.yaml', note('Note of MDS.'))
    document, messages = compile_next()
    assert messages == []
    assert document == (
        'Highlights\n----------\n\n* **RGW:** Highlight of RGW.\n\n'
        'MDS\n---\n\n* Note of MDS.\n\n'
        'RGW\n---\n\n* Note of RGW.\n')
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err == ''


def test_next_is_the_generated_document(next_dir, run):
    directory, compile_next = next_dir
    write_note(directory, 'a.yaml', note_file({'rgw': {'notes': [
        'Note of RGW.', {'text': 'Highlight of `RGW`.', 'highlight': True}]}}))
    write_note(directory, 'b.yaml', md_note('Note of [MDS](https://example.com/).'))
    document, messages = compile_next()
    assert messages == []
    assert document == generate(run, directory)


def test_next_note_error(next_dir):
    directory, compile_next = next_dir
    write_note(directory, 'a.yaml', note('Note of MDS.'))
    path = write_note(directory, 'b.yaml', md_note('Text.\n\n# Heading'))
    document, messages = compile_next()
    assert document is None
    assert messages
    assert all(str(path) in message for message in messages)


def test_next_merged_file_in_next_dir(next_dir):
    directory, compile_next = next_dir
    path = write_note(directory, 'v1.2.0.yaml', NEWS_RELEASES['v1.2.0'])
    document, messages = compile_next()
    assert document is None
    assert any(str(path) in message for message in messages)


@pytest.mark.parametrize('kind', ['missing', 'file'])
def test_next_not_a_directory(next_dir, tmp_path, kind):
    _, compile_next = next_dir
    path = tmp_path / kind
    if kind == 'file':
        path.write_text(note('Note of MDS.'), encoding='utf-8')
    document, messages = compile_next(path)
    assert document is None
    assert len(messages) == 1
    assert str(path) in messages[0]


def test_next_section_list_error(next_dir, sections_file):
    directory, compile_next = next_dir
    write_note(directory, 'a.yaml', note('Note of MDS.'))
    sections_file.write_text('sections: {}\n', encoding='utf-8')
    document, messages = compile_next()
    assert document is None
    assert any(str(sections_file) in message for message in messages)


def test_next_errors_object_used_again(next_dir, sections_file):
    directory, _ = next_dir
    path = write_note(directory, 'a.yaml', md_note('Text.\n\n# Heading'))
    errors = SCRIPT.Errors(quiet=True)
    for _ in range(2):
        assert SCRIPT.compile_next(errors, directory, sections_file) is None
    count = errors.count
    assert count >= 1
    assert all(str(path) in message for message in errors.messages)
    path.unlink()
    assert SCRIPT.compile_next(errors, directory, sections_file) == (
        'No release notes exist yet for the next release.\n')
    assert errors.count == count


def test_next_default_directories(script_copy):
    tool, _, _ = script_copy
    module = load_script(tool / 'generate-release-doc.py', 'generate_release_doc_next')
    errors = module.Errors(quiet=True)
    document = module.compile_next(errors)
    assert errors.messages == []
    assert document == 'MDS\n---\n\n* Note in the tool directory.\n'


# --------------------------------------------------------------------------
# import
# --------------------------------------------------------------------------

IMPORT_FILE = merged_file({'mds': {'name': 'MDS', 'notes': [
    'A note of the release.', {'text': 'A highlight.', 'highlight': True}]}}, 'v1.2.0')
IMPORT_PATH = 'ReleaseNotes/release/v1.2.0.yaml'


@pytest.fixture
def git_env(monkeypatch, tmp_path):
    """Give git an environment without the configuration of the user."""
    if shutil.which('git') is None:
        pytest.skip('git is not installed')
    for name in list(os.environ):
        if name.startswith('GIT_'):
            monkeypatch.delenv(name)
    for name, value in (('GIT_CONFIG_GLOBAL', os.devnull), ('GIT_CONFIG_SYSTEM', os.devnull),
                        ('GIT_CONFIG_NOSYSTEM', '1'),
                        ('GIT_AUTHOR_NAME', 'Test Author'),
                        ('GIT_AUTHOR_EMAIL', 'author@example.com'),
                        ('GIT_COMMITTER_NAME', 'Test Committer'),
                        ('GIT_COMMITTER_EMAIL', 'committer@example.com'),
                        # A fixed date before the dates of History. Git 2.34
                        # "tag --merged" uses the commit dates to stop its
                        # walk. A first commit with the current date is newer
                        # than the later commits of History, and git then
                        # does not find the tag of the first commit.
                        ('GIT_AUTHOR_DATE', '@1690000000 +0000'),
                        ('GIT_COMMITTER_DATE', '@1690000000 +0000'),
                        ('GIT_CEILING_DIRECTORIES', str(tmp_path))):
        monkeypatch.setenv(name, value)


def git(repository, *args):
    result = subprocess.run(['git', '-C', str(repository)] + list(args), capture_output=True,
                            check=False)
    assert result.returncode == 0, result.stderr
    return result.stdout


def commit_files(repository, files, message='Change'):
    """Write the files (path: bytes) in the repository and commit them."""
    for name, data in files.items():
        path = repository / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        git(repository, 'add', name)
    git(repository, 'commit', '-q', '-m', message)


@pytest.fixture
def repository(tmp_path, git_env):
    """Make a git repository with a first commit. Return its path."""
    path = tmp_path / 'repository'
    path.mkdir()
    git(path, '-c', 'init.defaultBranch=main', 'init', '-q')
    commit_files(path, {'README': b'A repository.\n'}, 'Start')
    return path


@pytest.fixture
def import_run(run, repository, tmp_path):
    """Return a function that runs "import" with the repository, an empty
    release directory and an empty changelog directory, and the release
    directory. The changelog directory is "changelog" in tmp_path.
    """
    release_dir = tmp_path / 'release'
    write_note(release_dir, '.gitignore', '')
    write_note(tmp_path / 'changelog', '.gitignore', '')

    def _import(version='v1.2.0'):
        return run('import', version, '--repository', repository, '--release-dir', release_dir,
                   '--changelog-dir', tmp_path / 'changelog')

    return _import, release_dir


@pytest.mark.parametrize('annotated', [False, True], ids=['lightweight', 'annotated'])
def test_import(repository, import_run, annotated):
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data}, 'Release v1.2.0')
    git(repository, 'tag', *(['-a', '-m', 'v1.2.0'] if annotated else []), 'v1.2.0')
    # A later commit changes the file. The command reads the tag.
    commit_files(repository, {IMPORT_PATH: data + b'# changed\n'})
    import_, release_dir = import_run
    status, out, err = import_()
    assert status == 0, err
    target = release_dir / 'v1.2.0.yaml'
    assert target.read_bytes() == data
    assert sorted(p.name for p in release_dir.iterdir()) == ['.gitignore', 'v1.2.0.yaml']
    assert f'git add {target}' in out


def test_import_with_prelude_priority_and_elevate(run, repository, import_run):
    data = ('release-notes:\n  version: v1.2.0\n  prelude: |\n    A prelude.\n'
            '  section:\n    mds:\n      name: MDS\n      priority: 5\n      notes:\n'
            '      - elevate: true\n        text: |\n          A note.\n').encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data}, 'Release v1.2.0')
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 0, err
    target = release_dir / 'v1.2.0.yaml'
    assert target.read_bytes() == data
    assert generate(run, target) == 'A prelude.\n\nMDS\n---\n\n* A note.\n'


def test_import_keeps_exact_bytes(run, repository, import_run, tmp_path):
    # The command writes the bytes of the tag, also the comments.
    data = ('# A comment that the command keeps.\n' + IMPORT_FILE).encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 0, err
    assert (release_dir / 'v1.2.0.yaml').read_bytes() == data
    status, _, err = run('check', release_dir / 'v1.2.0.yaml')
    assert status == 0, err


def test_import_branch_with_tag_name(repository, import_run):
    data = IMPORT_FILE.encode('utf-8')
    other = IMPORT_FILE.replace('A note of the release.', 'A note of the branch.').encode()
    commit_files(repository, {IMPORT_PATH: other})
    git(repository, 'branch', 'v1.2.0')
    import_, release_dir = import_run
    # A branch is not a tag.
    status, _, err = import_()
    assert status == 1
    assert 'git fetch' in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']
    # With a tag and a branch of the same name, the command reads the tag.
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    commit_files(repository, {IMPORT_PATH: other + b'# more\n'})
    git(repository, 'branch', '-f', 'v1.2.0')
    status, _, err = import_()
    assert status == 0, err
    assert (release_dir / 'v1.2.0.yaml').read_bytes() == data


def test_import_missing_tag(repository, import_run):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode()})
    git(repository, 'tag', 'v1.2.1')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert 'v1.2.0' in err
    assert 'git fetch <remote> tag v1.2.0' in err
    assert 'Traceback' not in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


def test_import_tag_without_file(repository, import_run):
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert IMPORT_PATH in err
    assert 'release' in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


IMPORT_ERRORS = {
    'yaml-syntax': b'release-notes: [\n',
    'not-utf8': b'release-notes: \xff\n',
    'version-mismatch': IMPORT_FILE.replace('v1.2.0', 'v1.2.1').encode(),
    'version-missing': md_note('A note file.').encode(),
    'markdown-error': MERGED_ERRORS['markdown-error'].replace('v1.0.0', 'v1.2.0').encode(),
    'name-missing': MERGED_ERRORS['name-missing'].replace('v1.0.0', 'v1.2.0').encode(),
    'empty': b'',
}


@pytest.mark.parametrize('data', IMPORT_ERRORS.values(), ids=IMPORT_ERRORS.keys())
def test_import_file_not_valid(repository, import_run, data):
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, out, err = import_()
    assert status == 1
    assert IMPORT_PATH in err
    assert 'Traceback' not in err
    assert 'git add' not in out
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


def test_import_target_exists(repository, import_run):
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    target = release_dir / 'v1.2.0.yaml'
    target.write_bytes(data)
    status, out, err = import_()
    assert status == 0, err
    assert 'exists already' in out
    assert target.read_bytes() == data
    target.write_bytes(data + b'# local change\n')
    status, _, err = import_()
    assert status == 1
    assert str(target) in err
    assert target.read_bytes() == data + b'# local change\n'


def test_import_target_is_directory(repository, import_run):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode()})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    (release_dir / 'v1.2.0.yaml').mkdir()
    status, _, err = import_()
    assert status == 1
    assert str(release_dir / 'v1.2.0.yaml') in err
    assert 'not a regular file' in err


def test_import_target_is_symlink(repository, import_run, tmp_path):
    # A symbolic link is not the file, also when its target has the same bytes.
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    outside = tmp_path / 'outside.yaml'
    outside.write_bytes(data)
    target = release_dir / 'v1.2.0.yaml'
    symlink_or_skip(target, outside)
    status, out, err = import_()
    assert status == 1
    assert str(target) in err
    assert 'not a regular file' in err
    assert 'exists already, with the same content' not in out
    assert target.is_symlink()
    assert outside.read_bytes() == data


def test_import_branch_with_full_tag_name(repository, import_run):
    # The branch refs/heads/refs/tags/v1.2.0 is not the tag v1.2.0.
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode()})
    git(repository, 'update-ref', 'refs/heads/refs/tags/v1.2.0', 'HEAD')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert 'git fetch <remote> tag v1.2.0' in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


def test_import_tag_of_a_tree(repository, import_run):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode()})
    git(repository, 'tag', 'v1.2.0', 'HEAD^{tree}')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert 'commit' in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


@pytest.mark.parametrize('point', ['open-1', 'write-1'])
@pytest.mark.parametrize('error', ['KeyboardInterrupt', 'MemoryError', 'SystemExit'])
def test_import_interrupted(repository, tmp_path, point, error):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode()})
    git(repository, 'tag', 'v1.2.0')
    release_dir = tmp_path / 'release'
    write_note(release_dir, '.gitignore', '')
    # script_env() copies the git environment of the fixture "repository".
    result = subprocess.run([sys.executable, '-c', INTERRUPT_WRAPPER, point, error,
                             str(release_dir.resolve()), str(SCRIPT_PATH), 'import', 'v1.2.0',
                             '--repository', str(repository), '--release-dir',
                             str(release_dir)], capture_output=True, text=True,
                            env=script_env(), check=False)
    assert result.returncode != 0
    assert 'interrupted by the test' in result.stderr
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


def test_import_write_fails(repository, tmp_path):
    # Limit the file size, so the write fails after the script created the
    # file. Python ignores the signal SIGXFSZ.
    resource = pytest.importorskip('resource')
    if not hasattr(resource, 'RLIMIT_FSIZE'):
        pytest.skip('no RLIMIT_FSIZE')
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    result = subprocess.run([sys.executable, '-c', RELEASE_WRAPPER, str(len(data) // 2),
                             str(SCRIPT_PATH), 'import', 'v1.2.0', '--repository',
                             str(repository), '--release-dir', str(release_dir)],
                            capture_output=True, text=True, env=script_env(), check=False)
    assert result.returncode == 1, result.stderr
    assert str(release_dir / 'v1.2.0.yaml') in result.stderr
    assert 'Traceback' not in result.stderr
    assert list(release_dir.iterdir()) == []


def test_import_not_a_repository(run, git_env, tmp_path):
    directory = tmp_path / 'not-a-repository'
    directory.mkdir()
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('import', 'v1.2.0', '--repository', directory,
                         '--release-dir', release_dir)
    assert status == 1
    assert 'not a git repository' in err
    assert str(directory) in err
    assert list(release_dir.iterdir()) == []
    status, _, err = run('import', 'v1.2.0', '--repository', tmp_path / 'missing',
                         '--release-dir', release_dir)
    assert status == 1
    assert 'not a git repository' in err


def test_import_git_not_installed(run, tmp_path, monkeypatch):
    empty = tmp_path / 'empty'
    empty.mkdir()
    monkeypatch.setenv('PATH', str(empty))
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('import', 'v1.2.0', '--repository', tmp_path,
                         '--release-dir', release_dir)
    assert status == 1
    assert 'git is not installed' in err
    assert 'Traceback' not in err
    assert list(release_dir.iterdir()) == []


def test_import_missing_release_dir(repository, run, tmp_path):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode()})
    git(repository, 'tag', 'v1.2.0')
    release_dir = tmp_path / 'missing'
    status, _, err = run('import', 'v1.2.0', '--repository', repository,
                         '--release-dir', release_dir)
    assert status == 1
    assert str(release_dir) in err
    assert not release_dir.exists()


@pytest.mark.parametrize('version', ['1.2.0', 'v1.2', 'v1.2.0-rc1', 'V1.2.0', '', 'main',
                                     'v1.2.0^{tree}', 'v1.2.0:x'])
def test_import_bad_version(run, tmp_path, version):
    with pytest.raises(SystemExit) as info:
        run('import', version, '--repository', tmp_path, '--release-dir', tmp_path)
    assert info.value.code == 2
    assert list(tmp_path.iterdir()) == []


def test_import_default_directories(repository, capsys, monkeypatch, tmp_path):
    # The default repository is the parent of the script directory, and the
    # default release directory is "release" next to the script.
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    (repository / IMPORT_PATH).unlink()
    tool = repository / 'ReleaseNotes'
    shutil.copy(SCRIPT_PATH, tool / 'generate-release-doc.py')
    module = load_script(tool / 'generate-release-doc.py', 'generate_release_doc_import')
    cwd = tmp_path / 'cwd'
    (cwd / 'release').mkdir(parents=True)
    monkeypatch.chdir(cwd)
    status, _, err = make_runner(module, capsys)('import', 'v1.2.0')
    assert status == 0, err
    assert (tool / 'release' / 'v1.2.0.yaml').read_bytes() == data
    assert list((cwd / 'release').iterdir()) == []


# --------------------------------------------------------------------------
# Changelog
# --------------------------------------------------------------------------

CHANGELOG_ENTRIES = [
    {'title': 'cephadm: apply OSD spec config to newly created OSDs', 'pr': 72573,
     'authors': ['Kushal Deb']},
    {'title': 'debian: fix ceph-common upgrades from radosgw 21.x', 'pr': 75125,
     'issues': [83564], 'authors': ['Kefu Chai']},
    {'title': 'auth/cephx: harden the `ticket_` *renewal*', 'pr': 72127,
     'authors': ['Dan van der Ster', 'Matthew Heler']},
]


def changelog_file(entries=CHANGELOG_ENTRIES, version='v1.0.0', flow=True):
    """Return a changelog file. With flow=True, each entry is one flow mapping
    on one line, as the command "changelog" writes it.
    """
    if not flow:
        return yaml.safe_dump({'changelog': {'version': version, 'entries': entries}},
                              sort_keys=False, allow_unicode=True, width=1000)
    lines = ['changelog:', f'  version: {version}', '  entries:']
    lines.extend('  - ' + json.dumps(entry, ensure_ascii=False) for entry in entries)
    return '\n'.join(lines) + '\n'


CHANGELOG_RELEASE = merged_file({'mds': {
    'name': 'MDS', 'notes': 'MDS note with [a link](https://a.example/mds).'}})

# The notes of CHANGELOG_RELEASE alone.
CHANGELOG_NOTES = {
    'rst': 'MDS\n---\n\n* MDS note with `a link <https://a.example/mds>`__.\n',
    'text': 'MDS\n---\n\n* MDS note with a link [1].\n\n'
            'Links\n-----\n\n[1] https://a.example/mds\n',
    'md': '## MDS\n\n* MDS note with [a link](https://a.example/mds).\n',
}

# The section "Changelog" of CHANGELOG_ENTRIES in each format.
CHANGELOG_SECTION = {
    'rst': '''\
Changelog
---------

* cephadm: apply OSD spec config to newly created OSDs (`pr#72573 <https://github.com/ceph/ceph/pull/72573>`__, Kushal Deb)
* debian: fix ceph-common upgrades from radosgw 21.x (`issue#83564 <https://tracker.ceph.com/issues/83564>`__, `pr#75125 <https://github.com/ceph/ceph/pull/75125>`__, Kefu Chai)
* auth/cephx: harden the \\`ticket\\_\\` \\*renewal\\* (`pr#72127 <https://github.com/ceph/ceph/pull/72127>`__, Dan van der Ster, Matthew Heler)
''',  # noqa: E501
    'text': '''\
Changelog
---------

* cephadm: apply OSD spec config to newly created OSDs (pr#72573, Kushal Deb)
* debian: fix ceph-common upgrades from radosgw 21.x (issue#83564, pr#75125, Kefu Chai)
* auth/cephx: harden the `ticket_` *renewal* (pr#72127, Dan van der Ster, Matthew Heler)
''',
    'md': '''\
## Changelog

* cephadm: apply OSD spec config to newly created OSDs ([pr#72573](https://github.com/ceph/ceph/pull/72573), Kushal Deb)
* debian: fix ceph-common upgrades from radosgw 21.x ([issue#83564](https://tracker.ceph.com/issues/83564), [pr#75125](https://github.com/ceph/ceph/pull/75125), Kefu Chai)
* auth/cephx: harden the \\`ticket\\_\\` \\*renewal\\* ([pr#72127](https://github.com/ceph/ceph/pull/72127), Dan van der Ster, Matthew Heler)
''',  # noqa: E501
}

# What a reader sees in each entry of CHANGELOG_ENTRIES.
CHANGELOG_PLAIN = [
    'cephadm: apply OSD spec config to newly created OSDs (pr#72573, Kushal Deb)',
    'debian: fix ceph-common upgrades from radosgw 21.x (issue#83564, pr#75125, Kefu Chai)',
    'auth/cephx: harden the `ticket_` *renewal* (pr#72127, Dan van der Ster, Matthew Heler)',
]

CHANGELOG_URLS = [
    ('https://github.com/ceph/ceph/pull/72573', 'pr#72573'),
    ('https://tracker.ceph.com/issues/83564', 'issue#83564'),
    ('https://github.com/ceph/ceph/pull/75125', 'pr#75125'),
    ('https://github.com/ceph/ceph/pull/72127', 'pr#72127'),
]


@pytest.fixture
def changelog_set(tmp_path):
    """Write release/v1.0.0.yaml and changelog/v1.0.0.yaml. Return the
    merged note file and the changelog file.
    """
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    changelog = write_note(tmp_path / 'changelog', 'v1.0.0.yaml', changelog_file())
    return release, changelog


@pytest.mark.parametrize('fmt', ['rst', 'text', 'md'])
def test_changelog_formats(run, changelog_set, fmt):
    # The section "Changelog" comes after the notes, and after "Links" in
    # "text".
    release, _ = changelog_set
    assert generate(run, release, fmt) == \
        CHANGELOG_NOTES[fmt] + '\n' + CHANGELOG_SECTION[fmt]


def test_changelog_html(run, changelog_set):
    release, _ = changelog_set
    html = Html(generate(run, release, 'html'))
    assert html.headings() == ['MDS', 'Changelog']
    assert html.links() == [('https://a.example/mds', 'a link')] + CHANGELOG_URLS
    assert [e['text'] for e in html.tags('li')][1:] == CHANGELOG_PLAIN
    assert html.inline() == []


def test_changelog_md_renders(run, changelog_set):
    release, _ = changelog_set
    html = render_md(generate(run, release, 'md'))
    assert html.headings() == ['MDS', 'Changelog']
    assert html.links() == [('https://a.example/mds', 'a link')] + CHANGELOG_URLS
    assert [e['text'] for e in html.tags('li')][1:] == CHANGELOG_PLAIN
    assert html.inline() == []


def test_changelog_text_has_no_link_numbers(run, changelog_set):
    release, _ = changelog_set
    out = generate(run, release, 'text')
    assert titles(out) == ['MDS', 'Links', 'Changelog']
    changelog = out[out.index('Changelog\n'):]
    assert re.search(r'\[[0-9]+\]', changelog) is None
    assert out.count('[1]') == 2


# A release with a highlight and a section with a negative priority.
CHANGELOG_ORDER_RELEASE = merged_file({
    'low': {'name': 'Low', 'priority': -5, 'notes': 'Low note.'},
    'mds': {'name': 'MDS', 'priority': 20,
            'notes': ['MDS note.', {'text': 'MDS highlight.', 'highlight': True}]},
})


def document_headings(document, fmt):
    """Return the section titles of a document of "generate"."""
    if fmt == 'html':
        return Html(document).headings()
    if fmt == 'md':
        return render_md(document).headings()
    return titles(document)


@pytest.mark.parametrize('fmt', FORMATS)
def test_changelog_is_the_last_section(run, tmp_path, fmt):
    # The section "Changelog" comes after each section of the notes, also
    # after a section with a negative priority. It is never in "Highlights".
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_ORDER_RELEASE)
    path = write_note(tmp_path / 'changelog', 'v1.0.0.yaml', changelog_file())
    out = generate(run, release, fmt)
    assert document_headings(out, fmt) == ['Highlights', 'MDS', 'Low', 'Changelog']
    errors = SCRIPT.Errors(quiet=True)
    notes = [SCRIPT.read_note(release, errors, None, 'merged', 'v1.0.0')]
    document = SCRIPT.compile_document(notes, SCRIPT.read_changelog(path, errors))
    assert errors.messages == []
    assert [(key, title, len(entries)) for key, title, entries in document.sections] == [
        ('highlights', 'Highlights', 1), ('mds', 'MDS', 1), ('low', 'Low', 1),
        ('changelog', 'Changelog', 3)]


# A title and an author with the markup of reStructuredText and of Markdown.
CHANGELOG_MARKUP_ENTRY = {'title': 'mds: *a* _b_ `c` <d> [x](y) https://x.example/z_ end',
                          'pr': 7, 'issues': [9], 'authors': ['A_ *B*']}
CHANGELOG_MARKUP_PLAIN = ('mds: *a* _b_ `c` <d> [x](y) https://x.example/z_ end'
                          ' (issue#9, pr#7, A_ *B*)')
CHANGELOG_MARKUP_LINE = {
    'rst': '* mds: \\*a\\* _b\\_ \\`c\\` <d> [x](y) https://x.example/z\\_ end'
           ' (`issue#9 <https://tracker.ceph.com/issues/9>`__,'
           ' `pr#7 <https://github.com/ceph/ceph/pull/7>`__, A\\_ \\*B\\*)',
    'md': '* mds: \\*a\\* \\_b\\_ \\`c\\` \\<d> \\[x\\](y)'
          ' https://x.example/z\\_ end'
          ' ([issue#9](https://tracker.ceph.com/issues/9),'
          ' [pr#7](https://github.com/ceph/ceph/pull/7), A\\_ \\*B\\*)',
    'text': '* ' + CHANGELOG_MARKUP_PLAIN,
}


@pytest.mark.parametrize('fmt', FORMATS)
def test_changelog_title_with_markup(run, tmp_path, fmt):
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    path = write_note(tmp_path / 'changelog', 'v1.0.0.yaml',
                      changelog_file(entries=[CHANGELOG_MARKUP_ENTRY]))
    status, _, err = run('check', path)
    assert status == 0, err
    out = generate(run, release, fmt)
    if fmt == 'html':
        html = Html(out)
        assert [e['text'] for e in html.tags('li')][1:] == [CHANGELOG_MARKUP_PLAIN]
        assert html.inline() == []
        assert html.links()[1:] == [
            ('https://x.example/z_', 'https://x.example/z_'),
            ('https://tracker.ceph.com/issues/9', 'issue#9'),
            ('https://github.com/ceph/ceph/pull/7', 'pr#7')]
        return
    assert out.endswith('\n' + CHANGELOG_MARKUP_LINE[fmt] + '\n')
    if fmt == 'md':
        html = render_md(out)
        assert [e['text'] for e in html.tags('li')][1:] == [CHANGELOG_MARKUP_PLAIN]
        assert html.inline() == []


def test_changelog_text_links_only_in_notes(run, tmp_path):
    # A note and the changelog link to the same pull request. In "text",
    # only the link of the note has a number and a line in "Links".
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', merged_file({'mds': {
        'name': 'MDS', 'notes': 'See [the fix](https://github.com/ceph/ceph/pull/72573).'}}))
    write_note(tmp_path / 'changelog', 'v1.0.0.yaml', changelog_file())
    assert generate(run, release, 'text') == (
        'MDS\n---\n\n* See the fix [1].\n\n'
        'Links\n-----\n\n[1] https://github.com/ceph/ceph/pull/72573\n\n'
        + CHANGELOG_SECTION['text'])


def test_changelog_with_section_key_changelog(run, tmp_path):
    # A section of the notes can have the key "changelog" with a different
    # title. Its notes keep the empty line between the bullets.
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', merged_file({'changelog': {
        'name': 'Log', 'notes': ['First note.', 'Second note.']}}))
    path = write_note(tmp_path / 'changelog', 'v1.0.0.yaml', changelog_file())
    status, _, err = run('check', release, path)
    assert status == 0, err
    assert generate(run, release) == ('Log\n---\n\n* First note.\n\n* Second note.\n\n'
                                      + CHANGELOG_SECTION['rst'])


@pytest.mark.parametrize('fmt', FORMATS)
def test_changelog_block_and_flow_styles(run, changelog_set, tmp_path, fmt):
    release, changelog = changelog_set
    flow = generate(run, release, fmt)
    changelog.write_text(changelog_file(flow=False), encoding='utf-8')
    assert '{' not in changelog.read_text(encoding='utf-8')
    assert generate(run, release, fmt) == flow


@pytest.mark.parametrize('fmt', FORMATS)
def test_changelog_selection(run, changelog_set, tmp_path, fmt):
    release, changelog = changelog_set
    automatic = generate(run, release, fmt)
    assert 'pr#72573' in automatic
    # --changelog names a file in a different directory.
    other = write_note(tmp_path / 'other', 'v1.0.0.yaml', changelog_file())
    changelog.unlink()
    without = generate(run, release, fmt)
    assert 'Changelog' not in without
    assert generate(run, release, fmt, '--changelog', other) == automatic
    # --no-changelog leaves out the automatic file.
    changelog.write_text(changelog_file(), encoding='utf-8')
    assert generate(run, release, fmt, '--no-changelog') == without


@pytest.mark.parametrize('fmt', ['rst', 'text', 'md'])
def test_changelog_none_gives_the_same_bytes(run, tmp_path, fmt):
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    assert generate(run, release, fmt) == CHANGELOG_NOTES[fmt]
    (tmp_path / 'changelog').mkdir()
    write_note(tmp_path / 'changelog', 'v1.0.1.yaml', changelog_file(version='v1.0.1'))
    assert generate(run, release, fmt) == CHANGELOG_NOTES[fmt]


def test_changelog_without_notes(run, tmp_path):
    # A release with only a prelude has the changelog after the prelude.
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml',
                         'release-notes:\n  version: v1.0.0\n  prelude: A hotfix.\n')
    write_note(tmp_path / 'changelog', 'v1.0.0.yaml', changelog_file())
    assert generate(run, release) == 'A hotfix.\n\n' + CHANGELOG_SECTION['rst']
    assert generate(run, release, 'text') == 'A hotfix.\n\n' + CHANGELOG_SECTION['text']
    assert generate(run, release, 'md') == 'A hotfix.\n\n' + CHANGELOG_SECTION['md']


def test_changelog_with_note_directory(run, changelog_set, tmp_path):
    # A directory of note files has no version, so there is no automatic
    # changelog. --changelog adds one.
    _, changelog = changelog_set
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('A note.'))
    assert generate(run, source) == 'MDS\n---\n\n* A note.\n'
    assert generate(run, source, 'rst', '--changelog', changelog) == \
        'MDS\n---\n\n* A note.\n\n' + CHANGELOG_SECTION['rst']


@pytest.mark.parametrize('name, text', [
    ('notes.yaml', CHANGELOG_RELEASE),
    ('v1.0.0.yaml', note('A note file with the name of a release.')),
], ids=['merged-file-other-name', 'note-file-release-name'])
def test_changelog_only_for_release_file_name(run, tmp_path, name, text):
    source = write_note(tmp_path / 'release', name, text)
    write_note(tmp_path / 'changelog', 'v1.0.0.yaml', changelog_file())
    write_note(tmp_path / 'changelog', name, changelog_file())
    assert 'Changelog' not in generate(run, source)


def test_changelog_version_mismatch(run, changelog_set, tmp_path):
    release, _ = changelog_set
    other = write_note(tmp_path / 'other', 'v1.0.1.yaml', changelog_file(version='v1.0.1'))
    output = tmp_path / 'out.rst'
    status, out, err = run('generate', release, '--changelog', other, '-o', output)
    assert status == 1
    assert out == ''
    assert err == (f'{other}: error: --changelog: the changelog is of v1.0.1, but the release'
                   ' file is of v1.0.0\nFound 1 error.\n')
    assert not output.exists()


def test_changelog_option_and_no_changelog(run, changelog_set):
    release, changelog = changelog_set
    with pytest.raises(SystemExit) as info:
        run('generate', release, '--changelog', changelog, '--no-changelog')
    assert info.value.code == 2


def test_changelog_automatic_file_not_valid(run, changelog_set, tmp_path):
    release, changelog = changelog_set
    changelog.write_text(changelog_file(entries=[{'title': 'x', 'pr': 0}]), encoding='utf-8')
    output = tmp_path / 'out.rst'
    status, _, err = run('generate', release, '-o', output)
    assert status == 1
    assert f'{changelog}: error: changelog.entries[0].pr: must be an integer larger than 0' \
        in err
    assert not output.exists()
    assert generate(run, release, 'rst', '--no-changelog') == CHANGELOG_NOTES['rst']


def test_changelog_option_file_missing(run, changelog_set, tmp_path):
    release, _ = changelog_set
    status, _, err = run('generate', release, '--changelog', tmp_path / 'v1.0.0.yaml')
    assert status == 1
    assert f'{tmp_path / "v1.0.0.yaml"}: error: cannot read the file' in err


def test_changelog_option_note_file(run, changelog_set):
    release, _ = changelog_set
    status, _, err = run('generate', release, '--changelog', release)
    assert status == 1
    assert f"{release}: error: not a changelog file: the top level has no key 'changelog'" \
        in err


def test_generate_changelog_file_as_source(run, changelog_set):
    _, changelog = changelog_set
    status, out, err = run('generate', changelog)
    assert status == 1
    assert out == ''
    assert f'{changelog}: error: a changelog file is not a note file' in err


def test_check_changelog_file(run, changelog_set, tmp_path):
    release, changelog = changelog_set
    status, out, err = run('check', changelog)
    assert status == 0, err
    assert out == 'OK: 0 note files valid, 1 changelog file valid.\n'
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('A note.'))
    other = write_note(tmp_path / 'other', 'v1.0.1.yaml', changelog_file(version='v1.0.1'))
    status, out, err = run('check', source, release, changelog, other)
    assert status == 0, err
    assert out == 'OK: 2 note files valid, 2 changelog files valid.\n'


def test_check_changelog_without_authors(run, tmp_path):
    path = write_note(tmp_path, 'v1.0.0.yaml', changelog_file(entries=[
        {'title': 'mds: a fix', 'pr': 1}, {'title': 'osd: a fix', 'pr': 2, 'issues': [3, 4],
                                           'authors': []}]))
    status, _, err = run('check', path)
    assert status == 0, err
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    out = generate(run, release, 'text', '--changelog', path)
    assert out.endswith('* mds: a fix (pr#1)\n* osd: a fix (issue#3, issue#4, pr#2)\n')


def test_check_changelog_in_note_directory(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('A note.'))
    path = write_note(source, 'v1.0.0.yaml', changelog_file())
    status, _, err = run('check', source)
    assert status == 1
    assert f'{path}: error: a directory of note files must not hold a changelog file. Keep the' \
        ' changelog files in ReleaseNotes/changelog/. To check a changelog file, give its' \
        ' path, or run "check" with no path.' in err


def check_tree(tmp_path):
    """Make the directories next, release and changelog with valid files.
    Return the three paths.
    """
    root = tmp_path / 'tree'
    next_dir, release_dir, changelog_dir = root / 'next', root / 'release', root / 'changelog'
    for directory in (next_dir, release_dir, changelog_dir):
        write_note(directory, '.gitignore', '')
    write_note(next_dir, 'a.yaml', note('A note.'))
    write_note(next_dir, 'prelude.yaml', prelude_file('The prelude.'))
    write_note(release_dir, 'v1.0.0.yaml', CHANGELOG_RELEASE)
    write_note(release_dir, 'v1.1.0.yaml', merged_file(
        {'osd': {'name': 'OSD', 'notes': 'OSD note.'}}, 'v1.1.0'))
    write_note(changelog_dir, 'v1.0.0.yaml', changelog_file())
    return next_dir, release_dir, changelog_dir


def check_dirs(run, next_dir, release_dir, changelog_dir):
    return run('check', '--source-dir', next_dir, '--release-dir', release_dir,
               '--changelog-dir', changelog_dir)


def test_check_tree(run, tmp_path):
    status, out, err = check_dirs(run, *check_tree(tmp_path))
    assert status == 0, err
    assert out == 'OK: 2 note files, 2 merged note files and 1 changelog file valid.\n'
    assert err == ''


RELEASE_DIR_ENTRY = ('unexpected entry: a release directory has only regular files with the'
                     ' name vX.Y.Z.yaml, the merged note files of the releases')
CHANGELOG_DIR_ENTRY = ('unexpected entry: a changelog directory has only regular files with'
                       ' the name vX.Y.Z.yaml, the changelog files of the releases')

# Each case: (directory, file name, content, message). The tree of
# check_tree() gets the file.
CHECK_TREE_ERRORS = {
    'changelog-in-release': (
        'release', 'v1.2.0.yaml', changelog_file(version='v1.2.0'),
        "not a merged note file of a release: the file is a changelog file (the top level"
        " has the key 'changelog')"),
    'note-in-release': (
        'release', 'v1.2.0.yaml', note('A note.'),
        "not a merged note file of a release: release-notes has no key 'version'"),
    'release-yml': (
        'release', 'v1.2.3.yml', merged_file({'mds': {'name': 'MDS', 'notes': 'Note.'}},
                                             'v1.2.3'),
        RELEASE_DIR_ENTRY),
    'release-txt': ('release', 'foo.txt', 'text\n', RELEASE_DIR_ENTRY),
    'release-other-name': (
        'release', 'notes.yaml', merged_file({'mds': {'name': 'MDS', 'notes': 'Note.'}}),
        RELEASE_DIR_ENTRY),
    'release-version-differs': (
        'release', 'v1.2.0.yaml', merged_file({'mds': {'name': 'MDS', 'notes': 'Note.'}},
                                              'v1.3.0'),
        "release-notes.version: the version 'v1.3.0' is different from the expected version"
        " 'v1.2.0'"),
    'merged-in-changelog': (
        'changelog', 'v1.2.0.yaml', merged_file({'mds': {'name': 'MDS', 'notes': 'Note.'}},
                                                'v1.2.0'),
        "not a changelog file: the top level has no key 'changelog'"),
    'note-in-changelog': (
        'changelog', 'v1.2.0.yaml', note('A note.'),
        "not a changelog file: the top level has no key 'changelog'"),
    'changelog-yml': ('changelog', 'v1.2.3.yml', changelog_file(version='v1.2.3'),
                      CHANGELOG_DIR_ENTRY),
    'changelog-txt': ('changelog', 'changelog.txt', 'text\n', CHANGELOG_DIR_ENTRY),
    'changelog-version-differs': (
        'changelog', 'v1.2.0.yaml', changelog_file(version='v1.3.0'),
        'changelog.version: the file name gives v1.2.0, but the file has v1.3.0'),
    'changelog-in-next': (
        'next', 'v1.2.0.yaml', changelog_file(version='v1.2.0'),
        'a directory of note files must not hold a changelog file. Keep the changelog files'
        ' in ReleaseNotes/changelog/. To check a changelog file, give its path, or run'
        ' "check" with no path.'),
    'merged-in-next': (
        'next', 'v1.2.0.yaml', merged_file({'mds': {'name': 'MDS', 'notes': 'Note.'}},
                                           'v1.2.0'),
        "a merged note file of a release (release-notes has the key 'version') is not"
        ' permitted in a directory of note files. Give the merged note file as a path.'),
}


@pytest.mark.parametrize('case', CHECK_TREE_ERRORS)
def test_check_tree_errors(run, tmp_path, case):
    directory, name, text, message = CHECK_TREE_ERRORS[case]
    dirs = check_tree(tmp_path)
    path = write_note(tmp_path / 'tree' / directory, name, text)
    status, out, err = check_dirs(run, *dirs)
    assert status == 1
    assert out == ''
    assert err == f'{path}: error: {message}\nFound 1 error.\n'


@pytest.mark.parametrize('directory', ['release', 'changelog'])
def test_check_tree_subdirectory(run, tmp_path, directory):
    dirs = check_tree(tmp_path)
    path = tmp_path / 'tree' / directory / 'v1.2.0.yaml'
    path.mkdir()
    status, _, err = check_dirs(run, *dirs)
    assert status == 1
    message = RELEASE_DIR_ENTRY if directory == 'release' else CHANGELOG_DIR_ENTRY
    assert err == f'{path}: error: {message}\nFound 1 error.\n'


def test_check_tree_without_release_and_changelog(run, tmp_path):
    # An older branch has no release directory and no changelog directory.
    next_dir, release_dir, changelog_dir = check_tree(tmp_path)
    shutil.rmtree(release_dir)
    shutil.rmtree(changelog_dir)
    status, out, err = check_dirs(run, next_dir, release_dir, changelog_dir)
    assert status == 0, err
    assert out == 'OK: 2 note files, 0 merged note files and 0 changelog files valid.\n'


@pytest.mark.parametrize('directory', ['release', 'changelog'])
def test_check_tree_not_a_directory(run, tmp_path, directory):
    dirs = check_tree(tmp_path)
    path = tmp_path / 'tree' / directory
    shutil.rmtree(path)
    path.write_text('text\n', encoding='utf-8')
    status, _, err = check_dirs(run, *dirs)
    assert status == 1
    assert err == f'{path}: error: not a directory\nFound 1 error.\n'


def test_check_tree_source_dir_missing(run, tmp_path):
    next_dir, release_dir, changelog_dir = check_tree(tmp_path)
    shutil.rmtree(next_dir)
    status, _, err = check_dirs(run, next_dir, release_dir, changelog_dir)
    assert status == 1
    assert err == f'{next_dir}: error: no such directory\nFound 1 error.\n'


def test_check_tree_reports_all_errors(run, tmp_path):
    next_dir, release_dir, changelog_dir = check_tree(tmp_path)
    write_note(next_dir, 'b.txt', 'text\n')
    write_note(release_dir, 'foo.txt', 'text\n')
    write_note(changelog_dir, 'v1.2.0.yaml', CHANGELOG_RELEASE)
    status, _, err = check_dirs(run, next_dir, release_dir, changelog_dir)
    assert status == 1
    assert str(next_dir / 'b.txt') in err
    assert f'{release_dir / "foo.txt"}: error: {RELEASE_DIR_ENTRY}' in err
    assert f'{changelog_dir / "v1.2.0.yaml"}: error: not a changelog file' in err
    assert err.endswith('Found 3 errors.\n')


@pytest.mark.parametrize('option', ['--source-dir', '--release-dir', '--changelog-dir'])
def test_check_path_and_directory_option(run, capsys, tmp_path, option):
    next_dir, _, _ = check_tree(tmp_path)
    with pytest.raises(SystemExit) as raised:
        run('check', next_dir, option, tmp_path)
    assert raised.value.code == 2
    assert 'check: error: give PATH or the directory options, not both' \
        in capsys.readouterr().err


def test_check_default_release_and_changelog_dirs(script_copy):
    tool, cwd, run_copy = script_copy
    write_note(tool / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    write_note(tool / 'changelog', 'v1.0.0.yaml', changelog_file())
    # The command does not read the directories of the current directory.
    write_note(cwd / 'release', 'foo.txt', 'text\n')
    write_note(cwd / 'changelog', 'foo.txt', 'text\n')
    status, out, err = run_copy('check')
    assert status == 0, err
    assert out == 'OK: 1 note file, 1 merged note file and 1 changelog file valid.\n'
    path = write_note(tool / 'changelog', 'v1.1.0.yaml', CHANGELOG_RELEASE)
    status, _, err = run_copy('check')
    assert status == 1
    assert f'{path}: error: not a changelog file' in err


def test_release_refuses_changelog_in_source_dir(run, tmp_path):
    source = tmp_path / 'next'
    write_note(source, 'a.yaml', note('A note.'))
    path = write_note(source, 'v1.0.0.yaml', changelog_file())
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v1.2.0', '--source-dir', source, '--release-dir',
                         release_dir)
    assert status == 1
    assert f'{path}: error: a directory of note files must not hold a changelog file' in err
    assert list(release_dir.iterdir()) == []
    assert sorted(p.name for p in source.iterdir()) == ['a.yaml', 'v1.0.0.yaml']


def test_release_leaves_changelog_dir(run, note_set, tmp_path):
    changelog_dir = tmp_path / 'changelog'
    files = {'.gitignore': b'',
             'v1.0.0.yaml': changelog_file().encode(),
             'v22.2.0.yaml': changelog_file(version='v22.2.0').encode(),
             'bad.yaml': b'not: [valid\n'}
    for name, data in files.items():
        write_note(changelog_dir, name, '').write_bytes(data)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    status, _, err = run('release', 'v22.2.0', '--source-dir', note_set, '--release-dir',
                         release_dir)
    assert status == 0, err
    assert {p.name: p.read_bytes() for p in changelog_dir.iterdir()} == files


CHANGELOG_TOP_LEVEL = "the top level must be a mapping with exactly one key, 'changelog'"
CHANGELOG_ENTRY_KEYS = "the permitted keys are 'title', 'pr', 'issues', 'authors'"
CHANGELOG_TITLE_ERROR = 'must be a string that is not empty and that has one line'
CHANGELOG_NUMBER_ERROR = 'must be an integer larger than 0'
CHANGELOG_NO_ENTRY = ('changelog.entries: must be a list with one entry or more. Delete the'
                      ' file if the release has no changelog.')


def _entries(*changes):
    """Return CHANGELOG_ENTRIES with the changes: (index, key, value). The
    value None deletes the key.
    """
    entries = [dict(entry) for entry in CHANGELOG_ENTRIES]
    for index, key, value in changes:
        if value is None:
            del entries[index][key]
        else:
            entries[index][key] = value
    return entries


CHANGELOG_ERRORS = {
    'other-top-level-key': ('changelog:\n  version: v1.0.0\n  entries: []\nother: x\n',
                            CHANGELOG_TOP_LEVEL),
    'changelog-list': ('changelog: [x]\n', 'changelog: must be a mapping'),
    'unknown-key': ('changelog:\n  version: v1.0.0\n  owner: x\n  entries: []\n',
                    "changelog: unknown key 'owner'; the permitted keys are 'version',"
                    " 'entries'"),
    'version-missing': ('changelog:\n  entries: []\n', "changelog: the key 'version' is missing"),
    'entries-missing': ('changelog:\n  version: v1.0.0\n',
                        "changelog: the key 'entries' is missing"),
    'version-not-valid': ('changelog:\n  version: v1.0\n  entries: []\n',
                          "changelog.version: the version 'v1.0' is not valid; use the format"
                          ' vX.Y.Z, for example v20.2.0'),
    'version-number': ('changelog:\n  version: 1.0\n  entries: []\n',
                       'changelog.version: the version 1.0 is not valid'),
    'version-other': (changelog_file(version='v1.0.1'),
                      'changelog.version: the file name gives v1.0.0, but the file has v1.0.1'),
    'entries-empty': ('changelog:\n  version: v1.0.0\n  entries: []\n', CHANGELOG_NO_ENTRY),
    'entries-null': ('changelog:\n  version: v1.0.0\n  entries:\n', CHANGELOG_NO_ENTRY),
    'entries-mapping': ('changelog:\n  version: v1.0.0\n  entries: {a: b}\n',
                        CHANGELOG_NO_ENTRY),
    'entry-string': (changelog_file(entries=['x']),
                     "changelog.entries[0]: must be a mapping with the keys 'title' and 'pr',"
                     " and the optional keys 'issues' and 'authors'"),
    'entry-unknown-key': (changelog_file(entries=_entries((1, 'url', 'x'))),
                          f"changelog.entries[1]: unknown key 'url'; {CHANGELOG_ENTRY_KEYS}"),
    'title-missing': (changelog_file(entries=_entries((2, 'title', None))),
                      "changelog.entries[2]: the key 'title' is missing"),
    'pr-missing': (changelog_file(entries=_entries((0, 'pr', None))),
                   "changelog.entries[0]: the key 'pr' is missing"),
    'title-empty': (changelog_file(entries=_entries((1, 'title', ''))),
                    f'changelog.entries[1].title: {CHANGELOG_TITLE_ERROR}'),
    'title-white-space': (changelog_file(entries=_entries((1, 'title', '   '))),
                          f'changelog.entries[1].title: {CHANGELOG_TITLE_ERROR}'),
    'title-two-lines': (changelog_file(entries=_entries((1, 'title', 'one\ntwo'))),
                        f'changelog.entries[1].title: {CHANGELOG_TITLE_ERROR}'),
    'title-number': (changelog_file(entries=_entries((1, 'title', 5))),
                     f'changelog.entries[1].title: {CHANGELOG_TITLE_ERROR}'),
    'title-list': (changelog_file(entries=_entries((1, 'title', ['x']))),
                   f'changelog.entries[1].title: {CHANGELOG_TITLE_ERROR}'),
    'title-tab': (changelog_file(entries=_entries((0, 'title', 'a\tb'))),
                  'changelog.entries[0].title, line 1: the text has the control character'
                  ' U+0009. Use spaces.'),
    'title-control-at-start': (changelog_file(entries=_entries((0, 'title', '\x1fab'))),
                               'changelog.entries[0].title, line 1: the text has the control'
                               ' character U+001F. Remove it.'),
    'title-line-separator': ('changelog:\n  version: v1.0.0\n  entries:\n'
                             '  - {title: "a\\u2028b", pr: 1}\n',
                             'changelog.entries[0].title, line 1: the text has the control'
                             ' character U+2028. Remove it.'),
    'title-surrogate': ('changelog:\n  version: v1.0.0\n  entries:\n'
                        '  - {title: "a \\ud800", pr: 1}\n',
                        'changelog.entries[0].title: the text has a character that UTF-8'
                        ' cannot encode at position 2'),
    'pr-zero': (changelog_file(entries=_entries((1, 'pr', 0))),
                f'changelog.entries[1].pr: {CHANGELOG_NUMBER_ERROR}'),
    'pr-negative': (changelog_file(entries=_entries((1, 'pr', -5))),
                    f'changelog.entries[1].pr: {CHANGELOG_NUMBER_ERROR}'),
    'pr-bool': ('changelog:\n  version: v1.0.0\n  entries:\n  - {title: x, pr: true}\n',
                f'changelog.entries[0].pr: {CHANGELOG_NUMBER_ERROR}'),
    'pr-string': (changelog_file(entries=_entries((1, 'pr', '72573'))),
                  f'changelog.entries[1].pr: {CHANGELOG_NUMBER_ERROR}'),
    'pr-float': (changelog_file(entries=_entries((1, 'pr', 1.0))),
                 f'changelog.entries[1].pr: {CHANGELOG_NUMBER_ERROR}'),
    'pr-duplicate': (changelog_file(entries=_entries((2, 'pr', 72573))),
                     'changelog.entries[2].pr: the pull request 72573 is also in entries[0]'),
    'issues-not-list': (changelog_file(entries=_entries((1, 'issues', 83564))),
                        'changelog.entries[1].issues: must be a list of integers larger'
                        ' than 0'),
    'issue-zero': (changelog_file(entries=_entries((1, 'issues', [1, 0]))),
                   f'changelog.entries[1].issues[1]: {CHANGELOG_NUMBER_ERROR}'),
    'issue-bool': ('changelog:\n  version: v1.0.0\n  entries:\n'
                   '  - {title: x, pr: 1, issues: [false]}\n',
                   f'changelog.entries[0].issues[0]: {CHANGELOG_NUMBER_ERROR}'),
    'authors-string': (changelog_file(entries=_entries((0, 'authors', 'Kushal Deb'))),
                       'changelog.entries[0].authors: must be a list of names'),
    'author-empty': (changelog_file(entries=_entries((2, 'authors', ['A', ' ']))),
                     f'changelog.entries[2].authors[1]: {CHANGELOG_TITLE_ERROR}'),
    'author-two-lines': (changelog_file(entries=_entries((2, 'authors', ['A\nB']))),
                         f'changelog.entries[2].authors[0]: {CHANGELOG_TITLE_ERROR}'),
    'duplicate-key': ('changelog:\n  version: v1.0.0\n  entries:\n'
                      '  - {title: x, pr: 1, pr: 2}\n', 'not valid YAML'),
    'yaml-syntax': ('changelog: [\n', 'not valid YAML'),
}


@pytest.mark.parametrize('text, message', CHANGELOG_ERRORS.values(),
                         ids=CHANGELOG_ERRORS.keys())
def test_check_changelog_error(run, tmp_path, text, message):
    path = write_note(tmp_path, 'v1.0.0.yaml', text)
    status, out, err = run('check', path)
    assert status == 1
    assert out == ''
    assert f'{path}: error: {message}' in err, err
    assert 'Traceback' not in err


def test_check_changelog_duplicate_key(run, tmp_path):
    path = write_note(tmp_path, 'v1.0.0.yaml', CHANGELOG_ERRORS['duplicate-key'][0])
    status, _, err = run('check', path)
    assert status == 1
    assert "found duplicate key 'pr'" in err


@pytest.mark.parametrize('name', ['changelog.yaml', 'v1.0.0.yml', 'v1.0.yaml', 'V1.0.0.yaml'])
def test_check_changelog_file_name(run, tmp_path, name):
    path = write_note(tmp_path, name, changelog_file())
    status, _, err = run('check', path)
    assert status == 1
    assert f'{path}: error: a changelog file must have the name vX.Y.Z.yaml' in err


CHANGELOG_TITLE_RESERVED = ("the title {!r} is reserved for the list of the pull requests of a"
                            " release. Use the name of the component.")


@pytest.mark.parametrize('title', ['Changelog', 'changelog', ' CHANGELOG '])
def test_section_list_title_changelog_is_reserved(run, tmp_path, sections_file, title):
    write_sections(sections_file, {'mds': 'MDS', 'log': title})
    status, _, err = run('check', write_note(tmp_path, 'a.yaml', note('A note.')))
    assert status == 1
    assert f'{sections_file}: error: section list: sections.log: ' \
        + CHANGELOG_TITLE_RESERVED.format(title.strip()) in err


def test_merged_note_file_name_changelog_is_reserved(run, tmp_path):
    path = write_note(tmp_path, 'v1.0.0.yaml', merged_file({'mds': {
        'name': 'Changelog', 'notes': 'x'}}))
    status, _, err = run('check', path)
    assert status == 1
    assert f'{path}: error: release-notes.section.mds.name: ' \
        + CHANGELOG_TITLE_RESERVED.format('Changelog') in err


def test_real_section_list_comment_names_changelog():
    text = (SCRIPT_PATH.parent / 'sections.yaml').read_text(encoding='utf-8')
    assert '"Changelog"' in text


# Titles that are markup in reStructuredText or in Markdown.
CHANGELOG_MARKUP_TITLES = [
    '- a bullet', '+ a bullet', '* a bullet', '\u2022 a bullet', '1. one', '#. auto', '(a) item',
    'i) roman', '.. comment', '.. note:: x', '>>> doctest', '-v option', '--option x',
    '/V option', ':field: value', '| line block', '=====', '----', 'a :: b', 'ends with::',
    'word_ reference', 'a [1]_ footnote', '`text <https://x.example/>`_', '|sub| text',
    '*em* and **strong**', '``literal``', ':ref:`label`', 'https://x.example/a_ url',
    'user@example.com', 'a\\b c\\', '<b>html</b> &amp; entity', '[link](https://x.example)',
    '# heading', '> quote', '    four spaces', 'trailing backslash\\', '_leading _underscore',
    'tab-like  two spaces', '\u65e5\u672c\u8a9e title', 'x' * 300,
]


def escape_corpus():
    """Return titles with each ASCII punctuation character at the start, in the
    middle and at the end, and the titles of CHANGELOG_MARKUP_TITLES.
    """
    titles = []
    for char in string.punctuation:
        titles.extend([f'{char}start of title', f'mid{char}dle {char}{char} of title',
                       f'end of title{char}'])
    return titles + CHANGELOG_MARKUP_TITLES


@pytest.fixture
def corpus_set(tmp_path):
    """Write a release and a changelog with one entry for each title of the corpus."""
    titles = escape_corpus()
    entries = [{'title': title, 'pr': i, 'issues': [1000 + i], 'authors': [f'A_{title[:3]}*']}
               for i, title in enumerate(titles, 1)]
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    changelog = write_note(tmp_path / 'changelog', 'v1.0.0.yaml',
                           changelog_file(entries=entries))
    plain = [' '.join(f"{entry['title'].strip()} (issue#{1000 + i}, pr#{i},"
                      f" {entry['authors'][0]})".split())
             for i, entry in enumerate(entries, 1)]
    return release, changelog, plain


def test_changelog_escape_corpus_check(run, corpus_set):
    _, changelog, plain = corpus_set
    status, _, err = run('check', changelog)
    assert status == 0, err
    assert len(plain) == 3 * 32 + len(CHANGELOG_MARKUP_TITLES)


def test_changelog_escape_corpus_html(run, corpus_set):
    release, _, plain = corpus_set
    html = Html(generate(run, release, 'html'))
    assert html.headings() == ['MDS', 'Changelog']
    assert [e['text'] for e in html.tags('li')][1:] == plain
    assert html.inline() == []
    urls = [url for url, text in html.links() if text.startswith(('pr#', 'issue#'))]
    assert urls == [url for i in range(1, len(plain) + 1)
                    for url in (f'https://tracker.ceph.com/issues/{1000 + i}',
                                f'https://github.com/ceph/ceph/pull/{i}')]


def test_changelog_escape_corpus_md(run, corpus_set):
    release, _, plain = corpus_set
    html = render_md(generate(run, release, 'md'))
    assert html.headings() == ['MDS', 'Changelog']
    assert [e['text'] for e in html.tags('li')][1:] == plain
    assert html.inline() == []
    assert len([text for _, text in html.links() if text.startswith(('pr#', 'issue#'))]) \
        == 2 * len(plain)


def test_changelog_escape_corpus_text(run, corpus_set):
    release, _, plain = corpus_set
    out = generate(run, release, 'text')
    lines = out[out.index('\nChangelog\n'):].split('\n')[4:-1]
    assert [' '.join(line[2:].split()) for line in lines] == plain


def test_changelog_read_back_finds_a_difference(monkeypatch, tmp_path):
    # The read-back compares what docutils shows with the text of each
    # entry. A writer that does not escape a title gives a different text.
    monkeypatch.setattr(SCRIPT, 'rst_title', lambda title: title)
    path = write_note(tmp_path, 'v1.0.0.yaml', changelog_file(entries=[
        {'title': 'mds: fine', 'pr': 1}, {'title': 'osd: *bold* fix', 'pr': 2}]))
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.read_changelog(path, errors) is None
    assert errors.messages == [
        f'{path}: error: changelog.entries[1]: the script cannot convert the entry to'
        ' reStructuredText: docutils reads a different text or structure. Simplify the'
        ' markup of the entry.']


def test_changelog_read_back_finds_a_system_message(monkeypatch, tmp_path):
    monkeypatch.setattr(SCRIPT, 'rst_title', lambda title: title)
    path = write_note(tmp_path, 'v1.0.0.yaml', changelog_file(entries=[
        {'title': 'mds: fine', 'pr': 1}, {'title': 'osd: *open', 'pr': 2}]))
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.read_changelog(path, errors) is None
    assert len(errors.messages) == 1
    assert errors.messages[0].startswith(
        f'{path}: error: changelog.entries[1], line 1: the script cannot convert the entry to'
        ' reStructuredText: reStructuredText WARNING/2:')


def test_changelog_read_back_finds_a_missing_url(monkeypatch, tmp_path):
    monkeypatch.setattr(SCRIPT, 'markdown_urls', lambda blocks: ['https://other.example/'])
    path = write_note(tmp_path, 'v1.0.0.yaml', changelog_file())
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.read_changelog(path, errors) is None
    assert len(errors.messages) == 3
    assert errors.messages[0] == (
        f'{path}: error: changelog.entries[0]: the script cannot convert the entry to'
        ' reStructuredText: docutils reads different link URLs. Simplify the links of the'
        ' entry.')


def test_changelog_read_back_finds_a_different_structure(monkeypatch, tmp_path):
    rst_title = SCRIPT.rst_title
    monkeypatch.setattr(SCRIPT, 'rst_title',
                        lambda title: 'Other' if title == 'Changelog' else rst_title(title))
    path = write_note(tmp_path, 'v1.0.0.yaml', changelog_file())
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.read_changelog(path, errors) is None
    assert errors.messages == [
        f"{path}: error: section 'changelog': docutils reads the title 'Other', but the"
        " expected title is 'Changelog'. the script cannot convert the note to"
        ' reStructuredText.']


def test_compile_release_with_changelog(changelog_set, capsys):
    release, path = changelog_set
    errors = SCRIPT.Errors(quiet=True)
    changelog = SCRIPT.read_changelog(path, errors, 'v1.0.0')
    assert errors.messages == []
    assert SCRIPT.compile_release(release, errors, 'v1.0.0', changelog) == \
        CHANGELOG_NOTES['rst'] + '\n' + CHANGELOG_SECTION['rst']
    assert SCRIPT.compile_release(release, errors, 'v1.0.0') == CHANGELOG_NOTES['rst']
    assert errors.messages == []
    assert SCRIPT.read_changelog(path, errors, 'v1.0.1') is None
    assert errors.messages == [
        f"{path}: error: changelog.version: the version 'v1.0.0' is different from the"
        " expected version 'v1.0.1'"]
    assert capsys.readouterr() == ('', '')


def test_changelog_size(run, tmp_path):
    # The changelog of a major release has about 3100 entries.
    entries = [{'title': f'component: change number {i} with `code_` and *text*', 'pr': i,
                'issues': [i + 100000], 'authors': ['First Author', 'Second Author']}
               for i in range(1, 3101)]
    release = write_note(tmp_path / 'release', 'v1.0.0.yaml', CHANGELOG_RELEASE)
    changelog = write_note(tmp_path / 'changelog', 'v1.0.0.yaml',
                           changelog_file(entries=entries))
    # The test has no time limit: the load of a CI host changes the time
    # too much. The ctest timeout of make check stops a run that does not end.
    status, _, err = run('check', changelog)
    assert status == 0, err
    for fmt in FORMATS:
        assert 'change number 3100 ' in generate(run, release, fmt)


def test_news_ignores_changelog_dir(news_dirs, tmp_path):
    next_dir, release_dir, news = news_dirs
    write_note(next_dir, 'a.yaml', note('Unreleased note.'))
    write_note(release_dir, 'v1.0.0.yaml', CHANGELOG_RELEASE)
    before = news()
    assert before[1] == []
    changelog_dir = tmp_path / 'changelog'
    write_note(changelog_dir, 'v1.0.0.yaml', changelog_file())
    assert news() == before
    write_note(changelog_dir, 'v1.0.0.yaml', 'changelog: [not valid\n')
    write_note(changelog_dir, 'other.txt', 'x\n')
    assert news() == before
    assert 'Changelog' not in before[0]


def test_next_ignores_changelog_dir(next_dir, tmp_path):
    directory, compile_next = next_dir
    write_note(directory, 'a.yaml', note('A note.'))
    before = compile_next()
    write_note(directory.parent / 'changelog', 'v1.0.0.yaml', 'changelog: [not valid\n')
    assert compile_next() == before


# "changelog" reads a scratch git repository. A merge of GitHub has the
# title of the pull request in its body. A merge of ptl-tool has only the
# subjects of the commits, or also the trailers of the pull request.
class History:
    """Make commits in a scratch repository with fixed dates. Each git call
    is one minute after the previous call.
    """

    def __init__(self, path):
        self.path = path
        self.time = 1700000000

    def git(self, *args, author='Test Author', email=None):
        self.time += 60
        date = f'@{self.time} +0000'
        email = email or f'{author.split()[0].lower()}@example.com'
        env = dict(os.environ, GIT_AUTHOR_NAME=author, GIT_AUTHOR_EMAIL=email,
                   GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date)
        result = subprocess.run(['git', '-C', str(self.path)] + list(args), env=env,
                                capture_output=True, check=False)
        assert result.returncode == 0, result.stderr
        return result.stdout.decode('utf-8').strip()

    def commit(self, message, author='Test Author', email=None):
        self.git('commit', '-q', '--allow-empty', '-m', message, author=author, email=email)
        return self.git('rev-parse', 'HEAD')

    def merge(self, message, commits, base='main'):
        """Make the commits (message, author) on a branch from "base", and merge
        the branch into main with the message. Return the merge commit.
        """
        self.git('checkout', '-q', '--detach', base)
        for text, author in commits:
            self.commit(text, author)
        head = self.git('rev-parse', 'HEAD')
        self.git('checkout', '-q', 'main')
        self.git('merge', '-q', '--no-ff', '-m', message, head)
        return self.git('rev-parse', 'HEAD')

    def github(self, number, title, commits, body=''):
        return self.merge(f'Merge pull request #{number} from user/branch-{number}\n\n{title}'
                          f'\n{body}', commits)

    def ptl(self, number, commits):
        subjects = ''.join(f'\t{text.split(chr(10))[0]}\n' for text, _ in reversed(commits))
        return self.merge(f'Merge PR #{number} into main\n\n* refs/pull/{number}/head:\n'
                          f'{subjects}\nReviewed-by: A Reviewer <reviewer@example.com>\n',
                          commits)

    def tag(self, name, commit='HEAD'):
        self.git('tag', '-a', '-m', name, name, commit)

    def ceph_release(self, name):
        """Commit src/ceph_release with the release name on line 2 on main.
        Return the commit.
        """
        path = self.path / 'src' / 'ceph_release'
        path.parent.mkdir(exist_ok=True)
        path.write_text(f'1\n{name}\nstable\n', encoding='utf-8')
        self.git('add', 'src/ceph_release')
        return self.commit('Add src/ceph_release')


@pytest.fixture
def history(repository):
    """Return a History of the repository, with the tag v1.0.0 at its first commit."""
    result = History(repository)
    result.tag('v1.0.0')
    return result


@pytest.fixture
def changelog_run(run, repository, tmp_path):
    """Return a function that runs "changelog" with the repository and an
    empty changelog directory, and the directory.
    """
    changelog_dir = tmp_path / 'made'
    write_note(changelog_dir, '.gitignore', '')

    def _changelog(version='v1.0.1', *options, git_only=True):
        """Run "changelog". Without git_only=False, give --git-only."""
        return run('changelog', version, '--repository', repository, '--changelog-dir',
                   changelog_dir, *options, *(['--git-only'] if git_only else []))

    return _changelog, changelog_dir


def changelog_data(changelog_dir, version='v1.0.1'):
    """Return the entries of the changelog file of the version."""
    text = (changelog_dir / f'{version}.yaml').read_text(encoding='utf-8')
    data = yaml.safe_load(text)
    assert data['changelog']['version'] == version
    return data['changelog']['entries']


def test_changelog_command(run, history, changelog_run):
    # A merge of GitHub, merges of ptl-tool with one and two commits, a
    # direct commit, a merge of a different branch, and a second merge of a
    # pull request.
    history.github(10, 'mds: Fix *the* `cache_` ', [
        ('mds: fix the cache\n\nFixes: https://tracker.ceph.com/issues/300\nfixes: #100\n'
         'Signed-off-by: Ann Author <ann@example.com>', 'Ann Author')],
        body='\nFixes: https://tracker.ceph.com/issues/400\n')
    first = history.ptl(20, [('osd: one change\n\nFixes: http://tracker.ceph.com/issues/50',
                              'Bob Author')])
    history.ptl(30, [('rgw: first change', 'Carl Author'),
                     ('rgw: second change\n\nFIXES: https://tracker.ceph.com/issues/7, #300\n'
                      'Fixes: https://tracker.ceph.com/issues/300', 'Ann Author')])
    direct = history.commit('1.0.1')
    other = history.merge("Merge branch 'feature'", [('mds: a feature', 'Dan Author')])
    again = history.ptl(20, [('osd: the change again', 'Bob Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog()
    assert status == 0, err
    target = changelog_dir / 'v1.0.1.yaml'
    assert out == (f'Wrote the changelog file {target} with 3 entries from the merges of'
                   ' v1.0.0..v1.0.1.\n'
                   'Sources of the entries: 0 merge trailers, 0 GitHub API, 3 git only.\n'
                   f'Add it to git, for example: git add {target}\n')
    assert err == (f'Skipped {direct[:12]} "1.0.1": not a merge.\n'
                   f'Skipped {other[:12]} "Merge branch \'feature\'": not a merge of a pull'
                   ' request.\n'
                   f'Skipped {again[:12]} "Merge PR #20 into main": the merge {first[:12]}'
                   ' has the pull request #20 already.\n')
    entries = [
        {'title': 'mds: Fix *the* `cache_`', 'pr': 10, 'issues': [100, 300, 400],
         'authors': ['Ann Author']},
        {'title': 'osd: one change', 'pr': 20, 'issues': [50], 'authors': ['Bob Author']},
        {'title': 'rgw: first change', 'pr': 30, 'issues': [7, 300],
         'authors': ['Carl Author', 'Ann Author']},
    ]
    # One flow mapping on each line, with the keys in a fixed order.
    assert target.read_text(encoding='utf-8') == (
        '# generate-release-doc.py changelog v1.0.1 made this file from the merges of'
        ' v1.0.0..v1.0.1.\n'
        '# It has one line for each pull request. Sources: 0 merge trailers, 0 GitHub API,'
        ' 3 git only.\n'
        'changelog:\n  version: v1.0.1\n  entries:\n'
        + ''.join(f'  - {json.dumps(entry, ensure_ascii=False)}\n' for entry in entries))
    assert changelog_data(changelog_dir) == entries
    status, _, err = run('check', target)
    assert status == 0, err


def test_changelog_command_title(history, changelog_run):
    # GitHub: the first line of the body that is not empty. ptl-tool: the
    # subject of the oldest commit, also when the newest commit is first in
    # the body. A GitHub merge with an empty body: the oldest commit. A
    # title that a changelog cannot have: the subject of the merge.
    history.github(1, '\n  a: the title of the pull request  ', [('a: commit', 'A Author')])
    history.ptl(2, [('b: the oldest commit', 'A Author'), ('b: the newest commit', 'A Author')])
    history.merge('Merge pull request #3 from user/branch', [('c: one commit', 'A Author'),
                                                             ('c: two commits', 'A Author')])
    history.github(4, 'd: a title with \x1b an escape', [('d: commit', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert [(entry['pr'], entry['title']) for entry in changelog_data(changelog_dir)] == [
        (1, 'a: the title of the pull request'), (2, 'b: the oldest commit'),
        (3, 'c: one commit'), (4, 'Merge pull request #4 from user/branch-4')]


def test_changelog_command_issues(history, changelog_run):
    # Only a "Fixes:" line gives issues. A URL of a different site, a
    # commit ID and a number without "#" are not issues.
    history.github(1, 'a: title', [
        ('a: commit\n\nSee https://tracker.ceph.com/issues/1 and #2.\n'
         'Fixes: https://tracker.ceph.com/issues/30#note-2\n'
         'Fixes: https://github.com/ceph/ceph/issues/4 5 a#6 &#7 x/#8\n'
         'Fixes: 1a2b3c4d5e6f ("a: an older commit")\n'
         '    Fixes: #1000\n'
         'Fixes:#9, https://tracker.ceph.com/issues/9 HTTP://TRACKER.CEPH.COM/ISSUES/10',
         'A Author')])
    history.github(2, 'b: title', [('b: commit\n\nFixes: tracker 11', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert changelog_data(changelog_dir) == [
        {'title': 'a: title', 'pr': 1, 'issues': [9, 10, 30, 1000], 'authors': ['A Author']},
        {'title': 'b: title', 'pr': 2, 'authors': ['A Author']}]


def test_changelog_command_authors_with_mailmap(history, changelog_run):
    # .mailmap gives the name of each author. Each name is in the list one
    # time, in the order of the commits, the oldest first.
    (history.path / '.mailmap').write_text(
        'New Name <new@example.com> <old@example.com>\n', encoding='utf-8')
    history.git('checkout', '-q', '--detach', 'main')
    history.commit('a: first', 'B Author')
    history.commit('a: second', 'Old Name', 'old@example.com')
    history.commit('a: third', 'New Name', 'new@example.com')
    history.commit('a: fourth', 'B Author')
    head = history.git('rev-parse', 'HEAD')
    history.git('checkout', '-q', 'main')
    history.git('merge', '-q', '--no-ff', '-m', 'Merge PR #5 into main', head)
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert changelog_data(changelog_dir) == [
        {'title': 'a: first', 'pr': 5, 'authors': ['B Author', 'New Name']}]


def test_changelog_command_merge_order(history, changelog_run):
    # The entries are in the order of the merges on the first-parent line,
    # the oldest merge first. The titles and the numbers do not count.
    for number, title in ((7, 'mds: b'), (3, 'MDS: a'), (5, 'mds: b'), (2, 'Mgr: c'),
                          (9, 'mds: A')):
        history.github(number, title, [(f'{title} {number}', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert [(entry['title'], entry['pr']) for entry in changelog_data(changelog_dir)] == [
        ('mds: b', 7), ('MDS: a', 3), ('mds: b', 5), ('Mgr: c', 2), ('mds: A', 9)]


def test_changelog_command_previous_tag(history, changelog_run):
    # The range starts at the tag with the highest version below VERSION
    # that is an ancestor of VERSION. v21.2.10 is higher than v21.2.9. A
    # higher tag on a different line is not an ancestor.
    history.github(1, 'a: before v21.2.9', [('a: commit', 'A Author')])
    history.tag('v21.2.9')
    history.github(2, 'b: before v21.2.10', [('b: commit', 'A Author')])
    history.tag('v21.2.10')
    history.tag('v21.2.2')
    side = history.github(3, 'c: only on a different line', [('c: commit', 'A Author')])
    history.git('reset', '-q', '--hard', 'HEAD~1')
    history.tag('v21.2.11', side)
    history.tag('v21.3.0-rc1')
    history.github(4, 'd: after v21.2.10', [('d: commit', 'A Author')])
    history.tag('v21.2.12')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v21.2.12')
    assert status == 0, err
    assert 'from the merges of v21.2.10..v21.2.12.' in out
    assert [entry['pr'] for entry in changelog_data(changelog_dir, 'v21.2.12')] == [4]


def test_changelog_command_first_stable_release(history, changelog_run):
    # For vX.2.0, the range starts at v(X-1).2.0, also when a release
    # candidate vX.1.Z is a nearer ancestor and v(X-1).2.0 is not an
    # ancestor.
    history.github(1, 'a: before the branch point', [('a: commit', 'A Author')])
    point = history.git('rev-parse', 'HEAD')
    stable = history.github(2, 'b: only on the old branch', [('b: commit', 'A Author')])
    history.git('reset', '-q', '--hard', point)
    history.tag('v20.2.0', stable)
    history.github(3, 'c: before the rc', [('c: commit', 'A Author')])
    history.tag('v21.1.0')
    history.github(4, 'd: after the rc', [('d: commit', 'A Author')])
    history.tag('v21.2.0')
    history.github(5, 'e: after the release', [('e: commit', 'A Author')])
    history.tag('v21.2.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v21.2.0')
    assert status == 0, err
    assert 'from the merges of v20.2.0..v21.2.0.' in out
    # The merge 1 is an ancestor of v20.2.0.
    assert [entry['pr'] for entry in changelog_data(changelog_dir, 'v21.2.0')] == [3, 4]
    # A backport release keeps the nearest ancestor tag.
    status, out, err = changelog('v21.2.1')
    assert status == 0, err
    assert 'from the merges of v21.2.0..v21.2.1.' in out
    assert [entry['pr'] for entry in changelog_data(changelog_dir, 'v21.2.1')] == [5]


def test_changelog_command_first_stable_release_without_previous(history, changelog_run,
                                                                 repository):
    # Without v20.2.0, a nearer ancestor tag does not replace it.
    history.github(1, 'a: before the rc', [('a: commit', 'A Author')])
    history.tag('v21.1.0')
    history.tag('v20.1.0')
    history.github(2, 'b: after the rc', [('b: commit', 'A Author')])
    history.tag('v21.2.0')
    history.git('branch', 'v20.2.0')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v21.2.0')
    assert status == 1
    assert out == ''
    assert err == (f'{repository}: error: the tag v20.2.0 of the previous first stable release'
                   ' is not in this repository. Fetch it, for example with "git fetch <remote>'
                   ' tag v20.2.0", or give the start of the range with --since REV. The'
                   ' changelog then has the merges of REV..v21.2.0.\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']
    status, out, err = changelog('v21.2.0', '--since', 'v21.1.0')
    assert status == 0, err
    assert [entry['pr'] for entry in changelog_data(changelog_dir, 'v21.2.0')] == [2]


def test_changelog_command_since(history, changelog_run):
    first = history.github(1, 'a: first', [('a: commit', 'A Author')])
    history.github(2, 'b: second', [('b: commit', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v1.0.1', '--since', first)
    assert status == 0, err
    assert f'from the merges of {first}..v1.0.1.' in out
    assert [entry['pr'] for entry in changelog_data(changelog_dir)] == [2]
    (changelog_dir / 'v1.0.1.yaml').unlink()
    status, _, err = changelog('v1.0.1', '--since', 'v1.0.0')
    assert status == 0, err
    assert [entry['pr'] for entry in changelog_data(changelog_dir)] == [1, 2]


def test_changelog_command_since_not_valid(history, changelog_run, repository):
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v1.0.1', '--since', 'no-such-revision')
    assert status == 1
    assert out == ''
    assert err == (f'{repository}: error: --since: no-such-revision is not a commit in this'
                   ' repository\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_lightweight_tags(history, changelog_run):
    # A tag without a tag object can be VERSION and the start of the range.
    history.github(1, 'a: first', [('a: commit', 'A Author')])
    history.git('tag', 'start')
    history.github(2, 'b: second', [('b: commit', 'A Author')])
    history.git('tag', 'v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert [entry['pr'] for entry in changelog_data(changelog_dir)] == [1, 2]
    (changelog_dir / 'v1.0.1.yaml').unlink()
    status, out, err = changelog('v1.0.1', '--since', 'start')
    assert status == 0, err
    assert 'from the merges of start..v1.0.1.' in out
    assert [entry['pr'] for entry in changelog_data(changelog_dir)] == [2]


def test_changelog_command_since_is_an_option(history, changelog_run, repository, tmp_path):
    # git must not read a value of --since as an option.
    history.github(1, 'a: first', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    output = tmp_path / 'output'
    for since in ('-x', f'--output={output}'):
        status, out, err = changelog('v1.0.1', f'--since={since}')
        assert status == 1
        assert out == ''
        assert err == (f'{repository}: error: --since: {since} is not a commit in this'
                       ' repository\n')
    assert not output.exists()
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_octopus_merge(history, changelog_run):
    # A merge with three parents gives one entry with the commits of the
    # second and of the third parent.
    history.git('checkout', '-q', '--detach', 'main')
    one = history.commit('a: first branch', 'A Author')
    history.git('checkout', '-q', '--detach', 'main')
    two = history.commit('b: second branch\n\nFixes: https://tracker.ceph.com/issues/9',
                         'B Author')
    history.git('checkout', '-q', 'main')
    history.git('merge', '-q', '--no-ff', '-m',
                'Merge pull request #7 from user/octopus\n\nab: two branches', one, two)
    assert len(history.git('log', '-1', '--format=%P').split()) == 3
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert changelog_data(changelog_dir) == [
        {'title': 'ab: two branches', 'pr': 7, 'issues': [9],
         'authors': ['A Author', 'B Author']}]


def test_changelog_command_latin1_message(history, changelog_run, tmp_path):
    # git converts a message with the header "encoding ISO-8859-1" to UTF-8.
    message = tmp_path / 'message'
    message.write_bytes('doc: café für naïve\n'.encode('latin-1'))
    history.git('checkout', '-q', '--detach', 'main')
    history.git('-c', 'i18n.commitEncoding=ISO-8859-1', 'commit', '-q', '--allow-empty',
                '-F', str(message))
    head = history.git('rev-parse', 'HEAD')
    assert b'\nencoding ISO-8859-1\n' in git(history.path, 'cat-file', 'commit', head)
    history.git('checkout', '-q', 'main')
    history.git('merge', '-q', '--no-ff', '-m', 'Merge PR #8 into main', head)
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    assert changelog_data(changelog_dir) == [
        {'title': 'doc: café für naïve', 'pr': 8, 'authors': ['Test Author']}]


def test_changelog_command_shallow_clone(run, history, tmp_path):
    # A shallow clone does not have all of the merges of the range.
    for number in range(1, 5):
        history.github(number, f'a: change {number}', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    clone = tmp_path / 'clone'
    git(tmp_path, 'clone', '-q', '--depth', '2', '--no-tags', history.path.as_uri(),
        str(clone))
    git(clone, 'fetch', '-q', '--depth', '2', 'origin', 'tag', 'v1.0.0', 'tag', 'v1.0.1')
    assert git(clone, 'rev-parse', '--is-shallow-repository') == b'true\n'
    changelog_dir = tmp_path / 'made'
    changelog_dir.mkdir()
    status, out, err = run('changelog', 'v1.0.1', '--since', 'v1.0.0', '--repository', clone,
                           '--changelog-dir', changelog_dir)
    assert status == 1
    assert out == ''
    assert err == (f'{clone}: error: the repository is a shallow clone. It does not have all'
                   ' of the commits. Fetch the full history with "git fetch --unshallow",'
                   ' and run the command again.\n')
    assert list(changelog_dir.iterdir()) == []


def test_changelog_command_missing_tag(history, changelog_run, repository):
    history.git('branch', 'v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 1
    assert err == (f'{repository}: error: the tag v1.0.1 is not in this repository. Fetch it,'
                   ' for example with "git fetch <remote> tag v1.0.1", and run the command'
                   ' again.\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_no_previous_tag(history, changelog_run, repository):
    # v1.0.0 is not below v1.0.0, and v0.9.0 is not an ancestor.
    history.git('checkout', '-q', '--orphan', 'other')
    history.commit('other')
    history.tag('v0.9.0')
    history.git('checkout', '-q', 'main')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog('v1.0.0')
    assert status == 1
    assert err == (f'{repository}: error: no tag vX.Y.Z below v1.0.0 is an ancestor of'
                   ' v1.0.0. Give the start of the range with --since REV. The changelog'
                   ' then has the merges of REV..v1.0.0.\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_no_merge(history, changelog_run, repository):
    history.commit('1.0.1')
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 1
    assert err.endswith(f'{repository}: error: the commits v1.0.0..v1.0.1 have no merge of a'
                        ' pull request\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_target_exists(history, changelog_run):
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    target = write_note(changelog_dir, 'v1.0.1.yaml', 'old\n')
    status, _, err = changelog()
    assert status == 1
    assert err == f'{target}: error: the changelog file of v1.0.1 exists already\n'
    assert target.read_text(encoding='utf-8') == 'old\n'


def test_changelog_command_not_a_repository(run, git_env, tmp_path):
    status, _, err = run('changelog', 'v1.0.1', '--repository', tmp_path, '--changelog-dir',
                         tmp_path)
    assert status == 1
    assert f'{tmp_path}: error: not a git repository' in err


def test_changelog_command_missing_dir(run, tmp_path):
    status, _, err = run('changelog', 'v1.0.0', '--changelog-dir', tmp_path / 'none')
    assert status == 1
    assert f'{tmp_path / "none"}: error: no such directory' in err


def test_changelog_command_default_directories(history, capsys, monkeypatch, tmp_path):
    # The default repository is the parent of the script directory, and the
    # default changelog directory is "changelog" next to the script.
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    tool = history.path / 'ReleaseNotes'
    (tool / 'changelog').mkdir(parents=True)
    shutil.copy(SCRIPT_PATH, tool / 'generate-release-doc.py')
    module = load_script(tool / 'generate-release-doc.py', 'generate_release_doc_changelog')
    cwd = tmp_path / 'cwd'
    (cwd / 'changelog').mkdir(parents=True)
    monkeypatch.chdir(cwd)
    status, _, err = make_runner(module, capsys)('changelog', 'v1.0.1', '--git-only')
    assert status == 0, err
    assert [p.name for p in (tool / 'changelog').iterdir()] == ['v1.0.1.yaml']
    assert list((cwd / 'changelog').iterdir()) == []


def test_changelog_command_bad_version(run, tmp_path):
    with pytest.raises(SystemExit) as info:
        run('changelog', 'v1.0', '--changelog-dir', tmp_path)
    assert info.value.code == 2


# The message of a merge of src/script/ptl-tool.py with the trailers of the
# pull request. src/script/test_ptl_tool.py has the same text
# (ROUND_TRIP_MESSAGE): merge_message() of ptl-tool makes it.
PTL_TRAILERS_MESSAGE = (
    'Merge PR #72629 into umbrella\n'
    '\n'
    '* refs/pull/72629/head:\n'
    '\trgw: add a test for radoslist\n'
    '\trgw: radoslist skips the head stat of delete markers\n'
    '\n'
    'PR-Title: umbrella: rgw: radoslist skips the head stat of delete markers\n'
    'PR-URL: https://github.com/ceph/ceph/pull/72629\n'
    'PR-Author: Jane Doe <jdoe@example.com>\n'
    'PR-Author: Jo Roe <jroe@example.com>\n'
    'Fixes: https://tracker.ceph.com/issues/70000\n'
    'Fixes-Backport: https://tracker.ceph.com/issues/70001\n'
    'Reviewed-by: Adam C. Emerson <aemerson@redhat.com>'
)

# The token of the tests. No output may show it.
TOKEN = 'ghp_test0token0text0'


def ptl_trailers(number, title, *lines):
    """Return the message of a merge of ptl-tool with the trailers PR-Title,
    PR-URL and the lines.
    """
    return '\n'.join([f'Merge PR #{number} into main', '', f'* refs/pull/{number}/head:',
                      '\ta: commit', '', f'PR-Title: {title}',
                      f'PR-URL: https://github.com/ceph/ceph/pull/{number}', *lines])


def http_error(code, headers=(), body=b'{}'):
    """Return an HTTPError of the GitHub API with the headers and the body."""
    message = http.client.HTTPMessage()
    for name, value in headers:
        message[name] = value
    return urllib.error.HTTPError('https://api.github.com/repos/ceph/ceph/pulls/1', code,
                                  'Error', message, io.BytesIO(body))


class FakeGitHub:
    """Replace urlopen() of the script. "answers" maps the number of a pull
    request to a list of answers, one for each request: a JSON object, the
    bytes of a body, or an exception to raise. "before" is a function that
    the fake calls with the number before it answers.
    """

    def __init__(self, answers, before=None):
        self.answers = {number: list(items) for number, items in answers.items()}
        self.before = before
        self.requests = []
        self.lock = threading.Lock()

    def __call__(self, request, timeout):
        assert timeout == 30
        number = int(request.full_url.rsplit('/', 1)[1])
        with self.lock:
            self.requests.append(request)
            answer = self.answers[number].pop(0)
        if self.before is not None:
            self.before(number)
        if isinstance(answer, BaseException):
            raise answer
        if not isinstance(answer, bytes):
            answer = json.dumps(answer).encode('utf-8')
        return io.BytesIO(answer)

    def numbers(self):
        return sorted(int(r.full_url.rsplit('/', 1)[1]) for r in self.requests)


@pytest.fixture
def github(monkeypatch):
    """Return a function that installs a FakeGitHub with the answers, and
    the list of the waits of the script.
    """
    waits = []
    monkeypatch.setattr(SCRIPT, '_sleep', lambda seconds, stop: waits.append(seconds))

    def _install(answers, before=None):
        fake = FakeGitHub(answers, before)
        monkeypatch.setattr(SCRIPT, '_urlopen', fake)
        return fake

    return _install, waits


def test_no_network_guard():
    # The autouse fixture no_network makes each request a failure.
    with pytest.raises(AssertionError, match='network'):
        SCRIPT._urlopen('https://api.github.com/')


@pytest.mark.parametrize('git_only', [False, True], ids=['default', 'git-only'])
def test_changelog_command_ptl_trailers(history, changelog_run, git_only):
    # The trailers of ptl-tool give the title without the release prefix, the
    # issues and the authors. The commits of the merge do not count. There
    # is no request, and no warning about the token.
    history.ceph_release('umbrella')
    history.merge(PTL_TRAILERS_MESSAGE, [
        ('rgw: radoslist skips the head stat of delete markers\n\nFixes: #99', 'Commit Author'),
        ('rgw: add a test for radoslist', 'Other Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=git_only)
    assert status == 0, err
    assert err.startswith('Skipped ') and err.endswith('"Add src/ceph_release": not a merge.\n')
    assert err.count('\n') == 1
    assert 'Sources of the entries: 1 merge trailers, 0 GitHub API, 0 git only.\n' in out
    assert changelog_data(changelog_dir) == [
        {'title': 'rgw: radoslist skips the head stat of delete markers', 'pr': 72629,
         'issues': [70000, 70001], 'authors': ['Jane Doe', 'Jo Roe']}]
    text = (changelog_dir / 'v1.0.1.yaml').read_text(encoding='utf-8')
    assert text.split('\n')[1] == ('# It has one line for each pull request. Sources: 1 merge'
                                   ' trailers, 0 GitHub API, 0 git only.')


def test_changelog_command_trailer_rules(history, changelog_run, monkeypatch):
    # The keys have no case. Only the last paragraph has trailers. A
    # missing PR-URL or PR-Title is no trailer data. An invalid title gives
    # the subject of the merge. "#N" is an issue too.
    monkeypatch.setenv('GITHUB_TOKEN', TOKEN)
    history.merge('Merge PR #1 into main\n\npr-title: a: lower case keys\n'
                  'pr-url: https://github.com/ceph/ceph/pull/1\nFIXES: #5\n'
                  'fixes-backport: #6 https://tracker.ceph.com/issues/7', [('a: c', 'A Author')])
    history.merge('Merge PR #2 into main\n\nPR-Title: b: not the last paragraph\n'
                  'PR-URL: https://github.com/ceph/ceph/pull/2\n\nReviewed-by: R <r@example.com>',
                  [('b: commit', 'A Author')])
    history.merge('Merge PR #3 into main\n\nPR-Title: c: no URL', [('c: commit', 'A Author')])
    history.merge(ptl_trailers(4, 'd: a title with \x1b an escape'), [('d: c', 'A Author')])
    history.tag('v1.0.1')
    fake = FakeGitHub({2: [{'title': 'b: from the API', 'body': None}],
                       3: [{'title': 'c: from the API', 'body': None}]})
    monkeypatch.setattr(SCRIPT, '_urlopen', fake)
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 0, err
    assert err == ''
    assert fake.numbers() == [2, 3]
    assert changelog_data(changelog_dir) == [
        {'title': 'a: lower case keys', 'pr': 1, 'issues': [5, 6, 7]},
        {'title': 'b: from the API', 'pr': 2, 'authors': ['A Author']},
        {'title': 'c: from the API', 'pr': 3, 'authors': ['A Author']},
        {'title': 'Merge PR #4 into main', 'pr': 4}]
    assert 'Sources of the entries: 2 merge trailers, 2 GitHub API, 0 git only.\n' in out


def test_changelog_command_trailer_authors_with_mailmap(history, changelog_run):
    # .mailmap gives the name of each PR-Author. Each name is in the list
    # one time, in the order of the trailers. A value without an e-mail
    # address is a name.
    (history.path / '.mailmap').write_text(
        'New Name <new@example.com> <old@example.com>\n', encoding='utf-8')
    history.merge(ptl_trailers(5, 'a: title', 'PR-Author: Old Name <old@example.com>',
                               'PR-Author: B Author <b@example.com>',
                               'PR-Author: New Name <new@example.com>',
                               'PR-Author: Plain Name', 'PR-Author: <x@example.com>',
                               'PR-Author: -n <n@example.com>'),
                  [('a: commit', 'Commit Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert changelog_data(changelog_dir) == [
        {'title': 'a: title', 'pr': 5,
         'authors': ['New Name', 'B Author', 'Plain Name', '-n']}]


def test_changelog_command_trailer_url_differs(history, changelog_run, github):
    # A PR-URL of a different number: the command ignores the trailers and
    # reads the pull request from the GitHub API. The "Fixes:" line of the
    # merge still gives an issue, as for each merge without trailers.
    install, _ = github
    five = history.merge(ptl_trailers(5, 'a: trailer title', 'Fixes: #9').replace(
        'ceph/pull/5', 'ceph/pull/999'), [('a: commit', 'A Author')])
    six = history.merge(ptl_trailers(6, 'b: trailer title').replace(
        'ceph/pull/6', 'ceph/pull/6/files'), [('b: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({5: [{'title': 'a: API title', 'body': 'Fixes: #8'}],
                    6: [{'title': 'b: API title', 'body': ''}]})
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert fake.numbers() == [5, 6]
    assert err == (f'Ignored the trailers of {five[:12]} "Merge PR #5 into main": the PR-URL'
                   ' https://github.com/ceph/ceph/pull/999 is not the pull request #5.\n'
                   f'Ignored the trailers of {six[:12]} "Merge PR #6 into main": the PR-URL'
                   ' https://github.com/ceph/ceph/pull/6/files is not the pull request #6.\n'
                   'warning: no GitHub token. The command reads 2 pull requests from the'
                   ' GitHub API without a token, and GitHub permits only 60 requests an hour'
                   ' without a token. Give a token with --token, GITHUB_TOKEN or'
                   ' GITHUB_ACCESS_TOKEN, or use --git-only.\n')
    assert changelog_data(changelog_dir) == [
        {'title': 'a: API title', 'pr': 5, 'issues': [8, 9], 'authors': ['A Author']},
        {'title': 'b: API title', 'pr': 6, 'authors': ['A Author']}]


def test_changelog_command_github_api(history, changelog_run, github, monkeypatch):
    # The title comes from the GitHub API, without the release prefix. The
    # issues come from the "Fixes:" lines of the commits and of the merge,
    # and from the lines "Fixes:", "parent tracker:" and "backport
    # tracker:" of the description. The authors come from git.
    monkeypatch.setenv('GITHUB_TOKEN', TOKEN)
    install, waits = github
    history.ceph_release('squid')
    history.github(20, 'osd: the body title', [
        ('osd: commit\n\nFixes: https://tracker.ceph.com/issues/1', 'Bob Author'),
        ('osd: second', 'Ann Author')], body='\nFixes: #2\n')
    history.ptl(10, [('mds: oldest commit', 'Carl Author')])
    history.github(30, 'rgw: title', [('rgw: commit', 'Ann Author')])
    history.tag('v1.0.1')
    fake = install({
        20: [{'title': 'Squid: osd: the real title', 'number': 20,
              'body': 'Some text #5.\r\nFixes: https://tracker.ceph.com/issues/3\r\n'
                      'parent tracker: https://tracker.ceph.com/issues/4\r\n'
                      '  Backport Tracker: #6, #7\r\n'
                      'See #8 and https://tracker.ceph.com/issues/9\r\nfixes: #0'}],
        10: [{'title': '  mds: a title from GitHub  ', 'body': None}],
        30: [{'title': 'rgw: other: a title', 'body': 'squid: x\nbackport tracker: none'}]})
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 0, err
    assert err.endswith('"Add src/ceph_release": not a merge.\n')
    assert err.count('\n') == 1
    assert 'Sources of the entries: 0 merge trailers, 3 GitHub API, 0 git only.\n' in out
    assert waits == []
    assert changelog_data(changelog_dir) == [
        {'title': 'osd: the real title', 'pr': 20, 'issues': [1, 2, 3, 4, 6, 7],
         'authors': ['Bob Author', 'Ann Author']},
        {'title': 'mds: a title from GitHub', 'pr': 10, 'authors': ['Carl Author']},
        {'title': 'rgw: other: a title', 'pr': 30, 'authors': ['Ann Author']}]
    # One request for each pull request, with the headers of the GitHub API.
    assert fake.numbers() == [10, 20, 30]
    for request in fake.requests:
        assert request.full_url.startswith('https://api.github.com/repos/ceph/ceph/pulls/')
        assert request.get_method() == 'GET'
        assert request.get_header('Accept') == 'application/vnd.github+json'
        assert request.get_header('X-github-api-version') == '2022-11-28'
        assert request.get_header('User-agent') == 'ceph-generate-release-doc'
        # A redirect to a different host does not get the token.
        assert request.unredirected_hdrs == {'Authorization': f'Bearer {TOKEN}'}
        assert 'Authorization' not in request.headers
    assert TOKEN not in out + err
    assert TOKEN not in (changelog_dir / 'v1.0.1.yaml').read_text(encoding='utf-8')


def test_changelog_command_title_without_valid_api_title(history, changelog_run, github):
    # A title that is missing, not a string, empty after the prefix, or
    # with a control character gives the subject of the merge.
    install, _ = github
    history.ceph_release('umbrella')
    for number in range(1, 6):
        history.github(number, f'a: body title {number}', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    install({1: [{'body': 'Fixes: #11'}], 2: [{'title': None, 'body': 7}],
             3: [{'title': 'UMBRELLA:  '}], 4: [{'title': 'a: \x1b escape'}],
             5: [{'title': 'umbrella:b: kept'}]})
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert [(entry['pr'], entry['title'], entry.get('issues'))
            for entry in changelog_data(changelog_dir)] == [
        (1, 'Merge pull request #1 from user/branch-1', [11]),
        (2, 'Merge pull request #2 from user/branch-2', None),
        (3, 'Merge pull request #3 from user/branch-3', None),
        (4, 'Merge pull request #4 from user/branch-4', None),
        (5, 'b: kept', None)]


@pytest.mark.parametrize('release', [None, 'umbrella', 'Umbrella', '', 'umbrella x'],
                         ids=['no-file', 'name', 'upper-case', 'empty', 'not-a-name'])
def test_changelog_command_release_prefix(history, changelog_run, release):
    # The prefix "<release name>:" goes away, without letter case, only at
    # the start of a title, only one time. The name is line 2 of
    # src/ceph_release at the tag. Without a valid name, no prefix goes away.
    if release is not None:
        history.ceph_release(release)
    titles = ('umbrella: a: one', 'UMBRELLA:b: two', 'Umbrella: umbrella: c: three',
              'squid: d: four', 'e: umbrella: five', 'umbrellas: f: six')
    for number, title in enumerate(titles, 1):
        history.github(number, title, [('x: commit', 'A Author')])
    history.tag('v1.0.1')
    # A later change of the file does not count.
    history.ceph_release('squid')
    changelog, changelog_dir = changelog_run
    status, _, err = changelog()
    assert status == 0, err
    result = [entry['title'] for entry in changelog_data(changelog_dir)]
    if release == 'umbrella':
        assert result == ['a: one', 'b: two', 'umbrella: c: three', 'squid: d: four',
                          'e: umbrella: five', 'umbrellas: f: six']
    else:
        assert result == list(titles)


def test_changelog_command_git_only(history, changelog_run):
    # --git-only sends no request (the fixture no_network fails a request)
    # and gives no warning without a token. The titles come from git.
    history.github(1, 'a: body title', [('a: commit', 'A Author')])
    history.ptl(2, [('b: oldest commit', 'A Author'), ('b: newest commit', 'A Author')])
    history.merge(ptl_trailers(3, 'c: trailer title'), [('c: commit', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v1.0.1', '--token', TOKEN)
    assert status == 0, err
    assert err == ''
    assert 'Sources of the entries: 1 merge trailers, 0 GitHub API, 2 git only.\n' in out
    assert [entry['title'] for entry in changelog_data(changelog_dir)] == [
        'a: body title', 'b: oldest commit', 'c: trailer title']


@pytest.mark.parametrize('option, variables, expected', [
    (True, {'GITHUB_TOKEN': 'ghp_env1', 'GITHUB_ACCESS_TOKEN': 'ghp_env2'}, TOKEN),
    (False, {'GITHUB_TOKEN': TOKEN, 'GITHUB_ACCESS_TOKEN': 'ghp_env2'}, TOKEN),
    (False, {'GITHUB_TOKEN': '', 'GITHUB_ACCESS_TOKEN': TOKEN}, TOKEN),
    (False, {}, None),
], ids=['option', 'GITHUB_TOKEN', 'GITHUB_ACCESS_TOKEN', 'none'])
def test_changelog_command_token(history, changelog_run, github, monkeypatch, option,
                                 variables, expected):
    # --token comes first, then GITHUB_TOKEN, then GITHUB_ACCESS_TOKEN.
    # Without a token, the requests have no Authorization header, and the
    # command writes one warning.
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    install, _ = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.github(2, 'b: title', [('b: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({1: [{'title': 'a: API'}], 2: [{'title': 'b: API'}]})
    changelog, changelog_dir = changelog_run
    status, out, err = changelog('v1.0.1', *(['--token', TOKEN] if option else []),
                                 git_only=False)
    assert status == 0, err
    assert [request.get_header('Authorization') for request in fake.requests] == (
        [None, None] if expected is None else [f'Bearer {expected}'] * 2)
    if expected is None:
        assert err == ('warning: no GitHub token. The command reads 2 pull requests from the'
                       ' GitHub API without a token, and GitHub permits only 60 requests an'
                       ' hour without a token. Give a token with --token, GITHUB_TOKEN or'
                       ' GITHUB_ACCESS_TOKEN, or use --git-only.\n')
    else:
        assert err == ''
    for value in (TOKEN, 'ghp_env1', 'ghp_env2'):
        assert value not in out + err


def test_changelog_command_parallel_requests(history, changelog_run, github):
    # 4 requests run at the same time. The later requests answer first, but
    # the entries keep the order of the merges.
    install, _ = github
    numbers = [17, 3, 12, 8, 1, 15, 6, 10]
    for number in numbers:
        history.github(number, f'a: title {number}', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    barrier = threading.Barrier(4, timeout=10)

    def before(number):
        barrier.wait()
        time.sleep(0.01 * (len(numbers) - numbers.index(number)))

    install({number: [{'title': f'a: API {number}'}] for number in numbers}, before)
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert [(entry['pr'], entry['title']) for entry in changelog_data(changelog_dir)] == [
        (number, f'a: API {number}') for number in numbers]


RESET_TIME = '2023-11-14 22:13:20 UTC'


@pytest.mark.parametrize('error, token, message', [
    (lambda: http_error(401), True,
     'the GitHub API answered HTTP 401 for the pull request #2: the token of GITHUB_TOKEN is'
     ' not valid. Give a valid token with --token, GITHUB_TOKEN or GITHUB_ACCESS_TOKEN.'),
    (lambda: http_error(403, [('X-RateLimit-Remaining', '0'),
                              ('X-RateLimit-Reset', '1700000000')]), True,
     'the GitHub API answered HTTP 403 for the pull request #2: the rate limit of the GitHub'
     f' API is exhausted. The limit resets at {RESET_TIME}. Wait, and run the command'
     ' again.'),
    (lambda: http_error(403, [('x-ratelimit-remaining', '0'),
                              ('x-ratelimit-reset', '1700000000')]), False,
     'the GitHub API answered HTTP 403 for the pull request #2: the rate limit of the GitHub'
     f' API is exhausted. The limit resets at {RESET_TIME}. Give a GitHub token with'
     ' --token, GITHUB_TOKEN or GITHUB_ACCESS_TOKEN: a token permits 5000 requests an hour.'
     ' Or wait, and run the command again.'),
    (lambda: http_error(429, [('X-RateLimit-Remaining', '0')]), True,
     'the GitHub API answered HTTP 429 for the pull request #2: the rate limit of the GitHub'
     ' API is exhausted. Wait, and run the command again.'),
    (lambda: http_error(403, [('X-RateLimit-Remaining', '12')],
                        b'{"message": "Resource not accessible"}'), True,
     'the GitHub API answered HTTP 403 for the pull request #2: the GitHub API refused the'
     ' access'),
    (lambda: http_error(404), True, 'pull request #2 not found in ceph/ceph (HTTP 404)'),
    (lambda: http_error(422), True, 'the GitHub API answered HTTP 422 for the pull request #2'),
], ids=['401', '403-rate-limit', '403-rate-limit-no-token', '429', '403', '404', '422'])
def test_changelog_command_github_error(history, changelog_run, github, monkeypatch, error,
                                        token, message):
    # An HTTP error stops the command at once, with no retry and no file.
    if token:
        monkeypatch.setenv('GITHUB_TOKEN', TOKEN)
    install, waits = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.github(2, 'b: title', [('b: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({1: [{'title': 'a: API'}], 2: [error()]})
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 1
    assert out == ''
    assert err.endswith(f'https://api.github.com/repos/ceph/ceph/pulls/2: error: {message}\n')
    assert err.count('\n') == (1 if token else 2)
    assert waits == []
    assert fake.numbers() == [1, 2]
    assert TOKEN not in out + err
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


@pytest.mark.parametrize('answers, problem', [
    ([http_error(500), http_error(502), http_error(503), http_error(504)], 'HTTP 504'),
    ([urllib.error.URLError('no route')] * 4, 'network error: no route'),
    ([TimeoutError('timed out')] * 4, 'no response in 30 seconds'),
    ([ConnectionResetError(104, 'reset')] * 4, 'network error: [Errno 104] reset'),
    ([http.client.IncompleteRead(b'')] * 4, 'network error: IncompleteRead(0 bytes read)'),
    ([b'{"title": '] * 4, 'the response is not valid JSON'),
    ([b'\xff'] * 4, 'the response is not valid JSON'),
    ([[1, 2]] * 4, 'the response is not a JSON object'),
], ids=['5xx', 'url-error', 'timeout', 'connection-reset', 'incomplete-read', 'json',
        'not-utf8', 'not-an-object'])
def test_changelog_command_github_retry_fails(history, changelog_run, github, monkeypatch,
                                              answers, problem):
    # A server error, a network error and an answer that is not a JSON
    # object get 3 retries after 1, 2 and 4 seconds. Then the command stops
    # with no file.
    monkeypatch.setenv('GITHUB_ACCESS_TOKEN', TOKEN)
    install, waits = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({1: answers})
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 1
    assert out == ''
    assert err == ('https://api.github.com/repos/ceph/ceph/pulls/1: error: cannot read the pull'
                   f' request #1: {problem}. The command tried 4 times. Run the command again'
                   ' later, or use --git-only.\n')
    assert waits == [1, 2, 4]
    assert len(fake.requests) == 4
    assert TOKEN not in out + err
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


@pytest.mark.parametrize('failures', [1, 3])
def test_changelog_command_github_retry_succeeds(history, changelog_run, github, failures):
    install, waits = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    install({1: [http_error(500)] * failures + [{'title': 'a: API title'}]})
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert waits == [1, 2, 4][:failures]
    assert changelog_data(changelog_dir) == [
        {'title': 'a: API title', 'pr': 1, 'authors': ['A Author']}]


@pytest.mark.parametrize('answers, waits_expected', [
    ([http_error(403, [('Retry-After', '30'), ('X-RateLimit-Remaining', '0')]),
      http_error(429, [('Retry-After', '7')])], [30, 7]),
    ([http_error(403, [('X-RateLimit-Remaining', '12')],
                 b'{"message": "You have exceeded a secondary rate limit."}'),
      http_error(429)], [60, 60]),
    ([http_error(429, [('Retry-After', '500')]),
      http_error(429, [('Retry-After', 'Wed, 21 Oct 2026 07:28:00 GMT')])], [120, 60]),
    ([http_error(500), http_error(429, [('Retry-After', '3')]), http_error(502)], [1, 3, 2]),
    ([http_error(429, [('Retry-After', '\u00b9')]),
      http_error(429, [('Retry-After', '9' * 5000)])], [60, 60]),
], ids=['retry-after', 'body-message', 'cap', 'with-server-errors', 'not-a-number'])
def test_changelog_command_secondary_rate_limit(history, changelog_run, github, answers,
                                                waits_expected):
    # GitHub asks for a wait with Retry-After, with a 429, or with the
    # message of the secondary limit. The command waits Retry-After seconds,
    # else 60 seconds, at most 120 seconds, and tries again. These waits do
    # not use the 3 retries of a server error.
    install, waits = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({1: answers + [{'title': 'a: API title'}]})
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert waits == waits_expected
    assert len(fake.requests) == len(answers) + 1
    assert [entry['title'] for entry in changelog_data(changelog_dir)] == ['a: API title']


def test_changelog_command_secondary_rate_limit_gives_up(history, changelog_run, github,
                                                         monkeypatch):
    # After 5 waits for the secondary limit, the command stops with no file.
    monkeypatch.setenv('GITHUB_TOKEN', TOKEN)
    install, waits = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({1: [http_error(429, [('Retry-After', str(n))]) for n in range(1, 7)]})
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 1
    assert out == ''
    assert err == ('https://api.github.com/repos/ceph/ceph/pulls/1: error: cannot read the pull'
                   ' request #1: the secondary rate limit of the GitHub API stopped the request'
                   ' after 5 waits. Wait some minutes, and run the command again.\n')
    assert waits == [1, 2, 3, 4, 5]
    assert len(fake.requests) == 6
    assert TOKEN not in out + err
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_error_stops_the_other_requests(history, changelog_run, github,
                                                          monkeypatch):
    # The 404 of #2 stops the other workers: they wait for a retry of a
    # server error, and they send no request after the error. The requests
    # of #5 and #6 never start.
    install, _ = github
    for number in range(1, 7):
        history.github(number, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    barrier = threading.Barrier(4, timeout=10)
    sleeping = threading.Semaphore(0)
    waits = []

    def before(number):
        if number <= 4:
            barrier.wait()
        # #2 fails only when the other three workers wait for a retry.
        if number == 2:
            for _ in range(3):
                assert sleeping.acquire(timeout=10)

    def sleep(seconds, stop):
        waits.append(seconds)
        sleeping.release()
        assert stop.wait(10)

    monkeypatch.setattr(SCRIPT, '_sleep', sleep)
    fake = install({1: [http_error(500)] * 4, 2: [http_error(404)],
                    3: [http_error(503)] * 4, 4: [http_error(500)] * 4,
                    5: [{'title': 'a: API'}], 6: [{'title': 'a: API'}]}, before)
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 1
    assert err.endswith('pulls/2: error: pull request #2 not found in ceph/ceph (HTTP 404)\n')
    assert fake.numbers() == [1, 2, 3, 4]
    assert waits == [1, 1, 1]
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_token_white_space(history, changelog_run, github, monkeypatch):
    # The white space at the ends of the token goes away.
    monkeypatch.setenv('GITHUB_TOKEN', 'tok\r\n')
    install, _ = github
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    fake = install({1: [{'title': 'a: API'}]})
    changelog, _ = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 0, err
    assert fake.requests[0].unredirected_hdrs == {'Authorization': 'Bearer tok'}


@pytest.mark.parametrize('token', [TOKEN + '\u00e9', TOKEN[:4] + '\x7f' + TOKEN[4:],
                                   TOKEN + '\nX'], ids=['non-ascii', 'delete', 'line-break'])
def test_changelog_command_token_not_valid(history, changelog_run, monkeypatch, token):
    # A character outside printable ASCII is an error before each request
    # (the fixture no_network fails a request). The message does not show
    # the token.
    monkeypatch.setenv('GITHUB_ACCESS_TOKEN', token)
    history.github(1, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 1
    assert out == ''
    assert err == ('GITHUB_ACCESS_TOKEN: error: the GitHub token has a character that is not'
                   ' valid\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


def test_changelog_command_ptl_trailers_crlf(history, changelog_run):
    # A merge message with CRLF line ends gives the same trailers, and no
    # request.
    history.git('checkout', '-q', '--detach', 'main')
    head = history.commit('rgw: radoslist skips the head stat of delete markers', 'A Author')
    history.git('checkout', '-q', 'main')
    history.git('merge', '-q', '--no-ff', '--cleanup=verbatim', '-m',
                PTL_TRAILERS_MESSAGE.replace('\n', '\r\n'), head)
    assert b'\r\nPR-URL: ' in git(history.path, 'cat-file', 'commit', 'HEAD')
    history.tag('v1.0.1')
    changelog, changelog_dir = changelog_run
    status, out, err = changelog(git_only=False)
    assert status == 0, err
    assert err == ''
    assert changelog_data(changelog_dir) == [
        {'title': 'umbrella: rgw: radoslist skips the head stat of delete markers', 'pr': 72629,
         'issues': [70000, 70001], 'authors': ['Jane Doe', 'Jo Roe']}]


def test_changelog_command_github_first_error(history, changelog_run, github):
    # With two failed requests, the error of the oldest merge comes, also
    # when its request fails last.
    install, _ = github
    for number in (1, 2, 3):
        history.github(number, 'a: title', [('a: commit', 'A Author')])
    history.tag('v1.0.1')
    done = threading.Event()

    def before(number):
        if number == 2:
            assert done.wait(10)
        elif number == 3:
            done.set()

    install({1: [{'title': 'a: API'}], 2: [http_error(404)], 3: [http_error(401)]}, before)
    changelog, changelog_dir = changelog_run
    status, _, err = changelog(git_only=False)
    assert status == 1
    assert err.endswith('pulls/2: error: pull request #2 not found in ceph/ceph (HTTP 404)\n')
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']


# --------------------------------------------------------------------------
# The structure check: the prelude and the elements before the first section
# --------------------------------------------------------------------------

def _structure(text, notes):
    """Return (doctree, document) of the notes, with a different text."""
    document = SCRIPT.compile_document(notes)
    document.text = text
    document.origins = [None] * text.count('\n')
    doctree, messages = SCRIPT.parse_rst(document, 'source')
    assert messages == []
    return doctree, document


def test_check_structure_element_before_first_section_without_prelude():
    notes = [SCRIPT.parse_note(Path('a.yaml'), yaml.safe_load(note('A note.')),
                               {'mds': ('MDS', 0)})]
    errors = SCRIPT.Errors(quiet=True)
    doctree, document = _structure('MDS\n---\n\n* A note.\n', notes)
    assert SCRIPT.check_structure(doctree, document, 'source', errors)
    assert errors.messages == []
    doctree, document = _structure('A paragraph.\n\nMDS\n---\n\n* A note.\n', notes)
    assert document.prelude == []
    assert not SCRIPT.check_structure(doctree, document, 'source', errors)
    assert errors.messages == [
        "source: error: docutils found the sections ['MDS'], but the document must have"
        ' these sections: mds. the script cannot convert the note to reStructuredText.']


def test_check_structure_prelude_link_url():
    notes = [SCRIPT.parse_note(Path('prelude.yaml'), yaml.safe_load(
        prelude_file('Read [the docs](https://a.example/docs).')))]
    document = SCRIPT.compile_document(notes)
    doctree, messages = SCRIPT.parse_rst(document, 'source')
    assert messages == []
    errors = SCRIPT.Errors(quiet=True)
    assert SCRIPT.check_structure(doctree, document, 'source', errors)
    # docutils reads a different URL: the signature is the same, but the
    # URL check fails.
    for reference in SCRIPT._find(doctree, docutils_nodes.reference):
        reference['refuri'] = 'https://a.example/other'
    assert not SCRIPT.check_structure(doctree, document, 'source', errors)
    assert errors.messages == [
        'prelude.yaml: error: prelude: the script cannot convert the note to'
        ' reStructuredText: docutils reads different link URLs. Simplify the links of the'
        ' prelude.']


CHANGELOG_IMPORT_PATH = 'ReleaseNotes/changelog/v1.2.0.yaml'
CHANGELOG_IMPORT_FILE = ('# A comment that the command keeps.\n'
                         + changelog_file(version='v1.2.0')).encode('utf-8')


def test_import_with_changelog(run, repository, import_run, tmp_path):
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data, CHANGELOG_IMPORT_PATH: CHANGELOG_IMPORT_FILE},
                 'Release v1.2.0')
    git(repository, 'tag', 'v1.2.0')
    # A later commit changes the file. The command reads the tag.
    commit_files(repository, {CHANGELOG_IMPORT_PATH: CHANGELOG_IMPORT_FILE + b'# changed\n'})
    import_, release_dir = import_run
    status, out, err = import_()
    assert status == 0, err
    merged = release_dir / 'v1.2.0.yaml'
    target = tmp_path / 'changelog' / 'v1.2.0.yaml'
    assert merged.read_bytes() == data
    assert target.read_bytes() == CHANGELOG_IMPORT_FILE
    assert out == (f'Wrote the merged note file {merged} from the tag v1.2.0.\n'
                   f'Wrote the changelog file {target} from the tag v1.2.0.\n'
                   f'Add them to git, for example: git add {merged} {target}\n')
    # A second run finds the same files and changes nothing.
    status, out, err = import_()
    assert status == 0, err
    assert out == ''.join(f'The file {path} exists already, with the same content as in the tag'
                          ' v1.2.0.\n' for path in (merged, target))
    # "generate" finds the changelog of the merged note file.
    assert generate(run, merged).endswith(CHANGELOG_SECTION['rst'])


def test_import_without_changelog(repository, import_run, tmp_path):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode('utf-8')})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, out, err = import_()
    assert status == 0, err
    assert out.split('\n')[1] == ('The tag v1.2.0 has no changelog file'
                                  ' ReleaseNotes/changelog/v1.2.0.yaml.')
    assert [p.name for p in (tmp_path / 'changelog').iterdir()] == ['.gitignore']
    # Without a changelog in the tag, the changelog directory is not necessary.
    shutil.rmtree(tmp_path / 'changelog')
    (release_dir / 'v1.2.0.yaml').unlink()
    status, _, err = import_()
    assert status == 0, err


IMPORT_CHANGELOG_ERRORS = {
    'version-mismatch': (changelog_file(version='v1.2.1').encode(),
                         'changelog.version: the file name gives v1.2.0, but the file has'
                         ' v1.2.1'),
    'pr-zero': changelog_file(entries=[{'title': 'x', 'pr': 0}], version='v1.2.0').encode(),
    'not-utf8': b'changelog: \xff\n',
    'note-file': IMPORT_FILE.encode(),
}


@pytest.mark.parametrize('data', IMPORT_CHANGELOG_ERRORS.values(),
                         ids=IMPORT_CHANGELOG_ERRORS.keys())
def test_import_changelog_not_valid(repository, import_run, tmp_path, data):
    if isinstance(data, tuple):
        data, message = data
    else:
        message = ''
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode(), CHANGELOG_IMPORT_PATH: data})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, out, err = import_()
    assert status == 1
    assert f'v1.2.0:{CHANGELOG_IMPORT_PATH}: error: {message}' in err, err
    assert 'Traceback' not in err
    # The command writes no file.
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']
    assert [p.name for p in (tmp_path / 'changelog').iterdir()] == ['.gitignore']


def test_import_changelog_target_differs(repository, import_run, tmp_path):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode(),
                              CHANGELOG_IMPORT_PATH: CHANGELOG_IMPORT_FILE})
    git(repository, 'tag', 'v1.2.0')
    target = write_note(tmp_path / 'changelog', 'v1.2.0.yaml', 'old\n')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert f'{target}: error: the file exists already, with a content different from the file' \
        ' in the tag v1.2.0' in err
    # The command checks each target before it writes a file.
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']
    assert target.read_text(encoding='utf-8') == 'old\n'


def test_import_changelog_dir_missing(repository, import_run, tmp_path):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode(),
                              CHANGELOG_IMPORT_PATH: CHANGELOG_IMPORT_FILE})
    git(repository, 'tag', 'v1.2.0')
    shutil.rmtree(tmp_path / 'changelog')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert f'{tmp_path / "changelog"}: error: no such directory' in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


def test_import_changelog_path_is_a_directory(repository, import_run):
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode(),
                              CHANGELOG_IMPORT_PATH + '/x.yaml': CHANGELOG_IMPORT_FILE})
    git(repository, 'tag', 'v1.2.0')
    import_, release_dir = import_run
    status, _, err = import_()
    assert status == 1
    assert f'the path {CHANGELOG_IMPORT_PATH} of the tag v1.2.0 is not a regular file' in err
    assert [p.name for p in release_dir.iterdir()] == ['.gitignore']


def test_import_default_changelog_dir(repository, capsys, monkeypatch, tmp_path):
    # The default changelog directory is "changelog" next to the script.
    commit_files(repository, {IMPORT_PATH: IMPORT_FILE.encode(),
                              CHANGELOG_IMPORT_PATH: CHANGELOG_IMPORT_FILE})
    git(repository, 'tag', 'v1.2.0')
    (repository / IMPORT_PATH).unlink()
    (repository / CHANGELOG_IMPORT_PATH).unlink()
    tool = repository / 'ReleaseNotes'
    shutil.copy(SCRIPT_PATH, tool / 'generate-release-doc.py')
    module = load_script(tool / 'generate-release-doc.py', 'generate_release_doc_import2')
    cwd = tmp_path / 'cwd'
    (cwd / 'changelog').mkdir(parents=True)
    monkeypatch.chdir(cwd)
    status, _, err = make_runner(module, capsys)('import', 'v1.2.0')
    assert status == 0, err
    assert (tool / 'changelog' / 'v1.2.0.yaml').read_bytes() == CHANGELOG_IMPORT_FILE
    assert list((cwd / 'changelog').iterdir()) == []


def test_import_changelog_write_fails(repository, import_run, tmp_path, monkeypatch):
    data = IMPORT_FILE.encode('utf-8')
    commit_files(repository, {IMPORT_PATH: data, CHANGELOG_IMPORT_PATH: CHANGELOG_IMPORT_FILE})
    git(repository, 'tag', 'v1.2.0')
    changelog_dir = tmp_path / 'changelog'
    real_open = open

    class Writer:
        """A file that fails in its first write, after it wrote a part of the data."""

        def __init__(self, f):
            self.f = f

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return self.f.__exit__(*args)

        def write(self, chunk):
            self.f.write(chunk[:10])
            raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))

    def fake_open(file, mode='r', *args, **kwargs):
        f = real_open(file, mode, *args, **kwargs)
        if 'x' in mode and Path(file).parent == changelog_dir:
            return Writer(f)
        return f

    monkeypatch.setattr(SCRIPT, 'open', fake_open, raising=False)
    import_, release_dir = import_run
    merged = release_dir / 'v1.2.0.yaml'
    target = changelog_dir / 'v1.2.0.yaml'
    status, out, err = import_()
    assert status == 1
    # The merged note file stays. The command removes the incomplete file.
    assert out == f'Wrote the merged note file {merged} from the tag v1.2.0.\n'
    assert err == (f'{target}: error: cannot write the file: {os.strerror(errno.ENOSPC)}\n'
                   'Found 1 error.\n'
                   'Correct the cause of the error and run the command again. The command'
                   ' writes only the files that are missing.\n')
    assert merged.read_bytes() == data
    assert [p.name for p in changelog_dir.iterdir()] == ['.gitignore']
    # A second run writes only the changelog file.
    monkeypatch.delattr(SCRIPT, 'open')
    status, out, err = import_()
    assert status == 0, err
    assert out == (f'The file {merged} exists already, with the same content as in the tag'
                   ' v1.2.0.\n'
                   f'Wrote the changelog file {target} from the tag v1.2.0.\n'
                   f'Add it to git, for example: git add {target}\n')
    assert merged.read_bytes() == data
    assert target.read_bytes() == CHANGELOG_IMPORT_FILE


# --------------------------------------------------------------------------
# Program structure
# --------------------------------------------------------------------------

def test_main_returns_int(run, tmp_path):
    write_note(tmp_path, 'a.yaml', note('One.'))
    status, _, _ = run('check', tmp_path)
    assert type(status) is int and status == 0
    write_note(tmp_path, 'b.yaml', md_note('Two.', key='osd'))
    status, _, _ = run('check', tmp_path)
    assert type(status) is int and status == 1


def test_help_in_subprocess(tmp_path):
    result = subprocess.run([sys.executable, str(SCRIPT_PATH), '--help'],
                            cwd=tmp_path, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    assert 'generate' in result.stdout


def test_no_command_is_usage_error(run):
    with pytest.raises(SystemExit) as info:
        run()
    assert info.value.code == 2


@pytest.mark.parametrize('module', ['yaml', 'docutils', 'markdown_it'])
def test_missing_module(tmp_path, module):
    # Block the import of the module, then run the script as "__main__".
    program = '''\
import runpy
import sys

BLOCKED = sys.argv[1]


class Block:
    def find_spec(self, name, path=None, target=None):
        if name == BLOCKED or name.startswith(BLOCKED + '.'):
            raise ImportError('blocked by the test')
        return None


sys.meta_path.insert(0, Block())
sys.argv = sys.argv[2:]
runpy.run_path(sys.argv[0], run_name='__main__')
'''
    write_note(tmp_path, 'a.yaml', note('One.'))
    result = subprocess.run([sys.executable, '-c', program, module, str(SCRIPT_PATH), 'check',
                             str(tmp_path)], cwd=tmp_path, capture_output=True, text=True,
                            env=script_env(), check=False)
    assert result.returncode == 1
    assert 'pip install' in result.stdout + result.stderr
    assert f'pip install -r {SCRIPT_PATH.parent / "requirements.txt"}' in result.stderr
    assert 'Traceback' not in result.stderr


# Input errors without a traceback

def test_check_file_not_utf8(run, tmp_path):
    path = tmp_path / 'a.yaml'
    path.write_bytes(b'\xff\xfe')
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err


def test_check_yaml_nested_too_deep(run, tmp_path):
    path = write_note(tmp_path, 'a.yaml', '[' * 3000)
    status, _, err = run('check', path)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err


def test_check_file_name_too_long(run, tmp_path):
    path = tmp_path / ('x' * 300 + '.yaml')
    status, _, err = run('check', path)
    assert status == 1
    assert err
    assert 'Traceback' not in err


def test_check_unreadable_file(run, tmp_path):
    if hasattr(os, 'geteuid') and os.geteuid() == 0:
        pytest.skip('root can read each file')
    path = write_note(tmp_path, 'a.yaml', note('One.'))
    path.chmod(0)
    try:
        status, _, err = run('check', path)
    finally:
        path.chmod(0o644)
    assert status == 1
    assert str(path) in err
    assert 'Traceback' not in err


def test_generate_closed_pipe(tmp_path, sections_file):
    notes = ''.join(f'        - Note {i:04d} {"x" * 88}.\n' for i in range(3000))
    write_note(tmp_path / 'next', 'a.yaml',
               'release-notes:\n  section:\n    mds:\n      notes:\n' + notes)
    with subprocess.Popen([sys.executable, str(SCRIPT_PATH), 'generate', str(tmp_path / 'next'),
                           '--sections', str(sections_file)],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          env=script_env()) as proc:
        assert proc.stdout.readline() == b'MDS\n'
        proc.stdout.close()
        err = proc.stderr.read().decode()
        proc.wait(timeout=60)
    assert 'Traceback' not in err


@pytest.mark.parametrize('fmt', FORMATS)
def test_generate_utf8_in_c_locale(tmp_path, sections_file, fmt):
    write_note(tmp_path / 'next', 'a.yaml', note('Café ✓ 日本.'))
    result = subprocess.run([sys.executable, str(SCRIPT_PATH), 'generate',
                             str(tmp_path / 'next'), '-f', fmt, '--sections',
                             str(sections_file)], capture_output=True,
                            check=False, env=script_env(LC_ALL='C', PYTHONCOERCECLOCALE='0',
                                                        PYTHONUTF8='0'))
    assert result.returncode == 0, result.stderr
    out = result.stdout.decode('utf-8')
    assert 'Café ✓ 日本.' in out
    if fmt == 'rst':
        assert out == 'MDS\n---\n\n* Café ✓ 日本.\n'


# --------------------------------------------------------------------------
# Markdown escape of plain text
# --------------------------------------------------------------------------

# A plain text and its Markdown. The escape adds a backslash only where a
# Markdown reader can read markup.
MD_ESCAPE_CASES = [
    ('build: add openRuyi as a target', 'build: add openRuyi as a target'),
    ('ceph-volume: fix lvm 21.x (a/b)', 'ceph-volume: fix lvm 21.x (a/b)'),
    ('add include_legacy to daemons_matching', 'add include_legacy to daemons_matching'),
    ('mds: _b_ and __c__', 'mds: \\_b\\_ and \\_\\_c\\_\\_'),
    ('a *b* `c` <d> [x](y) ~e~', 'a \\*b\\* \\`c\\` \\<d> \\[x\\](y) \\~e\\~'),
    ('a\\b', 'a\\\\b'),
    ('R&D and &amp; and &#42;', 'R&D and \\&amp; and \\&#42;'),
    ('# not a heading', '\\# not a heading'),
    ('- not a list', '\\- not a list'),
    ('+ not a list', '\\+ not a list'),
    ('> not a quote', '\\> not a quote'),
    ('1. not a list', '1\\. not a list'),
    ('2) not a list', '2\\) not a list'),
    ('| not a table', '\\| not a table'),
    ('title #', 'title \\#'),
    ('a #1 issue', 'a #1 issue'),
]


@pytest.mark.parametrize('text,markdown', MD_ESCAPE_CASES, ids=[c[0] for c in MD_ESCAPE_CASES])
def test_md_escape(text, markdown):
    assert SCRIPT.md_escape(text) == markdown


@pytest.mark.parametrize('text', [c[0] for c in MD_ESCAPE_CASES])
@pytest.mark.parametrize('form', ['bullet', 'heading'])
def test_md_escape_renders_plain_text(text, form):
    # A Markdown reader shows the plain text, with no markup.
    if form == 'bullet':
        html = render_md(f'* {SCRIPT.md_escape(text)}\n')
        assert [e['text'] for e in html.tags('li')] == [text]
    else:
        html = render_md(f'## {SCRIPT.md_escape(text)}\n')
        assert html.headings() == [text]
    assert html.inline() == []
