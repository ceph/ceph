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

import importlib.util
import os
import re
import shutil
import subprocess
import sys
from html.parser import HTMLParser
from pathlib import Path

import pytest

yaml = pytest.importorskip('yaml')
docutils_core = pytest.importorskip('docutils.core')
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
    status, _, err = run('release', 'v1.0.0', '--source-dir', source,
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
    status, _, err = run('release', 'v1.0.0', '--source-dir', source,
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
    status, _, err = run('release', 'v1.0.0', '--source-dir', probe_source,
                         '--release-dir', probe_release)
    assert status == 0, err
    limit = (probe_release / 'v1.0.0.yaml').stat().st_size // 2

    source = tmp_path / 'next'
    write_note(source, 'a.yaml', text)
    release_dir = tmp_path / 'release'
    release_dir.mkdir()
    result = subprocess.run([sys.executable, '-c', RELEASE_WRAPPER, str(limit), str(SCRIPT_PATH),
                             'release', 'v1.0.0', '--source-dir', str(source), '--release-dir',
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


builtins.open = io.open = fake_open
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
    status, _, err = run('release', 'v2.0.0', '--source-dir', source,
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
    status, _, err = run('release', 'v1.0.0', '--source-dir', source,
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
    status, _, err = run('release', 'v1.0.0', '--source-dir', source,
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
    """Return a function that runs "import" with the repository and an empty
    release directory, and the release directory.
    """
    release_dir = tmp_path / 'release'
    write_note(release_dir, '.gitignore', '')

    def _import(version='v1.2.0'):
        return run('import', version, '--repository', repository, '--release-dir', release_dir)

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
