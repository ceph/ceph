#!/usr/bin/env python3
#
# Copyright 2025 IBM, Inc.
# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This script was generated with the assistance of an AI language model.
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.

"""Check and compile the release note files of Ceph.

Each change adds one note file to the directory "next". A note file is a
YAML file. The text of each note is Markdown. The file "sections.yaml"
gives the section keys, their titles and their priorities. The file
"next/prelude.yaml" can give the prelude of the next release: text that
comes before the first section. The command "release" of a version vX.2.Z
adds a standard sentence at the start of the prelude. The file
"changelog/vX.Y.Z.yaml" can give the changelog of a release: the list of
its pull requests. This script does these operations:

* "check" validates the section list, the note files and the changelog
  files.
* "generate" compiles the note files into one document. The changelog of
  the release comes after the notes.
* "release" writes the merged note file of a release to the directory
  "release", and deletes the note files.
* "import" copies the merged note file and the changelog file of a release
  from its git tag.
* "changelog" makes the changelog file of a release from the merges of
  pull requests in git. The data of a merge come from its trailers, else
  from the GitHub API, else (with --git-only) from git only.

The script converts the Markdown of each note to reStructuredText. The
formats "rst", "html" and "text" come from the reStructuredText document.
The format "md" comes from the Markdown of the notes. The format "text"
writes each link as "text [1]", and the URLs in the section "Links" after
the notes. The changelog is the last section, "Changelog", with one bullet
for each entry. The title of an entry is plain text. The script escapes it
for reStructuredText and for Markdown. In "text", a link of the changelog
is only its text.

A different program can load this file with importlib. It can then call
compile_release(), read_changelog(), compile_next() and compile_news()
with Errors(quiet=True).

The script needs the Python modules PyYAML, docutils and markdown-it-py:

    pip install -r ReleaseNotes/requirements.txt
"""

import argparse
import concurrent.futures
import datetime
import http.client
import io
import json
import os
import re
import stat
import subprocess
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path

# Import the modules here, but report a missing module only in main(). Thus
# the module loads with importlib, and "--help" works without the modules.
try:
    import yaml
except ImportError:
    yaml = None

try:
    import docutils.core
    import docutils.readers.standalone
    import docutils.utils
    import docutils.writers
    from docutils import nodes
except ImportError:
    docutils = None
    nodes = None

try:
    from markdown_it import MarkdownIt
except ImportError:
    MarkdownIt = None


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_NEXT_DIR = SCRIPT_DIR / 'next'
DEFAULT_RELEASE_DIR = SCRIPT_DIR / 'release'
DEFAULT_CHANGELOG_DIR = SCRIPT_DIR / 'changelog'
DEFAULT_SECTIONS_FILE = SCRIPT_DIR / 'sections.yaml'
DEFAULT_REPOSITORY = SCRIPT_DIR.parent
DEFAULT_CEPH_RELEASE_FILE = SCRIPT_DIR.parent / 'src' / 'ceph_release'

NOTE_SUFFIXES = ('.yaml', '.yml')
IGNORED_NAMES = ('.gitignore',)
SECTION_KEY_RE = re.compile(r'[a-z0-9][a-z0-9_-]*')
VERSION_RE = re.compile(r'v[0-9]+\.[0-9]+\.[0-9]+')
RELEASE_FILE_RE = re.compile(r'v([0-9]+)\.([0-9]+)\.([0-9]+)\.yaml')

HIGHLIGHTS_KEY = 'highlights'
HIGHLIGHTS_TITLE = 'Highlights'
# The key of the prelude, and the only note file that can have it.
PRELUDE_KEY = 'prelude'
PRELUDE_FILE = 'prelude.yaml'
# The location of the prelude in the error messages.
PRELUDE_LOCATION = 'prelude'
# The optional key of the prelude file that removes the standard sentence.
STANDARD_SENTENCE_KEY = 'standard-sentence'
# The ordinal numbers that the standard sentence writes as words.
ORDINAL_WORDS = ('first', 'second', 'third', 'fourth', 'fifth', 'sixth', 'seventh',
                 'eighth', 'ninth', 'tenth')
# The release name on the second line of src/ceph_release.
RELEASE_NAME_RE = re.compile(r'[a-z]+')
# The title of the list of URLs at the end of the "text" format.
LINKS_TITLE = 'Links'
# The top-level key of a changelog file, and the title of its section.
CHANGELOG_KEY = 'changelog'
CHANGELOG_TITLE = 'Changelog'
# The URL of a pull request and of a tracker issue is the base and the number.
PULL_URL = 'https://github.com/ceph/ceph/pull/'
ISSUE_URL = 'https://tracker.ceph.com/issues/'

# Report a docutils system message of this level or higher as an error.
# Level 2 is a warning, level 3 is an error and level 4 is a severe error.
ERROR_LEVEL = 2

DOCUTILS_SETTINGS = {
    # Do not read the docutils.conf files of the user or of the system.
    '_disable_config': True,
    # Do not stop at a system message. Collect all of the messages.
    'halt_level': 5,
    # Do not write the system messages. The script writes them.
    'report_level': 5,
    # Raise an exception from docutils. Do not print it.
    'traceback': True,
    # Do not include other files, and do not pass raw content.
    'file_insertion_enabled': False,
    'raw_enabled': False,
    # Keep the first section title and the first field list in the body.
    'doctitle_xform': False,
    'docinfo_xform': False,
    # Do not read a style sheet. The HTML output is only a fragment.
    'embed_stylesheet': False,
    'stylesheet_path': '',
}


class NoteError(Exception):
    """A note file does not agree with the format."""


class MarkdownError(Exception):
    """The Markdown text of a note has a construct that is not permitted.

    "line" is the line in the text of the note, or None.
    """

    def __init__(self, line, message):
        super().__init__(message)
        self.line = line


class Note:
    """One validated note, or the validated text of a prelude.

    "text" is the Markdown text without the white space at its start and at
    its end. "rst" has one tuple (line, source line) for each line of the
    reStructuredText of the note. "blocks" is the parsed Markdown.
    "elevate" puts the note before the other notes of its section. "what"
    names the note in an error message: 'note', or 'entry' for an entry of
    a changelog.
    """

    def __init__(self, text, highlight, blocks, rst, code_lines, elevate=False, what='note'):
        self.text = text
        self.highlight = highlight
        self.elevate = elevate
        self.blocks = blocks
        self.rst = rst
        self.code_lines = code_lines
        self.what = what


class Section:
    """The data of one section key in one note file.

    "title" is the title from the section list, or the name of the section
    in a merged note file. "priority" is the priority from the section list
    or from the merged note file. A section with a higher priority comes
    first in the document.
    """

    def __init__(self, title, notes, priority=0):
        self.title = title
        self.notes = notes
        self.priority = priority


class NoteFile:
    """The validated content of one note file.

    "version" is the version of a merged note file, or None. "prelude" is
    the Note of the prelude of the release, or None. "standard_sentence"
    is False only for a prelude file with "standard-sentence: false".
    """

    def __init__(self, path, sections, version=None, prelude=None, standard_sentence=True):
        self.path = path
        self.sections = sections
        self.version = version
        self.prelude = prelude
        self.standard_sentence = standard_sentence


class Entry:
    """One bullet of the compiled document, or one prelude.

    "prefix" is the section title that starts a bullet of the section
    Highlights, or None. The location of a prelude is PRELUDE_LOCATION.
    """

    def __init__(self, path, location, note, prefix):
        self.path = path
        self.location = location
        self.note = note
        self.prefix = prefix


class Document:
    """A compiled document.

    "text" is the reStructuredText document. The attribute "origins" has one
    item for each line of the text. The item is None, or a tuple (Entry,
    line in the text of the note).

    The attribute "sections" has one tuple (key, title, entries) for each
    section, in the order of the document. The attribute "prelude" has one
    Entry for each prelude. The preludes come before the first section.
    """

    def __init__(self, text, origins, sections, prelude=()):
        self.text = text
        self.origins = origins
        self.sections = sections
        self.prelude = list(prelude)


class Errors:
    """Collect the error messages.

    "messages" is the list of the messages. Each message also goes to the
    standard error stream, except with "quiet". A program that loads the
    script uses quiet=True and reads "messages".
    """

    def __init__(self, quiet=False):
        self.quiet = quiet
        self.messages = []

    @property
    def count(self):
        return len(self.messages)

    def add(self, path, message):
        """Add the error message. Add a message that was added before only one time."""
        self.add_line(f'{path}: error: {message}')

    def add_line(self, line):
        """Add a complete message line. Add a line that was added before only one time."""
        if line in self.messages:
            return
        self.messages.append(line)
        if not self.quiet:
            print(line, file=sys.stderr)


# --------------------------------------------------------------------------
# Find the note files
# --------------------------------------------------------------------------

def is_note_name(name):
    """Return True if the file name has the extension of a note file."""
    return name.endswith(NOTE_SUFFIXES)


def os_error_text(error):
    """Return the text of an OSError without the path."""
    return error.strerror or str(error)


def path_status(path):
    """Return the os.stat_result of the path. Do not follow a symbolic link.

    Return None if the path does not exist. Raise OSError for other errors,
    for example a permission error or a file name that is too long.
    """
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


NOT_A_NOTE = 'a note file must be a regular file whose name ends in .yaml or .yml'


def _find_in_directory(path, found, errors):
    try:
        entries = sorted(path.iterdir())
    except OSError as e:
        errors.add(path, f'cannot read the directory: {os_error_text(e)}')
        return
    for entry in entries:
        if entry.name in IGNORED_NAMES:
            continue
        try:
            status = path_status(entry)
        except OSError as e:
            errors.add(entry, f'cannot read the entry: {os_error_text(e)}')
            continue
        if status is None:
            # The entry was deleted after iterdir().
            continue
        if stat.S_ISLNK(status.st_mode):
            errors.add(entry, f'unexpected symbolic link: {NOT_A_NOTE}')
        elif stat.S_ISREG(status.st_mode) and is_note_name(entry.name):
            # A file in a directory must be a note file, also when the same
            # file is a path argument too.
            found[os.path.realpath(entry)] = (entry, True)
        else:
            errors.add(entry, f'unexpected entry: {NOT_A_NOTE}')


def find_note_files(paths, errors):
    """Find the note files in the paths.

    Each path is a note file, a merged note file or a directory. A symbolic
    link to a directory is permitted. Return a list of tuples (path, True if
    the file is in a directory), in the sort order of the file names. Report
    each path and each directory entry that is not valid.
    """
    found = {}
    directories = set()
    for path in paths:
        path = Path(path)
        try:
            status = path_status(path)
            if status is not None and stat.S_ISLNK(status.st_mode):
                link = status
                status = os.stat(path)
                if not stat.S_ISDIR(status.st_mode):
                    status = link
        except OSError as e:
            errors.add(path, f'cannot read the path: {os_error_text(e)}')
            continue
        if status is None:
            errors.add(path, 'no such file or directory')
        elif stat.S_ISDIR(status.st_mode):
            real = os.path.realpath(path)
            if real not in directories:
                directories.add(real)
                _find_in_directory(path, found, errors)
        elif stat.S_ISLNK(status.st_mode):
            errors.add(path, f'a symbolic link is not a note file: {NOT_A_NOTE}')
        elif not stat.S_ISREG(status.st_mode):
            errors.add(path, 'not a regular file or a directory')
        elif not is_note_name(path.name):
            errors.add(path, 'the name of a note file must end in .yaml or .yml')
        else:
            found.setdefault(os.path.realpath(path), (path, False))
    return sorted(found.values(), key=lambda item: (item[0].name, str(item[0])))


# --------------------------------------------------------------------------
# Read the Markdown of a note
# --------------------------------------------------------------------------

class Paragraph:
    """A paragraph. "inlines" is a list of Inline."""

    def __init__(self, inlines, line):
        self.inlines = inlines
        self.line = line


class CodeBlock:
    """A code block. "lines" has the lines of the code, without line ends."""

    def __init__(self, lines, line):
        self.lines = lines
        self.line = line


class ListBlock:
    """A bullet list or an ordered list. Each item is a list of blocks."""

    def __init__(self, ordered, markup, start, items, line):
        self.ordered = ordered
        self.markup = markup
        self.start = start
        self.items = items
        self.line = line


class Inline:
    """An inline construct.

    "kind" is 'text', 'soft' (a soft line break), 'code', 'em', 'strong' or
    'link'. "line" is the line in the text of the note. "text" is the text
    of 'text' and 'code'. "children" are the inline constructs in 'em',
    'strong' and 'link': only 'text' and 'soft'. "href" is the URL of a
    link. "raw" is the source of a code span with its line ends, or None.
    """

    def __init__(self, kind, line, text='', raw=None):
        self.kind = kind
        self.line = line
        self.text = text
        self.children = []
        self.href = None
        self.raw = raw


KIND_NAMES = {
    'code': 'a code span',
    'em': 'emphasis',
    'strong': 'strong emphasis',
    'link': 'a link',
}

BLOCK_ERRORS = {
    'heading_open': 'a heading is not permitted. Write the text as a paragraph.',
    'hr': 'a thematic break (a line such as "---" or "***") is not permitted.',
    'blockquote_open': 'a block quote (a line that starts with ">") is not permitted.',
    'html_block': 'HTML is not permitted. Put text such as <pool> in a code span: `<pool>`.',
}

INLINE_ERRORS = {
    'html_inline': 'HTML is not permitted. Put text such as <pool> in a code span: `<pool>`.',
    'image': 'an image is not permitted.',
    'hardbreak': 'a hard line break (a line that ends with two spaces or with "\\")'
                 ' is not permitted. Remove the spaces or the "\\" at the end of the line.',
}

LINK_SCHEMES = ('http://', 'https://', 'mailto:')

# A URL in a text. docutils makes a link from it, sometimes with a different URL.
URL_RE = re.compile(r'https?://', re.I)

# A delimiter row of a GFM table, for example "|---|:--:|" or "--- | ---".
TABLE_DELIMITER_RE = re.compile(r'\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?')

# A reStructuredText role at the end of a text, immediately before a code span.
ROLE_RE = re.compile(r'(?:^|[\s(\[{<"\'])(:[A-Za-z][\w.+:-]*:)$')


def _normalize_code_span(raw):
    """Return the content of a code span from its source, as CommonMark does."""
    text = raw.replace('\n', ' ')
    if len(text) >= 2 and text[0] == ' ' and text[-1] == ' ' and text.strip(' '):
        text = text[1:-1]
    return text


def _code_span_sources(source, spans):
    """Find the source of each code span in the source of a paragraph.

    markdown-it replaces each line end in a code span with a space. The
    source keeps the line ends of the author. "spans" has one tuple (markup,
    content) for each code span, in order. Return one item for each span:
    its source, or None if the script cannot find it.
    """
    result = []
    pos = 0
    for markup, content in spans:
        found = None
        run = re.compile('(?<!`)' + re.escape(markup) + '(?!`)')
        start = run.search(source, pos)
        while start is not None:
            end = run.search(source, start.end())
            if end is None:
                break
            raw = source[start.end():end.start()]
            if _normalize_code_span(raw) == content:
                found = raw
                pos = end.end()
                break
            start = run.search(source, start.start() + 1)
        result.append(found)
    return result


def _parse_inlines(token, line):
    """Return the Inline list of an inline token. Refuse what is not permitted."""
    children = token.children or []
    spans = [(t.markup, t.content) for t in children if t.type == 'code_inline']
    sources = iter(_code_span_sources(token.content, spans))
    result = []
    current = result
    container = None
    for tok in children:
        kind = tok.type
        if kind in INLINE_ERRORS:
            raise MarkdownError(line, INLINE_ERRORS[kind])
        if kind == 'text':
            # markdown-it gives an empty text token, for example between a
            # soft line break and emphasis.
            if tok.content:
                current.append(Inline('text', line, tok.content))
            continue
        if kind == 'softbreak':
            current.append(Inline('soft', line))
            line += 1
            continue
        if kind in ('em_close', 'strong_close', 'link_close'):
            current = result
            container = None
            continue
        new = {'code_inline': 'code', 'em_open': 'em', 'strong_open': 'strong',
               'link_open': 'link'}.get(kind)
        if new is None:
            raise MarkdownError(line, f'the Markdown construct {kind!r} is not permitted.')
        if new == 'link' and tok.markup == 'autolink':
            # This rule comes before the rule for nested markup, so that the
            # message always tells the author to write [text](URL).
            raise MarkdownError(line, 'an autolink, <URL> or <address>, is not permitted.'
                                ' Write a link as [text](URL).')
        if container is not None:
            raise MarkdownError(
                line, f'{KIND_NAMES[new]} in {KIND_NAMES[container.kind]} is not permitted.'
                ' The reStructuredText output cannot nest inline markup.')
        if new == 'code':
            raw = next(sources)
            current.append(Inline('code', line, tok.content, raw=raw))
            if raw is not None:
                line += raw.count('\n')
            continue
        node = Inline(new, line)
        if new == 'link':
            node.href = tok.attrGet('href') or ''
            if tok.attrGet('title'):
                raise MarkdownError(line, 'a link with a title, [text](URL "title"), is not'
                                    ' permitted. No output format shows the title.')
            if not node.href.startswith(LINK_SCHEMES):
                raise MarkdownError(line, f'the link URL {node.href!r} is not permitted.'
                                    ' A URL must start with http://, https:// or mailto:.')
        current.append(node)
        current = node.children
        container = node
    return result


def _check_paragraph(paragraph, source):
    """Refuse a paragraph that has reStructuredText habits or a broken link."""
    if source.startswith('.. '):
        raise MarkdownError(paragraph.line, 'a paragraph that starts with ".. " is'
                            ' reStructuredText markup. Write Markdown.')
    for k, text in enumerate(source.split('\n')):
        if '|' in text and TABLE_DELIMITER_RE.fullmatch(text.strip()):
            raise MarkdownError(paragraph.line + k, 'a table is not permitted. CommonMark has'
                                ' no tables. Write a list.')
    inlines = paragraph.inlines
    for i, node in enumerate(inlines):
        line = node.line
        for child in [node] + node.children:
            if child.kind == 'text' and '](' in child.text:
                raise MarkdownError(child.line, 'the text has "](": the parser did not read'
                                    ' a link. Write a link as [text](URL). The URL must not'
                                    ' have a space.')
            if child.kind == 'text' and node.kind != 'link' and URL_RE.search(child.text):
                raise MarkdownError(child.line, 'a URL in plain text is not permitted.'
                                    ' Markdown does not make a link from it. Write a link'
                                    ' as [text](URL).')
        if node.kind == 'link' and not any(c.kind == 'text' and c.text.strip()
                                           for c in node.children):
            raise MarkdownError(line, 'a link with no text is not permitted.')
        if node.kind != 'code':
            continue
        before = inlines[i - 1] if i > 0 else None
        after = inlines[i + 1] if i + 1 < len(inlines) else None
        if before is not None and before.kind == 'text' and ROLE_RE.search(before.text):
            role = ROLE_RE.search(before.text).group(1)
            raise MarkdownError(line, f'the text {role}`{node.text}` is a reStructuredText'
                                ' role. Write Markdown, for example a code span or a link.')
        if after is not None and after.kind == 'text' and after.text.startswith('_'):
            raise MarkdownError(line, 'a code span immediately before "_", for example'
                                ' `text <URL>`_, is a reStructuredText link. Write a'
                                ' Markdown link: [text](URL).')
        content = node.text
        if content[0] in ' `' or content[-1] in ' `':
            raise MarkdownError(line, f'the code span {content!r} starts or ends with a space'
                                ' or a backquote. The reStructuredText output cannot show it.')
    last = inlines[-1] if inlines else None
    if last is not None and last.kind == 'text' and last.text.rstrip().endswith('::'):
        raise MarkdownError(last.line, 'a paragraph that ends with "::" is reStructuredText'
                            ' markup. Write a Markdown code block: a line "```", the code,'
                            ' and a line "```".')


def _parse_code_block(content, line):
    lines = content.split('\n')
    while lines and not lines[0].strip():
        lines.pop(0)
        line += 1
    while lines and not lines[-1].strip():
        lines.pop()
    if not lines:
        raise MarkdownError(line, 'an empty code block is not permitted.')
    if min(len(code) - len(code.lstrip(' ')) for code in lines if code.strip()):
        raise MarkdownError(line, 'all lines of the code block start with spaces.'
                            ' reStructuredText removes this indentation. Remove it.')
    return CodeBlock(lines, line)


def _parse_blocks(tokens, i, close):
    """Return (blocks, index after the close token) for the tokens from index i."""
    blocks = []
    while i < len(tokens):
        tok = tokens[i]
        if tok.type == close:
            return blocks, i + 1
        line = tok.map[0] + 1 if tok.map else None
        if tok.type == 'paragraph_open':
            paragraph = Paragraph(_parse_inlines(tokens[i + 1], line), line)
            _check_paragraph(paragraph, tokens[i + 1].content)
            blocks.append(paragraph)
            i += 3
        elif tok.type in ('fence', 'code_block'):
            first = line + 1 if tok.type == 'fence' else line
            blocks.append(_parse_code_block(tok.content, first))
            i += 1
        elif tok.type in ('bullet_list_open', 'ordered_list_open'):
            ordered = tok.type == 'ordered_list_open'
            start = tok.attrGet('start') if ordered else None
            start = 1 if ordered and start is None else start
            items = []
            i += 1
            while tokens[i].type == 'list_item_open':
                item_line = tokens[i].map[0] + 1 if tokens[i].map else line
                item, i = _parse_blocks(tokens, i + 1, 'list_item_close')
                if not item:
                    raise MarkdownError(item_line, 'an empty list item is not permitted.')
                items.append(item)
            blocks.append(ListBlock(ordered, tok.markup, start, items, line))
            i += 1
        else:
            message = BLOCK_ERRORS.get(tok.type, f'the Markdown construct {tok.type!r}'
                                       ' is not permitted.')
            raise MarkdownError(line, message)
    return blocks, i


def parse_markdown(text, what='note'):
    """Parse and validate the Markdown text of a note. Return the list of blocks.

    "what" is 'note' or 'prelude', for the messages.
    """
    for k, text_line in enumerate(text.split('\n'), 1):
        stripped = text_line.rstrip()
        if stripped != text_line and stripped.endswith('\\'):
            raise MarkdownError(k, 'the line ends with "\\" and then white space. Remove the'
                                ' white space: the md output cannot keep it.')
    env = {}
    tokens = MarkdownIt('commonmark').parse(text, env)
    for label, reference in (env.get('references') or {}).items():
        where = reference.get('map') if isinstance(reference, dict) else None
        raise MarkdownError(where[0] + 1 if where else None,
                            f'a link reference definition ([{label.lower()}]: URL) is not'
                            ' permitted. Write the URL in the link: [text](URL).')
    blocks, _ = _parse_blocks(tokens, 0, None)
    if not blocks or not isinstance(blocks[0], Paragraph):
        raise MarkdownError(1, f'the first block of a {what} must be a paragraph.')
    return blocks


def code_block_lines(text):
    """Return the indexes of the lines of the text that are in a code block."""
    lines = set()
    for tok in MarkdownIt('commonmark').parse(text):
        if tok.type in ('fence', 'code_block') and tok.map:
            lines.update(range(tok.map[0], tok.map[1]))
    return lines


# --------------------------------------------------------------------------
# Convert the Markdown of a note to reStructuredText
# --------------------------------------------------------------------------

# Characters that are reStructuredText markup in a text.
RST_SPECIAL = '\\*`|'

# Characters that permit inline markup directly before its start-string or
# directly after its end-string. Before any other character, the script
# writes "\ ".
RST_BEFORE_OK = set(' \n(["\'{<-/:')
RST_AFTER_OK = set(' \n)]"\'}>-/:.,;!?')
RST_CLOSERS = {'(': ')', '[': ']', '{': '}', '<': '>', '"': '"', "'": "'"}

ENUMERATOR_RE = re.compile(
    r'(\(?)([0-9]+|[A-Za-z]|[ivxlcdm]+|[IVXLCDM]+|#)([.)])(\s|$)')
PUNCTUATION_LINE_RE = re.compile(r'([!-/:-@\[-`{-~])\1*')
SIMPLE_TABLE_RE = re.compile(r'=+(\s+=+)*\s*')
OPTION_RE = re.compile(r'/[A-Za-z0-9](\W|$)')


def rst_escape(text, special=RST_SPECIAL):
    """Escape the characters of a text that reStructuredText reads as markup."""
    result = []
    for i, char in enumerate(text):
        if char in special:
            result.append('\\' + char)
        elif char == '_' and not (i + 1 < len(text) and text[i + 1].isalnum()):
            # "word_" and "word__" are references.
            result.append('\\_')
        else:
            result.append(char)
    return ''.join(result)


def line_start_is_markup(line):
    """Return True if docutils can read the start of the line as the start of a block."""
    if not line:
        return False
    return (line[0] in '-+:\u2022\u2023\u2043'
            or line.startswith(('..', '>>>'))
            or OPTION_RE.match(line) is not None
            or SIMPLE_TABLE_RE.fullmatch(line) is not None
            or PUNCTUATION_LINE_RE.fullmatch(line) is not None
            or ENUMERATOR_RE.match(line) is not None)


def rst_escape_line_start(line):
    """Escape the start of a line that docutils can read as the start of a block.

    For example, docutils reads "- text" as a bullet, "1. text" as an
    enumerated list and a line of punctuation as a section title underline.
    """
    if not line_start_is_markup(line):
        return line
    match = ENUMERATOR_RE.match(line)
    if match is not None:
        # Escape the delimiter: "1\. text". The text then keeps its number.
        return line[:match.start(3)] + '\\' + line[match.start(3):]
    return '\\' + line


def rst_title(title):
    """Return the title of a section as an escaped reStructuredText line."""
    return rst_escape_line_start(rst_escape(title))


class InlineWriter:
    """Write the inline constructs of one paragraph as reStructuredText lines.

    Each line has a flag and a source line. The flag is True if the line
    starts in a code span. The script does not escape the start of such a
    line.
    """

    def __init__(self, line):
        self.lines = ['']
        self.literal = [False]
        self.sources = [line]

    def write(self, text, line, literal=False):
        """Add the text. "line" is the source line of the first line of the text."""
        parts = text.split('\n')
        self.lines[-1] += parts[0]
        for k, part in enumerate(parts[1:], 1):
            self.lines.append(part)
            self.literal.append(literal)
            self.sources.append(line + k)

    def result(self):
        """Return a list of tuples (line, source line)."""
        lines = [line if literal else rst_escape_line_start(line)
                 for line, literal in zip(self.lines, self.literal)]
        if lines[-1].endswith('::'):
            lines[-1] = lines[-1][:-1] + '\\:'
        return list(zip(lines, self.sources))


def _plain_children(node, special=RST_SPECIAL):
    """Return the escaped text of the children of emphasis or of a link."""
    parts = []
    for child in node.children:
        parts.append('\n' if child.kind == 'soft' else rst_escape(child.text, special))
    return ''.join(parts)


def _visible_children(node):
    return ''.join(' ' if child.kind == 'soft' else child.text for child in node.children)


def _code_source(node):
    """Return the reStructuredText of a code span, with the line ends of the author if possible."""
    if node.raw is not None and '\n' in node.raw:
        parts = node.raw.split('\n')
        parts = [parts[0].rstrip()] + [p.strip() for p in parts[1:-1]] + [parts[-1].lstrip()]
        joined = '\n'.join(parts)
        # docutils reads a line in a paragraph as text, but it reads a
        # line of punctuation below the first line as a title underline.
        if (joined.replace('\n', ' ') == node.text
                and not any(PUNCTUATION_LINE_RE.fullmatch(part)
                            or SIMPLE_TABLE_RE.fullmatch(part) for part in parts[1:])):
            return joined
    return node.text


def _markup(node):
    """Return the reStructuredText of a code span, emphasis or a link.

    The script writes each link as `text <URL>`__, also a link whose text
    is its URL. docutils does not always find the same URL in a text.
    """
    if node.kind == 'code':
        return '``' + _code_source(node) + '``'
    if node.kind == 'em':
        return '*' + _plain_children(node) + '*'
    if node.kind == 'strong':
        return '**' + _plain_children(node) + '**'
    text = _plain_children(node, RST_SPECIAL + '<').strip()
    url = node.href[:-1] + '\\_' if node.href.endswith('_') else node.href
    return f'`{text} <{url}>`__'


def convert_paragraph(paragraph):
    """Return a list of tuples (line, source line) with the reStructuredText of a paragraph."""
    writer = InlineWriter(paragraph.line)
    inlines = paragraph.inlines
    for i, node in enumerate(inlines):
        line = node.line
        if node.kind == 'text':
            writer.write(rst_escape(node.text), line)
            continue
        if node.kind == 'soft':
            writer.write('\n', line)
            continue
        previous = inlines[i - 1] if i > 0 else None
        following = inlines[i + 1] if i + 1 < len(inlines) else None
        markup = _markup(node)
        # docutils reads inline markup only when white space or some
        # punctuation is next to it. Write "\ " (escaped white space, which
        # docutils removes) between the markup and a different character.
        # After markup, the script writes "\ " also before the next markup.
        if previous is not None and previous.kind == 'text':
            before = previous.text[-1]
            first = node.text[0] if node.kind == 'code' else _visible_children(node)[:1]
            if before not in RST_BEFORE_OK or RST_CLOSERS.get(before) == first:
                writer.write('\\ ', line)
        writer.write(markup, line, literal=node.kind == 'code')
        if following is not None and following.kind != 'soft' and (
                following.kind != 'text' or following.text[0] not in RST_AFTER_OK):
            writer.write('\\ ', line)
    return writer.result()


def convert_blocks(blocks):
    """Return a list of tuples (line, source line) with the reStructuredText of the blocks.

    One empty line separates two blocks. The source line is None for an
    empty line.
    """
    result = []
    for block in blocks:
        if result:
            result.append(('', None))
        if isinstance(block, Paragraph):
            result.extend(convert_paragraph(block))
        elif isinstance(block, CodeBlock):
            result.append(('::', block.line))
            result.append(('', None))
            result.extend(('    ' + line if line else '', block.line + k)
                          for k, line in enumerate(block.lines))
        else:
            for n, item in enumerate(block.items):
                marker = f'{block.start + n}{block.markup}' if block.ordered else block.markup
                lines = convert_blocks(item)
                if n:
                    result.append(('', None))
                indent = ' ' * (len(marker) + 1)
                result.append((f'{marker} {lines[0][0]}', lines[0][1]))
                result.extend((indent + line if line else '', src) for line, src in lines[1:])
    return result


def _nospace(text):
    return ''.join(text.split())


def markdown_signature(blocks, prefix=None):
    """Return what a reader sees in the blocks, as a comparable tuple.

    A paragraph gives ('p', visible text, inline markup). A code block gives
    ('code', lines). A list gives ('list', ordered, start, items). The
    comparison ignores white space in a paragraph. "prefix" is the title
    that starts a bullet of the section Highlights.
    """
    result = []
    for block in blocks:
        if isinstance(block, Paragraph):
            visible = []
            kinds = []
            if prefix is not None:
                visible.append(prefix + ':')
                kinds.append(('strong', _nospace(prefix + ':')))
                prefix = None
            for node in block.inlines:
                if node.kind in ('text', 'code'):
                    visible.append(node.text)
                elif node.kind != 'soft':
                    visible.append(_visible_children(node))
                if node.kind in ('code', 'em', 'strong'):
                    tag = {'code': 'literal', 'em': 'emphasis', 'strong': 'strong'}[node.kind]
                    kinds.append((tag, _nospace(visible[-1])))
            result.append(('p', _nospace(''.join(visible)), tuple(kinds)))
        elif isinstance(block, CodeBlock):
            result.append(('code', tuple(line.rstrip() for line in block.lines)))
        else:
            start = block.start if block.ordered else None
            items = tuple(markdown_signature(item) for item in block.items)
            result.append(('list', block.ordered, start, items))
    return tuple(result)


def markdown_urls(blocks):
    """Return the URLs of the links of the blocks, in order."""
    urls = []
    for block in blocks:
        if isinstance(block, Paragraph):
            urls.extend(node.href for node in block.inlines if node.kind == 'link')
        elif isinstance(block, ListBlock):
            for item in block.items:
                urls.extend(markdown_urls(item))
    return urls


def make_note(text, highlight, elevate=False, what='note'):
    """Parse, validate and convert the text of a note or of a prelude ("what").

    Raise MarkdownError.
    """
    blocks = parse_markdown(text, what)
    return Note(text, highlight, blocks, convert_blocks(blocks), code_block_lines(text),
                elevate)


# --------------------------------------------------------------------------
# Read and validate the note files
# --------------------------------------------------------------------------

def _make_yaml_loader():
    """Return a YAML loader that refuses a duplicate key in a mapping."""

    class UniqueKeyLoader(yaml.SafeLoader):
        pass

    def construct_mapping(loader, node, deep=False):
        loader.flatten_mapping(node)
        keys = []
        for key_node, _ in node.value:
            key = loader.construct_object(key_node, deep=deep)
            try:
                duplicate = key in keys
            except TypeError:
                # The base class reports a key that is not hashable.
                duplicate = False
            if duplicate:
                raise yaml.constructor.ConstructorError(
                    'while constructing a mapping', node.start_mark,
                    f'found duplicate key {show(key)}', key_node.start_mark)
            keys.append(key)
        return yaml.SafeLoader.construct_mapping(loader, node, deep=deep)

    UniqueKeyLoader.add_constructor(
        yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, construct_mapping)
    return UniqueKeyLoader


def normalize_line_ends(text):
    """Use "\\n" as the line end."""
    return text.replace('\r\n', '\n').replace('\r', '\n')


def normalize_text(text):
    """Make each line that has only spaces empty.

    Then remove the white space at the start and at the end of the text.
    """
    return SPACES_LINE_RE.sub('', text).strip()


# A control character: a tab, each other character below U+0020 except the
# line end, U+007F, U+0085 (next line), U+2028 and U+2029 (line and
# paragraph separators).
CONTROL_RE = re.compile('[\x00-\x09\x0b-\x1f\x7f\x85\u2028\u2029]')
SPACES_LINE_RE = re.compile(r'^ +$', re.M)


def _check_control(text, where):
    """Refuse a control character in the text. "text" has "\\n" as the line end."""
    match = CONTROL_RE.search(text)
    if match is None:
        return
    # Give the line in the text without the white space at its start.
    start = len(text) - len(text.lstrip())
    line = text[start:match.start()].count('\n') + 1 if match.start() >= start else 1
    char = match.group()
    advice = 'Use spaces.' if char == '\t' else 'Remove it.'
    raise NoteError(f'{where}, line {line}: the text has the control character'
                    f' U+{ord(char):04X}. {advice}')


def _check_encoding(text, where):
    """Refuse text that UTF-8 cannot encode, for example a lone surrogate."""
    try:
        text.encode('utf-8')
    except UnicodeEncodeError as e:
        raise NoteError(f'{where}: the text has a character that UTF-8 cannot encode'
                        f' at position {e.start}') from None


def show(value):
    """Return a short text for a YAML value in a message.

    repr() of an integer with many digits raises ValueError. A long value
    makes a message that is difficult to read.
    """
    try:
        text = repr(value)
    except Exception:  # pylint: disable=broad-except
        return f'(a value of the type {type(value).__name__})'
    return text if len(text) <= 60 else text[:57] + '...'


def _check_keys(mapping, permitted, where):
    for key in mapping:
        if key not in permitted:
            allowed = ', '.join(f"'{k}'" for k in permitted)
            raise NoteError(f'{where}: unknown key {show(key)}; the permitted keys are {allowed}')


def _check_bool(mapping, key, where, default=False):
    """Return the value of the optional boolean key of the mapping."""
    value = mapping.get(key, default)
    if not isinstance(value, bool):
        raise NoteError(f'{where}: {key} must be true or false, not {show(value)}')
    return value


def _parse_note_value(value, where):
    """Return a Note from a string, or from a mapping with "text", "highlight"
    and "elevate".
    """
    highlight = elevate = False
    if isinstance(value, dict):
        _check_keys(value, ('text', 'highlight', 'elevate'), where)
        if 'text' not in value:
            raise NoteError(f"{where}: the key 'text' is missing")
        highlight = _check_bool(value, 'highlight', where)
        elevate = _check_bool(value, 'elevate', where)
        value = value['text']
        if not isinstance(value, str):
            raise NoteError(f'{where}: text must be a string')
    elif not isinstance(value, str):
        raise NoteError(f"{where}: must be a string, or a mapping with the keys 'text',"
                        " 'highlight' and 'elevate'")
    return _parse_text(value, where, highlight, elevate)


def _parse_prelude(value):
    """Return a Note from the value of the key 'prelude'."""
    where = f'release-notes.{PRELUDE_KEY}'
    if not isinstance(value, str):
        raise NoteError(f"{where}: must be a string. A prelude has no keys such as"
                        " 'highlight'.")
    return _parse_text(value, where, False, False, 'prelude')


def _parse_text(value, where, highlight, elevate, what='note'):
    """Return a Note from the text of a note or of a prelude ("what")."""
    _check_encoding(value, where)
    value = normalize_line_ends(value)
    _check_control(value, where)
    text = normalize_text(value)
    if not text:
        raise NoteError(f'{where}: must not be empty')
    try:
        return make_note(text, highlight, elevate, what)
    except MarkdownError as e:
        line = '' if e.line is None else f', line {e.line}'
        raise NoteError(f'{where}{line}: {e}') from None


def check_title(value, where):
    """Return the title of a section without the white space at its ends.

    Raise NoteError if the value is not a valid title.
    """
    if not isinstance(value, str) or not value.strip():
        raise NoteError(f'{where}: the title must be a string that is not empty')
    _check_encoding(value, where)
    title = value.strip()
    if '\n' in title or '\r' in title:
        raise NoteError(f'{where}: the title must be one line')
    _check_control(title, where)
    if title.casefold() == HIGHLIGHTS_TITLE.casefold():
        raise NoteError(f'{where}: the title {title!r} is reserved for the section of the'
                        ' notes with "highlight: true". Use the name of the component.')
    if title.casefold() == LINKS_TITLE.casefold():
        raise NoteError(f'{where}: the title {title!r} is reserved for the list of the URLs'
                        ' in the "text" format. Use the name of the component.')
    if title.casefold() == CHANGELOG_TITLE.casefold():
        raise NoteError(f'{where}: the title {title!r} is reserved for the list of the pull'
                        ' requests of a release. Use the name of the component.')
    return title


def check_priority(value, where):
    """Return the priority of a section. Raise NoteError if it is not an integer.

    A higher priority comes first. YAML reads true and false as bool, and
    bool is a subclass of int in Python. Thus refuse bool first.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise NoteError(f'{where}: priority must be an integer, not {show(value)}')
    return value


def check_section_key(key, where, advice):
    """Raise NoteError if the key is not a valid section key.

    "advice" is the text that follows the message for the reserved key.
    """
    if not isinstance(key, str):
        raise NoteError(f'{where}: the section key {show(key)} must be a string;'
                        f' YAML reads it as {type(key).__name__}. Use a key such as "mds".')
    if not SECTION_KEY_RE.fullmatch(key):
        raise NoteError(f'{where}: the section key {show(key)} is not valid;'
                        ' it must match ^[a-z0-9][a-z0-9_-]*$')
    if key == HIGHLIGHTS_KEY:
        raise NoteError(f"{where}: the section key '{HIGHLIGHTS_KEY}' is reserved. {advice}")


def _parse_section(key, value, entry, sections_path):
    """Return a Section from the value of a section key.

    "entry" is the tuple (title, priority) from the section list, or None
    for a merged note file. A section of a merged note file has its title
    in "name", and its priority in "priority" (default 0).
    """
    where = f'release-notes.section.{key}'
    if entry is None:
        if not isinstance(value, dict):
            raise NoteError(f"{where}: must be a mapping with the keys 'name' and 'notes'")
        _check_keys(value, ('name', 'priority', 'notes'), where)
        if 'name' not in value:
            raise NoteError(f"{where}: the key 'name' is missing. Each section of a merged"
                            ' note file must have its title.')
        title = check_title(value['name'], f'{where}.name')
        priority = check_priority(value.get('priority', 0), where)
    else:
        title, priority = entry
        if not isinstance(value, dict):
            raise NoteError(f"{where}: must be a mapping with the key 'notes'")
        if 'name' in value:
            raise NoteError(f"{where}: the key 'name' is not permitted in a note file. The"
                            f' section list {sections_path} gives the title of each section.'
                            " Remove the line with 'name'.")
        _check_keys(value, ('notes',), where)

    if 'notes' not in value:
        raise NoteError(f"{where}: the key 'notes' is missing")
    notes = value['notes']
    if isinstance(notes, (str, dict)):
        notes = [notes]
    elif not isinstance(notes, list) or not notes:
        raise NoteError(f'{where}.notes: must be one note or a list with one or more notes')
    result = [_parse_note_value(note, f'{where}.notes, note {i}')
              for i, note in enumerate(notes, 1)]
    return Section(title, result, priority)


def is_merged(data):
    """Return True if the YAML data is a merged note file: release-notes has the key 'version'."""
    content = data.get('release-notes') if isinstance(data, dict) else None
    return isinstance(content, dict) and 'version' in content


def is_prelude_file(path):
    """Return True if the base name of the path is the name of the prelude file."""
    return path is not None and Path(path).name == PRELUDE_FILE


def parse_note(path, data, section_list=None, sections_path=None, version=None):
    """Return a NoteFile from the YAML data of a note file or of a merged note file.

    "section_list" maps each section key of the section list to a tuple
    (title, priority). A note file needs it. A merged note file and the
    prelude file do not use it. "sections_path" is the path of the section
    list, for the messages. With "version", the version of a merged note
    file must be equal.

    Raise NoteError if the data does not agree with the format.
    """
    if not isinstance(data, dict) or list(data) != ['release-notes']:
        raise NoteError("the top level must be a mapping with exactly one key, 'release-notes'")
    content = data['release-notes']
    if not isinstance(content, dict):
        raise NoteError('release-notes: must be a mapping')
    merged = 'version' in content
    prelude = None
    if STANDARD_SENTENCE_KEY in content and (merged or not is_prelude_file(path)):
        raise NoteError(f"release-notes: the key '{STANDARD_SENTENCE_KEY}' is permitted only"
                        f' in the file {PRELUDE_FILE}. Remove the line with'
                        f" '{STANDARD_SENTENCE_KEY}'.")
    if merged:
        _check_keys(content, ('version', PRELUDE_KEY, 'section'), 'release-notes')
        file_version = content['version']
        if not isinstance(file_version, str) or not VERSION_RE.fullmatch(file_version):
            raise NoteError(f'release-notes.version: the version {show(file_version)} is not'
                            ' valid; use the format vX.Y.Z, for example v20.2.0')
        if version is not None and file_version != version:
            raise NoteError(f'release-notes.version: the version {file_version!r} is'
                            f' different from the expected version {version!r}')
        if PRELUDE_KEY in content:
            prelude = _parse_prelude(content[PRELUDE_KEY])
        if 'section' not in content:
            if prelude is not None:
                return NoteFile(path, {}, file_version, prelude)
            raise NoteError(f"release-notes: must have the key 'section' or the key"
                            f" '{PRELUDE_KEY}'")
    elif is_prelude_file(path):
        if 'section' in content:
            raise NoteError(f"release-notes: the file {PRELUDE_FILE} must have only the key"
                            f" '{PRELUDE_KEY}'. Put each note in the note file of its change.")
        _check_keys(content, (PRELUDE_KEY, STANDARD_SENTENCE_KEY), 'release-notes')
        if PRELUDE_KEY not in content:
            raise NoteError(f"release-notes: the key '{PRELUDE_KEY}' is missing")
        standard = _check_bool(content, STANDARD_SENTENCE_KEY, 'release-notes', True)
        return NoteFile(path, {}, None, _parse_prelude(content[PRELUDE_KEY]), standard)
    else:
        if PRELUDE_KEY in content:
            raise NoteError(f"release-notes: the key '{PRELUDE_KEY}' is permitted only in the"
                            f' file {PRELUDE_FILE} and in a merged note file. Move the text to'
                            f' {PRELUDE_FILE} in the directory of the note files.')
        _check_keys(content, ('section',), 'release-notes')
        file_version = None
        if section_list is None:
            raise NoteError('the script has no section list for a note file')
    if 'section' not in content:
        raise NoteError("release-notes: the key 'section' is missing")
    raw_sections = content['section']
    if not isinstance(raw_sections, dict) or not raw_sections:
        raise NoteError('release-notes.section: must be a mapping with one or more section keys')
    sections = {}
    for key, value in raw_sections.items():
        check_section_key(key, 'release-notes.section', 'Use the section key of the'
                          ' component, and give the note "highlight: true".')
        entry = None
        if not merged:
            entry = section_list.get(key)
            if entry is None:
                raise NoteError(f'release-notes.section: the section key {key!r} is not in the'
                                f' section list {sections_path}. Use a section key of the'
                                ' list, or add the section to the list.')
        sections[key] = _parse_section(key, value, entry, sections_path)
    return NoteFile(path, sections, file_version, prelude)


def parse_sections(data):
    """Return the section list from its YAML data.

    The result maps each section key to a tuple (title, priority). An item
    of the list is "key: Title", or a mapping with the key "title" and the
    optional key "priority" (default 0). Raise NoteError if the data does
    not agree with the format.
    """
    if not isinstance(data, dict) or list(data) != ['sections']:
        raise NoteError("the top level must be a mapping with exactly one key, 'sections'")
    raw = data['sections']
    if not isinstance(raw, dict) or not raw:
        raise NoteError('sections: must be a mapping with one or more items "key: Title"')
    result = {}
    keys = {}
    for key, value in raw.items():
        check_section_key(key, 'sections', 'Use a different key.')
        where = f'sections.{key}'
        priority = 0
        if isinstance(value, dict):
            _check_keys(value, ('title', 'priority'), where)
            if 'title' not in value:
                raise NoteError(f"{where}: the key 'title' is missing")
            title = check_title(value['title'], f'{where}.title')
            priority = check_priority(value.get('priority', 0), where)
        elif isinstance(value, str):
            title = check_title(value, where)
        else:
            raise NoteError(f"{where}: must be a title, or a mapping with the keys 'title'"
                            " and 'priority'")
        other = keys.get(title.casefold())
        if other is not None:
            raise NoteError(f'{where}: the title {title!r} is also the title of the'
                            f' section key {other!r}. Give each section a different title.')
        keys[title.casefold()] = key
        result[key] = (title, priority)
    return result


# --------------------------------------------------------------------------
# Read and validate the changelog files
# --------------------------------------------------------------------------

class ChangelogEntry:
    """One pull request of a changelog.

    "title" is plain text, not Markdown. "pr" is the number of the pull
    request. "issues" has the numbers of the tracker issues. "authors" has
    the names of the authors.
    """

    def __init__(self, title, pr, issues, authors):
        self.title = title
        self.pr = pr
        self.issues = issues
        self.authors = authors


class Changelog:
    """The validated content of one changelog file."""

    def __init__(self, path, version, entries):
        self.path = path
        self.version = version
        self.entries = entries


CHANGELOG_ENTRY_KEYS = ('title', 'pr', 'issues', 'authors')


def is_changelog(data):
    """Return True if the YAML data is a changelog file: the top level has the key 'changelog'."""
    return isinstance(data, dict) and CHANGELOG_KEY in data


def _check_number(value, where):
    """Return the number of a pull request or of an issue: an integer larger than 0.

    YAML reads true and false as bool, and bool is a subclass of int in
    Python. Thus refuse bool first.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise NoteError(f'{where}: must be an integer larger than 0')
    return value


def _check_line(value, where):
    """Return a string of one line without the white space at its ends."""
    message = f'{where}: must be a string that is not empty and that has one line'
    if not isinstance(value, str):
        raise NoteError(message)
    _check_encoding(value, where)
    # Check the value before strip(): it removes some control characters.
    _check_control(value, where)
    text = value.strip()
    if not text or '\n' in text:
        raise NoteError(message)
    return text


def _check_list(value, where, check, message):
    """Return the values of an optional list. Call check(item, where) for each item."""
    if not isinstance(value, list):
        raise NoteError(f'{where}: {message}')
    return [check(item, f'{where}[{i}]') for i, item in enumerate(value)]


def parse_changelog(path, data, version=None):
    """Return a Changelog from the YAML data of a changelog file.

    The base name of "path" must be vX.Y.Z.yaml, and the version of the
    file must be vX.Y.Z. With "version", the version must also be equal.
    The index of an entry in a message starts at 0.

    Raise NoteError if the data does not agree with the format.
    """
    if not isinstance(data, dict) or list(data) != [CHANGELOG_KEY]:
        raise NoteError(f"the top level must be a mapping with exactly one key, '{CHANGELOG_KEY}'")
    name = Path(path).name
    if not RELEASE_FILE_RE.fullmatch(name):
        raise NoteError('a changelog file must have the name vX.Y.Z.yaml')
    content = data[CHANGELOG_KEY]
    if not isinstance(content, dict):
        raise NoteError(f'{CHANGELOG_KEY}: must be a mapping')
    _check_keys(content, ('version', 'entries'), CHANGELOG_KEY)
    for key in ('version', 'entries'):
        if key not in content:
            raise NoteError(f"{CHANGELOG_KEY}: the key '{key}' is missing")
    file_version = content['version']
    if not isinstance(file_version, str) or not VERSION_RE.fullmatch(file_version):
        raise NoteError(f'{CHANGELOG_KEY}.version: the version {show(file_version)} is not'
                        ' valid; use the format vX.Y.Z, for example v20.2.0')
    expected = name[:-len('.yaml')]
    if file_version != expected:
        raise NoteError(f'{CHANGELOG_KEY}.version: the file name gives {expected}, but the'
                        f' file has {file_version}')
    if version is not None and file_version != version:
        raise NoteError(f'{CHANGELOG_KEY}.version: the version {file_version!r} is different'
                        f' from the expected version {version!r}')
    values = content['entries']
    if not isinstance(values, list) or not values:
        raise NoteError(f'{CHANGELOG_KEY}.entries: must be a list with one entry or more.'
                        ' Delete the file if the release has no changelog.')
    entries = []
    first = {}
    for i, value in enumerate(values):
        where = f'{CHANGELOG_KEY}.entries[{i}]'
        if not isinstance(value, dict):
            raise NoteError(f"{where}: must be a mapping with the keys 'title' and 'pr', and"
                            " the optional keys 'issues' and 'authors'")
        _check_keys(value, CHANGELOG_ENTRY_KEYS, where)
        for key in ('title', 'pr'):
            if key not in value:
                raise NoteError(f"{where}: the key '{key}' is missing")
        title = _check_line(value['title'], f'{where}.title')
        pr = _check_number(value['pr'], f'{where}.pr')
        if pr in first:
            raise NoteError(f'{where}.pr: the pull request {pr} is also in'
                            f' entries[{first[pr]}]')
        first[pr] = i
        issues = _check_list(value.get('issues', []), f'{where}.issues', _check_number,
                             'must be a list of integers larger than 0')
        authors = _check_list(value.get('authors', []), f'{where}.authors', _check_line,
                              'must be a list of names')
        entries.append(ChangelogEntry(title, pr, issues, authors))
    return Changelog(path, file_version, entries)


def load_yaml(text):
    return yaml.load(text, Loader=_make_yaml_loader())


# The YAML of a file is not valid.
INVALID = object()


def parse_yaml(path, text, errors):
    """Return the YAML data of the text of a file, or INVALID after an error."""
    try:
        return load_yaml(text)
    except yaml.YAMLError as e:
        message = str(e).replace('\n', '\n    ')
        errors.add(path, f'not valid YAML:\n    {message}')
    except RecursionError:
        errors.add(path, 'not valid YAML: the data is nested too deep')
    except Exception as e:  # pylint: disable=broad-except
        # A constructor of PyYAML fails for some values, for example the
        # date 2025-02-30 (ValueError) or the tag "!!bool maybe" (KeyError).
        errors.add(path, f'not valid YAML: cannot read a value: {type(e).__name__}: {e}')
    return INVALID


def read_text(path, errors, what='the file'):
    """Return the UTF-8 text of a file, or None after an error."""
    try:
        with open(path, 'rb') as f:
            return f.read().decode('utf-8')
    except (OSError, UnicodeDecodeError) as e:
        errors.add(path, f'cannot read {what}: {e}')
        return None


def read_sections(path, errors):
    """Read and validate the section list. Return the mapping of section keys
    to tuples (title, priority), or None after an error.
    """
    text = read_text(path, errors, 'the section list')
    if text is None:
        return None
    data = parse_yaml(path, text, errors)
    if data is INVALID:
        return None
    try:
        return parse_sections(data)
    except NoteError as e:
        errors.add(path, f'section list: {e}')
        return None


class SectionList:
    """The section list file. The script reads it when it needs it first."""

    def __init__(self, path):
        self.path = Path(path)
        self._entries = None
        self._read = False

    def entries(self, errors):
        """Return the mapping of section keys to tuples (title, priority), or
        None after an error.
        """
        if not self._read:
            self._read = True
            self._entries = read_sections(self.path, errors)
        return self._entries


CHANGELOG_IN_DIRECTORY = ('a directory of note files must not hold a changelog file. Keep the'
                          ' changelog files in ReleaseNotes/changelog/. To check a changelog'
                          ' file, give its path, or run "check" with no path.')


def parse_note_text(path, text, errors, sections=None, kind='any', version=None):
    """Validate the text of a note file. Return a NoteFile, or None after an error.

    "kind" is 'note' (a note file only, for a file in a directory),
    'merged' (a merged note file only) or 'any'. With 'any', the file can
    also be a changelog file: then the result is a Changelog. "sections" is
    the SectionList of a note file. With "version", the version of a merged
    note file must be equal.
    """
    data = parse_yaml(path, text, errors)
    if data is INVALID:
        return None
    if is_changelog(data):
        if kind == 'note':
            errors.add(path, CHANGELOG_IN_DIRECTORY)
            return None
        if kind == 'merged':
            errors.add(path, 'not a merged note file of a release: the file is a changelog'
                       f" file (the top level has the key '{CHANGELOG_KEY}')")
            return None
        return parse_changelog_data(path, data, errors, version)
    merged = is_merged(data)
    section_list = None
    try:
        if merged and kind == 'note':
            raise NoteError('a merged note file of a release (release-notes has the key'
                            " 'version') is not permitted in a directory of note files."
                            ' Give the merged note file as a path.')
        if not merged and kind == 'merged':
            raise NoteError("not a merged note file of a release: release-notes has no key"
                            " 'version'")
        if not merged and sections is not None:
            section_list = sections.entries(errors)
            if section_list is None:
                # The error of the section list is reported.
                return None
        sections_path = sections.path if sections is not None else None
        note = parse_note(path, data, section_list, sections_path, version)
    except NoteError as e:
        errors.add(path, str(e))
        return None
    if not check_rst(compile_document([note]), str(path), errors):
        return None
    return note


def read_note(path, errors, sections=None, kind='any', version=None):
    """Read and validate one note file. Return a NoteFile, or None after an error.

    See parse_note_text() for the arguments.
    """
    text = read_text(path, errors)
    if text is None:
        return None
    return parse_note_text(path, text, errors, sections, kind, version)


def parse_changelog_data(path, data, errors, version=None):
    """Validate the YAML data of a changelog file. Return a Changelog, or None
    after an error. See parse_changelog() for the arguments.
    """
    try:
        changelog = parse_changelog(path, data, version)
    except NoteError as e:
        errors.add(path, str(e))
        return None
    if not check_rst(compile_document([], changelog), str(path), errors):
        return None
    return changelog


def parse_changelog_text(path, text, errors, version=None):
    """Validate the text of a changelog file. Return a Changelog, or None after an error."""
    data = parse_yaml(path, text, errors)
    if data is INVALID:
        return None
    if not is_changelog(data):
        errors.add(path, f"not a changelog file: the top level has no key '{CHANGELOG_KEY}'")
        return None
    return parse_changelog_data(path, data, errors, version)


def read_changelog(path, errors, version=None):
    """Read and validate one changelog file. Return a Changelog, or None after an error.

    With "version", the version of the file must be equal.
    """
    text = read_text(path, errors)
    if text is None:
        return None
    return parse_changelog_text(path, text, errors, version)


# --------------------------------------------------------------------------
# Compile the document
# --------------------------------------------------------------------------

def section_order(notes):
    """Return a list of tuples (key, title, priority) in the order of the document.

    The title and the priority of a section key come from the first file
    that has the key. A higher priority comes first. Keys with the same
    priority are in their sort order.
    """
    first = {}
    for note in notes:
        for key, section in note.sections.items():
            first.setdefault(key, section)
    order = sorted(first.items(), key=lambda item: (-item[1].priority, item[0]))
    return [(key, section.title, section.priority) for key, section in order]


def section_entries(key, notes):
    """Return a list of Entry for the notes of the section key, in the order of
    the document: the notes with "elevate" first, then the other notes. Each
    group keeps the order of the files, then the order of the notes in each
    file. The entries have no prefix.
    """
    entries = []
    for note in notes:
        section = note.sections.get(key)
        if section is None:
            continue
        for i, item in enumerate(section.notes, 1):
            entries.append(Entry(note.path, f"section '{key}', note {i}", item, None))
    # sort() is stable, so each group keeps its order.
    entries.sort(key=lambda entry: not entry.note.elevate)
    return entries


def _text_inline(text):
    return Inline('text', 1, text)


def changelog_note(entry):
    """Return the Note of the bullet of a changelog entry.

    The bullet is "title (issue#N, pr#N, authors)". Each issue and the pull
    request is a link. The title and the authors are plain text. The
    function writes the reStructuredText and the Markdown with the escape
    functions, and does not parse Markdown. The blocks are what a reader
    sees. check_structure() compares them with the document of docutils.

    The links are anonymous hyperlink references, for example
    `pr#N <URL>`__. A named reference `pr#N <URL>`_ makes a target name.
    Two targets with the same name and different URLs, for example an
    issue with an http URL in an older changelog of the same page, cause a
    docutils warning.
    """
    links = [(f'issue#{number}', f'{ISSUE_URL}{number}') for number in entry.issues]
    links.append((f'pr#{entry.pr}', f'{PULL_URL}{entry.pr}'))
    rst = [f'`{text} <{url}>`__' for text, url in links]
    rst.extend(rst_escape(author) for author in entry.authors)
    markdown = [f'[{text}]({url})' for text, url in links]
    markdown.extend(md_escape(author) for author in entry.authors)
    inlines = [_text_inline(entry.title + ' (')]
    for i, (text, url) in enumerate(links):
        if i:
            inlines.append(_text_inline(', '))
        link = Inline('link', 1)
        link.children = [_text_inline(text)]
        link.href = url
        inlines.append(link)
    inlines.append(_text_inline(''.join(', ' + author for author in entry.authors) + ')'))
    return Note(f'{md_escape(entry.title)} ({", ".join(markdown)})', False,
                [Paragraph(inlines, 1)], [(f'{rst_title(entry.title)} ({", ".join(rst)})', 1)],
                set(), what='entry')


def compile_document(notes, changelog=None):
    """Compile the note files into one document.

    With a Changelog, the section "Changelog" comes after all other
    sections. Its bullets have one line each, and no empty line between
    them.
    """
    prelude = [Entry(note.path, PRELUDE_LOCATION, note.prelude, None)
               for note in notes if note.prelude is not None]
    highlights = []
    sections = []
    for key, title, _ in section_order(notes):
        entries = []
        for entry in section_entries(key, notes):
            if entry.note.highlight:
                entry.prefix = title
                highlights.append(entry)
            else:
                entries.append(entry)
        if entries:
            sections.append((key, title, entries))
    if highlights:
        sections.insert(0, (HIGHLIGHTS_KEY, HIGHLIGHTS_TITLE, highlights))
    if changelog is not None:
        sections.append((CHANGELOG_KEY, CHANGELOG_TITLE, [
            Entry(changelog.path, f'{CHANGELOG_KEY}.entries[{i}]', changelog_note(item), None)
            for i, item in enumerate(changelog.entries)]))

    lines = []
    origins = []

    def add(line, origin):
        lines.append(line)
        origins.append(origin)

    # The blocks of each prelude start at column 0, before the first section.
    for entry in prelude:
        if lines:
            add('', None)
        for line, src in entry.note.rst:
            add(line, None if src is None else (entry, src))
    for key, title, entries in sections:
        if lines:
            add('', None)
        heading = rst_title(title)
        add(heading, None)
        # A wide character, for example a CJK character, uses two columns.
        add('-' * docutils.utils.column_width(heading), None)
        for i, entry in enumerate(entries):
            # The bullets of the changelog have no empty line between them.
            # The title "Changelog" is reserved: a note cannot have it.
            if i == 0 or title != CHANGELOG_TITLE:
                add('', None)
            first = True
            for line, src in entry.note.rst:
                origin = None if src is None else (entry, src)
                if first:
                    if entry.prefix is not None:
                        line = f'**{rst_escape(entry.prefix)}:** {line}'
                    add('* ' + line, origin)
                    first = False
                else:
                    add('  ' + line if line else '', origin)
    text = '\n'.join(lines) + '\n' if lines else ''
    return Document(text, origins, sections, prelude)


# --------------------------------------------------------------------------
# Use docutils
# --------------------------------------------------------------------------

def _make_reader(observer):
    """Return a docutils reader that sends each system message to the observer."""

    class Reader(docutils.readers.standalone.Reader):
        def new_document(self):
            document = super().new_document()
            document.reporter.attach_observer(observer)
            return document

    return Reader()


def _docutils_settings():
    settings = dict(DOCUTILS_SETTINGS)
    settings['warning_stream'] = io.StringIO()
    return settings


def _message_text(message):
    for child in message.children:
        if isinstance(child, nodes.paragraph):
            return ' '.join(child.astext().split())
    return ' '.join(message.astext().split())


def parse_rst(document, source):
    """Parse the compiled document with docutils.

    Return a tuple (doctree, messages). The list "messages" has each system
    message of level ERROR_LEVEL or higher.
    """
    messages = []

    def observer(message):
        if message['level'] >= ERROR_LEVEL:
            messages.append(message)

    doctree = docutils.core.publish_doctree(
        document.text, source_path=source, reader=_make_reader(observer),
        settings_overrides=_docutils_settings())
    return doctree, messages


def _find(node, condition):
    """Return each node in the tree that agrees with the condition.

    docutils 0.18 renamed traverse() to findall().
    """
    finder = getattr(node, 'findall', None)
    return list(finder(condition) if finder is not None else node.traverse(condition))


def _cannot_convert(what):
    return f'the script cannot convert the {what} to reStructuredText'


CANNOT_CONVERT = _cannot_convert('note')


def _report_line(document, source, line, text, errors):
    """Report an error at a line of the compiled document.

    Give the note file and the location of the note when the line comes from
    a note. Give "source" when it does not.
    """
    origin = None
    if isinstance(line, int) and 1 <= line <= len(document.origins):
        origin = document.origins[line - 1]
    if origin is not None:
        entry, note_line = origin
        errors.add(entry.path, f'{entry.location}, line {note_line}:'
                   f' {_cannot_convert(entry.note.what)}: {text}')
    elif isinstance(line, int):
        errors.add(source, f'line {line} of the compiled document: {text}')
    else:
        errors.add(source, text)


# Elements that a reader does not see in the output.
INVISIBLE = ('comment', 'substitution_definition', 'system_message', 'target')
INLINE_MARKUP = ('literal', 'emphasis', 'strong')


def _visible_text(node):
    if isinstance(node, nodes.Text):
        return node.astext()
    if node.tagname in INVISIBLE:
        return ''
    return ''.join(_visible_text(child) for child in node.children)


def _shown(elements):
    """Return the elements without the system messages."""
    return [node for node in elements if node.tagname != 'system_message']


def doctree_signature(elements):
    """Return what a reader sees in the docutils body elements.

    The result has the format of markdown_signature().
    """
    result = []
    for node in _shown(elements):
        tag = node.tagname
        if tag == 'paragraph':
            kinds = tuple((child.tagname, _nospace(_visible_text(child)))
                          for child in _find(node, lambda n: n.tagname in INLINE_MARKUP))
            result.append(('p', _nospace(_visible_text(node)), kinds))
        elif tag == 'literal_block':
            result.append(('code', tuple(line.rstrip() for line in node.astext().split('\n'))))
        elif tag in ('bullet_list', 'enumerated_list'):
            ordered = tag == 'enumerated_list'
            start = node.get('start', 1) if ordered else None
            items = tuple(doctree_signature(item.children) for item in node.children)
            result.append(('list', ordered, start, items))
        else:
            result.append(('other', tag))
    return tuple(result)


def _is_subsequence(needed, found):
    found = iter(found)
    return all(any(url == other for other in found) for url in needed)


def _section_path(entries, source):
    """Return the note file of a section, or "source" if the section has notes of more files."""
    paths = {entry.path for entry in entries}
    return paths.pop() if len(paths) == 1 else source


def _check_prelude(elements, prelude, source, errors):
    """Compare the elements before the first section with the blocks of the preludes.

    Return True if they agree.
    """
    path = _section_path(prelude, source)
    blocks = [block for entry in prelude for block in entry.note.blocks]
    if doctree_signature(elements) != markdown_signature(blocks):
        errors.add(path, f'{PRELUDE_LOCATION}: {CANNOT_CONVERT}: docutils reads a different'
                   ' text or structure. Simplify the markup of the prelude.')
        return False
    urls = [ref['refuri'] for element in elements for ref in _find(element, nodes.reference)
            if 'refuri' in ref]
    if not _is_subsequence(markdown_urls(blocks), urls):
        errors.add(path, f'{PRELUDE_LOCATION}: {CANNOT_CONVERT}: docutils reads different link'
                   ' URLs. Simplify the links of the prelude.')
        return False
    return True


def check_structure(doctree, document, source, errors):
    """Compare the document tree with the prelude, the sections and the notes of
    the document.

    docutils can read a document without a message and still give a different
    structure. For example, it reads a title with a short underline as a
    paragraph. The blocks of the prelude come before the first section, and
    no other element is between or after the sections. Return True if the
    structure is correct.
    """
    expected = document.sections
    children = _shown(doctree.children)
    lead = 0
    while lead < len(children) and not isinstance(children[lead], nodes.section):
        lead += 1
    leading, rest = children[:lead], children[lead:]
    sections = [child for child in rest if isinstance(child, nodes.section)]
    keys = ', '.join(key for key, _, _ in expected)
    if (len(sections) != len(expected) or len(rest) != len(sections)
            or (leading and not document.prelude)
            or len(_find(doctree, nodes.section)) != len(sections)):
        titles = ', '.join(repr(node[0].astext()) for node in _find(doctree, nodes.section))
        errors.add(source, f'docutils found the sections [{titles}], but the document must have'
                   f' these sections: {keys}. {CANNOT_CONVERT}.')
        return False
    ok = True
    if document.prelude and not _check_prelude(leading, document.prelude, source, errors):
        ok = False
    for node, (key, title, entries) in zip(sections, expected):
        path = _section_path(entries, source)
        body = _shown(node.children)
        first = body.pop(0) if body else None
        found = first.astext() if isinstance(first, nodes.title) else None
        if found != title:
            errors.add(path, f"section '{key}': docutils reads the title {found!r}, but the"
                       f' expected title is {title!r}. {CANNOT_CONVERT}.')
            ok = False
            continue
        bullet_list = body[0] if len(body) == 1 and isinstance(body[0], nodes.bullet_list) \
            else None
        if bullet_list is None or len(bullet_list.children) != len(entries):
            items = 'no bullet list' if bullet_list is None else \
                f'a bullet list with {len(bullet_list.children)} items'
            errors.add(path, f"section '{key}': docutils found {items} after the title, but the"
                       f' section must have only a bullet list with {len(entries)} items,'
                       f' one item for each note. {CANNOT_CONVERT}.')
            ok = False
            continue
        for item, entry in zip(bullet_list.children, entries):
            note = entry.note
            where = f'{entry.location}: {_cannot_convert(note.what)}'
            if doctree_signature(item.children) != markdown_signature(note.blocks, entry.prefix):
                errors.add(entry.path, f'{where}: docutils reads a different text or'
                           f' structure. Simplify the markup of the {note.what}.')
                ok = False
                continue
            urls = [ref['refuri'] for ref in _find(item, nodes.reference) if 'refuri' in ref]
            if not _is_subsequence(markdown_urls(note.blocks), urls):
                errors.add(entry.path, f'{where}: docutils reads different link URLs.'
                           f' Simplify the links of the {note.what}.')
                ok = False
    return ok


def check_rst(document, source, errors):
    """Check the document with docutils.

    Report each docutils system message and each difference from the
    expected structure. The message gives the note file and the location of
    the note when it can. "source" names the document when the problem does
    not come from one note file. Return True if there is no problem.
    """
    if not document.text:
        return True
    try:
        doctree, messages = parse_rst(document, source)
    except Exception as e:  # pylint: disable=broad-except
        errors.add(source, f'docutils failed to parse the document: {e!r}')
        return False
    for message in messages:
        text = f"reStructuredText {message['type']}/{message['level']}: {_message_text(message)}"
        _report_line(document, source, message.get('line'), text, errors)
    if messages:
        return False
    return check_structure(doctree, document, source, errors)


def validate(paths, errors, sections, changelogs=None):
    """Validate the note files, the directories and the set of note files.

    "sections" is the SectionList for the note files. A directory must not
    have a merged note file or a changelog file. A merged note file with the
    name vX.Y.Z.yaml must have the version vX.Y.Z. Return the valid note
    files in the sort order of their file names.

    A path can also be a changelog file. The function adds each valid
    changelog file to the list "changelogs". Without the list, a changelog
    file is an error.
    """
    notes = []
    for path, in_directory in find_note_files(paths, errors):
        # The name vX.Y.Z.yaml of a merged note file gives its version. The
        # name of a note file has no rule.
        version = None
        if not in_directory and RELEASE_FILE_RE.fullmatch(Path(path).name):
            version = Path(path).name[:-len('.yaml')]
        note = read_note(path, errors, sections, 'note' if in_directory else 'any', version)
        if isinstance(note, Changelog):
            if changelogs is None:
                errors.add(path, 'a changelog file is not a note file. Give it to "generate"'
                           ' with the option --changelog.')
            else:
                changelogs.append(note)
        elif note is not None:
            notes.append(note)
    # read_note() already checked each file alone.
    if len(notes) > 1:
        source = ', '.join(str(p) for p in paths)
        check_rst(compile_document(notes), source, errors)
    return notes


# --------------------------------------------------------------------------
# Output formats
# --------------------------------------------------------------------------

class TextWriter:
    """Convert a docutils document tree to plain text for an email.

    The writer is a small node visitor. A method "block_<tagname>" converts a
    body element to a list of lines. A method "inline_<tagname>" converts an
    inline element to a string. The structure check permits only sections,
    paragraphs, lists and literal blocks in the tree.

    The writer writes a link as its text and a number in brackets, for
    example "text [1]". The section "Links" after the notes gives the URL of
    each number. The numbers start at 1 in the order of the first use of
    each URL. In the section "Changelog", a link is only its text. That
    section comes after "Links". Use a new writer for each document.
    """

    LITERAL_INDENT = '    '
    SKIPPED = INVISIBLE

    def __init__(self):
        # The number of each URL, in the order of the first use.
        self.links = {}
        # False in the section "Changelog": a link is then only its text.
        self.numbers = True

    def write(self, doctree):
        children = list(doctree.children)
        last = children[-1] if children else None
        changelog = []
        if (isinstance(last, nodes.section) and last.children
                and isinstance(last[0], nodes.title) and last[0].astext() == CHANGELOG_TITLE):
            changelog = [children.pop()]
        lines = self.blocks(children)
        if self.links:
            lines.extend(['', LINKS_TITLE, '-' * len(LINKS_TITLE), ''])
            lines.extend(f'[{number}] {uri}' for uri, number in self.links.items())
        self.numbers = False
        rest = self.blocks(changelog)
        if lines and rest:
            lines.append('')
        lines.extend(rest)
        return '\n'.join(line.rstrip() for line in lines) + '\n' if lines else ''

    # Body elements

    def blocks(self, children):
        """Convert body elements to lines, with one empty line between two elements."""
        result = []
        for child in children:
            lines = self.block(child)
            if not lines:
                continue
            if result:
                result.append('')
            result.extend(lines)
        return result

    def block(self, node):
        if node.tagname in self.SKIPPED:
            return []
        method = getattr(self, 'block_' + node.tagname, None)
        if method is None:
            return self.block_unknown(node)
        return method(node)

    def block_unknown(self, node):
        """Convert an element that the writer does not know.

        Convert an element with inline content as a paragraph. Convert each
        child of a different element.
        """
        if isinstance(node, nodes.TextElement):
            return self.paragraph_lines(self.inline_children(node))
        return self.blocks(node.children)

    @staticmethod
    def paragraph_lines(text):
        text = text.strip()
        return [line.rstrip() for line in text.split('\n')] if text else []

    @staticmethod
    def hang(lines, prefix):
        """Put the prefix on the first line, and indent the other lines to its length."""
        if not lines:
            return [prefix.rstrip()]
        indent = ' ' * len(prefix)
        return [prefix + lines[0]] + [indent + line if line else '' for line in lines[1:]]

    def block_paragraph(self, node):
        return self.paragraph_lines(self.inline_children(node))

    def block_section(self, node):
        lines = []
        body = []
        for child in node.children:
            if isinstance(child, nodes.title) and not lines:
                title = ' '.join(self.inline_children(child).split())
                lines = [title, '-' * docutils.utils.column_width(title)]
            else:
                body.append(child)
        body_lines = self.blocks(body)
        if lines and body_lines:
            lines.append('')
        return lines + body_lines

    def list_items(self, node, prefixes):
        items = [self.hang(self.blocks(item.children), prefix)
                 for item, prefix in zip(node.children, prefixes)]
        compact = all(len(item) == 1 for item in items)
        result = []
        for item in items:
            if result and not compact:
                result.append('')
            result.extend(item)
        return result

    def block_bullet_list(self, node):
        return self.list_items(node, ['* '] * len(node.children))

    def block_enumerated_list(self, node):
        # The script writes only arabic numbers.
        start = node.get('start', 1)
        labels = [str(number) for number in range(start, start + len(node.children))]
        width = max(len(label) for label in labels) if labels else 0
        prefixes = [f'{label}.'.ljust(width + 1) + ' ' for label in labels]
        return self.list_items(node, prefixes)

    def block_literal_block(self, node):
        return [self.LITERAL_INDENT + line if line else ''
                for line in node.astext().split('\n')]

    # Inline elements

    def inline(self, node):
        if isinstance(node, nodes.Text):
            return node.astext()
        if node.tagname in self.SKIPPED:
            return ''
        method = getattr(self, 'inline_' + node.tagname, None)
        if method is None:
            return self.inline_children(node)
        return method(node)

    def inline_children(self, node):
        return ''.join(self.inline(child) for child in node.children)

    def inline_literal(self, node):
        """Keep the single backquotes of a code span, as Markdown writes it."""
        return '`' + self.inline_children(node) + '`'

    def inline_reference(self, node):
        """Write the text and the number of the URL, for example "text [1]".

        Write only the text when the text is the URL, or the address of a
        "mailto:" URL. The reader then sees the URL in the text.
        """
        text = self.inline_children(node)
        uri = node.get('refuri')
        if not uri or not self.numbers:
            return text
        if text in (uri, uri[len('mailto:'):] if uri.startswith('mailto:') else uri):
            return text
        number = self.links.setdefault(uri, len(self.links) + 1)
        return f'{text} [{number}]'


# The characters of a plain text that CommonMark (and the GitHub dialect)
# can read as markup in a line: a backslash escape, a code span, emphasis,
# a link or an image, HTML or an autolink, and strikethrough.
MD_INLINE_SPECIAL_RE = re.compile(r'([\\`*\[\]<~])')
# "_" makes emphasis only at the edge of a word. Between two letters or
# digits, it is a part of the word, for example in include_legacy.
MD_UNDERSCORE_RE = re.compile(r'(?<![^\W_])_|_(?![^\W_])')
# "&" starts an entity reference, for example "&amp;" or "&#42;".
MD_ENTITY_RE = re.compile(r'&(?=#?[0-9A-Za-z]+;)')
# The start of a line that starts a block: a heading, a block quote, a
# list item, a thematic break or a table row.
MD_BLOCK_START_RE = re.compile(r'^([#>+=|-])')
# The start of a line that starts an ordered list item, for example "1." or "2)".
MD_ORDERED_START_RE = re.compile(r'^([0-9]+)([.)])')
# The closing sequence of an ATX heading: "#" characters at the end.
MD_HEADING_END_RE = re.compile(r'(^|[ \t])(#+)$')


def md_escape(text):
    """Escape a plain text of one line for Markdown.

    Escape only the characters that a Markdown reader can read as markup,
    so that the Markdown stays easy to read: "build: fix ceph-volume" and
    "include_legacy" get no backslash. The text can be the start of a line
    (a title, a bullet) or the content of a heading.
    """
    text = MD_INLINE_SPECIAL_RE.sub(r'\\\1', text)
    text = MD_UNDERSCORE_RE.sub(r'\\_', text)
    text = MD_ENTITY_RE.sub(r'\\&', text)
    text = MD_BLOCK_START_RE.sub(r'\\\1', text)
    text = MD_ORDERED_START_RE.sub(r'\1\\\2', text)
    return MD_HEADING_END_RE.sub(lambda m: m.group(1) + '\\#' * len(m.group(2)), text)


def _markdown_lines(note):
    """Return the lines of the text of a note. Remove the white space at the
    end of each line that is not in a code block.
    """
    return [line if i in note.code_lines else line.rstrip()
            for i, line in enumerate(note.text.split('\n'))]


def format_markdown(document):
    """Return the compiled Markdown document.

    The text of each note and of each prelude is the text of the author.
    The script removes only the white space at the end of the lines that
    are not in a code block. The prelude comes first, without a heading.
    The text of a changelog entry comes from changelog_note().
    """
    lines = []
    for entry in document.prelude:
        if lines:
            lines.append('')
        lines.extend(_markdown_lines(entry.note))
    for _, title, entries in document.sections:
        if lines:
            lines.append('')
        lines.append('## ' + md_escape(title))
        for i, entry in enumerate(entries):
            text = _markdown_lines(entry.note)
            first = text[0]
            if entry.prefix is not None:
                first = f'**{md_escape(entry.prefix)}:** {first}'
            # The bullets of the changelog have no empty line between them.
            if i == 0 or title != CHANGELOG_TITLE:
                lines.append('')
            lines.append('* ' + first)
            lines.extend('  ' + line if line else '' for line in text[1:])
    return '\n'.join(lines) + '\n' if lines else ''


def format_document(document, fmt):
    """Return the document in the format "rst", "md", "html" or "text"."""
    if fmt == 'md':
        return format_markdown(document)
    overrides = _docutils_settings()
    if fmt == 'text':
        if not document.text:
            return ''
        doctree = docutils.core.publish_doctree(document.text, settings_overrides=overrides)
        return TextWriter().write(doctree)
    text = document.text
    if fmt == 'rst' or not text:
        return text
    # Give a writer object. Each docutils version accepts it.
    writer = docutils.writers.get_writer_class('html5')()
    parts = docutils.core.publish_parts(text, writer=writer, settings_overrides=overrides)
    fragment = parts['fragment'].strip()
    return fragment + '\n' if fragment else ''


# --------------------------------------------------------------------------
# The merged note file
# --------------------------------------------------------------------------

def _merged_sections(notes):
    """Return the sections of the merged note file as a list of (key, title,
    priority, notes), in the order of the document. The notes of a section
    are in the order of the files, then in the order of the notes in each
    file. The merged note file keeps "elevate" on each note, not its order.
    """
    result = []
    for key, title, priority in section_order(notes):
        items = []
        for note in notes:
            section = note.sections.get(key)
            if section is not None:
                items.extend(section.notes)
        result.append((key, title, priority, items))
    return result


def _merged_prelude(notes, sentence=None):
    """Return the text of the preludes of the note files, or None.

    A release has one prelude file. "check" can read more than one merged
    note file, so join the texts with an empty line. The standard sentence
    ("sentence"), if not None, is the first paragraph.
    """
    texts = [note.prelude.text for note in notes if note.prelude is not None]
    if sentence is not None:
        texts.insert(0, sentence)
    return '\n\n'.join(texts) if texts else None


def _merged_note(item):
    """Return the YAML data of one note of a merged note file.

    A note without "highlight" and "elevate" is a string. Write each of
    the keys only when it is true.
    """
    text = item.text + '\n'
    if not item.highlight and not item.elevate:
        return text
    data = {}
    if item.highlight:
        data['highlight'] = True
    if item.elevate:
        data['elevate'] = True
    data['text'] = text
    return data


def merged_note_file(notes, version, sentence=None):
    """Return the text of the merged note file of a release.

    "sentence" is the standard sentence of the prelude, or None. Raise
    NoteError if the text does not give the same notes again.
    """

    class Dumper(yaml.SafeDumper):
        pass

    def represent_str(dumper, value):
        # Use a block scalar for each text of a note. The emitter uses a
        # different style if YAML does not permit a block scalar.
        style = '|' if '\n' in value else None
        return dumper.represent_scalar('tag:yaml.org,2002:str', value, style=style)

    Dumper.add_representer(str, represent_str)

    expected = _merged_sections(notes)
    prelude = _merged_prelude(notes, sentence)
    sections = {}
    for key, title, priority, items in expected:
        section = {'name': title}
        # A missing priority is 0. Thus old merged note files stay valid.
        if priority:
            section['priority'] = priority
        section['notes'] = [_merged_note(item) for item in items]
        sections[key] = section
    content = {'version': version}
    if prelude is not None:
        content[PRELUDE_KEY] = prelude + '\n'
    if sections:
        content['section'] = sections
    data = {'release-notes': content}
    text = (f'# generate-release-doc.py release {version} made this file.\n'
            f'# It has the release notes of {version} in their source format.\n'
            + yaml.dump(data, Dumper=Dumper, sort_keys=False, allow_unicode=True,
                        default_flow_style=False, width=2 ** 31 - 1))

    # Read the text again. It must give the same version, prelude, titles,
    # priorities and notes.
    again = parse_note(None, load_yaml(text), version=version)

    def summary(prelude, sections):
        return (prelude, [(key, title, priority,
                           [(item.text, item.highlight, item.elevate) for item in items])
                          for key, title, priority, items in sections])

    if (summary(_merged_prelude([again]), _merged_sections([again]))
            != summary(prelude, expected)):
        raise NoteError('the merged note file does not give the same notes again')
    return text


# --------------------------------------------------------------------------
# Release files and the news document
# --------------------------------------------------------------------------

def _directory_error(directory):
    """Return None if the path is a directory, or a link to one. Return an error text if not."""
    try:
        status = os.stat(directory)
    except FileNotFoundError:
        return 'no such directory'
    except OSError as e:
        return f'cannot read the directory: {os_error_text(e)}'
    return None if stat.S_ISDIR(status.st_mode) else 'not a directory'


def _validate_dir(directory, errors, sections):
    problem = _directory_error(directory)
    if problem is not None:
        errors.add(directory, problem)
        return []
    return validate([directory], errors, sections)


def compile_release(path, errors, version=None, changelog=None):
    """Validate one merged note file and return its rst document.

    With "version", the version of the file must be equal. "changelog" is
    a Changelog from read_changelog(), or None. Its section "Changelog"
    comes after the notes. Report each problem with errors.add(), and
    return None after an error.
    """
    note = read_note(Path(path), errors, None, 'merged', version)
    if note is None:
        return None
    return compile_document([note], changelog).text


RELEASE_DIR_ENTRY = ('unexpected entry: a release directory has only regular files with the'
                     ' name vX.Y.Z.yaml, the merged note files of the releases')
CHANGELOG_DIR_ENTRY = ('unexpected entry: a changelog directory has only regular files with'
                       ' the name vX.Y.Z.yaml, the changelog files of the releases')


def release_files(release_dir, errors, unexpected=RELEASE_DIR_ENTRY):
    """Return a list of tuples (version, path) for the merged note files of a
    release directory, the newest release first. Report each entry that is
    not a regular file with the name vX.Y.Z.yaml with the message
    "unexpected". A changelog directory has the same rules.
    """
    release_dir = Path(release_dir)
    problem = _directory_error(release_dir)
    if problem is not None:
        errors.add(release_dir, problem)
        return []
    try:
        entries = sorted(release_dir.iterdir())
    except OSError as e:
        errors.add(release_dir, f'cannot read the directory: {os_error_text(e)}')
        return []
    found = []
    for entry in entries:
        if entry.name in IGNORED_NAMES:
            continue
        try:
            status = path_status(entry)
        except OSError as e:
            errors.add(entry, f'cannot read the entry: {os_error_text(e)}')
            continue
        if status is None:
            continue
        match = RELEASE_FILE_RE.fullmatch(entry.name)
        if match is None or not stat.S_ISREG(status.st_mode):
            errors.add(entry, unexpected)
            continue
        number = tuple(int(part) for part in match.groups())
        found.append((number, entry.name[:-len('.yaml')], entry))
    found.sort(key=lambda item: item[0], reverse=True)
    return [(version, path) for _, version, path in found]


def _call_with_own_errors(errors, function, *args):
    """Call function(found, *args) with a new quiet Errors object "found".

    "errors" can have the messages of an earlier call, and Errors.add()
    does not add a message two times. Thus collect the messages of this
    call in a separate object, and count them there. Then copy the messages
    to "errors". Return None after an error, and the result if not.
    """
    found = Errors(quiet=True)
    result = function(found, *args)
    for line in found.messages:
        errors.add_line(line)
    return None if found.count else result


NEXT_EMPTY = 'No release notes exist yet for the next release.\n'


def compile_next(errors, next_dir=DEFAULT_NEXT_DIR, sections_path=DEFAULT_SECTIONS_FILE):
    """Validate the note files of the next release and return their rst document.

    The document is the compiled document of "next_dir", as the command
    "generate" makes it: the prelude first, then "Highlights", then the
    component sections. If "next_dir" has no file, the document is
    NEXT_EMPTY.

    Report each problem with errors.add(), and return None after an error.
    """
    return _call_with_own_errors(errors, _compile_next, next_dir, sections_path)


def _compile_next(errors, next_dir, sections_path):
    notes = _validate_dir(Path(next_dir), errors, SectionList(sections_path))
    if errors.count:
        return None
    if not notes:
        return NEXT_EMPTY
    return compile_document(notes).text


NEWS_EMPTY = 'No release notes exist yet.\n'


def compile_news(errors, next_dir=DEFAULT_NEXT_DIR, release_dir=DEFAULT_RELEASE_DIR,
                 sections_path=DEFAULT_SECTIONS_FILE):
    """Return the rst document of all release notes.

    The document has the part "Unreleased Changes" with the notes of
    "next_dir", if it has notes, and one part "Changes in vX.Y.Z" for each
    merged note file of "release_dir", the newest release first. A part
    title has a line of "=" below it. The prelude of a part comes directly
    below its title. The section titles in a part have a line of "-". With
    next_dir=None, the function does not read note files.

    Report each problem with errors.add(), and return None after an error.
    """
    return _call_with_own_errors(errors, _compile_news, next_dir, release_dir, sections_path)


def _compile_news(errors, next_dir, release_dir, sections_path):
    parts = []
    if next_dir is not None:
        notes = _validate_dir(Path(next_dir), errors, SectionList(sections_path))
        if notes:
            parts.append(('Unreleased Changes', compile_document(notes)))
    for version, path in release_files(release_dir, errors):
        note = read_note(path, errors, None, 'merged', version)
        if note is not None:
            parts.append((f'Changes in {version}', compile_document([note])))
    if errors.count:
        return None
    if not parts:
        return NEWS_EMPTY
    chunks = [f'{title}\n{"=" * len(title)}\n\n{document.text}' for title, document in parts]
    text = '\n'.join(chunks)
    source = str(release_dir)
    if not _check_news(text, parts, source, errors):
        return None
    return text


def _check_news(text, parts, source, errors):
    """Check that docutils reads each part of the news document with its sections."""
    try:
        doctree, messages = parse_rst(Document(text, [], []), source)
    except Exception as e:  # pylint: disable=broad-except
        errors.add(source, f'docutils failed to parse the news document: {e!r}')
        return False
    for message in messages:
        errors.add(source, f"line {message.get('line')} of the news document: reStructuredText"
                   f" {message['type']}/{message['level']}: {_message_text(message)}")
    if messages:
        return False
    found = [(node[0].astext(), [child[0].astext() for child in node.children
                                 if isinstance(child, nodes.section)])
             for node in _shown(doctree.children) if isinstance(node, nodes.section)]
    expected = [(title, [section_title for _, section_title, _ in document.sections])
                for title, document in parts]
    if found != expected:
        errors.add(source, f'docutils reads the parts and sections {found!r} in the news'
                   f' document, but the expected parts and sections are {expected!r}')
        return False
    return True


# --------------------------------------------------------------------------
# Commands
# --------------------------------------------------------------------------

def _plural(count, word):
    return f'{count} {word}' if count == 1 else f'{count} {word}s'


def _report_errors(errors):
    print(f'Found {_plural(errors.count, "error")}.', file=sys.stderr)
    return 1


def _silence_stdout():
    """Connect the standard output to os.devnull after the reader closed the pipe.

    Then Python does not report the closed pipe when it exits.
    """
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
        os.close(devnull)
    except (OSError, ValueError, AttributeError):
        pass


def write_stdout(data):
    """Write bytes to the standard output, also when the locale is not UTF-8.

    Return False if the reader closed the pipe.
    """
    try:
        buffer = getattr(sys.stdout, 'buffer', None)
        if buffer is not None:
            sys.stdout.flush()
            buffer.write(data)
            buffer.flush()
        else:
            sys.stdout.write(data.decode('utf-8'))
            sys.stdout.flush()
    except BrokenPipeError:
        _silence_stdout()
        return False
    return True


def _check_version_dir(directory, errors, unexpected, read):
    """Validate each file vX.Y.Z.yaml of a release directory or a changelog
    directory with read(path, errors, version). Return the count of the valid
    files. A directory that does not exist has no files: an older branch
    does not have it.
    """
    if not os.path.lexists(directory):
        return 0
    count = 0
    for version, path in release_files(directory, errors, unexpected):
        if read(path, errors, version) is not None:
            count += 1
    return count


def _read_release_file(path, errors, version):
    return read_note(path, errors, None, 'merged', version)


def check_command(args):
    if args.paths and any(value is not None for value in (args.source_dir, args.release_dir,
                                                         args.changelog_dir)):
        args.usage_error('give PATH or the directory options, not both')
    errors = Errors()
    sections = SectionList(args.sections)
    # Validate the section list also when there is no note file.
    sections.entries(errors)
    if args.paths:
        changelogs = []
        notes = validate(args.paths, errors, sections, changelogs)
        if errors.count:
            return _report_errors(errors)
        result = f'OK: {_plural(len(notes), "note file")} valid'
        if changelogs:
            result += f', {_plural(len(changelogs), "changelog file")} valid'
        print(result + '.')
        return 0
    source_dir = args.source_dir if args.source_dir is not None else DEFAULT_NEXT_DIR
    release_dir = args.release_dir if args.release_dir is not None else DEFAULT_RELEASE_DIR
    changelog_dir = (args.changelog_dir if args.changelog_dir is not None
                     else DEFAULT_CHANGELOG_DIR)
    notes = _validate_dir(Path(source_dir), errors, sections)
    releases = _check_version_dir(Path(release_dir), errors, RELEASE_DIR_ENTRY,
                                  _read_release_file)
    changelogs = _check_version_dir(Path(changelog_dir), errors, CHANGELOG_DIR_ENTRY,
                                    read_changelog)
    if errors.count:
        return _report_errors(errors)
    print(f'OK: {_plural(len(notes), "note file")}, {_plural(releases, "merged note file")}'
          f' and {_plural(changelogs, "changelog file")} valid.')
    return 0


def release_version(source, notes):
    """Return the version of the source of "generate", or None.

    The source has a version only when it is one merged note file with the
    name vX.Y.Z.yaml.
    """
    if (len(notes) == 1 and notes[0].version is not None
            and RELEASE_FILE_RE.fullmatch(Path(source).name)
            and not os.path.isdir(source)):
        return notes[0].version
    return None


def find_changelog(args, notes, errors):
    """Return the Changelog that "generate" shows after the notes, or None.

    Report each problem with errors.add(). The option --changelog gives the
    file. Without it, the file of a merged note file
    <directory>/vX.Y.Z.yaml is <directory>/../changelog/vX.Y.Z.yaml, if it
    exists.
    """
    if args.no_changelog:
        return None
    version = release_version(args.source, notes)
    if args.changelog is not None:
        path = Path(args.changelog)
        changelog = read_changelog(path, errors)
        if changelog is not None and version is not None and changelog.version != version:
            errors.add(path, f'--changelog: the changelog is of {changelog.version}, but the'
                       f' release file is of {version}')
            return None
        return changelog
    if version is None:
        return None
    source = Path(os.path.abspath(args.source))
    path = source.parent.parent / DEFAULT_CHANGELOG_DIR.name / source.name
    if _target_exists(path, errors) is not True:
        return None
    return read_changelog(path, errors, version)


def generate_command(args):
    errors = Errors()
    notes = validate([args.source], errors, SectionList(args.sections))
    if errors.count:
        return _report_errors(errors)
    changelog = find_changelog(args, notes, errors)
    if errors.count:
        return _report_errors(errors)
    # Make the complete output before the script opens the output file. Thus
    # an error does not damage a file that exists.
    try:
        output = format_document(compile_document(notes, changelog),
                                 args.format).encode('utf-8')
    except Exception as e:  # pylint: disable=broad-except
        errors.add(args.source, f'cannot convert the document to {args.format}: {e!r}')
        return 1
    if args.output is None:
        return 0 if write_stdout(output) else 1
    try:
        with open(args.output, 'wb') as f:
            f.write(output)
    except OSError as e:
        errors.add(args.output, f'cannot write the file: {os_error_text(e)}')
        return 1
    return 0


def _remove_file(path, errors):
    try:
        os.remove(path)
    except OSError as e:
        errors.add(path, f'cannot remove the incomplete file: {os_error_text(e)}')


def write_new_file(target, data, errors):
    """Create the file and write the data. The file must not exist.

    If the write fails or is interrupted, remove the file. Return True if
    the file is complete.
    """
    created = False
    try:
        with open(target, 'xb') as f:
            created = True
            f.write(data)
    except OSError as e:
        errors.add(target, f'cannot write the file: {os_error_text(e)}')
        if created:
            _remove_file(target, errors)
        return False
    except BaseException:
        # For example KeyboardInterrupt. A second run must start from the
        # same state.
        if created:
            _remove_file(target, errors)
        raise
    return True


def _target_exists(target, errors):
    """Return True if the path exists, False if not, or None after an error."""
    try:
        return path_status(target) is not None
    except OSError as e:
        errors.add(target, f'cannot read the path: {os_error_text(e)}')
        return None


def _deleted_files(notes):
    """Return the text for the files that "release" deleted, for example
    "2 note files and the prelude file".
    """
    count = sum(1 for note in notes if not is_prelude_file(note.path))
    parts = [_plural(count, 'note file')] if count else []
    if count < len(notes):
        parts.append('the prelude file')
    return ' and '.join(parts)


def ordinal(number):
    """Return the English ordinal of a positive integer: "first" to "tenth",
    then "11th", "21st", "22nd", "23rd" and so on.
    """
    if number <= len(ORDINAL_WORDS):
        return ORDINAL_WORDS[number - 1]
    if number % 100 in (11, 12, 13):
        suffix = 'th'
    else:
        suffix = {1: 'st', 2: 'nd', 3: 'rd'}.get(number % 10, 'th')
    return f'{number}{suffix}'


def release_name(path, major):
    """Return (name, problem) from the file src/ceph_release.

    The first line must be the major version, and the second line the
    release name in lower case. "name" has its first letter in upper case,
    or it is None. "problem" is the text of a problem, or None.
    """
    try:
        lines = Path(path).read_text(encoding='utf-8').splitlines()
    except (OSError, UnicodeDecodeError) as e:
        text = os_error_text(e) if isinstance(e, OSError) else 'the file is not UTF-8'
        return None, f'cannot read the file: {text}'
    if len(lines) < 2:
        return None, 'the file has fewer than 2 lines'
    if lines[0].strip() != str(major):
        return None, f'the first line is {show(lines[0].strip())}, not the major version {major}'
    name = lines[1].strip()
    if not RELEASE_NAME_RE.fullmatch(name):
        return None, f'the second line {show(name)} is not a release name in lower case'
    return name.capitalize(), None


def standard_sentence(version, path):
    """Return (sentence, problem) for the prelude of the release "version".

    A version vX.2.0 gives the sentence of the first stable release. A
    version vX.2.Z with Z of 1 or more gives the sentence of a backport
    release. Each other version gives no sentence. The type of the release
    comes from the version, not from the third line of src/ceph_release
    ("path"). "sentence" is None if there is no sentence. "problem" is the
    text of a problem of the file, or None.
    """
    major, minor, patch = (int(part) for part in version[1:].split('.'))
    if minor != 2:
        return None, None
    name, problem = release_name(path, major)
    if name is None:
        return None, problem
    if patch == 0:
        return f'This is the first stable release of Ceph {name}.', None
    return (f'This is the {ordinal(patch)} backport release in the {name} series. We'
            ' recommend that all users update to this release.'), None


def is_stable_version(version):
    """Return True for a stable release vX.2.Z. A version vX.0.Z is a
    development release, and a version vX.1.Z is a release candidate.
    """
    return version[1:].split('.')[1] == '2'


def release_command(args):
    errors = Errors()
    source_dir = Path(args.source_dir)
    release_dir = Path(args.release_dir)
    notes = _validate_dir(source_dir, errors, SectionList(args.sections))
    if errors.count:
        return _report_errors(errors)

    # The tag of a development release or of a release candidate shows the
    # notes of next/ as a preview. The first stable release vX.2.0 gets all
    # of the notes.
    if not is_stable_version(args.version):
        major = args.version[1:].split('.')[0]
        print(f'{args.version} is a development release or a release candidate. Its release'
              f' notes are a preview of the stable release v{major}.2.0. Wrote no release'
              f' file. The note files stay in {source_dir}.')
        return 0

    problem = _directory_error(release_dir)
    if problem is not None:
        errors.add(release_dir, problem)
        return 1
    sentence = None
    if all(note.standard_sentence for note in notes):
        sentence, problem = standard_sentence(args.version, args.ceph_release)
        if problem is not None:
            print(f'warning: {args.ceph_release}: {problem}. The prelude of {args.version}'
                  ' has no standard sentence.', file=sys.stderr)
    # A second run after a complete release finds no note file. It must
    # succeed, so that a pipeline can run the step again.
    if not notes and sentence is None:
        print(f'No note files in {source_dir}. Wrote no release file.')
        return 0
    merged = release_dir / f'{args.version}.yaml'
    exists = _target_exists(merged, errors)
    if exists is None:
        return 1
    if exists:
        if not notes:
            print(f'No note files in {source_dir}, and the release file {merged} exists.'
                  ' Wrote no release file.')
            return 0
        errors.add(merged, f'the release file of {args.version} exists already')
        return 1

    try:
        data = merged_note_file(notes, args.version, sentence).encode('utf-8')
    except (NoteError, yaml.YAMLError, UnicodeEncodeError) as e:
        errors.add(source_dir, f'cannot make the release file: {e}')
        return 1
    if not write_new_file(merged, data, errors):
        # The note files stay.
        return 1
    print(f'Wrote the merged note file {merged}.')

    remaining = []
    for note in notes:
        try:
            os.remove(note.path)
        except OSError as e:
            errors.add(note.path, f'cannot delete the note file: {os_error_text(e)}')
            remaining.append(note.path)
    if remaining:
        files = ''.join(f'\n    {path}' for path in remaining)
        print(f'error: the release file {merged} is complete, but these note files'
              f' remain:{files}\nDelete these note files. Do not run release again: the'
              ' release file exists.', file=sys.stderr)
        return _report_errors(errors)
    if notes:
        print(f'Deleted {_deleted_files(notes)} from {source_dir}.')
    else:
        print(f'No note files in {source_dir}. The prelude has only the standard sentence.')
    print(f'Add the changes to git, for example: git add -A {release_dir} {source_dir}')
    return 0


class GitError(Exception):
    """A git command failed. The message tells what to do."""


# The options of each git command: no pager, no signature in the log, the
# log in UTF-8, and paths without quotes.
GIT_OPTIONS = ('--no-pager', '-c', 'core.quotepath=off', '-c', 'log.showSignature=false',
               '-c', 'i18n.logOutputEncoding=UTF-8')


def run_git(repository, *args, data=None):
    """Run git in the repository with the arguments. Return the CompletedProcess.

    "data" is the bytes of the standard input, or None for no input. The
    output is bytes. Raise GitError if git is not installed.
    """
    command = ['git', '-C', str(repository), *GIT_OPTIONS, *args]
    stdin = {'stdin': subprocess.DEVNULL} if data is None else {'input': data}
    try:
        return subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              check=False, **stdin)
    except FileNotFoundError:
        raise GitError('git is not installed, or it is not in PATH. Install git.') from None
    except OSError as e:
        raise GitError(f'cannot run git: {os_error_text(e)}') from None


def _git_message(result):
    return ' '.join(result.stderr.decode('utf-8', 'replace').split())


RELEASE_TAG_PATH = 'ReleaseNotes/release/{}.yaml'
CHANGELOG_TAG_PATH = 'ReleaseNotes/changelog/{}.yaml'


def tag_commit(repository, version):
    """Return the object ID of the commit of the tag VERSION.

    Read only the reference refs/tags/VERSION, so that a branch is never
    used. Raise GitError with a message.
    """
    result = run_git(repository, 'rev-parse', '--git-dir')
    if result.returncode != 0:
        raise GitError(f'not a git repository: {_git_message(result)}')
    # "git show-ref --verify" reads only the full reference name. A revision
    # name such as "refs/tags/VERSION" can also find the branch
    # "refs/heads/refs/tags/VERSION".
    result = run_git(repository, 'show-ref', '--verify', '--hash', f'refs/tags/{version}')
    oid = result.stdout.decode('ascii', 'replace').strip()
    if result.returncode != 0 or not oid:
        raise GitError(f'the tag {version} is not in this repository. Fetch it, for example'
                       f' with "git fetch <remote> tag {version}", and run the command again.')
    result = run_git(repository, 'rev-parse', '--verify', '--quiet', f'{oid}^{{commit}}')
    commit = result.stdout.decode('ascii', 'replace').strip()
    if result.returncode != 0 or not commit:
        raise GitError(f'the tag {version} does not refer to a commit')
    return commit


def read_tag_files(repository, version):
    """Return the bytes of the merged note file and of the changelog file of
    the tag VERSION.

    The merged note file ReleaseNotes/release/VERSION.yaml is necessary. The
    changelog file ReleaseNotes/changelog/VERSION.yaml is optional: its
    bytes are None if the tag does not have it. Raise GitError with a
    message.
    """
    commit = tag_commit(repository, version)
    name = RELEASE_TAG_PATH.format(version)
    result = run_git(repository, 'show', f'{commit}:{name}')
    if result.returncode != 0:
        raise GitError(f'the tag {version} has no file {name}. The release had no release'
                       ' notes, or its pipeline did not run "generate-release-doc.py release".')
    data = result.stdout
    name = CHANGELOG_TAG_PATH.format(version)
    result = run_git(repository, 'ls-tree', commit, '--', name)
    if result.returncode != 0:
        raise GitError(f'cannot read the tree of the tag {version}: {_git_message(result)}')
    if not result.stdout:
        return data, None
    # The mode of a regular file is 100644 or 100755.
    if not result.stdout.startswith(b'100'):
        raise GitError(f'the path {name} of the tag {version} is not a regular file')
    result = run_git(repository, 'show', f'{commit}:{name}')
    if result.returncode != 0:
        raise GitError(f'cannot read the file {name} of the tag {version}:'
                       f' {_git_message(result)}')
    return data, result.stdout


def _decode_tag_file(source, data, errors):
    """Return the UTF-8 text of the bytes of a file of the tag, or None after an error."""
    try:
        return data.decode('utf-8')
    except UnicodeDecodeError as e:
        errors.add(source, f'cannot read the file: {e}')
        return None


def _import_state(target, data, version, errors):
    """Return 'new' if the target does not exist, 'same' if it has the bytes
    of the tag, or None after an error.
    """
    exists = _target_exists(target, errors)
    if exists is None:
        return None
    if not exists:
        return 'new'
    try:
        status = path_status(target)
        regular = status is not None and stat.S_ISREG(status.st_mode)
        same = regular and target.read_bytes() == data
    except OSError as e:
        errors.add(target, f'cannot read the file: {os_error_text(e)}')
        return None
    if not regular:
        errors.add(target, 'the path exists already, and it is not a regular file, for'
                   ' example a symbolic link or a directory. Remove it.')
        return None
    if same:
        return 'same'
    errors.add(target, f'the file exists already, with a content different from the'
               f' file in the tag {version}. Remove the file, or check the tag.')
    return None


def import_command(args):
    """Copy the merged note file, and the changelog file if the tag has one.

    The command validates the files of the tag and examines the targets
    before it writes a file. If the write of the changelog file fails, the
    merged note file stays. A second run then writes only the changelog
    file.
    """
    errors = Errors()
    version = args.version
    repository = Path(args.repository)
    release_dir = Path(args.release_dir)
    problem = _directory_error(release_dir)
    if problem is not None:
        errors.add(release_dir, problem)
        return 1
    try:
        data, changelog_data = read_tag_files(repository, version)
    except GitError as e:
        errors.add(repository, str(e))
        return 1

    source = f'{version}:{RELEASE_TAG_PATH.format(version)}'
    text = _decode_tag_file(source, data, errors)
    if text is None:
        return 1
    if parse_note_text(source, text, errors, None, 'merged', version) is None:
        return _report_errors(errors)
    files = [(release_dir / f'{version}.yaml', data, 'merged note file')]

    if changelog_data is not None:
        source = f'{version}:{CHANGELOG_TAG_PATH.format(version)}'
        text = _decode_tag_file(source, changelog_data, errors)
        if text is None:
            return 1
        if parse_changelog_text(source, text, errors, version) is None:
            return _report_errors(errors)
        changelog_dir = Path(args.changelog_dir)
        problem = _directory_error(changelog_dir)
        if problem is not None:
            errors.add(changelog_dir, problem)
            return 1
        files.append((changelog_dir / f'{version}.yaml', changelog_data, 'changelog file'))

    states = []
    for target, file_data, _ in files:
        state = _import_state(target, file_data, version, errors)
        if state is None:
            return 1
        states.append(state)
    written = []
    for (target, file_data, what), state in zip(files, states):
        if state == 'same':
            print(f'The file {target} exists already, with the same content as in the tag'
                  f' {version}.')
            continue
        if not write_new_file(target, file_data, errors):
            _report_errors(errors)
            print('Correct the cause of the error and run the command again. The command'
                  ' writes only the files that are missing.', file=sys.stderr)
            return 1
        print(f'Wrote the {what} {target} from the tag {version}.')
        written.append(str(target))
    if changelog_data is None:
        print(f'The tag {version} has no changelog file {CHANGELOG_TAG_PATH.format(version)}.')
    if written:
        pronoun = 'it' if len(written) == 1 else 'them'
        print(f'Add {pronoun} to git, for example: git add {" ".join(written)}')
    return 0


# The subject of a merge of a pull request: the merge button of GitHub,
# and src/script/ptl-tool.py on a release branch.
GITHUB_MERGE_RE = re.compile(r'Merge pull request #([1-9][0-9]*)\b')
PTL_MERGE_RE = re.compile(r'Merge PR #([1-9][0-9]*)\b')
# A "Fixes:" line of a commit message, and each tracker issue in it.
FIXES_RE = re.compile(r'^[ \t]*fixes:(.*)$', re.I | re.M)
FIXES_ISSUE_RE = re.compile(
    r'(?:\bhttps?://tracker\.ceph\.com/issues/|(?<![\w#&/])#)([0-9]+)\b', re.I)
# A line of the description of a pull request that gives tracker issues:
# "Fixes:", and "parent tracker:" and "backport tracker:" of
# src/script/ceph-backport.sh.
PR_BODY_ISSUES_RE = re.compile(r'^[ \t]*(?:fixes|parent tracker|backport tracker):(.*)$',
                               re.I | re.M)
# A trailer in the last paragraph of a merge message. src/script/ptl-tool.py
# writes the keys PR-Title, PR-URL, PR-Author, Fixes and Fixes-Backport.
TRAILER_RE = re.compile(r'^([A-Za-z0-9][A-Za-z0-9-]*):[ \t]*(.*?)[ \t]*$', re.M)
PR_URL_NUMBER_RE = re.compile(r'/pull/([0-9]+)$')
# The value "Name <email>" of a PR-Author trailer.
CONTACT_RE = re.compile(r'([^<>]*?)[ \t]*<([^<>]*)>')
# The GitHub API gives the title and the description of a pull request.
GITHUB_PULL_API = 'https://api.github.com/repos/ceph/ceph/pulls/{}'
GITHUB_TOKEN_VARIABLES = ('GITHUB_TOKEN', 'GITHUB_ACCESS_TOKEN')
GITHUB_TIMEOUT = 30
# The waits in seconds before the retries of a failed request.
GITHUB_RETRY_WAITS = (1, 2, 4)
# GitHub asks for a wait when the requests come too fast (the secondary rate
# limit). The wait is the value of Retry-After, else 60 seconds, and at most
# 120 seconds. A request waits at most 5 times.
GITHUB_SECONDARY_WAIT = 60
GITHUB_SECONDARY_WAIT_MAX = 120
GITHUB_SECONDARY_RETRIES = 5
GITHUB_PARALLEL_REQUESTS = 4


def _wait(seconds, stop):
    """Wait the seconds, or less when the event "stop" is set."""
    stop.wait(seconds)


# The tests replace these functions. Thus no test uses the network or waits.
_urlopen = urllib.request.urlopen
_sleep = _wait


class Commit:
    """One commit of git log: its parents, the name of its author and its message."""

    def __init__(self, parents, author, message):
        self.parents = parents
        self.author = author
        self.message = message

    @property
    def subject(self):
        return self.message.split('\n', 1)[0].strip()


def _version_number(version):
    return tuple(int(part) for part in version[1:].split('.'))


def previous_tag(repository, version, commit):
    """Return the default start of the range of the changelog of VERSION.

    For a first stable release vX.2.0, this is the tag v(X-1).2.0 of the
    previous first stable release. That tag must exist, but it need not
    be an ancestor of VERSION. Thus the changelog has each change since
    the previous first stable release, as the old changelogs do. For each
    other version, this is the tag vA.B.C with the highest version below
    VERSION that is an ancestor of the commit of VERSION. Raise GitError
    if there is no such tag.
    """
    major, minor, patch = _version_number(version)
    if minor == 2 and patch == 0 and major > 0:
        tag = f'v{major - 1}.2.0'
        result = run_git(repository, 'show-ref', '--verify', '--quiet', f'refs/tags/{tag}')
        if result.returncode != 0:
            raise GitError(f'the tag {tag} of the previous first stable release is not in this'
                           f' repository. Fetch it, for example with "git fetch <remote> tag'
                           f' {tag}", or give the start of the range with --since REV. The'
                           f' changelog then has the merges of REV..{version}.')
        return tag
    result = run_git(repository, 'tag', '--list', '--merged', commit, 'v*')
    if result.returncode != 0:
        raise GitError(f'cannot list the tags: {_git_message(result)}')
    number = _version_number(version)
    tags = [name for name in result.stdout.decode('utf-8', 'replace').split()
            if VERSION_RE.fullmatch(name) and _version_number(name) < number]
    if not tags:
        raise GitError(f'no tag vX.Y.Z below {version} is an ancestor of {version}. Give the'
                       ' start of the range with --since REV. The changelog then has the'
                       f' merges of REV..{version}.')
    return max(tags, key=_version_number)


def resolve_commit(repository, revision):
    """Return the object ID of the commit of a revision. Raise GitError."""
    result = run_git(repository, 'rev-parse', '--verify', '--quiet', f'{revision}^{{commit}}')
    commit = result.stdout.decode('ascii', 'replace').strip()
    if result.returncode != 0 or not commit:
        raise GitError(f'--since: {revision} is not a commit in this repository')
    return commit


def check_not_shallow(repository):
    """Raise GitError if the repository is a shallow clone.

    A shallow clone does not have all of the commits of the range. Thus the
    changelog would not have all of the merges.
    """
    result = run_git(repository, 'rev-parse', '--is-shallow-repository')
    if result.returncode != 0:
        raise GitError(f'cannot read the repository: {_git_message(result)}')
    if result.stdout.decode('ascii', 'replace').strip() == 'true':
        raise GitError('the repository is a shallow clone. It does not have all of the'
                       ' commits. Fetch the full history with "git fetch --unshallow",'
                       ' and run the command again.')


def read_commits(repository, since, commit):
    """Return the commits of since..commit: a dict of object ID to Commit,
    and the list of the object IDs, each child before its parents.
    """
    result = run_git(repository, 'log', '-z', '--topo-order', '--encoding=UTF-8',
                     '--format=%H %P%n%aN%n%B', f'{since}..{commit}', '--')
    if result.returncode != 0:
        raise GitError(f'cannot read the commits {since}..{commit}: {_git_message(result)}')
    commits = {}
    order = []
    for record in result.stdout.decode('utf-8', 'replace').split('\0'):
        if not record:
            continue
        ids, _, rest = record.partition('\n')
        author, _, message = rest.partition('\n')
        oid, *parents = ids.split()
        commits[oid] = Commit(parents, author.strip(), message)
        order.append(oid)
    return commits, order


def _skip(oid, subject, reason):
    print(f'Skipped {oid[:12]} "{subject}": {reason}.', file=sys.stderr)


def _valid_line(text):
    """Return the text without the white space at its ends if a changelog
    can have it as a title, or None.
    """
    try:
        return _check_line(text, 'title')
    except NoteError:
        return None


def _git_title(merge, github, side):
    """Return the title of a pull request from its merge and its commits only.

    A merge of GitHub has the title of the pull request in the first line
    of its body. A merge of ptl-tool without trailers does not have it: use
    the subject of the oldest commit.
    """
    title = ''
    if github:
        body = merge.message.split('\n')[1:]
        title = next((line for line in body if line.strip()), '')
    if not title.strip() and side:
        title = side[0].subject
    return title


def changelog_merges(commits, order, head):
    """Return the merges of pull requests on the first-parent line of "head",
    the oldest merge first: a list of (oid, pr, github, side).

    "github" is True for a merge of GitHub. "side" is the list of the
    commits of the merge, the oldest commit first. The commits of a merge M
    are the commits of M^1..M^2. Write one line to the standard error for
    each commit on the line that is not a merge of a pull request, and for
    each merge of a pull request that is there already.
    """
    line = []
    oid = head
    while oid in commits:
        line.append(oid)
        parents = commits[oid].parents
        oid = parents[0] if parents else None
    position = {oid: i for i, oid in enumerate(order)}
    # The commits of the range that are ancestors of the current commit on
    # the first-parent line.
    known = set()
    first = {}
    merges = []
    for oid in reversed(line):
        merge = commits[oid]
        side = set()
        stack = list(merge.parents[1:])
        while stack:
            parent = stack.pop()
            if parent in commits and parent not in known and parent not in side:
                side.add(parent)
                stack.extend(commits[parent].parents)
        known.update(side)
        known.add(oid)
        if len(merge.parents) < 2:
            _skip(oid, merge.subject, 'not a merge')
            continue
        github = GITHUB_MERGE_RE.match(merge.subject)
        match = github or PTL_MERGE_RE.match(merge.subject)
        if match is None:
            _skip(oid, merge.subject, 'not a merge of a pull request')
            continue
        pr = int(match.group(1))
        if pr in first:
            _skip(oid, merge.subject, f'the merge {first[pr][:12]} has the pull request'
                  f' #{pr} already')
            continue
        first[pr] = oid
        side = [commits[c] for c in sorted(side, key=position.get, reverse=True)]
        merges.append((oid, pr, github is not None, side))
    return merges


def merge_trailers(oid, merge, pr):
    """Return (title, issues, contacts) from the trailers of a merge, or None.

    src/script/ptl-tool.py writes the trailers PR-Title, PR-URL, PR-Author,
    Fixes and Fixes-Backport in the last paragraph of the merge message.
    The case of a key does not count. The merge must have PR-Title, and a
    PR-URL that ends in /pull/N with the number N of its subject. For a
    different number, write one line to the standard error.
    """
    message = merge.message.replace('\r\n', '\n').replace('\r', '\n')
    paragraphs = re.split(r'\n[ \t]*\n', message.strip())
    trailers = {}
    if len(paragraphs) > 1:
        for match in TRAILER_RE.finditer(paragraphs[-1]):
            trailers.setdefault(match.group(1).lower(), []).append(match.group(2))
    if 'pr-title' not in trailers or 'pr-url' not in trailers:
        return None
    url = trailers['pr-url'][0]
    match = PR_URL_NUMBER_RE.search(url)
    if match is None or int(match.group(1)) != pr:
        print(f'Ignored the trailers of {oid[:12]} "{merge.subject}": the PR-URL {url} is'
              f' not the pull request #{pr}.', file=sys.stderr)
        return None
    issues = set()
    for value in trailers.get('fixes', []) + trailers.get('fixes-backport', []):
        issues.update(int(n) for n in FIXES_ISSUE_RE.findall(value))
    return trailers['pr-title'][0], issues, trailers.get('pr-author', [])


def mailmap_names(repository, contacts):
    """Return a dict of each contact "Name <email>" to the name that
    .mailmap gives. A contact without an e-mail address is a name.

    Run "git check-mailmap" one time for all of the contacts. Raise
    GitError.
    """
    names = {}
    valid = []
    for contact in dict.fromkeys(contacts):
        if CONTACT_RE.fullmatch(contact):
            valid.append(contact)
        else:
            names[contact] = contact
    if valid:
        result = run_git(repository, 'check-mailmap', '--stdin',
                         data=''.join(f'{contact}\n' for contact in valid).encode('utf-8'))
        lines = result.stdout.decode('utf-8', 'replace').splitlines()
        if result.returncode != 0 or len(lines) != len(valid):
            raise GitError('cannot apply .mailmap to the PR-Author trailers:'
                           f' {_git_message(result)}')
        for contact, line in zip(valid, lines):
            match = CONTACT_RE.fullmatch(line)
            names[contact] = match.group(1) if match else line
    return names


def release_prefix(repository, commit):
    """Return the regular expression of the title prefix "<release name>:",
    or None.

    The release name is the second line of src/ceph_release at the commit.
    The case of the prefix does not count. The white space after the colon
    is part of the prefix.
    """
    result = run_git(repository, 'show', f'{commit}:src/ceph_release')
    lines = result.stdout.decode('utf-8', 'replace').splitlines()
    name = lines[1].strip() if result.returncode == 0 and len(lines) > 1 else ''
    if not RELEASE_NAME_RE.fullmatch(name):
        return None
    return re.compile(r'\A\s*' + re.escape(name) + r':\s*', re.I)


class GitHubError(Exception):
    """A request to the GitHub API failed. The arguments are the URL and a
    message that tells what to do. The message never has the token.
    """


class _Stopped(Exception):
    """A different request failed. The worker stops."""


def github_token(args):
    """Return (token, source) from --token, GITHUB_TOKEN or
    GITHUB_ACCESS_TOKEN, or (None, None). Remove the white space at the
    ends of the token. A value that is empty after that is no token.
    """
    values = [('--token', args.token)]
    values.extend((name, os.environ.get(name)) for name in GITHUB_TOKEN_VARIABLES)
    for source, value in values:
        if value and value.strip():
            return value.strip(), source
    return None, None


def _http_problem(error, url, pr, source):
    """Return ('retry', text) for a server error, and ('secondary', seconds)
    for the secondary rate limit. Raise GitHubError for each other HTTP
    error.
    """
    code = error.code
    headers = error.headers if error.headers is not None else {}
    if code >= 500:
        return 'retry', f'HTTP {code}'
    what = f'the GitHub API answered HTTP {code} for the pull request #{pr}'
    remaining = headers.get('X-RateLimit-Remaining', '').strip()
    wait = headers.get('Retry-After', '').strip()
    body = ''
    if code == 403 and not wait and remaining != '0':
        try:
            body = error.read(65536).decode('utf-8', 'replace')
        except (OSError, http.client.HTTPException, AttributeError):
            body = ''
    # GitHub asks for a wait with Retry-After. A 429 without the headers,
    # and a 403 with a message of the secondary limit, need a wait too.
    if (code in (403, 429) and wait) or (code == 429 and remaining != '0') or (
            'secondary rate limit' in body.casefold()):
        seconds = int(wait) if re.fullmatch('[0-9]{1,6}', wait) else GITHUB_SECONDARY_WAIT
        return 'secondary', min(seconds, GITHUB_SECONDARY_WAIT_MAX)
    if code in (403, 429) and remaining == '0':
        try:
            reset = datetime.datetime.fromtimestamp(
                int(headers.get('X-RateLimit-Reset', '')), datetime.timezone.utc)
            when = f' The limit resets at {reset:%Y-%m-%d %H:%M:%S} UTC.'
        except (ValueError, OverflowError, OSError):
            when = ''
        advice = (' Wait, and run the command again.' if source else
                  ' Give a GitHub token with --token, GITHUB_TOKEN or GITHUB_ACCESS_TOKEN: a'
                  ' token permits 5000 requests an hour. Or wait, and run the command again.')
        raise GitHubError(url, f'{what}: the rate limit of the GitHub API is exhausted.{when}'
                          f'{advice}')
    if code == 401:
        problem = (f'the token of {source} is not valid. Give a valid token' if source else
                   'the request needs a token. Give a token')
        raise GitHubError(url, f'{what}: {problem} with --token, GITHUB_TOKEN or'
                          ' GITHUB_ACCESS_TOKEN.')
    if code == 403:
        raise GitHubError(url, f'{what}: the GitHub API refused the access')
    if code == 404:
        raise GitHubError(url, f'pull request #{pr} not found in ceph/ceph (HTTP 404)')
    raise GitHubError(url, what)


def fetch_pull_request(pr, token, source, stop):
    """Return the JSON object of the pull request #pr of ceph/ceph from the
    GitHub API.

    Retry a server error, a network error and a response that is not a
    JSON object 3 times. Wait and retry up to GITHUB_SECONDARY_RETRIES
    times when GitHub asks for a wait (the secondary rate limit). Raise
    GitHubError. Raise _Stopped when the event "stop" is set: a different
    request failed.
    """
    url = GITHUB_PULL_API.format(pr)
    request = urllib.request.Request(url, headers={
        'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28',
        'User-Agent': 'ceph-generate-release-doc'})
    if token:
        # A redirect to a different host does not get the token.
        request.add_unredirected_header('Authorization', f'Bearer {token}')
    retries = iter(GITHUB_RETRY_WAITS)
    secondary = 0
    while True:
        if stop.is_set():
            raise _Stopped()
        kind = 'retry'
        try:
            with _urlopen(request, timeout=GITHUB_TIMEOUT) as response:
                data = json.loads(response.read().decode('utf-8'))
            if isinstance(data, dict):
                return data
            problem = 'the response is not a JSON object'
        except urllib.error.HTTPError as e:
            try:
                kind, problem = _http_problem(e, url, pr, source)
            finally:
                if e.fp is not None:
                    e.close()
        except TimeoutError:
            problem = f'no response in {GITHUB_TIMEOUT} seconds'
        except urllib.error.URLError as e:
            problem = f'network error: {e.reason}'
        except (OSError, http.client.HTTPException) as e:
            problem = f'network error: {e}'
        except ValueError:
            problem = 'the response is not valid JSON'
        if kind == 'secondary':
            secondary += 1
            if secondary > GITHUB_SECONDARY_RETRIES:
                raise GitHubError(url, f'cannot read the pull request #{pr}: the secondary rate'
                                  ' limit of the GitHub API stopped the request after'
                                  f' {GITHUB_SECONDARY_RETRIES} waits. Wait some minutes, and'
                                  ' run the command again.')
            wait = problem
        else:
            wait = next(retries, None)
            if wait is None:
                raise GitHubError(url, f'cannot read the pull request #{pr}: {problem}. The'
                                  f' command tried {len(GITHUB_RETRY_WAITS) + 1} times. Run the'
                                  ' command again later, or use --git-only.')
        if stop.is_set():
            raise _Stopped()
        _sleep(wait, stop)


def fetch_pull_requests(numbers, token, source):
    """Return the JSON objects of the pull requests, in the order of the
    numbers. Send up to GITHUB_PARALLEL_REQUESTS requests at the same time.

    After the first error, the other requests stop. Raise the error of the
    first number that failed, in the order of the numbers.
    """
    if not numbers:
        return []
    stop = threading.Event()

    def fetch(pr):
        try:
            return fetch_pull_request(pr, token, source, stop)
        except BaseException:
            stop.set()
            raise

    workers = min(GITHUB_PARALLEL_REQUESTS, len(numbers))
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        futures = [pool.submit(fetch, pr) for pr in numbers]
        try:
            concurrent.futures.wait(futures, return_when=concurrent.futures.FIRST_EXCEPTION)
        finally:
            if not all(future.done() for future in futures):
                stop.set()
                for future in futures:
                    future.cancel()
    for future in futures:
        if future.cancelled():
            continue
        error = future.exception()
        if error is not None and not isinstance(error, _Stopped):
            raise error
    return [future.result() for future in futures]


SOURCES = ('trailers', 'api', 'git')


def changelog_entries(repository, commits, order, head, prefix, git_only, token, source):
    """Return the changelog entries of the merges of pull requests on the
    first-parent line of "head", the oldest merge first, and the count of
    the entries of each source of SOURCES.

    For each merge, the data come from its trailers, else from the GitHub
    API, else, with "git_only", from git only. "prefix" is the title prefix
    of release_prefix(), or None. Raise GitError and GitHubError.
    """
    merges = changelog_merges(commits, order, head)
    trailers = {oid: merge_trailers(oid, commits[oid], pr) for oid, pr, _, _ in merges}
    names = mailmap_names(repository, [contact for data in trailers.values() if data
                                       for contact in data[2]])
    numbers = [] if git_only else [pr for oid, pr, _, _ in merges if trailers[oid] is None]
    if numbers and not token:
        print(f'warning: no GitHub token. The command reads {len(numbers)} pull requests'
              ' from the GitHub API without a token, and GitHub permits only 60 requests an'
              ' hour without a token. Give a token with --token, GITHUB_TOKEN or'
              ' GITHUB_ACCESS_TOKEN, or use --git-only.', file=sys.stderr)
    responses = dict(zip(numbers, fetch_pull_requests(numbers, token, source)))
    counts = dict.fromkeys(SOURCES, 0)
    entries = []
    for oid, pr, github, side in merges:
        merge = commits[oid]
        issues = set()
        if trailers[oid] is not None:
            kind = 'trailers'
            title, issues, contacts = trailers[oid]
            authors = [names[contact] for contact in contacts]
        else:
            for commit in side + [merge]:
                for fixes in FIXES_RE.finditer(commit.message):
                    issues.update(int(n) for n in FIXES_ISSUE_RE.findall(fixes.group(1)))
            authors = [commit.author for commit in side]
            if pr in responses:
                kind = 'api'
                title = responses[pr].get('title')
                body = responses[pr].get('body')
                for line in PR_BODY_ISSUES_RE.finditer(body if isinstance(body, str) else ''):
                    issues.update(int(n) for n in FIXES_ISSUE_RE.findall(line.group(1)))
            else:
                kind = 'git'
                title = _git_title(merge, github, side)
        if prefix is not None and isinstance(title, str):
            title = prefix.sub('', title, count=1)
        counts[kind] += 1
        entry = {'title': _valid_line(title) or merge.subject, 'pr': pr}
        issues.discard(0)
        if issues:
            entry['issues'] = sorted(issues)
        authors = list(dict.fromkeys(author for author in authors if author))
        if authors:
            entry['authors'] = authors
        entries.append(entry)
    return entries, counts


def _sources_text(counts):
    return (f'{counts["trailers"]} merge trailers, {counts["api"]} GitHub API,'
            f' {counts["git"]} git only')


def changelog_file_text(version, since, entries, counts):
    """Return the text of a changelog file with the data of the entries.

    Each entry is one flow mapping on one line. Thus a diff shows one line
    for each entry. The second comment line gives the count of the entries
    of each source.
    """
    lines = [f'# generate-release-doc.py changelog {version} made this file from the merges'
             f' of {since}..{version}.',
             f'# It has one line for each pull request. Sources: {_sources_text(counts)}.',
             f'{CHANGELOG_KEY}:', f'  version: {version}', '  entries:']
    lines.extend('  - ' + json.dumps(entry, ensure_ascii=False) for entry in entries)
    return '\n'.join(lines) + '\n'


def changelog_command(args):
    errors = Errors()
    version = args.version
    repository = Path(args.repository)
    changelog_dir = Path(args.changelog_dir)
    problem = _directory_error(changelog_dir)
    if problem is not None:
        errors.add(changelog_dir, problem)
        return 1
    target = changelog_dir / f'{version}.yaml'
    exists = _target_exists(target, errors)
    if exists is None:
        return 1
    if exists:
        errors.add(target, f'the changelog file of {version} exists already')
        return 1
    token, source = (None, None) if args.git_only else github_token(args)
    # A character outside printable ASCII cannot go in an HTTP header.
    if token is not None and not all(' ' <= char <= '~' for char in token):
        errors.add(source, 'the GitHub token has a character that is not valid')
        return 1
    try:
        commit = tag_commit(repository, version)
        check_not_shallow(repository)
        since = args.since
        if since is None:
            since = previous_tag(repository, version, commit)
            start = tag_commit(repository, since)
        else:
            start = resolve_commit(repository, since)
        commits, order = read_commits(repository, start, commit)
        entries, counts = changelog_entries(repository, commits, order, commit,
                                            release_prefix(repository, commit), args.git_only,
                                            token, source)
    except GitError as e:
        errors.add(repository, str(e))
        return 1
    except GitHubError as e:
        errors.add(*e.args)
        return 1
    if not entries:
        errors.add(repository, f'the commits {since}..{version} have no merge of a pull'
                   ' request')
        return 1
    data = changelog_file_text(version, since, entries, counts)
    # Read the text again with all of the rules of "check".
    if parse_changelog_text(target, data, errors, version) is None:
        return _report_errors(errors)
    if load_yaml(data) != {CHANGELOG_KEY: {'version': version, 'entries': entries}}:
        errors.add(target, 'cannot make the changelog file: the file does not give the same'
                   ' entries again')
        return 1
    if not write_new_file(target, data.encode('utf-8'), errors):
        return 1
    count = '1 entry' if len(entries) == 1 else f'{len(entries)} entries'
    print(f'Wrote the changelog file {target} with {count} from the merges of'
          f' {since}..{version}.')
    print(f'Sources of the entries: {_sources_text(counts)}.')
    print(f'Add it to git, for example: git add {target}')
    return 0


def version_type(value):
    if not VERSION_RE.fullmatch(value):
        raise argparse.ArgumentTypeError(
            f'invalid version {value!r}: use the format vX.Y.Z, for example v20.2.0')
    return value


def _add_sections_option(parser):
    parser.add_argument(
        '--sections', default=DEFAULT_SECTIONS_FILE, metavar='FILE',
        help=f'the section list (default: {DEFAULT_SECTIONS_FILE})')


def _add_changelog_dir_option(parser):
    parser.add_argument(
        '--changelog-dir', default=DEFAULT_CHANGELOG_DIR, metavar='DIR',
        help=f'the directory of the changelog files (default: {DEFAULT_CHANGELOG_DIR})')


def make_parser():
    parser = argparse.ArgumentParser(
        description='Check and compile the release note files of Ceph.')
    subparsers = parser.add_subparsers(dest='command', metavar='COMMAND')
    subparsers.required = True

    check = subparsers.add_parser(
        'check', help='validate the section list, note files and changelog files',
        description='Validate the section list, the note files, the changelog files, the'
        ' directories and the set of all note files. Without PATH, validate the note files'
        ' of SOURCE_DIR, the merged note files of RELEASE_DIR and the changelog files of'
        ' CHANGELOG_DIR. A release directory or a changelog directory that does not exist'
        ' is not an error.')
    check.add_argument(
        'paths', nargs='*', metavar='PATH',
        help='a note file, a merged note file of a release, a changelog file, or a'
        ' directory of note files. Do not use PATH with the directory options.')
    check.add_argument(
        '--source-dir', metavar='DIR',
        help=f'the directory of the note files (default: {DEFAULT_NEXT_DIR})')
    check.add_argument(
        '--release-dir', metavar='DIR',
        help=f'the directory of the release files (default: {DEFAULT_RELEASE_DIR})')
    check.add_argument(
        '--changelog-dir', metavar='DIR',
        help=f'the directory of the changelog files (default: {DEFAULT_CHANGELOG_DIR})')
    _add_sections_option(check)
    check.set_defaults(func=check_command, usage_error=check.error)

    generate = subparsers.add_parser(
        'generate', help='compile the note files into one document',
        description='Validate the note files and write the compiled document. The'
        ' changelog of the release comes after the notes. For a merged note file'
        ' DIR/vX.Y.Z.yaml, the command reads the changelog DIR/../changelog/vX.Y.Z.yaml'
        ' if it exists.')
    generate.add_argument(
        'source', nargs='?', default=DEFAULT_NEXT_DIR, metavar='SOURCE',
        help='a directory of note files, or one note file or merged note file'
        f' (default: {DEFAULT_NEXT_DIR})')
    generate.add_argument(
        '-o', '--output', metavar='FILE',
        help='write the document to FILE (default: the standard output)')
    generate.add_argument(
        '-f', '--format', choices=('rst', 'html', 'text', 'md'), default='rst',
        help='the format of the document (default: rst)')
    selection = generate.add_mutually_exclusive_group()
    selection.add_argument(
        '--changelog', metavar='FILE',
        help='show the changelog file FILE after the notes')
    selection.add_argument(
        '--no-changelog', action='store_true',
        help='do not show a changelog')
    _add_sections_option(generate)
    generate.set_defaults(func=generate_command)

    release = subparsers.add_parser(
        'release', help='write the merged note file and delete the note files',
        description='For a stable release vX.2.Z, write the merged note file'
        ' RELEASE_DIR/VERSION.yaml, then delete the note files. The command adds a standard'
        ' sentence at the start of the prelude, with the release name from the'
        ' --ceph-release file. The prelude file can disable the sentence with'
        ' "standard-sentence: false". For a development release vX.0.Z or a release'
        ' candidate vX.1.Z, the command only validates the note files. It writes no file'
        ' and deletes no note file: the notes are a preview of the stable release. Thus a'
        ' release job can run the command for each tag. The command does not start git.')
    release.add_argument(
        'version', type=version_type, metavar='VERSION',
        help='the release version, for example v20.2.0')
    release.add_argument(
        '--source-dir', default=DEFAULT_NEXT_DIR, metavar='DIR',
        help=f'the directory of the note files (default: {DEFAULT_NEXT_DIR})')
    release.add_argument(
        '--release-dir', default=DEFAULT_RELEASE_DIR, metavar='DIR',
        help=f'the directory of the release files (default: {DEFAULT_RELEASE_DIR})')
    release.add_argument(
        '--ceph-release', default=DEFAULT_CEPH_RELEASE_FILE, metavar='FILE',
        help='the file with the major version on line 1 and the release name on line 2'
        f' (default: {DEFAULT_CEPH_RELEASE_FILE})')
    _add_sections_option(release)
    release.set_defaults(func=release_command)

    import_ = subparsers.add_parser(
        'import', help='copy the merged note file and the changelog of a release from'
        ' its git tag',
        description='Copy ReleaseNotes/release/VERSION.yaml from the git tag VERSION to'
        ' RELEASE_DIR/VERSION.yaml. If the tag has ReleaseNotes/changelog/VERSION.yaml,'
        ' also copy it to CHANGELOG_DIR/VERSION.yaml. The command validates the files'
        ' first. It does not change the note files.')
    import_.add_argument(
        'version', type=version_type, metavar='VERSION',
        help='the release version and its tag, for example v20.2.0')
    import_.add_argument(
        '--repository', default=DEFAULT_REPOSITORY, metavar='DIR',
        help=f'the git repository with the tag (default: {DEFAULT_REPOSITORY})')
    import_.add_argument(
        '--release-dir', default=DEFAULT_RELEASE_DIR, metavar='DIR',
        help=f'the directory of the release files (default: {DEFAULT_RELEASE_DIR})')
    _add_changelog_dir_option(import_)
    import_.set_defaults(func=import_command)

    changelog = subparsers.add_parser(
        'changelog', help='make the changelog file of a release from git and GitHub',
        description='Write the changelog file CHANGELOG_DIR/VERSION.yaml from the merges of'
        ' pull requests in the git history of the tag VERSION. The range is REV..VERSION.'
        ' Each merge on the first-parent line with the subject "Merge pull request #N" or'
        ' "Merge PR #N" gives one entry, the oldest merge first. The command writes each'
        ' other commit on that line to the standard error. The title, the issues and the'
        ' authors of an entry come from the PR-* trailers that src/script/ptl-tool.py'
        ' writes in the merge. For a merge without these trailers, the title and more'
        ' issues come from the GitHub API, with the token of --token, GITHUB_TOKEN or'
        ' GITHUB_ACCESS_TOKEN. The token needs only read access. The title loses the'
        ' prefix "<release name>:" of src/ceph_release of VERSION. The file must not'
        ' exist.')
    changelog.add_argument(
        'version', type=version_type, metavar='VERSION',
        help='the release version and its tag, for example v20.2.1')
    changelog.add_argument(
        '--since', metavar='REV',
        help='the start of the range, a tag or a commit (default: for vX.2.0, the tag'
        ' v(X-1).2.0; else the tag vA.B.C with the highest version below VERSION that is an'
        ' ancestor of VERSION)')
    changelog.add_argument(
        '--repository', default=DEFAULT_REPOSITORY, metavar='DIR',
        help=f'the git repository with the tags (default: {DEFAULT_REPOSITORY})')
    _add_changelog_dir_option(changelog)
    changelog.add_argument(
        '--token', metavar='TOKEN',
        help='the GitHub token (default: the environment variable GITHUB_TOKEN, else'
        ' GITHUB_ACCESS_TOKEN). Without a token, GitHub permits 60 requests an hour.'
        ' The environment variable is safer: other users can see the arguments of a'
        ' command')
    changelog.add_argument(
        '--git-only', action='store_true',
        help='do not use the network. For a merge without trailers, the title is the first'
        ' line of the body of a GitHub merge, else the subject of the oldest commit of the'
        ' merge. This title can be wrong')
    changelog.set_defaults(func=changelog_command)
    return parser


def main(argv=None):
    """Run the command in argv and return the exit status."""
    args = make_parser().parse_args(sys.argv[1:] if argv is None else argv)
    missing = [name for name, module in (('PyYAML', yaml), ('docutils', docutils),
                                         ('markdown-it-py', MarkdownIt))
               if module is None]
    if missing:
        what = 'module' if len(missing) == 1 else 'modules'
        verb = 'is' if len(missing) == 1 else 'are'
        print(f'error: the Python {what} {" and ".join(missing)} {verb} missing.'
              ' Install the modules with this command:\n'
              f'    pip install -r {SCRIPT_DIR / "requirements.txt"}\n'
              'Or install the modules without the versions of CI:\n'
              '    pip install PyYAML docutils markdown-it-py', file=sys.stderr)
        return 1
    return args.func(args)


if __name__ == '__main__':
    try:
        STATUS = main()
    except BrokenPipeError:
        # The reader of the standard output closed the pipe. Stop quietly.
        _silence_stdout()
        STATUS = 1
    sys.exit(STATUS)
