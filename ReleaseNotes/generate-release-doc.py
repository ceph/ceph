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
gives the section keys and their titles. This script does these
operations:

* "check" validates the section list and the note files.
* "generate" compiles the note files into one document.
* "release" writes the merged note file of a release to the directory
  "release", and deletes the note files.
* "import" copies the merged note file of a release from its git tag.

The script converts the Markdown of each note to reStructuredText. The
formats "rst", "html" and "text" come from the reStructuredText document.
The format "md" comes from the Markdown of the notes. The format "text"
writes each link as "text [1]", and the URLs in the section "Links" at the
end.

A different program can load this file with importlib. It can then call
compile_release(), compile_next() and compile_news() with Errors(quiet=True).

The script needs the Python modules PyYAML, docutils and markdown-it-py:

    pip install -r ReleaseNotes/requirements.txt
"""

import argparse
import io
import os
import re
import stat
import subprocess
import sys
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
DEFAULT_SECTIONS_FILE = SCRIPT_DIR / 'sections.yaml'
DEFAULT_REPOSITORY = SCRIPT_DIR.parent

NOTE_SUFFIXES = ('.yaml', '.yml')
IGNORED_NAMES = ('.gitignore',)
SECTION_KEY_RE = re.compile(r'[a-z0-9][a-z0-9_-]*')
VERSION_RE = re.compile(r'v[0-9]+\.[0-9]+\.[0-9]+')
RELEASE_FILE_RE = re.compile(r'v([0-9]+)\.([0-9]+)\.([0-9]+)\.yaml')

HIGHLIGHTS_KEY = 'highlights'
HIGHLIGHTS_TITLE = 'Highlights'
# The title of the list of URLs at the end of the "text" format.
LINKS_TITLE = 'Links'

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
    """One validated note.

    "text" is the Markdown text without the white space at its start and at
    its end. "rst" has one tuple (line, source line) for each line of the
    reStructuredText of the note. "blocks" is the parsed Markdown.
    """

    def __init__(self, text, highlight, blocks, rst, code_lines):
        self.text = text
        self.highlight = highlight
        self.blocks = blocks
        self.rst = rst
        self.code_lines = code_lines


class Section:
    """The data of one section key in one note file.

    "title" is the title from the section list, or the name of the section
    in a merged note file.
    """

    def __init__(self, title, notes):
        self.title = title
        self.notes = notes


class NoteFile:
    """The validated content of one note file.

    "version" is the version of a merged note file, or None.
    """

    def __init__(self, path, sections, version=None):
        self.path = path
        self.sections = sections
        self.version = version


class Entry:
    """One bullet of the compiled document.

    "prefix" is the section title that starts a bullet of the section
    Highlights, or None.
    """

    def __init__(self, path, location, note, prefix):
        self.path = path
        self.location = location
        self.note = note
        self.prefix = prefix


class Document:
    """A compiled document.

    "text" is the reStructuredText document. The attribute "origins" has one
    item for each line of the text. The item is None, or a tuple (path,
    location, line in the text of the note or None).

    The attribute "sections" has one tuple (key, title, entries) for each
    section, in the order of the document.
    """

    def __init__(self, text, origins, sections):
        self.text = text
        self.origins = origins
        self.sections = sections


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


def parse_markdown(text):
    """Parse and validate the Markdown text of a note. Return the list of blocks."""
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
        raise MarkdownError(1, 'the first block of a note must be a paragraph.')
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


def make_note(text, highlight):
    """Parse, validate and convert the text of a note. Raise MarkdownError."""
    blocks = parse_markdown(text)
    return Note(text, highlight, blocks, convert_blocks(blocks), code_block_lines(text))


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


def _parse_note_value(value, where):
    """Return a Note from a string or from a mapping with "text" and "highlight"."""
    highlight = False
    if isinstance(value, dict):
        _check_keys(value, ('text', 'highlight'), where)
        if 'text' not in value:
            raise NoteError(f"{where}: the key 'text' is missing")
        if 'highlight' in value:
            highlight = value['highlight']
            if not isinstance(highlight, bool):
                raise NoteError(f'{where}: highlight must be true or false, not'
                                f' {show(highlight)}')
        value = value['text']
        if not isinstance(value, str):
            raise NoteError(f'{where}: text must be a string')
    elif not isinstance(value, str):
        raise NoteError(f"{where}: must be a string, or a mapping with the keys 'text'"
                        " and 'highlight'")
    _check_encoding(value, where)
    value = normalize_line_ends(value)
    _check_control(value, where)
    text = normalize_text(value)
    if not text:
        raise NoteError(f'{where}: must not be empty')
    try:
        return make_note(text, highlight)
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
    return title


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


def _parse_section(key, value, title, sections_path):
    """Return a Section from the value of a section key.

    "title" is the title from the section list, or None for a merged note
    file. A section of a merged note file has its title in "name".
    """
    where = f'release-notes.section.{key}'
    if title is None:
        if not isinstance(value, dict):
            raise NoteError(f"{where}: must be a mapping with the keys 'name' and 'notes'")
        _check_keys(value, ('name', 'notes'), where)
        if 'name' not in value:
            raise NoteError(f"{where}: the key 'name' is missing. Each section of a merged"
                            ' note file must have its title.')
        title = check_title(value['name'], f'{where}.name')
    else:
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
    return Section(title, result)


def is_merged(data):
    """Return True if the YAML data is a merged note file: release-notes has the key 'version'."""
    content = data.get('release-notes') if isinstance(data, dict) else None
    return isinstance(content, dict) and 'version' in content


def parse_note(path, data, titles=None, sections_path=None, version=None):
    """Return a NoteFile from the YAML data of a note file or of a merged note file.

    "titles" maps each section key of the section list to its title. A note
    file needs it. A merged note file does not use it. "sections_path" is
    the path of the section list, for the messages. With "version", the
    version of a merged note file must be equal.

    Raise NoteError if the data does not agree with the format.
    """
    if not isinstance(data, dict) or list(data) != ['release-notes']:
        raise NoteError("the top level must be a mapping with exactly one key, 'release-notes'")
    content = data['release-notes']
    if not isinstance(content, dict):
        raise NoteError('release-notes: must be a mapping')
    merged = 'version' in content
    if merged:
        _check_keys(content, ('version', 'section'), 'release-notes')
        file_version = content['version']
        if not isinstance(file_version, str) or not VERSION_RE.fullmatch(file_version):
            raise NoteError(f'release-notes.version: the version {show(file_version)} is not'
                            ' valid; use the format vX.Y.Z, for example v20.2.0')
        if version is not None and file_version != version:
            raise NoteError(f'release-notes.version: the version {file_version!r} is'
                            f' different from the expected version {version!r}')
    else:
        _check_keys(content, ('section',), 'release-notes')
        file_version = None
        if titles is None:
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
        title = None
        if not merged:
            title = titles.get(key)
            if title is None:
                raise NoteError(f'release-notes.section: the section key {key!r} is not in the'
                                f' section list {sections_path}. Use a section key of the'
                                ' list, or add the section to the list.')
        sections[key] = _parse_section(key, value, title, sections_path)
    return NoteFile(path, sections, file_version)


def parse_sections(data):
    """Return the mapping of section keys to titles from the YAML data of the section list.

    Raise NoteError if the data does not agree with the format.
    """
    if not isinstance(data, dict) or list(data) != ['sections']:
        raise NoteError("the top level must be a mapping with exactly one key, 'sections'")
    raw = data['sections']
    if not isinstance(raw, dict) or not raw:
        raise NoteError('sections: must be a mapping with one or more items "key: Title"')
    titles = {}
    keys = {}
    for key, value in raw.items():
        check_section_key(key, 'sections', 'Use a different key.')
        title = check_title(value, f'sections.{key}')
        other = keys.get(title.casefold())
        if other is not None:
            raise NoteError(f'sections.{key}: the title {title!r} is also the title of the'
                            f' section key {other!r}. Give each section a different title.')
        keys[title.casefold()] = key
        titles[key] = title
    return titles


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
    to titles, or None after an error.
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
        self._titles = None
        self._read = False

    def titles(self, errors):
        """Return the mapping of section keys to titles, or None after an error."""
        if not self._read:
            self._read = True
            self._titles = read_sections(self.path, errors)
        return self._titles


def parse_note_text(path, text, errors, sections=None, kind='any', version=None):
    """Validate the text of a note file. Return a NoteFile, or None after an error.

    "kind" is 'note' (a note file only, for a file in a directory),
    'merged' (a merged note file only) or 'any'. "sections" is the
    SectionList of a note file. With "version", the version of a merged
    note file must be equal.
    """
    data = parse_yaml(path, text, errors)
    if data is INVALID:
        return None
    merged = is_merged(data)
    titles = None
    try:
        if merged and kind == 'note':
            raise NoteError('a merged note file of a release (release-notes has the key'
                            " 'version') is not permitted in a directory of note files."
                            ' Give the merged note file as a path.')
        if not merged and kind == 'merged':
            raise NoteError("not a merged note file of a release: release-notes has no key"
                            " 'version'")
        if not merged and sections is not None:
            titles = sections.titles(errors)
            if titles is None:
                # The error of the section list is reported.
                return None
        sections_path = sections.path if sections is not None else None
        note = parse_note(path, data, titles, sections_path, version)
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


# --------------------------------------------------------------------------
# Compile the document
# --------------------------------------------------------------------------

def section_title(key, notes):
    """Return the title of the section key: the title of the first file that has the key."""
    for note in notes:
        section = note.sections.get(key)
        if section is not None:
            return section.title
    raise KeyError(key)


def compile_document(notes):
    """Compile the note files into one document."""
    keys = sorted({key for note in notes for key in note.sections})
    highlights = []
    sections = []
    for key in keys:
        title = section_title(key, notes)
        entries = []
        for note in notes:
            section = note.sections.get(key)
            if section is None:
                continue
            for i, item in enumerate(section.notes, 1):
                location = f"section '{key}', note {i}"
                if item.highlight:
                    highlights.append(Entry(note.path, location, item, title))
                else:
                    entries.append(Entry(note.path, location, item, None))
        if entries:
            sections.append((key, title, entries))
    if highlights:
        sections.insert(0, (HIGHLIGHTS_KEY, HIGHLIGHTS_TITLE, highlights))

    lines = []
    origins = []

    def add(line, origin):
        lines.append(line)
        origins.append(origin)

    for key, title, entries in sections:
        if lines:
            add('', None)
        heading = rst_title(title)
        add(heading, None)
        # A wide character, for example a CJK character, uses two columns.
        add('-' * docutils.utils.column_width(heading), None)
        for entry in entries:
            add('', None)
            first = True
            for line, src in entry.note.rst:
                origin = None if src is None else (entry.path, entry.location, src)
                if first:
                    if entry.prefix is not None:
                        line = f'**{rst_escape(entry.prefix)}:** {line}'
                    add('* ' + line, origin)
                    first = False
                else:
                    add('  ' + line if line else '', origin)
    text = '\n'.join(lines) + '\n' if lines else ''
    return Document(text, origins, sections)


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


CANNOT_CONVERT = 'the script cannot convert the note to reStructuredText'


def _report_line(document, source, line, text, errors):
    """Report an error at a line of the compiled document.

    Give the note file and the location of the note when the line comes from
    a note. Give "source" when it does not.
    """
    origin = None
    if isinstance(line, int) and 1 <= line <= len(document.origins):
        origin = document.origins[line - 1]
    if origin is not None:
        path, location, note_line = origin
        errors.add(path, f'{location}, line {note_line}: {CANNOT_CONVERT}: {text}')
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


def check_structure(doctree, document, source, errors):
    """Compare the document tree with the sections and the notes of the document.

    docutils can read a document without a message and still give a different
    structure. For example, it reads a title with a short underline as a
    paragraph. Return True if the structure is correct.
    """
    expected = document.sections
    children = _shown(doctree.children)
    sections = [child for child in children if isinstance(child, nodes.section)]
    keys = ', '.join(key for key, _, _ in expected)
    if (len(sections) != len(expected) or len(children) != len(sections)
            or len(_find(doctree, nodes.section)) != len(sections)):
        titles = ', '.join(repr(node[0].astext()) for node in _find(doctree, nodes.section))
        errors.add(source, f'docutils found the sections [{titles}], but the document must have'
                   f' these sections: {keys}. {CANNOT_CONVERT}.')
        return False
    ok = True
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
            if doctree_signature(item.children) != markdown_signature(note.blocks, entry.prefix):
                errors.add(entry.path, f'{entry.location}: {CANNOT_CONVERT}: docutils reads a'
                           ' different text or structure. Simplify the markup of the note.')
                ok = False
                continue
            urls = [ref['refuri'] for ref in _find(item, nodes.reference) if 'refuri' in ref]
            if not _is_subsequence(markdown_urls(note.blocks), urls):
                errors.add(entry.path, f'{entry.location}: {CANNOT_CONVERT}: docutils reads'
                           ' different link URLs. Simplify the links of the note.')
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


def validate(paths, errors, sections):
    """Validate the note files, the directories and the set of note files.

    "sections" is the SectionList for the note files. A directory must not
    have a merged note file. A merged note file with the name vX.Y.Z.yaml
    must have the version vX.Y.Z. Return the valid note files in the sort
    order of their file names.
    """
    notes = []
    for path, in_directory in find_note_files(paths, errors):
        # The name vX.Y.Z.yaml of a merged note file gives its version. The
        # name of a note file has no rule.
        version = None
        if not in_directory and RELEASE_FILE_RE.fullmatch(Path(path).name):
            version = Path(path).name[:-len('.yaml')]
        note = read_note(path, errors, sections, 'note' if in_directory else 'any', version)
        if note is not None:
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
    example "text [1]". The section "Links" at the end gives the URL of each
    number. The numbers start at 1 in the order of the first use of each
    URL. Use a new writer for each document.
    """

    LITERAL_INDENT = '    '
    SKIPPED = INVISIBLE

    def __init__(self):
        # The number of each URL, in the order of the first use.
        self.links = {}

    def write(self, doctree):
        lines = self.blocks(doctree.children)
        if self.links:
            lines.extend(['', LINKS_TITLE, '-' * len(LINKS_TITLE), ''])
            lines.extend(f'[{number}] {uri}' for uri, number in self.links.items())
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
        if not uri:
            return text
        if text in (uri, uri[len('mailto:'):] if uri.startswith('mailto:') else uri):
            return text
        number = self.links.setdefault(uri, len(self.links) + 1)
        return f'{text} [{number}]'


def md_escape(text):
    """Escape each ASCII punctuation character of a plain text for Markdown."""
    return re.sub(r'([!-/:-@\[-`{-~])', r'\\\1', text)


def format_markdown(document):
    """Return the compiled Markdown document.

    The text of each note is the text of the author. The script removes
    only the white space at the end of the lines that are not in a code
    block.
    """
    lines = []
    for _, title, entries in document.sections:
        if lines:
            lines.append('')
        lines.append('## ' + md_escape(title))
        for entry in entries:
            note = entry.note
            text = [line if i in note.code_lines else line.rstrip()
                    for i, line in enumerate(note.text.split('\n'))]
            first = text[0]
            if entry.prefix is not None:
                first = f'**{md_escape(entry.prefix)}:** {first}'
            lines.append('')
            lines.append('* ' + first)
            lines.extend('  ' + line if line else '' for line in text[1:])
    return '\n'.join(lines) + '\n' if lines else ''


def format_document(document, fmt):
    """Return the document in the format "rst", "md", "html" or "text"."""
    if fmt == 'rst' or not document.text:
        return document.text
    if fmt == 'md':
        return format_markdown(document)
    overrides = _docutils_settings()
    if fmt == 'html':
        # Give a writer object. Each docutils version accepts it.
        writer = docutils.writers.get_writer_class('html5')()
        parts = docutils.core.publish_parts(
            document.text, writer=writer, settings_overrides=overrides)
        fragment = parts['fragment'].strip()
        return fragment + '\n' if fragment else ''
    doctree = docutils.core.publish_doctree(document.text, settings_overrides=overrides)
    return TextWriter().write(doctree)


# --------------------------------------------------------------------------
# The merged note file
# --------------------------------------------------------------------------

def _merged_sections(notes):
    """Return the sections of the merged note file as a list of (key, title, notes)."""
    result = []
    for key in sorted({key for note in notes for key in note.sections}):
        items = []
        for note in notes:
            section = note.sections.get(key)
            if section is not None:
                items.extend(section.notes)
        result.append((key, section_title(key, notes), items))
    return result


def merged_note_file(notes, version):
    """Return the text of the merged note file of a release.

    Raise NoteError if the text does not give the same notes again.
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
    sections = {}
    for key, title, items in expected:
        sections[key] = {
            'name': title,
            'notes': [{'highlight': True, 'text': item.text + '\n'} if item.highlight
                      else item.text + '\n' for item in items],
        }
    data = {'release-notes': {'version': version, 'section': sections}}
    text = (f'# generate-release-doc.py release {version} made this file.\n'
            f'# It has the release notes of {version} in their source format.\n'
            + yaml.dump(data, Dumper=Dumper, sort_keys=False, allow_unicode=True,
                        default_flow_style=False, width=2 ** 31 - 1))

    # Read the text again. It must give the same version, titles and notes.
    again = _merged_sections([parse_note(None, load_yaml(text), version=version)])

    def summary(sections):
        return [(key, title, [(item.text, item.highlight) for item in items])
                for key, title, items in sections]

    if summary(again) != summary(expected):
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


def compile_release(path, errors, version=None):
    """Validate one merged note file and return its rst document.

    With "version", the version of the file must be equal. Report each
    problem with errors.add(), and return None after an error.
    """
    note = read_note(Path(path), errors, None, 'merged', version)
    if note is None:
        return None
    return compile_document([note]).text


def release_files(release_dir, errors):
    """Return a list of tuples (version, path) for the merged note files of a
    release directory, the newest release first. Report each entry that is
    not a merged note file with the name vX.Y.Z.yaml.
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
            errors.add(entry, 'unexpected entry: a release directory has only regular files'
                       ' with the name vX.Y.Z.yaml, the merged note files of the releases')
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
    "generate" makes it: "Highlights" first, then the component sections.
    If "next_dir" has no note, the document is NEXT_EMPTY.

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
    title has a line of "=" below it. The section titles in a part have a
    line of "-". With next_dir=None, the function does not read note files.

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


def check_command(args):
    errors = Errors()
    sections = SectionList(args.sections)
    # Validate the section list also when there is no note file.
    sections.titles(errors)
    paths = args.paths or [DEFAULT_NEXT_DIR]
    notes = validate(paths, errors, sections)
    if errors.count:
        return _report_errors(errors)
    print(f'OK: {_plural(len(notes), "note file")} valid.')
    return 0


def generate_command(args):
    errors = Errors()
    notes = validate([args.source], errors, SectionList(args.sections))
    if errors.count:
        return _report_errors(errors)
    # Make the complete output before the script opens the output file. Thus
    # an error does not damage a file that exists.
    try:
        output = format_document(compile_document(notes), args.format).encode('utf-8')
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


def release_command(args):
    errors = Errors()
    source_dir = Path(args.source_dir)
    release_dir = Path(args.release_dir)
    notes = _validate_dir(source_dir, errors, SectionList(args.sections))
    if errors.count:
        return _report_errors(errors)

    problem = _directory_error(release_dir)
    if problem is not None:
        errors.add(release_dir, problem)
        return 1
    # A second run after a complete release finds no note file. It must
    # succeed, so that a pipeline can run the step again.
    if not notes:
        print(f'No note files in {source_dir}. Wrote no release file.')
        return 0
    merged = release_dir / f'{args.version}.yaml'
    exists = _target_exists(merged, errors)
    if exists is None:
        return 1
    if exists:
        errors.add(merged, f'the release file of {args.version} exists already')
        return 1

    try:
        data = merged_note_file(notes, args.version).encode('utf-8')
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
    print(f'Deleted {_plural(len(notes), "note file")} from {source_dir}.')
    print(f'Add the changes to git, for example: git add -A {release_dir} {source_dir}')
    return 0


class GitError(Exception):
    """A git command failed. The message tells what to do."""


def run_git(repository, *args):
    """Run git in the repository with the arguments. Return the CompletedProcess.

    The output is bytes. Raise GitError if git is not installed.
    """
    command = ['git', '-C', str(repository)] + list(args)
    try:
        return subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, check=False)
    except FileNotFoundError:
        raise GitError('git is not installed, or it is not in PATH. Install git.') from None
    except OSError as e:
        raise GitError(f'cannot run git: {os_error_text(e)}') from None


def _git_message(result):
    return ' '.join(result.stderr.decode('utf-8', 'replace').split())


def read_tag_file(repository, version):
    """Return the bytes of ReleaseNotes/release/VERSION.yaml in the tag VERSION.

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
    name = f'ReleaseNotes/release/{version}.yaml'
    result = run_git(repository, 'show', f'{commit}:{name}')
    if result.returncode != 0:
        raise GitError(f'the tag {version} has no file {name}. The release had no release'
                       ' notes, or its pipeline did not run "generate-release-doc.py release".')
    return result.stdout


def import_command(args):
    errors = Errors()
    version = args.version
    repository = Path(args.repository)
    release_dir = Path(args.release_dir)
    problem = _directory_error(release_dir)
    if problem is not None:
        errors.add(release_dir, problem)
        return 1
    try:
        data = read_tag_file(repository, version)
    except GitError as e:
        errors.add(repository, str(e))
        return 1

    source = f'{version}:ReleaseNotes/release/{version}.yaml'
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError as e:
        errors.add(source, f'cannot read the file: {e}')
        return 1
    if parse_note_text(source, text, errors, None, 'merged', version) is None:
        return _report_errors(errors)

    target = release_dir / f'{version}.yaml'
    exists = _target_exists(target, errors)
    if exists is None:
        return 1
    if exists:
        try:
            status = path_status(target)
            regular = status is not None and stat.S_ISREG(status.st_mode)
            same = regular and target.read_bytes() == data
        except OSError as e:
            errors.add(target, f'cannot read the file: {os_error_text(e)}')
            return 1
        if not regular:
            errors.add(target, 'the path exists already, and it is not a regular file, for'
                       ' example a symbolic link or a directory. Remove it.')
            return 1
        if same:
            print(f'The file {target} exists already, with the same content as in the tag'
                  f' {version}.')
            return 0
        errors.add(target, f'the file exists already, with a content different from the'
                   f' file in the tag {version}. Remove the file, or check the tag.')
        return 1
    if not write_new_file(target, data, errors):
        return 1
    print(f'Wrote the merged note file {target} from the tag {version}.')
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


def make_parser():
    parser = argparse.ArgumentParser(
        description='Check and compile the release note files of Ceph.')
    subparsers = parser.add_subparsers(dest='command', metavar='COMMAND')
    subparsers.required = True

    check = subparsers.add_parser(
        'check', help='validate the section list and note files',
        description='Validate the section list, the note files, the directories and the set'
        ' of all note files.')
    check.add_argument(
        'paths', nargs='*', metavar='PATH',
        help='a note file, a merged note file of a release, or a directory of note files'
        f' (default: {DEFAULT_NEXT_DIR})')
    _add_sections_option(check)
    check.set_defaults(func=check_command)

    generate = subparsers.add_parser(
        'generate', help='compile the note files into one document',
        description='Validate the note files and write the compiled document.')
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
    _add_sections_option(generate)
    generate.set_defaults(func=generate_command)

    release = subparsers.add_parser(
        'release', help='write the merged note file and delete the note files',
        description='Write the merged note file RELEASE_DIR/VERSION.yaml, then delete the'
        ' note files. The command does not start git.')
    release.add_argument(
        'version', type=version_type, metavar='VERSION',
        help='the release version, for example v20.2.0')
    release.add_argument(
        '--source-dir', default=DEFAULT_NEXT_DIR, metavar='DIR',
        help=f'the directory of the note files (default: {DEFAULT_NEXT_DIR})')
    release.add_argument(
        '--release-dir', default=DEFAULT_RELEASE_DIR, metavar='DIR',
        help=f'the directory of the release files (default: {DEFAULT_RELEASE_DIR})')
    _add_sections_option(release)
    release.set_defaults(func=release_command)

    import_ = subparsers.add_parser(
        'import', help='copy the merged note file of a release from its git tag',
        description='Copy ReleaseNotes/release/VERSION.yaml from the git tag VERSION to'
        ' RELEASE_DIR/VERSION.yaml. The command validates the file first. It does not'
        ' change the note files.')
    import_.add_argument(
        'version', type=version_type, metavar='VERSION',
        help='the release version and its tag, for example v20.2.0')
    import_.add_argument(
        '--repository', default=DEFAULT_REPOSITORY, metavar='DIR',
        help=f'the git repository with the tag (default: {DEFAULT_REPOSITORY})')
    import_.add_argument(
        '--release-dir', default=DEFAULT_RELEASE_DIR, metavar='DIR',
        help=f'the directory of the release files (default: {DEFAULT_RELEASE_DIR})')
    import_.set_defaults(func=import_command)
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
