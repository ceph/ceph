#!/usr/bin/env python3
"""Check changes to the extended feature registry.

src/include/ceph_features_ext.h lists the extended features.  Their
numbers are a contract between every build that will ever talk to
another, so rows may only be added.  This script compares the registry of
a pull request with the registry of the branch it targets:

  check_features_ext.py --old BASE_HEADER --new PR_HEADER [--reference MAIN_HEADER]

It fails if a row was removed, renumbered, renamed, given other peers, or
given another release other than from UNRELEASED; if a new row does not
take the next numbers; or if the registry breaks one of its own rules
(see the header and doc/dev/feature-registry.rst).  --reference names
main's registry, for pull requests to a stable branch: rows that both
list must agree.

  check_features_ext.py --emit-c HEADER

prints the numbers as a plain C header, for the kernel to copy.

  check_features_ext.py --self-test

runs the script's own tests.
"""

import argparse
import re
import sys
import textwrap

BITS_PER_WORD = 64
MAX_WORDS = 64
UNRELEASED = 'UNRELEASED'
PEERS = {'TEST_ONLY', 'CLIENT', 'MON', 'OSD', 'MDS', 'MGR'}

ROW_RE = re.compile(
    r'X\(\s*(?P<bit>\d+)\s*,\s*(?P<name>\w+)\s*,\s*"(?P<str>[^"]*)"\s*,'
    r'\s*(?P<peers>[\w\s|]+?)\s*,\s*(?P<release>\w+)\s*\)'
    r'\s*(?:/\*(?P<comment>.*?)\*/)?')
DEP_RE = re.compile(r'X\(\s*(?P<name>\w+)\s*,\s*(?P<needs>\w+)\s*\)')
BLOCK_RE = re.compile(r'X\(\s*(?P<word>\d+)\s*,\s*"(?P<vendor>[^"]*)"\s*\)')


class Registry:
    def __init__(self, rows=None, deps=None, blocks=None):
        self.rows = rows or []      # dicts, in list order
        self.deps = deps or []      # (name, needs)
        self.blocks = blocks or []  # (word, vendor)

    def by_bit(self):
        return {r['bit']: r for r in self.rows}


def macro_body(text, macro):
    """The body of '#define MACRO(X) ...', continuation lines joined, or
    None if the header does not define it."""
    m = re.search(r'^#define\s+' + macro + r'\(X\)(.*)$', text, re.M)
    if not m:
        return None
    lines = [m.group(1)]
    pos = m.end()
    while lines[-1].rstrip().endswith('\\'):
        lines[-1] = lines[-1].rstrip()[:-1]
        nl = text.find('\n', pos + 1)
        if nl < 0:
            nl = len(text)
        lines.append(text[pos + 1:nl])
        pos = nl
    return '\n'.join(lines)


def parse(text):
    """Parse a registry header; an empty text is an empty registry."""
    reg = Registry()
    if not text:
        return reg
    body = macro_body(text, 'CEPH_FEATURES_EXT_LIST')
    if body is None:
        raise ValueError('no CEPH_FEATURES_EXT_LIST')
    for m in ROW_RE.finditer(body):
        reg.rows.append({
            'bit': int(m.group('bit')),
            'name': m.group('name'),
            'str': m.group('str'),
            'peers': frozenset(p.strip() for p in m.group('peers').split('|')),
            'release': m.group('release'),
            'comment': (m.group('comment') or '').strip(),
        })
    leftover = ROW_RE.sub('', body)
    leftover = re.sub(r'/\*.*?\*/', '', leftover, flags=re.S)
    if 'X(' in leftover:
        raise ValueError('CEPH_FEATURES_EXT_LIST has a row this script '
                         'cannot read: ' + leftover.strip())
    body = macro_body(text, 'CEPH_FEATURES_EXT_DEPS') or ''
    reg.deps = [(m.group('name'), m.group('needs'))
                for m in DEP_RE.finditer(body)]
    body = macro_body(text, 'CEPH_FEATURES_EXT_VENDOR_BLOCKS') or ''
    reg.blocks = [(int(m.group('word')), m.group('vendor'))
                  for m in BLOCK_RE.finditer(body)]
    return reg


def describe(row):
    return '{} ({})'.format(row['name'], row['bit'])


def check_rules(reg):
    """Problems with one registry on its own."""
    errors = []
    block_words = {w for w, _ in reg.blocks}
    names = {}
    strs = {}
    last = None
    for row in reg.rows:
        bit = row['bit']
        if last is not None and bit <= last:
            errors.append('{}: numbers must ascend'.format(describe(row)))
        last = bit
        if bit % BITS_PER_WORD == BITS_PER_WORD - 1:
            errors.append('{}: is a GREASE number'.format(describe(row)))
        if bit >= BITS_PER_WORD * MAX_WORDS:
            errors.append('{}: is beyond the numbers peers decode'.format(
                describe(row)))
        if bit // BITS_PER_WORD in block_words:
            errors.append('{}: is in a vendor block'.format(describe(row)))
        if not re.fullmatch(r'[A-Z][A-Z0-9_]*', row['name']):
            errors.append('{}: NAME must be upper case'.format(describe(row)))
        if row['str'] != row['name'].lower():
            errors.append('{}: "name" must be NAME in lower case, "{}"'.format(
                describe(row), row['name'].lower()))
        if row['name'] in names:
            errors.append('{}: NAME is used by number {}'.format(
                describe(row), names[row['name']]))
        names[row['name']] = bit
        if row['str'] in strs:
            errors.append('{}: "name" is used by number {}'.format(
                describe(row), strs[row['str']]))
        strs[row['str']] = bit
        unknown = row['peers'] - PEERS
        if unknown:
            errors.append('{}: unknown peers {}'.format(
                describe(row), ', '.join(sorted(unknown))))
        if 'TEST_ONLY' in row['peers'] and len(row['peers']) > 1:
            errors.append('{}: TEST_ONLY goes alone'.format(describe(row)))
        if not row['comment']:
            errors.append('{}: needs a comment stating its contract'.format(
                describe(row)))
    for name, needs in reg.deps:
        for n in (name, needs):
            if n not in names:
                errors.append('dependency {} on {}: no feature {}'.format(
                    name, needs, n))
    words = [w for w, _ in reg.blocks]
    for w in words:
        if words.count(w) > 1:
            errors.append('vendor block {} is listed twice'.format(w))
        if w >= MAX_WORDS:
            errors.append('vendor block {} is beyond the numbers peers '
                          'decode'.format(w))
    return sorted(set(errors))


def check_change(old, new):
    """Problems with changing registry @old into @new."""
    errors = []
    new_bits = new.by_bit()
    for o in old.rows:
        n = new_bits.get(o['bit'])
        if n is None:
            errors.append('{}: was removed; rows are never removed (rebase '
                          'if another pull request took it)'.format(
                              describe(o)))
            continue
        for key, what in (('name', 'NAME'), ('str', '"name"'),
                          ('peers', 'peers')):
            if o[key] != n[key]:
                errors.append('{}: {} changed from {} to {}'.format(
                    describe(o), what, show(o[key]), show(n[key])))
        if o['release'] != n['release'] and o['release'] != UNRELEASED:
            errors.append('{}: release changed from {} to {}; only an '
                          'UNRELEASED row takes a release (a backport '
                          'moves a feature in include/ceph_release_local.h)'
                          .format(describe(o), o['release'], n['release']))
    old_bits = {o['bit'] for o in old.rows}
    top = max(old_bits, default=-1)
    for n in new.rows:
        if n['bit'] not in old_bits and n['bit'] < top:
            errors.append('{}: new rows take numbers after {}, the last '
                          'one allocated'.format(describe(n), top))
    for dep in old.deps:
        if dep not in new.deps:
            errors.append('dependency {} on {} was removed'.format(*dep))
    for block in old.blocks:
        if block not in new.blocks:
            errors.append('vendor block {} ("{}") was removed or changed'
                          .format(*block))
    return errors


def check_reference(ref, new):
    """Rows that @new shares with main's registry @ref must agree."""
    errors = []
    ref_bits = ref.by_bit()
    for n in new.rows:
        r = ref_bits.get(n['bit'])
        if r is None:
            errors.append('{}: main has no row {}; reserve numbers on main '
                          'first'.format(describe(n), n['bit']))
            continue
        for key, what in (('name', 'NAME'), ('str', '"name"'),
                          ('peers', 'peers')):
            if r[key] != n[key]:
                errors.append('{}: {} is {} on main'.format(
                    describe(n), what, show(r[key])))
    return errors


def show(v):
    if isinstance(v, frozenset):
        return ' | '.join(sorted(v))
    return str(v)


def emit_c(reg, out):
    out.write('/* Generated from src/include/ceph_features_ext.h by '
              'src/script/check_features_ext.py --emit-c.\n'
              ' * Copy it; do not edit it. */\n')
    for row in reg.rows:
        out.write('#define CEPH_FEATURE_EXT_{} {}\n'.format(
            row['name'], row['bit']))


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except FileNotFoundError:
        return ''


def header(rows, deps='', blocks=''):
    def lines(macro, body):
        body = textwrap.dedent(body).strip('\n')
        if not body:
            return '#define {}(X)\n'.format(macro)
        return '#define {}(X) \\\n'.format(macro) + ' \\\n'.join(
            '  ' + line for line in body.split('\n')) + '\n'
    return (lines('CEPH_FEATURES_EXT_LIST', rows) + '\n' +
            lines('CEPH_FEATURES_EXT_DEPS', deps) + '\n' +
            lines('CEPH_FEATURES_EXT_VENDOR_BLOCKS', blocks))


def self_test():
    base = header('''
        X(0, DEV_TEST_A, "dev_test_a", TEST_ONLY, vampire) /* tests */
        X(1, EXAMPLE_A, "example_a", CLIENT | OSD, w) /* tracker 1 */
        X(2, EXAMPLE_B, "example_b", OSD, UNRELEASED) /* PR 2 */
    ''', 'X(EXAMPLE_B, EXAMPLE_A)', 'X(63, "acme") /* acme */')
    cases = [
        ('unchanged', base, base, []),
        ('add a row', base, base.replace(
            'UNRELEASED) /* PR 2 */',
            'UNRELEASED) /* PR 2 */ \\\n'
            '  X(3, EXAMPLE_C, "example_c", MON, UNRELEASED) /* PR 3 */'), []),
        ('release a reservation', base, base.replace(
            'OSD, UNRELEASED)', 'OSD, w)'), []),
        ('change a release', base, base.replace(
            'CLIENT | OSD, w)', 'CLIENT | OSD, x)'),
         ['release changed from w to x']),
        ('remove a row', base, base.replace(
            'X(2, EXAMPLE_B, "example_b", OSD, UNRELEASED) /* PR 2 */', ''),
         ['EXAMPLE_B (2): was removed', 'no feature EXAMPLE_B']),
        ('rename a row', base, base.replace('EXAMPLE_A, "example_a"',
                                            'EXAMPLE_Z, "example_z"'),
         ['NAME changed from EXAMPLE_A to EXAMPLE_Z',
          '"name" changed from example_a to example_z',
          'no feature EXAMPLE_A']),
        ('change peers', base, base.replace('CLIENT | OSD', 'OSD | CLIENT'),
         []),
        ('add a peer', base, base.replace('CLIENT | OSD', 'CLIENT | OSD | MON'),
         ['peers changed from CLIENT | OSD to CLIENT | MON | OSD']),
        ('renumber', base, base.replace('X(2, EXAMPLE_B', 'X(3, EXAMPLE_B'),
         ['EXAMPLE_B (2): was removed']),
        ('take a lower number', header('''
            X(0, DEV_TEST_A, "dev_test_a", TEST_ONLY, vampire) /* tests */
            X(5, EXAMPLE_A, "example_a", OSD, w) /* t */
        '''), header('''
            X(0, DEV_TEST_A, "dev_test_a", TEST_ONLY, vampire) /* tests */
            X(3, EXAMPLE_B, "example_b", OSD, w) /* t */
            X(5, EXAMPLE_A, "example_a", OSD, w) /* t */
        '''), ['new rows take numbers after 5']),
        ('GREASE number', base, base.replace(
            'UNRELEASED) /* PR 2 */',
            'UNRELEASED) /* PR 2 */ \\\n'
            '  X(127, EXAMPLE_C, "example_c", MON, UNRELEASED) /* PR 3 */'),
         ['is a GREASE number']),
        ('vendor block number', base, base.replace(
            'UNRELEASED) /* PR 2 */',
            'UNRELEASED) /* PR 2 */ \\\n'
            '  X(4032, EXAMPLE_C, "example_c", MON, UNRELEASED) /* PR 3 */'),
         ['is in a vendor block']),
        ('no contract', base, base.replace(' /* PR 2 */', ''),
         ['needs a comment']),
        ('name case', base, base.replace('"example_b"', '"exampleb"'),
         ['"name" must be NAME in lower case',
          '"name" changed from example_b to exampleb']),
        ('unknown peer', base, base.replace('OSD, UNRELEASED',
                                            'RGW, UNRELEASED'),
         ['unknown peers RGW', 'peers changed']),
        ('remove a dependency', base, base.replace(
            'X(EXAMPLE_B, EXAMPLE_A)', ''),
         ['dependency EXAMPLE_B on EXAMPLE_A was removed']),
        ('remove a vendor block', base, base.replace(
            'X(63, "acme") /* acme */', ''),
         ['vendor block 63 ("acme") was removed']),
        ('new registry', '', base, []),
    ]
    failed = 0
    for what, old_text, new_text, expect in cases:
        new = parse(new_text)
        errors = check_rules(new) + check_change(parse(old_text), new)
        ok = len(errors) == len(expect) and all(
            any(e in err for err in errors) for e in expect)
        if not ok:
            failed += 1
            print('FAIL {}: expected {}, got {}'.format(what, expect, errors))
    ref = parse(base)
    stable = parse(header('''
        X(0, DEV_TEST_A, "dev_test_a", TEST_ONLY, vampire) /* tests */
        X(1, EXAMPLE_A, "example_a", CLIENT, w) /* tracker 1 */
        X(9, EXAMPLE_Q, "example_q", OSD, w) /* t */
    '''))
    errors = check_reference(ref, stable)
    if not (len(errors) == 2 and 'peers is CLIENT | OSD on main' in errors[0]
            and 'main has no row 9' in errors[1]):
        failed += 1
        print('FAIL reference: got {}'.format(errors))
    try:
        parse(header('X(1, BAD, "bad")'))
        failed += 1
        print('FAIL unreadable row: no error')
    except ValueError:
        pass
    print('{} failed'.format(failed) if failed else 'all passed')
    return 1 if failed else 0


def main():
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument('--old', help="the target branch's registry header")
    p.add_argument('--new', help="the pull request's registry header")
    p.add_argument('--reference', help="main's registry header")
    p.add_argument('--emit-c', metavar='HEADER',
                   help='print the numbers as a C header')
    p.add_argument('--self-test', action='store_true')
    args = p.parse_args()
    if args.self_test:
        return self_test()
    if args.emit_c:
        emit_c(parse(read(args.emit_c)), sys.stdout)
        return 0
    if not args.new:
        p.error('--new is required')
    new = parse(read(args.new))
    errors = check_rules(new)
    if args.old:
        errors += check_change(parse(read(args.old)), new)
    if args.reference:
        errors += check_reference(parse(read(args.reference)), new)
    for e in errors:
        print('error: ' + e)
    if errors:
        print('See doc/dev/feature-registry.rst.')
        return 1
    print('The extended feature registry is consistent ({} rows).'.format(
        len(new.rows)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
