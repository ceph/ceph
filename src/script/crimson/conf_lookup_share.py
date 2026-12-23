#!/usr/bin/env python3
"""
conf_lookup_share.py - what share of a crimson-osd profile is spent reading
configuration options by name, and on behalf of which call sites.

Reads the output of 'perf script' (a file, or stdin), e.g.:

  perf record -g -p $(pidof crimson-osd) -- sleep 60
  perf script --inline > osd.perf.txt
  conf_lookup_share.py osd.perf.txt

A sample is a "config lookup" sample if its stack has a frame matching
--lookup-re. Such a sample is charged to the call site that is nearest to
the lookup in the stack (or, with --direct, to the call site that is the
lookup's immediate caller). The shares are of all the samples in the input.

Some of the call sites are small functions that are usually inlined. Unless
'perf script' is able to show inlined frames (--inline, with debug info),
their samples end up as "(other callers)"; --callers lists who those are, so
that a --site can be added for them.
"""

import argparse
import collections
import re
import sys

LOOKUP_RE = (r'md_config_t::(get_val_generic|_get_val|get_val<)'
             r'|ConfigProxy::get_val'
             r'|crimson::common::get_conf<')

# label, option(s) read there, a regex for the call site's frame
SITES = [
    ('PG::get_target_pg_log_entries',
     'osd_{target,min,max}_pg_log_entries*',
     r'PG::get_target_pg_log_entries'),
    ('ObjectDataHandler ctor',
     'seastore_data_delta_based_overwrite',
     r'ObjectDataHandler::ObjectDataHandler'),
    ('get_failsafe_full_ratio',
     'osd_failsafe_full_ratio',
     r'get_failsafe_full_ratio'),
    ('IOHandler::sweep_out_pending_msgs_to_sent',
     'crimson_osd_max_send_buffers',
     r'IOHandler::sweep_out_pending_msgs_to_sent'),
    ('SeaStore::get_max_object_size',
     'seastore_default_max_object_size',
     r'SeaStore::get_max_object_size'),
    ('PGBackend::write & co.',
     'osd_skip_data_digest',
     r'PGBackend::(_writefull|write|write_same|append)\b'),
    ('SeaStore::Shard::_debug_*',
     'seastore_debug_inject_read_err',
     r'SeaStore::Shard::_debug_(data_eio|mdata_eio|obj_on_delete)'),
]

OTHER = '(other callers)'

# "  7f12a3b4c5d6 symbol+0x1a (/path/to/dso)", or an inlined frame, which
# may lack the address and the dso
FRAME_RE = re.compile(r'^\s+(?:[0-9a-f]+\s+)?(.*?)(?:\s+\((?:[^()]|\([^()]*\))*\))?\s*$')
OFFSET_RE = re.compile(r'\+0x[0-9a-f]+$')
# "comm pid [cpu] time: period event:"
PERIOD_RE = re.compile(r':\s+(\d+)\s+\S+:\s*$')


def parse_samples(lines):
    """yield (weight, [frames, innermost first]) per sample"""
    period = None
    frames = []
    in_sample = False
    for line in lines:
        if not line.strip():
            if in_sample:
                yield period, frames
            in_sample = False
            frames = []
            period = None
            continue
        if line.startswith('#'):
            continue
        if not line[0].isspace():
            # a sample's header line
            if in_sample:
                yield period, frames
                frames = []
            in_sample = True
            m = PERIOD_RE.search(line)
            period = int(m.group(1)) if m else None
            continue
        if in_sample:
            m = FRAME_RE.match(line)
            if m:
                frames.append(OFFSET_RE.sub('', m.group(1)))
    if in_sample:
        yield period, frames


def main():
    ap = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('perf_script', nargs='?',
                    help="output of 'perf script' (default: stdin)")
    ap.add_argument('--lookup-re', default=LOOKUP_RE,
                    help='regex for a config lookup frame')
    ap.add_argument('--site', action='append', default=[],
                    metavar='LABEL=REGEX',
                    help='an additional call site (may be repeated)')
    ap.add_argument('--direct', action='store_true',
                    help="charge a call site only if it is the lookup's "
                         "immediate caller")
    ap.add_argument('--period', action='store_true',
                    help='weigh the samples by their period, instead of '
                         'counting them')
    ap.add_argument('--comm', metavar='REGEX',
                    help='only consider samples whose header line matches, '
                         'e.g. the command name')
    ap.add_argument('--callers', type=int, default=0, metavar='N',
                    help="list the top N immediate callers of the lookups "
                         "charged to '%s'" % OTHER)
    args = ap.parse_args()

    sites = [(label, opts, re.compile(rx)) for label, opts, rx in SITES]
    for s in args.site:
        label, sep, rx = s.partition('=')
        if not sep:
            ap.error("--site expects LABEL=REGEX, got '%s'" % s)
        sites.append((label, '', re.compile(rx)))
    lookup_re = re.compile(args.lookup_re)
    comm_re = re.compile(args.comm) if args.comm else None

    inf = open(args.perf_script, errors='replace') if args.perf_script \
        else sys.stdin

    if comm_re:
        # filter on the header lines: drop the samples that don't match
        def filtered(lines):
            keep = True
            for line in lines:
                if line.strip() and not line[0].isspace() \
                   and not line.startswith('#'):
                    keep = bool(comm_re.search(line))
                if keep or not line.strip():
                    yield line
        inf = filtered(inf)

    total = 0
    lookups = 0
    per_site = collections.Counter()
    other_callers = collections.Counter()

    for period, frames in parse_samples(inf):
        w = (period or 1) if args.period else 1
        total += w
        # the outermost lookup frame
        idx = -1
        for i, f in enumerate(frames):
            if lookup_re.search(f):
                idx = i
        if idx < 0:
            continue
        lookups += w
        callers = frames[idx + 1:]
        candidates = callers[:1] if args.direct else callers
        charged = OTHER
        for f in candidates:
            hit = next((label for label, _, rx in sites if rx.search(f)),
                       None)
            if hit:
                charged = hit
                break
        per_site[charged] += w
        if charged == OTHER:
            other_callers[callers[0] if callers else '(no caller)'] += w

    if not total:
        sys.exit('no samples found in the input')

    def pct(n):
        return 100.0 * n / total

    unit = 'period' if args.period else 'samples'
    print('%-44s %-38s %12s %8s' % ('call site', 'option(s)', unit, 'share'))
    print('-' * 105)
    in_sites = 0
    for label, opts, _ in sites:
        n = per_site[label]
        in_sites += n
        print('%-44s %-38s %12d %7.2f%%' % (label, opts, n, pct(n)))
    print('-' * 105)
    print('%-44s %-38s %12d %7.2f%%' %
          ('total, the call sites above', '', in_sites, pct(in_sites)))
    print('%-44s %-38s %12d %7.2f%%' %
          (OTHER, '', per_site[OTHER], pct(per_site[OTHER])))
    print('%-44s %-38s %12d %7.2f%%' %
          ('total, all config lookups', '', lookups, pct(lookups)))
    print('%-44s %-38s %12d' % ('all samples', '', total))

    if args.callers:
        print("\ntop immediate callers charged to '%s':" % OTHER)
        for f, n in other_callers.most_common(args.callers):
            print('  %7.2f%%  %s' % (pct(n), f))


if __name__ == '__main__':
    main()
