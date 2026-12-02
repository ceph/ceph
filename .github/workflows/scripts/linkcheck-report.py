#!/usr/bin/env python3
"""Sort the failures in a Sphinx linkcheck output.json.

Links that are gone (404 or 410, a missing anchor, a host that doesn't
resolve, or a malformed URL) fail the run.  The other failures, such as 403s
from sites that refuse bots, server errors, and timeouts, are often temporary,
so they are listed for a person to check but don't fail it.

Usage: linkcheck-report.py OUTPUT_JSON [SUMMARY_MD]
"""

import json
import re
import sys

GONE = re.compile(r"^(404|410) |Anchor '.*' not found|NameResolutionError|"
                  r"Failed to resolve|Invalid URL")


def is_gone(info):
    # A local target that doesn't exist comes back with no message.
    return not info or GONE.search(info) is not None


def section(title, rows):
    lines = [f'## {title}: {len(rows)}', '']
    for r in rows:
        lines.append(f"- doc/{r['filename']}:{r['lineno']} `{r['uri']}`: "
                     f"{r['info']}")
    return lines + ['']


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__.strip().splitlines()[-1])
    try:
        with open(sys.argv[1]) as f:
            rows = [json.loads(line) for line in f if line.strip()]
    except OSError as e:
        print(f'no linkcheck results: {e}', file=sys.stderr)
        return 2

    failed = [r for r in rows if r['status'] in ('broken', 'timeout')]
    gone = [r for r in failed if is_gone(str(r['info']))]
    check = [r for r in failed if not is_gone(str(r['info']))]

    report = '\n'.join(section('Links that are gone', gone) +
                       section('Links to check by hand', check))
    print(report)
    if len(sys.argv) == 3:
        with open(sys.argv[2], 'a') as f:
            f.write(report + '\n')
    return 1 if gone else 0


if __name__ == '__main__':
    sys.exit(main())
