#!/usr/bin/env python3
"""Sort the failures in a Sphinx linkcheck output.json.

Links that are gone (404 or 410, a missing anchor, a host that doesn't
exist, or a malformed URL) fail the run.  The other failures, such as 403s
from sites that refuse bots, server errors, timeouts, and DNS lookups that
fail for another reason, are often temporary, so they are listed for a person
to check but don't fail it.

Usage: linkcheck-report.py OUTPUT_JSON
"""

import json
import re
import sys

# A host that doesn't exist is EAI_NONAME ([Errno -2]).  Other lookup
# failures, such as EAI_AGAIN when the runner's resolver is down, aren't
# matched.  requests reports a URL it can't parse, such as one with a
# nonnumeric port, as "Failed to parse:".
GONE = re.compile(r"^(404|410) |Anchor '.*' not found|"
                  r"\[Errno -2\] Name or service not known|"
                  r"Invalid URL|Failed to parse:")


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
    if len(sys.argv) != 2:
        sys.exit("Usage: linkcheck-report.py OUTPUT_JSON")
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
    return 1 if gone else 0


if __name__ == '__main__':
    sys.exit(main())
