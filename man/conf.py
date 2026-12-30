import os
import sys

project = u'Ceph'
copyright = u'2010-2014, Inktank Storage, Inc. and contributors. Licensed under Creative Commons Attribution Share Alike 3.0 (CC-BY-SA-3.0)'
version = 'dev'
release = 'dev'

exclude_patterns = ['**/.#*', '**/*~']

# The extension ceph_release_notes gives the directive of ceph-news(7).
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                'doc', '_ext'))
extensions = ['ceph_release_notes']
# The build sets this tag if WITH_CEPH_NEWS is OFF, for a distribution
# without markdown-it-py, which the extension needs.
without_ceph_news = tags.has('no_ceph_news')
if without_ceph_news:
    extensions = []
    exclude_patterns.append('7/ceph-news.rst')
# Show the target URL of each link. Without this setting, an old Sphinx
# writes only the text of a link.
man_show_urls = True


def _get_description(fname, base):
    with open(fname) as f:
        one = None
        while True:
            line = f.readline().rstrip('\n')
            if not line:
                continue
            if line.startswith(':') and line.endswith(':'):
                continue
            if line.startswith('.. '):
                continue
            one = line
            break
        two = f.readline().rstrip('\n')
        three = f.readline().rstrip('\n')
        assert one == three
        assert all(c=='=' for c in one)
        name, description = two.split('--', 1)
        assert name.strip() == base
        return description.strip()


def _get_manpages():
    src_dir = os.path.dirname(__file__)
    top_srcdir = os.path.dirname(src_dir)
    man_dir = os.path.join(top_srcdir, 'doc', 'man')
    sections = os.listdir(man_dir)
    for section in sections:
        section_dir = os.path.join(man_dir, section)
        if not os.path.isdir(section_dir):
            continue
        for filename in os.listdir(section_dir):
            base, ext = os.path.splitext(filename)
            if ext != '.rst':
                continue
            if base == 'index':
                continue
            if without_ceph_news and base == 'ceph-news':
                continue
            path = os.path.join(section_dir, filename)
            try:
                description = _get_description(path, base)
            except UnicodeDecodeError as e:
                print(f"unable to decode {path}", file=sys.stderr)
                raise e
            yield (
                os.path.join(section, base),
                base,
                description,
                '',
                section,
                )

man_pages = list(_get_manpages())
# sphinx warns if no toc is found, so feed it with a random file
# which is also rendered in this run.
master_doc = '8/ceph'
