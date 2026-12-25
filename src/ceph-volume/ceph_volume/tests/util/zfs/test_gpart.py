"""
Tests for the FreeBSD gpart parsers.

The fixture holds verbatim values from `gpart --libxo json list` on a
FreeBSD host: one GPT disk, and a malloc-backed md with an MBR table
whose first slice carries a BSD disklabel of its own.  That nested
layout is the interesting one -- it is a geom in its own right, and its
partition indexes cannot be read off the device names, md0s1d being
index 4 because the BSD scheme reserves c.

gpart prints this as one long line and also prints efimedia, rawtype,
length, offset, start and end, which the parser ignores; both are left
out here so the fixture can be read.
"""
from unittest.mock import patch

from ceph_volume.util.zfs import gpart


GPART_JSON = """\
{
  "__version": "1",
  "PART": [
    {
      "name": "da4",
      "state": "OK",
      "entries": "128",
      "scheme": "GPT",
      "providers": [
        {
          "name": "da4p1",
          "mediasize": 524288,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "label": "gptboot0",
          "rawuuid": "f9f2c86f-a85e-11f1-a457-ac1f6b494360",
          "type": "freebsd-boot",
          "index": "1"
        },
        {
          "name": "da4p2",
          "mediasize": 34359738368,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "label": "swap0",
          "rawuuid": "fa0ebe8a-a85e-11f1-a457-ac1f6b494360",
          "type": "freebsd-swap",
          "index": "2"
        },
        {
          "name": "da4p3",
          "mediasize": 1966038056960,
          "sectorsize": 512,
          "mode": "r1w1e2",
          "label": "zfs0",
          "rawuuid": "fa257269-a85e-11f1-a457-ac1f6b494360",
          "type": "freebsd-zfs",
          "index": "3"
        }
      ]
    },
    {
      "name": "md0",
      "state": "OK",
      "entries": "4",
      "scheme": "MBR",
      "providers": [
        {
          "name": "md0s1",
          "mediasize": 419430400,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "type": "freebsd",
          "index": "1"
        },
        {
          "name": "md0s2",
          "mediasize": 209715200,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "type": "fat32",
          "index": "2"
        },
        {
          "name": "md0s3",
          "mediasize": 419430400,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "type": "freebsd",
          "index": "3"
        }
      ]
    },
    {
      "name": "md0s1",
      "state": "OK",
      "entries": "8",
      "scheme": "BSD",
      "providers": [
        {
          "name": "md0s1a",
          "mediasize": 104857600,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "type": "freebsd-ufs",
          "index": "1"
        },
        {
          "name": "md0s1b",
          "mediasize": 52428800,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "type": "freebsd-swap",
          "index": "2"
        },
        {
          "name": "md0s1d",
          "mediasize": 262144000,
          "sectorsize": 512,
          "mode": "r0w0e0",
          "type": "freebsd-zfs",
          "index": "4"
        }
      ]
    }
  ]
}
"""


def fake_call(command, **kw):
    """Answers the one gpart call the parser makes, nothing else."""
    if command == ['/sbin/gpart', '--libxo', 'json', 'list']:
        return GPART_JSON.splitlines(), [], 0
    return [], ['gpart: unexpected command'], 1


def no_json(command, **kw):
    """A base system without libxo support: gpart rejects the flag."""
    return [], ['gpart: illegal option -- libxo'], 1


class TestGpartListAll:

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_every_table_is_found(self):
        tables = gpart.gpart_list_all()
        assert sorted(tables) == ['da4', 'md0', 'md0s1']

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_schemes(self):
        tables = gpart.gpart_list_all()
        assert tables['da4']['scheme'] == 'GPT'
        assert tables['md0']['scheme'] == 'MBR'
        assert tables['md0s1']['scheme'] == 'BSD'

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_a_nested_table_names_the_geom_it_sits_on(self):
        tables = gpart.gpart_list_all()
        assert tables['md0s1']['parent'] == 'md0'
        assert 'parent' not in tables['md0']
        assert 'parent' not in tables['da4']

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_bsd_partitions_keep_their_letters(self):
        names = [p['name'] for p in gpart.gpart_list_all()['md0s1']['partitions']]
        assert names == ['md0s1a', 'md0s1b', 'md0s1d']

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_the_index_is_read_not_derived(self):
        parts = gpart.gpart_list_all()['md0s1']['partitions']
        assert [p['index'] for p in parts] == ['1', '2', '4']

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_sizes_are_rendered_from_the_byte_count(self):
        parts = gpart.gpart_list_all()['da4']['partitions']
        assert [p['size_human'] for p in parts] == [
            '512.00 KB', '32.00 GB', '1.79 TB']

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_labels_and_uuids_are_kept_where_they_exist(self):
        gpt = gpart.gpart_list_all()['da4']['partitions'][2]
        assert gpt['label'] == 'zfs0'
        assert gpt['rawuuid'] == 'fa257269-a85e-11f1-a457-ac1f6b494360'
        # an MBR slice has neither, and gpart simply leaves the keys out
        mbr = gpart.gpart_list_all()['md0']['partitions'][0]
        assert 'label' not in mbr
        assert 'rawuuid' not in mbr

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_the_open_mode_is_kept(self):
        parts = gpart.gpart_list_all()['da4']['partitions']
        assert parts[2]['mode'] == 'r1w1e2'

    @patch('ceph_volume.util.zfs.gpart.process.call', no_json)
    def test_a_base_system_without_libxo_gives_nothing(self):
        assert gpart.gpart_list_all() == {}

    def test_output_that_is_not_json_gives_nothing(self):
        with patch('ceph_volume.util.zfs.gpart.process.call',
                   lambda *a, **kw: (['=>  63  2097089  md0  MBR'], [], 0)):
            assert gpart.gpart_list_all() == {}


class TestGetPartitions:

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_a_disk_without_a_table_has_none(self):
        assert gpart.get_partitions('da3') == []

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_a_nested_label_follows_its_slice(self):
        names = [p['name'] for p in gpart.get_partitions('md0')]
        assert names == ['md0s1', 'md0s1a', 'md0s1b', 'md0s1d',
                         'md0s2', 'md0s3']

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_nested_partitions_name_their_parent(self):
        parents = dict((p['name'], p.get('parent'))
                       for p in gpart.get_partitions('md0'))
        assert parents['md0s1'] is None
        assert parents['md0s1d'] == 'md0s1'

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_the_shared_table_is_not_modified(self):
        tables = gpart.gpart_list_all()
        gpart.get_partitions('md0', tables=tables)
        assert all('parent' not in p
                   for p in tables['md0s1']['partitions'])


class TestPartIndex:

    def test_the_index_field_is_used(self):
        assert gpart.part_index({'name': 'md0s1d', 'index': '4'}) == 4

    def test_a_missing_index_sorts_first(self):
        assert gpart.part_index({'name': 'md0s1d'}) == 0

    def test_an_empty_index_field_is_ignored(self):
        assert gpart.part_index({'name': 'da4p3', 'index': ''}) == 0


class TestGetGpartInfo:

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_a_partitioned_disk_is_not_empty(self):
        info = gpart.get_gpart_info('da4')
        assert info['scheme'] == 'GPT'
        assert info['has_partitions'] is True
        assert info['empty'] is False
        assert len(info['partitions']) == 3

    @patch('ceph_volume.util.zfs.gpart.process.call', fake_call)
    def test_a_disk_without_a_table_is_empty(self):
        info = gpart.get_gpart_info('da3')
        assert info['scheme'] is None
        assert info['has_partitions'] is False
        assert info['empty'] is True
        assert info['partitions'] == []


class TestDeviceOnDisk:

    def test_gpt_mbr_and_bsd_names_resolve(self):
        assert gpart.device_on_disk('md0s1', 'md0') == 'md0s1'
        assert gpart.device_on_disk('md0s1a', 'md0s1') == 'md0s1a'
        assert gpart.device_on_disk('ada0p3', 'ada0') == 'ada0p3'

    def test_another_disk_does_not_match(self):
        assert gpart.device_on_disk('ada10p1', 'ada1') is None


class TestDeviceOnDiskForms:
    """
    Every name a FreeBSD partitioning scheme can put after the disk
    name, and the forms that must not match.
    """

    def test_the_disk_itself(self):
        assert gpart.device_on_disk('da4', 'da4') == 'da4'

    def test_gpt(self):
        assert gpart.device_on_disk('da4p3', 'da4') == 'da4p3'
        assert gpart.device_on_disk('da4p12', 'da4') == 'da4p12'

    def test_mbr_and_ebr_slices(self):
        assert gpart.device_on_disk('da4s1', 'da4') == 'da4s1'
        assert gpart.device_on_disk('da4s5', 'da4') == 'da4s5'

    def test_a_bsd_label_inside_a_slice(self):
        assert gpart.device_on_disk('da4s1a', 'da4') == 'da4s1a'
        assert gpart.device_on_disk('da4s1t', 'da4') == 'da4s1t'

    def test_a_bsd_label_on_the_raw_disk(self):
        assert gpart.device_on_disk('da4a', 'da4') == 'da4a'

    def test_a_geom_suffix_is_stripped_first(self):
        assert gpart.device_on_disk('da4p3.eli', 'da4') == 'da4p3'

    def test_a_letter_past_t_does_not_match(self):
        # gpart's BSD scheme stops at 20 entries, so u and beyond are
        # not disklabel letters.
        assert gpart.device_on_disk('da4u', 'da4') is None
        assert gpart.device_on_disk('da4s1u', 'da4') is None

    def test_a_scheme_letter_with_no_number(self):
        assert gpart.device_on_disk('da4p', 'da4') is None
        assert gpart.device_on_disk('da4s', 'da4') is None

    def test_another_disk_whose_name_starts_the_same(self):
        assert gpart.device_on_disk('da40', 'da4') is None
        assert gpart.device_on_disk('da40p1', 'da4') is None

    def test_an_unrelated_name(self):
        assert gpart.device_on_disk('ada0p1', 'da4') is None


class TestGetLabelAliases:
    """
    A pool can be created with a name that does not move when FreeBSD
    renumbers the da* devices -- `zpool create tank diskid/DISK-<s>` --
    and `zpool status` then reports its member under that name.  Without
    the mapping, a disk that is in a pool looks free.
    """

    def test_a_serial_becomes_a_diskid_alias(self):
        aliases = gpart.get_label_aliases(
            glabel={}, idents={'da0': 'WD-WMC1T4112479'})
        assert aliases == {'diskid/DISK-WD-WMC1T4112479': 'da0'}

    def test_a_disk_without_a_serial_is_skipped(self):
        # geom reports an empty ident for those, and a bare
        # 'diskid/DISK-' would match every one of them
        aliases = gpart.get_label_aliases(
            glabel={}, idents={'da0': '', 'da1': 'S3Z1NB0K'})
        assert aliases == {'diskid/DISK-S3Z1NB0K': 'da1'}

    def test_glabel_wins_over_the_fallback(self):
        # glabel says what the kernel actually has; this is only the
        # fallback for what it does not list
        aliases = gpart.get_label_aliases(
            glabel={'diskid/DISK-S3Z1NB0K': 'da9'},
            idents={'da1': 'S3Z1NB0K'})
        assert aliases['diskid/DISK-S3Z1NB0K'] == 'da9'

    def test_partition_labels_still_work_alongside(self):
        partitions = [{'name': 'da4p3', 'label': 'zfs0',
                       'rawuuid': 'fa257269-a85e-11f1'}]
        aliases = gpart.get_label_aliases(
            partitions, glabel={}, idents={'da4': 'WD-WMC1T4112479'})
        assert aliases == {
            'gpt/zfs0': 'da4p3',
            'gptid/fa257269-a85e-11f1': 'da4p3',
            'diskid/DISK-WD-WMC1T4112479': 'da4',
        }

    def test_no_idents_at_all(self):
        assert gpart.get_label_aliases(glabel={}) == {}
