"""
Tests for the device-name helpers shared by the ZFS backend and its
plugin.

There are three of them because there are three jobs, and picking the
wrong one has consequences: normalize_diskname() turns an encrypted
provider into the disk underneath it, which is right for looking a
device up and wrong for deciding what to write to.
"""
from ceph_volume.util.zfs import (
    dev_path,
    normalize_diskname,
    strip_dev_prefix,
)


class TestStripDevPrefix:

    def test_the_prefix_is_dropped(self):
        assert strip_dev_prefix('/dev/da0') == 'da0'
        assert strip_dev_prefix('/dev/ada0p3') == 'ada0p3'

    def test_a_bare_name_is_untouched(self):
        assert strip_dev_prefix('da0') == 'da0'

    def test_a_geom_suffix_is_kept(self):
        # the commands that write to a device use this one: da5.eli is
        # not da5, and acting on the wrong one writes through GELI
        assert strip_dev_prefix('/dev/da5.eli') == 'da5.eli'

    def test_only_a_leading_prefix_counts(self):
        # a plain replace('/dev/', '') would make this 'zvol/tankblock'
        assert strip_dev_prefix('/dev/zvol/tank/dev/block') == \
            'zvol/tank/dev/block'

    def test_an_empty_name(self):
        assert strip_dev_prefix('') == ''
        assert strip_dev_prefix('/dev/') == ''


class TestNormalizeDiskname:

    def test_the_prefix_is_dropped(self):
        assert normalize_diskname('/dev/da0') == 'da0'

    def test_one_suffix(self):
        assert normalize_diskname('da4p3.eli') == 'da4p3'
        assert normalize_diskname('/dev/da4p3.eli') == 'da4p3'

    def test_stacked_suffixes(self):
        assert normalize_diskname('da4p3.eli.journal') == 'da4p3'
        assert normalize_diskname('da4p3.nop.eli.nop') == 'da4p3'

    def test_a_plain_name_is_untouched(self):
        assert normalize_diskname('da4p3') == 'da4p3'
        assert normalize_diskname('md0s1d') == 'md0s1d'

    def test_an_unknown_suffix_stays(self):
        assert normalize_diskname('da4p3.zfs') == 'da4p3.zfs'

    def test_a_partition_number_is_not_a_suffix(self):
        # whoever wants the parent disk asks gpart, not this
        assert normalize_diskname('/dev/da0p3') == 'da0p3'

    def test_a_label_is_not_resolved(self):
        # turning these into a provider name takes a glabel lookup,
        # which gpart.resolve_device() does
        assert normalize_diskname('/dev/gpt/zfs0') == 'gpt/zfs0'
        assert normalize_diskname('/dev/gptid/fa257269-a85e-11f1') == \
            'gptid/fa257269-a85e-11f1'

    def test_spotting_that_a_name_is_a_transform(self):
        # how zap refuses a transform: bare != given
        assert normalize_diskname('da5.eli') != 'da5.eli'
        assert normalize_diskname('da5') == 'da5'


class TestDevPath:

    def test_a_bare_name_gets_the_prefix(self):
        assert dev_path('da0') == '/dev/da0'

    def test_a_prefixed_name_is_not_prefixed_twice(self):
        assert dev_path('/dev/da0') == '/dev/da0'

    def test_a_geom_suffix_is_kept(self):
        assert dev_path('da4p3.eli') == '/dev/da4p3.eli'

    def test_it_is_idempotent(self):
        assert dev_path(dev_path('da0')) == '/dev/da0'
