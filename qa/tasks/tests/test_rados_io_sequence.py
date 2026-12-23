from tasks.rados import io_sequence_pool_args


class TestIoSequencePoolArgs(object):
    def test_legacy_ec_pool_keeps_its_flags(self):
        # without the option the exerciser turned allow_ec_optimizations on
        dump = {'erasure_code_profile': 'teuthologyprofile',
                'flags_names': 'hashpspool,ec_overwrites'}
        assert io_sequence_pool_args(dump) == ['--disable_pool_ec_optimizations']

    def test_optimized_ec_pool(self):
        dump = {'erasure_code_profile': 'teuthologyprofile',
                'flags_names': 'hashpspool,ec_overwrites,ec_optimizations'}
        assert io_sequence_pool_args(dump) == []

    def test_replicated_pool(self):
        dump = {'erasure_code_profile': '', 'flags_names': 'hashpspool'}
        assert io_sequence_pool_args(dump) == []
