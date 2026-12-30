from tasks.rados import crimson_job, io_sequence_args, io_sequence_pool_args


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


class TestIoSequenceArgs(object):
    args = ['--sequence', '20,23', '--parallel', '1', '--testrecovery']

    def test_classic_keeps_testrecovery(self):
        assert io_sequence_args(self.args, False) == self.args

    def test_crimson_drops_testrecovery(self):
        # crimson-osd answers injectecreaderr with "unknown command"
        assert io_sequence_args(self.args, True) == [
            '--sequence', '20,23', '--parallel', '1']

    def test_crimson_from_osd_type_overrides(self):
        job = {'overrides': {'ceph': {'crimson_compat': True}},
               'tasks': [{'install': None}, {'ceph': None}]}
        assert crimson_job(job)

    def test_crimson_from_ceph_task(self):
        job = {'tasks': [{'ceph': {'crimson_compat': True}}]}
        assert crimson_job(job)

    def test_classic_job(self):
        job = {'overrides': {'ceph': {'conf': {}}},
               'tasks': [{'install': None}, {'ceph': None}, {'rados': {}}]}
        assert not crimson_job(job)
