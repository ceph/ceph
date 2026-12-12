import pytest
import logging
from ceph_volume.tests.conftest import Factory
from ceph_volume import process


@pytest.fixture
def mock_call(monkeypatch):
    """
    Monkeypatches process.call, so that a caller can add behavior to the response
    """
    def apply(stdout=None, stderr=None, returncode=0):
        stdout_stream = Factory(read=lambda: stdout)
        stderr_stream = Factory(read=lambda: stderr)
        return_value = Factory(
            stdout=stdout_stream,
            stderr=stderr_stream,
            wait=lambda: returncode,
            communicate=lambda x: (stdout, stderr, returncode)
        )

        monkeypatch.setattr(
            'ceph_volume.process.subprocess.Popen',
            lambda *a, **kw: return_value)

    return apply


class TestCall(object):

    def test_stderr_terminal_and_logfile(self, mock_call, caplog, capsys):
        caplog.set_level(logging.INFO)
        mock_call(stdout='stdout\n', stderr='some stderr message\n')
        process.call(['ls'], terminal_verbose=True)
        out, err = capsys.readouterr()
        log_lines = [line[-1] for line in caplog.record_tuples]
        assert 'Running command: ' in log_lines[0]
        assert 'ls' in log_lines[0]
        assert 'stderr some stderr message' in log_lines[-1]
        assert 'some stderr message' in err

    def test_stderr_terminal_and_logfile_off(self, mock_call, caplog, capsys):
        caplog.set_level(logging.INFO)
        mock_call(stdout='stdout\n', stderr='some stderr message\n')
        process.call(['ls'], terminal_verbose=False)
        out, err = capsys.readouterr()
        log_lines = [line[-1] for line in caplog.record_tuples]
        assert 'Running command: ' in log_lines[0]
        assert 'ls' in log_lines[0]
        assert 'stderr some stderr message' in log_lines[-1]
        assert out == ''

    def test_verbose_on_failure(self, mock_call, caplog, capsys):
        caplog.set_level(logging.INFO)
        mock_call(stdout='stdout\n', stderr='stderr\n', returncode=1)
        process.call(['ls'], terminal_verbose=False, logfile_verbose=False)
        out, err = capsys.readouterr()
        log_lines = '\n'.join([line[-1] for line in caplog.record_tuples])
        assert 'Running command: ' in log_lines
        assert 'ls' in log_lines
        assert 'stderr' in log_lines
        assert 'stdout: stdout' in err
        assert out == ''

    def test_obfuscate_redacts_logged_command_only(self, caplog, monkeypatch):
        caplog.set_level(logging.DEBUG)
        captured = {}
        secret = 'synthetic-lockbox-secret'

        def popen(cmd, **kw):
            captured['cmd'] = list(cmd)
            # call() reads stdout/stderr and wait() unless stdin is set.
            return Factory(
                stdout=Factory(read=lambda: b''),
                stderr=Factory(read=lambda: b''),
                wait=lambda: 0,
            )

        monkeypatch.setattr(process.subprocess, 'Popen', popen)
        process.call(
            ['echo', '--deltag', 'tag=%s' % secret, '--addtag', 'tag=%s' % secret],
            obfuscate=['--deltag', '--addtag'],
        )
        logged = '\n'.join(record.getMessage() for record in caplog.records)
        assert secret not in logged
        assert secret in ' '.join(captured['cmd'])

    def test_silent_verbose_on_failure(self, mock_call, caplog, capsys):
        caplog.set_level(logging.INFO)
        mock_call(stdout='stdout\n', stderr='stderr\n', returncode=1)
        process.call(['ls'], verbose_on_failure=False)
        out, err = capsys.readouterr()
        log_lines = '\n'.join([line[-1] for line in caplog.record_tuples])
        assert 'Running command: ' in log_lines
        assert 'ls' in log_lines
        assert 'stderr' in log_lines
        assert out == ''

    def test_call_does_not_log_sensitive_output_on_failure(self, caplog):
        secret = 'sensitive-lockbox-secret'

        with caplog.at_level(logging.DEBUG):
            stdout, stderr, returncode = process.call(
                [
                    '/bin/sh',
                    '-c',
                    'printf "%s\\n" "$1"; printf "%s\\n" "$1" >&2; exit 1',
                    'sh',
                    secret,
                ],
                obfuscate=[4],
                terminal_verbose=False,
                logfile_verbose=False,
                verbose_on_failure=False,
                logfile_verbose_on_failure=False,
            )

        assert returncode == 1
        assert stdout == [secret]
        assert stderr == [secret]
        assert secret not in caplog.text

class TestFunctionalCall(object):

    def test_stdin(self):
        process.call(['xargs', 'ls'], stdin="echo '/'")

    def test_unicode_encoding(self):
        process.call(['echo', u'\xd0'])

    def test_unicode_encoding_stdin(self):
        process.call(['echo'], stdin=u'\xd0'.encode('utf-8'))


class TestFunctionalRun(object):

    def test_log_descriptors(self):
        process.run(['ls', '-l'])
