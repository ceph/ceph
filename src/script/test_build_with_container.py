"""
Unit tests for build-with-container.py env-file parsing and token handling.

Run with:
    python3 -m unittest src/script/test_build_with_container.py -v
"""
import importlib.util
import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_PATH = pathlib.Path(__file__).parent / "build-with-container.py"


def _load_module():
    spec = importlib.util.spec_from_file_location(
        "build_with_container", SCRIPT_PATH
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["build_with_container"] = module
    spec.loader.exec_module(module)
    return module


bwc = _load_module()


class BuildWithContainerEnvTests(unittest.TestCase):
    def _make_context(self, env_file=None, extra_args=None):
        argv = [
            "build-with-container.py",
            "--container-engine=docker",
            "--current-branch=main",
        ]
        if env_file is not None:
            argv.append(f"--env-file={env_file}")
        if extra_args:
            argv.extend(extra_args)
        with mock.patch.object(sys, "argv", argv):
            cli = bwc.parse_cli(["build"])
        return bwc.Context(cli)

    def _write_env_file(self, content):
        tmp = tempfile.NamedTemporaryFile(
            mode="w", suffix=".env", delete=False
        )
        tmp.write(content)
        tmp.close()
        self.addCleanup(lambda: os.path.exists(tmp.name) and os.unlink(tmp.name))
        return pathlib.Path(tmp.name)

    def test_lookup_env_file_missing_file_or_key(self):
        ctx_no_file = self._make_context()
        self.assertIsNone(ctx_no_file.lookup_env_file("WITH_CRIMSON"))

        env_path = self._write_env_file("OTHER=value\n")
        ctx = self._make_context(env_file=env_path)
        self.assertIsNone(ctx.lookup_env_file("WITH_CRIMSON"))

    def test_lookup_env_file_values_and_empty_assignment(self):
        env_path = self._write_env_file(
            "# comment\n"
            "FOO=first\n"
            "FOO=second\n"
            'QUOTED="hello world"\n'
            "EMPTY_EQ=\n"
            "EMPTY_WS=   \n"
        )
        ctx = self._make_context(env_file=env_path)
        self.assertEqual(ctx.lookup_env_file("FOO"), "second")
        self.assertEqual(ctx.lookup_env_file("QUOTED"), "hello world")
        self.assertEqual(ctx.lookup_env_file("EMPTY_EQ"), "")
        self.assertEqual(ctx.lookup_env_file("EMPTY_WS"), "")

    def test_lookup_env_file_rejects_multiple_values(self):
        env_path = self._write_env_file("FOO=one two\n")
        ctx = self._make_context(env_file=env_path)
        with self.assertRaises(ValueError):
            ctx.lookup_env_file("FOO")

    def test_github_token_handling_disabled_when_unset_or_empty(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            ctx = self._make_context()
            self.assertIs(
                ctx.github_token_handling(),
                bwc.GitHubTokenHandling.DISABLED,
            )

        with mock.patch.dict(os.environ, {"GITHUB_TOKEN": ""}, clear=True):
            ctx = self._make_context()
            self.assertIs(
                ctx.github_token_handling(),
                bwc.GitHubTokenHandling.DISABLED,
            )

        env_path = self._write_env_file("GITHUB_TOKEN=\n")
        with mock.patch.dict(os.environ, {}, clear=True):
            ctx = self._make_context(env_file=env_path)
            self.assertIs(
                ctx.github_token_handling(),
                bwc.GitHubTokenHandling.DISABLED,
            )
            cmd = bwc._container_cmd(ctx, ["true"])
            self.assertFalse(
                any(arg.startswith("-eGIT_CONFIG_") for arg in cmd)
            )
            self.assertNotIn("-eGITHUB_TOKEN", cmd)

    def test_github_token_handling_enabled_and_conflict(self):
        env_path = self._write_env_file("GITHUB_TOKEN=tok_file\n")
        with mock.patch.dict(os.environ, {}, clear=True):
            ctx = self._make_context(env_file=env_path)
            self.assertIs(
                ctx.github_token_handling(),
                bwc.GitHubTokenHandling.ENABLED,
            )
            cmd = bwc._container_cmd(ctx, ["true"])
            self.assertIn("-eGIT_CONFIG_COUNT=1", cmd)
            self.assertNotIn("-eGITHUB_TOKEN", cmd)

        with mock.patch.dict(
            os.environ, {"GITHUB_TOKEN": ""}, clear=True
        ):
            ctx = self._make_context(env_file=env_path)
            self.assertIs(
                ctx.github_token_handling(),
                bwc.GitHubTokenHandling.ENABLED,
            )

        with mock.patch.dict(
            os.environ, {"GITHUB_TOKEN": "tok_env"}, clear=True
        ):
            ctx = self._make_context()
            self.assertIs(
                ctx.github_token_handling(),
                bwc.GitHubTokenHandling.ENABLED_IN_ENVIRON,
            )
            cmd = bwc._container_cmd(ctx, ["true"])
            self.assertIn("-eGITHUB_TOKEN", cmd)
            self.assertIn("-eGIT_CONFIG_COUNT=1", cmd)

        with mock.patch.dict(
            os.environ, {"GITHUB_TOKEN": "tok_other"}, clear=True
        ):
            ctx = self._make_context(env_file=env_path)
            with self.assertRaises(ValueError):
                ctx.github_token_handling()

    def test_crimson_build_from_env_file(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            ctx_unset = self._make_context()
            self.assertIsNone(ctx_unset.crimson_build())

            env_off = self._write_env_file("WITH_CRIMSON=\n")
            ctx_off = self._make_context(env_file=env_off)
            self.assertIs(ctx_off.crimson_build(), False)

            env_on = self._write_env_file("WITH_CRIMSON=1\n")
            ctx_on = self._make_context(env_file=env_on)
            self.assertIs(ctx_on.crimson_build(), True)


if __name__ == "__main__":
    unittest.main()
