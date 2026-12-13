"""Unit tests for cloud/ scripts and helpers (#39629, #39660, #39661, #39662, #39663)."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

CLOUD_DIR = Path(__file__).resolve().parent


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


class ClientShSecurityTest(unittest.TestCase):
    def _run_client(self, host: str, ssh_stdout: str = "100.64.0.1\n"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            xdg = root / "xdg"
            xdg.mkdir()

            _write_executable(
                bin_dir / "scp",
                "#!/usr/bin/env bash\n"
                "# Last arg is destination file\n"
                "dest=\"${@: -1}\"\n"
                "printf 'stub-secret' > \"$dest\"\n",
            )
            _write_executable(
                bin_dir / "ssh",
                "#!/usr/bin/env bash\n"
                f"printf %b {ssh_stdout!r}\n",
            )
            env = dict(
                os.environ,
                PATH=f"{bin_dir}:{os.environ.get('PATH', '')}",
                XDG_CONFIG_HOME=str(xdg),
            )
            proc = subprocess.run(
                ["bash", str(CLOUD_DIR / "client.sh"), host],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            env_file = xdg / "tinylamb-cloud" / host / "env"
            env_text = env_file.read_text(encoding="utf-8") if env_file.exists() else None
            return proc, env_text

    def test_rejects_option_injection_and_path_traversal_hosts(self):
        for bad_host in ("-oProxyCommand=id", "--foo", "-", "../evil", "a/b", "host;id"):
            proc, env_text = self._run_client(bad_host)
            self.assertNotEqual(proc.returncode, 0, f"expected failure for {bad_host!r}")
            self.assertIn("invalid SSH destination", proc.stderr)
            self.assertIsNone(env_text)

    def test_rejects_malicious_or_non_ipv4_ssh_stdout(self):
        for bad_ip in (
            '1.2.3.4"\n$(touch /tmp/pwned)\n',
            "999.1.2.3\n",
            "100.64.0.1\n100.64.0.2\n",
            "not-an-ip\n",
        ):
            proc, env_text = self._run_client("strobo", ssh_stdout=bad_ip)
            self.assertNotEqual(proc.returncode, 0, f"expected failure for {bad_ip!r}")
            self.assertIn("invalid IPv4 address", proc.stderr)
            self.assertIsNone(env_text)

    def test_accepts_valid_host_and_ipv4(self):
        proc, env_text = self._run_client("strobo", ssh_stdout="100.64.1.2\n")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIsNotNone(env_text)
        self.assertIn('export PGHOST="100.64.1.2"', env_text)


class EngineFreezeCloseTest(unittest.TestCase):
    def _import_engine(self):
        sys.path.insert(0, str(CLOUD_DIR))
        try:
            fake_psycopg = types.ModuleType("psycopg")
            fake_store = types.ModuleType("store")
            with mock.patch.dict(
                sys.modules, {"psycopg": fake_psycopg, "store": fake_store}
            ):
                if "engine" in sys.modules:
                    del sys.modules["engine"]
                import engine  # type: ignore[import-not-found]
                return engine
        finally:
            if sys.path and sys.path[0] == str(CLOUD_DIR):
                sys.path.pop(0)

    def test_freeze_idempotent_and_close_does_not_mask_errors(self):
        engine_mod = self._import_engine()

        class FakeProc:
            def __init__(self, rc):
                self.returncode = rc
                self.terminated = False
                self.killed = False

            def poll(self):
                return self.returncode

            def terminate(self):
                self.terminated = True

            def wait(self, timeout=None):
                return self.returncode

            def kill(self):
                self.killed = True
                self.returncode = -9

        # Case 1: abnormal exit (-9) -> first freeze raises, second freeze & close are no-ops.
        eng = engine_mod.Engine.__new__(engine_mod.Engine)
        eng.temp = tempfile.TemporaryDirectory()
        eng.conn = None
        eng.port = None
        eng.proc = FakeProc(-9)
        eng._frozen = False

        with self.assertRaisesRegex(RuntimeError, "exited abnormally"):
            eng.freeze()
        eng.freeze()  # idempotent
        eng.close()   # does not re-raise

        # Case 2: shutdown timeout -> first freeze raises timeout, close does not mask it.
        class HungProc(FakeProc):
            def __init__(self):
                super().__init__(None)

            def wait(self, timeout=None):
                if timeout is not None:
                    raise subprocess.TimeoutExpired(cmd="fake", timeout=timeout)
                return self.returncode

        eng2 = engine_mod.Engine.__new__(engine_mod.Engine)
        eng2.temp = tempfile.TemporaryDirectory()
        eng2.conn = None
        eng2.port = None
        eng2.proc = HungProc()
        eng2._frozen = False

        with self.assertRaisesRegex(RuntimeError, "shutdown timed out"):
            eng2.freeze()
        eng2.close()  # must not raise "exited abnormally"

        # Case 3: close() called directly on crashed proc (e.g. __init__ cleanup) never raises.
        eng3 = engine_mod.Engine.__new__(engine_mod.Engine)
        eng3.temp = tempfile.TemporaryDirectory()
        eng3.conn = None
        eng3.port = None
        eng3.proc = FakeProc(1)
        eng3._frozen = False
        eng3.close()

    def test_rejects_invalid_startup_timeouts_before_launch(self):
        engine = self._import_engine()
        for value in ("nan", "inf", "0", "-5", "1e30", "invalid"):
            with self.subTest(value=value), mock.patch.dict(
                os.environ, CLOUD_ENGINE_STARTUP_TIMEOUT=value
            ):
                with self.assertRaises(ValueError):
                    engine.Engine()


class InstallShSyntaxTest(unittest.TestCase):
    def test_bash_syntax_valid_and_optional_libs_probed(self):
        proc = subprocess.run(
            ["bash", "-n", str(CLOUD_DIR / "install.sh")],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        text = (CLOUD_DIR / "install.sh").read_text(encoding="utf-8")
        self.assertNotIn("-Wl,--end-group -lzstd -lre2", text)
        self.assertIn("optional_libs", text)


class SqlGatewayWaitTest(unittest.TestCase):
    def _import_gateway(self):
        import types

        fake_control = types.ModuleType("control")
        fake_pglast = types.ModuleType("pglast")
        fake_pglast.ast = types.SimpleNamespace()
        fake_pglast.parse_sql = lambda s: ()
        fake_psycopg = types.ModuleType("psycopg")
        fake_psycopg.pq = types.SimpleNamespace()

        sys.path.insert(0, str(CLOUD_DIR))
        try:
            with mock.patch.dict(
                sys.modules,
                {
                    "control": fake_control,
                    "pglast": fake_pglast,
                    "psycopg": fake_psycopg,
                },
            ):
                sys.modules.pop("sql_gateway", None)
                import sql_gateway

                return sql_gateway
        finally:
            if str(CLOUD_DIR) in sys.path:
                sys.path.remove(str(CLOUD_DIR))

    def test_wait_for_result_times_out_on_silent_backend(self):
        import socket
        import time

        gw = self._import_gateway()
        backend_r, backend_w = socket.socketpair()
        try:
            class HungConn:
                socket = backend_r.fileno()

                def consume_input(self):
                    pass

                def is_busy(self):
                    return True

            sess = gw.Session("b1", "r1")
            t0 = time.monotonic()
            with self.assertRaises(TimeoutError):
                sess._wait_for_result(HungConn(), deadline=t0 + 0.15)
            self.assertLess(time.monotonic() - t0, 1.5)
        finally:
            backend_r.close()
            backend_w.close()

    def test_wait_for_result_aborts_when_client_disconnects(self):
        import socket
        import time

        gw = self._import_gateway()
        backend_r, backend_w = socket.socketpair()
        client_srv, client_cli = socket.socketpair()
        try:
            class HungConn:
                socket = backend_r.fileno()

                def consume_input(self):
                    pass

                def is_busy(self):
                    return True

            client_cli.close()
            sess = gw.Session("b1", "r1")
            t0 = time.monotonic()
            with self.assertRaises(EOFError):
                sess._wait_for_result(
                    HungConn(), deadline=t0 + 10.0, client_sock=client_srv
                )
            self.assertLess(time.monotonic() - t0, 1.5)
        finally:
            backend_r.close()
            backend_w.close()
            client_srv.close()


if __name__ == "__main__":
    unittest.main()
