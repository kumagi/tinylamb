"""Unit tests for cloud/ scripts and helpers (#39629, #39660, #39661, #39662, #39663)."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import struct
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


class ControlCheckpointTimeoutTest(unittest.TestCase):
    def _import_control(self):
        sys.path.insert(0, str(CLOUD_DIR))
        try:
            fake_psycopg = types.ModuleType("psycopg")
            fake_psycopg_rows = types.ModuleType("psycopg.rows")
            fake_psycopg_rows.dict_row = object()
            fake_store = types.ModuleType("store")
            fake_engine = types.ModuleType("engine")
            fake_engine.Engine = mock.MagicMock()
            with mock.patch.dict(
                sys.modules,
                {
                    "psycopg": fake_psycopg,
                    "psycopg.rows": fake_psycopg_rows,
                    "store": fake_store,
                    "engine": fake_engine,
                },
            ):
                if "control" in sys.modules:
                    del sys.modules["control"]
                import control  # type: ignore[import-not-found]
                return control
        finally:
            if sys.path and sys.path[0] == str(CLOUD_DIR):
                sys.path.pop(0)

    def test_checkpoint_timeout_env_default_and_override(self):
        control_mod = self._import_control()
        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "CLOUD_WORK": tmp,
                "CLOUD_STATE": tmp,
            }
            with mock.patch.dict(os.environ, env, clear=False):
                os.environ.pop("TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC", None)
                with mock.patch.object(control_mod, "store") as mock_store, mock.patch.object(
                    control_mod.subprocess, "run"
                ) as mock_run, mock.patch.object(control_mod, "Engine") as mock_engine:
                    mock_store.upload.return_value = "manifest-v2"
                    self.assertEqual(control_mod.checkpoint("proj", "manifest-v1"), "manifest-v2")
                    self.assertEqual(mock_run.call_args.kwargs["timeout"], 300.0)
                    mock_engine.return_value.close.assert_called_once()

                os.environ["TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC"] = "180"
                with mock.patch.object(control_mod, "store") as mock_store, mock.patch.object(
                    control_mod.subprocess, "run"
                ) as mock_run, mock.patch.object(control_mod, "Engine"):
                    mock_store.upload.return_value = "manifest-v3"
                    self.assertEqual(control_mod.checkpoint("proj", "manifest-v1"), "manifest-v3")
                    self.assertEqual(mock_run.call_args.kwargs["timeout"], 180.0)

                for bad_value in ("0", "-10", "nan", "inf", "abc"):
                    with self.subTest(value=bad_value):
                        os.environ["TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC"] = bad_value
                        with self.assertRaises(ValueError):
                            control_mod.checkpoint("proj", "manifest-v1")


class _FakeSocket:
    def __init__(self, stream: bytes):
        self._buf = memoryview(stream)
        self._pos = 0
        self.sent = bytearray()
        self.closed = False

    def settimeout(self, _timeout):
        return None

    def recv(self, size: int) -> bytes:
        if self._pos >= len(self._buf):
            return b""
        end = min(len(self._buf), self._pos + size)
        chunk = bytes(self._buf[self._pos : end])
        self._pos = end
        return chunk

    def sendall(self, data: bytes) -> None:
        self.sent.extend(data)

    def close(self) -> None:
        self.closed = True


def _pg_startup(params: dict[bytes, bytes]) -> bytes:
    body = bytearray(struct.pack("!I", 196608))
    for k, v in params.items():
        body.extend(k + b"\0" + v + b"\0")
    body.append(0)
    return struct.pack("!I", 4 + len(body)) + bytes(body)


def _pg_password_frame(password: bytes) -> bytes:
    payload = password + b"\0"
    return b"p" + struct.pack("!I", 4 + len(payload)) + payload


class SqlGatewayStartupValidationTest(unittest.TestCase):
    def _import_sql_gateway(self):
        sys.path.insert(0, str(CLOUD_DIR))
        try:
            fake_control = types.ModuleType("control")
            fake_control.connect = lambda: None
            fake_control.one = lambda *_args: None
            fake_pglast = types.ModuleType("pglast")
            fake_pglast.ast = types.SimpleNamespace(SelectStmt=type("SelectStmt", (), {}))
            fake_pglast.parse_sql = lambda _sql: ()
            fake_psycopg = types.ModuleType("psycopg")
            fake_psycopg.pq = types.SimpleNamespace(ExecStatus=types.SimpleNamespace(), DiagnosticField=types.SimpleNamespace())
            with mock.patch.dict(
                sys.modules,
                {
                    "control": fake_control,
                    "pglast": fake_pglast,
                    "psycopg": fake_psycopg,
                },
            ):
                if "sql_gateway" in sys.modules:
                    del sys.modules["sql_gateway"]
                import sql_gateway  # type: ignore[import-not-found]
                return sql_gateway
        finally:
            if sys.path and sys.path[0] == str(CLOUD_DIR):
                sys.path.pop(0)

    def _run_startup(self, gw_mod, startup_attrs: dict[bytes, bytes], db_row=None):
        ssl_req = struct.pack("!II", 8, 80877103)
        stream = ssl_req + _pg_startup(startup_attrs) + _pg_password_frame(b"secret")
        sock = _FakeSocket(stream)

        class FakeTls:
            def wrap_socket(self, inner, server_side=True):
                return inner

        fake_server = types.SimpleNamespace(tls=FakeTls(), password=b"secret")

        def fake_one(_db, _sql, _args):
            if db_row is None:
                raise ValueError("missing branch")
            return db_row

        with mock.patch.object(
            gw_mod.control, "connect", return_value=mock.MagicMock()
        ), mock.patch.object(gw_mod.control, "one", side_effect=fake_one):
            handler = gw_mod.Handler.__new__(gw_mod.Handler)
            handler.request = sock
            handler.server = fake_server
            handler.handle()
        return bytes(sock.sent)

    def test_database_attribute_and_uuid_errors_return_sqlstates(self):
        gw = self._import_sql_gateway()

        missing_db = self._run_startup(gw, {b"user": b"cloud"})
        self.assertIn(b"C08P01\0", missing_db)
        self.assertNotIn(b"CXX000\0", missing_db)

        bad_utf8 = self._run_startup(gw, {b"user": b"cloud", b"database": b"\xff\xfe"})
        self.assertIn(b"C08P01\0", bad_utf8)
        self.assertNotIn(b"CXX000\0", bad_utf8)

        bad_uuid = self._run_startup(gw, {b"user": b"cloud", b"database": b"not-a-uuid"})
        self.assertIn(b"C3D000\0", bad_uuid)
        self.assertNotIn(b"CXX000\0", bad_uuid)

        unknown_route = self._run_startup(
            gw,
            {b"user": b"cloud", b"database": b"12345678-1234-5678-1234-567812345678"},
            db_row=None,
        )
        self.assertIn(b"C3D000\0", unknown_route)

        stopped_route = self._run_startup(
            gw,
            {b"user": b"cloud", b"database": b"12345678-1234-5678-1234-567812345678"},
            db_row={"id": "b1", "host": None},
        )
        self.assertIn(b"C08P01\0", stopped_route)
        self.assertNotIn(b"CXX000\0", stopped_route)


if __name__ == "__main__":
    unittest.main()
