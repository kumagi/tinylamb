"""Run the real pgwire engine in an isolated working directory per transaction."""

import os
import secrets
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import psycopg
import store

_PORT_LOCK = threading.Lock()
_RESERVED_PORTS = set()
_MAX_BIND_ATTEMPTS = 3


def _reserve_port():
    with _PORT_LOCK:
        for _ in range(32):
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            if port not in _RESERVED_PORTS:
                _RESERVED_PORTS.add(port)
                return port
    raise RuntimeError("could not allocate an unused ephemeral port")


def _release_port(port):
    if port is not None:
        with _PORT_LOCK:
            _RESERVED_PORTS.discard(port)


class Engine:
    def __init__(self, manifest=None):
        self.temp = tempfile.TemporaryDirectory(dir=os.environ["CLOUD_WORK"])
        self.path = Path(self.temp.name)
        self.proc = self.conn = self.port = None
        timeout = float(os.environ.get("CLOUD_ENGINE_STARTUP_TIMEOUT", "30"))
        try:
            if manifest:
                store.restore(self.path, manifest)
            password = secrets.token_urlsafe(24)
            env = dict(
                os.environ,
                TINYLAMB_SERVER_PASSWORD=password,
                TINYLAMB_CHECKPOINT_SECONDS="0",
                TINYLAMB_LOG_SEGMENT_BYTES="262144",
            )
            last_output = ""
            for attempt in range(_MAX_BIND_ATTEMPTS):
                self.port = _reserve_port()
                with (self.path / "engine-output").open("wb") as log:
                    self.proc = subprocess.Popen(
                        [
                            os.environ["TINYLAMB_SERVER"],
                            "data",
                            "--host",
                            "127.0.0.1",
                            "--port",
                            str(self.port),
                            "--read-workers",
                            "1",
                        ],
                        cwd=self.path,
                        env=env,
                        stdout=log,
                        stderr=log,
                    )
                info = (
                    f"host=127.0.0.1 port={self.port} user=cloud dbname=data "
                    f"password={password} sslmode=disable"
                )
                deadline = time.monotonic() + timeout
                while time.monotonic() < deadline:
                    if self.proc.poll() is not None:
                        break
                    try:
                        self.conn = psycopg.pq.PGconn.connect(info.encode())
                        if self.conn.status == psycopg.pq.ConnStatus.OK:
                            return
                        self.conn.finish()
                        self.conn = None
                    except psycopg.Error:
                        pass
                    time.sleep(0.025)
                last_output = (self.path / "engine-output").read_text(errors="replace")
                exited = self.proc.poll() is not None
                if exited and attempt + 1 < _MAX_BIND_ATTEMPTS:
                    lowered = last_output.lower()
                    if "address already in use" in lowered or "bind" in lowered:
                        self.proc = None
                        _release_port(self.port)
                        self.port = None
                        continue
                break
            raise RuntimeError("tinylamb startup failed: " + last_output[-500:])
        except BaseException:
            self.close()
            raise

    def freeze(self):
        try:
            if self.conn:
                self.conn.finish()
                self.conn = None
            if self.proc and self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
                    raise RuntimeError("engine shutdown timed out")
            if self.proc and self.proc.returncode:
                raise RuntimeError("engine exited abnormally")
        finally:
            _release_port(self.port)
            self.port = None

    def close(self):
        try:
            self.freeze()
        finally:
            self.temp.cleanup()
