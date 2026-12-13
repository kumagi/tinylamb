#!/usr/bin/env python3
"""Run CTest across the local machine and a configurable remote host over Tailscale/IP.

Synced artifacts (see ``run_rsync``):
  - ``query/testdata/`` (without ``--delete``)
  - ``<build_dir>/_deps/googlesql/`` (including ``execute_query``, with ``--delete``)
  - From ``<build_dir>/`` (without ``--delete``): CTest metadata
    (``CTestTestfile.cmake``, ``CTestCustom.cmake``, ``*_tests*.cmake``,
    ``*_include*.cmake``, ``*_scheduling.cmake``), test executables
    (``*_test``, ``*_test[0-9]*``), helper binaries (``tinylamb``,
    ``tinylamb_server``, ``tinylamb_import``, ``tinylamb_worker``), and
    ``fuzz-replay-*`` files/directories.

Caveats:
  - ``execute_query`` zygote fallback: tests relying on GoogleSQL parsing use
    the synced ``<build_dir>/_deps/googlesql/`` binary; if the remote zygote is
    unavailable or mismatched, execution falls back to spawning ``execute_query``
    directly (and fails if ``_deps/googlesql/`` is missing).
  - Untracked or locally modified ``.py`` (and other source/script) files outside
    ``query/testdata/`` and ``<build_dir>/`` are NOT synced; keep the remote
    checkout on the same commit when running script-based tests.
"""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys
import threading
from pathlib import Path


DEFAULT_REMOTE_HOST = "100.64.206.43"
DEFAULT_BUILD_DIR = "build"


def quote_remote_path(path: str) -> str:
    # shlex.quote() wraps "~/" in quotes, which suppresses tilde
    # expansion in the remote shell.  Keep the leading "~/" bare.
    if path.startswith("~/"):
        return "~/" + "/".join(
            shlex.quote(part) for part in path[2:].split("/") if part)
    return shlex.quote(path)


def run_rsync(src_root: Path, build_dir: str, remote_host: str, remote_root: str) -> None:
    """Sync query/testdata, _deps/googlesql (execute_query), CTest metadata, test/helper binaries, and fuzz-replay artifacts."""
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]
    # Bound idle time without limiting the size of an active transfer.
    rsync = ["rsync", "-a", "--timeout=120", "-e", shlex.join(ssh)]
    subprocess.run(
        [
            *ssh,
            remote_host,
            f"mkdir -p {quote_remote_path(remote_root)}/{shlex.quote(build_dir)}/_deps/googlesql "
            f"{quote_remote_path(remote_root)}/query/testdata",
        ],
        check=True,
        timeout=120,
    )

    quoted_remote_root = quote_remote_path(remote_root)
    quoted_build_dir = shlex.quote(build_dir)

    # Sync query/testdata/ without --delete: a locally removed fixture must not
    # wipe the remote regression corpus that remote ctest still references.
    local_testdata = src_root / "query" / "testdata"
    if local_testdata.exists():
        subprocess.run(
            [
                *rsync,
                f"{local_testdata}/",
                f"{remote_host}:{quoted_remote_root}/query/testdata/",
            ],
            check=True,
        )

    # Sync _deps/googlesql/ if present
    local_gsql = src_root / build_dir / "_deps" / "googlesql"
    if local_gsql.exists():
        subprocess.run(
            [
                *rsync,
                "--delete",
                f"{local_gsql}/",
                f"{remote_host}:{quoted_remote_root}/{quoted_build_dir}/_deps/googlesql/",
            ],
            check=True,
        )

    # Sync only CTest files and test executables from build_dir (skip .o/.a/CMakeFiles).
    # Omit --delete so a locally absent binary cannot wipe a remote binary mid-campaign
    # (CTestTestfile.cmake is updated in place, so stale remote binaries are not executed).
    local_build = src_root / build_dir
    subprocess.run(
        [
            *rsync,
            "--include=CTestTestfile.cmake",
            "--include=CTestCustom.cmake",
            "--include=*_tests*.cmake",
            "--include=*_include*.cmake",
            "--include=*_scheduling.cmake",
            "--include=*_test",
            "--include=*_test[0-9]*",
            "--include=tinylamb",
            "--include=tinylamb_server",
            "--include=tinylamb_import",
            "--include=tinylamb_worker",
            "--include=fuzz-replay-*/",
            "--include=fuzz-replay-*/***",
            "--include=fuzz-replay-*",
            "--exclude=*",
            f"{local_build}/",
            f"{remote_host}:{quoted_remote_root}/{quoted_build_dir}/",
        ],
        check=True,
    )


def _terminate_process_group(proc: subprocess.Popen, grace_sec: float = 2.0) -> None:
    import signal as _signal
    try:
        if proc.poll() is not None:
            return
        try:
            os.killpg(proc.pid, _signal.SIGTERM)
        except OSError:
            try:
                proc.terminate()
            except OSError:
                pass
        try:
            proc.wait(timeout=grace_sec)
            return
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(proc.pid, _signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except OSError:
                pass
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            pass
    finally:
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except OSError:
                pass


def stream_process(name: str, cmd: list[str], cwd: Path | None = None,
                   timeout: float = 6 * 3600,
                   stop_event: threading.Event | None = None) -> int:
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    if proc.stdout is None:
        _terminate_process_group(proc)
        raise RuntimeError(f"{name}: failed to capture child output")
    # Use raw os.read() with select() so buffered TextIOWrapper data never
    # stalls behind select() readiness.
    import select
    import signal as _signal
    import time as _time
    fd = proc.stdout.fileno()
    buf = b""
    deadline = _time.monotonic() + timeout
    while True:
        if stop_event is not None and stop_event.is_set():
            _terminate_process_group(proc)
            return 130
        remaining = deadline - _time.monotonic()
        if remaining <= 0:
            try:
                os.killpg(proc.pid, _signal.SIGKILL)
            except OSError:
                proc.kill()
            proc.wait()
            raise TimeoutError(f"{name}: exceeded {timeout:.0f}s")
        poll_cap = 0.25 if stop_event is not None else 30.0
        ready, _, _ = select.select([fd], [], [], min(remaining, poll_cap))
        if not ready:
            if stop_event is not None and stop_event.is_set():
                _terminate_process_group(proc)
                return 130
            if proc.poll() is not None:
                # Child exited; drain all remaining bytes from the pipe until
                # EOF (b"") so trailing ctest failure summaries are never lost.
                while True:
                    rem = deadline - _time.monotonic()
                    if rem <= 0:
                        break
                    r_drain, _, _ = select.select([fd], [], [], min(rem, 1.0))
                    if not r_drain:
                        break
                    chunk = os.read(fd, 4096)
                    if not chunk:
                        break
                    buf += chunk
                    while b"\n" in buf:
                        raw_line, buf = buf.split(b"\n", 1)
                        line = raw_line.decode("utf-8", errors="replace")
                        sys.stdout.write(f"[{name}] {line}\n")
                    sys.stdout.flush()
                break
            continue
        chunk = os.read(fd, 4096)
        if not chunk:
            break
        buf += chunk
        while b"\n" in buf:
            raw_line, buf = buf.split(b"\n", 1)
            line = raw_line.decode("utf-8", errors="replace")
            sys.stdout.write(f"[{name}] {line}\n")
        sys.stdout.flush()
    if buf:
        sys.stdout.write(f"[{name}] {buf.decode('utf-8', errors='replace')}\n")
        sys.stdout.flush()
    if stop_event is not None and stop_event.is_set():
        _terminate_process_group(proc)
        return 130
    remaining = deadline - _time.monotonic()
    if remaining <= 0:
        try:
            os.killpg(proc.pid, _signal.SIGKILL)
        except OSError:
            proc.kill()
        proc.wait()
        raise TimeoutError(f"{name}: exceeded {timeout:.0f}s")
    try:
        return proc.wait(timeout=remaining)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, _signal.SIGKILL)
        except OSError:
            proc.kill()
        proc.wait()
        raise TimeoutError(f"{name}: exceeded {timeout:.0f}s")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Distribute CTest execution across local machine and a remote host."
    )
    parser.add_argument("--build-dir", default=DEFAULT_BUILD_DIR, help="Build directory (default: build)")
    parser.add_argument("--remote-host", default=DEFAULT_REMOTE_HOST, help="Remote host/IP (default: 100.64.206.43)")
    parser.add_argument("--remote-root", default=None, help="Remote repo path (default: same as local repo root)")
    parser.add_argument("--local-jobs", type=int, default=os.cpu_count() or 32, help="Local ctest -j")
    # evo-x2 is capped at 24 jobs for its 30 GiB RAM; using os.cpu_count() or 32
    # here would overload the remote host by default.
    parser.add_argument("--remote-jobs", type=int, default=24, help="Remote ctest -j (default: 24, evo-x2 RAM cap)")
    parser.add_argument("--no-sync", action="store_true", help="Skip rsync before running tests")
    parser.add_argument("-R", "--tests-regex", default=None, help="Pass -R regex to ctest")
    parser.add_argument("-E", "--exclude-regex", default=None, help="Pass -E regex to ctest")
    args = parser.parse_args()

    src_root = Path(__file__).resolve().parent.parent
    remote_root = args.remote_root or str(src_root)

    if not args.no_sync:
        print(f"Syncing {args.build_dir} test artifacts to {args.remote_host}:{remote_root}/{args.build_dir} ...")
        run_rsync(src_root, args.build_dir, args.remote_host, remote_root)

    extra_ctest: list[str] = []
    if args.tests_regex:
        extra_ctest.extend(["-R", args.tests_regex])
    if args.exclude_regex:
        extra_ctest.extend(["-E", args.exclude_regex])

    local_cmd = [
        "ctest",
        "--test-dir",
        args.build_dir,
        "--output-on-failure",
        "-j",
        str(args.local_jobs),
        "-I",
        "1,,2",
        *extra_ctest,
    ]
    remote_build_dir = f"{remote_root}/{args.build_dir}"
    remote_ctest_cmd = "timeout --signal=TERM --kill-after=30 21600 " + " ".join(
        quote_remote_path(x) if x == remote_build_dir else shlex.quote(x)
        for x in [
            "ctest",
            "--test-dir",
            f"{remote_root}/{args.build_dir}",
            "--output-on-failure",
            "-j",
            str(args.remote_jobs),
            "-I",
            "2,,2",
            *extra_ctest,
        ]
    )
    remote_cmd = [
        "ssh",
        "-tt",
        "-o",
        "BatchMode=yes",
        "-o",
        "ServerAliveInterval=30",
        args.remote_host,
        remote_ctest_cmd,
    ]

    import signal as _signal

    results: dict[str, int] = {}
    stop_event = threading.Event()

    def _handle_stop(signum: int, _frame: object) -> None:
        stop_event.set()

    prev_sigint = _signal.getsignal(_signal.SIGINT)
    prev_sigterm = _signal.getsignal(_signal.SIGTERM)
    _signal.signal(_signal.SIGINT, _handle_stop)
    _signal.signal(_signal.SIGTERM, _handle_stop)

    def worker(role: str, label: str, cmd: list[str], cwd: Path | None) -> None:
        try:
            results[role] = stream_process(
                label, cmd, cwd=cwd, stop_event=stop_event
            )
        except Exception as exc:  # missing ctest/ssh, connection failure, ...
            print(f"Error running {label}: {exc}", file=sys.stderr, flush=True)
            results[role] = 1

    remote_label = args.remote_host
    t_local = threading.Thread(
        target=worker, args=("local", "local", local_cmd, src_root), daemon=True
    )
    t_remote = threading.Thread(
        target=worker, args=("remote", remote_label, remote_cmd, None), daemon=True
    )
    t_local.start()
    t_remote.start()
    try:
        while t_local.is_alive() or t_remote.is_alive():
            t_local.join(timeout=0.25)
            t_remote.join(timeout=0.25)
    except KeyboardInterrupt:
        stop_event.set()
        t_local.join(timeout=5.0)
        t_remote.join(timeout=5.0)
    finally:
        _signal.signal(_signal.SIGINT, prev_sigint)
        _signal.signal(_signal.SIGTERM, prev_sigterm)

    if stop_event.is_set():
        print("\nInterrupted; terminated distributed ctest workers.",
              file=sys.stderr, flush=True)
        return 130

    rc_local = results["local"]
    rc_remote = results["remote"]
    print(
        f"\n=== Distributed CTest Summary: local={rc_local}, "
        f"{remote_label}={rc_remote} ==="
    )
    return 0 if (rc_local == 0 and rc_remote == 0) else 1


if __name__ == "__main__":
    sys.exit(main())
