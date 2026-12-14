#!/usr/bin/env python3
"""Campaign driver for the out-of-core session fuzzer (query/sql_ooc_fuzzer).

One `sql_ooc_fuzz` process runs one session, so a crash, a sanitizer abort or
a hang costs exactly one session and still leaves a trace behind.  This script
runs many of them in parallel, buckets the findings by signature, and shrinks
a failing trace with delta debugging over out-of-process replays (so crashes
and hangs minimize as well as wrong results).

  # 500 seeds, 2 at a time, 20 s of generation each, shrink one per bucket
  scripts/ooc_fuzz.py run --bin build/sql_ooc_fuzz --out /tmp/ooc --jobs 2 \
      --seeds 0:500 --minimize

  # keep going for an hour; findings already filed under ooc_open_findings/
  # are stepped over (or labelled "known") so only new ones fail the run
  scripts/ooc_fuzz.py run --bin build/sql_ooc_fuzz --out /tmp/ooc \
      --minutes 60 --known query/testdata/ooc_open_findings --minimize

  scripts/ooc_fuzz.py minimize --bin build/sql_ooc_fuzz bad.test --out min.test
  scripts/ooc_fuzz.py replay --bin build/sql_ooc_fuzz min.test
  # which filed findings still fail, which are fixed (promote those)
  scripts/ooc_fuzz.py replay --bin build/sql_ooc_fuzz \
      query/testdata/ooc_open_findings
  scripts/ooc_fuzz.py report /tmp/ooc

The full workflow (what a signature means, when a finding is a bug, how a
trace becomes a regression test) is in docs/ooc_fuzzing.md.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Optional, Sequence

OK = "ok"
_TRACE_CAP_MU = threading.Lock()
PROFILE_KEYS = ("temp", "route", "columnar", "spill", "opmem", "pool")
# Signatures the driver assigns to a process that died or stalled; every
# other signature is a check that failed inside a live session.
PROCESS_PREFIXES = ("crash /", "hang /", "timeout /", "oom /")

# Children in flight, so an interrupted campaign can take them down.
_LIVE: set = set()
_LIVE_LOCK = threading.RLock()  # the signal handler may re-enter
_STOP = threading.Event()


def kill_live_children() -> None:
    with _LIVE_LOCK:
        procs = list(_LIVE)
    for proc in procs:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass


def _interrupt(_signum, _frame) -> None:
    """SIGINT / SIGTERM: the children run in their own sessions, so nothing
    else takes them down with the campaign.  Only the first signal unwinds:
    a supervisor that signals the process group and `timeout` forwarding the
    same signal must not abort the final summary.json write."""
    again = _STOP.is_set()
    _STOP.set()
    kill_live_children()
    if not again:
        raise KeyboardInterrupt


# --------------------------------------------------------------------------
# Classifying one process run
# --------------------------------------------------------------------------


@dataclass
class Outcome:
    signature: str  # OK when every check held
    report: str = ""
    stats: dict = field(default_factory=dict)
    shapes: dict = field(default_factory=dict)
    operators: dict = field(default_factory=dict)
    routes: dict = field(default_factory=dict)
    failing_op: Optional[int] = None  # index reported by a replay
    host_disk_full: bool = False  # transient host ENOSPC/EDQUOT, not a bug

    @property
    def ok(self) -> bool:
        return self.signature == OK


_HOST_DISK_SPACE_RE = re.compile(
    r"(?:^|[:\-]\s+)(?:Disk quota exceeded|No space left on device)\b",
    re.MULTILINE,
)
_ECHOED_OP_LINE_RE = re.compile(
    r"^(?:session timeout while running:|process died \([^)]*\) while running:|last op:)[^\n]*",
    re.MULTILINE,
)


def _strip_echoed_ops(text: str) -> str:
    """Remove echoed op/SQL snippets so literal SQL text does not trigger OS error matching."""
    cleaned = _ECHOED_OP_LINE_RE.sub("", text)
    return re.sub(r"`[^`]*`", "", cleaned)


def _is_host_disk_space_error(report: str = "", stderr: str = "") -> bool:
    for raw in (report, stderr):
        if not raw:
            continue
        if _HOST_DISK_SPACE_RE.search(_strip_echoed_ops(raw)):
            return True
    return False


def _kv_line(line: str) -> dict:
    out = {}
    for item in line.split():
        if "=" in item:
            key, _, value = item.partition("=")
            try:
                out[key] = int(value)
            except ValueError:
                try:
                    out[key] = float(value)
                except ValueError:
                    pass
    return out


def _op_kind(op: str) -> str:
    """First word of an op; the wrapped op kind for sweeps."""
    op = op.strip()
    if op.startswith("sweep ") and " :: " in op:
        inner = op.split(" :: ", 1)[1].split(" ", 1)[0]
        return "sweep " + op.split()[1] + " " + inner
    return op.split(" ", 1)[0] if op else "?"


def last_op_of(trace_text: str) -> str:
    ops = [l for l in trace_text.splitlines() if l and not l.startswith("--")]
    return ops[-1] if ops else ""


_SANITIZER = re.compile(
    r"SUMMARY: (\w+Sanitizer): (\S+)(?: .*? in (\S+))?", re.MULTILINE
)
_UBSAN = re.compile(r"runtime error: ([^\n]{0,80})")
_FATAL = re.compile(r"(FATAL|Assertion [^\n]{0,80} failed|terminate called[^\n]*)")


def classify(returncode: Optional[int], stdout: str, stderr: str,
             last_op: str) -> Outcome:
    """Turns one sql_ooc_fuzz run into a bucket signature.

    `returncode` None means the whole process hit the session timeout.
    """
    out = Outcome(signature=OK)
    report_lines: list[str] = []
    in_finding = False
    for line in stdout.splitlines():
        if line.startswith("STATS: "):
            out.stats = _kv_line(line[7:])
        elif line.startswith("SHAPES:"):
            out.shapes = _kv_line(line[7:])
        elif line.startswith("OPERATORS:"):
            out.operators = _kv_line(line[10:])
        elif line.startswith("ROUTE: "):
            count, _, name = line[7:].partition(" ")
            try:
                out.routes[name] = out.routes.get(name, 0) + int(count)
            except ValueError:
                pass  # partial line from a crashing fuzzer
        elif line.startswith("FINDING: "):
            in_finding = True
            report_lines.append(line[9:])
            m = re.match(r"op (\d+) `", line[9:])
            if m:
                out.failing_op = int(m.group(1))
        elif line.startswith("SIGNATURE: "):
            in_finding = False
            out.signature = line[11:].strip()
        elif in_finding:
            report_lines.append(line)
    out.report = "\n".join(report_lines)

    kind = _op_kind(last_op)
    if returncode is None:
        out.signature = f"timeout / {kind}"
        out.report = f"session timeout while running: {last_op[:400]}"
    elif returncode in (0, 1, 3) and (returncode == 0 or out.signature != OK):
        pass  # clean exit: held, finding, or watchdog hang (signature set)
    else:
        # Crashed: a signal, a sanitizer abort, or LOG(FATAL).
        san = _SANITIZER.search(stderr)
        ub = _UBSAN.search(stderr)
        fatal = _FATAL.search(stderr)
        if san:
            where = f" in {san.group(3)}" if san.group(3) else ""
            detail = f"{san.group(1)}: {san.group(2)}{where}"
        elif ub:
            detail = "UBSan: " + re.sub(r"\d+", "#", ub.group(1))
        elif returncode < 0:
            try:
                detail = signal.Signals(-returncode).name
            except ValueError:
                detail = f"signal {-returncode}"
            if fatal:
                detail += " " + re.sub(r"\d+", "#", fatal.group(1))[:60]
        else:
            detail = f"exit {returncode}"
        out.signature = f"crash / {detail} / {kind}"
        out.report = (
            f"process died ({detail}) while running: {last_op[:400]}\n"
            + "\n".join(stderr.splitlines()[-40:])
        )
    if not out.ok and _is_host_disk_space_error(out.report, stderr):
        out.host_disk_full = True
    return out


def _merge_sanitizer_options(existing: str, overrides: dict[str, str]) -> str:
    """Return a colon-separated sanitizer option string with `overrides` forced.

    Sanitizers may honor the first occurrence of a flag, so strip any inherited
    entries for overridden keys before appending the required values.
    """
    kept = []
    for token in existing.split(":"):
        stripped = token.strip()
        if not stripped:
            continue
        key = stripped.split("=", 1)[0].strip()
        if key in overrides:
            continue
        kept.append(stripped)
    for key, value in overrides.items():
        kept.append(f"{key}={value}")
    return ":".join(kept)


_FRAME = re.compile(r"^#\d+\s+(?:0x[0-9a-f]+ in )?(.+?) \(", re.MULTILINE)


def top_engine_frame(gdb_stdout: str) -> Optional[str]:
    """First tinylamb frame of a gdb backtrace that is not the harness."""
    for func in _FRAME.findall(gdb_stdout):
        if "tinylamb::" not in func or "OocSession" in func:
            continue
        func = re.sub(r"<.*", "", func)  # template arguments
        func = func.replace("tinylamb::", "")
        func = func.replace("(anonymous namespace)::", "")
        return func[:90]
    return None


def slug(signature: str) -> str:
    s = re.sub(r"[^A-Za-z0-9]+", "_", signature).strip("_").lower()
    if not s:
        return "unknown"
    if len(s) <= 100:
        return s
    # Truncating at a fixed width collides long signatures that share a
    # prefix. Keep a digest of the full string so distinct causes stay in
    # distinct finding buckets.
    suffix = hashlib.sha1(signature.encode()).hexdigest()[:10]
    return s[:89] + "_" + suffix


# --------------------------------------------------------------------------
# Running the binary
# --------------------------------------------------------------------------


def _read_proc_status_kb(pid: int) -> Optional[tuple[int, int]]:
    """Return (vm_rss_kb, vm_hwm_kb) from /proc/<pid>/status, or None."""
    try:
        text = Path(f"/proc/{pid}/status").read_text(
            encoding="ascii", errors="ignore")
    except OSError:
        return None
    vm_rss = 0
    vm_hwm = 0
    for line in text.splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                vm_rss = int(parts[1])
        elif line.startswith("VmHWM:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                vm_hwm = int(parts[1])
    return vm_rss, vm_hwm


def _proc_tree_rss_kb(root_pid: int) -> Optional[int]:
    """Return current/peak RSS in KiB for `root_pid` plus direct descendants."""
    root_mem = _read_proc_status_kb(root_pid)
    if root_mem is None:
        return None
    root_rss, root_hwm = root_mem
    children_rss = 0
    seen = {root_pid}
    queue = [root_pid]
    # Bounded BFS prevents runaway traversal on deeply forked trees.
    while queue and len(seen) < 64:
        pid = queue.pop(0)
        task_dir = Path(f"/proc/{pid}/task")
        try:
            task_entries = list(task_dir.iterdir())
        except OSError:
            continue
        for tid_dir in task_entries:
            try:
                raw_children = (tid_dir / "children").read_text(
                    encoding="ascii", errors="ignore")
            except OSError:
                continue
            for tok in raw_children.split():
                if not tok.isdigit():
                    continue
                cpid = int(tok)
                if cpid in seen or len(seen) >= 64:
                    continue
                seen.add(cpid)
                cmem = _read_proc_status_kb(cpid)
                if cmem is not None:
                    children_rss += cmem[0]
                    queue.append(cpid)
    return max(root_hwm, root_rss + children_rss)


def _read_stream_to_close(stream, chunks: list[str]) -> None:
    try:
        chunks.append(stream.read())
    except BaseException:
        pass
    finally:
        try:
            stream.close()
        except OSError:
            pass


def _communicate_with_rusage(
    proc: subprocess.Popen,
    timeout: float,
    on_exit: Optional[threading.Event] = None,
) -> tuple[str, str, Optional[int], int]:
    """Wait for `proc` capturing stdout/stderr, returncode (or None on timeout),
    and kernel-measured peak RSS in KiB via os.wait4 when available."""
    if not hasattr(os, "wait4"):
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
            return stdout, stderr, proc.returncode, 0
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = proc.communicate()
            return stdout, stderr, None, 0
        finally:
            if on_exit is not None:
                on_exit.set()

    out_chunks: list[str] = []
    err_chunks: list[str] = []
    wait_result: list[tuple[int, object]] = []
    t_out = threading.Thread(
        target=_read_stream_to_close, args=(proc.stdout, out_chunks), daemon=True)
    t_err = threading.Thread(
        target=_read_stream_to_close, args=(proc.stderr, err_chunks), daemon=True)

    def _wait_child() -> None:
        try:
            while True:
                try:
                    _, status_word, ru = os.wait4(proc.pid, 0)
                    wait_result.append((status_word, ru))
                    break
                except InterruptedError:
                    continue
                except ChildProcessError:
                    break
        finally:
            if on_exit is not None:
                on_exit.set()

    t_wait = threading.Thread(target=_wait_child, daemon=True)
    t_out.start()
    t_err.start()
    t_wait.start()

    deadline = time.monotonic() + timeout
    timed_out = False
    try:
        t_wait.join(timeout=timeout)
        if t_wait.is_alive():
            timed_out = True
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            t_wait.join()
        else:
            for reader in (t_out, t_err):
                rem = max(0.0, deadline - time.monotonic())
                reader.join(timeout=rem)
            if t_out.is_alive() or t_err.is_alive():
                timed_out = True
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    except BaseException:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        t_wait.join(timeout=1.0)
        t_out.join(timeout=1.0)
        t_err.join(timeout=1.0)
        raise

    t_out.join()
    t_err.join()
    stdout = "".join(out_chunks)
    stderr = "".join(err_chunks)
    ru_maxrss_kb = 0
    if wait_result:
        status_word, ru = wait_result[0]
        proc.returncode = os.waitstatus_to_exitcode(status_word)
        raw_rss = int(getattr(ru, "ru_maxrss", 0) or 0)
        ru_maxrss_kb = (raw_rss // 1024) if sys.platform == "darwin" else raw_rss
    code = None if timed_out else proc.returncode
    return stdout, stderr, code, ru_maxrss_kb


@dataclass
class Runner:
    binary: str
    op_timeout: float = 120.0
    session_timeout: float = 900.0
    env: dict = field(default_factory=dict)
    # Optional physical RSS ceiling (MiB) enforced on each child sql_ooc_fuzz
    # session via adaptive /proc monitoring + wait4 ru_maxrss (0 = disabled).
    # Exceeding it kills the child and files an `oom / rss_limit_exceeded` bucket.
    rss_limit_mb: int = 0
    # LeakSanitizer override: None uses Linux ASan default (enabled unless
    # inherited ASAN_OPTIONS sets detect_leaks=), True forces detect_leaks=1,
    # False forces detect_leaks=0.
    detect_leaks: Optional[bool] = None
    # Name crash buckets after the faulting engine function (needs gdb).
    symbolize: bool = field(default_factory=lambda: bool(shutil.which("gdb")))

    def _crash_frame(self, trace_text: str, lenient: bool) -> Optional[str]:
        """Replays `trace_text` under gdb and returns the faulting frame."""
        with tempfile.TemporaryDirectory(prefix="ooc_gdb_") as tmp:
            path = Path(tmp) / "crash.test"
            path.write_text(trace_text)
            args = ["replay", str(path)] + (["--lenient"] if lenient else [])
            env = dict(os.environ)
            env.update(self.env)
            # LSan uses ptrace StopTheWorld which conflicts with gdb attaching.
            env["ASAN_OPTIONS"] = _merge_sanitizer_options(
                env.get("ASAN_OPTIONS", ""),
                {"abort_on_error": "1", "detect_leaks": "0"},
            )
            try:
                proc = subprocess.Popen(
                    ["gdb", "-batch", "-ex", "run", "-ex", "bt 25", "--args",
                     self.binary, *args],
                    cwd=tmp, env=env, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, text=True, errors="replace",
                    start_new_session=True)
            except OSError:
                return None
            with _LIVE_LOCK:
                _LIVE.add(proc)
            if _STOP.is_set():
                kill_live_children()
            try:
                stdout, _ = proc.communicate(timeout=self.session_timeout)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
                proc.communicate()
                return None
            except BaseException:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
                proc.wait()
                raise
            finally:
                with _LIVE_LOCK:
                    _LIVE.discard(proc)
            return top_engine_frame(stdout)

    def _name_crash(self, out: Outcome, trace_text: str,
                    lenient: bool) -> None:
        if not (self.symbolize and out.signature.startswith("crash /")):
            return
        frame = self._crash_frame(trace_text, lenient)
        if frame:
            # The signature is `crash / <detail> / <kind>` where <detail> may
            # itself contain " / ".  Rebuild via rsplit so no component is
            # dropped, then append the faulting frame.
            out.signature = f"{out.signature} / in {frame}"
            out.report = f"faulting frame: {frame}\n{out.report}"

    def _run(self, args: Sequence[str], cwd: Path,
             trace_path: Optional[Path]) -> Outcome:
        env = dict(os.environ)
        env.update(self.env)
        # Sanitizer reports must not vanish with a deadlocked symbolizer.
        # Strip inherited keys before appending: sanitizers can honor the first
        # occurrence, so simply appending after an inherited abort_on_error=0
        # would otherwise silently defeat the guard.
        asan_overrides = {"abort_on_error": "1"}
        if self.detect_leaks is True:
            asan_overrides["detect_leaks"] = "1"
        elif self.detect_leaks is False:
            asan_overrides["detect_leaks"] = "0"
        elif (sys.platform.startswith("linux")
              and "detect_leaks=" not in env.get("ASAN_OPTIONS", "")):
            asan_overrides["detect_leaks"] = "1"
        if self.rss_limit_mb > 0 and "quarantine_size_mb=" not in env.get(
                "ASAN_OPTIONS", ""):
            # ASan's default 256 MiB quarantine plus sql_ooc_fuzz's ~140 MiB
            # baseline RSS alone exceeds --rss-limit-mb=384; cap quarantine so
            # RSS checks measure live engine memory instead of dead freed blocks.
            asan_overrides["quarantine_size_mb"] = str(
                min(16, max(1, self.rss_limit_mb // 24))
            )
        env["ASAN_OPTIONS"] = _merge_sanitizer_options(
            env.get("ASAN_OPTIONS", ""),
            asan_overrides,
        )
        env["UBSAN_OPTIONS"] = _merge_sanitizer_options(
            env.get("UBSAN_OPTIONS", ""),
            {"print_stacktrace": "1", "halt_on_error": "1"},
        )
        proc = subprocess.Popen(
            [self.binary, *args], cwd=cwd, env=env, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, errors="replace",
            start_new_session=True)
        with _LIVE_LOCK:
            _LIVE.add(proc)
        if _STOP.is_set():  # interrupted while this one was starting
            kill_live_children()
        oom_exceeded_kb: list[int] = []
        stop_watch = threading.Event()
        watcher: Optional[threading.Thread] = None
        limit_kb = self.rss_limit_mb * 1024
        if self.rss_limit_mb > 0:

            def _watch_rss() -> None:
                delay = 0.02
                prev_kb = 0
                while not stop_watch.is_set():
                    peak_kb = _proc_tree_rss_kb(proc.pid)
                    if peak_kb is None:
                        return
                    if peak_kb > limit_kb:
                        oom_exceeded_kb.append(peak_kb)
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                        return
                    ratio = peak_kb / limit_kb if limit_kb > 0 else 0.0
                    delta = peak_kb - prev_kb
                    prev_kb = peak_kb
                    if ratio >= 0.85 or delta >= max(1024, limit_kb // 10):
                        delay = 0.01
                    elif ratio >= 0.50:
                        delay = 0.05
                    else:
                        delay = min(0.25, delay * 1.5)
                    if stop_watch.wait(delay):
                        return

            watcher = threading.Thread(target=_watch_rss, daemon=True)
            watcher.start()
        try:
            stdout, stderr, code, ru_maxrss_kb = _communicate_with_rusage(
                proc, self.session_timeout, on_exit=stop_watch)
            if (self.rss_limit_mb > 0 and not oom_exceeded_kb
                    and code is not None and ru_maxrss_kb > limit_kb):
                oom_exceeded_kb.append(ru_maxrss_kb)
        finally:
            stop_watch.set()
            if watcher is not None:
                watcher.join(timeout=1.0)
            with _LIVE_LOCK:
                _LIVE.discard(proc)
        last = ""
        if trace_path is not None and trace_path.exists():
            last = last_op_of(trace_path.read_text(encoding="utf-8", errors="replace"))
        if oom_exceeded_kb:
            peak_mb = oom_exceeded_kb[0] / 1024.0
            op_kind = _op_kind(last) if last else "session"
            return Outcome(
                signature=f"oom / rss_limit_exceeded / {op_kind}",
                report=(f"child RSS {peak_mb:.1f} MiB exceeded "
                        f"--rss-limit-mb={self.rss_limit_mb} MiB\n"
                        f"last op: {last}\n{stderr}"))
        return classify(code, stdout, stderr, last)

    def gen(self, seed: int, cwd: Path, seconds: float, scale: int,
            flavor: str) -> tuple[Outcome, Path]:
        trace = cwd / "trace.test"
        args = ["gen", "--seed", str(seed), "--seconds", str(seconds),
                "--trace", str(trace), "--op-timeout", str(self.op_timeout)]
        if scale > 0:
            args += ["--scale", str(scale)]
        if flavor:
            args += ["--flavor", flavor]
        out = self._run(args, cwd, trace)
        if trace.exists():
            self._name_crash(out, trace.read_text(encoding="utf-8", errors="replace"), False)
        return out, trace

    def replay(self, trace_text: str, lenient: bool) -> Outcome:
        with tempfile.TemporaryDirectory(prefix="ooc_replay_") as tmp:
            cwd = Path(tmp)
            path = cwd / "candidate.test"
            path.write_text(trace_text)
            args = ["replay", str(path), "--op-timeout", str(self.op_timeout)]
            if lenient:
                args.append("--lenient")
            out = self._run(args, cwd, None)
            if out.signature.startswith(("crash /", "timeout /")):
                # A replay has no incremental trace: name the bucket after the
                # last op of the candidate so it matches the generating run.
                tail = out.signature.rsplit(" / ", 1)[0]
                out.signature = f"{tail} / {_op_kind(last_op_of(trace_text))}"
        self._name_crash(out, trace_text, lenient)
        return out


# --------------------------------------------------------------------------
# Trace text helpers
# --------------------------------------------------------------------------


def split_trace(text: str) -> tuple[list[str], list[str]]:
    header, ops = [], []
    for line in text.splitlines():
        if not line.strip():
            continue
        (header if line.startswith("--") else ops).append(line)
    return header, ops


def join_trace(header: Sequence[str], ops: Sequence[str]) -> str:
    return "\n".join([*header, *ops]) + "\n"


def relax_profile(header: Sequence[str], key: str) -> Optional[list[str]]:
    """Header with profile knob `key` set to 0, or None if already 0."""
    out = []
    changed = False
    for line in header:
        if line.startswith("-- profile: "):
            new = re.sub(rf"\b{key}=\d+", f"{key}=0", line)
            changed = new != line
            line = new
        out.append(line)
    return out if changed else None


def set_failure(header: Sequence[str], summary: str) -> list[str]:
    out = [l for l in header if not l.startswith("-- failure: ")]
    out.append("-- failure: " + " | ".join(summary.split("\n"))[:600])
    return out


def recorded_signature(text: str) -> Optional[str]:
    """Signature a trace was filed under (`-- failure: <signature> :: ...`,
    the header this script writes), or None when it carries none."""
    for line in text.splitlines():
        if not line.startswith("--"):
            break
        if line.startswith("-- failure: ") and " :: " in line:
            return line[len("-- failure: "):].split(" :: ", 1)[0].strip()
    return None


def trace_files(paths: Iterable[str]) -> list[Path]:
    """`.test` files named by `paths` (directories are searched)."""
    out: list[Path] = []
    for item in paths:
        path = Path(item)
        if not path.exists():
            raise SystemExit(f"trace path does not exist: {path}")
        if path.is_dir():
            out.extend(sorted(path.rglob("*.test")))
        else:
            out.append(path)
    return out


def known_signatures(paths: Iterable[str]) -> dict[str, str]:
    """signature -> trace file, for every filed trace under `paths`."""
    known: dict[str, str] = {}
    for path in trace_files(paths):
        sig = recorded_signature(path.read_text(encoding="utf-8", errors="replace"))
        if sig:
            known.setdefault(sig, str(path))
    return known


def ignore_list(signatures: Iterable[str]) -> str:
    """TINYLAMB_OOC_FUZZ_IGNORE value that steps over `signatures`.

    Only checks inside a live session can be stepped over; a crash or a hang
    ends its process whatever the list says (see --skip-ops for those).
    Signatures are stripped before matching: replay can reconstruct a tail
    with leading whitespace, which otherwise defeats the prefix check.  A
    signature containing ';' cannot be expressed in the ';'-separated env
    value, so warn instead of silently dropping the finding.
    """
    kept: list[str] = []
    for raw in signatures:
        s = raw.strip()
        if not s or s.startswith(PROCESS_PREFIXES):
            continue
        if ";" in s:
            print(f"warning: cannot ignore signature containing ';': {s!r}",
                  file=sys.stderr)
            continue
        kept.append(s)
    return ";".join(sorted(kept))


# --------------------------------------------------------------------------
# Delta debugging
# --------------------------------------------------------------------------


def ddmin(ops: list[str], fails: Callable[[list[str]], bool],
          deadline: float = float("inf"),
          many: Optional[Callable[[list[list[str]]], list[bool]]] = None,
          batch_size: int = 0,
          ) -> list[str]:
    """Removes chunks of `ops` while `fails(candidate)` stays true.

    `many` evaluates a batch of candidates at once (in parallel); successes
    are then re-applied one by one, since two removals that each keep the
    failure need not keep it together.
    """
    best = list(ops)
    chunk = max(1, len(best) // 2)
    while time.monotonic() < deadline:
        removed = False
        if many is not None and len(best) > chunk:
            starts = list(range(0, len(best), chunk))
            candidates = [best[:s] + best[s + chunk:] for s in starts]
            evaluated: list[tuple[int, bool]] = []
            # Keep a deadline-bound minimization from waiting on an
            # arbitrarily large parallel batch. A running batch still has to
            # finish, but the next one is not submitted after the budget.
            width = batch_size if batch_size > 0 else len(candidates)
            for offset in range(0, len(candidates), width):
                if time.monotonic() >= deadline:
                    break
                batch_starts = starts[offset:offset + width]
                batch_candidates = candidates[offset:offset + width]
                batch_verdicts = many(batch_candidates)
                # Pair per batch so a short verdict list (e.g. deadline
                # expired mid-batch) never desyncs later batches' start
                # offsets from their verdicts.
                evaluated.extend(zip(batch_starts, batch_verdicts))
                if (len(batch_verdicts) < len(batch_candidates)
                        or time.monotonic() >= deadline):
                    break
            # Apply from the back so earlier indexes stay valid.
            for s, good in sorted(evaluated, reverse=True):
                if not good:
                    continue
                if removed and time.monotonic() >= deadline:
                    break
                candidate = best[:s] + best[s + chunk:]
                if candidate and (not removed or fails(candidate)):
                    best = candidate
                    removed = True
        else:
            start = 0
            while start < len(best) and time.monotonic() < deadline:
                candidate = best[:start] + best[start + chunk:]
                if candidate and fails(candidate):
                    best = candidate
                    removed = True
                else:
                    start += chunk
        if chunk > 1:
            chunk = max(1, chunk // 2)
        elif not removed:
            break
    return best


def minimize(runner: Runner, text: str, budget_seconds: float, jobs: int,
             log: Callable[[str], None] = lambda _m: None,
             side: Optional[dict] = None,
             hang_timeout: float = 0.0,
             ) -> tuple[str, Optional[Outcome]]:
    """Returns (minimized trace text, outcome), or (text, None) when the
    trace does not reproduce.

    Candidates that crash or hang with a *different* signature are new
    findings in their own right; the smallest one per signature is collected
    into `side` (signature -> trace text).

    A hang costs one op timeout per candidate, so shrinking one within the
    budget needs a shorter timeout: with `hang_timeout` > 0 the candidates of
    a hang run under that op timeout (when the trace still hangs under it),
    and the result is checked once more under the runner's own timeout.
    """
    header, ops = split_trace(text)
    base = runner.replay(join_trace(header, ops), lenient=False)
    if base.ok:
        base = runner.replay(join_trace(header, ops), lenient=True)
    if base.ok:
        return text, None
    want = base.signature
    log(f"target signature: {want} ({len(ops)} ops)")
    # Keep the original trace to compare failing ops by text: deleting ops
    # before the failing one shifts its absolute index.
    base_ops = list(ops)
    if base.failing_op is not None and base.failing_op + 1 < len(ops):
        ops = ops[: base.failing_op + 1]
    deadline = time.monotonic() + budget_seconds
    state = {"header": header, "last": base}
    # side maps signature -> trace text for the caller; track op counts here
    # so minimisation keeps the smallest op set rather than the shortest text
    # (the stored trace carries an extra -- failure: header line).
    side_ops: dict[str, int] = {}
    side_lock = threading.Lock()
    full_runner = runner
    if want.startswith("hang /") and 0 < hang_timeout < runner.op_timeout:
        fast = dataclasses.replace(runner, op_timeout=hang_timeout)
        if fast.replay(join_trace(header, ops), True).signature == want:
            log(f"hang: candidates run with --op-timeout {hang_timeout:g}")
            runner = fast

    def outcome_of(candidate: list[str]) -> Outcome:
        text_ = join_trace(state["header"], candidate)
        out = runner.replay(text_, True)
        if (side is not None and not out.host_disk_full
                and out.signature != want
                and out.signature.startswith(PROCESS_PREFIXES)):
            with side_lock:
                if len(candidate) < side_ops.get(out.signature,
                                                  len(candidate) + 1):
                    side_ops[out.signature] = len(candidate)
                    side[out.signature] = join_trace(
                        set_failure(state["header"],
                                    f"{out.signature} :: {out.report}"),
                        candidate)
                    log(f"side finding while minimizing: {out.signature}")
        return out

    def same_finding(out: Outcome, candidate: list[str]) -> bool:
        # A coarse signature can be shared by different root causes. Compare
        # the failing OP (by text) rather than its absolute index: ddmin drops
        # earlier ops, which shifts indexes while leaving the same failure.
        if out.signature != want:
            return False
        if base.failing_op is not None and out.failing_op is not None:
            base_text = (base_ops[base.failing_op]
                         if base.failing_op < len(base_ops) else None)
            out_text = (candidate[out.failing_op]
                        if out.failing_op < len(candidate) else None)
            if (base_text is not None and out_text is not None and
                    base_text != out_text):
                return False
        return True

    def fails(candidate: list[str]) -> bool:
        out = outcome_of(candidate)
        if same_finding(out, candidate):
            state["last"] = out
            return True
        return False

    def many(candidates: list[list[str]]) -> list[bool]:
        verdicts: list[bool] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            pending: list[tuple[list[str], concurrent.futures.Future[Outcome]]] = []
            for candidate in candidates:
                if time.monotonic() >= deadline:
                    break
                pending.append((candidate, pool.submit(outcome_of, candidate)))
            for candidate, future in pending:
                verdicts.append(same_finding(future.result(), candidate))
        return verdicts

    ops = ddmin(ops, fails, deadline, many if jobs > 1 else None,
                batch_size=jobs)
    log(f"ops minimized to {len(ops)}")
    # Truncate after the failing op once more (lenient indexes shift).
    final = outcome_of(ops)
    if same_finding(final, ops):
        state["last"] = final
        if final.failing_op is not None and final.failing_op + 1 < len(ops):
            shorter = ops[: final.failing_op + 1]
            if fails(shorter):
                ops = shorter
    for key in PROFILE_KEYS:
        if time.monotonic() >= deadline:
            break
        relaxed = relax_profile(state["header"], key)
        if relaxed is None:
            continue
        out = runner.replay(join_trace(relaxed, ops), True)
        if out.signature == want:
            state["header"] = relaxed
            state["last"] = out
            log(f"profile knob {key} is not needed")
    last: Outcome = state["last"]
    if runner is not full_runner:
        check = full_runner.replay(join_trace(state["header"], ops), True)
        note = (f"still running after {full_runner.op_timeout:g} s"
                if check.signature == want else
                f"only with --op-timeout {runner.op_timeout:g}: under "
                f"{full_runner.op_timeout:g} s the trace replays as "
                f"[{check.signature}] (slow rather than stuck?)")
        log(note)
        last.report = f"{last.report}\n{note}"
    summary = f"{want} :: {last.report}"
    return join_trace(set_failure(state["header"], summary), ops), last


# --------------------------------------------------------------------------
# Campaign
# --------------------------------------------------------------------------


def _merge(total: dict, part: dict, high_water: Iterable[str] = ()) -> None:
    for key, value in part.items():
        if key in high_water:
            total[key] = max(total.get(key, 0), value)
        else:
            total[key] = total.get(key, 0) + value


HIGH_WATER = ("spill_bytes", "spill_ops", "max_partition_depth",
              "skew_fallbacks", "max_db_bytes", "max_deleted_fds")
# Seeds listed per bucket in summary.json ("counts" has the real total).
MAX_LISTED_SEEDS = 100


def child_env(args: argparse.Namespace,
              known: Optional[dict] = None) -> dict:
    """Environment overrides for the sql_ooc_fuzz children of a command."""
    env: dict = {}
    ignore = [getattr(args, "ignore", "") or "", ignore_list(known or {})]
    ignore = ";".join(i for i in ignore if i)
    if ignore:
        env["TINYLAMB_OOC_FUZZ_IGNORE"] = ignore
    if getattr(args, "skip_ops", ""):
        env["TINYLAMB_OOC_FUZZ_SKIP_OPS"] = args.skip_ops
    for item in getattr(args, "env", None) or []:
        key, _, value = item.partition("=")
        env[key] = value
    return env


def make_runner(args: argparse.Namespace,
                known: Optional[dict] = None) -> Runner:
    binary = Path(args.bin).resolve()
    if not binary.is_file():
        sys.exit(f"{binary}: no such binary (build it: "
                 "cmake --build build --target sql_ooc_fuzz)")
    kwargs: dict = {
        "rss_limit_mb": getattr(args, "rss_limit_mb", 0),
        "detect_leaks": getattr(args, "detect_leaks", None),
    }
    if getattr(args, "no_symbolize", False):
        kwargs["symbolize"] = False
    return Runner(str(binary), args.op_timeout, args.session_timeout,
                  child_env(args, known), **kwargs)


def write_json_atomic(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Unique temp name: concurrent runs sharing --out must not clobber each
    # other's staging file before os.replace publishes it.
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp",
                                    dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as f:
            json.dump(data, f, indent=1)
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def load_summary(out_dir: Path) -> dict:
    try:
        return json.loads((out_dir / "summary.json").read_text())
    except (OSError, ValueError):
        return {}


def bucket_count(summary: dict, sig: str) -> int:
    return (summary.get("counts") or {}).get(
        sig, len((summary.get("buckets") or {}).get(sig, [])))


def new_buckets(summary: dict) -> list[str]:
    known = summary.get("known") or {}
    return [sig for sig in summary.get("buckets", {}) if sig not in known]


def alias_known_crashes(runner: Runner, known: dict[str, str],
                        jobs: int) -> None:
    """Without gdb a crash is bucketed by the op that died rather than by the
    faulting frame, so a crash filed as `crash / SIG / in <frame>` would look
    new here: replay those traces once and file what this host calls them."""
    if runner.symbolize:
        return
    todo = [(sig, path) for sig, path in known.items()
            if sig.startswith("crash /") and " / in " in sig]
    if not todo:
        return

    def one(item: tuple[str, str]) -> tuple[str, str]:
        text = Path(item[1]).read_text(encoding="utf-8", errors="replace")
        return runner.replay(text, lenient=True).signature, item[1]

    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
        for sig, path in pool.map(one, todo):
            if sig.startswith("crash /"):
                known.setdefault(sig, path)


def run_campaign(args: argparse.Namespace) -> int:
    import fcntl
    out_dir = Path(args.out).resolve()
    work_root = Path(args.work).resolve() if args.work else out_dir / "work"
    findings_root = out_dir / "findings"
    summary_path = out_dir / "summary.json"
    out_dir.mkdir(parents=True, exist_ok=True)
    lock_file = (out_dir / ".campaign.lock").open("a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.close()
        raise SystemExit(
            f"another ooc_fuzz campaign is already running in {out_dir}; "
            "pass a distinct --out directory")
    work_root.mkdir(parents=True, exist_ok=True)
    findings_root.mkdir(parents=True, exist_ok=True)
    known = known_signatures(args.known or [])
    runner = make_runner(args, known)
    alias_known_crashes(runner, known, args.jobs)
    flavors = [f for f in (args.flavor or "").split(",") if f] or [""]

    if args.seeds:
        lo, sep, hi = args.seeds.partition(":")
        if not sep:
            raise SystemExit("--seeds must be A:B (half-open integer range)")
        try:
            first_seed, end_seed = int(lo), int(hi)
        except ValueError:
            raise SystemExit("--seeds must be A:B (half-open integer range)")
        if end_seed < first_seed:
            raise SystemExit("--seeds end must be greater than or equal to start")
        seeds: Iterable[int] = range(first_seed, end_seed)
    else:
        seeds = iter(range(args.start, 1 << 62))
    stop_at = (time.monotonic() + args.minutes * 60) if args.minutes else None

    def fresh_totals() -> dict:
        return {"sessions": 0, "worker_errors": 0, "seconds": 0.0,
                "last_seed": None, "buckets": {}, "counts": {}, "stats": {},
                "shapes": {}, "operators": {}, "routes": {}}

    tot = fresh_totals()
    if args.resume:
        # Carry the totals of the earlier slices; a bucket whose directory
        # was cleared away since starts over.
        prior = load_summary(out_dir)
        for key in tot:
            if key in prior and key not in ("buckets", "counts"):
                tot[key] = prior[key]
        for sig, listed in (prior.get("buckets") or {}).items():
            bucket_dir = findings_root / slug(sig)
            try:
                if (not bucket_dir.is_dir() or
                        (bucket_dir / "SIGNATURE").read_text().strip() != sig):
                    continue
            except OSError:
                continue
            tot["buckets"][sig] = list(listed)
            tot["counts"][sig] = bucket_count(prior, sig)

    state = {"interrupted": False, "written": 0.0,
             "started": time.monotonic()}

    def save(complete: bool = False) -> dict:
        buckets = tot["buckets"]
        summary = {
            "complete": complete,
            "interrupted": state["interrupted"],
            **tot,
            "seconds": round(
                tot["seconds"] + time.monotonic() - state["started"], 1),
            "buckets": {sig: sorted(s) for sig, s in buckets.items()},
            "known": {sig: known[sig] for sig in buckets if sig in known},
            "config": {
                "bin": runner.binary, "seconds": args.seconds,
                "scale": args.scale, "flavor": args.flavor,
                "op_timeout": args.op_timeout,
                "env": {key: "<redacted>" for key in sorted(runner.env)},
            },
        }
        write_json_atomic(summary_path, summary)
        state["written"] = time.monotonic()
        return summary

    def one(seed: int):
        cwd = work_root / f"pid-{os.getpid()}-seed-{seed}"
        shutil.rmtree(cwd, ignore_errors=True)
        cwd.mkdir(parents=True)
        try:
            flavor = flavors[seed % len(flavors)]
            outcome, trace = runner.gen(seed, cwd, args.seconds, args.scale,
                                        flavor)
            if _STOP.is_set():
                # Killed with the campaign: not a finding.
                return seed, None
            if not outcome.ok and outcome.host_disk_full:
                print(
                    f"[worker] skipping host disk-space failure on seed {seed}: "
                    f"{outcome.signature}",
                    file=sys.stderr, flush=True)
                return seed, None
            if not outcome.ok:
                dest = findings_root / slug(outcome.signature)
                dest.mkdir(parents=True, exist_ok=True)
                (dest / "SIGNATURE").write_text(outcome.signature + "\n")
                # Concurrent sessions reaching the same signature must not
                # race past the per-bucket trace cap.
                with _TRACE_CAP_MU:
                    kept = len(list(dest.glob("seed-*.test")))
                    if args.max_traces <= 0 or kept < args.max_traces:
                        text = (trace.read_text(encoding="utf-8", errors="replace")
                                if trace.exists() else "")
                        header, ops = split_trace(text)
                        summary = f"{outcome.signature} :: {outcome.report}"
                        (dest / f"seed-{seed}.test").write_text(
                            join_trace(set_failure(header, summary), ops))
                        (dest / f"seed-{seed}.report.txt").write_text(
                            f"signature: {outcome.signature}\n"
                            f"flavor: {flavor or 'seeded'}\n\n{outcome.report}\n")
            return seed, outcome
        finally:
            shutil.rmtree(cwd, ignore_errors=True)

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs)
    try:
        pending = set()
        seed_iter = iter(seeds)
        exhausted = False
        while True:
            while not exhausted and len(pending) < args.jobs:
                if stop_at is not None and time.monotonic() >= stop_at:
                    exhausted = True
                    break
                try:
                    pending.add(pool.submit(one, next(seed_iter)))
                except StopIteration:
                    exhausted = True
            if not pending:
                break
            done, pending = concurrent.futures.wait(
                pending, timeout=1.0,
                return_when=concurrent.futures.FIRST_COMPLETED)
            if state["written"] and not summary_path.exists():
                # The campaign directory was cleared under us (the findings
                # were collected and drained): count from zero again.
                print("campaign directory cleared: totals start over",
                      flush=True)
                tot.clear()
                tot.update(fresh_totals())
                state["started"] = time.monotonic()
                state["written"] = 0.0
            for fut in done:
                try:
                    seed, outcome = fut.result()
                except Exception as exc:  # noqa: BLE001 - one bad session must
                    # not kill the campaign and lose already-filed findings.
                    tot["worker_errors"] = tot.get("worker_errors", 0) + 1
                    print(f"[worker] session raised {exc!r}; continuing",
                          flush=True)
                    continue
                if outcome is None:
                    continue
                tot["sessions"] += 1
                # `done` is an unordered set; keep last_seed monotonic so a
                # late-finishing low seed cannot rewind the reported head.
                if tot["last_seed"] is None or seed > tot["last_seed"]:
                    tot["last_seed"] = seed
                _merge(tot["stats"], outcome.stats, HIGH_WATER)
                _merge(tot["shapes"], outcome.shapes)
                _merge(tot["operators"], outcome.operators)
                _merge(tot["routes"], outcome.routes)
                if not outcome.ok:
                    sig = outcome.signature
                    first = sig not in tot["buckets"]
                    listed = tot["buckets"].setdefault(sig, [])
                    if len(listed) < MAX_LISTED_SEEDS:
                        listed.append(seed)
                    tot["counts"][sig] = tot["counts"].get(sig, 0) + 1
                    if first:
                        tag = "known" if sig in known else "NEW BUCKET"
                        print(f"[seed {seed}] {tag}: {sig}", flush=True)
                    elif args.verbose:
                        print(f"[seed {seed}] {sig}", flush=True)
                if tot["sessions"] % 25 == 0:
                    print(f"... {tot['sessions']} sessions, "
                          f"{len(tot['buckets'])} buckets, "
                          f"{time.monotonic() - state['started']:.0f} s",
                          flush=True)
            # Keep summary.json current: a campaign that is killed, or one
            # that is still running, can always be reported.
            if time.monotonic() - state["written"] >= 2.0:
                save()
    except KeyboardInterrupt:
        state["interrupted"] = True
        print("interrupted: stopping the sessions in flight", flush=True)
        _STOP.set()
        kill_live_children()
    finally:
        pool.shutdown(wait=True, cancel_futures=True)

    summary = save(complete=not state["interrupted"])
    print_summary(summary)
    fresh = new_buckets(summary)
    if state["interrupted"]:
        lock_file.close()
        return 130

    if args.minimize:
        # Known findings already have a minimized trace on file.
        for sig in sorted(fresh):
            minimize_bucket(runner, findings_root / slug(sig), args, known=known)
        summary = load_summary(out_dir) or summary
        fresh = new_buckets(summary)
    if summary["buckets"]:
        print(f"\ntraces: {findings_root}/<bucket>/  (next: "
              f"{Path(sys.argv[0]).name} triage --bin {args.bin} {out_dir})")
    worker_errors = tot.get("worker_errors", 0)
    if worker_errors > 0:
        print(f"error: {worker_errors} worker session(s) failed with exceptions",
              file=sys.stderr)
    lock_file.close()
    return 1 if (fresh or worker_errors > 0) else 0


def minimize_bucket(runner: Runner, bucket_dir: Path,
                    args: argparse.Namespace,
                    known: dict | None = None) -> None:
    # Read each trace once: the line count is only needed for picking the
    # shortest one, but the chosen trace's text is passed to minimize() too.
    traces = []
    for path in bucket_dir.glob("seed-*.test"):
        content = path.read_text(encoding="utf-8", errors="replace")
        traces.append((len(content.splitlines()), path, content))
    traces.sort(key=lambda t: t[0])
    unreproduced = bucket_dir / "UNREPRODUCED"
    if (not traces or (bucket_dir / "minimized.test").exists()
            or unreproduced.exists()):
        return
    sig = (bucket_dir / "SIGNATURE").read_text().strip()
    print(f"minimizing [{sig}] from {traces[0][1].name}", flush=True)
    side: dict = {}
    text, outcome = minimize(runner, traces[0][2],
                             args.minimize_seconds, args.jobs,
                             lambda m: print("  " + m, flush=True), side,
                             getattr(args, "hang_timeout", 0.0))
    for side_sig, trace in side.items():
        dest = bucket_dir.parent / slug(side_sig)
        dest.mkdir(parents=True, exist_ok=True)
        (dest / "SIGNATURE").write_text(side_sig + "\n")
        (dest / "from-minimizer.test").write_text(trace)
    if side:
        out_dir = bucket_dir.parent.parent
        summary = load_summary(out_dir)
        if summary:
            buckets_tbl = summary.setdefault("buckets", {})
            counts_tbl = summary.setdefault("counts", {})
            known_tbl = summary.setdefault("known", {})
            for side_sig in side:
                buckets_tbl.setdefault(side_sig, [])
                counts_tbl[side_sig] = max(1, counts_tbl.get(side_sig, 0))
                if known and side_sig in known:
                    known_tbl[side_sig] = known[side_sig]
            write_json_atomic(out_dir / "summary.json", summary)
    if not bucket_dir.is_dir():
        print("  the bucket was cleared away meanwhile")
        return
    if outcome is None:
        print("  does not reproduce by replay (nondeterministic?)")
        unreproduced.write_text(
            f"{traces[0][1].name} did not reproduce when replayed (strict and lenient): "
            "timing- or load-dependent?  Delete this file to try again.\n")
        return
    (bucket_dir / "minimized.test").write_text(text)
    (bucket_dir / "minimized.report.txt").write_text(
        f"signature: {outcome.signature}\n\n{outcome.report}\n")
    if outcome.signature != sig:
        # Minimisation can surface a different root cause. Keep the bucket
        # key, SIGNATURE file and known-finding matching in sync.
        new_dir = bucket_dir.parent / slug(outcome.signature)
        if new_dir != bucket_dir:
            if new_dir.exists():
                print(f"  signature changed to {outcome.signature} but bucket "
                      f"{new_dir.name} already exists; leaving both")
                return
            bucket_dir.rename(new_dir)
            bucket_dir = new_dir
        (bucket_dir / "SIGNATURE").write_text(outcome.signature + "\n")
        # The report and --known matching read summary.json, not the bucket
        # directories, so rename the keys there too.
        out_dir = bucket_dir.parent.parent
        summary = load_summary(out_dir)
        renamed = False
        for key in ("buckets", "counts", "known"):
            table = summary.get(key) or {}
            if sig in table:
                table[outcome.signature] = table.pop(sig)
                summary[key] = table
                renamed = True
        if renamed:
            write_json_atomic(out_dir / "summary.json", summary)
        print(f"  signature updated to {outcome.signature}")


def print_summary(summary: dict) -> None:
    state = ("" if summary.get("complete", True) else
             " (interrupted)" if summary.get("interrupted") else
             " (still running)")
    print(f"\n== {summary['sessions']} sessions in {summary['seconds']} s"
          f"{state} ==")
    buckets = summary["buckets"]
    known = summary.get("known") or {}
    if not buckets:
        print("no findings")
    for sig, seeds in sorted(buckets.items(),
                             key=lambda kv: -bucket_count(summary, kv[0])):
        count = bucket_count(summary, sig)
        shown = ", ".join(str(s) for s in seeds[:8])
        more = "" if count <= 8 else f", ... ({count} seeds)"
        tag = f"  [known: {known[sig]}]" if sig in known else ""
        print(f"{count:5d}  {sig}{tag}\n         seeds: {shown}{more}")
    if known:
        print(f"\n{len(new_buckets(summary))} new bucket(s), "
              f"{len(known)} known")
    stats = summary["stats"]
    if stats:
        keys = ("statements", "checks", "diff_queries", "diff_variants",
                "diff_tolerated", "partial_cursors", "explain_checks",
                "pure_pipeline_queries", "spilled_queries", "sweeps",
                "sweep_points", "sweep_fired", "injections",
                "tolerated_failures", "ignored_findings", "crashes",
                "reopens", "evicted_pages", "uncommitted_spill_evictions",
                "spill_bytes", "max_partition_depth", "skew_fallbacks")
        print("\npressure: " + " ".join(
            f"{k}={stats[k]}" for k in keys if k in stats))
    if summary.get("operators"):
        print("pipeline operators seen: " + " ".join(
            f"{k}={v}" for k, v in sorted(summary["operators"].items())))
    routes = summary.get("routes") or {}
    if routes:
        totals: dict[str, int] = {}
        for name, n in routes.items():
            route = name.rsplit(" => ", 1)[-1]
            totals[route] = totals.get(route, 0) + n
        print("executor routes (EXPLAIN ANALYZE): " + " ".join(
            f"{k}={v}" for k, v in sorted(totals.items())))


def bucket_rows(out_dir: Path) -> list[dict]:
    """One row per bucket of a campaign directory: signature, count, whether
    it is already filed, and the best trace to start from."""
    summary = load_summary(out_dir)
    known = summary.get("known") or {}
    rows = []
    root = out_dir / "findings"
    for bucket in sorted(p for p in root.glob("*") if p.is_dir()):
        sig_file = bucket / "SIGNATURE"
        if not sig_file.exists():
            continue
        sig = sig_file.read_text().strip()
        trace = next((p for p in (bucket / "minimized.test",
                                  bucket / "from-minimizer.test",
                                  *sorted(bucket.glob("seed-*.test")))
                      if p.exists()), None)
        ops = (len(split_trace(trace.read_text(encoding="utf-8", errors="replace"))[1])
               if trace else 0)
        rows.append({
            "signature": sig,
            "count": (bucket_count(summary, sig)
                      if sig in summary.get("buckets", {}) else 0),
            "known": known.get(sig, ""),
            "minimized": (bucket / "minimized.test").exists(),
            "unreproduced": (bucket / "UNREPRODUCED").exists(),
            "trace": str(trace.relative_to(out_dir)) if trace else "",
            "ops": ops,
        })
    rows.sort(key=lambda r: (bool(r["known"]), -r["count"], r["signature"]))
    return rows


# --------------------------------------------------------------------------
# Entry points
# --------------------------------------------------------------------------


def cmd_minimize(args: argparse.Namespace) -> int:
    runner = make_runner(args)
    text = Path(args.file).read_text(encoding="utf-8", errors="replace")
    side: dict = {}
    minimized, outcome = minimize(runner, text, args.seconds, args.jobs,
                                  lambda m: print(m, flush=True), side,
                                  args.hang_timeout)
    out = Path(args.out or (args.file + ".min"))
    for sig, trace in side.items():
        side_path = out.with_name(out.name + f".side-{slug(sig)}.test")
        side_path.write_text(trace)
        print(f"side finding [{sig}] written to {side_path}")
    if outcome is None:
        print("the trace does not reproduce")
        return 0
    out.write_text(minimized)
    print(f"written {out}\nsignature: {outcome.signature}\n{outcome.report}")
    return 1


def replay_verdict(recorded: Optional[str], outcome: Outcome) -> str:
    """How a replay compares with the signature the trace was filed under."""
    if outcome.ok:
        return "FIXED" if recorded else "ok"
    if recorded is None:
        return "FAILS"
    return "STILL-FAILS" if outcome.signature == recorded else "CHANGED"


def cmd_replay(args: argparse.Namespace) -> int:
    runner = make_runner(args)
    files = trace_files(args.files)
    if not files:
        sys.exit("no .test file to replay")

    def one(path: Path) -> tuple[Path, Optional[str], Outcome]:
        text = path.read_text(encoding="utf-8", errors="replace")
        return path, recorded_signature(text), runner.replay(text,
                                                             args.lenient)

    with concurrent.futures.ThreadPoolExecutor(
            max_workers=max(1, min(args.jobs, len(files)))) as pool:
        results = list(pool.map(one, files))
    if len(results) == 1:
        outcome = results[0][2]
        print(f"signature: {outcome.signature}\n{outcome.report}")
        return 0 if outcome.ok else 1
    failed = 0
    for path, recorded, outcome in results:
        verdict = replay_verdict(recorded, outcome)
        failed += not outcome.ok
        detail = "" if outcome.ok else f"  [{outcome.signature}]"
        if verdict == "CHANGED":
            detail += f"  (filed as [{recorded}])"
        print(f"{verdict:12s}{path}{detail}")
    print(f"\n{failed} of {len(results)} trace(s) fail")
    return 1 if failed else 0


def cmd_triage(args: argparse.Namespace) -> int:
    """Minimizes one trace of every bucket of a finished campaign."""
    runner = make_runner(args)
    out_dir = Path(args.dir)
    root = out_dir / "findings"
    if not root.is_dir():
        print(f"{root}: no findings directory; run the campaign first",
              file=sys.stderr)
        return 2
    known = (load_summary(out_dir).get("known") or {})
    for bucket in sorted(p for p in root.iterdir() if p.is_dir()):
        if not (bucket / "SIGNATURE").exists():
            continue
        sig = (bucket / "SIGNATURE").read_text().strip()
        if sig in known and not args.all:
            continue
        minimize_bucket(runner, bucket, args)
    for bucket in sorted(p for p in root.iterdir() if p.is_dir()):
        if not (bucket / "SIGNATURE").exists():
            continue
        sig = (bucket / "SIGNATURE").read_text().strip()
        mini = bucket / "minimized.test"
        if mini.exists():
            _, ops = split_trace(mini.read_text(encoding="utf-8", errors="replace"))
            print(f"[{sig}] -> {len(ops)} ops: {mini}")
        elif (bucket / "from-minimizer.test").exists():
            print(f"[{sig}] -> side finding: {bucket / 'from-minimizer.test'}")
        elif sig in known:
            print(f"[{sig}] -> known: {known[sig]}")
        else:
            print(f"[{sig}] -> not reproduced by replay")
    return 0


def cmd_report(args: argparse.Namespace) -> int:
    out_dir = Path(args.dir)
    summary = load_summary(out_dir)
    if not summary:
        sys.exit(f"{out_dir / 'summary.json'}: missing or unreadable")
    rows = bucket_rows(out_dir)
    if args.json:
        print(json.dumps({"summary": summary, "buckets": rows}, indent=1))
        return 0
    print_summary(summary)
    if rows:
        print("\ntraces (relative to the campaign directory):")
    for row in rows:
        state = ("known" if row["known"] else
                 "minimized" if row["minimized"] else
                 "unreproduced" if row["unreproduced"] else "raw")
        print(f"  [{state}] {row['ops']} ops  {row['trace']}\n"
              f"      {row['signature']}")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--bin", required=True, help="path to sql_ooc_fuzz")
        p.add_argument("--op-timeout", type=float, default=120.0,
                       help="seconds one op may run before it is a hang")
        p.add_argument("--session-timeout", type=float, default=900.0)
        p.add_argument("--jobs", type=int,
                       default=max(1, (os.cpu_count() or 32) // 2))
        p.add_argument("--rss-limit-mb", type=int, default=0,
                       help="kill and flag any child exceeding this physical "
                            "RSS in MiB (0: disabled)")
        lsan_group = p.add_mutually_exclusive_group()
        lsan_group.add_argument(
            "--detect-leaks", dest="detect_leaks", action="store_const",
            const=True, default=None,
            help="force ASan LeakSanitizer on in children (default on Linux)")
        lsan_group.add_argument(
            "--disable-lsan", "--no-detect-leaks", dest="detect_leaks",
            action="store_const", const=False,
            help="disable ASan LeakSanitizer (ASAN_OPTIONS detect_leaks=0)")
        p.add_argument("--no-symbolize", action="store_true",
                       help="skip gdb backtrace symbolization on crashes")
        p.add_argument("--env", action="append", help="KEY=VALUE for children")

    def hang(p: argparse.ArgumentParser) -> None:
        p.add_argument("--hang-timeout", type=float, default=30.0,
                       help="op timeout while shrinking a hang (0: keep "
                            "--op-timeout for every candidate)")

    run = sub.add_parser("run", help="run a campaign of seeded sessions")
    common(run)
    hang(run)
    run.add_argument("--out", required=True)
    run.add_argument("--work", default="",
                     help="scratch directory of the sessions (default: "
                          "<out>/work); a tmpfs keeps the databases off disk")
    run.add_argument("--resume", action="store_true",
                     help="add to the totals and buckets already in <out>")
    run.add_argument("--seeds", help="A:B (half-open); default: unbounded")
    run.add_argument("--start", type=int, default=0)
    run.add_argument("--minutes", type=float, default=0.0)
    run.add_argument("--seconds", type=float, default=20.0,
                     help="generation time per session")
    run.add_argument("--scale", type=int, default=0)
    run.add_argument("--flavor", default="",
                     help="comma-separated flavours to cycle through")
    run.add_argument("--known", action="append",
                     help="directory (or .test file) of findings already "
                          "filed: sessions step over them where they can, "
                          "their buckets are labelled known, and only new "
                          "buckets make the exit status 1")
    run.add_argument("--ignore", default="",
                     help="';'-separated signature substrings to step over")
    run.add_argument("--skip-ops", default="",
                     help="','-separated op kinds the generator leaves out "
                          "(e.g. compact), for a known crash or hang")
    run.add_argument("--max-traces", type=int, default=0,
                     help="traces kept per bucket (0: all)")
    run.add_argument("--minimize", action="store_true")
    run.add_argument("--minimize-seconds", type=float, default=600.0)
    run.add_argument("--verbose", action="store_true")
    run.set_defaults(func=run_campaign, parser=run)

    mini = sub.add_parser("minimize", help="shrink one failing trace")
    common(mini)
    hang(mini)
    mini.add_argument("file")
    mini.add_argument("--out")
    mini.add_argument("--seconds", type=float, default=900.0)
    mini.set_defaults(func=cmd_minimize)

    rep = sub.add_parser(
        "replay", help="replay traces and classify them",
        description="Replays every given trace (directories are searched "
                    "for *.test).  With several traces, one verdict line "
                    "each: STILL-FAILS / CHANGED / FIXED against the "
                    "signature the trace was filed under, FAILS / ok for a "
                    "trace without one.")
    common(rep)
    rep.add_argument("files", nargs="+", metavar="file-or-dir")
    rep.add_argument("--lenient", action="store_true")
    rep.set_defaults(func=cmd_replay)

    tri = sub.add_parser("triage",
                         help="minimize one trace of every campaign bucket")
    common(tri)
    hang(tri)
    tri.add_argument("dir")
    tri.add_argument("--seconds", type=float, default=600.0,
                     dest="minimize_seconds",
                     help="minimization budget per bucket")
    tri.add_argument("--all", action="store_true",
                     help="also minimize the buckets labelled known")
    tri.set_defaults(func=cmd_triage)

    summ = sub.add_parser("report", help="print the summary of a campaign")
    summ.add_argument("dir")
    summ.add_argument("--json", action="store_true",
                      help="machine-readable summary and bucket list")
    summ.set_defaults(func=cmd_report)

    args = parser.parse_args(argv)
    if hasattr(args, "jobs") and args.jobs < 1:
        parser.error("--jobs must be at least 1")
    for item in getattr(args, "env", None) or []:
        key, separator, _ = item.partition("=")
        if not separator or not key:
            parser.error("--env must be KEY=VALUE (VALUE may be empty)")
    if (getattr(args, "minutes", 0) > 0 and
            args.minutes * 60 < getattr(args, "session_timeout", 0)):
        print("warning: --minutes is shorter than --session-timeout; "
              "in-flight sessions may overrun the requested budget",
              file=sys.stderr)
    _STOP.clear()
    handlers = {}
    if threading.current_thread() is threading.main_thread():
        for signum in (signal.SIGINT, signal.SIGTERM):
            handlers[signum] = signal.signal(signum, _interrupt)
    try:
        return args.func(args)
    except KeyboardInterrupt:
        _STOP.set()
        kill_live_children()
        print("interrupted", flush=True)
        return 130
    finally:
        for signum, old in handlers.items():
            signal.signal(signum, old)


if __name__ == "__main__":
    sys.exit(main())
