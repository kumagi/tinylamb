#!/usr/bin/env python3
"""Gantt chart for a DISTRIBUTED ctest run (local machine + remote worker box).

ctest itself does not report per-test *start* timestamps (JUnit output only
carries durations), so this script schedules the tests itself: it enumerates
the selection with `ctest -N`, then a pool of local and remote worker slots
pulls test indices from one global queue and runs each test in a dedicated
single-test `ctest -I n,n` invocation — keeping ctest's own semantics for
working directory, environment, and per-test TIMEOUT. Start/end wall times
are measured on this machine's clock, so every bar is exact.

Output: ONE self-contained HTML file (same renderer as build_gantt.py):
X = time, Y = one row per ctest worker slot on both machines,
bar = one test colored pass/fail/skip (hover = name, host, duration,
exit code, failure output; wheel = zoom, drag = pan, URL #startMs-endMs).
The utilization strip shows tests in flight per machine — i.e. real-time
slot congestion of the distributed test run.

Usage:
  python3 scripts/ctest_gantt.py [--build-dir build] [-R REGEX] [-E REGEX]
                                 [--local-jobs 32] [--remote-jobs 24]
                                 [--remote-host 100.64.206.43] [--no-sync]
                                 [--local-only] [--out PATH]
"""

from __future__ import annotations

import argparse
import atexit
import collections
import html as html_mod
import math
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_gantt as bg  # noqa: E402  (shared renderer/template)
from distributed_ctest import quote_remote_path, run_rsync  # noqa: E402

REPO = Path(__file__).resolve().parent.parent
DEFAULT_REMOTE_HOST = "100.64.206.43"


def ssh_base() -> list[str]:
    return [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=8",
        "-o", "ServerAliveInterval=15",
        "-o", "ControlPersist=180",
    ]


def cm_path(uid: int, k: int) -> str:
    # Include the process id so concurrent runs (even with the same uid)
    # never share a ControlMaster socket.
    return f"/tmp/ctest_gantt_cm_{uid}_{os.getpid()}_{k}"


def close_control_masters(masters: list[tuple[str, str]]) -> None:
    """Cleanly terminate all tracked SSH ControlMaster sockets (idempotent)."""
    while masters:
        remote_host, control_path = masters.pop()
        try:
            subprocess.run(
                ["ssh", "-o", "BatchMode=yes", "-O", "exit", "-S", control_path, remote_host],
                capture_output=True,
                timeout=5,
                check=False,
            )
        except Exception:  # noqa: BLE001
            pass
        try:
            if os.path.exists(control_path):
                os.unlink(control_path)
        except OSError:
            pass


def enumerate_tests(build_dir: str, filt: list[str]) -> list[tuple[int, str]]:
    out = subprocess.run(
        ["ctest", "--test-dir", build_dir, "-N", *filt],
        cwd=REPO, capture_output=True, text=True, check=True,
    ).stdout
    return [(int(m[1]), m[2].strip()) for m in re.finditer(r"Test\s+#(\d+): (.+)", out)]


class WorkQueue:
    """FIFO queue with a front-insert for requeued (transiently failed) tests.

    A plain SimpleQueue would append a retry after all the worker sentinels
    that were queued up front, so no worker would ever pick it up.
    """

    def __init__(self):
        self._items = collections.deque()
        self._cv = threading.Condition()

    def put(self, item):
        with self._cv:
            self._items.append(item)
            self._cv.notify()

    def put_front(self, item):
        with self._cv:
            self._items.appendleft(item)
            self._cv.notify()

    def get(self):
        with self._cv:
            while not self._items:
                self._cv.wait()
            return self._items.popleft()


class Scheduler:
    def __init__(self, args, build_abs: Path, filt: list[str], remote_root: str | None,
                 nmaster: int):
        self.args, self.build_abs, self.filt = args, build_abs, filt
        self.remote_root = remote_root
        self.nmaster = max(1, nmaster)
        self.events: list[dict] = []
        self.lock = threading.Lock()
        self.done = 0
        self.t_start = time.monotonic()

    def cmd_for(self, host: str, widx: int, idx: int) -> tuple[list[str], Path | None]:
        if host == "local":
            return (["ctest", "--test-dir", str(self.build_abs),
                     "--output-on-failure", "-I", f"{idx},{idx}", *self.filt], REPO)
        test_dir = quote_remote_path(f"{self.remote_root}/{self.args.build_dir}")
        rest = ["--output-on-failure", "-I", f"{idx},{idx}", *self.filt]
        ctest_cmd = f"ctest --test-dir {test_dir} " + " ".join(
            shlex.quote(x) for x in rest
        )
        timeout_sec = max(1, int(math.ceil(self.args.test_timeout)))
        remote_cmd = (
            f"timeout --signal=TERM --kill-after=10 {timeout_sec} {ctest_cmd}"
        )
        # sshd MaxSessions (~10) bounds channels per multiplexed connection, so
        # workers round-robin over several persistent masters. Pass -tt so
        # killing ssh delivers SIGHUP to the remote PTY process group.
        ssh = ssh_base() + ["-tt",
                            "-o", "ControlMaster=auto",
                            "-o", f"ControlPath={cm_path(os.getuid(), widx % self.nmaster)}"]
        return (ssh + [self.args.remote_host, remote_cmd], None)

    def worker(self, host: str, widx: int, q) -> None:
        while True:
            item = q.get()
            if item is None:
                break
            idx, name, attempt = item
            cmd, cwd = self.cmd_for(host, widx, idx)
            t0 = time.monotonic() - self.t_start
            timed_out = False
            try:
                proc = subprocess.Popen(
                    cmd, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, errors="replace", start_new_session=True,
                )
                try:
                    stdout, stderr = proc.communicate(timeout=self.args.test_timeout)
                    rc = proc.returncode
                    out = (stdout or "") + (stderr or "")
                except subprocess.TimeoutExpired:
                    rc, timed_out = -1, True
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except OSError:
                        proc.kill()
                    try:
                        stdout, stderr = proc.communicate(timeout=5)
                    except subprocess.TimeoutExpired:
                        stdout, stderr = "", ""
                    # Keep both streams: the diagnostics that explain a timeout
                    # (assertions, sanitizer reports, ssh errors) are often only
                    # on stderr.
                    out = (stdout or "") + (stderr or "")
            except Exception as e:
                rc = -2
                out = f"worker exception: {type(e).__name__}: {e}"
            t1 = time.monotonic() - self.t_start
            # ssh transport errors (rc 255 with no ctest banner): requeue a few
            # times — channel-open throttling is transient.
            transport_error = (
                host == "remote" and rc == 255
                and not re.search(r"Test\s+#\d+:", out)
            )
            if transport_error and attempt < 3:
                time.sleep(0.2 * attempt)
                q.put_front((idx, name, attempt + 1))
                continue
            has_test_banner = bool(re.search(rf"Test\s+#{idx}:", out))
            skipped = bool(re.search(
                r"^\s*\d+/\d+ Test\s+#\d+:.*?\.{2,}\*\*\*(?:Skipped|Not Run)\b",
                out, re.MULTILINE))
            if timed_out:
                kind, note = "fail", f"runner-timeout-{self.args.test_timeout}s"
            elif rc == 0 and not has_test_banner:
                kind, note = "fail", "no-test-selected"
            elif rc == 0 and not skipped:
                kind, note = "pass", None
            elif skipped and rc == 0:
                kind, note = "skip", None
            elif "***Timeout" in out:
                kind, note = "fail", "ctest-timeout"
            elif transport_error:
                kind, note = "fail", "ssh-transport-error"
            else:
                kind, note = "fail", None
            tail = ""
            if kind == "fail":
                tail = "\n".join(out.strip().splitlines()[-25:])[-2000:]
            with self.lock:
                self.done += 1
                self.events.append({
                    "host": host, "worker": widx, "idx": idx, "name": name,
                    "t0": round(t0 * 1000), "t1": round(t1 * 1000),
                    "dur": round((t1 - t0) * 1000), "kind": kind, "rc": rc,
                    "note": note, "tail": tail,
                })
                print(f"[{self.done:5d}] {t1:8.1f}s {host:>6} {kind:<4} "
                      f"{t1 - t0:6.2f}s  #{idx} {name}", flush=True)


def util_series(evs: list[tuple[int, int]], total: int, nb: int = 400) -> list[int]:
    bw = total / nb
    spans = sorted(evs)
    res, ends, j = [], [], 0
    for i in range(nb):
        mid = (i + 0.5) * bw
        while j < len(spans) and spans[j][0] <= mid:
            ends.append(spans[j][1])
            j += 1
        ends = [e for e in ends if e > mid]
        res.append(len(ends))
    return res


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build-dir", default="build")
    ap.add_argument("--remote-host", default=DEFAULT_REMOTE_HOST)
    ap.add_argument("--remote-root", default=None,
                    help="remote repo path (default: same as local)")
    ap.add_argument("--remote-name", default="evo-x2")
    ap.add_argument("--local-jobs", type=int, default=os.cpu_count() or 32)
    ap.add_argument("--remote-jobs", type=int, default=24)
    ap.add_argument("--no-sync", action="store_true", help="skip rsync to remote")
    ap.add_argument("--local-only", action="store_true")
    ap.add_argument("-R", "--tests-regex", default=None)
    ap.add_argument("-E", "--exclude-regex", default=None)
    ap.add_argument("--out", default=None, help="output HTML (default <build>/ctest_gantt.html)")
    ap.add_argument("--test-timeout", type=int, default=600,
                    help="per-test runner timeout seconds (default 600, matches add_scale_test)")
    ap.add_argument("--no-run", action="store_true",
                    help="do not run tests; re-render from <build>/ctest_gantt_events.json")
    args = ap.parse_args()

    host = socket.gethostname().split(".")[0] or "local"
    build_abs = (REPO / args.build_dir).resolve()
    if not (build_abs / "CTestTestfile.cmake").exists():
        print(f"error: {build_abs} has no CTestTestfile.cmake — configure/build first", file=sys.stderr)
        return 2
    remote_root = args.remote_root or str(REPO)
    filt = []
    if args.tests_regex:
        filt += ["-R", args.tests_regex]
    if args.exclude_regex:
        filt += ["-E", args.exclude_regex]

    remote_name = args.remote_name
    events_path = build_abs / "ctest_gantt_events.json"
    warn: list[str] = []

    tests = None
    if args.no_run:
        import json
        if not events_path.exists():
            print(f"error: {events_path} not found — run without --no-run first", file=sys.stderr)
            return 2
        j = json.loads(events_path.read_text())
        host, remote_name = j["host"], j["remote_name"]
        L, R = j["local_jobs"], j["remote_jobs"]
        evs, warn = j["events"], j.get("warn", [])
    else:
      started_masters: list[tuple[str, str]] = []
      atexit.register(close_control_masters, started_masters)
      try:
        L, R = max(1, args.local_jobs), max(0, args.remote_jobs)
        if args.local_only:
          R = 0
        nmaster = max(1, min(6, -(-R // 8)))  # stay under sshd MaxSessions per master
        if R:
            # Bootstrap persistent masters serially (also serves as the reachability probe).
            ok = 0
            for k in range(nmaster):
                cp = cm_path(os.getuid(), k)
                try:
                    subprocess.run(
                        ssh_base() + ["-o", "ControlMaster=yes",
                                      "-o", f"ControlPath={cp}",
                                      args.remote_host, "true"],
                        capture_output=True, timeout=20, check=True)
                    started_masters.append((args.remote_host, cp))
                    ok += 1
                except Exception:  # noqa: BLE001
                    if os.path.exists(cp):
                        started_masters.append((args.remote_host, cp))
                    break
            if ok == 0:
                print(f"warning: remote {args.remote_host} unreachable; local-only", file=sys.stderr)
                warn.append(f"remote {args.remote_host} unreachable — local-only ctest run")
                R = 0
            else:
                nmaster = ok
                if not args.no_sync:
                    print(f"syncing test artifacts to {args.remote_host}:{remote_root}/{args.build_dir} ...")
                    try:
                        run_rsync(REPO, args.build_dir, args.remote_host, remote_root)
                    except (subprocess.CalledProcessError, OSError) as e:
                        print(f"warning: rsync to {args.remote_host} failed ({e}); local-only", file=sys.stderr)
                        warn.append(f"rsync to {args.remote_host} failed — local-only ctest run")
                        R = 0

        tests = enumerate_tests(str(build_abs), filt)
        if not tests:
            print("error: ctest selected 0 tests", file=sys.stderr)
            return 2
        print(f"running {len(tests)} tests: {L} local + {R} remote worker slots ...")

        q = WorkQueue()
        for it in tests:
            q.put((it[0], it[1], 1))
        for _ in range(L + R):
            q.put(None)

        sched = Scheduler(args, build_abs, filt, remote_root, nmaster)
        threads = ([threading.Thread(target=sched.worker, args=("local", i, q), daemon=True)
                    for i in range(L)]
                   + [threading.Thread(target=sched.worker, args=("remote", i, q), daemon=True)
                      for i in range(R)])
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        evs = sched.events
        import json
        events_path.write_text(json.dumps({
            "host": host, "remote_name": remote_name, "local_jobs": L,
            "remote_jobs": R, "warn": warn, "events": evs}))
      finally:
        close_control_masters(started_masters)

    # `default=` only helps when evs is empty: if every test finished in under
    # 1 ms its rounded t1 is 0, which would divide by zero in the utilization
    # and bucket computations below. Keep a positive span in both cases.
    total_ms = max(1.0, max((e["t1"] for e in evs), default=0.0))
    B = bg.Bands(host, remote_name)
    b_l = B.new_band(f"{host} — ctest workers", "cores", "local")
    r_l = B.first_row(b_l, f"{host} W", L)
    rmap = {("local", i): r_l + i for i in range(L)}
    if R:
        b_r = B.new_band(f"{remote_name} — ctest workers", "cores", "remote")
        r_r = B.first_row(b_r, f"{remote_name} W", R)
        for i in range(R):
            rmap[("remote", i)] = r_r + i

    tasks = []
    for e in sorted(evs, key=lambda e: e["t0"]):
        tasks.append({
            "r": rmap[(e["host"], e["worker"])], "t0": e["t0"], "t1": e["t1"],
            "dur": e["dur"], "kind": e["kind"], "label": e["name"],
            "out": e["name"], "exit": e["rc"], "note": e["note"],
            # Shared template fields used by build_gantt; neutral for ctest.
            # ws must be None, not 0: the template draws a fake queue-wait bar
            # for any non-null ws earlier than t0.
            "bytes": 0, "ws": None,
        })
    util = {
        "bucket_ms": total_ms / 400,
        "local": util_series([(e["t0"], e["t1"]) for e in evs if e["host"] == "local"], total_ms),
        "remote": util_series([(e["t0"], e["t1"]) for e in evs if e["host"] == "remote"], total_ms),
    }
    busy = {m: sum(e["dur"] for e in evs if e["host"] == m) / 1000.0 for m in ("local", "remote")}
    caps = {"local": L, "remote": R}
    counts = {k: sum(1 for e in evs if e["kind"] == k) for k in ("pass", "fail", "skip")}

    meta = {
        "title": (f"tinylamb distributed ctest — {host}"
                  + (f" + {remote_name}" if R else "")
                  + f" ({len(evs)} tests)"),
        "host": host, "remoteName": remote_name,
        "util_label": "tests in flight / worker capacity",
    }
    if warn:
        meta["warn"] = warn

    # ---- sections (own renderer; shares build_gantt.TEMPLATE) ----
    stats = [
        f"<div>ctest wall time <b>{bg.fmt_s(total_ms)}</b></div>",
        f"<div>tests <b>{len(evs)}</b> — pass <b>{counts['pass']}</b>"
        f", fail <b>{counts['fail']}</b>, skip <b>{counts['skip']}</b></div>",
        f"<div>{host} worker util <b>{busy['local'] / (L * total_ms / 1000.0) * 100:.1f}%</b>"
        f" ({busy['local']:.0f} CPU-s)</div>",
    ]
    if R and total_ms:
        stats.append(f"<div>{remote_name} worker util <b>{busy['remote'] / (R * total_ms / 1000.0) * 100:.1f}%</b>"
                     f" ({busy['remote']:.0f} CPU-s)</div>")
    if warn:
        stats.append("<div class='warn'>⚠ " + " · ⚠ ".join(warn) + "</div>")

    legend = """
  <span><i class="sw" style="background:#4ade80"></i>pass</span>
  <span><i class="sw" style="background:#ef4444"></i>fail</span>
  <span><i class="sw" style="background:#64748b"></i>skip</span>
  <label><input type="checkbox" id="heat"> color by duration</label>
  <span class="hint">wheel=zoom &middot; drag=pan &middot; dbl-click=fit &middot; hover=detail &middot; URL #startMs-endMs=deep-link</span>
"""

    top = sorted(tasks, key=lambda t: -t["dur"])[:15]
    tt = ["<h2>Top 15 slowest tests</h2><table><tr><th>#</th><th class='l'>test</th>"
          "<th>row</th><th>dur</th><th>start→end</th></tr>"]
    for i, t in enumerate(top, 1):
        row = B.rows[t["r"]]
        tt.append(f"<tr><td>{i}</td><td class='l'>{html_mod.escape(str(t['out']))}</td><td>{html_mod.escape(str(row['label']))}</td>"
                  f"<td>{bg.fmt_s(t['dur'])}</td><td>{bg.fmt_s(t['t0'])} → {bg.fmt_s(t['t1'])}</td></tr>")
    tt.append("</table>")
    topsec = "".join(tt)

    fails = [e for e in evs if e["kind"] == "fail"]
    fs = ["<h2>Failures</h2>"]
    if fails:
        fs.append("<table><tr><th>host</th><th>#</th><th class='l'>test</th><th>rc</th><th class='l'>tail</th></tr>")
        for e in fails[:60]:
            tail = html_mod.escape(e["tail"][-1200:]).replace("\n", "<br>")
            fs.append(f"<tr><td>{e['host']}</td><td>{e['idx']}</td><td class='l'>{html_mod.escape(e['name'])}</td>"
                      f"<td>{e['rc']}</td><td class='l'><code style='font-size:10px'>{tail}</code></td></tr>")
        fs.append("</table>")
        if len(fails) > 60:
            fs.append(f"<div class='hint'>… and {len(fails) - 60} more</div>")
    else:
        fs.append("<div>all tests passed 🎉</div>")

    # cluster-wide idle windows (no test running anywhere)
    spans = sorted((t["t0"], t["t1"]) for t in tasks)
    merged: list[list[int]] = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    gaps, prev = [], 0
    for a, b in merged:
        if a - prev > 300:
            gaps.append((a - prev, prev, a))
        prev = max(prev, b)
    if total_ms - prev > 300:
        gaps.append((total_ms - prev, prev, total_ms))
    gaps.sort(reverse=True)
    fs.append("<h2>Idle windows (no test running on either machine)</h2>")
    if gaps:
        fs.append("<table><tr><th>idle</th><th>from</th><th>to</th></tr>")
        for dur, a, b in gaps[:10]:
            fs.append(f"<tr><td>{bg.fmt_s(dur)}</td><td>{bg.fmt_s(a)}</td><td>{bg.fmt_s(b)}</td></tr>")
        fs.append("</table>")
    else:
        fs.append("<div>no idle window &gt; 0.3s across the cluster</div>")
    gapsec = "".join(fs)

    data = {
        "meta": {**meta, "total": total_ms,
                 "maxdur": max((t["dur"] for t in tasks), default=1)},
        "bands": B.bands, "rows": B.rows, "caps": caps, "util": util,
        "tasks": [{k: t.get(k) for k in ("r", "t0", "t1", "dur", "kind", "label",
                                         "out", "bytes", "exit", "note", "ws")}
                  for t in tasks],
    }
    out_path = Path(args.out) if args.out else build_abs / "ctest_gantt.html"
    out_html = (bg.TEMPLATE
                .replace("__TITLE__", html_mod.escape(meta["title"]))
                .replace("__STATS__", "\n".join(stats))
                .replace("__LEGEND__", legend)
                .replace("__TOPSEC__", topsec)
                .replace("__GAPSEC__", gapsec)
                .replace("__DATA__", json_dumps(data)))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(out_html)
    print(f"\ndone: {counts['pass']} pass / {counts['fail']} fail / {counts['skip']} skip "
          f"in {total_ms / 1000:.1f}s  ({L}+{R} workers)\nchart: {out_path}")
    missing = (len(tests) - len(evs)) if tests is not None else 0
    if missing > 0:
        print(f"error: {missing} selected test(s) did not record a terminal event",
              file=sys.stderr)
    return 1 if (counts["fail"] or missing > 0) else 0


def json_dumps(obj) -> str:
    import json
    return json.dumps(obj, separators=(",", ":")).replace("</", "<\\/")


if __name__ == "__main__":
    sys.exit(main())
