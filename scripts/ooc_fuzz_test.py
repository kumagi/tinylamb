#!/usr/bin/env python3
"""Unit tests for scripts/ooc_fuzz.py (no fuzzer binary needed: the campaign
tests drive a stand-in `sql_ooc_fuzz` written below)."""

import contextlib
import io
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import ooc_fuzz  # noqa: E402


class ClassifyTest(unittest.TestCase):

  def test_clean_run(self):
    out = ooc_fuzz.classify(0, "STATS: checks=3 commits=1\nOK\n", "", "commit")
    self.assertTrue(out.ok)
    self.assertEqual(out.stats, {"checks": 3, "commits": 1})

  def test_finding_keeps_binary_signature(self):
    stdout = ("STATS: checks=1\nSHAPES: sort=2\nROUTE: 3 join => pipeline\n"
              "FINDING: op 7 `check full t0`: check full(t0) mismatch: x\n"
              "  expected 2 rows, engine returned 1\n"
              "SIGNATURE: check full(t#) mismatch\n")
    out = ooc_fuzz.classify(1, stdout, "", "check full t0")
    self.assertEqual(out.signature, "check full(t#) mismatch")
    self.assertEqual(out.failing_op, 7)
    self.assertIn("expected 2 rows", out.report)
    self.assertEqual(out.shapes, {"sort": 2})
    self.assertEqual(out.routes, {"join => pipeline": 3})

  def test_signal_crash_is_bucketed_by_op_kind(self):
    out = ooc_fuzz.classify(-signal.SIGSEGV, "", "", "compact t1")
    self.assertEqual(out.signature, "crash / SIGSEGV / compact")

  def test_sweep_names_the_wrapped_op(self):
    out = ooc_fuzz.classify(-signal.SIGABRT, "", "",
                            "sweep io 9 :: upd t0 all 0 0 1 0 vset 1 0 none 0 0")
    self.assertEqual(out.signature, "crash / SIGABRT / sweep io upd")

  def test_sanitizer_summary_wins(self):
    stderr = ("==1==ERROR: AddressSanitizer: heap-use-after-free\n"
              "SUMMARY: AddressSanitizer: heap-use-after-free a.cpp:3 in "
              "tinylamb::Foo::Bar\n")
    out = ooc_fuzz.classify(-signal.SIGABRT, "", stderr, "q ord=1 :: SELECT 1")
    self.assertEqual(
        out.signature,
        "crash / AddressSanitizer: heap-use-after-free in tinylamb::Foo::Bar"
        " / q")

  def test_session_timeout(self):
    out = ooc_fuzz.classify(None, "", "", "checkpoint")
    self.assertEqual(out.signature, "timeout / checkpoint")

  def test_watchdog_hang_keeps_signature(self):
    out = ooc_fuzz.classify(
        3, "FINDING: op ran longer than 5 s\nSIGNATURE: hang / q\n", "", "q x")
    self.assertEqual(out.signature, "hang / q")


class FrameTest(unittest.TestCase):

  def test_skips_harness_and_libc_frames(self):
    bt = ("#0  0x00007f in memcpy () from /lib/libc.so.6\n"
          "#1  0x000055 in tinylamb::(anonymous namespace)::OocSession::RunSql"
          " (this=0x1) at q.cpp:1\n"
          "#2  tinylamb::FullScanIterator::SeekLSTableRow (this=0x2) at "
          "t.cpp:1412\n")
    self.assertEqual(ooc_fuzz.top_engine_frame(bt),
                     "FullScanIterator::SeekLSTableRow")

  def test_no_engine_frame(self):
    self.assertIsNone(ooc_fuzz.top_engine_frame("#0  main () at m.cpp:1\n"))


class TraceTextTest(unittest.TestCase):

  HEADER = ["-- seed: 4",
            "-- profile: pool=65536 columnar=0 opmem=4096 spill=1 temp=0 "
            "route=1"]

  def test_split_and_join_round_trip(self):
    text = ooc_fuzz.join_trace(self.HEADER, ["create t0 1 2 3", "commit"])
    self.assertEqual(ooc_fuzz.split_trace(text),
                     (self.HEADER, ["create t0 1 2 3", "commit"]))

  def test_relax_profile(self):
    relaxed = ooc_fuzz.relax_profile(self.HEADER, "opmem")
    self.assertIn("opmem=0 ", relaxed[1])
    self.assertIn("pool=65536", relaxed[1])
    self.assertIsNone(ooc_fuzz.relax_profile(self.HEADER, "temp"))

  def test_set_failure_replaces_old_summary(self):
    header = ooc_fuzz.set_failure(self.HEADER + ["-- failure: old"], "a\nb")
    self.assertEqual(header[-1], "-- failure: a | b")
    self.assertEqual(sum(l.startswith("-- failure") for l in header), 1)

  def test_long_slugs_keep_distinct_suffixes(self):
    prefix = "a" * 110
    self.assertEqual(len(ooc_fuzz.slug(prefix)), 100)
    self.assertNotEqual(ooc_fuzz.slug(prefix), ooc_fuzz.slug(prefix + "b"))

  def test_slug(self):
    self.assertEqual(ooc_fuzz.slug("post-crash count(t#) mismatch"),
                     "post_crash_count_t_mismatch")


class DdminTest(unittest.TestCase):

  @staticmethod
  def needs(*required):
    return lambda ops: all(r in ops for r in required)

  def test_keeps_exactly_the_needed_ops(self):
    ops = [f"op{i}" for i in range(40)]
    out = ooc_fuzz.ddmin(ops, self.needs("op3", "op17", "op38"))
    self.assertEqual(out, ["op3", "op17", "op38"])

  def test_parallel_batches_reach_the_same_minimum(self):
    ops = [f"op{i}" for i in range(33)]
    fails = self.needs("op0", "op16", "op32")
    out = ooc_fuzz.ddmin(ops, fails,
                         many=lambda cands: [fails(c) for c in cands])
    self.assertEqual(out, ["op0", "op16", "op32"])

  def test_removals_that_only_work_alone_are_rechecked(self):
    # Either op1 or op2 may go, but not both.
    ops = ["op0", "op1", "op2", "op3"]
    fails = lambda c: "op0" in c and ("op1" in c or "op2" in c)  # noqa: E731
    out = ooc_fuzz.ddmin(ops, fails,
                         many=lambda cands: [fails(c) for c in cands])
    self.assertTrue(fails(out))
    self.assertEqual(len(out), 2)

  def test_never_returns_an_empty_trace(self):
    self.assertEqual(ooc_fuzz.ddmin(["only"], lambda ops: True), ["only"])


class FiledTraceTest(unittest.TestCase):

  def test_recorded_signature(self):
    text = ("-- sql_ooc_fuzz seed=1\n-- profile: pool=0\n"
            "-- failure: check full(t#) mismatch :: op 3 `check full t0`\n"
            "create t0\n")
    self.assertEqual(ooc_fuzz.recorded_signature(text),
                     "check full(t#) mismatch")
    self.assertIsNone(ooc_fuzz.recorded_signature("-- seed=1\ncreate t0\n"))
    # The in-process minimizer writes a summary without a signature.
    self.assertIsNone(
        ooc_fuzz.recorded_signature("-- failure: op 3 mismatch\ncreate t0\n"))

  def test_ignore_list_leaves_out_process_deaths(self):
    self.assertEqual(
        ooc_fuzz.ignore_list(["b mismatch", "crash / SIGABRT / compact",
                              "hang / commit", "a; b", "a drifted"]),
        "a drifted;b mismatch")

  def test_replay_verdict(self):
    ok = ooc_fuzz.Outcome(ooc_fuzz.OK)
    bad = ooc_fuzz.Outcome("x mismatch")
    self.assertEqual(ooc_fuzz.replay_verdict("x mismatch", bad), "STILL-FAILS")
    self.assertEqual(ooc_fuzz.replay_verdict("y mismatch", bad), "CHANGED")
    self.assertEqual(ooc_fuzz.replay_verdict("x mismatch", ok), "FIXED")
    self.assertEqual(ooc_fuzz.replay_verdict(None, bad), "FAILS")
    self.assertEqual(ooc_fuzz.replay_verdict(None, ok), "ok")


# Stand-in for sql_ooc_fuzz.  gen: seeds divisible by 3 fail a check (unless
# TINYLAMB_OOC_FUZZ_IGNORE names it), seeds divisible by 5 die on SIGABRT,
# seed 1000 and up never return.  replay: fails iff the trace has a `bad` op,
# hangs (exit 3) iff it has a `stall` op, dies iff it has an `abort` op.
FAKE_BINARY = r"""#!/bin/sh
set -f
cmd=$1
shift
seed=""
trace=""
op_timeout=""
replay_file=""
if [ "$cmd" = "replay" ]; then
  replay_file=$1
  shift
fi
while [ $# -gt 0 ]; do
  case "$1" in
    --seed) seed=$2; shift 2 ;;
    --trace) trace=$2; shift 2 ;;
    --op-timeout) op_timeout=$2; shift 2 ;;
    *) shift ;;
  esac
done

emit_finding() {
  text=$1
  sig=$2
  code=${3:-1}
  old_ifs=$IFS
  IFS=';'
  for ig in ${TINYLAMB_OOC_FUZZ_IGNORE:-}; do
    if [ -n "$ig" ]; then
      case "$sig" in
        *"$ig"*)
          IFS=$old_ifs
          printf 'STATS: statements=4 ignored_findings=1\nOK\n'
          exit 0
          ;;
      esac
    fi
  done
  IFS=$old_ifs
  printf 'STATS: statements=4 checks=2 spill_bytes=%d\n' "${#text}"
  printf 'FINDING: %s\nSIGNATURE: %s\n' "$text" "$sig"
  exit "$code"
}

if [ "$cmd" = "gen" ]; then
  compact=1
  case "${TINYLAMB_OOC_FUZZ_SKIP_OPS:-}" in
    *compact*) compact=0 ;;
  esac
  {
    printf '%s\n' "-- sql_ooc_fuzz seed=$seed" '-- profile: pool=4096 spill=1'
    printf 'create t0\n'
    if [ "$compact" -eq 1 ]; then printf 'compact t0\n'; fi
    printf 'ins t0 %s\n' "$seed"
    if [ $((seed % 5)) -ne 0 ]; then printf 'bad\n'; fi
    printf 'check full t0\n'
  } > "$trace"
  if [ "$seed" -ge 1000 ]; then
    exec sleep 600
  fi
  if [ $((seed % 5)) -eq 0 ]; then
    kill -ABRT $$
  fi
  if [ $((seed % 3)) -eq 0 ]; then
    emit_finding 'op 3 `check full t0`: check full(t0) mismatch: x' 'check full(t#) mismatch' 1
  fi
  printf 'STATS: statements=4 checks=2\nOK\n'
elif [ "$cmd" = "replay" ]; then
  has_abort=0
  has_stall=0
  bad_idx=""
  idx=0
  while IFS= read -r line || [ -n "$line" ]; do
    while :; do
      case "$line" in
        " "*|"	"*) line=${line#?} ;;
        *) break ;;
      esac
    done
    while :; do
      case "$line" in
        *" "|*"	") line=${line%?} ;;
        *) break ;;
      esac
    done
    case "$line" in
      --*) continue ;;
      abort) has_abort=1 ;;
      stall) has_stall=1 ;;
      bad) if [ -z "$bad_idx" ]; then bad_idx=$idx; fi ;;
    esac
    idx=$((idx + 1))
  done < "$replay_file"
  if [ "$has_abort" -eq 1 ]; then
    kill -ABRT $$
  fi
  if [ "$has_stall" -eq 1 ]; then
    emit_finding "op ran longer than ${op_timeout} s" 'hang / stall' 3
  fi
  if [ -n "$bad_idx" ]; then
    emit_finding "op ${bad_idx} \`bad\`: check full(t0) mismatch: x" 'check full(t#) mismatch' 1
  fi
  printf 'OK\n'
fi
"""


class CampaignTest(unittest.TestCase):

  def setUp(self):
    self.tmp = tempfile.TemporaryDirectory(prefix="ooc_fuzz_test_")
    self.addCleanup(self.tmp.cleanup)
    self.root = pathlib.Path(self.tmp.name)
    self.binary = self.root / "fake_sql_ooc_fuzz"
    self.binary.write_text(FAKE_BINARY)
    self.binary.chmod(0o755)
    self.out = self.root / "campaign"

  def run_cli(self, *argv):
    """Returns (exit status, stdout) of ooc_fuzz.main(argv)."""
    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout):
      code = ooc_fuzz.main([str(a) for a in argv])
    return code, stdout.getvalue()

  def campaign(self, *extra):
    return self.run_cli("run", "--bin", self.binary, "--out", self.out,
                        "--jobs", 3, "--seconds", 1, "--no-symbolize", *extra)

  def summary(self):
    return json.loads((self.out / "summary.json").read_text())

  def file_as_known(self, name, signature):
    known = self.root / "known"
    known.mkdir(exist_ok=True)
    (known / name).write_text(
        f"-- sql_ooc_fuzz seed=1\n-- failure: {signature} :: filed\nbad\n")
    return known

  def test_buckets_traces_and_summary(self):
    code, text = self.campaign("--seeds", "1:10")
    self.assertEqual(code, 1)
    summary = self.summary()
    self.assertTrue(summary["complete"])
    self.assertEqual(summary["sessions"], 9)
    self.assertEqual(summary["buckets"], {
        "check full(t#) mismatch": [3, 6, 9],
        "crash / SIGABRT / check": [5],
    })
    self.assertEqual(summary["counts"]["check full(t#) mismatch"], 3)
    self.assertEqual(summary["stats"]["statements"], 4 * 8)
    bucket = self.out / "findings" / "check_full_t_mismatch"
    self.assertEqual((bucket / "SIGNATURE").read_text(),
                     "check full(t#) mismatch\n")
    trace = (bucket / "seed-6.test").read_text()
    self.assertEqual(ooc_fuzz.recorded_signature(trace),
                     "check full(t#) mismatch")
    self.assertIn("ins t0 6\n", trace)
    self.assertIn("NEW BUCKET: check full(t#) mismatch", text)
    # The session scratch directories do not pile up.
    self.assertEqual(list((self.out / "work").iterdir()), [])

  def test_max_traces_caps_the_files_not_the_count(self):
    self.campaign("--seeds", "1:20", "--max-traces", 2)
    bucket = self.out / "findings" / "check_full_t_mismatch"
    self.assertEqual(len(list(bucket.glob("seed-*.test"))), 2)
    self.assertEqual(self.summary()["counts"]["check full(t#) mismatch"], 5)

  def test_known_check_is_stepped_over(self):
    known = self.file_as_known("a.test", "check full(t#) mismatch")
    code, _ = self.campaign("--seeds", "1:5", "--known", known)
    self.assertEqual(code, 0)
    summary = self.summary()
    self.assertEqual(summary["buckets"], {})
    self.assertEqual(summary["stats"]["ignored_findings"], 1)
    self.assertEqual(summary["config"]["env"]["TINYLAMB_OOC_FUZZ_IGNORE"],
                     "<redacted>")

  def test_known_crash_is_labelled_and_does_not_fail_the_run(self):
    known = self.file_as_known("crash.test", "crash / SIGABRT / check")
    code, text = self.campaign("--seeds", "4:6", "--known", known)
    self.assertEqual(code, 0)
    self.assertEqual(list(self.summary()["known"]),
                     ["crash / SIGABRT / check"])
    self.assertIn("[known: ", text)
    # ... but a bucket that is not filed still does.
    code, text = self.campaign("--seeds", "3:6", "--known", known)
    self.assertEqual(code, 1)
    self.assertIn("1 new bucket(s), 1 known", text)

  def test_crash_filed_by_frame_is_known_without_gdb(self):
    filed = self.root / "filed.test"
    filed.write_text("-- failure: crash / SIGABRT / in Foo::Bar :: x\n"
                     "create t0\nabort\n")
    known = ooc_fuzz.known_signatures([str(filed)])
    runner = ooc_fuzz.Runner(str(self.binary), symbolize=False)
    ooc_fuzz.alias_known_crashes(runner, known, 2)
    self.assertEqual(known, {"crash / SIGABRT / in Foo::Bar": str(filed),
                             "crash / SIGABRT / abort": str(filed)})

  def test_unreproduced_bucket_is_not_minimized_again(self):
    self.campaign("--seeds", "5:6", "--minimize")  # gen dies, replay holds
    bucket = self.out / "findings" / "crash_sigabrt_check"
    self.assertTrue((bucket / "UNREPRODUCED").exists())
    self.assertFalse((bucket / "minimized.test").exists())
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      rc = ooc_fuzz.main(["report", str(self.out)])
    self.assertEqual(rc, 0)
    self.assertIn("[unreproduced]", buf.getvalue())
    self.assertNotIn("replay holds", buf.getvalue())
    import fuzz_collector  # noqa: PLC0415
    ooc_dir = self.out / "ooc"
    ooc_dir.symlink_to(self.out)
    lines, _ = fuzz_collector.ooc_summary(self.out)
    summary_text = "\n".join(lines)
    self.assertIn("NEW, replay did not reproduce", summary_text)
    self.assertNotIn("replay holds", summary_text)
    ooc_dir.unlink()
    _, text = self.campaign("--seeds", "6:7", "--minimize", "--resume")
    self.assertNotIn("minimizing [crash", text)

  def test_skip_ops_and_env_reach_the_sessions(self):
    self.campaign("--seeds", "3:4", "--skip-ops", "compact")
    bucket = self.out / "findings" / "check_full_t_mismatch"
    self.assertNotIn("compact", (bucket / "seed-3.test").read_text())

  def test_resume_adds_to_the_earlier_slices(self):
    self.campaign("--seeds", "1:4")
    self.campaign("--seeds", "4:10", "--resume")
    summary = self.summary()
    self.assertEqual(summary["sessions"], 9)
    self.assertEqual(summary["counts"]["check full(t#) mismatch"], 3)
    self.assertEqual(summary["buckets"]["check full(t#) mismatch"], [3, 6, 9])
    # A bucket that was cleared away since starts over.
    ooc_fuzz.shutil.rmtree(self.out / "findings" / "check_full_t_mismatch")
    self.campaign("--seeds", "12:13", "--resume")
    summary = self.summary()
    self.assertEqual(summary["counts"]["check full(t#) mismatch"], 1)
    self.assertEqual(summary["sessions"], 10)

  def test_minimize_and_report(self):
    code, _ = self.campaign("--seeds", "3:4", "--minimize")
    self.assertEqual(code, 1)
    bucket = self.out / "findings" / "check_full_t_mismatch"
    header, ops = ooc_fuzz.split_trace((bucket / "minimized.test").read_text())
    self.assertEqual(ops, ["bad"])
    self.assertIn("-- profile: pool=0 spill=0", header)
    code, text = self.run_cli("report", self.out, "--json")
    self.assertEqual(code, 0)
    rows = json.loads(text)["buckets"]
    self.assertEqual(rows[0]["trace"],
                     "findings/check_full_t_mismatch/minimized.test")
    self.assertEqual((rows[0]["count"], rows[0]["ops"]), (1, 1))

  def test_hang_candidates_use_the_short_timeout(self):
    runner = ooc_fuzz.Runner(str(self.binary), op_timeout=120.0,
                             symbolize=False)
    logs = []
    text, outcome = ooc_fuzz.minimize(
        runner, "-- sql_ooc_fuzz seed=1\ncreate t0\nstall\ncommit\n", 60, 1,
        logs.append, hang_timeout=7)
    self.assertEqual(outcome.signature, "hang / stall")
    self.assertEqual(ooc_fuzz.split_trace(text)[1], ["stall"])
    self.assertIn("hang: candidates run with --op-timeout 7", logs)
    self.assertIn("still running after 120 s", outcome.report)

  def test_replay_of_a_directory_gives_one_verdict_per_trace(self):
    filed = self.file_as_known("still.test", "check full(t#) mismatch")
    (filed / "fixed.test").write_text(
        "-- failure: x drifted :: filed\ncreate t0\n")
    (filed / "moved.test").write_text(
        "-- failure: x drifted :: filed\nstall\n")
    code, text = self.run_cli("replay", "--bin", self.binary,
                              "--no-symbolize", filed)
    self.assertEqual(code, 1)
    verdicts = {line.split()[1].rsplit("/", 1)[-1]: line.split()[0]
                for line in text.splitlines() if ".test" in line}
    self.assertEqual(verdicts, {"still.test": "STILL-FAILS",
                                "fixed.test": "FIXED",
                                "moved.test": "CHANGED"})
    self.assertIn("2 of 3 trace(s) fail", text)

  def test_interrupted_campaign_keeps_its_summary(self):
    script = pathlib.Path(ooc_fuzz.__file__)
    proc = subprocess.Popen(
        [sys.executable, str(script), "run", "--bin", str(self.binary),
         "--out", str(self.out), "--jobs", "2", "--seconds", "1",
         "--start", "996", "--no-symbolize"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline and proc.poll() is None:
      # Seeds 996..999 return; 1000 and up are still running.  Give slow
      # machines / parallel ctest runs enough time to start all 4 sessions.
      if ((self.out / "summary.json").exists()
          and self.summary()["sessions"] == 4):
        break
      # The signal comes from a separate process writing summary.json, so
      # there is no in-process condition variable to wait on. Bounded 50 ms
      # polling keeps the test responsive without busy-spinning.
      time.sleep(0.05)
    # Twice: a supervisor signals the process group and `timeout` forwards
    # the same signal.  The second must not cut the final summary short.
    proc.send_signal(signal.SIGTERM)
    proc.send_signal(signal.SIGTERM)
    output, _ = proc.communicate(timeout=30)
    self.assertEqual(proc.returncode, 130, output)
    summary = self.summary()
    self.assertTrue(summary["interrupted"])
    self.assertFalse(summary["complete"])
    self.assertEqual(summary["buckets"], {"check full(t#) mismatch": [996,
                                                                      999]})
    # The sessions killed with the campaign are not findings, and are gone.
    self.assertFalse(
        any("timeout" in sig or "SIGKILL" in sig
            for sig in summary["buckets"]))
    pgrep = subprocess.run(["pgrep", "-f", str(self.binary)],
                           capture_output=True, text=True)
    # pgrep exits with 1 when there are no matches, which is what we want here.
    self.assertIn(pgrep.returncode, (0, 1), pgrep.stderr)
    left = pgrep.stdout.split()
    self.assertEqual(left, [])

  def test_crash_frame_timeout_kills_gdb_and_inferior(self):
    pid_file = self.root / "inferior.pid"
    fake_bin = self.root / "fake_gdb_bin"
    fake_bin.mkdir()
    fake_gdb = fake_bin / "gdb"
    fake_gdb.write_text(
        f"#!/bin/sh\n"
        f"sleep 60 &\n"
        f"echo $! > {str(pid_file)!r}\n"
        f"wait\n")
    fake_gdb.chmod(0o755)

    runner = ooc_fuzz.Runner(
        str(self.binary),
        session_timeout=0.4,
        env={"PATH": f"{fake_bin}:{os.environ.get('PATH', '')}"})
    frame = runner._crash_frame("create t0\n", False)

    self.assertIsNone(frame)
    self.assertEqual(len(ooc_fuzz._LIVE), 0)
    self.assertTrue(pid_file.exists(), "fake gdb did not spawn inferior")
    child_pid = int(pid_file.read_text().strip())
    try:
      deadline = time.monotonic() + 2.0
      alive = True
      while time.monotonic() < deadline:
        try:
          os.kill(child_pid, 0)
        except ProcessLookupError:
          alive = False
          break
        time.sleep(0.05)
      self.assertFalse(alive, f"inferior pid {child_pid} leaked after timeout")
    finally:
      try:
        os.kill(child_pid, signal.SIGKILL)
      except ProcessLookupError:
        pass

  def test_classify_flags_host_disk_space_errors(self):
    quota_out = ooc_fuzz.classify(
        1,
        "FINDING: crash recovery failed\nSIGNATURE: crash / reopen\n",
        "ERROR - Disk quota exceeded on WAL volume\n",
        "crash",
    )
    self.assertFalse(quota_out.ok)
    self.assertTrue(quota_out.host_disk_full)

    enospc_out = ooc_fuzz.classify(
        1,
        "FINDING: write failed: No space left on device\nSIGNATURE: io\n",
        "",
        "checkpoint",
    )
    self.assertFalse(enospc_out.ok)
    self.assertTrue(enospc_out.host_disk_full)

    normal_out = ooc_fuzz.classify(
        1,
        "FINDING: mirror mismatch\nSIGNATURE: mismatch\n",
        "",
        "check",
    )
    self.assertFalse(normal_out.ok)
    self.assertFalse(normal_out.host_disk_full)

    # SQL literals inside an op or echoed last_op line must not be treated as
    # host ENOSPC/EDQUOT errors.
    sql_literal_finding = ooc_fuzz.classify(
        1,
        "FINDING: op 2 `q ord=1 :: SELECT 'No space left on device'`: "
        "budget-invariance mismatch\nSIGNATURE: budget-invariance mismatch\n",
        "",
        "q ord=1 :: SELECT 'No space left on device'",
    )
    self.assertFalse(sql_literal_finding.ok)
    self.assertFalse(sql_literal_finding.host_disk_full)

    sql_literal_crash = ooc_fuzz.classify(
        -signal.SIGSEGV,
        "",
        "",
        "q ord=1 :: SELECT 'Disk quota exceeded'",
    )
    self.assertFalse(sql_literal_crash.ok)
    self.assertFalse(sql_literal_crash.host_disk_full)

    spill_cap_out = ooc_fuzz.classify(
        1,
        "FINDING: op 4 `q :: SELECT 1`: spill write failed: "
        "no temporary space available\nSIGNATURE: query fails under pressure\n",
        "",
        "q :: SELECT 1",
    )
    self.assertFalse(spill_cap_out.ok)
    self.assertFalse(spill_cap_out.host_disk_full)

  def test_runner_caps_asan_quarantine_when_rss_limit_set(self):
    root = pathlib.Path(self.tmp.name)
    out_file = root / "asan_opts.txt"
    bin_path = root / "echo_asan.sh"
    bin_path.write_text(f"#!/bin/sh\nprintf '%s' \"$ASAN_OPTIONS\" > {out_file}\n")
    bin_path.chmod(0o755)

    runner = ooc_fuzz.Runner(str(bin_path), rss_limit_mb=384)
    out = runner._run([], root, None)

    self.assertTrue(out.ok)
    asan_opts = out_file.read_text()
    self.assertIn("quarantine_size_mb=16", asan_opts)
    self.assertIn("abort_on_error=1", asan_opts)

  def test_runner_asan_leak_detection_options(self):
    root = pathlib.Path(self.tmp.name)
    out_file = root / "asan_opts.txt"
    bin_path = root / "echo_asan.sh"
    bin_path.write_text(f"#!/bin/sh\nprintf '%s' \"$ASAN_OPTIONS\" > {out_file}\n")
    bin_path.chmod(0o755)

    # Default does not suppress LSan (enables detect_leaks=1 on Linux when unset).
    default_runner = ooc_fuzz.Runner(str(bin_path))
    self.assertTrue(default_runner._run([], root, None).ok)
    default_opts = out_file.read_text()
    self.assertNotIn("detect_leaks=0", default_opts)
    if sys.platform.startswith("linux"):
      self.assertIn("detect_leaks=1", default_opts)

    # Explicit opt-out via disable_lsan / --disable-lsan overrides inherited env.
    disabled_runner = ooc_fuzz.Runner(
        str(bin_path),
        env={"ASAN_OPTIONS": "detect_leaks=1:abort_on_error=0"},
        detect_leaks=False,
    )
    self.assertTrue(disabled_runner._run([], root, None).ok)
    disabled_opts = out_file.read_text()
    self.assertIn("detect_leaks=0", disabled_opts)
    self.assertIn("abort_on_error=1", disabled_opts)

    # Explicit opt-in forces detect_leaks=1 even if inherited ASAN_OPTIONS had 0.
    forced_runner = ooc_fuzz.Runner(
        str(bin_path),
        env={"ASAN_OPTIONS": "detect_leaks=0"},
        detect_leaks=True,
    )
    self.assertTrue(forced_runner._run([], root, None).ok)
    forced_opts = out_file.read_text()
    self.assertIn("detect_leaks=1", forced_opts)
    self.assertNotIn("detect_leaks=0", forced_opts)

  def test_minimize_parallel_collects_smallest_side_findings(self):
    side_bin = self.root / "side_sql_ooc_fuzz"
    side_bin.write_text(
        "#!/bin/sh\n"
        "f=$2\n"
        "if grep -qx 'keep' \"$f\" && grep -qx 'target' \"$f\"; then\n"
        "  idx=$(grep -vxE '^--' \"$f\" | awk '$0==\"target\"{print NR-1; exit}')\n"
        "  printf 'FINDING: op %s `target`: mirror mismatch\\n"
        "SIGNATURE: target mismatch\\n' \"$idx\"\n"
        "  exit 1\n"
        "fi\n"
        "if grep -qx 'side_crash' \"$f\" && ! grep -qx 'target' \"$f\"; then\n"
        "  kill -ABRT $$\n"
        "fi\n"
        "printf 'OK\\n'\n"
    )
    side_bin.chmod(0o755)

    runner = ooc_fuzz.Runner(str(side_bin), symbolize=False)
    trace = ("-- seed: 1\n"
             "keep\npad1\npad2\nside_crash\ntarget\n")
    side = {}
    minimized, out = ooc_fuzz.minimize(runner, trace, 30, 4, side=side)
    self.assertIsNotNone(out)
    self.assertEqual(out.signature, "target mismatch")
    self.assertEqual(ooc_fuzz.split_trace(minimized)[1], ["keep", "target"])
    self.assertIn("crash / SIGABRT / side_crash", side)
    first_len = len(ooc_fuzz.split_trace(side["crash / SIGABRT / side_crash"])[1])
    self.assertLessEqual(first_len, 4)

    shorter_trace = ("-- seed: 1\n"
                     "keep\nside_crash\ntarget\n")
    minimized2, out2 = ooc_fuzz.minimize(runner, shorter_trace, 30, 4, side=side)
    self.assertIsNotNone(out2)
    self.assertEqual(ooc_fuzz.split_trace(minimized2)[1], ["keep", "target"])
    self.assertEqual(
        ooc_fuzz.split_trace(side["crash / SIGABRT / side_crash"])[1],
        ["keep", "side_crash"],
    )

  def test_rss_limit_catches_short_lived_spike_via_wait4(self):
    if not hasattr(os, "wait4"):
      self.skipTest("os.wait4 not available")
    spike_bin = self.root / "spike.py"
    spike_bin.write_text(
        "#!/usr/bin/env python3\n"
        "buf = bytearray(24 * 1024 * 1024)\n"
        "buf[0] = 1\n"
        "buf[-1] = 1\n"
        "print('OK')\n"
    )
    spike_bin.chmod(0o755)
    runner = ooc_fuzz.Runner(str(spike_bin), rss_limit_mb=8, symbolize=False)
    out = runner._run([], self.root, None)
    self.assertFalse(out.ok)
    self.assertTrue(out.signature.startswith("oom / rss_limit_exceeded /"))


if __name__ == "__main__":
  unittest.main()
