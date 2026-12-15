#!/usr/bin/env python3
# Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
"""Measure line coverage of the production sources.

Prerequisite: a build with -DTINYLAMB_ENABLE_COVERAGE=ON (see build-cov) and
a full ctest run so the .gcda files are fresh:

    cmake --build build-cov -j
    ctest --test-dir build-cov -j

Usage:
    python3 scripts/coverage_report.py [--build build-cov] [--top 40]
                                       [--info /tmp/cov_prod.info]

Prints the overall line coverage over production sources (test binaries,
fuzzers, benchmarks and vendored dependencies are excluded) plus a ranking of
the files with the most uncovered lines.
"""

import argparse
import collections
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile

# Keep error suppression minimal: only ignore `unused` pattern warnings on
# `--remove` by default so corrupt `.gcda`, source mismatch, or gcov failures
# fail loudly instead of silently inflating coverage.
DEFAULT_REMOVE_IGNORE_ERRORS = "unused"


def exclude_patterns(build_dir: str) -> list[str]:
    """Return lcov --remove patterns excluding non-production sources."""
    return [
        "*_test*",
        "*fuzzer*",
        "*/benchmark/*",
        "*/main.cpp",
        f"{build_dir}/_deps/*",
        f"{build_dir}/generated/*",
        "*/build/_deps/*",
        "*/build-*/_deps/*",
        "*/cmake-build-*/_deps/*",
        "*/generated/*",
        "*/tools/*",
        "*/.freebuff/*",
        "*/query/sql_oracle_fuzzer_checks.cpp",
        "*/query/sql_ooc_fuzzer_query_gen.cpp",
        "*/query/scoped_db_fuzzer_util.hpp",
        "*/query/googlesql_compliance_file_test_util.cpp",
        "*/expression/expr_simplify_fuzzer_oracle.cpp",
        "*/plan/plan_memo_fuzzer_oracle.cpp",
        "*/database/workspace_cleanup_test_env.cpp",
    ]


def parse_lcov_info(info_path: str) -> dict[str, list[int]]:
    """Parse an lcov .info file into {file_path: [uncovered_lines, total_lines]}.

    Multiple SF: sections for the same source/header file (common when inline
    header templates emit coverage in multiple TUs) are merged by taking the
    maximum hit count per line instead of overwriting earlier records.
    """
    line_hits: dict[str, dict[int, int]] = collections.defaultdict(dict)
    current: str | None = None
    with open(info_path, encoding="utf-8") as info:
        for line_number, line in enumerate(info, start=1):
            if line.startswith("SF:"):
                raw_path = line[3:].strip()
                if not raw_path:
                    raise ValueError(f"{info_path}:{line_number}: empty SF record")
                current = os.path.normpath(raw_path)
                line_hits.setdefault(current, {})
            elif line.startswith("DA:"):
                if current is None:
                    raise ValueError(
                        f"{info_path}:{line_number}: DA record before SF"
                    )
                parts = line[3:].strip().split(",")
                try:
                    lineno = int(parts[0])
                    hit = int(parts[1])
                except (IndexError, ValueError) as exc:
                    raise ValueError(
                        f"{info_path}:{line_number}: invalid DA record"
                    ) from exc
                if lineno < 0 or hit < 0:
                    raise ValueError(
                        f"{info_path}:{line_number}: negative DA values"
                    )
                prev = line_hits[current].get(lineno, 0)
                line_hits[current][lineno] = max(prev, hit)
            elif line.startswith("end_of_record"):
                current = None
    return {
        path: [sum(1 for h in hits.values() if h == 0), len(hits)]
        for path, hits in line_hits.items()
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", default="build-cov")
    parser.add_argument("--top", type=int, default=40)
    parser.add_argument(
        "--info",
        default=None,
        help="lcov .info file (default: a unique temporary file, removed at exit)")
    parser.add_argument(
        "--gcov-tool",
        default=None,
        help="gcov tool passed to lcov (auto-detects llvm-cov gcov for Clang "
             "builds when available)")
    parser.add_argument(
        "--ignore-errors",
        default=None,
        help="comma-separated error kinds passed to lcov --capture/--remove "
             "(default: none for --capture, 'unused' for --remove)")
    parser.add_argument(
        "--no-baseline",
        action="store_true",
        help="skip merging `lcov --initial` baseline for unexecuted TUs")
    args = parser.parse_args()
    if args.top < 1:
        parser.error("--top must be >= 1")
    tmp_dir: tempfile.TemporaryDirectory[str] | None = None
    if args.info is None:
        # Use a private temporary directory so lcov creates cov_prod.info
        # without an unlink-before-create TOCTOU race and cleanup runs even
        # on interruption, SIGTERM, or error.
        tmp_dir = tempfile.TemporaryDirectory(prefix="cov_prod_")
        args.info = os.path.join(tmp_dir.name, "cov_prod.info")

    prev_sigterm = None
    if hasattr(signal, "SIGTERM"):
        def _handle_sigterm(signum, _frame):
            raise SystemExit(128 + signum)
        prev_sigterm = signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        return _run(args)
    finally:
        if prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)
        if tmp_dir is not None:
            tmp_dir.cleanup()


def _detect_clang_gcov_wrapper(build_dir: str, tmp_dir: str) -> str | None:
    """If `build_dir` was configured with Clang and `llvm-cov` exists, create
    a wrapper script invoking `llvm-cov gcov` for `lcov --gcov-tool`."""
    cache = os.path.join(build_dir, "CMakeCache.txt")
    if not os.path.isfile(cache):
        return None
    try:
        with open(cache, encoding="utf-8", errors="replace") as fh:
            cache_text = fh.read()
    except OSError:
        return None
    if "CMAKE_CXX_COMPILER_ID:STRING=Clang" not in cache_text:
        return None
    llvm_cov = shutil.which("llvm-cov")
    if not llvm_cov:
        return None
    wrapper = os.path.join(tmp_dir, "llvm-gcov.sh")
    with open(wrapper, "w", encoding="utf-8") as fh:
        fh.write(f"#!/bin/sh\nexec {shlex.quote(llvm_cov)} gcov \"$@\"\n")
    os.chmod(wrapper, 0o755)
    return wrapper


def _run_lcov_capture(
    build_dir: str,
    out_info: str,
    gcov_tool: str | None,
    ignore_flags: list[str],
    initial: bool = False,
) -> int:
    cmd = ["lcov", "--capture"]
    if initial:
        cmd.append("--initial")
    cmd.extend([f"--directory={build_dir}", f"--output-file={out_info}",
                "--no-external"])
    if gcov_tool:
        cmd.extend(["--gcov-tool", gcov_tool])
    cmd.extend(ignore_flags)
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        print(res.stderr[-2000:], file=sys.stderr)
        return 1
    return 0


def _run(args: argparse.Namespace) -> int:
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    build_dir = os.path.abspath(args.build)
    if args.build == "build-cov" and not os.path.isdir(build_dir):
        alt = os.path.abspath("build-coverage")
        if os.path.isdir(alt):
            build_dir = alt
    if not os.path.isdir(build_dir):
        print(f"coverage build directory not found: {build_dir}",
              file=sys.stderr)
        return 1
    if not shutil.which("lcov"):
        print("lcov not found in PATH (install lcov to capture coverage)",
              file=sys.stderr)
        return 1

    capture_ignore_flags = (
        ["--ignore-errors", args.ignore_errors] if args.ignore_errors else []
    )
    remove_ignore = args.ignore_errors or DEFAULT_REMOVE_IGNORE_ERRORS
    remove_ignore_flags = ["--ignore-errors", remove_ignore]

    with tempfile.TemporaryDirectory(prefix="cov_work_") as work_dir:
        gcov_tool = args.gcov_tool or _detect_clang_gcov_wrapper(
            build_dir, work_dir)
        run_info = os.path.join(work_dir, "run.info")
        if _run_lcov_capture(
                build_dir, run_info, gcov_tool, capture_ignore_flags,
                initial=False) != 0:
            return 1
        if not os.path.exists(run_info):
            print("line coverage: n/a (lcov produced no info file)")
            return 0

        merged_source = run_info
        if not args.no_baseline:
            base_info = os.path.join(work_dir, "base.info")
            if _run_lcov_capture(
                    build_dir, base_info, gcov_tool, capture_ignore_flags,
                    initial=True) != 0:
                return 1
            if os.path.exists(base_info):
                combined_info = os.path.join(work_dir, "combined.info")
                combine = subprocess.run(
                    ["lcov", "--add-tracefile", base_info,
                     "--add-tracefile", run_info,
                     f"--output-file={combined_info}"] + capture_ignore_flags,
                    capture_output=True,
                    text=True,
                )
                if combine.returncode != 0:
                    print(combine.stderr[-2000:], file=sys.stderr)
                    return 1
                merged_source = combined_info

        # Exclude tests, fuzzers, benchmarks, generated deps and CLI mains:
        # the report targets the production engine sources.
        remove = subprocess.run(
            ["lcov", "--remove", merged_source]
            + exclude_patterns(build_dir)
            + remove_ignore_flags
            + [f"--output-file={args.info}"],
            capture_output=True,
            text=True,
        )
        if remove.returncode != 0:
            print(remove.stderr[-2000:], file=sys.stderr)
            return 1

    if not os.path.exists(args.info):
        print("line coverage: n/a (lcov produced no info file)")
        return 0

    try:
        files = parse_lcov_info(args.info)
    except ValueError as err:
        print(str(err), file=sys.stderr)
        return 1

    total_unc = sum(v[0] for v in files.values())
    total = sum(v[1] for v in files.values())
    print(f"production files: {len(files)}")
    if total == 0:
        print("line coverage: n/a (no DA rows in lcov data)")
        return 0
    print(
        f"line coverage: {100 * (total - total_unc) / total:.1f}% "
        f"({total - total_unc}/{total})"
    )

    per_dir: dict[str, list[int]] = collections.defaultdict(lambda: [0, 0])
    for path, (unc, lines) in files.items():
        rel = os.path.relpath(path, root)
        top = rel.split(os.sep)[0]
        per_dir[top][0] += unc
        per_dir[top][1] += lines
    print("\nper-directory:")
    for top, (unc, lines) in sorted(
        per_dir.items(), key=lambda kv: -kv[1][0]
    ):
        if lines == 0:
            continue
        print(
            f"  {top:14} {100 * (lines - unc) / lines:5.1f}% "
            f"({unc} uncovered of {lines})"
        )

    print(f"\ntop {args.top} uncovered files:")
    for path, (unc, lines) in sorted(
        files.items(), key=lambda kv: -kv[1][0]
    )[: args.top]:
        cov = 100 * (lines - unc) / lines if lines else 100.0
        print(
            f"  {unc:>6}  {cov:5.1f}%  {os.path.relpath(path, root)}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
