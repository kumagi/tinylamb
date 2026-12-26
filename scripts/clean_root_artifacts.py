#!/usr/bin/env python3
"""Sweep throwaway database artifacts out of the repository root.

Tests, benchmarks, servers and fuzzers open databases through relative
paths, so every run strands <name>.db / <name>.log / <name>.last_checkpoint
next to wherever it was launched -- typically the project root. The gtest
workspace-cleanup environment (database/workspace_cleanup_test_env.cpp)
catches the test binaries; this script is the belt-and-braces sweep used
manually and by CI after suites whose child processes (death-test probes,
spawned servers) can outlive the parent's cleanup.

Only files matching a known artifact pattern AND ignored (or unknown) to
git are removed, so a tracked fixture is never touched.

Usage: scripts/clean_root_artifacts.py [--dry-run] [--fuzz-artifacts] [--include-temp] [--temp-min-age SECONDS] [dirs...]
"""

import argparse
import fnmatch
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PATTERNS = (
    "*.db",
    "*.db.tmp",
    "*.db.cefb",
    "*.db.cefb.tmp*",
    "*.cefb",
    "*.cefb.tmp*",
    "*.db.blocks*",
    "*.db.lsm*",
    "*.db.tlcs*",
    "*.log",
    "*.log.meta",
    "*.log.meta.tmp",
    "*.log.[0-9]*",
    "*.last_checkpoint",
    "*.last_checkpoint.tmp",
    "*.wal",
    "tinylamb-spill-*.bin",
)

# Sidecars can use either the raw database name or the .db path. Require
# numeric segment, generation and column IDs to avoid matching user files.
SIDECAR = re.compile(
    r".+\.(?:(?:blob|blocks|lsm|tlcs|vsplit\..+)\.[0-9]+(?:\.tmp)?|tlcs)"
)

# Fuzzing byproducts worth deleting only with --fuzz-artifacts: a repro
# .test or crash input is evidence you usually want to read (or commit to
# query/testdata/) before it goes away.
FUZZ_PATTERNS = (
    "crash-*",
    "leak-*",
    "timeout-*",
    "oom-*",
    "*_fuzz-repro-*.test",
    # harness-run finding archives (SUMMARY.md + raw inputs), e.g. the
    # expression_fuzzer artifacts of issue #33; kept by default like the
    # other evidence patterns, removed only with --fuzz-artifacts.
    ".fuzz_findings*",
)


def tracked_files(root: Path) -> set[str] | None:
    try:
        out = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=root,
            capture_output=True,
            check=True,
        ).stdout
    except (subprocess.CalledProcessError, FileNotFoundError) as error:
        # Without the tracked set we cannot tell versioned fixtures from
        # debris; the caller must not treat "unknown" as "untracked".
        print(f"warning: git ls-files failed ({error}); tracked-file "
              "protection is disabled", file=sys.stderr)
        return None
    return {os.fsdecode(entry) for entry in out.split(b"\0") if entry}


def is_artifact(name: str, fuzz_artifacts: bool) -> bool:
    if SIDECAR.fullmatch(name) or any(
            fnmatch.fnmatch(name, pattern) for pattern in PATTERNS):
        return True
    return fuzz_artifacts and any(
        fnmatch.fnmatch(name, pattern) for pattern in FUZZ_PATTERNS)


def resolve_temp_dirs(repo_root: Path) -> list[Path]:
    """Return deduplicated temp directories to sweep under --include-temp."""
    candidates: list[Path] = [Path(tempfile.gettempdir())]
    for env_var in ("TINYLAMB_TEMP", "TINYLAMB_TEMP_DIR"):
        raw = os.environ.get(env_var)
        if raw:
            candidates.append(Path(raw))
    repo_resolved = repo_root.resolve()
    seen: set[Path] = set()
    result: list[Path] = []
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except OSError:
            continue
        if resolved == repo_resolved or resolved in seen or not resolved.is_dir():
            continue
        seen.add(resolved)
        result.append(candidate)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="list what would be removed; delete nothing")
    parser.add_argument("--fuzz-artifacts", action="store_true",
                        help="also remove crash/timeout inputs and "
                             "*-repro-*.test files")
    parser.add_argument("--include-temp", action="store_true",
                        help="also remove stale tinylamb-spill-*.bin files "
                             "owned by the current user in the system temp dir "
                             "and TINYLAMB_TEMP / TINYLAMB_TEMP_DIR")
    parser.add_argument("--temp-min-age", type=float, default=3600.0,
                        help="minimum age in seconds before --include-temp "
                             "removes a spill file (default: 3600)")
    parser.add_argument("dirs", nargs="*", default=None,
                        help="directories to sweep (default: repo root)")
    args = parser.parse_args()
    if not math.isfinite(args.temp_min_age) or args.temp_min_age < 0:
        parser.error(
            f"--temp-min-age must be a finite non-negative number (got {args.temp_min_age!r})"
        )

    repo_root = Path(__file__).resolve().parent.parent
    tracked = tracked_files(repo_root)

    # Precompute the ancestor directories of every tracked file once. The
    # recursive findings-dir check below then is O(1) per detection instead
    # of rescanning all of `git ls-files` for every bucket directory.
    tracked_dirs: set[str] = set()
    if tracked is not None:
        for name in tracked:
            parent = os.path.dirname(name)
            while parent:
                tracked_dirs.add(parent)
                parent = os.path.dirname(parent)

    removed = 0
    failed = 0

    def sweep_directory(root: Path, temp_only: bool = False) -> None:
        nonlocal removed, failed
        if not root.is_dir():
            print(f"skip (not a directory): {root}", file=sys.stderr)
            return
        for entry in sorted(root.iterdir()):
            if not entry.is_file():
                # Findings archive dirs (issue #33, e.g. .fuzz_findings_small)
                # are swept recursively, but only with --fuzz-artifacts.
                if (entry.is_dir() and args.fuzz_artifacts
                        and any(fnmatch.fnmatch(entry.name, pattern)
                                for pattern in FUZZ_PATTERNS)):
                    # .fuzz_findings* is an add-only evidence store: retiring a
                    # finding must go through `fuzz_collector.py --retire` so
                    # retired.jsonl records the decision. A sweep must never
                    # recursively delete it.
                    if entry.name.startswith(".fuzz_findings"):
                        print(f"kept (add-only findings store): {entry}/")
                        continue
                    try:
                        own_dir = entry.parent.resolve() / entry.name
                        relative_dir = own_dir.relative_to(repo_root.resolve())
                    except ValueError:
                        continue
                    # When git failed, `tracked` is None: the tracked set is
                    # unknown, so nothing may be deleted (same rule as the
                    # regular-file branch below).
                    if tracked is None or relative_dir.as_posix() in tracked_dirs:
                        continue  # unknown or versioned findings dir
                    if args.dry_run:
                        print(f"would remove: {entry}/")
                    else:
                        try:
                            shutil.rmtree(entry)
                        except OSError as exc:
                            failed += 1
                            print(f"could not remove {entry}/: {exc}",
                                  file=sys.stderr)
                        else:
                            removed += 1
                            print(f"removed: {entry}/")
                continue
            if temp_only:
                if not fnmatch.fnmatch(entry.name, "tinylamb-spill-*.bin"):
                    continue
                if entry.is_symlink():
                    continue
                try:
                    st = entry.stat()
                except OSError:
                    continue
                if hasattr(os, "getuid") and st.st_uid != os.getuid():
                    continue
                if time.time() - st.st_mtime < args.temp_min_age:
                    continue
            elif not is_artifact(entry.name, args.fuzz_artifacts):
                continue
            repo_root_resolved = repo_root.resolve()
            try:
                own_path = entry.parent.resolve() / entry.name
                own_relative = own_path.relative_to(repo_root_resolved)
            except ValueError:
                own_relative = None
            try:
                resolved_relative = entry.resolve().relative_to(repo_root_resolved)
            except ValueError:
                resolved_relative = None
            if not temp_only and own_relative is None:
                # Outside the repository we cannot consult git at all, so
                # we cannot prove this is untracked debris. Never delete it.
                continue
            if own_relative is not None or resolved_relative is not None:
                if tracked is None:
                    continue  # cannot prove the file is untracked debris
                if (own_relative is not None
                        and own_relative.as_posix() in tracked):
                    continue  # a versioned fixture or tracked symlink
                if (resolved_relative is not None
                        and resolved_relative.as_posix() in tracked):
                    continue  # points to a versioned fixture
            if args.dry_run:
                print(f"would remove: {entry}")
            else:
                try:
                    os.remove(entry)
                except OSError as error:
                    failed += 1
                    print(f"failed to remove {entry}: {error}",
                          file=sys.stderr)
                else:
                    removed += 1
                    print(f"removed: {entry}")

    if args.dirs:
        for d in args.dirs:
            sweep_directory(Path(d))
    else:
        sweep_directory(repo_root)
    if args.include_temp:
        for temp_dir in resolve_temp_dirs(repo_root):
            sweep_directory(temp_dir, temp_only=True)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
