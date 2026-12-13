#!/usr/bin/env python3
"""Run the repository's Clang-Tidy configuration on all compiled project sources.

Configure with CMAKE_EXPORT_COMPILE_COMMANDS=ON first. Each translation unit
gets a complete log; diagnostics shared by headers are deduplicated in the
summary. Third-party and generated build sources are excluded, not project
tests or benchmarks. No checks from .clang-tidy are overridden.
"""

import argparse
import concurrent.futures
import json
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import sys


DIAGNOSTIC = re.compile(r"^(.+?):(\d+):(\d+): (warning|error): (.*)$")
LLVM_HEADER = re.compile(
    r"^(?:/usr/lib/llvm-[0-9]+|/opt/homebrew/opt/llvm|/usr/local/opt/llvm)/include/"
)
BUILD_DIR_RE = re.compile(r"^(?:cmake-)?build(?:$|[-_.])")
PROMOTED_WARNINGS = re.compile(r"(?m)^(\d+) warnings? treated as errors?\s*\Z")


def read_result(log_text, exit_code):
    """Apply the LLVM header exclusion to diagnostics and their exit status."""
    findings = []
    excluded_errors = 0
    for line in log_text.splitlines():
        match = DIAGNOSTIC.match(line)
        if match is None:
            continue
        if LLVM_HEADER.match(match[1]) and "[clang-analyzer-" in match[5]:
            # LLVM's inline implementation details can reach the analyzer
            # even when the clang-tidy header filter excludes their files.
            if match[4] == "error" and match[5].endswith(",-warnings-as-errors]"):
                excluded_errors += 1
            continue
        findings.append(line)
    promoted = PROMOTED_WARNINGS.search(log_text)
    if (exit_code == 1 and not findings and excluded_errors > 0
            and promoted and int(promoted[1]) == excluded_errors):
        exit_code = 0
    return findings, exit_code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=pathlib.Path, default=pathlib.Path("build"))
    parser.add_argument("--output-dir", type=pathlib.Path)
    parser.add_argument("--jobs", type=int, default=os.cpu_count() or 4)
    parser.add_argument("--clang-tidy", default="clang-tidy")
    parser.add_argument("--warnings-as-errors", action="store_true",
                        help="Fail if clang-tidy reports a warning")
    parser.add_argument("--files", nargs="+", type=pathlib.Path,
                        help="Recheck specific compiled sources, relative to the repository")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    root = pathlib.Path(__file__).resolve().parents[1]
    # Resolve relative build dirs against the repository, not the caller's
    # cwd: the script already derives `root` from its own location.
    build = (root / args.build_dir).resolve()
    output = (args.output_dir or build / "clang-tidy").resolve()
    output.mkdir(parents=True, exist_ok=True)
    compdb = build / "compile_commands.json"
    if not compdb.is_file():
        parser.error(f"{compdb} missing; configure with "
                     "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON")
    try:
        commands = json.loads(compdb.read_text())
    except json.JSONDecodeError as exc:
        parser.error(f"{compdb} is not valid JSON (interrupted cmake run?): {exc}")
    sources = set()
    source_configs = {}
    analysis_commands = []
    seen_commands = set()
    for index, entry in enumerate(commands):
        if not isinstance(entry, dict):
            parser.error(f"{compdb}: entry {index} must be an object")
        file_name = entry.get("file")
        directory = entry.get("directory")
        if not isinstance(file_name, str) or not isinstance(directory, str):
            parser.error(
                f"{compdb}: entry {index} requires string 'file' and 'directory'"
            )
        source = pathlib.Path(file_name)
        if not source.is_absolute():
            source = pathlib.Path(directory) / source
        source = source.resolve()
        if not source.is_relative_to(root) or source.is_relative_to(build):
            continue
        relative = source.relative_to(root)
        if any(BUILD_DIR_RE.match(part) for part in relative.parts[:-1]) or "_deps" in relative.parts:
            continue
        sources.add(source)
        # A shared test helper appears once per executable in CMake's database.
        # Ignore only the object-file destination, keeping distinct defines,
        # include paths and flags (e.g. external-only benchmark variants).
        if entry.get("arguments"):
            arguments = list(entry["arguments"])
        else:
            arguments = shlex.split(entry.get("command") or "")
        normalized = []
        i = 0
        while i < len(arguments):
            if arguments[i] == "-Xclang" and i + 1 < len(arguments):
                # The next token is an argument to clang, not a driver flag;
                # preserve it even when its spelling is "-o".
                normalized.extend(arguments[i:i + 2])
                i += 2
            elif arguments[i] == "-o" and i + 1 < len(arguments):
                i += 2
            else:
                normalized.append(arguments[i])
                i += 1
        arguments = normalized
        key = (directory, tuple(arguments))
        source_configs.setdefault(source, set()).add(key)
        if key not in seen_commands:
            seen_commands.add(key)
            analysis_commands.append(entry)
    if not sources:
        parser.error("no project translation units found")
    database = output / "database"
    database.mkdir(exist_ok=True)
    (database / "compile_commands.json").write_text(json.dumps(analysis_commands))
    # Anchoring to source directories keeps fetched dependencies out of header
    # diagnostics even when the build tree lives inside the source tree.
    directories = {p.relative_to(root).parts[0] for p in sources if p.parent != root}
    # A top-level directory matches as "<dir>/...", but a root-level header
    # (e.g. a .hpp next to a root-level *_test.cpp) has no directory component
    # and would otherwise be filtered out, hiding its diagnostics.
    header_filter = "^" + re.escape(str(root)) + "/(" + "|".join(
        [re.escape(p) + "/" for p in sorted(directories)]
        + [r"[^/]+\.(hpp|hh|hxx|h)$"]
    ) + ")"
    if args.files:
        requested = {(root / path).resolve() for path in args.files}
        unknown = requested - sources
        if unknown:
            parser.error("sources missing from compile_commands.json: "
                         + ", ".join(str(path) for path in sorted(unknown)))
        sources = requested
    if shutil.which(args.clang_tidy) is None:
        parser.error(f"clang-tidy executable not found: {args.clang_tidy}")
    tidy_args = [args.clang_tidy, "-p", str(database),
                 "--header-filter=" + header_filter,
                 # Analyzer diagnostics inside LLVM's installed headers are
                 # third-party implementation details, not project findings.
                 "--exclude-header-filter=^(?:/usr/lib/llvm-[0-9]+|/opt/homebrew/opt/llvm|/usr/local/opt/llvm)/include/.*$"]
    if args.warnings_as_errors:
        tidy_args.append("--warnings-as-errors=*")

    def check(source):
        relative = source.relative_to(root)
        # Mirror the relative directory structure under output/logs/ so
        # a/b__c.cpp and a__b/c.cpp cannot collide and deep paths stay well
        # below filesystem per-component NAME_MAX limits.
        log_path = output / "logs" / relative.parent / (relative.name + ".log")
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("w") as log:
            result = subprocess.run(
                [*tidy_args, str(source)],
                stdout=log, stderr=subprocess.STDOUT, check=False,
            )
        findings, exit_code = read_result(log_path.read_text(), result.returncode)
        return {"source": str(relative), "exit_code": exit_code,
                "log": str(log_path), "diagnostics": findings}

    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {pool.submit(check, source): source for source in sorted(sources)}
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
            except Exception as exc:  # log I/O / unexpected tidy harness errors
                failed_source = futures[future]
                print(f"[{len(results) + 1}/{len(sources)}] {failed_source}: "
                      f"analysis failed: {exc}", file=sys.stderr, flush=True)
                results.append({"source": str(failed_source), "exit_code": -1,
                                "log": "", "diagnostics": [f"analysis failed: {exc}"]})
                continue
            results.append(result)
            print(f"[{len(results)}/{len(sources)}] {result['source']}: "
                  f"{len(result['diagnostics'])} diagnostics, "
                  f"exit {result['exit_code']}", flush=True)
    unique = sorted({line for result in results for line in result["diagnostics"]})
    # Count the distinct compile configurations of the analyzed sources only:
    # with --files the selection is narrower than the whole compile database.
    configurations = len(
        {key for source in sources for key in source_configs.get(source, ())})
    summary = {"translation_units": len(results),
               "compile_configurations": configurations, "diagnostics": unique,
               "failed_translation_units": sum(r["exit_code"] != 0 for r in results),
               "results": sorted(results, key=lambda r: r["source"])}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"{len(unique)} unique diagnostics; "
          f"{summary['failed_translation_units']} failed translation units")
    return int(summary["failed_translation_units"] != 0)


if __name__ == "__main__":
    raise SystemExit(main())
