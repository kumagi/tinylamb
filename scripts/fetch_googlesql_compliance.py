#!/usr/bin/env python3
"""Refresh query/testdata/googlesql_compliance from google/googlesql.

Omits differential-privacy / anonymization / aggregation-threshold / pipe-DP
and Graph (GQL) files (see SKIP below). Origin is Apache-2.0.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import threading
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HEADERS = {"User-Agent": "tinylamb-compliance-fetch"}

SKIP = (
    "differential_privacy",
    "anonymization",
    "aggregation_threshold",
    "pipe_aggregate_with_dp",
    # Graph (GQL) queries are out of scope for tinylamb.
    "graph_",
)

LOCAL_PREFIXES = ("optimizer_",)
# Local documentation lives alongside the vendored testdata and is not part of
# the upstream listing; keep it when pruning stale upstream files.
LOCAL_FILES = ("README.md",)
_SHA1_RE = re.compile(r"^[0-9a-f]{40}$")
MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_LISTING_BYTES = 16 * 1024 * 1024


def validate_filename(name: object) -> str:
    if (not isinstance(name, str) or not name or "/" in name or "\\" in name
            or "\0" in name or name in (".", "..") or Path(name).name != name):
        raise ValueError(f"unsafe upstream filename: {name!r}")
    return name


def read_bounded(response, max_bytes: int, label: str) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = response.read(65536)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise ValueError(f"{label}: payload exceeds {max_bytes} byte limit")
        chunks.append(chunk)
    return b"".join(chunks)


def git_blob_sha1(payload: bytes) -> str:
    """Compute the Git blob SHA-1 matching GitHub's contents API `sha` field."""
    header = f"blob {len(payload)}\0".encode("ascii")
    return hashlib.sha1(header + payload).hexdigest()


def resolve_commit_sha(ref: str) -> str:
    """Resolve a branch/tag ref to an immutable 40-char commit SHA via GitHub API."""
    if _SHA1_RE.fullmatch(ref):
        return ref
    commit_url = (
        f"https://api.github.com/repos/google/googlesql/commits/{ref}"
    )
    req = urllib.request.Request(commit_url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=60) as response:
        commit_info = json.load(response)
    sha = commit_info.get("sha")
    if not isinstance(sha, str) or not _SHA1_RE.fullmatch(sha):
        raise SystemExit(
            f"failed to resolve ref {ref!r} to a valid commit SHA (got {sha!r})"
        )
    return sha


def verify_blob_sha(name: str, payload: bytes, expected_sha: str) -> None:
    if not isinstance(expected_sha, str) or not _SHA1_RE.fullmatch(expected_sha):
        raise ValueError(
            f"{name}: invalid expected git blob sha {expected_sha!r}"
        )
    actual_sha = git_blob_sha1(payload)
    if actual_sha != expected_sha:
        raise ValueError(
            f"{name}: git blob sha mismatch (expected {expected_sha}, got {actual_sha})"
        )


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    cmake = (root / "CMakeLists.txt").read_text(encoding="utf-8")
    version = re.search(r'^set\(TINYLAMB_GOOGLESQL_VERSION\s+"([^"]+)"', cmake, re.M)
    if version is None:
        raise SystemExit("TINYLAMB_GOOGLESQL_VERSION is missing from CMakeLists.txt")
    ref = version.group(1)
    commit_sha = resolve_commit_sha(ref)
    repo = (
        "https://api.github.com/repos/google/googlesql/contents/"
        f"googlesql/compliance/testdata?ref={commit_sha}"
    )
    raw = (
        f"https://raw.githubusercontent.com/google/googlesql/{commit_sha}/"
        "googlesql/compliance/testdata/"
    )
    out = root / "query" / "testdata" / "googlesql_compliance"
    out.mkdir(parents=True, exist_ok=True)
    # A hard process exit can leave an atomic-download scratch file behind.
    # Requests below time out after 60 seconds, so a day-old partial is stale
    # even if another fetch process is still running.
    stale_before = time.time() - 24 * 60 * 60
    for partial in out.glob("*.test.part.*"):
        try:
            if partial.is_file() and partial.stat().st_mtime < stale_before:
                partial.unlink()
        except OSError:
            pass
    for stale_stage in out.glob(".googlesql-fetch-*"):
        try:
            if stale_stage.is_dir() and stale_stage.stat().st_mtime < stale_before:
                shutil.rmtree(stale_stage, ignore_errors=True)
        except OSError:
            pass
    request = urllib.request.Request(
        repo, headers=HEADERS
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        listing = json.loads(read_bounded(response, MAX_LISTING_BYTES, repo))
    files: list[tuple[str, str]] = []
    for item in listing:
        if item.get("type") != "file":
            continue
        try:
            name = validate_filename(item.get("name"))
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
        if not name.endswith(".test"):
            continue
        low = name.lower()
        if any(token in low for token in SKIP):
            continue
        sha = item.get("sha")
        if not isinstance(sha, str) or not _SHA1_RE.fullmatch(sha):
            raise SystemExit(
                f"upstream listing entry {name!r} missing valid blob sha ({sha!r})"
            )
        files.append((name, sha))

    if not files:
        raise SystemExit(
            f"upstream directory {repo} returned no matching *.test files; "
            "refusing to prune local corpus")

    names = [name for name, _ in files]
    wanted = set(names)

    stage_root = Path(tempfile.mkdtemp(prefix=".googlesql-fetch-", dir=out))
    try:
        def fetch(entry: tuple[str, str]) -> tuple[str, str | None]:
            name, expected_sha = entry
            dest = stage_root / name
            try:
                request = urllib.request.Request(raw + name, headers=HEADERS)
                with urllib.request.urlopen(request, timeout=60) as response:
                    payload = read_bounded(response, MAX_FILE_BYTES, name)
                verify_blob_sha(name, payload, expected_sha)
                tmp = dest.with_name(
                    dest.name + f".part.{os.getpid()}.{threading.get_ident()}")
                replaced = False
                try:
                    tmp.write_bytes(payload)
                    os.replace(tmp, dest)
                    replaced = True
                finally:
                    if not replaced:
                        tmp.unlink(missing_ok=True)
                return name, None
            except Exception as exc:  # noqa: BLE001
                return name, str(exc)

        errors = []
        with ThreadPoolExecutor(max_workers=16) as pool:
            for name, error in pool.map(fetch, files):
                if error:
                    errors.append((name, error))
        if errors:
            # Staged downloads are discarded, so failed requests leave the checked-in
            # testdata untouched.
            raise SystemExit(f"failed {len(errors)} files: {errors[:5]}")
        for name in names:
            os.replace(stage_root / name, out / name)
    finally:
        shutil.rmtree(stage_root, ignore_errors=True)
    # Prune only files this script could have fetched (upstream *.test).
    # Other files in the directory are local fixtures/documentation; deleting
    # them would silently break tests that reference them.
    for existing in out.iterdir():
        if not existing.is_file() or not existing.name.endswith(".test"):
            continue
        if (existing.name not in wanted and
                not existing.name.startswith(LOCAL_PREFIXES) and
                existing.name not in LOCAL_FILES):
            existing.unlink()
    print(f"wrote {len(names)} files to {out}")


if __name__ == "__main__":
    main()
