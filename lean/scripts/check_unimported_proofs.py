#!/usr/bin/env python3
"""Verify that every Lean module under TinylambOpt/ and flock/ is imported by CheckProofs.lean.

Also verifies static proof hygiene across all library modules:
- Zero unimported modules outside CheckProofs.lean (so nothing escapes kernel axiom auditing).
- Zero `sorry`, `admit`, `native_decide`, or `set_option maxHeartbeats 0` outside comments/strings.
- Zero exact-body duplicate `.lean` files.
"""

from __future__ import annotations

import hashlib
import os
import re
import sys
from pathlib import Path

IMPORT_RE = re.compile(r"^\s*(?:public\s+)?(?:meta\s+)?import\s+([A-Za-z0-9_.]+)", re.MULTILINE)
FORBIDDEN_PATTERNS = [
    ("unsafe", re.compile(r"\bunsafe\b")),
    ("axiom", re.compile(r"\baxiom\b")),
    ("unscoped or unlimited maxRecDepth",
     re.compile(r"\bset_option\s+maxRecDepth\b(?!\s+[1-9]\d*\s+in\b)")),
    ("sorry", re.compile(r"\bsorry\b")),
    ("admit", re.compile(r"\badmit\b")),
    ("native_decide", re.compile(r"\bnative_decide\b")),
    ("maxHeartbeats 0", re.compile(r"\bset_option\s+maxHeartbeats\s+0\b")),
]


# Cross-category dependencies. Intra-category imports are always permitted.
BASES = {
    "Algebra": set(),
    "Optimizer": {"Algebra"},
    "Execution": {"Algebra", "Optimizer"},
    "JitSimd": {"Algebra", "Optimizer"},
    "Storage": {"Algebra", "Optimizer", "Execution", "JitSimd"},
    "Transactions": {"Algebra"},
    "TextMatch": set(),
    "flock": set(),
}


def category(module: str) -> str:
    return module.split(".")[1] if module.startswith("TinylambOpt.") else module.split(".")[0]


def collect_modules(lean_root: Path) -> dict[str, Path]:
    mod_to_path: dict[str, Path] = {}
    for root_pkg in ("TinylambOpt", "flock"):
        pkg_dir = lean_root / root_pkg
        if not pkg_dir.is_dir():
            continue
        for dirpath, _, filenames in os.walk(pkg_dir):
            for fn in filenames:
                if fn.endswith(".lean"):
                    full = Path(dirpath) / fn
                    rel = full.relative_to(lean_root).with_suffix("")
                    mod = ".".join(rel.parts)
                    mod_to_path[mod] = full
    umbrella = lean_root / "TinylambOpt.lean"
    if umbrella.exists():
        mod_to_path["TinylambOpt"] = umbrella
    return mod_to_path


def mask_code(text: str) -> str:
    """Replace Lean comments (-- and nested /- ... -/) and string/char literals with spaces."""
    out = list(text)
    i, n = 0, len(text)
    while i < n:
        if text.startswith("--", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            for k in range(i, j):
                out[k] = " "
            i = j
        elif text.startswith("/-", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/-", j):
                    depth += 1
                    j += 2
                elif text.startswith("-/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            for k in range(i, min(j, n)):
                if text[k] != "\n":
                    out[k] = " "
            i = j
        elif text[i] == '"':
            j = i + 1
            while j < n:
                if text[j] == "\\":
                    j += 2
                    continue
                if text[j] == '"':
                    j += 1
                    break
                j += 1
            for k in range(i, min(j, n)):
                if text[k] != "\n":
                    out[k] = " "
            i = j
        elif text[i] == "'":
            m = re.match(r"'(?:\\.|[^\\'\n])'", text[i:])
            if m:
                for k in range(i, i + m.end()):
                    if text[k] != "\n":
                        out[k] = " "
                i += m.end()
            else:
                i += 1
        else:
            i += 1
    return "".join(out)


def get_imports(path: Path, cache: dict[Path, list[str]]) -> list[str]:
    if path not in cache:
        masked = mask_code(path.read_text(encoding="utf-8", errors="replace"))
        cache[path] = IMPORT_RE.findall(masked)
    return cache[path]


def import_closure(
    start_files: list[Path],
    mod_to_path: dict[str, Path],
    cache: dict[Path, list[str]],
) -> set[str]:
    seen: set[str] = set()
    stack: list[str] = []
    for p in start_files:
        if not p.exists():
            continue
        for m in get_imports(p, cache):
            if m in mod_to_path and m not in seen:
                seen.add(m)
                stack.append(m)
    while stack:
        m = stack.pop()
        for nxt in get_imports(mod_to_path[m], cache):
            if nxt in mod_to_path and nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return seen


def normalize_body(masked: str) -> str:
    kept = []
    for line in masked.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith(("import ", "namespace ", "end ")):
            continue
        kept.append(" ".join(s.split()))
    return "\n".join(kept)


def check_hygiene(mod_to_path: dict[str, Path]) -> list[str]:
    errors: list[str] = []
    body_hashes: dict[str, list[str]] = {}
    for mod, path in sorted(mod_to_path.items()):
        raw = path.read_text(encoding="utf-8", errors="replace")
        masked = mask_code(raw)
        if mod != "TinylambOpt":
            src = category(mod)
            if src not in BASES:
                errors.append(f"{path}: unknown category {src}")
            for dep in IMPORT_RE.findall(masked):
                if dep.split(".")[0] not in {"TinylambOpt", "flock"}:
                    continue
                dst = category(dep)
                if dst != src and dst not in BASES.get(src, set()):
                    errors.append(f"{path}: forbidden import {mod} -> {dep}")
        for label, pat in FORBIDDEN_PATTERNS:
            for m in pat.finditer(masked):
                line_no = masked.count("\n", 0, m.start()) + 1
                errors.append(f"{path}:{line_no}: forbidden `{label}` in {mod}")
        body = normalize_body(masked)
        if body:
            h = hashlib.sha256(body.encode("utf-8")).hexdigest()
            body_hashes.setdefault(h, []).append(mod)
    for mods in body_hashes.values():
        if len(mods) > 1:
            errors.append(f"exact duplicate module bodies: {', '.join(mods)}")
    return errors


def main() -> int:
    lean_root = Path(__file__).resolve().parents[1]
    mod_to_path = collect_modules(lean_root)
    cache: dict[Path, list[str]] = {}
    covered = import_closure([lean_root / "CheckProofs.lean"], mod_to_path, cache)
    unimported = sorted(set(mod_to_path.keys()) - covered)

    errors: list[str] = []
    umbrella = import_closure([lean_root / "TinylambOpt.lean"], mod_to_path, cache)
    absent = sorted(m for m in mod_to_path if m.startswith("TinylambOpt.") and m not in umbrella)
    if absent:
        errors.append("missing from TinylambOpt.lean: " + ", ".join(absent))
    if unimported:
        errors.append(
            f"{len(unimported)} modules outside CheckProofs.lean import closure: "
            + ", ".join(unimported[:20])
            + (" ..." if len(unimported) > 20 else "")
        )
    errors.extend(check_hygiene(mod_to_path))

    if errors:
        for err in errors:
            sys.stderr.write(f"error: {err}\n")
        return 1

    tinylamb_count = sum(1 for m in mod_to_path if m.startswith("TinylambOpt."))
    flock_count = sum(1 for m in mod_to_path if m.startswith("flock."))
    sites = sum(len(re.findall(r"\bbv_decide\b", mask_code(path.read_text())))
                for path in mod_to_path.values())
    imports = sum(deps.count("Std.Tactic.BVDecide") for deps in cache.values())
    print(f"bv_decide source sites={sites}, direct Std.Tactic.BVDecide imports={imports}")
    print(
        f"ProofHygiene OK: 0 unimported modules across {len(mod_to_path)} modules "
        f"(TinylambOpt={tinylamb_count}, flock={flock_count}, umbrella=1), "
        "0 sorry/admit/native_decide/maxHeartbeats0, 0 duplicate bodies"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
