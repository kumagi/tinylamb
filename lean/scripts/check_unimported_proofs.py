#!/usr/bin/env python3
"""Build and axiom-audit all TinylambOpt Lean modules outside CheckProofs/CheckAllGoals.

Computes the union of the import closures of CheckProofs.lean and
CheckAllGoals.lean, finds every Lean module under lean/TinylambOpt/ not covered
by either closure, builds all roots of that unimported subgraph via `lake build`,
and runs a Lean declaration-level axiom audit matching CheckProofs.lean
(rejecting unexpected `axiom` declarations, `sorryAx`, and any non-standard
axiom outside propext / Classical.choice / Quot.sound / native_decide /
bv_decide across `theorem`, `Prop`-typed `def`, `opaque`, and `inductive`
declarations).

Audit scope boundary:
- CheckProofs.lean performs full declaration-level axiom auditing on its import
  closure (CP).
- CheckAllGoals.lean performs goal-coverage and transitive goal-proof axiom
  auditing on its import closure (AG); non-goal helper declarations in AG \\ CP
  are audited transitively when used by a goal proof/refutation rather than
  scanned directly.
- This script performs full declaration-level axiom auditing on TinylambOpt.*
  modules outside CP ∪ AG.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

IMPORT_RE = re.compile(r"^\s*import\s+([A-Za-z0-9_.]+)", re.MULTILINE)


def collect_modules(lean_root: Path) -> dict[str, Path]:
    mod_to_path: dict[str, Path] = {}
    pkg_dir = lean_root / "TinylambOpt"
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


def find_roots(
    modules: set[str],
    mod_to_path: dict[str, Path],
    cache: dict[Path, list[str]],
) -> list[str]:
    imported_by: dict[str, set[str]] = {m: set() for m in modules}
    for m in modules:
        for nxt in get_imports(mod_to_path[m], cache):
            if nxt in modules:
                imported_by[nxt].add(m)
    return sorted(m for m in modules if not imported_by[m])


def build_audit_lean_source(roots: list[str], unimported: list[str]) -> str:
    imports = "\n".join(f"import {m}" for m in roots)
    target_set_entries = ", ".join(f"`{m}" for m in unimported)
    return f"""{imports}
import Lean.Util.CollectAxioms
import Lean.Elab.Command
import Lean.Meta.Basic

open Lean in
private def isDigitGroups : List Char → Bool
  | [] => false
  | c :: cs =>
    if !c.isDigit then false
    else
      let rec go (prevUnderscore : Bool) : List Char → Bool
        | [] => !prevUnderscore
        | '_' :: rest => if prevUnderscore then false else go true rest
        | ch :: rest => if ch.isDigit then go false rest else false
      go false cs

open Lean in
private def isNativeDecideAxiom (env : Environment) (ax : Name) : Bool :=
  match ax with
  | .str (.str (.str parent "_native") kind) leaf =>
    if parent == .anonymous then false
    else if kind != "native_decide" && kind != "bv_decide" then false
    else
      let validLeaf := match leaf.toList with
        | 'a' :: 'x' :: '_' :: rest => isDigitGroups rest
        | _ => false
      if !validLeaf then false
      else
        match env.find? ax with
        | some (.axiomInfo ai) =>
          ai.type.isAppOfArity ``Eq 3 &&
          (ai.type.getArg! 0).isConstOf ``Bool &&
          (ai.type.getArg! 2).isConstOf ``Bool.true &&
          (kind != "native_decide" || (ai.type.getArg! 1).isAppOf ``decide)
        | _ => false
  | _ => false

open Lean in
run_cmd do
  let env ← getEnv
  let targetMods : Std.HashSet Name := Std.HashSet.ofArray #[{target_set_entries}]
  let allowedAxioms : Array Name := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut checked : Nat := 0
  let mut auditedMods : Std.HashSet Name := {{}}
  for (name, info) in env.constants.toList do
    let some idx := env.getModuleIdxFor? name | continue
    let mod := env.header.moduleNames[idx.toNat]!
    unless targetMods.contains mod do continue
    if let .axiomInfo _ := info then
      unless isNativeDecideAxiom env name do
        throwError "{{mod}}: unexpected axiom declaration {{name}}"
    if let .opaqueInfo _ := info then
      let axioms ← collectAxioms name
      for ax in axioms do
        if isNativeDecideAxiom env ax then
          continue
        unless allowedAxioms.contains ax do
          throwError "{{mod}}: opaque {{name}} depends on disallowed axiom {{ax}}"
    if let .inductInfo _ := info then
      let axioms ← collectAxioms name
      for ax in axioms do
        if isNativeDecideAxiom env ax then
          continue
        unless allowedAxioms.contains ax do
          throwError "{{mod}}: inductive {{name}} depends on disallowed axiom {{ax}}"
    let isPropDecl ←
      if info.isTheorem then
        pure true
      else match info with
        | .defnInfo d =>
          let act : MetaM Bool := do
            if (← Meta.isProp d.type) then
              pure true
            else
              Meta.isPropFormerType d.type
          let (res, _) ← act.run' {{}} |>.toIO
            {{ fileName := "<CheckUnimportedProofs>", fileMap := FileMap.ofString "" }}
            {{ env := env }}
          pure res
        | _ => pure false
    unless isPropDecl do continue
    checked := checked + 1
    auditedMods := auditedMods.insert mod
    let axioms ← collectAxioms name
    for ax in axioms do
      if isNativeDecideAxiom env ax then
        continue
      unless allowedAxioms.contains ax do
        throwError "{{mod}}: {{name}} depends on disallowed axiom {{ax}}"
  if checked == 0 then
    throwError "UnimportedProofs audit scanned 0 declarations across {len(unimported)} unimported modules"
  logInfo m!"UnimportedProofs OK: built {len(roots)} roots ({len(unimported)} unimported modules, {{auditedMods.size}} with prop decls), audited {{checked}} theorems/proposition definitions"
"""


def main() -> int:
    lean_root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    elan_bin = Path.home() / ".elan" / "bin"
    if elan_bin.is_dir():
        env["PATH"] = f"{elan_bin}:{env.get('PATH', '')}"

    mod_to_path = collect_modules(lean_root)
    cache: dict[Path, list[str]] = {}
    covered = import_closure(
        [lean_root / "CheckProofs.lean", lean_root / "CheckAllGoals.lean"],
        mod_to_path,
        cache,
    )
    unimported = sorted(set(mod_to_path.keys()) - covered)
    if not unimported:
        print("UnimportedProofs OK: 0 unimported modules outside CheckProofs/CheckAllGoals")
        return 0

    roots = find_roots(set(unimported), mod_to_path, cache)

    build_proc = subprocess.run(
        ["lake", "build", *roots],
        cwd=lean_root,
        env=env,
        capture_output=True,
        text=True,
    )
    if build_proc.returncode != 0:
        sys.stderr.write(f"error: lake build failed for unimported Lean roots ({len(roots)} roots)\n")
        if build_proc.stdout:
            sys.stderr.write(build_proc.stdout)
        if build_proc.stderr:
            sys.stderr.write(build_proc.stderr)
        return build_proc.returncode

    audit_src = build_audit_lean_source(roots, unimported)
    with tempfile.NamedTemporaryFile(
        mode="w",
        suffix=".lean",
        prefix="CheckUnimportedProofs_",
        encoding="utf-8",
        delete=False,
    ) as tf:
        tf.write(audit_src)
        tmp_path = Path(tf.name)

    try:
        audit_proc = subprocess.run(
            ["lake", "env", "lean", str(tmp_path)],
            cwd=lean_root,
            env=env,
            capture_output=True,
            text=True,
        )
    finally:
        tmp_path.unlink(missing_ok=True)

    if audit_proc.returncode != 0:
        sys.stderr.write("error: UnimportedProofs axiom audit failed\n")
        if audit_proc.stdout:
            sys.stderr.write(audit_proc.stdout)
        if audit_proc.stderr:
            sys.stderr.write(audit_proc.stderr)
        return audit_proc.returncode

    if audit_proc.stdout:
        sys.stdout.write(audit_proc.stdout)
    if audit_proc.stderr:
        sys.stderr.write(audit_proc.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
