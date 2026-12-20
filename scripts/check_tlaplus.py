#!/usr/bin/env python3
#
# Copyright 2026 KUMAZAKI Hiroki
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""tlaplus-lint & runner: verify tlaplus/ specs, configs, and optional SANY/TLC.

Static checks (always run, zero external dependencies):
  1. Every `tlaplus/*.tla` has matching `---- MODULE <Stem> ----` header and
     `====` footer.
  2. Every `tlaplus/cfg/*.cfg` is listed in both `EXPECT` and `ORDER` inside
     `tlaplus/run.sh`, and every entry in `EXPECT`/`ORDER`/`EXPECT_INV` has a
     backing `.cfg` file and resolves via `module_for()` to an existing `.tla`.
  3. Every `INIT`, `NEXT`, `SPECIFICATION`, `INVARIANT`, and `PROPERTY` symbol
     referenced in a `.cfg` (and every invariant in `EXPECT_INV`) is defined
     inside its `.tla` module (or an EXTENDS module).

Optional execution modes (require Java + `tla2tools.jar`):
  --sany --jar PATH   Run `tla2sany.SANY` syntax/semantic checker on all `.tla`
  --tlc  --jar PATH   Run `tlaplus/run.sh` (add `--fast` to skip `fixed_2pages`)
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
SLOW_CONFIGS = frozenset({"fixed_2pages"})

MODULE_HDR_RE = re.compile(r"^\s*-{4,}\s*MODULE\s+([A-Za-z0-9_]+)\s*-{4,}\s*$", re.MULTILINE)
MODULE_END_RE = re.compile(r"^\s*={4,}\s*$", re.MULTILINE)
TLA_DEF_RE = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:\([^)]*\))?\s*==", re.MULTILINE)
TLA_COMMENT_LINE_RE = re.compile(r"\\\*.*$")
TLA_BLOCK_COMMENT_RE = re.compile(r"\(\*.*?\*\)", re.DOTALL)


def _strip_tla_comments(text: str) -> str:
  text = TLA_BLOCK_COMMENT_RE.sub("", text)
  return "\n".join(TLA_COMMENT_LINE_RE.sub("", line) for line in text.splitlines())


def _parse_run_sh(run_sh: Path) -> tuple[dict[str, str], dict[str, str], list[str], list[tuple[str, str]]]:
  """Parse EXPECT, EXPECT_INV, ORDER, and module_for() mapping from run.sh."""
  text = run_sh.read_text(encoding="utf-8")

  def _extract_assoc(name: str) -> dict[str, str]:
    m = re.search(rf"declare\s+-A\s+{name}=\((.*?)\n\)", text, re.DOTALL)
    if not m:
      return {}
    return dict(re.findall(r"\[([A-Za-z0-9_]+)\]=([A-Za-z0-9_]+)", m.group(1)))

  expect = _extract_assoc("EXPECT")
  expect_inv = _extract_assoc("EXPECT_INV")

  m_order = re.search(r"ORDER=\((.*?)\)", text, re.DOTALL)
  order = m_order.group(1).split() if m_order else []

  m_mod = re.search(r"module_for\(\)\s*\{(.*?)\n\}", text, re.DOTALL)
  module_rules: list[tuple[str, str]] = []
  if m_mod:
    for pat, mod in re.findall(r"([A-Za-z0-9_*]+)\)\s*echo\s+([A-Za-z0-9_]+\.tla)\s*;;", m_mod.group(1)):
      module_rules.append((pat, mod))

  return expect, expect_inv, order, module_rules


def _module_for(cfg_name: str, rules: list[tuple[str, str]]) -> str | None:
  for pat, mod in rules:
    if pat == "*":
      return mod
    if pat.endswith("*") and cfg_name.startswith(pat[:-1]):
      return mod
    if cfg_name == pat:
      return mod
  return None


def _parse_cfg_symbols(cfg_path: Path) -> dict[str, list[str]]:
  """Extract INIT/NEXT/SPECIFICATION/INVARIANT/PROPERTY symbol names from a .cfg."""
  text = _strip_tla_comments(cfg_path.read_text(encoding="utf-8"))
  symbols: dict[str, list[str]] = {
      "INIT": [],
      "NEXT": [],
      "SPECIFICATION": [],
      "INVARIANT": [],
      "PROPERTY": [],
  }
  current_section: str | None = None
  for raw_line in text.splitlines():
    line = raw_line.strip()
    if not line:
      continue
    parts = line.split()
    head = parts[0]
    if head in ("CONSTANTS", "CONSTANT", "SYMMETRY", "CONSTRAINT", "ACTION_CONSTRAINT", "VIEW", "ALIAS", "CHECK_DEADLOCK"):
      current_section = None
      continue
    if head in ("INIT", "NEXT", "SPECIFICATION"):
      current_section = None
      if len(parts) >= 2:
        symbols[head].append(parts[1])
      continue
    if head in ("INVARIANT", "INVARIANTS"):
      current_section = "INVARIANT"
      symbols["INVARIANT"].extend(parts[1:])
      continue
    if head in ("PROPERTY", "PROPERTIES"):
      current_section = "PROPERTY"
      symbols["PROPERTY"].extend(parts[1:])
      continue
    if current_section is not None:
      symbols[current_section].extend(parts)
  return symbols


def check_static(tla_dir: Path) -> tuple[list[str], dict[str, int]]:
  """Run static integrity verification over tlaplus/."""
  errors: list[str] = []
  if not tla_dir.is_dir():
    return [f"tlaplus directory not found: {tla_dir}"], {}

  tla_files = sorted(tla_dir.glob("*.tla"))
  cfg_dir = tla_dir / "cfg"
  cfg_files = sorted(cfg_dir.glob("*.cfg")) if cfg_dir.is_dir() else []
  run_sh = tla_dir / "run.sh"

  if not tla_files:
    errors.append(f"no .tla modules found in {tla_dir}")
  if not cfg_files:
    errors.append(f"no .cfg files found in {cfg_dir}")
  if not run_sh.is_file():
    errors.append(f"missing runner script: {run_sh}")
    return errors, {"modules": len(tla_files), "configs": len(cfg_files)}

  # 1. Validate each .tla module header/footer and collect defined symbols.
  defs_by_module: dict[str, set[str]] = {}
  extends = {}
  for tla in tla_files:
    raw = tla.read_text(encoding="utf-8", errors="replace")
    m_hdr = MODULE_HDR_RE.search(raw)
    if not m_hdr:
      errors.append(f"{tla.name}: missing '---- MODULE {tla.stem} ----' header")
    elif m_hdr.group(1) != tla.stem:
      errors.append(f"{tla.name}: MODULE name {m_hdr.group(1)!r} does not match filename stem {tla.stem!r}")
    if not MODULE_END_RE.search(raw):
      errors.append(f"{tla.name}: missing '====' module terminator")
    cleaned = _strip_tla_comments(raw)
    defs_by_module[tla.name] = set(TLA_DEF_RE.findall(cleaned))

    parents = re.search(r"^\s*EXTENDS\s+(\w+(?:\s*,\s*\w+)*)", cleaned, re.MULTILINE)
    extends[tla.name] = re.findall(r"\w+", parents[1]) if parents else []

  # Resolve repository-local imports regardless of file order. SANY handles
  # standard libraries and checks the full grammar and visibility rules.
  resolved = set()

  def inherit(name: str, stack: tuple[str, ...]) -> None:
    if name in stack:
      errors.append(f"cyclic EXTENDS: {' -> '.join((*stack, name))}")
      return
    if name in resolved:
      return
    for parent in extends[name]:
      target = parent + ".tla"
      if target in defs_by_module:
        inherit(target, (*stack, name))
        defs_by_module[name].update(defs_by_module[target])
      elif parent not in {"Naturals", "Integers", "Sequences", "FiniteSets", "TLC",
                          "Bags", "Reals", "RealTime", "Randomization", "Json"}:
        errors.append(f"{name}: unknown EXTENDS module {parent!r}")
    resolved.add(name)

  for name in defs_by_module:
    inherit(name, ())

  # 2. Cross-check run.sh EXPECT / ORDER / EXPECT_INV against cfg/*.cfg and *.tla.
  expect, expect_inv, order, rules = _parse_run_sh(run_sh)
  cfg_names = {p.stem for p in cfg_files}

  for cfg_name in sorted(cfg_names - set(expect)):
    errors.append(f"cfg/{cfg_name}.cfg: not registered in run.sh EXPECT")
  for cfg_name in sorted(cfg_names - set(order)):
    errors.append(f"cfg/{cfg_name}.cfg: not listed in run.sh ORDER")
  for cfg_name in sorted(set(expect) - cfg_names):
    errors.append(f"run.sh EXPECT[{cfg_name}]: missing cfg/{cfg_name}.cfg")
  for cfg_name in sorted(set(order) - cfg_names):
    errors.append(f"run.sh ORDER entry {cfg_name!r}: missing cfg/{cfg_name}.cfg")
  if len(order) != len(set(order)):
    errors.append("run.sh ORDER contains duplicate config names")

  for cfg_name, exp_val in sorted(expect.items()):
    if exp_val == "fail" and cfg_name not in expect_inv:
      errors.append(f"run.sh EXPECT_INV[{cfg_name}]: missing negative target")
    if exp_val not in ("pass", "fail"):
      errors.append(f"run.sh EXPECT[{cfg_name}]: invalid value {exp_val!r} (expected pass|fail)")

  for cfg_name, inv_name in sorted(expect_inv.items()):
    if cfg_name not in expect:
      errors.append(f"run.sh EXPECT_INV[{cfg_name}]: config missing from EXPECT")
    elif expect[cfg_name] != "fail":
      errors.append(f"run.sh EXPECT_INV[{cfg_name}]: EXPECT is {expect[cfg_name]!r}, expected 'fail'")

  # 3. Validate each .cfg references valid module and defined symbols.
  for cfg in cfg_files:
    name = cfg.stem
    mod_name = _module_for(name, rules)
    if mod_name is None or mod_name not in defs_by_module:
      errors.append(f"cfg/{cfg.name}: module_for() resolved to missing module {mod_name!r}")
      continue
    mod_defs = defs_by_module[mod_name]
    syms = _parse_cfg_symbols(cfg)
    if not (syms["SPECIFICATION"] or (syms["INIT"] and syms["NEXT"])):
      errors.append(f"cfg/{cfg.name}: missing SPECIFICATION or INIT/NEXT")
    if not (syms["INVARIANT"] or syms["PROPERTY"]):
      errors.append(f"cfg/{cfg.name}: no invariant or property enabled")
    for section, names in syms.items():
      for sym in names:
        if sym not in mod_defs:
          errors.append(f"cfg/{cfg.name}: {section} symbol {sym!r} not defined in {mod_name}")
    if name in expect_inv:
      exp_inv = expect_inv[name]
      if exp_inv not in mod_defs:
        errors.append(f"run.sh EXPECT_INV[{name}]: invariant {exp_inv!r} not defined in {mod_name}")
      cfg_checked = set(syms["INVARIANT"]) | set(syms["PROPERTY"])
      if exp_inv not in cfg_checked:
        errors.append(f"run.sh EXPECT_INV[{name}]: {exp_inv!r} not enabled in cfg/{cfg.name}")

  stats = {
      "modules": len(tla_files),
      "configs": len(cfg_files),
      "expect": len(expect),
      "order": len(order),
  }
  return errors, stats


def run_sany(tla_dir: Path, jar: Path) -> int:
  tla_files = sorted(tla_dir.glob("*.tla"))
  failed = 0
  for tla in tla_files:
    res = subprocess.run(
        ["java", "-cp", str(jar), "tla2sany.SANY", tla.name],
        cwd=str(tla_dir),
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
      print(f"SANY FAILED on {tla.name} (rc={res.returncode}):\n{res.stdout}\n{res.stderr}", file=sys.stderr)
      failed += 1
    else:
      print(f"SANY OK: {tla.name}")
  return 1 if failed else 0


def run_tlc(tla_dir: Path, jar: Path, *, fast: bool) -> int:
  _, _, order, _ = _parse_run_sh(tla_dir / "run.sh")
  targets = [c for c in order if not (fast and c in SLOW_CONFIGS)]
  print(f"TLC selection: {len(targets)} of {len(order)} configurations", flush=True)
  env = os.environ.copy()
  env["TLA2TOOLS_JAR"] = str(jar.resolve())
  cmd = ["bash", str((tla_dir / "run.sh").resolve()), *targets]
  res = subprocess.run(cmd, cwd=str(tla_dir), env=env, check=False)
  return res.returncode


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument("--root", type=Path, default=ROOT, help="repository root")
  parser.add_argument("--jar", type=Path, default=None, help="path to tla2tools.jar")
  parser.add_argument("--sany", action="store_true", help="run tla2sany.SANY on all .tla modules")
  parser.add_argument("--tlc", action="store_true", help="run tlaplus/run.sh via tlc2.TLC")
  parser.add_argument("--fast", action="store_true", help="skip slow configs (fixed_2pages) under --tlc")
  parser.add_argument("--sole-property", type=Path, help=argparse.SUPPRESS)
  args = parser.parse_args(argv)
  if args.sole_property:
    names = _parse_cfg_symbols(args.sole_property)["PROPERTY"]
    if len(names) != 1:
      return 1
    print(names[0])
    return 0

  tla_dir = args.root / "tlaplus"
  errors, stats = check_static(tla_dir)
  for err in errors:
    print(f"TLA+ ERROR {err}", file=sys.stderr)
  if errors:
    print(f"tlaplus-lint FAILED ({len(errors)} error(s))", file=sys.stderr)
    return 1
  print(
      f"tlaplus-lint OK ({stats['modules']} modules, {stats['configs']} configs, "
      f"{stats['order']} scheduled in run.sh)"
  )

  if args.sany or args.tlc:
    jar = args.jar
    if jar is None:
      env_jar = os.environ.get("TLA2TOOLS_JAR")
      jar = Path(env_jar) if env_jar else (tla_dir / "tools" / "tla2tools.jar")
    if not jar.is_file():
      print(f"tla2tools.jar not found: {jar}", file=sys.stderr)
      return 2
    if args.sany:
      rc = run_sany(tla_dir, jar.resolve())
      if rc != 0:
        return rc
    if args.tlc:
      return run_tlc(tla_dir, jar, fast=args.fast)
  return 0


if __name__ == "__main__":
  sys.exit(main())
