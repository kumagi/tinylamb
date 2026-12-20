#!/usr/bin/env python3
"""Check explicit Lean file references and parenthesized names in C++ comments.

This verifies the existence of cited declarations, not the semantic
correspondence between their hypotheses and the code.
"""
import argparse
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
# A citation may wrap in a // comment or in the header's block comment.
SPACE = r"(?:[ \t]|\n[ \t]*(?://|\*))+"
NAME = r"[A-Za-z_][\w.']*"
REF = re.compile(
    rf"\b((?:lean/)?TinylambOpt/[\w/]+\.lean)\b"
    rf"(?:{SPACE}\(({NAME}(?:,{SPACE}{NAME})*)\))?")
DECL = re.compile(r"^\s*(?:(?:private|protected|noncomputable)\s+)*"
                  rf"(?:theorem|lemma|def|abbrev|structure|inductive)\s+({NAME})",
                  re.MULTILINE)


def check(root, sources):
  errors = []
  modules = {}
  count = 0
  for src in sources:
    text = (root / src).read_text()
    for match in REF.finditer(text):
      count += 1
      location = f"{src}:{1 + text.count(chr(10), 0, match.start())}"
      path = Path("lean") / match[1].removeprefix("lean/")
      if not (root / path).is_file():
        errors.append(f"{location}: missing {path}")
        continue
      if not match[2]:
        continue
      if path not in modules:
        modules[path] = set(DECL.findall((root / path).read_text()))
      for name in re.findall(NAME, match[2]):
        if name not in modules[path]:
          errors.append(f"{location}: missing declaration {name} in {path}")
  return errors, count


def main():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--root", type=Path, default=ROOT)
  root = parser.parse_args().root
  sources = subprocess.check_output(
      ["git", "ls-files", "-z", "--", "*.hpp", "*.cpp"], cwd=root,
      text=True).split("\0")
  errors, count = check(root, filter(None, sources))
  for error in errors:
    print(error, file=sys.stderr)
  print(f"Lean references: {count} checked, {len(errors)} errors")
  return int(bool(errors))


if __name__ == "__main__":
  sys.exit(main())
