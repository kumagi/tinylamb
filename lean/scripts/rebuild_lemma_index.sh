#!/usr/bin/env bash
# Rebuild the lemma-search index (.lake/lemma_index/index.sqlite).
#
# The index is a generated artifact under the gitignored .lake/ directory.
# lemma_search.py warns when sources are newer than the index; run this script
# to refresh it. Minimal root modules are discovered dynamically from all
# TinylambOpt.* sources so no module can be silently excluded.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.elan/bin:$PATH"

mkdir -p .lake/lemma_index
ROOTS_FILE=".lake/lemma_index/roots.txt"
python3 scripts/build_lemma_index.py --list-roots > "${ROOTS_FILE}"
mapfile -t MODULES < "${ROOTS_FILE}"

if [[ ${#MODULES[@]} -eq 0 ]]; then
  echo "error: no TinylambOpt modules discovered" >&2
  exit 1
fi

echo "[1/3] lake build (${#MODULES[@]} root modules)"
lake build "${MODULES[@]}"

echo "[2/3] dump kernel types -> .lake/lemma_index/raw.jsonl"
lake env lean --run DumpLemmaIndex.lean "${ROOTS_FILE}"

echo "[3/3] build sqlite index"
python3 scripts/build_lemma_index.py

echo "done: .lake/lemma_index/index.sqlite"
