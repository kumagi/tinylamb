#!/usr/bin/env bash
# Build every TinylambOpt and flock Lean proof, run the demo executable, and
# enforce kernel axiom and hygiene gates across 100% of modules.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.elan/bin:$PATH"

run_build() {
  local out
  if ! out="$(lake build "$@" 2>&1)"; then
    echo "$out"
    exit 1
  fi
}

echo "[1/4] build default targets (TinylambOpt, demo, CheckProofs, flock) and run demo"
run_build TinylambOpt demo CheckProofs flock
lake exe demo > /dev/null

echo "[2/4] run kernel axiom audit (TinylambOpt.* and flock.*)"
audit_out="$(lake env lean CheckProofs.lean 2>&1)"
echo "$audit_out"
if ! echo "$audit_out" | grep -Eq '^CheckProofs OK:'; then
  echo "error: CheckProofs.lean did not emit a CheckProofs OK summary" >&2
  exit 1
fi
if echo "$audit_out" | grep -Eiq '(^|[^A-Za-z0-9_])(error:|sorryAx|disallowed)'; then
  echo "error: CheckProofs.lean reported an error or disallowed axiom" >&2
  exit 1
fi

echo "[3/4] verify 100% import coverage and static proof hygiene"
python3 scripts/check_unimported_proofs.py

echo "[4/4] run verification script unit tests"
python3 -m unittest discover -s scripts -p 'test_*.py'
