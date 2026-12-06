#!/usr/bin/env bash
# Verify every registered Lean goal proof/counterexample and print coverage.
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

run_audit() {
  local file="$1"
  local pattern="$2"
  local out
  if ! out="$(lake env lean "$file" 2>&1)"; then
    echo "$out"
    exit 1
  fi
  if ! echo "$out" | grep -E "$pattern"; then
    echo "error: $file produced no output matching expected audit pattern '$pattern'" >&2
    echo "$out" >&2
    exit 1
  fi
}

echo "[0/5] build default targets (TinylambOpt, demo, CheckProofs, CheckAllGoals) and run demo"
run_build TinylambOpt demo CheckProofs CheckAllGoals
lake exe demo > /dev/null

echo "[1/5] build StorageExecution proof aggregation"
run_build TinylambOpt.ResearchProofs.StorageExecution.AllGoalProofs

echo "[2/5] build JitFrontiers proof aggregation"
run_build TinylambOpt.ResearchProofs.JitFrontiers.AllGoalProofs

echo "[3/5] build auxiliary aggregations"
run_build \
  TinylambOpt \
  TinylambOpt.ResearchProofs.Compression.Text_All \
  TinylambOpt.ResearchProofs.Frontiers.WorkloadBases_All \
  TinylambOpt.ResearchProofs.Atlas.RangePlans_All \
  TinylambOpt.ResearchProofs.EngineBoundaries.AllGoalProofs \
  TinylambOpt.ResearchProofs.LayerContracts.AllGoalProofs \
  TinylambOpt.ResearchProofs.ResourcePolicies.AllGoalProofs \
  TinylambOpt.ResearchProofs.QueryRewrites.AllGoalProofs \
  TinylambOpt.ProposedProofs.BenchmarkRematch.AllGoalProofs \
  TinylambOpt.ResearchProofs.ClickBenchLayout.AllGoalProofs \
  TinylambOpt.ResearchProofs.BenchmarkRematch.AllGoalProofs \
  TinylambOpt.ResearchProofs.November26.AllGoalProofs \
  TinylambOpt.ResearchProofs.Batch5.AllGoalProofs \
  TinylambOpt.ResearchProofs.ClickstreamLayout.AllGoalProofs \
  TinylambOpt.ResearchProofs.EngineDecisions.AllGoalProofs \
  TinylambOpt.ResearchProofs.RestartRaces.AllGoalProofs \
  TinylambOpt.ResearchProofs.JitKernels.AllGoalProofs \
  TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.AllGoalProofs \
  TinylambOpt.ResearchProofs.ProposedGoals.TpcdsPart2.AllGoalProofs \
  TinylambOpt.ResearchProofs.DatabaseCorrectness.AllGoalProofs \
  TinylambOpt.ResearchProofs.S3Durability.AllGoalProofs

echo "[4/5] coverage audits"
run_audit CheckProofs.lean '^CheckProofs OK:|error'
run_audit CheckStorageExecutionProofs.lean 'StorageExecution audit|error'
run_audit CheckJitFrontierProofs.lean 'JitFrontiers audit|MISSING|CONFLICT|BADAX|error'
run_audit CheckAllGoals.lean '^ALL goals|MISSING-GROUP|CONFLICT|BADAX|error'

echo "[5/5] audit unimported TinylambOpt modules"
python3 scripts/check_unimported_proofs.py
