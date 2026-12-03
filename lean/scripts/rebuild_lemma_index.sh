#!/usr/bin/env bash
# Rebuild the lemma-search index (.lake/lemma_index/index.sqlite).
#
# The index is a generated artifact under the gitignored .lake/ directory.
# lemma_search.py warns when sources are newer than the index; run this script
# to refresh it. `lake build` is required first so DumpLemmaIndex.lean sees
# up-to-date oleans for every proof module it imports.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.elan/bin:$PATH"

MODULES=(
  TinylambOpt
  TinylambOpt.ResearchProofs.Compression.Text_All
  TinylambOpt.ResearchProofs.Frontiers.WorkloadBases_All
  TinylambOpt.ResearchProofs.Atlas.RangePlans_All
  TinylambOpt.ResearchProofs.StorageExecution.AllGoalProofs
  TinylambOpt.ResearchProofs.JitFrontiers.AllGoalProofs
  TinylambOpt.ResearchProofs.EngineBoundaries.AllGoalProofs
  TinylambOpt.ResearchProofs.LayerContracts.AllGoalProofs
  TinylambOpt.ResearchProofs.ResourcePolicies.AllGoalProofs
  TinylambOpt.ResearchProofs.QueryRewrites.AllGoalProofs
  TinylambOpt.ProposedProofs.BenchmarkRematch.AllGoalProofs
  TinylambOpt.ResearchProofs.ClickBenchLayout.AllGoalProofs
  TinylambOpt.ResearchProofs.BenchmarkRematch.AllGoalProofs
  TinylambOpt.ResearchProofs.November26.AllGoalProofs
  TinylambOpt.ResearchProofs.Batch5.AllGoalProofs
  TinylambOpt.ResearchProofs.ClickstreamLayout.AllGoalProofs
  TinylambOpt.ResearchProofs.EngineDecisions.AllGoalProofs
  TinylambOpt.ResearchProofs.RestartRaces.AllGoalProofs
  TinylambOpt.ResearchProofs.JitKernels.AllGoalProofs
  TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.AllGoalProofs
  TinylambOpt.ResearchProofs.ProposedGoals.TpcdsPart2.AllGoalProofs
  TinylambOpt.ResearchProofs.DatabaseCorrectness.AllGoalProofs
  TinylambOpt.ResearchProofs.S3Durability.AllGoalProofs
)

echo "[1/3] lake build (${#MODULES[@]} modules)"
lake build "${MODULES[@]}"

echo "[2/3] dump kernel types -> .lake/lemma_index/raw.jsonl"
lake env lean DumpLemmaIndex.lean

echo "[3/3] build sqlite index"
python3 scripts/build_lemma_index.py

echo "done: .lake/lemma_index/index.sqlite"
