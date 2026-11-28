import TinylambOpt.ResearchProofs.SharedPairs.Pair_de5905871e
import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

/-!
# SharedDimensionFilterBeforeTimeSplit

Restricting both time-window counts to the same eligible household/page
rows preserves both counts. This models sharing a dimension filter across
split time bands before applying per-band hour predicates.
-/

namespace Nov26.Proof_SparseSetAndWindowEvaluation_SharedDimensionFilterBeforeTimeSplit
open TinylambOpt.ResearchProofs.SharedPairs.Pair_de5905871e.V1 (countWhere_shared)

open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.SharedDimensionFilterBeforeTimeSplit


theorem sound : Goal := by
  intro facts hour
  simp only [countWhere_shared]

#print axioms sound

end Nov26.Proof_SparseSetAndWindowEvaluation_SharedDimensionFilterBeforeTimeSplit
