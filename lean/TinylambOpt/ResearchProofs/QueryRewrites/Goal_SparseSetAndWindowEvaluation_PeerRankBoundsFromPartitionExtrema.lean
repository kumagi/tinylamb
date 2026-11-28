import TinylambOpt.ResearchProofs.SharedPairs.Pair_dad4d7e85b
import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

set_option linter.unusedSimpArgs false
set_option linter.deprecated false


/-!
# PeerRankBoundsFromPartitionExtrema
-/

set_option maxHeartbeats 0

namespace TinylambOpt.ResearchProofs.QueryRewrites.SparseSetAndWindowEvaluation.Goal_PeerRankBoundsFromPartitionExtrema
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dad4d7e85b.V1 (le_max?_of_mem min?_le_of_mem smaller_eq_countWhere)
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.PeerRankBoundsFromPartitionExtrema




theorem sound : Goal := by
  intro pages probe
  dsimp only
  have h : ∀ ps : List (List Nat),
      (ps.map (fun p => if p.max?.any (· < probe) then p.length
        else if p.min?.any (probe ≤ ·) then 0 else countWhere p (· < probe))).sum
      = countWhere ps.flatten (· < probe) := by
    intro ps
    induction ps with
    | nil => simp [countWhere]
    | cons p ps ih =>
        simp only [List.map_cons, List.sum_cons, List.flatten_cons]
        rw [smaller_eq_countWhere, ih]
        unfold countWhere
        simp [List.filter_append]
  rw [h pages]

end TinylambOpt.ResearchProofs.QueryRewrites.SparseSetAndWindowEvaluation.Goal_PeerRankBoundsFromPartitionExtrema
