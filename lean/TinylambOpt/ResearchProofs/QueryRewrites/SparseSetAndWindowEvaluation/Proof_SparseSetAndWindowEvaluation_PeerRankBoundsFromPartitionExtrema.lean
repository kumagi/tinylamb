import TinylambOpt.ResearchProofs.SharedPairs.Pair_dad4d7e85b
import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

/-!
# PeerRankBoundsFromPartitionExtrema

For a rank partition, a page whose maximum is strictly below the probe
contributes its full size, a page whose minimum is already at or above the
probe contributes zero, and only ambiguous pages need per-row comparison.
The sum of these contributions equals the exact number of rows strictly
smaller than the probe, preserving SQL RANK semantics.
-/

namespace Nov26.Proof_SparseSetAndWindowEvaluation_PeerRankBoundsFromPartitionExtrema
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

#print axioms sound

end Nov26.Proof_SparseSetAndWindowEvaluation_PeerRankBoundsFromPartitionExtrema
