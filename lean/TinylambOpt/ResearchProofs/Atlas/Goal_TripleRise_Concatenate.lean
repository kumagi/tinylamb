import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cbcc3b22e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `TripleRise.Concatenate` — `∀ x y, measure (x++y) = measure x + measure y + ((pairs
  x).filter rising |>.map (fun t => y.countP (t.2 < ·))).sum + ((pairs y).filter
  rising |>.map (fun t => x.countP (· < t.1))).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_TripleRise_Concatenate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cbcc3b22e.V1 (belowPairs belowPairs_append belowPairs_cons cntLt cntLt_append countP_filter_rising_eq_below crossAbove crossAbove_cons crossBelow crossBelow_as_filtered_map crossBelow_cons flatMap_map leftSum leftSum_cons map_pair_count measure_cons pairs_cons rightSum rightSum_cons strict3_cons_pred sum_countP_cons sum_map_zero triples_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise

























theorem sound_TripleRise_Concatenate : TripleRise.Concatenate.Goal := by
  intro x y
  change TripleRise.measure (x ++ y) =
    TripleRise.measure x + TripleRise.measure y + leftSum x y + rightSum x y
  induction x with
  | nil =>
      simp [TripleRise.measure, triples, pairs, leftSum, rightSum, sum_map_zero]
  | cons a xs ih =>
      rw [List.cons_append, measure_cons, ih, belowPairs_append,
        measure_cons, leftSum_cons, rightSum_cons]
      omega

end TinylambOpt.ResearchProofs.Atlas.Goal_TripleRise_Concatenate
