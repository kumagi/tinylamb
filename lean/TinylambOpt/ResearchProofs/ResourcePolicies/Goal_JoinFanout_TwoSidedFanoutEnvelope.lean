import TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.TwoSidedFanoutEnvelope.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_TwoSidedFanoutEnvelope
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010.V1 (freq_sum_weighted)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06.V1 (bcount_some count_le_max dbl_count nodup_eraseDups2 nodup_filterMap_eraseDups sum_congr2 sum_const sum_ite_count sum_ite_mul sum_le' sum_map_add')
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
open TinylambOpt.ResearchGoals.QueryRewrites














/--
Max-frequency bounds on both sides cap an output reservation even when the
matched key sets are unknown: the exact product is at most
`min |A|*maxB, |B|*maxA`.
-/
theorem sound : TwoSidedFanoutEnvelope.Goal := by
  intro a b
  obtain hprod : product a b = ((a.filterMap id).map fun y => (b.filterMap id).count y).sum := by
    have h1 : product a b =
        ((frequency (a.filterMap id)).map (fun p => p.2 * List.count (some p.1) b)).sum := by
      simp [product, hist]
    have h2 : ((frequency (a.filterMap id)).map (fun p => p.2 * List.count (some p.1) b)).sum =
        ((a.filterMap id).map fun y => List.count (some y) b).sum :=
      freq_sum_weighted (g := fun y => List.count (some y) b) (a.filterMap id)
    have h3 : ((a.filterMap id).map fun y => List.count (some y) b).sum =
        ((a.filterMap id).map fun y => (b.filterMap id).count y).sum :=
      sum_congr2 (a.filterMap id) (fun y _ => bcount_some b y)
    rw [h1, h2, h3]
  obtain hprodb : product a b = ((b.filterMap id).map fun y => (a.filterMap id).count y).sum := by
    rw [hprod, dbl_count]
  have hmaxB : List.map Prod.snd (hist b) =
      (b.filterMap id).eraseDups.map fun x => List.count x (b.filterMap id) := by
    simp [hist, frequency, List.map_map]
  have hmaxA : List.map Prod.snd (hist a) =
      (a.filterMap id).eraseDups.map fun x => List.count x (a.filterMap id) := by
    simp [hist, frequency, List.map_map]
  refine Nat.le_min.mpr ⟨?_, ?_⟩
  · rw [hprod, hmaxB]
    refine Nat.le_trans (sum_le' (a.filterMap id) (fun y _ => count_le_max (b.filterMap id) y)) ?_
    rw [sum_const]
    exact Nat.le_of_eq (Nat.mul_comm _ _)
  · rw [hprodb, hmaxA]
    refine Nat.le_trans (sum_le' (b.filterMap id) (fun y _ => count_le_max (a.filterMap id) y)) ?_
    rw [sum_const]
    exact Nat.le_of_eq (Nat.mul_comm _ _)

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_TwoSidedFanoutEnvelope
