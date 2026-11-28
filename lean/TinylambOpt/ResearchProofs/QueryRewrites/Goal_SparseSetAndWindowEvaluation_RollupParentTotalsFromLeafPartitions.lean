import TinylambOpt.ResearchProofs.SharedPairs.Pair_d5779d63d0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_59cf3677b1
import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

set_option linter.unusedSimpArgs false
set_option linter.deprecated false


/-!
# RollupParentTotalsFromLeafPartitions
-/

set_option maxHeartbeats 0

namespace TinylambOpt.ResearchProofs.QueryRewrites.SparseSetAndWindowEvaluation.Goal_RollupParentTotalsFromLeafPartitions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d5779d63d0.V1 (filterMap_forKey_flatten_perm nsum_append nsum_eq_of_filterMap_perm nsum_map_nsum nsum_singleton)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_59cf3677b1.V1 (perm_sum_eq)
open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.RollupParentTotalsFromLeafPartitions







private theorem nodup_eraseDups_natopt (l : List (Option Nat)) : l.eraseDups.Nodup := by
  match l with
  | [] => simp [List.eraseDups_nil]
  | a :: as =>
      rw [List.eraseDups_cons]
      simp only [List.nodup_cons]
      refine ⟨?_, nodup_eraseDups_natopt _⟩
      intro ha
      have hmem : a ∈ List.filter (fun b => !b == a) as := List.mem_eraseDups.mp ha
      have hb := (List.mem_filter.mp hmem).2
      simp at hb
termination_by l.length
decreasing_by
  simp_wf
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)

theorem sound : Goal := by
  intro leaves
  have h1 : nsum ((leaves.map Prod.fst).eraseDups.map (fun c => nsum (forKey leaves c))) =
      nsum (((leaves.map Prod.fst).eraseDups.map (fun c => forKey leaves c)).flatten) := by
    rw [show (leaves.map Prod.fst).eraseDups.map (fun c => nsum (forKey leaves c)) =
        ((leaves.map Prod.fst).eraseDups.map (fun c => forKey leaves c)).map nsum by simp [List.map_map]]
    rw [nsum_map_nsum]
  rw [h1]
  have hnd : ((leaves.map Prod.fst).eraseDups).Nodup := nodup_eraseDups_natopt _
  have hcover : ∀ r ∈ leaves, r.1 ∈ (leaves.map Prod.fst).eraseDups := by
    intro r hr
    rw [List.mem_eraseDups]
    exact List.mem_map.mpr ⟨r, hr, rfl⟩
  exact nsum_eq_of_filterMap_perm (filterMap_forKey_flatten_perm hnd hcover)

end TinylambOpt.ResearchProofs.QueryRewrites.SparseSetAndWindowEvaluation.Goal_RollupParentTotalsFromLeafPartitions
