import TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1dd10f4715

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.FilteredMoment` — Use a histogram for a filtered sum of squared
  values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_FilteredMoment
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1dd10f4715.V1 (countP_zipIdx_memD count_expand_eq_mass mass_zero_of_not_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (contains_eraseDups_eq countP_and_not countP_or_disjoint countP_zipIdx_single count_eq_one_of_mem_nodup count_eraseDups_le_one count_map_fst_eq_countP_fst dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals


/-! ## Generic list lemmas -/










/-! ## DeletedOrdinals bag facts -/










/-! ## Goal -/

theorem sound_FilteredMoment : FilteredMoment.Goal := by
  intro p lo hi
  rcases p with ⟨xs, ds⟩
  let f : Nat → Nat := fun x => if lo ≤ x && x < hi then x * x else 0
  let hsq : Nat → Nat := fun x => x * x
  let p : Nat → Bool := fun x => lo ≤ x && x < hi
  change ((B.keys (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum =
    (((B.expand (xs, ds)).filter p).map hsq).sum

  have hR1 : (((B.expand (xs, ds)).filter p).map hsq).sum = ((B.expand (xs, ds)).map f).sum := by
    simpa [f, hsq, p] using (sum_filter_eq_sum_ite (B.expand (xs, ds)) p hsq)

  have hR2 : ((B.expand (xs, ds)).map f).sum =
      (((B.expand (xs, ds)).eraseDups.map fun k => B.mass (xs, ds) k * f k).sum) := by
    rw [← dedup_weight_sum f (B.expand (xs, ds))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]

  have hL : ((B.keys (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum =
      ((B.expand (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ B.expand (xs, ds) := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      have hm := mass_zero_of_not_mem_expand xs ds d hdnot'
      simp [hm]
    · intro d hd hdnot
      have hde : d ∈ B.expand (xs, ds) := by
        rw [List.mem_eraseDups] at hd
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand xs ds d hde

  calc
    ((B.keys (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum
        = ((B.expand (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum := hL
    _ = ((B.expand (xs, ds)).map f).sum := hR2.symm
    _ = (((B.expand (xs, ds)).filter p).map hsq).sum := hR1.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_FilteredMoment
