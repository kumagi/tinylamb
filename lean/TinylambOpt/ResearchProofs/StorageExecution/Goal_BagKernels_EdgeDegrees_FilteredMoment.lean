import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f4d743eed4

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `EdgeDegrees.FilteredMoment` — Use a histogram for a filtered sum of squared values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_FilteredMoment
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f4d743eed4.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees


/-! ## Generic list lemmas -/










/-! ## EdgeDegrees bag facts -/

private theorem count_expand_eq_mass (es : List (Nat × Nat)) (k : Nat) :
    (B.expand es).count k = B.mass es k := by
  change List.count k (es.flatMap (fun e : Nat × Nat => [e.1, e.2])) =
    List.count k (es.map Prod.fst) + List.count k (es.map Prod.snd)
  induction es with
  | nil => simp
  | cons e es ih =>
      obtain ⟨a, b⟩ := e
      simp only [List.flatMap_cons]
      rw [List.count_append]
      simp only [List.count_cons, List.count_nil, List.map_cons]
      rw [ih]
      by_cases hak : (a == k) = true <;>
        by_cases hbk : (b == k) = true <;>
        simp [hak, hbk] <;> omega


private theorem mass_zero_of_not_mem_expand (es : List (Nat × Nat)) (k : Nat)
    (h : k ∉ B.expand es) : B.mass es k = 0 := by
  rw [← count_expand_eq_mass es k]
  exact List.count_eq_zero.mpr h

/-! ## Goal -/

theorem sound_FilteredMoment : FilteredMoment.Goal := by
  intro es lo hi
  let f : Nat → Nat := fun x => if lo ≤ x && x < hi then x * x else 0
  let hsq : Nat → Nat := fun x => x * x
  let p : Nat → Bool := fun x => lo ≤ x && x < hi
  change ((B.keys es).eraseDups.map (fun k => B.mass es k * f k)).sum =
    (((B.expand es).filter p).map hsq).sum

  have hR1 : (((B.expand es).filter p).map hsq).sum = ((B.expand es).map f).sum := by
    simpa [f, hsq, p] using (sum_filter_eq_sum_ite (B.expand es) p hsq)

  have hR2 : ((B.expand es).map f).sum =
      (((B.expand es).eraseDups.map fun k => B.mass es k * f k).sum) := by
    rw [← dedup_weight_sum f (B.expand es)]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]

  have hL : ((B.keys es).eraseDups.map (fun k => B.mass es k * f k)).sum =
      ((B.expand es).eraseDups.map (fun k => B.mass es k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ B.expand es := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      have hm := mass_zero_of_not_mem_expand es d hdnot'
      simp [hm]
    · intro d hd hdnot
      have hde : d ∈ B.expand es := by
        rw [List.mem_eraseDups] at hd
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand es d hde

  calc
    ((B.keys es).eraseDups.map (fun k => B.mass es k * f k)).sum
        = ((B.expand es).eraseDups.map (fun k => B.mass es k * f k)).sum := hL
    _ = ((B.expand es).map f).sum := hR2.symm
    _ = (((B.expand es).filter p).map hsq).sum := hR1.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_FilteredMoment
