import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `CoGroup.FilteredMoment` — Use a histogram for a filtered sum of squared values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_FilteredMoment
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

private abbrev B := bag

/-! ## Generic list lemmas -/










/-! ## CoGroup bag facts -/

private theorem count_filter_eq_self (b : List Nat) (x k : Nat) :
    (b.filter (fun y => y == x)).count k = if x == k then b.count k else 0 := by
  induction b with
  | nil => simp
  | cons y ys ih =>
      rw [List.filter_cons]
      by_cases hxk : x == k
      · have hxeq : x = k := beq_iff_eq.mp hxk
        subst k
        by_cases hyx : y == x
        · simp [hyx, ih, List.count_cons]
        · simp [hyx, ih, List.count_cons]
      · by_cases hyx : y == x
        · have hyk : (y == k) = false := by
            apply Bool.eq_false_of_ne_true
            intro h
            apply hxk
            rw [← (beq_iff_eq.mp hyx)]
            exact h
          simp [hyx, ih, hxk, hyk, List.count_cons]
        · simp [hyx, ih, hxk]

private theorem count_expand_eq_mass (a b : List Nat) (k : Nat) :
    (B.expand (a, b)).count k = B.mass (a, b) k := by
  change (a.flatMap (fun x => b.filter (fun y => y == x))).count k = a.count k * b.count k
  rw [List.count_flatMap]
  induction a with
  | nil => simp
  | cons x xs ih =>
      rw [List.map_cons, List.sum_cons, ih, List.count_cons]
      simp only [Function.comp_apply]
      rw [count_filter_eq_self]
      by_cases hxk : x == k <;> simp [hxk, Nat.add_mul] <;> omega

private theorem mem_keys_of_mem_expand (a b : List Nat) (k : Nat) :
    k ∈ B.expand (a, b) → k ∈ B.keys (a, b) := by
  intro h
  change k ∈ a.flatMap (fun x => b.filter (fun y => y == x)) at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨x, hxa, hkx⟩
  rw [List.mem_filter] at hkx
  change k ∈ a
  have hkEq : k = x := beq_iff_eq.mp hkx.2
  simpa [hkEq] using hxa

private theorem mass_zero_of_not_mem_expand (a b : List Nat) (k : Nat)
    (h : k ∉ B.expand (a, b)) : B.mass (a, b) k = 0 := by
  rw [← count_expand_eq_mass a b k]
  exact List.count_eq_zero.mpr h

/-! ## Goal -/

theorem sound_FilteredMoment : FilteredMoment.Goal := by
  intro p lo hi
  rcases p with ⟨a, b⟩
  let f : Nat → Nat := fun x => if lo ≤ x && x < hi then x * x else 0
  let hsq : Nat → Nat := fun x => x * x
  let p : Nat → Bool := fun x => lo ≤ x && x < hi
  change ((B.keys (a, b)).eraseDups.map (fun k => B.mass (a, b) k * f k)).sum =
    (((B.expand (a, b)).filter p).map hsq).sum

  have hR1 : (((B.expand (a, b)).filter p).map hsq).sum = ((B.expand (a, b)).map f).sum := by
    rw [sum_filter_eq_sum_ite (B.expand (a, b)) p hsq]

  have hR2 : ((B.expand (a, b)).map f).sum =
      (((B.expand (a, b)).eraseDups.map fun k => B.mass (a, b) k * f k).sum) := by
    rw [← dedup_weight_sum f (B.expand (a, b))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]

  have hL : ((B.keys (a, b)).eraseDups.map (fun k => B.mass (a, b) k * f k)).sum =
      ((B.expand (a, b)).eraseDups.map (fun k => B.mass (a, b) k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ B.expand (a, b) := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      have hm := mass_zero_of_not_mem_expand a b d hdnot'
      simp [hm]
    · intro d hd hdnot
      have hde : d ∈ B.expand (a, b) := by
        rw [List.mem_eraseDups] at hd
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand a b d hde

  calc
    ((B.keys (a, b)).eraseDups.map (fun k => B.mass (a, b) k * f k)).sum
        = ((B.expand (a, b)).eraseDups.map (fun k => B.mass (a, b) k * f k)).sum := hL
    _ = ((B.expand (a, b)).map f).sum := hR2.symm
    _ = (((B.expand (a, b)).filter p).map hsq).sum := hR1.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_FilteredMoment
