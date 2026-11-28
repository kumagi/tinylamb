import TinylambOpt.ResearchProofs.SharedPairs.Pair_fdf8a64e2a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5a8043f95b

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `AdditiveProduct.IntersectAll` — Intersect two bags by the minimum multiplicity at
  each key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_IntersectAll
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5a8043f95b.V1 (dedup_weight_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fdf8a64e2a.V1 (count_flatMap_replicate eraseDups_nodup sum_eq_single_of_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9.V1 (count_add_left count_flatMap mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (sum_map_eq_count_head)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct

/-! ## Generic list lemmas -/








/-! ## AdditiveProduct bag facts -/

private theorem mass_eq_sum (a b : List Nat) (k : Nat) :
    bag.mass (a, b) k = (a.map fun x => if x ≤ k then b.count (k - x) else 0).sum := by
  change (a.eraseDups.map fun x => if x ≤ k then a.count x * b.count (k - x) else 0).sum =
    (a.map fun x => if x ≤ k then b.count (k - x) else 0).sum
  rw [show (a.eraseDups.map fun x => if x ≤ k then a.count x * b.count (k - x) else 0) =
       (a.eraseDups.map fun x => a.count x * (if x ≤ k then b.count (k - x) else 0)) by
       apply List.map_congr_left
       intro x hx
       by_cases hle : x ≤ k <;> simp [hle]]
  rw [dedup_weight_sum]

private theorem count_expand_eq_mass (a b : List Nat) (k : Nat) :
    (bag.expand (a, b)).count k = bag.mass (a, b) k := by
  rw [show bag.expand (a, b) = a.flatMap (fun x => b.map (fun y => x + y)) by rfl]
  rw [count_flatMap]
  rw [mass_eq_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro x hx
  rw [count_add_left]


private theorem nodup_live (a b : List Nat) : (live bag (a, b)).Nodup := by
  unfold live
  exact List.Sublist.nodup List.filter_sublist (eraseDups_nodup (bag.keys (a, b)))

private theorem mem_live_of_mass_pos (a b : List Nat) (k : Nat)
    (h : 0 < bag.mass (a, b) k) : k ∈ live bag (a, b) := by
  have hc : 0 < (bag.expand (a, b)).count k := by
    rw [count_expand_eq_mass]
    exact h
  have hmem : k ∈ bag.expand (a, b) := List.count_pos_iff.mp hc
  have hkeys : k ∈ bag.keys (a, b) := mem_keys_of_mem_expand a b k hmem
  unfold live
  rw [List.mem_filter]
  constructor
  · rw [List.mem_eraseDups]
    exact hkeys
  · simp [h]

/-! ## Goal -/

theorem sound_IntersectAll : IntersectAll.Goal := by
  intro a c k
  obtain ⟨a₁, a₂⟩ := a
  obtain ⟨c₁, c₂⟩ := c
  rw [count_flatMap_replicate]
  rw [sum_eq_single_of_nodup (live bag (a₁, a₂)) (nodup_live a₁ a₂)]
  rw [count_expand_eq_mass, count_expand_eq_mass]
  by_cases hk : k ∈ live bag (a₁, a₂)
  · simp [hk]
  · have hm0 : bag.mass (a₁, a₂) k = 0 := by
      by_cases hz : bag.mass (a₁, a₂) k = 0
      · exact hz
      · have hpos : 0 < bag.mass (a₁, a₂) k := Nat.pos_of_ne_zero hz
        exact False.elim (hk (mem_live_of_mass_pos a₁ a₂ k hpos))
    simp [hk, hm0]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_IntersectAll
