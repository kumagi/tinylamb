import TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `AdditiveProduct.JoinFanout` — Evaluate band join count from the two weighted
  supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1 (bip_nodup_eraseDups)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9.V1 (mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (dedup_weight_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_add_left count_eq_one_of_mem_nodup count_flatMap decide_le_toNat sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_indicator_eq_filter_length sum_ite_bool_eq_filter_length sum_map_eq_count_head sum_map_filter_eq)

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


private theorem mass_zero_of_not_mem_expand (a b : List Nat) (k : Nat)
    (h : k ∉ bag.expand (a, b)) : bag.mass (a, b) k = 0 := by
  rw [← count_expand_eq_mass]
  exact List.count_eq_zero.mpr h

private theorem weighted_eq_expand_sum (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  rcases p with ⟨a, b⟩
  let m : Nat → Nat := fun k => bag.mass (a, b) k
  change ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum =
    ((bag.expand (a, b)).map f).sum
  have hL : ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact bip_nodup_eraseDups _
    · exact bip_nodup_eraseDups _
    · intro d hd hdnot
      have hdnot' : d ∉ bag.expand (a, b) := by
        intro hdE
        apply hdnot
        rw [List.mem_eraseDups]
        exact hdE
      simp [m, mass_zero_of_not_mem_expand a b d hdnot']
    · intro d hd hdnot
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      rw [List.mem_eraseDups] at hd
      exact mem_keys_of_mem_expand a b d hd
  have hR : ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (a, b)).map f).sum := by
    rw [← dedup_weight_sum f (bag.expand (a, b))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [m]
    rw [count_expand_eq_mass]
  exact hL.trans hR




private theorem pairs_length_eq_sum (xs ys : List Nat) (pred : Nat → Nat → Bool) :
    (pairs xs ys pred).length = (xs.map fun x => (ys.filter (pred x)).length).sum := by
  induction xs with
  | nil => simp [pairs]
  | cons x xs ih => simp [pairs]

/-! ## Goal -/

theorem sound_JoinFanout : JoinFanout.Goal := by
  intro a c slack
  calc
    weighted bag a (fun x => weighted bag c
        (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))
        = ((bag.expand a).map (fun x => weighted bag c
            (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))).sum := by
              rw [weighted_eq_expand_sum]
    _ = ((bag.expand a).map (fun x =>
          ((bag.expand c).filter (fun y => x ≤ y && y ≤ x + slack)).length)).sum := by
            apply congrArg List.sum
            apply List.map_congr_left
            intro x hx
            rw [weighted_eq_expand_sum]
            exact sum_indicator_eq_filter_length (bag.expand c) x slack
    _ = (pairs (bag.expand a) (bag.expand c) (fun x y => x ≤ y && y ≤ x + slack)).length := by
            rw [pairs_length_eq_sum]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_JoinFanout
