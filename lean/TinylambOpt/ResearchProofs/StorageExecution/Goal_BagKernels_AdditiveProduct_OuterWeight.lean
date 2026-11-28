import TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `AdditiveProduct.OuterWeight` — LEFT JOIN contributes one unmatched right placeholder
  or the complete right multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_OuterWeight
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9.V1 (count_add_left count_flatMap mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933.V1 (dedup_weight_sum length_filter_eq_sum max_one_eq smallLists split_count sum_count_of_sub sum_count_of_sub_aux sum_map_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct

private def lhs (a c : List Nat × List Nat) : Nat :=
  weighted bag a (fun x => max 1 (bag.mass c x))

private def rhs (a c : List Nat × List Nat) : Nat :=
  (pairs (bag.expand a) (bag.expand c) (· == ·)).length +
  ((bag.expand a).filter (fun x => !(bag.expand c).contains x)).length

#eval lhs ([1, 2], [3, 4]) ([2, 5], [1, 3])
#eval rhs ([1, 2], [3, 4]) ([2, 5], [1, 3])
#eval lhs ([1, 1, 2], [0, 3]) ([2], [1, 2])
#eval rhs ([1, 1, 2], [0, 3]) ([2], [1, 2])
#eval lhs ([], [3]) ([1], [2])
#eval rhs ([], [3]) ([1], [2])
#eval lhs ([1], [2]) ([], [])
#eval rhs ([1], [2]) ([], [])

example : lhs ([1, 2], [3, 4]) ([2, 5], [1, 3]) = rhs ([1, 2], [3, 4]) ([2, 5], [1, 3]) := by decide
example : lhs ([1, 1, 2], [0, 3]) ([2], [1, 2]) = rhs ([1, 1, 2], [0, 3]) ([2], [1, 2]) := by decide
example : lhs ([], [3]) ([1], [2]) = rhs ([], [3]) ([1], [2]) := by decide
example : lhs ([1], [2]) ([], []) = rhs ([1], [2]) ([], []) := by decide


#eval (smallLists.flatMap fun a => smallLists.flatMap fun b =>
  smallLists.flatMap fun c => smallLists.flatMap fun d =>
    if lhs (a, b) (c, d) == rhs (a, b) (c, d) then [] else [((a, b), (c, d))]).length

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

private theorem mass_eq_count (p : List Nat × List Nat) (k : Nat) :
    bag.mass p k = (bag.expand p).count k := by
  rcases p with ⟨a, b⟩
  exact (count_expand_eq_mass a b k).symm


private theorem weighted_eq_sum_expand (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  rcases p with ⟨a, b⟩
  unfold weighted
  change (((bag.keys (a, b)).eraseDups.map fun k => bag.mass (a, b) k * f k).sum) =
    ((bag.expand (a, b)).map f).sum
  have hmass :
      ((bag.keys (a, b)).eraseDups.map fun k => bag.mass (a, b) k * f k) =
        ((bag.keys (a, b)).eraseDups.map fun k => (bag.expand (a, b)).count k * f k) := by
    apply List.map_congr_left
    intro k hk
    rw [mass_eq_count]
  rw [hmass]
  exact sum_count_of_sub (bag.expand (a, b)) (bag.keys (a, b)) f (by
    intro x hx
    exact mem_keys_of_mem_expand a b x hx)

/-! ## Goal -/

theorem sound_OuterWeight : OuterWeight.Goal := by
  intro a c
  let xs := bag.expand a
  let ys := bag.expand c
  have hleft : weighted bag a (fun x => max 1 (bag.mass c x)) =
      ((xs.map fun x => max 1 (ys.count x)).sum) := by
    rw [weighted_eq_sum_expand]
    change ((xs.map fun x => max 1 (bag.mass c x)).sum) =
      ((xs.map fun x => max 1 (ys.count x)).sum)
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    rw [mass_eq_count]
  have hpairs : (pairs xs ys (· == ·)).length = (xs.map fun x => ys.count x).sum := by
    unfold pairs
    rw [List.length_flatMap]
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    rw [List.length_map]
    simpa [BEq.comm] using (List.count_eq_length_filter (a := x) (l := ys)).symm
  have hunmatched : (xs.filter fun x => !(ys.contains x)).length =
      (xs.map fun x => if ys.count x = 0 then 1 else 0).sum := by
    rw [length_filter_eq_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    by_cases h : ys.contains x = true
    · have hmem : x ∈ ys := List.contains_iff_mem.mp h
      have hnzero : ys.count x ≠ 0 := by
        intro hz
        exact (List.count_eq_zero.mp hz) hmem
      simp [hnzero, hmem]
    · have hnotmem : x ∉ ys := by
        intro hmem
        exact h (List.contains_iff_mem.mpr hmem)
      have hz : ys.count x = 0 := List.count_eq_zero.mpr hnotmem
      simp [hz, hnotmem]
  have hdecomp : (xs.map fun x => max 1 (ys.count x)).sum =
      (xs.map fun x => ys.count x + if ys.count x = 0 then 1 else 0).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    exact max_one_eq (ys.count x)
  rw [hleft, hdecomp, sum_map_add, ← hpairs, ← hunmatched]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_OuterWeight
