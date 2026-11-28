import TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8023f5aa59

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RepeatedSlices.OuterWeight` — LEFT JOIN contributes one unmatched right placeholder
  or the complete right multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_OuterWeight
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8023f5aa59.V1 (expand_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933.V1 (length_filter_eq_sum max_one_eq split_count sum_count_of_sub sum_count_of_sub_aux sum_map_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

private def lhs (a c : List Nat) : Nat :=
  weighted bag a (fun x => max 1 (bag.mass c x))

private def rhs (a c : List Nat) : Nat :=
  (pairs (bag.expand a) (bag.expand c) (· == ·)).length +
  ((bag.expand a).filter (fun x => !(bag.expand c).contains x)).length

#eval lhs [2,1,2] [1,3,1,1]
#eval rhs [2,1,2] [1,3,1,1]
#eval lhs [] [1]
#eval rhs [] [1]
#eval lhs [1] []
#eval rhs [1] []

example : lhs [2,1,2] [1,3,1,1] = rhs [2,1,2] [1,3,1,1] := by decide
example : lhs [] [1] = rhs [] [1] := by decide
example : lhs [1] [] = rhs [1] [] := by decide

private def smallSlices : List Nat := [0, 1, 2]

#eval (smallSlices.flatMap fun a => smallSlices.flatMap fun b =>
  smallSlices.flatMap fun c => smallSlices.flatMap fun d =>
    if lhs [a,b] [c,d] == rhs [a,b] [c,d] then [] else [([a,b],[c,d])]).length

/-! ## Generic list lemmas -/







/-! ## RepeatedSlices bag facts -/


private theorem zipIdx_succ (xs : List Nat) (n : Nat) :
    xs.zipIdx (n + 1) = (xs.zipIdx n).map (fun e : Nat × Nat => (e.1, e.2 + 1)) := by
  induction xs generalizing n with
  | nil => simp
  | cons y ys ih => simp [List.zipIdx_cons, ih (n + 1), Nat.add_assoc]

private theorem filter_zipIdx_length (xs : List Nat) (n k : Nat) :
    ((xs.zipIdx n).filter (fun e => e.1 == k)).length = xs.count k := by
  induction xs generalizing n with
  | nil => simp
  | cons y ys ih =>
      rw [List.zipIdx_cons, List.count_cons]
      by_cases h : y == k
      · have hyk : y = k := by simpa using h
        simp [hyk, ih (n + 1)]
      · have hyk : y ≠ k := by intro hy; apply h; simp [hy]
        simp [h, ih (n + 1)]

private theorem sum_map_succ (z : List (Nat × Nat)) :
    (z.map (fun e => e.2 + 1 + 1)).sum = (z.map (fun e => e.2 + 1)).sum + z.length := by
  induction z with
  | nil => simp
  | cons e z ih => simp [ih]; omega

private theorem sum_succ_filter_zip (xs : List Nat) (n k : Nat) :
    (((xs.zipIdx (n + 1)).filter fun e => e.1 == k).map fun e => e.2 + 1).sum =
      (((xs.zipIdx n).filter fun e => e.1 == k).map fun e => e.2 + 1).sum +
        ((xs.zipIdx n).filter fun e => e.1 == k).length := by
  rw [zipIdx_succ]
  rw [List.filter_map]
  rw [List.map_map]
  apply sum_map_succ

private theorem mass_cons (x k : Nat) (xs : List Nat) :
    bag.mass (x :: xs) k = (if x == k then 1 else 0) + bag.mass xs k + xs.count k := by
  unfold bag
  simp only [List.zipIdx_cons]
  rw [show (0 + 1 : Nat) = 1 by rfl]
  have hs := sum_succ_filter_zip xs 0 k
  rw [show (0 + 1 : Nat) = 1 by rfl] at hs
  by_cases h : x == k
  · have hyk : x = k := by simpa using h
    simp [hyk, hs, filter_zipIdx_length xs 0 k]
    omega
  · have hyk : x ≠ k := by intro hx; apply h; simp [hx]
    simp [h, hs, filter_zipIdx_length xs 0 k]

private theorem count_expand_eq_mass (xs : List Nat) (k : Nat) :
    (bag.expand xs).count k = bag.mass xs k := by
  induction xs with
  | nil => simp [bag]
  | cons x xs ih =>
      rw [expand_cons, List.count_append, ih, mass_cons]
      simp [List.count_cons]
      omega

private theorem mem_keys_of_mem_expand (xs : List Nat) (k : Nat) :
    k ∈ bag.expand xs → k ∈ bag.keys xs := by
  intro h
  induction xs with
  | nil => simp [bag] at h
  | cons x xs ih =>
      rw [expand_cons] at h
      rw [List.mem_append] at h
      rcases h with hHead | hTail
      · simpa [bag] using hHead
      · have hk : k ∈ xs := by simpa [bag] using (ih hTail)
        simpa [bag] using (List.mem_cons_of_mem x hk)

private theorem weighted_eq_sum_expand (p : List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  unfold weighted
  have hmass :
      ((bag.keys p).eraseDups.map fun k => bag.mass p k * f k) =
        ((bag.keys p).eraseDups.map fun k => (bag.expand p).count k * f k) := by
    apply List.map_congr_left
    intro k hk
    rw [← count_expand_eq_mass p k]
  rw [hmass]
  exact sum_count_of_sub (bag.expand p) (bag.keys p) f (by
    intro x hx
    exact mem_keys_of_mem_expand p x hx)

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
    dsimp [ys]
    rw [count_expand_eq_mass]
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

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_OuterWeight
