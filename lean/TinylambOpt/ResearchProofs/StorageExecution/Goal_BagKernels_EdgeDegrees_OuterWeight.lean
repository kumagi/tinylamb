import TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `EdgeDegrees.OuterWeight` — LEFT JOIN contributes one unmatched right placeholder or
  the complete right multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_OuterWeight
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933.V1 (length_filter_eq_sum max_one_eq split_count sum_count_of_sub sum_count_of_sub_aux sum_map_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees

private def lhs (a c : List (Nat × Nat)) : Nat :=
  weighted bag a (fun x => max 1 (bag.mass c x))

private def rhs (a c : List (Nat × Nat)) : Nat :=
  (pairs (bag.expand a) (bag.expand c) (· == ·)).length +
  ((bag.expand a).filter (fun x => !(bag.expand c).contains x)).length

#eval lhs [(0,1),(1,2)] [(1,2),(2,3)]
#eval rhs [(0,1),(1,2)] [(1,2),(2,3)]
#eval lhs [] [(1,1)]
#eval rhs [] [(1,1)]
#eval lhs [(1,1)] []
#eval rhs [(1,1)] []
#eval lhs [(0,0),(0,1),(2,2)] [(0,0),(3,4)]
#eval rhs [(0,0),(0,1),(2,2)] [(0,0),(3,4)]

example : lhs [(0,1),(1,2)] [(1,2),(2,3)] = rhs [(0,1),(1,2)] [(1,2),(2,3)] := by decide
example : lhs [] [(1,1)] = rhs [] [(1,1)] := by decide
example : lhs [(1,1)] [] = rhs [(1,1)] [] := by decide
example : lhs [(0,0),(0,1),(2,2)] [(0,0),(3,4)] = rhs [(0,0),(0,1),(2,2)] [(0,0),(3,4)] := by decide

private def smallEdges : List (Nat × Nat) :=
  [(0,0), (0,1), (1,2), (2,2)]

#eval (smallEdges.flatMap fun a => smallEdges.flatMap fun b =>
  smallEdges.flatMap fun c => smallEdges.flatMap fun d =>
    if lhs [a,b] [c,d] == rhs [a,b] [c,d] then [] else [([a,b],[c,d])]).length

/-! ## Generic list lemmas -/







/-! ## EdgeDegrees bag facts -/

private theorem count_expand_eq_mass (es : List (Nat × Nat)) (k : Nat) :
    (bag.expand es).count k = bag.mass es k := by
  induction es with
  | nil => simp [bag]
  | cons e es ih =>
      rcases e with ⟨a, b⟩
      by_cases ha : a == k <;> by_cases hb : b == k <;>
        simp [bag, List.count_cons, ha, hb] at ih ⊢ <;> omega

private theorem mem_keys_of_mem_expand (es : List (Nat × Nat)) (k : Nat) :
    k ∈ bag.expand es → k ∈ bag.keys es := by
  intro h
  change k ∈ es.flatMap (fun e : Nat × Nat => [e.1, e.2]) at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨e, he, hk⟩
  rcases e with ⟨a, b⟩
  change k ∈ [a, b] at hk
  simp at hk
  change k ∈ (es.map Prod.fst) ++ (es.map Prod.snd)
  rcases hk with hka | hkb
  · exact List.mem_append.mpr (Or.inl (List.mem_map.mpr ⟨(a, b), he, hka.symm⟩))
  · exact List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨(a, b), he, hkb.symm⟩))

private theorem weighted_eq_sum_expand (p : List (Nat × Nat)) (f : Nat → Nat) :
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

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_OuterWeight
