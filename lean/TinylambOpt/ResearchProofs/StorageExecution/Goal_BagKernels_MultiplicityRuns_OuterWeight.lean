import TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_73a896e00d
import TinylambOpt.ResearchProofs.SharedPairs.Sig_087523050d

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `MultiplicityRuns.OuterWeight` — LEFT JOIN contributes one unmatched right
  placeholder or the complete right multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_OuterWeight
open TinylambOpt.ResearchProofs.SharedPairs.Sig_087523050d.V1 (mass_eq_count)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_73a896e00d.V1 (sum_count_of_sub sum_count_of_sub_aux)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933.V1 (length_filter_eq_sum max_one_eq split_count sum_map_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns

private def lhs (a c : List (Nat × Nat)) : Nat :=
  weighted bag a (fun x => max 1 (bag.mass c x))

private def rhs (a c : List (Nat × Nat)) : Nat :=
  (pairs (bag.expand a) (bag.expand c) (· == ·)).length +
  ((bag.expand a).filter (fun x => !(bag.expand c).contains x)).length

#eval lhs [(3,2),(7,3)] [(7,1)]
#eval rhs [(3,2),(7,3)] [(7,1)]
#eval lhs [(3,2),(3,4),(7,0)] [(3,1),(5,2)]
#eval rhs [(3,2),(3,4),(7,0)] [(3,1),(5,2)]
#eval lhs [(3,0),(7,3)] []
#eval rhs [(3,0),(7,3)] []

example : lhs [(3,2),(7,3)] [(7,1)] = rhs [(3,2),(7,3)] [(7,1)] := by decide
example : lhs [(3,2),(3,4),(7,0)] [(3,1),(5,2)] = rhs [(3,2),(3,4),(7,0)] [(3,1),(5,2)] := by decide
example : lhs [(3,0),(7,3)] [] = rhs [(3,0),(7,3)] [] := by decide





private theorem mem_expand_mem_keys {rs : List (Nat × Nat)} {x : Nat} :
    x ∈ bag.expand rs → x ∈ rs.map Prod.fst := by
  intro h
  rcases List.mem_flatMap.mp h with ⟨⟨y, n⟩, hmem, hrep⟩
  have hyx : x = y := List.eq_of_mem_replicate hrep
  simpa [hyx] using (List.mem_map_of_mem (f := Prod.fst) hmem)

private theorem weighted_eq_sum_expand (rs : List (Nat × Nat)) (f : Nat → Nat) :
    weighted bag rs f = ((bag.expand rs).map f).sum := by
  unfold weighted
  change (((rs.map Prod.fst).eraseDups.map fun k => bag.mass rs k * f k).sum) =
    ((bag.expand rs).map f).sum
  have hmass :
      ((rs.map Prod.fst).eraseDups.map fun k => bag.mass rs k * f k) =
        ((rs.map Prod.fst).eraseDups.map fun k => (bag.expand rs).count k * f k) := by
    apply List.map_congr_left
    intro k hk
    rw [mass_eq_count]
  rw [hmass]
  exact sum_count_of_sub (bag.expand rs) (rs.map Prod.fst) f (by
    intro x hx
    exact mem_expand_mem_keys hx)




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
    by_cases hmem : x ∈ ys
    · have hnzero : ys.count x ≠ 0 := by
        intro hz
        exact (List.count_eq_zero.mp hz) hmem
      have hc : ys.contains x = true := List.contains_iff_mem.mpr hmem
      have hpred : (!(ys.contains x)) = false := by rw [hc]; rfl
      have hleft : (if (!(ys.contains x)) then 1 else 0) = 0 := by
        rw [hpred]
        rfl
      have hright : (if ys.count x = 0 then 1 else 0) = 0 := by simp [hnzero]
      exact hleft.trans hright.symm
    · have hz : ys.count x = 0 := List.count_eq_zero.mpr hmem
      have hc : ys.contains x = false := by
        cases hval : ys.contains x
        · rfl
        · exact False.elim (hmem (List.contains_iff_mem.mp hval))
      have hpred : (!(ys.contains x)) = true := by rw [hc]; rfl
      have hleft : (if (!(ys.contains x)) then 1 else 0) = 1 := by
        rw [hpred]
        rfl
      have hright : (if ys.count x = 0 then 1 else 0) = 1 := by simp [hz]
      exact hleft.trans hright.symm
  have hdecomp : (xs.map fun x => max 1 (ys.count x)).sum =
      (xs.map fun x => ys.count x + if ys.count x = 0 then 1 else 0).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    exact max_one_eq (ys.count x)
  rw [hleft, hdecomp, sum_map_add, ← hpairs, ← hunmatched]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_OuterWeight
