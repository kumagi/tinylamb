import TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4a0f42600e
open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling

namespace V1
theorem div_mod_tile (l r x : Nat) (hr : 0 < r) (hx : x ∈ List.range r) :
    ((l * r + x) / r, (l * r + x) % r) = (l, x) := by
  have hxlt : x < r := List.mem_range.mp hx
  have hdiv : (l * r + x) / r = l := by
    rw [Nat.mul_comm l r, Nat.mul_add_div hr]
    simp [Nat.div_eq_of_lt hxlt]
  have hmod : (l * r + x) % r = x := by
    rw [Nat.mul_comm l r, Nat.mul_add_mod, Nat.mod_eq_of_lt hxlt]
  simp [hdiv, hmod]

theorem range_mul_map_div_mod : ∀ l r, 0 < r →
    (List.range (l * r)).map (fun k => (k / r, k % r)) =
      (List.range l).flatMap (fun i => (List.range r).map (fun j => (i, j))) := by
  intro l
  induction l with
  | zero =>
      intro r hr
      simp
  | succ l ih =>
      intro r hr
      rw [Nat.succ_mul, List.range_add, List.map_append, ih r hr]
      rw [List.range_succ, List.flatMap_append]
      simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
      congr 1
      rw [List.map_map]
      apply List.map_congr_left
      intro x hx
      exact div_mod_tile l r x hr hx

theorem rankPairs_split (l r cut : Nat) (hcut : cut ≤ l * r) :
    rankPairs r 0 cut ++ rankPairs r cut (l * r - cut) =
      (List.range (l * r)).map (fun k => (k / r, k % r)) := by
  unfold rankPairs
  have hsum : cut + (l * r - cut) = l * r := Nat.add_sub_of_le hcut
  have hrange := List.range_add (n := cut) (m := l * r - cut)
  rw [hsum] at hrange
  rw [hrange, List.map_append]
  simp [List.map_map, Function.comp_def]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4a0f42600e
