import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_651d3f679a
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
open TinylambOpt.ResearchGoals.QueryRewrites

namespace V1
theorem filter_hit_none (b : Keys) : (b.filter (hit none)).length = 0 := by
  simp [hit]

theorem filter_hit_some (k : Nat) (b : Keys) :
    (b.filter (hit (some k))).length = b.count (some k) := by
  rw [List.count_eq_length_filter]
  apply congrArg List.length
  apply List.filter_congr
  intro j hj
  cases j with
  | none => simp [hit]
  | some j => simp [hit, Bool.beq_comm]

theorem any_hit_iff_count_pos (k : Option Nat) (b : Keys) :
    b.any (hit k) = true ↔ 0 < (b.filter (hit k)).length := by
  constructor
  · intro hany
    rcases List.any_eq_true.mp hany with ⟨x, hx, hpx⟩
    have hxfilter : x ∈ b.filter (hit k) := by simp [hx, hpx]
    have hne : b.filter (hit k) ≠ [] := List.ne_nil_of_mem hxfilter
    exact Nat.pos_of_ne_zero (by
      intro hzero
      exact hne ((List.length_eq_zero_iff).mp hzero))
  · intro hpos
    have hne : b.filter (hit k) ≠ [] := by
      intro hnil
      rw [hnil] at hpos
      simp at hpos
    rcases List.exists_mem_of_ne_nil _ hne with ⟨x, hxfilter⟩
    simp only [List.mem_filter] at hxfilter
    exact List.any_eq_true.mpr ⟨x, hxfilter.1, hxfilter.2⟩

theorem key_left_outer (k : Option Nat) (b : Keys) :
    (b.filter (hit k)).length + (if !(b.any (hit k)) then 1 else 0) =
      max 1 (b.filter (hit k)).length := by
  by_cases hany : (b.any (hit k)) = true
  · have hpos := (any_hit_iff_count_pos k b).mp hany
    rw [Nat.max_eq_right (by omega)]
    simp [hany]
  · have hnpos : ¬ 0 < (b.filter (hit k)).length := by
      intro hp
      exact hany ((any_hit_iff_count_pos k b).mpr hp)
    have hzero : (b.filter (hit k)).length = 0 := Nat.eq_zero_of_not_pos hnpos
    simp [hany, hzero]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_651d3f679a
