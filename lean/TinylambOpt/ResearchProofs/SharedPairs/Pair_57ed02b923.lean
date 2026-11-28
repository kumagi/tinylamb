import TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
import TinylambOpt.ResearchGoals.QueryRewrites

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_57ed02b923
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0.V2 (sum_map_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0.V1 (count_cons_eq_add count_cons_filter count_filter_route_eq count_some_eq_filterMap_count entry_le_maxFreq indicator_sum length_filter_eq_sum_indicator map_count_eq sum_count_eq_sum_count sum_filter_eq_map_indicator sum_le_card_mul_max sum_map_filter_ne sum_zero)
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
open TinylambOpt.ResearchGoals.QueryRewrites

namespace V1
theorem count_le_maxFreq (b : Keys) (k : Nat) :
    b.count (some k) ≤ ((hist b).map Prod.snd).max?.getD 0 := by
  by_cases hk : k ∈ b.filterMap id
  · have hentry : (k, (b.filterMap id).count k) ∈ hist b := by
      unfold hist frequency
      exact List.mem_map.mpr ⟨k, (List.mem_eraseDups).mpr hk, rfl⟩
    have hb := entry_le_maxFreq b k ((b.filterMap id).count k) hentry
    rw [count_some_eq_filterMap_count]
    exact hb
  · rw [count_some_eq_filterMap_count]
    rw [List.count_eq_countP, List.countP_eq_length_filter]
    have hf : List.filter (fun x => x == k) (b.filterMap id) = [] := by
      apply (List.filter_eq_nil_iff).mpr
      intro x hx hxk
      apply hk
      have hxeq : x = k := by simpa using hxk
      simpa [hxeq] using hx
    rw [hf]
    simp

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

theorem route_indicator_add (k : Option Nat) (b : Keys) (route : Nat → Bool) :
    (if k.any (fun x => route x == true) then (b.filter (hit k)).length else 0) +
      (if k.any (fun x => route x == false) then (b.filter (hit k)).length else 0) =
        (b.filter (hit k)).length := by
  cases k with
  | none =>
      rw [filter_hit_none]
      simp
  | some k =>
      cases h : route k <;> simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_57ed02b923
