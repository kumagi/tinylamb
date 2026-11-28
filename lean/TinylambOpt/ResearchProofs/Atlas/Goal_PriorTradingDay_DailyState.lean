import TinylambOpt.ResearchProofs.SharedPairs.Pair_67f25ce7c0
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `PriorTradingDay.DailyState` — `∀ p rs, scan shape p rs = ([(1:Int),2,3].map (fun d
  => ((rs.filter (fun r => r.1.x == p.x-d)).map Prod.snd).sum)).sum + ((rs.filter
  (fun r => r.1.x == p.x && r.1.y < p.y)).map Prod.snd).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PriorTradingDay_DailyState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_67f25ce7c0.V1 (scan_eq_sum_indicators sum_filter_eq_sum_if sum_filters_swap sum_map_add sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans







theorem sound_PriorTradingDay_DailyState : PriorTradingDay.DailyState.Goal := by
  intro p rs
  rw [scan_eq_sum_indicators]
  rw [sum_filters_swap [1, 2, 3] rs (fun d r => r.1.x == p.x - d),
    sum_filter_eq_sum_if rs (fun r => r.1.x == p.x && r.1.y < p.y) Prod.snd,
    ← sum_map_add]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  by_cases h1 : r.1.x = p.x - 1 <;> by_cases h2 : r.1.x = p.x - 2 <;>
    by_cases h3 : r.1.x = p.x - 3 <;> by_cases hsx : r.1.x = p.x <;>
    by_cases hsy : r.1.y < p.y <;> by_cases hlo : p.x - 3 ≤ r.1.x <;>
    by_cases hhi : r.1.x < p.x
  all_goals
    have h1b : (r.1.x == p.x - 1) = decide (r.1.x = p.x - 1) := rfl
    have h2b : (r.1.x == p.x - 2) = decide (r.1.x = p.x - 2) := rfl
    have h3b : (r.1.x == p.x - 3) = decide (r.1.x = p.x - 3) := rfl
    have hsxb : (r.1.x == p.x) = decide (r.1.x = p.x) := rfl
    rw [h1b, h2b, h3b, hsxb]
    all_goals first
      | rw [decide_eq_true h1]
      | rw [decide_eq_false h1]
    all_goals first
      | rw [decide_eq_true h2]
      | rw [decide_eq_false h2]
    all_goals first
      | rw [decide_eq_true h3]
      | rw [decide_eq_false h3]
    all_goals first
      | rw [decide_eq_true hsx]
      | rw [decide_eq_false hsx]
    all_goals simp only [PriorTradingDay.shape, hsxb]
    all_goals try rw [decide_eq_true hsx]
    all_goals try rw [decide_eq_false hsx]
    simp only [hsy, hlo, hhi, Bool.and_eq_true, decide_eq_true_eq,
      Bool.false_eq_true, false_and, and_false, and_true, if_false, if_true] <;> grind

end TinylambOpt.ResearchProofs.Atlas.Goal_PriorTradingDay_DailyState
