import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8762d4e70a
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac9a00cd2

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `PriceCorridor.SlidingStrip` — `∀ p rs, let stripe := fun (x : Int) => ((rs.filter
  (fun r => r.1.x == x && p.y-2 ≤ r.1.y && r.1.y ≤ p.y+5)).map Prod.snd).sum scan
  shape ⟨p.x+1,p.y⟩ rs - scan shape p rs = stripe (p.x+4) - stripe (p.x-3)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PriceCorridor_SlidingStrip
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac9a00cd2.V1 (sum_filter_eq_sum_if)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8762d4e70a.V1 (sum_map_sub)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.PriceCorridor



theorem sound_PriceCorridor_SlidingStrip : SlidingStrip.Goal := by
  intro p rs
  dsimp only
  unfold scan
  rw [sum_filter_eq_sum_if, sum_filter_eq_sum_if, sum_filter_eq_sum_if,
    sum_filter_eq_sum_if]
  rw [← sum_map_sub]
  rw [← sum_map_sub]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  by_cases hylo : p.y - 2 ≤ r.1.y <;> by_cases hyhi : r.1.y ≤ p.y + 5 <;>
    by_cases hx4 : r.1.x = p.x + 4 <;> by_cases hx3 : r.1.x = p.x - 3 <;>
      simp [shape, hylo, hyhi, hx4, hx3] <;> omega

end TinylambOpt.ResearchProofs.Atlas.Goal_PriceCorridor_SlidingStrip
