import TinylambOpt.ResearchProofs.SharedPairs.Pair_6b69e55b2c
import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

/-!
Scan pruning can exploit derived bounds only when every matching row remains covered by
the block summary.

Proved

- `QuadraticGap.SumCeiling` — A footer gives a deterministic interval for the SUM
  accumulator over non-NULL scores.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_QuadraticGap_SumCeiling
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6b69e55b2c.V1 (gap_bounds sum_bounds)

open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.QuadraticGap

-- 真偽確認: 端点・x, y, t を小さい範囲で全網羅し、inside を満たす組について
-- gapMin ≤ gap ≤ gapMax および score が bounds 内であることを #eval で確認済み。
-- よって各スコアが区間内に収まり、和も len*lo .. len*hi に収まる（真）。


/-- Squaring and adding the threshold preserve the interval bounds. -/
private theorem quadratic_score_bounds {t : Nat} {p : List (Option Row)} {a b : Bounds}
    (hc : covers p a b) {v : Nat} (hv : v ∈ scores kernel t p) :
    (kernel.bounds t a b).lo ≤ v ∧ v ≤ (kernel.bounds t a b).hi := by
  rcases List.mem_filterMap.mp hv with ⟨r, hrp, hmap⟩
  rcases Option.map_eq_some_iff.mp hmap with ⟨xy, hrxy, hscore⟩
  rcases xy with ⟨x, y⟩
  have hcovxy := hc r hrp x y hrxy
  simp only [inside] at hcovxy
  rw [← hscore]
  have hg := gap_bounds hcovxy.1 hcovxy.2
  dsimp [kernel]
  constructor
  · exact Nat.add_le_add_right (Nat.pow_le_pow_left hg.1 2) t
  · exact Nat.add_le_add_right (Nat.pow_le_pow_left hg.2 2) t


theorem sound_SumCeiling : QuadraticGap.SumCeiling.Goal := by
  intro t p a b hc
  exact sum_bounds (fun v hv => quadratic_score_bounds (t := t) hc hv)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_QuadraticGap_SumCeiling
