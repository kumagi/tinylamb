import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0a30ddea72

/-!
Scan pruning can exploit derived bounds only when every matching row remains covered by
the block summary.

Proved

- `BucketSum.SumCeiling` — A footer gives a deterministic interval for the SUM
  accumulator over non-NULL scores.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_BucketSum_SumCeiling
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0a30ddea72.V1 (sum_bounds)

open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.BucketSum

-- 真偽確認: t, 各端点, x, y < 4 の全組み合わせを native_decide で網羅し true を確認済み。

/-- Division by a positive constant is monotone, so every non-NULL score of a
    covered page lies between the independently derived bucket endpoints. -/
private theorem bucketsum_score_bounds {t : Nat} {p : List (Option Row)} {a b : Bounds}
    (hc : covers p a b) {v : Nat} (hv : v ∈ scores kernel t p) :
    (a.lo + b.lo) / (t + 1) ≤ v ∧ v ≤ (a.hi + b.hi) / (t + 1) := by
  rcases List.mem_filterMap.mp hv with ⟨r, hrp, hmap⟩
  rcases Option.map_eq_some_iff.mp hmap with ⟨xy, hrxy, hscore⟩
  rcases xy with ⟨x, y⟩
  have hcovxy := hc r hrp x y hrxy
  simp only [inside] at hcovxy
  rw [← hscore]
  dsimp [kernel]
  constructor
  · exact Nat.div_le_div_right (by omega)
  · exact Nat.div_le_div_right (by omega)

/-- A list of n values, each between lo and hi, has its sum between n*lo
    and n*hi. -/

theorem sound_SumCeiling : BucketSum.SumCeiling.Goal := by
  intro t p a b hc
  change (scores kernel t p).length * ((a.lo + b.lo) / (t + 1)) ≤ (scores kernel t p).sum ∧
    (scores kernel t p).sum ≤ (scores kernel t p).length * ((a.hi + b.hi) / (t + 1))
  exact sum_bounds (fun v hv => bucketsum_score_bounds (t := t) hc hv)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_BucketSum_SumCeiling
