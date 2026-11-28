import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ec822822d8

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `EdgeCurvature.FlatAcceleration` — `∀ x a, (∀ v ∈ delta (delta x), v = a) → measure x
  = ((x.length-2:Nat):Int)*a^2`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_EdgeCurvature_FlatAcceleration
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ec822822d8.V1 (delta_length sum_sq_eq_of_all_eq)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
`EdgeCurvature.FlatAcceleration.Goal` は、二階差分が定数 `a` の列について、
二乗エネルギーが `(長さ - 2) * a^2` で与えられることを述べる。

真偽確認: 等差列 `[0,1,2,3]`, `[0,2,4,6,8]`, `[1,3,5]`, `[5,5,5,5]` の
`EdgeCurvature.measure` はすべて 0（端点確認済み）。

証明の要点: `measure x` は `((delta (delta x)).map (·^2)).sum` なので、
仮定「全二階差分が a」から各項が `a^2` に等しいことを使って和を
`長さ(delta (delta x)) * a^2` に置き換え、`delta` の長さが毎回 1 減ることを
示して `x.length - 2` に一致させる。
-/



theorem sound_EdgeCurvature_FlatAcceleration : EdgeCurvature.FlatAcceleration.Goal := by
  intro x a h
  unfold EdgeCurvature.measure QuadraticVariation.measure
  let l : Series := delta (delta x)
  have hs : (l.map (fun v => v ^ 2)).sum = (l.length : Int) * a ^ 2 :=
    sum_sq_eq_of_all_eq l a (by simpa [l] using h)
  rw [hs]
  have hlen : l.length = x.length - 2 := by
    dsimp [l]
    rw [delta_length, delta_length]
    omega
  rw [hlen]

end TinylambOpt.ResearchProofs.Atlas.Goal_EdgeCurvature_FlatAcceleration
