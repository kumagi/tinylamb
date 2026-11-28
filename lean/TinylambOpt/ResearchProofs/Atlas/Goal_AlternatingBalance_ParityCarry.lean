import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `AlternatingBalance.ParityCarry` — `∀ x y, measure (x++y) = measure x +
  (-1:Int)^x.length*measure y`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_ParityCarry
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons alt_shift measure_alt neg_one_pow_succ)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance

/-! Brute-force sanity check: all series of length ≤ 3 over [-2, 2]. -/
#eval do
  let vals : List Int := [-2, -1, 0, 1, 2]
  let rec lists : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => lists n ++ vals.flatMap (fun a => (lists n).map (fun xs => a :: xs))
  let ls := lists 3
  pure ((ls.flatMap (fun x => ls.map (fun y => (x, y)))).filter (fun (x, y) =>
    measure (x ++ y) != measure x + (-1 : Int) ^ x.length * measure y) |>.length)

/-! #### Alternating (parity-weighted) sum helpers -/







theorem sound_AlternatingBalance_ParityCarry : AlternatingBalance.ParityCarry.Goal := by
  intro x y
  rw [measure_alt, measure_alt, measure_alt]
  rw [alt_append]
  simp only [Nat.zero_add]
  rw [alt_shift (x.length) y]

end TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_ParityCarry
