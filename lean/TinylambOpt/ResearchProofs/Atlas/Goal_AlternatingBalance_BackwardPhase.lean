import TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `AlternatingBalance.BackwardPhase` — `∀ x, measure x.reverse =
  (-1:Int)^(x.length-1)*measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_BackwardPhase
open TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c.V1 (alt_shift)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons measure_alt neg_one_pow_succ)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance

/-! Brute-force sanity check: all series of length <= 4 over [-2, 2]. -/
#eval do
  let vals : List Int := [-2, -1, 0, 1, 2]
  let rec lists : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => lists n ++ vals.flatMap (fun a => (lists n).map (fun xs => a :: xs))
  pure ((lists 4).filter (fun x : Series =>
    measure x.reverse != (-1 : Int) ^ (x.length - 1) * measure x) |>.length)

/-! #### Alternating (parity-weighted) sum helpers -/





private theorem neg_one_pow_succ' (n : Nat) : (-1 : Int) ^ (1 + n) = -((-1 : Int) ^ n) := by
  rw [show 1 + n = n + 1 by omega, neg_one_pow_succ]


private theorem alt_one (x : Series) : alt 1 x = -alt 0 x := by
  rw [alt_shift 1]
  simp


/-! Reversing shifts the phase by one: `alt 0 x.reverse = -((-1)^length * alt 0 x)`.
    Keeping this form avoids reasoning about truncated natural subtraction. -/
private theorem alt_reverse_neg (x : Series) :
    alt 0 x.reverse = -((-1 : Int) ^ x.length * alt 0 x) := by
  have hrev : alt 1 x.reverse = (-1 : Int) ^ x.length * alt 0 x := by
    induction x with
    | nil => simp [alt]
    | cons a xs ih =>
        rw [List.reverse_cons, alt_append]
        rw [List.length_reverse]
        rw [ih, alt_cons, alt_cons, alt_one xs]
        simp [alt, neg_one_pow_succ, neg_one_pow_succ']
        grind
  calc
    alt 0 x.reverse = -alt 1 x.reverse := by
      rw [alt_one]
      simp
    _ = -((-1 : Int) ^ x.length * alt 0 x) := by rw [hrev]

theorem sound_AlternatingBalance_BackwardPhase : AlternatingBalance.BackwardPhase.Goal := by
  intro x
  rw [measure_alt, measure_alt]
  cases x with
  | nil => simp [alt]
  | cons a xs =>
      rw [alt_reverse_neg]
      simp only [List.length_cons, Nat.add_sub_cancel]
      rw [neg_one_pow_succ]
      grind

end TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_BackwardPhase
