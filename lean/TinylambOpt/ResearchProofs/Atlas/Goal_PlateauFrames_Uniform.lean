import TinylambOpt.ResearchProofs.SharedPairs.Pair_6eb15dfd95
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `PlateauFrames.Uniform` — `∀ n a, measure (repeated n a) = (choose2 (n+1):Int)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_Uniform
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6eb15dfd95.V1 (countP_prefixWindows count_take_eq matchesFirst_cons measure_cons prefixWindows range_flatMap_succ range_succ_cons take_all_ne windows_cons)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.PairAggregates (choose2)










private theorem choose2_step (n : Nat) :
    choose2 (n + 2) = choose2 (n + 1) + (n + 1) := by
  unfold choose2
  simp only [show n + 2 - 1 = n + 1 by omega, show n + 1 - 1 = n by omega]
  rw [show (n + 2) * (n + 1) = (n + 1) * n + 2 * (n + 1) by grind,
    Nat.mul_comm 2 (n + 1), Nat.add_mul_div_right _ _ (by decide)]

private theorem matchesFirst_replicate_succ (n : Nat) (a : Int) :
    matchesFirst (a :: List.replicate n a) = n + 1 := by
  simp [matchesFirst]

theorem sound_PlateauFrames_Uniform : PlateauFrames.Uniform.Goal := by
  intro n a
  induction n with
  | zero =>
      simp [PlateauFrames.measure, windows, repeated, choose2]
  | succ n ih =>
      change PlateauFrames.measure (a :: List.replicate n a) = (choose2 (n + 2) : Int)
      change PlateauFrames.measure (List.replicate n a) = (choose2 (n + 1) : Int) at ih
      rw [measure_cons, matchesFirst_replicate_succ, ih]
      rw [show choose2 (n + 2) = choose2 (n + 1) + (n + 1) by exact choose2_step n]
      omega

end TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_Uniform
