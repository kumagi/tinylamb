import TinylambOpt.ResearchProofs.SharedPairs.Pair_9fbd45fc0c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `PlateauFrames.TieFence` — `∀ x, measure x ≤ size x + TiePairs.measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_TieFence
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9fbd45fc0c.V1 (measure_cons tieCount_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V2 (beq_comm_int countP_map_comp)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (count_range_takeWhile flatMap_map leadCount leadCount_le_count measure_nil pairs_cons tieCount windows_cons_prefix zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.PlateauFrames














theorem sound_PlateauFrames_TieFence : PlateauFrames.TieFence.Goal := by
  intro x
  induction x with
  | nil => simp [measure_nil, size, TiePairs.measure]
  | cons a xs ih =>
      rw [measure_cons]
      dsimp [size, TiePairs.measure] at ih ⊢
      change measure xs ≤ (xs.length : Int) + (tieCount xs : Int) at ih
      change (1 : Int) + (leadCount a xs : Int) + measure xs ≤
        (xs.length : Int) + 1 + (tieCount (a :: xs) : Int)
      rw [tieCount_cons]
      have hlead : (leadCount a xs : Int) ≤ (xs.countP (fun b => b == a) : Int) := by
        exact_mod_cast leadCount_le_count a xs
      push_cast
      omega

end TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_TieFence
