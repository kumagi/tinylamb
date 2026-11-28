import TinylambOpt.ResearchProofs.SharedPairs.Pair_b2d6c54e76
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `StripedWorkers.TwoRequests` — `∀ (stripe workers : Nat), twoRequests (price stripe
  workers)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_StripedWorkers_TwoRequests
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b2d6c54e76.V1 (covers_pair points_pair)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers



theorem sound_TwoRequests : StripedWorkers.TwoRequests.Goal := by
  intro stripe workers x y hxy
  have hpts : points [x,y] = [x,y] := points_pair x y hxy
  have hcov : covers [x,y] = [[(x,x),(y,y)], [(x,y)]] := covers_pair x y
  let a := price stripe workers x x + price stripe workers y y
  let b := price stripe workers x y
  by_cases hle : a ≤ b
  · simp [choose, hpts, hcov, cost, a, b, hle, Nat.min_eq_left hle]
  · have hge : b ≤ a := Nat.le_of_not_ge hle
    simp [choose, hpts, hcov, cost, a, b, hle, Nat.min_eq_right hge]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_StripedWorkers_TwoRequests
