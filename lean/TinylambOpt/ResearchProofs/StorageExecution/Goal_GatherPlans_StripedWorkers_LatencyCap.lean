import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `StripedWorkers.LatencyCap` — `∀ (stripe workers : Nat), latencyCap (price stripe
  workers)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_StripedWorkers_LatencyCap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62.V1 (capped_relax)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers

-- truth probe on small inputs
#eval (List.range 4).all (fun stripe =>
  (List.range 4).all (fun workers =>
    ([[], [0], [0,4,4,20], [3,1,7,2,9], [5,2,5,2,5]] : List (List Nat)).all (fun xs =>
      (List.range 8).all (fun a =>
        (List.range 8).all (fun b =>
          if a ≤ b then
            match bestCapped (price stripe workers) xs a with
            | none => true
            | some n => match bestCapped (price stripe workers) xs b with
              | none => false
              | some m => m ≤ n
          else true)))))

/-- Relaxing the extent cap only enlarges the set of admissible plans, so the
    minimum cost cannot increase. This holds for every price function. -/

theorem sound_LatencyCap : StripedWorkers.LatencyCap.Goal := by
  intro stripe workers xs a b n hab hcap
  exact capped_relax (price stripe workers) xs hab hcap

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_StripedWorkers_LatencyCap
