import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `TieredPrefetch.LatencyCap` — `∀ (limit spill : Nat), latencyCap (price limit spill)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TieredPrefetch_LatencyCap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62.V1 (capped_relax)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch

-- truth probe on small inputs
#eval (List.range 4).all (fun limit =>
  (List.range 4).all (fun spill =>
    ([[], [0], [0,4,4,20], [3,1,7,2,9], [5,2,5,2,5]] : List (List Nat)).all (fun xs =>
      (List.range 8).all (fun a =>
        (List.range 8).all (fun b =>
          if a ≤ b then
            match bestCapped (price limit spill) xs a with
            | none => true
            | some n => match bestCapped (price limit spill) xs b with
              | none => false
              | some m => m ≤ n
          else true)))))

/-- Relaxing the extent cap only enlarges the set of admissible plans, so the
    minimum cost cannot increase. This holds for every price function. -/

theorem sound_LatencyCap : TieredPrefetch.LatencyCap.Goal := by
  intro limit spill xs a b n hab hcap
  exact capped_relax (price limit spill) xs hab hcap

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TieredPrefetch_LatencyCap
