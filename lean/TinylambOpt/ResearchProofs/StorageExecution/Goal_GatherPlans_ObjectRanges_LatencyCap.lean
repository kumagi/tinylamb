import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `ObjectRanges.LatencyCap` — `∀ (unit fee : Nat), latencyCap (price unit fee)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_ObjectRanges_LatencyCap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62.V1 (capped_relax)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.ObjectRanges

-- truth probe on small inputs
#eval (List.range 5).all (fun unit =>
  (List.range 5).all (fun fee =>
    ([[], [0], [0,4,4,20], [3,1,7,2,9], [5,2,5,2,5]] : List (List Nat)).all (fun xs =>
      (List.range 8).all (fun a =>
        (List.range 8).all (fun b =>
          if a ≤ b then
            match bestCapped (price unit fee) xs a with
            | none => true
            | some n => match bestCapped (price unit fee) xs b with
              | none => false
              | some m => m ≤ n
          else true)))))

/-- Relaxing the extent cap only enlarges the set of admissible plans, so the
    minimum cost cannot increase. This holds for every price function. -/

theorem sound_LatencyCap : ObjectRanges.LatencyCap.Goal := by
  intro unit fee xs a b n hab hcap
  exact capped_relax (price unit fee) xs hab hcap

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_ObjectRanges_LatencyCap
