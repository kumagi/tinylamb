import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `DictionaryFault.LatencyCap` — `∀ (group fault : Nat), latencyCap (price group
  fault)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_DictionaryFault_LatencyCap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6888c1ff62.V1 (capped_relax)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault

-- truth probe on small inputs
#eval (List.range 5).all (fun group =>
  (List.range 5).all (fun fault =>
    ([[], [0], [0,4,4,20], [3,1,7,2,9], [5,2,5,2,5]] : List (List Nat)).all (fun xs =>
      (List.range 8).all (fun a =>
        (List.range 8).all (fun b =>
          if a ≤ b then
            match bestCapped (price group fault) xs a with
            | none => true
            | some n => match bestCapped (price group fault) xs b with
              | none => false
              | some m => m ≤ n
          else true)))))

/-- Relaxing the extent cap only enlarges the set of admissible plans, so the
    minimum cost cannot increase. This holds for every price function. -/

theorem sound_LatencyCap : DictionaryFault.LatencyCap.Goal := by
  intro group fault xs a b n hab hcap
  exact capped_relax (price group fault) xs hab hcap

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_DictionaryFault_LatencyCap
