import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ba70b75d1a

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `DictionaryFault.SparseOrDense` — `∀ (group fault : Nat), sparseOrDense (price group
  fault)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_DictionaryFault_SparseOrDense
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ba70b75d1a.V1 (choose_le covers_full_mem covers_singleton_mem pairwise_head?_le points_ne_of_ne)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.DictionaryFault


-- The head of the cost-sorted list of covers is a minimum-cost cover.

-- Two legal covers: one point per request, and one bounding extent.



theorem sound_SparseOrDense : DictionaryFault.SparseOrDense.Goal := by
  intro group fault xs hne
  let ks := points xs
  have hks_ne : ks ≠ [] := by simpa [ks] using points_ne_of_ne hne
  change cost (DictionaryFault.price group fault) (choose (DictionaryFault.price group fault) xs) ≤
    min ((ks.map (fun k => DictionaryFault.price group fault k k)).sum)
      (DictionaryFault.price group fault (ks.head?.getD 0) (ks.getLast?.getD 0))
  apply Nat.le_min.mpr
  constructor
  · have hle := choose_le (DictionaryFault.price group fault) xs (ks.map (fun k => (k, k)))
      (covers_singleton_mem ks)
    simp only [cost, List.map_map] at hle ⊢
    exact hle
  · have hle := choose_le (DictionaryFault.price group fault) xs
      [(ks.head?.getD 0, ks.getLast?.getD 0)] (covers_full_mem ks hks_ne)
    simpa [cost] using hle

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_DictionaryFault_SparseOrDense
