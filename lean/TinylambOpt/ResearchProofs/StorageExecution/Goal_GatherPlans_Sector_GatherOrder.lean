import TinylambOpt.ResearchProofs.SharedPairs.Pair_22d2103a97
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `Sector.GatherOrder` — `∀ (shift startup : Nat), gatherOrder (price shift startup)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_Sector_GatherOrder
open TinylambOpt.ResearchProofs.SharedPairs.Pair_22d2103a97.V1 (choose_covers choose_mem covers_cover covers_endpoints covers_head covers_nil_iff covers_nonempty flat lookup_eq_of_mem mem_flat_of_extent mem_tagged_of_flat points_sorted tagged_value)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector














theorem sound_GatherOrder : Sector.GatherOrder.Goal := by
  intro shift startup xs src
  apply List.map_congr_left
  intro i hi
  obtain ⟨a, b, he, hlo, hhi⟩ := choose_covers (price shift startup) xs i hi
  have hflat : i ∈ flat (choose (price shift startup) xs) :=
    mem_flat_of_extent he hlo hhi
  have htagged : (i, src i) ∈ tagged (choose (price shift startup) xs) src :=
    mem_tagged_of_flat hflat
  apply lookup_eq_of_mem
  · intro p hp hpi
    rw [← hpi]
    exact tagged_value hp
  · exact htagged

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_Sector_GatherOrder
