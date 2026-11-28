import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals

namespace V1
abbrev B := bag

theorem mem_keys_of_mem_expand (xs ds : List Nat) (k : Nat) :
    k ∈ B.expand (xs, ds) → k ∈ B.keys (xs, ds) := by
  intro h
  change k ∈ (xs.zipIdx.filter (fun e => !(ds.contains e.2))).map Prod.fst at h
  rw [List.mem_map] at h
  rcases h with ⟨e, he, rfl⟩
  change e.1 ∈ xs
  have hezip : e ∈ xs.zipIdx := (List.mem_filter.mp he).1
  rw [← List.zipIdx_map_fst 0 xs]
  exact List.mem_map.mpr ⟨e, hezip, rfl⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775
