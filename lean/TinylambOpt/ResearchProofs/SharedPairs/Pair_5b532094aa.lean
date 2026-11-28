import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5b532094aa
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct

namespace V1
abbrev B := bag

theorem mem_keys_of_mem_expand (a b : List Nat) (k : Nat) :
    k ∈ B.expand (a, b) → k ∈ B.keys (a, b) := by
  intro h
  change k ∈ a.flatMap (fun x => b.map (fun y => x + y)) at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨x, hxa, hkx⟩
  rw [List.mem_map] at hkx
  rcases hkx with ⟨y, hyb, hxy⟩
  change k ∈ a.eraseDups.flatMap (fun x => b.eraseDups.map (fun y => x + y))
  rw [List.mem_flatMap]
  refine ⟨x, ?_, ?_⟩
  · rw [List.mem_eraseDups]
    exact hxa
  · rw [List.mem_map]
    refine ⟨y, ?_, ?_⟩
    · rw [List.mem_eraseDups]
      exact hyb
    · omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5b532094aa
