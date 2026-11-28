import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_aad7d2ef68
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
theorem range'_eq_range (n : Nat) : List.range' 0 n = List.range n := by
  rw [List.range'_eq_map_range]
  simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_aad7d2ef68
