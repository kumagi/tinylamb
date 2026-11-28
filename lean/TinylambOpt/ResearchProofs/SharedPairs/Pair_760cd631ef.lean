import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_760cd631ef
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem decide_toNat_eq (P : Prop) [Decidable P] : (decide P).toNat = if P then 1 else 0 := by
  by_cases h : P <;> simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_760cd631ef
