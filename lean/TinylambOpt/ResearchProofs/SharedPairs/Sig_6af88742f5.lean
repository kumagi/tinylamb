import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_6af88742f5

namespace V1
theorem max?_getD_cons (x : Nat) (xs : List Nat) :
    (x :: xs).max?.getD 0 = max x (xs.max?.getD 0) := by
  rw [List.max?_cons]
  cases h : xs.max? <;> simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_6af88742f5
