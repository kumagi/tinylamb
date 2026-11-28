import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_c0b50d9418
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem sum_eq_zero_of_all_zero (l : List Nat) (h : ∀ x ∈ l, x = 0) : l.sum = 0 := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.sum_cons]
      rw [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_c0b50d9418
