import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_79696c6de7
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem zipIdx_add {α : Type} (xs : List α) (n m : Nat) :
    xs.zipIdx (n + m) = (xs.zipIdx n).map (fun p => (p.1, p.2 + m)) := by
  induction xs generalizing n m with
  | nil => simp
  | cons x xs ih =>
      simp only [List.zipIdx_cons]
      congr 1
      rw [show n + m + 1 = n + 1 + m by omega]
      exact ih (n + 1) m

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_79696c6de7
