import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b6767eacdb
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees

namespace V1
theorem count_expand_eq_mass (es : List (Nat × Nat)) (k : Nat) :
    (bag.expand es).count k = bag.mass es k := by
  induction es with
  | nil => simp [bag]
  | cons e es ih =>
      rcases e with ⟨a, b⟩
      by_cases ha : a == k <;> by_cases hb : b == k <;>
        simp [bag, List.count_cons, ha, hb] at ih ⊢ <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b6767eacdb
