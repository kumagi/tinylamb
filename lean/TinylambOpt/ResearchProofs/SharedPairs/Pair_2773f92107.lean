import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2773f92107
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem reorderNeighbors_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) :
    reorderNeighbors f := by
  intro pre a b suf hcomm
  have stepCtx : ∀ x y : List Nat,
      f.reference (pre ++ x ++ y ++ suf) =
        f.join (f.join (f.reference pre) (f.join (f.reference x) (f.reference y)))
          (f.reference suf) := by
    intro x y
    rw [show pre ++ x ++ y ++ suf = (pre ++ (x ++ y)) ++ suf by simp [List.append_assoc]]
    rw [← h, ← h, ← h]
  rw [stepCtx a b, stepCtx b a, hcomm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2773f92107
