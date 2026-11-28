import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c2baff094b
open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Wavelet

namespace V1
theorem filter_take_length (p : Nat → Bool) (w : Nat) (xs : List Nat) :
    (xs.take w).filter p = (xs.filter p).take ((xs.take w).filter p).length := by
  induction xs generalizing w with
  | nil => simp
  | cons x xs ih =>
      cases w with
      | zero => simp
      | succ w =>
          cases hp : p x
          · simpa [hp, List.take_succ_cons] using ih w
          · simpa [hp, List.take_succ_cons] using congrArg (fun t => x :: t) (ih w)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c2baff094b
