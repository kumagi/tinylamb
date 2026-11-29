import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_3a8523c762
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem flatten_replicate_sum (n : Nat) (x : Series) :
    ((List.replicate n x).flatten).sum = (n : Int) * x.sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.replicate_succ, List.flatten_cons, List.sum_append, ih]
      grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_3a8523c762
