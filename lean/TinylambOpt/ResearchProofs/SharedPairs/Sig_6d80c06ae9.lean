import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_6d80c06ae9
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem zipIdx_append {α : Type} (xs ys : List α) (n : Nat) :
    (xs ++ ys).zipIdx n = xs.zipIdx n ++ ys.zipIdx (n + xs.length) := by
  induction xs generalizing n with
  | nil => simp
  | cons a as ih =>
      simp only [List.cons_append, List.zipIdx_cons, List.length_cons, ih]
      congr 1
      ac_rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_6d80c06ae9
