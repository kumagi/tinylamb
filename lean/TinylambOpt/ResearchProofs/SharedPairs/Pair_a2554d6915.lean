import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a2554d6915
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem sum_filter_compl {α : Type} (f : α → Bool) (l : List α) (g : α → Int) :
    ((l.filter f).map g).sum + ((l.filter (fun x => ! f x)).map g).sum = (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : f x <;> simp [h, ih] <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a2554d6915
