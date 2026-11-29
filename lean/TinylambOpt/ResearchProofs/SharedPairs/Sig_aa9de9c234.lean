import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_aa9de9c234
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem filterMap_ite_none_some {α β : Type} (l : List α) (p : α → Bool) (f : α → β) :
    l.filterMap (fun x => if p x then none else some (f x)) = (l.filter (fun x => !p x)).map f := by
  induction l with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_aa9de9c234
