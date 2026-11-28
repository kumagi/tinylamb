import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c0ea36e236
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem length_filterMap_eq_count_isSome {α : Type} (f : Nat → Option α) (n : Nat) :
    ((List.range n).filterMap f).length = (List.range n).countP (fun i => (f i).isSome) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filterMap_append, List.countP_append]
      cases hfn : f n <;> simp [hfn, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c0ea36e236
