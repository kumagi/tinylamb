import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f312251891
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (filterMap_some_eq_map)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem range_filterMap_all {α : Type} (n : Nat) (f : Nat → Option α) (g : Nat → α)
    (h : ∀ i, i < n → f i = some (g i)) :
    (List.range n).filterMap f = (List.range n).map g := by
  rw [← filterMap_some_eq_map (List.range n) g]
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ]
      simp only [List.filterMap_append]
      rw [ih (fun i hi => h i (by omega))]
      simp [h n (by omega)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f312251891
