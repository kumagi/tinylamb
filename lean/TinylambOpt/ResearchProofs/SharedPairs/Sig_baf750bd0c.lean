import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_baf750bd0c
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem range_map_succ {α : Type} (n : Nat) (f : Nat → α) :
    (List.range (n + 1)).map f = f 0 :: (List.range n).map (fun i => f (i + 1)) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [show n.succ + 1 = (n + 1).succ by omega, List.range_succ, List.map_append, ih]
      simp [List.range_succ]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_baf750bd0c
