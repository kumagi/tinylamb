import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_da66cf90ad
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Couplings

namespace V1
def pc : List Int → List Int → Nat
  | [], _ => 0
  | _ :: _, [] => 0
  | x :: xs, y :: ys => (x - y).natAbs + pc xs ys

theorem pc_eq_zip (xs ys : List Int) :
    pc xs ys = ((xs.zip ys).map (fun p => (p.1 - p.2).natAbs)).sum := by
  induction xs generalizing ys with
  | nil => simp [pc]
  | cons x xs ih =>
      cases ys with
      | nil => simp [pc]
      | cons y ys => simp [pc, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_da66cf90ad
