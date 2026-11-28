import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_07b9664889
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.RunTransitions

namespace V1
def edgeBridge (x y : Series) : List (Int × Int) :=
  (x.getLast?.bind (fun a => y.head?.map (fun b => (a, b)))).toList

theorem bridge_countP_eq_seam (x y : Series) :
    ((edgeBridge x y).countP (fun (a, b) => a != b) : Int) =
      seam x y (fun a b => if a == b then 0 else 1) := by
  simp only [edgeBridge, seam]
  cases hxa : x.getLast? with
  | none => simp
  | some a =>
      cases hyb : y.head? with
      | none => simp
      | some b =>
          by_cases hab : a = b <;> simp [hab]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_07b9664889
