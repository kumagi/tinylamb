import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_fbc35bfe13
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

namespace V1
def smallBounds : List Bounds :=
  (List.range 4).flatMap fun lo =>
    ((List.range 4).filter (fun hi => decide (lo ≤ hi))).map fun hi => ⟨lo, hi⟩

def singletonPages : List (List (Option Row)) :=
  [none, some (0, 0), some (3, 1), some (1, 3), some (2, 2)].map fun r => [r]

def smallPages : List (List (Option Row)) :=
  [[]] ++ singletonPages ++ [[some (3, 1), none, some (1, 2)]]

def coversB (p : List (Option Row)) (a b : Bounds) : Bool :=
  p.all fun r =>
    match r with
    | none => true
    | some (x, y) =>
        decide (a.lo ≤ x) && decide (x ≤ a.hi) &&
          decide (b.lo ≤ y) && decide (y ≤ b.hi)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_fbc35bfe13
