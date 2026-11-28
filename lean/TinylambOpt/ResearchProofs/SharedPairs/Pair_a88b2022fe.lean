import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a88b2022fe
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

namespace V1
def sublists : List Nat → List (List Nat)
  | [] => [[]]
  | x :: xs => (sublists xs).flatMap (fun ys => [ys, x :: ys])

def smallBounds : List Bounds :=
  (List.range 5).flatMap fun lo =>
    ((List.range 5).filter fun hi => decide (lo ≤ hi)).map fun hi => ⟨lo, hi⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a88b2022fe
