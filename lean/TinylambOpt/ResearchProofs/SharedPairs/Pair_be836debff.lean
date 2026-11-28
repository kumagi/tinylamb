import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_be836debff
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta

namespace V1
theorem filterMap_range_split {α : Type} (f : Nat → Option α) (m k : Nat) :
    (List.range (m+k)).filterMap f =
      (List.range m).filterMap f ++ (List.range k).filterMap (fun j => f (m+j)) := by
  rw [List.range_add, List.filterMap_append, List.filterMap_map]
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_be836debff
