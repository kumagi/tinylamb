import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2b65965bc7
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

namespace V1
theorem isNone_bind_some {α β : Type} (o : Option α) (f : α → β) :
    (o.bind (fun x => some (f x))).isNone = o.isNone := by
  cases o <;> simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2b65965bc7
