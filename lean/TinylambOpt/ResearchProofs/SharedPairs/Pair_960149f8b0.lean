import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence

namespace V1
theorem wrows (c : Config) :
    rows layout c = (List.range c.n).map (fun i : Nat => (i, c.base + c.step * (i % width c : Nat))) := by
  unfold rows
  simp [layout]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0
