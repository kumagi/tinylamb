import TinylambOpt.ResearchGoals.Compression.Predictors

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_fb81d4a42e
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem lag_take (n k : Nat) (h : List Int) (hk : k < n) :
    lag (h.take n) k = lag h k := by
  unfold lag
  rw [List.getElem?_take]
  simp [hk]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_fb81d4a42e
