import TinylambOpt.ResearchProofs.SharedPairs.Pair_4b3c0bfeb3
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_77d220dd35
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4b3c0bfeb3.V1 (cart_cons cart_singleton le_max0_of_mem le_max_of_mem max0_cons max0_le max0_nonneg max_mem_of_ne_nil min_le_of_mem min_mem_of_ne_nil)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem spread_nonneg (x : Series) : 0 ≤ spread x := by
  by_cases hx : x = []
  · simp [hx, spread]
  · have hm := min_mem_of_ne_nil hx
    have hle := le_max_of_mem hm
    unfold spread
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_77d220dd35
