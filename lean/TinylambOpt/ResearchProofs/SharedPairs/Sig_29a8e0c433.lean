import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_29a8e0c433
open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.Exchanges

namespace V1
theorem packets_zero (cap : Nat) (hc : 0 < cap) : packets cap 0 = 0 := by
  unfold packets
  have hlt : 0 + cap - 1 < cap := by omega
  exact Nat.div_eq_of_lt hlt

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_29a8e0c433
