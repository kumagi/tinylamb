import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac92455f2
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown

namespace V1
theorem max_sub' (a b c : Nat) : max a b - c = max (a - c) (b - c) := by omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac92455f2
