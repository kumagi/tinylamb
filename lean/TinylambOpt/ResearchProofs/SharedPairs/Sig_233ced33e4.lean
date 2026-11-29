import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_233ced33e4
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_compile_length gs_length_expand gs_power_length gs_sum_replicate_nat)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

namespace V1
theorem escape_closed : GsClosed reader := by
  intro q b hq
  dsimp [reader] at hq ⊢
  by_cases h37 : b == 37
  · simp [h37]
  · simp [h37]
    split
    · split <;> omega
    · omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_233ced33e4
