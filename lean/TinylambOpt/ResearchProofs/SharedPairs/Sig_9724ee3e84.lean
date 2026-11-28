import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9724ee3e84
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem power_zero (t : Table) : power 0 t = List.range t.length := by
  rw [power.eq_1 0 t]
  simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9724ee3e84
