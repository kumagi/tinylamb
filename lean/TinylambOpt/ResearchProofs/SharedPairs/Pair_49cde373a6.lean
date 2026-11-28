import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_49cde373a6
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.QuotedField

namespace V1
theorem stepBounded : ∀ q b, q < reader.states → reader.step q b < reader.states := by
  intro q b hq
  have hq2 : q < 2 := by simpa [reader] using hq
  by_cases hb : b = 34
  · simp [reader, hb]
    omega
  · simpa [reader, hb] using hq2

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_49cde373a6
