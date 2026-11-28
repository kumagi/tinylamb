import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_933b2f1549
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.LineBoundary

namespace V1
theorem stepBounded : ∀ q b, q < reader.states → reader.step q b < reader.states := by
  intro q b hq
  by_cases h13 : b = 13 <;> by_cases h10 : b = 10 <;>
    by_cases hq1 : q = 1 <;> simp [reader, h13, h10, hq1]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_933b2f1549
