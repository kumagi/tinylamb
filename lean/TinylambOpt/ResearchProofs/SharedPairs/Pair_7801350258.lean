import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7801350258
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

namespace V1
theorem stepBounded : ∀ q b, q < reader.states → reader.step q b < reader.states := by
  intro q b hq
  have hq4 : q < 4 := by simpa [reader] using hq
  simp [reader]
  by_cases h37 : b = 37
  · simp [h37]
  · by_cases hhex : (48 ≤ b ∧ b ≤ 57 ∨ 65 ≤ b ∧ b ≤ 70) ∨ 97 ≤ b ∧ b ≤ 102
    · by_cases hq12 : q = 1 ∨ q = 2
      · simp [h37, hhex, hq12]
        omega
      · simp [h37, hhex, hq12]
    · simp [h37, hhex]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7801350258
