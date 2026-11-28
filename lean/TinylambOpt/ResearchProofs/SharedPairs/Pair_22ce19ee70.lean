import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_22ce19ee70
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod

namespace V1
theorem stepBounded : ∀ q b, q < reader.states → reader.step q b < reader.states := by
  intro q b hq
  by_cases h : (q = 7 ∨ b < 48) ∨ 57 < b
  · simp [reader, h]
  · simp [reader, h]
    have hm : (10 * q + b - 48) % 7 < 7 := Nat.mod_lt _ (by decide : 0 < 7)
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_22ce19ee70
