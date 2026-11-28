import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0a41a92565
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

namespace V1
theorem stepBounded : ∀ q b, q < reader.states → reader.step q b < reader.states := by
  intro q b hq
  by_cases hq0 : q = 0
  · subst q
    by_cases hb : b = 0 <;> simp [reader, hb]
  · have hqpos : 0 < q := Nat.pos_of_ne_zero hq0
    simp [reader, hq0]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0a41a92565
