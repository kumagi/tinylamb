import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b552bc9c55
open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Lcp

namespace V1
theorem common_le_right (a b : Word) : common a b ≤ b.length := by
  cases a with
  | nil => simp [common]
  | cons x xs =>
      cases b with
      | nil => simp [common]
      | cons y ys =>
          by_cases h : x == y
          · simp [common, h]
            have ih := common_le_right xs ys
            omega
          · simp [common, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b552bc9c55
