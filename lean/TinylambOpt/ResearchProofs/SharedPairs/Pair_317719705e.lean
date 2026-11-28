import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_317719705e
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
theorem common_le (prev s : Symbol) : common prev s ≤ s.length := by
  induction prev generalizing s with
  | nil =>
      show 0 ≤ s.length
      exact Nat.zero_le _
  | cons x ps ih =>
      cases s with
      | nil =>
          show 0 ≤ 0
          exact Nat.le_refl _
      | cons y ss =>
          show (if x == y then 1 + common ps ss else 0) ≤ ss.length + 1
          by_cases hxy : x == y
          · rw [if_pos hxy]
            have := ih ss
            omega
          · rw [if_neg hxy]
            omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_317719705e
