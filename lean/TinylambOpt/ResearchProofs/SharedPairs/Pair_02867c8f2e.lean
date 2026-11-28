import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_02867c8f2e
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_spec (n : Nat) (hn : n ≠ 0) :
    2 ^ (width n - 1) ≤ n ∧ n < 2 ^ width n := by
  unfold width
  simp [hn]
  have h := (Nat.log2_eq_iff hn).mp rfl
  constructor <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_02867c8f2e
