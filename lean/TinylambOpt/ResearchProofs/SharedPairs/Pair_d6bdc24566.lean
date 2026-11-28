
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d6bdc24566

namespace V1
theorem log2_eq_of_bounds (n k : Nat) (hn : n ≠ 0)
    (hlo : ¬ (n < 2 ^ k)) (hhi : n < 2 ^ (k + 1)) : Nat.log2 n = k := by
  rw [Nat.log2_eq_iff hn]
  exact ⟨by omega, hhi⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d6bdc24566
