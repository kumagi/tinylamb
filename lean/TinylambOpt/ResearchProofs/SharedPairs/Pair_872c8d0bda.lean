import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_872c8d0bda
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PagedTombstones

namespace V1
theorem survivor_bool (w n : Nat) (hw : 0 < w) (hlt : n < 2 * w) :
    ((n / w) % 2 == 0) = decide (n < w) := by
  by_cases hnw : n < w
  · simp [Nat.div_eq_of_lt hnw, hnw]
  · have hle : w ≤ n := Nat.le_of_not_gt hnw
    obtain ⟨m, hm⟩ := Nat.exists_eq_add_of_le hle
    have hm_lt : m < w := by omega
    have hdiv : (w + m) / w = 1 := by
      rw [Nat.add_comm]
      rw [show (m + w) / w = (m + w * 1) / w by rw [Nat.mul_one]]
      rw [Nat.add_mul_div_left m 1 hw, Nat.div_eq_of_lt hm_lt]
    rw [hm, hdiv]
    have hfalse : ¬ w + m < w := by omega
    simp [hfalse]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_872c8d0bda
