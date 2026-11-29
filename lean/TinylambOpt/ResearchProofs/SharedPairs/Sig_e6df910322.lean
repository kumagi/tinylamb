import TinylambOpt.ResearchProofs.SharedPairs.Pair_394aec10c2
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_27533cf33d
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e6df910322
open TinylambOpt.ResearchProofs.SharedPairs.Sig_27533cf33d.V1 (unzig_zig)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_394aec10c2.V1 (lt_two_pow_width ubytes_le_iff uleb_len_le_one uleb_len_pos uleb_len_succ width_eq width_le_iff)
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_mono {a b : Nat} (h : a ≤ b) : width a ≤ width b := by
  by_cases ha : a = 0
  · subst a
    simp [width]
  · have hb : b ≠ 0 := by omega
    exact (width_le_iff a (width b) ha).mpr
      (Nat.lt_of_le_of_lt h (lt_two_pow_width b))

theorem ubytes_mono {a b : Nat} (h : a ≤ b) : ubytes a ≤ ubytes b := by
  unfold ubytes
  have hw : width a ≤ width b := width_mono h
  exact Nat.max_le.mpr
    ⟨Nat.le_max_left _ _,
      Nat.le_trans (Nat.div_le_div_right (Nat.add_le_add_right hw 6)) (Nat.le_max_right _ _)⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e6df910322
