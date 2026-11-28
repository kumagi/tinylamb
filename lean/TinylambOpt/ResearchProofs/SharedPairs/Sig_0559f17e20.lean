import TinylambOpt.ResearchProofs.SharedPairs.Pair_a60278467b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7b50106d84
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0559f17e20
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a60278467b.V1 (chosen_le_raw fixed_len little_len lt_two_pow_width ubytes_mono uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ width_eq width_le_iff width_mono)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7b50106d84.V1 (exists_good mod_succ_of_lt mod_zero_of_pred pageLimit_succ_of_mod parts_sum_length)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem ubytes_le_iff (n k : Nat) (hk : 0 < k) : ubytes n ≤ k ↔ n < 128 ^ k := by
  unfold ubytes
  constructor
  · intro h
    have hw7 : (width n + 6) / 7 ≤ k := (Nat.max_le.mp h).2
    have hw : width n ≤ 7 * k := by
      have hh := (Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)).mp hw7
      omega
    calc n < 2 ^ width n := lt_two_pow_width n
      _ ≤ 2 ^ (7 * k) := Nat.pow_le_pow_right (by decide : 0 < 2) hw
      _ = 128 ^ k := by
        have h128 : (128 : Nat) = 2 ^ 7 := by decide
        rw [h128, ← Nat.pow_mul]
  · intro h
    apply Nat.max_le.mpr
    constructor
    · omega
    · have hw : width n ≤ 7 * k := by
        by_cases hn : n = 0
        · subst hn
          simp [width]
        · have hlt : n < 2 ^ (7 * k) := by
            have h128 : (128 : Nat) = 2 ^ 7 := by decide
            rw [h128, ← Nat.pow_mul] at h
            exact h
          exact (width_le_iff n (7 * k) hn).mpr hlt
      rw [Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)]
      omega

theorem uleb_len_le_ubytes (n : Nat) : (uleb n).length ≤ ubytes n := by
  have hubpos : 0 < ubytes n := by unfold ubytes; omega
  obtain ⟨j, hj⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hubpos)
  rw [hj]
  exact (uleb_len_le_succ n j).mpr ((ubytes_le_iff n (j + 1) (by omega)).mp (by omega))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0559f17e20
