
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_15b03d0043

namespace V1
theorem log2_div_128 (n : Nat) (hn : 128 ≤ n) :
    Nat.log2 n = Nat.log2 (n / 128) + 7 := by
  let q := n / 128
  have hq : q ≠ 0 := by dsimp [q]; omega
  have hlow : 2 ^ (Nat.log2 q + 7) ≤ n := by
    rw [Nat.pow_add]
    change 2 ^ Nat.log2 q * 2 ^ 7 ≤ n
    rw [show (2 : Nat) ^ 7 = 128 by decide]
    have hqle : 2 ^ Nat.log2 q ≤ q := Nat.log2_self_le hq
    have hmul : q * 128 ≤ n := by dsimp [q]; exact Nat.div_mul_le_self n 128
    exact Nat.le_trans (Nat.mul_le_mul_right 128 hqle) hmul
  have hloglow : Nat.log2 q + 7 ≤ Nat.log2 n :=
    (Nat.le_log2 (by omega : n ≠ 0)).mpr hlow
  have hhigh : n < 2 ^ (Nat.log2 q + 8) := by
    have hqbound : q < 2 ^ (Nat.log2 q + 1) := Nat.lt_log2_self
    have hq1 : q + 1 ≤ 2 ^ (Nat.log2 q + 1) := Nat.succ_le_of_lt hqbound
    have hnlt : n < 128 * (q + 1) := by
      dsimp [q]
      simpa [Nat.mul_comm] using Nat.lt_mul_div_succ n (by decide : 0 < 128)
    have hmul : 128 * (q + 1) ≤ 128 * 2 ^ (Nat.log2 q + 1) := Nat.mul_le_mul_left 128 hq1
    have hp : 128 * 2 ^ (Nat.log2 q + 1) = 2 ^ (Nat.log2 q + 8) := by
      calc
        128 * 2 ^ (Nat.log2 q + 1) = 2 ^ 7 * 2 ^ (Nat.log2 q + 1) := by
          rw [show (128 : Nat) = 2 ^ 7 by decide]
        _ = 2 ^ (7 + (Nat.log2 q + 1)) := (Nat.pow_add 2 7 (Nat.log2 q + 1)).symm
        _ = 2 ^ (Nat.log2 q + 8) := by congr 1; omega
    exact Nat.lt_of_lt_of_le hnlt (by simpa [hp] using hmul)
  have hloghigh : Nat.log2 n < Nat.log2 q + 8 :=
    (Nat.log2_lt (by omega : n ≠ 0)).mpr (by simpa [q] using hhigh)
  change Nat.log2 n = Nat.log2 q + 7
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_15b03d0043
