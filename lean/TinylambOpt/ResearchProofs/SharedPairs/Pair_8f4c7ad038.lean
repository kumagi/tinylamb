import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8f4c7ad038
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_mono {n m : Nat} (h : n ≤ m) : width n ≤ width m := by
  unfold width
  split <;> split <;> rename_i hn hm <;> simp_all
  · -- n != 0, m != 0
    have hn0 : n ≠ 0 := by intro h0; simp [h0] at hn
    have hm0 : m ≠ 0 := by intro h0; subst h0; omega
    have hpow : 2 ^ n.log2 ≤ n := (Nat.le_log2 hn0).mp (Nat.le_refl _)
    have hpow2 : 2 ^ n.log2 ≤ m := Nat.le_trans hpow h
    have hle : n.log2 ≤ m.log2 := (Nat.le_log2 hm0).mpr hpow2
    omega

theorem ubytes_mono {n m : Nat} (h : n ≤ m) : ubytes n ≤ ubytes m := by
  unfold ubytes
  have hw := width_mono h
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8f4c7ad038
