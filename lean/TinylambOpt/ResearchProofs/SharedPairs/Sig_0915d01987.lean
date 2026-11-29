import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0915d01987
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem uleb_bounds (n : Nat) : n < 128 ^ (uleb n).length := by
  induction n using Nat.strongRecOn with
  | ind n ih =>
      by_cases hlt : n < 128
      · rw [uleb]
        simp [hlt]
      · rw [uleb]
        simp [hlt]
        have hdivlt : n / 128 < n := Nat.div_lt_self (by omega) (by decide)
        have hd := ih (n / 128) hdivlt
        have hmod : n % 128 < 128 := Nat.mod_lt _ (by decide)
        have hmul : 128 * (n / 128) ≤ n := Nat.mul_div_le n 128
        rw [Nat.pow_succ']
        have hn : n = n % 128 + 128 * (n / 128) := (Nat.mod_add_div n 128).symm
        have hsum : n % 128 + 128 * (n / 128) < 128 * 128 ^ List.length (uleb (n / 128)) :=
          by omega
        omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0915d01987
