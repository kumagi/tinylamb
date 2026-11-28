import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5125cdaef3
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem pack_length (w : Nat) (xs : List Nat) :
    (pack w xs).length = byteCount (xs.length * w) := by
  simp [pack, little]

theorem uleb_len_bound (n : Nat) : n < 128 ^ (uleb n).length := by
  induction n using Nat.strongRecOn with
  | ind n ih =>
      by_cases hn : n < 128
      · simp [uleb, hn]
      · rw [uleb]
        simp only [hn, ite_false, List.length_cons]
        have hlt : n / 128 < n := Nat.div_lt_self (by omega) (by decide)
        have ih' := ih (n / 128) hlt
        have hstep : n / 128 + 1 ≤ 128 ^ (uleb (n / 128)).length := Nat.succ_le_of_lt ih'
        have hmul := Nat.mul_le_mul_left 128 hstep
        rw [Nat.mul_add] at hmul
        simp only [Nat.mul_one] at hmul
        have hn' : n < 128 * (n / 128 + 1) := by
          have hm := Nat.mod_add_div n 128
          omega
        rw [Nat.pow_succ]
        omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5125cdaef3
