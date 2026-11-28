import TinylambOpt.ResearchProofs.SharedPairs.Pair_d11eed273b
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e763b9c857
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d11eed273b.V1 (fromLittle_append_singleton lt_two_pow_width uleb_len_pos uleb_len_succ width_eq width_le_iff word_digit word_lt_pow word_shift)
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have h := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  omega

theorem readU_uleb_fuel (n fuel : Nat) (tail : Bytes) (hf : n < 128 ^ fuel) :
    readU (uleb n ++ tail) = some (n, tail) := by
  induction fuel generalizing n tail with
  | zero =>
      have hn : n = 0 := by omega
      subst hn
      simp [uleb, readU]
  | succ fuel ih =>
      by_cases hlt : n < 128
      · rw [uleb]
        simp [hlt, readU]
      · have hmod : 128 + n % 128 < 256 := by omega
        have hdiv : n / 128 < 128 ^ fuel := by
          rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)]
          simpa [Nat.pow_succ, Nat.mul_comm] using hf
        have hrec := ih (n / 128) tail hdiv
        rw [uleb]
        simp only [hlt, ite_false, List.cons_append, readU]
        have hnotlt : ¬ (128 + n % 128 < 128) := by omega
        simp only [hnotlt, ite_false, hmod, ite_true]
        rw [hrec]
        simp only [Option.map_some, Option.some.injEq]
        refine Prod.ext ?_ ?_
        · simp; omega
        · rfl

theorem readU_uleb (n : Nat) (tail : Bytes) : readU (uleb n ++ tail) = some (n, tail) := by
  have hf : n < 128 ^ (n + 1) := by
    have h2 : n < 128 ^ n := by
      calc n < 2 ^ n := Nat.lt_two_pow_self
        _ ≤ 128 ^ n := Nat.pow_le_pow_left (by omega) _
    calc n < 128 ^ n := h2
      _ ≤ 128 ^ n * 128 := Nat.le_mul_of_pos_right _ (by omega)
      _ = 128 ^ (n + 1) := by rw [Nat.pow_succ]
  exact readU_uleb_fuel n (n + 1) tail hf

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e763b9c857
