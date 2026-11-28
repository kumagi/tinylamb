import TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2b8349b28b
open TinylambOpt.ResearchProofs.SharedPairs.Pair_06d4f35e1d.V1 (count_succ decoder_all hiCount rank_bound)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

namespace V1
theorem fromLittle_append (xs : List Nat) (b : Nat) :
    fromLittle (xs ++ [b]) = fromLittle xs + 256 ^ xs.length * b := by
  induction xs with
  | nil => simp [fromLittle]
  | cons x xs ih =>
    simp only [List.cons_append, fromLittle, List.length_cons]
    rw [ih, Nat.pow_succ, Nat.mul_add, Nat.mul_assoc, Nat.mul_comm,
      Nat.mul_left_comm]
    omega

theorem fromLittle_little (n k : Nat) : fromLittle (little n k) = n % 256 ^ k := by
  induction k with
  | zero => simp [little, fromLittle, Nat.mod_one]
  | succ k ih =>
    have hsplit : little n (k + 1) =
        little n k ++ [(n / 256 ^ k) % 256] := by
      simp [little, List.range_succ]
    rw [hsplit, fromLittle_append, ih]
    have hlen : (little n k).length = k := by simp [little]
    rw [hlen, Nat.pow_succ]
    exact (Nat.mod_mul).symm

theorem get_pack_singleton (w r : Nat) (hw : r < 2 ^ w) :
    TinylambOpt.ResearchGoals.Compression.Wire.get
      (TinylambOpt.ResearchGoals.Compression.Wire.pack w [r]) w 0 = r := by
  have hword : TinylambOpt.ResearchGoals.Compression.Wire.word w [r] = r % 2 ^ w := by
    simp [TinylambOpt.ResearchGoals.Compression.Wire.word]
  have hb : w ≤ 8 * byteCount w := by simp only [byteCount]; omega
  have hpow : 256 ^ byteCount w = 2 ^ (8 * byteCount w) := by
    rw [show (256 : Nat) = 2 ^ 8 from rfl, ← Nat.pow_mul]
  have hraw : fromLittle
      (little (r % 2 ^ w) (byteCount w)) = r := by
    rw [fromLittle_little]
    have hmod : (r % 2 ^ w) % 256 ^ byteCount w = r % 2 ^ w := by
      rw [hpow]
      exact Nat.mod_eq_of_lt
        (Nat.lt_of_lt_of_le (Nat.mod_lt r (Nat.pow_pos (by decide)))
          (Nat.pow_le_pow_right (by decide) hb))
    rw [hmod, Nat.mod_eq_of_lt hw]
  have hfrom : fromLittle
      (TinylambOpt.ResearchGoals.Compression.Wire.pack w [r]) = r := by
    simpa [TinylambOpt.ResearchGoals.Compression.Wire.pack,
      TinylambOpt.ResearchGoals.Compression.Wire.word] using hraw
  simp only [TinylambOpt.ResearchGoals.Compression.Wire.get, hfrom,
    Nat.zero_mul, Nat.pow_zero, Nat.div_one, Nat.mod_eq_of_lt hw]

theorem width_lt (n : Nat) : n < 2 ^ width n := by
  simp only [width]
  split
  · rename_i h; simp at h; subst h; decide
  · rename_i h
    have hn : 0 < n := Nat.pos_of_ne_zero (by simpa using h)
    exact Nat.lt_log2_self

theorem codeBits_bound (m : Machine) (n q r : Nat) (hr : r < count m n q) :
    r < 2 ^ codeBits m n q := by
  simp only [codeBits]
  have hlt : count m n q - 1 < 2 ^ width (count m n q - 1) := width_lt _
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2b8349b28b
