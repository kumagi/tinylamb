import TinylambOpt.ResearchProofs.SharedPairs.Pair_7aec5e2224
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_32c8a3578f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7aec5e2224.V1 (bits_sum bits_sum_lt bits_sum_testBit foldPaint_testBit_true paintBits paintBits_testBit_true)
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have hm := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  have hd := Nat.mod_add_div (bits + 7) 8
  omega

theorem atByte_little (m k j : Nat) (hj : j < k) :
    atByte (little m k) j = (m / 256^j) % 256 := by
  simp [atByte, little, hj]

theorem byte_testBit_little (m k p : Nat) (hk : p/8 < k) :
    (atByte (little m k) (p/8)).testBit (p%8) = m.testBit p := by
  rw [atByte_little m k (p/8) hk]
  have h256 : (256 : Nat) = 2^8 := by decide
  rw [h256, ← Nat.pow_mul]
  have hr : p % 8 < 8 := Nat.mod_lt _ (by decide : 0 < 8)
  simp only [Nat.testBit_mod_two_pow, decide_true, Bool.true_and]
  rw [← Nat.testBit_add]
  simp [hr]
  rw [Nat.mod_add_div]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_32c8a3578f
