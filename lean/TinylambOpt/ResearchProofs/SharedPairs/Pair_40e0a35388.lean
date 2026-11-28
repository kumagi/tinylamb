import TinylambOpt.ResearchProofs.SharedPairs.Pair_5a76e47462
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4dec190d36
import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_40e0a35388
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5a76e47462.V1 (atByte_little file_testBit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4dec190d36.V1 (tile_nonoverlap)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes mod_two_mul mod_two_pow_succ)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.TileTranspose

namespace V1
theorem sum_testBit_eq_mod (x w : Nat) :
    ((List.range w).map (fun b => if x.testBit b then 2 ^ b else 0)).sum = x % 2 ^ w := by
  induction w with
  | zero => simp [Nat.mod_one]
  | succ w ih =>
      rw [List.range_succ, List.map_append, List.map_cons, List.map_nil, List.sum_append,
        List.sum_cons, List.sum_nil, Nat.add_zero, ih]
      have hdiv : x / 2 ^ w % 2 = if x.testBit w then 1 else 0 := by
        rw [Nat.testBit_eq_decide_div_mod_eq]
        by_cases h : x / 2 ^ w % 2 = 1
        · simp [h]
        · have h0 : x / 2 ^ w % 2 = 0 := by omega
          simp [h0, h]
      rw [mod_two_pow_succ, hdiv]
      by_cases h : x.testBit w <;> simp [h]

theorem tile_bound : ∀ n w i b, i < n → b < w →
    layout.bit n w i b < 8 * byteCount (layout.capacity n w) := by
  intro n w i b hi hb
  have hw : 0 < w := by omega
  have hm : i % 8 < 8 := Nat.mod_lt i (by decide)
  have h4 : b * 8 + i % 8 < 8 * w := by omega
  have ht1 : i / 8 + 1 ≤ (n + 7) / 8 := by omega
  have hq : (i / 8 + 1) * 8 * w ≤ ((n + 7) / 8) * 8 * w := by
    exact Nat.mul_le_mul_right w (Nat.mul_le_mul_right 8 ht1)
  have hsum : layout.bit n w i b < (i / 8 + 1) * 8 * w := by
    simp only [layout]
    rw [show (i / 8 + 1) * 8 * w = (i / 8) * 8 * w + 8 * w by
      simp [Nat.add_mul, Nat.mul_add, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]]
    omega
  have hcap : ((n + 7) / 8) * 8 * w = layout.capacity n w := by
    simp [layout, align]
  have hbitcap : layout.bit n w i b < layout.capacity n w := by
    rw [← hcap]
    exact Nat.lt_of_lt_of_le hsum hq
  have hcap_le : layout.capacity n w ≤ 8 * byteCount (layout.capacity n w) := by
    unfold byteCount
    omega
  exact Nat.lt_of_lt_of_le hbitcap hcap_le

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_40e0a35388
