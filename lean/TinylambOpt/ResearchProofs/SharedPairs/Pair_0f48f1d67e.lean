import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0f48f1d67e
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem atByte_little (n k j : Nat) (hj : j < k) :
    atByte (little n k) j = (n / 256 ^ j) % 256 := by
  unfold atByte little
  have hj' : j < ((List.range k).map (fun i => (n / 256 ^ i) % 256)).length := by
    simp [List.length_map, List.length_range, hj]
  rw [List.getElem?_eq_getElem hj']
  simp

theorem little_byte_bit (v k j r : Nat) (hj : j < k) (hr : r < 8) :
    (atByte (little v k) j).testBit r = v.testBit (r + 8 * j) := by
  rw [atByte_little v k j hj]
  have h256 : 256 = 2 ^ 8 := by decide
  have hpow : 256 ^ j = 2 ^ (8 * j) := by rw [h256, Nat.pow_mul]
  rw [hpow, h256, Nat.testBit_mod_two_pow]
  simp [hr]
  rw [Nat.testBit_div_two_pow]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0f48f1d67e
