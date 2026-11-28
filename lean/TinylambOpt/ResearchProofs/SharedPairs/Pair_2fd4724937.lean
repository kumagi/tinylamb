import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod byte_testBit)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem atByte_little (n k j : Nat) :
    atByte (little n k) j = if j < k then (n / 256 ^ j) % 256 else 0 := by
  simp [atByte, little]
  split
  · simp [*]
  · simp [*]

theorem file_bit (n k p : Nat) (hp : p < 8*k) :
    (atByte (little n k) (p/8)).testBit (p%8) = n.testBit p := by
  have hj : p/8 < k := by omega
  simp [atByte_little, hj, byte_testBit]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937
