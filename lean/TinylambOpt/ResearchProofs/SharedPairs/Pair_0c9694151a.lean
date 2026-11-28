import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9694151a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (brev brev_div brev_inj brev_mod byte_testBit imgAcc imgAcc_bit rowStep rowStep_bit rowStep_testBit row_pos_ne zipIdx_foldl_eq)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.NetworkBitOrder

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

theorem image_eq_imgAcc (w : Nat) (xs : List Nat) :
    image layout w xs = imgAcc w 0 0 xs := by
  simpa [image, layout, lanes, rowStep, brev] using (zipIdx_foldl_eq w 0 0 xs)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0c9694151a
