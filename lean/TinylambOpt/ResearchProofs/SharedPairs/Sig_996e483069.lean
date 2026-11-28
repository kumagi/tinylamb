import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_996e483069
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem little_byte_bit (v k j r : Nat) (hj : j < k) (hr : r < 8) :
    (((List.range k).map (fun j => (v / 256 ^ j) % 256))[j]?.getD 0).testBit r =
      v.testBit (r + 8 * j) := by
  simp only [List.getElem?_map, List.getElem?_range hj, Option.map_some, Option.getD_some]
  have h256 : 256 = 2 ^ 8 := by decide
  rw [h256, ← Nat.pow_mul, Nat.testBit_mod_two_pow, Nat.testBit_div_two_pow]
  simp [hr]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_996e483069
