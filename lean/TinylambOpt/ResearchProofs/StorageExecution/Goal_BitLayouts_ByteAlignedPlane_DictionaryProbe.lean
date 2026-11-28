import TinylambOpt.ResearchProofs.SharedPairs.Pair_4c0c50c1b0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `ByteAlignedPlane.DictionaryProbe` — Read only lanes requested by a probe and
  translate them through a possibly short dictionary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_ByteAlignedPlane_DictionaryProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4c0c50c1b0.V1 (atByte_little file_testBit hbound hno testBit_foldl_row testBit_image testBit_image_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes sum_testBit_eq_mod testBit_or_iff testBit_two_pow)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.ByteAlignedPlane

-- Small-input truth checks: a physical fetch reproduces the logical value,
-- hence every dictionary lookup through it agrees with the dictionary lookup
-- on the logical value.
#eval (fetch layout 3 4 0 (atByte (file layout 4 [1, 2, 3]))) == 1 % 16
#eval (fetch layout 3 4 1 (atByte (file layout 4 [1, 2, 3]))) == 2 % 16
#eval (fetch layout 3 4 2 (atByte (file layout 4 [1, 2, 3]))) == 3 % 16
#eval (fetch layout 9 5 8 (atByte (file layout 5 [31, 0, 7, 255, 16, 3, 9, 2, 77]))) == 77 % 32
#eval (let xs := [1, 2, 3]; let dict := [100, 200, 300]; let keys := [2, 0, 1]
       keys.map (fun i => dict[fetch layout 3 4 i (atByte (file layout 4 xs))]?) =
       keys.map (fun i => dict[xs[i]?.getD 0 % 16]?))












/-- Physical fetch reproduces the logical masked value for every in-range ordinal. -/
private theorem plane_lossless : lossless layout := by
  intro w xs i hi
  unfold fetch lanes
  dsimp only
  rw [← sum_testBit_eq_mod (xs[i]?.getD 0) w]
  apply congrArg List.sum
  apply List.map_congr_left
  intro b hb
  have hb' : b < w := by simpa [List.mem_range] using hb
  have hbit := hbound xs.length w i b hi hb'
  have hbyte : layout.bit xs.length w i b / 8 < byteCount (layout.capacity xs.length w) := by omega
  have hrem : layout.bit xs.length w i b % 8 < 8 := Nat.mod_lt _ (by decide)
  have hread : (atByte (file layout w xs) (layout.bit xs.length w i b / 8)).testBit
        (layout.bit xs.length w i b % 8) = (image layout w xs).testBit (layout.bit xs.length w i b) := by
    rw [file_testBit layout w xs (layout.bit xs.length w i b / 8) (layout.bit xs.length w i b % 8) hbyte hrem]
    congr 1
    have := Nat.div_add_mod (layout.bit xs.length w i b) 8
    omega
  rw [hread]
  rw [testBit_image_eq layout w xs i b hi hb' (fun r1 r2 c1 c2 hr1 hr2 hc1 hc2 heq =>
    hno xs.length w r1 r2 c1 c2 hr1 hr2 hc1 hc2 heq)]

theorem sound_DictionaryProbe : DictionaryProbe.Goal := by
  intro w xs dict keys hkeys
  apply List.map_congr_left
  intro i hi
  rw [plane_lossless w xs i (hkeys i hi)]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_ByteAlignedPlane_DictionaryProbe
