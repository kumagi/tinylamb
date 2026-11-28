import TinylambOpt.ResearchProofs.SharedPairs.Pair_e2db506402
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `Vertical.DictionaryProbe` — Read only lanes requested by a probe and translate them
  through a possibly short dictionary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_Vertical_DictionaryProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e2db506402.V1 (atByte_little file_bit image_eq_imgAcc imgAcc imgAcc_bit zipIdx_foldl_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod byte_testBit planeStep planeStep_bit planeStep_testBit plane_pos_ne)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.Vertical

/-! A dictionary probe only needs the per-row inverse property: for a valid
ordinal `i`, the fetched value equals `xs[i] % 2^w`. For the vertical layout
each bit cell is `b*n+i`, writer lanes are distinct, `little` keeps every bit
below `byteCount (n*w)`, and the low `w` weighted bits reconstruct `xs[i]`.
The dictionary lookup then compares identical keys pointwise. -/













private theorem lossless_vertical : lossless layout := by
  intro w xs i hi
  let n := xs.length
  have himage_bit : ∀ b, b < w →
      (atByte (file layout w xs) ((b*n+i)/8)).testBit ((b*n+i)%8) =
        (image layout w xs).testBit (b*n+i) := by
    intro b hb
    have hle : (b+1)*n ≤ n*w := by
      have hmul := Nat.mul_le_mul_right n (show b+1 ≤ w by omega)
      simpa [Nat.mul_comm] using hmul
    have hstep : b*n+i < (b+1)*n := by rw [Nat.succ_mul]; omega
    have hcap : n*w ≤ 8*byteCount (n*w) := by
      unfold byteCount
      omega
    have hp : b*n+i < 8*byteCount (n*w) := by omega
    simpa [file, layout, n] using
      (file_bit (image layout w xs) (byteCount (n*w)) (b*n+i) hp)
  have hsum1 :
      ((List.range w).map (fun b =>
        if (atByte (file layout w xs) ((b*n+i)/8)).testBit ((b*n+i)%8) then 2^b else 0)).sum =
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (b*n+i) then 2^b else 0)).sum := by
    congr 1
    apply List.map_congr_left
    intro b hbm
    have hb : b < w := by simpa using hbm
    rw [himage_bit b hb]
  have hsum2 :
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (b*n+i) then 2^b else 0)).sum =
      xs[i]?.getD 0 % 2^w := by
    rw [image_eq_imgAcc]
    have hmap :
        ((List.range w).map (fun b =>
          if (imgAcc xs.length w 0 0 xs).testBit (b*xs.length+i) then 2^b else 0)) =
        ((List.range w).map (fun b =>
          if (xs[i]?.getD 0).testBit b then 2^b else 0)) := by
      apply List.map_congr_left
      intro b hbm
      have hb : b < w := by simpa using hbm
      have ht := imgAcc_bit xs.length w 0 0 xs i b (by simp) hi hb
      simp at ht
      rw [ht]
    rw [hmap]
    exact bit_sum_mod (xs[i]?.getD 0) w
  change ((List.range w).map (fun b =>
    if (atByte (file layout w xs) ((b*xs.length+i)/8)).testBit ((b*xs.length+i)%8) then 2^b else 0)).sum =
    xs[i]?.getD 0 % 2^w
  simpa [n] using hsum1.trans hsum2

theorem sound_DictionaryProbe : Vertical.DictionaryProbe.Goal := by
  intro w xs dict keys hkeys
  apply List.map_congr_left
  intro i hi
  rw [lossless_vertical w xs i (hkeys i hi)]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_Vertical_DictionaryProbe
