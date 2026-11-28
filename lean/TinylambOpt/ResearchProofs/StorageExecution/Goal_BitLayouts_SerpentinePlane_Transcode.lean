import TinylambOpt.ResearchProofs.SharedPairs.Pair_c3ef9a35f0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_94edd9481e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentinePlane.Transcode` — Convert from this physical order to tight row-major
  bytes using lane reads.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_Transcode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c3ef9a35f0.V1 (word_congr_mod)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_94edd9481e.V1 (image_eq_imgAcc imgAcc imgAcc_bit pos_ge pos_ne_of_ne rowStep rowStep_bit rowStep_testBit zipIdx_foldl_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937.V1 (atByte_little file_bit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V2 (pos pos_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod byte_testBit)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane

/-! Serpentine-plane row `i`, lane `b` lives at `b*n + (i` for even `b`,
`n-1-i` for odd `b)`.  Each plane owns a block of `n` cells and the within-plane
map is a bijection, so the bit image of the file recovers `xs[i] % 2^w`; since
`word` reduces its entries modulo `2^w`, re-packing the fetched values gives the
original packed bytes. -/
















private theorem lossless_serpentine : lossless layout := by
  intro w xs i hi
  let n := xs.length
  have himage_bit : ∀ b, b < w →
      (atByte (file layout w xs) ((pos n i b)/8)).testBit ((pos n i b)%8) =
        (image layout w xs).testBit (pos n i b) := by
    intro b hb
    have hle : (b+1)*n ≤ n*w := by
      have hmul := Nat.mul_le_mul_right n (show b+1 ≤ w by omega)
      simpa [Nat.mul_comm] using hmul
    have hpos : pos n i b < (b+1)*n := pos_lt n i b hi
    have hcap : n*w ≤ 8*byteCount (n*w) := by
      unfold byteCount
      omega
    have hp : pos n i b < 8*byteCount (n*w) := by omega
    simpa [file, layout, n, pos] using
      (file_bit (image layout w xs) (byteCount (n*w)) (pos n i b) hp)
  have hsum1 :
      ((List.range w).map (fun b =>
        if (atByte (file layout w xs) ((pos n i b)/8)).testBit ((pos n i b)%8) then 2^b else 0)).sum =
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (pos n i b) then 2^b else 0)).sum := by
    congr 1
    apply List.map_congr_left
    intro b hbm
    have hb : b < w := by simpa using hbm
    rw [himage_bit b hb]
  have hsum2 :
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (pos n i b) then 2^b else 0)).sum =
      xs[i]?.getD 0 % 2^w := by
    rw [image_eq_imgAcc]
    have hmap :
        ((List.range w).map (fun b =>
          if (imgAcc n w 0 0 xs).testBit (pos n i b) then 2^b else 0)) =
        ((List.range w).map (fun b =>
          if (xs[i]?.getD 0).testBit b then 2^b else 0)) := by
      apply List.map_congr_left
      intro b hbm
      have hb : b < w := by simpa using hbm
      have ht := imgAcc_bit n w 0 0 xs i b (by simp [n]) hi hb
      simp at ht
      rw [ht]
    rw [hmap]
    exact bit_sum_mod (xs[i]?.getD 0) w
  change ((List.range w).map (fun b =>
    if (atByte (file layout w xs) ((pos xs.length i b)/8)).testBit ((pos xs.length i b)%8) then 2^b else 0)).sum =
    xs[i]?.getD 0 % 2^w
  simpa [n] using hsum1.trans hsum2


theorem sound_Transcode : SerpentinePlane.Transcode.Goal := by
  intro w xs
  have hfetch : (List.range xs.length).map
      (fun i => fetch SerpentinePlane.layout xs.length w i (atByte (file SerpentinePlane.layout w xs))) =
      xs.map (fun x => x % 2 ^ w) := by
    apply List.ext_getElem?
    intro k
    by_cases hk : k < xs.length
    · simp [hk, lossless_serpentine w xs k hk]
    · simp [hk]
  rw [hfetch]
  unfold pack
  rw [word_congr_mod w (xs.map (fun x => x % 2 ^ w)) xs]
  · simp
  · simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_Transcode
