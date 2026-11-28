import TinylambOpt.ResearchProofs.SharedPairs.Pair_94edd9481e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentinePlane.Lossless` — Read one lane from serialized bytes, including zero
  width.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_Lossless
open TinylambOpt.ResearchProofs.SharedPairs.Pair_94edd9481e.V1 (image_eq_imgAcc imgAcc imgAcc_bit pos_ge pos_ne_of_ne rowStep rowStep_bit rowStep_testBit zipIdx_foldl_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2fd4724937.V1 (atByte_little file_bit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V2 (pos pos_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc274a7446.V1 (bit_sum_mod byte_testBit)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane

/-! In the serpentine-plane layout, row `i`, lane `b` lives at
`b*n + (i` for even `b`, `n-1-i` for odd `b)`.  Each bit plane owns a block
of `n` cells and the within-plane map is a bijection, so distinct writers never
collide.  `little` preserves every bit below the capacity and the weighted sum
of the low `w` lanes recovers `xs[i] % 2^w`. -/


-- Truth check on small inputs (the hypothesis `i < xs.length` is respected).
private def check (N W : Nat) : Bool :=
  (List.range N).all fun n =>
  (List.range W).all fun w =>
  let xs := (List.range n).map (fun k => k*5 + w)
  (List.range n).all fun i =>
    decide (fetch layout n w i (atByte (file layout w xs)) = xs[i]?.getD 0 % 2^w)

#eval check 6 6







/-! Distinct cells: different planes are disjoint blocks of size `n`, and inside
one plane both `i` and `n-1-i` are injective on `i < n`. -/








theorem sound_Lossless : SerpentinePlane.Lossless.Goal := by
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

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_Lossless
