import TinylambOpt.ResearchProofs.SharedPairs.Pair_324c7d8bf5
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentineRow.Lossless` — Read one lane from serialized bytes, including zero width.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentineRow_Lossless
open TinylambOpt.ResearchProofs.SharedPairs.Pair_324c7d8bf5.V1 (bit_sum_mod byte_testBit image_eq_imgAcc imgAcc imgAcc_bit pos pos_inj pos_lt pos_ne_of_row_ne rowStep rowStep_bit rowStep_testBit zipIdx_foldl_eq)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentineRow

/-! The serpentine row layout puts row `i`, lane `b` at `i*w + (b` if `i` is
even, `w-1-b` if `i` is odd).  Each row still owns a contiguous block of `w`
bit cells, so different writers never collide.  The OR of the lane powers of
two therefore records exactly `xs[i].testBit b` in cell `(i,b)`, and the byte
serialization preserves every cell below its capacity.  Summing the low `w`
lanes recovers `xs[i] % 2^w`. -/


-- Truth check on small inputs (hypothesis `i < xs.length` is respected).
private def check (N W : Nat) : Bool :=
  (List.range N).all fun n =>
  (List.range W).all fun w =>
  let xs := (List.range n).map (fun k => k*5 + w)
  (List.range n).all fun i =>
    decide (fetch layout n w i (atByte (file layout w xs)) = xs[i]?.getD 0 % 2^w)

#eval check 6 6


private theorem atByte_little (n k j : Nat) :
    atByte (little n k) j = if j < k then (n / 256 ^ j) % 256 else 0 := by
  simp [atByte, little]
  split
  · simp [*]
  · simp [*]

private theorem file_bit (n k p : Nat) (hp : p < 8*k) :
    (atByte (little n k) (p/8)).testBit (p%8) = n.testBit p := by
  have hj : p/8 < k := by omega
  simp [atByte_little, hj, byte_testBit]












theorem sound_Lossless : SerpentineRow.Lossless.Goal := by
  intro w xs i hi
  have hcap : xs.length*w ≤ 8*byteCount (xs.length*w) := by
    unfold byteCount
    omega
  have himage_bit : ∀ b, b < w →
      (atByte (file layout w xs) ((pos w i b)/8)).testBit ((pos w i b)%8) =
        (image layout w xs).testBit (pos w i b) := by
    intro b hb
    have hprow : pos w i b < i*w + w := by
      rw [← Nat.succ_mul]
      exact pos_lt w i b hb
    have hiw : i*w + w ≤ xs.length*w := by
      rw [← Nat.succ_mul]
      exact Nat.mul_le_mul_right w (by omega)
    have hp : pos w i b < 8*byteCount (xs.length*w) := by omega
    simpa [file, layout, pos] using
      (file_bit (image layout w xs) (byteCount (xs.length*w)) (pos w i b) hp)
  have hsum1 :
      ((List.range w).map (fun b =>
        if (atByte (file layout w xs) ((pos w i b)/8)).testBit ((pos w i b)%8) then 2^b else 0)).sum =
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (pos w i b) then 2^b else 0)).sum := by
    congr 1
    apply List.map_congr_left
    intro b hbm
    have hb : b < w := by simpa using hbm
    rw [himage_bit b hb]
  have hsum2 :
      ((List.range w).map (fun b =>
        if (image layout w xs).testBit (pos w i b) then 2^b else 0)).sum =
      xs[i]?.getD 0 % 2^w := by
    rw [image_eq_imgAcc]
    have hmap :
        ((List.range w).map (fun b =>
          if (imgAcc w 0 0 xs).testBit (pos w i b) then 2^b else 0)) =
        ((List.range w).map (fun b =>
          if (xs[i]?.getD 0).testBit b then 2^b else 0)) := by
      apply List.map_congr_left
      intro b hbm
      have hb : b < w := by simpa using hbm
      have ht := imgAcc_bit w 0 0 xs i b hb
      simp at ht
      rw [ht]
    rw [hmap]
    exact bit_sum_mod (xs[i]?.getD 0) w
  change ((List.range w).map (fun b =>
    if (atByte (file layout w xs) ((pos w i b)/8)).testBit ((pos w i b)%8) then 2^b else 0)).sum =
    xs[i]?.getD 0 % 2^w
  exact hsum1.trans hsum2

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentineRow_Lossless
