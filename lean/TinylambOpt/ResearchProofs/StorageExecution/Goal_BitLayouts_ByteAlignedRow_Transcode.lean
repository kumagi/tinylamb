import TinylambOpt.ResearchProofs.SharedPairs.Pair_414b121064
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c920de6604
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `ByteAlignedRow.Transcode` — Convert from this physical order to tight row-major
  bytes using lane reads.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_ByteAlignedRow_Transcode
open TinylambOpt.ResearchProofs.SharedPairs.Pair_414b121064.V1 (atByte_little word_congr_mod)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c920de6604.V1 (byte_testBit laneFold laneFold_testBit lanes_any_same sum_powers_lt testBit_foldl_generic testBit_sum_powers zipIdx_ge)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.ByteAlignedRow

/-- `align 8 w` rounds `w` up to a multiple of eight, hence is at least `w`. -/
private theorem align8_ge (w : Nat) : w ≤ align 8 w := by
  unfold align
  have hdiv := Nat.div_add_mod (w + 7) 8
  rw [Nat.mul_comm 8 ((w + 7) / 8)] at hdiv
  have hmod := Nat.mod_lt (w + 7) (by omega : 0 < 8)
  omega




/-- `image` with row stride `A = align 8 w` instead of `w`. -/
private def imageFrom (w A off : Nat) (xs : List Nat) (a : Nat) : Nat :=
  (xs.zipIdx off).foldl (fun acc p => laneFold w (p.2 * A) p.1 acc) a



private theorem succ_mul (k A : Nat) : (k + 1) * A = k * A + A := by
  rw [Nat.add_mul, Nat.one_mul]

private theorem imageFrom_testBit (w A off i b : Nat) (xs : List Nat) (a : Nat)
    (hAw : w ≤ A) (hbA : b < A) (hioff : off ≤ i) (hi : i < off + xs.length) (hb : b < w) :
    (imageFrom w A off xs a).testBit (i * A + b) =
      (a.testBit (i * A + b) || (xs[i - off]?.getD 0).testBit b) := by
  induction xs generalizing off a i with
  | nil => simp at hi; omega
  | cons x xs ih =>
      simp only [List.length_cons] at hi
      unfold imageFrom
      rw [List.zipIdx_cons, List.foldl_cons]
      simp
      change (imageFrom w A (off + 1) xs (laneFold w (off * A) x a)).testBit (i * A + b) =
        (a.testBit (i * A + b) || ((x :: xs)[i - off]?.getD 0).testBit b)
      by_cases hcase : i = off
      · subst i
        unfold imageFrom
        rw [testBit_foldl_generic
          (step := fun acc (p : Nat × Nat) => laneFold w (p.2 * A) p.1 acc)
          (contrib := fun (p : Nat × Nat) q => (lanes w).any (fun z => p.1.testBit z && decide (p.2 * A + z = q)))
          (hstep := by
            intro acc p r
            exact laneFold_testBit w (p.2 * A) p.1 acc r)]
        have htail : (xs.zipIdx (off + 1)).any (fun p =>
            (lanes w).any (fun z => p.1.testBit z && decide (p.2 * A + z = off * A + b))) = false := by
          rw [List.any_eq_false]
          intro p hp hptrue
          have hge := zipIdx_ge hp
          rw [List.any_eq_true] at hptrue
          rcases hptrue with ⟨z, hz, hz'⟩
          have hzw : z < w := by simpa [lanes] using hz
          have hzA : z < A := by omega
          simp only [Bool.and_eq_true] at hz'
          have heq : p.2 * A + z = off * A + b := by simpa using (decide_eq_true_eq.mp hz'.2)
          have hmul := succ_mul off A
          have hlt : off * A + z < (off + 1) * A := by rw [hmul]; omega
          have hle : (off + 1) * A ≤ p.2 * A := Nat.mul_le_mul_right A hge
          omega
        rw [laneFold_testBit, lanes_any_same w (off * A) b x hb, htail]
        simp [Nat.sub_self]
      · have higt : off < i := Nat.lt_of_le_of_ne hioff (by intro h; apply hcase; omega)
        have hheadfalse : (lanes w).any (fun z => x.testBit z && decide (off * A + z = i * A + b)) = false := by
          rw [List.any_eq_false]
          intro z hz hz'
          have hzw : z < w := by simpa [lanes] using hz
          have hzA : z < A := by omega
          simp only [Bool.and_eq_true] at hz'
          have heq : off * A + z = i * A + b := by simpa using (decide_eq_true_eq.mp hz'.2)
          have hmul := succ_mul off A
          have hlt1 : off * A + z < (off + 1) * A := by rw [hmul]; omega
          have hle : (off + 1) * A ≤ i * A := Nat.mul_le_mul_right A (by omega)
          omega
        have ha' : (laneFold w (off * A) x a).testBit (i * A + b) = a.testBit (i * A + b) := by
          rw [laneFold_testBit, hheadfalse, Bool.or_false]
        have htail := ih (off := off + 1) (a := laneFold w (off * A) x a) (i := i) (by omega) (by omega)
        unfold imageFrom at htail
        rw [ha'] at htail
        unfold imageFrom
        rw [htail]
        have hidx : i - off = (i - (off + 1)) + 1 := by omega
        rw [hidx]
        simp

private theorem image_eq_imageFrom (w : Nat) (xs : List Nat) :
    image layout w xs = imageFrom w (align 8 w) 0 xs 0 := by
  simp [image, imageFrom, laneFold, layout]





private theorem fetch_bit (w : Nat) (xs : List Nat) (i b : Nat) (hi : i < xs.length) (hb : b < w) :
    (atByte (file layout w xs) ((i * align 8 w + b) / 8)).testBit ((i * align 8 w + b) % 8) =
      (image layout w xs).testBit (i * align 8 w + b) := by
  let p := i * align 8 w + b
  let V := image layout w xs
  let k := byteCount (xs.length * align 8 w)
  have hAw : w ≤ align 8 w := align8_ge w
  have hbA : b < align 8 w := by omega
  have hp_lt : p < xs.length * align 8 w := by
    dsimp [p]
    have hsucc : (i + 1) * align 8 w = i * align 8 w + align 8 w := by rw [Nat.add_mul, Nat.one_mul]
    have hle : (i + 1) * align 8 w ≤ xs.length * align 8 w := Nat.mul_le_mul_right (align 8 w) (Nat.succ_le_of_lt hi)
    omega
  have hj : p / 8 < k := by
    dsimp [k]
    unfold byteCount
    omega
  have hfile : file layout w xs = little V k := by
    rfl
  rw [hfile, atByte_little V k (p / 8) hj]
  rw [byte_testBit V (p / 8) (p % 8) (Nat.mod_lt _ (by decide : 0 < 8))]
  have hdecomp : 8 * (p / 8) + p % 8 = p := by
    have hdm := Nat.div_add_mod p 8
    omega
  rw [hdecomp]

private theorem lossless_bytealignedrow : lossless layout := by
  intro w xs i hi
  have hAw : w ≤ align 8 w := align8_ge w
  apply Nat.eq_of_testBit_eq
  intro b
  by_cases hb : b < w
  · have hbA : b < align 8 w := by omega
    have hfetch : (fetch layout xs.length w i (atByte (file layout w xs))).testBit b =
        (image layout w xs).testBit (i * align 8 w + b) := by
      have hsum := testBit_sum_powers
        (fun z => (atByte (file layout w xs) ((i * align 8 w + z) / 8)).testBit ((i * align 8 w + z) % 8)) w b hb
      have hfeq : fetch layout xs.length w i (atByte (file layout w xs)) =
          ((lanes w).map (fun z =>
            if (atByte (file layout w xs) ((i * align 8 w + z) / 8)).testBit ((i * align 8 w + z) % 8)
            then 2 ^ z else 0)).sum := by
        rfl
      rw [hfeq]
      exact hsum.trans (fetch_bit w xs i b hi hb)
    rw [hfetch, image_eq_imageFrom]
    have himg := imageFrom_testBit w (align 8 w) 0 i b xs 0 hAw hbA (by omega) (by simpa using hi) hb
    rw [himg]
    have hmod : (xs[i]?.getD 0 % 2 ^ w).testBit b = (xs[i]?.getD 0).testBit b := by
      rw [Nat.testBit_mod_two_pow]
      simp [hb]
    rw [hmod]
    simp
  · have hlt := sum_powers_lt
      (fun z => (atByte (file layout w xs) ((i * align 8 w + z) / 8)).testBit ((i * align 8 w + z) % 8)) w
    have hfetchlt : fetch layout xs.length w i (atByte (file layout w xs)) < 2 ^ w := by
      have hfeq : fetch layout xs.length w i (atByte (file layout w xs)) =
          ((lanes w).map (fun z =>
            if (atByte (file layout w xs) ((i * align 8 w + z) / 8)).testBit ((i * align 8 w + z) % 8)
            then 2 ^ z else 0)).sum := by
        rfl
      rw [hfeq]
      exact hlt
    have hfetchlt_b : fetch layout xs.length w i (atByte (file layout w xs)) < 2 ^ b :=
      Nat.lt_of_lt_of_le hfetchlt (Nat.pow_le_pow_right (by decide : 0 < 2) (by omega))
    rw [Nat.testBit_lt_two_pow hfetchlt_b]
    rw [Nat.testBit_mod_two_pow]
    simp [hb]


theorem sound_Transcode : ByteAlignedRow.Transcode.Goal := by
  intro w xs
  have hfetch : (List.range xs.length).map
      (fun i => fetch layout xs.length w i (atByte (file layout w xs))) =
      xs.map (fun x => x % 2 ^ w) := by
    apply List.ext_getElem?
    intro k
    by_cases hk : k < xs.length
    · simp [hk, lossless_bytealignedrow w xs k hk]
    · simp [hk]
  rw [hfetch]
  unfold pack
  rw [word_congr_mod w (xs.map (fun x => x % 2 ^ w)) xs]
  · simp
  · simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_ByteAlignedRow_Transcode
