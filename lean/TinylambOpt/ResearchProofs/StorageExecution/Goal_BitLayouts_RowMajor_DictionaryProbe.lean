import TinylambOpt.ResearchProofs.SharedPairs.Pair_32c8a3578f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7aec5e2224
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `RowMajor.DictionaryProbe` — Read only lanes requested by a probe and translate them
  through a possibly short dictionary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_RowMajor_DictionaryProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_32c8a3578f.V1 (atByte_little bits_le_byteCount byte_testBit_little)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7aec5e2224.V1 (bits_sum bits_sum_lt bits_sum_testBit foldPaint_testBit_true paintBits paintBits_testBit_true)

open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.RowMajor

/-! ## bit decomposition helpers -/




/-! ## the row-major image is the packed word -/




private def imageAtAcc (w start acc : Nat) (xs : List Nat) : Nat :=
  (xs.zipIdx start).foldl (fun a (x,i) => paintBits w (i*w) x a) acc

private theorem imageAtAcc_testBit_true (w start acc p : Nat) (xs : List Nat) :
    (imageAtAcc w start acc xs).testBit p = true ↔
      acc.testBit p = true ∨ ∃ j b, j < xs.length ∧ b < w ∧
        p = (start+j)*w+b ∧ (xs[j]?.getD 0).testBit b = true := by
  induction xs generalizing start acc with
  | nil => simp [imageAtAcc]
  | cons x xs ih =>
      rw [imageAtAcc, List.zipIdx_cons, List.foldl_cons]
      change (imageAtAcc w (start+1) (paintBits w (start*w) x acc) xs).testBit p = true ↔ _
      rw [ih, paintBits_testBit_true]
      constructor
      · intro h
        rcases h with (hAcc | hHead) | hTail
        · exact Or.inl hAcc
        · rcases hHead with ⟨hlo, hhi, hx⟩
          have hb : p - start*w < w := by omega
          have hp : p = start*w + (p-start*w) := by omega
          exact Or.inr ⟨0, p-start*w, by simp, hb, hp, by simpa using hx⟩
        · rcases hTail with ⟨j, b, hj, hb, hp, hx⟩
          exact Or.inr ⟨j+1, b, by simp [hj], hb,
            by simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hp, by simpa using hx⟩
      · intro h
        rcases h with hAcc | hFound
        · exact Or.inl (Or.inl hAcc)
        · rcases hFound with ⟨j, b, hj, hb, hp, hx⟩
          cases j with
          | zero =>
              simp at hp
              apply Or.inl
              apply Or.inr
              have hb' : start*w ≤ p := by omega
              have hb'' : p < start*w+w := by omega
              have hsub : p-start*w = b := by omega
              exact ⟨hb', hb'', by simpa [hsub] using hx⟩
          | succ j =>
              apply Or.inr
              refine ⟨j, b, by simpa using hj, hb, ?_, by simpa using hx⟩
              simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hp

private theorem word_testBit_true (w p : Nat) (xs : List Nat) :
    (word w xs).testBit p = true ↔
      ∃ j b, j < xs.length ∧ b < w ∧ p = j*w+b ∧ (xs[j]?.getD 0).testBit b = true := by
  induction xs generalizing p with
  | nil => simp [word]
  | cons x xs ih =>
      rw [word, Nat.add_comm]
      rw [Nat.testBit_two_pow_mul_add (word w xs) (Nat.mod_lt x (Nat.two_pow_pos w)) p]
      by_cases hp : p < w
      · simp [hp]
        constructor
        · intro hxbit
          refine ⟨0, by simp, p, hp, ?_, ?_⟩
          · simp
          · simpa using hxbit
        · intro h
          rcases h with ⟨j, hj, b, hb, hpeq, hxb⟩
          have hj0 : j = 0 := by
            by_cases hzero : j = 0
            · exact hzero
            · have hjge : 1 ≤ j := by omega
              have hmul : w ≤ j*w := by
                simpa [Nat.one_mul] using Nat.mul_le_mul_right w hjge
              omega
          subst j
          simp at hpeq
          subst p
          simpa using hxb
      · simp [hp]
        rw [ih]
        constructor
        · intro h
          rcases h with ⟨j, b, hj, hb, hpeq, hxb⟩
          refine ⟨j+1, by simp [hj], b, hb, ?_, ?_⟩
          · rw [Nat.add_mul, Nat.one_mul]
            omega
          · simpa using hxb
        · intro h
          rcases h with ⟨j, hj, b, hb, hpeq, hxb⟩
          cases j with
          | zero =>
              simp at hpeq
              omega
          | succ j =>
              refine ⟨j, b, by simpa using hj, hb, ?_, by simpa using hxb⟩
              rw [Nat.add_mul, Nat.one_mul] at hpeq
              omega

private theorem image_eq_imageAtAcc (w : Nat) (xs : List Nat) :
    image layout w xs = imageAtAcc w 0 0 xs := by
  simp [image, layout, imageAtAcc, paintBits, lanes]

private theorem image_eq_word (w : Nat) (xs : List Nat) :
    image layout w xs = word w xs := by
  rw [image_eq_imageAtAcc]
  apply Nat.eq_of_testBit_eq
  intro p
  apply (Bool.eq_iff_iff).2
  constructor
  · intro h
    rcases (imageAtAcc_testBit_true w 0 0 p xs).1 h with hacc | hfound
    · simp at hacc
    · rcases hfound with ⟨j, b, hj, hb, hp, hxb⟩
      simp at hp
      exact (word_testBit_true w p xs).2 ⟨j, b, hj, hb, hp, hxb⟩
  · intro h
    rcases (word_testBit_true w p xs).1 h with ⟨j, b, hj, hb, hp, hxb⟩
    exact (imageAtAcc_testBit_true w 0 0 p xs).2 (Or.inr ⟨j, b, hj, hb, by simpa using hp, hxb⟩)

private theorem file_eq_pack (w : Nat) (xs : List Nat) :
    file layout w xs = pack w xs := by
  simp only [file, pack]
  rw [image_eq_word]
  rfl

/-! ## reading a physical bit back from the serialized bytes -/




private theorem fetch_rowmajor (w : Nat) (xs : List Nat) (i : Nat) (hi : i < xs.length) :
    fetch layout xs.length w i (atByte (file layout w xs)) = xs[i]?.getD 0 % 2^w := by
  let n := xs.length
  let k := byteCount (n*w)
  let m := word w xs
  have hfile : file layout w xs = little m k := by
    dsimp [m, k, n]
    rw [file_eq_pack]
    rfl
  have hbit (b : Nat) (hb : b < w) :
      (atByte (file layout w xs) ((i*w+b)/8)).testBit ((i*w+b)%8) =
        (xs[i]?.getD 0).testBit b := by
    have hiw : (i+1)*w ≤ n*w := by
      dsimp [n]
      exact Nat.mul_le_mul_right w (Nat.succ_le_of_lt hi)
    have hp_lt : i*w+b < n*w := by
      have : i*w + b < (i+1)*w := by
        rw [Nat.add_mul, Nat.one_mul]
        omega
      omega
    have hk : (i*w+b)/8 < k := by
      dsimp [k]
      exact Nat.div_lt_of_lt_mul (Nat.lt_of_lt_of_le hp_lt (bits_le_byteCount (n*w)))
    rw [hfile, byte_testBit_little m k (i*w+b) hk]
    dsimp [m]
    apply (Bool.eq_iff_iff).2
    constructor
    · intro h
      have h' := (word_testBit_true w (i*w+b) xs).1 h
      rcases h' with ⟨j, c, hj, hc, hp, hxc⟩
      have hwpos : 0 < w := by omega
      have hmod := congrArg (fun x : Nat => x % w) hp
      have hcb : c = b := by
        simpa [Nat.add_mod, Nat.mul_mod_left, Nat.mod_eq_of_lt hb, Nat.mod_eq_of_lt hc] using hmod.symm
      subst c
      have hij : i = j := Nat.mul_right_cancel hwpos (Nat.add_right_cancel hp)
      subst j
      simpa using hxc
    · intro h
      exact (word_testBit_true w (i*w+b) xs).2 ⟨i, b, by simpa [n] using hi, hb, rfl, h⟩
  unfold fetch
  change ((lanes w).map (fun b =>
    if (atByte (file layout w xs) ((i*w+b)/8)).testBit ((i*w+b)%8) then 2^b else 0)).sum = _
  rw [show ((lanes w).map (fun b =>
    if (atByte (file layout w xs) ((i*w+b)/8)).testBit ((i*w+b)%8) then 2^b else 0)).sum =
      ((List.range w).map (fun b => if (xs[i]?.getD 0).testBit b then 2^b else 0)).sum by
        apply congrArg List.sum
        apply List.map_congr_left
        intro b hbmem
        have hb : b < w := by simpa [lanes] using hbmem
        simp [hbit b hb]]
  exact bits_sum (xs[i]?.getD 0) w

theorem sound_DictionaryProbe : RowMajor.DictionaryProbe.Goal := by
  intro w xs dict keys hkeys
  apply List.map_congr_left
  intro i hi
  have := fetch_rowmajor w xs i (hkeys i hi)
  rw [this]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_RowMajor_DictionaryProbe
