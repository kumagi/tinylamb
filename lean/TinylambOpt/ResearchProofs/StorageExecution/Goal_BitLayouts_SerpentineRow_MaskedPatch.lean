import TinylambOpt.ResearchProofs.SharedPairs.Pair_3bbcfa9d76
import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchProofs.SharedPairs.Sig_47d5b38e64

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentineRow.MaskedPatch` — Replace one lane by clearing its mask and inserting a
  new value.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentineRow_MaskedPatch
open TinylambOpt.ResearchProofs.SharedPairs.Sig_47d5b38e64.V1 (testBit_foldl_or_if testBit_foldl_zero_if testBit_image testBit_rowBits testBit_rowMask)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3bbcfa9d76.V1 (image_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7.V1 (foldl_or_eq_if foldl_or_pairs testBit_generic_fold)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentineRow













private theorem testBit_image_row (l : Layout) (w : Nat) (xs : List Nat) (i b : Nat)
    (hi : i < xs.length) (hb : b < w)
    (hno : ∀ j k a c, j < xs.length → k < xs.length → a < w → c < w →
      l.bit xs.length w j a = l.bit xs.length w k c → j = k ∧ a = c) :
    (image l w xs).testBit (l.bit xs.length w i b) = (xs[i]?.getD 0).testBit b := by
  rw [testBit_image]
  rw [Bool.eq_iff_iff]
  constructor
  · intro h
    rcases List.any_eq_true.mp h with ⟨⟨y, j⟩, hjmem, hjany⟩
    rcases List.any_eq_true.mp hjany with ⟨c, hcmem, hcond⟩
    simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
    have hjl : j < xs.length := by
      have ht := List.mem_zipIdx_iff_getElem?.mp hjmem
      exact (List.getElem?_eq_some_iff.mp ht).1
    have hc : c < w := by simpa [mem_lanes] using hcmem
    have heq := hno j i c b hjl hi hc hb hcond.2
    have hji : j = i := heq.1
    have hcb : c = b := heq.2
    have hjmem' : (y, i) ∈ xs.zipIdx := by simpa [hji] using hjmem
    have ht := List.mem_zipIdx_iff_getElem?.mp hjmem'
    rcases (List.getElem?_eq_some_iff.mp ht) with ⟨hidx, hval⟩
    have hy : y = xs[i]?.getD 0 := by simpa [hidx] using hval.symm
    rw [← hy]
    simpa [hcb] using hcond.1
  · intro h
    rw [List.any_eq_true]
    refine ⟨(xs[i]?.getD 0, i), ?_, ?_⟩
    · rw [List.mem_zipIdx_iff_getElem?]
      simp [List.getElem?_eq_some_iff, hi]
    · rw [List.any_eq_true]
      exact ⟨b, by simp [mem_lanes, hb], by simp [h]⟩



private theorem maskedPatch_of_injective (l : Layout)
    (hno : ∀ n w i j a b, i < n → j < n → a < w → b < w →
      l.bit n w i a = l.bit n w j b → i = j ∧ a = b) :
    maskedPatch l := by
  intro w xs i x hi
  apply Nat.eq_of_testBit_eq
  intro p
  rw [Nat.testBit_or, Nat.testBit_xor, Nat.testBit_and]
  have hlen : (xs.set i x).length = xs.length := List.length_set ..
  rw [testBit_rowMask l xs.length w i p, testBit_rowBits l xs.length w i x p]
  have hno_row : ∀ j k a c, j < xs.length → k < xs.length → a < w → c < w →
      l.bit xs.length w j a = l.bit xs.length w k c → j = k ∧ a = c := by
    intro j k a c hj hk ha hc heq
    exact hno xs.length w j k a c hj hk ha hc heq
  by_cases hpi : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = true
  · rcases List.any_eq_true.mp hpi with ⟨b0, hb0mem, hbp0⟩
    simp only [decide_eq_true_eq] at hbp0
    have hb0 : b0 < w := by simpa [mem_lanes] using hb0mem
    have hset_im : (image l w (xs.set i x)).testBit p = x.testBit b0 := by
      have hno_set : ∀ j k a c, j < (xs.set i x).length → k < (xs.set i x).length → a < w → c < w →
          l.bit (xs.set i x).length w j a = l.bit (xs.set i x).length w k c → j = k ∧ a = c := by
        intro j k a c hj hk ha hc heq
        rw [hlen] at hj hk heq
        exact hno xs.length w j k a c hj hk ha hc heq
      have hi_set : i < (xs.set i x).length := by simpa [hlen] using hi
      have hrow := testBit_image_row l w (xs.set i x) i b0 hi_set hb0 hno_set
      rw [hlen] at hrow
      rw [← hbp0, hrow]
      simp [List.getElem?_set_self hi]
    have horig : (image l w xs).testBit p = (xs[i]?.getD 0).testBit b0 := by
      rw [← hbp0]
      exact testBit_image_row l w xs i b0 hi hb0 hno_row
    have hrb : (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)) =
        x.testBit b0 := by
      rw [Bool.eq_iff_iff]
      constructor
      · intro h
        rcases List.any_eq_true.mp h with ⟨b, hbmem, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hb' : b < w := by simpa [mem_lanes] using hbmem
        have heq := hno xs.length w i i b b0 hi hi hb' hb0 (hcond.2.trans hbp0.symm)
        simpa [heq.2] using hcond.1
      · intro h
        rw [List.any_eq_true]
        exact ⟨b0, hb0mem, by simp [hbp0, h]⟩
    rw [hpi, hrb, hset_im, horig]
    cases (xs[i]?.getD 0).testBit b0 <;> cases x.testBit b0 <;> simp
  · have hmask : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = false :=
      Bool.eq_false_iff.mpr hpi
    have hrb : (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)) = false := by
      rw [Bool.eq_false_iff, ne_eq, List.any_eq_true]
      rintro ⟨b, hbmem, hcond⟩
      simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
      apply hpi
      rw [List.any_eq_true]
      exact ⟨b, hbmem, by simp [hcond.2]⟩
    have hagree : (image l w (xs.set i x)).testBit p = (image l w xs).testBit p := by
      rw [testBit_image l w (xs.set i x) p, testBit_image l w xs p, hlen]
      rw [Bool.eq_iff_iff]
      constructor
      · intro h
        rcases List.any_eq_true.mp h with ⟨⟨y, j⟩, hjmem, hjany⟩
        rcases List.any_eq_true.mp hjany with ⟨b, hbmem, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hji : j ≠ i := by
          intro hji'; subst j
          apply hpi
          rw [List.any_eq_true]
          exact ⟨b, hbmem, by simp [hcond.2]⟩
        rw [List.any_eq_true]
        refine ⟨(y, j), ?_, ?_⟩
        · rw [List.mem_zipIdx_iff_getElem?]
          rw [← List.getElem?_set_ne (Ne.symm hji)]
          exact List.mem_zipIdx_iff_getElem?.mp hjmem
        · rw [List.any_eq_true]
          refine ⟨b, hbmem, ?_⟩
          simp only [Bool.and_eq_true, decide_eq_true_eq]
          constructor
          · simpa [hji] using hcond.1
          · exact hcond.2
      · intro h
        rcases List.any_eq_true.mp h with ⟨⟨y, j⟩, hjmem, hjany⟩
        rcases List.any_eq_true.mp hjany with ⟨b, hbmem, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hji : j ≠ i := by
          intro hji'; subst j
          apply hpi
          rw [List.any_eq_true]
          exact ⟨b, hbmem, by simp [hcond.2]⟩
        rw [List.any_eq_true]
        refine ⟨(y, j), ?_, ?_⟩
        · rw [List.mem_zipIdx_iff_getElem?]
          rw [List.getElem?_set_ne (Ne.symm hji)]
          exact List.mem_zipIdx_iff_getElem?.mp hjmem
        · rw [List.any_eq_true]
          refine ⟨b, hbmem, ?_⟩
          simp only [Bool.and_eq_true, decide_eq_true_eq]
          constructor
          · simpa [hji] using hcond.1
          · exact hcond.2
    rw [hagree, hmask, hrb]
    cases (image l w xs).testBit p <;> simp

private theorem serpentine_nonoverlap : ∀ n w i j a b, i < n → j < n → a < w → b < w →
    layout.bit n w i a = layout.bit n w j b → i = j ∧ a = b := by
  intro n w i j a b hi hj ha hb h
  simp only [layout] at h
  have hw : 0 < w := by omega
  have hsi : (if i % 2 = 0 then a else w - 1 - a) < w := by
    by_cases hi2 : i % 2 = 0
    · simp [hi2, ha]
    · simp [hi2]; omega
  have hsj : (if j % 2 = 0 then b else w - 1 - b) < w := by
    by_cases hj2 : j % 2 = 0
    · simp [hj2, hb]
    · simp [hj2]; omega
  have hij : i = j := by
    by_cases hlt : i < j
    · have hs : (i + 1) * w ≤ j * w := Nat.mul_le_mul_right w (by omega)
      have hm : (i + 1) * w = i * w + w := by rw [Nat.add_mul, Nat.one_mul]
      omega
    · by_cases hgt : j < i
      · have hs : (j + 1) * w ≤ i * w := Nat.mul_le_mul_right w (by omega)
        have hm : (j + 1) * w = j * w + w := by rw [Nat.add_mul, Nat.one_mul]
        omega
      · omega
  subst hij
  refine ⟨rfl, ?_⟩
  by_cases hp : i % 2 = 0 <;> simp [hp] at h <;> omega

theorem sound_MaskedPatch : SerpentineRow.MaskedPatch.Goal := by
  exact maskedPatch_of_injective layout serpentine_nonoverlap

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentineRow_MaskedPatch
