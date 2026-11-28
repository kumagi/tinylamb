import TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5a5f8e1221
import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `SerpentinePlane.MaskedPatch` — Replace one lane by clearing its mask and inserting a
  new value.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_MaskedPatch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3fbb17d17c.V1 (testBit_image)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5a5f8e1221.V1 (tpos)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes testBit_foldl_row testBit_or_iff testBit_rowBits testBit_rowMask testBit_two_pow)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.SerpentinePlane





-- testBit of foldl-or over a lane: sets bit (f b) iff b in bs and cond b

-- testBit of the whole image



theorem maskedPatch_of_nonoverlap (l : Layout)
    (hno : ∀ n w i j a b, i < n → j < n → a < w → b < w →
      l.bit n w i a = l.bit n w j b → i = j ∧ a = b) :
    maskedPatch l := by
  intro w xs i x hi
  apply Nat.eq_of_testBit_eq
  intro p
  rw [Nat.testBit_or, Nat.testBit_xor, Nat.testBit_and]
  have hlen : (xs.set i x).length = xs.length := List.length_set ..
  have hno' : ∀ j a b, j < xs.length → a < w → b < w →
      l.bit xs.length w j a = l.bit xs.length w i b → j = i ∧ a = b :=
    fun j a b hj ha hb heq => hno xs.length w j i a b hj hi ha hb heq
  rw [testBit_rowMask l xs.length w i p hno', testBit_rowBits l xs.length w i x p hno']
  -- characterize images via testBit_image
  have himg_orig : (image l w xs).testBit p =
      (xs.zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p)))) :=
    testBit_image l w xs p (fun i j a b hi hj ha hb => hno xs.length w i j a b hi hj ha hb)
  have himg_set : (image l w (xs.set i x)).testBit p =
      ((xs.set i x).zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p)))) := by
    rw [testBit_image l w (xs.set i x) p (by
      intro j1 j2 a b hj1 hj2 ha hb heq
      rw [hlen] at hj1 hj2 heq
      exact hno xs.length w j1 j2 a b hj1 hj2 ha hb heq)]
    rw [hlen]
  rw [himg_orig, himg_set]
  -- case on whether p is in row i
  by_cases hpi : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = true
  · -- p belongs to row i
    rw [List.any_eq_true] at hpi
    rcases hpi with ⟨b0, hb0, hbp0⟩
    simp only [Bool.and_eq_true, decide_eq_true_eq] at hbp0
    have hb0' : b0 < w := by simpa [mem_lanes] using hb0
    -- row mask at p is true
    -- original image at p = (xs[i]?.getD 0).testBit b0
    have horig : xs.zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p))) =
        (xs[i]?.getD 0).testBit b0 := by
      rw [Bool.eq_iff_iff]; constructor
      · intro h; rw [List.any_eq_true] at h
        rcases h with ⟨⟨y,j⟩, hjmem, hj⟩
        rw [List.any_eq_true] at hj
        rcases hj with ⟨b, hb, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hjl : j < xs.length := by
          have := List.mem_zipIdx_iff_getElem?.mp hjmem
          exact (List.getElem?_eq_some_iff.mp this).1
        have hb' : b < w := by simpa [mem_lanes] using hb
        have heq := hno xs.length w j i b b0 hjl hi hb' hb0' (hcond.2.trans hbp0.symm)
        obtain ⟨hji, hbb⟩ := heq
        subst j
        subst b
        have hsome : xs[i]? = some y := List.mem_zipIdx_iff_getElem?.mp hjmem
        have hy : y = xs[i]?.getD 0 := by rw [hsome]; rfl
        rw [← hy]; exact hcond.1
      · intro h; rw [List.any_eq_true]
        refine ⟨(xs[i]?.getD 0, i), ?_, ?_⟩
        · rw [List.mem_zipIdx_iff_getElem?]; simp [List.getElem?_eq_some_iff, hi]
        · rw [List.any_eq_true]; exact ⟨b0, hb0, by simp [hbp0, h]⟩
    -- set image at p = x.testBit b0
    have hset : (xs.set i x).zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p))) =
        x.testBit b0 := by
      rw [Bool.eq_iff_iff]; constructor
      · intro h; rw [List.any_eq_true] at h
        rcases h with ⟨⟨y,j⟩, hjmem, hj⟩
        rw [List.any_eq_true] at hj
        rcases hj with ⟨b, hb, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hjl : j < (xs.set i x).length := by
          have := List.mem_zipIdx_iff_getElem?.mp hjmem
          exact (List.getElem?_eq_some_iff.mp this).1
        rw [hlen] at hjl
        have hb' : b < w := by simpa [mem_lanes] using hb
        have heq := hno xs.length w j i b b0 hjl hi hb' hb0' (hcond.2.trans hbp0.symm)
        obtain ⟨hji, hbb⟩ := heq
        subst j
        subst b
        have hsome : (xs.set i x)[i]? = some y := List.mem_zipIdx_iff_getElem?.mp hjmem
        have hy : y = x := by
          have hs : some x = some y := by
            simpa [List.getElem?_set_self hi] using hsome
          cases hs
          rfl
        rw [← hy]; exact hcond.1
      · intro h; rw [List.any_eq_true]
        refine ⟨(x, i), ?_, ?_⟩
        · rw [List.mem_zipIdx_iff_getElem?]
          simp [List.getElem?_eq_some_iff, hlen, hi, List.getElem?_set_self]
        · rw [List.any_eq_true]; exact ⟨b0, hb0, by simp [hbp0, h]⟩
    -- rowBits at p = x.testBit b0
    have hrb : (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)) = x.testBit b0 := by
      rw [Bool.eq_iff_iff]; constructor
      · intro h; rw [List.any_eq_true] at h
        rcases h with ⟨b, hb, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hb' : b < w := by simpa [mem_lanes] using hb
        obtain ⟨_, rfl⟩ := hno xs.length w i i b b0 hi hi hb' hb0' (hcond.2.trans hbp0.symm)
        exact hcond.1
      · intro h; rw [List.any_eq_true]; exact ⟨b0, hb0, by simp [hbp0, h]⟩
    rw [show (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = true from by
      rw [List.any_eq_true]; exact ⟨b0, hb0, by simp [hbp0]⟩, horig, hset, hrb]
    cases (xs[i]?.getD 0).testBit b0 <;> cases x.testBit b0 <;> simp
  · -- p not in row i
    have hmask : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = false := by
      revert hpi; cases (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) <;> simp
    have hrb : (lanes w).any (fun b => x.testBit b && decide (l.bit xs.length w i b = p)) = false := by
      rw [Bool.eq_false_iff, ne_eq, List.any_eq_true]
      rintro ⟨b, hb, hcond⟩
      simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
      have : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = true := by
        rw [List.any_eq_true]; exact ⟨b, hb, by simp [hcond.2]⟩
      rw [hmask] at this; cases this
    -- both images agree at p
    have hagree : (xs.set i x).zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p))) =
        xs.zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p))) := by
      rw [Bool.eq_iff_iff]
      constructor
      · intro h
        rw [List.any_eq_true] at h ⊢
        rcases h with ⟨⟨y,j⟩, hjmem, hj⟩
        rw [List.any_eq_true] at hj
        rcases hj with ⟨b, hb, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hb' : b < w := by simpa [mem_lanes] using hb
        have hji : j ≠ i := by
          intro hji'
          subst j
          have ht : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = true := by
            rw [List.any_eq_true]; exact ⟨b, hb, by simp [hcond.2]⟩
          rw [hmask] at ht
          cases ht
        have hsome_set : (xs.set i x)[j]? = some y := List.mem_zipIdx_iff_getElem?.mp hjmem
        have hget : (xs.set i x)[j]? = xs[j]? := List.getElem?_set_ne (Ne.symm hji)
        have hsome_orig : xs[j]? = some y := by rw [← hget]; exact hsome_set
        refine ⟨(y, j), ?_, ?_⟩
        · rw [List.mem_zipIdx_iff_getElem?]
          exact hsome_orig
        · rw [List.any_eq_true]
          exact ⟨b, hb, by simp [hcond.1, hcond.2]⟩
      · intro h
        rw [List.any_eq_true] at h ⊢
        rcases h with ⟨⟨y,j⟩, hjmem, hj⟩
        rw [List.any_eq_true] at hj
        rcases hj with ⟨b, hb, hcond⟩
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        have hb' : b < w := by simpa [mem_lanes] using hb
        have hsome_orig : xs[j]? = some y := List.mem_zipIdx_iff_getElem?.mp hjmem
        have hjl : j < xs.length := (List.getElem?_eq_some_iff.mp hsome_orig).1
        have hji : j ≠ i := by
          intro hji'
          subst j
          have ht : (lanes w).any (fun b => decide (l.bit xs.length w i b = p)) = true := by
            rw [List.any_eq_true]; exact ⟨b, hb, by simp [hcond.2]⟩
          rw [hmask] at ht
          cases ht
        have hget : (xs.set i x)[j]? = xs[j]? := List.getElem?_set_ne (Ne.symm hji)
        refine ⟨(y, j), ?_, ?_⟩
        · rw [List.mem_zipIdx_iff_getElem?, hget]
          exact hsome_orig
        · rw [List.any_eq_true]
          exact ⟨b, hb, by simp [hcond.1, hcond.2]⟩
    rw [hmask, hrb, hagree]
    cases xs.zipIdx.any (fun (y,j) => (lanes w).any (fun b => y.testBit b && decide (l.bit xs.length w j b = p))) <;> simp


private theorem serpentine_nonoverlap : ∀ n w i j a b, i < n → j < n → a < w → b < w → layout.bit n w i a = layout.bit n w j b → i = j ∧ a = b := by
  intro n w i j a b hi hj ha hb h
  have hn : 0 < n := by omega
  have ht : ∀ c r, r < n → tpos n c r < n := by
    intro c r hr
    dsimp [tpos]
    split
    · exact hr
    · omega
  have hai : tpos n a i < n := ht a i hi
  have hbj : tpos n b j < n := ht b j hj
  have hab : a = b := by
    by_cases heq : a = b
    · exact heq
    · by_cases hlt_ab : a < b
      · have hlt1 : a * n + tpos n a i < a * n + n := Nat.add_lt_add_left hai (a * n)
        have hs : a + 1 ≤ b := by omega
        have hmul : (a + 1) * n ≤ b * n := Nat.mul_le_mul_right n hs
        have hmul' : a * n + n ≤ b * n := by simpa [Nat.succ_mul] using hmul
        have hle : b * n ≤ b * n + tpos n b j := by omega
        have hlt : a * n + tpos n a i < b * n + tpos n b j :=
          Nat.lt_of_lt_of_le (Nat.lt_of_lt_of_le hlt1 hmul') hle
        have hh : a * n + tpos n a i = b * n + tpos n b j := by
          simpa [SerpentinePlane.layout, tpos] using h
        rw [hh] at hlt
        exact (Nat.lt_irrefl _ hlt).elim
      · have hlt_ba : b < a := by omega
        have hlt1 : b * n + tpos n b j < b * n + n := Nat.add_lt_add_left hbj (b * n)
        have hs : b + 1 ≤ a := by omega
        have hmul : (b + 1) * n ≤ a * n := Nat.mul_le_mul_right n hs
        have hmul' : b * n + n ≤ a * n := by simpa [Nat.succ_mul] using hmul
        have hle : a * n ≤ a * n + tpos n a i := by omega
        have hlt : b * n + tpos n b j < a * n + tpos n a i :=
          Nat.lt_of_lt_of_le (Nat.lt_of_lt_of_le hlt1 hmul') hle
        have hh : b * n + tpos n b j = a * n + tpos n a i := by
          simpa [SerpentinePlane.layout, tpos] using h.symm
        rw [hh] at hlt
        exact (Nat.lt_irrefl _ hlt).elim
  subst b
  have htij : tpos n a i = tpos n a j := by
    have hh : a * n + tpos n a i = a * n + tpos n a j := by
      simpa [SerpentinePlane.layout, tpos] using h
    omega
  have hij : i = j := by
    dsimp [tpos] at htij
    by_cases hpar : a % 2 = 0
    · simpa [hpar] using htij
    · simp [hpar] at htij
      omega
  exact ⟨hij, rfl⟩

theorem sound_MaskedPatch : SerpentinePlane.MaskedPatch.Goal := by
  exact maskedPatch_of_nonoverlap layout serpentine_nonoverlap

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_SerpentinePlane_MaskedPatch
