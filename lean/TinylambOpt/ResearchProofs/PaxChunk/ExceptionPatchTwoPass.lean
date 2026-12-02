import TinylambOpt.ResearchGoals.PaxChunk.ExceptionPatchTwoPass

/-!
# Proofs for `PaxChunk.ExceptionPatchTwoPass`

Machine-checked proofs (zero `sorry`) of all 4 goals in
`TinylambOpt.ResearchGoals.PaxChunk.ExceptionPatchTwoPass`:
1. `twoPass_patch_equiv_perRow`
2. `twoPass_predMask_patch_sound`
3. `closedForm_sum_nullFree_and_noWrap_sound`
4. `closedForm_sum_single_null_counterexample`
-/

namespace TinylambOpt.ResearchProofs.PaxChunk.ExceptionPatchTwoPass

open TinylambOpt
open TinylambOpt.ResearchGoals.PaxChunk.ExceptionPatchTwoPass

/-! ## Helper lemmas for Goal 4.1 (Two-pass decode) -/

private theorem list_foldl_congr_mem {α β : Type} (xs : List α) (f g : β → α → β) (init : β)
    (h : ∀ acc, ∀ x ∈ xs, f acc x = g acc x) :
    xs.foldl f init = xs.foldl g init := by
  induction xs generalizing init with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.foldl_cons]
    rw [h init x (by simp)]
    exact ih (g init x) (fun acc y hy => h acc y (by simp [hy]))

private theorem foldl_set_length (excs : List (Nat × Int)) (arr : List Int) :
    (excs.foldl (fun a p => a.set p.1 p.2) arr).length = arr.length := by
  induction excs generalizing arr with
  | nil => rfl
  | cons p rest ih =>
    simp only [List.foldl_cons, ih, List.length_set]

private theorem lookupExc_cons_ne (p : Nat × Int) (rest : List (Nat × Int)) (i : Nat)
    (hne : p.1 ≠ i) :
    lookupExc (p :: rest) i = lookupExc rest i := by
  unfold lookupExc
  have hbeq : (p.1 == i) = false := beq_false_of_ne hne
  simp [hbeq]

private theorem lookupExc_cons_eq (p : Nat × Int) (rest : List (Nat × Int)) :
    lookupExc (p :: rest) p.1 = some p.2 := by
  unfold lookupExc
  simp

private theorem lookupExc_none_of_lt (excs : List (Nat × Int)) (i : Nat)
    (hLt : ∀ p ∈ excs, i < p.1) :
    lookupExc excs i = none := by
  unfold lookupExc
  induction excs with
  | nil => simp
  | cons p rest ih =>
    have hp : i < p.1 := hLt p (by simp)
    have hne : (p.1 == i) = false := beq_false_of_ne (by omega)
    simp only [List.find?_cons, hne]
    exact ih (fun q hq => hLt q (by simp [hq]))

private theorem foldl_set_getElem? (excs : List (Nat × Int)) (arr : List Int) (i : Nat)
    (hSorted : (excs.map Prod.fst).Pairwise (· < ·))
    (hBounds : ∀ p ∈ excs, p.1 < arr.length)
    (hi : i < arr.length) :
    (excs.foldl (fun a p => a.set p.1 p.2) arr)[i]? =
      some ((lookupExc excs i).getD (arr[i]?.getD 0)) := by
  induction excs generalizing arr with
  | nil =>
    simp [lookupExc, List.getElem?_eq_getElem hi]
  | cons p rest ih =>
    rw [List.map_cons, List.pairwise_cons] at hSorted
    rcases hSorted with ⟨hHead, hTail⟩
    have hpBound : p.1 < arr.length := hBounds p (by simp)
    have hRestBounds : ∀ q ∈ rest, q.1 < (arr.set p.1 p.2).length := by
      intro q hq
      rw [List.length_set]
      exact hBounds q (by simp [hq])
    have hiSet : i < (arr.set p.1 p.2).length := by rw [List.length_set]; exact hi
    rw [List.foldl_cons, ih (arr.set p.1 p.2) hTail hRestBounds hiSet]
    by_cases heq : p.1 = i
    · subst heq
      have hNone : lookupExc rest p.1 = none := by
        apply lookupExc_none_of_lt
        intro q hq
        exact hHead q.1 (List.mem_map.mpr ⟨q, hq, rfl⟩)
      rw [lookupExc_cons_eq, hNone, Option.getD_none, Option.getD_some]
      simp [List.getElem?_set_self hpBound]
    · rw [lookupExc_cons_ne p rest i heq, List.getElem?_set_ne heq]

/-! ## Helper lemmas for Goal 4.2 (Two-pass predicate mask) -/

private theorem mkBitMask64_foldl_step (f : Nat → Bool) (xs : List Nat)
    (acc : BitVec 64) (i : Nat) (hi : i < 64) (hxs : ∀ x ∈ xs, x < 64) :
    (xs.foldl (fun a j => if f j then a ||| (1#64 <<< j) else a) acc).getLsbD i =
      (acc.getLsbD i || (decide (i ∈ xs) && f i)) := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    have hx64 : x < 64 := hxs x (by simp)
    have hxs' : ∀ y ∈ xs, y < 64 := fun y hy => hxs y (by simp [hy])
    rw [List.foldl_cons, ih _ hxs']
    by_cases hfx : f x
    · simp only [hfx, ↓reduceIte, BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft,
                 BitVec.getLsbD_one, hi, decide_true, Bool.true_and, List.mem_cons]
      by_cases hix : i = x
      · subst hix; simp [hx64, hfx]
      · have hne : ¬(i < x) → i - x ≠ 0 := by omega
        by_cases hlt : i < x
        · simp [hlt, hix]
        · simp [hlt, hne hlt, hix]
    · simp only [hfx, Bool.false_eq_true, ↓reduceIte, List.mem_cons]
      by_cases hix : i = x
      · subst hix; simp [hfx]
      · simp [hix]

private theorem mkBitMask64_getLsbD (f : Nat → Bool) (i : Nat) (hi : i < 64) :
    (mkBitMask64 f).getLsbD i = f i := by
  unfold mkBitMask64
  rw [mkBitMask64_foldl_step f (List.range 64) 0#64 i hi (fun x hx => List.mem_range.mp hx)]
  simp [List.mem_range, hi]

private theorem patchBit64_getLsbD (m : BitVec 64) (pos : Nat) (b : Bool) (i : Nat)
    (hpos : pos < 64) (hi : i < 64) :
    (patchBit64 m pos b).getLsbD i = if pos == i then b else m.getLsbD i := by
  unfold patchBit64
  by_cases heq : pos = i
  · subst heq
    cases b <;> simp [hpos]
  · have hbeq : (pos == i) = false := beq_false_of_ne heq
    by_cases hlt : i < pos
    · cases b <;> simp [hbeq, hi, hlt]
    · have hne : i - pos ≠ 0 := by omega
      cases b <;> simp [hbeq, hi, hlt, hne]

private theorem foldl_patchBit64_getLsbD (excs : List (Nat × Int)) (pred : Int → Bool)
    (m : BitVec 64) (i : Nat)
    (hSorted : (excs.map Prod.fst).Pairwise (· < ·))
    (hBounds : ∀ p ∈ excs, p.1 < 64)
    (hi : i < 64) :
    (excs.foldl (fun acc p => patchBit64 acc p.1 (pred p.2)) m).getLsbD i =
      match lookupExc excs i with
      | some v => pred v
      | none => m.getLsbD i := by
  induction excs generalizing m with
  | nil => simp [lookupExc]
  | cons p rest ih =>
    rw [List.map_cons, List.pairwise_cons] at hSorted
    rcases hSorted with ⟨hHead, hTail⟩
    have hp64 : p.1 < 64 := hBounds p (by simp)
    have hRest64 : ∀ q ∈ rest, q.1 < 64 := fun q hq => hBounds q (by simp [hq])
    rw [List.foldl_cons, ih (patchBit64 m p.1 (pred p.2)) hTail hRest64]
    by_cases heq : p.1 = i
    · subst heq
      have hNone : lookupExc rest p.1 = none := by
        apply lookupExc_none_of_lt
        intro q hq
        exact hHead q.1 (List.mem_map.mpr ⟨q, hq, rfl⟩)
      rw [lookupExc_cons_eq, hNone, patchBit64_getLsbD m p.1 (pred p.2) p.1 hp64 hi]
      simp
    · rw [lookupExc_cons_ne p rest i heq, patchBit64_getLsbD m p.1 (pred p.2) i hp64 hi]
      simp [beq_false_of_ne heq]

/-! ## Helper lemmas for Goal 4.3 (Closed-form affine SUM) -/

private theorem foldl_add_init (xs : List Int) (init : Int) :
    xs.foldl (· + ·) init = init + xs.foldl (· + ·) 0 := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, Int.zero_add]
    rw [ih (init + x), ih x]
    omega

private theorem foldl_add_set (arr : List Int) (pos : Nat) (val : Int) (hpos : pos < arr.length) :
    (arr.set pos val).foldl (· + ·) 0 = arr.foldl (· + ·) 0 + (val - arr[pos]) := by
  induction arr generalizing pos with
  | nil => simp at hpos
  | cons x xs ih =>
    cases pos with
    | zero =>
      simp only [List.set_cons_zero, List.foldl_cons, Int.zero_add, List.getElem_cons_zero]
      rw [foldl_add_init xs val, foldl_add_init xs x]
      omega
    | succ p =>
      have hp : p < xs.length := by simpa using hpos
      simp only [List.set_cons_succ, List.foldl_cons, Int.zero_add, List.getElem_cons_succ]
      rw [foldl_add_init (xs.set p val) x, foldl_add_init xs x, ih p hp]
      omega

private theorem foldl_set_sum (excs : List (Nat × Int)) (arr : List Int) (base : Int)
    (hSorted : (excs.map Prod.fst).Pairwise (· < ·))
    (hBounds : ∀ p ∈ excs, p.1 < arr.length)
    (hBase : base = arr.foldl (· + ·) 0) :
    (excs.foldl (fun a p => a.set p.1 p.2) arr).foldl (· + ·) 0 =
      excs.foldl (fun acc p => acc + (p.2 - arr[p.1]?.getD 0)) base := by
  subst hBase
  induction excs generalizing arr with
  | nil => simp
  | cons p rest ih =>
    rw [List.map_cons, List.pairwise_cons] at hSorted
    rcases hSorted with ⟨hHead, hTail⟩
    have hp : p.1 < arr.length := hBounds p (by simp)
    have hRestBounds : ∀ q ∈ rest, q.1 < (arr.set p.1 p.2).length := by
      intro q hq
      rw [List.length_set]
      exact hBounds q (by simp [hq])
    rw [List.foldl_cons, List.foldl_cons, ih (arr.set p.1 p.2) hTail hRestBounds,
        foldl_add_set arr p.1 p.2 hp, List.getElem?_eq_getElem hp, Option.getD_some]
    apply list_foldl_congr_mem
    intro acc q hq
    have hqLt : p.1 < q.1 := hHead q.1 (List.mem_map.mpr ⟨q, hq, rfl⟩)
    have hNe : p.1 ≠ q.1 := by omega
    rw [List.getElem?_set_ne hNe]

private theorem affine_range_sum (baseVal step : Int) (rc : Nat) :
    ((List.range rc).map (affineModel baseVal step)).foldl (· + ·) 0 =
      (rc : Int) * baseVal + step * (((rc * (rc - 1)) / 2 : Nat) : Int) := by
  induction rc with
  | zero => simp
  | succ n ih =>
    rw [List.range_succ, List.map_append, List.foldl_append, List.map_cons, List.map_nil,
        List.foldl_cons, List.foldl_nil, ih]
    unfold affineModel
    have hTri : ((n + 1) * n) / 2 = (n * (n - 1)) / 2 + n := by
      cases n with
      | zero => simp
      | succ m =>
        have h1 : (m + 2) * (m + 1) = (m + 1) * m + 2 * (m + 1) := by
          simp only [Nat.add_mul, Nat.mul_add]
          omega
        rw [h1, Nat.add_mul_div_left _ _ (by decide)]
        simp [Nat.add_comm]
    simp only [Nat.add_sub_cancel, hTri, Int.natCast_add, Int.natCast_one,
               Int.add_mul, Int.one_mul, Int.mul_add]
    omega

private theorem foldCheckedSum_map_some (xs : List Int) (acc : Int)
    (hSafe : ∀ k : Nat, k ≤ xs.length → InI64 ((xs.take k).foldl (· + ·) acc)) :
    foldCheckedSum acc (xs.map some) = some (xs.foldl (· + ·) acc) := by
  induction xs generalizing acc with
  | nil => simp [foldCheckedSum]
  | cons x xs ih =>
    have h1 : InI64 (acc + x) := by
      have h := hSafe 1 (by simp)
      simpa using h
    unfold InI64 at h1
    simp only [List.map_cons, foldCheckedSum, h1, and_self, ↓reduceIte, List.foldl_cons]
    apply ih (acc + x)
    intro k hk
    have h := hSafe (k + 1) (by simpa using Nat.add_le_add_right hk 1)
    simpa [List.take_succ_cons] using h

/-! ## Proofs of the 4 Goals -/

/-- ✅ Proof of Goal 4.1 (`TwoPassPatchEquivPerRow.Goal`). -/
theorem twoPass_patch_equiv_perRow : TwoPassPatchEquivPerRow.Goal := by
  intro base excs rc hSorted hBounds
  unfold twoPassDecode perRowDecode
  apply List.ext_getElem?
  intro i
  by_cases hi : i < rc
  · have hLen : ((List.range rc).map base).length = rc := by simp
    have hBounds' : ∀ p ∈ excs, p.1 < ((List.range rc).map base).length := by
      intro p hp; rw [hLen]; exact hBounds p hp
    rw [foldl_set_getElem? excs ((List.range rc).map base) i hSorted hBounds' (by rw [hLen]; exact hi)]
    simp [hi]
  · have hLen1 : (excs.foldl (fun a p => a.set p.1 p.2) ((List.range rc).map base)).length = rc := by
      rw [foldl_set_length]; simp
    have hLen2 : ((List.range rc).map (fun i => (lookupExc excs i).getD (base i))).length = rc := by
      simp
    rw [List.getElem?_eq_none (by rw [hLen1]; omega),
        List.getElem?_eq_none (by rw [hLen2]; omega)]

/-- ✅ Proof of Goal 4.2 (`TwoPassPredMaskPatchSound.Goal`). -/
theorem twoPass_predMask_patch_sound : TwoPassPredMaskPatchSound.Goal := by
  intro base excs pred i hSorted hBounds hi
  unfold twoPassPredMask
  rw [foldl_patchBit64_getLsbD excs pred _ i hSorted hBounds hi,
      mkBitMask64_getLsbD (fun j => pred (base j)) i hi]
  cases lookupExc excs i <;> rfl

/-- ✅ Proof of Goal 4.3 (`ClosedFormSumNullFreeAndNoWrapSound.Goal`). -/
theorem closedForm_sum_nullFree_and_noWrap_sound : ClosedFormSumNullFreeAndNoWrapSound.Goal := by
  intro baseVal step rc excs hSorted hBounds decoded hSafe
  have hDecLen : decoded.length = rc := by simp [decoded, perRowDecode]
  have hChecked : foldCheckedSum 0 (decoded.map some) = some (decoded.foldl (· + ·) 0) :=
    foldCheckedSum_map_some decoded 0 (fun k hk => hSafe k (by rw [← hDecLen]; exact hk))
  rw [hChecked]
  congr 1
  have hEq : decoded = twoPassDecode (affineModel baseVal step) excs rc :=
    (twoPass_patch_equiv_perRow (affineModel baseVal step) excs rc hSorted hBounds).symm
  rw [hEq]
  unfold twoPassDecode closedFormAffineSum
  have hLen : ((List.range rc).map (affineModel baseVal step)).length = rc := by simp
  have hBounds' : ∀ p ∈ excs, p.1 < ((List.range rc).map (affineModel baseVal step)).length := by
    intro p hp; rw [hLen]; exact hBounds p hp
  rw [foldl_set_sum excs ((List.range rc).map (affineModel baseVal step))
        ((rc : Int) * baseVal + step * (((rc * (rc - 1)) / 2 : Nat) : Int))
        hSorted hBounds' (affine_range_sum baseVal step rc).symm]
  apply list_foldl_congr_mem
  intro acc p hp
  have hpRc : p.1 < rc := hBounds p hp
  simp [hpRc]

/-- ✅ Proof of Goal 4.4 (`ClosedFormSumSingleNullCounterexample.Goal`). -/
theorem closedForm_sum_single_null_counterexample : ClosedFormSumSingleNullCounterexample.Goal := by
  refine ⟨1, 0, 1, 0, by decide, ?_⟩
  decide

end TinylambOpt.ResearchProofs.PaxChunk.ExceptionPatchTwoPass

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
