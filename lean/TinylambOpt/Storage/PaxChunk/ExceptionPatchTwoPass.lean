import TinylambOpt.JitSimd.BranchlessJitCodegen

/-!
# PaxChunk Class 3: Exception-Patched & Two-Pass Model Kernels

Formal specifications and machine-checked proofs for exception-patched and
parametric `PaxChunk` encodings (`kPfor`, `kFastPfor`, `kDeltaFastPfor`,
`kTopk`, `kFreq`, `kArith`, `kPla`, `kMod`, `kLane`, `kAlp`), covering:

1. `twoPass_patch_equiv_perRow`: branchless base fill followed by sorted
   exception scatter equals one-pass per-row branching decode.
2. `twoPass_predMask_patch_sound`: base-mask evaluation followed by exception
   bit-patching matches per-row predicate evaluation.
3. `closedForm_sum_nullFree_and_noWrap_sound`: `O(1 + |excs|)` closed-form
   affine `SUM` matches checked sequential `foldCheckedSum` when null-free and
   prefix-safe in signed 64-bit arithmetic.
4. `closedForm_sum_single_null_counterexample`: counterexample showing that an
   unguarded closed-form `SUM` is unsound in the presence of even a single NULL.
-/

namespace TinylambOpt.Storage.PaxChunk.ExceptionPatchTwoPass

open TinylambOpt

/-- Lookup the exception override for row `i` in a list of `(pos, val)` pairs. -/
def lookupExc (excs : List (Nat × Int)) (i : Nat) : Option Int :=
  (excs.find? (fun p => p.1 == i)).map Prod.snd

/-- Reference 1-pass per-row branching decode: use exception value if present, else `base i`. -/
def perRowDecode (base : Nat → Int) (excs : List (Nat × Int)) (rc : Nat) : List Int :=
  (List.range rc).map (fun i => (lookupExc excs i).getD (base i))

/-- Pass 1 (branchless base array fill) + Pass 2 (exception scatter). -/
def twoPassDecode (base : Nat → Int) (excs : List (Nat × Int)) (rc : Nat) : List Int :=
  let pass1 := (List.range rc).map base
  excs.foldl (fun arr p => arr.set p.1 p.2) pass1

/-- Set or clear bit `pos` of a 64-bit mask without branching on other lanes. -/
def patchBit64 (mask : BitVec 64) (pos : Nat) (b : Bool) : BitVec 64 :=
  if b then mask ||| (1#64 <<< pos)
  else mask &&& ~~~(1#64 <<< pos)

/-- Build a 64-bit mask from a per-lane predicate. -/
def mkBitMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl (fun acc i => if f i then acc ||| (1#64 <<< i) else acc) 0#64

/-- Pass 1 (branchless predicate mask on base values) + Pass 2 (patch bits at exception positions). -/
def twoPassPredMask (base : Nat → Int) (excs : List (Nat × Int)) (pred : Int → Bool) :
    BitVec 64 :=
  let baseMask : BitVec 64 := mkBitMask64 (fun i => pred (base i))
  excs.foldl (fun m p => patchBit64 m p.1 (pred p.2)) baseMask

/-- Affine/arithmetic model value at row `i` (`kArith` / `kPla` segment). -/
def affineModel (baseVal step : Int) (i : Nat) : Int :=
  baseVal + step * (i : Int)

/-- `O(1 + |excs|)` closed-form `SUM` for an affine model with exception deltas:
    `rc * baseVal + step * (rc * (rc - 1) / 2) + ∑ (val - model(pos))`. -/
def closedFormAffineSum (baseVal step : Int) (rc : Nat) (excs : List (Nat × Int)) : Int :=
  let tri : Int := ((rc * (rc - 1)) / 2 : Nat)
  let baseSum : Int := (rc : Int) * baseVal + step * tri
  excs.foldl (fun acc p => acc + (p.2 - affineModel baseVal step p.1)) baseSum

-- Sanity checks on `twoPassDecode` and `closedFormAffineSum`.
#guard twoPassDecode (fun i => (i : Int) * 10) [(1, 99), (3, -5)] 4 == [0, 99, 20, -5]
#guard closedFormAffineSum 10 2 4 [(1, 100)] == (10 + 100 + 14 + 16)

/-- **Goal 4.1 (`TwoPassPatchEquivPerRow`)**:
    When `excs` has strictly increasing positions (`Pairwise (<)`) and all positions `< rc`,
    Pass 1 (branchless base fill) followed by Pass 2 (exception scatter) produces the
    exact same vector as 1-pass per-row branching decode. -/
def TwoPassPatchEquivPerRow.Goal : Prop :=
  ∀ (base : Nat → Int) (excs : List (Nat × Int)) (rc : Nat),
    (excs.map Prod.fst).Pairwise (· < ·) →
    (∀ p ∈ excs, p.1 < rc) →
    twoPassDecode base excs rc = perRowDecode base excs rc

/-- **Goal 4.2 (`TwoPassPredMaskPatchSound`)**:
    When `excs` has strictly increasing positions `< 64`, computing the 64-row predicate
    bitmask branchlessly on base values and patching bit `pos` for each `(pos, val) ∈ excs`
    equals the per-row predicate mask of the decoded column (prior to `null_bitmaps`). -/
def TwoPassPredMaskPatchSound.Goal : Prop :=
  ∀ (base : Nat → Int) (excs : List (Nat × Int)) (pred : Int → Bool) (i : Nat),
    (excs.map Prod.fst).Pairwise (· < ·) →
    (∀ p ∈ excs, p.1 < 64) →
    i < 64 →
    (twoPassPredMask base excs pred).getLsbD i =
      pred ((lookupExc excs i).getD (base i))

/-- **Goal 4.3 (`ClosedFormSumNullFreeAndNoWrapSound`)**:
    For an affine model column (`kArith` / `kPla`) with sorted unique exceptions `< rc`,
    under `noNulls` (`some` on every row) and prefix-envelope `InI64` safety (every prefix
    partial sum fits in signed 64-bit), the `O(1 + |excs|)` closed-form `SUM` matches
    the reference checked sequential sum `foldCheckedSum`. -/
def ClosedFormSumNullFreeAndNoWrapSound.Goal : Prop :=
  ∀ (baseVal step : Int) (rc : Nat) (excs : List (Nat × Int)),
    (excs.map Prod.fst).Pairwise (· < ·) →
    (∀ p ∈ excs, p.1 < rc) →
    let decoded := perRowDecode (affineModel baseVal step) excs rc
    (∀ k : Nat, k ≤ rc → InI64 ((decoded.take k).foldl (· + ·) 0)) →
    foldCheckedSum 0 (decoded.map some) = some (closedFormAffineSum baseVal step rc excs)

/-- **Goal 4.4 (`ClosedFormSumSingleNullCounterexample`)**:
    If even a single row in the selection is NULL, applying the unguarded closed-form
    model `SUM` produces a wrong result compared to SQL `SUM` (`foldCheckedSum`). -/
def ClosedFormSumSingleNullCounterexample.Goal : Prop :=
  ∃ (baseVal step : Int) (rc : Nat) (nullPos : Nat),
    nullPos < rc ∧
    let rows : List (Option Int) :=
      (List.range rc).map (fun i => if i == nullPos then none else some (affineModel baseVal step i))
    foldCheckedSum 0 rows ≠ some (closedFormAffineSum baseVal step rc [])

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

/-- Proof of Goal 4.1 (`TwoPassPatchEquivPerRow.Goal`). -/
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

/-- Proof of Goal 4.2 (`TwoPassPredMaskPatchSound.Goal`). -/
theorem twoPass_predMask_patch_sound : TwoPassPredMaskPatchSound.Goal := by
  intro base excs pred i hSorted hBounds hi
  unfold twoPassPredMask
  rw [foldl_patchBit64_getLsbD excs pred _ i hSorted hBounds hi,
      mkBitMask64_getLsbD (fun j => pred (base j)) i hi]
  cases lookupExc excs i <;> rfl

/-- Proof of Goal 4.3 (`ClosedFormSumNullFreeAndNoWrapSound.Goal`). -/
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

/-- Proof of Goal 4.4 (`ClosedFormSumSingleNullCounterexample.Goal`). -/
theorem closedForm_sum_single_null_counterexample : ClosedFormSumSingleNullCounterexample.Goal := by
  refine ⟨1, 0, 1, 0, by decide, ?_⟩
  decide

end TinylambOpt.Storage.PaxChunk.ExceptionPatchTwoPass

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
