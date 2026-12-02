import TinylambOpt.BranchlessJitCodegen

/-!
# PaxChunk Class 3: Exception-Patched & Two-Pass Model Kernels

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for exception-patched
and parametric encodings (`kPfor`, `kFastPfor`, `kDeltaFastPfor`, `kTopk`, `kFreq`,
`kArith`, `kPla`, `kMod`, `kLane`, `kAlp`).
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.ExceptionPatchTwoPass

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

end TinylambOpt.ResearchGoals.PaxChunk.ExceptionPatchTwoPass

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
