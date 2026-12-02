import TinylambOpt.BranchlessJitCodegen

/-!
# PaxChunk Semantics Foundation: Null Bitmaps, 64-Row Masks, Tail Padding, and ZoneMaps

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) capturing the core
null-handling and bitmask semantics shared across all 67 `LSTable` / `PaxChunk`
column encodings in Tinylamb.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-- Exact 3-stage bit reversal on a byte, matching `Rle8ReverseByte` in
    `table/pax_chunk/pax_chunk_codecs.cpp`. -/
def rle8ReverseByte (v : BitVec 8) : BitVec 8 :=
  let v1 := ((v &&& 0x55#8) <<< 1) ||| ((v &&& 0xAA#8) >>> 1)
  let v2 := ((v1 &&& 0x33#8) <<< 2) ||| ((v1 &&& 0xCC#8) >>> 2)
  (v2 <<< 4) ||| (v2 >>> 4)

/-- MSB-first per-byte null test, matching `CellIsNull(null_bmp, row)`:
    bit `7 - (row % 8)` of byte `row / 8`. -/
def cellIsNull (nullBmp : List (BitVec 8)) (row : Nat) : Bool :=
  let b := nullBmp[row / 8]?.getD 0#8
  b.getLsbD (7 - (row % 8))

/-- Assemble 8 consecutive MSB-first null-bitmap bytes into a single LSB-first
    64-bit word via `rle8ReverseByte`, matching `AndNotColumnNulls` in
    `table/pax_chunk/pax_chunk_aggregate.cpp`. -/
def msbBytesToLsbWord (bytes : List (BitVec 8)) : BitVec 64 :=
  (List.range 8).foldl
    (fun acc k =>
      let rev := rle8ReverseByte (bytes[k]?.getD 0#8)
      acc ||| (rev.zeroExtend 64 <<< (8 * k)))
    0#64

/-- Valid-row bitmask for a 64-row word containing `rc` logical rows (`rc ≤ 64`):
    low `min 64 rc` bits are 1, high padding bits are 0. -/
def tailValidMask (rc : Nat) : BitVec 64 :=
  BitVec.ofNat 64 (2 ^ (min 64 rc) - 1)

/-- Popcount of a 64-bit mask over lanes `0..63`. -/
def maskPopcount (w : BitVec 64) : Nat :=
  ((List.range 64).filter w.getLsbD).length

/-- Sum of values at selected lanes of a 64-row word. -/
def maskSum (vals : Nat → Int) (sel : BitVec 64) : Int :=
  ((List.range 64).filter sel.getLsbD).foldl (fun acc i => acc + vals i) 0

/-- Minimum of values at selected lanes of a 64-row word (`none` if empty). -/
def maskMin (vals : Nat → Int) (sel : BitVec 64) : Option Int :=
  ((List.range 64).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (min m (vals i)))
    none

/-- Maximum of values at selected lanes of a 64-row word (`none` if empty). -/
def maskMax (vals : Nat → Int) (sel : BitVec 64) : Option Int :=
  ((List.range 64).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (max m (vals i)))
    none

/-- Prefix-bounded logical aggregation helpers over `0..rc-1`. -/
def prefixPopcount (sel : BitVec 64) (rc : Nat) : Nat :=
  ((List.range (min 64 rc)).filter sel.getLsbD).length

def prefixSum (vals : Nat → Int) (sel : BitVec 64) (rc : Nat) : Int :=
  ((List.range (min 64 rc)).filter sel.getLsbD).foldl (fun acc i => acc + vals i) 0

def prefixMin (vals : Nat → Int) (sel : BitVec 64) (rc : Nat) : Option Int :=
  ((List.range (min 64 rc)).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (min m (vals i)))
    none

def prefixMax (vals : Nat → Int) (sel : BitVec 64) (rc : Nat) : Option Int :=
  ((List.range (min 64 rc)).filter sel.getLsbD).foldl
    (fun acc i =>
      match acc with
      | none => some (vals i)
      | some m => some (max m (vals i)))
    none

/-- Lift a raw 64-row predicate bitmask and LSB-first null mask into a 3VL `BitMask64`. -/
def liftRawPredMask (rawMatch nullMask : BitVec 64) : BitMask64 :=
  { trueMask := rawMatch &&& ~~~nullMask
    nullMask := nullMask }

/-- Reference SQL 3VL evaluation of a single-column predicate on `Option Int`. -/
def evalPred3vl (pred : Int → Bool) : Option Int → SqlBool
  | none => .tNull
  | some v => if pred v then .tTrue else .tFalse

-- Sanity checks on `rle8ReverseByte` and `msbBytesToLsbWord`.
#guard rle8ReverseByte 0x80#8 == 0x01#8
#guard rle8ReverseByte 0x01#8 == 0x80#8
#guard (msbBytesToLsbWord [0x80#8]).getLsbD 0 == true
#guard (msbBytesToLsbWord [0x80#8]).getLsbD 7 == false

/-- **Goal 1.1 (`MsbNullByteToLsbWordExact`)**:
    Converting 8 bytes of MSB-first `null_bitmaps` via `Rle8ReverseByte` into an
    LSB-first `BitVec 64` matches `CellIsNull` at every lane `i < 64`. -/
def MsbNullByteToLsbWordExact.Goal : Prop :=
  ∀ (nullBmp : List (BitVec 8)) (i : Nat),
    i < 64 →
    (msbBytesToLsbWord nullBmp).getLsbD i = cellIsNull nullBmp i

/-- **Goal 1.2 (`RawPredMaskToKleene3vlSound`)**:
    Evaluating predicates branchlessly on raw decoded payloads (where NULL slots may
    hold arbitrary garbage, e.g. `0`), lifting to `BitMask64 := ⟨rawMatch &&& ~~~nullMask, nullMask⟩`,
    and composing via Kleene 3VL (`not`, `and`, `or`) plus `WHERE` (`trueMask &&& ~~~nullMask`)
    matches row-wise `SqlBool` semantics at every lane `i < 64`. -/
def RawPredMaskToKleene3vlSound.Goal : Prop :=
  ∀ (predA predB : Int → Bool)
    (rawValsA rawValsB : Nat → Int)
    (rawMatchA rawMatchB nullMaskA nullMaskB : BitVec 64)
    (i : Nat),
    i < 64 →
    (∀ j : Nat, j < 64 → rawMatchA.getLsbD j = predA (rawValsA j)) →
    (∀ j : Nat, j < 64 → rawMatchB.getLsbD j = predB (rawValsB j)) →
    let colA := fun j => if nullMaskA.getLsbD j then none else some (rawValsA j)
    let colB := fun j => if nullMaskB.getLsbD j then none else some (rawValsB j)
    let mA := liftRawPredMask rawMatchA nullMaskA
    let mB := liftRawPredMask rawMatchB nullMaskB
    let sA := evalPred3vl predA (colA i)
    let sB := evalPred3vl predB (colB i)
    (mA.not).laneAt i = sA.not ∧
    (mA.and mB).laneAt i = sA.and sB ∧
    (mA.or mB).laneAt i = sA.or sB ∧
    ((mA.trueMask &&& ~~~mA.nullMask).getLsbD i = sA.inWhere)

/-- **Goal 1.3 (`TailWordValidMaskSound`)**:
    When a final 64-row word has `rc ≤ 64` logical rows, masking the selection word
    with `tailValidMask rc` guarantees that word-level `COUNT`, `SUM`, `MIN`, and `MAX`
    agree with the logical prefix `[0, rc)` regardless of arbitrary high padding bits. -/
def TailWordValidMaskSound.Goal : Prop :=
  ∀ (rc : Nat) (sel : BitVec 64) (vals : Nat → Int),
    rc ≤ 64 →
    let masked := sel &&& tailValidMask rc
    maskPopcount masked = prefixPopcount sel rc ∧
    maskSum vals masked = prefixSum vals sel rc ∧
    maskMin vals masked = prefixMin vals sel rc ∧
    maskMax vals masked = prefixMax vals sel rc

/-- **Goal 1.4 (`ZoneMapNullZeroOverlapSound`)**:
    A row-group ZoneMap `[zMin, zMax]` summarizes non-NULL values only, while NULL
    slots may store raw `0` in compressed buffers. If `pred` is false on every
    integer in `[zMin, zMax]`, then after `AndNotColumnNulls` (`&&& ~~~nullMask`)
    no logical row passes—even when `pred 0 = true` and NULLs are present. -/
def ZoneMapNullZeroOverlapSound.Goal : Prop :=
  ∀ (zMin zMax : Int) (pred : Int → Bool)
    (rawVals : Nat → Int) (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (∀ v : Int, zMin ≤ v ∧ v ≤ zMax → pred v = false) →
    (∀ i : Nat, i < rc →
      nullMask.getLsbD i = false → zMin ≤ rawVals i ∧ rawVals i ≤ zMax) →
    (∀ i : Nat, i < rc → rawMatch.getLsbD i = pred (rawVals i)) →
    (rawMatch &&& ~~~nullMask &&& tailValidMask rc) = 0#64

/-- **Goal 1.5 (`OmitAndNotNullsCounterexample`)**:
    Omitting `AndNotColumnNulls` when NULL slots decode to raw `0` is unsound:
    there exists a nullable 1-row batch (with a NULL slot holding raw `0`) where
    evaluating `v ≥ 0` or `NOT (v = 1)` without masking by `~~~nullMask` erroneously
    accepts the NULL row. -/
def OmitAndNotNullsCounterexample.Goal : Prop :=
  ∃ (rawVal : Int) (nullMask : BitVec 64),
    rawVal = 0 ∧
    nullMask.getLsbD 0 = true ∧
    let predGe0 : Int → Bool := fun v => decide (v ≥ 0)
    let predNe1 : Int → Bool := fun v => !(decide (v = 1))
    let rawMaskGe0 : BitVec 64 := if predGe0 rawVal then 1#64 else 0#64
    let rawMaskNe1 : BitVec 64 := if predNe1 rawVal then 1#64 else 0#64
    rawMaskGe0.getLsbD 0 ≠ (evalPred3vl predGe0 none).inWhere ∧
    rawMaskNe1.getLsbD 0 ≠ ((evalPred3vl (fun v => decide (v = 1)) none).not).inWhere

end TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- expression/jit.cpp
