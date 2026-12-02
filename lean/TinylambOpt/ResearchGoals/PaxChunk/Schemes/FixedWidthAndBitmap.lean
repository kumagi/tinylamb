import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-!
# PaxChunk Schemes — Family A: Fixed-Width, FOR, Bit-Packed, Bit-Sliced & Bitmap (12 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 12 fixed-width,
frame-of-reference, bit-packed, bit-sliced, and bitmap schemes in `PaxChunk::Scheme`:
- `0: kPlain`
- `1: kConst`
- `3: kForBp`
- `6: kBitmap`
- `8: kBitWeave`
- `13: kByteSlice`
- `34: kPBitS`
- `40: kBp128`
- `46: kWah`
- `48: kSimple8b`
- `50: kStreamVByte`
- `53: kSimdFor`
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.Schemes.FixedWidthAndBitmap

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-- Helper: build a 64-bit LSB-first mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

/-- Helper: unsigned zigzag encode of a signed integer into `Nat`. -/
def zigzagEncode (x : Int) : Nat :=
  if x ≥ 0 then 2 * x.toNat else 2 * (-x - 1).toNat + 1

/-- Helper: zigzag decode of a natural number back into `Int`. -/
def zigzagDecode (u : Nat) : Int :=
  if u % 2 == 0 then (u / 2 : Int) else -((u / 2 : Int) + 1)

/-- Helper: decode a `kWah` word stream into a list of Booleans (63 bits per literal
    word; `63 * count` copies of `bit` per fill word). -/
inductive WahWord where
  | literal (bits63 : BitVec 63) : WahWord
  | fill (bit : Bool) (count : Nat) : WahWord
  deriving Repr, DecidableEq

def decodeWahWord : WahWord → List Bool
  | .literal bits63 => (List.range 63).map (fun j => bits63.getLsbD (62 - j))
  | .fill b cnt => List.replicate (63 * cnt) b

def decodeWahStream (words : List WahWord) : List Bool :=
  words.foldl (fun acc w => acc ++ decodeWahWord w) []

/-- Helper: Simple8b selector table (modes `0..15`): `(itemsPerWord, bitWidth)`. -/
def simple8bMode (sel : Nat) : Nat × Nat :=
  match sel with
  | 0 => (240, 0)
  | 1 => (120, 0)
  | 2 => (60, 1)
  | 3 => (30, 2)
  | 4 => (20, 3)
  | 5 => (15, 4)
  | 6 => (12, 5)
  | 7 => (10, 6)
  | 8 => (8, 7)
  | 9 => (7, 8)
  | 10 => (6, 10)
  | 11 => (5, 12)
  | 12 => (4, 15)
  | 13 => (3, 20)
  | 14 => (2, 30)
  | _ => (1, 60)

-- ============================================================================
-- Scheme 0: kPlain
-- ============================================================================

/-- **Goal (`Plain_RoundTrip`)**:
    Dense 8-byte little-endian `kPlain` encoding preserves every 64-bit value verbatim
    at every row `i < n`. -/
def Plain_RoundTrip.Goal : Prop :=
  ∀ (vals : List (BitVec 64)) (i : Nat),
    i < vals.length →
    (vals.map (fun v => BitVec.ofNat 64 v.toNat))[i]? = vals[i]?

/-- **Goal (`Plain_NullMaskAndNotSound`)**:
    Evaluating a branchless predicate over a 64-row `kPlain` slice and clearing
    null bits via `AndNotColumnNulls` (`&&& ~~~nullMask`) matches 3VL `WHERE`
    semantics regardless of the raw payload stored in NULL slots. -/
def Plain_NullMaskAndNotSound.Goal : Prop :=
  ∀ (pred : Int → Bool) (rawVals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMatch := mkMask64 (fun j => pred (rawVals j))
    let col := fun j => if nullMask.getLsbD j then none else some (rawVals j)
    (rawMatch &&& ~~~nullMask).getLsbD i = (evalPred3vl pred (col i)).inWhere

/-- **Goal (`Plain_FilteredSumMatchesScan`)**:
    Branchless `kPlain` filtered `COUNT`/`SUM` over a 64-row word masked by
    `sel &&& ~~~nullMask &&& tailValidMask rc` equals prefix-bounded logical
    `COUNT`/`SUM` over non-NULL matching rows in `[0, rc)`. -/
def Plain_FilteredSumMatchesScan.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 1: kConst
-- ============================================================================

/-- **Goal (`Const_RoundTrip`)**:
    A `kConst` region storing constant `c` decodes every row `i < n` to `c`. -/
def Const_RoundTrip.Goal : Prop :=
  ∀ (c : Int) (n i : Nat),
    i < n →
    (List.replicate n c)[i]? = some c

/-- **Goal (`Const_NullAwareCountSum`)**:
    For a `kConst(c)` region with a 64-row selection mask `sel` and null mask `nullMask`,
    `COUNT` equals `popcount(sel &&& ~~~nullMask &&& tailValidMask rc)` and `SUM` equals
    `c * COUNT` in O(1) without touching per-row payloads. -/
def Const_NullAwareCountSum.Goal : Prop :=
  ∀ (c : Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun _ => c) eff = c * (maskPopcount eff : Int)

/-- **Goal (`Const_PredicateBranchlessFold`)**:
    Evaluating any predicate `pred` on `kConst(c)` folds to either all-ones
    (`~~~nullMask &&& tailValidMask rc`) when `pred c = true` or `0#64` when
    `pred c = false`. -/
def Const_PredicateBranchlessFold.Goal : Prop :=
  ∀ (c : Int) (pred : Int → Bool) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let rawMask := if pred c then ~~~0#64 else 0#64
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    ∀ i : Nat, i < rc →
      eff.getLsbD i = (evalPred3vl pred (if nullMask.getLsbD i then none else some c)).inWhere

-- ============================================================================
-- Scheme 3: kForBp (Byte-Aligned Frame-of-Reference, bpv ∈ 1..8)
-- ============================================================================

/-- **Goal (`ForBp_RoundTrip`)**:
    For `bpv ∈ [1, 8]` and base `base : BitVec 64`, if every offset `v - base` fits in
    `8 * bpv` unsigned bits, storing the truncated `bpv`-byte offset and adding `base`
    modulo `2^64` recovers `v` exactly. -/
def ForBp_RoundTrip.Goal : Prop :=
  ∀ (bpv : Nat) (base v : BitVec 64),
    1 ≤ bpv → bpv ≤ 8 →
    (v - base).toNat < 2 ^ (8 * bpv) →
    base + BitVec.ofNat 64 ((v - base).toNat % (2 ^ (8 * bpv))) = v

/-- **Goal (`ForBp_NullZeroSafeUnderWrappingBase`)**:
    Even when `base > 0` and NULL slots store offset `0` (decoding to raw `base`),
    clearing `nullMask` via `&&& ~~~nullMask` makes the filtered predicate mask
    independent of the raw value stored in NULL slots. -/
def ForBp_NullZeroSafeUnderWrappingBase.Goal : Prop :=
  ∀ (pred : Int → Bool) (base : Int) (rawOffsets : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let dec := fun j => base + (if nullMask.getLsbD j then 0 else rawOffsets j)
    let rawMask := mkMask64 (fun j => pred (dec j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (base + rawOffsets i))).inWhere

/-- **Goal (`ForBp_RangeThresholdShift`)**:
    For unsigned non-wrapping `kForBp` offsets (`0 ≤ off < 2^(8*bpv)`), the predicate
    `base + off ≥ k` is equivalent to `off ≥ k - base` when `k ≥ base`, and identically
    `true` when `k ≤ base`, avoiding per-row addition of `base`. -/
def ForBp_RangeThresholdShift.Goal : Prop :=
  ∀ (base off k : Int),
    0 ≤ off →
    decide (base + off ≥ k) = (if k ≤ base then true else decide (off ≥ k - base))

-- ============================================================================
-- Scheme 6: kBitmap (Two-Valued Int64 Bitmap)
-- ============================================================================

/-- **Goal (`Bitmap_RoundTrip`)**:
    Encoding a two-valued column `{vTrue, vFalse}` (`vTrue ≠ vFalse`) as an MSB-first
    bitstream and decoding via `bit ? vTrue : vFalse` recovers every value exactly. -/
def Bitmap_RoundTrip.Goal : Prop :=
  ∀ (vTrue vFalse : Int) (bits : List Bool) (i : Nat),
    i < bits.length →
    vTrue ≠ vFalse →
    let vals := bits.map (fun b => if b then vTrue else vFalse)
    (if (bits[i]?.getD false) then vTrue else vFalse) = vals[i]?.getD 0

/-- **Goal (`Bitmap_NullMaskBitwiseSelect`)**:
    For a 64-row `kBitmap` word `bm` with `vTrue`, `vFalse`, evaluating any predicate
    `pred` reduces to a single bitwise mask (one of `0`, `bm`, `~~~bm`, `~~~0`)
    followed by `&&& ~~~nullMask`. -/
def Bitmap_NullMaskBitwiseSelect.Goal : Prop :=
  ∀ (vTrue vFalse : Int) (pred : Int → Bool) (bm nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask : BitVec 64 :=
      match pred vTrue, pred vFalse with
      | true, true => ~~~0#64
      | true, false => bm
      | false, true => ~~~bm
      | false, false => 0#64
    let v := if bm.getLsbD i then vTrue else vFalse
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some v)).inWhere

/-- **Goal (`Bitmap_PopcountSum`)**:
    Filtered `SUM` over a 64-row `kBitmap` word equals
    `popcount(eff &&& bm) * vTrue + popcount(eff &&& ~~~bm) * vFalse` without
    per-row branching or value materialization. -/
def Bitmap_PopcountSum.Goal : Prop :=
  ∀ (vTrue vFalse : Int) (bm sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    let vals := fun i => if bm.getLsbD i then vTrue else vFalse
    maskSum vals eff =
      (maskPopcount (eff &&& bm) : Int) * vTrue +
      (maskPopcount (eff &&& ~~~bm) : Int) * vFalse

-- ============================================================================
-- Scheme 8: kBitWeave (True Bit-Packed FOR, w ∈ 0..64)
-- ============================================================================

/-- **Goal (`BitWeave_RoundTrip`)**:
    For bit width `w ≤ 64`, packing `v - base` into `w` unsigned bits and unpacking
    back via `base + off` modulo `2^64` is exact whenever `(v - base).toNat < 2^w`. -/
def BitWeave_RoundTrip.Goal : Prop :=
  ∀ (w : Nat) (base v : BitVec 64),
    w ≤ 64 →
    (v - base).toNat < 2 ^ w →
    base + BitVec.ofNat 64 ((v - base).toNat % (2 ^ w)) = v

/-- **Goal (`BitWeave_ZeroWidthIsConst`)**:
    When `w = 0`, `kBitWeave` stores zero payload bits and decodes every row to `base`,
    matching `kConst(base)` under any selection and null mask. -/
def BitWeave_ZeroWidthIsConst.Goal : Prop :=
  ∀ (base : Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun _ => base) eff = base * (maskPopcount eff : Int)

/-- **Goal (`BitWeave_SumBaseShift`)**:
    For non-wrapping `kBitWeave` offsets, `SUM(base + off_i)` over selected non-NULL
    rows equals `COUNT * base + SUM(off_i)`, allowing sum accumulation directly on
    unpacked `w`-bit unsigned integers. -/
def BitWeave_SumBaseShift.Goal : Prop :=
  ∀ (base : Int) (offs : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => base + offs i) eff =
      (maskPopcount eff : Int) * base + maskSum offs eff

-- ============================================================================
-- Scheme 13: kByteSlice (Bit-Sliced Int64, LSB-first slices)
-- ============================================================================

/-- **Goal (`ByteSlice_BitReconstruction`)**:
    For `w ≤ 64`, reassembling `w` bit-slices `slice_b[i]` weighted by `2^b` recovers
    the exact `w`-bit unsigned integer `v` for every `v < 2^w`. -/
def ByteSlice_BitReconstruction.Goal : Prop :=
  ∀ (w : Nat) (v : BitVec 64),
    w ≤ 64 →
    v.toNat < 2 ^ w →
    (List.range w).foldl
      (fun acc b => if v.getLsbD b then acc + 2 ^ b else acc) 0 = v.toNat

/-- **Goal (`ByteSlice_PopcountFilteredSum`)**:
    The filtered sum of `w`-bit unsigned values over a 64-row mask `eff` equals
    `∑_{b=0}^{w-1} 2^b * popcount(eff &&& slice_b)` (`ByteSliceFilteredSum`). -/
def ByteSlice_PopcountFilteredSum.Goal : Prop :=
  ∀ (w : Nat) (vals : Nat → BitVec 64) (eff : BitVec 64),
    w ≤ 64 →
    (∀ i : Nat, i < 64 → (vals i).toNat < 2 ^ w) →
    maskSum (fun i => ((vals i).toNat : Int)) eff =
      (List.range w).foldl
        (fun acc b =>
          let sliceB := mkMask64 (fun i => (vals i).getLsbD b)
          acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int))
        0

/-- **Goal (`ByteSlice_NullMaskClearedBeforePopcount`)**:
    Intersecting the filter mask with `~~~nullMask &&& tailValidMask rc` before
    computing slice popcounts ensures NULL rows contribute `0` to every bit slice. -/
def ByteSlice_NullMaskClearedBeforePopcount.Goal : Prop :=
  ∀ (sliceB sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    ∀ i : Nat, i < 64 → (eff &&& sliceB).getLsbD i = true →
      i < rc ∧ nullMask.getLsbD i = false ∧ sel.getLsbD i = true

-- ============================================================================
-- Scheme 34: kPBitS (Padded / Parallel Bit-Sliced Int64)
-- ============================================================================

/-- **Goal (`PBitS_RoundTrip`)**:
    `kPBitS` bit-slice transposition with sign/base offset recovers every signed
    64-bit value `base + off` across a 64-row lane word. -/
def PBitS_RoundTrip.Goal : Prop :=
  ∀ (w : Nat) (base : BitVec 64) (v : BitVec 64),
    w ≤ 64 →
    (v - base).toNat < 2 ^ w →
    let off := (List.range w).foldl
      (fun acc b => if (v - base).getLsbD b then acc + 2 ^ b else acc) 0
    base + BitVec.ofNat 64 off = v

/-- **Goal (`PBitS_NullAwareCountExact`)**:
    `PBitSNullAwareCount` over a 64-row block with predicate mask `rawMatch` and
    null mask `nullMask` equals the exact count of non-NULL rows in `[0, rc)` where
    `rawMatch` holds. -/
def PBitS_NullAwareCountExact.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

/-- **Goal (`PBitS_FilteredSumExact`)**:
    `PBitSFilteredSum` computing `COUNT * base + ∑ 2^b * popcount(eff &&& slice_b)`
    equals the row-wise sum of `base + off_i` over selected non-NULL rows. -/
def PBitS_FilteredSumExact.Goal : Prop :=
  ∀ (w : Nat) (base : Int) (offs : Nat → BitVec 64) (sel nullMask : BitVec 64) (rc : Nat),
    w ≤ 64 → rc ≤ 64 →
    (∀ i : Nat, i < 64 → (offs i).toNat < 2 ^ w) →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => base + ((offs i).toNat : Int)) eff =
      (maskPopcount eff : Int) * base +
      (List.range w).foldl
        (fun acc b =>
          let sliceB := mkMask64 (fun i => (offs i).getLsbD b)
          acc + (2 ^ b : Int) * (maskPopcount (eff &&& sliceB) : Int))
        0

-- ============================================================================
-- Scheme 40: kBp128 (128-Row Block Bit-Packed FOR + Block Metadata)
-- ============================================================================

/-- **Goal (`Bp128_BlockRoundTrip`)**:
    Each 128-row `kBp128` block with block base `bMin` and bit width `w ≤ 64`
    recovers every value `v` with `0 ≤ v - bMin < 2^w`. -/
def Bp128_BlockRoundTrip.Goal : Prop :=
  ∀ (w : Nat) (bMin v : BitVec 64),
    w ≤ 64 →
    (v - bMin).toNat < 2 ^ w →
    bMin + BitVec.ofNat 64 ((v - bMin).toNat % (2 ^ w)) = v

/-- **Goal (`Bp128_BlockMetadataPruneSound`)**:
    When `HasValidatedBp128Metadata` holds (`bMin ≤ v ≤ bMax` for all non-NULL rows
    in the 128-row block), if a predicate is false on `[bMin, bMax]` then skipping
    the entire block yields `0` matching rows after `AndNotColumnNulls`. -/
def Bp128_BlockMetadataPruneSound.Goal : Prop :=
  ∀ (bMin bMax : Int) (pred : Int → Bool) (vals : Nat → Int) (isNull : Nat → Bool) (rc : Nat),
    rc ≤ 128 →
    (∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = false) →
    (∀ i : Nat, i < rc → isNull i = false → bMin ≤ vals i ∧ vals i ≤ bMax) →
    ∀ i : Nat, i < rc →
      (evalPred3vl pred (if isNull i then none else some (vals i))).inWhere = false

/-- **Goal (`Bp128_FullBlockFastSum`)**:
    When an entire 128-row block is selected, has zero NULLs, and passes the predicate
    (`∀ v ∈ [bMin, bMax], pred v = true`), `Bp128RegionCountSum` can add the precomputed
    `blockSum` in O(1) without unpacking the 128 lanes. -/
def Bp128_FullBlockFastSum.Goal : Prop :=
  ∀ (bMin bMax : Int) (pred : Int → Bool) (vals : Nat → Int) (rc : Nat),
    rc ≤ 128 →
    (∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = true) →
    (∀ i : Nat, i < rc → bMin ≤ vals i ∧ vals i ≤ bMax) →
    ((List.range rc).filter (fun i => pred (vals i))).foldl (fun acc i => acc + vals i) 0 =
      (List.range rc).foldl (fun acc i => acc + vals i) 0

-- ============================================================================
-- Scheme 46: kWah (Word-Aligned Hybrid Two-Valued Bitmap)
-- ============================================================================

/-- **Goal (`Wah_DecodeLengthExact`)**:
    Every `kWah` stream of valid words (`fill.count ≥ 1`) decodes to a Boolean list
    whose length equals the sum of `63` per literal word and `63 * count` per fill word. -/
def Wah_DecodeLengthExact.Goal : Prop :=
  ∀ (words : List WahWord),
    (decodeWahStream words).length =
      words.foldl
        (fun acc w => acc + match w with | .literal _ => 63 | .fill _ c => 63 * c)
        0

/-- **Goal (`Wah_FillWordPopcountO1`)**:
    Counting `true` bits inside a `kWah` fill word `fill b c` takes O(1):
    `63 * c` if `b = true` and `0` if `b = false`. -/
def Wah_FillWordPopcountO1.Goal : Prop :=
  ∀ (b : Bool) (c : Nat),
    ((decodeWahWord (.fill b c)).filter id).length = if b then 63 * c else 0

/-- **Goal (`Wah_NullAwareSumTwoValued`)**:
    Over a decoded `kWah` stream representing `{vTrue, vFalse}` paired with a null
    predicate `isNull`, the sum over non-NULL rows equals
    `cntTrue * vTrue + cntFalse * vFalse`. -/
def Wah_NullAwareSumTwoValued.Goal : Prop :=
  ∀ (vTrue vFalse : Int) (bits : List Bool) (isNull : Nat → Bool),
    let nonNullIdx := (List.range bits.length).filter (fun i => !isNull i)
    let cntT := (nonNullIdx.filter (fun i => bits[i]?.getD false)).length
    let cntF := (nonNullIdx.filter (fun i => !(bits[i]?.getD false))).length
    nonNullIdx.foldl
      (fun acc i => acc + if bits[i]?.getD false then vTrue else vFalse) 0 =
      (cntT : Int) * vTrue + (cntF : Int) * vFalse

-- ============================================================================
-- Scheme 48: kSimple8b (Word-Adaptive 64-Bit Packing)
-- ============================================================================

/-- **Goal (`Simple8b_ModeCapacityFits60Bits`)**:
    Every non-zero-width `kSimple8b` selector `sel ∈ [2, 15]` satisfies
    `itemsPerWord * bitWidth ≤ 60`, guaranteeing all packed offsets fit inside the
    60-bit payload below the 4-bit selector nibble. -/
def Simple8b_ModeCapacityFits60Bits.Goal : Prop :=
  ∀ (sel : Nat),
    2 ≤ sel → sel ≤ 15 →
    let (k, w) := simple8bMode sel
    k * w ≤ 60

/-- **Goal (`Simple8b_WordRoundTrip`)**:
    For any selector `sel ∈ [0, 15]` with `(k, w) = simple8bMode sel`, every offset
    `off < 2^w` packed into a 60-bit payload and added to `base` recovers `base + off`. -/
def Simple8b_WordRoundTrip.Goal : Prop :=
  ∀ (sel : Nat) (base : BitVec 64) (off : Nat),
    sel ≤ 15 →
    off < 2 ^ (simple8bMode sel).2 →
    base + BitVec.ofNat 64 (off % (2 ^ (simple8bMode sel).2)) = base + BitVec.ofNat 64 off

/-- **Goal (`Simple8b_NullMaskPreservesWordSum`)**:
    `Simple8bRegionCountSum` over a `kSimple8b` word whose decoded values are masked
    by `sel &&& ~~~nullMask &&& tailValidMask rc` equals the sum of `base + off_i`
    on non-NULL selected lanes. -/
def Simple8b_NullMaskPreservesWordSum.Goal : Prop :=
  ∀ (base : Int) (offs : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => base + offs i) eff =
      (maskPopcount eff : Int) * base + maskSum offs eff

-- ============================================================================
-- Scheme 50: kStreamVByte (Byte-Aligned Group Varint + 16-Row Seek Table)
-- ============================================================================

/-- **Goal (`StreamVByte_ZigzagRoundTrip`)**:
    Signed 32-bit zigzag encoding in `kStreamVByte` is an exact bijection with
    `zigzagDecode (zigzagEncode x) = x`. -/
def StreamVByte_ZigzagRoundTrip.Goal : Prop :=
  ∀ (x : Int), zigzagDecode (zigzagEncode x) = x

/-- **Goal (`StreamVByte_GroupByteLengthBound`)**:
    Each 4-value `kStreamVByte` control byte encodes 4 2-bit lengths `len_j ∈ 1..4`,
    so the group payload occupies between `4` and `16` bytes, matching the `block_off`
    16-row seek stride. -/
def StreamVByte_GroupByteLengthBound.Goal : Prop :=
  ∀ (c0 c1 c2 c3 : Nat),
    c0 < 4 → c1 < 4 → c2 < 4 → c3 < 4 →
    let total := (c0 + 1) + (c1 + 1) + (c2 + 1) + (c3 + 1)
    4 ≤ total ∧ total ≤ 16

/-- **Goal (`StreamVByte_NullMaskFilteredAggregate`)**:
    Applying `AndNotColumnNulls` to decoded `kStreamVByte` values makes `COUNT` and
    `SUM` invariant to dummy `0` values encoded in NULL positions. -/
def StreamVByte_NullMaskFilteredAggregate.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    let rawWithZeroNulls := fun i => if nullMask.getLsbD i then 0 else vals i
    maskSum rawWithZeroNulls eff = maskSum vals eff

-- ============================================================================
-- Scheme 53: kSimdFor (Umbra 4-Lane Interleaved FOR)
-- ============================================================================

/-- **Goal (`SimdFor_LaneMappingBijective`)**:
    For width `w ∈ [1, 64]` with `k = 64 / w` values per 64-bit lane, each group of
    `4 * k` values maps index `idx < 4 * k` bijectively to `(lane = idx % 4, slot = idx / 4)`
    with `lane < 4` and `slot < k`. -/
def SimdFor_LaneMappingBijective.Goal : Prop :=
  ∀ (w idx : Nat),
    1 ≤ w → w ≤ 64 →
    let k := 64 / w
    idx < 4 * k →
    idx % 4 < 4 ∧ idx / 4 < k ∧ 4 * (idx / 4) + (idx % 4) = idx

/-- **Goal (`SimdFor_RoundTrip`)**:
    Unpacking a `w`-bit slot from its interleaved 64-bit lane and adding `base`
    modulo `2^64` recovers `v` whenever `(v - base).toNat < 2^w`. -/
def SimdFor_RoundTrip.Goal : Prop :=
  ∀ (w : Nat) (base v : BitVec 64),
    1 ≤ w → w ≤ 64 →
    (v - base).toNat < 2 ^ w →
    base + BitVec.ofNat 64 ((v - base).toNat % (2 ^ w)) = v

/-- **Goal (`SimdFor_FourLanePredicateMaskSound`)**:
    Evaluating a predicate across 4 interleaved lanes simultaneously and clearing
    `nullMask` via `AndNotColumnNulls` matches row-wise 3VL `WHERE` evaluation. -/
def SimdFor_FourLanePredicateMaskSound.Goal : Prop :=
  ∀ (pred : Int → Bool) (base : Int) (laneOffs : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (base + laneOffs j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (base + laneOffs i))).inWhere

end TinylambOpt.ResearchGoals.PaxChunk.Schemes.FixedWidthAndBitmap

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
