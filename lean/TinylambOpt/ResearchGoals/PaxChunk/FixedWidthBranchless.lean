import Std

/-!
# PaxChunk Class 1: Fixed-Width & Bit-Sliced Branchless Kernels

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for fixed-width and
bit-sliced encodings (`kPlain`, `kConst`, `kForBp`, `kBitWeave`, `kBp128`,
`kSimdFor`, `kByteSlice`, `kPBitS`, `kBitmap`).
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.FixedWidthBranchless

/-- SQL comparison operators pushed down into compressed fixed-width scans. -/
inductive CompareOp where
  | eq | ne | lt | le | gt | ge
  deriving DecidableEq, Repr

/-- Reference signed integer comparison. -/
def evalCompare (op : CompareOp) (lhs rhs : Int) : Bool :=
  match op with
  | .eq => lhs == rhs
  | .ne => lhs != rhs
  | .lt => decide (lhs < rhs)
  | .le => decide (lhs ≤ rhs)
  | .gt => decide (lhs > rhs)
  | .ge => decide (lhs ≥ rhs)

/-- Poison-free bitmask for width `w ∈ [0, 64]`: avoids `1ULL << 64` UB/poison
    by guarding `w == 64` (matching LLVM `lshr`/`shl` shift `< 64` contract). -/
def safeWidthMask (w : Nat) : BitVec 64 :=
  if w ≥ 64 then ~~~0#64 else (1#64 <<< w) - 1#64

/-- Unpack an unsigned `w`-bit offset from a 64-bit word at bit position `bitPos < 64`
    when `bitPos + w ≤ 64`. -/
def unpackForBpOffset (word : BitVec 64) (bitPos w : Nat) : BitVec 64 :=
  (word >>> bitPos) &&& safeWidthMask w

/-- Reconstruct a signed value from `base` and packed `w`-bit offset. -/
def decodeForBp (base : BitVec 64) (word : BitVec 64) (bitPos w : Nat) : BitVec 64 :=
  base + unpackForBpOffset word bitPos w

/-- Byte offset of row `i` inside a byte-packed FOR/BP payload (`header = 8` bytes,
    `bpv` bytes per value). -/
def rowByteOffset (bpv i : Nat) : Nat :=
  8 + i * bpv

/-- Reduced predicate on unsigned offset `off ∈ [0, 2^w - 1]` obtained by shifting
    `base + off <op> lit` to `off <op> (lit - base)` with out-of-range saturation. -/
def evalShiftedForPredicate (op : CompareOp) (base lit : Int) (w : Nat) (off : Nat) : Bool :=
  let delta := lit - base
  let maxOff : Int := (2 ^ w : Nat) - 1
  match op with
  | .eq => if delta < 0 || delta > maxOff then false else (off : Int) == delta
  | .ne => if delta < 0 || delta > maxOff then true else (off : Int) != delta
  | .lt => if delta ≤ 0 then false else if delta > maxOff then true else decide ((off : Int) < delta)
  | .le => if delta < 0 then false else if delta ≥ maxOff then true else decide ((off : Int) ≤ delta)
  | .gt => if delta < 0 then true else if delta ≥ maxOff then false else decide ((off : Int) > delta)
  | .ge => if delta ≤ 0 then true else if delta > maxOff then false else decide ((off : Int) ≥ delta)

/-- Offset-binary sign-flipped key for a signed 64-bit value (used by `kByteSlice` / `kPBitS`):
    flipping bit 63 turns signed order into unsigned order. -/
def signedToOrderKey (x : BitVec 64) : BitVec 64 :=
  x ^^^ 0x8000000000000000#64

/-- Build a 64-bit mask from a per-lane predicate. -/
def mkBitMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl (fun acc i => if f i then acc ||| (1#64 <<< i) else acc) 0#64

/-- Bit-plane `k` (`0` = MSB, `63` = LSB) across 64 lanes for an array of 64-bit values. -/
def bitPlane (vals : Nat → BitVec 64) (k : Nat) : BitVec 64 :=
  mkBitMask64 (fun i => (signedToOrderKey (vals i)).getLsbD (63 - k))

/-- 64-row parallel MSB-to-LSB bit-sliced comparison (`ltMask`, `eqMask`) against a
    constant `lit`, matching `kByteSlice` / `kPBitS` vertical scan kernels. -/
def bitSliceCompareState (vals : Nat → BitVec 64) (lit : BitVec 64) : BitVec 64 × BitVec 64 :=
  let litKey := signedToOrderKey lit
  (List.range 64).foldl
    (fun (st : BitVec 64 × BitVec 64) (k : Nat) =>
      let (ltMask, eqMask) := st
      let plane := bitPlane vals k
      let litBitMask : BitVec 64 := if litKey.getLsbD (63 - k) then ~~~0#64 else 0#64
      let lt' := ltMask ||| (eqMask &&& ~~~plane &&& litBitMask)
      let eq' := eqMask &&& ~~~(plane ^^^ litBitMask)
      (lt', eq'))
    (0#64, ~~~0#64)

-- Sanity checks on `safeWidthMask` and `evalShiftedForPredicate`.
#guard safeWidthMask 0 == 0#64
#guard safeWidthMask 8 == 0xFF#64
#guard safeWidthMask 64 == ~~~0#64
#guard evalShiftedForPredicate .lt 100 95 8 0 == false
#guard evalShiftedForPredicate .ge 100 95 8 0 == true

/-- **Goal 2.1 (`ForBpRoundtripAndNoPoison`)**:
    For any bit width `w ≤ 64`, bit offset `bitPos` with `bitPos + w ≤ 64`, base
    `base : BitVec 64`, and offset `off : BitVec 64` fitting in `w` bits
    (`off &&& ~~~safeWidthMask w = 0#64`), the shift amount is strictly `< 64`
    (LLVM poison-free) and `decodeForBp` recovers `base + off` exactly. -/
def ForBpRoundtripAndNoPoison.Goal : Prop :=
  ∀ (base off : BitVec 64) (bitPos w : Nat),
    w ≤ 64 →
    bitPos < 64 →
    bitPos + w ≤ 64 →
    (off &&& ~~~safeWidthMask w) = 0#64 →
    let packedWord := off <<< bitPos
    decodeForBp base packedWord bitPos w = base + off

/-- **Goal 2.2 (`WideLoadTailBoundsSound`)**:
    For `bpv ∈ [1, 8]`, `rc ≥ 1`, and a payload region of length `regLen ≥ 8 + rc * bpv`,
    every 16-byte/32-byte SIMD wide load guarded by `rowByteOffset bpv i + loadWidth ≤ regLen`
    and every tail 8-byte load guarded by `rowByteOffset bpv i + 8 ≤ regLen` stays strictly
    within `[8, regLen]`, while the remaining tail (`rowByteOffset bpv i + 8 > regLen`)
    covers at most `7` bytes and is handled safely by byte-wise fallback without OOB read. -/
def WideLoadTailBoundsSound.Goal : Prop :=
  ∀ (bpv rc regLen loadWidth i : Nat),
    1 ≤ bpv → bpv ≤ 8 →
    loadWidth ∈ ([16, 32] : List Nat) →
    8 + rc * bpv ≤ regLen →
    i < rc →
    (rowByteOffset bpv i + loadWidth ≤ regLen →
      8 ≤ rowByteOffset bpv i ∧ rowByteOffset bpv i + loadWidth ≤ regLen) ∧
    (rowByteOffset bpv i + 8 > regLen →
      rowByteOffset bpv i + bpv ≤ regLen ∧ regLen - rowByteOffset bpv i < 8)

/-- **Goal 2.3 (`ForBpPredicateShiftSound`)**:
    For any `CompareOp`, signed `base`, `lit`, width `w ≤ 64`, and unsigned offset
    `off < 2^w`, the shifted/saturated predicate `evalShiftedForPredicate op base lit w off`
    is equivalent to `evalCompare op (base + off) lit`. -/
def ForBpPredicateShiftSound.Goal : Prop :=
  ∀ (op : CompareOp) (base lit : Int) (w off : Nat),
    w ≤ 64 →
    off < 2 ^ w →
    evalShiftedForPredicate op base lit w off = evalCompare op (base + (off : Int)) lit

/-- **Goal 2.4 (`ByteSlicePbitsCompareMaskSound`)**:
    The 64-row vertical bit-slice scan (`bitSliceCompareState`) masked with `~~~nullMask`
    produces exact per-lane signed `<` and `=` results (respecting SQL NULL rejection)
    for all 64 lanes `i < 64`. -/
def ByteSlicePbitsCompareMaskSound.Goal : Prop :=
  ∀ (vals : Nat → BitVec 64) (lit nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let (ltMask, eqMask) := bitSliceCompareState vals lit
    (ltMask &&& ~~~nullMask).getLsbD i =
      (!(nullMask.getLsbD i) && BitVec.slt (vals i) lit) ∧
    (eqMask &&& ~~~nullMask).getLsbD i =
      (!(nullMask.getLsbD i) && (vals i == lit))

end TinylambOpt.ResearchGoals.PaxChunk.FixedWidthBranchless

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
