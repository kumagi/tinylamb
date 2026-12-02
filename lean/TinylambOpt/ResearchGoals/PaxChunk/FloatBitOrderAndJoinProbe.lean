import Std

/-!
# PaxChunk Class 4: IEEE-754 Float Bit-Order Keys & Branchless HashJoin Probe Fusion

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for Tinylamb's 12
floating-point encodings (`kChimp128`, `kGorilla`, `kPatas`, `kFpc`, `kElf`,
`kBtrFloat`, `kFfor`, `kFdict`, `kExpFor`, `kFdelta`, `kSplitByte`, `kAlp`) and
branchless compressed-domain → HashJoin probe fusion (`INNER JOIN` and `LEFT OUTER JOIN`).
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-- Exact bit-order transform matching `ExpForBitsToKey` in
    `table/pax_chunk/pax_chunk_codecs.cpp`:
    `bits ^ ((bits >> 63) != 0 ? ~0ULL : 0x8000000000000000ULL)`. -/
def expForBitsToKey (bits : BitVec 64) : BitVec 64 :=
  let signBit := bits.getLsbD 63
  bits ^^^ (if signBit then ~~~0#64 else 0x8000000000000000#64)

/-- Exact inverse matching `ExpForKeyToBits` in `table/pax_chunk/pax_chunk_codecs.cpp`:
    `key ^ ((key >> 63) != 0 ? 0x8000000000000000ULL : ~0ULL)`. -/
def expForKeyToBits (key : BitVec 64) : BitVec 64 :=
  let signBit := key.getLsbD 63
  key ^^^ (if signBit then 0x8000000000000000#64 else ~~~0#64)

/-- IEEE-754 binary64 exponent mask (`bits[62:52] == 0x7FF`) and fraction mask (`bits[51:0]`). -/
def isIeee754NaN (bits : BitVec 64) : Bool :=
  let exp := (bits >>> 52) &&& 0x7FF#64
  let frac := bits &&& 0x000FFFFFFFFFFFFF#64
  (exp == 0x7FF#64) && (frac != 0#64)

/-- Branchless canonicalization of IEEE-754 binary64 bits matching Tinylamb's
    `Value::operator==` / `Value::operator<` total order:
    - `-0.0` (`0x8000000000000000`) canonicalizes to `+0.0` (`0x0000000000000000`)
    - All NaN payloads canonicalize to key `0#64` (ordered strictly before `-∞`,
      and `NaN == NaN` is `true`)
    - All non-NaN numbers use `expForBitsToKey` shifted above `0#64` (note: for
      non-NaN values `expForBitsToKey` is strictly positive since `-∞` maps to
      `0x000FFFFFFFFFFFFF#64 > 0`). -/
def canonicalFloatOrderKey (bits : BitVec 64) : BitVec 64 :=
  if isIeee754NaN bits then
    0#64
  else
    let normZero := if bits == 0x8000000000000000#64 then 0#64 else bits
    expForBitsToKey normZero

/-- Reference Tinylamb canonical `DOUBLE` equality (`-0.0 == +0.0`, `NaN == NaN`). -/
def tinylambFloatEq (a b : BitVec 64) : Bool :=
  if isIeee754NaN a then isIeee754NaN b
  else if isIeee754NaN b then false
  else
    let na := if a == 0x8000000000000000#64 then 0#64 else a
    let nb := if b == 0x8000000000000000#64 then 0#64 else b
    na == nb

/-- Reference Tinylamb canonical `DOUBLE` strict less-than (`NaN < all non-NaN`,
    `-0.0 == +0.0`, negative magnitudes reverse-ordered, positive magnitudes forward-ordered). -/
def tinylambFloatLt (a b : BitVec 64) : Bool :=
  if isIeee754NaN a then !isIeee754NaN b
  else if isIeee754NaN b then false
  else
    let na := if a == 0x8000000000000000#64 then 0#64 else a
    let nb := if b == 0x8000000000000000#64 then 0#64 else b
    if na == nb then false
    else
      let negA := na.getLsbD 63
      let negB := nb.getLsbD 63
      if negA && !negB then true
      else if !negA && negB then false
      else if negA && negB then BitVec.ult nb na
      else BitVec.ult na nb

/-- Single-slot open-addressed / direct power-of-2 hash table entry. -/
structure HashSlot where
  occupied : Bool
  key      : BitVec 64
  payload  : Int
  deriving DecidableEq, Repr

/-- Speculative branchless hash probe into a power-of-2 table of size `2^logCap`:
    always computes `slot = (hash rawKey) % 2^logCap`, loads the slot unconditionally,
    and returns `(rawHit, payload)`. -/
def speculativeHashProbe
    (table : Array HashSlot) (logCap : Nat) (hashFn : BitVec 64 → BitVec 64)
    (rawKey : BitVec 64) : Bool × Int :=
  let mask : BitVec 64 := BitVec.ofNat 64 (2 ^ logCap - 1)
  let idx := (hashFn rawKey &&& mask).toNat
  match table[idx]? with
  | some s => (s.occupied && (s.key == rawKey), s.payload)
  | none => (false, 0)

/-- Branchless `LEFT OUTER JOIN` single-row output using `select`:
    if `matched && !isNull`, emit `some payload`, else `none`. -/
def branchlessLeftJoinOut (isNull rawHit : Bool) (payload : Int) : Option Int :=
  if rawHit && !isNull then some payload else none

/-- Reference SQL `INNER JOIN` match check on a nullable probe key against a unique-key table. -/
def sqlInnerJoinHit (table : Array HashSlot) (logCap : Nat) (hashFn : BitVec 64 → BitVec 64)
    (probeKey : Option (BitVec 64)) : Bool :=
  match probeKey with
  | none => false
  | some k => (speculativeHashProbe table logCap hashFn k).1

/-- Reference SQL `LEFT OUTER JOIN` build payload for a nullable probe key. -/
def sqlLeftJoinPayload (table : Array HashSlot) (logCap : Nat) (hashFn : BitVec 64 → BitVec 64)
    (probeKey : Option (BitVec 64)) : Option Int :=
  match probeKey with
  | none => none
  | some k =>
    let (hit, p) := speculativeHashProbe table logCap hashFn k
    if hit then some p else none

/-- Build a 64-bit mask from a per-lane predicate. -/
def mkBitMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl (fun acc i => if f i then acc ||| (1#64 <<< i) else acc) 0#64

-- Sanity checks on `expForBitsToKey`, `expForKeyToBits`, and `canonicalFloatOrderKey`.
#guard expForKeyToBits (expForBitsToKey 0x3FF0000000000000#64) == 0x3FF0000000000000#64
#guard expForKeyToBits (expForBitsToKey 0xBFF0000000000000#64) == 0xBFF0000000000000#64
#guard canonicalFloatOrderKey 0x8000000000000000#64 == canonicalFloatOrderKey 0x0000000000000000#64
#guard BitVec.ult (canonicalFloatOrderKey 0x7FF8000000000000#64) (canonicalFloatOrderKey 0xFFF0000000000000#64) == true

/-- **Goal 5.1 (`Ieee754BranchlessTotalOrderKey`)**:
    1. `expForKeyToBits` is the exact two-sided inverse of `expForBitsToKey` on all `BitVec 64`.
    2. `canonicalFloatOrderKey` preserves Tinylamb's canonical `DOUBLE` equality (`-0.0 == +0.0`,
       `NaN == NaN`) and strict total order (`NaN < -∞ < ... < 0 < ... < +∞`) via unsigned
       `BitVec 64` comparison (`==` and `BitVec.ult`). -/
def Ieee754BranchlessTotalOrderKey.Goal : Prop :=
  ∀ (a b : BitVec 64),
    expForKeyToBits (expForBitsToKey a) = a ∧
    expForBitsToKey (expForKeyToBits a) = a ∧
    ((canonicalFloatOrderKey a == canonicalFloatOrderKey b) = tinylambFloatEq a b) ∧
    (BitVec.ult (canonicalFloatOrderKey a) (canonicalFloatOrderKey b) = tinylambFloatLt a b)

/-- **Goal 5.2 (`BranchlessHashProbeNullMaskSound`)**:
    For a power-of-2 hash table (`table.size = 2^logCap`, `1 ≤ logCap ≤ 63`), speculative
    probing with `idx = (hashFn rawKey &&& (2^logCap - 1)).toNat` is always in-bounds
    (`idx < table.size`) even when a NULL lane holds raw `0` or arbitrary garbage, and
    masking the raw match bit with `~~~nullMask` agrees with SQL `INNER JOIN` at every lane. -/
def BranchlessHashProbeNullMaskSound.Goal : Prop :=
  ∀ (table : Array HashSlot) (logCap : Nat) (hashFn : BitVec 64 → BitVec 64)
    (rawKeys : Nat → BitVec 64) (nullMask : BitVec 64) (i : Nat),
    1 ≤ logCap → logCap ≤ 63 →
    table.size = 2 ^ logCap →
    i < 64 →
    let mask : BitVec 64 := BitVec.ofNat 64 (2 ^ logCap - 1)
    let idx := (hashFn (rawKeys i) &&& mask).toNat
    let rawHitMask : BitVec 64 :=
      mkBitMask64 (fun j => (speculativeHashProbe table logCap hashFn (rawKeys j)).1)
    let probeKey : Option (BitVec 64) :=
      if nullMask.getLsbD i then none else some (rawKeys i)
    idx < table.size ∧
    (rawHitMask &&& ~~~nullMask).getLsbD i = sqlInnerJoinHit table logCap hashFn probeKey

/-- **Goal 5.3 (`CompressedLeftJoinNullPreserveSound`)**:
    For `LEFT OUTER JOIN` on a compressed probe column with external `nullMask`,
    branchlessly selecting `some payload` iff `rawHit && !isNull` (and `none` otherwise)
    preserves every NULL probe row as an unmatched output row with `none` build payload,
    matching `sqlLeftJoinPayload` at every lane `i < 64`. -/
def CompressedLeftJoinNullPreserveSound.Goal : Prop :=
  ∀ (table : Array HashSlot) (logCap : Nat) (hashFn : BitVec 64 → BitVec 64)
    (rawKeys : Nat → BitVec 64) (nullMask : BitVec 64) (i : Nat),
    1 ≤ logCap → logCap ≤ 63 →
    table.size = 2 ^ logCap →
    i < 64 →
    let isNull := nullMask.getLsbD i
    let (rawHit, payload) := speculativeHashProbe table logCap hashFn (rawKeys i)
    let probeKey : Option (BitVec 64) := if isNull then none else some (rawKeys i)
    branchlessLeftJoinOut isNull rawHit payload =
      sqlLeftJoinPayload table logCap hashFn probeKey

end TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- executor/hash_join.cpp
-- expression/jit.cpp
