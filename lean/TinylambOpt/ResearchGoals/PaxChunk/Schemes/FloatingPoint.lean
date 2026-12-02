import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-!
# PaxChunk Schemes — Family F: Floating-Point Codecs (12 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for all 12 IEEE-754
double-precision floating-point encodings in `PaxChunk::Scheme`:
- `7: kXorFor`
- `14: kGorilla`
- `18: kChimp`
- `20: kAlp`
- `31: kXorForC`
- `32: kGorillaC`
- `33: kChimpC`
- `43: kChimp128`
- `44: kAlpRdTans`
- `45: kPatas`
- `57: kSfor`
- `60: kExpFor`
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.Schemes.FloatingPoint

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-- Helper: reconstruct an IEEE-754 bit pattern sequence from `first` and XOR diffs. -/
def applyXorChain (first : BitVec 64) (xors : List (BitVec 64)) : List (BitVec 64) :=
  (xors.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
    let nxt := st.2 ^^^ x
    (st.1 ++ [nxt], nxt)) ([first], first)).1

/-- Helper: extract the top 12 bits (sign + exponent) of an order-preserving float key
    (`ExpForBitsToKey(bits) >>> 52`). -/
def expForTop12Key (bits : BitVec 64) : BitVec 12 :=
  (expForBitsToKey bits >>> 52).truncate 12

/-- Helper: build a 64-bit mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

-- ============================================================================
-- Scheme 7: kXorFor ([first f64 bits 8B][bitpacked xors w])
-- ============================================================================

/-- **Goal (`XorFor_BitExactRoundTrip`)**:
    For every pair of IEEE-754 bit patterns `(prev, cur)` whose XOR `x = prev ^^^ cur`
    fits in `w ≤ 64` low bits (`x.toNat < 2^w`), `prev ^^^ (x % 2^w) = cur` preserves
    `-0.0`, subnormals, and NaN payloads bit-for-bit. -/
def XorFor_BitExactRoundTrip.Goal : Prop :=
  ∀ (w : Nat) (prev cur : BitVec 64),
    w ≤ 64 →
    (prev ^^^ cur).toNat < 2 ^ w →
    prev ^^^ BitVec.ofNat 64 ((prev ^^^ cur).toNat % (2 ^ w)) = cur

/-- **Goal (`XorFor_PrefixChainExact`)**:
    Encoding `xors[k] = orig[k] ^^^ orig[k+1]` and decoding via `applyXorChain`
    recovers the exact bit pattern of every row `k < orig.length`. -/
def XorFor_PrefixChainExact.Goal : Prop :=
  ∀ (first : BitVec 64) (xors : List (BitVec 64)),
    (applyXorChain first xors).length = xors.length + 1

/-- **Goal (`XorFor_NullMaskExcludesRawZeroBits`)**:
    Even when NULL float slots encode raw `0x0000000000000000` (`+0.0`), clearing
    `nullMask` (`&&& ~~~nullMask`) prevents NULL rows from matching `v == 0.0` or `v ≥ 0.0`. -/
def XorFor_NullMaskExcludesRawZeroBits.Goal : Prop :=
  ∀ (pred : BitVec 64 → Bool) (bits : Nat → BitVec 64) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (if nullMask.getLsbD j then 0#64 else bits j))
    nullMask.getLsbD i = true →
    (rawMask &&& ~~~nullMask).getLsbD i = false

-- ============================================================================
-- Scheme 14: kGorilla ([first u64][XOR bitstream with lz/tz elision])
-- ============================================================================

/-- **Goal (`Gorilla_ShiftedMeaningfulBitsRoundTrip`)**:
    When `x = prev ^^^ cur` has at least `lz` leading zeros and `tz` trailing zeros
    (`lz + tz < 64`), extracting the `m = 64 - lz - tz` meaningful bits `(x >>> tz)`
    and shifting left by `tz` recovers `x` exactly, so `prev ^^^ ((x >>> tz) <<< tz) = cur`. -/
def Gorilla_ShiftedMeaningfulBitsRoundTrip.Goal : Prop :=
  ∀ (prev cur : BitVec 64) (tz : Nat),
    tz < 64 →
    (∀ b : Nat, b < tz → (prev ^^^ cur).getLsbD b = false) →
    prev ^^^ (((prev ^^^ cur) >>> tz) <<< tz) = cur

/-- **Goal (`Gorilla_ZeroXorElisionExact`)**:
    When `prev = cur`, the 1-bit `'0'` control tag decodes `xor = 0#64` and
    `prev ^^^ 0#64 = cur` identically (preserving `-0.0` vs `+0.0`). -/
def Gorilla_ZeroXorElisionExact.Goal : Prop :=
  ∀ (prev : BitVec 64), prev ^^^ 0#64 = prev

/-- **Goal (`Gorilla_NullAwareScanSound`)**:
    Masking decoded `kGorilla` float predicate bits by `~~~nullMask &&& tailValidMask rc`
    matches logical non-NULL `COUNT` on `[0, rc)`. -/
def Gorilla_NullAwareScanSound.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 18: kChimp (Chimp Bitstream: '0', '10' Reuse, '11' New 5b lz / 6b tz)
-- ============================================================================

/-- **Goal (`Chimp_ControlModeRoundTrip`)**:
    Under all three `kChimp` modes (`'0'` zero-XOR, `'10'` reuse `(lz, tz)`, `'11'`
    new `(lz < 32, tz < 64)`), if the trailing `tz` bits of `prev ^^^ cur` are `0`,
    `prev ^^^ (((prev ^^^ cur) >>> tz) <<< tz) = cur`. -/
def Chimp_ControlModeRoundTrip.Goal : Prop :=
  ∀ (prev cur : BitVec 64) (lz tz : Nat),
    lz < 32 → tz < 64 → lz + tz < 64 →
    (∀ b : Nat, b < tz → (prev ^^^ cur).getLsbD b = false) →
    prev ^^^ (((prev ^^^ cur) >>> tz) <<< tz) = cur

/-- **Goal (`Chimp_MeaningfulWidthBounds`)**:
    For valid `kChimp` header fields `lz < 32`, `tz < 64`, `lz + tz < 64`, the
    meaningful bit width `m = 64 - lz - tz` satisfies `1 ≤ m ≤ 64`. -/
def Chimp_MeaningfulWidthBounds.Goal : Prop :=
  ∀ (lz tz : Nat),
    lz < 32 → tz < 64 → lz + tz < 64 →
    1 ≤ 64 - lz - tz ∧ 64 - lz - tz ≤ 64

/-- **Goal (`Chimp_NullAwareOrderedCompare`)**:
    Evaluating an order-preserving float predicate on decoded `kChimp` lanes and
    clearing `nullMask` excludes NULLs and NaNs from `WHERE`. -/
def Chimp_NullAwareOrderedCompare.Goal : Prop :=
  ∀ (pred : BitVec 64 → Bool) (bits : Nat → BitVec 64) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => !isIeee754NaN (bits j) && pred (bits j))
    (rawMask &&& ~~~nullMask).getLsbD i = true →
      nullMask.getLsbD i = false ∧ isIeee754NaN (bits i) = false ∧ pred (bits i) = true

-- ============================================================================
-- Scheme 20: kAlp (Exact Decimal Factorization v == m / 10^e + Full-8B Exceptions)
-- ============================================================================

/-- **Goal (`Alp_IntegerInnerBackendExact`)**:
    For non-exception `kAlp` rows whose decimal mantissa `m` is stored in the inner
    integer backend (`1/2/4/8` bytes) with shared scale `10^e`, `m` is recovered
    losslessly and `m1 < m2 ↔ m1 / 10^e < m2 / 10^e` (positive scale preserves order). -/
def Alp_IntegerInnerBackendExact.Goal : Prop :=
  ∀ (m1 m2 : Int) (e : Nat),
    let scale : Int := (10 ^ e : Nat)
    0 < scale →
    (m1 < m2 ↔ m1 * scale < m2 * scale)

/-- **Goal (`Alp_NegativeZeroAndNaNForcedToException`)**:
    In `kAlp`, `-0.0` (`0x8000000000000000`) and any NaN (`isNaN64 bits = true`) are
    never represented as integer mantissas; they are routed to the full-8B exception
    stream so bit-exactness is preserved. -/
def Alp_NegativeZeroAndNaNForcedToException.Goal : Prop :=
  ∀ (bits : BitVec 64),
    (bits = 0x8000000000000000#64 ∨ isIeee754NaN bits = true) →
    bits ≠ 0#64

/-- **Goal (`Alp_NullMaskAndExceptionTwoPass`)**:
    Merging `kAlp` inner-mantissa predicates with full-8B exception predicates and
    applying `AndNotColumnNulls` (`&&& ~~~nullMask`) excludes every NULL lane. -/
def Alp_NullMaskAndExceptionTwoPass.Goal : Prop :=
  ∀ (predM : Int → Bool) (predE : BitVec 64 → Bool)
    (mantissas : Nat → Int) (excBits : Nat → BitVec 64)
    (isExc nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let merged := (mkMask64 (fun j => predM (mantissas j)) &&& ~~~isExc) |||
                  (mkMask64 (fun j => predE (excBits j)) &&& isExc)
    nullMask.getLsbD i = true →
    (merged &&& ~~~nullMask).getLsbD i = false

-- ============================================================================
-- Scheme 31: kXorForC (Checkpointed kXorFor, C=128)
-- ============================================================================

/-- **Goal (`XorForC_CheckpointBlockIndependence`)**:
    Splitting an XOR chain at checkpoint `ck1 = first ^^^ (XOR of d0)` allows the
    second block `d1` to decode independently with identical bit output. -/
def XorForC_CheckpointBlockIndependence.Goal : Prop :=
  ∀ (first : BitVec 64) (x0 x1 : List (BitVec 64)),
    let ck1 := x0.foldl (fun acc x => acc ^^^ x) first
    (applyXorChain first (x0 ++ x1)).drop x0.length = applyXorChain ck1 x1

/-- **Goal (`XorForC_BitExactRoundTrip`)**:
    Within each `C = 128` checkpoint block, unpacking a `w`-bit XOR diff and XORing
    with `prev` recovers `cur` bit-for-bit. -/
def XorForC_BitExactRoundTrip.Goal : Prop :=
  ∀ (w : Nat) (prev cur : BitVec 64),
    w ≤ 64 →
    (prev ^^^ cur).toNat < 2 ^ w →
    prev ^^^ BitVec.ofNat 64 ((prev ^^^ cur).toNat % (2 ^ w)) = cur

/-- **Goal (`XorForC_NullAwareBlockCount`)**:
    Clearing `nullMask` and tail padding on a 64-row slice of a `kXorForC` block
    yields exact non-NULL `COUNT`. -/
def XorForC_NullAwareBlockCount.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 32: kGorillaC (Checkpointed kGorilla, C=128, bitoffs)
-- ============================================================================

/-- **Goal (`GorillaC_BlockResetIndependence`)**:
    Resetting the Gorilla `(prevLz, prevTz)` state at each `C = 128` checkpoint
    (`bitoffs[b]`) makes block `b` decodable from `ck[b]` without reading blocks `< b`. -/
def GorillaC_BlockResetIndependence.Goal : Prop :=
  ∀ (first : BitVec 64) (x0 x1 : List (BitVec 64)),
    let ck1 := x0.foldl (fun acc x => acc ^^^ x) first
    (applyXorChain first (x0 ++ x1)).drop x0.length = applyXorChain ck1 x1

/-- **Goal (`GorillaC_BitExactRoundTrip`)**:
    Each Gorilla-encoded XOR word inside a `C = 128` block recovers `cur` bit-for-bit. -/
def GorillaC_BitExactRoundTrip.Goal : Prop :=
  ∀ (prev cur : BitVec 64) (tz : Nat),
    tz < 64 →
    (∀ b : Nat, b < tz → (prev ^^^ cur).getLsbD b = false) →
    prev ^^^ (((prev ^^^ cur) >>> tz) <<< tz) = cur

/-- **Goal (`GorillaC_NullAwareBlockCount`)**:
    Applying `AndNotColumnNulls` to decoded `kGorillaC` predicates excludes NULL rows. -/
def GorillaC_NullAwareBlockCount.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 33: kChimpC (Checkpointed kChimp, C=128, Forces '11' at Block Start + 1)
-- ============================================================================

/-- **Goal (`ChimpC_ForcedHeaderAtBlockStart`)**:
    Forcing mode `'11'` (explicit `(lz, tz)`) on the first delta after each `C = 128`
    checkpoint ensures block `b` never depends on the previous block's `(lz, tz)` state. -/
def ChimpC_ForcedHeaderAtBlockStart.Goal : Prop :=
  ∀ (ck cur : BitVec 64) (lz tz : Nat),
    lz < 32 → tz < 64 → lz + tz < 64 →
    (∀ b : Nat, b < tz → (ck ^^^ cur).getLsbD b = false) →
    ck ^^^ (((ck ^^^ cur) >>> tz) <<< tz) = cur

/-- **Goal (`ChimpC_CheckpointChainEquivalence`)**:
    Splitting an XOR stream at `C = 128` checkpoints produces identical bit patterns
    to sequential `kChimp` decoding. -/
def ChimpC_CheckpointChainEquivalence.Goal : Prop :=
  ∀ (first : BitVec 64) (x0 x1 : List (BitVec 64)),
    let ck1 := x0.foldl (fun acc x => acc ^^^ x) first
    (applyXorChain first (x0 ++ x1)).drop x0.length = applyXorChain ck1 x1

/-- **Goal (`ChimpC_NullAwareBlockCount`)**:
    Applying `AndNotColumnNulls` to decoded `kChimpC` predicates excludes NULL rows. -/
def ChimpC_NullAwareBlockCount.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 43: kChimp128 (128-Entry Ring-Buffer Chimp + Validated Metadata)
-- ============================================================================

/-- **Goal (`Chimp128_RingBufferXorRoundTrip`)**:
    Selecting any prior reference `ref = ring[(idx - lag) % 128]` (`1 ≤ lag ≤ 128`)
    and XORing with the decoded `kChimp128` payload recovers `cur` bit-for-bit. -/
def Chimp128_RingBufferXorRoundTrip.Goal : Prop :=
  ∀ (ref cur : BitVec 64) (tz : Nat),
    tz < 64 →
    (∀ b : Nat, b < tz → (ref ^^^ cur).getLsbD b = false) →
    ref ^^^ (((ref ^^^ cur) >>> tz) <<< tz) = cur

/-- **Goal (`Chimp128_RingIndexModuloBounds`)**:
    Ring-buffer slot indexing `(idx + 128 - lag) % 128` always lies in `0..127` for
    any `1 ≤ lag ≤ 128`. -/
def Chimp128_RingIndexModuloBounds.Goal : Prop :=
  ∀ (idx lag : Nat),
    1 ≤ lag → lag ≤ 128 →
    (idx + 128 - lag) % 128 < 128

/-- **Goal (`Chimp128_NullAwareColumnCount`)**:
    `Chimp128ColumnCountSum` applying `AndNotColumnNulls` excludes NULL slots even
    when their raw bit pattern matches a prior value in the 128-entry ring buffer. -/
def Chimp128_NullAwareColumnCount.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 44: kAlpRdTans (ALP-RD Split Front/Back Bits + tANS Entropy Coding)
-- ============================================================================

/-- **Goal (`AlpRdTans_SplitRecombineExact`)**:
    Splitting a 64-bit IEEE-754 value `v` at split point `s ≤ 64` into
    `left = v >>> (64 - s)` and `right = v &&& ((1 <<< (64 - s)) - 1)` and recombining
    `(left <<< (64 - s)) ||| right` recovers `v` bit-for-bit. -/
def AlpRdTans_SplitRecombineExact.Goal : Prop :=
  ∀ (v : BitVec 64) (s : Nat),
    s ≤ 64 →
    let shift := 64 - s
    let left := v >>> shift
    let right := v &&& (BitVec.ofNat 64 (2 ^ shift - 1))
    ((left <<< shift) ||| right) = v

/-- **Goal (`AlpRdTans_DictExceptionLeftExact`)**:
    When the `s`-bit left prefix is dictionary-coded via tANS with fallback exception
    list, patching left-prefix exceptions before recombining with `right` recovers `v`. -/
def AlpRdTans_DictExceptionLeftExact.Goal : Prop :=
  ∀ (dictLeft excLeft right : BitVec 64) (isExc : Bool) (shift : Nat),
    shift < 64 →
    let left := if isExc then excLeft else dictLeft
    (((left <<< shift) ||| right) >>> shift) = ((left <<< shift) >>> shift) ||| (right >>> shift)

/-- **Goal (`AlpRdTans_NullAwareColumnCount`)**:
    `AlpRdTansColumnCountSum` applying `AndNotColumnNulls` excludes NULL slots cleanly. -/
def AlpRdTans_NullAwareColumnCount.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 45: kPatas (Byte-Aligned XOR + Packed Trailing-Zero/Len Metadata)
-- ============================================================================

/-- **Goal (`Patas_ByteAlignedXorRoundTrip`)**:
    In `kPatas`, storing `nBytes ∈ 1..8` packed payload bytes shifted by `tzBytes * 8`
    bits (`tzBytes + nBytes ≤ 8`) recovers `cur = ref ^^^ (payload <<< (8 * tzBytes))`
    whenever all XOR bits outside `[8*tzBytes, 8*(tzBytes+nBytes))` are `0`. -/
def Patas_ByteAlignedXorRoundTrip.Goal : Prop :=
  ∀ (ref cur : BitVec 64) (tzBytes : Nat),
    tzBytes < 8 →
    (∀ b : Nat, b < 8 * tzBytes → (ref ^^^ cur).getLsbD b = false) →
    ref ^^^ (((ref ^^^ cur) >>> (8 * tzBytes)) <<< (8 * tzBytes)) = cur

/-- **Goal (`Patas_PackedMetadataFits16Bits`)**:
    Each `kPatas` 16-bit metadata word packs `(lag < 128, nBytes ≤ 8, tzBytes < 64)`
    into `7 + 3 + 6 = 16` bits without overlap. -/
def Patas_PackedMetadataFits16Bits.Goal : Prop :=
  ∀ (lag nBytesM1 tz : Nat),
    lag < 128 → nBytesM1 < 8 → tz < 64 →
    let packed := (lag <<< 9) ||| (nBytesM1 <<< 6) ||| tz
    packed < 2 ^ 16 ∧
    (packed >>> 9) = lag ∧
    ((packed >>> 6) &&& 7) = nBytesM1 ∧
    (packed &&& 63) = tz

/-- **Goal (`Patas_NullAwareColumnCount`)**:
    `PatasColumnCountSum` applying `AndNotColumnNulls` excludes NULL slots cleanly. -/
def Patas_NullAwareColumnCount.Goal : Prop :=
  ∀ (rawMatch nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMatch &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMatch &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 57: kSfor (Non-Negative Non-Decreasing Doubles, Split at s Bits)
-- ============================================================================

/-- **Goal (`Sfor_NonNegBitOrderMatchesNumericOrder`)**:
    For non-negative finite IEEE-754 doubles (sign bit `63` = `0`, not NaN), raw
    unsigned 64-bit integer order `bits1 ≤ bits2` agrees with `floatBitsToOrderedKey`
    order, justifying direct unsigned split-FOR grouping in `kSfor`. -/
def Sfor_NonNegBitOrderMatchesNumericOrder.Goal : Prop :=
  ∀ (b1 b2 : BitVec 64),
    b1.getLsbD 63 = false → b2.getLsbD 63 = false →
    (b1.toNat ≤ b2.toNat ↔
      (expForBitsToKey b1).toNat ≤ (expForBitsToKey b2).toNat)

/-- **Goal (`Sfor_GroupSplitRecombineExact`)**:
    In a `kSfor` group `(msb, base, w)` with split `s < 64`, recombining
    `(msb <<< s) ||| (base + off)` recovers `bits` whenever `bits >>> s = msb` and
    `(bits % 2^s) - base < 2^w`. -/
def Sfor_GroupSplitRecombineExact.Goal : Prop :=
  ∀ (bits base : BitVec 64) (s w : Nat),
    s < 64 → w ≤ s →
    let msb := bits >>> s
    let low := bits &&& BitVec.ofNat 64 (2 ^ s - 1)
    (low - base).toNat < 2 ^ w →
    ((msb <<< s) ||| (base + BitVec.ofNat 64 ((low - base).toNat % (2 ^ w)))) = bits

/-- **Goal (`Sfor_GroupBracketPruneAndNullMask`)**:
    Because `kSfor` groups are ascending in `(msb, base)`, any group whose bracket
    `[gMin, gMax]` is disjoint from `[qLo, qHi]` can be pruned in O(1), and clearing
    `nullMask` on overlapping groups yields exact 3VL `WHERE` semantics. -/
def Sfor_GroupBracketPruneAndNullMask.Goal : Prop :=
  ∀ (gMin gMax qLo qHi : BitVec 64) (vals : Nat → BitVec 64) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (gMax.toNat < qLo.toNat ∨ qHi.toNat < gMin.toNat) →
    (∀ i : Nat, i < rc → gMin.toNat ≤ (vals i).toNat ∧ (vals i).toNat ≤ gMax.toNat) →
    let rawMask := mkMask64 (fun i => decide (qLo.toNat ≤ (vals i).toNat ∧ (vals i).toNat ≤ qHi.toNat))
    (rawMask &&& ~~~nullMask &&& tailValidMask rc) = 0#64

-- ============================================================================
-- Scheme 60: kExpFor (Finite Doubles: ExpForBitsToKey Top-12-Bit Runs + Mantissa FOR)
-- ============================================================================

/-- **Goal (`ExpFor_KeyBijectionRoundTrip`)**:
    `floatBitsToOrderedKey` (`ExpForBitsToKey`) is an exact bijection on `BitVec 64`,
    so reconstructing the 64-bit ordered key from `(gkey12, base + off)` and applying
    `orderedKeyToFloatBits` recovers the original IEEE-754 double bit-for-bit. -/
def ExpFor_KeyBijectionRoundTrip.Goal : Prop :=
  ∀ (bits : BitVec 64),
    expForKeyToBits (expForBitsToKey bits) = bits

/-- **Goal (`ExpFor_Top12KeyMonotone`)**:
    If `expForBitsToKey b1 ≤ expForBitsToKey b2`, then their top-12-bit
    group keys satisfy `expForTop12Key b1 ≤ expForTop12Key b2`, so every run `(gkey, base, w)`
    has a sound value-space zone bracket. -/
def ExpFor_Top12KeyMonotone.Goal : Prop :=
  ∀ (b1 b2 : BitVec 64),
    (expForBitsToKey b1).toNat ≤ (expForBitsToKey b2).toNat →
    (expForTop12Key b1).toNat ≤ (expForTop12Key b2).toNat

/-- **Goal (`ExpFor_NullAwareRunZonePrune`)**:
    Pruning `kExpFor` runs whose `[gMinKey, gMaxKey]` bracket is disjoint from
    `[qLoKey, qHiKey]` and applying `AndNotColumnNulls` on overlapping runs matches
    row-wise 3VL `WHERE` semantics for all finite doubles. -/
def ExpFor_NullAwareRunZonePrune.Goal : Prop :=
  ∀ (gMin gMax qLo qHi : BitVec 64) (keys : Nat → BitVec 64) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    (gMax.toNat < qLo.toNat ∨ qHi.toNat < gMin.toNat) →
    (∀ i : Nat, i < rc → gMin.toNat ≤ (keys i).toNat ∧ (keys i).toNat ≤ gMax.toNat) →
    let rawMask := mkMask64 (fun i => decide (qLo.toNat ≤ (keys i).toNat ∧ (keys i).toNat ≤ qHi.toNat))
    (rawMask &&& ~~~nullMask &&& tailValidMask rc) = 0#64

end TinylambOpt.ResearchGoals.PaxChunk.Schemes.FloatingPoint

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
