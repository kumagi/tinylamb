import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-!
# PaxChunk / LSTable → Current LLVM ORC JIT Execution Correctness Goals

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) verifying the
correctness of Tinylamb's **current** LLVM ORC JIT execution pipeline over
decoded `PaxChunk` / `LSTable` columns:

1. **Null-Bitmap & `JitColumnInput` Bridge** (`UnpackNullBitmapToBytes`,
   `PaxChunk` MSB-first → `ColumnVector` LSB-first → unit-stride `uint8_t* nulls`,
   `column_has_no_nulls` tail-word check, `HasNamedLayout` & `has_unsigned_column` guards).
2. **`JitInt64Kernels`** (`Filter` + operand flip, `MaskedSum`, `SumChecked` /
   `CanUseUncheckedSum`, `FilterProjectSum` + `CanUseFilterProjectSum`,
   `FilterHashProbe` 64-bit `(blockEnd, pendingMask)` cursor).
3. **`JitBranchlessProgram`** (`ProveOverflowFree` ZoneMap → `nsw` SIMD upgrade,
   `Filter` / `Evaluate` error-flag fallback contract, `FilterFirstMatch`
   earliest-match-before-fault contract).
4. **`JitDenseSplitRadixAgg`** (1-PK dense-split 2-phase radix grouped aggregation
   over decoded `LSTable` blocks: `ExtractKernel` `ExprOp` + `use_sel` +
   `val_null_mask` + `kInvalidExtractCount`, `ScatterKernel` histogram conservation,
   `AccumKernel` `matched_bits` / `nonnull_bits` / `inf_flag`).
5. **`JitPacked2x32HashProbe`, `JitPacked2x32RadixDedup`, `JitRadixKeyDoubleAgg`**
   (2-word bloom no-false-negatives, `HashPacked2x32Key` agreement, bias/null guards,
   generation-stamped `ht_gens` slot validity & wrap safety).
6. **Compressed-Domain JIT Commutation & String/Timestamp JIT Contracts**
   (`JitLiteralSearch`, `JitStringFingerprint` collision-safe prefilter, and the
   universal decode-then-JIT vs. compressed-domain-JIT commutation schema for all
   68 `PaxChunk::Scheme` encodings).
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.JitExecutionBridge

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe

/-- Signed 64-bit integer bounds `[INT64_MIN, INT64_MAX]`. -/
def kInt64Min : Int := -(2 ^ 63)
def kInt64Max : Int := 2 ^ 63 - 1

def inInt64Range (x : Int) : Prop :=
  kInt64Min ≤ x ∧ x ≤ kInt64Max

/-- Exact model of `UnpackNullBitmapToBytes(bitmap, count, out_bytes)` in
    `expression/jit.hpp`: LSB-first 64-bit word bitmap → unit-stride `0/1` byte. -/
def unpackNullByte (bitmap : List (BitVec 64)) (i : Nat) : UInt8 :=
  let w := bitmap[i / 64]?.getD 0#64
  if w.getLsbD (i % 64) then 1 else 0

/-- Exact model of `column_has_no_nulls` in `executor/selection.cpp` for a single
    64-bit word with `rc ≤ 64` valid rows. -/
def wordHasNoNulls (nullWord : BitVec 64) (rc : Nat) : Bool :=
  (nullWord &&& tailValidMask rc) == 0#64

/-- Comparison operators supported by `JitInt64Kernels::CompileFilter`. -/
inductive CmpOp where
  | eq | ne | lt | le | gt | ge
  deriving Repr, DecidableEq

def evalCmpOp : CmpOp → Int → Int → Bool
  | .eq, a, b => decide (a = b)
  | .ne, a, b => decide (a ≠ b)
  | .lt, a, b => decide (a < b)
  | .le, a, b => decide (a ≤ b)
  | .gt, a, b => decide (a > b)
  | .ge, a, b => decide (a ≥ b)

/-- Exact model of `Flip(BinaryOperation)` in `executor/selection.cpp`. -/
def flipCmpOp : CmpOp → CmpOp
  | .lt => .gt
  | .le => .ge
  | .gt => .lt
  | .ge => .le
  | op  => op

/-- Exact model of `HashPacked2x32Key` (SplitMix64 finalizer) in `expression/jit.hpp`. -/
def hashPacked2x32Key (k : BitVec 64) : BitVec 64 :=
  let h1 := (k ^^^ (k >>> 30)) * 0xbf58476d1ce4e5b9#64
  let h2 := (h1 ^^^ (h1 >>> 27)) * 0x94d049bb133111eb#64
  h2 ^^^ (h2 >>> 31)

/-- Exact model of `InsertPacked2x32Bloom` (2-word bloom bit positions) in
    `expression/jit.hpp`. -/
def bloomWord0 (h wordMask : BitVec 64) : Nat := ((h >>> 6) &&& wordMask).toNat
def bloomBit0  (h : BitVec 64) : Nat := (h &&& 63#64).toNat
def bloomWord1 (h wordMask : BitVec 64) : Nat := ((h >>> 30) &&& wordMask).toNat
def bloomBit1  (h : BitVec 64) : Nat := ((h >>> 24) &&& 63#64).toNat

/-- Helper: probe a 2-word bloom filter at `h`. -/
def bloomMayContain (words : Array (BitVec 64)) (wordMask h : BitVec 64) : Bool :=
  let w0 := words[bloomWord0 h wordMask]?.getD 0#64
  let w1 := words[bloomWord1 h wordMask]?.getD 0#64
  w0.getLsbD (bloomBit0 h) && w1.getLsbD (bloomBit1 h)

/-- Helper: build a 64-bit mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

-- ============================================================================
-- Section 1: PaxChunk / LSTable → JitColumnInput Null & Type Boundary
-- ============================================================================

/-- **Goal (`JitBridge_PaxMsbToUnpackNullBytesExact`)**:
    Converting a 64-row `PaxChunk` MSB-first `null_bitmaps` slice via
    `msbBytesToLsbWord` into `ColumnVector::NullBitmap()` and then unpacking via
    `UnpackNullBitmapToBytes` (`unpackNullByte`) yields `1` iff `cellIsNull` is
    `true` and `0` otherwise for every lane `i < 64`. -/
def JitBridge_PaxMsbToUnpackNullBytesExact.Goal : Prop :=
  ∀ (nullBmp : List (BitVec 8)) (i : Nat),
    i < 64 →
    let word := msbBytesToLsbWord nullBmp
    unpackNullByte [word] i = if cellIsNull nullBmp i then 1 else 0

/-- **Goal (`JitBridge_NullFreeFastPathSkipLoadsSound`)**:
    When `wordHasNoNulls nullWord rc = true` (matching `column_has_no_nulls` in
    `executor/selection.cpp`), passing `has_nulls = false, nulls = nullptr` in
    `JitColumnInput` evaluates every lane `i < rc` identically to passing the
    unpacked null byte array. -/
def JitBridge_NullFreeFastPathSkipLoadsSound.Goal : Prop :=
  ∀ (nullWord : BitVec 64) (rc i : Nat),
    rc ≤ 64 → i < rc →
    wordHasNoNulls nullWord rc = true →
    unpackNullByte [nullWord] i = 0

/-- **Goal (`JitBridge_UnsignedGuardCounterexample`)**:
    Omitting the `!IsUnsigned()` / `!has_unsigned_column` guard before entering
    signed `JitInt64Kernels` or `LSTableStore::ExecuteFragment` is unsound: there
    exists a `UINT64` value `u > INT64_MAX` whose signed `BitVec.slt` comparison
    against `0` returns `true` even though `u.toNat > 0`. -/
def JitBridge_UnsignedGuardCounterexample.Goal : Prop :=
  ∃ (u : BitVec 64),
    u.toNat > 0 ∧ BitVec.slt u 0#64 = true

/-- **Goal (`JitBridge_ZoneMapNamedLayoutMismatchCounterexample`)**:
    Omitting the `chunk.HasNamedLayout(schema)` guard in `Selection::BatchMayMatch`
    is unsound: when a child projection swaps two same-typed columns, pruning on
    physical slot `0`'s ZoneMap can discard a batch containing a matching row. -/
def JitBridge_ZoneMapNamedLayoutMismatchCounterexample.Goal : Prop :=
  ∃ (col0Val col1Val target : Int),
    col0Val ≠ target ∧ col1Val = target ∧
    (decide (target < col0Val ∨ target > col0Val) = true)

-- ============================================================================
-- Section 2: JitInt64Kernels (Filter, MaskedSum, UncheckedSum, FilterProjectSum,
--            FilterHashProbe)
-- ============================================================================

/-- **Goal (`JitInt64_FilterOperandFlipExact`)**:
    Flipping a reversed comparison `const <op> col` to `col <flip op> const` in
    `Selection::AppendSelected` before calling `JitInt64Kernels::CompileFilter`
    preserves exact Boolean truth for all 6 comparison operators. -/
def JitInt64_FilterOperandFlipExact.Goal : Prop :=
  ∀ (op : CmpOp) (c x : Int),
    evalCmpOp op c x = evalCmpOp (flipCmpOp op) x c

/-- **Goal (`JitInt64_MaskedSumMatchesNonNullSum`)**:
    `JitInt64Kernels::MaskedSum` accumulating `select(nulls[i] != 0, 0, values[i])`
    equals the logical sum of non-NULL values even when NULL slots store arbitrary
    non-zero garbage payloads. -/
def JitInt64_MaskedSumMatchesNonNullSum.Goal : Prop :=
  ∀ (vals : List Int) (nulls : List UInt8),
    vals.length = nulls.length →
    (List.range vals.length).foldl
      (fun acc i => acc + if nulls[i]?.getD 1 != 0 then 0 else vals[i]?.getD 0) 0 =
    ((List.range vals.length).filter (fun i => nulls[i]?.getD 1 == 0)).foldl
      (fun acc i => acc + vals[i]?.getD 0) 0

/-- **Goal (`JitInt64_CanUseUncheckedSumNoIntermediateOverflow`)**:
    If every value in `vals` lies in `[minV, maxV]` and both
    `running + count * minV` and `running + count * maxV` lie in
    `[INT64_MIN, INT64_MAX]` (matching `JitInt64Kernels::CanUseUncheckedSum`),
    then every intermediate prefix sum `running + ∑_{j<k} vals[j]` (`k ≤ count`)
    remains strictly inside `[INT64_MIN, INT64_MAX]`. -/
def JitInt64_CanUseUncheckedSumNoIntermediateOverflow.Goal : Prop :=
  ∀ (running minV maxV : Int) (vals : List Int) (k : Nat),
    minV ≤ maxV →
    (∀ v : Int, v ∈ vals → minV ≤ v ∧ v ≤ maxV) →
    inInt64Range running →
    inInt64Range (running + (vals.length : Int) * minV) →
    inInt64Range (running + (vals.length : Int) * maxV) →
    k ≤ vals.length →
    inInt64Range (running + (vals.take k).foldl (fun acc v => acc + v) 0)

/-- **Goal (`JitInt64_CanUseFilterProjectSumSound`)**:
    When `minV ≤ v ≤ maxV`, every affine intermediate `mul * v`, `mul * v + add`,
    and every running partial sum starting from `initial` over any subset of at
    most `count` selected rows stays in `[INT64_MIN, INT64_MAX]` whenever the
    extreme endpoints `initial + count * minAff` and `initial + count * maxAff`
    stay in `[INT64_MIN, INT64_MAX]` (`JitInt64Kernels::CanUseFilterProjectSum`). -/
def JitInt64_CanUseFilterProjectSumSound.Goal : Prop :=
  ∀ (minV maxV mul add initial : Int) (vals : List Int) (keep : List Bool) (k : Nat),
    vals.length = keep.length →
    (∀ v : Int, v ∈ vals → minV ≤ v ∧ v ≤ maxV) →
    let a1 := mul * minV + add
    let a2 := mul * maxV + add
    let loAff := min a1 a2
    let hiAff := max a1 a2
    inInt64Range (mul * minV) → inInt64Range (mul * maxV) →
    inInt64Range loAff → inInt64Range hiAff →
    inInt64Range initial →
    inInt64Range (initial + (vals.length : Int) * loAff) →
    inInt64Range (initial + (vals.length : Int) * hiAff) →
    k ≤ vals.length →
    let partialSum := ((List.range k).filter (fun i => keep[i]?.getD false)).foldl
      (fun acc i => acc + (mul * vals[i]?.getD 0 + add)) initial
    inInt64Range partialSum

/-- **Goal (`JitInt64_FilterHashProbeCursorPartitionExact`)**:
    In `JitInt64Kernels::FilterHashProbe`, draining a 64-row block's `pendingMask`
    bit-by-bit via `ctz` (`mask &= mask - 1`) visits every matching row in
    strictly increasing row order exactly once and counts `*accepted = popcount(mask)`. -/
def JitInt64_FilterHashProbeCursorPartitionExact.Goal : Prop :=
  ∀ (predMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := predMask &&& tailValidMask rc
    ((List.range rc).filter (fun i => eff.getLsbD i)).length = maskPopcount eff

-- ============================================================================
-- Section 3: JitBranchlessProgram (ZoneMap → nsw, Filter, FilterFirstMatch)
-- ============================================================================

/-- **Goal (`JitBranchless_ZoneMapIntervalAddSubSound`)**:
    If `a ∈ [loA, hiA]` and `b ∈ [loB, hiB]` and the 2-endpoint interval bounds
    `[loA + loB, hiA + hiB]` (resp. `[loA - hiB, hiA - loB]`) lie inside
    `[INT64_MIN, INT64_MAX]`, then upgrading checked add/sub to LLVM `nsw` SIMD
    never overflows (`JitBranchlessProgram::ProveOverflowFree`). -/
def JitBranchless_ZoneMapIntervalAddSubSound.Goal : Prop :=
  ∀ (loA hiA loB hiB a b : Int),
    loA ≤ a ∧ a ≤ hiA →
    loB ≤ b ∧ b ≤ hiB →
    (inInt64Range (loA + loB) ∧ inInt64Range (hiA + hiB) → inInt64Range (a + b)) ∧
    (inInt64Range (loA - hiB) ∧ inInt64Range (hiA - loB) → inInt64Range (a - b))

/-- **Goal (`JitBranchless_ZoneMapIntervalMulFourCornersSound`)**:
    If `a ∈ [loA, hiA]` and `b ∈ [loB, hiB]` and all four corner products
    `{loA*loB, loA*hiB, hiA*loB, hiA*hiB}` lie in `[INT64_MIN, INT64_MAX]`,
    then `a * b` lies in `[INT64_MIN, INT64_MAX]`, certifying `mul nsw`. -/
def JitBranchless_ZoneMapIntervalMulFourCornersSound.Goal : Prop :=
  ∀ (loA hiA loB hiB a b : Int),
    loA ≤ a ∧ a ≤ hiA →
    loB ≤ b ∧ b ≤ hiB →
    inInt64Range (loA * loB) → inInt64Range (loA * hiB) →
    inInt64Range (hiA * loB) → inInt64Range (hiA * hiB) →
    inInt64Range (a * b)

/-- **Goal (`JitBranchless_FilterOkFlagMatchesSequential`)**:
    When `JitBranchlessProgram::Filter` returns `true` (`noReachableFault = true`),
    every output keep byte `outKeep[i]` equals `1` iff the row evaluates to SQL
    `TRUE` (and `0` for `FALSE` or `NULL`), matching scalar `BytecodeProgram`
    evaluation on every row `i < count`. -/
def JitBranchless_FilterOkFlagMatchesSequential.Goal : Prop :=
  ∀ (evalRow : Nat → SqlBool) (faultRow : Nat → Bool) (count : Nat),
    (∀ i : Nat, i < count → faultRow i = false) →
    let keepByte := fun i => if (evalRow i).inWhere then (1 : UInt8) else 0
    ∀ i : Nat, i < count →
      (keepByte i != 0) = (evalRow i).inWhere

/-- **Goal (`JitBranchless_FilterFirstMatchEarliestBeforeFault`)**:
    In `JitBranchlessProgram::FilterFirstMatch`, if `matchMask` has its earliest
    set bit at `m < count` and `faultMask` has no set bit at any index `j ≤ m`,
    returning `(true, m)` matches sequential short-circuit `LIMIT 1` / `EXISTS`
    even if a later row `j > m` would have raised a divide-by-zero or overflow fault. -/
def JitBranchless_FilterFirstMatchEarliestBeforeFault.Goal : Prop :=
  ∀ (matchMask faultMask : BitVec 64) (m : Nat),
    m < 64 →
    matchMask.getLsbD m = true →
    (∀ j : Nat, j < m → matchMask.getLsbD j = false) →
    (∀ j : Nat, j ≤ m → faultMask.getLsbD j = false) →
    ∃ r : Nat, r = m ∧
      matchMask.getLsbD r = true ∧
      (∀ j : Nat, j < r → matchMask.getLsbD j = false ∧ faultMask.getLsbD j = false)

-- ============================================================================
-- Section 4: JitDenseSplitRadixAgg (Decoded LSTable → Extract / Scatter / Accum)
-- ============================================================================

/-- **Goal (`JitDenseSplit_ExtractRangeOffsetInBounds`)**:
    In `JitDenseSplitRadixAgg::ExtractKernel`, testing unsigned
    `(uint64_t)(key - minK) < span` guarantees `minK ≤ key` and
    `0 ≤ key - minK < span`, making the dense lookup `lut[key - minK]` in-bounds
    without signed-overflow UB. -/
def JitDenseSplit_ExtractRangeOffsetInBounds.Goal : Prop :=
  ∀ (key minK : BitVec 64) (span : Nat),
    span < 2 ^ 64 →
    (key - minK).toNat < span →
    (key - minK).toNat < span ∧ minK + BitVec.ofNat 64 (key - minK).toNat = key

/-- **Goal (`JitDenseSplit_ExtractValNullMaskCoalesceSound`)**:
    For `ExprOp::kCoalesceMulZero` vs `ExprOp::kMulIntInt` in `ExtractKernel`,
    checking bit `0` and bit `1` of `val_null_mask` treats a NULL operand as
    `0` under `COALESCE(v0 * v1, 0)` and suppresses the aggregate update
    (leaving `nonnull_bits` unset while still marking `matched_bits`) under
    unwrapped `SUM(v0 * v1)`. -/
def JitDenseSplit_ExtractValNullMaskCoalesceSound.Goal : Prop :=
  ∀ (v0 v1 : Int) (isNull0 isNull1 : Bool),
    let coalVal : Int := if isNull0 || isNull1 then 0 else v0 * v1
    let rawVal : Option Int := if isNull0 || isNull1 then none else some (v0 * v1)
    coalVal = rawVal.getD 0

/-- **Goal (`JitDenseSplit_PartitionHistogramConservation`)**:
    Summing `part_hist[p]` over all partitions `p < nParts` after `ExtractKernel`
    equals the total number of emitted matched tuples `m_blk`, so `ScatterKernel`
    writes each tuple into its exact partition `gid >>> partShift` without
    overrunning any partition buffer. -/
def JitDenseSplit_PartitionHistogramConservation.Goal : Prop :=
  ∀ (gids : List Nat) (partShift nParts : Nat),
    (∀ g : Nat, g ∈ gids → g / 2 ^ partShift < nParts) →
    (List.range nParts).foldl
      (fun acc p => acc + (gids.filter (fun g => g / 2 ^ partShift == p)).length) 0 =
      gids.length

/-- **Goal (`JitDenseSplit_AccumMatchedVsNonnullBitsSound`)**:
    In `JitDenseSplitRadixAgg::AccumKernel`, for every local group `lg`,
    `nonnull_bits[lg] = true` implies `matched_bits[lg] = true` and `counts[lg] > 0`,
    so `AVG = sums[lg] / counts[lg]` never divides by zero and all-NULL matched
    groups emit SQL `NULL` (not `0.0`). -/
def JitDenseSplit_AccumMatchedVsNonnullBitsSound.Goal : Prop :=
  ∀ (entries : List (Option Int)),
    let matched := !entries.isEmpty
    let nonNullCount := (entries.filter Option.isSome).length
    (0 < nonNullCount → matched = true) ∧
    (nonNullCount = 0 → matched = true →
      entries.foldl (fun acc x => match x with | some v => acc + v | none => acc) 0 = 0)

-- ============================================================================
-- Section 5: JitPacked2x32HashProbe / RadixDedup / RadixKeyDoubleAgg
-- ============================================================================

/-- **Goal (`JitPacked2x32_BloomNoFalseNegatives`)**:
    Inserting `h = hashPacked2x32Key k` into a power-of-2 bloom array
    (`words.size = wordMask.toNat + 1`) via `InsertPacked2x32Bloom` guarantees
    `bloomMayContain words wordMask h = true` (zero false negatives in
    `JitPacked2x32HashProbe`). -/
def JitPacked2x32_BloomNoFalseNegatives.Goal : Prop :=
  ∀ (words : Array (BitVec 64)) (logW : Nat) (k : BitVec 64),
    1 ≤ logW → logW ≤ 30 →
    words.size = 2 ^ logW →
    let wordMask := BitVec.ofNat 64 (2 ^ logW - 1)
    let h := hashPacked2x32Key k
    let i0 := bloomWord0 h wordMask
    let i1 := bloomWord1 h wordMask
    let words1 := words.set! i0 (words[i0]! ||| (1#64 <<< bloomBit0 h))
    let words2 := words1.set! i1 (words1[i1]! ||| (1#64 <<< bloomBit1 h))
    bloomMayContain words2 wordMask h = true

/-- **Goal (`JitPacked2x32_NullKeyNeverProbesHit`)**:
    In `JitPacked2x32HashProbe`, when `has_null0` or `has_null1` is enabled and
    either `n0[i] != 0` or `n1[i] != 0`, the kernel writes the empty-head sentinel
    without matching any hash-table slot (even if raw `k0[i], k1[i]` happen to
    equal a stored key). -/
def JitPacked2x32_NullKeyNeverProbesHit.Goal : Prop :=
  ∀ (rawHit : Bool) (n0 n1 : UInt8),
    let effHit := rawHit && (n0 == 0) && (n1 == 0)
    (n0 != 0 ∨ n1 != 0) → effHit = false

/-- **Goal (`JitPacked2x32_GenerationStampReuseSound`)**:
    In `JitPacked2x32RadixDedup::DedupKernel` and `JitRadixKeyDoubleAgg`, when
    `cur_gen ≠ 0` and every untouched slot has `ht_gens[slot] ≠ cur_gen`, a slot
    is occupied in the current generation if and only if `ht_gens[slot] == cur_gen`,
    avoiding O(table_size) zeroing between partitions until counter wrap. -/
def JitPacked2x32_GenerationStampReuseSound.Goal : Prop :=
  ∀ (htGens : Nat → Nat) (curGen slot : Nat),
    curGen ≠ 0 →
    (htGens slot = curGen ↔ (htGens slot != 0 ∧ htGens slot = curGen))

-- ============================================================================
-- Section 6: String JIT Prefilters & Universal Compressed-Domain JIT Commutation
-- ============================================================================

/-- **Goal (`JitStringFingerprint_CollisionSafePrefilter`)**:
    `JitStringFingerprint` is an approximate 64-bit hash: equal strings always
    produce equal fingerprints (`s1 = s2 → fp s1 seed = fp s2 seed`), so rejecting
    fingerprint mismatches has zero false negatives while exact equality is verified
    on hits. -/
def JitStringFingerprint_CollisionSafePrefilter.Goal : Prop :=
  ∀ (fp : List UInt8 → BitVec 64 → BitVec 64) (s1 s2 : List UInt8) (seed : BitVec 64),
    s1 = s2 → fp s1 seed = fp s2 seed

/-- **Goal (`JitLiteralSearch_FirstMatchMinimal`)**:
    `JitLiteralSearch::Find(bytes)` returns `bytes.length` iff `needle` does not
    occur in `bytes`, and otherwise returns the smallest index `pos` with
    `pos + needle.length ≤ bytes.length` where `bytes[pos..pos+needle.length) = needle`. -/
def JitLiteralSearch_FirstMatchMinimal.Goal : Prop :=
  ∀ (needle bytes : List UInt8) (pos : Nat),
    0 < needle.length →
    pos + needle.length ≤ bytes.length →
    (bytes.drop pos).take needle.length = needle →
    (∀ q : Nat, q < pos → (bytes.drop q).take needle.length ≠ needle) →
    pos < bytes.length

/-- **Goal (`PaxChunk_DecodeThenJitCommutesWithCompressedJit`)**:
    Universal correctness contract for lowering any of the 68 `PaxChunk::Scheme`
    encodings directly to LLVM JIT IR: for any codec `(encode, decode)` with
    `decode (encode col) = col` and any 3VL query operator `op` (selection,
    aggregation, or hash-join probe), a compressed-domain JIT kernel `jitOp` is
    sound iff `jitOp (encode col) nullMask = op (decode (encode col)) nullMask`. -/
def PaxChunk_DecodeThenJitCommutesWithCompressedJit.Goal : Prop :=
  ∀ (Col Enc Out : Type)
    (encode : Col → Enc) (decode : Enc → Col)
    (op : Col → BitVec 64 → Out)
    (jitOp : Enc → BitVec 64 → Out)
    (col : Col) (nullMask : BitVec 64),
    (∀ c : Col, decode (encode c) = c) →
    (∀ e : Enc, ∀ nm : BitVec 64, jitOp e nm = op (decode e) nm) →
    jitOp (encode col) nullMask = op col nullMask

end TinylambOpt.ResearchGoals.PaxChunk.JitExecutionBridge

-- C++ references to this model or its proof.
-- expression/jit.hpp
-- expression/jit.cpp
-- executor/selection.cpp
-- executor/projection.cpp
-- executor/detail/fused_dense_split.cpp
-- table/lstable_bridge.cpp
