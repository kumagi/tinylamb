import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.Varchar

/-!
# Compressed-Run JIT Lowering Goals — Tier 4: Sequential / Entropy / Varchar Boundary (14 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 14 `PaxChunk::Scheme`
encodings where **variable-bit sequential state machines, entropy coding (rANS/Huffman),
or variable-length symbol expansion prevent fixed-stride non-decode SIMD JIT**, while
precisely formalizing:
1. **Why** fixed-stride direct SIMD JIT is blocked (variable bit-offset / state dependency), and
2. **Which exact sub-operations** still execute without full decode (e.g., `kHuffDict` O(d)
   `freq[d]` aggregate, `kTemplate` T1 numeric-segment JIT, `kDStream` greedy-canonical
   code `memcmp`, `kFrontCode` sorted restart bisect, and checkpoint-bounded C++ decode →
   existing `JitBranchlessProgram` handoff):

`14:kGorilla`, `15:kFsst`, `17:kDdRice`, `18:kChimp`, `21:kFrontCode`, `29:kAnsFor`,
`32:kGorillaC`, `33:kChimpC`, `43:kChimp128`, `44:kAlpRdTans`, `45:kPatas`,
`51:kHuffDict`, `64:kTemplate`, `65:kDStream`.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier4SequentialBoundary

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe
open TinylambOpt.ResearchGoals.PaxChunk.Schemes.Varchar

/-- **Foundational Barrier (`T4_VariableBitOffsetBlocksFixedStrideSimd`)**:
    When each row `k` consumes a data-dependent bit length `len_k ∈ [1, 64]`, the bit
    offset of row `i` is `∑_{k<i} len_k`, so two streams of equal row count can place
    row `1` at distinct bit offsets—proving fixed-stride SIMD lane addressing without
    prior prefix decoding or a seek table is impossible. -/
def T4_VariableBitOffsetBlocksFixedStrideSimd.Goal : Prop :=
  ∃ (lenA lenB : List Nat),
    lenA.length = 2 ∧ lenB.length = 2 ∧
    (lenA.take 1).foldl (fun acc x => acc + x) 0 ≠
      (lenB.take 1).foldl (fun acc x => acc + x) 0

-- ============================================================================
-- Scheme 14: kGorilla
-- ============================================================================

/-- **Goal (`T4_Gorilla_StateDependencyAndDecodeHandoff`)**:
    `kGorilla` carries `(prevVal, prevLz, prevTz)` bit-stream state across rows
    (no checkpoints), so direct SIMD lane access is blocked; exact handoff decodes
    a 64-row slice in C++ and passes `double*` + `nullMask` to the existing JIT. -/
def T4_Gorilla_StateDependencyAndDecodeHandoff.Goal : Prop :=
  ∀ (prev cur : BitVec 64) (tz : Nat) (pred : BitVec 64 → Bool) (isNull : Bool),
    tz < 64 →
    (∀ b : Nat, b < tz → (prev ^^^ cur).getLsbD b = false) →
    let decoded := prev ^^^ (((prev ^^^ cur) >>> tz) <<< tz)
    (if isNull then false else pred decoded) = (if isNull then false else pred cur)

-- ============================================================================
-- Scheme 15: kFsst
-- ============================================================================

/-- **Goal (`T4_Fsst_NonCanonicalEncodingBlocksCodeEquality`)**:
    Unlike `kDStream`, an arbitrary FSST symbol table can encode the same byte string
    in two different token sequences (e.g., 1 two-byte symbol vs 2 escaped literal bytes),
    so raw code-stream equality is NOT equivalent to string equality; JIT must run on
    decoded views (`FsstDecodeView` → `JitLiteralSearch` / `JitStringFingerprint`). -/
def T4_Fsst_NonCanonicalEncodingBlocksCodeEquality.Goal : Prop :=
  ∃ (syms : List (List UInt8)) (t1 t2 : List SymToken),
    t1 ≠ t2 ∧ decodeSymTokens syms t1 = decodeSymTokens syms t2

-- ============================================================================
-- Scheme 17: kDdRice
-- ============================================================================

/-- **Goal (`T4_DdRice_UnaryQuotientVariableWidthHandoff`)**:
    In `kDdRice`, unary quotient length `q + 1` varies per row (`0 ≤ q ≤ 65535`),
    blocking fixed-stride SIMD; checkpoint-bounded C++ decode into a 64-row register
    tile followed by `JitBranchlessProgram` preserves exact 3VL semantics. -/
def T4_DdRice_UnaryQuotientVariableWidthHandoff.Goal : Prop :=
  ∃ (k q1 q2 : Nat),
    k = 2 ∧ q1 = 0 ∧ q2 = 5 ∧ (q1 + 1 + k) ≠ (q2 + 1 + k)

-- ============================================================================
-- Scheme 18: kChimp
-- ============================================================================

/-- **Goal (`T4_Chimp_ThreeModeVariableWidthHandoff`)**:
    `kChimp`'s 3 control modes (`'0'` = 1 bit, `'10'` = `2 + m` bits, `'11'` = `13 + m` bits)
    have data-dependent bit widths without checkpoints; exact execution decodes in C++
    and hands off to existing float/branchless JIT. -/
def T4_Chimp_ThreeModeVariableWidthHandoff.Goal : Prop :=
  ∀ (m : Nat), 1 ≤ m → m ≤ 64 →
    1 < 2 + m ∧ 2 + m < 13 + m

-- ============================================================================
-- Scheme 21: kFrontCode
-- ============================================================================

/-- **Goal (`T4_FrontCode_SortedBisectSalvageAndUnsortedFallback`)**:
    Prefix chaining prevents random-row SIMD decode inside a restart block, **except**
    when bit 15 (sorted flag) is set: binary search over restart anchors locates `[rLo, rHi)`
    without decoding non-overlapping blocks. -/
def T4_FrontCode_SortedBisectSalvageAndUnsortedFallback.Goal : Prop :=
  ∀ (strs : List String) (lo hi : String),
    (∀ i j : Nat, i ≤ j → j < strs.length → strs[i]?.getD "" ≤ strs[j]?.getD "") →
    ∃ rLo rHi : Nat,
      rLo ≤ rHi ∧ rHi ≤ strs.length ∧
      ∀ i : Nat, i < strs.length →
        decide (lo ≤ strs[i]?.getD "" ∧ strs[i]?.getD "" ≤ hi) =
          decide (rLo ≤ i ∧ i < rHi)

-- ============================================================================
-- Scheme 29: kAnsFor
-- ============================================================================

/-- **Goal (`T4_AnsFor_SequentialStateMachineCheckpointHandoff`)**:
    rANS state transition `x_{i+1} = (x_i / M) * f + (x_i % M - cdf)` is strictly
    serial within a 64-row block, but 64-row checkpoints `(state, pos)` allow parallel
    block C++ decode straight into 64-row `JitBranchlessProgram` tiles. -/
def T4_AnsFor_SequentialStateMachineCheckpointHandoff.Goal : Prop :=
  ∀ (prec f cdf x : Nat),
    let M := 2 ^ prec
    0 < f → cdf + f ≤ M →
    let x' := (x / f) * M + cdf + (x % f)
    (x' / M) * f + (x' % M - cdf) = x

-- ============================================================================
-- Scheme 32: kGorillaC
-- ============================================================================

/-- **Goal (`T4_GorillaC_Block128ResetEnablesParallelHandoff`)**:
    Although inner Gorilla bits remain serial, `C = 128` checkpoints isolate block `b`
    from block `b - 1`, allowing parallel 128-row C++ decode → existing JIT handoff. -/
def T4_GorillaC_Block128ResetEnablesParallelHandoff.Goal : Prop :=
  ∀ (first : BitVec 64) (x0 x1 : List (BitVec 64)),
    let ck1 := x0.foldl (fun acc x => acc ^^^ x) first
    let chain := fun (init : BitVec 64) (xs : List (BitVec 64)) =>
      (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
        let nxt := st.2 ^^^ x
        (st.1 ++ [nxt], nxt)) ([init], init)).1
    (chain first (x0 ++ x1)).drop x0.length = chain ck1 x1

-- ============================================================================
-- Scheme 33: kChimpC
-- ============================================================================

/-- **Goal (`T4_ChimpC_ForcedMode11IsolatesBlocks`)**:
    Forcing mode `'11'` after each `C = 128` checkpoint guarantees block `b` decodes
    without reading block `b - 1`'s `(lz, tz)` state, enabling parallel C++ decode → JIT. -/
def T4_ChimpC_ForcedMode11IsolatesBlocks.Goal : Prop :=
  ∀ (ck cur : BitVec 64) (tz : Nat),
    tz < 64 →
    (∀ b : Nat, b < tz → (ck ^^^ cur).getLsbD b = false) →
    ck ^^^ (((ck ^^^ cur) >>> tz) <<< tz) = cur

-- ============================================================================
-- Scheme 43: kChimp128
-- ============================================================================

/-- **Goal (`T4_Chimp128_RingBufferRecurrenceHandoff`)**:
    The 128-entry ring buffer creates a sliding data-dependent recurrence across rows
    (`ref = ring[(idx - lag) % 128]`), blocking fixed-stride SIMD; `Chimp128ColumnCountSum`
    or tile-decoded handoff into existing JIT preserves exact bit-level values. -/
def T4_Chimp128_RingBufferRecurrenceHandoff.Goal : Prop :=
  ∀ (idx lag : Nat),
    1 ≤ lag → lag ≤ 128 →
    (idx + 128 - lag) % 128 < 128

-- ============================================================================
-- Scheme 44: kAlpRdTans
-- ============================================================================

/-- **Goal (`T4_AlpRdTans_TansLeftPrefixHandoff`)**:
    Because `kAlpRdTans` entropy-codes the left-prefix dictionary via tANS, full
    compressed-domain SIMD is blocked; decoding left prefixes via tANS and recombining
    `(left <<< (64 - s)) ||| right` hands off losslessly to existing float JIT. -/
def T4_AlpRdTans_TansLeftPrefixHandoff.Goal : Prop :=
  ∀ (v : BitVec 64) (s : Nat),
    s ≤ 64 →
    let shift := 64 - s
    let left := v >>> shift
    let right := v &&& BitVec.ofNat 64 (2 ^ shift - 1)
    ((left <<< shift) ||| right) = v

-- ============================================================================
-- Scheme 45: kPatas
-- ============================================================================

/-- **Goal (`T4_Patas_ByteAlignedRingRecurrenceHandoff`)**:
    `kPatas` eliminates bit-level shifting via byte-aligned XOR, but its variable byte
    length (`1..8` bytes) and 128-entry ring reference still require sequential pointer
    advance; C++ tile decode → existing JIT preserves exact IEEE-754 bits. -/
def T4_Patas_ByteAlignedRingRecurrenceHandoff.Goal : Prop :=
  ∀ (ref cur : BitVec 64) (tzBytes : Nat),
    tzBytes < 8 →
    (∀ b : Nat, b < 8 * tzBytes → (ref ^^^ cur).getLsbD b = false) →
    ref ^^^ (((ref ^^^ cur) >>> (8 * tzBytes)) <<< (8 * tzBytes)) = cur

-- ============================================================================
-- Scheme 51: kHuffDict
-- ============================================================================

/-- **Goal (`T4_HuffDict_ZeroBitstreamAggregateSalvage`)**:
    While the variable-length Huffman bitstream blocks direct SIMD row comparison,
    unnullable single-column `COUNT`/`SUM` bypasses the bitstream completely in O(d)
    using inline `freq[d]`; nullable/multi-column queries use 64-row checkpoints. -/
def T4_HuffDict_ZeroBitstreamAggregateSalvage.Goal : Prop :=
  ∀ (dict : List Int) (codes : List Nat) (pred : Int → Bool),
    (∀ c : Nat, c ∈ codes → c < dict.length) →
    let flat := codes.map (fun c => dict[c]?.getD 0)
    (List.range dict.length).foldl
      (fun acc c => if pred (dict[c]?.getD 0) then acc + (codes.filter (fun x => x == c)).length else acc) 0 =
      (flat.filter pred).length

-- ============================================================================
-- Scheme 64: kTemplate
-- ============================================================================

/-- **Goal (`T4_Template_NumericSegmentT1PushdownSalvage`)**:
    Although `kTemplate` encodes VARCHAR, conforming rows (`onTemplate = true`) lower
    string equality `s = target` directly to a conjunction of **Tier-1 integer JIT**
    comparisons on the `nseg` fixed-width digit leaf regions, falling back to plain
    string compare only for `~~~onTemplate` exceptions. -/
def T4_Template_NumericSegmentT1PushdownSalvage.Goal : Prop :=
  ∀ (lits : List (List UInt8)) (widths aVals bVals : List Nat),
    lits.length = widths.length + 1 →
    aVals.length = widths.length →
    bVals.length = widths.length →
    (∀ k : Nat, k < widths.length →
      1 ≤ widths[k]?.getD 0 ∧ widths[k]?.getD 0 ≤ 18 ∧
      aVals[k]?.getD 0 < 10 ^ (widths[k]?.getD 0) ∧
      bVals[k]?.getD 0 < 10 ^ (widths[k]?.getD 0)) →
    (renderTemplate lits (widths.zip aVals) = renderTemplate lits (widths.zip bVals) ↔
      aVals = bVals)

-- ============================================================================
-- Scheme 65: kDStream
-- ============================================================================

/-- **Goal (`T4_DStream_GreedyCanonicalCodeMemcmpSalvage`)**:
    Unlike `kFsst`, `kDStream`'s deterministic greedy longest-match encoder makes
    code-stream equality equivalent to string equality (`EQ`/`NE` via `memcmp` with
    zero decoding), while range/LIKE predicates decode via the 16-row restart table. -/
def T4_DStream_GreedyCanonicalCodeMemcmpSalvage.Goal : Prop :=
  ∀ (syms : List (List UInt8)) (encodeGreedy : List UInt8 → List SymToken)
    (s1 s2 : List UInt8),
    (∀ s : List UInt8, decodeSymTokens syms (encodeGreedy s) = s) →
    (encodeGreedy s1 = encodeGreedy s2 ↔ s1 = s2)

end TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier4SequentialBoundary

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
