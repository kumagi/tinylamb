import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.DeltaAndEntropy

/-!
# Compressed-Run JIT Lowering Goals — Tier 3: Register-Pipelined Decode-and-Eval JIT (18 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 18 `PaxChunk::Scheme`
encodings where **prefix/delta/state dependencies prevent independent lane-wise non-decode
comparison**, yet **checkpoint/block pruning + register-pipelined decode-and-eval JIT**
eliminates intermediate `int_cells` memory traffic cleanly:

`5:kDeltaFp`, `7:kXorFor`, `9:kEliasFano`, `10:kWavelet`, `11:kDeltaFor`,
`12:kDeltaBitweave`, `19:kDeltaVarint`, `31:kXorForC`, `35:kInterp`, `37:kDeltaPfor`,
`38:kWaveletR`, `39:kQpp`, `48:kSimple8b`, `50:kStreamVByte`, `52:kD2Pfor`,
`54:kDeltaSimd`, `55:kS4`, `67:kDeltaFastPfor`.

Also includes the foundational **prefix-dependency barrier** proposition proving why
a single delta lane `d_i` cannot determine `pred(v_i)` without the prefix accumulator.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier3PipelinedDecode

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.Schemes.DeltaAndEntropy

/-- Helper: build a 64-bit LSB-first mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

/-- **Foundational Barrier (`T3_DeltaLaneLocalPredicateImpossible`)**:
    Why delta-family schemes cannot be evaluated purely lane-locally without prefix
    accumulation: two sequences can have the exact same local delta `d_1 = 0` at row 1
    yet disagree on `v_1 > 0` because of a different prior value `v_0`. -/
def T3_DeltaLaneLocalPredicateImpossible.Goal : Prop :=
  ∃ (v0a v0b d1 : Int),
    d1 = 0 ∧
    decide (v0a + d1 > 0) ≠ decide (v0b + d1 > 0)

-- ============================================================================
-- Scheme 5: kDeltaFp
-- ============================================================================

/-- **Goal (`T3_DeltaFp_CheckpointPruneThenPipelinedSumJit`)**:
    JIT prunes monotone `kDeltaFp` checkpoint blocks via `[ck_b, ck_{b+1}]` and
    fuses running prefix sum + predicate + `SUM` in registers for overlapping blocks. -/
def T3_DeltaFp_CheckpointPruneThenPipelinedSumJit.Goal : Prop :=
  ∀ (ck : Int) (deltas : List Int) (pred : Int → Bool),
    let vals := applyDeltas ck deltas
    let fusedSum := (deltas.foldl (fun (st : Int × Int) d =>
      let nxt := st.1 + d
      (nxt, if pred nxt then st.2 + nxt else st.2)) (ck, if pred ck then ck else 0)).2
    fusedSum = (vals.filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 7: kXorFor
-- ============================================================================

/-- **Goal (`T3_XorFor_PipelinedXorChainEvalJit`)**:
    Even though XOR chaining requires sequential `cur = prev ^^^ diff`, JIT keeps `cur`
    in a scalar/SIMD register and fuses predicate evaluation immediately without writing
    a decoded `double[]` buffer. -/
def T3_XorFor_PipelinedXorChainEvalJit.Goal : Prop :=
  ∀ (first : BitVec 64) (xors : List (BitVec 64)) (pred : BitVec 64 → Bool),
    let fusedCnt := (xors.foldl (fun (st : BitVec 64 × Nat) x =>
      let nxt := st.1 ^^^ x
      (nxt, if pred nxt then st.2 + 1 else st.2)) (first, if pred first then 1 else 0)).2
    let recon := (xors.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) ([first], first)).1
    fusedCnt = (recon.filter pred).length

-- ============================================================================
-- Scheme 9: kEliasFano
-- ============================================================================

/-- **Goal (`T3_EliasFano_MonotoneWindowThenPipelinedScanJit`)**:
    `kEliasFano` range predicates locate `[iLo, iHi)` via `EfSelectDir` bisect in
    O(log n), then JIT pipelines `(high << l) | low + base` straight into downstream
    aggregation/join without materializing rows outside `[iLo, iHi)`. -/
def T3_EliasFano_MonotoneWindowThenPipelinedScanJit.Goal : Prop :=
  ∀ (vals : List Int) (lo hi : Int),
    (∀ i j : Nat, i ≤ j → j < vals.length → vals[i]?.getD 0 ≤ vals[j]?.getD 0) →
    ∃ iLo iHi : Nat,
      iLo ≤ iHi ∧ iHi ≤ vals.length ∧
      let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
      ((vals.drop iLo).take (iHi - iLo)).foldl (fun acc v => acc + v) 0 =
        (vals.filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 10: kWavelet
-- ============================================================================

/-- **Goal (`T3_Wavelet_RangeCountWithoutRowMaterialization`)**:
    On `kWavelet`, unnullable range `COUNT` resolves in O(W) popcount rank steps
    without materializing rows; row-wise predicate masks pipeline bit-level descent
    into `AndNotColumnNulls`. -/
def T3_Wavelet_RangeCountWithoutRowMaterialization.Goal : Prop :=
  ∀ (vals : List Int) (lo hi : Int),
    lo ≤ hi →
    (vals.filter (fun v => decide (lo ≤ v ∧ v ≤ hi))).length +
      (vals.filter (fun v => decide (v < lo))).length =
      (vals.filter (fun v => decide (v ≤ hi))).length

-- ============================================================================
-- Scheme 11: kDeltaFor
-- ============================================================================

/-- **Goal (`T3_DeltaFor_Block128PipelinedSimdPrefixJit`)**:
    With `C = 128` checkpoints, JIT unpacks `FOR-BA` deltas in 128-row blocks, runs
    in-register SIMD prefix sum from `ck[b]`, and fuses predicate + `AndNotColumnNulls`
    with zero `int_cells` spill. -/
def T3_DeltaFor_Block128PipelinedSimdPrefixJit.Goal : Prop :=
  ∀ (ck : Int) (deltas : List Int) (pred : Int → Bool),
    let vals := applyDeltas ck deltas
    let fusedCnt := (deltas.foldl (fun (st : Int × Nat) d =>
      let nxt := st.1 + d
      (nxt, if pred nxt then st.2 + 1 else st.2)) (ck, if pred ck then 1 else 0)).2
    fusedCnt = (vals.filter pred).length

-- ============================================================================
-- Scheme 12: kDeltaBitweave
-- ============================================================================

/-- **Goal (`T3_DeltaBitweave_ConstWidthPipelinedPrefixJit`)**:
    Specializing `w` at JIT compile time fuses `w`-bit delta unpacking, in-register
    prefix sum from `ck[b]`, and predicate evaluation in one 128-row block loop. -/
def T3_DeltaBitweave_ConstWidthPipelinedPrefixJit.Goal : Prop :=
  ∀ (ck : BitVec 64) (deltas : List (BitVec 64)) (k : Nat),
    k ≤ deltas.length →
    (applyDeltasU64 ck deltas)[k]?.getD 0#64 =
      ck + (deltas.take k).foldl (fun acc d => acc + d) 0#64

-- ============================================================================
-- Scheme 19: kDeltaVarint
-- ============================================================================

/-- **Goal (`T3_DeltaVarint_CheckpointPipelinedEvalJit`)**:
    Checkpointed LEB128 zigzag deltas decode independently per checkpoint block,
    pipelining `cur += zzDec(u)` directly into register-resident predicate/aggregate
    accumulators. -/
def T3_DeltaVarint_CheckpointPipelinedEvalJit.Goal : Prop :=
  ∀ (ck : Int) (rawU : List Nat) (pred : Int → Bool),
    let deltas := rawU.map zzDec
    let vals := applyDeltas ck deltas
    let fusedSum := (rawU.foldl (fun (st : Int × Int) u =>
      let nxt := st.1 + zzDec u
      (nxt, if pred nxt then st.2 + nxt else st.2)) (ck, if pred ck then ck else 0)).2
    fusedSum = (vals.filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 31: kXorForC
-- ============================================================================

/-- **Goal (`T3_XorForC_CheckpointIndependentPipelinedJit`)**:
    `C = 128` checkpoints break the serial XOR chain across blocks, allowing JIT to
    evaluate multiple 128-row `kXorForC` blocks in parallel registers without spilling. -/
def T3_XorForC_CheckpointIndependentPipelinedJit.Goal : Prop :=
  ∀ (first : BitVec 64) (x0 x1 : List (BitVec 64)),
    let ck1 := x0.foldl (fun acc x => acc ^^^ x) first
    let chain := fun (init : BitVec 64) (xs : List (BitVec 64)) =>
      (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
        let nxt := st.2 ^^^ x
        (st.1 ++ [nxt], nxt)) ([init], init)).1
    (chain first (x0 ++ x1)).drop x0.length = chain ck1 x1

-- ============================================================================
-- Scheme 35: kInterp
-- ============================================================================

/-- **Goal (`T3_Interp_BlockBracketPruneThenPipelinedJit`)**:
    JIT skips 128-row `kInterp` blocks whose `[first, last]` checkpoint bracket is
    disjoint from `[lo, hi]`, and decodes only boundary blocks into register accumulators. -/
def T3_Interp_BlockBracketPruneThenPipelinedJit.Goal : Prop :=
  ∀ (first last lo hi : Int) (vals : Nat → Int) (rc : Nat),
    rc ≤ 128 →
    (last < lo ∨ hi < first) →
    (∀ i : Nat, i < rc → first ≤ vals i ∧ vals i ≤ last) →
    ((List.range rc).filter (fun i => decide (lo ≤ vals i ∧ vals i ≤ hi))).length = 0

-- ============================================================================
-- Scheme 37: kDeltaPfor
-- ============================================================================

/-- **Goal (`T3_DeltaPfor_PatchInBlockThenPipelinedPrefixJit`)**:
    Within a `kDeltaPfor` block, JIT unpacks low-bit deltas into an L1 stack tile,
    applies sparse delta patches, and fuses prefix sum + `AndNotColumnNulls` + `SUM`. -/
def T3_DeltaPfor_PatchInBlockThenPipelinedPrefixJit.Goal : Prop :=
  ∀ (ck : Int) (deltas : List Int) (pred : Int → Bool),
    let vals := applyDeltas ck deltas
    let fusedSum := (deltas.foldl (fun (st : Int × Int) d =>
      let nxt := st.1 + d
      (nxt, if pred nxt then st.2 + nxt else st.2)) (ck, if pred ck then ck else 0)).2
    fusedSum = (vals.filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 38: kWaveletR
-- ============================================================================

/-- **Goal (`T3_WaveletR_RankDirRangeCountJit`)**:
    `kWaveletR`'s rank directory reduces range `COUNT` to O(W) constant-time `popcount`
    lookups without decoding rows; filtered sums pipeline surviving rows into registers. -/
def T3_WaveletR_RankDirRangeCountJit.Goal : Prop :=
  ∀ (bits : List Bool) (B pos : Nat),
    0 < B → pos ≤ bits.length →
    ((bits.take ((pos / B) * B)).filter id).length +
      (((bits.drop ((pos / B) * B)).take (pos % B)).filter id).length =
      ((bits.take pos).filter id).length

-- ============================================================================
-- Scheme 39: kQpp
-- ============================================================================

/-- **Goal (`T3_Qpp_PolynomialPlusResidualFusedEvalJit`)**:
    JIT evaluates `a + b*i + c*i^2` via strength-reduced finite differences in registers
    (`Δ1 += 2c`, `pred += Δ1`), adds the unpacked residual `res_i`, and fuses predicates
    without materializing `vals`. -/
def T3_Qpp_PolynomialPlusResidualFusedEvalJit.Goal : Prop :=
  ∀ (a b c : Int) (i : Nat),
    let p : Nat → Int := fun k => a + b * (k : Int) + c * ((k * k : Nat) : Int)
    p (i + 1) - p i = b + c * ((2 * i + 1 : Nat) : Int)

-- ============================================================================
-- Scheme 48: kSimple8b
-- ============================================================================

/-- **Goal (`T3_Simple8b_SelectorSwitchUnrolledPipelinedJit`)**:
    Because each 64-bit `kSimple8b` word has a variable 4-bit selector (`0..15`),
    cross-word SIMD lane indexing is impossible; JIT instead compiles a 16-way
    unrolled word-unpacker that feeds unpacked offsets straight into predicate/sum registers. -/
def T3_Simple8b_SelectorSwitchUnrolledPipelinedJit.Goal : Prop :=
  ∀ (base : Int) (offs : List Int) (pred : Int → Bool),
    offs.foldl (fun acc off => if pred (base + off) then acc + (base + off) else acc) 0 =
      ((offs.map (fun off => base + off)).filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 50: kStreamVByte
-- ============================================================================

/-- **Goal (`T3_StreamVByte_4LaneShufflePipelinedJit`)**:
    JIT decodes 4-value `kStreamVByte` groups via a 256-entry SIMD shuffle LUT
    (`pshufb` / `tbl`) + zigzag decode in registers and fuses predicate/sum directly,
    avoiding intermediate memory stores. -/
def T3_StreamVByte_4LaneShufflePipelinedJit.Goal : Prop :=
  ∀ (rawU : List Nat) (pred : Int → Bool),
    rawU.foldl (fun acc u =>
      let v := zzDec u
      if pred v then acc + v else acc) 0 =
      ((rawU.map zzDec).filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 52: kD2Pfor
-- ============================================================================

/-- **Goal (`T3_D2Pfor_Checkpoint256PipelinedSecondOrderJit`)**:
    Using `C = 256` `(val, sdp)` checkpoints, JIT runs 2-stage in-register prefix sums
    (`d += d2; v += d`) per 256-row block and fuses predicate evaluation and `SUM`. -/
def T3_D2Pfor_Checkpoint256PipelinedSecondOrderJit.Goal : Prop :=
  ∀ (v0 d0 : Int) (d2s : List Int) (pred : Int → Bool),
    let recon := (d2s.foldl (fun (st : List Int × Int × Int) d2 =>
      let d1 := st.2.2 + d2
      let v1 := st.2.1 + d1
      (st.1 ++ [v1], v1, d1)) ([v0], v0, d0)).1
    let fusedSum := (d2s.foldl (fun (st : Int × Int × Int) d2 =>
      let d1 := st.2.1 + d2
      let v1 := st.1 + d1
      (v1, d1, if pred v1 then st.2.2 + v1 else st.2.2))
      (v0, d0, if pred v0 then v0 else 0)).2.2
    fusedSum = (recon.filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 54: kDeltaSimd
-- ============================================================================

/-- **Goal (`T3_DeltaSimd_4LaneUnpackPlusPrefixFusionJit`)**:
    Specializing `w ∈ [1, 64]` at JIT compile time unpacks 4 interleaved delta lanes
    into `<4 x i64>` registers, runs horizontal prefix sum from `ck[b]`, and fuses
    predicates and `AndNotColumnNulls` without writing `int_cells`. -/
def T3_DeltaSimd_4LaneUnpackPlusPrefixFusionJit.Goal : Prop :=
  ∀ (ck : BitVec 64) (d0 d1 d2 d3 : BitVec 64),
    let v0 := ck + d0
    let v1 := v0 + d1
    let v2 := v1 + d2
    let v3 := v2 + d3
    applyDeltasU64 ck [d0, d1, d2, d3] = [ck, v0, v1, v2, v3]

-- ============================================================================
-- Scheme 55: kS4
-- ============================================================================

/-- **Goal (`T3_S4_64RowWrappingDeltaPipelinedJit`)**:
    Each 64-row `kS4` block has its own `(lo[b], w[b], ck[b])`, so JIT unpacks `w[b]`-bit
    wrapping deltas in registers, adds `lo[b]`, prefix-sums from `ck[b]`, and outputs
    a single 64-bit predicate word masked by `~~~nullMask`. -/
def T3_S4_64RowWrappingDeltaPipelinedJit.Goal : Prop :=
  ∀ (w : Nat) (prev v lo : BitVec 64),
    w ≤ 64 →
    ((v - prev) - lo).toNat < 2 ^ w →
    prev + (lo + BitVec.ofNat 64 (((v - prev) - lo).toNat % (2 ^ w))) = v

-- ============================================================================
-- Scheme 67: kDeltaFastPfor
-- ============================================================================

/-- **Goal (`T3_DeltaFastPfor_BlockMetaPrunePlusPipelinedPatchJit`)**:
    `kDeltaFastPfor` combines O(1) per-128-row `[bMin, bMax, blockSum]` pruning/fast-sum
    (T1) with in-register delta patch + prefix-sum pipelining (T3) for boundary blocks. -/
def T3_DeltaFastPfor_BlockMetaPrunePlusPipelinedPatchJit.Goal : Prop :=
  ∀ (bMin bMax : Int) (pred : Int → Bool) (vals : Nat → Int) (rc : Nat),
    rc ≤ 128 →
    (∀ i : Nat, i < rc → bMin ≤ vals i ∧ vals i ≤ bMax) →
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = false) →
      ((List.range rc).filter (fun i => pred (vals i))).length = 0) ∧
    ((∀ v : Int, bMin ≤ v ∧ v ≤ bMax → pred v = true) →
      ((List.range rc).filter (fun i => pred (vals i))).foldl (fun acc (i : Nat) => acc + vals i) 0 =
        (List.range rc).foldl (fun acc (i : Nat) => acc + vals i) 0)

end TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier3PipelinedDecode

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
