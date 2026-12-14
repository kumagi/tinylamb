import Std.Tactic.BVDecide
import TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics
import TinylambOpt.Storage.PaxChunk.Schemes.DeltaAndEntropy

/-!
# Compressed-Run JIT Lowering — Tier 3: Register-Pipelined Decode-and-Eval JIT (18 Schemes + 1 Barrier)

Formal specifications and machine-checked proofs for the 18 `PaxChunk::Scheme`
encodings where **prefix/delta/state dependencies prevent independent lane-wise
non-decode comparison**, yet **checkpoint/block pruning + register-pipelined
decode-and-eval JIT** eliminates intermediate `int_cells` memory traffic cleanly:

`5:kDeltaFp`, `7:kXorFor`, `9:kEliasFano`, `10:kWavelet`, `11:kDeltaFor`,
`12:kDeltaBitweave`, `19:kDeltaVarint`, `31:kXorForC`, `35:kInterp`,
`37:kDeltaPfor`, `38:kWaveletR`, `39:kQpp`, `48:kSimple8b`, `50:kStreamVByte`,
`52:kD2Pfor`, `54:kDeltaSimd`, `55:kS4`, `67:kDeltaFastPfor`.

Also proves the foundational **prefix-dependency barrier**
(`t3_delta_lane_local_predicate_impossible`) explaining why a single delta lane
`d_i` cannot determine `pred(v_i)` without the prefix accumulator.
-/

namespace TinylambOpt.Storage.PaxChunk.CompressedJit.Tier3PipelinedDecode

open TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics
open TinylambOpt.Storage.PaxChunk.Schemes.DeltaAndEntropy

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

/-! ## Shared Helper Lemmas -/

private theorem applyDeltas_foldl_acc (deltas : List Int) (xs : List Int) (cur : Int) :
    (deltas.foldl (fun (st : List Int × Int) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) (xs, cur)).1 =
    xs ++ (deltas.foldl (fun (st : List Int × Int) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) ([], cur)).1 := by
  induction deltas generalizing xs cur with
  | nil => simp
  | cons d ds ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [ih (xs ++ [cur + d]) (cur + d), ih [cur + d] (cur + d), List.append_assoc]

private theorem applyDeltas_fused_sum (deltas : List Int) (pred : Int → Bool) (cur : Int) (acc : Int) :
    (deltas.foldl (fun (st : Int × Int) d =>
      let nxt := st.1 + d
      (nxt, if pred nxt then st.2 + nxt else st.2)) (cur, acc)).2 =
    ((deltas.foldl (fun (st : List Int × Int) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) ([], cur)).1.filter pred).foldl (fun a v => a + v) acc := by
  induction deltas generalizing cur acc with
  | nil => simp
  | cons d ds ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [applyDeltas_foldl_acc ds [cur + d] (cur + d), List.filter_append, List.foldl_append]
    simp only [List.filter_cons, List.filter_nil]
    cases hp : pred (cur + d)
    · simp only [Bool.false_eq_true, ↓reduceIte, List.foldl_nil]
      exact ih (cur + d) acc
    · simp only [↓reduceIte, List.foldl_cons, List.foldl_nil]
      exact ih (cur + d) (acc + (cur + d))

private theorem applyDeltas_fused_cnt (deltas : List Int) (pred : Int → Bool) (cur : Int) (acc : Nat) :
    (deltas.foldl (fun (st : Int × Nat) d =>
      let nxt := st.1 + d
      (nxt, if pred nxt then st.2 + 1 else st.2)) (cur, acc)).2 =
    acc + ((deltas.foldl (fun (st : List Int × Int) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) ([], cur)).1.filter pred).length := by
  induction deltas generalizing cur acc with
  | nil => simp
  | cons d ds ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [applyDeltas_foldl_acc ds [cur + d] (cur + d), List.filter_append, List.length_append]
    simp only [List.filter_cons, List.filter_nil]
    cases hp : pred (cur + d)
    · simp only [Bool.false_eq_true, ↓reduceIte, List.length_nil, Nat.zero_add]
      exact ih (cur + d) acc
    · simp only [↓reduceIte, List.length_singleton]
      rw [ih (cur + d) (acc + 1), Nat.add_assoc, Nat.add_comm 1]

private theorem xorChain_foldl_acc (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64) :
    (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) (acc, cur)).1 =
    acc ++ (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) ([], cur)).1 := by
  induction xs generalizing acc cur with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [ih (acc ++ [cur ^^^ x]) (cur ^^^ x), ih [cur ^^^ x] (cur ^^^ x), List.append_assoc]

private theorem xorChain_foldl_snd (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64) :
    (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) (acc, cur)).2 =
    xs.foldl (fun a x => a ^^^ x) cur := by
  induction xs generalizing acc cur with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.foldl_cons]
    exact ih (acc ++ [cur ^^^ x]) (cur ^^^ x)

private theorem xorChain_len (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64) :
    (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) (acc, cur)).1.length = acc.length + xs.length := by
  induction xs generalizing acc cur with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.length_cons]
    rw [ih, List.length_append, List.length_singleton]
    omega

private theorem downward_closed_prefix (P : Nat → Bool) (n : Nat)
    (hdown : ∀ i j : Nat, i ≤ j → j < n → P j = true → P i = true) :
    ∃ k : Nat, k ≤ n ∧ ∀ i : Nat, i < n → P i = decide (i < k) := by
  induction n with
  | zero => exact ⟨0, Nat.le_refl 0, fun i hi => by omega⟩
  | succ m ih =>
    by_cases hPm : P m = true
    · refine ⟨m + 1, Nat.le_refl _, fun i hi => ?_⟩
      have hPi : P i = true := hdown i m (by omega) (by omega) hPm
      simp [hPi, hi]
    · have hPmF : P m = false := by cases h : P m <;> simp_all
      have hdown' : ∀ i j : Nat, i ≤ j → j < m → P j = true → P i = true :=
        fun i j hij hjm hPj => hdown i j hij (by omega) hPj
      rcases ih hdown' with ⟨k, hkm, hk⟩
      refine ⟨k, by omega, fun i hi => ?_⟩
      by_cases him : i < m
      · exact hk i him
      · have hEq : i = m := by omega
        subst hEq
        have hnot : ¬(i < k) := by omega
        simp [hPmF, hnot]

private theorem monotone_window (f : Nat → Int) (n : Nat) (lo hi : Int)
    (hmono : ∀ i j : Nat, i ≤ j → j < n → f i ≤ f j) :
    ∃ iLo iHi : Nat, iLo ≤ iHi ∧ iHi ≤ n ∧
      ∀ i : Nat, i < n → decide (lo ≤ f i ∧ f i ≤ hi) = decide (iLo ≤ i ∧ i < iHi) := by
  by_cases hle : lo ≤ hi
  · rcases downward_closed_prefix (fun i => decide (f i < lo)) n (fun i j hij hjn hPj => by
      have hfj : f j < lo := of_decide_eq_true hPj
      have hfi : f i ≤ f j := hmono i j hij hjn
      exact decide_eq_true (by omega)) with ⟨iLo, hiLoN, hiLo⟩
    rcases downward_closed_prefix (fun i => decide (f i ≤ hi)) n (fun i j hij hjn hPj => by
      have hfj : f j ≤ hi := of_decide_eq_true hPj
      have hfi : f i ≤ f j := hmono i j hij hjn
      exact decide_eq_true (by omega)) with ⟨iHi, hiHiN, hiHi⟩
    have hiLoLeHi : iLo ≤ iHi := by
      by_cases h : iLo ≤ iHi
      · exact h
      · exfalso
        have hlt : iHi < iLo := by omega
        have h1 : decide (f iHi < lo) = true := by rw [hiLo iHi (by omega)]; exact decide_eq_true hlt
        have h2 : decide (f iHi ≤ hi) = false := by
          rw [hiHi iHi (by omega)]; exact decide_eq_false (by omega)
        have h1' : f iHi < lo := of_decide_eq_true h1
        have h2' : ¬(f iHi ≤ hi) := of_decide_eq_false h2
        omega
    refine ⟨iLo, iHi, hiLoLeHi, hiHiN, fun i hin => ?_⟩
    have h1 := hiLo i hin
    have h2 := hiHi i hin
    by_cases hlt : i < iLo
    · have hfl : f i < lo := of_decide_eq_true (by rw [h1]; exact decide_eq_true hlt)
      have hL : ¬(lo ≤ f i ∧ f i ≤ hi) := by omega
      have hR : ¬(iLo ≤ i ∧ i < iHi) := by omega
      simp [hL, hR]
    · have hfl : ¬(f i < lo) := of_decide_eq_false (by rw [h1]; exact decide_eq_false hlt)
      by_cases hhi : i < iHi
      · have hfh : f i ≤ hi := of_decide_eq_true (by rw [h2]; exact decide_eq_true hhi)
        have hL : lo ≤ f i ∧ f i ≤ hi := by omega
        have hR : iLo ≤ i ∧ i < iHi := by omega
        simp [hL, hR]
      · have hfh : ¬(f i ≤ hi) := of_decide_eq_false (by rw [h2]; exact decide_eq_false hhi)
        have hL : ¬(lo ≤ f i ∧ f i ≤ hi) := by omega
        have hR : ¬(iLo ≤ i ∧ i < iHi) := by omega
        simp [hL, hR]
  · refine ⟨0, 0, Nat.le_refl 0, Nat.zero_le n, fun i _ => ?_⟩
    have hL : ¬(lo ≤ f i ∧ f i ≤ hi) := by omega
    simp [hL]

private theorem applyDeltasU64_foldl_acc (deltas : List (BitVec 64))
    (xs : List (BitVec 64)) (cur : BitVec 64) :
    (deltas.foldl (fun (st : List (BitVec 64) × BitVec 64) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) (xs, cur)).1 =
    xs ++ (deltas.foldl (fun (st : List (BitVec 64) × BitVec 64) d =>
      let nxt := st.2 + d
      (st.1 ++ [nxt], nxt)) ([], cur)).1 := by
  induction deltas generalizing xs cur with
  | nil => simp
  | cons d ds ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [ih (xs ++ [cur + d]) (cur + d), ih [cur + d] (cur + d), List.append_assoc]

private theorem bv64_foldl_add_init (ds : List (BitVec 64)) (init : BitVec 64) :
    ds.foldl (fun acc d => acc + d) init = init + ds.foldl (fun acc d => acc + d) 0#64 := by
  induction ds generalizing init with
  | nil => simp
  | cons d ds ih =>
    simp only [List.foldl_cons]
    rw [ih (init + d), ih (0#64 + d)]
    bv_decide

private theorem d2_foldl_acc (d2s : List Int) (xs : List Int) (v d : Int) :
    (d2s.foldl (fun (st : List Int × Int × Int) d2 =>
      let d1 := st.2.2 + d2
      let v1 := st.2.1 + d1
      (st.1 ++ [v1], v1, d1)) (xs, v, d)).1 =
    xs ++ (d2s.foldl (fun (st : List Int × Int × Int) d2 =>
      let d1 := st.2.2 + d2
      let v1 := st.2.1 + d1
      (st.1 ++ [v1], v1, d1)) ([], v, d)).1 := by
  induction d2s generalizing xs v d with
  | nil => simp
  | cons d2 ds ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [ih (xs ++ [v + (d + d2)]) (v + (d + d2)) (d + d2),
        ih [v + (d + d2)] (v + (d + d2)) (d + d2), List.append_assoc]

private theorem list_take_add {α : Type} (xs : List α) (a b : Nat) :
    xs.take (a + b) = xs.take a ++ (xs.drop a).take b := by
  induction a generalizing xs with
  | zero => simp
  | succ k ih =>
    cases xs with
    | nil => simp
    | cons x xs =>
      simp only [Nat.succ_add, List.take_succ_cons, List.drop_succ_cons, List.cons_append]
      rw [ih xs]

/-! ## Proofs of the 19 Tier-3 Goals -/

/-- Proof of `T3_DeltaLaneLocalPredicateImpossible.Goal` (Foundational Barrier). -/
theorem t3_delta_lane_local_predicate_impossible : T3_DeltaLaneLocalPredicateImpossible.Goal :=
  ⟨1, -1, 0, rfl, by decide⟩

/-- Proof of `T3_DeltaFp_CheckpointPruneThenPipelinedSumJit.Goal` (Scheme 5: `kDeltaFp`). -/
theorem t3_deltafp_checkpoint_prune_then_pipelined_sum_jit :
    T3_DeltaFp_CheckpointPruneThenPipelinedSumJit.Goal := by
  intro ck deltas pred
  dsimp only [applyDeltas]
  rw [applyDeltas_foldl_acc deltas [ck] ck, List.filter_append, List.foldl_append]
  rw [applyDeltas_fused_sum deltas pred ck]
  simp only [List.filter_cons, List.filter_nil]
  cases hp : pred ck <;> simp

/-- Proof of `T3_XorFor_PipelinedXorChainEvalJit.Goal` (Scheme 7: `kXorFor`). -/
theorem t3_xorfor_pipelined_xor_chain_eval_jit : T3_XorFor_PipelinedXorChainEvalJit.Goal := by
  intro first xors pred
  dsimp only
  have haux : ∀ (xs : List (BitVec 64)) (cur : BitVec 64) (acc : Nat),
      (xs.foldl (fun (st : BitVec 64 × Nat) x =>
        let nxt := st.1 ^^^ x
        (nxt, if pred nxt then st.2 + 1 else st.2)) (cur, acc)).2 =
      acc + ((xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
        let nxt := st.2 ^^^ x
        (st.1 ++ [nxt], nxt)) ([], cur)).1.filter pred).length := by
    intro xs
    induction xs with
    | nil => intro cur acc; simp
    | cons x xs ih =>
      intro cur acc
      simp only [List.foldl_cons, List.nil_append]
      rw [xorChain_foldl_acc xs [cur ^^^ x] (cur ^^^ x), List.filter_append, List.length_append]
      simp only [List.filter_cons, List.filter_nil]
      cases hp : pred (cur ^^^ x)
      · simp only [Bool.false_eq_true, ↓reduceIte, List.length_nil, Nat.zero_add]
        exact ih (cur ^^^ x) acc
      · simp only [↓reduceIte, List.length_singleton]
        rw [ih (cur ^^^ x) (acc + 1), Nat.add_assoc, Nat.add_comm 1]
  rw [xorChain_foldl_acc xors [first] first, List.filter_append, List.length_append, haux]
  simp only [List.filter_cons, List.filter_nil]
  cases pred first <;> simp

/-- Proof of `T3_EliasFano_MonotoneWindowThenPipelinedScanJit.Goal` (Scheme 9: `kEliasFano`). -/
theorem t3_eliasfano_monotone_window_then_pipelined_scan_jit :
    T3_EliasFano_MonotoneWindowThenPipelinedScanJit.Goal := by
  intro vals lo hi hmono
  rcases monotone_window (fun i => vals[i]?.getD 0) vals.length lo hi hmono with
    ⟨iLo, iHi, hle, hhi, hwin⟩
  refine ⟨iLo, iHi, hle, hhi, ?_⟩
  dsimp only
  have hsplit : vals = vals.take iLo ++ ((vals.drop iLo).take (iHi - iLo) ++ vals.drop iHi) := by
    have h1 : vals = vals.take iLo ++ vals.drop iLo := (List.take_append_drop iLo vals).symm
    have h2 : vals.drop iLo = (vals.drop iLo).take (iHi - iLo) ++ (vals.drop iLo).drop (iHi - iLo) :=
      (List.take_append_drop (iHi - iLo) (vals.drop iLo)).symm
    have h3 : (vals.drop iLo).drop (iHi - iLo) = vals.drop iHi := by
      rw [List.drop_drop]; congr 1; omega
    rw [h3] at h2
    exact h1.trans (congrArg (vals.take iLo ++ ·) h2)
  have hf_before : (vals.take iLo).filter (fun v => decide (lo ≤ v ∧ v ≤ hi)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro v hv
    rcases List.getElem_of_mem hv with ⟨i, hi', rfl⟩
    have hiLo : i < iLo := by
      have : (vals.take iLo).length = min iLo vals.length := List.length_take
      omega
    have hget : (vals.take iLo)[i] = vals[i]'(by omega) := List.getElem_take
    rw [hget]
    have hw := hwin i (by omega)
    simp only [show i < vals.length by omega, List.getElem?_eq_getElem, Option.getD_some] at hw
    rw [hw]
    simp [show ¬(iLo ≤ i ∧ i < iHi) by omega]
  have hf_mid : ((vals.drop iLo).take (iHi - iLo)).filter (fun v => decide (lo ≤ v ∧ v ≤ hi)) =
      (vals.drop iLo).take (iHi - iLo) := by
    rw [List.filter_eq_self]
    intro v hv
    rcases List.getElem_of_mem hv with ⟨i, hi', rfl⟩
    have hlen : ((vals.drop iLo).take (iHi - iLo)).length = iHi - iLo := by
      rw [List.length_take, List.length_drop]; omega
    have hget : ((vals.drop iLo).take (iHi - iLo))[i] = vals[iLo + i]'(by omega) := by
      rw [List.getElem_take, List.getElem_drop]
    rw [hget]
    have hw := hwin (iLo + i) (by omega)
    simp only [show iLo + i < vals.length by omega, List.getElem?_eq_getElem, Option.getD_some] at hw
    rw [hw]
    exact decide_eq_true (by omega)
  have hf_after : (vals.drop iHi).filter (fun v => decide (lo ≤ v ∧ v ≤ hi)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro v hv
    rcases List.getElem_of_mem hv with ⟨i, hi', rfl⟩
    have hlen : (vals.drop iHi).length = vals.length - iHi := List.length_drop
    have hget : (vals.drop iHi)[i] = vals[iHi + i]'(by omega) := List.getElem_drop
    rw [hget]
    have hw := hwin (iHi + i) (by omega)
    simp only [show iHi + i < vals.length by omega, List.getElem?_eq_getElem, Option.getD_some] at hw
    rw [hw]
    simp [show ¬(iLo ≤ iHi + i ∧ iHi + i < iHi) by omega]
  rw [show vals.filter (fun v => decide (lo ≤ v ∧ v ≤ hi)) =
        (vals.take iLo ++ ((vals.drop iLo).take (iHi - iLo) ++ vals.drop iHi)).filter
          (fun v => decide (lo ≤ v ∧ v ≤ hi)) from by rw [← hsplit]]
  rw [List.filter_append, List.filter_append, hf_before, hf_mid, hf_after,
      List.nil_append, List.append_nil]

/-- Proof of `T3_Wavelet_RangeCountWithoutRowMaterialization.Goal` (Scheme 10: `kWavelet`). -/
theorem t3_wavelet_range_count_without_row_materialization :
    T3_Wavelet_RangeCountWithoutRowMaterialization.Goal := by
  intro vals lo hi hle
  induction vals with
  | nil => simp
  | cons v vs ih =>
    simp only [List.filter_cons]
    by_cases h1 : v < lo
    · have h1' : decide (v < lo) = true := decide_eq_true h1
      have h2' : decide (lo ≤ v ∧ v ≤ hi) = false := decide_eq_false (by omega)
      have h3' : decide (v ≤ hi) = true := decide_eq_true (by omega)
      simp only [h1', h2', h3', Bool.false_eq_true, ↓reduceIte, List.length_cons]
      omega
    · by_cases h3 : v ≤ hi
      · have h1' : decide (v < lo) = false := decide_eq_false h1
        have h2' : decide (lo ≤ v ∧ v ≤ hi) = true := decide_eq_true (by omega)
        have h3' : decide (v ≤ hi) = true := decide_eq_true h3
        simp only [h1', h2', h3', Bool.false_eq_true, ↓reduceIte, List.length_cons]
        omega
      · have h1' : decide (v < lo) = false := decide_eq_false h1
        have h2' : decide (lo ≤ v ∧ v ≤ hi) = false := decide_eq_false (by omega)
        have h3' : decide (v ≤ hi) = false := decide_eq_false h3
        simp only [h1', h2', h3', Bool.false_eq_true, ↓reduceIte]
        exact ih

/-- Proof of `T3_DeltaFor_Block128PipelinedSimdPrefixJit.Goal` (Scheme 11: `kDeltaFor`). -/
theorem t3_deltafor_block128_pipelined_simd_prefix_jit :
    T3_DeltaFor_Block128PipelinedSimdPrefixJit.Goal := by
  intro ck deltas pred
  dsimp only [applyDeltas]
  rw [applyDeltas_foldl_acc deltas [ck] ck, List.filter_append, List.length_append,
      applyDeltas_fused_cnt]
  simp only [List.filter_cons, List.filter_nil]
  cases pred ck <;> simp

/-- Proof of `T3_DeltaBitweave_ConstWidthPipelinedPrefixJit.Goal` (Scheme 12: `kDeltaBitweave`). -/
theorem t3_deltabitweave_const_width_pipelined_prefix_jit :
    T3_DeltaBitweave_ConstWidthPipelinedPrefixJit.Goal := by
  intro ck deltas k hk
  induction deltas generalizing ck k with
  | nil =>
    have hk0 : k = 0 := by simp at hk; omega
    subst hk0
    simp [applyDeltasU64]
  | cons d ds ih =>
    cases k with
    | zero =>
      unfold applyDeltasU64
      simp only [List.foldl_cons, List.take_zero, List.foldl_nil, List.singleton_append]
      rw [applyDeltasU64_foldl_acc ds [ck, ck + d] (ck + d)]
      simp
    | succ m =>
      have hm : m ≤ ds.length := by simp at hk; omega
      unfold applyDeltasU64
      simp only [List.foldl_cons, List.take_succ_cons, List.singleton_append]
      rw [applyDeltasU64_foldl_acc ds [ck, ck + d] (ck + d)]
      have hidx : ([ck, ck + d] ++ (ds.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
            let nxt := st.2 + x
            (st.1 ++ [nxt], nxt)) ([], ck + d)).1)[m + 1]?.getD 0#64 =
          ([ck + d] ++ (ds.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
            let nxt := st.2 + x
            (st.1 ++ [nxt], nxt)) ([], ck + d)).1)[m]?.getD 0#64 := rfl
      rw [hidx, ← applyDeltasU64_foldl_acc ds [ck + d] (ck + d)]
      change (applyDeltasU64 (ck + d) ds)[m]?.getD 0#64 = _
      rw [ih (ck + d) m hm, bv64_foldl_add_init (ds.take m) (0#64 + d)]
      bv_decide

/-- Proof of `T3_DeltaVarint_CheckpointPipelinedEvalJit.Goal` (Scheme 19: `kDeltaVarint`). -/
theorem t3_deltavarint_checkpoint_pipelined_eval_jit :
    T3_DeltaVarint_CheckpointPipelinedEvalJit.Goal := by
  intro ck rawU pred
  dsimp only
  have hmap :
      (rawU.foldl (fun (st : Int × Int) u =>
        let nxt := st.1 + zzDec u
        (nxt, if pred nxt then st.2 + nxt else st.2)) (ck, if pred ck then ck else 0)) =
      ((rawU.map zzDec).foldl (fun (st : Int × Int) d =>
        let nxt := st.1 + d
        (nxt, if pred nxt then st.2 + nxt else st.2)) (ck, if pred ck then ck else 0)) := by
    rw [List.foldl_map]
  rw [hmap]
  exact t3_deltafp_checkpoint_prune_then_pipelined_sum_jit ck (rawU.map zzDec) pred

/-- Proof of `T3_XorForC_CheckpointIndependentPipelinedJit.Goal` (Scheme 31: `kXorForC`). -/
theorem t3_xorforc_checkpoint_independent_pipelined_jit :
    T3_XorForC_CheckpointIndependentPipelinedJit.Goal := by
  intro first x0 x1
  dsimp only
  rw [List.foldl_append]
  let st0 := x0.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
    let nxt := st.2 ^^^ x
    (st.1 ++ [nxt], nxt)) ([first], first)
  have hsnd : st0.2 = x0.foldl (fun acc x => acc ^^^ x) first := xorChain_foldl_snd x0 [first] first
  have hlen : st0.1.length = x0.length + 1 := by
    dsimp only [st0]
    rw [xorChain_len]
    simp only [List.length_singleton]
    omega
  have hlast : st0.1.drop x0.length = [st0.2] := by
    clear hlen hsnd
    suffices ∀ (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64),
        (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
          let nxt := st.2 ^^^ x
          (st.1 ++ [nxt], nxt)) (acc ++ [cur], cur)).1.drop (acc.length + xs.length) =
        [(xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
          let nxt := st.2 ^^^ x
          (st.1 ++ [nxt], nxt)) (acc ++ [cur], cur)).2] by
      simpa [st0] using this x0 [] first
    intro xs
    induction xs with
    | nil => intro acc cur; simp
    | cons x xs ih =>
      intro acc cur
      simp only [List.foldl_cons, List.length_cons]
      have h := ih (acc ++ [cur]) (cur ^^^ x)
      simp only [List.length_append, List.length_singleton] at h
      have hidx : acc.length + (xs.length + 1) = acc.length + 1 + xs.length := by omega
      rw [hidx]
      exact h
  change (x1.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
    let nxt := st.2 ^^^ x
    (st.1 ++ [nxt], nxt)) st0).1.drop x0.length = _
  rw [xorChain_foldl_acc x1 st0.1 st0.2, xorChain_foldl_acc x1 [x0.foldl (fun acc x => acc ^^^ x) first] (x0.foldl (fun acc x => acc ^^^ x) first),
      List.drop_append_of_le_length (by omega), hlast, hsnd]

/-- Proof of `T3_Interp_BlockBracketPruneThenPipelinedJit.Goal` (Scheme 35: `kInterp`). -/
theorem t3_interp_block_bracket_prune_then_pipelined_jit :
    T3_Interp_BlockBracketPruneThenPipelinedJit.Goal := by
  intro first last lo hi vals rc _ hdisj hbnd
  have hempty : (List.range rc).filter (fun i => decide (lo ≤ vals i ∧ vals i ≤ hi)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro i hi'
    have ⟨h1, h2⟩ := hbnd i (List.mem_range.mp hi')
    have hnot : ¬(lo ≤ vals i ∧ vals i ≤ hi) := by omega
    simp [hnot]
  rw [hempty]; rfl

/-- Proof of `T3_DeltaPfor_PatchInBlockThenPipelinedPrefixJit.Goal` (Scheme 37: `kDeltaPfor`). -/
theorem t3_deltapfor_patch_in_block_then_pipelined_prefix_jit :
    T3_DeltaPfor_PatchInBlockThenPipelinedPrefixJit.Goal :=
  t3_deltafp_checkpoint_prune_then_pipelined_sum_jit

/-- Proof of `T3_WaveletR_RankDirRangeCountJit.Goal` (Scheme 38: `kWaveletR`). -/
theorem t3_waveletr_rank_dir_range_count_jit : T3_WaveletR_RankDirRangeCountJit.Goal := by
  intro bits B pos _ _
  have hdiv : (pos / B) * B + pos % B = pos := by
    have h1 := Nat.div_add_mod pos B
    have h2 := Nat.mul_comm B (pos / B)
    omega
  have hsplit : bits.take pos = bits.take ((pos / B) * B) ++ (bits.drop ((pos / B) * B)).take (pos % B) := by
    rw [← list_take_add, hdiv]
  rw [hsplit, List.filter_append, List.length_append]

/-- Proof of `T3_Qpp_PolynomialPlusResidualFusedEvalJit.Goal` (Scheme 39: `kQpp`). -/
theorem t3_qpp_polynomial_plus_residual_fused_eval_jit :
    T3_Qpp_PolynomialPlusResidualFusedEvalJit.Goal := by
  intro a b c i
  dsimp only
  have hsq : ((i + 1) * (i + 1) : Nat) = i * i + (2 * i + 1) := by
    rw [Nat.add_mul, Nat.mul_add]; omega
  rw [hsq]
  have h1 : b * ((i + 1 : Nat) : Int) = b * (i : Int) + b := by
    rw [Int.natCast_add, Int.natCast_one, Int.mul_add, Int.mul_one]
  have h2 : c * ((i * i + (2 * i + 1) : Nat) : Int) =
      c * ((i * i : Nat) : Int) + c * ((2 * i + 1 : Nat) : Int) := by
    rw [Int.natCast_add, Int.mul_add]
  rw [h1, h2]
  omega

/-- Proof of `T3_Simple8b_SelectorSwitchUnrolledPipelinedJit.Goal` (Scheme 48: `kSimple8b`). -/
theorem t3_simple8b_selector_switch_unrolled_pipelined_jit :
    T3_Simple8b_SelectorSwitchUnrolledPipelinedJit.Goal := by
  intro base offs pred
  suffices ∀ (xs : List Int) (init : Int),
      xs.foldl (fun acc off => if pred (base + off) then acc + (base + off) else acc) init =
      ((xs.map (fun off => base + off)).filter pred).foldl (fun acc v => acc + v) init from
    this offs 0
  intro xs
  induction xs with
  | nil => intro init; simp
  | cons x xs ih =>
    intro init
    simp only [List.foldl_cons, List.map_cons, List.filter_cons]
    cases pred (base + x) <;> simp [ih]

/-- Proof of `T3_StreamVByte_4LaneShufflePipelinedJit.Goal` (Scheme 50: `kStreamVByte`). -/
theorem t3_streamvbyte_4lane_shuffle_pipelined_jit :
    T3_StreamVByte_4LaneShufflePipelinedJit.Goal := by
  intro rawU pred
  suffices ∀ (xs : List Nat) (init : Int),
      xs.foldl (fun acc u => let v := zzDec u; if pred v then acc + v else acc) init =
      ((xs.map zzDec).filter pred).foldl (fun acc v => acc + v) init from
    this rawU 0
  intro xs
  induction xs with
  | nil => intro init; simp
  | cons u us ih =>
    intro init
    simp only [List.foldl_cons, List.map_cons, List.filter_cons]
    cases pred (zzDec u) <;> simp [ih]

/-- Proof of `T3_D2Pfor_Checkpoint256PipelinedSecondOrderJit.Goal` (Scheme 52: `kD2Pfor`). -/
theorem t3_d2pfor_checkpoint256_pipelined_second_order_jit :
    T3_D2Pfor_Checkpoint256PipelinedSecondOrderJit.Goal := by
  intro v0 d0 d2s pred
  dsimp only
  have haux : ∀ (xs : List Int) (v d acc : Int),
      (xs.foldl (fun (st : Int × Int × Int) d2 =>
        let d1 := st.2.1 + d2
        let v1 := st.1 + d1
        (v1, d1, if pred v1 then st.2.2 + v1 else st.2.2)) (v, d, acc)).2.2 =
      ((xs.foldl (fun (st : List Int × Int × Int) d2 =>
        let d1 := st.2.2 + d2
        let v1 := st.2.1 + d1
        (st.1 ++ [v1], v1, d1)) ([], v, d)).1.filter pred).foldl (fun a x => a + x) acc := by
    intro xs
    induction xs with
    | nil => intro v d acc; simp
    | cons d2 ds ih =>
      intro v d acc
      simp only [List.foldl_cons, List.nil_append]
      rw [d2_foldl_acc ds [v + (d + d2)] (v + (d + d2)) (d + d2),
          List.filter_append, List.foldl_append]
      simp only [List.filter_cons, List.filter_nil]
      cases hp : pred (v + (d + d2))
      · simp only [Bool.false_eq_true, ↓reduceIte, List.foldl_nil]
        exact ih (v + (d + d2)) (d + d2) acc
      · simp only [↓reduceIte, List.foldl_cons, List.foldl_nil]
        exact ih (v + (d + d2)) (d + d2) (acc + (v + (d + d2)))
  rw [d2_foldl_acc d2s [v0] v0 d0, List.filter_append, List.foldl_append, haux]
  simp only [List.filter_cons, List.filter_nil]
  cases pred v0 <;> simp

/-- Proof of `T3_DeltaSimd_4LaneUnpackPlusPrefixFusionJit.Goal` (Scheme 54: `kDeltaSimd`). -/
theorem t3_deltasimd_4lane_unpack_plus_prefix_fusion_jit :
    T3_DeltaSimd_4LaneUnpackPlusPrefixFusionJit.Goal := by
  intro ck d0 d1 d2 d3
  rfl

/-- Proof of `T3_S4_64RowWrappingDeltaPipelinedJit.Goal` (Scheme 55: `kS4`). -/
theorem t3_s4_64row_wrapping_delta_pipelined_jit : T3_S4_64RowWrappingDeltaPipelinedJit.Goal := by
  intro w prev v lo _ hlt
  rw [Nat.mod_eq_of_lt hlt, BitVec.ofNat_toNat]
  bv_decide

/-- Proof of `T3_DeltaFastPfor_BlockMetaPrunePlusPipelinedPatchJit.Goal` (Scheme 67: `kDeltaFastPfor`). -/
theorem t3_deltafastpfor_block_meta_prune_plus_pipelined_patch_jit :
    T3_DeltaFastPfor_BlockMetaPrunePlusPipelinedPatchJit.Goal := by
  intro bMin bMax pred vals rc _ hbnd
  constructor
  · intro hallF
    have hempty : (List.range rc).filter (fun i => pred (vals i)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro i hi
      rw [hallF (vals i) (hbnd i (List.mem_range.mp hi))]
      decide
    rw [hempty]; rfl
  · intro hallT
    have hself : (List.range rc).filter (fun i => pred (vals i)) = List.range rc := by
      rw [List.filter_eq_self]
      intro i hi
      exact hallT (vals i) (hbnd i (List.mem_range.mp hi))
    rw [hself]

end TinylambOpt.Storage.PaxChunk.CompressedJit.Tier3PipelinedDecode

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
