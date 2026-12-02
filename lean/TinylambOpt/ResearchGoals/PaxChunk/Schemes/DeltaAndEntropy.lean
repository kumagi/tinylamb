import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-!
# PaxChunk Schemes — Family D: Delta, Monotone, Wavelet & Entropy Codecs (13 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 13 delta,
monotone, wavelet, polynomial-predictor, and entropy integer codecs in `PaxChunk::Scheme`:
- `5: kDeltaFp`
- `9: kEliasFano`
- `10: kWavelet`
- `11: kDeltaFor`
- `12: kDeltaBitweave`
- `17: kDdRice`
- `19: kDeltaVarint`
- `29: kAnsFor`
- `35: kInterp`
- `38: kWaveletR`
- `39: kQpp`
- `54: kDeltaSimd`
- `55: kS4`
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.Schemes.DeltaAndEntropy

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-- Helper: reconstruct values from a checkpoint `ck` and a list of deltas. -/
def applyDeltas (ck : Int) (deltas : List Int) : List Int :=
  (deltas.foldl (fun (st : List Int × Int) d =>
    let nxt := st.2 + d
    (st.1 ++ [nxt], nxt)) ([ck], ck)).1

/-- Helper: unsigned wrapping prefix sum over `BitVec 64`. -/
def applyDeltasU64 (ck : BitVec 64) (deltas : List (BitVec 64)) : List (BitVec 64) :=
  (deltas.foldl (fun (st : List (BitVec 64) × BitVec 64) d =>
    let nxt := st.2 + d
    (st.1 ++ [nxt], nxt)) ([ck], ck)).1

/-- Helper: zigzag encode/decode for signed deltas (`kDdRice`, `kDeltaVarint`). -/
def zzEnc (x : Int) : Nat :=
  if x ≥ 0 then 2 * x.toNat else 2 * (-x - 1).toNat + 1

def zzDec (u : Nat) : Int :=
  if u % 2 == 0 then (u / 2 : Int) else -((u / 2 : Int) + 1)

/-- Helper: Rice encode/decode with parameter `k` (`u = q * 2^k + r`, `r < 2^k`). -/
def riceDecode (k q r : Nat) : Nat := q * (2 ^ k) + r

/-- Helper: build a 64-bit mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

-- ============================================================================
-- Scheme 5: kDeltaFp (Sorted Non-Negative Deltas with Checkpoints)
-- ============================================================================

/-- **Goal (`DeltaFp_MonotoneReconstruction`)**:
    When all deltas are non-negative (`d ≥ 0`), `applyDeltas ck deltas` is
    non-decreasing across the entire checkpoint block. -/
def DeltaFp_MonotoneReconstruction.Goal : Prop :=
  ∀ (ck : Int) (deltas : List Int),
    (∀ d : Int, d ∈ deltas → 0 ≤ d) →
    let vals := applyDeltas ck deltas
    ∀ i j : Nat, i ≤ j → j < vals.length → vals[i]?.getD 0 ≤ vals[j]?.getD 0

/-- **Goal (`DeltaFp_CheckpointBracketPrune`)**:
    If a checkpoint block has endpoints `[ck_b, ck_{b+1}]` and `pred` is false on
    every integer in `[ck_b, ck_{b+1}]`, then no non-NULL row in the block matches. -/
def DeltaFp_CheckpointBracketPrune.Goal : Prop :=
  ∀ (ckLo ckHi : Int) (pred : Int → Bool) (vals : Nat → Int) (isNull : Nat → Bool) (rc : Nat),
    (∀ v : Int, ckLo ≤ v ∧ v ≤ ckHi → pred v = false) →
    (∀ i : Nat, i < rc → ckLo ≤ vals i ∧ vals i ≤ ckHi) →
    ∀ i : Nat, i < rc →
      (evalPred3vl pred (if isNull i then none else some (vals i))).inWhere = false

/-- **Goal (`DeltaFp_NullAwareCountSum`)**:
    Masking decoded `kDeltaFp` values with `~~~nullMask &&& tailValidMask rc` matches
    prefix-bounded logical `COUNT` and `SUM`. -/
def DeltaFp_NullAwareCountSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 9: kEliasFano (Monotonic Ints: High Unary Bitmap + Low l Bits)
-- ============================================================================

/-- **Goal (`EliasFano_SplitRecombineExact`)**:
    Splitting an offset `off = v - base` into `high = off / 2^l` and `low = off % 2^l`
    recovers `base + (high * 2^l + low) = v` for any `l ≤ 64`. -/
def EliasFano_SplitRecombineExact.Goal : Prop :=
  ∀ (l : Nat) (base : Int) (off : Nat),
    base + (((off / 2 ^ l) * 2 ^ l + (off % 2 ^ l) : Nat) : Int) = base + (off : Int)

/-- **Goal (`EliasFano_UnarySelectPositionFormula`)**:
    In the high unary bitmap where the `i`-th 1-bit sits at position `p_i = high_i + i`,
    `p_i - i = high_i` and `p_0 < p_1 < ... < p_{n-1}` whenever `high` is non-decreasing. -/
def EliasFano_UnarySelectPositionFormula.Goal : Prop :=
  ∀ (highs : List Nat) (i j : Nat),
    (∀ a b : Nat, a ≤ b → b < highs.length → highs[a]?.getD 0 ≤ highs[b]?.getD 0) →
    i < j → j < highs.length →
    (highs[i]?.getD 0 + i) < (highs[j]?.getD 0 + j) ∧
    (highs[i]?.getD 0 + i) - i = highs[i]?.getD 0

/-- **Goal (`EliasFano_NullAwareRangeCount`)**:
    Because `kEliasFano` values are non-decreasing, range lookup `[lo, hi]` locates
    index window `[iLo, iHi)` and subtracting NULLs in `[iLo, iHi)` yields exact 3VL
    `COUNT`. -/
def EliasFano_NullAwareRangeCount.Goal : Prop :=
  ∀ (vals : Nat → Int) (lo hi : Int) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
    let rawMask := mkMask64 (fun i => pred (vals i))
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (rawMask &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 10: kWavelet (Wavelet Tree over val - min, W Levels of Bitmaps)
-- ============================================================================

/-- **Goal (`Wavelet_BitPartitionPreservesCount`)**:
    At each wavelet tree level, partitioning indices by bit `b` preserves total count:
    `rank0(n) + rank1(n) = n`. -/
def Wavelet_BitPartitionPreservesCount.Goal : Prop :=
  ∀ (bits : List Bool),
    (bits.filter (fun b => !b)).length + (bits.filter id).length = bits.length

/-- **Goal (`Wavelet_BitReconstructionExact`)**:
    Descending `W` wavelet levels from MSB `W - 1` down to `0` recovers the exact
    `W`-bit offset `v - minVal` whenever `v - minVal < 2^W`. -/
def Wavelet_BitReconstructionExact.Goal : Prop :=
  ∀ (W : Nat) (off : BitVec 64),
    W ≤ 64 →
    off.toNat < 2 ^ W →
    (List.range W).foldl
      (fun acc b => if off.getLsbD b then acc + 2 ^ b else acc) 0 = off.toNat

/-- **Goal (`Wavelet_NullAwareRangeCount`)**:
    Evaluating a range query over `kWavelet` and intersecting the resulting row mask
    with `~~~nullMask &&& tailValidMask rc` matches 3VL `COUNT`. -/
def Wavelet_NullAwareRangeCount.Goal : Prop :=
  ∀ (rawMask nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    maskPopcount (rawMask &&& ~~~nullMask &&& tailValidMask rc) =
      prefixPopcount (rawMask &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 11: kDeltaFor (C=128 Checkpoints + FOR-BA(deltas))
-- ============================================================================

/-- **Goal (`DeltaFor_CheckpointRandomAccess`)**:
    With `C = 128` checkpoints `ck[b] = v[128*b]`, decoding row `i` requires summing
    at most `127` `FOR-BA` deltas from `ck[i / 128]` and recovers `v[i]` exactly. -/
def DeltaFor_CheckpointRandomAccess.Goal : Prop :=
  ∀ (ck : Int) (deltas : List Int) (k : Nat),
    k ≤ deltas.length →
    (applyDeltas ck deltas)[k]?.getD 0 =
      ck + (deltas.take k).foldl (fun acc d => acc + d) 0

/-- **Goal (`DeltaFor_ForBaDeltaRoundTrip`)**:
    Each delta stored in the inner `kForBp` (`bpv ∈ 1..8`) region with delta base
    `dBase` reconstructs `d = dBase + off` without loss when `(d - dBase).toNat < 2^(8*bpv)`. -/
def DeltaFor_ForBaDeltaRoundTrip.Goal : Prop :=
  ∀ (bpv : Nat) (dBase d : BitVec 64),
    1 ≤ bpv → bpv ≤ 8 →
    (d - dBase).toNat < 2 ^ (8 * bpv) →
    dBase + BitVec.ofNat 64 ((d - dBase).toNat % (2 ^ (8 * bpv))) = d

/-- **Goal (`DeltaFor_NullAwareFilteredSum`)**:
    Applying `AndNotColumnNulls` to reconstructed `kDeltaFor` values guarantees NULL
    slots contribute `0` to `COUNT` and `SUM` without disturbing subsequent deltas. -/
def DeltaFor_NullAwareFilteredSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 12: kDeltaBitweave (C=128 Checkpoints + BitWeave(deltas))
-- ============================================================================

/-- **Goal (`DeltaBitweave_RoundTrip`)**:
    Unpacking `w`-bit deltas from `kBitWeave` above `dBase` and prefix-summing from
    checkpoint `ck` recovers every row `k ≤ deltas.length`. -/
def DeltaBitweave_RoundTrip.Goal : Prop :=
  ∀ (w : Nat) (dBase d : BitVec 64),
    w ≤ 64 →
    (d - dBase).toNat < 2 ^ w →
    dBase + BitVec.ofNat 64 ((d - dBase).toNat % (2 ^ w)) = d

/-- **Goal (`DeltaBitweave_CheckpointIndependence`)**:
    Two `C = 128` checkpoint blocks decode independently from their own `ck[b]`,
    enabling parallel block scans and O(1) seek to block `row / 128`. -/
def DeltaBitweave_CheckpointIndependence.Goal : Prop :=
  ∀ (ck0 : Int) (d0 d1 : List Int),
    let ck1 := ck0 + d0.foldl (fun acc d => acc + d) 0
    (applyDeltas ck0 (d0 ++ d1)).drop d0.length = applyDeltas ck1 d1

/-- **Goal (`DeltaBitweave_NullAwareMaskSound`)**:
    Evaluating predicates on decoded `kDeltaBitweave` lanes and clearing `nullMask`
    matches 3VL `WHERE` semantics at every lane `i < 64`. -/
def DeltaBitweave_NullAwareMaskSound.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (vals j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere

-- ============================================================================
-- Scheme 17: kDdRice (Delta-of-Delta + Rice Zigzag + Unary Quotient Cap 65535)
-- ============================================================================

/-- **Goal (`DdRice_ZigzagRiceRoundTrip`)**:
    For any Rice parameter `k ≤ 63` and signed delta-of-delta `dd` whose zigzag code
    `u = zzEnc dd` satisfies `u / 2^k ≤ 65535`, decoding `(q = u / 2^k, r = u % 2^k)`
    recovers `dd` exactly. -/
def DdRice_ZigzagRiceRoundTrip.Goal : Prop :=
  ∀ (k : Nat) (dd : Int),
    k ≤ 63 →
    let u := zzEnc dd
    u / 2 ^ k ≤ 65535 →
    zzDec (riceDecode k (u / 2 ^ k) (u % 2 ^ k)) = dd

/-- **Goal (`DdRice_SecondOrderPrefixExact`)**:
    Given `(v0, d0)` and delta-of-delta `dd`, the recurrence `d1 = d0 + dd`,
    `v1 = v0 + d1` recovers `v1` when `dd = (v1 - v0) - d0`. -/
def DdRice_SecondOrderPrefixExact.Goal : Prop :=
  ∀ (v0 v1 d0 : Int),
    let dd := (v1 - v0) - d0
    v0 + (d0 + dd) = v1

/-- **Goal (`DdRice_NullAwareMaskSound`)**:
    Applying `AndNotColumnNulls` after second-order `kDdRice` reconstruction preserves
    exact 3VL `WHERE` semantics on nullable columns. -/
def DdRice_NullAwareMaskSound.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (vals j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere

-- ============================================================================
-- Scheme 19: kDeltaVarint (Checkpointed LEB128 Zigzag Deltas, ≤ 10 Bytes)
-- ============================================================================

/-- **Goal (`DeltaVarint_ZigzagRoundTrip`)**:
    Zigzag encoding of signed 64-bit deltas in `kDeltaVarint` is lossless:
    `zzDec (zzEnc d) = d`. -/
def DeltaVarint_ZigzagRoundTrip.Goal : Prop :=
  ∀ (d : Int), zzDec (zzEnc d) = d

/-- **Goal (`DeltaVarint_TenByteCapCoversU64`)**:
    10 LEB128 7-bit continuation bytes encode up to `70 ≥ 64` payload bits, so every
    64-bit unsigned zigzag delta fits in at most 10 bytes (`ValidateWalk` bound). -/
def DeltaVarint_TenByteCapCoversU64.Goal : Prop :=
  ∀ (u : BitVec 64), u.toNat < 2 ^ (10 * 7)

/-- **Goal (`DeltaVarint_NullAwareFilteredSum`)**:
    Masking reconstructed `kDeltaVarint` rows by `~~~nullMask &&& tailValidMask rc`
    matches prefix-bounded logical `COUNT` and `SUM`. -/
def DeltaVarint_NullAwareFilteredSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 29: kAnsFor (Byte-Oriented rANS over LE FOR-BA Offset Bytes)
-- ============================================================================

/-- **Goal (`AnsFor_StepRoundTrip`)**:
    For a normalized rANS table with `M = 2^prec`, symbol frequency `f > 0`, and
    cumulative frequency `cdf` (`cdf + f ≤ M`), the rANS encode/decode step
    `x' = (x / f) * M + cdf + (x % f)` satisfies `cdf ≤ x' % M < cdf + f` and
    `(x' / M) * f + (x' % M - cdf) = x`. -/
def AnsFor_StepRoundTrip.Goal : Prop :=
  ∀ (prec f cdf x : Nat),
    let M := 2 ^ prec
    0 < f → cdf + f ≤ M →
    let x' := (x / f) * M + cdf + (x % f)
    cdf ≤ x' % M ∧ x' % M < cdf + f ∧ (x' / M) * f + (x' % M - cdf) = x

/-- **Goal (`AnsFor_NormalizedFreqSumInvariant`)**:
    `ValidateWalk` enforces `∑ freq[s] = 2^prec` (`freq.length = 256`), ensuring
    every slot `r < 2^prec` maps to a unique byte symbol `s < 256`. -/
def AnsFor_NormalizedFreqSumInvariant.Goal : Prop :=
  ∀ (freqs : List Nat) (prec r : Nat),
    freqs.foldl (fun acc f => acc + f) 0 = 2 ^ prec →
    r < 2 ^ prec →
    ∃ s : Nat, s < freqs.length ∧
      (freqs.take s).foldl (fun acc f => acc + f) 0 ≤ r ∧
      r < (freqs.take (s + 1)).foldl (fun acc f => acc + f) 0

/-- **Goal (`AnsFor_NullAwareCheckpointScan`)**:
    Decoding a 64-row `kAnsFor` checkpoint block and applying `AndNotColumnNulls`
    matches 3VL `WHERE` semantics at every lane `i < 64`. -/
def AnsFor_NullAwareCheckpointScan.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (vals j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere

-- ============================================================================
-- Scheme 35: kInterp (Binary Interpolative Coding, 128-Row Monotone Blocks)
-- ============================================================================

/-- **Goal (`Interp_MidpointRangeBound`)**:
    In a strictly/non-decreasing block `[lo..hi]` of length `m` with midpoint `mid`,
    `vals[mid]` satisfies `lo ≤ vals[mid] ≤ hi`, bounding the truncated binary code
    width to `hi - lo + 1` symbols. -/
def Interp_MidpointRangeBound.Goal : Prop :=
  ∀ (vals : List Int) (mid : Nat),
    0 < vals.length → mid < vals.length →
    (∀ i j : Nat, i ≤ j → j < vals.length → vals[i]?.getD 0 ≤ vals[j]?.getD 0) →
    vals[0]?.getD 0 ≤ vals[mid]?.getD 0 ∧
    vals[mid]?.getD 0 ≤ vals[vals.length - 1]?.getD 0

/-- **Goal (`Interp_BlockBracketPruneSound`)**:
    If a 128-row `kInterp` checkpoint bracket `[first, last]` is disjoint from a
    predicate `pred`, `InterpRegionCountSum` can skip decoding the block with zero
    false negatives. -/
def Interp_BlockBracketPruneSound.Goal : Prop :=
  ∀ (first last : Int) (pred : Int → Bool) (vals : Nat → Int) (isNull : Nat → Bool) (rc : Nat),
    rc ≤ 128 →
    (∀ v : Int, first ≤ v ∧ v ≤ last → pred v = false) →
    (∀ i : Nat, i < rc → first ≤ vals i ∧ vals i ≤ last) →
    ∀ i : Nat, i < rc →
      (evalPred3vl pred (if isNull i then none else some (vals i))).inWhere = false

/-- **Goal (`Interp_NullAwareCountSum`)**:
    Intersecting the decoded `kInterp` predicate mask with `~~~nullMask &&& tailValidMask rc`
    matches logical non-NULL `COUNT` and `SUM`. -/
def Interp_NullAwareCountSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 38: kWaveletR (Rank-Accelerated Wavelet Tree)
-- ============================================================================

/-- **Goal (`WaveletR_RankDirectoryExact`)**:
    Storing cumulative popcounts every `B` bits (`rankDir[q] = popcount(bits[0..q*B))`)
    computes `rank1(pos)` as `rankDir[pos / B] + localPopcount(pos % B)` exactly. -/
def WaveletR_RankDirectoryExact.Goal : Prop :=
  ∀ (bits : List Bool) (B pos : Nat),
    0 < B → pos ≤ bits.length →
    let q := pos / B
    ((bits.take (q * B)).filter id).length +
      (((bits.drop (q * B)).take (pos % B)).filter id).length =
      ((bits.take pos).filter id).length

/-- **Goal (`WaveletR_RangeCountDecomposition`)**:
    `WaveletRRegionCountSum` counting values in `[lo, hi]` equals
    `count(v ≤ hi) - count(v < lo)` over any finite list of integers. -/
def WaveletR_RangeCountDecomposition.Goal : Prop :=
  ∀ (vals : List Int) (lo hi : Int),
    lo ≤ hi →
    (vals.filter (fun v => decide (lo ≤ v ∧ v ≤ hi))).length +
      (vals.filter (fun v => decide (v < lo))).length =
      (vals.filter (fun v => decide (v ≤ hi))).length

/-- **Goal (`WaveletR_NullAwareCountSum`)**:
    Masking `kWaveletR` results by `~~~nullMask &&& tailValidMask rc` excludes NULL
    rows from both `COUNT` and `SUM`. -/
def WaveletR_NullAwareCountSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 39: kQpp (Quadratic / Polynomial Predictor)
-- ============================================================================

/-- **Goal (`Qpp_QuadraticResidualRoundTrip`)**:
    Given quadratic predictor `pred(i) = a + b * i + c * i^2` and stored residual
    `res_i = v_i - pred(i)`, reconstruction `pred(i) + res_i` recovers `v_i` exactly. -/
def Qpp_QuadraticResidualRoundTrip.Goal : Prop :=
  ∀ (a b c v : Int) (i : Nat),
    let predVal := a + b * (i : Int) + c * ((i * i : Nat) : Int)
    let res := v - predVal
    predVal + res = v

/-- **Goal (`Qpp_ZeroResidualClosedFormSum`)**:
    When all residuals in a `kQpp` block are `0`, the block sum equals
    `n * a + b * (n*(n-1)/2) + c * (n*(n-1)*(2n-1)/6)` in O(1). -/
def Qpp_ZeroResidualClosedFormSum.Goal : Prop :=
  ∀ (a b c : Int) (n : Nat),
    (List.range n).foldl
      (fun acc (i : Nat) => acc + (a + b * (i : Int) + c * ((i * i : Nat) : Int))) 0 =
      (n : Int) * a +
      b * ((n * (n - 1) / 2 : Nat) : Int) +
      c * ((n * (n - 1) * (2 * n - 1) / 6 : Nat) : Int)

/-- **Goal (`Qpp_NullAwareRegionCountSum`)**:
    Applying `AndNotColumnNulls` to reconstructed `kQpp` values yields exact 3VL
    `COUNT` and `SUM` on nullable columns. -/
def Qpp_NullAwareRegionCountSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 54: kDeltaSimd (C=128 Checkpoints + kSimdFor(deltas))
-- ============================================================================

/-- **Goal (`DeltaSimd_RoundTrip`)**:
    Unpacking `kSimdFor` interleaved deltas (`w ∈ 1..64`) above `dBase` and
    prefix-summing from checkpoint `ck` recovers every value in the 128-row block. -/
def DeltaSimd_RoundTrip.Goal : Prop :=
  ∀ (w : Nat) (dBase d : BitVec 64),
    1 ≤ w → w ≤ 64 →
    (d - dBase).toNat < 2 ^ w →
    dBase + BitVec.ofNat 64 ((d - dBase).toNat % (2 ^ w)) = d

/-- **Goal (`DeltaSimd_FourLanePrefixEquivalence`)**:
    Decoding 4 interleaved lanes of `kSimdFor` deltas and computing the running prefix
    sum from `ck` produces the exact same sequence as scalar delta decoding. -/
def DeltaSimd_FourLanePrefixEquivalence.Goal : Prop :=
  ∀ (ck : BitVec 64) (deltas : List (BitVec 64)) (k : Nat),
    k ≤ deltas.length →
    (applyDeltasU64 ck deltas)[k]?.getD 0#64 =
      ck + (deltas.take k).foldl (fun acc d => acc + d) 0#64

/-- **Goal (`DeltaSimd_NullAwareMaskSound`)**:
    Masking `kDeltaSimd` predicate evaluation by `~~~nullMask` matches 3VL `WHERE`
    semantics at every lane `i < 64`. -/
def DeltaSimd_NullAwareMaskSound.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (vals j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere

-- ============================================================================
-- Scheme 55: kS4 (64-Row Per-Block FOR on Unsigned-Wrapping First Differences)
-- ============================================================================

/-- **Goal (`S4_WrappingDeltaRoundTrip`)**:
    For unsigned-wrapping first difference `d = v - prev` stored as `off = d - lo`
    in `w` bits (`off.toNat < 2^w`), `prev + (lo + off) = v` in `BitVec 64`. -/
def S4_WrappingDeltaRoundTrip.Goal : Prop :=
  ∀ (w : Nat) (prev v lo : BitVec 64),
    w ≤ 64 →
    ((v - prev) - lo).toNat < 2 ^ w →
    prev + (lo + BitVec.ofNat 64 (((v - prev) - lo).toNat % (2 ^ w))) = v

/-- **Goal (`S4_BlockCheckpointCarry`)**:
    When `ck[b]` stores `v[64*b - 1]` (the final value of block `b - 1`), decoding
    block `b` starting from `ck[b]` matches sequential prefix summation from row `0`. -/
def S4_BlockCheckpointCarry.Goal : Prop :=
  ∀ (init : BitVec 64) (d0 d1 : List (BitVec 64)),
    let ck1 := init + d0.foldl (fun acc d => acc + d) 0#64
    (applyDeltasU64 init (d0 ++ d1)).drop d0.length = applyDeltasU64 ck1 d1

/-- **Goal (`S4_NullAwareFilteredSum`)**:
    Masking reconstructed 64-row `kS4` blocks with `~~~nullMask &&& tailValidMask rc`
    gives exact 3VL `COUNT` and `SUM` on nullable columns. -/
def S4_NullAwareFilteredSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

end TinylambOpt.ResearchGoals.PaxChunk.Schemes.DeltaAndEntropy

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
