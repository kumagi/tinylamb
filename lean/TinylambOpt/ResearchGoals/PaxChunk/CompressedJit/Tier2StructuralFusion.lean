import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.Schemes.RunLength

/-!
# Compressed-Run JIT Lowering Goals — Tier 2: Structural-Unit Fusion JIT (16 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 16 `PaxChunk::Scheme`
encodings where JIT executes **per structural unit** (runs, sparse non-null positions,
posting lists, piecewise segments, or modular/interleaved lanes) rather than flat dense
lanes—together with the **exact side-conditions** (such as nullable run slicing or
leaf-codec allowlists) that govern when structural fusion applies vs. falls back:

`2:kRle`, `16:kPfor`, `23:kRleDict`, `25:kRleX`, `26:kDictX`, `28:kSparse`, `30:kOpRle`,
`36:kRleBp`, `41:kRle8`, `42:kRleDelta`, `46:kWah`, `47:kPla`, `49:kRleIdx`, `58:kMod`,
`62:kLane`, `63:kPostings`.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier2StructuralFusion

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.Schemes.RunLength

/-- Helper: build a 64-bit LSB-first mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

-- ============================================================================
-- Scheme 2: kRle
-- ============================================================================

/-- **Goal (`T2_Rle_RunLevelFusionAndNullGate`)**:
    JIT fuses predicate + affine projection + `SUM` at run granularity
    (`pred v ? (a*v + b) * len : 0`) when the run is non-NULL; when nullable, the
    run multiplier is strictly `popcount(~~~nullMask[start..start+len))` (never raw `len`). -/
def T2_Rle_RunLevelFusionAndNullGate.Goal : Prop :=
  ∀ (a b v : Int) (start len : Nat) (isNull : Nat → Bool),
    let effLen := ((List.range len).filter (fun k => !isNull (start + k))).length
    ((List.range len).filter (fun k => !isNull (start + k))).foldl
      (fun acc (_ : Nat) => acc + (a * v + b)) 0 =
      (a * v + b) * (effLen : Int)

-- ============================================================================
-- Scheme 16: kPfor
-- ============================================================================

/-- **Goal (`T2_Pfor_SparseExceptionPatchFusionGate`)**:
    `kPfor` JIT runs a branchless `w`-bit FOR Pass 1 over all rows and patches only
    the `nexc` exception coordinates in Pass 2; this commutes with `SUM` by subtracting
    the stale Pass-1 contribution and adding the true exception value at each non-NULL
    exception slot. -/
def T2_Pfor_SparseExceptionPatchFusionGate.Goal : Prop :=
  ∀ (baseVals excVals : Nat → Int) (isExc sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    let finalVals := fun i => if isExc.getLsbD i then excVals i else baseVals i
    maskSum finalVals eff =
      maskSum baseVals eff - maskSum baseVals (eff &&& isExc) + maskSum excVals (eff &&& isExc)

-- ============================================================================
-- Scheme 23: kRleDict
-- ============================================================================

/-- **Goal (`T2_RleDict_PassTableRunMultiplyJit`)**:
    JIT builds a `d`-entry pass table once per chunk and folds `(code, len)` runs
    directly into `COUNT`/`SUM` without expanding rows (under the no-null gate). -/
def T2_RleDict_PassTableRunMultiplyJit.Goal : Prop :=
  ∀ (dict : List Int) (runs : List (RleRun Nat)) (pred : Int → Bool),
    (∀ r : RleRun Nat, r ∈ runs → r.val < dict.length) →
    let flat := (expandRuns runs).map (fun c => dict[c]?.getD 0)
    runs.foldl (fun acc r =>
      if pred (dict[r.val]?.getD 0) then acc + (dict[r.val]?.getD 0) * (r.len : Int) else acc) 0 =
      (flat.filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 25: kRleX
-- ============================================================================

/-- **Goal (`T2_RleX_Depth1LeafAllowlistFusion`)**:
    Because `kRleX` restricts its inner `values` and `counts` regions to the depth-1
    leaf allowlist (`PLAIN`/`CONST`/`RLE`/`FORBA`/`DICT`/`BITWEAVE`), JIT can fuse
    leaf unpacking with run-level aggregation in bounded static IR depth (no recursion). -/
def T2_RleX_Depth1LeafAllowlistFusion.Goal : Prop :=
  ∀ (vals : List Int) (counts : List Nat) (pred : Int → Bool),
    vals.length = counts.length →
    let runs := (vals.zip counts).map (fun p => ⟨p.1, p.2⟩)
    rleFilteredSum runs pred =
      ((expandRuns runs).filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 26: kDictX
-- ============================================================================

/-- **Goal (`T2_DictX_PoolPassPushdownToInnerJit`)**:
    JIT evaluates `pred` once over the `kDictX` pool to obtain a code predicate `pass`,
    then delegates the entire scan to the inner integer region's compressed JIT kernel. -/
def T2_DictX_PoolPassPushdownToInnerJit.Goal : Prop :=
  ∀ (pool : List Int) (codes : Nat → Nat) (pred : Int → Bool) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let pass : Nat → Bool := fun c => pred (pool[c]?.getD 0)
    let innerMask := mkMask64 (fun i => pass (codes i))
    let refMask   := mkMask64 (fun i => pred (pool[codes i]?.getD 0))
    (innerMask &&& ~~~nullMask &&& tailValidMask rc) =
      (refMask &&& ~~~nullMask &&& tailValidMask rc)

-- ============================================================================
-- Scheme 28: kSparse
-- ============================================================================

/-- **Goal (`T2_Sparse_DirectNonNullSelectionVectorJit`)**:
    JIT over `kSparse` iterates ONLY the `nnz` stored `(pos, val)` pairs—emitting
    a selection vector directly in O(nnz)—which is sound iff the query predicate is
    SQL-strict (rejects NULL); non-strict predicates (`IS NULL`, `COALESCE`) must
    invert over the complement of `positions`. -/
def T2_Sparse_DirectNonNullSelectionVectorJit.Goal : Prop :=
  ∀ (entries : List (Nat × Int)) (pred : Int → Bool) (n : Nat),
    (∀ p : Nat × Int, p ∈ entries → p.1 < n) →
    (∀ i j : Nat, i < j → j < entries.length →
      (entries[i]?.map Prod.fst).getD 0 < (entries[j]?.map Prod.fst).getD 0) →
    (entries.filter (fun p => pred p.2)).foldl (fun acc p => acc + p.2) 0 =
      ((List.range n).filter (fun r =>
        match entries.find? (fun p => p.1 == r) with
        | some p => (evalPred3vl pred (some p.2)).inWhere
        | none   => (evalPred3vl pred none).inWhere)).foldl
        (fun acc r => acc + match entries.find? (fun p => p.1 == r) with
          | some p => p.2
          | none   => 0) 0

-- ============================================================================
-- Scheme 30: kOpRle
-- ============================================================================

/-- **Goal (`T2_OpRle_CodeWindowRunFusionJit`)**:
    In `kOpRle`, JIT compiles range predicates into `[loC, hiC)` and tests
    `loC ≤ r.val < hiC` per run—requiring zero pass-table memory and zero row expansion. -/
def T2_OpRle_CodeWindowRunFusionJit.Goal : Prop :=
  ∀ (dict : List Int) (runs : List (RleRun Nat)) (lo hi : Int),
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD 0 < dict[j]?.getD 0) →
    (∀ r : RleRun Nat, r ∈ runs → r.val < dict.length) →
    ∃ loC hiC : Nat,
      loC ≤ hiC ∧ hiC ≤ dict.length ∧
      let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
      let flat := (expandRuns runs).map (fun c => dict[c]?.getD 0)
      runs.foldl (fun acc r => if loC ≤ r.val && r.val < hiC then acc + r.len else acc) 0 =
        (flat.filter pred).length

-- ============================================================================
-- Scheme 36: kRleBp
-- ============================================================================

/-- **Goal (`T2_RleBp_ConstWidthRunUnpackSumJit`)**:
    Specializing `(wVal, wLen)` in JIT IR unpacks `(val, len)` runs directly into
    registers and accumulates `val * len` without materializing the flat column. -/
def T2_RleBp_ConstWidthRunUnpackSumJit.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (pred : Int → Bool),
    rleFilteredSum runs pred =
      ((expandRuns runs).filter pred).foldl (fun acc v => acc + v) 0

-- ============================================================================
-- Scheme 41: kRle8
-- ============================================================================

/-- **Goal (`T2_Rle8_ByteRunBitmaskFusionJit`)**:
    On `kRle8`, JIT compares each 1-byte run value against constant `k` and fills
    `len` bits of the 64-bit output mask (or multiplies by popcount of `~~~nullMask`). -/
def T2_Rle8_ByteRunBitmaskFusionJit.Goal : Prop :=
  ∀ (b : BitVec 8) (pred : Int → Bool) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let v : Int := (b.toNat : Int)
    let rawMask := if pred v then sel else 0#64
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun _ => v) eff = v * (maskPopcount eff : Int)

-- ============================================================================
-- Scheme 42: kRleDelta
-- ============================================================================

/-- **Goal (`T2_RleDelta_ClosedFormRunArithSumJit`)**:
    On an unnullable `kRleDelta` run `(startVal, step, len)`, JIT computes the exact
    run sum in O(1) via `len * startVal + step * (len * (len - 1) / 2)` instead of
    iterating `len` rows. -/
def T2_RleDelta_ClosedFormRunArithSumJit.Goal : Prop :=
  ∀ (startVal step : Int) (len : Nat),
    (List.range len).foldl (fun acc (k : Nat) => acc + (startVal + step * (k : Int))) 0 =
      (len : Int) * startVal + step * ((len * (len - 1) / 2 : Nat) : Int)

-- ============================================================================
-- Scheme 46: kWah
-- ============================================================================

/-- **Goal (`T2_Wah_FillWordSkipAndPopcountJit`)**:
    JIT over `kWah` evaluates fill words `(bit, count)` in O(1) (`63 * count` rows
    at once) and literal words in O(1) via 63-bit bitwise `AND`/`POPCNT`. -/
def T2_Wah_FillWordSkipAndPopcountJit.Goal : Prop :=
  ∀ (vT vF : Int) (bit : Bool) (cnt : Nat),
    (List.replicate (63 * cnt) (if bit then vT else vF)).foldl (fun acc v => acc + v) 0 =
      (63 * cnt : Int) * (if bit then vT else vF)

-- ============================================================================
-- Scheme 47: kPla
-- ============================================================================

/-- **Goal (`T2_Pla_PerSegmentClosedFormWindowJit`)**:
    For each `kPla` segment `(first, step, L)` with `step > 0`, JIT computes the
    exact matching sub-interval `[jLo, jHi) ⊆ [0, L)` in O(1) and folds its closed-form
    arithmetic sum, falling back to per-row only for exception lanes. -/
def T2_Pla_PerSegmentClosedFormWindowJit.Goal : Prop :=
  ∀ (first step lo hi : Int) (L : Nat),
    0 < step →
    ∃ jLo jHi : Nat,
      jLo ≤ jHi ∧ jHi ≤ L ∧
      ∀ j : Nat, j < L →
        decide (lo ≤ first + step * (j : Int) ∧ first + step * (j : Int) ≤ hi) =
          decide (jLo ≤ j ∧ j < jHi)

-- ============================================================================
-- Scheme 49: kRleIdx
-- ============================================================================

/-- **Goal (`T2_RleIdx_MonotoneRunBisectPlusFusionJit`)**:
    Because `kRleIdx` run values are monotone, JIT bisects `[rLo, rHi)` once in
    O(log runs) and fuses `COUNT`/`SUM` only over the surviving run slice. -/
def T2_RleIdx_MonotoneRunBisectPlusFusionJit.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (lo hi : Int),
    (∀ i j : Nat, i ≤ j → j < runs.length →
      (runs[i]?.map RleRun.val).getD 0 ≤ (runs[j]?.map RleRun.val).getD 0) →
    ∃ rLo rHi : Nat,
      rLo ≤ rHi ∧ rHi ≤ runs.length ∧
      let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
      ((runs.drop rLo).take (rHi - rLo)).foldl (fun acc r => acc + r.len) 0 =
        ((expandRuns runs).filter pred).length

-- ============================================================================
-- Scheme 58: kMod
-- ============================================================================

/-- **Goal (`T2_Mod_EuclideanFloorSumAndResidueGateJit`)**:
    For `kMod(a, b, m)` on non-null exception-free intervals, JIT computes `SUM` in
    O(log m) via Euclidean floor sum; equality `v = target` prunes immediately to `0`
    whenever `target ≥ m` (or `gcd(b, m) ∤ (target - a)`). -/
def T2_Mod_EuclideanFloorSumAndResidueGateJit.Goal : Prop :=
  ∀ (a b m target i : Nat),
    0 < m → target ≥ m →
    (a + b * i) % m ≠ target

-- ============================================================================
-- Scheme 62: kLane
-- ============================================================================

/-- **Goal (`T2_Lane_KWayInterleavedClosedFormJit`)**:
    JIT unrolls the `K ≤ 16` interleaved arithmetic lanes of `kLane` independently,
    computing per-lane closed-form range windows and sums in O(K) instead of O(n). -/
def T2_Lane_KWayInterleavedClosedFormJit.Goal : Prop :=
  ∀ (K m : Nat) (base step : Nat → Int),
    2 ≤ K → K ≤ 16 →
    (List.range (K * m)).foldl
      (fun acc (i : Nat) => acc + (base (i % K) + step (i % K) * ((i / K : Nat) : Int))) 0 =
      (List.range K).foldl
        (fun acc (l : Nat) => acc + ((m : Int) * base l + step l * ((m * (m - 1) / 2 : Nat) : Int))) 0

-- ============================================================================
-- Scheme 63: kPostings
-- ============================================================================

/-- **Goal (`T2_Postings_SelectivityGatedInvertedJit`)**:
    In `kPostings`, unnullable single-column `COUNT`/`SUM` resolves in O(d) from
    inline `counts[c]` (no JIT loop needed); for multi-column `WHERE` / Join, JIT
    materializes only the matching posting lists into a sparse bitmask and intersects
    with `~~~nullMask`. -/
def T2_Postings_SelectivityGatedInvertedJit.Goal : Prop :=
  ∀ (matchedRows : List Nat) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let rawMask := matchedRows.foldl
      (fun acc r => if r < 64 then acc ||| (1#64 <<< r) else acc) 0#64
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    ∀ i : Nat, i < rc →
      eff.getLsbD i = (decide (i ∈ matchedRows) && !(nullMask.getLsbD i))

end TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier2StructuralFusion

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
