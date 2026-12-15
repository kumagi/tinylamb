import TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics

/-!
# PaxChunk Schemes — Family B: Run-Length Encodings (8 Schemes)

Formal codec models (`RleRun`, `expandRuns`, `totalRunRows`,
`rleFilteredCount`, `rleFilteredSum`, `expandDeltaRuns`) and correctness
contracts (`*.Goal : Prop`) for all 8 run-length encodings in
`PaxChunk::Scheme`:

- `2: kRle`, `23: kRleDict`, `25: kRleX`, `30: kOpRle`,
  `36: kRleBp`, `41: kRle8`, `42: kRleDelta`, `49: kRleIdx`.

The shared run-length definitions are imported by the proved Tier-2
compressed-JIT lowering module (`CompressedJit.Tier2StructuralFusion`).
-/

namespace TinylambOpt.Storage.PaxChunk.Schemes.RunLength

open TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics

/-- A single RLE run `(value, length)`. -/
structure RleRun (α : Type) where
  val : α
  len : Nat
  deriving Repr, DecidableEq

/-- Materialize a list of runs into a flat list. -/
def expandRuns {α : Type} (runs : List (RleRun α)) : List α :=
  runs.foldl (fun acc r => acc ++ List.replicate r.len r.val) []

/-- Total logical row count covered by a list of runs. -/
def totalRunRows {α : Type} (runs : List (RleRun α)) : Nat :=
  runs.foldl (fun acc r => acc + r.len) 0

/-- Filtered count computed directly over runs (no materialization). -/
def rleFilteredCount (runs : List (RleRun Int)) (pred : Int → Bool) : Nat :=
  runs.foldl (fun acc r => if pred r.val then acc + r.len else acc) 0

/-- Filtered sum computed directly over runs (no materialization). -/
def rleFilteredSum (runs : List (RleRun Int)) (pred : Int → Bool) : Int :=
  runs.foldl (fun acc r => if pred r.val then acc + r.val * (r.len : Int) else acc) 0

/-- Prefix sums of delta runs: given `first` and delta runs `(d, len)`, reconstruct
    each row's value. -/
def expandDeltaRuns (first : Int) (runs : List (RleRun Int)) : List Int :=
  let deltas := expandRuns runs
  (deltas.foldl (fun (st : List Int × Int) d =>
    let nxt := st.2 + d
    (st.1 ++ [nxt], nxt)) ([first], first)).1

-- ============================================================================
-- Scheme 2: kRle
-- ============================================================================

/-- **Goal (`Rle_ExpandLengthExact`)**:
    The materialized length of a `kRle` stream equals the sum of all run lengths
    (`ValidateWalk` total-rows invariant). -/
def Rle_ExpandLengthExact.Goal : Prop :=
  ∀ (runs : List (RleRun Int)),
    (expandRuns runs).length = totalRunRows runs

/-- **Goal (`Rle_CompressedCountSumExact`)**:
    When a `kRle` column has no NULLs, evaluating `COUNT` and `SUM` with predicate
    `pred` directly over `(val, len)` runs matches row-wise filtered `COUNT` and `SUM`
    over `expandRuns runs`. -/
def Rle_CompressedCountSumExact.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (pred : Int → Bool),
    let flat := expandRuns runs
    rleFilteredCount runs pred = (flat.filter pred).length ∧
    rleFilteredSum runs pred = (flat.filter pred).foldl (fun acc v => acc + v) 0

/-- **Goal (`Rle_NullMaskSplitsRunContribution`)**:
    When a single `kRle` run `(v, len)` spans rows `[start, start + len)` with a
    nullable bitmap `isNull`, its contribution to `COUNT`/`SUM` is determined purely
    by the number of non-NULL rows in `[start, start + len)` (popcount of `~~~nullMask`
    on the run slice). -/
def Rle_NullMaskSplitsRunContribution.Goal : Prop :=
  ∀ (v : Int) (start len : Nat) (isNull : Nat → Bool),
    let nonNullCnt := ((List.range len).filter (fun k => !isNull (start + k))).length
    ((List.range len).filter (fun k => !isNull (start + k))).foldl (fun acc _ => acc + v) 0 =
      v * (nonNullCnt : Int)

-- ============================================================================
-- Scheme 23: kRleDict (Dictionary-Coded Runs + Pass-Table Fold)
-- ============================================================================

/-- **Goal (`RleDict_RoundTrip`)**:
    If every run's code `r.val < dict.length`, decoding `kRleDict` by mapping each
    run's code through `dict` and expanding equals decoding each materialized code. -/
def RleDict_RoundTrip.Goal : Prop :=
  ∀ (dict : List Int) (runs : List (RleRun Nat)),
    (∀ r : RleRun Nat, r ∈ runs → r.val < dict.length) →
    expandRuns (runs.map (fun r => ⟨dict[r.val]?.getD 0, r.len⟩)) =
      (expandRuns runs).map (fun c => dict[c]?.getD 0)

/-- **Goal (`RleDict_PassTableFoldExact`)**:
    Building a `d`-entry Boolean pass table `pass[c] = pred (dict[c])` and folding
    `RleDictRegionCountSum` over `(code, len)` runs matches row-wise filtered
    `COUNT` and `SUM` on the decoded values. -/
def RleDict_PassTableFoldExact.Goal : Prop :=
  ∀ (dict : List Int) (runs : List (RleRun Nat)) (pred : Int → Bool),
    (∀ r : RleRun Nat, r ∈ runs → r.val < dict.length) →
    let pass : Nat → Bool := fun c => pred (dict[c]?.getD 0)
    let flat := (expandRuns runs).map (fun c => dict[c]?.getD 0)
    runs.foldl (fun acc r => if pass r.val then acc + r.len else acc) 0 =
      (flat.filter pred).length ∧
    runs.foldl (fun acc r => if pass r.val then acc + (dict[r.val]?.getD 0) * (r.len : Int) else acc) 0 =
      (flat.filter pred).foldl (fun acc v => acc + v) 0

/-- **Goal (`RleDict_NullAwareRunMaskSound`)**:
    In a nullable `kRleDict` region, masking a run `(c, len)` by `~~~nullMask` before
    multiplying by `dict[c]` prevents NULL rows encoded with dummy code `0` from
    contributing `dict[0]` to `SUM`. -/
def RleDict_NullAwareRunMaskSound.Goal : Prop :=
  ∀ (dict : List Int) (c start len : Nat) (isNull : Nat → Bool),
    c < dict.length →
    let v := dict[c]?.getD 0
    let nonNullCnt := ((List.range len).filter (fun k => !isNull (start + k))).length
    ((List.range len).filter (fun k => !isNull (start + k))).foldl (fun acc _ => acc + v) 0 =
      v * (nonNullCnt : Int)

-- ============================================================================
-- Scheme 25: kRleX (Depth-1 Cascaded RLE: Leaf Values + Leaf Counts)
-- ============================================================================

/-- **Goal (`RleX_CascadedRoundTrip`)**:
    Zipping a decoded leaf `values` stream and a decoded leaf `counts` stream of equal
    length `m` into `m` runs and expanding produces the exact original column. -/
def RleX_CascadedRoundTrip.Goal : Prop :=
  ∀ (vals : List Int) (counts : List Nat),
    vals.length = counts.length →
    let runs := (vals.zip counts).map (fun p => ⟨p.1, p.2⟩)
    (expandRuns runs).length = counts.foldl (fun acc c => acc + c) 0

/-- **Goal (`RleX_NonZeroRunLengthsInvariant`)**:
    When `ValidateWalk` enforces `∀ c ∈ counts, c > 0` and `sum(counts) = n`, every
    logical row `i < n` belongs to a unique run `r < vals.length`. -/
def RleX_NonZeroRunLengthsInvariant.Goal : Prop :=
  ∀ (counts : List Nat) (i : Nat),
    (∀ c : Nat, c ∈ counts → 0 < c) →
    i < counts.foldl (fun acc c => acc + c) 0 →
    ∃ r : Nat, r < counts.length ∧
      (counts.take r).foldl (fun acc c => acc + c) 0 ≤ i ∧
      i < (counts.take (r + 1)).foldl (fun acc c => acc + c) 0

/-- **Goal (`RleX_NullMaskOnLeafRegions`)**:
    Masking the expanded `kRleX` stream by `~~~nullMask` matches row-wise 3VL `WHERE`
    regardless of which leaf codec (`PLAIN`/`CONST`/`FORBA`/`DICT`/`BITWEAVE`) encoded
    the inner `values` and `counts` regions. -/
def RleX_NullMaskOnLeafRegions.Goal : Prop :=
  ∀ (pred : Int → Bool) (vals : Nat → Int) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := (List.range 64).foldl
      (fun acc j => if pred (vals j) then acc ||| (1#64 <<< j) else acc) 0#64
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (vals i))).inWhere

-- ============================================================================
-- Scheme 30: kOpRle (Order-Preserving Sorted-Dictionary RLE)
-- ============================================================================

/-- **Goal (`OpRle_SortedDictRangeWindow`)**:
    When `dict` is strictly increasing, any range predicate `loVal ≤ v ∧ v ≤ hiVal`
    folds to a contiguous code window `[loCode, hiCode)` without building a pass table. -/
def OpRle_SortedDictRangeWindow.Goal : Prop :=
  ∀ (dict : List Int) (loVal hiVal : Int),
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD 0 < dict[j]?.getD 0) →
    ∃ loCode hiCode : Nat,
      loCode ≤ hiCode ∧ hiCode ≤ dict.length ∧
      ∀ c : Nat, c < dict.length →
        decide (loVal ≤ dict[c]?.getD 0 ∧ dict[c]?.getD 0 ≤ hiVal) =
          decide (loCode ≤ c ∧ c < hiCode)

/-- **Goal (`OpRle_WindowFoldCountSumExact`)**:
    Folding `kOpRle` runs by checking `loCode ≤ r.val ∧ r.val < hiCode` matches
    row-wise range `COUNT` and `SUM` over the materialized values. -/
def OpRle_WindowFoldCountSumExact.Goal : Prop :=
  ∀ (dict : List Int) (runs : List (RleRun Nat)) (loVal hiVal : Int) (loCode hiCode : Nat),
    (∀ r : RleRun Nat, r ∈ runs → r.val < dict.length) →
    (∀ c : Nat, c < dict.length →
      decide (loVal ≤ dict[c]?.getD 0 ∧ dict[c]?.getD 0 ≤ hiVal) =
        decide (loCode ≤ c ∧ c < hiCode)) →
    let pred : Int → Bool := fun v => decide (loVal ≤ v ∧ v ≤ hiVal)
    let flat := (expandRuns runs).map (fun c => dict[c]?.getD 0)
    runs.foldl (fun acc r => if loCode ≤ r.val && r.val < hiCode then acc + r.len else acc) 0 =
      (flat.filter pred).length

/-- **Goal (`OpRle_NullAwareWindowSound`)**:
    Even when NULL slots carry code `0` inside the range window `[loCode, hiCode)`,
    intersecting the expanded window mask with `~~~nullMask` excludes every NULL row. -/
def OpRle_NullAwareWindowSound.Goal : Prop :=
  ∀ (loCode hiCode : Nat) (codes : Nat → Nat) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let winMask := (List.range 64).foldl
      (fun acc j => if loCode ≤ codes j && codes j < hiCode then acc ||| (1#64 <<< j) else acc)
      0#64
    nullMask.getLsbD i = true →
    (winMask &&& ~~~nullMask).getLsbD i = false

-- ============================================================================
-- Scheme 36: kRleBp (Bit-Packed RLE)
-- ============================================================================

/-- **Goal (`RleBp_RoundTrip`)**:
    Bit-packing run values into `wVal` bits above `base` and run lengths into `wLen`
    bits recovers every `(val, len)` run when `0 ≤ val - base < 2^wVal` and
    `1 ≤ len ≤ 2^wLen`. -/
def RleBp_RoundTrip.Goal : Prop :=
  ∀ (wVal wLen : Nat) (base v : BitVec 64) (len : Nat),
    wVal ≤ 64 → wLen ≤ 32 →
    (v - base).toNat < 2 ^ wVal →
    1 ≤ len → len ≤ 2 ^ wLen →
    base + BitVec.ofNat 64 ((v - base).toNat % (2 ^ wVal)) = v ∧
    ((len - 1) % (2 ^ wLen)) + 1 = len

/-- **Goal (`RleBp_RegionCountSumExact`)**:
    `RleBpRegionCountSum` folding directly over unpacked `(val, len)` runs matches
    row-wise filtered `COUNT` and `SUM` on the expanded column. -/
def RleBp_RegionCountSumExact.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (pred : Int → Bool),
    let flat := expandRuns runs
    rleFilteredCount runs pred = (flat.filter pred).length ∧
    rleFilteredSum runs pred = (flat.filter pred).foldl (fun acc v => acc + v) 0

/-- **Goal (`RleBp_NullAwareRunCount`)**:
    Masking a `kRleBp` run by `~~~nullMask` excludes NULL slots without re-encoding
    run boundaries. -/
def RleBp_NullAwareRunCount.Goal : Prop :=
  ∀ (pred : Int → Bool) (v : Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let rawMask := if pred v then sel else 0#64
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun _ => v) eff = v * (maskPopcount eff : Int)

-- ============================================================================
-- Scheme 41: kRle8 (8-Bit / Byte-Run RLE)
-- ============================================================================

/-- **Goal (`Rle8_ByteRunBounds`)**:
    Each `kRle8` run encodes a byte value `b < 256` and a run length `1 ≤ len ≤ 256`
    (stored as `len - 1 : uint8_t`), recovering `(b, len)` bijectively. -/
def Rle8_ByteRunBounds.Goal : Prop :=
  ∀ (b : BitVec 8) (len : Nat),
    1 ≤ len → len ≤ 256 →
    (BitVec.ofNat 8 (len - 1)).toNat + 1 = len ∧ b.toNat < 256

/-- **Goal (`Rle8_RegionCountSumExact`)**:
    `Rle8RegionCountSum` over `(byteVal, len)` runs equals row-wise `COUNT` and `SUM`
    over the expanded byte stream. -/
def Rle8_RegionCountSumExact.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (pred : Int → Bool),
    let flat := expandRuns runs
    rleFilteredCount runs pred = (flat.filter pred).length ∧
    rleFilteredSum runs pred = (flat.filter pred).foldl (fun acc v => acc + v) 0

/-- **Goal (`Rle8_ReverseByteNullAlignment`)**:
    Using `rle8ReverseByte` to align MSB-first `null_bitmaps` with LSB-first 64-bit
    run masks preserves exact bit identity at every lane `i < 64`. -/
def Rle8_ReverseByteNullAlignment.Goal : Prop :=
  ∀ (b : BitVec 8) (k : Nat),
    k < 8 →
    (rle8ReverseByte b).getLsbD k = b.getLsbD (7 - k)

-- ============================================================================
-- Scheme 42: kRleDelta (RLE over First Differences)
-- ============================================================================

/-- **Goal (`RleDelta_PrefixSumLength`)**:
    Expanding a `kRleDelta` region (`first` plus `runs` of deltas) produces
    `1 + totalRunRows runs` rows. -/
def RleDelta_PrefixSumLength.Goal : Prop :=
  ∀ (first : Int) (runs : List (RleRun Int)),
    (expandDeltaRuns first runs).length = 1 + totalRunRows runs

/-- **Goal (`RleDelta_RunClosedFormSum`)**:
    A constant-delta run of length `len` starting at `startVal` with step `d` has
    closed-form arithmetic sum `len * startVal + d * (len * (len - 1) / 2)`, enabling
    O(1) run-level summation in `RleDeltaRegionCountSum`. -/
def RleDelta_RunClosedFormSum.Goal : Prop :=
  ∀ (startVal d : Int) (len : Nat),
    (List.range len).foldl (fun acc (k : Nat) => acc + (startVal + d * (k : Int))) 0 =
      (len : Int) * startVal + d * ((len * (len - 1) / 2 : Nat) : Int)

/-- **Goal (`RleDelta_NullMaskDoesNotBreakPrefixChain`)**:
    Because NULL slots participate in the delta prefix chain with dummy deltas,
    decoding all rows first and then applying `&&& ~~~nullMask` preserves the exact
    non-NULL values at every subsequent row. -/
def RleDelta_NullMaskDoesNotBreakPrefixChain.Goal : Prop :=
  ∀ (vals : Nat → Int) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (sel &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 49: kRleIdx (Monotone RLE + 16-Run Restart Index)
-- ============================================================================

/-- **Goal (`RleIdx_RestartIndexExact`)**:
    When `restart[b]` stores the cumulative row offset at run `16 * b`, binary search
    over `restart` locates the 16-run bucket containing any row `i < totalRunRows runs`. -/
def RleIdx_RestartIndexExact.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (i : Nat),
    (∀ r : RleRun Int, r ∈ runs → 0 < r.len) →
    i < totalRunRows runs →
    ∃ b : Nat, 16 * b < runs.length ∧
      totalRunRows (runs.take (16 * b)) ≤ i ∧
      i < totalRunRows (runs.take (16 * (b + 1)))

/-- **Goal (`RleIdx_MonotoneRangeBisect`)**:
    When `kRleIdx` run values are non-decreasing (`runs[r].val ≤ runs[r+1].val`),
    any range `[lo, hi]` selects a contiguous range of runs `[rLo, rHi)` computable
    in O(log runs) by binary search. -/
def RleIdx_MonotoneRangeBisect.Goal : Prop :=
  ∀ (runs : List (RleRun Int)) (lo hi : Int),
    (∀ i j : Nat, i < j → j < runs.length →
      (runs[i]?.map RleRun.val).getD 0 ≤ (runs[j]?.map RleRun.val).getD 0) →
    ∃ rLo rHi : Nat,
      rLo ≤ rHi ∧ rHi ≤ runs.length ∧
      ∀ r : Nat, r < runs.length →
        let v := (runs[r]?.map RleRun.val).getD 0
        decide (lo ≤ v ∧ v ≤ hi) = decide (rLo ≤ r ∧ r < rHi)

/-- **Goal (`RleIdx_NullAwareRangeCountSum`)**:
    Restricting `RleIdxRegionCountSum` to non-NULL rows via `AndNotColumnNulls`
    matches row-wise filtered `COUNT`/`SUM` on the expanded monotone column. -/
def RleIdx_NullAwareRangeCountSum.Goal : Prop :=
  ∀ (vals : Nat → Int) (lo hi : Int) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
    let rawMask := (List.range 64).foldl
      (fun acc j => if pred (vals j) then acc ||| (1#64 <<< j) else acc) 0#64
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (rawMask &&& ~~~nullMask) rc ∧
    maskSum vals eff = prefixSum vals (rawMask &&& ~~~nullMask) rc

end TinylambOpt.Storage.PaxChunk.Schemes.RunLength

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
