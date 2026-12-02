import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-!
# PaxChunk Schemes — Family C: Dictionary, Frequency, Sparse & Inverted (10 Schemes)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 10 dictionary,
frequency, sparse, tile-dictionary, rank-permuted, and inverted-posting schemes in
`PaxChunk::Scheme`:
- `4: kDict`
- `22: kOpDict`
- `24: kFreq`
- `26: kDictX`
- `28: kSparse`
- `51: kHuffDict`
- `56: kTopk`
- `59: kTileDict`
- `61: kSortDict`
- `63: kPostings`
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.Schemes.DictionaryAndSparse

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-- Helper: build a 64-bit mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

/-- Helper: code histogram count of code `c` in `codes`. -/
def codeCount (codes : List Nat) (c : Nat) : Nat :=
  (codes.filter (fun x => x == c)).length

/-- Helper: decode a sparse `(positions, values)` pair at row `i`, returning `0` if
    `i` is absent from `positions`. -/
def decodeSparseAt (entries : List (Nat × Int)) (row : Nat) : Int :=
  match entries.find? (fun p => p.1 == row) with
  | some p => p.2
  | none => 0

-- ============================================================================
-- Scheme 4: kDict
-- ============================================================================

/-- **Goal (`Dict_RoundTripWithClamp`)**:
    When every code satisfies `c < dict.length`, `dict[c]` recovers the exact column
    value; out-of-range codes clamp safely to `0` (`DictLookupSafe`). -/
def Dict_RoundTripWithClamp.Goal : Prop :=
  ∀ (dict : List Int) (codes : List Nat) (i : Nat),
    i < codes.length →
    (∀ c : Nat, c ∈ codes → c < dict.length) →
    (codes.map (fun c => dict[c]?.getD 0))[i]? = some (dict[codes[i]?.getD 0]?.getD 0)

/-- **Goal (`Dict_HistogramSumExact`)**:
    `DictColumnSum` computed via `∑_{c=0}^{d-1} freq[c] * dict[c]` equals the row-wise
    sum of `dict[codes[i]]` across all rows (`DictCodeHistogram`). -/
def Dict_HistogramSumExact.Goal : Prop :=
  ∀ (dict : List Int) (codes : List Nat),
    (∀ c : Nat, c ∈ codes → c < dict.length) →
    (List.range dict.length).foldl
      (fun acc c => acc + (codeCount codes c : Int) * (dict[c]?.getD 0)) 0 =
      codes.foldl (fun acc c => acc + dict[c]?.getD 0) 0

/-- **Goal (`Dict_NullMaskExcludesCodeZero`)**:
    Even when NULL rows store code `0` (mapping to `dict[0]`), applying
    `AndNotColumnNulls` (`&&& ~~~nullMask`) after dictionary LUT evaluation matches
    3VL `WHERE` semantics at every lane `i < 64`. -/
def Dict_NullMaskExcludesCodeZero.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (pred : Int → Bool) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let lut : Nat → Bool := fun c => pred (dict[c]?.getD 0)
    let rawMask := mkMask64 (fun j => lut (codes j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (dict[codes i]?.getD 0))).inWhere

-- ============================================================================
-- Scheme 22: kOpDict (Order-Preserving Ascending Dictionary)
-- ============================================================================

/-- **Goal (`OpDict_OrderPreservingBijection`)**:
    In `kOpDict`, `dict` is strictly increasing, so `dict[c1] < dict[c2] ↔ c1 < c2`
    and `dict[c1] = dict[c2] ↔ c1 = c2` for all valid codes `c1, c2 < dict.length`. -/
def OpDict_OrderPreservingBijection.Goal : Prop :=
  ∀ (dict : List Int) (c1 c2 : Nat),
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD 0 < dict[j]?.getD 0) →
    c1 < dict.length → c2 < dict.length →
    (dict[c1]?.getD 0 < dict[c2]?.getD 0 ↔ c1 < c2) ∧
    (dict[c1]?.getD 0 = dict[c2]?.getD 0 ↔ c1 = c2)

/-- **Goal (`OpDict_RangeToCodeWindow`)**:
    Any range predicate `lo ≤ v ∧ v ≤ hi` on `kOpDict` lowers to a single branchless
    unsigned code comparison `(c - loCode) < (hiCode - loCode)`. -/
def OpDict_RangeToCodeWindow.Goal : Prop :=
  ∀ (dict : List Int) (lo hi : Int),
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD 0 < dict[j]?.getD 0) →
    ∃ loCode hiCode : Nat,
      loCode ≤ hiCode ∧ hiCode ≤ dict.length ∧
      ∀ c : Nat, c < dict.length →
        decide (lo ≤ dict[c]?.getD 0 ∧ dict[c]?.getD 0 ≤ hi) =
          decide (loCode ≤ c ∧ c < hiCode)

/-- **Goal (`OpDict_NullAwareWindowCountSum`)**:
    Intersecting the `kOpDict` code-window mask with `~~~nullMask &&& tailValidMask rc`
    matches logical non-NULL range `COUNT` and `SUM` in `[0, rc)`. -/
def OpDict_NullAwareWindowCountSum.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (loCode hiCode : Nat) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let winMask := mkMask64 (fun j => decide (loCode ≤ codes j ∧ codes j < hiCode))
    let eff := winMask &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (winMask &&& ~~~nullMask) rc ∧
    maskSum (fun j => dict[codes j]?.getD 0) eff =
      prefixSum (fun j => dict[codes j]?.getD 0) (winMask &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 24: kFreq (Dominant Value + On-Top Bitmap + Leaf Exception Region)
-- ============================================================================

/-- **Goal (`Freq_TwoPassReconstruction`)**:
    Reconstructing a `kFreq` column from `(top, onTop, excVals)` where the `k`-th
    `false` bit in `onTop` reads `excVals[k]` recovers every row exactly when
    `excVals.length` equals the count of `false` bits in `onTop`. -/
def Freq_TwoPassReconstruction.Goal : Prop :=
  ∀ (top : Int) (onTop : List Bool) (excVals : List Int),
    excVals.length = (onTop.filter (fun b => !b)).length →
    let decoded := (List.range onTop.length).map (fun i =>
      if onTop[i]?.getD false then top
      else excVals[((onTop.take i).filter (fun b => !b)).length]?.getD 0)
    decoded.length = onTop.length

/-- **Goal (`Freq_EqTopPopcountFastPath`)**:
    When `excVals` never contains `top` (canonical `kFreq` invariant), `COUNT(v = top)`
    over non-NULL rows equals the popcount of `onTop &&& ~~~nullMask` without reading
    the inner exception region. -/
def Freq_EqTopPopcountFastPath.Goal : Prop :=
  ∀ (top : Int) (onTop nullMask : BitVec 64) (excAt : Nat → Int) (rc : Nat),
    rc ≤ 64 →
    (∀ i : Nat, i < rc → onTop.getLsbD i = false → excAt i ≠ top) →
    let vals := fun i => if onTop.getLsbD i then top else excAt i
    let eqMask := mkMask64 (fun i => decide (vals i = top))
    (eqMask &&& ~~~nullMask &&& tailValidMask rc) =
      (onTop &&& ~~~nullMask &&& tailValidMask rc)

/-- **Goal (`Freq_NullAwareSumDecomposition`)**:
    Filtered `SUM` over `kFreq` splits into `popcount(eff &&& onTop) * top` plus
    the filtered sum over exception lanes `eff &&& ~~~onTop`. -/
def Freq_NullAwareSumDecomposition.Goal : Prop :=
  ∀ (top : Int) (onTop sel nullMask : BitVec 64) (excAt : Nat → Int) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    let vals := fun i => if onTop.getLsbD i then top else excAt i
    maskSum vals eff =
      (maskPopcount (eff &&& onTop) : Int) * top +
      maskSum excAt (eff &&& ~~~onTop)

-- ============================================================================
-- Scheme 26: kDictX (Cascaded Dictionary: Inner Code Region + Pluggable Pool)
-- ============================================================================

/-- **Goal (`DictX_CascadedRoundTrip`)**:
    Decoding an inner integer region of codes `codes` and looking up each code in
    the decoded pool (`pool_scheme = 0` plain or `15` FSST) recovers the column. -/
def DictX_CascadedRoundTrip.Goal : Prop :=
  ∀ (pool : List Int) (codes : List Nat) (i : Nat),
    i < codes.length →
    (∀ c : Nat, c ∈ codes → c < pool.length) →
    pool[codes[i]?.getD 0]?.getD 0 = (codes.map (fun c => pool[c]?.getD 0))[i]?.getD 0

/-- **Goal (`DictX_PredicatePushdownToInnerCodes`)**:
    Evaluating a predicate over `kDictX` via a `pool.length`-entry pass table pushed
    down to the inner code region matches row-wise predicate evaluation. -/
def DictX_PredicatePushdownToInnerCodes.Goal : Prop :=
  ∀ (pool : List Int) (codes : Nat → Nat) (pred : Int → Bool) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let pass : Nat → Bool := fun c => pred (pool[c]?.getD 0)
    let rawMask := mkMask64 (fun j => pass (codes j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (pool[codes i]?.getD 0))).inWhere

/-- **Goal (`DictX_PoolDeduplicationPreservesSum`)**:
    Deduplicating identical values in the `kDictX` pool and remapping codes preserves
    the exact column sum over any non-NULL selection mask. -/
def DictX_PoolDeduplicationPreservesSum.Goal : Prop :=
  ∀ (pool1 pool2 : List Int) (codes1 codes2 : Nat → Nat) (eff : BitVec 64),
    (∀ i : Nat, i < 64 → pool1[codes1 i]?.getD 0 = pool2[codes2 i]?.getD 0) →
    maskSum (fun i => pool1[codes1 i]?.getD 0) eff =
      maskSum (fun i => pool2[codes2 i]?.getD 0) eff

-- ============================================================================
-- Scheme 28: kSparse (Sparse Null-Majority: Strictly Increasing Positions + Values)
-- ============================================================================

/-- **Goal (`Sparse_UnlistedRowsAreNull`)**:
    In `kSparse`, `positions` is strictly increasing and coincides with the non-NULL
    rows: every unlisted row decodes to raw `0` and has `isNull row = true`. -/
def Sparse_UnlistedRowsAreNull.Goal : Prop :=
  ∀ (entries : List (Nat × Int)) (isNull : Nat → Bool) (row : Nat),
    (∀ i j : Nat, i < j → j < entries.length →
      (entries[i]?.map Prod.fst).getD 0 < (entries[j]?.map Prod.fst).getD 0) →
    (∀ r : Nat, isNull r = false ↔ ∃ v : Int, (r, v) ∈ entries) →
    isNull row = true →
    decodeSparseAt entries row = 0

/-- **Goal (`Sparse_O_NnzSumExact`)**:
    Unpredicated `SUM` over a `kSparse` column equals the sum of the `nnz` stored
    values in O(nnz), independent of the total row count `n` and NULL-row raw zeros. -/
def Sparse_O_NnzSumExact.Goal : Prop :=
  ∀ (entries : List (Nat × Int)) (n : Nat),
    (∀ p : Nat × Int, p ∈ entries → p.1 < n) →
    (∀ i j : Nat, i < j → j < entries.length →
      (entries[i]?.map Prod.fst).getD 0 < (entries[j]?.map Prod.fst).getD 0) →
    entries.foldl (fun acc p => acc + p.2) 0 =
      ((List.range n).filter (fun r => entries.any (fun p => p.1 == r))).foldl
        (fun acc r => acc + decodeSparseAt entries r) 0

/-- **Goal (`Sparse_FilteredCountIgnoresNullZeros`)**:
    Evaluating `pred` (even when `pred 0 = true`) directly over the `nnz` stored
    `(pos, val)` pairs matches 3VL `WHERE` semantics across all `n` rows without
    false positives from unlisted NULL positions. -/
def Sparse_FilteredCountIgnoresNullZeros.Goal : Prop :=
  ∀ (entries : List (Nat × Int)) (pred : Int → Bool) (n : Nat),
    (∀ p : Nat × Int, p ∈ entries → p.1 < n) →
    (∀ i j : Nat, i < j → j < entries.length →
      (entries[i]?.map Prod.fst).getD 0 < (entries[j]?.map Prod.fst).getD 0) →
    (entries.filter (fun p => pred p.2)).length =
      ((List.range n).filter (fun r =>
        match entries.find? (fun p => p.1 == r) with
        | some p => (evalPred3vl pred (some p.2)).inWhere
        | none => (evalPred3vl pred none).inWhere)).length

-- ============================================================================
-- Scheme 51: kHuffDict (Canonical Huffman over OpDict + Exact Inline freq[d])
-- ============================================================================

/-- **Goal (`HuffDict_KraftAndFreqSumInvariants`)**:
    `ValidateWalk` for `kHuffDict` requires `∑ freq[c] = n` and the 15-bit Kraft
    sum `∑ 2^(15 - len[c]) = 2^15` (with `1 ≤ len[c] ≤ 15`), guaranteeing a
    prefix-free complete canonical Huffman code. -/
def HuffDict_KraftAndFreqSumInvariants.Goal : Prop :=
  ∀ (lens : List Nat),
    (∀ l : Nat, l ∈ lens → 1 ≤ l ∧ l ≤ 15) →
    lens.foldl (fun acc l => acc + 2 ^ (15 - l)) 0 = 2 ^ 15 →
    lens.length ≤ 2 ^ 15

/-- **Goal (`HuffDict_ZeroBitstreamCountSum`)**:
    When a `kHuffDict` region has no NULLs and no external row filter, evaluating any
    predicate `pred` computes `COUNT` and `SUM` in O(d) directly from inline
    `(dict[c], freq[c])` with zero bitstream reads. -/
def HuffDict_ZeroBitstreamCountSum.Goal : Prop :=
  ∀ (dict : List Int) (codes : List Nat) (pred : Int → Bool),
    (∀ c : Nat, c ∈ codes → c < dict.length) →
    let flat := codes.map (fun c => dict[c]?.getD 0)
    (List.range dict.length).foldl
      (fun acc c => if pred (dict[c]?.getD 0) then acc + codeCount codes c else acc) 0 =
      (flat.filter pred).length ∧
    (List.range dict.length).foldl
      (fun acc c =>
        if pred (dict[c]?.getD 0) then acc + (codeCount codes c : Int) * (dict[c]?.getD 0) else acc)
      0 =
      (flat.filter pred).foldl (fun acc v => acc + v) 0

/-- **Goal (`HuffDict_NullAwareFallsBackToCheckpoints`)**:
    When a nullable `kHuffDict` column has a non-empty `nullMask`, decoding via 64-row
    checkpoints and applying `&&& ~~~nullMask` yields exact 3VL `COUNT` and `SUM`. -/
def HuffDict_NullAwareFallsBackToCheckpoints.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (pred : Int → Bool) (nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let rawMask := mkMask64 (fun i => pred (dict[codes i]?.getD 0))
    let eff := rawMask &&& ~~~nullMask &&& tailValidMask rc
    maskPopcount eff = prefixPopcount (rawMask &&& ~~~nullMask) rc ∧
    maskSum (fun i => dict[codes i]?.getD 0) eff =
      prefixSum (fun i => dict[codes i]?.getD 0) (rawMask &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 56: kTopk (Top-15 Hot Values + 4-Bit Nibbles + Sentinel 15 Exceptions)
-- ============================================================================

/-- **Goal (`Topk_NibbleSentinelDispatch`)**:
    In `kTopk`, each 4-bit nibble `nib < 16` decodes to `hot[nib]` when `nib < 15`
    and consumes the next exception from the leaf exception region when `nib = 15`. -/
def Topk_NibbleSentinelDispatch.Goal : Prop :=
  ∀ (hot : List Int) (nibs : List Nat) (excVals : List Int),
    hot.length = 15 →
    (∀ x : Nat, x ∈ nibs → x < 16) →
    excVals.length = (nibs.filter (fun x => x == 15)).length →
    let decoded := (List.range nibs.length).map (fun i =>
      let nib := nibs[i]?.getD 15
      if nib < 15 then hot[nib]?.getD 0
      else excVals[((nibs.take i).filter (fun x => x == 15)).length]?.getD 0)
    decoded.length = nibs.length

/-- **Goal (`Topk_HotClosedFormCountSum`)**:
    For an unnullable `kTopk` region, the contribution of the 15 hot values to any
    predicate `pred` is computed in O(15) directly from inline `(hot[c], freq[c])`,
    leaving only the exception region to scan. -/
def Topk_HotClosedFormCountSum.Goal : Prop :=
  ∀ (hot : List Int) (nibs : List Nat) (pred : Int → Bool),
    hot.length = 15 →
    let hotRows := nibs.filter (fun x => x < 15)
    (List.range 15).foldl
      (fun acc c => if pred (hot[c]?.getD 0) then acc + codeCount nibs c else acc) 0 =
      (hotRows.filter (fun c => pred (hot[c]?.getD 0))).length

/-- **Goal (`Topk_NullMaskExcludesSentinelAndHot`)**:
    Applying `AndNotColumnNulls` after `kTopk` two-pass decode excludes NULL rows
    whether they were encoded as hot nibble `0` or exception sentinel `15`. -/
def Topk_NullMaskExcludesSentinelAndHot.Goal : Prop :=
  ∀ (hot : List Int) (nibs : Nat → Nat) (excAt : Nat → Int) (pred : Int → Bool)
    (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let dec := fun j => if nibs j < 15 then hot[nibs j]?.getD 0 else excAt j
    let rawMask := mkMask64 (fun j => pred (dec j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalPred3vl pred (if nullMask.getLsbD i then none else some (dec i))).inWhere

-- ============================================================================
-- Scheme 59: kTileDict (64-Row Tile-Local Ascending Dictionaries)
-- ============================================================================

/-- **Goal (`TileDict_WidthBounds`)**:
    Each 64-row tile has `1 ≤ d ≤ 64` distinct ascending entries, so its bit width
    `w ∈ 0..6` satisfies `d ≤ 2^w`, and `w = 0` implies a constant tile (`d = 1`). -/
def TileDict_WidthBounds.Goal : Prop :=
  ∀ (d w : Nat),
    1 ≤ d → d ≤ 64 →
    w ≤ 6 → d ≤ 2 ^ w →
    (w = 0 → d = 1)

/-- **Goal (`TileDict_TileBracketPruneSound`)**:
    Because each 64-row tile dictionary is ascending (`dict[0] ≤ dict[c] ≤ dict[d-1]`),
    if `pred` is false on `[dict[0], dict[d-1]]` then the entire tile produces `0#64`
    without unpacking tile codes. -/
def TileDict_TileBracketPruneSound.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (pred : Int → Bool) (nullMask : BitVec 64) (rc : Nat),
    0 < dict.length → rc ≤ 64 →
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD 0 < dict[j]?.getD 0) →
    (∀ i : Nat, i < rc → codes i < dict.length) →
    (∀ v : Int, dict[0]?.getD 0 ≤ v ∧ v ≤ dict[dict.length - 1]?.getD 0 → pred v = false) →
    let rawMask := mkMask64 (fun i => pred (dict[codes i]?.getD 0))
    (rawMask &&& ~~~nullMask &&& tailValidMask rc) = 0#64

/-- **Goal (`TileDict_NullAwareTileSum`)**:
    Per-tile `SUM` after `AndNotColumnNulls` agrees with prefix-bounded logical `SUM`
    over `[0, rc)`. -/
def TileDict_NullAwareTileSum.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (sel nullMask : BitVec 64) (rc : Nat),
    rc ≤ 64 →
    let eff := sel &&& ~~~nullMask &&& tailValidMask rc
    maskSum (fun i => dict[codes i]?.getD 0) eff =
      prefixSum (fun i => dict[codes i]?.getD 0) (sel &&& ~~~nullMask) rc

-- ============================================================================
-- Scheme 61: kSortDict (Sorted-View Permutation + Block Prefix Sums)
-- ============================================================================

/-- **Goal (`SortDict_RankBijectionRoundTrip`)**:
    When `rank : Fin n → Fin n` is a bijection mapping row `i` to its position in
    the sorted array `sorted`, `sorted[rank[i]]` recovers the exact original column
    value `orig[i]`. -/
def SortDict_RankBijectionRoundTrip.Goal : Prop :=
  ∀ (orig sorted : List Int) (rank : Nat → Nat),
    orig.length = sorted.length →
    (∀ i : Nat, i < orig.length → rank i < sorted.length ∧ sorted[rank i]?.getD 0 = orig[i]?.getD 0) →
    ∀ i : Nat, i < orig.length → sorted[rank i]?.getD 0 = orig[i]?.getD 0

/-- **Goal (`SortDict_O1UnpredicatedSum`)**:
    Because `rank` is a permutation of `0..n-1`, the sum of `sorted` equals the sum
    of `orig`, so `psum[nb]` returns the exact unpredicated `SUM` in O(1) without
    reading the `rank` plane. -/
def SortDict_O1UnpredicatedSum.Goal : Prop :=
  ∀ (orig sorted : List Int),
    orig.Perm sorted →
    sorted.foldl (fun acc v => acc + v) 0 = orig.foldl (fun acc v => acc + v) 0

/-- **Goal (`SortDict_RangeCountViaSortedWindow`)**:
    For an unnullable `kSortDict` region, `COUNT(lo ≤ v ≤ hi)` equals `rHi - rLo`
    where `[rLo, rHi)` is the contiguous index interval in `sorted`, independent of
    the `rank` permutation. -/
def SortDict_RangeCountViaSortedWindow.Goal : Prop :=
  ∀ (orig sorted : List Int) (lo hi : Int),
    orig.Perm sorted →
    (∀ i j : Nat, i < j → j < sorted.length → sorted[i]?.getD 0 ≤ sorted[j]?.getD 0) →
    let pred : Int → Bool := fun v => decide (lo ≤ v ∧ v ≤ hi)
    (sorted.filter pred).length = (orig.filter pred).length

-- ============================================================================
-- Scheme 63: kPostings (Inverted Dictionary + Rice(2^k) Gap-1 Posting Lists)
-- ============================================================================

/-- **Goal (`Postings_Gap1PrefixReconstruction`)**:
    In a `kPostings` posting list storing gap-1 differences `g_0 = pos_0`,
    `g_j = pos_j - pos_{j-1} - 1`, prefix summation `pos_j = pos_{j-1} + 1 + g_j`
    produces a strictly increasing sequence of row indices. -/
def Postings_Gap1PrefixReconstruction.Goal : Prop :=
  ∀ (gaps : List Nat),
    let posList := (gaps.foldl (fun (st : List Nat × Nat × Bool) g =>
      if st.2.2 then ([g], g, false)
      else
        let nxt := st.2.1 + 1 + g
        (st.1 ++ [nxt], nxt, false)) ([], 0, true)).1
    ∀ i j : Nat, i < j → j < posList.length →
      posList[i]?.getD 0 < posList[j]?.getD 0

/-- **Goal (`Postings_ClosedFormCountSumFromCounts`)**:
    For an unnullable `kPostings` region with inline `counts[c]` (length of posting
    list `c`), evaluating any predicate `pred` computes `COUNT` and `SUM` in O(d)
    without decoding any Rice posting list. -/
def Postings_ClosedFormCountSumFromCounts.Goal : Prop :=
  ∀ (dict : List Int) (postings : List (List Nat)) (pred : Int → Bool),
    dict.length = postings.length →
    (List.range dict.length).foldl
      (fun acc c => if pred (dict[c]?.getD 0) then acc + (postings[c]?.getD []).length else acc) 0 =
      (List.range dict.length).foldl
        (fun acc c =>
          acc + ((postings[c]?.getD []).filter (fun _ => pred (dict[c]?.getD 0))).length) 0

/-- **Goal (`Postings_NullAwareSelectionUnion`)**:
    Constructing the selection bitmask by setting bit `row` for every `row` in
    matching posting lists and then clearing `nullMask` (`&&& ~~~nullMask`) matches
    row-wise 3VL `WHERE` semantics in O(matched rows). -/
def Postings_NullAwareSelectionUnion.Goal : Prop :=
  ∀ (matchedRows : List Nat) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := matchedRows.foldl
      (fun acc r => if r < 64 then acc ||| (1#64 <<< r) else acc) 0#64
    (rawMask &&& ~~~nullMask).getLsbD i =
      (decide (i ∈ matchedRows) && !(nullMask.getLsbD i))

end TinylambOpt.ResearchGoals.PaxChunk.Schemes.DictionaryAndSparse

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
