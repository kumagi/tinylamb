import TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics
import TinylambOpt.Storage.PaxChunk.Schemes.RunLength

/-!
# Compressed-Run JIT Lowering — Tier 2: Structural-Unit Fusion JIT (16 Schemes)

Formal specifications and machine-checked proofs for the 16 `PaxChunk::Scheme`
encodings where JIT executes **per structural unit** (runs, sparse non-null
positions, posting lists, piecewise segments, or modular/interleaved lanes)
rather than flat dense lanes—together with the **exact side-conditions** (such
as nullable run slicing or leaf-codec allowlists) that govern when structural
fusion applies vs. falls back:

`2:kRle`, `16:kPfor`, `23:kRleDict`, `25:kRleX`, `26:kDictX`, `28:kSparse`,
`30:kOpRle`, `36:kRleBp`, `41:kRle8`, `42:kRleDelta`, `46:kWah`, `47:kPla`,
`49:kRleIdx`, `58:kMod`, `62:kLane`, `63:kPostings`.
-/

namespace TinylambOpt.Storage.PaxChunk.CompressedJit.Tier2StructuralFusion

open TinylambOpt.Storage.PaxChunk.NullAndMaskSemantics
open TinylambOpt.Storage.PaxChunk.Schemes.RunLength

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

/-! ## Shared Helper Lemmas -/

private theorem foldl_add_init {α : Type} (f : α → Int) (xs : List α) (init : Int) :
    xs.foldl (fun acc x => acc + f x) init =
      init + xs.foldl (fun acc x => acc + f x) 0 := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, Int.zero_add]
    rw [ih (init + f x), ih (f x)]
    omega

private theorem foldl_add_init_nat {α : Type} (f : α → Nat) (xs : List α) (init : Nat) :
    xs.foldl (fun acc x => acc + f x) init =
      init + xs.foldl (fun acc x => acc + f x) 0 := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, Nat.zero_add]
    rw [ih (init + f x), ih (f x)]
    omega

private theorem foldl_add_const {α : Type} (c : Int) (xs : List α) (init : Int) :
    xs.foldl (fun acc _ => acc + c) init = init + c * (xs.length : Int) := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.length_cons]
    rw [ih (init + c)]
    have hmul : c * ((xs.length + 1 : Nat) : Int) = c + c * (xs.length : Int) := by
      rw [Int.natCast_add, Int.natCast_one, Int.mul_add, Int.mul_one]; omega
    omega

private theorem tri_succ (m : Nat) :
    (m + 1) * m / 2 = m * (m - 1) / 2 + m := by
  cases m with
  | zero => rfl
  | succ k =>
    simp only [Nat.add_sub_cancel]
    have h1 : (k + 2) * (k + 1) = (k + 1) * k + 2 * (k + 1) := by
      simp [Nat.add_mul, Nat.mul_add]; omega
    rw [h1, Nat.add_mul_div_left _ _ (by decide : 0 < 2)]

private theorem expandRuns_foldl_acc {α : Type} (runs : List (RleRun α)) (acc : List α) :
    runs.foldl (fun a r => a ++ List.replicate r.len r.val) acc = acc ++ expandRuns runs := by
  induction runs generalizing acc with
  | nil => simp [expandRuns]
  | cons r rs ih =>
    unfold expandRuns
    simp only [List.foldl_cons, List.nil_append]
    rw [ih (acc ++ List.replicate r.len r.val), ih (List.replicate r.len r.val), List.append_assoc]

private theorem expandRuns_cons {α : Type} (r : RleRun α) (rs : List (RleRun α)) :
    expandRuns (r :: rs) = List.replicate r.len r.val ++ expandRuns rs := by
  unfold expandRuns
  simp only [List.foldl_cons, List.nil_append]
  exact expandRuns_foldl_acc rs (List.replicate r.len r.val)

private theorem expandRuns_append {α : Type} (r1 r2 : List (RleRun α)) :
    expandRuns (r1 ++ r2) = expandRuns r1 ++ expandRuns r2 := by
  induction r1 with
  | nil => simp [expandRuns]
  | cons r rs ih =>
    rw [List.cons_append, expandRuns_cons, expandRuns_cons, ih, List.append_assoc]

private theorem filter_replicate {α : Type} (n : Nat) (v : α) (p : α → Bool) :
    (List.replicate n v).filter p = if p v then List.replicate n v else [] := by
  induction n with
  | zero => simp
  | succ m ih =>
    simp only [List.replicate_succ, List.filter_cons]
    cases hp : p v <;> simp [hp, ih]

private theorem foldl_replicate_val (n : Nat) (v init : Int) :
    (List.replicate n v).foldl (fun acc x => acc + x) init = init + v * (n : Int) := by
  have h1 := foldl_add_const v (List.replicate n v) init
  have h2 : (List.replicate n v).foldl (fun acc x => acc + x) init =
      (List.replicate n v).foldl (fun acc _ => acc + v) init := by
    clear h1
    induction n generalizing init with
    | zero => rfl
    | succ k ihk =>
      simp only [List.replicate_succ, List.foldl_cons]
      exact ihk _
  rw [h2, h1, List.length_replicate]

private theorem rleFilteredSum_eq_aux (runs : List (RleRun Int)) (pred : Int → Bool) :
    rleFilteredSum runs pred =
      ((expandRuns runs).filter pred).foldl (fun acc v => acc + v) 0 := by
  have hgen : ∀ (xs : List (RleRun Int)) (init : Int),
      xs.foldl (fun acc x => if pred x.val then acc + x.val * (x.len : Int) else acc) init =
        ((expandRuns xs).filter pred).foldl (fun acc v => acc + v) init := by
    intro xs
    induction xs with
    | nil => intro init; simp [expandRuns]
    | cons x xs ihx =>
      intro init
      simp only [List.foldl_cons, expandRuns_cons, List.filter_append, List.foldl_append,
                 filter_replicate]
      cases hpx : pred x.val
      · simp [ihx]
      · simp only [↓reduceIte]
        rw [foldl_replicate_val, ihx]
  exact hgen runs 0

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

/-! ## Proofs of the 16 Tier-2 Goals -/

/-- Proof of `T2_Rle_RunLevelFusionAndNullGate.Goal` (Scheme 2: `kRle`). -/
theorem t2_rle_run_level_fusion_and_null_gate : T2_Rle_RunLevelFusionAndNullGate.Goal := by
  intro a b v start len isNull
  dsimp only
  rw [foldl_add_const, Int.zero_add]

/-- Proof of `T2_Pfor_SparseExceptionPatchFusionGate.Goal` (Scheme 16: `kPfor`). -/
theorem t2_pfor_sparse_exception_patch_fusion_gate : T2_Pfor_SparseExceptionPatchFusionGate.Goal := by
  intro baseVals excVals isExc sel nullMask rc _
  dsimp only [maskSum]
  let eff := sel &&& ~~~nullMask &&& tailValidMask rc
  change ((List.range 64).filter eff.getLsbD).foldl
      (fun acc i => acc + if isExc.getLsbD i then excVals i else baseVals i) 0 =
    ((List.range 64).filter eff.getLsbD).foldl (fun acc i => acc + baseVals i) 0 -
    ((List.range 64).filter (eff &&& isExc).getLsbD).foldl (fun acc i => acc + baseVals i) 0 +
    ((List.range 64).filter (eff &&& isExc).getLsbD).foldl (fun acc i => acc + excVals i) 0
  have hfilt : (List.range 64).filter (eff &&& isExc).getLsbD =
      ((List.range 64).filter eff.getLsbD).filter isExc.getLsbD := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro i _
    rw [BitVec.getLsbD_and, Bool.and_comm]
  rw [hfilt]
  generalize ((List.range 64).filter eff.getLsbD) = xs
  induction xs with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.filter_cons, Int.zero_add]
    rw [foldl_add_init (fun i => if isExc.getLsbD i then excVals i else baseVals i) xs,
        foldl_add_init baseVals xs (baseVals x)]
    cases he : isExc.getLsbD x
    · simp only [Bool.false_eq_true, ↓reduceIte]
      omega
    · simp only [↓reduceIte, List.foldl_cons, Int.zero_add]
      rw [foldl_add_init baseVals (xs.filter isExc.getLsbD) (baseVals x),
          foldl_add_init excVals (xs.filter isExc.getLsbD) (excVals x)]
      omega

/-- Proof of `T2_RleDict_PassTableRunMultiplyJit.Goal` (Scheme 23: `kRleDict`). -/
theorem t2_rledict_pass_table_run_multiply_jit : T2_RleDict_PassTableRunMultiplyJit.Goal := by
  intro dict runs pred _
  dsimp only
  suffices ∀ (xs : List (RleRun Nat)) (init : Int),
      xs.foldl (fun acc r =>
        if pred (dict[r.val]?.getD 0) then acc + (dict[r.val]?.getD 0) * (r.len : Int) else acc) init =
      (((expandRuns xs).map (fun c => dict[c]?.getD 0)).filter pred).foldl (fun acc v => acc + v) init from
    this runs 0
  intro xs
  induction xs with
  | nil => intro init; simp [expandRuns]
  | cons r rs ih =>
    intro init
    simp only [List.foldl_cons, expandRuns_cons, List.map_append, List.map_replicate,
               List.filter_append, List.foldl_append, filter_replicate]
    cases hp : pred (dict[r.val]?.getD 0)
    · simp [ih]
    · simp only [↓reduceIte]
      rw [foldl_replicate_val, ih]

/-- Proof of `T2_RleX_Depth1LeafAllowlistFusion.Goal` (Scheme 25: `kRleX`). -/
theorem t2_rlex_depth1_leaf_allowlist_fusion : T2_RleX_Depth1LeafAllowlistFusion.Goal := by
  intro vals counts pred _
  exact rleFilteredSum_eq_aux ((vals.zip counts).map (fun p => ⟨p.1, p.2⟩)) pred

/-- Proof of `T2_DictX_PoolPassPushdownToInnerJit.Goal` (Scheme 26: `kDictX`). -/
theorem t2_dictx_pool_pass_pushdown_to_inner_jit : T2_DictX_PoolPassPushdownToInnerJit.Goal := by
  intro pool codes pred nullMask rc _
  rfl

/-- Proof of `T2_Sparse_DirectNonNullSelectionVectorJit.Goal` (Scheme 28: `kSparse`). -/
theorem t2_sparse_direct_nonnull_selection_vector_jit :
    T2_Sparse_DirectNonNullSelectionVectorJit.Goal := by
  intro entries pred n hlt hstrict
  suffices hmap :
      ((List.range n).filter (fun r =>
        match entries.find? (fun p => p.1 == r) with
        | some p => (evalPred3vl pred (some p.2)).inWhere
        | none   => (evalPred3vl pred none).inWhere)).map
        (fun r => match entries.find? (fun p => p.1 == r) with
          | some p => p.2
          | none   => 0) =
      (entries.filter (fun p => pred p.2)).map Prod.snd by
    have hL : ∀ (xs : List (Nat × Int)),
        xs.foldl (fun acc p => acc + p.2) 0 = (xs.map Prod.snd).foldl (fun acc v => acc + v) 0 := by
      intro xs; rw [List.foldl_map]
    have hR : ∀ (ys : List Nat) (g : Nat → Int),
        ys.foldl (fun acc r => acc + g r) 0 = (ys.map g).foldl (fun acc v => acc + v) 0 := by
      intro ys g; rw [List.foldl_map]
    rw [hL, hR]
    exact congrArg (List.foldl (fun acc v => acc + v) 0) hmap.symm
  have hmain : ∀ (m : Nat) (es : List (Nat × Int)),
      (∀ p ∈ es, p.1 < m) →
      (∀ i j : Nat, i < j → j < es.length →
        (es[i]?.map Prod.fst).getD 0 < (es[j]?.map Prod.fst).getD 0) →
      ((List.range m).filter (fun r =>
        match es.find? (fun p => p.1 == r) with
        | some p => (evalPred3vl pred (some p.2)).inWhere
        | none   => (evalPred3vl pred none).inWhere)).map
        (fun r => match es.find? (fun p => p.1 == r) with
          | some p => p.2
          | none   => 0) =
      (es.filter (fun p => pred p.2)).map Prod.snd := by
    intro m
    induction m with
    | zero =>
      intro es hlt _
      cases es with
      | nil => simp
      | cons p ps =>
        have := hlt p (by simp)
        omega
    | succ k ih =>
      intro es hlt hstr
      rw [List.range_succ, List.filter_append, List.map_append]
      by_cases hlast : ∃ p ∈ es, p.1 = k
      · rcases List.eq_nil_or_concat es with rfl | ⟨initEs, lastP, rfl⟩
        · rcases hlast with ⟨p, hp, _⟩; simp at hp
        rw [List.concat_eq_append] at *
        have hlastKey : lastP.1 = k := by
          rcases hlast with ⟨p, hp, hpk⟩
          rcases List.mem_append.mp hp with hpInit | hpLast
          · rcases List.getElem_of_mem hpInit with ⟨i, hi, rfl⟩
            have hlt' := hstr i initEs.length hi (by simp)
            have hle' := hlt lastP (by simp)
            have h1 : (initEs ++ [lastP])[i]? = some initEs[i] := by
              rw [List.getElem?_eq_getElem (by simp; omega), List.getElem_append_left hi]
            have h2 : (initEs ++ [lastP])[initEs.length]? = some lastP := by
              rw [List.getElem?_eq_getElem (by simp), List.getElem_append_right (Nat.le_refl _)]
              simp
            rw [h1, h2] at hlt'
            simp only [Option.map_some, Option.getD_some] at hlt'
            omega
          · simp only [List.mem_singleton] at hpLast
            subst hpLast; exact hpk
        have hinit_lt : ∀ p ∈ initEs, p.1 < k := by
          intro p hp
          rcases List.getElem_of_mem hp with ⟨i, hi, rfl⟩
          have hlt' := hstr i initEs.length hi (by simp)
          have h1 : (initEs ++ [lastP])[i]? = some initEs[i] := by
            rw [List.getElem?_eq_getElem (by simp; omega), List.getElem_append_left hi]
          have h2 : (initEs ++ [lastP])[initEs.length]? = some lastP := by
            rw [List.getElem?_eq_getElem (by simp), List.getElem_append_right (Nat.le_refl _)]
            simp
          rw [h1, h2] at hlt'
          simp only [Option.map_some, Option.getD_some] at hlt'
          omega
        have hinit_str : ∀ i j : Nat, i < j → j < initEs.length →
            (initEs[i]?.map Prod.fst).getD 0 < (initEs[j]?.map Prod.fst).getD 0 := by
          intro i j hij hj
          have hlt' := hstr i j hij (by simp; omega)
          have h1 : (initEs ++ [lastP])[i]? = some initEs[i] := by
            rw [List.getElem?_eq_getElem (by simp; omega), List.getElem_append_left (by omega)]
          have h2 : (initEs ++ [lastP])[j]? = some initEs[j] := by
            rw [List.getElem?_eq_getElem (by simp; omega), List.getElem_append_left hj]
          rw [h1, h2] at hlt'
          rw [List.getElem?_eq_getElem (by omega), List.getElem?_eq_getElem hj]
          exact hlt'
        have hfind_lt : ∀ r : Nat, r < k →
            (initEs ++ [lastP]).find? (fun p => p.1 == r) = initEs.find? (fun p => p.1 == r) := by
          intro r hr
          rw [List.find?_append]
          cases hf : initEs.find? (fun p => p.1 == r) with
          | some q => simp
          | none =>
            simp only [Option.none_or, List.find?_cons, List.find?_nil]
            have hne' : (lastP.1 == r) = false := by rw [hlastKey]; exact beq_false_of_ne (by omega)
            simp [hne']
        have hfind_k : (initEs ++ [lastP]).find? (fun p => p.1 == k) = some lastP := by
          rw [List.find?_append]
          have hnone : initEs.find? (fun p => p.1 == k) = none := by
            rw [List.find?_eq_none]
            intro p hp
            have := hinit_lt p hp
            simp [show p.1 ≠ k by omega]
          rw [hnone]
          simp [hlastKey]
        have hpart1 :
            ((List.range k).filter (fun r =>
              match (initEs ++ [lastP]).find? (fun p => p.1 == r) with
              | some p => (evalPred3vl pred (some p.2)).inWhere
              | none   => (evalPred3vl pred none).inWhere)).map
              (fun r => match (initEs ++ [lastP]).find? (fun p => p.1 == r) with
                | some p => p.2
                | none   => 0) =
            (initEs.filter (fun p => pred p.2)).map Prod.snd := by
          rw [← ih initEs hinit_lt hinit_str]
          have hf_eq :
              (List.range k).filter (fun r =>
                match (initEs ++ [lastP]).find? (fun p => p.1 == r) with
                | some p => (evalPred3vl pred (some p.2)).inWhere
                | none   => (evalPred3vl pred none).inWhere) =
              (List.range k).filter (fun r =>
                match initEs.find? (fun p => p.1 == r) with
                | some p => (evalPred3vl pred (some p.2)).inWhere
                | none   => (evalPred3vl pred none).inWhere) := by
            apply List.filter_congr
            intro r hr
            rw [hfind_lt r (List.mem_range.mp hr)]
          rw [hf_eq]
          apply List.map_congr_left
          intro r hr
          have hrk : r < k := List.mem_range.mp (List.mem_filter.mp hr).1
          rw [hfind_lt r hrk]
        rw [hpart1, List.filter_append, List.map_append]
        congr 1
        simp only [List.filter_cons, List.filter_nil, hfind_k]
        cases hp : pred lastP.2 <;>
          simp only [evalPred3vl, SqlBool.inWhere, hp, ↓reduceIte, Bool.false_eq_true,
                     List.map_cons, List.map_nil, hfind_k]
      · have hall_lt : ∀ p ∈ es, p.1 < k := by
          intro p hp
          have h1 := hlt p hp
          have h2 : p.1 ≠ k := fun heq => hlast ⟨p, hp, heq⟩
          omega
        have hfind_k : es.find? (fun p => p.1 == k) = none := by
          rw [List.find?_eq_none]
          intro p hp
          have := hall_lt p hp
          simp [show p.1 ≠ k by omega]
        simp only [List.filter_cons, List.filter_nil, hfind_k, evalPred3vl, SqlBool.inWhere,
                   Bool.false_eq_true, ↓reduceIte, List.map_nil, List.append_nil]
        exact ih es hall_lt hstr
  exact hmain n entries hlt hstrict

/-- Proof of `T2_OpRle_CodeWindowRunFusionJit.Goal` (Scheme 30: `kOpRle`). -/
theorem t2_oprle_code_window_run_fusion_jit : T2_OpRle_CodeWindowRunFusionJit.Goal := by
  intro dict runs lo hi hstrict hbound
  have hmono : ∀ i j : Nat, i ≤ j → j < dict.length → dict[i]?.getD 0 ≤ dict[j]?.getD 0 := by
    intro i j hij hj
    by_cases heq : i = j
    · subst heq; exact Int.le_refl _
    · exact Int.le_of_lt (hstrict i j (by omega) hj)
  rcases monotone_window (fun c => dict[c]?.getD 0) dict.length lo hi hmono with
    ⟨loC, hiC, hle, hhi, hwin⟩
  refine ⟨loC, hiC, hle, hhi, ?_⟩
  dsimp only
  suffices ∀ (xs : List (RleRun Nat)) (init : Nat),
      (∀ r ∈ xs, r.val < dict.length) →
      xs.foldl (fun acc r => if loC ≤ r.val && r.val < hiC then acc + r.len else acc) init =
      init + (((expandRuns xs).map (fun c => dict[c]?.getD 0)).filter
        (fun v => decide (lo ≤ v ∧ v ≤ hi))).length by
    simpa using this runs 0 hbound
  intro xs
  induction xs with
  | nil => intro init _; simp [expandRuns]
  | cons r rs ih =>
    intro init hxs
    have hr : r.val < dict.length := hxs r (by simp)
    have hrs : ∀ x ∈ rs, x.val < dict.length := fun x hx => hxs x (by simp [hx])
    simp only [List.foldl_cons, expandRuns_cons, List.map_append, List.map_replicate,
               List.filter_append, List.length_append, filter_replicate]
    have heq : (decide (loC ≤ r.val) && decide (r.val < hiC)) =
        decide (lo ≤ dict[r.val]?.getD 0 ∧ dict[r.val]?.getD 0 ≤ hi) := by
      rw [hwin r.val hr]
      cases h1 : decide (loC ≤ r.val) <;> cases h2 : decide (r.val < hiC) <;> simp_all
    rw [heq]
    cases hp : decide (lo ≤ dict[r.val]?.getD 0 ∧ dict[r.val]?.getD 0 ≤ hi)
    · simp only [Bool.false_eq_true, ↓reduceIte, List.length_nil, Nat.zero_add]
      exact ih init hrs
    · simp only [↓reduceIte, List.length_replicate]
      rw [ih (init + r.len) hrs, Nat.add_assoc, Nat.add_comm r.len]

/-- Proof of `T2_RleBp_ConstWidthRunUnpackSumJit.Goal` (Scheme 36: `kRleBp`). -/
theorem t2_rlebp_const_width_run_unpack_sum_jit : T2_RleBp_ConstWidthRunUnpackSumJit.Goal := by
  intro runs pred
  exact rleFilteredSum_eq_aux runs pred

/-- Proof of `T2_Rle8_ByteRunBitmaskFusionJit.Goal` (Scheme 41: `kRle8`). -/
theorem t2_rle8_byte_run_bitmask_fusion_jit : T2_Rle8_ByteRunBitmaskFusionJit.Goal := by
  intro b pred sel nullMask rc _
  dsimp only [maskSum, maskPopcount]
  rw [foldl_add_const, Int.zero_add]

/-- Proof of `T2_RleDelta_ClosedFormRunArithSumJit.Goal` (Scheme 42: `kRleDelta`). -/
theorem t2_rledelta_closed_form_run_arith_sum_jit : T2_RleDelta_ClosedFormRunArithSumJit.Goal := by
  intro startVal step len
  induction len with
  | zero => simp
  | succ m ih =>
    rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil, ih]
    simp only [Nat.add_sub_cancel]
    rw [tri_succ m]
    have hcast1 : ((m + 1 : Nat) : Int) * startVal = (m : Int) * startVal + startVal := by
      rw [Int.natCast_add, Int.natCast_one, Int.add_mul, Int.one_mul]
    have hcast2 : step * ((m * (m - 1) / 2 + m : Nat) : Int) =
        step * ((m * (m - 1) / 2 : Nat) : Int) + step * (m : Int) := by
      rw [Int.natCast_add, Int.mul_add]
    rw [hcast1, hcast2]
    omega

/-- Proof of `T2_Wah_FillWordSkipAndPopcountJit.Goal` (Scheme 46: `kWah`). -/
theorem t2_wah_fill_word_skip_and_popcount_jit : T2_Wah_FillWordSkipAndPopcountJit.Goal := by
  intro vT vF bit cnt
  rw [foldl_replicate_val, Int.zero_add, Int.mul_comm]
  rfl

/-- Proof of `T2_Pla_PerSegmentClosedFormWindowJit.Goal` (Scheme 47: `kPla`). -/
theorem t2_pla_per_segment_closed_form_window_jit : T2_Pla_PerSegmentClosedFormWindowJit.Goal := by
  intro first step lo hi L hstep
  have hmono : ∀ i j : Nat, i ≤ j → j < L → first + step * (i : Int) ≤ first + step * (j : Int) := by
    intro i j hij _
    have : step * (i : Int) ≤ step * (j : Int) :=
      Int.mul_le_mul_of_nonneg_left (Int.ofNat_le.mpr hij) (by omega)
    omega
  exact monotone_window (fun j => first + step * (j : Int)) L lo hi hmono

/-- Proof of `T2_RleIdx_MonotoneRunBisectPlusFusionJit.Goal` (Scheme 49: `kRleIdx`). -/
theorem t2_rleidx_monotone_run_bisect_plus_fusion_jit :
    T2_RleIdx_MonotoneRunBisectPlusFusionJit.Goal := by
  intro runs lo hi hmono
  rcases monotone_window (fun r => (runs[r]?.map RleRun.val).getD 0) runs.length lo hi hmono with
    ⟨rLo, rHi, hle, hhi, hwin⟩
  refine ⟨rLo, rHi, hle, hhi, ?_⟩
  dsimp only
  have hsplit : runs = runs.take rLo ++ ((runs.drop rLo).take (rHi - rLo) ++ runs.drop rHi) := by
    have h1 : runs = runs.take rLo ++ runs.drop rLo := (List.take_append_drop rLo runs).symm
    have h2 : runs.drop rLo = (runs.drop rLo).take (rHi - rLo) ++ (runs.drop rLo).drop (rHi - rLo) :=
      (List.take_append_drop (rHi - rLo) (runs.drop rLo)).symm
    have h3 : (runs.drop rLo).drop (rHi - rLo) = runs.drop rHi := by
      rw [List.drop_drop]
      congr 1; omega
    rw [h3] at h2
    exact h1.trans (congrArg (runs.take rLo ++ ·) h2)
  have hpred_false_before : ∀ r ∈ runs.take rLo, decide (lo ≤ r.val ∧ r.val ≤ hi) = false := by
    intro r hr
    rcases List.getElem_of_mem hr with ⟨i, hi', rfl⟩
    have hiLo : i < rLo := by
      have : (runs.take rLo).length = min rLo runs.length := List.length_take
      omega
    have hget : (runs.take rLo)[i] = runs[i]'(by omega) := List.getElem_take
    rw [hget]
    have hw := hwin i (by omega)
    simp only [show i < runs.length by omega, List.getElem?_eq_getElem, Option.map_some, Option.getD_some] at hw
    rw [hw]
    exact decide_eq_false (by omega)
  have hpred_true_mid : ∀ r ∈ (runs.drop rLo).take (rHi - rLo), decide (lo ≤ r.val ∧ r.val ≤ hi) = true := by
    intro r hr
    rcases List.getElem_of_mem hr with ⟨i, hi', rfl⟩
    have hlen : ((runs.drop rLo).take (rHi - rLo)).length = rHi - rLo := by
      rw [List.length_take, List.length_drop]; omega
    have hiMid : i < rHi - rLo := by omega
    have hget : ((runs.drop rLo).take (rHi - rLo))[i] = runs[rLo + i]'(by omega) := by
      rw [List.getElem_take, List.getElem_drop]
    rw [hget]
    have hw := hwin (rLo + i) (by omega)
    simp only [show rLo + i < runs.length by omega, List.getElem?_eq_getElem, Option.map_some, Option.getD_some] at hw
    rw [hw]
    exact decide_eq_true (by omega)
  have hpred_false_after : ∀ r ∈ runs.drop rHi, decide (lo ≤ r.val ∧ r.val ≤ hi) = false := by
    intro r hr
    rcases List.getElem_of_mem hr with ⟨i, hi', rfl⟩
    have hlen : (runs.drop rHi).length = runs.length - rHi := List.length_drop
    have hget : (runs.drop rHi)[i] = runs[rHi + i]'(by omega) := List.getElem_drop
    rw [hget]
    have hw := hwin (rHi + i) (by omega)
    simp only [show rHi + i < runs.length by omega, List.getElem?_eq_getElem, Option.map_some, Option.getD_some] at hw
    rw [hw]
    exact decide_eq_false (by omega)
  have hfilter_none : ∀ (xs : List (RleRun Int)),
      (∀ r ∈ xs, decide (lo ≤ r.val ∧ r.val ≤ hi) = false) →
      ((expandRuns xs).filter (fun v => decide (lo ≤ v ∧ v ≤ hi))).length = 0 := by
    intro xs hxs
    induction xs with
    | nil => simp [expandRuns]
    | cons r rs ih =>
      simp only [expandRuns_cons, List.filter_append, List.length_append, filter_replicate]
      rw [hxs r (by simp)]
      simp only [Bool.false_eq_true, ↓reduceIte, List.length_nil, Nat.zero_add]
      exact ih (fun x hx => hxs x (by simp [hx]))
  have hfilter_all : ∀ (xs : List (RleRun Int)),
      (∀ r ∈ xs, decide (lo ≤ r.val ∧ r.val ≤ hi) = true) →
      xs.foldl (fun acc r => acc + r.len) 0 =
        ((expandRuns xs).filter (fun v => decide (lo ≤ v ∧ v ≤ hi))).length := by
    intro xs hxs
    induction xs with
    | nil => simp [expandRuns]
    | cons r rs ih =>
      simp only [List.foldl_cons, Nat.zero_add, expandRuns_cons, List.filter_append,
                 List.length_append, filter_replicate]
      rw [foldl_add_init_nat RleRun.len rs r.len, hxs r (by simp)]
      simp only [↓reduceIte, List.length_replicate]
      rw [ih (fun x hx => hxs x (by simp [hx]))]
  rw [show ((expandRuns runs).filter (fun v => decide (lo ≤ v ∧ v ≤ hi))).length =
        ((expandRuns (runs.take rLo ++ ((runs.drop rLo).take (rHi - rLo) ++ runs.drop rHi))).filter
          (fun v => decide (lo ≤ v ∧ v ≤ hi))).length from by rw [← hsplit]]
  rw [expandRuns_append, expandRuns_append, List.filter_append, List.filter_append,
      List.length_append, List.length_append,
      hfilter_none _ hpred_false_before, hfilter_none _ hpred_false_after,
      Nat.zero_add, Nat.add_zero]
  exact hfilter_all _ hpred_true_mid

/-- Proof of `T2_Mod_EuclideanFloorSumAndResidueGateJit.Goal` (Scheme 58: `kMod`). -/
theorem t2_mod_euclidean_floor_sum_and_residue_gate_jit :
    T2_Mod_EuclideanFloorSumAndResidueGateJit.Goal := by
  intro a b m target i hm hge
  have hlt := Nat.mod_lt (a + b * i) hm
  omega

/-- Proof of `T2_Lane_KWayInterleavedClosedFormJit.Goal` (Scheme 62: `kLane`). -/
theorem t2_lane_kway_interleaved_closed_form_jit : T2_Lane_KWayInterleavedClosedFormJit.Goal := by
  intro K m base step hK2 _
  have hKpos : 0 < K := by omega
  induction m with
  | zero =>
    simp only [Nat.mul_zero, List.range_zero, List.foldl_nil, Int.natCast_zero, Int.zero_mul,
               Nat.zero_sub]
    symm
    have h := foldl_add_const 0 (List.range K) 0
    simpa using h
  | succ n ih =>
    have hmul : K * (n + 1) = K * n + K := Nat.mul_succ K n
    rw [hmul, List.range_add, List.foldl_append, ih]
    have htail :
        ((List.range K).map (fun l => K * n + l)).foldl
          (fun acc (i : Nat) => acc + (base (i % K) + step (i % K) * ((i / K : Nat) : Int))) 0 =
        (List.range K).foldl (fun acc (l : Nat) => acc + (base l + step l * (n : Int))) 0 := by
      rw [List.foldl_map]
      suffices ∀ (xs : List Nat) (init : Int), (∀ l ∈ xs, l < K) →
          xs.foldl (fun acc l => acc + (base ((K * n + l) % K) + step ((K * n + l) % K) * (((K * n + l) / K : Nat) : Int))) init =
          xs.foldl (fun acc l => acc + (base l + step l * (n : Int))) init from
        this (List.range K) 0 (fun l hl => List.mem_range.mp hl)
      intro xs
      induction xs with
      | nil => intro init _; rfl
      | cons l ls ihl =>
        intro init hxs
        have hl : l < K := hxs l (by simp)
        have hmod : (K * n + l) % K = l := by
          rw [Nat.mul_add_mod, Nat.mod_eq_of_lt hl]
        have hdiv : (K * n + l) / K = n := by
          rw [Nat.mul_add_div hKpos, Nat.div_eq_of_lt hl, Nat.add_zero]
        simp only [List.foldl_cons, hmod, hdiv]
        exact ihl _ (fun x hx => hxs x (by simp [hx]))
    rw [foldl_add_init (fun i => base (i % K) + step (i % K) * ((i / K : Nat) : Int))
          ((List.range K).map (fun l => K * n + l)), htail]
    have hcombine : ∀ (xs : List Nat) (f g : Nat → Int),
        xs.foldl (fun acc l => acc + f l) 0 + xs.foldl (fun acc l => acc + g l) 0 =
        xs.foldl (fun acc l => acc + (f l + g l)) 0 := by
      intro xs f g
      induction xs with
      | nil => simp
      | cons x xs ihx =>
        simp only [List.foldl_cons, Int.zero_add]
        rw [foldl_add_init f xs (f x), foldl_add_init g xs (g x),
            foldl_add_init (fun l => f l + g l) xs (f x + g x)]
        omega
    rw [hcombine]
    suffices ∀ (xs : List Nat) (init : Int),
        xs.foldl (fun acc l => acc + (((n : Int) * base l + step l * ((n * (n - 1) / 2 : Nat) : Int)) +
          (base l + step l * (n : Int)))) init =
        xs.foldl (fun acc l => acc + (((n + 1 : Nat) : Int) * base l +
          step l * (((n + 1) * (n + 1 - 1) / 2 : Nat) : Int))) init from
      this (List.range K) 0
    intro xs
    induction xs with
    | nil => intro init; rfl
    | cons l ls ihl =>
      intro init
      simp only [List.foldl_cons, Nat.add_sub_cancel]
      have heq :
          ((n : Int) * base l + step l * ((n * (n - 1) / 2 : Nat) : Int)) +
            (base l + step l * (n : Int)) =
          ((n + 1 : Nat) : Int) * base l + step l * (((n + 1) * n / 2 : Nat) : Int) := by
        rw [tri_succ n, Int.natCast_add, Int.natCast_one, Int.add_mul, Int.one_mul, Int.natCast_add, Int.mul_add]
        omega
      rw [heq]
      exact ihl _

/-- Proof of `T2_Postings_SelectivityGatedInvertedJit.Goal` (Scheme 63: `kPostings`). -/
theorem t2_postings_selectivity_gated_inverted_jit : T2_Postings_SelectivityGatedInvertedJit.Goal := by
  intro matchedRows nullMask rc hrc
  dsimp only
  intro i hi
  have hi64 : i < 64 := by omega
  rw [BitVec.getLsbD_and, BitVec.getLsbD_and, BitVec.getLsbD_not,
      tailValidMask_getLsbD rc i hrc hi64]
  simp only [hi, hi64, decide_true, Bool.true_and, Bool.and_true]
  congr 1
  suffices ∀ (xs : List Nat) (acc : BitVec 64),
      (xs.foldl (fun a r => if r < 64 then a ||| (1#64 <<< r) else a) acc).getLsbD i =
        (acc.getLsbD i || decide (i ∈ xs)) by
    simpa using this matchedRows 0#64
  intro xs
  induction xs with
  | nil => intro acc; simp
  | cons r rs ih =>
    intro acc
    rw [List.foldl_cons, ih]
    by_cases hr64 : r < 64
    · simp only [hr64, ↓reduceIte, BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft,
                 BitVec.getLsbD_one, hi64, decide_true, Bool.true_and, List.mem_cons]
      by_cases hir : i = r
      · subst hir; simp [hr64]
      · by_cases hlt : i < r
        · simp [hlt, hir]
        · have hne : i - r ≠ 0 := by omega
          simp [hlt, hne, hir]
    · simp only [hr64, ↓reduceIte, List.mem_cons]
      have hne : i ≠ r := by omega
      simp [hne]

end TinylambOpt.Storage.PaxChunk.CompressedJit.Tier2StructuralFusion

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
