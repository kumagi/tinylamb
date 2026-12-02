import TinylambOpt.ResearchGoals.PaxChunk.DictionaryAndLutLowering

/-!
# Proofs for `PaxChunk.DictionaryAndLutLowering`

Machine-checked proofs (zero `sorry`) of all 4 goals in
`TinylambOpt.ResearchGoals.PaxChunk.DictionaryAndLutLowering`:
1. `dict_three_way_zero_disambiguation`
2. `dictPassTable256_expand_exact`
3. `opDict_rankWindow_predicate_sound`
4. `dictCode_joinProbe_nullSafe_sound`
-/

namespace TinylambOpt.ResearchProofs.PaxChunk.DictionaryAndLutLowering

open TinylambOpt.ResearchGoals.PaxChunk.DictionaryAndLutLowering

/-! ## Helper lemmas for Goal 3.1 (Three-Way Zero Disambiguation) -/

private theorem filter_isSome_map_opt (f : Nat → Option Int) (xs : List Nat) :
    ((xs.map f).filter Option.isSome).length = (xs.filter (fun i => (f i).isSome)).length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    cases hx : f x <;> simp [hx, ih]

private theorem logicalDictRow_true (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64)
    (x : Nat) (hN : nullMask.getLsbD x = true) :
    logicalDictRow dict codes nullMask x = none := by
  simp [logicalDictRow, hN]

private theorem logicalDictRow_false (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64)
    (x : Nat) (hN : nullMask.getLsbD x = false) :
    logicalDictRow dict codes nullMask x = some (clampedDictLookup dict (codes x)) := by
  simp [logicalDictRow, hN]

private theorem foldl_optSum_eq (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64)
    (xs : List Nat) (acc : Int) :
    (xs.filter (fun i => !(nullMask.getLsbD i))).foldl
        (fun a i => a + clampedDictLookup dict (codes i)) acc =
      (xs.map (logicalDictRow dict codes nullMask)).foldl
        (fun a o => a + o.getD 0) acc := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    cases hN : nullMask.getLsbD x
    · simp [hN, logicalDictRow_false dict codes nullMask x hN, ih]
    · simp [hN, logicalDictRow_true dict codes nullMask x hN, ih]

private theorem foldl_optMin_eq (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64)
    (xs : List Nat) (acc : Option Int) :
    (xs.filter (fun i => !(nullMask.getLsbD i))).foldl
        (fun a i =>
          match a with
          | none => some (clampedDictLookup dict (codes i))
          | some m => some (min m (clampedDictLookup dict (codes i))))
        acc =
      (xs.map (logicalDictRow dict codes nullMask)).foldl
        (fun a o =>
          match a, o with
          | a, none => a
          | none, some v => some v
          | some m, some v => some (min m v))
        acc := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    cases hN : nullMask.getLsbD x
    · cases acc <;> simp [hN, logicalDictRow_false dict codes nullMask x hN, ih]
    · simp [hN, logicalDictRow_true dict codes nullMask x hN, ih]

private theorem foldl_optMax_eq (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64)
    (xs : List Nat) (acc : Option Int) :
    (xs.filter (fun i => !(nullMask.getLsbD i))).foldl
        (fun a i =>
          match a with
          | none => some (clampedDictLookup dict (codes i))
          | some m => some (max m (clampedDictLookup dict (codes i))))
        acc =
      (xs.map (logicalDictRow dict codes nullMask)).foldl
        (fun a o =>
          match a, o with
          | a, none => a
          | none, some v => some v
          | some m, some v => some (max m v))
        acc := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    cases hN : nullMask.getLsbD x
    · cases acc <;> simp [hN, logicalDictRow_false dict codes nullMask x hN, ih]
    · simp [hN, logicalDictRow_true dict codes nullMask x hN, ih]

/-! ## Helper lemmas for Goal 3.2 (256-entry LUT Expand) -/

private theorem bv8_foldl_setBit_getLsbD (f : Nat → Bool) (xs : List Nat)
    (acc : BitVec 8) (k : Nat) (hk : k < 8) (hxs : ∀ x ∈ xs, x < 8) :
    (xs.foldl (fun a j => if f j then a ||| (1#8 <<< j) else a) acc).getLsbD k =
      (acc.getLsbD k || (decide (k ∈ xs) && f k)) := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    have hx8 : x < 8 := hxs x (by simp)
    have hxs' : ∀ y ∈ xs, y < 8 := fun y hy => hxs y (by simp [hy])
    rw [List.foldl_cons, ih _ hxs']
    by_cases hfx : f x
    · simp only [hfx, ↓reduceIte, BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft,
                 BitVec.getLsbD_one, hk, decide_true, Bool.true_and, List.mem_cons]
      by_cases hkx : k = x
      · subst hkx; simp [hx8, hfx]
      · have hne : ¬(k < x) → k - x ≠ 0 := by omega
        by_cases hlt : k < x
        · simp [hlt, hkx]
        · simp [hlt, hne hlt, hkx]
    · simp only [hfx, Bool.false_eq_true, ↓reduceIte, List.mem_cons]
      by_cases hkx : k = x
      · subst hkx; simp [hfx]
      · simp [hkx]

/-! ## Helper lemmas for Goal 3.3 (OpDict Rank Window) -/

private theorem takeWhile_length_le {α : Type} (p : α → Bool) (xs : List α) :
    (xs.takeWhile p).length ≤ xs.length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    by_cases hx : p x <;> simp [hx] <;> omega

private theorem lowerBoundIdx_le_upperBoundIdx (dict : List Int) (lit : Int) :
    lowerBoundIdx dict lit ≤ upperBoundIdx dict lit := by
  unfold lowerBoundIdx upperBoundIdx
  induction dict with
  | nil => simp
  | cons x xs ih =>
    by_cases h1 : x < lit
    · have h2 : x ≤ lit := by omega
      simp [h1, h2]
      exact ih
    · simp [h1]

private theorem upperBoundIdx_le_length (dict : List Int) (lit : Int) :
    upperBoundIdx dict lit ≤ dict.length :=
  takeWhile_length_le _ dict

private theorem lowerBoundIdx_lt_iff (dict : List Int) (lit : Int)
    (hSorted : dict.Pairwise (· < ·)) (c : Nat) (hc : c < dict.length) :
    c < lowerBoundIdx dict lit ↔ dict[c]?.getD 0 < lit := by
  unfold lowerBoundIdx
  induction dict generalizing c with
  | nil => simp at hc
  | cons x xs ih =>
    rw [List.pairwise_cons] at hSorted
    rcases hSorted with ⟨hHead, hTail⟩
    cases c with
    | zero =>
      by_cases hx : x < lit <;> simp [hx]
    | succ c' =>
      have hc' : c' < xs.length := by simpa using hc
      by_cases hx : x < lit
      · simp only [List.takeWhile_cons, hx, decide_true, ↓reduceIte, List.length_cons,
                   Nat.add_lt_add_iff_right, List.getElem?_cons_succ]
        exact ih hTail c' hc'
      · simp only [List.takeWhile_cons, hx, decide_false, Bool.false_eq_true, ↓reduceIte,
                   List.length_nil, Nat.not_lt_zero, List.getElem?_cons_succ, false_iff, Int.not_lt]
        have hMem : xs[c'] ∈ xs := List.getElem_mem hc'
        have hGt : x < xs[c'] := hHead _ hMem
        have hGet : xs[c']?.getD 0 = xs[c'] := by simp [List.getElem?_eq_getElem hc']
        rw [hGet]
        omega

private theorem upperBoundIdx_lt_iff (dict : List Int) (lit : Int)
    (hSorted : dict.Pairwise (· < ·)) (c : Nat) (hc : c < dict.length) :
    c < upperBoundIdx dict lit ↔ dict[c]?.getD 0 ≤ lit := by
  unfold upperBoundIdx
  induction dict generalizing c with
  | nil => simp at hc
  | cons x xs ih =>
    rw [List.pairwise_cons] at hSorted
    rcases hSorted with ⟨hHead, hTail⟩
    cases c with
    | zero =>
      by_cases hx : x ≤ lit <;> simp [hx]
    | succ c' =>
      have hc' : c' < xs.length := by simpa using hc
      by_cases hx : x ≤ lit
      · simp only [List.takeWhile_cons, hx, decide_true, ↓reduceIte, List.length_cons,
                   Nat.add_lt_add_iff_right, List.getElem?_cons_succ]
        exact ih hTail c' hc'
      · simp only [List.takeWhile_cons, hx, decide_false, Bool.false_eq_true, ↓reduceIte,
                   List.length_nil, Nat.not_lt_zero, List.getElem?_cons_succ, false_iff, Int.not_le]
        have hMem : xs[c'] ∈ xs := List.getElem_mem hc'
        have hGt : x < xs[c'] := hHead _ hMem
        have hGet : xs[c']?.getD 0 = xs[c'] := by simp [List.getElem?_eq_getElem hc']
        rw [hGet]
        omega

private theorem unsignedInWindow_iff (c lo hi : Nat)
    (hlo : lo ≤ hi) (hhi : hi < 2 ^ 64) (hc : c < 2 ^ 64) :
    unsignedInWindow (BitVec.ofNat 64 c) (BitVec.ofNat 64 lo) (BitVec.ofNat 64 hi) =
      decide (lo ≤ c ∧ c < hi) := by
  unfold unsignedInWindow
  have hlo64 : lo < 2 ^ 64 := by omega
  have hDiffHi : (BitVec.ofNat 64 hi - BitVec.ofNat 64 lo).toNat = hi - lo := by
    rw [BitVec.toNat_sub, BitVec.toNat_ofNat, BitVec.toNat_ofNat,
        Nat.mod_eq_of_lt hhi, Nat.mod_eq_of_lt hlo64]
    omega
  have hDiffC : (BitVec.ofNat 64 c - BitVec.ofNat 64 lo).toNat =
      if lo ≤ c then c - lo else 2 ^ 64 + c - lo := by
    rw [BitVec.toNat_sub, BitVec.toNat_ofNat, BitVec.toNat_ofNat,
        Nat.mod_eq_of_lt hc, Nat.mod_eq_of_lt hlo64]
    by_cases h : lo ≤ c <;> simp [h] <;> omega
  show decide ((BitVec.ofNat 64 c - BitVec.ofNat 64 lo).toNat <
               (BitVec.ofNat 64 hi - BitVec.ofNat 64 lo).toNat) = decide (lo ≤ c ∧ c < hi)
  rw [hDiffC, hDiffHi]
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq]
  by_cases h : lo ≤ c <;> simp [h] <;> omega

/-! ## Proofs of the 4 Goals -/

/-- ✅ Proof of Goal 3.1 (`DictThreeWayZeroDisambiguation.Goal`). -/
theorem dict_three_way_zero_disambiguation : DictThreeWayZeroDisambiguation.Goal := by
  intro dict codes nullMask pred rc _
  dsimp only
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · unfold optCount
    rw [filter_isSome_map_opt]
    congr 1
    apply List.filter_congr
    intro i _
    cases hN : nullMask.getLsbD i <;> simp [logicalDictRow, hN]
  · unfold optSum
    exact foldl_optSum_eq dict codes nullMask (List.range rc) 0
  · unfold optMin
    exact foldl_optMin_eq dict codes nullMask (List.range rc) none
  · unfold optMax
    exact foldl_optMax_eq dict codes nullMask (List.range rc) none
  · apply List.filter_congr
    intro i _
    cases hN : nullMask.getLsbD i <;> simp [logicalDictRow, hN]

/-- ✅ Proof of Goal 3.2 (`DictPassTable256ExpandExact.Goal`). -/
theorem dictPassTable256_expand_exact : DictPassTable256ExpandExact.Goal := by
  intro cw ncodes pass byte k _ hk
  have hDiv8 : 8 / cw ≤ 8 := Nat.div_le_self 8 cw
  have hk8 : k < 8 := Nat.lt_of_lt_of_le hk hDiv8
  unfold dictPassLutByte
  rw [bv8_foldl_setBit_getLsbD (fun j => pass (min (extractPackedCode cw byte j) ncodes))
        (List.range (8 / cw)) 0#8 k hk8
        (fun x hx => Nat.lt_of_lt_of_le (List.mem_range.mp hx) hDiv8)]
  simp [List.mem_range, hk]

/-- ✅ Proof of Goal 3.3 (`OpDictRankWindowPredicateSound.Goal`). -/
theorem opDict_rankWindow_predicate_sound : OpDictRankWindowPredicateSound.Goal := by
  intro op dict lit c hSorted hLen hc
  dsimp only
  have hc64 : c < 2 ^ 64 := Nat.lt_trans hc hLen
  have hLbUb : lowerBoundIdx dict lit ≤ upperBoundIdx dict lit :=
    lowerBoundIdx_le_upperBoundIdx dict lit
  have hUbLen : upperBoundIdx dict lit ≤ dict.length :=
    upperBoundIdx_le_length dict lit
  have hLbLt : c < lowerBoundIdx dict lit ↔ dict[c]?.getD 0 < lit :=
    lowerBoundIdx_lt_iff dict lit hSorted c hc
  have hUbLt : c < upperBoundIdx dict lit ↔ dict[c]?.getD 0 ≤ lit :=
    upperBoundIdx_lt_iff dict lit hSorted c hc
  unfold opDictRankWindow evalDictCmp
  generalize dict[c]?.getD 0 = v at hLbLt hUbLt ⊢
  generalize lowerBoundIdx dict lit = lb at hLbUb hLbLt ⊢
  generalize upperBoundIdx dict lit = ub at hLbUb hUbLen hUbLt ⊢
  cases op
  · rw [unsignedInWindow_iff c lb ub hLbUb (by omega) hc64]
    simp only [Bool.false_bne]
    apply Bool.eq_iff_iff.mpr
    simp only [decide_eq_true_eq, beq_iff_eq]
    omega
  · rw [unsignedInWindow_iff c lb ub hLbUb (by omega) hc64]
    simp only [Bool.true_bne]
    by_cases h : lb ≤ c ∧ c < ub <;> simp [h] <;> omega
  · rw [unsignedInWindow_iff c 0 lb (Nat.zero_le _) (by omega) hc64]
    simp only [Bool.false_bne, Nat.zero_le, true_and]
    apply Bool.eq_iff_iff.mpr
    simp only [decide_eq_true_eq]
    exact hLbLt
  · rw [unsignedInWindow_iff c 0 ub (Nat.zero_le _) (by omega) hc64]
    simp only [Bool.false_bne, Nat.zero_le, true_and]
    apply Bool.eq_iff_iff.mpr
    simp only [decide_eq_true_eq]
    exact hUbLt
  · rw [unsignedInWindow_iff c ub dict.length hUbLen hLen hc64]
    simp only [Bool.false_bne, hc, and_true]
    apply Bool.eq_iff_iff.mpr
    simp only [decide_eq_true_eq, gt_iff_lt]
    omega
  · rw [unsignedInWindow_iff c lb dict.length (by omega) hLen hc64]
    simp only [Bool.false_bne, hc, and_true]
    apply Bool.eq_iff_iff.mpr
    simp only [decide_eq_true_eq, ge_iff_le]
    omega

/-- ✅ Proof of Goal 3.4 (`DictCodeJoinProbeNullSafeSound.Goal`). -/
theorem dictCode_joinProbe_nullSafe_sound : DictCodeJoinProbeNullSafeSound.Goal := by
  intro dictA dictB cA cB nullA nullB codeMatch _ _ hMatch
  dsimp only
  cases nullA <;> cases nullB <;>
    simp [sqlEqJoin, sqlIsNotDistinctFrom, hMatch]

end TinylambOpt.ResearchProofs.PaxChunk.DictionaryAndLutLowering

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- lean/TinylambOpt/Research/CompressedJoinDict.lean
