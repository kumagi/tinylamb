import TinylambOpt.Execution.DictionarySlicesAndExtrema

/-!
# Constant-state sliding-window frame retractions (`SUM`, `MIN`, `MAX`)

Models constant-state single-row retraction when a present non-`NULL` value
leaves a sliding window frame. The fast path sees only the previous finalized
scalar, the non-`NULL` population count, and the outgoing value; returning
`none` triggers a rescan, while an inner `none` represents SQL `NULL`.

Proves `fastRetraction` — that every accepted fast retraction equals recomputing
the aggregate over the remaining bag — for exact nonnegative `SUM`, `MIN` (when
the outgoing value strictly exceeds the current minimum), and `MAX` (when the
outgoing value is strictly less than the current maximum).

C++ counterpart: `executor/detail/window_eval.cpp:4603`.
-/

namespace TinylambOpt.Execution.SlidingWindowRetraction

/-- Retraction model over exact nonnegative integers. -/
structure Model where
  empty : Option Nat
  result : List Nat → Nat
  remove : Nat → Nat → Nat → Option Nat

def value (m : Model) (xs : List Nat) : Option Nat :=
  if xs.isEmpty then m.empty else some (m.result xs)

def dropOne (m : Model) (xs : List Nat) (x : Nat) : Option (Option Nat) :=
  if xs.length == 1 then some m.empty else (m.remove xs.length (m.result xs) x).map some

/-- Every accepted constant-state deletion agrees with recomputing the remaining bag. -/
def fastRetraction (m : Model) : Prop :=
  ∀ xs x out, x ∈ xs → dropOne m xs x = some out → value m (xs.erase x) = out

private theorem fastRetraction_of_remove_some {m : Model}
    (h : ∀ xs x y, x ∈ xs → 1 < xs.length →
      m.remove xs.length (m.result xs) x = some y → m.result (xs.erase x) = y) :
    fastRetraction m := by
  intro xs x out hx hd
  by_cases hlen : xs.length = 1
  · cases xs with
    | nil => simp at hlen
    | cons y ys =>
        simp at hlen
        subst ys
        have hxy : x = y := by simpa using hx
        subst y
        simp [dropOne, value] at hd ⊢
        exact hd
  · have hgt : 1 < xs.length := by
      have hpos : 0 < xs.length := List.length_pos_of_mem hx
      omega
    have hne : xs.erase x ≠ [] := by
      intro hnil
      have hl := congrArg List.length hnil
      rw [List.length_erase_of_mem hx] at hl
      simp at hl
      omega
    have his : (xs.erase x).isEmpty = false := by
      cases he : (xs.erase x).isEmpty with
      | false => rfl
      | true => exact False.elim (hne (List.isEmpty_iff.mp he))
    simp [dropOne, hlen] at hd
    cases hrem : m.remove xs.length (m.result xs) x with
    | none => simp [hrem] at hd
    | some y =>
        have hout : some y = out := by simpa [hrem] using hd
        subst hout
        simp [value, his, h xs x y hx hgt hrem]

private theorem mem_le_sum {xs : List Nat} {x : Nat} (hx : x ∈ xs) : x ≤ xs.sum := by
  induction xs with
  | nil => simp at hx
  | cons y ys ih =>
      simp at hx
      rcases hx with rfl | hx
      · simp
      · have := ih hx; simp; omega

private theorem sum_erase_of_mem {xs : List Nat} {x : Nat} (hx : x ∈ xs) :
    (xs.erase x).sum = xs.sum - x := by
  induction xs with
  | nil => simp at hx
  | cons y ys ih =>
      by_cases hy : y == x
      · have hyx : y = x := by simpa using hy
        subst y; simp
      · have hyx : y ≠ x := by intro h; subst x; simp at hy
        have hxys : x ∈ ys := by simpa [hyx.symm] using hx
        have hle := mem_le_sum hxys
        simp [List.erase_cons_tail, hy, ih hxys]
        omega

private theorem min_eq_getD {xs : List Nat} (h : xs ≠ []) : xs.min? = some (xs.min?.getD 0) := by
  cases hm : xs.min? with
  | none => cases xs with | nil => contradiction | cons _ _ => simp at hm
  | some _ => simp

private theorem max_eq_getD {xs : List Nat} (h : xs ≠ []) : xs.max? = some (xs.max?.getD 0) := by
  cases hm : xs.max? with
  | none => cases xs with | nil => contradiction | cons _ _ => simp at hm
  | some _ => simp

private theorem min_erase_of_lt {xs : List Nat} {x : Nat} (hx : x ∈ xs)
    (hlt : xs.min?.getD 0 < x) : (xs.erase x).min?.getD 0 = xs.min?.getD 0 := by
  have hne : xs ≠ [] := by intro h; subst xs; simp at hx
  have ha := (List.min?_eq_some_iff (xs := xs)).mp (min_eq_getD hne)
  let a := xs.min?.getD 0
  have hamerase : a ∈ xs.erase x := (List.mem_erase_of_ne (by omega : a ≠ x)).2 ha.1
  have hmineq : (xs.erase x).min? = some a := (List.min?_eq_some_iff).2 ⟨hamerase, fun b hb =>
    ha.2 b (List.mem_of_mem_erase hb)⟩
  simp [a, hmineq]

private theorem max_erase_of_lt {xs : List Nat} {x : Nat} (hx : x ∈ xs)
    (hlt : x < xs.max?.getD 0) : (xs.erase x).max?.getD 0 = xs.max?.getD 0 := by
  have hne : xs ≠ [] := by intro h; subst xs; simp at hx
  have ha := (List.max?_eq_some_iff (xs := xs)).mp (max_eq_getD hne)
  let a := xs.max?.getD 0
  have hamerase : a ∈ xs.erase x := (List.mem_erase_of_ne (by omega : a ≠ x)).2 ha.1
  have hmaxeq : (xs.erase x).max? = some a := (List.max?_eq_some_iff).2 ⟨hamerase, fun b hb =>
    ha.2 b (List.mem_of_mem_erase hb)⟩
  simp [a, hmaxeq]

/-- `SUM` fast retraction: subtract the outgoing value; count disambiguates NULL and zero. -/
def sumModel : Model := ⟨none, List.sum, fun _ v x => some (v - x)⟩

/-- `MIN` fast retraction: keep the minimum when the outgoing value is strictly greater. -/
def minModel : Model := ⟨none, fun xs => xs.min?.getD 0, fun _ v x => if v < x then some v else none⟩

/-- `MAX` fast retraction: keep the maximum when the outgoing value is strictly smaller. -/
def maxModel : Model := ⟨none, fun xs => xs.max?.getD 0, fun _ v x => if x < v then some v else none⟩

theorem sum_fast_retraction : fastRetraction sumModel := by
  apply fastRetraction_of_remove_some
  intro xs x y hx _ hrem
  simp [sumModel] at hrem ⊢
  rw [← hrem, sum_erase_of_mem hx]

theorem minimum_fast_retraction : fastRetraction minModel := by
  apply fastRetraction_of_remove_some
  intro xs x y hx _ hrem
  by_cases hlt : xs.min?.getD 0 < x
  · simp [minModel, hlt] at hrem ⊢
    rw [← hrem, min_erase_of_lt hx hlt]
  · simp [minModel, hlt] at hrem

theorem maximum_fast_retraction : fastRetraction maxModel := by
  apply fastRetraction_of_remove_some
  intro xs x y hx _ hrem
  by_cases hlt : x < xs.max?.getD 0
  · simp [maxModel, hlt] at hrem ⊢
    rw [← hrem, max_erase_of_lt hx hlt]
  · simp [maxModel, hlt] at hrem

end TinylambOpt.Execution.SlidingWindowRetraction

/-! ## MIN and MAX over a spilled window

`SpilledExtrema` in `executor/detail/pipeline/ooc_window_sink.cpp` stores
64 children per parent. A pair tracks MAX and MIN together, so each projection
models one concrete tree. Cells are signed integers or DATE day numbers from
one immutable column. Reads succeed, offsets fit and invalid slots read NULL.
The frame scanner supplies an already clipped half-open interval. -/
namespace TinylambOpt.Execution.SlidingWindowRetraction.SpilledExtrema

open TinylambOpt.ResearchGoals.AnalyticalOperators.DictionarySlicesAndExtrema
open TinylambOpt.ResearchProofs.AnalyticalOperators.DictionarySlicesAndExtrema

/-- Reference left fold of `count` consecutive entries at one tree level. -/
def fold (f : Nat → Ext) (start : Nat) : Nat → Ext
  | 0 => (none, none)
  | n + 1 => mergeExt (fold f start n) (f (start + n))

private theorem fold_add (f : Nat → Ext) (start n k : Nat) :
    fold f start (n + k) = mergeExt (fold f start n) (fold f (start + n) k) := by
  induction k with
  | zero => rw [Nat.add_zero, fold.eq_1 f (start + n), mergeExt_empty]
  | succ k ih =>
    rw [Nat.add_succ, fold, ih, fold.eq_2 f (start + n) k, mergeExt_assoc, Nat.add_assoc]

/-- `Finish` promotes exactly one nullable summary per block. -/
def parent (f : Nat → Ext) (i : Nat) : Ext := fold f (64 * i) 64

/-- Folding consecutive parent entries recovers all their children. -/
theorem fold_parents (f : Nat → Ext) (start count : Nat) :
    fold (parent f) start count = fold f (64 * start) (64 * count) := by
  induction count with
  | zero => simp only [Nat.mul_zero, fold.eq_1]
  | succ n ih =>
    rw [fold, ih, parent, Nat.mul_succ, fold_add f (64 * start) (64 * n) 64, Nat.mul_add]

/-- Flush clears validity bits after the last live entry. Folding the
padded final block in Finish therefore agrees with folding its live part. -/
theorem padded_block (f : Nat → Ext) (start live : Nat) (fits : live ≤ 64)
    (invalid : ∀ i, live ≤ i → i < 64 → f (start + i) = (none, none)) :
    fold f start 64 = fold f start live := by
  suffices h : ∀ n, live ≤ n → n ≤ 64 → fold f start n = fold f start live from
    h 64 fits (by omega)
  intro n
  induction n with
  | zero =>
    intro le _
    rw [show live = 0 by omega]
  | succ n ih =>
    intro le lt
    by_cases eq : live = n + 1
    · rw [eq]
    rw [fold, invalid n (by omega) (by omega), mergeExt_empty]
    exact ih (by omega) (by omega)

/-- A partial first block is clipped if both endpoints lie in the same block. -/
def leftEnd (lo hi : Nat) := if lo % 64 = 0 then lo else min hi (lo + 64 - lo % 64)

/-- No trailing block is visited if the first block consumed the whole frame. -/
def rightStart (lo hi : Nat) := if leftEnd lo hi = hi then hi else hi - hi % 64

/-- Exact offsets passed to Fold for the left edge, including an exclusive
end on a block boundary, where the local endpoint is 64 rather than 0. -/
theorem left_offsets {lo hi : Nat} (lt : lo < hi) (partialBlock : lo % 64 ≠ 0) :
    let e := leftEnd lo hi
    lo < e ∧ e ≤ hi ∧ lo = 64 * (lo / 64) + lo % 64 ∧
      e = 64 * (lo / 64) + (1 + (e - 1) % 64) := by
  simp only [leftEnd, ite_eq_right partialBlock]
  omega

/-- A trailing partial block starts at local offset zero and ends at
hi % 64. The early exit avoids revisiting a single-block frame. -/
theorem right_offsets {lo hi : Nat} (remaining : leftEnd lo hi < hi)
    (partialBlock : hi % 64 ≠ 0) :
    rightStart lo hi = 64 * (hi / 64) ∧ hi - rightStart lo hi = hi % 64 ∧
    0 < hi % 64 ∧ hi % 64 < 64 := by
  simp only [rightStart, ite_eq_right (Nat.ne_of_lt remaining)]
  omega

/-- Both partial edges are disjoint. Any remaining middle consists entirely
of whole blocks and can be addressed in the parent level. -/
theorem split_bounds {lo hi : Nat} (valid : lo ≤ hi) :
    let l := leftEnd lo hi
    let r := rightStart lo hi
    lo ≤ l ∧ l ≤ r ∧ r ≤ hi ∧
      (l < r → 64 * (l / 64) = l ∧ 64 * (r / 64) = r) := by
  simp only [rightStart, leftEnd]
  split <;> split <;> omega

/-- Query visits the left edge, the right edge and finally the middle.
The root has at most 64 entries and is never promoted again. -/
def query (f : Nat → Ext) (width lo hi : Nat) : Ext :=
  let l := leftEnd lo hi
  let r := rightStart lo hi
  let edges := mergeExt (fold f lo (l - lo)) (fold f r (hi - r))
  if l ≥ r then edges
  else if width ≤ 64 then mergeExt edges (fold f 0 64)
  else mergeExt edges (query (parent f) ((width + 63) / 64) (l / 64) (r / 64))
termination_by width
decreasing_by omega

/-- On every valid frame the complete query loop equals the direct fold. -/
theorem query_fold (f : Nat → Ext) (width lo hi : Nat) (valid : lo ≤ hi) (bound : hi ≤ width) :
    query f width lo hi = fold f lo (hi - lo) := by
  induction width using Nat.strongRecOn generalizing f lo hi with
  | ind width ih =>
    let l := leftEnd lo hi
    let r := rightStart lo hi
    obtain ⟨hl, hm, hr, aligned⟩ := split_bounds valid
    have pieces : fold f lo (hi - lo) =
        mergeExt (mergeExt (fold f lo (l - lo)) (fold f r (hi - r))) (fold f l (r - l)) := by
      rw [show hi - lo = (l - lo) + ((r - l) + (hi - r)) by omega, fold_add,
          show lo + (l - lo) = l by omega, fold_add f l,
          show l + (r - l) = r by omega, mergeExt_assoc, mergeExt_comm (fold f l (r - l))]
    rw [pieces, query]
    split
    · rw [show r - l = 0 by omega, fold.eq_1 f l, mergeExt_empty]
    · obtain ⟨al, ar⟩ := aligned (by omega)
      split
      · unfold l r
        rw [show leftEnd lo hi = 0 by omega, show rightStart lo hi = 64 by omega,
            Nat.sub_zero]
      · rw [ih ((width + 63) / 64) (by omega) _ _ _ (by omega) (by omega), fold_parents,
            show 64 * (r / 64 - l / 64) = r - l by omega, al]

/-- Valid signed words contribute to both extrema. Invalid bits correspond
to NULL and are ignored by both operations, even on the last short block. -/
theorem query_extrema (column : Nat → Option Int) (width lo hi : Nat)
    (valid : lo ≤ hi) (bound : hi ≤ width) :
    query (fun i => (column i, column i)) width lo hi =
      extrema ((List.range' lo (hi - lo)).map column) := by
  rw [query_fold _ _ _ _ valid bound]
  generalize hi - lo = n
  induction n with
  | zero => rfl
  | succ n ih =>
    rw [fold, ih, List.range'_1_concat, List.map_append, extrema_append]
    have single (v : Option Int) : extrema [v] = (v, v) := by cases v <;> rfl
    rw [List.map_singleton, single]

/-- The level count used by Finish and the recursive query width agree. -/
theorem block_count (width : Nat) :
    width / 64 + (if width % 64 = 0 then 0 else 1) = (width + 63) / 64 := by
  split <;> omega

end TinylambOpt.Execution.SlidingWindowRetraction.SpilledExtrema
