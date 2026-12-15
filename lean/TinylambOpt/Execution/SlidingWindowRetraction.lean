import Std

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
