import Std
import TinylambOpt.Algebra.AggBase

/-! Local operator models. Keys stand for canonical SQL grouping values and
order ordinals include the required collation, NULL order and tie policy.
Sums use exact widened arithmetic. Floating point paths must independently
certify equivalence at the engine's observable precision or keep their order. -/


namespace TinylambOpt.ResearchGoals.QueryRewrites

def total {α : Type} (xs : List α) (f : α → Int) := (xs.map f).sum
def frequency {α : Type} [BEq α] (xs : List α) := xs.eraseDups.map (fun x => (x,xs.count x))
def nsum (xs : List (Option Int)) : Option Int :=
  let ys := xs.filterMap id
  if ys.isEmpty then none else some ys.sum
def best (n : Nat) (xs : List Nat) := xs.mergeSort.take n
def members {α : Type} [BEq α] (a b : List α) := a.eraseDups.filter b.contains
def countWhere {α : Type} (xs : List α) (p : α → Bool) := (xs.filter p).length
def bucket (boundaries : List Int) (x : Int) := boundaries.countP (· < x)
def ranges (xs : List Nat) (start len : Nat) := (xs.mergeSort.drop start).take len

#guard nsum [none, none] == none
#guard nsum [some (-2), none, some 2] == some 0
#guard best 2 [7, 1, 1] == [1, 1]
#guard ([-1, 30, 31, 60, 61, 120, 121] : List Int).map (bucket [30,60,90,120]) == [0,0,1,1,2,3,4]

/- Keys denote canonical SQL equality classes or order ordinals. A caller must
   preserve NULL, collation, tie policy and snapshot identity when creating them.
   Int payloads are exact widened values. Option models nullable payloads. -/
def forKey {α β : Type} [BEq α] (rows : List (α × β)) (k : α) :=
  (rows.filter (fun r => r.1 == k)).map Prod.snd

def hit {α : Type} [BEq α] (x y : Option α) :=
  x.isSome && x == y

def valuesAt {α : Type} (rows : List α) (positions : List Nat) :=
  positions.filterMap fun i => rows[i]?

def sortedBy (ids : List Nat) (ordinal : Nat → Nat) :=
  ids.mergeSort (fun a b => decide (ordinal a ≤ ordinal b))

#guard hit (none : Option Nat) none == false
#guard valuesAt ["a", "b"] [1, 0, 1] == ["b", "a", "b"]

end TinylambOpt.ResearchGoals.QueryRewrites

/-!
Grouping selected rows by distinct keys preserves every selected value and
its multiplicity. The permutation theorem lets SQL aggregates such as SUM and
COUNT reason about partial states grouped by those keys.
-/


namespace TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping

open TinylambOpt.ResearchGoals.QueryRewrites

theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] : ∀ l : List α, l.eraseDups.Nodup
  | [] => .nil
  | a :: l => by
      rw [List.eraseDups_cons]
      constructor
      · intro h hmem
        rw [List.mem_eraseDups, List.mem_filter] at hmem
        intro heq
        rw [← heq] at hmem
        simp at hmem
      · exact nodup_eraseDups (l.filter (fun b => !b == a))
termination_by l => l.length
decreasing_by
  have := List.length_filter_le (fun b => !b == a) l
  simp
  omega

private theorem perm_eraseDups_buckets {α β : Type} [BEq α] [LawfulBEq α]
    (r : List (α × β)) :
    r.Perm (((r.map Prod.fst).eraseDups).flatMap
      (fun k => r.filter (fun row => row.1 == k))) := by
  apply TinylambOpt.perm_buckets_of_nodup Prod.fst
  · exact nodup_eraseDups (r.map Prod.fst)
  · intro row hrow
    exact List.mem_eraseDups.mpr (List.mem_map.mpr ⟨row, hrow, rfl⟩)

private theorem filter_flatMap_buckets_of_key_pred {α β : Type} [BEq α] [LawfulBEq α]
    (keys : List α)
    (r : List (α × β)) (p : α → Bool) :
    (keys.flatMap (fun k => r.filter (fun row => row.1 == k))).filter (fun row => p row.1) =
      (keys.filter p).flatMap (fun k => r.filter (fun row => row.1 == k)) := by
  induction keys with
  | nil => rfl
  | cons k ks ih =>
      rw [List.flatMap_cons, List.filter_append, ih]
      by_cases hp : p k = true
      · rw [List.filter_cons_of_pos hp, List.flatMap_cons]
        congr 1
        apply List.filter_eq_self.mpr
        intro row hrow
        have hrow' := List.mem_filter.mp hrow
        have hkeq : row.1 = k := beq_iff_eq.mp hrow'.2
        simp [hkeq, hp]
      · have hp' : ¬ p k = true := by simpa using hp
        rw [List.filter_cons_of_neg hp']
        have hbucket : (r.filter (fun row => row.1 == k)).filter (fun row => p row.1) = [] := by
          apply List.eq_nil_iff_forall_not_mem.mpr
          intro row hrow
          have hrow' := List.mem_filter.mp hrow
          have hrow'' := List.mem_filter.mp hrow'.1
          have hkeq : row.1 = k := beq_iff_eq.mp hrow''.2
          have hpfalse : ¬ p row.1 = true := by simpa [hkeq] using hp'
          exact hpfalse hrow'.2
        simp [hbucket]

/-- Grouping by distinct selected keys preserves all selected values with their multiplicities. -/
theorem forKey_filter_perm {α β : Type} [BEq α] [LawfulBEq α]
    (rows : List (α × β)) (p : α → Bool) :
    ((rows.filter (fun row => p row.1)).map Prod.snd).Perm
      (((rows.map Prod.fst).eraseDups.filter p).flatMap (forKey rows)) := by
  have h := (perm_eraseDups_buckets rows).filter (fun row => p row.1)
  rw [filter_flatMap_buckets_of_key_pred] at h
  have hValues := h.map Prod.snd
  rw [List.map_flatMap] at hValues
  exact hValues

end TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping
