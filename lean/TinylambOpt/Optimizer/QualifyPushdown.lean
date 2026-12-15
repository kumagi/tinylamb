import Std

/-!
# Partition-only predicate pushdown across QUALIFY

A `WHERE` filter that depends only on the window partition key (`PartitionOnly w`)
keeps or drops entire partitions uniformly, so it commutes with evaluating a window
aggregate and filtering with `QUALIFY`. A counterexample shows that pushing a
non-partition-only measure predicate changes window totals.

Modeled claims:
- `Goal` / `sound` — `whereFilter w (qualify q rows) = qualify q (whereFilter w rows)`
  whenever `PartitionOnly w`.
-/

namespace TinylambOpt.Optimizer.QualifyPushdown

/-- (partition key, measure, payload) -/
abbrev Row := Int × Int × Nat

def partSum (rows : List Row) (k : Int) : Int :=
  (rows.filter (fun r => r.1 == k)).map (fun r => r.2.1) |>.sum

/-- QUALIFY is applied after the window value is computed. -/
def qualify (q : Int → Bool) (rows : List Row) : List Row :=
  rows.filter (fun r => q (partSum rows r.1))

def whereFilter (w : Row → Bool) (rows : List Row) : List Row :=
  rows.filter w

/-- A predicate depending only on the partition key is constant on each
    partition, so it commutes with windowing and QUALIFY. -/
def PartitionOnly (w : Row → Bool) : Prop :=
  ∀ a b : Row, a.1 == b.1 → w a = w b

def Goal : Prop :=
  ∀ (w : Row → Bool) (q : Int → Bool) (rows : List Row),
    PartitionOnly w →
      whereFilter w (qualify q rows) = qualify q (whereFilter w rows)

/-- Fixture: a predicate on the measure itself is NOT partition-only and
    changes the window total when pushed down. -/
def badW : Row → Bool := fun r => r.2.1 == 1
def rowsEx : List Row := [(1, 1, 0), (1, 2, 1)]

example : whereFilter badW (qualify (fun s => s > 2) rowsEx) = [(1, 1, 0)] := by decide
example : qualify (fun s => s > 2) (whereFilter badW rowsEx) = [] := by decide
example : ¬ PartitionOnly badW := by
  intro h
  have heq := h (1, 1, 0) (1, 2, 1) (by decide)
  simp [badW] at heq

private theorem filter_filter_comm {α : Type} (p q : α → Bool) (l : List α) :
    (l.filter p).filter q = (l.filter q).filter p := by
  simp [List.filter_filter, Bool.and_comm]

private theorem partSum_filter_of_w (w : Row → Bool) (hw : PartitionOnly w)
    (rows : List Row) (r : Row) (hr : w r = true) :
    partSum (rows.filter w) r.1 = partSum rows r.1 := by
  simp only [partSum, List.filter_filter]
  apply congrArg (fun l : List Int => l.sum)
  apply congrArg (fun l : List Row => l.map fun r => r.2.1)
  apply List.filter_congr
  intro s hs
  by_cases hsk : s.1 == r.1
  · have hws : w s = true := by
      rw [hw s r hsk, hr]
    simp [hws, hsk]
  · simp [hsk]

/-- A partition-only predicate keeps whole partitions: if it accepts one row
    of key `k` it accepts every row of key `k`, so the window sum for `k` is intact. -/
theorem sound : Goal := by
  intro w q rows hw
  unfold whereFilter qualify
  rw [filter_filter_comm (fun r : Row => q (partSum rows r.1)) w rows]
  apply List.filter_congr
  intro r hr
  have hwr : w r = true := (List.mem_filter.mp hr).2
  rw [partSum_filter_of_w w hw rows r hwr]

end TinylambOpt.Optimizer.QualifyPushdown

-- C++ references to this model or its proof.
-- query/select_grouped_rewrites.cpp
-- query/select_rewrites.hpp
