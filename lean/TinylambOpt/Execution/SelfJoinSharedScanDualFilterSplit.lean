import Std

/-!
Reference execution: two separate scans of `T` (total `2 * T.length` base-row touches),
followed by joining edges `(e.src = r1.id ∧ e.dst = r2.id)`.

Single-pass shared scan + dual role-bitmask split: scans `T` once (`T.length` row
touches), tags each row with `(cond1, cond2)` role bits, and resolves edge joins without
a second table scan.

Modeled claims

- `Goal` — Self-join shared base scan with dual role bitmasks (LDBC L1 `person p / p2`
  / STATS-CEB C2 `users u / u2`): building a single tagged node table with 2 role
  filter bits `(cond1, cond2)` in one pass over `T` yields the exact same join pairs
  as two independent base scans for every table and edge set, while halving base-row
  scan touches whenever `T ≠ []`.
-/

namespace TinylambOpt.ResearchGoals.SelfJoinSharedScanDualFilterSplit

structure BaseRow where
  id : Int
  payload : Int
  cond1 : Bool
  cond2 : Bool
  deriving DecidableEq

structure Edge where
  src : Int
  dst : Int
  deriving DecidableEq

/-- Reference execution: two separate scans of `T` (total `2 * T.length` base-row
    touches), followed by joining edges `(e.src = r1.id ∧ e.dst = r2.id)`. -/
def refDualScanJoin (rows : List BaseRow) (edges : List Edge) :
    List (Int × Int) × Nat :=
  let side1 := rows.filter (fun r => r.cond1)
  let side2 := rows.filter (fun r => r.cond2)
  let out :=
    edges.flatMap fun e =>
      side1.flatMap fun r1 =>
        if r1.id == e.src then
          side2.filterMap fun r2 =>
            if r2.id == e.dst then some (r1.payload, r2.payload) else none
        else []
  (out, 2 * rows.length)

structure TaggedNode where
  id : Int
  payload : Int
  mask1 : Bool
  mask2 : Bool
  deriving DecidableEq

/-- Single-pass shared scan + dual role-bitmask split: scans `T` once
    (`T.length` row touches), tags each row with `(cond1, cond2)` role bits, and
    resolves edge joins without a second table scan. -/
def optSharedScanJoin (rows : List BaseRow) (edges : List Edge) :
    List (Int × Int) × Nat :=
  let tagged :=
    rows.map fun r =>
      { id := r.id, payload := r.payload, mask1 := r.cond1, mask2 := r.cond2 : TaggedNode }
  let out :=
    edges.flatMap fun e =>
      tagged.flatMap fun r1 =>
        if r1.mask1 && r1.id == e.src then
          tagged.filterMap fun r2 =>
            if r2.mask2 && r2.id == e.dst then some (r1.payload, r2.payload) else none
        else []
  (out, rows.length)

/-- Self-join shared base scan with dual role bitmasks (LDBC L1 `person p / p2`
    / STATS-CEB C2 `users u / u2`): building a single tagged node table with
    2 role filter bits `(cond1, cond2)` in one pass over `T` yields the exact
    same join pairs as two independent base scans for every table and edge set,
    while halving base-row scan touches whenever `T ≠ []`. -/
def Goal : Prop :=
  ∀ (rows : List BaseRow) (edges : List Edge),
    let (outOpt, costOpt) := optSharedScanJoin rows edges
    let (outRef, costRef) := refDualScanJoin rows edges
    (∀ p : Int × Int, outOpt.count p = outRef.count p) ∧
    (rows ≠ [] → costOpt < costRef)

example :
    let rows : List BaseRow :=
      [ { id := 1, payload := 100, cond1 := true, cond2 := true }
      , { id := 2, payload := 200, cond1 := true, cond2 := false }
      , { id := 3, payload := 300, cond1 := false, cond2 := true }
      , { id := 4, payload := 400, cond1 := false, cond2 := false }
      ]
    let edges : List Edge :=
      [ { src := 1, dst := 3 }
      , { src := 1, dst := 2 } -- dst fails cond2
      , { src := 2, dst := 1 } -- both match via overlap cond1/cond2
      , { src := 99, dst := 1 }
      ]
    (optSharedScanJoin rows edges).1 = (refDualScanJoin rows edges).1 ∧
    (optSharedScanJoin rows edges).1 = [(100, 300), (200, 100)] ∧
    (optSharedScanJoin rows edges).2 < (refDualScanJoin rows edges).2 := by
  decide

example :
    optSharedScanJoin [] [{ src := 1, dst := 1 }] = ([], 0) ∧
    refDualScanJoin [] [{ src := 1, dst := 1 }] = ([], 0) := by
  decide

end TinylambOpt.ResearchGoals.SelfJoinSharedScanDualFilterSplit

namespace TinylambOpt.ResearchProofs.SelfJoinSharedScanDualFilterSplit

open TinylambOpt.ResearchGoals.SelfJoinSharedScanDualFilterSplit

private abbrev tag (r : BaseRow) : TaggedNode :=
  { id := r.id, payload := r.payload, mask1 := r.cond1, mask2 := r.cond2 }

/-- Collapse two nested conditionals that share their else-branch. -/
private theorem ite_and_prop {α : Type} (c1 c2 : Prop) [Decidable c1] [Decidable c2] (x y : α) :
    (if c1 then (if c2 then x else y) else y) = (if c1 ∧ c2 then x else y) := by
  by_cases h1 : c1 <;> by_cases h2 : c2 <;> simp [h1, h2]

private theorem filter_flatMap {α β : Type} (p : α → Bool) (f : α → List β) (l : List α) :
    (l.filter p).flatMap f = l.flatMap (fun x => if p x then f x else []) := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      cases hpx : p x <;> simp [hpx, ih]

private theorem filter_filterMap {α β : Type} (p : α → Bool) (f : α → Option β) (l : List α) :
    (l.filter p).filterMap f = l.filterMap (fun x => if p x then f x else none) := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      cases hpx : p x <;> cases hfx : f x <;> simp [hpx, hfx, ih]

private theorem map_flatMap {α β γ : Type} (g : α → β) (f : β → List γ) (l : List α) :
    (l.map g).flatMap f = l.flatMap (fun x => f (g x)) := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]

private theorem flatMap_congr {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ x ∈ l, f x = g x) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

private theorem filterMap_funext {α β : Type} (l : List α) (f g : α → Option β)
    (h : ∀ x, f x = g x) : l.filterMap f = l.filterMap g := by
  have hfg : f = g := funext h
  rw [hfg]

/-- For a single edge, the reference (two filtered scans) and the optimized
    (one tagged scan with two role bits) produce exactly the same list of
    payload pairs. -/
private theorem perEdge (rows : List BaseRow) (e : Edge) :
    ((rows.filter (fun r => r.cond1)).flatMap fun r1 =>
       if r1.id == e.src then
         (rows.filter (fun r => r.cond2)).filterMap fun r2 =>
           if r2.id == e.dst then some (r1.payload, r2.payload) else none
       else [])
    =
    ((rows.map tag).flatMap fun r1 =>
       if r1.mask1 && r1.id == e.src then
         (rows.map tag).filterMap fun r2 =>
           if r2.mask2 && r2.id == e.dst then some (r1.payload, r2.payload) else none
       else []) := by
  simp [filter_flatMap, filter_filterMap, map_flatMap, ite_and_prop]
  apply flatMap_congr
  intro x hx
  by_cases hcond : x.cond1 = true ∧ x.id = e.src
  · simp [hcond]
    apply filterMap_funext
    intro r2
    simp
  · simp [hcond]

theorem sound : TinylambOpt.ResearchGoals.SelfJoinSharedScanDualFilterSplit.Goal := by
  intro rows edges
  have hout :
      (edges.flatMap fun e =>
        (rows.map tag).flatMap fun r1 =>
          if r1.mask1 && r1.id == e.src then
            (rows.map tag).filterMap fun r2 =>
              if r2.mask2 && r2.id == e.dst then some (r1.payload, r2.payload) else none
          else [])
      =
      (edges.flatMap fun e =>
        (rows.filter (fun r => r.cond1)).flatMap fun r1 =>
          if r1.id == e.src then
            (rows.filter (fun r => r.cond2)).filterMap fun r2 =>
              if r2.id == e.dst then some (r1.payload, r2.payload) else none
          else []) := by
    induction edges with
    | nil => simp
    | cons e es ih =>
        rw [List.flatMap_cons, List.flatMap_cons]
        rw [perEdge rows e, ih]
  constructor
  · intro p
    have hc := congrArg (fun l : List (Int × Int) => l.count p) hout
    simpa [optSharedScanJoin, refDualScanJoin, tag] using hc
  · intro h
    cases rows with
    | nil => contradiction
    | cons r rs =>
        simp

end TinylambOpt.ResearchProofs.SelfJoinSharedScanDualFilterSplit

-- C++ references to this model or its proof.
-- executor/detail/build_input.cpp
