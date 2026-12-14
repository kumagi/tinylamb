import Std

/-!
# Bushy join associativity with dead-key column pruning

Reassociating a 4-table chain join `((A ⋈_{k1} B) ⋈_{k2} C) ⋈_{k3} D` into a bushy
plan `(A ⋈_{k1} B) ⋈_{k2} (C ⋈_{k3} D)` while immediately pruning dead join keys
(`k1`, `k3`) from intermediate schemas preserves exact multiset equality across
duplicates and NULL join keys.

Modeled claims:
- `Goal` / `sound` — `(optBushyPruned aRows bRows cRows dRows).count p =
  (refLeftDeep aRows bRows cRows dRows).count p` for all inputs and output tuples `p`.
-/

namespace TinylambOpt.Optimizer.BushyJoinAssociativityWithDeadKeyPrune

structure ARow where
  outA : Int
  k1 : Option Int
  deriving DecidableEq

structure BRow where
  k1 : Option Int
  k2 : Option Int
  deriving DecidableEq

structure CRow where
  k2 : Option Int
  k3 : Option Int
  deriving DecidableEq

structure DRow where
  k3 : Option Int
  outD : Int
  deriving DecidableEq

/-- Left-deep chain evaluation `((A ⋈_{k1} B) ⋈_{k2} C) ⋈_{k3} D` retaining
    all intermediate columns. -/
def refLeftDeep (aRows : List ARow) (bRows : List BRow)
    (cRows : List CRow) (dRows : List DRow) : List (Int × Int) :=
  let ab :=
    aRows.flatMap fun a =>
      bRows.filterMap fun b =>
        match a.k1, b.k1 with
        | some ak1, some bk1 => if ak1 == bk1 then some (a.outA, b.k2) else none
        | _, _ => none
  let abc :=
    ab.flatMap fun (outA, bk2) =>
      cRows.filterMap fun c =>
        match bk2, c.k2 with
        | some k2b, some k2c => if k2b == k2c then some (outA, c.k3) else none
        | _, _ => none
  abc.flatMap fun (outA, ck3) =>
    dRows.filterMap fun d =>
      match ck3, d.k3 with
      | some k3c, some k3d => if k3c == k3d then some (outA, d.outD) else none
      | _, _ => none

/-- Bushy join plan with immediate dead-key projection pruning:
    `AB := π_{outA, k2}(A ⋈_{k1} B)` and `CD := π_{k2, outD}(C ⋈_{k3} D)`,
    dropping `k1` and `k3` before computing `AB ⋈_{k2} CD`. -/
def optBushyPruned (aRows : List ARow) (bRows : List BRow)
    (cRows : List CRow) (dRows : List DRow) : List (Int × Int) :=
  let ab : List (Int × Option Int) :=
    aRows.flatMap fun a =>
      bRows.filterMap fun b =>
        match a.k1, b.k1 with
        | some ak1, some bk1 => if ak1 == bk1 then some (a.outA, b.k2) else none
        | _, _ => none
  let cd : List (Option Int × Int) :=
    cRows.flatMap fun c =>
      dRows.filterMap fun d =>
        match c.k3, d.k3 with
        | some k3c, some k3d => if k3c == k3d then some (c.k2, d.outD) else none
        | _, _ => none
  ab.flatMap fun (outA, k2ab) =>
    cd.filterMap fun (k2cd, outD) =>
      match k2ab, k2cd with
      | some l2, some r2 => if l2 == r2 then some (outA, outD) else none
      | _, _ => none

/-- Bushy join associativity with dead-key column pruning on 4-table chain joins
    (LDBC L1 / STATS-CEB C2 / JOB J4 / DictionaryJoinsAndLateLabels B3): reassociating
    `((A ⋈ B) ⋈ C) ⋈ D` into `(A ⋈ B) ⋈ (C ⋈ D)` while immediately dropping dead
    join keys (`k1`, `k3`) from intermediate schemas preserves exact multiset
    equality across duplicates and NULL join keys. -/
def Goal : Prop :=
  ∀ (aRows : List ARow) (bRows : List BRow) (cRows : List CRow)
    (dRows : List DRow) (p : Int × Int),
    (optBushyPruned aRows bRows cRows dRows).count p =
      (refLeftDeep aRows bRows cRows dRows).count p

example :
    let aRows : List ARow :=
      [{ outA := 1, k1 := some 10 }, { outA := 1, k1 := some 10 }, { outA := 2, k1 := none }]
    let bRows : List BRow :=
      [{ k1 := some 10, k2 := some 20 }, { k1 := some 10, k2 := some 21 }, { k1 := some 10, k2 := none }]
    let cRows : List CRow :=
      [{ k2 := some 20, k3 := some 30 }, { k2 := some 20, k3 := some 30 }, { k2 := none, k3 := some 30 }]
    let dRows : List DRow :=
      [{ k3 := some 30, outD := 99 }, { k3 := some 30, outD := 100 }, { k3 := none, outD := 99 }]
    (optBushyPruned aRows bRows cRows dRows).count (1, 99) =
      (refLeftDeep aRows bRows cRows dRows).count (1, 99) ∧
    (optBushyPruned aRows bRows cRows dRows).count (1, 99) = 4 ∧
    (optBushyPruned aRows bRows cRows dRows).count (2, 99) = 0 := by
  decide

example :
    let aRows : List ARow := [{ outA := 5, k1 := some 1 }]
    let bRows : List BRow := [{ k1 := some 1, k2 := some 1 }]
    let cRows : List CRow := [{ k2 := some 1, k3 := some 1 }]
    let dRows : List DRow := []
    optBushyPruned aRows bRows cRows dRows = [] ∧
    refLeftDeep aRows bRows cRows dRows = [] := by
  decide

private theorem flatMap_congr {α β : Type} (f g : α → List β) (xs : List α)
    (h : ∀ x ∈ xs, f x = g x) : xs.flatMap f = xs.flatMap g := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      have hx : f x = g x := h x (by simp)
      have ih' := ih (fun y hy => h y (by simp [hy]))
      simp [List.flatMap_cons, hx, ih']

private theorem filterMap_congr {α β : Type} (f g : α → Option β) (xs : List α)
    (h : ∀ x ∈ xs, f x = g x) : xs.filterMap f = xs.filterMap g := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      have hx : f x = g x := h x (by simp)
      have ih' := ih (fun y hy => h y (by simp [hy]))
      cases hf : f x with
      | none =>
          have hg : g x = none := by rw [← hx, hf]
          simp [hf, hg, ih']
      | some y =>
          have hg : g x = some y := by rw [← hx, hf]
          simp [hf, hg, ih']

/-- The `A ⋈_{k1} B` stream, shared by both plans. -/
private def abOf (aRows : List ARow) (bRows : List BRow) : List (Int × Option Int) :=
  aRows.flatMap fun a =>
    bRows.filterMap fun b =>
      match a.k1, b.k1 with
      | some ak1, some bk1 => if ak1 == bk1 then some (a.outA, b.k2) else none
      | _, _ => none

/-- Left-deep continuation from `AB` through `C`. -/
private def refInner (x : Int × Option Int) (cRows : List CRow) : List (Int × Option Int) :=
  cRows.filterMap fun c =>
    match x.2, c.k2 with
    | some k2b, some k2c => if k2b == k2c then some (x.1, c.k3) else none
    | _, _ => none

/-- Left-deep continuation from `ABC` through `D`. -/
private def refFinal (x : Int × Option Int) (dRows : List DRow) : List (Int × Int) :=
  dRows.filterMap fun d =>
    match x.2, d.k3 with
    | some k3c, some k3d => if k3c == k3d then some (x.1, d.outD) else none
    | _, _ => none

/-- The `C ⋈_{k3} D` stream of the bushy plan. -/
private def cdOf (cRows : List CRow) (dRows : List DRow) : List (Option Int × Int) :=
  cRows.flatMap fun c =>
    dRows.filterMap fun d =>
      match c.k3, d.k3 with
      | some k3c, some k3d => if k3c == k3d then some (c.k2, d.outD) else none
      | _, _ => none

/-- Bushy final join on the surviving `k2` key. -/
private def optInner (x : Int × Option Int) (cd : List (Option Int × Int)) : List (Int × Int) :=
  cd.filterMap fun q =>
    match x.2, q.1 with
    | some l2, some r2 => if l2 == r2 then some (x.1, q.2) else none
    | _, _ => none

private theorem ref_eq (aRows : List ARow) (bRows : List BRow)
    (cRows : List CRow) (dRows : List DRow) :
    refLeftDeep aRows bRows cRows dRows =
      ((abOf aRows bRows).flatMap (fun x => refInner x cRows)).flatMap
        (fun y => refFinal y dRows) := by
  rfl

private theorem opt_eq (aRows : List ARow) (bRows : List BRow)
    (cRows : List CRow) (dRows : List DRow) :
    optBushyPruned aRows bRows cRows dRows =
      (abOf aRows bRows).flatMap (fun x => optInner x (cdOf cRows dRows)) := by
  rfl

private theorem flatMap_filterMap {α β γ : Type} (f : α → Option β) (g : β → List γ)
    (xs : List α) :
    (xs.filterMap f).flatMap g = xs.flatMap (fun x => match f x with | some y => g y | none => []) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      cases h : f x with
      | none => simp [h, ih]
      | some y => simp [h, ih]

private theorem filterMap_flatMap {α β γ : Type} (f : α → List β) (g : β → Option γ)
    (xs : List α) :
    (xs.flatMap f).filterMap g = xs.flatMap (fun x => (f x).filterMap g) := by
  induction xs with
  | nil => rfl
  | cons x xs ih => simp [List.flatMap_cons, List.filterMap_append, ih]

/-- The key equivalence: for a fixed `AB` tuple, going through `C` then `D`
    emits exactly the same stream as joining `C` and `D` first and pruning `k2`. -/
private theorem inner_eq (x : Int × Option Int) (cRows : List CRow) (dRows : List DRow) :
    (refInner x cRows).flatMap (fun y => refFinal y dRows) =
      optInner x (cdOf cRows dRows) := by
  unfold refInner refFinal optInner cdOf
  rw [flatMap_filterMap]
  rw [filterMap_flatMap]
  apply flatMap_congr
  intro c hc
  rw [List.filterMap_filterMap]
  cases hk2 : x.2 with
  | none => simp
  | some k2 =>
      cases hc2 : c.k2 with
      | none =>
          simp
          intro a ha a2 b h
          cases hk3 : c.k3 with
          | none => simp [hk3] at h
          | some k3 =>
              cases ha3 : a.k3 with
              | none => simp [hk3, ha3] at h
              | some a3 =>
                  by_cases heq : k3 = a3
                  · simp [hk3, ha3, heq] at h
                    rw [← h.1]
                  · simp [hk3, ha3, heq] at h
      | some c2 =>
          by_cases h2 : k2 = c2
          · simp [h2]
            apply filterMap_congr
            intro d hd
            cases hk3 : c.k3 with
            | none => simp
            | some k3 =>
                cases hd3 : d.k3 with
                | none => simp
                | some d3 =>
                    by_cases h3 : k3 = d3 <;> simp [h3]
          · simp [h2]
            intro a ha a2 b h
            cases hk3 : c.k3 with
            | none => simp [hk3] at h
            | some k3 =>
                cases ha3 : a.k3 with
                | none => simp [hk3, ha3] at h
                | some a3 =>
                    by_cases heq : k3 = a3
                    · simp [hk3, ha3, heq] at h
                      rw [← h.1]
                      simp [h2]
                    · simp [hk3, ha3, heq] at h

theorem sound : Goal := by
  intro aRows bRows cRows dRows p
  suffices h : refLeftDeep aRows bRows cRows dRows = optBushyPruned aRows bRows cRows dRows by
    rw [h]
  rw [ref_eq, opt_eq]
  rw [List.flatMap_assoc]
  apply flatMap_congr
  intro x hx
  exact inner_eq x cRows dRows

end TinylambOpt.Optimizer.BushyJoinAssociativityWithDeadKeyPrune

-- C++ references to this model or its proof.
-- executor/detail/analytics_factorized_join.cpp
-- executor/detail/build_input.cpp
