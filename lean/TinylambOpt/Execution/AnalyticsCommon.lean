import Std

/-!
Shared analytical workload models and reusable proof helpers for execution operators.

This module defines the widened exact aggregate state (`PreAgg` / `Totals`),
row-multiplicity helpers (`zero`, `weighted`, `plus`, `summarize`, `histogram`),
and reusable list/permutation/histogram lemmas shared across the analytical
execution and query-rewrite proofs in `TinylambOpt.Execution.*`.
-/

namespace TinylambOpt.ResearchGoals.AnalyticsWorkloads

/-- Sufficient state for group presence, `COUNT(*)`, nullable `SUM`, and the
numerator and denominator of `AVG`. Arithmetic here is widened and exact. -/
structure PreAgg where
  cnt : Nat
  nn : Nat
  sum : Int
  deriving DecidableEq

/-- Alias used across analytical workload models. -/
abbrev Totals := PreAgg

def zero : Totals := ⟨0, 0, 0⟩

def weighted (n : Nat) (v : Option Int) : Totals :=
  ⟨n, if v.isSome then n else 0, (n : Int) * v.getD 0⟩

def plus (a b : Totals) : Totals :=
  ⟨a.cnt + b.cnt, a.nn + b.nn, a.sum + b.sum⟩

def summarize (vs : List (Option Int)) : Totals :=
  vs.foldl (fun a v => plus a (weighted 1 v)) zero

def histogram {α : Type} [BEq α] [Hashable α] (xs : List α) : Std.HashMap α Nat :=
  xs.foldl (fun m x => m.insert x (m.getD x 0 + 1)) {}

end TinylambOpt.ResearchGoals.AnalyticsWorkloads

namespace TinylambOpt.ResearchProofs.CloudBI.Helpers

open TinylambOpt.ResearchGoals.AnalyticsWorkloads

/-! ### Totals algebra -/

theorem totals_ext {a b : Totals} (h1 : a.cnt = b.cnt) (h2 : a.nn = b.nn)
    (h3 : a.sum = b.sum) : a = b := by
  cases a; cases b
  simp only at h1 h2 h3
  subst h1; subst h2; subst h3
  rfl

theorem plus_comm (a b : Totals) : plus a b = plus b a := by
  cases a; cases b
  simp only [plus]
  refine totals_ext (Nat.add_comm _ _) (Nat.add_comm _ _) (Int.add_comm _ _)

theorem plus_assoc (a b c : Totals) : plus (plus a b) c = plus a (plus b c) := by
  cases a; cases b; cases c
  simp only [plus]
  refine totals_ext (Nat.add_assoc _ _ _) (Nat.add_assoc _ _ _) (Int.add_assoc _ _ _)

theorem plus_zero (a : Totals) : plus a zero = a := by
  cases a
  simp [plus, zero]

theorem plus_zero' (a : Totals) : plus zero a = a := by
  rw [plus_comm, plus_zero]

theorem foldl_plus_from_zero (z : Totals) (ws : List (Option Int)) :
    ws.foldl (fun a v => plus a (weighted 1 v)) z =
      plus z (ws.foldl (fun a v => plus a (weighted 1 v)) zero) := by
  induction ws generalizing z with
  | nil => simp [plus_zero]
  | cons w ws ih =>
      simp only [List.foldl_cons]
      rw [ih (plus z (weighted 1 w)), ih (plus zero (weighted 1 w))]
      rw [plus_zero', plus_assoc]

theorem foldl_weighted (ws : List (Option Int)) (z : Totals) :
    ws.foldl (fun a v => plus a (weighted 1 v)) z = plus z (summarize ws) :=
  foldl_plus_from_zero z ws

theorem summarize_nil : summarize ([] : List (Option Int)) = zero := rfl

theorem summarize_cons (v : Option Int) (vs : List (Option Int)) :
    summarize (v :: vs) = plus (weighted 1 v) (summarize vs) := by
  show (v :: vs).foldl (fun a v => plus a (weighted 1 v)) zero = _
  rw [List.foldl_cons, plus_zero', foldl_weighted]

theorem summarize_append (vs ws : List (Option Int)) :
    summarize (vs ++ ws) = plus (summarize vs) (summarize ws) := by
  show (vs ++ ws).foldl (fun a v => plus a (weighted 1 v)) zero = _
  rw [List.foldl_append, foldl_weighted vs zero,
    foldl_weighted ws (plus zero (summarize vs)), plus_zero']

theorem summarize_replicate (n : Nat) (v : Option Int) :
    summarize (List.replicate n v) = weighted n v := by
  induction n with
  | zero => simp [summarize, weighted, zero]
  | succ n ih =>
      rw [List.replicate_succ, summarize_cons, ih]
      cases v with
      | none =>
          simp only [weighted, plus, Option.isSome_none, Bool.false_eq_true, ↓reduceIte,
            Option.getD_none, Int.mul_zero, Int.add_zero]
          refine totals_ext (by dsimp; omega) rfl rfl
      | some z =>
          simp only [weighted, plus, Option.isSome_some, ↓reduceIte, Option.getD_some]
          refine totals_ext (by dsimp; omega) (by dsimp; omega) ?_
          dsimp
          rw [Int.add_mul, Int.one_mul, Int.add_comm]

/-! ### List, filter, and permutation helpers -/

theorem filter_eq_nil_of_all_false {α : Type} (p : α → Bool) {xs : List α}
    (h : ∀ x ∈ xs, p x = false) : xs.filter p = [] := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      have hx : p x = false := h x (by simp)
      rw [List.filter_cons_of_neg (by simp [hx])]
      exact ih (fun y hy => h y (by simp [hy]))

theorem exists_decomp_of_mem {α : Type} (l : List α) (a : α) (h : a ∈ l) :
    ∃ u v, l = u ++ a :: v := by
  induction l with
  | nil => simp at h
  | cons x xs ih =>
      rcases List.mem_cons.mp h with rfl | h'
      · exact ⟨[], xs, rfl⟩
      · obtain ⟨u, v, rfl⟩ := ih h'
        exact ⟨x :: u, v, rfl⟩

theorem perm_move_front {α : Type} (u v : List α) (x : α) :
    List.Perm (u ++ x :: v) (x :: (u ++ v)) := by
  induction u with
  | nil => simp
  | cons a u ih =>
      exact (List.Perm.cons a ih).trans (List.Perm.swap x a (u ++ v))

theorem nodup_mid_not_mem {α : Type} {u : List α} {x : α} {v : List α}
    (h : (u ++ x :: v).Nodup) : x ∉ u ++ v := by
  have hp : List.Perm (u ++ x :: v) (x :: (u ++ v)) := perm_move_front u v x
  exact (List.nodup_cons.mp (hp.nodup_iff.mp h)).1

theorem perm_of_nodup_mem {α : Type} {l₁ : List α} (n₁ : l₁.Nodup) :
    ∀ (l₂ : List α), l₂.Nodup → (∀ a, a ∈ l₁ ↔ a ∈ l₂) → List.Perm l₁ l₂ := by
  induction l₁ with
  | nil =>
      intro l₂ _ h
      cases l₂ with
      | nil => exact List.Perm.refl _
      | cons y ys =>
          have hy : y ∈ ([] : List α) := (h y).mpr (by simp)
          exact absurd hy (by simp)
  | cons x t ih =>
      intro l₂ n₂ h
      have hx : x ∈ l₂ := (h x).mp (by simp)
      obtain ⟨u, v, huv⟩ := exists_decomp_of_mem l₂ x hx
      have hn' : (u ++ x :: v).Nodup := by rw [← huv]; exact n₂
      have hp : List.Perm (u ++ x :: v) (x :: (u ++ v)) := perm_move_front u v x
      have h2n : (x :: (u ++ v)).Nodup := hp.nodup_iff.mp hn'
      have nxu : x ∉ u ++ v := nodup_mid_not_mem hn'
      have hxt : x ∉ t := (List.nodup_cons.mp n₁).1
      have nt : t.Nodup := (List.nodup_cons.mp n₁).2
      have nuv : (u ++ v).Nodup := (List.nodup_cons.mp h2n).2
      have hmem : ∀ a, a ∈ t ↔ a ∈ u ++ v := by
        intro a
        constructor
        · intro ha
          have ha2 : a ∈ l₂ := (h a).mp (List.mem_cons_of_mem x ha)
          rw [huv] at ha2
          have ha3 : a ∈ x :: (u ++ v) := hp.mem_iff.mp ha2
          rcases List.mem_cons.mp ha3 with rfl | hrest
          · exact absurd ha hxt
          · exact hrest
        · intro ha
          have ha2 : a ∈ x :: (u ++ v) := List.mem_cons_of_mem x ha
          have ha3 : a ∈ u ++ x :: v := hp.mem_iff.mpr ha2
          rw [← huv] at ha3
          have ha4 : a ∈ x :: t := (h a).mpr ha3
          rcases List.mem_cons.mp ha4 with rfl | hrest
          · exact absurd ha nxu
          · exact hrest
      have hp_rest : List.Perm t (u ++ v) := ih nt (u ++ v) nuv hmem
      have hfin : List.Perm (x :: t) (x :: (u ++ v)) := hp_rest.cons x
      rw [huv]
      exact hfin.trans hp.symm

theorem map_sum_perm {α : Type} (g : α → Nat) {l₁ l₂ : List α} (p : List.Perm l₁ l₂) :
    (l₁.map g).sum = (l₂.map g).sum := by
  induction p with
  | nil => rfl
  | cons a _ ih => simpa using ih
  | swap a b l => simp only [List.map_cons, List.sum_cons, Nat.add_left_comm]
  | trans _ _ ih₁ ih₂ => exact ih₁.trans ih₂

theorem map_sum_perm_int {α : Type} (g : α → Int) {l₁ l₂ : List α} (p : List.Perm l₁ l₂) :
    (l₁.map g).sum = (l₂.map g).sum := by
  induction p with
  | nil => rfl
  | cons a _ ih => simpa using ih
  | swap a b l => simp only [List.map_cons, List.sum_cons, Int.add_left_comm]
  | trans _ _ ih₁ ih₂ => exact ih₁.trans ih₂

theorem filter_not_partition {α : Type} (p : α → Bool) (l : List α) :
    List.Perm (l.filter p ++ l.filter (fun x => !p x)) l := by
  induction l with
  | nil => simp
  | cons x l ih =>
      by_cases hp : p x = true
      · rw [List.filter_cons_of_pos hp, List.filter_cons_of_neg (by simp [hp])]
        simpa [List.cons_append] using ih.cons x
      · have hpf : p x = false := by cases h : p x <;> simp_all
        rw [List.filter_cons_of_neg (by simp [hpf]),
          List.filter_cons_of_pos (by simp [hpf])]
        exact (perm_move_front _ _ x).trans (ih.cons x)

theorem sum_filter_partition {α : Type} (L : List α) (p : α → Bool) (g : α → Nat) :
    (L.map g).sum =
      ((L.filter p).map g).sum + ((L.filter (fun x => !p x)).map g).sum := by
  rw [← map_sum_perm g (filter_not_partition p L), List.map_append, List.sum_append]

theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] : (l : List α) → l.eraseDups.Nodup
  | [] => List.Pairwise.nil
  | x :: l => by
      rw [List.eraseDups_cons]
      refine List.Pairwise.cons (fun b hb => ?_) (nodup_eraseDups _)
      intro hxb
      have h2 := List.mem_filter.mp (List.mem_eraseDups.mp hb)
      rw [hxb] at h2
      simp at h2
  termination_by l => l.length
  decreasing_by
    refine Nat.lt_of_le_of_lt (List.length_filter_le ..) (Nat.lt_succ_self _)

theorem nodup_filter {α : Type} (p : α → Bool) {l : List α} (h : l.Nodup) :
    (l.filter p).Nodup :=
  h.filter p

theorem map_congr' {α β : Type} (f g : α → β) (l : List α)
    (h : ∀ x ∈ l, f x = g x) : l.map f = l.map g := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.map_cons]
      rw [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem map_const_replicate {α β : Type} (xs : List α) (y : β) :
    xs.map (fun _ => y) = List.replicate xs.length y := by
  induction xs with
  | nil => rfl
  | cons _ xs ih => simp [ih, List.replicate_succ]

theorem flatMap_ext {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ a ∈ l, f a = g a) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a l ih =>
      simp [List.flatMap_cons, h a (by simp), ih (by intro x hx; exact h x (by simp [hx]))]

theorem beq_comm_bool {α : Type} [BEq α] [LawfulBEq α] (a b : α) : (a == b) = (b == a) := by
  by_cases h : (a == b) = true
  · have hab : a = b := beq_iff_eq.mp h
    subst hab
    rfl
  · have hne : ¬((b == a) = true) := fun hh => h (beq_iff_eq.mpr (Eq.symm (beq_iff_eq.mp hh)))
    rw [Bool.eq_false_of_ne_true h, Bool.eq_false_of_ne_true hne]

theorem any_filter {α : Type} (l : List α) (p q : α → Bool) :
    (l.filter p).any q = l.any (fun x => p x && q x) := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      by_cases hp : p a = true
      · rw [List.filter_cons_of_pos hp, List.any_cons, List.any_cons, ih]
        by_cases hq : q a = true <;> simp [hp, hq]
      · rw [List.filter_cons_of_neg hp, List.any_cons, ih]
        simp [hp, Bool.false_or]

theorem countP_le_length {α : Type u} (l : List α) (p : α → Bool) : l.countP p ≤ l.length := by
  induction l with
  | nil => simp
  | cons a as ih =>
      rw [List.countP_cons, List.length_cons]
      cases p a <;> simp <;> omega

/-! ### Histogram helpers -/

theorem histogram_getD_fold {α : Type} [BEq α] [Hashable α] [LawfulBEq α] [LawfulHashable α]
    (xs : List α) (m : Std.HashMap α Nat) (k : α) :
    (xs.foldl (fun m x => m.insert x (m.getD x 0 + 1)) m).getD k 0 =
      m.getD k 0 + (xs.filter fun x => x == k).length := by
  induction xs generalizing m with
  | nil => simp
  | cons x xs ih =>
      rw [List.foldl_cons, ih]
      by_cases hx : x == k
      · have hxe : x = k := beq_iff_eq.mp hx
        subst k
        simp
        omega
      · simp [Std.HashMap.getD_insert, hx]

theorem histogram_getD {α : Type} [BEq α] [LawfulBEq α] [Hashable α] [LawfulHashable α]
    (xs : List α) (a : α) : (histogram xs).getD a 0 = xs.count a := by
  have h : ∀ (l : List α) (m : Std.HashMap α Nat),
      (l.foldl (fun m x => m.insert x (m.getD x 0 + 1)) m).getD a 0 =
        m.getD a 0 + l.count a := by
    intro l
    induction l with
    | nil => intro m; simp
    | cons x xs ih =>
        intro m
        rw [List.foldl_cons, ih, List.count_cons, Std.HashMap.getD_insert]
        cases hx : (x == a)
        · simp
        · have : a = x := ((beq_iff_eq (α := α)).mp hx).symm
          subst this
          simp
          omega
  simpa [histogram] using h xs {}

end TinylambOpt.ResearchProofs.CloudBI.Helpers
