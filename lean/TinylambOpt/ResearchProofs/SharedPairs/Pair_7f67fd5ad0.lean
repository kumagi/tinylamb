import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

namespace V1
theorem sum_map_filter_ne (f : Nat → Nat) (a : Nat) (as : List Nat) :
    (as.map f).sum = as.count a * f a + ((as.filter (fun b => !(b == a))).map f).sum := by
  induction as with
  | nil => simp
  | cons b t ih =>
      by_cases hba : (b == a) = true
      · have hbeq : b = a := by simpa using hba
        subst b
        simp only [List.map_cons, List.sum_cons, List.count_cons_self]
        have hfilt : (a :: t).filter (fun b => !(b == a)) = t.filter (fun b => !(b == a)) := by simp
        rw [hfilt, ih, Nat.add_mul]
        omega
      · have hbne : b ≠ a := by simpa using hba
        simp only [List.map_cons, List.sum_cons, List.count_cons_of_ne hbne]
        have hfilt : (b :: t).filter (fun b => !(b == a)) = b :: t.filter (fun b => !(b == a)) := by simp [hba]
        rw [hfilt]
        simp only [List.map_cons, List.sum_cons]
        rw [ih]
        omega

theorem count_cons_filter (a x : Nat) (as : List Nat)
    (hx : x ∈ as.filter (fun b => !(b == a))) :
    (a :: as).count x = (as.filter (fun b => !(b == a))).count x := by
  simp only [List.mem_filter] at hx
  have hxa : (x == a) = false := by simpa using hx.2
  have hax : a ≠ x := by intro h; subst x; simp at hxa
  rw [List.count_cons_of_ne hax, List.count_filter]
  simp [hxa]

theorem map_count_eq (a : Nat) (as : List Nat) : ∀ (l : List Nat),
    (∀ x ∈ l, x ∈ as.filter (fun b => !(b == a))) →
    l.map (fun x => (x, (a :: as).count x)) =
      l.map (fun x => (x, (as.filter (fun b => !(b == a))).count x))
  | [], _ => by simp
  | x :: t, h => by
      have hx := h x (by simp)
      simp only [List.map_cons]
      rw [count_cons_filter a x as hx]
      rw [map_count_eq a as t (fun y hy => h y (by simp [hy]))]

theorem count_some_eq_filterMap_count (b : Keys) (k : Nat) :
    b.count (some k) = (b.filterMap id).count k := by
  induction b with
  | nil => simp
  | cons x xs ih =>
      cases x with
      | none => simp [ih]
      | some x =>
          by_cases hx : x = k
          · subst x; simp [ih]
          · simp [ih, hx]

theorem count_cons_eq_add (a k : Nat) (A : List Nat) :
    (a :: A).count k = A.count k + (if (a == k) = true then 1 else 0) := by
  by_cases h : (a == k) = true <;> simp [List.count_cons, h]

theorem indicator_sum (a : Nat) (B : List Nat) :
    (B.map (fun k => if (a == k) = true then 1 else 0)).sum = B.count a := by
  induction B with
  | nil => simp
  | cons b B ih =>
      simp only [List.map_cons, List.sum_cons, List.count_cons]
      by_cases h : (b == a) = true
      · have hab : (a == b) = true := by simpa [Bool.beq_comm] using h
        rw [if_pos h, if_pos hab, ih]
        omega
      · have hab : (a == b) = false := by simpa [Bool.beq_comm] using h
        have h' : ¬ (b == a) = true := h
        have hab' : ¬ (a == b) = true := by simpa using hab
        rw [if_neg h', if_neg hab', ih]
        omega

theorem sum_map_add (l : List Nat) (f g : Nat → Nat) :
    (l.map (fun x => f x + g x)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons, ih]
      omega

theorem sum_zero (B : List Nat) : (B.map (fun _ => 0)).sum = 0 := by
  induction B with
  | nil => simp
  | cons b B ih => simp [ih]

theorem sum_count_eq_sum_count (A B : List Nat) :
    (A.map (fun k => B.count k)).sum = (B.map (fun k => A.count k)).sum := by
  induction A with
  | nil =>
      simp [sum_zero]
  | cons a A ih =>
      simp only [List.map_cons, List.sum_cons, ih]
      have hmap : (B.map (fun k => (a :: A).count k)).sum =
          (B.map (fun k => A.count k + (if (a == k) = true then 1 else 0))).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro k hk
        exact count_cons_eq_add a k A
      rw [hmap, sum_map_add, indicator_sum]
      omega

theorem entry_le_maxFreq (b : Keys) (k n : Nat) (h : (k, n) ∈ hist b) :
    n ≤ ((hist b).map Prod.snd).max?.getD 0 := by
  let ns := (hist b).map Prod.snd
  have hnmem : n ∈ ns := List.mem_map.mpr ⟨(k, n), h, rfl⟩
  have hne : ns ≠ [] := List.ne_nil_of_mem hnmem
  obtain ⟨m, hm⟩ : ∃ m, ns.max? = some m := by
    cases hm0 : ns.max? with
    | none => have : ns = [] := (List.max?_eq_none_iff).mp hm0; contradiction
    | some m => exact ⟨m, rfl⟩
  have hle : n ≤ m := (List.max?_eq_some_iff.mp hm).2 n hnmem
  simp [ns, hm]
  omega

theorem sum_le_card_mul_max (l : List Nat) (c : Nat) (h : ∀ x ∈ l, x ≤ c) :
    l.sum ≤ l.length * c := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.length_cons, List.sum_cons, Nat.succ_mul]
      have hx := h x (by simp)
      have htail := ih (fun y hy => h y (by simp [hy]))
      omega

theorem filterMap_map_route (a : Keys) (route : Nat → Nat) :
    (a.map (Option.map route)).filterMap id = (a.filterMap id).map route := by
  induction a with
  | nil => simp
  | cons x xs ih =>
      cases x <;> simp [ih]

theorem unique_count_le_one {α : Type} [BEq α] [LawfulBEq α] {A : List α} (huniq : A.Nodup) (x : α) :
    A.count x ≤ 1 := by
  induction A with
  | nil => simp
  | cons a A ih =>
      have huniq' : ¬ a ∈ A ∧ A.Nodup := by simpa using huniq
      have htail : A.count x ≤ 1 := ih huniq'.2
      by_cases hax : (a == x) = true
      · have hxa : x = a := (beq_iff_eq.mp hax).symm
        have hnot : ¬ x ∈ A := by rw [hxa]; exact huniq'.1
        have hzero : A.count x = 0 := List.count_eq_zero_of_not_mem hnot
        simp [List.count_cons, hax, hzero]
      · have hax' : ¬ (a == x) = true := hax
        simp [List.count_cons, hax', htail]

theorem count_some_map_route (b : Keys) (k : Nat) (route : Nat → Nat) :
    (b.map (Option.map route)).count (some (route k)) =
      b.count (some k) + ((b.filterMap id).filter (fun j => k != j && route k == route j)).length := by
  induction b with
  | nil => simp
  | cons x xs ih =>
      cases x with
      | none => simp [ih]
      | some x =>
          by_cases hx : x = k
          · subst x
            simp [ih]
            omega
          · have hxk : k ≠ x := fun h => hx h.symm
            have hkx : (k != x) = true := by simp [hxk]
            by_cases hr : route x = route k
            · simp [ih, hx, hkx, hr]
              omega
            · have hrk_ne : route k ≠ route x := fun h => hr h.symm
              have hrk : (route k == route x) = false := by simp [hrk_ne]
              simp [ih, hx, hkx, hr, hrk]

theorem length_filter_eq_sum_indicator {α : Type} (p : α → Bool) (l : List α) :
    (l.filter p).length = (l.map (fun x => if p x then 1 else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x = true
      · simp [h, ih]
        omega
      · have hf : p x = false := by simpa using h
        simp [hf, ih]

theorem sum_filter_eq_map_indicator {α : Type} (p : α → Bool) (f : α → Nat) (l : List α) :
    ((l.filter p).map f).sum = (l.map (fun x => if p x then f x else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x = true
      · simp [h, ih]
      · have hf : p x = false := by simpa using h
        simp [hf, ih]

theorem count_filter_route_eq (b : Keys) (k : Option Nat) (route : Nat → Bool) (flag : Bool)
    (hk : k.any (fun x => route x == flag) = true) :
    (b.filter (fun x => x.any (fun y => route y == flag))).count k = b.count k := by
  induction b with
  | nil => simp
  | cons x xs ih =>
      cases k with
      | none => simp at hk
      | some k =>
          cases x with
          | none => simp [ih, hk]
          | some x =>
              by_cases hx : x = k
              · subst x
                simp [ih, hk]
              · have hxbeq : ((some x : Option Nat) == some k) = false := by simp [hx]
                by_cases hkeep : (some x : Option Nat).any (fun y => route y == flag) = true
                · simp [List.count_cons, hkeep, ih, hxbeq]
                · simp [List.count_cons, hkeep, ih, hxbeq]

end V1

namespace V2
theorem sum_map_add {α : Type} (l : List α) (f g : α → Nat) :
    (l.map (fun x => f x + g x)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons, ih]
      omega

end V2

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0
