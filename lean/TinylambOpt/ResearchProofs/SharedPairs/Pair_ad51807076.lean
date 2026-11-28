import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ad51807076
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem eraseDups_eq_self_of_nodup {α : Type} [BEq α] [LawfulBEq α]
    (l : List α) (hl : l.Nodup) : l.eraseDups = l := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      have hx : x ∉ xs := (List.nodup_cons.mp hl).1
      have hxs : xs.Nodup := (List.nodup_cons.mp hl).2
      rw [List.eraseDups_cons]
      have hfilter : List.filter (fun b : α => !b == x) xs = xs := by
        apply List.filter_eq_self.mpr
        intro b hb
        have hne : b ≠ x := by
          intro h
          apply hx
          simpa [h] using hb
        simp [hne]
      rw [hfilter, ih hxs]

theorem eraseDups_range (P : Nat) : (List.range P).eraseDups = List.range P :=
  eraseDups_eq_self_of_nodup (List.range P) List.nodup_range

theorem sum_eq_zero_of_pointwise {α : Type} (l : List α) (g : α → Nat)
    (h : ∀ x ∈ l, g x = 0) : (l.map g).sum = 0 := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem sum_map_add {α : Type} (l : List α) (g h : α → Nat) :
    (l.map (fun x => g x + h x)).sum = (l.map g).sum + (l.map h).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp [ih, Nat.add_assoc, Nat.add_left_comm]

theorem sum_range_singleton (P x : Nat) (hx : x < P) (f : Nat → Nat) :
    ((List.range P).map (fun k => List.count k [x] * f k)).sum = f x := by
  induction P with
  | zero => omega
  | succ P ih =>
      by_cases h : x == P
      · have heq : x = P := by simpa using h
        subst x
        have hnot : ∀ k ∈ List.range P, List.count k [P] = 0 := by
          intro k hk
          apply List.count_eq_zero_of_not_mem
          have hklt : k < P := by simpa using hk
          have hkne : k ≠ P := Nat.ne_of_lt hklt
          simp [hkne]
        have hsum0 : ((List.range P).map (fun k => List.count k [P] * f k)).sum = 0 := by
          apply sum_eq_zero_of_pointwise
          intro k hk
          simp [hnot k hk]
        simp [List.range_succ, hsum0]
      · have hne : x ≠ P := by simpa using h
        have hxP : x < P := by omega
        have hcnt : List.count P [x] = 0 := by simp [hne]
        rw [List.range_succ, List.map_append, List.sum_append, ih hxP]
        simp [hcnt]

theorem sum_count_add (P : Nat) (xs ys : List Nat) (f : Nat → Nat) :
    ((List.range P).map (fun k => (xs.count k + ys.count k) * f k)).sum =
      ((List.range P).map (fun k => xs.count k * f k)).sum +
      ((List.range P).map (fun k => ys.count k * f k)).sum := by
  induction P with
  | zero => simp
  | succ P ih =>
      simp [List.range_succ, Nat.add_mul, sum_map_add, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm]

theorem sum_map_eq_range_count (P : Nat) (xs : List Nat)
    (hxs : ∀ x ∈ xs, x < P) (f : Nat → Nat) :
    (xs.map f).sum = ((List.range P).map (fun k => xs.count k * f k)).sum := by
  induction xs with
  | nil =>
      simpa using (sum_eq_zero_of_pointwise (List.range P) (fun _ => (0 : Nat)) (by simp)).symm
  | cons x xs ih =>
      have hxlt : x < P := hxs x (by simp)
      have hxs' : ∀ y ∈ xs, y < P := by
        intro y hy
        exact hxs y (by simp [hy])
      have hcnt : ∀ k : Nat, List.count k (x :: xs) = List.count k [x] + List.count k xs := by
        intro k
        simpa using (List.count_append (a := k) (l₁ := [x]) (l₂ := xs))
      calc
        (List.map f (x :: xs)).sum
            = f x + (List.map f xs).sum := by simp
        _ = ((List.range P).map (fun k => List.count k [x] * f k)).sum +
            ((List.range P).map (fun k => List.count k xs * f k)).sum := by
              rw [sum_range_singleton P x hxlt f, ih hxs']
        _ = ((List.range P).map (fun k => (List.count k [x] + List.count k xs) * f k)).sum := by
              rw [sum_count_add]
        _ = ((List.range P).map (fun k => List.count k (x :: xs) * f k)).sum := by
              simp [hcnt, Nat.add_mul]

theorem filter_sum_eq_map_ite (l : List Nat) (p : Nat → Bool) :
    (l.filter p).sum = (l.map (fun x => if p x then x else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x = true <;> simp [h, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ad51807076
