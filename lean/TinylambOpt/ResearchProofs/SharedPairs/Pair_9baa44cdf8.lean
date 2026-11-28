import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9baa44cdf8
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem sum_eraseDups_filter_aux (x : Nat) (h : Nat → Nat) :
    ∀ n, ∀ l : List Nat, l.length = n → (x ∈ l ∨ h x = 0) →
      (l.eraseDups.map h).sum = ((l.filter (fun b => !b == x)).eraseDups.map h).sum + h x := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro l hlen hc
      cases l with
      | nil =>
          simp at hc ⊢
          exact hc.symm
      | cons y ys =>
          by_cases hyx : y == x
          · have hyx' : y = x := by simpa using hyx
            subst y
            simp [List.eraseDups_cons, Nat.add_comm]
          · have hlen_l' : (ys.filter (fun b => !b == y)).length < n := by
              have hle := List.length_filter_le (fun b : Nat => !b == y) ys
              simp at hlen
              omega
            have hcond : x ∈ ys.filter (fun b => !b == y) ∨ h x = 0 := by
              rcases hc with hcin | hx0
              · left
                have hxne : x ≠ y := by
                  intro heq
                  subst heq
                  simp at hyx
                simp only [List.mem_cons] at hcin
                rcases hcin with hxy | hxys
                · subst hxy
                  contradiction
                · simp [hxne, hxys]
              · right
                exact hx0
            have ih' := ih (ys.filter (fun b => !b == y)).length hlen_l'
              (ys.filter (fun b => !b == y)) rfl hcond
            calc
              ((y :: ys).eraseDups.map h).sum =
                  h y + ((ys.filter (fun b => !b == y)).eraseDups.map h).sum := by
                simp [List.eraseDups_cons]
              _ = h y + ((((ys.filter (fun b => !b == y)).filter (fun b => !b == x)).eraseDups.map h).sum + h x) := by
                rw [ih']
              _ = (((y :: ys).filter (fun b => !b == x)).eraseDups.map h).sum + h x := by
                simp [hyx, List.eraseDups_cons, List.filter_filter, Bool.and_comm, Nat.add_assoc]

theorem sum_eraseDups_filter (x : Nat) (h : Nat → Nat) (l : List Nat)
    (hc : x ∈ l ∨ h x = 0) :
    (l.eraseDups.map h).sum = ((l.filter (fun b => !b == x)).eraseDups.map h).sum + h x :=
  sum_eraseDups_filter_aux x h l.length l rfl hc

theorem sum_count_cons_ne (x : Nat) (f : Nat → Nat) (xs l : List Nat)
    (hl : ∀ k ∈ l, (k == x) = false) :
    (l.map (fun k => (x :: xs).count k * f k)).sum =
    (l.map (fun k => xs.count k * f k)).sum := by
  induction l with
  | nil => simp
  | cons k ks ih =>
      have hkne : k ≠ x := by simpa using hl k (by simp)
      have hks : ∀ a ∈ ks, (a == x) = false := by
        intro a ha
        exact hl a (by simp [ha])
      have ih' := ih hks
      simp only [List.map_cons, List.sum_cons]
      rw [ih']
      simp [hkne.symm]

theorem sum_eq_sum_count (f : Nat → Nat) : ∀ l : List Nat,
    (l.map f).sum = (l.eraseDups.map (fun k => l.count k * f k)).sum := by
  intro l
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hcond : x ∈ xs ∨ (fun k => xs.count k * f k) x = 0 := by
        by_cases hx : x ∈ xs
        · exact Or.inl hx
        · right
          simp [List.count_eq_zero_of_not_mem hx]
      have hB := sum_eraseDups_filter x (fun k => xs.count k * f k) xs hcond
      have hne : ((xs.filter (fun b => !b == x)).eraseDups.map
          (fun k => (x :: xs).count k * f k)).sum =
          ((xs.filter (fun b => !b == x)).eraseDups.map
          (fun k => xs.count k * f k)).sum := by
        apply sum_count_cons_ne
        intro k hk
        have hk' : k ∈ xs.filter (fun b => !b == x) := by simpa using hk
        have hkne : k ≠ x := by
          simp at hk'
          exact hk'.2
        simpa using hkne
      calc
        ((x :: xs).map f).sum
            = f x + (xs.map f).sum := by simp
        _ = f x + (xs.eraseDups.map (fun k => xs.count k * f k)).sum := by rw [ih]
        _ = f x + (((xs.filter (fun b => !b == x)).eraseDups.map
              (fun k => xs.count k * f k)).sum + xs.count x * f x) := by rw [hB]
        _ = (xs.count x + 1) * f x + ((xs.filter (fun b => !b == x)).eraseDups.map
              (fun k => xs.count k * f k)).sum := by
            simp [Nat.add_mul, Nat.add_assoc, Nat.add_comm]
        _ = ((x :: xs).eraseDups.map (fun k => (x :: xs).count k * f k)).sum := by
            simp only [List.eraseDups_cons, List.map_cons, List.sum_cons]
            rw [hne]
            simp

theorem sum_filter_eq_sum_map_ite (P : Nat → Bool) (l : List Nat) :
    (l.filter P).sum = (l.map (fun k => if P k then k else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases hx : P x = true
      · simp [hx, ih]
      · have hx' : P x = false := by cases hpx : P x <;> simp_all
        simp [hx', ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9baa44cdf8
