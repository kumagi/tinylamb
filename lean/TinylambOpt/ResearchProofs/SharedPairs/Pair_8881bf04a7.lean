import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

namespace V1
def baseCost (f : Price) (ps : List Extent) : Nat :=
  (ps.map (fun (a, b) => f a b)).sum

theorem covers_nonempty : ∀ xs : List Nat, covers xs ≠ [] := by
  intro xs
  induction xs with
  | nil => simp [covers]
  | cons x xs ih =>
      rw [covers]
      cases hcov : covers xs with
      | nil => contradiction
      | cons p ps =>
          cases p with
          | nil => simp
          | cons a tl =>
              rcases a with ⟨_, _⟩
              simp

theorem sum_pair_map (c : Nat) (f : Price) (ps : List Extent) :
    (ps.map (fun (a, b) => f a b + c * span a b)).sum =
      (ps.map (fun (a, b) => f a b)).sum +
        c * (ps.map (fun (a, b) => span a b)).sum := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      rcases p with ⟨a, b⟩
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      simp [Nat.mul_add, Nat.add_assoc, Nat.add_left_comm]

theorem cost_decomp (c : Nat) (f : Price) (ps : List Extent) :
    cost (fun l r => c * span l r + f l r) ps = (ps.map (fun (a, b) => f a b)).sum + c * used ps := by
  unfold cost used
  simpa [Nat.add_comm] using sum_pair_map c f ps

theorem choose_mem (f : Price) (xs : List Nat) :
    choose f xs ∈ covers (points xs) := by
  unfold choose
  let r : List Extent → List Extent → Bool := fun p q => decide (cost f p ≤ cost f q)
  change ((covers (points xs)).mergeSort r).head?.getD [] ∈ covers (points xs)
  have hperm := List.mergeSort_perm (covers (points xs)) r
  have hne : (covers (points xs)).mergeSort r ≠ [] := by
    intro hnil
    have hlen := hperm.length_eq
    simp [hnil] at hlen
    exact covers_nonempty (points xs) (List.length_eq_zero_iff.mp hlen.symm)
  cases hms : (covers (points xs)).mergeSort r with
  | nil => contradiction
  | cons p tl =>
      have hp : p ∈ covers (points xs) := hperm.mem_iff.mp (by simp [hms])
      simpa [hms] using hp

theorem choose_min (f : Price) (xs : List Nat) (q : List Extent)
    (hq : q ∈ covers (points xs)) : cost f (choose f xs) ≤ cost f q := by
  unfold choose
  let r : List Extent → List Extent → Bool := fun p q => decide (cost f p ≤ cost f q)
  change cost f (((covers (points xs)).mergeSort r).head?.getD []) ≤ cost f q
  have htrans : ∀ p q s : List Extent, r p q = true → r q s = true → r p s = true := by
    intro p q s hpq hqs
    simp [r] at hpq hqs ⊢
    exact Nat.le_trans hpq hqs
  have htotal : ∀ p q : List Extent, (r p q || r q p) = true := by
    intro p q
    by_cases h : cost f p ≤ cost f q
    · simp [r, h]
    · have h' : cost f q ≤ cost f p := Nat.le_of_not_ge h
      simp [r, h, h']
  have hpair := List.pairwise_mergeSort htrans htotal (covers (points xs))
  have hperm := List.mergeSort_perm (covers (points xs)) r
  have hne : (covers (points xs)).mergeSort r ≠ [] := by
    intro hnil
    have hlen := hperm.length_eq
    simp [hnil] at hlen
    exact covers_nonempty (points xs) (List.length_eq_zero_iff.mp hlen.symm)
  cases hms : (covers (points xs)).mergeSort r with
  | nil => contradiction
  | cons p tl =>
      rw [hms] at hpair
      have hqsorted : q ∈ p :: tl := by
        simpa [hms] using (hperm.mem_iff.mpr hq)
      simp only [List.mem_cons] at hqsorted
      rcases hqsorted with hpq | hqtl
      · subst q
        simp
      · have hp_le_q := List.rel_of_pairwise_cons hpair hqtl
        simp [r] at hp_le_q
        simpa [hms] using hp_le_q

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7
