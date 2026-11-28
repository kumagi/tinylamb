import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `EdgeDegrees.JoinFanout` — Evaluate band join count from the two weighted supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (dedup_weight_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V2 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup pairs_length_eq_sum sum_eq_of_nodup_mem sum_ite_bool_eq_filter_length sum_map_eq_count_head)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees

-- Sanity check of both sides on a small instance.
#eval (weighted bag [(1, 2), (3, 1)] (fun x =>
        weighted bag [(2, 4), (1, 1)] (fun y => (decide (x ≤ y ∧ y ≤ x + 2)).toNat)),
      (pairs (bag.expand [(1, 2), (3, 1)]) (bag.expand [(2, 4), (1, 1)])
        (fun x y => x ≤ y && y ≤ x + 2)).length)

/-! ## Generic list lemmas -/







private theorem sum_indicator_eq_filter_length (l : List Nat) (x slack : Nat) :
    (l.map (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat)).sum =
      (l.filter (fun y => x ≤ y && y ≤ x + slack)).length := by
  let p : Nat → Bool := fun y => x ≤ y && y ≤ x + slack
  have hmap : (l.map (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat)) =
      (l.map fun y => if p y then 1 else 0) := by
    apply List.map_congr_left
    intro y hy
    by_cases hxy : x ≤ y <;> by_cases hyx : y ≤ x + slack <;> simp [p, hxy, hyx]
  rw [hmap]
  exact sum_ite_bool_eq_filter_length l p


/-! ## EdgeDegrees bag facts -/

private theorem count_expand_eq_mass (es : List (Nat × Nat)) (k : Nat) :
    (bag.expand es).count k = bag.mass es k := by
  induction es with
  | nil => simp [bag]
  | cons e es ih =>
      obtain ⟨a, b⟩ := e
      have ih' : (bag.expand es).count k =
          (es.map Prod.fst).count k + (es.map Prod.snd).count k := by
        simpa [bag] using ih
      by_cases hka : k = a
      · subst k
        by_cases hkb : a = b
        · subst b
          simp [bag] at ih' ⊢
          omega
        · have hbne : b ≠ a := fun h => hkb h.symm
          simp [bag, hbne] at ih' ⊢
          omega
      · by_cases hkb : k = b
        · subst k
          have hane : a ≠ b := fun h => hka h.symm
          simp [bag, hane, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] at ih' ⊢
          omega
        · have hane : a ≠ k := fun h => hka h.symm
          have hbne : b ≠ k := fun h => hkb h.symm
          simpa [bag, hane, hbne] using ih'

private theorem mem_keys_iff_mem_expand (es : List (Nat × Nat)) (k : Nat) :
    k ∈ bag.keys es ↔ k ∈ bag.expand es := by
  induction es with
  | nil => simp [bag]
  | cons e es ih =>
      obtain ⟨a, b⟩ := e
      simp [bag, ih]
      constructor
      · intro h
        rcases h with h | h | h | h
        · exact Or.inl h
        · rcases h with ⟨x, hx⟩
          exact Or.inr (Or.inr ⟨k, x, hx, Or.inl rfl⟩)
        · exact Or.inr (Or.inl h)
        · rcases h with ⟨x, hx⟩
          exact Or.inr (Or.inr ⟨x, k, hx, Or.inr rfl⟩)
      · intro h
        rcases h with h | h | h
        · exact Or.inl h
        · exact Or.inr (Or.inr (Or.inl h))
        · rcases h with ⟨x, y, hxy, hk⟩
          rcases hk with hk | hk
          · subst k
            exact Or.inr (Or.inl ⟨y, hxy⟩)
          · subst k
            exact Or.inr (Or.inr (Or.inr ⟨x, hxy⟩))

private theorem weighted_eq_expand_sum (es : List (Nat × Nat)) (f : Nat → Nat) :
    weighted bag es f = ((bag.expand es).map f).sum := by
  unfold weighted
  change ((bag.keys es).eraseDups.map (fun k => bag.mass es k * f k)).sum =
    ((bag.expand es).map f).sum
  have hL : ((bag.keys es).eraseDups.map (fun k => bag.mass es k * f k)).sum =
      ((bag.expand es).eraseDups.map (fun k => bag.mass es k * f k)).sum := by
    apply sum_eq_of_nodup_mem
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d
      simp [List.mem_eraseDups, mem_keys_iff_mem_expand]
  have hR : ((bag.expand es).eraseDups.map (fun k => bag.mass es k * f k)).sum =
      ((bag.expand es).map f).sum := by
    calc
      ((bag.expand es).eraseDups.map (fun k => bag.mass es k * f k)).sum =
          ((bag.expand es).eraseDups.map (fun k => (bag.expand es).count k * f k)).sum := by
            apply congrArg List.sum
            apply List.map_congr_left
            intro k hk
            rw [count_expand_eq_mass]
      _ = ((bag.expand es).map f).sum := dedup_weight_sum f (bag.expand es)
  exact hL.trans hR

/-! ## Goal -/

theorem sound_JoinFanout : JoinFanout.Goal := by
  intro a c slack
  calc
    weighted bag a (fun x => weighted bag c
        (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))
        = ((bag.expand a).map (fun x => weighted bag c
            (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))).sum := by
              rw [weighted_eq_expand_sum]
    _ = ((bag.expand a).map (fun x =>
          ((bag.expand c).filter (fun y => x ≤ y && y ≤ x + slack)).length)).sum := by
            apply congrArg List.sum
            apply List.map_congr_left
            intro x hx
            rw [weighted_eq_expand_sum]
            exact sum_indicator_eq_filter_length (bag.expand c) x slack
    _ = (pairs (bag.expand a) (bag.expand c) (fun x y => x ≤ y && y ≤ x + slack)).length := by
            rw [pairs_length_eq_sum]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_JoinFanout
