import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8023f5aa59

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RepeatedSlices.JoinFanout` — Evaluate band join count from the two weighted
  supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8023f5aa59.V1 (expand_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (dedup_weight_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V2 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup pairs_length_eq_sum sum_eq_of_nodup_mem sum_ite_bool_eq_filter_length sum_map_eq_count_head)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

-- Sanity check of both sides on a small instance (with repeated keys and slack).
#eval (weighted bag [1, 2, 1] (fun x =>
        weighted bag [2, 1, 3] (fun y => (decide (x ≤ y ∧ y ≤ x + 2)).toNat)),
      (pairs (bag.expand [1, 2, 1]) (bag.expand [2, 1, 3])
        (fun x y => x ≤ y && y ≤ x + 2)).length)
example : weighted bag [1, 2, 1] (fun x =>
        weighted bag [2, 1, 3] (fun y => (decide (x ≤ y ∧ y ≤ x + 2)).toNat)) =
      (pairs (bag.expand [1, 2, 1]) (bag.expand [2, 1, 3])
        (fun x y => x ≤ y && y ≤ x + 2)).length := by decide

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


/-! ## RepeatedSlices bag facts -/

private def massAt (o : Nat) (xs : List Nat) (k : Nat) : Nat :=
  (((xs.zipIdx o).filter (fun e => e.1 == k)).map (fun e => e.2 + 1)).sum

private theorem massAt_succ (o : Nat) (xs : List Nat) (k : Nat) :
    massAt (o + 1) xs k = massAt o xs k + xs.count k := by
  induction xs generalizing o with
  | nil => simp [massAt]
  | cons a as ih =>
      unfold massAt at ih ⊢
      rw [List.zipIdx_cons, List.zipIdx_cons]
      by_cases h : a == k
      · have hak : a = k := beq_iff_eq.mp h
        subst k
        simp [h]
        rw [ih]
        omega
      · simp [h]
        rw [ih]
        simp [List.count_cons, h]

private theorem mass_cons (x k : Nat) (xs : List Nat) :
    bag.mass (x :: xs) k = (if x == k then 1 else 0) + bag.mass xs k + xs.count k := by
  change massAt 0 (x :: xs) k = (if x == k then 1 else 0) + massAt 0 xs k + xs.count k
  have hhead : massAt 0 (x :: xs) k = (if x == k then 1 else 0) + massAt 1 xs k := by
    unfold massAt
    rw [List.zipIdx_cons]
    by_cases h : x == k
    · have hxk : x = k := beq_iff_eq.mp h
      subst k
      simp [h]
    · simp [h]
  rw [hhead]
  have hshift : massAt 1 xs k = massAt 0 xs k + xs.count k := by
    simpa using massAt_succ 0 xs k
  rw [hshift]
  omega


private theorem count_expand_eq_mass (xs : List Nat) (k : Nat) :
    (bag.expand xs).count k = bag.mass xs k := by
  induction xs with
  | nil => simp [bag]
  | cons x xs ih =>
      rw [expand_cons, List.count_append, ih]
      rw [mass_cons]
      by_cases h : x == k
      · have hxk : x = k := beq_iff_eq.mp h
        subst k
        simp [h]
        omega
      · simp [List.count_cons, h]
        omega

private theorem mem_keys_iff_mem_expand (xs : List Nat) (k : Nat) :
    k ∈ bag.keys xs ↔ k ∈ bag.expand xs := by
  unfold bag
  dsimp only
  constructor
  · intro hk
    have hlen : 0 < xs.length := List.length_pos_of_mem hk
    rw [List.mem_flatMap]
    refine ⟨0, List.mem_range.mpr hlen, ?_⟩
    simpa using hk
  · intro h
    rw [List.mem_flatMap] at h
    rcases h with ⟨i, hi, hk⟩
    exact List.mem_of_mem_drop hk

private theorem weighted_eq_expand_sum (xs : List Nat) (f : Nat → Nat) :
    weighted bag xs f = ((bag.expand xs).map f).sum := by
  unfold weighted
  change ((bag.keys xs).eraseDups.map (fun k => bag.mass xs k * f k)).sum =
    ((bag.expand xs).map f).sum
  have hL : ((bag.keys xs).eraseDups.map (fun k => bag.mass xs k * f k)).sum =
      ((bag.expand xs).eraseDups.map (fun k => bag.mass xs k * f k)).sum := by
    apply sum_eq_of_nodup_mem
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d
      simp [List.mem_eraseDups, mem_keys_iff_mem_expand]
  have hR : ((bag.expand xs).eraseDups.map (fun k => bag.mass xs k * f k)).sum =
      ((bag.expand xs).map f).sum := by
    calc
      ((bag.expand xs).eraseDups.map (fun k => bag.mass xs k * f k)).sum =
          ((bag.expand xs).eraseDups.map (fun k => (bag.expand xs).count k * f k)).sum := by
            apply congrArg List.sum
            apply List.map_congr_left
            intro k hk
            rw [count_expand_eq_mass]
      _ = ((bag.expand xs).map f).sum := dedup_weight_sum f (bag.expand xs)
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

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_JoinFanout
