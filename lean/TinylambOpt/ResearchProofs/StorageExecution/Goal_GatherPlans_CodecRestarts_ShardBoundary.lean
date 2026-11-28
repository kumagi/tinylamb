import TinylambOpt.ResearchProofs.SharedPairs.Pair_a53add8069
import TinylambOpt.ResearchProofs.SharedPairs.Pair_105f89a2b9
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `CodecRestarts.ShardBoundary` — `∀ (restart seekFee : Nat), shardBoundary (price
  restart seekFee)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_CodecRestarts_ShardBoundary
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a53add8069.V1 (Parts covers_append covers_iff_parts covers_parts parts_covers parts_covers_aux parts_first_split)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_105f89a2b9.V1 (choose_le choose_mem covers_nonempty eq_of_perm_of_pairwise_lt pairwise_lt_of_le_nodup points_mem removeAll_eq_self_of_disjoint)

open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts

private theorem eraseDups_nodup {α : Type} [BEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := by
  cases xs with
  | nil => simp
  | cons x xs =>
    rw [List.eraseDups_cons, List.nodup_cons]
    constructor
    · intro hx
      have hxf : x ∈ List.filter (fun b => !b == x) xs := List.mem_eraseDups.mp hx
      have hx' := List.mem_filter.mp hxf
      have hxx : x ∈ xs.eraseDups := List.mem_eraseDups.mpr hx'.1
      have hbeq : (x == x) = true := by simp
      simp [hbeq] at hx'
    · exact eraseDups_nodup (List.filter (fun b => !b == x) xs)
termination_by xs.length
decreasing_by
  exact Nat.lt_succ_of_le (List.length_filter_le (fun b => !b == x) xs)


private theorem points_nodup (xs : List Nat) : (points xs).Nodup := by
  unfold points
  exact (List.mergeSort_perm xs.eraseDups (fun a b : Nat => a ≤ b)).nodup_iff.mpr
    (eraseDups_nodup xs)


private theorem points_sorted (xs : List Nat) : (points xs).Pairwise (fun a b => a < b) := by
  unfold points
  refine pairwise_lt_of_le_nodup ?_ ?_
  · have hs := List.pairwise_mergeSort
      (le := fun a b : Nat => decide (a ≤ b))
      (trans := fun a b c hab hbc => by
        simpa only [decide_eq_true_eq] using Nat.le_trans
          (of_decide_eq_true hab) (of_decide_eq_true hbc))
      (total := fun a b => by
        rcases Nat.le_total a b with h | h
        · simp [h]
        · simp [h])
      xs.eraseDups
    simpa only [decide_eq_true_eq] using hs
  · exact (List.mergeSort_perm xs.eraseDups (fun a b : Nat => a ≤ b)).nodup_iff.mpr
      (eraseDups_nodup xs)



private theorem points_append (xs ys : List Nat)
    (hxy : ∀ x ∈ xs, ∀ y ∈ ys, x < y) :
    points (xs ++ ys) = points xs ++ points ys := by
  apply eq_of_perm_of_pairwise_lt
  · unfold points
    rw [List.eraseDups_append, removeAll_eq_self_of_disjoint xs ys hxy]
    exact (List.mergeSort_perm _ _).trans
      ((List.mergeSort_perm _ _).append (List.mergeSort_perm _ _)).symm
  · exact points_sorted (xs ++ ys)
  · rw [List.pairwise_append]
    refine ⟨points_sorted xs, points_sorted ys, ?_⟩
    intro a ha b hb
    have ha' : a ∈ xs := points_mem xs a |>.mp ha
    have hb' : b ∈ ys := points_mem ys b |>.mp hb
    exact hxy a ha' b hb'











/-- Splitting a request set at a value boundary cannot beat the independent plans. -/
private theorem shardBoundary_of_price (f : Price) : shardBoundary f := by
  intro xs ys hxy
  have hpts : points (xs ++ ys) = points xs ++ points ys := points_append xs ys hxy
  have hpx : choose f xs ∈ covers (points xs) := choose_mem
  have hpy : choose f ys ∈ covers (points ys) := choose_mem
  have hxy' : ∀ x ∈ points xs, ∀ y ∈ points ys, x < y := by
    intro x hx y hy
    exact hxy x (points_mem xs x |>.mp hx) y (points_mem ys y |>.mp hy)
  have hconcat : choose f xs ++ choose f ys ∈ covers (points (xs ++ ys)) := by
    rw [hpts]
    exact covers_append hxy' hpx hpy
  calc
    cost f (choose f (xs ++ ys)) ≤ cost f (choose f xs ++ choose f ys) :=
      choose_le hconcat
    _ = cost f (choose f xs) + cost f (choose f ys) := by simp [cost]

theorem sound_ShardBoundary : CodecRestarts.ShardBoundary.Goal := by
  intro restart seekFee
  exact shardBoundary_of_price (price restart seekFee)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_CodecRestarts_ShardBoundary
