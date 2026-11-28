import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_96b1f61bb4

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Submask.DistinctPostings` — `∀ u t x, ((search.spans u t x).map Prod.fst).Nodup ∧
  (search.spans u t x).length≤min u (t+1)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_DistinctPostings
open TinylambOpt.ResearchProofs.SharedPairs.Sig_96b1f61bb4.V1 (submasks_pairwise_lt)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask
open TinylambOpt.ResearchGoals.Compression.Wire


theorem sound_DistinctPostings : Submask.DistinctPostings.Goal := by
  intro u t x
  simp only [search]
  let ys := (submasks x).filter (fun y => y < u && y ≤ t)
  change ((ys.map (fun y => (y, y + 1))).map Prod.fst).Nodup ∧
    (ys.map (fun y => (y, y + 1))).length ≤ min u (t + 1)
  have hpair : ys.Pairwise (· < ·) :=
    List.Pairwise.sublist (List.filter_sublist (p := fun y => y < u && y ≤ t) (l := submasks x))
      (submasks_pairwise_lt x)
  have hnodup : ys.Nodup := List.Pairwise.imp (fun {a b} h => by omega) hpair
  constructor
  · have hfst : (ys.map (fun y => y)).Nodup :=
      List.Pairwise.map (fun y => y) (by intro a b h; simpa using h) hnodup
    have hlists : (ys.map (fun y => (y, y + 1))).map Prod.fst = ys.map (fun y => y) := by
      induction ys with
      | nil => rfl
      | cons y ys ih => simp [ih]
    rwa [hlists]
  · have hsub1 : ys ⊆ List.range u := by
      intro y hy
      simp only [ys, List.mem_filter, decide_eq_true_eq, Bool.and_eq_true] at hy
      simp only [List.mem_range]
      exact hy.2.1
    have hsub2 : ys ⊆ List.range (t + 1) := by
      intro y hy
      simp only [ys, List.mem_filter, decide_eq_true_eq, Bool.and_eq_true] at hy
      simp only [List.mem_range]
      omega
    apply Nat.le_min.mpr
    constructor
    · calc (ys.map (fun y => (y, y + 1))).length = ys.length := by simp
        _ ≤ (List.range u).length := List.Nodup.length_le_of_subset hnodup hsub1
        _ = u := by simp
    · calc (ys.map (fun y => (y, y + 1))).length = ys.length := by simp
        _ ≤ (List.range (t + 1)).length := List.Nodup.length_le_of_subset hnodup hsub2
        _ = t + 1 := by simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_DistinctPostings
