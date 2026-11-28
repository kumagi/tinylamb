import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_fc9e82dc29
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

namespace V1
def massFrom (i : Nat) (xs : List Nat) (k : Nat) : Nat :=
  ((xs.zipIdx i).filter (fun e => e.1 == k)).map (fun e => e.2 + 1) |>.sum

theorem mem_drop_subset {xs : List Nat} {i k : Nat} (h : k ∈ xs.drop i) : k ∈ xs := by
  induction xs generalizing i with
  | nil => simp at h
  | cons a t ih =>
      cases i with
      | zero => exact h
      | succ i =>
          have ht : k ∈ t := by simpa using ih (i := i) h
          exact List.mem_cons_of_mem a ht

theorem mem_expand_iff (xs : List Nat) (k : Nat) : k ∈ bag.expand xs ↔ k ∈ xs := by
  constructor
  · intro h
    simp only [bag, List.mem_flatMap] at h
    rcases h with ⟨i, hi, hki⟩
    exact mem_drop_subset hki
  · intro h
    simp only [bag, List.mem_flatMap]
    have hlen : 0 < xs.length := List.length_pos_of_mem h
    refine ⟨0, List.mem_range.mpr hlen, ?_⟩
    simpa using h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_fc9e82dc29
