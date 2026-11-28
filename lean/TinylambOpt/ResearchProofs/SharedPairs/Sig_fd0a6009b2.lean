import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_fd0a6009b2
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem count_flatMap_replicate (xs : List Nat) (f : Nat → Nat) (k : Nat) :
    (xs.flatMap (fun x => List.replicate (f x) x)).count k =
      (xs.map (fun x => if x = k then f x else 0)).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    simp [ih, List.count_replicate, beq_iff_eq]

theorem sum_eq_single_of_nodup (xs : List Nat) (hn : xs.Nodup) (k : Nat) (f : Nat → Nat) :
    (xs.map (fun x => if x = k then f x else 0)).sum = if k ∈ xs then f k else 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    rw [List.nodup_cons] at hn
    simp only [List.map_cons, List.sum_cons]
    by_cases hxk : x = k
    · subst x
      have hnot : k ∉ xs := hn.1
      simpa [hnot] using (ih hn.2)
    · have hi := ih hn.2
      have hkx : k ≠ x := fun h => hxk h.symm
      by_cases hk : k ∈ xs
      · simp [hxk, hkx, hk, hi]
      · simp [hxk, hkx, hk, hi]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_fd0a6009b2
